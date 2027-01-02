// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use anyhow::{Context, bail};
use bstr::BStr;
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use network_interface::{NetworkInterface, NetworkInterfaceConfig};
use reqwest::{Client, StatusCode};
use serde_derive::Deserialize;
use std::{
    collections::HashSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, debug_span, trace};
use url::Url;
use weaver_tunnel::pipe::PortMapFault;

use crate::core::net::{ClientShape, DatagramSocket, HttpClients};
use crate::natpmp::{GatewayFault, PcpResult};
use crate::port_mapper::PortMapper;
use crate::route_interface::{RouteFault, RouteInterface};

/// What a mapping forwards (libtorrent `portmap_protocol`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PortmapProtocol {
    Tcp,
    Udp,
}

impl PortmapProtocol {
    fn upnp_name(self) -> &'static str {
        match self {
            PortmapProtocol::Tcp => "TCP",
            PortmapProtocol::Udp => "UDP",
        }
    }
}

/// Which mapper made a mapping (libtorrent `portmap_transport`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PortmapTransport {
    NatPmp,
    Upnp,
    /// PCP from a global IPv6 address, which NAT-PMP cannot carry.
    PcpIpv6,
}

/// One mapping a mapper keeps: the gateway forwards `external_port` to
/// `local_port` on this host (libtorrent `add_mapping`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PortMapRequest {
    pub protocol: PortmapProtocol,
    pub local_port: u16,
    pub external_port: u16,
}

/// A mapper's report on one mapping (libtorrent `portmap_callback::on_port_mapping`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortMapped {
    pub transport: PortmapTransport,
    pub protocol: PortmapProtocol,
    pub local_port: u16,
    /// The port the gateway forwards, `None` once the mapping failed or was removed.
    pub external_port: Option<u16>,
    /// The gateway's external address, when it told us.
    pub external_ip: Option<IpAddr>,
    /// Why the mapping failed, or was not removed.
    pub error: Option<Unmapped>,
}

impl PortMapped {
    /// The gateway's external address when it is one the internet can see.
    /// A gateway inside a tunnel may give the tunnel's own private address,
    /// which is no address of ours out there; the vote on our external
    /// address counts it for nothing too.
    pub fn public_ip(&self) -> Option<IpAddr> {
        self.external_ip.filter(|ip| {
            !ip.is_unspecified()
                && !ip.is_loopback()
                && !crate::torrent_state::live::peers::holepunch::is_local(*ip)
        })
    }
}

/// Where a mapper sends its reports. A mapper keeps working when nobody listens.
pub type PortMapEvents = UnboundedSender<PortMapped>;

/// Where reports arrive from a mapper the session does not run itself.
pub type PortMapReceiver = tokio::sync::mpsc::UnboundedReceiver<PortMapped>;

/// One mapper's reports: a mapping is reported when its outcome changes,
/// and an outcome its last report already gave is not sent again.
pub(crate) struct PortMapReports {
    transport: PortmapTransport,
    events: PortMapEvents,
    /// The last report of each mapping.
    standing: parking_lot::Mutex<Vec<PortMapped>>,
}

impl PortMapReports {
    pub(crate) fn new(transport: PortmapTransport, events: PortMapEvents) -> Self {
        Self {
            transport,
            events,
            standing: Default::default(),
        }
    }

    pub(crate) fn send(
        &self,
        request: PortMapRequest,
        external_port: Option<u16>,
        external_ip: Option<IpAddr>,
        error: Option<Unmapped>,
    ) {
        let report = PortMapped {
            transport: self.transport,
            protocol: request.protocol,
            local_port: request.local_port,
            external_port,
            external_ip,
            error,
        };
        let mut standing = self.standing.lock();
        let last = standing
            .iter_mut()
            .find(|r| r.protocol == request.protocol && r.local_port == request.local_port);
        match last {
            Some(last) if *last == report => return,
            Some(last) => *last = report.clone(),
            None => standing.push(report.clone()),
        }
        // Nobody listening is no reason to stop mapping.
        let _ = self.events.send(report);
    }

    /// A mapping failed for `error`.
    pub(crate) fn failed(&self, request: PortMapRequest, error: Unmapped) {
        self.send(request, None, None, Some(error));
    }

    /// A mapping was removed on close, with the gateway's error if it
    /// refused. Only a standing grant is reported removed: a teardown never
    /// replaces a failure.
    pub(crate) fn removed(&self, request: PortMapRequest, error: Option<Unmapped>) {
        let granted = self.standing.lock().iter().any(|r| {
            r.protocol == request.protocol
                && r.local_port == request.local_port
                && r.external_port.is_some()
        });
        if granted {
            self.send(request, None, None, error);
        }
    }
}

/// The services a gateway maps ports through (libtorrent `find_control_url`).
const PORT_MAPPING_SERVICE_TYPES: [&str; 3] = [
    "urn:schemas-upnp-org:service:WANIPConnection:1",
    "urn:schemas-upnp-org:service:WANIPConnection:2",
    "urn:schemas-upnp-org:service:WANPPPConnection:1",
];
const SSDP_MULTICAST_IP: SocketAddr =
    SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(239, 255, 255, 250), 1900));
/// Every root device answers; its description says whether it maps ports
/// (libtorrent `discover_device_impl`).
pub const SSDP_SEARCH_ROOT_ST: &str = "upnp:rootdevice";
/// libtorrent `on_reply`: at most this many gateways at once.
const MAX_GATEWAYS: usize = 50;
/// libtorrent `connect`: the description fetch may take this long.
const DESCRIPTION_TIMEOUT: Duration = Duration::from_secs(30);
/// libtorrent `update_map`: a SOAP call may take this long.
const SOAP_TIMEOUT: Duration = Duration::from_secs(10);
/// The most of a description or SOAP answer read: libtorrent reads each
/// into a buffer of `default_max_bottled_buffer_size` and fails the call
/// past it (`http_connection::on_read`, `file_too_large`).
const MAX_RESPONSE_BODY: usize = 2 * 1024 * 1024;
/// libtorrent `update_map`: a mapping that failed this often is given up.
const MAX_FAILCOUNT: u32 = 5;
/// libtorrent `on_upnp_map_response`: errors 718 and 501 pick another
/// external port this many times.
const MAX_PORT_CONFLICTS: u32 = 4;

/// The body as text, refused once it passes MAX_RESPONSE_BODY.
async fn read_body(mut response: reqwest::Response) -> anyhow::Result<String> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > MAX_RESPONSE_BODY - body.len() {
            bail!(UpnpFault::BodyTooLong);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8_lossy_owned(body))
}

/// An action asked of a gateway's port-mapping service.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SoapAction {
    ExternalAddress,
    AddMapping,
    DeleteMapping,
}

impl std::fmt::Display for SoapAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ExternalAddress => "GetExternalIPAddress",
            Self::AddMapping => "AddPortMapping",
            Self::DeleteMapping => "DeletePortMapping",
        })
    }
}

pub fn make_ssdp_search_request() -> String {
    format!(
        "M-SEARCH * HTTP/1.1\r\n\
            Host: 239.255.255.250:1900\r\n\
            Man: \"ssdp:discover\"\r\n\
            MX: 3\r\n\
            ST: {SSDP_SEARCH_ROOT_ST}\r\n\
            \r\n"
    )
}

pub fn get_local_ip_relative_to(
    local_dest: SocketAddr,
    interfaces: &[NetworkInterface],
) -> anyhow::Result<IpAddr> {
    fn masked_v4(ip: Ipv4Addr, mask: Ipv4Addr) -> u32 {
        ip.to_bits() & mask.to_bits()
    }

    fn masked_v6(ip: Ipv6Addr, mask: Ipv6Addr) -> u128 {
        ip.to_bits() & mask.to_bits()
    }

    for i in interfaces {
        for addr in i.addr.iter() {
            match (local_dest, addr.ip(), addr.netmask()) {
                // We are connecting to ourselves, return itself.
                (l, a, _) if l.ip() == a => return Ok(addr.ip()),
                // IPv4 masks match.
                (SocketAddr::V4(l), IpAddr::V4(a), Some(IpAddr::V4(m)))
                    if masked_v4(*l.ip(), m) == masked_v4(a, m) =>
                {
                    return Ok(addr.ip());
                }
                // Return IPv6 link-local addresses when source is link-local address and there's a scope_id set.
                (SocketAddr::V6(l), IpAddr::V6(a), _)
                    if l.ip().is_unicast_link_local() && l.scope_id() > 0 =>
                {
                    if a.is_unicast_link_local() && l.scope_id() == i.index {
                        return Ok(addr.ip());
                    }
                }
                // If V6 masks match, return.
                (SocketAddr::V6(l), IpAddr::V6(a), Some(IpAddr::V6(m)))
                    if masked_v6(*l.ip(), m) == masked_v6(a, m) =>
                {
                    return Ok(addr.ip());
                }
                // For IPv6 fallback to returning a random (first encountered) IPv6 address.
                (SocketAddr::V6(_), IpAddr::V6(_), None) => return Ok(addr.ip()),
                _ => continue,
            }
        }
    }
    bail!(UpnpFault::NoLocalAddress)
}

/// The address a gateway at `gateway` forwards a mapped port to: `from`,
/// the address the search went out from, when it is on the gateway's
/// network, else the first address on that network. libtorrent names the
/// address its SOAP connection leaves from (`upnp::create_port_mapping`);
/// a session held to one address of an interface that holds several must
/// get its ports forwarded to that one.
fn internal_client(
    from: Option<Ipv4Addr>,
    gateway: SocketAddr,
    interfaces: &[NetworkInterface],
) -> anyhow::Result<IpAddr> {
    if let Some(from) = from {
        let held: Vec<NetworkInterface> = interfaces
            .iter()
            .cloned()
            .map(|mut interface| {
                interface.addr.retain(|addr| addr.ip() == IpAddr::V4(from));
                interface
            })
            .collect();
        if let Ok(ip) = get_local_ip_relative_to(gateway, &held) {
            return Ok(ip);
        }
    }
    get_local_ip_relative_to(gateway, interfaces)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct RootDesc {
    /// The base the device's relative URLs resolve against, when it names one.
    #[serde(rename = "URLBase", default)]
    pub url_base: Option<String>,
    #[serde(rename = "device")]
    pub devices: Vec<Device>,
}

#[derive(Default, Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct DeviceList {
    #[serde(rename = "device")]
    pub devices: Vec<Device>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Device {
    #[serde(rename = "deviceType")]
    pub device_type: String,
    #[serde(rename = "friendlyName", default)]
    pub friendly_name: String,
    #[serde(rename = "serviceList", default)]
    pub service_list: ServiceList,
    #[serde(rename = "deviceList", default)]
    pub device_list: DeviceList,
}

impl Device {
    /// This device's services, then its sub-devices' in document order.
    pub fn iter_services(&self) -> Box<dyn Iterator<Item = &Service> + '_> {
        Box::new(
            self.service_list.services.iter().chain(
                self.device_list
                    .devices
                    .iter()
                    .flat_map(|d| d.iter_services()),
            ),
        )
    }

    pub fn name(&self) -> &str {
        if self.friendly_name.is_empty() {
            return &self.device_type;
        }
        &self.friendly_name
    }
}

#[derive(Clone, Debug, Deserialize, Default, PartialEq, Eq)]
pub struct ServiceList {
    #[serde(rename = "service", default)]
    pub services: Vec<Service>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
pub struct Service {
    #[serde(rename = "serviceType")]
    pub service_type: String,
    #[serde(rename = "controlURL")]
    pub control_url: String,
    #[serde(rename = "SCPDURL")]
    pub scpd_url: String,
    #[serde(rename = "eventSubURL", default)]
    pub event_sub_url: Option<String>,
}

impl Service {
    fn maps_ports(&self) -> bool {
        PORT_MAPPING_SERVICE_TYPES
            .iter()
            .any(|t| t.eq_ignore_ascii_case(&self.service_type))
    }
}

impl RootDesc {
    /// The first port-mapping service anywhere in the description, as
    /// libtorrent `find_control_url` takes the first (or only) one in the
    /// router's listing, whatever the root device type (IGD:1 or IGD:2) and
    /// however deep the WANDevice / WANConnectionDevice nesting.
    pub fn port_mapping_service(&self) -> Option<&Service> {
        self.devices
            .iter()
            .flat_map(|d| d.iter_services())
            .find(|s| s.maps_ports())
    }
}

#[derive(Debug)]
pub struct UpnpDiscoverResponse {
    pub received_from: SocketAddr,
    pub location: Url,
}

/// What a search turned up: a device that answered, or why none did.
pub(crate) type Discovered = Result<UpnpDiscoverResponse, Unmapped>;

/// A host a real gateway never uses for its URLs (libtorrent
/// `invalid_upnp_host`): refusing it keeps a forged SSDP reply from pointing
/// the mapper somewhere else. A gateway names itself by address, so a name
/// is refused too: looking it up would let any device on the network have
/// Weaver ask DNS for a name it picks.
fn invalid_upnp_host(url: &Url) -> bool {
    let ip = match url.host() {
        Some(url::Host::Ipv4(ip)) => IpAddr::V4(ip),
        Some(url::Host::Ipv6(ip)) => IpAddr::V6(ip),
        Some(url::Host::Domain(_)) | None => return true,
    };
    let link_local = match ip {
        IpAddr::V4(ip) => ip.is_link_local(),
        IpAddr::V6(ip) => ip.is_unicast_link_local(),
    };
    ip.is_unspecified() || ip.is_loopback() || link_local || ip.is_multicast()
}

pub fn parse_upnp_discover_response(
    buf: &[u8],
    received_from: SocketAddr,
) -> anyhow::Result<UpnpDiscoverResponse> {
    let mut headers = [httparse::EMPTY_HEADER; 16];
    let mut resp = httparse::Response::new(&mut headers);
    resp.parse(buf).context("error parsing response")?;

    trace!(?resp, "parsed SSDP response");
    match resp.code {
        Some(200) => {}
        other => anyhow::bail!(UpnpFault::Code { code: other }),
    }
    let mut location = None;
    for header in resp.headers {
        if header.name.eq_ignore_ascii_case("location") {
            location =
                Some(std::str::from_utf8(header.value).context("bad utf-8 in location header")?)
        }
    }
    let location = location.context(UpnpFault::NoLocation)?;
    let location =
        Url::parse(location).with_context(|| format!("failed parsing location {location}"))?;
    // libtorrent `on_reply`: plain HTTP on a real port at a plausible host.
    if weaver_model::UrlScheme::of(location.scheme()) != weaver_model::UrlScheme::Http {
        bail!(UpnpFault::NotHttp { location });
    }
    if location.port_or_known_default() == Some(0) {
        bail!(UpnpFault::PortZero { location });
    }
    if invalid_upnp_host(&location) {
        bail!(UpnpFault::BadHost { location });
    }
    Ok(UpnpDiscoverResponse {
        location,
        received_from,
    })
}

/// A host SSDP socket: bound to `from` and sending its multicast out of
/// the interface holding it, whatever interface the host routes multicast
/// to.
pub(crate) fn host_ssdp_socket(from: Ipv4Addr) -> std::io::Result<tokio::net::UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_multicast_if_v4(&from)?;
    socket.bind(&SocketAddr::from((from, 0)).into())?;
    socket.set_nonblocking(true)?;
    tokio::net::UdpSocket::from_std(socket.into())
}

/// Search for root devices over `socket`, bound on the interface to
/// search, for `timeout`, sending each that answers to `tx`; returns how
/// many answered.
// How much of an SSDP answer that does not parse a log line carries.
const SSDP_RESPONSE_LOG_BYTES: usize = 256;

pub(crate) async fn discover_once(
    tx: &UnboundedSender<Discovered>,
    timeout: Duration,
    socket: &dyn DatagramSocket,
) -> anyhow::Result<usize> {
    let message = make_ssdp_search_request();
    socket
        .send_to(message.as_bytes(), SSDP_MULTICAST_IP)
        .await
        .with_context(|| format!("failed to send SSDP search request to {SSDP_MULTICAST_IP}"))?;

    let mut buffer = [0; 2048];

    let timeout = tokio::time::sleep(timeout);
    let mut timed_out = false;
    tokio::pin!(timeout);

    let mut discovered = 0;

    while !timed_out {
        tokio::select! {
            _ = &mut timeout, if !timed_out => {
                timed_out = true;
            }
            received = socket.recv_from(&mut buffer), if !timed_out => {
                let (len, addr) = match received {
                    Ok(received) => received,
                    // One datagram that could not be read: the next may be.
                    Err(e) if crate::core::net::is_datagram_error(&e) => {
                        debug!("receiving an SSDP response failed: {e:#}");
                        continue;
                    }
                    // Any other failure gives no more answers: the search
                    // ends with what it found.
                    Err(e) => {
                        debug!("the SSDP socket failed; ending the search: {e:#}");
                        break;
                    }
                };
                let response = &buffer[..len];
                match parse_upnp_discover_response(response, addr) {
                    Ok(r) => {
                        tx.send(Ok(r))?;
                        discovered += 1;
                    },
                    // Any device on the network may answer, as often as it
                    // likes: the line is throttled and carries only the
                    // start of the answer.
                    Err(e) => weaver_log_throttle::warn_throttled!(
                        every = Duration::from_secs(600),
                        %addr,
                        len,
                        response = ?BStr::new(&response[..len.min(SSDP_RESPONSE_LOG_BYTES)]),
                        "failed to parse SSDP response: {e:#}"
                    ),
                };
            },
        }
    }

    debug!("discovered {discovered} endpoints");
    Ok(discovered)
}

/// The text of the first element called `name`, whatever its namespace
/// prefix (libtorrent `find_error_code` / `find_ip_address`).
fn xml_element_text<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let mut rest = xml;
    while let Some(start) = rest.find('<') {
        rest = &rest[start + 1..];
        let end = rest.find('>')?;
        let tag = &rest[..end];
        rest = &rest[end + 1..];
        if tag.starts_with(['/', '?', '!']) || tag.ends_with('/') {
            continue;
        }
        let tag_name = tag.split_whitespace().next().unwrap_or_default();
        let local_name = tag_name.rsplit(':').next().unwrap_or(tag_name);
        if local_name == name {
            let text_end = rest.find('<').unwrap_or(rest.len());
            return Some(rest[..text_end].trim());
        }
    }
    None
}

/// The UPnP error code of a SOAP fault, if the body carries one.
fn soap_error_code(body: &str) -> Option<u32> {
    xml_element_text(body, "errorCode")?.parse().ok()
}

/// How a gateway refused a port mapping action.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// A SOAP fault with this UPnP error code.
    Upnp(u32),
    /// An HTTP error status with no SOAP fault.
    Http(StatusCode),
}

impl Refused {
    /// The gateway's refusal in `status` and `body`, if it refused.
    fn of(status: StatusCode, body: &str) -> Option<Self> {
        match soap_error_code(body) {
            Some(code) => Some(Self::Upnp(code)),
            None if !status.is_success() => Some(Self::Http(status)),
            None => None,
        }
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Upnp(code) => write!(f, "UPnP error {code}"),
            Self::Http(status) => write!(f, "HTTP {status}"),
        }
    }
}

/// Why a mapping stands unmapped, as its report carries it. What the gateway
/// or a socket failed with is shared, so a cause copies; two are the same
/// when they say the same.
#[derive(Clone, Debug, thiserror::Error)]
pub enum Unmapped {
    /// The gateway refused it past the most tries.
    #[error("gave up")]
    GaveUp,
    /// The gateway refused it.
    #[error("{0}")]
    Refused(Refused),
    /// The gateway was not reached, or its answer not read.
    #[error("{0:#}")]
    Gateway(Arc<anyhow::Error>),
    /// A search found no device.
    #[error("no UPnP device answered the search")]
    NoAnswer,
    /// A search did not run.
    #[error("{0:#}")]
    Search(Arc<anyhow::Error>),
    /// There is nowhere to search from.
    #[error("{0}")]
    NoSearch(NoSearch),
    /// The device found did not open.
    #[error("{0:#}")]
    Unopened(Arc<anyhow::Error>),
    /// The gateway answered none of a NAT-PMP or PCP request's sends.
    #[error("the gateway never answered")]
    NoReply,
    /// The gateway answered a NAT-PMP or PCP request with a refusal.
    #[error("{0}")]
    Answered(PcpResult),
    /// There is no gateway to ask over NAT-PMP or PCP.
    #[error("{0}")]
    NoGateway(GatewayFault),
    /// The gateway at the far end of a tunnel forwarded none.
    #[error("{0}")]
    Tunnel(PortMapFault),
}

impl PartialEq for Unmapped {
    fn eq(&self, other: &Self) -> bool {
        self.to_string() == other.to_string()
    }
}

impl Eq for Unmapped {}

/// Why there is nowhere on the route to search for a gateway from.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum NoSearch {
    /// The route has no interface to search on.
    #[error("{0}")]
    Interface(RouteFault),
    /// The route's interface is a point-to-point link.
    #[error(
        "the route's interface {interface} is a point-to-point link: no network on it to search for a UPnP gateway"
    )]
    PointToPoint { interface: String },
    /// The route's interface has an IPv6 address; SSDP searches over IPv4.
    #[error("SSDP searches over IPv4 only, not from {0}")]
    Ipv6(Ipv6Addr),
}

pub struct UpnpPortForwarderOptions {
    /// libtorrent `upnp_lease_duration`.
    pub lease_duration: Duration,
    pub discover_interval: Duration,
    pub discover_timeout: Duration,
    /// `NewPortMappingDescription`; libtorrent sends its user agent.
    pub description: String,
}

impl Default for UpnpPortForwarderOptions {
    fn default() -> Self {
        Self {
            discover_interval: Duration::from_secs(60),
            discover_timeout: Duration::from_secs(10),
            lease_duration: Duration::from_secs(3600),
            description: crate::client_name_and_version().to_owned(),
        }
    }
}

/// A gateway's port-mapping service once its description is read
/// (libtorrent `upnp::rootdevice`).
struct Gateway {
    control_url: Url,
    service_type: String,
    local_ip: IpAddr,
    /// Cleared by error 725, the gateway takes only permanent mappings
    /// (libtorrent `rootdevice::use_lease_duration`).
    use_lease_duration: bool,
    external_ip: Option<IpAddr>,
}

/// One mapping on one gateway (libtorrent `upnp::mapping_t`).
struct GatewayMapping {
    request: PortMapRequest,
    /// The port asked of the gateway: the requested one until a conflict
    /// moves it.
    external_port: u16,
    failcount: u32,
    /// When to (re)send `AddPortMapping`; `None` for a permanent, failed or
    /// given-up mapping.
    next_add: Option<Instant>,
    /// The external port the gateway last granted: what closing removes.
    granted: Option<u16>,
}

impl GatewayMapping {
    fn new(request: PortMapRequest) -> Self {
        Self {
            request,
            external_port: request.external_port,
            failcount: 0,
            next_add: Some(Instant::now()),
            granted: None,
        }
    }
}

pub struct UpnpPortForwarder {
    mappings: Vec<PortMapRequest>,
    opts: UpnpPortForwarderOptions,
    /// The address on the route's interface the search goes out from, or
    /// why there is none to search from.
    search_from: Result<Ipv4Addr, NoSearch>,
    client: Client,
    /// The session's clients, which give the socket each search goes out on.
    clients: std::sync::Arc<dyn HttpClients>,
}

/// Where to search for a gateway on the route's interface: a
/// point-to-point link has no network behind it to search.
fn search_from(interface: &RouteInterface) -> Result<Ipv4Addr, NoSearch> {
    if interface.point_to_point {
        return Err(NoSearch::PointToPoint {
            interface: interface.name.clone(),
        });
    }
    match interface.ip {
        IpAddr::V4(ip) => Ok(ip),
        IpAddr::V6(ip) => Err(NoSearch::Ipv6(ip)),
    }
}

impl UpnpPortForwarder {
    /// A forwarder searching from `interface`, the route's interface, or
    /// failing every mapping for why there is none.
    pub fn new(
        mappings: Vec<PortMapRequest>,
        opts: Option<UpnpPortForwarderOptions>,
        interface: Result<RouteInterface, RouteFault>,
        clients: std::sync::Arc<dyn HttpClients>,
    ) -> anyhow::Result<Self> {
        if mappings.is_empty() {
            bail!(UpnpFault::NoPorts)
        }
        // The gateway is on the local network: never reach it through a proxy.
        let client = clients
            .client(None, &ClientShape::GATEWAY)
            .context("error building the UPnP HTTP client")?;
        Ok(Self {
            mappings,
            opts: opts.unwrap_or_default(),
            search_from: interface
                .map_err(NoSearch::Interface)
                .and_then(|i| search_from(&i)),
            client,
            clients,
        })
    }

    async fn discovery(&self, tx: UnboundedSender<Discovered>) {
        let mut discover_interval = tokio::time::interval(self.opts.discover_interval);
        discover_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            discover_interval.tick().await;
            let none = match &self.search_from {
                Ok(from) => match self.search(&tx, *from).await {
                    Ok(0) => Unmapped::NoAnswer,
                    Ok(_) => continue,
                    Err(e) => {
                        debug!("failed to run SSDP/UPNP discovery: {e:#}");
                        Unmapped::Search(Arc::new(e))
                    }
                },
                Err(none) => Unmapped::NoSearch(none.clone()),
            };
            if tx.send(Err(none)).is_err() {
                return;
            }
        }
    }

    /// One search from `from`, over the socket the session's clients give.
    async fn search(
        &self,
        tx: &UnboundedSender<Discovered>,
        from: Ipv4Addr,
    ) -> anyhow::Result<usize> {
        let socket = self
            .clients
            .ssdp_socket(from)
            .await
            .with_context(|| format!("error binding the SSDP socket to {from}"))?;
        discover_once(tx, self.opts.discover_timeout, socket.as_ref()).await
    }

    fn report(
        &self,
        reports: &PortMapReports,
        gateway: &Gateway,
        mapping: &GatewayMapping,
        result: Result<(), &Unmapped>,
    ) {
        match result {
            Ok(()) => reports.send(
                mapping.request,
                Some(mapping.external_port),
                gateway.external_ip,
                None,
            ),
            Err(e) => reports.failed(mapping.request, e.clone()),
        }
    }

    /// POST one SOAP action to the gateway (libtorrent `upnp::post`).
    async fn soap(
        &self,
        gateway: &Gateway,
        action: SoapAction,
        arguments: &str,
    ) -> anyhow::Result<(StatusCode, String)> {
        let namespace = &gateway.service_type;
        let body = format!(
            "<?xml version=\"1.0\"?>\n\
             <s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" \
             s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\">\
             <s:Body><u:{action} xmlns:u=\"{namespace}\">{arguments}</u:{action}></s:Body>\
             </s:Envelope>"
        );
        let response = self
            .client
            .post(gateway.control_url.clone())
            .header("Content-Type", "text/xml; charset=\"utf-8\"")
            .header("SOAPAction", format!("\"{namespace}#{action}\""))
            .timeout(SOAP_TIMEOUT)
            .body(body)
            .send()
            .await
            .with_context(|| format!("error sending {action}"))?;
        let status = response.status();
        let text = read_body(response)
            .await
            .with_context(|| format!("error reading the {action} response"))?;
        trace!(%status, text, %action, "SOAP response");
        Ok((status, text))
    }

    /// Read the gateway's description and find its port-mapping service
    /// (libtorrent `on_upnp_xml`), then ask for its external address
    /// (`get_ip_address` / `on_upnp_get_ip_address_response`).
    async fn open_gateway(&self, found: &UpnpDiscoverResponse) -> anyhow::Result<Gateway> {
        let response = self
            .client
            .get(found.location.clone())
            .timeout(DESCRIPTION_TIMEOUT)
            .send()
            .await
            .context("failed to fetch the device description")?;
        if response.status() != StatusCode::OK {
            bail!(UpnpFault::Description {
                status: response.status()
            });
        }
        let text = read_body(response)
            .await
            .context("failed to read the device description")?;
        trace!(location = %found.location, text, "device description");
        let desc: RootDesc =
            quick_xml::de::from_str(&text).context("failed to parse the device description")?;
        let service = desc.port_mapping_service().context(UpnpFault::NoService)?;
        let base = match desc.url_base.as_deref() {
            Some(base) => Url::parse(base).context("bad URLBase")?,
            None => found.location.clone(),
        };
        let control_url = base.join(&service.control_url).context("bad control URL")?;
        // The description is untrusted, like the SSDP reply: its control URL
        // must stay on the host that served it.
        if control_url.host() != found.location.host() {
            bail!(UpnpFault::ControlElsewhere {
                control: control_url,
                device: found.location.clone(),
            });
        }
        let nics = NetworkInterface::show().context("error listing network interfaces")?;
        let from = self.search_from.as_ref().ok().copied();
        let local_ip = internal_client(from, found.received_from, &nics).with_context(|| {
            format!(
                "can't determine local IP relative to {}",
                found.received_from
            )
        })?;
        let mut gateway = Gateway {
            control_url,
            service_type: service.service_type.clone(),
            local_ip,
            use_lease_duration: true,
            external_ip: None,
        };
        // A gateway that does not say its address still maps ports.
        match self.soap(&gateway, SoapAction::ExternalAddress, "").await {
            Ok((status, body)) if status.is_success() => {
                gateway.external_ip =
                    xml_element_text(&body, "NewExternalIPAddress").and_then(|ip| ip.parse().ok());
                debug!(external_ip = ?gateway.external_ip, "gateway external address");
            }
            Ok((status, body)) => {
                debug!(%status, code = ?soap_error_code(&body), "error getting the external address")
            }
            Err(e) => debug!("error getting the external address: {e:#}"),
        }
        Ok(gateway)
    }

    /// Send `AddPortMapping` until the gateway takes it or gives a final
    /// answer (libtorrent `update_map` / `create_port_mapping` /
    /// `on_upnp_map_response`). An error reaching the gateway at all fails
    /// the gateway, as libtorrent disables the device.
    async fn add_port_mapping(
        &self,
        gateway: &mut Gateway,
        mapping: &mut GatewayMapping,
        reports: &PortMapReports,
    ) -> anyhow::Result<()> {
        mapping.next_add = None;
        loop {
            if mapping.failcount > MAX_FAILCOUNT {
                self.report(reports, gateway, mapping, Err(&Unmapped::GaveUp));
                return Ok(());
            }
            let lease = if gateway.use_lease_duration {
                self.opts.lease_duration
            } else {
                Duration::ZERO
            };
            let arguments = format!(
                "<NewRemoteHost></NewRemoteHost>\
                 <NewExternalPort>{}</NewExternalPort>\
                 <NewProtocol>{}</NewProtocol>\
                 <NewInternalPort>{}</NewInternalPort>\
                 <NewInternalClient>{}</NewInternalClient>\
                 <NewEnabled>1</NewEnabled>\
                 <NewPortMappingDescription>{}</NewPortMappingDescription>\
                 <NewLeaseDuration>{}</NewLeaseDuration>",
                mapping.external_port,
                mapping.request.protocol.upnp_name(),
                mapping.request.local_port,
                gateway.local_ip,
                self.opts.description,
                lease.as_secs(),
            );
            let (status, body) = match self.soap(gateway, SoapAction::AddMapping, &arguments).await
            {
                Ok(r) => r,
                Err(e) => {
                    let unmapped = Unmapped::Gateway(Arc::new(e));
                    self.report(reports, gateway, mapping, Err(&unmapped));
                    return Err(unmapped.into());
                }
            };
            match Refused::of(status, &body) {
                // The gateway takes only permanent leases.
                Some(Refused::Upnp(725)) => {
                    gateway.use_lease_duration = false;
                    mapping.failcount += 1;
                }
                // Another client holds the external port (some gateways say
                // 501 for it): ask for a random one.
                Some(Refused::Upnp(718 | 501)) if mapping.failcount < MAX_PORT_CONFLICTS => {
                    use rand::RngExt;
                    mapping.external_port =
                        40000 + crate::random::system().random_range(0..10000u16);
                    mapping.failcount += 1;
                }
                Some(refused) => {
                    let unmapped = Unmapped::Refused(refused);
                    self.report(reports, gateway, mapping, Err(&unmapped));
                    return Ok(());
                }
                None => {
                    debug!(
                        protocol = ?mapping.request.protocol,
                        external_port = mapping.external_port,
                        "port mapped"
                    );
                    mapping.failcount = 0;
                    mapping.granted = Some(mapping.external_port);
                    // libtorrent `on_upnp_map_response`: renew at three
                    // quarters of the lease; a permanent mapping stays.
                    if !lease.is_zero() {
                        mapping.next_add = Some(Instant::now() + lease * 3 / 4);
                    }
                    self.report(reports, gateway, mapping, Ok(()));
                    return Ok(());
                }
            }
        }
    }

    /// Add every mapping that is due (libtorrent `on_expire`).
    async fn add_due_mappings(
        &self,
        gateway: &mut Gateway,
        mappings: &mut [GatewayMapping],
        reports: &PortMapReports,
    ) -> anyhow::Result<()> {
        let now = Instant::now();
        for mapping in mappings {
            if mapping.next_add.is_some_and(|t| t <= now) {
                self.add_port_mapping(gateway, mapping, reports).await?;
            }
        }
        Ok(())
    }

    /// Remove every mapping the gateway granted (libtorrent `upnp::close`,
    /// `delete_port_mapping`, `on_upnp_unmap_response`) and report each
    /// gone, with the gateway's error if it refused; one whose last renewal
    /// failed is removed and stays reported failed.
    async fn delete_port_mappings(
        &self,
        gateway: &Gateway,
        mappings: &mut [GatewayMapping],
        reports: &PortMapReports,
    ) {
        for mapping in mappings {
            let Some(external_port) = mapping.granted.take() else {
                continue;
            };
            let arguments = format!(
                "<NewRemoteHost></NewRemoteHost>\
                 <NewExternalPort>{}</NewExternalPort>\
                 <NewProtocol>{}</NewProtocol>",
                external_port,
                mapping.request.protocol.upnp_name(),
            );
            let error = match self
                .soap(gateway, SoapAction::DeleteMapping, &arguments)
                .await
            {
                Ok((status, body)) => Refused::of(status, &body).map(Unmapped::Refused),
                Err(e) => Some(Unmapped::Gateway(Arc::new(e))),
            };
            debug!(
                protocol = ?mapping.request.protocol,
                external_port,
                error = ?error.as_ref().map(ToString::to_string),
                "port mapping removed"
            );
            reports.removed(mapping.request, error);
        }
    }

    /// Map every port on one gateway and keep the mappings renewed until
    /// cancelled, then remove them.
    async fn manage_gateway(
        &self,
        mut gateway: Gateway,
        cancel: &CancellationToken,
        reports: &PortMapReports,
    ) -> anyhow::Result<()> {
        debug!(control_url = %gateway.control_url, service = gateway.service_type, "found port mapping service");
        let mut mappings: Vec<GatewayMapping> = self
            .mappings
            .iter()
            .copied()
            .map(GatewayMapping::new)
            .collect();
        loop {
            tokio::select! {
                r = self.add_due_mappings(&mut gateway, &mut mappings, reports) => r?,
                _ = cancel.cancelled() => break,
            }
            let next_add = mappings.iter().filter_map(|m| m.next_add).min();
            let renew = match next_add {
                Some(t) => tokio::time::sleep_until(t).left_future(),
                None => futures::future::pending::<()>().right_future(),
            };
            tokio::select! {
                _ = renew => {},
                _ = cancel.cancelled() => break,
            }
        }
        self.delete_port_mappings(&gateway, &mut mappings, reports)
            .await;
        Ok(())
    }

    /// Every mapping failed for `error`.
    fn report_unmapped(&self, reports: &PortMapReports, error: &Unmapped) {
        for request in &self.mappings {
            reports.failed(*request, error.clone());
        }
    }

    /// Manage every gateway discovery finds until cancelled. A device that
    /// fails is forgotten, so a later discovery tries it afresh. While no
    /// gateway is managed or being opened, a search that found none, or a
    /// device that would not open, fails every mapping with its reason.
    async fn run_gateways(
        &self,
        mut found: UnboundedReceiver<Discovered>,
        cancel: CancellationToken,
        events: PortMapEvents,
    ) -> anyhow::Result<()> {
        let reports = PortMapReports::new(PortMapper::transport(self), events);
        let mut known = HashSet::<Url>::new();
        let mut opening = FuturesUnordered::new();
        let mut gateways = FuturesUnordered::new();
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                Some(discovered) = found.recv() => match discovered {
                    Ok(response) => {
                        if known.contains(&response.location) || known.len() >= MAX_GATEWAYS {
                            continue;
                        }
                        let location = response.location.clone();
                        known.insert(location.clone());
                        let span = debug_span!("upnp_gateway", location = %location);
                        opening.push(async move {
                            let r = self.open_gateway(&response).await;
                            (location, r)
                        }.instrument(span));
                    }
                    Err(none) => {
                        if opening.is_empty() && gateways.is_empty() {
                            self.report_unmapped(&reports, &none);
                        }
                    }
                },
                Some((location, r)) = opening.next(), if !opening.is_empty() => match r {
                    Ok(gateway) => {
                        let span = debug_span!("upnp_gateway", location = %location);
                        let (cancel, reports) = (&cancel, &reports);
                        gateways.push(async move {
                            let r = self.manage_gateway(gateway, cancel, reports).await;
                            (location, r)
                        }.instrument(span));
                    }
                    Err(e) => {
                        debug!(%location, "UPnP device did not open: {e:#}");
                        known.remove(&location);
                        if opening.is_empty() && gateways.is_empty() {
                            self.report_unmapped(&reports, &Unmapped::Unopened(Arc::new(e)));
                        }
                    }
                },
                Some((location, r)) = gateways.next(), if !gateways.is_empty() => {
                    if let Err(e) = r {
                        debug!(%location, "UPnP gateway failed: {e:#}");
                    }
                    known.remove(&location);
                },
            }
        }
        while gateways.next().await.is_some() {}
        Ok(())
    }

    /// Discover gateways and keep the ports mapped on each until cancelled,
    /// then remove them.
    pub async fn run(self, cancel: CancellationToken, events: PortMapEvents) -> anyhow::Result<()> {
        let (found_tx, found_rx) = unbounded_channel();
        tokio::select! {
            r = self.run_gateways(found_rx, cancel.clone(), events) => r,
            _ = self.discovery(found_tx) => Ok(()),
        }
    }
}

impl PortMapper for UpnpPortForwarder {
    fn transport(&self) -> PortmapTransport {
        PortmapTransport::Upnp
    }

    fn task_name(&self) -> &'static str {
        "upnp_forward"
    }

    fn run(
        self: Box<Self>,
        cancel: CancellationToken,
        events: PortMapEvents,
    ) -> futures::future::BoxFuture<'static, anyhow::Result<()>> {
        UpnpPortForwarder::run(*self, cancel, events).boxed()
    }
}

/// Why a gateway was not found, or what it answered not taken.
#[derive(Debug, thiserror::Error)]
enum UpnpFault {
    #[error("the body is longer than {MAX_RESPONSE_BODY} bytes")]
    BodyTooLong,
    #[error("couldn't find a local ip address")]
    NoLocalAddress,
    #[error("missing location header")]
    NoLocation,
    #[error("empty ports")]
    NoPorts,
    #[error("no port mapping service in the device description")]
    NoService,
    #[error("bad response code {code:?}, expected 200")]
    Code { code: Option<u16> },
    #[error("unsupported protocol in location {location}")]
    NotHttp { location: Url },
    #[error("location {location} has port 0")]
    PortZero { location: Url },
    #[error("location {location} names an address no gateway uses")]
    BadHost { location: Url },
    #[error("device description answered {status}")]
    Description { status: StatusCode },
    #[error("control URL {control} is not on the device at {device}")]
    ControlElsewhere { control: Url, device: Url },
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        net::{IpAddr, SocketAddr},
        sync::Arc,
        time::Duration,
    };

    use quick_xml::de::from_str;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    };
    use tokio_util::sync::CancellationToken;
    use url::Url;

    use super::{
        Device, DeviceList, Discovered, MAX_RESPONSE_BODY, NoSearch, PortMapRequest, PortMapped,
        PortmapProtocol, PortmapTransport, Refused, RootDesc, Service, ServiceList, Unmapped,
        UpnpDiscoverResponse, UpnpPortForwarder, UpnpPortForwarderOptions,
        parse_upnp_discover_response, search_from, xml_element_text,
    };
    use crate::route_interface::{RouteFault, RouteInterface};
    use crate::test_support::Loopback;

    // A gateway inside a tunnel gives the tunnel's own address as its
    // external one: it is told as the gateway said it, and is no public
    // address of ours.
    #[test]
    fn a_gateways_private_address_is_no_public_one() {
        let told = |ip: &str| PortMapped {
            transport: PortmapTransport::NatPmp,
            protocol: PortmapProtocol::Tcp,
            local_port: 40_001,
            external_port: Some(40_001),
            external_ip: Some(ip.parse().unwrap()),
            error: None,
        };
        for private in [
            "10.2.0.2",
            "192.168.1.1",
            "100.64.0.9",
            "127.0.0.1",
            "0.0.0.0",
            "fe80::1",
        ] {
            let report = told(private);
            assert_eq!(report.external_ip, Some(private.parse().unwrap()));
            assert_eq!(report.public_ip(), None, "{private}");
        }
        for public in ["203.0.113.7", "2001:db8::7"] {
            assert_eq!(told(public).public_ip(), Some(public.parse().unwrap()));
        }
    }

    /// The loopback interface, as the route's interface.
    fn loopback() -> RouteInterface {
        RouteInterface {
            name: "lo".into(),
            ip: std::net::Ipv4Addr::LOCALHOST.into(),
            point_to_point: false,
        }
    }

    /// Keeps the paused clock from moving on its own while a test waits on
    /// loopback I/O: tokio does not auto-advance while a blocking task runs,
    /// so time moves only when the test calls `tokio::time::advance`.
    pub(crate) struct ClockHold(#[allow(dead_code)] std::sync::mpsc::Sender<()>);

    pub(crate) fn hold_clock() -> ClockHold {
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || {
            let _ = rx.recv();
        });
        ClockHold(tx)
    }

    #[test]
    fn test_parse_root_desc() {
        let actual = from_str::<RootDesc>(include_str!("../resources/test/devices-0.xml")).unwrap();
        let expected = RootDesc {
            url_base: None,
            devices: vec![Device {
                device_type: "urn:schemas-upnp-org:device:InternetGatewayDevice:1".into(),
                friendly_name: "ARRIS TG3492LG".into(),
                service_list: ServiceList {
                    services: vec![Service {
                        service_type: "urn:schemas-upnp-org:service:Layer3Forwarding:1".into(),
                        control_url: "/upnp/control/Layer3Forwarding".into(),
                        scpd_url: "/Layer3ForwardingSCPD.xml".into(),
                        event_sub_url: Some("/upnp/event/Layer3Forwarding".into()),
                    }],
                },
                device_list: DeviceList {
                    devices: vec![Device {
                        device_type: "urn:schemas-upnp-org:device:WANDevice:1".into(),
                        friendly_name: "WANDevice:1".into(),
                        service_list: ServiceList {
                            services: vec![Service {
                                service_type:
                                    "urn:schemas-upnp-org:service:WANCommonInterfaceConfig:1".into(),
                                control_url: "/upnp/control/WANCommonInterfaceConfig0".into(),
                                scpd_url: "/WANCommonInterfaceConfigSCPD.xml".into(),
                                event_sub_url: Some("/upnp/event/WANCommonInterfaceConfig0".into()),
                            }],
                        },
                        device_list: DeviceList {
                            devices: vec![Device {
                                device_type: "urn:schemas-upnp-org:device:WANConnectionDevice:1"
                                    .into(),
                                friendly_name: "WANConnectionDevice:1".into(),
                                service_list: ServiceList {
                                    services: vec![Service {
                                        service_type:
                                            "urn:schemas-upnp-org:service:WANIPConnection:1".into(),
                                        control_url: "/upnp/control/WANIPConnection0".into(),
                                        scpd_url: "/WANIPConnectionServiceSCPD.xml".into(),
                                        event_sub_url: Some("/upnp/event/WANIPConnection0".into()),
                                    }],
                                },
                                device_list: DeviceList { devices: vec![] },
                            }],
                        },
                    }],
                },
            }],
        };
        assert_eq!(actual, expected);
        assert_eq!(
            actual.port_mapping_service().unwrap().control_url,
            "/upnp/control/WANIPConnection0"
        );
    }

    /// A root description of `root_type` whose WANConnectionDevice offers
    /// `service_type` at `/ctl`, behind a service that maps nothing.
    fn gateway_description(root_type: &str, service_type: &str, url_base: &str) -> String {
        format!(
            r#"<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <specVersion><major>1</major><minor>0</minor></specVersion>
  {url_base}
  <device>
    <deviceType>urn:schemas-upnp-org:device:{root_type}</deviceType>
    <friendlyName>Test gateway</friendlyName>
    <serviceList>
      <service>
        <serviceType>urn:schemas-upnp-org:service:Layer3Forwarding:1</serviceType>
        <controlURL>/l3f</controlURL>
        <SCPDURL>/l3f.xml</SCPDURL>
      </service>
    </serviceList>
    <deviceList>
      <device>
        <deviceType>urn:schemas-upnp-org:device:WANDevice:1</deviceType>
        <serviceList>
          <service>
            <serviceType>urn:schemas-upnp-org:service:WANCommonInterfaceConfig:1</serviceType>
            <controlURL>/wcic</controlURL>
            <SCPDURL>/wcic.xml</SCPDURL>
          </service>
        </serviceList>
        <deviceList>
          <device>
            <deviceType>urn:schemas-upnp-org:device:WANConnectionDevice:1</deviceType>
            <serviceList>
              <service>
                <serviceType>{service_type}</serviceType>
                <controlURL>/ctl</controlURL>
                <SCPDURL>/scpd.xml</SCPDURL>
              </service>
            </serviceList>
          </device>
        </deviceList>
      </device>
    </deviceList>
  </device>
</root>"#
        )
    }

    /// One SOAP call the mock gateway received.
    #[derive(Debug)]
    pub(crate) struct SoapCall {
        pub soap_action: String,
        pub body: String,
    }

    impl SoapCall {
        fn action(&self) -> &str {
            self.soap_action
                .trim_matches('"')
                .rsplit('#')
                .next()
                .unwrap()
        }

        fn arg(&self, name: &str) -> &str {
            xml_element_text(&self.body, name).unwrap()
        }
    }

    type Answer = Arc<dyn Fn(&SoapCall) -> (u16, String) + Send + Sync>;

    fn ok(body: &str) -> (u16, String) {
        (200, body.to_owned())
    }

    fn fault(code: u32) -> (u16, String) {
        (
            500,
            format!(
                "<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body><s:Fault>\
                 <faultcode>s:Client</faultcode><faultstring>UPnPError</faultstring><detail>\
                 <UPnPError xmlns=\"urn:schemas-upnp-org:control-1-0\"><errorCode>{code}</errorCode>\
                 <errorDescription>error</errorDescription></UPnPError></detail></s:Fault></s:Body></s:Envelope>"
            ),
        )
    }

    fn external_ip_answer() -> (u16, String) {
        ok("<s:Envelope><s:Body><u:GetExternalIPAddressResponse>\
            <NewExternalIPAddress>203.0.113.7</NewExternalIPAddress>\
            </u:GetExternalIPAddressResponse></s:Body></s:Envelope>")
    }

    /// An IGD on 127.0.0.1 serving `description` at `/desc.xml` and
    /// answering SOAP calls at `/ctl` with `answer`; every call is reported.
    async fn mock_gateway(
        description: impl Fn(SocketAddr) -> String + Send + 'static,
        answer: Answer,
    ) -> (Url, UnboundedReceiver<SoapCall>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let description = description(addr);
        let (calls_tx, calls_rx) = unbounded_channel();
        tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let (head_len, path, soap_action, content_length) = loop {
                    let mut chunk = [0u8; 4096];
                    let n = stream.read(&mut chunk).await.unwrap();
                    assert!(n > 0, "client closed before a full request");
                    buf.extend_from_slice(&chunk[..n]);
                    let mut headers = [httparse::EMPTY_HEADER; 32];
                    let mut req = httparse::Request::new(&mut headers);
                    if let httparse::Status::Complete(len) = req.parse(&buf).unwrap() {
                        let header = |name: &str| {
                            req.headers
                                .iter()
                                .find(|h| h.name.eq_ignore_ascii_case(name))
                                .map(|h| String::from_utf8(h.value.to_vec()).unwrap())
                        };
                        let content_length = header("content-length")
                            .map(|l| l.parse::<usize>().unwrap())
                            .unwrap_or(0);
                        break (
                            len,
                            req.path.unwrap().to_owned(),
                            header("soapaction").unwrap_or_default(),
                            content_length,
                        );
                    }
                };
                while buf.len() < head_len + content_length {
                    let mut chunk = [0u8; 4096];
                    let n = stream.read(&mut chunk).await.unwrap();
                    assert!(n > 0, "client closed before a full body");
                    buf.extend_from_slice(&chunk[..n]);
                }
                let body = String::from_utf8(buf[head_len..].to_vec()).unwrap();
                let (status, reply) = if path == "/desc.xml" {
                    (200, description.clone())
                } else {
                    assert_eq!(path, "/ctl");
                    let call = SoapCall { soap_action, body };
                    let reply = answer(&call);
                    calls_tx.send(call).unwrap();
                    reply
                };
                let response = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: text/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
                    reply.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
        });
        let location = Url::parse(&format!("http://{addr}/desc.xml")).unwrap();
        (location, calls_rx)
    }

    struct Running {
        cancel: CancellationToken,
        /// What the test has discovery find.
        found: UnboundedSender<Discovered>,
        events: UnboundedReceiver<PortMapped>,
        task: tokio::task::JoinHandle<anyhow::Result<()>>,
    }

    /// The device at `location`, as SSDP would find it there.
    fn found_at(location: Url) -> Discovered {
        let received_from = SocketAddr::new(location.host_str().unwrap().parse().unwrap(), 1900);
        Ok(UpnpDiscoverResponse {
            received_from,
            location,
        })
    }

    /// Run a forwarder that finds what the test sends to `found`.
    fn start_forwarder(mappings: Vec<PortMapRequest>) -> Running {
        let forwarder = UpnpPortForwarder::new(
            mappings,
            Some(UpnpPortForwarderOptions::default()),
            Ok(loopback()),
            Arc::new(Loopback::default()),
        )
        .unwrap();
        let (found, found_rx) = unbounded_channel();
        let cancel = CancellationToken::new();
        let (events_tx, events) = unbounded_channel();
        let task = tokio::spawn({
            let cancel = cancel.clone();
            async move { forwarder.run_gateways(found_rx, cancel, events_tx).await }
        });
        Running {
            cancel,
            found,
            events,
            task,
        }
    }

    /// Run a forwarder against the gateway at `location`, as if SSDP had
    /// found it there.
    fn run_forwarder(location: Url, mappings: Vec<PortMapRequest>) -> Running {
        let running = start_forwarder(mappings);
        running.found.send(found_at(location)).unwrap();
        running
    }

    /// A cause that says `text`: a report equals another by its words.
    fn saying(text: &str) -> Unmapped {
        Unmapped::Gateway(Arc::new(anyhow::Error::msg(text.to_owned())))
    }

    fn unmapped(protocol: PortmapProtocol, error: &str) -> PortMapped {
        PortMapped {
            transport: PortmapTransport::Upnp,
            protocol,
            local_port: 6881,
            external_port: None,
            external_ip: None,
            error: Some(saying(error)),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_search_that_finds_no_gateway_fails_each_mapping_once_until_a_gateway_maps_it() {
        let _hold = hold_clock();
        let mut running = start_forwarder(tcp_and_udp(6881));

        // Two searches find nothing: only the first is reported.
        for _ in 0..2 {
            running.found.send(Err(Unmapped::NoAnswer)).unwrap();
        }
        for protocol in [PortmapProtocol::Tcp, PortmapProtocol::Udp] {
            assert_eq!(
                running.events.recv().await.unwrap(),
                unmapped(protocol, "no UPnP device answered the search")
            );
        }

        // A later search finds a gateway: its mappings are the next reports.
        let (location, mut calls) = mock_gateway(
            |_| {
                gateway_description(
                    "InternetGatewayDevice:1",
                    "urn:schemas-upnp-org:service:WANIPConnection:1",
                    "",
                )
            },
            Arc::new(|call: &SoapCall| match call.action() {
                "GetExternalIPAddress" => external_ip_answer(),
                _ => ok(""),
            }),
        )
        .await;
        running.found.send(found_at(location)).unwrap();
        for protocol in [PortmapProtocol::Tcp, PortmapProtocol::Udp] {
            assert_eq!(
                running.events.recv().await.unwrap(),
                mapped(protocol, 6881, 6881)
            );
        }

        for action in ["GetExternalIPAddress", "AddPortMapping", "AddPortMapping"] {
            assert_eq!(calls.recv().await.unwrap().action(), action);
        }

        // While a gateway is managed, a search that finds none says nothing
        // of the mappings it holds, and renewals the gateway grants as
        // before report nothing new: the removals are the next reports.
        running.found.send(Err(Unmapped::NoAnswer)).unwrap();
        tokio::time::advance(Duration::from_secs(2700)).await;
        for _ in 0..2 {
            assert_eq!(calls.recv().await.unwrap().action(), "AddPortMapping");
        }
        running.cancel.cancel();
        for protocol in [PortmapProtocol::Tcp, PortmapProtocol::Udp] {
            assert_eq!(
                running.events.recv().await.unwrap(),
                PortMapped {
                    external_port: None,
                    external_ip: None,
                    ..mapped(protocol, 6881, 6881)
                }
            );
        }
        running.task.await.unwrap().unwrap();
        assert!(running.events.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_device_that_maps_no_ports_fails_each_mapping_with_its_reason() {
        let _hold = hold_clock();
        let (location, _calls) = mock_gateway(
            |_| {
                gateway_description(
                    "MediaRenderer:1",
                    "urn:schemas-upnp-org:service:RenderingControl:1",
                    "",
                )
            },
            Arc::new(|_: &SoapCall| ok("")),
        )
        .await;
        let mut running = run_forwarder(location, tcp_and_udp(6881));

        for protocol in [PortmapProtocol::Tcp, PortmapProtocol::Udp] {
            assert_eq!(
                running.events.recv().await.unwrap(),
                unmapped(
                    protocol,
                    "no port mapping service in the device description"
                )
            );
        }
        running.cancel.cancel();
        running.task.await.unwrap().unwrap();
    }

    fn tcp_and_udp(port: u16) -> Vec<PortMapRequest> {
        [PortmapProtocol::Tcp, PortmapProtocol::Udp]
            .into_iter()
            .map(|protocol| PortMapRequest {
                protocol,
                local_port: port,
                external_port: port,
            })
            .collect()
    }

    fn mapped(protocol: PortmapProtocol, port: u16, external_port: u16) -> PortMapped {
        PortMapped {
            transport: PortmapTransport::Upnp,
            protocol,
            local_port: port,
            external_port: Some(external_port),
            external_ip: Some("203.0.113.7".parse().unwrap()),
            error: None,
        }
    }

    #[test]
    fn a_reply_locating_a_device_at_an_address_no_gateway_uses_is_refused() {
        let from: SocketAddr = "192.168.1.1:1900".parse().unwrap();
        let reply = |location: &str| {
            format!("HTTP/1.1 200 OK\r\nST: upnp:rootdevice\r\nLOCATION: {location}\r\n\r\n")
        };
        let found = parse_upnp_discover_response(
            reply("http://192.168.1.1:5000/rootDesc.xml").as_bytes(),
            from,
        )
        .unwrap();
        assert_eq!(
            found.location.as_str(),
            "http://192.168.1.1:5000/rootDesc.xml"
        );
        for bad in [
            "http://127.0.0.1:5000/rootDesc.xml",
            "http://169.254.1.1:5000/rootDesc.xml",
            "http://239.255.255.250:5000/rootDesc.xml",
            "http://0.0.0.0:5000/rootDesc.xml",
            "https://192.168.1.1:5000/rootDesc.xml",
            "http://gateway.lan:5000/rootDesc.xml",
            "http://router:5000/rootDesc.xml",
        ] {
            assert!(
                parse_upnp_discover_response(reply(bad).as_bytes(), from).is_err(),
                "{bad} accepted"
            );
        }
    }

    // A mapping is described to the gateway as the forwarder was told to
    // describe it: the client its session names itself as.
    #[tokio::test(start_paused = true)]
    async fn a_mapping_is_described_as_the_forwarder_was_told() {
        let _hold = hold_clock();
        let (location, mut calls) = mock_gateway(
            |_| {
                gateway_description(
                    "InternetGatewayDevice:1",
                    "urn:schemas-upnp-org:service:WANIPConnection:1",
                    "",
                )
            },
            Arc::new(|call: &SoapCall| match call.action() {
                "GetExternalIPAddress" => external_ip_answer(),
                _ => ok(""),
            }),
        )
        .await;
        let forwarder = UpnpPortForwarder::new(
            tcp_and_udp(6881),
            Some(UpnpPortForwarderOptions {
                description: "qBittorrent/5.2.3".into(),
                ..Default::default()
            }),
            Ok(loopback()),
            Arc::new(Loopback::default()),
        )
        .unwrap();
        let (found, found_rx) = unbounded_channel();
        let cancel = CancellationToken::new();
        let (events_tx, _events) = unbounded_channel();
        let task = tokio::spawn({
            let cancel = cancel.clone();
            async move { forwarder.run_gateways(found_rx, cancel, events_tx).await }
        });
        found.send(found_at(location)).unwrap();

        assert_eq!(calls.recv().await.unwrap().action(), "GetExternalIPAddress");
        for protocol in ["TCP", "UDP"] {
            let call = calls.recv().await.unwrap();
            assert_eq!(call.action(), "AddPortMapping");
            assert_eq!(call.arg("NewProtocol"), protocol);
            assert_eq!(call.arg("NewPortMappingDescription"), "qBittorrent/5.2.3");
        }
        cancel.cancel();
        task.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_wanipconnection_2_gateway_maps_tcp_and_udp_renews_at_three_quarters_of_the_lease_and_removes_them_on_close()
     {
        let _hold = hold_clock();
        let service = "urn:schemas-upnp-org:service:WANIPConnection:2";
        let (location, mut calls) = mock_gateway(
            move |_| gateway_description("InternetGatewayDevice:2", service, ""),
            Arc::new(|call: &SoapCall| match call.action() {
                "GetExternalIPAddress" => external_ip_answer(),
                _ => ok("<s:Envelope><s:Body><u:AddPortMappingResponse/></s:Body></s:Envelope>"),
            }),
        )
        .await;
        let mut running = run_forwarder(location, tcp_and_udp(6881));

        let call = calls.recv().await.unwrap();
        assert_eq!(call.action(), "GetExternalIPAddress");
        assert_eq!(
            call.soap_action,
            format!("\"{service}#GetExternalIPAddress\"")
        );
        for protocol in ["TCP", "UDP"] {
            let call = calls.recv().await.unwrap();
            assert_eq!(call.soap_action, format!("\"{service}#AddPortMapping\""));
            assert_eq!(call.arg("NewProtocol"), protocol);
            assert_eq!(call.arg("NewExternalPort"), "6881");
            assert_eq!(call.arg("NewInternalPort"), "6881");
            assert_eq!(call.arg("NewInternalClient"), "127.0.0.1");
            assert_eq!(call.arg("NewLeaseDuration"), "3600");
        }
        assert_eq!(
            running.events.recv().await.unwrap(),
            mapped(PortmapProtocol::Tcp, 6881, 6881)
        );
        assert_eq!(
            running.events.recv().await.unwrap(),
            mapped(PortmapProtocol::Udp, 6881, 6881)
        );

        tokio::time::advance(Duration::from_secs(2700)).await;
        for protocol in ["TCP", "UDP"] {
            let call = calls.recv().await.unwrap();
            assert_eq!(call.action(), "AddPortMapping");
            assert_eq!(call.arg("NewProtocol"), protocol);
            assert_eq!(call.arg("NewLeaseDuration"), "3600");
        }

        // The renewals granted as before report nothing new: the removals
        // are the next reports.
        running.cancel.cancel();
        for (protocol, name) in [(PortmapProtocol::Tcp, "TCP"), (PortmapProtocol::Udp, "UDP")] {
            let call = calls.recv().await.unwrap();
            assert_eq!(call.soap_action, format!("\"{service}#DeletePortMapping\""));
            assert!(call.body.contains("<NewRemoteHost></NewRemoteHost>"));
            assert_eq!(call.arg("NewExternalPort"), "6881");
            assert_eq!(call.arg("NewProtocol"), name);
            assert_eq!(
                running.events.recv().await.unwrap(),
                PortMapped {
                    transport: PortmapTransport::Upnp,
                    protocol,
                    local_port: 6881,
                    external_port: None,
                    external_ip: None,
                    error: None,
                }
            );
        }
        running.task.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_wanpppconnection_gateway_maps_through_its_ppp_service_under_its_url_base() {
        let _hold = hold_clock();
        let service = "urn:schemas-upnp-org:service:WANPPPConnection:1";
        let (location, mut calls) = mock_gateway(
            move |addr| {
                gateway_description(
                    "InternetGatewayDevice:1",
                    service,
                    &format!("<URLBase>http://{addr}/</URLBase>"),
                )
            },
            Arc::new(|call: &SoapCall| match call.action() {
                "GetExternalIPAddress" => external_ip_answer(),
                _ => ok(""),
            }),
        )
        .await;
        let mut running = run_forwarder(
            location,
            vec![PortMapRequest {
                protocol: PortmapProtocol::Tcp,
                local_port: 6881,
                external_port: 6881,
            }],
        );

        assert_eq!(calls.recv().await.unwrap().action(), "GetExternalIPAddress");
        let call = calls.recv().await.unwrap();
        assert_eq!(call.soap_action, format!("\"{service}#AddPortMapping\""));
        assert_eq!(
            running.events.recv().await.unwrap(),
            mapped(PortmapProtocol::Tcp, 6881, 6881)
        );
        running.cancel.cancel();
        running.task.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_port_conflict_718_moves_the_mapping_to_another_external_port() {
        let _hold = hold_clock();
        let (location, mut calls) = mock_gateway(
            |_| {
                gateway_description(
                    "InternetGatewayDevice:1",
                    "urn:schemas-upnp-org:service:WANIPConnection:1",
                    "",
                )
            },
            Arc::new(|call: &SoapCall| match call.action() {
                "GetExternalIPAddress" => external_ip_answer(),
                _ if call.arg("NewExternalPort") == "6881" => fault(718),
                _ => ok(""),
            }),
        )
        .await;
        let mut running = run_forwarder(
            location,
            vec![PortMapRequest {
                protocol: PortmapProtocol::Tcp,
                local_port: 6881,
                external_port: 6881,
            }],
        );

        assert_eq!(calls.recv().await.unwrap().action(), "GetExternalIPAddress");
        assert_eq!(calls.recv().await.unwrap().arg("NewExternalPort"), "6881");
        let retry = calls.recv().await.unwrap();
        let port: u16 = retry.arg("NewExternalPort").parse().unwrap();
        assert!((40000..50000).contains(&port), "{port}");
        assert_eq!(retry.arg("NewInternalPort"), "6881");
        assert_eq!(
            running.events.recv().await.unwrap(),
            mapped(PortmapProtocol::Tcp, 6881, port)
        );
        running.cancel.cancel();
        let delete = calls.recv().await.unwrap();
        assert_eq!(delete.action(), "DeletePortMapping");
        assert_eq!(delete.arg("NewExternalPort"), port.to_string());
        running.task.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_gateway_that_takes_only_permanent_leases_725_is_asked_again_with_lease_zero() {
        let _hold = hold_clock();
        let (location, mut calls) = mock_gateway(
            |_| {
                gateway_description(
                    "InternetGatewayDevice:1",
                    "urn:schemas-upnp-org:service:WANIPConnection:1",
                    "",
                )
            },
            Arc::new(|call: &SoapCall| match call.action() {
                "GetExternalIPAddress" => external_ip_answer(),
                "AddPortMapping" if call.arg("NewLeaseDuration") != "0" => fault(725),
                _ => ok(""),
            }),
        )
        .await;
        let mut running = run_forwarder(location, tcp_and_udp(6881));

        assert_eq!(calls.recv().await.unwrap().action(), "GetExternalIPAddress");
        assert_eq!(calls.recv().await.unwrap().arg("NewLeaseDuration"), "3600");
        let retry = calls.recv().await.unwrap();
        assert_eq!(retry.arg("NewProtocol"), "TCP");
        assert_eq!(retry.arg("NewLeaseDuration"), "0");
        // The gateway's answer holds for every later mapping on it.
        let udp = calls.recv().await.unwrap();
        assert_eq!(udp.arg("NewProtocol"), "UDP");
        assert_eq!(udp.arg("NewLeaseDuration"), "0");
        assert_eq!(
            running.events.recv().await.unwrap(),
            mapped(PortmapProtocol::Tcp, 6881, 6881)
        );
        assert_eq!(
            running.events.recv().await.unwrap(),
            mapped(PortmapProtocol::Udp, 6881, 6881)
        );
        running.cancel.cancel();
        running.task.await.unwrap().unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn any_other_upnp_error_fails_the_mapping() {
        let _hold = hold_clock();
        let (location, mut calls) = mock_gateway(
            |_| {
                gateway_description(
                    "InternetGatewayDevice:1",
                    "urn:schemas-upnp-org:service:WANIPConnection:1",
                    "",
                )
            },
            Arc::new(|call: &SoapCall| match call.action() {
                "GetExternalIPAddress" => fault(501),
                _ => fault(727),
            }),
        )
        .await;
        let mut running = run_forwarder(
            location,
            vec![PortMapRequest {
                protocol: PortmapProtocol::Udp,
                local_port: 6881,
                external_port: 6881,
            }],
        );

        assert_eq!(calls.recv().await.unwrap().action(), "GetExternalIPAddress");
        assert_eq!(calls.recv().await.unwrap().action(), "AddPortMapping");
        assert_eq!(
            running.events.recv().await.unwrap(),
            PortMapped {
                transport: PortmapTransport::Upnp,
                protocol: PortmapProtocol::Udp,
                local_port: 6881,
                external_port: None,
                external_ip: None,
                error: Some(Unmapped::Refused(Refused::Upnp(727))),
            }
        );
        running.cancel.cancel();
        running.task.await.unwrap().unwrap();
        // Nothing was granted, so closing removes nothing.
        assert!(calls.try_recv().is_err());
        assert!(running.events.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_renewal_that_failed_stays_reported_failed_through_close() {
        let _hold = hold_clock();
        let adds = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let (location, mut calls) = mock_gateway(
            |_| {
                gateway_description(
                    "InternetGatewayDevice:1",
                    "urn:schemas-upnp-org:service:WANIPConnection:1",
                    "",
                )
            },
            Arc::new(move |call: &SoapCall| match call.action() {
                "GetExternalIPAddress" => external_ip_answer(),
                "AddPortMapping" if adds.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 => {
                    fault(727)
                }
                _ => ok(""),
            }),
        )
        .await;
        let request = PortMapRequest {
            protocol: PortmapProtocol::Tcp,
            local_port: 6881,
            external_port: 6881,
        };
        let mut running = run_forwarder(location, vec![request]);

        assert_eq!(
            running.events.recv().await.unwrap(),
            mapped(PortmapProtocol::Tcp, 6881, 6881)
        );
        tokio::time::advance(Duration::from_secs(2700)).await;
        assert_eq!(
            running.events.recv().await.unwrap(),
            unmapped(PortmapProtocol::Tcp, "UPnP error 727")
        );

        // Closing still removes the port the gateway granted, and the
        // failure stays the mapping's last report.
        // The gateway records each call before it answers, so every call
        // made is recorded once the forwarder is done.
        running.cancel.cancel();
        running.task.await.unwrap().unwrap();
        let actions: Vec<String> = std::iter::from_fn(|| calls.try_recv().ok())
            .map(|c| c.action().to_owned())
            .collect();
        assert_eq!(
            actions,
            [
                "GetExternalIPAddress",
                "AddPortMapping",
                "AddPortMapping",
                "DeletePortMapping"
            ]
        );
        assert_eq!(running.events.recv().await, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_point_to_point_route_interface_fails_each_mapping_without_searching() {
        let _hold = hold_clock();
        let tunnel = RouteInterface {
            name: "utun8".into(),
            ip: std::net::Ipv4Addr::new(10, 44, 0, 2).into(),
            point_to_point: true,
        };
        let forwarder = UpnpPortForwarder::new(
            tcp_and_udp(6881),
            None,
            Ok(tunnel),
            Arc::new(Loopback::default()),
        )
        .unwrap();
        let cancel = CancellationToken::new();
        let (events_tx, mut events) = unbounded_channel();
        let task = tokio::spawn(forwarder.run(cancel.clone(), events_tx));
        for protocol in [PortmapProtocol::Tcp, PortmapProtocol::Udp] {
            assert_eq!(
                events.recv().await.unwrap(),
                unmapped(
                    protocol,
                    "the route's interface utun8 is a point-to-point link: no network on it to search for a UPnP gateway"
                )
            );
        }
        cancel.cancel();
        task.await.unwrap().unwrap();
        assert_eq!(events.recv().await, None);
    }

    /// Clients that note each address a search asks a socket for, and
    /// give none: their route binds no socket of its own.
    #[derive(Default)]
    struct NoSearchSocket {
        asked: std::sync::Mutex<Vec<std::net::Ipv4Addr>>,
        clients: Loopback,
    }

    impl crate::core::net::HttpClients for NoSearchSocket {
        fn i2p(&self) -> Option<std::sync::Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }

        fn client(
            &self,
            target: Option<crate::core::net::HttpTarget<'_>>,
            shape: &crate::core::net::ClientShape,
        ) -> anyhow::Result<reqwest::Client> {
            self.clients.client(target, shape)
        }

        fn ssdp_socket<'a>(
            &'a self,
            from: std::net::Ipv4Addr,
        ) -> crate::network::BoxFuture<'a, std::io::Result<Arc<dyn crate::core::net::DatagramSocket>>>
        {
            self.asked.lock().unwrap().push(from);
            Box::pin(async {
                Err(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "the leg binds no socket of its own",
                ))
            })
        }
    }

    // The search goes out on the socket the session's clients give for the
    // route interface's address; with none, it does not go out at all, and
    // each mapping fails for why.
    #[tokio::test(start_paused = true)]
    async fn the_search_goes_out_on_the_socket_the_clients_give() {
        let _hold = hold_clock();
        let clients = Arc::new(NoSearchSocket::default());
        let interface = RouteInterface {
            name: "en7".into(),
            ip: std::net::Ipv4Addr::new(192, 0, 2, 4).into(),
            point_to_point: false,
        };
        let forwarder =
            UpnpPortForwarder::new(tcp_and_udp(6881), None, Ok(interface), clients.clone())
                .unwrap();
        let cancel = CancellationToken::new();
        let (events_tx, mut events) = unbounded_channel();
        let task = tokio::spawn(forwarder.run(cancel.clone(), events_tx));
        for protocol in [PortmapProtocol::Tcp, PortmapProtocol::Udp] {
            assert_eq!(
                events.recv().await.unwrap(),
                unmapped(
                    protocol,
                    "error binding the SSDP socket to 192.0.2.4: the leg binds no socket of its own"
                )
            );
        }
        assert_eq!(
            *clients.asked.lock().unwrap(),
            [std::net::Ipv4Addr::new(192, 0, 2, 4)]
        );
        cancel.cancel();
        task.await.unwrap().unwrap();
    }

    // The gateway forwards to the address the search went out from when it
    // is on the gateway's network, not to the first address there.
    #[test]
    fn the_gateway_forwards_to_the_address_the_search_went_out_from() {
        use network_interface::{Addr, NetworkInterface, V4IfAddr};
        let address = |ip: [u8; 4]| {
            Addr::V4(V4IfAddr {
                ip: ip.into(),
                broadcast: None,
                netmask: Some([255, 255, 255, 0].into()),
            })
        };
        let interfaces = [NetworkInterface {
            name: "en0".into(),
            addr: vec![address([192, 168, 1, 20]), address([192, 168, 1, 21])],
            mac_addr: None,
            index: 4,
            internal: false,
        }];
        let gateway: SocketAddr = "192.168.1.1:1900".parse().unwrap();
        let client = |from| super::internal_client(from, gateway, &interfaces).unwrap();
        assert_eq!(
            client(Some([192, 168, 1, 21].into())),
            IpAddr::from([192, 168, 1, 21])
        );
        assert_eq!(
            client(Some([192, 168, 1, 20].into())),
            IpAddr::from([192, 168, 1, 20])
        );
        // An address off the gateway's network names none of its own.
        assert_eq!(
            client(Some([10, 0, 0, 5].into())),
            IpAddr::from([192, 168, 1, 20])
        );
        assert_eq!(client(None), IpAddr::from([192, 168, 1, 20]));
    }

    #[tokio::test(start_paused = true)]
    async fn a_control_url_on_another_host_is_refused() {
        let _hold = hold_clock();
        let (location, _calls) = mock_gateway(
            |_| {
                gateway_description(
                    "InternetGatewayDevice:1",
                    "urn:schemas-upnp-org:service:WANIPConnection:1",
                    "<URLBase>http://192.0.2.1/</URLBase>",
                )
            },
            Arc::new(|_: &SoapCall| ok("")),
        )
        .await;
        let forwarder = UpnpPortForwarder::new(
            tcp_and_udp(6881),
            None,
            Ok(loopback()),
            Arc::new(Loopback::default()),
        )
        .unwrap();
        let found = UpnpDiscoverResponse {
            received_from: "127.0.0.1:1900".parse().unwrap(),
            location,
        };
        let err = forwarder.open_gateway(&found).await.err().unwrap();
        assert!(
            format!("{err:#}").contains("is not on the device"),
            "{err:#}"
        );
    }
    // A description or SOAP answer is read to MAX_RESPONSE_BODY and no
    // further (libtorrent `http_connection::on_read`).
    #[tokio::test(start_paused = true)]
    async fn a_description_or_soap_answer_past_the_cap_is_refused() {
        let _hold = hold_clock();
        let description = |extra: usize| {
            move |_| {
                let xml = gateway_description(
                    "InternetGatewayDevice:1",
                    "urn:schemas-upnp-org:service:WANIPConnection:1",
                    "",
                );
                let pad = MAX_RESPONSE_BODY - xml.len() + extra;
                xml + &" ".repeat(pad)
            }
        };
        let answer = |extra: usize| -> Answer {
            Arc::new(move |_: &SoapCall| {
                let (status, body) = external_ip_answer();
                let pad = MAX_RESPONSE_BODY - body.len() + extra;
                (status, body + &" ".repeat(pad))
            })
        };
        let forwarder = UpnpPortForwarder::new(
            tcp_and_udp(6881),
            None,
            Ok(loopback()),
            Arc::new(Loopback::default()),
        )
        .unwrap();
        let open = |location| {
            let found = UpnpDiscoverResponse {
                received_from: "127.0.0.1:1900".parse().unwrap(),
                location,
            };
            let forwarder = &forwarder;
            async move { forwarder.open_gateway(&found).await }
        };

        let (location, _calls) = mock_gateway(description(0), answer(0)).await;
        let gateway = open(location).await.unwrap();
        assert_eq!(gateway.external_ip, Some("203.0.113.7".parse().unwrap()));

        // An answer one byte past the cap is no answer: the gateway still
        // maps ports, without saying its address.
        let (location, _calls) = mock_gateway(description(0), answer(1)).await;
        let gateway = open(location).await.unwrap();
        assert_eq!(gateway.external_ip, None);

        let (location, _calls) = mock_gateway(description(1), answer(0)).await;
        let err = open(location).await.err().unwrap();
        assert!(format!("{err:#}").contains("longer than"), "{err:#}");
    }

    use super::{GatewayFault, PcpResult, PortMapFault, StatusCode};

    // A SOAP fault's code decides first; an HTTP error with no fault is
    // its status; a success with no fault is no refusal.
    #[test]
    fn a_refusal_is_the_soap_code_then_the_http_status() {
        let fault =
            "<s:Fault><detail><UPnPError><errorCode>718</errorCode></UPnPError></detail></s:Fault>";
        for (status, body, expected) in [
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                fault,
                Some(Refused::Upnp(718)),
            ),
            (StatusCode::OK, fault, Some(Refused::Upnp(718))),
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "",
                Some(Refused::Http(StatusCode::INTERNAL_SERVER_ERROR)),
            ),
            (StatusCode::OK, "", None),
        ] {
            assert_eq!(Refused::of(status, body), expected, "{status} {body}");
        }
    }

    // Each cause a report carries reads as its report always read.
    #[test]
    fn an_unmapped_mappings_report_reads_as_its_cause_says() {
        let chain = || {
            Arc::new(anyhow::anyhow!("connection refused").context("error sending AddPortMapping"))
        };
        let chained = "error sending AddPortMapping: connection refused";
        let cases = [
            (Unmapped::GaveUp, "gave up"),
            (Unmapped::Refused(Refused::Upnp(727)), "UPnP error 727"),
            (
                Unmapped::Refused(Refused::Http(StatusCode::INTERNAL_SERVER_ERROR)),
                "HTTP 500 Internal Server Error",
            ),
            (Unmapped::Gateway(chain()), chained),
            (Unmapped::NoAnswer, "no UPnP device answered the search"),
            (Unmapped::Search(chain()), chained),
            (
                Unmapped::NoSearch(NoSearch::Interface(RouteFault::NoIpv4 {
                    device: "wg0".into(),
                })),
                "wg0 has no IPv4 address",
            ),
            (
                Unmapped::NoSearch(NoSearch::PointToPoint {
                    interface: "wg0".into(),
                }),
                "the route's interface wg0 is a point-to-point link: no network on it to search for a UPnP gateway",
            ),
            (
                Unmapped::NoSearch(NoSearch::Ipv6("fe80::1".parse().unwrap())),
                "SSDP searches over IPv4 only, not from fe80::1",
            ),
            (Unmapped::Unopened(chain()), chained),
            (Unmapped::NoReply, "the gateway never answered"),
            (
                Unmapped::Answered(PcpResult::NotAuthorized),
                "not authorized",
            ),
            (
                Unmapped::NoGateway(GatewayFault::NoRoute {
                    gateway: "192.0.2.1:5351".parse().unwrap(),
                }),
                "error connecting to the gateway at 192.0.2.1:5351: no route",
            ),
            (
                Unmapped::Tunnel(PortMapFault::NoAnswer),
                "the gateway did not answer NAT-PMP",
            ),
        ];
        for (unmapped, text) in cases {
            assert_eq!(unmapped.to_string(), text, "{unmapped:?}");
        }
    }

    // Where a search goes out from is decided on the interface, by variant.
    #[test]
    fn a_search_has_nowhere_to_go_from_on_a_link_or_an_ipv6_address() {
        let link = RouteInterface {
            name: "wg0".into(),
            ip: std::net::Ipv4Addr::new(10, 2, 0, 2).into(),
            point_to_point: true,
        };
        assert_eq!(
            search_from(&link),
            Err(NoSearch::PointToPoint {
                interface: "wg0".into()
            })
        );
        let v6 = RouteInterface {
            name: "en0".into(),
            ip: "fe80::1".parse().unwrap(),
            point_to_point: false,
        };
        assert!(matches!(search_from(&v6), Err(NoSearch::Ipv6(ip)) if ip.segments()[0] == 0xfe80));
        assert_eq!(search_from(&loopback()), Ok(std::net::Ipv4Addr::LOCALHOST));
    }
}
