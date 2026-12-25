// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Evidence belongs to the leg immediately below the built-in hop.
//! Never infer a public address from an interface, a proxy server address
//! or the previous router identity.
use super::*;
use crate::proxies::{ProxyKind, ProxyProfile};
use std::{collections::HashMap, time::Duration};
use weaver_i2p_router::AddressSource;
use weaver_server_db::persistence::i2p::{Reachability, Settings};
use weaver_torrent::{SocketFactory, StreamListener, network::KernelSockets};
use weaver_tunnel::{
    TunnelError,
    egress::SocketEgress,
    endpoint::DatagramSocket,
    pipe::{DialError, DialPath, DialedStream, Egress, Inbound, LocalUdp, Resolution},
};

#[derive(Clone)]
pub struct Underlay {
    kind: Kind,
    ledger: RouterSocketLedger,
}

#[derive(Clone)]
enum Kind {
    Direct(Arc<Egress>),
    WireGuard { mtu: u16, addresses: [bool; 2] },
    Socks5(u32),
    Tcp,
}

impl Underlay {
    pub(crate) fn for_path(
        bottom: &Arc<Egress>,
        prefix: &[u32],
        profiles: &HashMap<u32, ProxyProfile>,
        ledger: RouterSocketLedger,
    ) -> Self {
        let Some(exit) = prefix.last() else {
            return Self {
                kind: Kind::Direct(bottom.clone()),
                ledger,
            };
        };
        // Every contiguous SOCKS5 stage needs its own association. The
        // stage beneath the chain must itself supply a datagram carrier.
        let hops = prefix
            .iter()
            .rev()
            .take_while(|id| {
                profiles
                    .get(id)
                    .is_some_and(|p| p.enabled && p.kind == ProxyKind::Socks5)
            })
            .count();
        if hops > 0 {
            return Self {
                kind: Kind::Socks5(u32::try_from(hops).expect("bounded route length")),
                ledger,
            };
        }
        let Some(profile) = profiles
            .get(exit)
            .filter(|p| p.enabled && p.kind == ProxyKind::WireGuard)
        else {
            return Self {
                kind: Kind::Tcp,
                ledger,
            };
        };
        Self::wireguard(profile.mtu, &profile.tunnel_addresses, ledger)
    }

    pub(super) fn wireguard(mtu: u16, configured: &[String], ledger: RouterSocketLedger) -> Self {
        let mut addresses = [false; 2];
        for cidr in configured {
            let ip = cidr.split_once('/').map_or(cidr.as_str(), |(ip, _)| ip);
            if let Ok(ip) = ip.parse::<IpAddr>()
                && !ip.is_unspecified()
                && !ip.is_multicast()
            {
                addresses[usize::from(ip.is_ipv6())] = true;
            }
        }
        Self {
            kind: Kind::WireGuard { mtu, addresses },
            ledger,
        }
    }
}

/// Why a saved route cannot carry the router's saved transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unfit {
    /// The settings are outside what the router takes.
    Settings,
    /// The saved relay's public endpoint is missing, belongs to another
    /// route, or does not match the route's port forwarding.
    Endpoint,
    /// The route's path cannot carry what the settings ask: discovery off
    /// a direct path, a relay through a SOCKS5 or TCP hop, a tunnel with no
    /// inbound or datagrams, or no datagram room on the family discovered.
    Path,
    /// The check of the egress's links did not finish.
    Interrupted,
    /// The new sockets were shared before they were set up.
    Held,
    /// The route's socket account has no room for the router's sockets.
    Sockets,
    /// The route refused the transport.
    Route(RouteFault),
    /// The public endpoint's family has no datagram socket on the route.
    Unopened,
}

pub(super) fn policy(
    settings: &Settings,
    key: RouteKey,
    forwarding: Option<PortForwarding>,
) -> Result<Option<(SocketAddr, AddressSource)>, Unfit> {
    let Some(relay) = settings.router.relay else {
        return Ok(None);
    };
    let (owner, addr) = settings.public_endpoint.ok_or(Unfit::Endpoint)?;
    if owner != key
        || !public_endpoint(addr)
        || Family::of(&addr) != relay.family
        || settings.reachability == Reachability::Firewalled
    {
        return Err(Unfit::Endpoint);
    }
    let source = match forwarding {
        None if settings.listen_port.is_none_or(|p| p == addr.port()) => AddressSource::Configured,
        Some(PortForwarding::Fixed(port)) if port == addr.port() => AddressSource::Forwarded,
        _ => return Err(Unfit::Endpoint),
    };
    Ok(Some((addr, source)))
}

/// One family's link limit: the IP MTU, and the host interface that set it
/// when the route leaves through the host's own interfaces.
type Link = (Option<u16>, Option<String>);

fn family_caps(
    enabled: bool,
    family: Family,
    (mtu, interface): Link,
    endpoint: Option<(SocketAddr, AddressSource)>,
) -> Option<FamilyCaps> {
    enabled.then(|| FamilyCaps {
        udp_payload_max: mtu.and_then(|n| payload(family, n)),
        inbound: endpoint.filter(|(addr, _)| Family::of(addr) == family),
        interface: interface.filter(|_| mtu.is_some()),
    })
}

impl Sockets {
    /// Only on demand for a saved route. Direct evidence comes from its own
    /// device(s). A carried tunnel may be smaller than its profile, so keep
    /// each actual tunnel socket and use its lower, effective MTU.
    #[cfg(test)]
    pub async fn saved(
        inner: Arc<dyn Dialer>,
        key: RouteKey,
        generation: Generation,
        underlay: &Underlay,
        settings: &Settings,
    ) -> Result<Arc<Self>, Unfit> {
        Self::with_observation(inner, key, generation, underlay, settings, None).await
    }

    pub(crate) fn next_endpoint(&self) -> Option<SocketAddr> {
        self.next_endpoint.get().copied()
    }

    pub(crate) fn discovering(&self) -> bool {
        self.discover.is_some_and(|family| {
            self.caps
                .borrow()
                .family(family)
                .is_some_and(|c| c.inbound.is_none())
        })
    }

    pub(crate) async fn with_observation(
        inner: Arc<dyn Dialer>,
        key: RouteKey,
        generation: Generation,
        underlay: &Underlay,
        settings: &Settings,
        observed: Option<SocketAddr>,
    ) -> Result<Arc<Self>, Unfit> {
        settings.validate().map_err(|_| Unfit::Settings)?;
        let discover = settings
            .router
            .relay
            .filter(|_| {
                settings.reachability == Reachability::Auto && settings.public_endpoint.is_none()
            })
            .map(|relay| relay.family);
        let mut effective = *settings;
        if discover.is_some() {
            if !matches!(underlay.kind, Kind::Direct(_)) {
                return Err(Unfit::Path);
            }
            if let Some(endpoint) = observed {
                effective.public_endpoint = Some((key, endpoint));
            } else {
                // Bootstrap hidden. Only a verified observation can start
                // the next identity with public listeners.
                effective.router.relay = None;
            }
        }
        let settings = &effective;
        let mut enabled = [settings.router.ipv4, settings.router.ipv6];
        let (leg, endpoint, mtu): (Arc<dyn Dialer>, _, _) = match &underlay.kind {
            Kind::Direct(egress) => {
                if !Arc::ptr_eq(&inner, &(egress.clone() as Arc<dyn Dialer>)) {
                    return Err(Unfit::Path);
                }
                let binding = egress.binding().clone();
                let (mtu, supported) = tokio::task::spawn_blocking(move || {
                    let links = binding.links().unwrap_or_default();
                    (
                        links.map(|link| {
                            link.map_or((None, None), |l| (Some(l.mtu), Some(l.interface)))
                        }),
                        [
                            binding.supports_address([0; 4].into()),
                            binding.supports_address([0; 16].into()),
                        ],
                    )
                })
                .await
                .map_err(|_| Unfit::Interrupted)?;
                for i in 0..2 {
                    enabled[i] &= supported[i];
                }
                let endpoint = policy(settings, key, None)?.map(|(addr, source)| {
                    (
                        addr,
                        if discover.is_some() {
                            AddressSource::Observed
                        } else {
                            source
                        },
                    )
                });
                (
                    Arc::new(Direct {
                        egress: egress.clone(),
                        address: endpoint.map(|x| x.0),
                    }),
                    endpoint,
                    mtu,
                )
            }
            Kind::WireGuard { mtu, addresses } => {
                for i in 0..2 {
                    enabled[i] &= addresses[i];
                }
                let forwarding = inner.clone().inbound().ok_or(Unfit::Path)?.forwarding();
                if inner.clone().datagrams().is_none() {
                    return Err(Unfit::Path);
                }
                (
                    inner,
                    policy(settings, key, Some(forwarding))?,
                    [(Some(*mtu), None), (Some(*mtu), None)],
                )
            }
            Kind::Socks5(_) | Kind::Tcp => {
                if settings.router.relay.is_some() {
                    return Err(Unfit::Path);
                }
                let udp =
                    matches!(underlay.kind, Kind::Socks5(_)) && inner.clone().datagrams().is_some();
                let link = (udp.then_some(1500), None);
                (inner, None, [link.clone(), link])
            }
        };
        let [v4, v6] = mtu;
        let mut sockets = Self::on_route(
            leg,
            key,
            generation,
            family_caps(enabled[0], Family::V4, v4, endpoint),
            family_caps(enabled[1], Family::V6, v6, endpoint),
            underlay
                .ledger
                .account(key, settings.router.socket_ceiling()),
            match underlay.kind {
                Kind::Socks5(n) => n,
                _ => 0,
            },
        );
        if matches!(underlay.kind, Kind::Direct(_)) {
            let direct = Arc::get_mut(&mut sockets).ok_or(Unfit::Held)?;
            let port = OnceLock::new();
            if let Some(value) = settings
                .listen_port
                .or_else(|| endpoint.map(|(a, _)| a.port()))
            {
                let _ = port.set(value);
            }
            direct.direct_port = Some(port);
            direct.discover = discover;
            if discover.is_some_and(|family| {
                direct
                    .caps
                    .borrow()
                    .family(family)
                    .and_then(|caps| caps.udp_payload_max)
                    .is_none()
            }) {
                return Err(Unfit::Path);
            }
        }
        sockets.check().map_err(Unfit::Route)?;
        if matches!(underlay.kind, Kind::WireGuard { .. } | Kind::Socks5(_)) {
            sockets.prepare_tunnel().await?;
        }
        if let Some((addr, _)) = endpoint
            && !sockets
                .caps
                .borrow()
                .family(Family::of(&addr))
                .is_some_and(|c| c.udp_payload_max.is_some() && c.inbound == endpoint)
        {
            return Err(Unfit::Unopened);
        }
        Ok(sockets)
    }

    async fn prepare_tunnel(&self) -> Result<(), Unfit> {
        let mut caps = self.caps.borrow().clone();
        for (index, (family, caps)) in [(Family::V4, &mut caps.ipv4), (Family::V6, &mut caps.ipv6)]
            .into_iter()
            .enumerate()
        {
            let Some(caps) = caps else { continue };
            let Some(max) = caps.udp_payload_max.take() else {
                continue;
            };
            let port = caps.inbound.map_or(0, |(addr, _)| addr.port());
            let charge = self
                .account
                .take_many(1 + self.socks_hops)
                .map_err(|_| Unfit::Sockets)?;
            let bound = if self.socks_hops != 0 {
                let Some(carrier) = self.leg.clone().datagrams() else {
                    continue;
                };
                carrier.bind(packets::unspecified(family, 0)).await
            } else {
                self.leg
                    .clone()
                    .inbound()
                    .ok_or(Unfit::Path)?
                    .bind_datagrams(port)
                    .await
            };
            let Ok(socket) = bound else {
                continue;
            };
            let Some(actual) = self.datagram_limit(socket.as_ref(), family, port) else {
                continue;
            };
            caps.udp_payload_max = Some(max.min(actual));
            self.prepared.lock().expect("pending router datagrams")[index] =
                Some(Charged { socket, charge });
        }
        self.caps.send_replace(caps);
        Ok(())
    }
}

// This adapter exists only for a concrete saved egress. Revocable wraps
// its listener and accepted streams exactly as it does a tunnel's.
struct Direct {
    egress: Arc<Egress>,
    address: Option<SocketAddr>,
}

#[async_trait::async_trait]
impl Dialer for Direct {
    // A path straight out reaches no I2P.
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        None
    }
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        self.egress.resolve(host).await
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        self.egress.dial(target).await
    }
    fn inbound(self: Arc<Self>) -> Option<Arc<dyn Inbound>> {
        self.address.map(|_| self as Arc<dyn Inbound>)
    }
    fn bind_local_udp(&self, addr: SocketAddr) -> Option<io::Result<LocalUdp>> {
        self.egress.bind_local_udp(addr)
    }
    fn describe(&self) -> String {
        "router egress".into()
    }
    fn budget(&self) -> Duration {
        self.egress.budget()
    }
}

fn refused() -> TunnelError {
    weaver_tunnel::HopFault::RouterListenerUnavailable.engine()
}
#[async_trait::async_trait]
impl Inbound for Direct {
    fn forwarding(&self) -> PortForwarding {
        PortForwarding::None
    }
    async fn listen(
        &self,
        port: u16,
        forwarded: bool,
    ) -> Result<Box<dyn InboundListener>, TunnelError> {
        let addr = self
            .address
            .filter(|a| a.port() == port && !forwarded)
            .ok_or_else(refused)?;
        let binding = self.egress.binding().clone();
        let (sockets, local) = tokio::task::spawn_blocking(move || {
            let (device, ip) = match &binding {
                SocketEgress::SourceAddress(source) => (None, *source),
                SocketEgress::System | SocketEgress::Interface(_) => {
                    let device = if let SocketEgress::Interface(name) = &binding {
                        Some(name.as_str())
                    } else {
                        None
                    };
                    // Avoid a second IPv4 listener when a device is bound
                    // on IPv6. An explicit IPv6 address must be local.
                    let ip = if addr.is_ipv4() {
                        IpAddr::from([0; 4])
                    } else {
                        addr.ip()
                    };
                    (device, ip)
                }
            };
            KernelSockets::new(device).map(|s| (s, SocketAddr::new(ip, port)))
        })
        .await
        .map_err(|_| refused())?
        .map_err(|_| refused())?;
        let socket = sockets.listen_tcp(local).await.map_err(|_| refused())?;
        Ok(Box::new(DirectListener {
            socket,
            id: self.egress.id(),
        }))
    }
    async fn bind_datagrams(&self, _: u16) -> Result<Arc<dyn DatagramSocket>, TunnelError> {
        Err(refused())
    }
}

/// A failed host accept, as the router's listener reports it: exhaustion
/// keeps the listener and the router waits; anything else that is not a
/// failed arrival ends the socket and the router binds another.
fn host_accept(error: AcceptError) -> TunnelError {
    match error {
        // The host keeps no count of this listener's open sockets.
        AcceptError::Transient(_) => TunnelError::AtCapacity {
            open: 0,
            freed: Default::default(),
        },
        AcceptError::Route(RouteFault::Ledger | RouteFault::Capacity) => TunnelError::AtCapacity {
            open: 0,
            freed: Default::default(),
        },
        AcceptError::Final(_)
        | AcceptError::Again(_)
        | AcceptError::Route(
            RouteFault::Down
            | RouteFault::Refused
            | RouteFault::NoPath
            | RouteFault::Egress
            | RouteFault::Proxy
            | RouteFault::ProxyRefused
            | RouteFault::PeerRefused
            | RouteFault::PeerUnreachable
            | RouteFault::TimedOut
            | RouteFault::InUse
            | RouteFault::Inbound
            | RouteFault::Unbound,
        ) => refused(),
    }
}

struct DirectListener {
    socket: Box<dyn StreamListener>,
    id: u32,
}
#[async_trait::async_trait]
impl InboundListener for DirectListener {
    fn local_addr(&self) -> SocketAddr {
        self.socket.local_addr()
    }
    async fn accept(&self) -> Result<Dialed, TunnelError> {
        // Tokio's accept waits for readiness and returns only what one
        // accept call answered, so each retry follows one failed arrival.
        let (peer, read, write) = loop {
            // One arrival failed and left the backlog with the failed
            // call, so the next is accepted at once, as i2pd re-arms its
            // acceptor.
            match self.socket.accept().await.map_err(AcceptError::classify) {
                Ok(accepted) => break accepted,
                Err(AcceptError::Again(_)) => tokio::task::yield_now().await,
                Err(error) => return Err(host_accept(error)),
            }
        };
        Ok(Dialed {
            stream: DialedStream::Tunnel(Box::new(tokio::io::join(read, write))),
            peer: Some(peer),
            source: Some(self.local_addr()),
            outcome: Arc::default(),
            setup: None,
            read_mark: None,
            path: DialPath {
                egress: self.id,
                ..Default::default()
            },
        })
    }
}

#[test]
fn the_limiting_interface_travels_with_the_limit_it_set() {
    let caps = family_caps(true, Family::V4, (Some(1500), Some("en7".into())), None).unwrap();
    assert_eq!(caps.udp_payload_max, Some(1472));
    assert_eq!(caps.interface.as_deref(), Some("en7"));
    // No evidence, no interface: the router never reads a name without a limit.
    let caps = family_caps(true, Family::V6, (None, Some("en7".into())), None).unwrap();
    assert_eq!((caps.udp_payload_max, caps.interface), (None, None));
    // A tunnel's own MTU names no host interface.
    let caps = family_caps(true, Family::V4, (Some(1420), None), None).unwrap();
    assert_eq!(caps.interface, None);
    assert!(family_caps(false, Family::V4, (Some(1500), Some("en7".into())), None).is_none());
}

#[tokio::test]
async fn a_failed_arrival_is_retried_and_only_exhaustion_or_a_dead_socket_is_reported() {
    use std::{collections::VecDeque, sync::Mutex};
    use weaver_torrent::network::{
        AsyncReadVectoredIntoCompat, BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture,
    };
    type Next = io::Result<(SocketAddr, BoxAsyncReadVectored, BoxAsyncWrite)>;
    // Each item is one accept call's answer: a failure, or a peer's port.
    struct Scripted(Mutex<VecDeque<Result<u16, io::ErrorKind>>>);
    impl StreamListener for Scripted {
        fn local_addr(&self) -> SocketAddr {
            ([192, 0, 2, 1], 7).into()
        }
        fn accept<'a>(&'a self) -> BoxFuture<'a, Next> {
            let next = self.0.lock().unwrap().pop_front().unwrap();
            Box::pin(async move {
                let port = next?;
                let (read, write) = tokio::io::duplex(8);
                Ok((
                    ([198, 51, 100, 1], port).into(),
                    Box::new(read.into_vectored_compat()) as BoxAsyncReadVectored,
                    Box::new(write) as BoxAsyncWrite,
                ))
            })
        }
    }
    let listener = DirectListener {
        socket: Box::new(Scripted(Mutex::new(VecDeque::from([
            Err(io::ErrorKind::ConnectionReset),
            Err(io::ErrorKind::ConnectionAborted),
            Err(io::ErrorKind::Interrupted),
            Err(io::ErrorKind::WouldBlock),
            Ok(1),
            Err(io::ErrorKind::OutOfMemory),
            Err(io::ErrorKind::NotConnected),
        ])))),
        id: 3,
    };
    // Failed arrivals are not reported: the next arrival is.
    let dialed = listener.accept().await.unwrap();
    assert_eq!(dialed.peer, Some(([198, 51, 100, 1], 1).into()));
    // Exhaustion keeps the router's listener; a dead socket ends it.
    let full = listener.accept().await.err().unwrap();
    assert!(matches!(full, TunnelError::AtCapacity { .. }));
    assert!(matches!(
        super::inner_accept(full),
        AcceptError::Route(RouteFault::Capacity)
    ));
    let dead = listener.accept().await.err().unwrap();
    assert!(matches!(
        super::inner_accept(dead),
        AcceptError::Route(RouteFault::Proxy)
    ));
    #[cfg(unix)]
    assert!(matches!(
        host_accept(AcceptError::classify(io::Error::from_raw_os_error(24))),
        TunnelError::AtCapacity { .. }
    ));
    assert!(!matches!(
        host_accept(AcceptError::classify(io::ErrorKind::InvalidInput.into())),
        TunnelError::AtCapacity { .. }
    ));
}
