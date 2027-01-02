// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Composable outbound paths shared by NNTP, feeds and connectivity probes.
#[path = "pipe_revocable.rs"]
mod revocable;
pub use revocable::{LegGate, LocalUdp, Revocable};
#[path = "pipe_buffers.rs"]
mod buffers;
#[path = "pipe_datagram.rs"]
mod datagram;
#[path = "pipe_identity.rs"]
mod identity;
#[path = "pipe_inbound.rs"]
mod inbound;
#[path = "pipe_keepers.rs"]
mod keepers;
pub(crate) use keepers::Registration as KeptRegistration;
pub(crate) use keepers::{ActivityHold, Held, Reservation};
pub use keepers::{Keeper, KeeperRef};
#[path = "pipe_names.rs"]
mod names;
pub use names::{DnsChoice, DnsTransit, Names, NamesRefused, NamesSlot, StoredFault};
#[path = "pipe_natpmp.rs"]
mod natpmp;
#[path = "pipe_sockets.rs"]
mod sockets;
#[path = "pipe_socks5_udp.rs"]
mod socks5_udp;
pub use buffers::{USENET_SEND_BYTES, set_usenet_receive_bytes, socket_buffers};
pub use inbound::{
    Inbound, InboundListener, LISTEN_BACKLOG, PeerIdentity, PortForwarding, PortMapFault,
    PortMapping, gateway_of,
};
pub use sockets::{
    Demand, Refused, SIDE_CLASSES, SIDES, SessionSockets, SocketBudget, SocketClass, SocketDivider,
    SocketPermit, StreamOpen, StreamSocket, datagram_bytes, listener_bytes, overhead_bytes,
    stream_bytes,
};
pub(crate) use sockets::{Reclaimable, tcp_memory, tuned_buffers};
#[cfg(test)]
pub(crate) use sockets::{dns_stream_bytes, reserve_of};

#[cfg(test)]
#[path = "pipe_tests.rs"]
mod tests;
use std::mem::DropGuard;
use std::{
    cell::Cell,
    io,
    net::{IpAddr, SocketAddr},
    num::NonZeroU32,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::Notify,
};

use crate::{
    TunnelError, TunnelProvider, TunnelStream,
    bridge::ConnectionOutcome,
    dns::{self, DnsServer, ExitResolver, ListResolver, Refusing, Resolver, Trust, WireKind},
    egress::SocketEgress,
    endpoint::{DatagramTransport, EndpointStream, EndpointTransport, UdpSocketFactory},
    fault::{self, ProxyFault},
    metrics,
    resolution::{
        Account, Lookup, Replicate, ResolutionCache, Ttl,
        record::{self, Asker, LookupFailure},
    },
    send_buffer,
    transport::{ConnectFailure, Reply, TransportProxy},
};

// The words a lookup or an egress failure shows. Readers tell the failures
// apart by their types (`ResolutionFailed`, `ResolveTimedOut`, `NoRouteVia`),
// never by these words.
pub(crate) const NO_ADDRESS_RESOLVED: &str = "no address resolved for the destination";
pub(crate) const RESOLVE_TIMED_OUT: &str = "name resolution timed out";
pub(crate) const NO_ROUTE_VIA: &str = "no route via ";

thread_local! {
    // Whether this thread was handed over to blocking work by `blocking`.
    static MAY_BLOCK: Cell<bool> = const { Cell::new(false) };
}

// Run `work` on this thread, which the caller vouches may block: a runtime's
// blocking thread, as `spawn_blocking` gives, never one of its workers.
// `Egress::resolve_blocking` asks listed servers only inside it.
pub fn blocking<R>(work: impl FnOnce() -> R) -> R {
    let _restore = DropGuard::new(MAY_BLOCK.replace(true), |was| MAY_BLOCK.set(was));
    work()
}

#[derive(Clone, Debug)]
pub enum Purpose {
    // A usenet connection the server's pool keeps. The first one a leg
    // being probed again opens is `probing`: it tries rungs still cooling
    // down, as a probe does, and is a pooled connection all the same.
    Nntp {
        server: u32,
        leg: usize,
        probing: bool,
        direction: NntpDirection,
    },
    NntpProbe {
        server: u32,
        leg: usize,
    },
    // The connection to a proxy's endpoint. One that carries a single
    // connection through the proxy counts against that connection's share
    // of a tunnel beneath; one a proxy's session shares, as SSH and HTTP/3
    // do, is `None`.
    ProxyEndpoint {
        proxy: u32,
        carrying: Option<SocketClass>,
    },
    Feed {
        feed: u32,
    },
    // Any other fetch Weaver makes over HTTP.
    Outbound,
    // A connection to a saved SMB share.
    Share {
        share: u32,
    },
    // A connection to an SMB server no share is saved for.
    ShareHost,
    // A torrent session's peers over TCP.
    Torrent,
    // The built-in I2P router's transport links to other routers over TCP:
    // each carries many tunnels' traffic, so none is a torrent peer's.
    I2pRouterLink,
    // A torrent session's trackers and metainfo downloads over HTTP.
    TorrentHttp,
    // A torrent session's web seed transfers over HTTP: long-lived, as a
    // peer's are.
    TorrentWebSeed,
    Probe,
    // A DNS query a hop asks to resolve a name dialled through it.
    Dns,
    // A datagram socket a torrent session binds: DHT, uTP, UDP trackers.
    Datagram,
}

// Which way a usenet connection's bulk bytes flow: a download reads
// articles, an upload posts them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum NntpDirection {
    #[default]
    Download,
    Upload,
}

#[derive(Clone, Debug)]
pub struct Target {
    pub host: String,
    pub port: u16,
    pub purpose: Purpose,
    // The addresses `host` resolved to when the caller checked them, so a
    // dial connects exactly those instead of resolving `host` again; empty
    // when the dial, or the hop it goes through, resolves for itself.
    pub addresses: Vec<IpAddr>,
}

// How a proxy hop resolves a name dialled through it: the next hop's
// endpoint, or the destination when the hop is the last. Answers from DNS
// servers are held by the hop that asked for them, for as long as their TTL
// allows, and go with it when the hop is rebuilt.
#[derive(Clone)]
pub enum Naming {
    // Weaver resolves the name with the host's own DNS.
    Host,
    // Weaver asks these servers in order, from the route's egress, and
    // judges their answers by `trust`.
    Servers {
        servers: Vec<DnsServer>,
        trust: Trust,
        egress: Arc<dyn Dialer>,
        answers: Arc<ResolutionCache<DialError>>,
        // The TLS sessions these servers are resumed with, the connections
        // kept to them between lookups and the DNSSEC validator, held apart
        // from every other naming's.
        sessions: Arc<crate::dns::DnsSessions>,
    },
    // The proxy is handed the name and resolves it.
    Proxy,
    // These servers are asked in order, through the proxy, and their
    // answers judged by `trust`.
    ProxyServers {
        servers: Vec<DnsServer>,
        trust: Trust,
        answers: Arc<ResolutionCache<DialError>>,
        sessions: Arc<crate::dns::DnsSessions>,
    },
    // Nothing may answer: every lookup fails, saying why.
    Refused(NamesRefused),
    // An I2P proxy's: it is handed every name, whatever the names of the
    // route dialling it say, and only I2P names. An address, or any other
    // name, is refused before anything is sent or asked. Every other naming
    // refuses an I2P name alike.
    I2pOnly,
}

impl Naming {
    pub fn servers(servers: Vec<DnsServer>, trust: Trust, egress: Arc<dyn Dialer>) -> Self {
        Self::Servers {
            servers,
            trust,
            egress,
            answers: Default::default(),
            sessions: Default::default(),
        }
    }
    pub fn proxy_servers(servers: Vec<DnsServer>, trust: Trust) -> Self {
        Self::proxy_servers_with(servers, trust, Default::default())
    }
    // The same, its TLS sessions and validator trusting a test's own roots.
    #[cfg(test)]
    pub(crate) fn proxy_servers_trusting(
        servers: Vec<DnsServer>,
        trust: Trust,
        roots: Arc<crate::dns::TrustRoots>,
    ) -> Self {
        Self::proxy_servers_with(
            servers,
            trust,
            crate::dns::DnsSessions::with_roots(Some(roots)),
        )
    }
    // `proxy_servers` and `servers` with a test's own built-in trust, read
    // without the host's store, so no lookup awaits the process-wide build.
    #[cfg(test)]
    pub(crate) fn proxy_servers_own(servers: Vec<DnsServer>, trust: Trust) -> Self {
        Self::proxy_servers_trusting(servers, trust, crate::dns::TrustRoots::own())
    }
    #[cfg(test)]
    pub(crate) fn servers_own(
        servers: Vec<DnsServer>,
        trust: Trust,
        egress: Arc<dyn Dialer>,
    ) -> Self {
        Self::Servers {
            servers,
            trust,
            egress,
            answers: Default::default(),
            sessions: Arc::new(crate::dns::DnsSessions::with_roots(Some(
                crate::dns::TrustRoots::own(),
            ))),
        }
    }
    fn proxy_servers_with(
        servers: Vec<DnsServer>,
        trust: Trust,
        sessions: crate::dns::DnsSessions,
    ) -> Self {
        Self::ProxyServers {
            servers,
            trust,
            answers: Default::default(),
            sessions: Arc::new(sessions),
        }
    }
    // Whether a dial of `target` may go through a hop of this naming: an I2P
    // name goes through an I2P proxy alone, and nothing else goes through
    // one, an address pinned or named included. Refused before anything is
    // sent or asked.
    pub(crate) fn admit(&self, target: &Target) -> Result<(), DialError> {
        self.admits(&target.host, &target.addresses)
            .map_err(|refused| refused_toward(&target.purpose, refused))
    }
    // The same of a lookup of `host`.
    fn admits(&self, host: &str, pinned: &[IpAddr]) -> Result<(), DialError> {
        match self {
            Self::I2pOnly => {
                if pinned.is_empty() && crate::i2p::is_i2p_name(host) {
                    return Ok(());
                }
                let refused = DialError::NotAnI2pName {
                    host: crate::i2p::shown(host),
                };
                record::failed(host, LookupFailure::Other, || refused.to_string());
                Err(refused)
            }
            Self::Host
            | Self::Servers { .. }
            | Self::Proxy
            | Self::ProxyServers { .. }
            | Self::Refused(_) => admits_off_i2p(host),
        }
    }
    // What `host` resolves to for a dial through `hop`, the hop of proxy
    // `proxy`, or `Unresolved` when the proxy is handed the name.
    pub(crate) async fn resolve(
        &self,
        hop: &dyn Dialer,
        proxy: u32,
        host: &str,
        timeout: Duration,
    ) -> Result<Resolution, DialError> {
        self.admits(host, &[])?;
        if let Ok(ip) = host.parse() {
            return Ok(Resolution::Addresses(vec![ip]));
        }
        let resolver = self.resolver(hop);
        resolver.refuse(host)?;
        record::asking(host, || resolver.asker(proxy));
        // Each naming value holds its own answers. A lookup says how it was
        // judged, and a caller that joins it or finds its answer held notes
        // the same. A lookup that was refused is an error, which the cache
        // never holds.
        let resolving = resolver.lookup(host);
        let resolved = match tokio::time::timeout(timeout, resolving).await {
            Ok(resolved) => resolved.inspect_err(|error| record::failed_saying(host, error))?,
            Err(_) => {
                let timed_out = ResolveTimedOut {
                    host: crate::i2p::shown(host),
                };
                record::failed(host, LookupFailure::TimedOut, || timed_out.to_string());
                return Err(DialError::Destination(io::Error::new(
                    io::ErrorKind::TimedOut,
                    timed_out,
                )));
            }
        };
        Ok(match resolved {
            None => Resolution::Unresolved,
            Some(addresses) if addresses.is_empty() => {
                record::failed(host, LookupFailure::NoAddress, || {
                    NO_ADDRESS_RESOLVED.to_owned()
                });
                return Err(DialError::Destination(io::Error::other(ResolutionFailed)));
            }
            Some(addresses) => {
                record::found(host, &addresses);
                Resolution::Addresses(addresses)
            }
        })
    }
    // Drops what this naming holds for `host`, after none of the addresses
    // it gave through `hop` could be reached.
    fn forget(&self, hop: &dyn Dialer, host: &str) {
        self.resolver(hop).forget(host);
    }
    // The resolver this naming stands for, for one lookup through `hop`:
    // the hop's own dial, or the leg's egress for servers asked from it.
    // The one place a `HostResolver` is built, and today the one caller of
    // the `ListResolver` constructors. `SessionHop::resolve` asks a
    // WireGuard tunnel's own resolver itself, outside this trait.
    fn resolver<'a>(&'a self, hop: &'a dyn Dialer) -> Resolving<'a> {
        match self {
            Self::Host => Resolving::Host(HostResolver(())),
            Self::Proxy | Self::I2pOnly => Resolving::Exit(ExitResolver),
            Self::Servers {
                servers,
                trust,
                egress,
                answers,
                sessions,
            } => Resolving::Listed(ListResolver::at_egress(
                servers,
                *trust,
                egress.as_ref(),
                answers,
                sessions,
            )),
            Self::ProxyServers {
                servers,
                trust,
                answers,
                sessions,
            } => Resolving::Listed(ListResolver::through_hop(
                servers, *trust, hop, answers, sessions,
            )),
            Self::Refused(reason) => Resolving::Refusing(Refusing(reason)),
        }
    }
}

// Refuses an I2P name on a leg that does not end at an I2P proxy, before any
// resolver is asked: only an I2P router finds one, and anything else asked
// learns what was looked for.
fn admits_off_i2p(host: &str) -> Result<(), DialError> {
    if !crate::i2p::is_i2p_name(host) {
        return Ok(());
    }
    let refused = DialError::I2pNameOffI2p {
        host: crate::i2p::shown(host),
    };
    record::failed(host, LookupFailure::Other, || refused.to_string());
    Err(refused)
}

// A name refused on a dial for `purpose`. A proxy's own address that its
// route cannot dial is the route's failure, not the destination's.
fn refused_toward(purpose: &Purpose, refused: DialError) -> DialError {
    if matches!(purpose, Purpose::ProxyEndpoint { .. }) {
        return DialError::Egress(io::Error::other(crate::HopFault::Dial(Box::new(refused))));
    }
    refused
}

// The resolver a naming stands for, borrowed from it for one lookup. One
// lookup builds one, so the choice among them is made once per lookup.
enum Resolving<'a> {
    Host(HostResolver),
    Exit(ExitResolver),
    Listed(ListResolver<'a>),
    Refusing(Refusing<'a>),
}

impl Resolver for Resolving<'_> {
    fn refuse(&self, host: &str) -> Result<(), DialError> {
        match self {
            Self::Host(host_dns) => host_dns.refuse(host),
            Self::Exit(exit) => exit.refuse(host),
            Self::Listed(listed) => listed.refuse(host),
            Self::Refusing(refusing) => refusing.refuse(host),
        }
    }
    fn asker(&self, proxy: u32) -> Asker {
        match self {
            Self::Host(host_dns) => host_dns.asker(proxy),
            Self::Exit(exit) => exit.asker(proxy),
            Self::Listed(listed) => listed.asker(proxy),
            Self::Refusing(refusing) => refusing.asker(proxy),
        }
    }
    async fn lookup(&self, host: &str) -> dns::Answer {
        match self {
            Self::Host(host_dns) => host_dns.lookup(host).await,
            Self::Exit(exit) => exit.lookup(host).await,
            Self::Listed(listed) => listed.lookup(host).await,
            Self::Refusing(refusing) => refusing.lookup(host).await,
        }
    }
    fn forget(&self, host: &str) {
        match self {
            Self::Host(host_dns) => host_dns.forget(host),
            Self::Exit(exit) => exit.forget(host),
            Self::Listed(listed) => listed.forget(host),
            Self::Refusing(refusing) => refusing.forget(host),
        }
    }
}

// The host's own DNS, for a naming that says Host. It asks through
// `host_dns` alone. Its field is private to this module, so only `pipe` and
// its submodules can build one; `Naming::resolver` is the only place that
// does.
struct HostResolver(());

impl Resolver for HostResolver {
    fn asker(&self, _proxy: u32) -> Asker {
        Asker::host()
    }
    async fn lookup(&self, host: &str) -> dns::Answer {
        lookup(host).await.map(Some)
    }
    fn forget(&self, host: &str) {
        crate::resolution::forget_host(host);
    }
}

// Whether a WireGuard tunnel's own resolver can serve servers asked by
// `trust`. It speaks only plain DNS to port 53 of the servers the tunnel
// was built with, and checks no signature, so any other wire, port or
// trust is asked by Weaver's own client through the hop instead. It also
// asks only the first server it was built with, so a list of more than one
// is asked by Weaver's client too, every server in its turn.
fn tunnel_resolver_serves(servers: &[DnsServer], trust: Trust) -> bool {
    trust == Trust::AsSent
        && servers.len() <= 1
        && servers
            .iter()
            .all(|server| *server == DnsServer::plain(server.address.ip()))
}

// What the host's own DNS resolves `host` to.
async fn lookup(host: &str) -> Result<Vec<IpAddr>, DialError> {
    let mut addresses = host_dns::lookup(host)
        .await
        .map_err(DialError::Destination)?;
    addresses.sort();
    Ok(addresses)
}

// The host's own DNS, asked only where a leg's naming is Host: a direct
// egress leg always, and a proxy hop whose profile says Host. These are the
// only callers of the host resolver, and nothing outside this module can
// reach them; every other lookup goes through a leg's naming.
mod host_dns {
    use std::{io, net::IpAddr};

    #[expect(
        clippy::disallowed_methods,
        reason = "the one caller of the host resolver, for a leg whose naming is Host"
    )]
    pub(super) async fn lookup(host: &str) -> io::Result<Vec<IpAddr>> {
        crate::resolution::host_lookup(host).await
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the one blocking caller of the host resolver, for a leg whose naming is Host"
    )]
    pub(super) fn lookup_blocking(host: &str) -> io::Result<Vec<IpAddr>> {
        crate::resolution::host_lookup_blocking(host)
    }
}

// Whether a dial that resolved `target` itself failed at the destination,
// so the addresses it was given may be stale.
fn unreached(target: &Target, error: &DialError) -> bool {
    target.addresses.is_empty()
        && match error {
            DialError::Destination(_) | DialError::Refused(_) => true,
            // A proxy answered that it could not reach an address it was handed.
            DialError::Hop { source, .. } => crate::transport::is_destination_unreachable(source),
            DialError::Skipped(_)
            | DialError::AtCapacity(_)
            | DialError::SessionBudget
            | DialError::Bind(_)
            | DialError::Egress(_)
            | DialError::I2p(_)
            | DialError::I2pNameOffI2p { .. }
            | DialError::NotAnI2pName { .. }
            | DialError::Timeout { .. }
            | DialError::Fatal(_) => false,
        }
}

// The destinations a hop asks its proxy for, in order: each address the
// caller pinned, else each address the hop resolves the host to, else the
// host itself, for the proxy to resolve.
async fn hop_destinations(hop: &dyn Dialer, target: &Target) -> Result<Vec<String>, DialError> {
    if !target.addresses.is_empty() {
        return Ok(target.addresses.iter().map(ToString::to_string).collect());
    }
    Ok(match hop.resolve(&target.host).await? {
        Resolution::Addresses(addresses) => addresses.iter().map(ToString::to_string).collect(),
        Resolution::Unresolved => vec![target.host.clone()],
    })
}

#[derive(Debug)]
pub enum Resolution {
    Addresses(Vec<IpAddr>),
    Unresolved,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DialPath {
    pub egress: u32,
    pub leg: Option<usize>,
    pub rung: Option<usize>,
    pub pool: Option<u32>,
    pub member: Option<u32>,
    pub proxies: Vec<u32>,
}

pub enum DialedStream {
    Socket(tokio::net::TcpStream),
    Tunnel(Box<dyn TunnelStream>),
}

impl DialedStream {
    pub fn into_tunnel(self) -> Box<dyn TunnelStream> {
        match self {
            Self::Socket(socket) => Box::new(socket),
            Self::Tunnel(stream) => stream,
        }
    }
    pub fn tcp(&self) -> Option<&tokio::net::TcpStream> {
        match self {
            Self::Socket(socket) => Some(socket),
            Self::Tunnel(_) => None,
        }
    }
}

impl AsyncRead for DialedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Socket(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tunnel(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}
impl AsyncWrite for DialedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Self::Socket(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tunnel(s) => Pin::new(s).poll_write(cx, buf),
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Socket(s) => Pin::new(s).poll_flush(cx),
            Self::Tunnel(s) => Pin::new(s).poll_flush(cx),
        }
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Socket(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tunnel(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

// One-shot greeting/authentication evidence. Dropping an unreported setup is cancellation.
pub struct SetupHandle(Option<Box<dyn FnOnce(bool) + Send + Sync>>);
impl SetupHandle {
    pub fn new(report: impl FnOnce(bool) + Send + Sync + 'static) -> Self {
        Self(Some(Box::new(report)))
    }
    pub fn complete(mut self, success: bool) {
        if let Some(report) = self.0.take() {
            report(success);
        }
    }
}

pub struct Dialed {
    pub stream: DialedStream,
    pub outcome: Arc<ConnectionOutcome>,
    pub path: DialPath,
    pub peer: Option<SocketAddr>,
    pub source: Option<SocketAddr>,
    pub setup: Option<SetupHandle>,
    // The stream's read mark, when its bytes reach a socket that takes one
    // unchanged.
    pub read_mark: Option<crate::ReadMark>,
}
impl Dialed {
    // Preserve outcome ownership when adapting a pipe to a tunnel consumer.
    pub fn into_observed_stream(self) -> Box<dyn TunnelStream> {
        Box::new(OutcomeStream::new(self.stream, self.outcome, None, None))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{}", NO_ADDRESS_RESOLVED)]
pub struct ResolutionFailed;

// A lookup that ran out the window `Naming::resolve` gave it. It says what
// that error always said; the type lets a hop the lookup went through tell
// it from every other failure without reading the text.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{RESOLVE_TIMED_OUT}: {host}")]
pub struct ResolveTimedOut {
    pub(crate) host: String,
}

// The host's own resolver found nothing for a name, for the reason the
// system gave. The type lets every reader tell a lookup that failed from a
// socket that did, without reading the system's words.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{said}")]
pub struct HostLookupFailed {
    pub failure: LookupFailure,
    said: String,
}

impl HostLookupFailed {
    // `error`, as the host resolver returned it, with the same kind. The
    // system gives no code for why a lookup failed, only words, so this is
    // the one place those words are read: once, into a variant.
    pub fn of(error: io::Error) -> io::Error {
        let said = error.to_string();
        io::Error::new(
            error.kind(),
            Self {
                failure: record::host_said(&said),
                said,
            },
        )
    }
}

// The egress has no route to the peer through what it is bound to.
#[derive(Clone, Debug, thiserror::Error)]
#[error("{NO_ROUTE_VIA}{via}: {said}")]
pub struct NoRouteVia {
    pub(crate) via: String,
    pub(crate) said: String,
}

impl NoRouteVia {
    // No route through `via`, as the system said it.
    pub fn new(via: impl Into<String>, said: impl Into<String>) -> Self {
        Self {
            via: via.into(),
            said: said.into(),
        }
    }
}

impl ResolveTimedOut {
    // Whether `error` is a lookup that ran out its window.
    fn is(error: &DialError) -> bool {
        matches!(error, DialError::Destination(source)
            if source.get_ref().is_some_and(|inner| inner.is::<Self>()))
    }
}

// A route with no room for a dial: the signals that fire when room may have
// freed, and the demands its refusals left. A side presses for as long as
// whoever wants the socket holds the error, or the demands taken from it.
#[derive(Clone, Debug, Default)]
pub struct Capacity {
    pub waits: Vec<Arc<Notify>>,
    pub demand: Vec<Demand>,
}

impl Capacity {
    pub fn extend(&mut self, other: Self) {
        self.waits.extend(other.waits);
        self.demand.extend(other.demand);
    }
}

impl From<Vec<Arc<Notify>>> for Capacity {
    fn from(waits: Vec<Arc<Notify>>) -> Self {
        Self {
            waits,
            demand: Vec::new(),
        }
    }
}

impl From<Refused> for Capacity {
    fn from(refused: Refused) -> Self {
        Self {
            waits: vec![refused.freed.notify()],
            demand: refused.demand.into_iter().collect(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DialError {
    #[error("{0}")]
    Skipped(Skip),
    #[error("all route legs are at capacity")]
    AtCapacity(Capacity),
    // The WireGuard session budget has no session left for the dial. Read as
    // `Skipped` is everywhere but `is_capacity`: no evidence, the same text.
    #[error("{}", SESSION_BUDGET_EXHAUSTED)]
    SessionBudget,
    #[error("egress binding failed: {0}")]
    Bind(io::Error),
    #[error("egress connection failed: {0}")]
    Egress(io::Error),
    #[error("proxy {proxy}: {source}")]
    Hop { proxy: u32, source: TunnelError },
    #[error("destination connection failed: {0}")]
    Destination(io::Error),
    #[error("destination refused the connection: {0}")]
    Refused(io::Error),
    // What an I2P leg's router answered: the destination's fault or the
    // router's, by its cause.
    #[error("{0}")]
    I2p(weaver_i2p_proto::session::Fault),
    // An I2P name on a leg that does not end at an I2P proxy. No resolver
    // was asked and nothing was sent.
    #[error("{host} is an I2P name, and this path does not end at an I2P proxy")]
    I2pNameOffI2p { host: String },
    // An address or another name on an I2P leg. Nothing was sent.
    #[error("{host} cannot be reached through an I2P proxy: it reaches only I2P names")]
    NotAnI2pName { host: String },
    #[error("{stage} timed out")]
    Timeout { stage: TimedOut },
    #[error("{0}")]
    Fatal(TunnelError),
}

// What ran out of time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TimedOut {
    // A route's whole dial, over every leg it may try.
    NetworkRoute,
    // The dial of one leg of a weighted route.
    RouteLeg,
    // An attempt of the fetch with this label, before its dial went through.
    Fetch { label: &'static str },
    // A stage of the path, by the name it describes itself with.
    Stage(String),
    // A pool member's session preparation ahead of a dial.
    Preparation { member: u32 },
    // A dial through a pool member whose session was up.
    Member { member: u32 },
}

impl std::fmt::Display for TimedOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NetworkRoute => f.write_str("network route"),
            Self::RouteLeg => f.write_str("route leg"),
            Self::Fetch { label } => write!(f, "{label} route"),
            Self::Stage(stage) => f.write_str(stage),
            Self::Preparation { member } => write!(f, "pool member {member} preparation"),
            Self::Member { member } => write!(f, "pool member {member}"),
        }
    }
}

// The reason a dial gives when the WireGuard session budget has no session
// left for it: what `DialError::SessionBudget` says.
pub const SESSION_BUDGET_EXHAUSTED: &str =
    "WireGuard session budget is exhausted; retry after an idle session retires";

// The stage a tunnel was to ride on, which carries no datagrams.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum NoCarrier {
    // It dials nothing itself, for this reason.
    #[error("{0}")]
    Unavailable(Box<Skip>),
    // It dials, by the name it describes itself with.
    #[error("{0}")]
    Stage(String),
}

impl NoCarrier {
    pub fn of(stage: &dyn Dialer) -> Self {
        match stage.unavailable() {
            Some(skip) => Self::Unavailable(Box::new(skip.clone())),
            None => Self::Stage(stage.describe()),
        }
    }
}

// Why a dial was not attempted: nothing was sent, and it is no evidence
// about the path.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Skip {
    #[error("all rungs are unavailable")]
    RungsUnavailable,
    #[error("{host}: this rung resolves it to none of the addresses checked")]
    NoneOfCheckedAddresses { host: String },
    #[error("no compatible destination address")]
    NoCompatibleAddress,
    #[error("no destination")]
    NoDestination,
    #[error("carries datagrams only")]
    DatagramsOnly,
    #[error("takes connections only")]
    ConnectionsOnly,
    #[error("names only")]
    NamesOnly,
    #[error("leg revoked")]
    LegRevoked,
    #[error("leg stream limit reached")]
    LegStreamLimit,
    #[error("leg changed during feed connection")]
    LegChanged,
    #[error("leg changed during connection setup")]
    LegChangedInSetup,
    #[error("the member held is not an I2P leg")]
    NotI2pLeg,
    #[error("route changed")]
    RouteChanged,
    #[error("source address refused")]
    SourceRefused,
    #[error("no enabled pool member")]
    NoPoolMember,
    #[error("pool member changed")]
    PoolMemberChanged,
    #[error("pool member removed")]
    PoolMemberRemoved,
    #[error("pool members changed")]
    PoolMembersChanged,
    #[error("pool stopped")]
    PoolStopped,
    // No member of a pool could be tried, and the last try ended this way.
    #[error("no pool member answered: {0}")]
    NoCandidate(io::ErrorKind),
    #[error("proxy {0} is disabled")]
    ProxyDisabled(u32),
    #[error("pool {0} is disabled")]
    PoolDisabled(u32),
    #[error("proxy {beneath} cannot carry proxy {proxy}: {carrier}")]
    CannotCarry {
        beneath: u32,
        proxy: u32,
        carrier: NoCarrier,
    },
    #[error("egress {0} is missing")]
    EgressMissing(u32),
    // A pool member a holder kept is no longer the pool's.
    #[error("pool {pool} stopped")]
    PoolGone { pool: u32 },
    #[error("proxy {proxy} is no longer a member of pool {pool}")]
    NotAMember { proxy: u32, pool: u32 },
    #[error("proxy {proxy} changed in pool {pool}")]
    MemberReplaced { proxy: u32, pool: u32 },
}

impl DialError {
    // Why the far end, not the route, could not be reached, as a tunnel's
    // dial names it. None when the failure is the route's.
    pub fn dial_cause(&self) -> Option<crate::DialCause> {
        use crate::{DialCause, NameFault};
        match self {
            Self::Refused(_) => Some(DialCause::Refused),
            Self::Destination(error) => Some(match error.get_ref() {
                Some(inner) if inner.is::<ResolveTimedOut>() => {
                    DialCause::Name(NameFault::Unanswered)
                }
                Some(inner) if inner.is::<ResolutionFailed>() || inner.is::<HostLookupFailed>() => {
                    DialCause::Name(NameFault::Unknown)
                }
                _ if error.kind() == io::ErrorKind::TimedOut => DialCause::ConnectSilent,
                _ => DialCause::Unreachable,
            }),
            Self::I2p(weaver_i2p_proto::session::Fault::Name(_)) => {
                Some(DialCause::Name(NameFault::Unknown))
            }
            Self::I2p(fault) if fault.is_destinations() => Some(DialCause::Unreachable),
            Self::I2pNameOffI2p { .. } | Self::NotAnI2pName { .. } => Some(DialCause::Unreachable),
            Self::Skipped(_)
            | Self::AtCapacity(_)
            | Self::SessionBudget
            | Self::Bind(_)
            | Self::Egress(_)
            | Self::Hop { .. }
            | Self::I2p(_)
            | Self::Timeout { .. }
            | Self::Fatal(_) => None,
        }
    }
    // Whether the dial failed past a path that was open: the far end could
    // not be reached, by the path's own dial or its proxy's word, or has no
    // address the path can dial. False when the path itself is closed, down,
    // full or changing.
    pub fn is_destinations(&self) -> bool {
        match self {
            Self::Refused(_)
            | Self::Destination(_)
            | Self::I2pNameOffI2p { .. }
            | Self::NotAnI2pName { .. } => true,
            Self::Hop { source, .. } => crate::transport::is_destination_unreachable(source),
            Self::I2p(fault) => fault.is_destinations(),
            Self::Skipped(
                Skip::NoneOfCheckedAddresses { .. }
                | Skip::NoCompatibleAddress
                | Skip::NoDestination,
            ) => true,
            Self::Timeout { stage } => match stage {
                TimedOut::Member { .. } => true,
                TimedOut::NetworkRoute
                | TimedOut::RouteLeg
                | TimedOut::Fetch { .. }
                | TimedOut::Stage(_)
                | TimedOut::Preparation { .. } => false,
            },
            Self::Skipped(_)
            | Self::AtCapacity(_)
            | Self::SessionBudget
            | Self::Bind(_)
            | Self::Egress(_)
            | Self::Fatal(_) => false,
        }
    }
    pub fn is_evidence(&self) -> bool {
        !matches!(
            self,
            Self::Skipped(_) | Self::AtCapacity(_) | Self::SessionBudget
        )
    }
    // A refusal for room, not a fault: a full tunnel or socket share, or no
    // session left in the WireGuard session budget. The path works; it has
    // room again once a socket or a session closes.
    pub fn is_capacity(&self) -> bool {
        matches!(self, Self::AtCapacity(_) | Self::SessionBudget)
    }
    // Only positively attributed path failures can cool a leg or rung.
    pub fn is_path_evidence(&self) -> bool {
        match self {
            Self::Bind(_)
            | Self::Egress(_)
            | Self::Hop { .. }
            | Self::Timeout { .. }
            | Self::Fatal(_) => true,
            Self::I2p(fault) => fault.is_routers(),
            Self::Skipped(_)
            | Self::AtCapacity(_)
            | Self::SessionBudget
            | Self::Destination(_)
            | Self::Refused(_)
            | Self::I2pNameOffI2p { .. }
            | Self::NotAnI2pName { .. } => false,
        }
    }
    pub fn destination(error: io::Error) -> Self {
        if error
            .get_ref()
            .is_some_and(|source| source.is::<ResolutionFailed>())
        {
            return Self::Destination(error);
        }
        match error.kind() {
            io::ErrorKind::AddrNotAvailable
            | io::ErrorKind::NotFound
            | io::ErrorKind::PermissionDenied
            | io::ErrorKind::Unsupported
            | io::ErrorKind::InvalidInput => Self::Bind(error),
            io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset => {
                Self::Refused(error)
            }
            _ => Self::Destination(error),
        }
    }
    fn hop(proxy: u32, source: TunnelError) -> Self {
        if matches!(source, TunnelError::HostKeyMismatch { .. }) {
            Self::Fatal(source)
        } else if let TunnelError::AtCapacity { freed, .. } = &source {
            // A full tunnel is working; it has room again once a socket closes.
            Self::AtCapacity(vec![freed.notify()].into())
        } else if matches!(
            &source,
            TunnelError::Dial {
                cause: crate::error::DialCause::ChannelRefused(
                    crate::error::ChannelRefusal::AdministrativelyProhibited
                ),
                ..
            }
        ) {
            // The proxy answered and refused to forward at all. That is the
            // proxy's policy, not the destination, so it is evidence against
            // the path, as an HTTP proxy refusing CONNECT is.
            Self::Hop { proxy, source }
        } else if matches!(source, TunnelError::Dial { .. }) {
            Self::Destination(io::Error::other(source))
        } else {
            Self::Hop { proxy, source }
        }
    }
}

impl Replicate for DialError {
    fn replicate(&self) -> Self {
        match self {
            Self::Skipped(reason) => Self::Skipped(reason.clone()),
            Self::AtCapacity(capacity) => Self::AtCapacity(capacity.clone()),
            Self::SessionBudget => Self::SessionBudget,
            Self::Bind(error) => Self::Bind(error.replicate()),
            Self::Egress(error) => Self::Egress(error.replicate()),
            Self::Hop { proxy, source } => Self::Hop {
                proxy: *proxy,
                source: source.clone(),
            },
            Self::Destination(error) => Self::Destination(error.replicate()),
            Self::Refused(error) => Self::Refused(error.replicate()),
            Self::I2p(fault) => Self::I2p(*fault),
            Self::I2pNameOffI2p { host } => Self::I2pNameOffI2p { host: host.clone() },
            Self::NotAnI2pName { host } => Self::NotAnI2pName { host: host.clone() },
            Self::Timeout { stage } => Self::Timeout {
                stage: stage.clone(),
            },
            Self::Fatal(source) => Self::Fatal(source.clone()),
        }
    }
}

// An SSH server refuses a forwarding request it will not serve with
// `administratively prohibited`; the destination was never tried.
// A proxy hop known to be failing, and what its last attempt came to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailingHop {
    pub proxy: u32,
    pub fault: ProxyFault,
}

// What a proxy hop's own last attempt came to. The hop keeps it itself, so
// a path can name its first failing hop however the failure travelled up: a
// hop stacked on a broken one fails too, and its error names only itself.
// `wait` is the hop's own timeout, which a fault that ran out of time names.
//
// A watched hop tells its watcher each time it turns: it works after it was
// untried or failing, or it fails after it was untried or working. Failing
// for its egress and failing for itself count as two turns.
//
// A hop that answered within `LIVE_WINDOW` is alive. A wait that runs out on
// it is then the destination's, and says nothing of the hop.
#[derive(Default)]
pub struct HopFailure {
    state: Mutex<HopState>,
    watcher: Option<Arc<dyn HopWatcher>>,
}

#[derive(Default)]
enum HopState {
    #[default]
    Untried,
    // When the hop last answered, if it has since it last failed.
    Working(Option<tokio::time::Instant>),
    Failing(ProxyFault),
}

// How long a hop's last answer keeps it known alive. Two minutes is
// WireGuard's REKEY_AFTER_TIME, the window in which proxy-tunnels takes a
// handshake as proof that a tunnel is up. SSH keepalives (30 s, three missed)
// and QUIC's idle timeout (90 s) find a dead session sooner.
pub const LIVE_WINDOW: Duration = Duration::from_secs(120);

// Whether `error` is a wait that ran out on the hop, with no answer from it:
// Weaver's own timeout, or the HTTP/3 engine's deadline for a whole dial.
fn ran_out(error: &DialError) -> bool {
    match error {
        DialError::Timeout { .. } => true,
        DialError::Hop { source, .. } => fault::is_http3_dial_deadline(source),
        DialError::Skipped(_)
        | DialError::AtCapacity(_)
        | DialError::SessionBudget
        | DialError::Bind(_)
        | DialError::Egress(_)
        | DialError::Destination(_)
        | DialError::Refused(_)
        | DialError::I2p(_)
        | DialError::I2pNameOffI2p { .. }
        | DialError::NotAnI2pName { .. }
        | DialError::Fatal(_) => false,
    }
}

// What a wait that ran out on a live hop comes to: the destination did not
// answer, or, when the destination is the next hop's endpoint, that hop did
// not.
fn unanswered(target: &Target, destination: &str, proxy: u32) -> DialError {
    match target.purpose {
        Purpose::ProxyEndpoint { proxy: next, .. } => DialError::Hop {
            proxy: next,
            source: crate::transport::hop_before(destination, target.port, Reply::Silent),
        },
        _ => DialError::Destination(io::Error::new(
            io::ErrorKind::TimedOut,
            crate::HopFault::Unanswered {
                target: fault::authority(destination, target.port),
                proxy,
            },
        )),
    }
}

// What a blocking lookup's failure comes to: a socket's own error, else the
// dial's failure carried whole.
fn blocking_lookup_failed(error: DialError) -> io::Error {
    match error {
        DialError::Destination(error) | DialError::Egress(error) | DialError::Refused(error) => {
            error
        }
        error => io::Error::other(crate::HopFault::Dial(Box::new(error))),
    }
}

// What a dial from an egress comes to when its time runs out waiting for
// `wait`.
fn destination_timed_out(wait: crate::DestinationWait) -> DialError {
    DialError::Destination(io::Error::new(
        io::ErrorKind::TimedOut,
        crate::HopFault::DestinationTimedOut(wait),
    ))
}

// Told when a watched hop turns: it works, it fails, or it fails in a way
// that answers differently whether the fault is its egress's or its key went
// unanswered. The same failure said again is not told. It is called with the
// hop's state held, so turns arrive in order; it must not dial or wait.
pub trait HopWatcher: Send + Sync {
    fn working(&self);
    fn failing(&self, fault: &ProxyFault);
}

impl HopFailure {
    // A record that tells `watcher` each time the hop turns.
    pub fn watched(watcher: Arc<dyn HopWatcher>) -> Self {
        Self {
            state: Mutex::default(),
            watcher: Some(watcher),
        }
    }
    // Records `error` when it is evidence against the hop. A destination
    // the hop answered for clears the record, and an attempt that was never
    // made, such as one skipped for capacity, says nothing either way.
    fn note(&self, error: &DialError, wait: Duration) {
        match error {
            DialError::Hop { source, .. } => self.blame(source, wait),
            error if error.is_path_evidence() => self.record(error.fault(wait)),
            error if error.is_evidence() => self.clear(),
            _ => {}
        }
    }
    // The hop's own endpoint could not be reached from the stage beneath.
    fn unreachable(&self, source: &io::Error, wait: Duration) {
        self.record(fault::from_io(source, wait));
    }
    // Records what the hop's tunnel said.
    fn blame(&self, source: &TunnelError, wait: Duration) {
        self.record(fault::classify(source, wait));
    }
    fn record(&self, fault: ProxyFault) {
        let mut state = self.state.lock().expect("hop failure");
        // Failing for the egress and failing for the hop itself are two
        // turns: the egress's fault says nothing of the proxy beyond it. So
        // are failing with the hop's key unanswered and failing otherwise:
        // only the first is mended by another key.
        let turned = match &*state {
            HopState::Failing(before) => {
                before.is_egress_own() != fault.is_egress_own()
                    || before.key_unanswered() != fault.key_unanswered()
            }
            HopState::Untried | HopState::Working(_) => true,
        };
        if turned && let Some(watcher) = &self.watcher {
            watcher.failing(&fault);
        }
        *state = HopState::Failing(fault);
    }
    // The hop answered.
    fn clear(&self) {
        self.work(Some(tokio::time::Instant::now()));
    }
    // The hop did its part without a word, such as a proxy that took the
    // request for the next hop and was silent: working, but not heard.
    fn spare(&self) {
        self.work(None);
    }
    fn work(&self, answered: Option<tokio::time::Instant>) {
        let mut state = self.state.lock().expect("hop failure");
        let heard = match *state {
            HopState::Working(heard) => heard,
            HopState::Untried | HopState::Failing(_) => {
                if let Some(watcher) = &self.watcher {
                    watcher.working();
                }
                None
            }
        };
        *state = HopState::Working(answered.or(heard));
    }
    // Whether the hop answered within `LIVE_WINDOW`.
    fn alive(&self) -> bool {
        matches!(
            *self.state.lock().expect("hop failure"),
            HopState::Working(Some(at)) if at.elapsed() < LIVE_WINDOW
        )
    }
    fn of(&self, proxy: u32) -> Option<FailingHop> {
        match &*self.state.lock().expect("hop failure") {
            HopState::Failing(fault) => Some(FailingHop {
                proxy,
                fault: fault.clone(),
            }),
            HopState::Untried | HopState::Working(_) => None,
        }
    }
}

#[async_trait::async_trait]
pub trait Dialer: Send + Sync {
    // Physical NNTP capacity by leg; independent of server health and work permits.
    fn leg_targets(&self) -> Option<tokio::sync::watch::Receiver<Vec<u16>>> {
        None
    }
    // Feedback from consumers whose request outlives connection setup.
    fn report_request(&self, _error: Option<&DialError>) {}
    fn needs_probe(&self) -> bool {
        false
    }
    async fn prepare(&self) -> Result<(), DialError> {
        Ok(())
    }
    async fn retire(&self) {}
    // Returns false when a shared active session could not be retired.
    async fn retire_idle(&self) -> bool {
        self.retire().await;
        true
    }
    fn over_limit_cleared(&self) {}
    fn has_capacity(&self) -> bool {
        true
    }
    // Room for a dial for `purpose` in the share it counts against, or the
    // signals that fire when room may have freed. A path with no shares
    // always has room.
    fn room(&self, _purpose: &Purpose) -> Result<(), Vec<Arc<Notify>>> {
        Ok(())
    }
    fn has_room(&self, purpose: &Purpose) -> bool {
        self.room(purpose).is_ok()
    }
    // As `room`, but where a share is refused only because another holds
    // past what it is given, the refusal carries the share's demand: while
    // the caller holds it, its share presses for the room. A path that
    // cannot press answers as `room` does.
    fn wait_room(&self, purpose: &Purpose) -> Result<(), Capacity> {
        self.room(purpose).map_err(Capacity::from)
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError>;
    async fn resolve(&self, _host: &str) -> Result<Resolution, DialError> {
        Ok(Resolution::Unresolved)
    }
    // Datagrams through this stage, for a WireGuard tunnel stacked on it or
    // a torrent session's UDP. A WireGuard stage carries them, and so does a
    // SOCKS5 hop whose stage beneath carries datagrams to its relay.
    fn datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        None
    }
    // Datagrams a proxy stacked on this stage sends to its UDP relay. An
    // egress sends them from its own sockets; any other stage only through
    // what it carries.
    fn relay_datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        self.datagrams()
    }
    // Datagrams a WireGuard tunnel stacked directly on this stage sends its
    // packets through. They carry every kind of traffic.
    fn carrier_datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        self.datagrams()
    }
    // Stream connections arriving through this stage, for a session that
    // listens on it. Only a WireGuard stage takes them: the hop at the top of
    // a path, so a chain listens at its last hop and only when that is one.
    fn inbound(self: Arc<Self>) -> Option<Arc<dyn Inbound>> {
        None
    }
    // The I2P leg a dial through this stage ends at, when it ends at one:
    // the hop at the top of its path, as `inbound` finds it. Every stage
    // says: a stage that wraps another answers as it does, so no wrapper
    // drops the leg's I2P.
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>>;
    // A datagram socket a direct leg's consumer sends from itself, bound on
    // this stage's egress at `local`'s port. Only an egress binds one: past
    // a proxy, the consumer's datagrams ride the stage.
    fn bind_local_udp(&self, _local: SocketAddr) -> Option<io::Result<LocalUdp>> {
        None
    }
    // The address a datagram to `to` leaves this stage's egress from, or why
    // no route reaches it. Only an egress says: past a proxy, the exit picks.
    fn source_toward(&self, _to: SocketAddr) -> Option<io::Result<IpAddr>> {
        None
    }
    // The IPv6 addresses this stage's egress may send from. Only an egress
    // says: past a proxy, the exit picks.
    fn ipv6_sources(&self) -> Option<io::Result<crate::egress::Ipv6Sources>> {
        None
    }
    // The first proxy hop on this stage's path, counted from the egress,
    // whose own last attempt failed.
    fn failing_hop(&self) -> Option<FailingHop> {
        None
    }
    // The activity guard of the session this stage is, for a tunnel stacked
    // on it to name the session it rides on. Only a session hop has one.
    fn session_activity(&self) -> Option<Arc<tokio::sync::RwLock<()>>> {
        None
    }
    // The keepers of this stage and of every stage beneath it whose sockets
    // a dial through it holds, this stage's first. What is kept open after a
    // dial through this stage (a naming's DNS connection) registers with
    // each, and is handed back only to a dial through this same stage
    // instance. None keeps nothing.
    fn keepers(&self) -> Vec<KeeperRef> {
        Vec::new()
    }
    fn budget(&self) -> Duration;
    async fn shutdown(&self) {}
    fn describe(&self) -> String;
    // Why this stage dials nothing, when it stands for a path that cannot be
    // built.
    fn unavailable(&self) -> Option<&Skip> {
        None
    }
}

pub struct Egress {
    id: u32,
    binding: SocketEgress,
    timeout: Duration,
    // How a name dialled straight out of this egress is resolved when no
    // route's names are in scope. None is the host's own DNS.
    naming: Option<Naming>,
    keeper: Keeper,
}

impl Egress {
    // The egress a route leaves on. Only the proxy runtime builds one, from a
    // saved egress; a dialer that builds its own takes no route.
    pub fn new(id: u32, binding: SocketEgress, timeout: Duration) -> Self {
        Self {
            id,
            binding,
            timeout,
            naming: None,
            keeper: Keeper::default(),
        }
    }
    // This egress, resolving the names dialled straight out of it as
    // `naming` says whenever no route's names are in scope. Host is the
    // host's own DNS.
    pub fn with_naming(mut self, naming: Naming) -> Self {
        self.naming = match naming {
            Naming::Host => None,
            naming => Some(naming),
        };
        self
    }
    // The naming a name dialled out of this egress is resolved by: the
    // names of the route dialling, else this egress's own. None is the
    // host's own DNS.
    fn naming_for(&self, names: Option<&Names>, endpoint: bool) -> Option<Naming> {
        match names {
            Some(names) => match names.at_egress(endpoint) {
                Naming::Host => None,
                naming => Some(naming),
            },
            None => self.naming.clone(),
        }
    }
    // Drops what the naming in use holds for `host`, after none of the
    // addresses it gave could be reached.
    pub fn forget(&self, host: &str) {
        self.forget_named(host, false);
    }
    fn forget_named(&self, host: &str, endpoint: bool) {
        match self.naming_for(Names::current().as_ref(), endpoint) {
            None => crate::resolution::forget_host(host),
            Some(naming) => naming.forget(self, host),
        }
    }
    // What the naming in use resolves `host` to, as addresses this egress
    // can reach, in the order the naming gives them.
    async fn lookup(&self, host: &str, endpoint: bool) -> Result<Vec<IpAddr>, DialError> {
        admits_off_i2p(host)?;
        let addresses = match self.naming_for(Names::current().as_ref(), endpoint) {
            None => host_dns::lookup(host)
                .await
                .map_err(DialError::Destination)?,
            Some(naming) => match naming.resolve(self, 0, host, self.timeout).await? {
                Resolution::Addresses(addresses) => addresses,
                // A naming that hands the name on has no one to hand it to
                // here: the lookup fails rather than going anywhere else.
                Resolution::Unresolved => {
                    return Err(DialError::Destination(io::Error::other(ResolutionFailed)));
                }
            },
        };
        Ok(addresses
            .into_iter()
            .filter(|ip| self.binding.supports_address(*ip))
            .collect())
    }
    pub fn id(&self) -> u32 {
        self.id
    }
    pub fn binding(&self) -> &SocketEgress {
        &self.binding
    }
    pub fn timeout(&self) -> Duration {
        self.timeout
    }
    pub fn connect_error(&self, error: io::Error) -> DialError {
        if !matches!(self.binding, SocketEgress::System)
            && matches!(
                error.kind(),
                io::ErrorKind::NetworkUnreachable | io::ErrorKind::HostUnreachable
            )
        {
            let via = match &self.binding {
                SocketEgress::Interface(name) => name.clone(),
                SocketEgress::SourceAddress(address) => address.to_string(),
                SocketEgress::System => String::new(),
            };
            return DialError::Egress(io::Error::new(
                error.kind(),
                NoRouteVia {
                    via,
                    said: error.to_string(),
                },
            ));
        }
        DialError::destination(error)
    }
    // What this egress's naming gives for `host` that the egress can reach,
    // in the order it gives them, for a direct leg's blocking dialer.
    //
    // The caller must be on a thread that may block, inside `blocking`: a
    // runtime's blocking thread, as `spawn_blocking` gives. Listed servers
    // are asked by blocking that thread on the runtime it belongs to. Asked
    // from anywhere else, a runtime's worker above all, where waiting on the
    // runtime would stall it, the lookup fails at once, and a debug build
    // stops on it. With no runtime the servers cannot be asked, and the
    // lookup fails.
    pub fn resolve_blocking(&self, host: &str) -> io::Result<Vec<IpAddr>> {
        admits_off_i2p(host).map_err(blocking_lookup_failed)?;
        let names = Names::current();
        if self.naming_for(names.as_ref(), false).is_none() {
            return Ok(host_dns::lookup_blocking(host)?
                .into_iter()
                .filter(|ip| self.binding.supports_address(*ip))
                .collect());
        }
        let may_block = MAY_BLOCK.with(Cell::get);
        debug_assert!(
            may_block,
            "a blocking lookup through listed servers runs only inside `blocking`"
        );
        if !may_block {
            return Err(io::Error::other(crate::HopFault::MayNotBlock));
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(io::Error::other)?;
        let looked_up = runtime.block_on(Names::scope(names, self.lookup(host, false)));
        looked_up.map_err(blocking_lookup_failed)
    }
    pub async fn connect_address(&self, peer: SocketAddr) -> Result<Dialed, DialError> {
        self.connect_sized(peer, None).await
    }
    // Dial `peer` from a socket that asks for `send_buffer`, when given one.
    #[expect(
        clippy::disallowed_methods,
        reason = "an egress leg dials the destination"
    )]
    async fn connect_sized(
        &self,
        peer: SocketAddr,
        send_buffer: Option<NonZeroU32>,
    ) -> Result<Dialed, DialError> {
        let dial = self.binding.connect(peer, send_buffer);
        let (stream, sized) = tokio::time::timeout(self.timeout, dial)
            .await
            .map_err(|_| destination_timed_out(crate::DestinationWait::Connect))?
            .map_err(|error| self.connect_error(error))?;
        let source = stream.local_addr().ok();
        let outcome = ConnectionOutcome::default();
        if let Some(sized) = sized {
            outcome.sized(sized);
        }
        Ok(Dialed {
            stream: DialedStream::Socket(stream),
            outcome: Arc::new(outcome),
            path: DialPath {
                egress: self.id,
                ..Default::default()
            },
            peer: Some(peer),
            source,
            setup: None,
            read_mark: None,
        })
    }
}

impl UdpSocketFactory for Egress {
    #[expect(clippy::disallowed_methods, reason = "an egress leg's datagram socket")]
    fn bind(&self, peer: SocketAddr) -> io::Result<std::net::UdpSocket> {
        self.binding
            .bind_udp(peer)
            .inspect(|_| record::bound(peer, false))
    }
}

#[async_trait::async_trait]
impl Dialer for Egress {
    // An egress is no I2P leg.
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
        None
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        admits_off_i2p(&target.host).map_err(|refused| refused_toward(&target.purpose, refused))?;
        let started = tokio::time::Instant::now();
        let endpoint = matches!(target.purpose, Purpose::ProxyEndpoint { .. });
        let send_buffer = send_buffer::send_bytes(&target.purpose);
        let attempt = async {
            let peers: Vec<_> = if target.addresses.is_empty() {
                self.lookup(&target.host, endpoint).await?
            } else {
                target
                    .addresses
                    .iter()
                    .copied()
                    .filter(|ip| self.binding.supports_address(*ip))
                    .collect()
            };
            let peers: Vec<_> = peers
                .into_iter()
                .map(|ip| SocketAddr::new(ip, target.port))
                .collect();
            let mut last = DialError::Skipped(crate::Skip::NoCompatibleAddress);
            for (index, peer) in peers.iter().enumerate() {
                // Reserve part of the remaining budget for every other resolved address.
                let remaining = self.timeout.saturating_sub(started.elapsed());
                let attempt = Self {
                    id: self.id,
                    binding: self.binding.clone(),
                    timeout: remaining / (peers.len() - index) as u32,
                    naming: None,
                    keeper: Keeper::default(),
                };
                match attempt.connect_sized(*peer, send_buffer).await {
                    Ok(stream) => {
                        record::connected(&target.host, peer.ip());
                        return Ok(stream);
                    }
                    Err(error) => last = error,
                }
            }
            Err(last)
        };
        let result = tokio::time::timeout(self.timeout, attempt)
            .await
            .unwrap_or_else(|_| {
                Err(destination_timed_out(
                    crate::DestinationWait::ResolutionOrConnect,
                ))
            });
        if let Err(error) = &result
            && unreached(target, error)
        {
            self.forget_named(&target.host, endpoint);
        }
        match (&target.purpose, result) {
            // Failure to reach a proxy endpoint is evidence about the route itself.
            (
                Purpose::ProxyEndpoint { .. },
                Err(DialError::Destination(error) | DialError::Refused(error)),
            ) => Err(DialError::Egress(error)),
            (_, result) => result,
        }
    }
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        let mut addresses = tokio::time::timeout(self.timeout, self.lookup(host, false))
            .await
            .map_err(|_| {
                DialError::Destination(io::Error::new(
                    io::ErrorKind::TimedOut,
                    ResolveTimedOut {
                        host: crate::i2p::shown(host),
                    },
                ))
            })??;
        addresses.sort();
        Ok(Resolution::Addresses(addresses))
    }
    fn relay_datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        Some(Arc::new(socks5_udp::EgressDatagrams(self)))
    }
    fn bind_local_udp(&self, local: SocketAddr) -> Option<io::Result<LocalUdp>> {
        Some(self.binding.bind_udp_at(local).map(LocalUdp::open))
    }
    fn source_toward(&self, to: SocketAddr) -> Option<io::Result<IpAddr>> {
        Some(self.binding.source_toward(to))
    }
    fn ipv6_sources(&self) -> Option<io::Result<crate::egress::Ipv6Sources>> {
        Some(self.binding.ipv6_sources())
    }
    fn keepers(&self) -> Vec<KeeperRef> {
        vec![self.keeper.handle()]
    }
    fn budget(&self) -> Duration {
        self.timeout
    }
    fn describe(&self) -> String {
        format!("egress {}", self.id)
    }
}

pub struct TransportHop {
    pub id: u32,
    pub spec: TransportProxy,
    pub inner: Arc<dyn Dialer>,
    pub timeout: Duration,
    // How a name dialled through this hop is resolved when no route's names
    // are in scope.
    pub naming: Naming,
    // The names of the DNS profile the proxy selects, which its own address
    // is looked up with, whichever route dials.
    pub endpoint_names: Arc<NamesSlot>,
    pub failure: HopFailure,
    // What is kept open through this hop instance; dropped with it.
    keeper: Keeper,
}

impl TransportHop {
    pub fn new(
        id: u32,
        spec: TransportProxy,
        inner: Arc<dyn Dialer>,
        timeout: Duration,
        naming: Naming,
        endpoint_names: Arc<NamesSlot>,
        failure: HopFailure,
    ) -> Self {
        Self {
            id,
            spec,
            inner,
            timeout,
            naming,
            endpoint_names,
            failure,
            keeper: Keeper::default(),
        }
    }

    // The naming a name dialled through this hop is resolved by: the names
    // of the route dialling, else the hop's own.
    fn naming_now(&self) -> Naming {
        match Names::current() {
            Some(names) => names.at_hop(&self.describe(), None),
            None => self.naming.clone(),
        }
    }
    // Asks the proxy for `destination` within `budget`.
    //
    // A proxy that was reached, and then reports that the next hop's
    // endpoint cannot be reached or never answers for it, has done its own
    // part. That failure is the next hop's, so the error names the next hop.
    // For any other destination it stays a failure of this hop's path.
    async fn negotiate(
        &self,
        stream: &mut DialedStream,
        destination: &str,
        target: &Target,
        budget: Duration,
    ) -> Result<(), DialError> {
        let deadline = tokio::time::Instant::now() + budget;
        let timed_out = || DialError::Timeout {
            stage: TimedOut::Stage(self.describe()),
        };
        tokio::time::timeout_at(deadline, self.spec.greet(stream))
            .await
            .map_err(|_| timed_out())?
            .map_err(|error| DialError::hop(self.id, error))?;
        let next = match target.purpose {
            Purpose::ProxyEndpoint { proxy, .. } => Some(proxy),
            _ => None,
        };
        let unreachable = |proxy, reply| DialError::Hop {
            proxy,
            source: crate::transport::hop_before(destination, target.port, reply),
        };
        let connected = tokio::time::timeout_at(
            deadline,
            self.spec.connect(stream, destination, target.port),
        )
        .await;
        match (connected, next) {
            (Ok(Ok(())), _) => Ok(()),
            (Ok(Err(ConnectFailure::Proxy(error))), _) => Err(DialError::hop(self.id, error)),
            (Ok(Err(ConnectFailure::Unreachable(reply))), Some(proxy)) => {
                Err(unreachable(proxy, reply))
            }
            (Ok(Err(ConnectFailure::Unreachable(reply))), None) => Err(DialError::hop(
                self.id,
                self.spec
                    .destination_unreachable(destination, target.port, reply),
            )),
            (Err(_), Some(proxy)) => Err(unreachable(proxy, Reply::Silent)),
            // A SOCKS5 proxy that answered its greeting is up, so the
            // destination is the one that did not answer. An HTTP proxy says
            // nothing before its reply.
            (Err(_), None) if matches!(self.spec.kind, crate::transport::TransportKind::Socks5) => {
                Err(unanswered(target, destination, self.id))
            }
            (Err(_), None) => Err(timed_out()),
        }
    }
}

#[async_trait::async_trait]
impl Dialer for TransportHop {
    // A dial through a proxy hop ends at the proxy, as `inbound` finds no listener here.
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
        None
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        self.naming.admit(target)?;
        let endpoint = Target {
            host: self.spec.host.clone(),
            port: self.spec.port,
            // The endpoint connection carries this one alone.
            purpose: Purpose::ProxyEndpoint {
                proxy: self.id,
                carrying: Some(SocketClass::of(&target.purpose)),
            },
            addresses: Vec::new(),
        };
        // The lookup has a window of its own in `budget`, so a slow one
        // leaves the connect its whole timeout.
        let destinations = hop_destinations(self, target).await?;
        let started = tokio::time::Instant::now();
        let mut last = None;
        for (index, destination) in destinations.iter().enumerate() {
            let names = crate::endpoint_names::of_endpoint(&self.endpoint_names);
            let mut dialed = Names::scope(Some(names), self.inner.dial(&endpoint))
                .await
                .inspect_err(|error| match error {
                    // The proxy's own endpoint was the destination of that
                    // dial, so failing to reach it is this hop's failure.
                    DialError::Egress(source)
                    | DialError::Destination(source)
                    | DialError::Refused(source) => self.failure.unreachable(source, self.timeout),
                    // The proxy hop beneath was reached and could not reach
                    // this endpoint through its own proxy.
                    DialError::Hop { proxy, source } if *proxy == self.id => {
                        self.failure.blame(source, self.timeout)
                    }
                    // Any other failure belongs to the stage beneath.
                    DialError::Hop { .. }
                    | DialError::Skipped(_)
                    | DialError::AtCapacity(_)
                    | DialError::SessionBudget
                    | DialError::Bind(_)
                    | DialError::I2p(_)
                    | DialError::I2pNameOffI2p { .. }
                    | DialError::NotAnI2pName { .. }
                    | DialError::Timeout { .. }
                    | DialError::Fatal(_) => {}
                })?;
            // Reserve part of the remaining budget for every other address.
            let remaining = self.timeout.saturating_sub(started.elapsed());
            let mut negotiated = self
                .negotiate(
                    &mut dialed.stream,
                    destination,
                    target,
                    remaining / (destinations.len() - index) as u32,
                )
                .await;
            crate::metrics::record_stream(self.spec.kind.tunnel_kind(), &negotiated);
            // A wait on a proxy that answered lately is the destination's,
            // and says nothing new of the proxy. A SOCKS5 proxy's own wait is
            // the exception: `negotiate` turns its quiet CONNECT into the
            // destination's error, so the only timeout it returns for a SOCKS5
            // hop is the proxy silent at its own greeting.
            let socks = matches!(self.spec.kind, crate::transport::TransportKind::Socks5);
            let silent_greeting = socks && matches!(negotiated, Err(DialError::Timeout { .. }));
            let waited = matches!(&negotiated, Err(error) if ran_out(error))
                && !silent_greeting
                && self.failure.alive();
            match &negotiated {
                _ if waited => {}
                Ok(()) => self.failure.clear(),
                // The proxy took the request for the next hop, so it is
                // working. An HTTP proxy that kept quiet for it was not heard.
                Err(DialError::Hop { proxy, source }) if *proxy != self.id => {
                    if socks || !crate::transport::is_silent_hop_before(source) {
                        self.failure.clear();
                    } else {
                        self.failure.spare();
                    }
                }
                Err(error) => self.failure.note(error, self.timeout),
            }
            if waited {
                negotiated = Err(unanswered(target, destination, self.id));
            }
            match negotiated {
                Ok(()) => {
                    // A negotiated socket carries proxy framing and cannot use NNTP's raw TCP fast path.
                    // Past the negotiation its bytes are the destination's
                    // as they came, so the socket takes the stream's mark.
                    dialed.stream = match dialed.stream {
                        DialedStream::Socket(socket) => {
                            let (socket, mark) = crate::marked(socket);
                            dialed.read_mark = mark;
                            DialedStream::Tunnel(socket)
                        }
                        stream => DialedStream::Tunnel(stream.into_tunnel()),
                    };
                    dialed.path.proxies.push(self.id);
                    if let Ok(ip) = destination.parse() {
                        record::connected(&target.host, ip);
                    }
                    return Ok(dialed);
                }
                Err(error @ DialError::Fatal(_)) => return Err(error),
                Err(error) => last = Some(error),
            }
        }
        let error = last.expect("a hop dials at least one destination");
        if unreached(target, &error) {
            self.naming_now().forget(self, &target.host);
        }
        Err(error)
    }
    // A lookup asked through this proxy that ran out its window is judged as
    // a dial's quiet CONNECT is: the destination's while the proxy answered
    // within `LIVE_WINDOW`, else this hop's own timeout. A naming whose
    // servers are asked elsewhere says nothing of this proxy.
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        let naming = self.naming_now();
        let resolved = naming.resolve(self, self.id, host, self.timeout).await;
        match resolved {
            Err(error)
                if matches!(naming, Naming::ProxyServers { .. })
                    && ResolveTimedOut::is(&error)
                    && !self.failure.alive() =>
            {
                let error = DialError::Timeout {
                    stage: TimedOut::Stage(self.describe()),
                };
                self.failure.note(&error, self.timeout);
                Err(error)
            }
            resolved => resolved,
        }
    }
    // Each connection through the proxy opens one endpoint connection in
    // the share of the tunnel beneath.
    fn room(&self, purpose: &Purpose) -> Result<(), Vec<Arc<Notify>>> {
        self.inner.room(purpose)
    }
    fn wait_room(&self, purpose: &Purpose) -> Result<(), Capacity> {
        self.inner.wait_room(purpose)
    }
    fn failing_hop(&self) -> Option<FailingHop> {
        self.inner
            .failing_hop()
            .or_else(|| self.failure.of(self.id))
    }
    // A SOCKS5 hop carries datagrams by UDP ASSOCIATE when the stage beneath
    // carries them to its relay. An HTTP CONNECT hop carries none.
    fn datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        if !matches!(self.spec.kind, crate::transport::TransportKind::Socks5) {
            return None;
        }
        let relay = Arc::clone(&self.inner).relay_datagrams()?;
        Some(Arc::new(socks5_udp::Socks5Datagrams::new(self, relay)))
    }
    // This hop's keeper over those of the stages beneath. A stage beneath
    // that keeps nothing (a probe's session, whose tunnel may be lent, its
    // sockets held in the lender's share and its activity the lender's)
    // keeps nothing through this hop either. Every chain ends on an egress,
    // which always keeps, so this is only ever a probe's.
    fn keepers(&self) -> Vec<KeeperRef> {
        let beneath = self.inner.keepers();
        if beneath.is_empty() {
            return beneath;
        }
        let mut keepers = vec![self.keeper.handle()];
        keepers.extend(beneath);
        keepers
    }
    // A hop retired keeps nothing open through it.
    async fn retire(&self) {
        self.keeper.cut();
    }
    fn budget(&self) -> Duration {
        self.inner
            .budget()
            .saturating_add(self.timeout)
            .saturating_add(self.timeout)
    }
    // No shutdown: a stream proxy hop holds nothing of its own but what it
    // keeps, which goes with it, and the stage beneath belongs to whoever
    // built it.
    fn describe(&self) -> String {
        format!("{} → proxy {}", self.inner.describe(), self.id)
    }
}

pub type ConnectedPath = (DialPath, Option<SocketAddr>, Option<SocketAddr>);

// Adapts an arbitrary inner stage to the shared SSH engine while retaining its metadata.
pub struct InnerTransport {
    pub inner: Arc<dyn Dialer>,
    pub proxy: u32,
    pub connected: Mutex<Option<ConnectedPath>>,
    // The names of the DNS profile the proxy selects, which every dial of
    // its endpoint uses, whichever route dials.
    pub names: Arc<NamesSlot>,
}

impl InnerTransport {
    async fn dial(&self, host: &str, port: u16) -> Result<Dialed, TunnelError> {
        let target = Target {
            host: host.into(),
            port,
            purpose: Purpose::ProxyEndpoint {
                proxy: self.proxy,
                carrying: None,
            },
            addresses: Vec::new(),
        };
        let names = crate::endpoint_names::of_endpoint(&self.names);
        let dialed = Names::scope(Some(names), self.inner.dial(&target))
            .await
            .map_err(|error| match error {
                DialError::Fatal(error) => error,
                // The hop beneath named this hop's endpoint as what it could
                // not reach, so the reason is already this hop's own.
                DialError::Hop { proxy, source } if proxy == self.proxy => source,
                error => crate::HopFault::from(error).engine(),
            })?;
        *self.connected.lock().expect("inner path") =
            Some((dialed.path.clone(), dialed.peer, dialed.source));
        Ok(dialed)
    }
}

fn endpoint_stream(
    stream: DialedStream,
    outcome: Arc<ConnectionOutcome>,
    source: Option<SocketAddr>,
) -> EndpointStream {
    EndpointStream {
        source,
        stream: Box::new(OutcomeStream::new(stream, outcome, None, None)),
    }
}

#[async_trait::async_trait]
impl EndpointTransport for InnerTransport {
    async fn connect(&self, host: &str, port: u16) -> Result<EndpointStream, TunnelError> {
        let dialed = self.dial(host, port).await?;
        Ok(endpoint_stream(
            dialed.stream,
            dialed.outcome,
            dialed.source,
        ))
    }
    // The stage beneath hands its stream on as it came: a socket takes the
    // stream's mark, and a stream that has one keeps it.
    async fn connect_marked(
        &self,
        host: &str,
        port: u16,
    ) -> Result<(EndpointStream, Option<crate::ReadMark>), TunnelError> {
        let Dialed {
            stream,
            outcome,
            source,
            read_mark,
            ..
        } = self.dial(host, port).await?;
        let (stream, mark) = match stream {
            DialedStream::Socket(socket) => {
                let (socket, mark) = crate::marked(socket);
                (DialedStream::Tunnel(socket), mark)
            }
            stream => (stream, read_mark),
        };
        Ok((endpoint_stream(stream, outcome, source), mark))
    }
}

struct OutcomeStream {
    stream: std::mem::ManuallyDrop<DialedStream>,
    outcome: Arc<ConnectionOutcome>,
    // The runtime the stream was dialed on. A tunnel stream closes itself
    // from a task it spawns when dropped, so it is dropped inside that
    // runtime wherever the drop happens, a blocking lane thread included.
    runtime: Option<tokio::runtime::Handle>,
    // The session's activity, let go while the connection is kept for
    // later, and for good when the stream drops.
    session: Option<Arc<ActivityHold>>,
    _capacity: Option<Arc<SessionPermit>>,
    _socket: StreamSocket,
    // The stream is a session's own socket: an abort on it is its route
    // going away (the tunnel stopped, or Weaver aborted or revoked it), and
    // is told to the outcome as such. A server's reset is a reset and its
    // close an end of stream, so neither reads as one.
    tells_route_loss: bool,
}
impl OutcomeStream {
    fn new(
        stream: DialedStream,
        outcome: Arc<ConnectionOutcome>,
        session: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
        capacity: Option<Arc<SessionPermit>>,
    ) -> Self {
        Self {
            stream: std::mem::ManuallyDrop::new(stream),
            outcome,
            runtime: tokio::runtime::Handle::try_current().ok(),
            session: session.map(|guard| Arc::new(ActivityHold::new(guard))),
            _capacity: capacity,
            _socket: StreamSocket::default(),
            tells_route_loss: false,
        }
    }
    // The stream holds `socket` of its session's share while it lives.
    fn holding(mut self, socket: StreamSocket) -> Self {
        self._socket = socket;
        self
    }
    // The session's activity the stream holds, if it holds one.
    fn session(&self) -> Option<Arc<ActivityHold>> {
        self.session.clone()
    }
    // The stream is a session's own socket; see `tells_route_loss`.
    fn telling_route_loss(mut self) -> Self {
        self.tells_route_loss = true;
        self
    }
    fn note_route_loss(&self, error: &io::Error) {
        if self.tells_route_loss && error.kind() == io::ErrorKind::ConnectionAborted {
            self.outcome.route_lost();
        }
    }
    // Why a write failed. A write after the tunnel stopped fails as a write
    // the far side closed does, so only a read tells them apart: one read,
    // never waited on, that answers an abort when the route went away. The
    // stream has already failed, so a byte this read takes and the waker it
    // replaces are of no further use to anyone.
    fn note_route_loss_behind_write(&mut self) {
        if !self.tells_route_loss || self.outcome.lost_route() {
            return;
        }
        let mut byte = [0u8; 1];
        let mut buf = ReadBuf::new(&mut byte);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        if let Poll::Ready(Err(error)) = Pin::new(&mut *self.stream).poll_read(&mut cx, &mut buf) {
            self.note_route_loss(&error);
        }
    }
}
impl Drop for OutcomeStream {
    fn drop(&mut self) {
        let _runtime = self.runtime.as_ref().map(tokio::runtime::Handle::enter);
        // SAFETY: the stream is dropped exactly once, here, and never used
        // again; the guard above holds the runtime for the drop.
        unsafe { std::mem::ManuallyDrop::drop(&mut self.stream) };
        // After the tunnel retired the stream: its bytes count closing until
        // the tunnel frees the socket, or come back now when no tunnel holds
        // them.
        drop(std::mem::take(&mut self._socket));
        self.outcome.closed();
        // Taken out of the hold, so a clone of it left elsewhere holds the
        // session busy no longer.
        if let Some(session) = &self.session {
            session.park();
        }
    }
}
impl AsyncRead for OutcomeStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut *self.stream).poll_read(cx, buf);
        if let Poll::Ready(Err(error)) = &result {
            self.note_route_loss(error);
            self.outcome.failed();
        }
        result
    }
}
impl AsyncWrite for OutcomeStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut *self.stream).poll_write(cx, buf);
        if let Poll::Ready(Err(error)) = &result {
            if error.kind() == io::ErrorKind::ConnectionAborted {
                self.note_route_loss(error);
            } else {
                self.note_route_loss_behind_write();
            }
            self.outcome.failed();
        }
        result
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut *self.stream).poll_flush(cx);
        if let Poll::Ready(Err(error)) = &result {
            self.note_route_loss(error);
        }
        result
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut *self.stream).poll_shutdown(cx);
        if let Poll::Ready(Err(error)) = &result {
            self.note_route_loss(error);
        }
        result
    }
}

// Rings each time a session gives a budget permit back: a dial refused for
// the budget (`DialError::SessionBudget`) waits on it for the room.
pub fn session_budget_freed() -> Arc<Notify> {
    static FREED: std::sync::OnceLock<Arc<Notify>> = std::sync::OnceLock::new();
    Arc::clone(FREED.get_or_init(Arc::default))
}

// A session's budget permit. It goes back to the budget first and rings
// `session_budget_freed` after, so a waiter woken by the ring finds it.
#[derive(Debug)]
pub struct SessionPermit(Option<tokio::sync::OwnedSemaphorePermit>);
impl Drop for SessionPermit {
    fn drop(&mut self) {
        drop(self.0.take());
        session_budget_freed().notify_waiters();
    }
}

#[derive(Default)]
pub struct SessionCapacity {
    pub budget: Option<Arc<tokio::sync::Semaphore>>,
    held: Arc<identity::Held>,
}
impl SessionCapacity {
    fn acquire(&self) -> Result<Option<Arc<SessionPermit>>, DialError> {
        let Some(budget) = &self.budget else {
            return Ok(None);
        };
        let mut permit = self.held.permit.lock().expect("session capacity");
        if permit.is_none() {
            *permit = Some(Arc::new(SessionPermit(Some(
                budget
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| DialError::SessionBudget)?,
            ))));
        }
        Ok(permit.clone())
    }
    // Whether `acquire` would find a permit now, or the slot that rings as
    // one is given back. Asks only: nothing is taken.
    fn room(&self) -> Result<(), Vec<Arc<Notify>>> {
        let Some(budget) = &self.budget else {
            return Ok(());
        };
        if self.held.permit.lock().expect("session capacity").is_some()
            || budget.available_permits() > 0
        {
            return Ok(());
        }
        Err(vec![session_budget_freed()])
    }
    fn release(&self) {
        self.held.release();
    }
    pub fn new(budget: Arc<tokio::sync::Semaphore>) -> Self {
        Self {
            budget: Some(budget),
            held: Default::default(),
        }
    }
    // The capacity of a session built to probe a path. A probe never brings
    // up a second tunnel for an identity a session already holds: it asks
    // through that session's tunnel instead.
    pub fn probing(self) -> Self {
        Self {
            budget: self.budget,
            held: Arc::new(identity::Held::probe()),
        }
    }
}

pub struct SessionHop {
    pub capacity: SessionCapacity,
    // The share of the tunnel's sockets each kind of traffic may hold.
    pub sockets: Arc<SessionSockets>,
    // Shared by every use of this canonical session path.
    pub activity: Arc<tokio::sync::RwLock<()>>,
    pub id: u32,
    pub provider: Arc<dyn TunnelProvider>,
    pub inner: Arc<dyn Dialer>,
    pub transport: Option<Arc<InnerTransport>>,
    pub path: DialPath,
    pub endpoint: Option<SocketAddr>,
    pub timeout: Duration,
    // How a name dialled through this hop is resolved when no route's names
    // are in scope.
    pub naming: Naming,
    // The DNS servers a WireGuard tunnel's configuration lists, which the
    // proxy answers by when a route's names say the proxy answers.
    pub tunnel_dns: Vec<DnsServer>,
    pub resolver: Option<Arc<crate::WireGuardTunnelProvider>>,
    // How the provider at a WireGuard hop's far end forwards a port to it.
    pub forwarding: PortForwarding,
    pub failure: HopFailure,
}

impl SessionHop {
    // The naming a name dialled through this hop is resolved by: the names
    // of the route dialling, else the hop's own.
    fn naming_now(&self) -> Naming {
        // A hop whose proxy reaches only names of its own hands it each one.
        if let Naming::I2pOnly = self.naming {
            return self.naming.clone();
        }
        match Names::current() {
            Some(names) => names.at_hop(
                &self.describe(),
                self.resolver
                    .is_some()
                    .then_some(self.tunnel_dns.as_slice()),
            ),
            None => self.naming.clone(),
        }
    }
    // The bytes a socket for `purpose` holds in this session's tunnel.
    fn purpose_bytes(sockets: &SessionSockets, purpose: &Purpose) -> u64 {
        match purpose {
            Purpose::Datagram => datagram_bytes(sockets.budget().map_or(0, |budget| budget.mtu)),
            purpose => stream_bytes(socket_buffers(purpose)),
        }
    }

    // `bytes` of `class` in `sockets`, this session's or a lender's. No
    // room says the session is at capacity until bytes come back; kept
    // connections are closed to make room first.
    fn take_socket(
        &self,
        sockets: &SessionSockets,
        class: SocketClass,
        bytes: u64,
    ) -> Result<Option<SocketPermit>, DialError> {
        sockets.take(class, bytes).map_err(|refused| {
            tracing::debug!(
                proxy = self.id,
                share = class.as_str(),
                bytes,
                "the tunnel's bytes for the class are taken"
            );
            DialError::AtCapacity(refused.into())
        })
    }

    // How long a dial through the hop may take.
    fn window(&self) -> Duration {
        self.inner.budget().saturating_add(self.timeout)
    }
    // A wait on the hop that ran out: on a session still coming up, the
    // provider's word for why; otherwise the wait's own.
    fn ran_out(&self) -> DialError {
        match self.provider.unready() {
            Some(source) => DialError::Hop {
                proxy: self.id,
                source,
            },
            None => DialError::Timeout {
                stage: TimedOut::Stage(self.describe()),
            },
        }
    }
    // A WireGuard hop carried by the WireGuard session beneath it.
    fn is_carried(&self) -> bool {
        self.resolver.is_some() && !self.path.proxies.is_empty()
    }

    // Bring the session beneath a carried hop up first. Its exhausted budget
    // or failed handshake then surfaces as its own error, attributed to it,
    // instead of as a failure of this hop's tunnel to come up.
    async fn prepare_carrier(&self) -> Result<(), DialError> {
        if !self.is_carried() {
            return Ok(());
        }
        tokio::time::timeout(self.inner.budget(), self.inner.prepare())
            .await
            .map_err(|_| DialError::Timeout {
                stage: TimedOut::Stage(self.inner.describe()),
            })?
    }
}

// The typed leg operation is lazy. Only poll it after the session has
// been admitted and prepared, inside the same deadline as a named dial.
type I2pOpen<'a> = Pin<Box<dyn Future<Output = Result<Dialed, DialError>> + Send + 'a>>;

enum SessionDial<'a> {
    Named(&'a Target, &'a [String]),
    // An open on the hop's I2P leg, for `target` when a caller named one.
    I2p(I2pOpen<'a>, Option<&'a Target>),
}

impl SessionHop {
    async fn dial_i2p(&self, open: I2pOpen<'_>) -> Result<Dialed, DialError> {
        let started = tokio::time::Instant::now();
        self.prepare_carrier().await?;
        self.dial_to(SessionDial::I2p(open, None), started, Duration::ZERO)
            .await
    }
    // Both kinds of dial use the remaining hop budget, excluding any
    // lookup time covered by the separate resolution budget.
    async fn dial_to(
        &self,
        dial: SessionDial<'_>,
        started: tokio::time::Instant,
        resolved: Duration,
    ) -> Result<Dialed, DialError> {
        // A probe lent another session's tunnel dials through it, and holds
        // that session busy, not its own; the lender's budget already counts
        // the tunnel.
        let (provider, activity, capacity, sockets) = match identity::claim(self).await {
            Some(lent) => (lent.provider, lent.activity, None, lent.sockets),
            None => (
                self.provider.clone(),
                self.activity.clone().read_owned().await,
                self.capacity.acquire()?,
                self.sockets.clone(),
            ),
        };
        let target = match &dial {
            SessionDial::Named(target, _) => Some(*target),
            SessionDial::I2p(_, target) => *target,
        };
        let purpose = target.map_or(&Purpose::Torrent, |target| &target.purpose);
        let buffers = socket_buffers(purpose);
        // A stream's socket stays in the tunnel after it closes, so the
        // tunnel holds its bytes once it holds the socket and gives them back
        // when it frees it. A dial that fails or is cancelled has its socket
        // discarded before it returns, and these bytes come back after.
        let class = SocketClass::of(purpose);
        let mut socket =
            StreamSocket::new(self.take_socket(&sockets, class, stream_bytes(buffers))?);
        // The control connection of a proxy's datagram association carries
        // nothing once it is made, so only the tunnel's probes notice a proxy
        // that went without a word, as the host's keepalive does for one
        // dialled from the host.
        if matches!(
            purpose,
            Purpose::ProxyEndpoint {
                carrying: Some(SocketClass::TorrentSession),
                ..
            }
        ) {
            socket = socket.watched();
        }
        let outcome = Arc::new(ConnectionOutcome::default());
        // What a DNS dial's socket reserved, and in whose share: a connection
        // kept after it is reclaimed at exactly these bytes. Only a DNS
        // connection is ever kept, so no other dial records one, nor makes
        // the keeper's holders.
        if matches!(purpose, Purpose::Dns)
            && let Some(socket) = socket.reclaimable(class)
        {
            outcome.reserved(Reservation {
                keeper: sockets.keeper().handle(),
                socket,
            });
        }
        let remaining = || {
            self.window()
                .saturating_sub(started.elapsed().saturating_sub(resolved))
        };
        let mut tried = "";
        let i2p = matches!(dial, SessionDial::I2p(..));
        let connected = match dial {
            SessionDial::I2p(open, _) => tokio::time::timeout(remaining(), async {
                provider
                    .prepare()
                    .await
                    .map_err(|error| DialError::hop(self.id, error))?;
                open.await
                    .map(|peer| (peer.stream.into_tunnel(), peer.read_mark))
            })
            .await
            .unwrap_or_else(|_| Err(self.ran_out())),
            SessionDial::Named(target, destinations) => {
                let mut connected = Err(DialError::Skipped(crate::Skip::NoDestination));
                for (index, destination) in destinations.iter().enumerate() {
                    tried = destination.as_str();
                    // Reserve part of the remaining budget for every other address.
                    connected = tokio::time::timeout(
                        remaining() / (destinations.len() - index) as u32,
                        provider.dial_marked(
                            destination,
                            target.port,
                            outcome.clone(),
                            buffers,
                            &mut socket,
                        ),
                    )
                    .await
                    .map_err(|_| self.ran_out())
                    .and_then(|result| result.map_err(|error| DialError::hop(self.id, error)));
                    if connected.is_ok()
                        && let Ok(ip) = destination.parse()
                    {
                        record::connected(&target.host, ip);
                    }
                    if matches!(connected, Ok(_) | Err(DialError::Fatal(_))) {
                        break;
                    }
                }
                connected
            }
        };
        if let Some(kind) = self.provider.kind() {
            crate::metrics::record_stream(kind, &connected);
        }
        // A wait on a session that answered lately is the destination's, and
        // says nothing new of the session.
        let waited = matches!(&connected, Err(error) if ran_out(error)) && self.failure.alive();
        let (stream, read_mark) = match connected {
            Ok(opened) => {
                self.failure.clear();
                opened
            }
            Err(error) => {
                let error = if waited {
                    match target {
                        Some(target) if !i2p => unanswered(target, tried, self.id),
                        // The open was sent and no answer came back in time.
                        _ => DialError::I2p(weaver_i2p_proto::session::Fault::Unreached(
                            weaver_i2p_proto::session::Unreached::Unanswered,
                        )),
                    }
                } else {
                    self.failure.note(&error, self.timeout);
                    error
                };
                if let Some(target) = target
                    && unreached(target, &error)
                {
                    self.naming_now().forget(self, &target.host);
                }
                drop(capacity);
                drop(activity);
                // A destination that refuses or keeps quiet says nothing
                // about the tunnel.
                if !waited && error.is_path_evidence() {
                    self.retire_idle().await;
                }
                return Err(error);
            }
        };
        let metadata = self
            .transport
            .as_ref()
            .and_then(|t| t.connected.lock().expect("inner path").clone());
        let (mut path, peer, source) = metadata.unwrap_or_else(|| {
            (
                self.path.clone(),
                self.endpoint,
                self.provider.source_address(),
            )
        });
        path.proxies.push(self.id);
        // The owner counts the socket connected once its session is set up;
        // the tunnel then reads that side's holdings as moved.
        if let Some(connected) = socket.connected_signal() {
            outcome.on_connected(connected);
        }
        let stream = OutcomeStream::new(
            DialedStream::Tunnel(stream),
            outcome.clone(),
            Some(activity),
            capacity,
        )
        .holding(socket)
        .telling_route_loss();
        // Reachable from the outcome, so a connection kept for later lets
        // the session's activity go while it is kept, wherever it was dialled
        // from: through a proxy over the session too.
        if let Some(session) = stream.session() {
            outcome.holding(session);
        }
        Ok(Dialed {
            stream: DialedStream::Tunnel(Box::new(stream)),
            outcome,
            path,
            peer,
            source,
            setup: None,
            read_mark,
        })
    }
}

#[async_trait::async_trait]
impl Dialer for SessionHop {
    async fn prepare(&self) -> Result<(), DialError> {
        self.prepare_carrier().await?;
        if let Some(lent) = identity::claim(self).await {
            // The lender's tunnel is up or comes up under its own claim.
            return lent
                .provider
                .prepare()
                .await
                .map_err(|e| DialError::hop(self.id, e));
        }
        let activity = self.activity.read().await;
        let capacity = self.capacity.acquire()?;
        let result = self
            .provider
            .prepare()
            .await
            .map_err(|e| DialError::hop(self.id, e));
        drop(capacity);
        drop(activity);
        if let Some(kind) = self.provider.kind() {
            crate::metrics::record_session_prepare(kind, result.is_ok());
        }
        match &result {
            Ok(()) => self.failure.clear(),
            Err(error) => self.failure.note(error, self.timeout),
        }
        if result.is_err() {
            self.retire_idle().await;
        }
        result
    }
    async fn retire(&self) {
        // Another pool or direct rung can share this session. An idle member
        // may retire it only when every channel on the canonical path is idle.
        self.retire_idle().await;
    }
    // False when the session is busy, or its leg keeps it.
    //
    // What the session keeps open for later is not activity: a kept
    // connection lets the session's activity go while it is kept, so it never
    // holds up a session that would otherwise retire. It is closed only when
    // the session does retire, under the write, so a busy session keeps it.
    async fn retire_idle(&self) -> bool {
        if let Ok(_activity) = self.activity.try_write() {
            self.sockets.keeper().cut();
            // A leg that keeps its session keeps it on this hop: the hop's
            // identity and capacity stay with it.
            if !self.provider.retire_unused().await {
                return false;
            }
            if let Some(kind) = self.provider.kind() {
                crate::metrics::record_session_retirement(kind);
            }
            identity::release(self);
            self.capacity.release();
            true
        } else {
            false
        }
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        let started = tokio::time::Instant::now();
        self.naming.admit(target)?;
        self.prepare_carrier().await?;
        // Resolving through the proxy dials it, so the name is resolved
        // before this dial holds the session. The lookup has a window of its
        // own in `budget`, so a slow one does not shorten the connect.
        let resolving = tokio::time::Instant::now();
        let destinations = hop_destinations(self, target).await?;
        let resolved = resolving.elapsed();
        // An I2P leg's naming hands the name on, as recorded above; the leg
        // opens it as its consumers open peers, and the router finds it.
        if let Some(leg) = self.provider.i2p() {
            let peer = crate::i2p::Peer::of_host(&target.host).checked()?;
            let open = Box::pin(async move {
                leg.open(
                    peer,
                    target.port,
                    crate::i2p::session::Caller::SHARED,
                    crate::i2p::session::FirstBytes::NONE,
                )
                .await
            });
            return self
                .dial_to(SessionDial::I2p(open, Some(target)), started, resolved)
                .await;
        }
        self.dial_to(SessionDial::Named(target, &destinations), started, resolved)
            .await
    }
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        // A WireGuard tunnel asks its DNS servers from inside the tunnel. It
        // was built with the same servers this naming lists, so it asks
        // them itself when it can serve the naming; otherwise Weaver's own
        // client asks them through this hop.
        // The tunnel's resolver asks only the servers the tunnel lists, so
        // a route's names reach it only when they ask those same servers.
        let scoped = Names::current().is_some();
        let naming = self.naming_now();
        let (
            Naming::ProxyServers {
                servers,
                trust,
                answers,
                ..
            },
            Some(provider),
        ) = (&naming, &self.resolver)
        else {
            return naming.resolve(self, self.id, host, self.timeout).await;
        };
        if !tunnel_resolver_serves(servers, *trust) || (scoped && *servers != self.tunnel_dns) {
            return naming.resolve(self, self.id, host, self.timeout).await;
        }
        naming.admits(host, &[])?;
        if host.parse::<IpAddr>().is_err() {
            record::asking(host, || Asker::proxy_servers(self.id, servers, *trust));
        }
        // The tunnel's resolver is given one server, asked in plain.
        let from = servers.first().map(record::Answerer::of);
        answers
            .resolve_accounted(metrics::Resolver::WireGuard, host, || async {
                let found = async {
                    self.prepare_carrier().await?;
                    let (resolver, _activity, _capacity) = match identity::claim(self).await {
                        Some(lent) => (lent.resolver, lent.activity, None),
                        None => (
                            provider.clone(),
                            self.activity.clone().read_owned().await,
                            self.capacity.acquire()?,
                        ),
                    };
                    resolver
                        .resolve_host(host)
                        .await
                        .inspect(|_| metrics::record_resolution(metrics::Resolver::WireGuard, true))
                        .inspect_err(|_| {
                            metrics::record_resolution(metrics::Resolver::WireGuard, false)
                        })
                        .inspect_err(|error| match error {
                            // The tunnel's resolver asked, and says it found nothing.
                            TunnelError::Dial { cause, .. } => record::tunnel_failed(host, *cause),
                            TunnelError::Configuration(said) => {
                                record::failed(host, LookupFailure::Other, || said.to_string())
                            }
                            // The tunnel never came up to ask.
                            error => {
                                record::failed(host, LookupFailure::NoReply, || error.to_string())
                            }
                        })
                        // The tunnel's resolver gives no TTL.
                        .map(|addresses| Lookup {
                            addresses,
                            ttl: Ttl::Unknown,
                            nonexistent: false,
                        })
                        .map_err(|error| DialError::hop(self.id, error))
                        .inspect_err(|error| self.failure.note(error, self.timeout))
                }
                .await;
                // An address came from the listed servers, as sent: counted as
                // Weaver's own client counts an answer.
                let judged = found.is_ok().then_some(record::TrustOutcome::AsSent);
                if let Some(judged) = judged {
                    record::answered(host, from, judged);
                    crate::metrics::record_dns_wire(WireKind::Plain);
                    crate::metrics::record_dns_trust(judged);
                }
                let account = Account {
                    judged,
                    failure: None,
                    from: judged.and(from),
                };
                (found, account)
            })
            .await
            .inspect(|addresses| record::found(host, addresses))
            .inspect_err(|error| record::failed_saying(host, error))
            .map(Resolution::Addresses)
    }
    // A session still coming up is the hop's word for now, before what its
    // last attempt came to.
    fn failing_hop(&self) -> Option<FailingHop> {
        self.inner
            .failing_hop()
            .or_else(|| {
                self.provider.unready().map(|source| FailingHop {
                    proxy: self.id,
                    fault: crate::fault::classify(&source, self.timeout),
                })
            })
            .or_else(|| self.failure.of(self.id))
    }
    fn room(&self, purpose: &Purpose) -> Result<(), Vec<Arc<Notify>>> {
        // Only a usenet dial waits on a spent session budget; every other
        // purpose is answered on the session's sockets alone, as before.
        if waits_on_a_full_rung(purpose) {
            self.capacity.room()?;
        }
        self.sockets
            .room(
                SocketClass::of(purpose),
                Self::purpose_bytes(&self.sockets, purpose),
            )
            .map_err(|freed| vec![freed.notify()])
    }
    fn wait_room(&self, purpose: &Purpose) -> Result<(), Capacity> {
        if waits_on_a_full_rung(purpose) {
            self.capacity.room().map_err(|waits| Capacity {
                waits,
                demand: Vec::new(),
            })?;
        }
        self.sockets
            .wait_room(
                SocketClass::of(purpose),
                Self::purpose_bytes(&self.sockets, purpose),
            )
            .map_err(Capacity::from)
    }
    fn datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        self.resolver.is_some().then(|| {
            Arc::new(datagram::SessionDatagrams::new(
                self,
                SocketClass::TorrentSession,
            )) as Arc<dyn DatagramTransport>
        })
    }
    // The tunnel stacked on this one rides one datagram socket of the
    // reserve: it carries every kind of traffic.
    fn carrier_datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        self.resolver.is_some().then(|| {
            Arc::new(datagram::SessionDatagrams::new(self, SocketClass::Reserve))
                as Arc<dyn DatagramTransport>
        })
    }
    // A WireGuard session's listener sits inside its tunnel; an I2P leg's
    // at the session's destination, brought up through this hop first.
    fn inbound(self: Arc<Self>) -> Option<Arc<dyn Inbound>> {
        if self.resolver.is_some() {
            return Some(Arc::new(inbound::SessionInbound::new(self)));
        }
        let leg = self.provider.i2p()?;
        Some(Arc::new(inbound::HopI2p { hop: self, leg }))
    }
    // The hop's own handle on its I2P leg: what it opens goes through the
    // hop, as a dial does.
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
        let leg = self.provider.i2p()?;
        Some(Arc::new(inbound::HopI2p { hop: self, leg }))
    }
    fn budget(&self) -> Duration {
        self.window().saturating_add(self.timeout)
    }
    // Stops this hop's own session only. The stage beneath may be another
    // session shared with other routes, or one a probe runtime borrowed;
    // whoever owns it shuts it down.
    async fn shutdown(&self) {
        self.sockets.keeper().cut();
        self.provider.shutdown().await;
        identity::release(self);
        self.capacity.release();
    }
    fn session_activity(&self) -> Option<Arc<tokio::sync::RwLock<()>>> {
        Some(self.activity.clone())
    }
    // The session's keeper lives with its socket share, which closes what
    // is kept when the share runs short, at the bytes its dial reserved
    // there. The stages beneath carry the tunnel's datagrams, so a
    // connection kept through the session reserved nothing in theirs, and
    // their keepers only cut it. A probe's session keeps nothing: its tunnel
    // may be lent, its sockets then held in the lender's share, which only
    // the lender's keeper could reclaim.
    fn keepers(&self) -> Vec<KeeperRef> {
        if self.capacity.held.probe {
            return Vec::new();
        }
        let mut keepers = vec![self.sockets.keeper().handle()];
        keepers.extend(self.inner.keepers());
        keepers
    }
    fn describe(&self) -> String {
        format!("{} → proxy {}", self.inner.describe(), self.id)
    }
}

struct RungRecord {
    until: Option<tokio::time::Instant>,
    failures: u32,
    // Raised when the rung's cooldown ends, so a dial that skipped the rung
    // while it cooled can try it again.
    cooled: Arc<Notify>,
    // The timer that raises `cooled` at `until`.
    timer: Option<tokio::task::AbortHandle>,
}
impl RungRecord {
    fn new() -> Self {
        Self {
            until: None,
            failures: 0,
            cooled: Arc::new(Notify::new()),
            timer: None,
        }
    }
    // Cools the rung until `until`, raising `cooled` then.
    fn cool(&mut self, until: tokio::time::Instant) {
        self.until = Some(until);
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let cooled = self.cooled.clone();
            self.timer = Some(
                runtime
                    .spawn(async move {
                        tokio::time::sleep_until(until).await;
                        cooled.notify_waiters();
                    })
                    .abort_handle(),
            );
        }
    }
    // Clears the rung's failures and any cooldown it is in.
    fn clear(&mut self) {
        self.failures = 0;
        if self.until.take().is_some() {
            if let Some(timer) = self.timer.take() {
                timer.abort();
            }
            self.cooled.notify_waiters();
        }
    }
}
impl Drop for RungRecord {
    fn drop(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
    }
}

// What a ladder makes of one of its rungs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RungState {
    // Ready to carry.
    Standby,
    // Its last dials failed, and it may be tried.
    Failing,
    // Its path failed, and it is left alone for a while.
    Cooldown,
}

pub struct Fallback {
    rungs: Vec<Arc<dyn Dialer>>,
    states: Arc<Mutex<Vec<RungRecord>>>,
    // How long a rung whose path failed is left alone before it is tried
    // again. Flat: a rung is a whole path, and the ladder below it carries
    // the work meanwhile.
    rung_cooldown: Duration,
}
impl Fallback {
    pub fn rung_states(&self) -> Vec<RungState> {
        let now = tokio::time::Instant::now();
        self.states
            .lock()
            .expect("rung state")
            .iter()
            .map(|state| {
                if state.until.is_some_and(|until| until > now) {
                    RungState::Cooldown
                } else if state.failures > 0 {
                    RungState::Failing
                } else {
                    RungState::Standby
                }
            })
            .collect()
    }
    // For each rung, the first proxy hop on it known to be failing.
    pub fn failing_hops(&self) -> Vec<Option<FailingHop>> {
        self.rungs.iter().map(|rung| rung.failing_hop()).collect()
    }
    pub fn allows_rung(&self, index: usize, probe: bool) -> bool {
        self.states
            .lock()
            .expect("rung state")
            .get(index)
            .is_some_and(|state| {
                probe
                    || state
                        .until
                        .is_none_or(|until| until <= tokio::time::Instant::now())
            })
    }
    pub fn report_rung(&self, index: usize, error: Option<&DialError>) {
        let mut states = self.states.lock().expect("rung state");
        let Some(state) = states.get_mut(index) else {
            return;
        };
        if let Some(error) = error {
            let now = tokio::time::Instant::now();
            if error.is_path_evidence() && state.until.is_none_or(|until| until <= now) {
                crate::metrics::record_rung_cooldown(index);
                state.failures = state.failures.saturating_add(1);
                state.cool(now + self.rung_cooldown);
            }
        } else {
            state.clear();
        }
    }
    // A ladder that leaves a failed rung alone for thirty seconds.
    pub fn new(rungs: Vec<Arc<dyn Dialer>>) -> Self {
        Self::with_rung_cooldown(rungs, PATH_COOLDOWN)
    }
    // A ladder that leaves a failed rung alone for `rung_cooldown`.
    pub fn with_rung_cooldown(rungs: Vec<Arc<dyn Dialer>>, rung_cooldown: Duration) -> Self {
        let states = (0..rungs.len()).map(|_| RungRecord::new()).collect();
        Self {
            rungs,
            states: Arc::new(Mutex::new(states)),
            rung_cooldown,
        }
    }
}
impl Fallback {
    // The rung whose naming answers a caller resolving through the ladder:
    // the first one a dial that is not a probe would try.
    fn answering(&self) -> Option<usize> {
        (0..self.rungs.len()).find(|index| self.allows_rung(*index, false))
    }

    // Room on the first rung a dial for `purpose` would try, asked of it by
    // `ask`: a probe tries the rungs still cooling too. With none on it, the
    // dial waits for that rung's share and for each rung it skipped as
    // cooling to finish its cooldown or free a socket of its own.
    fn rung_room(
        &self,
        purpose: &Purpose,
        ask: impl Fn(&Arc<dyn Dialer>) -> Result<(), Capacity>,
    ) -> Result<(), Capacity> {
        let probe = probes(purpose);
        let mut skipped = Vec::new();
        for (index, rung) in self.rungs.iter().enumerate() {
            if !self.allows_rung(index, probe) {
                skipped.push(
                    self.states.lock().expect("rung state")[index]
                        .cooled
                        .clone(),
                );
                if let Err(freed) = rung.room(purpose) {
                    skipped.extend(freed);
                }
                continue;
            }
            return ask(rung).map_err(|mut capacity| {
                capacity.waits.extend(skipped);
                capacity
            });
        }
        Ok(())
    }
}

// `target` as `rung`, a ladder rung or a route leg, dials it. Addresses
// pinned for a name were resolved by the answering stage's naming; any other
// asks its own naming and keeps only the pinned addresses it also gives, or
// is handed the name when its proxy resolves names. A stage whose naming
// gives none of them is skipped.
pub async fn as_named_by<'a>(
    rung: &dyn Dialer,
    target: &'a Target,
    answered: bool,
) -> Result<std::borrow::Cow<'a, Target>, DialError> {
    if answered || target.addresses.is_empty() || target.host.parse::<IpAddr>().is_ok() {
        return Ok(std::borrow::Cow::Borrowed(target));
    }
    let addresses = match rung.resolve(&target.host).await? {
        Resolution::Unresolved => Vec::new(),
        Resolution::Addresses(own) => {
            let kept: Vec<_> = target
                .addresses
                .iter()
                .copied()
                .filter(|ip| own.contains(ip))
                .collect();
            if kept.is_empty() {
                return Err(DialError::Skipped(Skip::NoneOfCheckedAddresses {
                    host: crate::i2p::shown(&target.host),
                }));
            }
            kept
        }
    };
    Ok(std::borrow::Cow::Owned(Target {
        addresses,
        ..target.clone()
    }))
}

// Whether a dial for `purpose` waits on a rung that is up but full rather
// than trying the rungs below it. A usenet connection does: its count on a
// tunnel is held to the bytes the tunnel has (the leg warns "usenet is held
// to N"), and the rung below may be the host's own address, which a route
// falls back to only when the rung above is down, never when it is full.
fn waits_on_a_full_rung(purpose: &Purpose) -> bool {
    matches!(purpose, Purpose::Nntp { .. } | Purpose::NntpProbe { .. })
}

// Whether a dial for `purpose` probes its path, and so tries rungs still
// cooling.
fn probes(purpose: &Purpose) -> bool {
    matches!(
        purpose,
        Purpose::Probe | Purpose::NntpProbe { .. } | Purpose::Nntp { probing: true, .. }
    )
}
#[async_trait::async_trait]
impl Dialer for Fallback {
    fn has_capacity(&self) -> bool {
        self.rungs
            .iter()
            .enumerate()
            .any(|(index, rung)| self.allows_rung(index, false) && rung.has_capacity())
    }

    fn over_limit_cleared(&self) {
        for rung in &self.rungs {
            rung.over_limit_cleared();
        }
    }
    async fn dial(&self, target: &Target) -> Result<Dialed, DialError> {
        let mut last = DialError::Skipped(crate::Skip::RungsUnavailable);
        let mut capacity_changes = Capacity::default();
        let answering = self.answering();
        for (index, rung) in self.rungs.iter().enumerate() {
            if !self.allows_rung(index, probes(&target.purpose)) {
                continue;
            }
            let dialed = match as_named_by(rung.as_ref(), target, answering == Some(index)).await {
                Ok(target) => rung.dial(&target).await,
                Err(error) => Err(error),
            };
            match dialed {
                Ok(mut dialed) => {
                    self.states.lock().expect("rung state")[index].clear();
                    dialed.path.rung = Some(index);
                    if index > 0 {
                        crate::metrics::record_rung_fallback(index);
                    }
                    return Ok(dialed);
                }
                Err(error @ DialError::Fatal(_)) => return Err(error),
                Err(DialError::AtCapacity(changes)) => {
                    capacity_changes.extend(changes);
                    if waits_on_a_full_rung(&target.purpose) {
                        return Err(DialError::AtCapacity(capacity_changes));
                    }
                }
                // A tunnel that cannot come up for the session budget is
                // full, not down: usenet waits for a session to close.
                Err(DialError::SessionBudget) if waits_on_a_full_rung(&target.purpose) => {
                    return Err(DialError::SessionBudget);
                }
                Err(error) => {
                    self.report_rung(index, Some(&error));
                    if !last.is_evidence() {
                        last = error;
                    }
                }
            }
        }
        if !last.is_evidence() && !capacity_changes.waits.is_empty() {
            return Err(DialError::AtCapacity(capacity_changes));
        }
        Err(last)
    }
    // What the first rung a dial would try resolves `host` to.
    async fn resolve(&self, host: &str) -> Result<Resolution, DialError> {
        match self.answering() {
            Some(index) => self.rungs[index].resolve(host).await,
            None => Ok(Resolution::Unresolved),
        }
    }
    // Room on the first rung a dial for `purpose` would try.
    fn room(&self, purpose: &Purpose) -> Result<(), Vec<Arc<Notify>>> {
        self.rung_room(purpose, |rung| rung.room(purpose).map_err(Capacity::from))
            .map_err(|capacity| capacity.waits)
    }
    // The dial presses on the rung it would try; a rung skipped as cooling
    // is only looked at.
    fn wait_room(&self, purpose: &Purpose) -> Result<(), Capacity> {
        self.rung_room(purpose, |rung| rung.wait_room(purpose))
    }
    // The datagrams of the first rung a dial would try.
    fn datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
        let index = (0..self.rungs.len()).find(|index| self.allows_rung(*index, false))?;
        Arc::clone(&self.rungs[index]).datagrams()
    }
    // The inbound connections of the first rung a dial would try, each
    // numbered as that rung's, as its dialled ones are.
    fn inbound(self: Arc<Self>) -> Option<Arc<dyn Inbound>> {
        let index = (0..self.rungs.len()).find(|index| self.allows_rung(*index, false))?;
        let inbound = Arc::clone(&self.rungs[index]).inbound()?;
        Some(Arc::new(inbound::RungInbound {
            inbound,
            rung: index,
        }))
    }
    // The I2P leg of the first rung a dial would try, what it opens and
    // accepts numbered as that rung's, as its dialled ones are.
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn crate::i2p::I2pLeg>> {
        let index = (0..self.rungs.len()).find(|index| self.allows_rung(*index, false))?;
        let leg = Arc::clone(&self.rungs[index]).i2p()?;
        Some(Arc::new(inbound::RungI2p {
            ladder: self,
            leg,
            rung: index,
        }))
    }
    // The failing hop of the first rung a dial would try, else of the first
    // rung that has one.
    fn failing_hop(&self) -> Option<FailingHop> {
        self.answering()
            .and_then(|index| self.rungs[index].failing_hop())
            .or_else(|| self.rungs.iter().find_map(|rung| rung.failing_hop()))
    }
    fn budget(&self) -> Duration {
        self.rungs.iter().fold(Duration::ZERO, |sum, rung| {
            sum.saturating_add(rung.budget())
        })
    }
    async fn shutdown(&self) {
        for rung in &self.rungs {
            rung.shutdown().await;
        }
    }
    fn describe(&self) -> String {
        self.rungs
            .iter()
            .map(|r| r.describe())
            .collect::<Vec<_>>()
            .join(" or ")
    }
}

pub const PATH_COOLDOWN: Duration = Duration::from_secs(30);

pub fn cooldown(failures: u32) -> Duration {
    cooldown_from(PATH_COOLDOWN, failures)
}

// [`cooldown`] starting from `initial` instead of 30 seconds: doubling per
// failure, never longer than ten times `initial`.
pub fn cooldown_from(initial: Duration, failures: u32) -> Duration {
    initial
        .saturating_mul(1 << failures.saturating_sub(1).min(4))
        .min(initial.saturating_mul(10))
}
