// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One revocable path immediately below a built-in I2P hop. All peer
//! endpoints are untrusted, even those covered by a router signature.
use crate::proxies::socket_ledger::{RouterAccount, RouterSocket, RouterSocketLedger};
use std::{
    io::{self, ErrorKind},
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::{Instant, SystemTime},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::watch,
};
pub use weaver_i2p_router::RouteFault;
use weaver_i2p_router::{
    AcceptError, BoxFuture, Capabilities, Datagrams, Env, Family, FamilyCaps, Generation, Listener,
    MayOpen, RandomUnavailable, RouteKey, Routed, RouterNet, Stream,
};
use weaver_tunnel::{
    TunnelError, TunnelStream,
    pipe::{Dialed, Dialer, InboundListener, PortForwarding, Purpose, Revocable, Target},
};

#[path = "network_router/bootstrap.rs"]
mod bootstrap;
#[path = "network_router/events.rs"]
pub mod events;
#[path = "network_router/journal.rs"]
mod journal;
pub(crate) use journal::follow;
#[path = "network_router/packets.rs"]
mod packets;
#[path = "network_router/saved.rs"]
mod saved;
pub use saved::Underlay;
pub(crate) use saved::Unfit;
#[cfg(test)]
#[path = "network_router/tests.rs"]
mod tests;

/// Set once the operating system's random source has failed a draw. The
/// source is the process's, so one failure holds for every router.
static RANDOM_FAILED: AtomicBool = AtomicBool::new(false);

fn random_failed() -> bool {
    RANDOM_FAILED.load(Ordering::Acquire)
}

/// The production environment. Its clones share one event record, the
/// generation's own.
#[derive(Clone)]
pub struct SystemEnv {
    events: Arc<events::Events>,
}

impl SystemEnv {
    pub fn new(events: Arc<events::Events>) -> Self {
        Self { events }
    }
}

impl Env for SystemEnv {
    fn now(&self) -> Instant {
        Instant::now()
    }
    fn wall(&self) -> SystemTime {
        SystemTime::now()
    }
    fn fill(&mut self, bytes: &mut [u8]) {
        if draw(getrandom::fill, &RANDOM_FAILED, bytes).is_err() {
            // Not random: never leaves, since every send, dial and write
            // refuses once the source has failed, and the router stops
            // at its next turn.
            bytes.fill(0);
        }
    }
    fn check_random(&mut self) -> Result<(), RandomUnavailable> {
        check(getrandom::fill, &RANDOM_FAILED)
    }
    fn random_failed(&self) -> bool {
        random_failed()
    }
    fn emit(&self, event: &weaver_i2p_router::events::Event) {
        let wall_ms = SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |since| since.as_millis() as u64);
        self.events.record(event, wall_ms);
        tracing::debug!(target: "weaver::i2p::router", ?event, "i2p router event");
    }
}

/// Whether `source` can be drawn from. A source that failed once stays
/// failed for the process: nothing clears `failed`, so a later start is
/// refused here even when a fresh draw would succeed.
fn check(
    source: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
    failed: &AtomicBool,
) -> Result<(), RandomUnavailable> {
    if failed.load(Ordering::Acquire) {
        return Err(RandomUnavailable);
    }
    draw(source, failed, &mut [0; 32])
}

/// One draw from `source`. A failure is recorded before it is returned,
/// so nothing that ran on its bytes can reach the network.
fn draw(
    source: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
    failed: &AtomicBool,
    bytes: &mut [u8],
) -> Result<(), RandomUnavailable> {
    source(bytes).map_err(|_| {
        failed.store(true, Ordering::Release);
        RandomUnavailable
    })
}

fn headers(family: Family) -> u16 {
    match family {
        Family::V4 => 28,
        Family::V6 => 48,
    }
}

/// Whether a UDP payload limit fits SSU2's smallest IP MTU once both packet
/// headers are added back.
fn carries_ssu2(family: Family, payload: u16) -> bool {
    u32::from(payload) + u32::from(headers(family)) >= u32::from(weaver_i2p_router::udp::MIN_MTU)
}

/// The configured inner IP MTU, after subtracting both packet headers.
pub fn payload(family: Family, mtu: u16) -> Option<u16> {
    mtu.min(1500)
        .checked_sub(headers(family))
        .filter(|n| carries_ssu2(family, *n))
}

fn public(ip: IpAddr) -> bool {
    if weaver_server_base::security::is_blocked_egress_ip(ip) {
        return false;
    }
    match ip {
        IpAddr::V4(v4) => {
            !v4.is_documentation()
                && !matches!(
                    v4.octets(),
                    [0 | 240..=255, ..]
                        | [100, 64..=127, ..]
                        | [192, 0, 0, _]
                        | [192, 88, 99, _]
                        | [198, 18..=19, ..]
                )
        }
        // Global unicast only. Exclude protocol assignments, transition
        // prefixes and documentation. This also excludes mapped IPv4.
        IpAddr::V6(v6) => {
            let [a, b, ..] = v6.segments();
            (0x2000..=0x3fff).contains(&a)
                && !matches!(
                    (a, b),
                    (0x2001, 0..=0x1ff | 0xdb8) | (0x2002, _) | (0x3fff, 0..=0xfff)
                )
        }
    }
}

fn admitted(to: SocketAddr, family: Family) -> bool {
    to.port() != 0
        && Family::of(&to) == family
        && public(to.ip())
        && !matches!(to, SocketAddr::V6(v6) if v6.scope_id() != 0)
}

/// Admissible for an operator's explicit public router endpoint.
pub fn public_endpoint(addr: SocketAddr) -> bool {
    addr.port() >= 1024 && admitted(addr, Family::of(&addr))
}

/// A socket the route has ended. Byte and datagram I/O reports an I/O
/// error by kind alone; no cause rides in it.
fn down() -> io::Error {
    ErrorKind::NetworkDown.into()
}

/// The cause of a failed dial on the route.
pub fn dial_fault(error: &weaver_tunnel::pipe::DialError) -> RouteFault {
    use weaver_tunnel::pipe::DialError;
    match error {
        DialError::Skipped(skip) => skip_fault(skip),
        DialError::AtCapacity(_) | DialError::SessionBudget => RouteFault::Capacity,
        DialError::Bind(_) | DialError::Egress(_) => RouteFault::Egress,
        DialError::Hop { source, .. } | DialError::Fatal(source) => tunnel_fault(source),
        DialError::Destination(_)
        | DialError::I2pNameOffI2p { .. }
        | DialError::NotAnI2pName { .. } => RouteFault::PeerUnreachable,
        DialError::Refused(_) => RouteFault::PeerRefused,
        // The route below a built-in router carries no I2P leg; an
        // answer from one is a hop's.
        DialError::I2p(_) => RouteFault::Proxy,
        DialError::Timeout { .. } => RouteFault::TimedOut,
    }
}

fn skip_fault(skip: &weaver_tunnel::Skip) -> RouteFault {
    use weaver_tunnel::Skip;
    match skip {
        Skip::LegRevoked
        | Skip::LegChanged
        | Skip::LegChangedInSetup
        | Skip::RouteChanged
        | Skip::PoolMemberChanged
        | Skip::PoolMemberRemoved
        | Skip::PoolMembersChanged
        | Skip::PoolStopped
        | Skip::PoolGone { .. }
        | Skip::NotAMember { .. }
        | Skip::MemberReplaced { .. } => RouteFault::Down,
        Skip::LegStreamLimit => RouteFault::Capacity,
        Skip::NoneOfCheckedAddresses { .. }
        | Skip::NoCompatibleAddress
        | Skip::NoDestination
        | Skip::SourceRefused => RouteFault::Refused,
        Skip::RungsUnavailable
        | Skip::DatagramsOnly
        | Skip::ConnectionsOnly
        | Skip::NamesOnly
        | Skip::NotI2pLeg
        | Skip::NoPoolMember
        | Skip::NoCandidate(_)
        | Skip::ProxyDisabled(_)
        | Skip::PoolDisabled(_)
        | Skip::CannotCarry { .. }
        | Skip::EgressMissing(_) => RouteFault::NoPath,
    }
}

/// The cause of a proxy or tunnel failure on the route.
pub fn tunnel_fault(error: &TunnelError) -> RouteFault {
    match error {
        TunnelError::AtCapacity { .. } => RouteFault::Capacity,
        TunnelError::Configuration(_)
        | TunnelError::HostKeyMismatch { .. }
        | TunnelError::Auth { .. }
        | TunnelError::Http3Tls { .. }
        | TunnelError::Http3ProxyStatus { .. }
        | TunnelError::ExecRefused { .. }
        | TunnelError::ForwardRefused { .. } => RouteFault::ProxyRefused,
        TunnelError::Connect { .. }
        | TunnelError::WireGuardConnect { .. }
        | TunnelError::Http3Connect { .. }
        | TunnelError::ChannelClosed { .. }
        | TunnelError::ConnectionLost { .. }
        | TunnelError::RemoteExitStatus { .. }
        | TunnelError::RemoteExitSignal { .. }
        | TunnelError::Engine(_) => RouteFault::Proxy,
        TunnelError::Dial { .. } => RouteFault::PeerUnreachable,
    }
}

trait Bound: Send + Sync {
    /// The local port, None for a socket with no local endpoint.
    fn port(&self) -> Option<u16>;
    fn close(&self);
}

struct Charged<T> {
    socket: T,
    charge: RouterSocket,
}

type Prepared = Charged<Arc<dyn weaver_tunnel::endpoint::DatagramSocket>>;

pub struct Sockets {
    leg: Arc<Revocable>,
    account: RouterAccount,
    direct_port: Option<OnceLock<u16>>,
    discover: Option<Family>,
    next_endpoint: OnceLock<SocketAddr>,
    // Each SOCKS5 UDP association holds its own control stream.
    socks_hops: u32,
    caps: watch::Sender<Capabilities>,
    generation: Generation,
    // One listener and one UDP binding per address family.
    bound: Mutex<[Option<Weak<dyn Bound>>; 3]>,
    prepared: Mutex<[Option<Prepared>; 2]>,
}

impl Sockets {
    #[cfg(test)]
    fn new(
        inner: Arc<dyn Dialer>,
        key: RouteKey,
        generation: Generation,
        ipv4: Option<FamilyCaps>,
        ipv6: Option<FamilyCaps>,
    ) -> Arc<Self> {
        let ceiling = weaver_i2p_router::driver::Settings::default().socket_ceiling();
        Self::on_route(
            inner,
            key,
            generation,
            ipv4,
            ipv6,
            RouterSocketLedger::default().account(key, ceiling),
            0,
        )
    }

    fn on_route(
        inner: Arc<dyn Dialer>,
        key: RouteKey,
        generation: Generation,
        ipv4: Option<FamilyCaps>,
        ipv6: Option<FamilyCaps>,
        account: RouterAccount,
        socks_hops: u32,
    ) -> Arc<Self> {
        let leg = Arc::new(Revocable::new(inner));
        let inbound = leg.clone().inbound();
        let clean = |family, mut caps: FamilyCaps| {
            caps.inbound = caps.inbound.filter(|(addr, source)| {
                admitted(*addr, family)
                    && inbound
                        .as_ref()
                        .is_some_and(|provider| match provider.forwarding() {
                            PortForwarding::Fixed(port) => addr.port() == port,
                            PortForwarding::None => {
                                matches!(
                                    source,
                                    weaver_i2p_router::AddressSource::Configured
                                        | weaver_i2p_router::AddressSource::Observed
                                )
                            }
                            PortForwarding::NatPmp { .. } => false,
                        })
            });
            caps.udp_payload_max = caps
                .udp_payload_max
                .filter(|n| carries_ssu2(family, *n))
                .map(|n| n.min(payload(family, 1500).unwrap()));
            caps
        };
        let ipv4 = ipv4.map(|caps| clean(Family::V4, caps));
        let ipv6 = ipv6.map(|caps| clean(Family::V6, caps));
        let route = (ipv4.is_some() || ipv6.is_some()).then_some(key);
        Arc::new(Self {
            leg,
            account,
            direct_port: None,
            discover: None,
            next_endpoint: OnceLock::new(),
            socks_hops,
            generation,
            caps: watch::Sender::new(Capabilities {
                generation,
                route,
                ipv4,
                ipv6,
            }),
            bound: Mutex::new(Default::default()),
            prepared: Mutex::new(Default::default()),
        })
    }

    pub fn revoke(&self) {
        self.leg.revoke();
        *self.prepared.lock().expect("pending router datagrams") = Default::default();
        self.caps.send_if_modified(|c| {
            if c.route.take().is_none() {
                return false;
            }
            c.generation.0 = c.generation.0.saturating_add(1);
            c.ipv4 = None;
            c.ipv6 = None;
            true
        });
        let held = std::mem::take(&mut *self.bound.lock().expect("router bindings"));
        for socket in held.into_iter().flatten().filter_map(|s| s.upgrade()) {
            socket.close();
        }
    }

    fn check(&self) -> Result<(), RouteFault> {
        if random_failed() || self.leg.is_revoked() || self.caps.borrow().route.is_none() {
            return Err(RouteFault::Down);
        }
        Ok(())
    }

    // Both link dials and HTTPS source dials use this leg. A failed or
    // cancelled open drops the charge here. Once open, the leg reports
    // closure even if the caller retains a revoked stream.
    async fn dial(&self, target: &Target) -> Result<Dialed, RouteFault> {
        self.check()?;
        let charge = self.account.take()?;
        let dialed = self
            .leg
            .dial(target)
            .await
            .map_err(|error| dial_fault(&error))?;
        Ok(charged_stream(dialed, charge))
    }

    fn register(&self, slot: usize, handle: Arc<dyn Bound>) -> Result<(), RouteFault> {
        let mut bound = self.bound.lock().expect("router bindings");
        self.check()?;
        if bound[slot].as_ref().and_then(Weak::upgrade).is_some() {
            return Err(RouteFault::InUse);
        }
        bound[slot] = Some(Arc::downgrade(&handle));
        Ok(())
    }

    fn routed<T>(&self, value: T) -> Result<Routed<T>, RouteFault> {
        self.check()?;
        Ok(Routed {
            generation: self.generation,
            value,
        })
    }
}

impl Drop for Sockets {
    fn drop(&mut self) {
        self.revoke();
    }
}

impl RouterNet for Sockets {
    fn discovering_endpoint(&self) -> bool {
        self.discovering()
    }

    fn bound_port(&self) -> Option<u16> {
        let bound = self.bound.lock().expect("router bindings");
        let mut ports = bound
            .iter()
            .flatten()
            .filter_map(Weak::upgrade)
            .filter_map(|socket| socket.port());
        let first = ports.next()?;
        ports.all(|port| port == first).then_some(first)
    }

    fn retain_port(&self, port: u16) {
        if port >= 1024
            && let Some(direct) = &self.direct_port
        {
            let _ = direct.set(port);
        }
    }

    fn verified_endpoint(&self, endpoint: SocketAddr) {
        let family = Family::of(&endpoint);
        if self.discover != Some(family) || !public_endpoint(endpoint) || self.check().is_err() {
            return;
        }
        let Some(caps) = self.caps.borrow().family(family).cloned() else {
            return;
        };
        if caps.udp_payload_max.is_none()
            || caps.inbound.is_some_and(|(addr, _)| addr == endpoint)
            || self.bind_port(&caps) != endpoint.port()
        {
            return;
        }
        // A new public IP requires a fresh identity. Never amend a live
        // generation in place, even when the port has not changed.
        if self.next_endpoint.set(endpoint).is_ok() {
            self.revoke();
        }
    }

    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.caps.subscribe()
    }

    fn connect(&self, to: SocketAddr) -> BoxFuture<'_, Result<Routed<Stream>, RouteFault>> {
        Box::pin(async move {
            self.check()?;
            let family = Family::of(&to);
            if self.caps.borrow().family(family).is_none() || !admitted(to, family) {
                return Err(RouteFault::Refused);
            }
            let target = Target {
                host: to.ip().to_string(),
                port: to.port(),
                addresses: vec![to.ip()],
                purpose: Purpose::I2pRouterLink,
            };
            let dialed = self.dial(&target).await?;
            self.routed(stream(dialed))
        })
    }

    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        Box::pin(async move {
            self.check()?;
            let caps = self.caps.borrow().clone();
            let mut endpoints = [caps.ipv4, caps.ipv6]
                .into_iter()
                .flatten()
                .filter_map(|c| c.inbound);
            let Some((address, _)) = endpoints.next() else {
                return Ok(None);
            };
            if endpoints.next().is_some() {
                return Err(RouteFault::Inbound);
            }
            let provider = self.leg.clone().inbound().ok_or(RouteFault::Down)?;
            let forwarded = matches!(provider.forwarding(), PortForwarding::Fixed(_));
            let charge = self.account.take()?;
            let socket = tokio::select! {
                biased;
                _ = self.leg.cancelled() => return Err(RouteFault::Down),
                socket = provider.listen(address.port(), forwarded)
                    => socket.map_err(|error| tunnel_fault(&error))?,
            };
            if socket.local_addr().port() != address.port()
                || Family::of(&socket.local_addr()) != Family::of(&address)
            {
                return Err(RouteFault::Unbound);
            }
            let held = Arc::new(Listening {
                port: socket.local_addr().port(),
                socket: Mutex::new(Some(Arc::new(Charged { socket, charge }))),
                account: self.account.clone(),
                family: Family::of(&address),
                leg: self.leg.clone(),
            });
            self.register(0, held.clone())?;
            self.routed(Box::new(Incoming(held)) as Box<dyn Listener>)
                .map(Some)
        })
    }

    fn udp(&self, family: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>> {
        Box::pin(self.open_udp(family))
    }
}

type ChargedListener = Charged<Box<dyn InboundListener>>;

struct Listening {
    port: u16,
    socket: Mutex<Option<Arc<ChargedListener>>>,
    account: RouterAccount,
    family: Family,
    leg: Arc<Revocable>,
}

impl Bound for Listening {
    fn port(&self) -> Option<u16> {
        Some(self.port)
    }
    fn close(&self) {
        self.socket.lock().expect("router listener").take();
    }
}

struct Incoming(Arc<Listening>);

impl Listener for Incoming {
    fn accept(&self) -> BoxFuture<'_, Result<(Stream, SocketAddr), AcceptError>> {
        Box::pin(async move {
            let socket = self
                .0
                .socket
                .lock()
                .expect("router listener")
                .clone()
                .ok_or(AcceptError::Route(RouteFault::Down))?;
            loop {
                // A full socket ledger, or a full tunnel, leaves the
                // listener open. Revocation, closing and any other failure
                // of the inner listener end it, and the router binds again.
                let charge = self.0.account.take().map_err(AcceptError::Route)?;
                let dialed = tokio::select! {
                    biased;
                    _ = self.0.leg.cancelled() => return Err(AcceptError::Route(RouteFault::Down)),
                    accepted = socket.socket.accept() => accepted.map_err(inner_accept)?,
                };
                if let Some(from) = dialed.peer.filter(|from| admitted(*from, self.0.family)) {
                    return Ok((stream(charged_stream(dialed, charge)), from));
                }
                drop(dialed);
                drop(charge);
                tokio::task::yield_now().await;
            }
        })
    }
}

/// The router keeps a listener whose tunnel is full; every other failure
/// of the inner listener ends it.
fn inner_accept(error: TunnelError) -> AcceptError {
    AcceptError::Route(tunnel_fault(&error))
}

// The tunnel stream is Send. The router asks for Sync too, but all
// polling is exclusive and never takes a lock.
struct Tracked(Mutex<Box<dyn TunnelStream>>);

fn charged_stream(dialed: Dialed, charge: RouterSocket) -> Dialed {
    dialed.outcome.on_close(move || {
        let _ = &charge;
    });
    dialed
}

fn stream(mut dialed: Dialed) -> Stream {
    if let Some(setup) = dialed.setup.take() {
        setup.complete(true);
    }
    Box::new(Tracked(Mutex::new(dialed.into_observed_stream())))
}

impl AsyncRead for Tracked {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(self.0.get_mut().expect("router stream")).poll_read(cx, buf)
    }
}

impl AsyncWrite for Tracked {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if random_failed() {
            return Poll::Ready(Err(down()));
        }
        Pin::new(self.0.get_mut().expect("router stream")).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.0.get_mut().expect("router stream")).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self.0.get_mut().expect("router stream")).poll_shutdown(cx)
    }
}
