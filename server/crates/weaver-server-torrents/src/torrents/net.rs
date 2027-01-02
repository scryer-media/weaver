// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The sockets a torrent session uses, for the one leg of its route.
//!
//! A leg's path decides whether the session dials with its own kernel
//! sockets or through the leg's dialer. Whether it may use UDP at all (DHT,
//! UDP trackers) and whether it can listen are the dialer's to say: a ladder
//! leg listens inside its tunnel when it ends in a WireGuard hop.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io::{self, IoSlice, IoSliceMut};
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

use tokio::io::{AsyncRead, ReadBuf};
use tokio::task::JoinError;
use weaver_torrent::network::{
    AsyncReadVectored, AsyncReadVectoredIntoCompat, BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture,
    DatagramSend, DatagramSocket, Departure, DepartureSlot, Fragmenting, Resolved, Resolver,
    TcpRoom, TcpWant,
};
use weaver_torrent::upnp::{
    PortMapReceiver, PortMapped, PortmapProtocol, PortmapTransport, Unmapped,
};
use weaver_torrent::{
    ClientShape, ClientUse, Egress, HttpClients, HttpTarget, SocketFactory, StreamListener,
};
use weaver_tunnel::bridge::ConnectionOutcome;
use weaver_tunnel::endpoint::{DatagramSocket as TunnelSocket, DatagramTransport};
use weaver_tunnel::pipe::{
    DialError, DialedStream, Dialer, InboundListener as Listening, PortForwarding, Purpose,
    Resolution, Revocable, Target,
};
use weaver_tunnel::send_buffer::{self, PeerSends, SendBuffer};

#[cfg(test)]
use crate::proxies::{EgressBinding, LegPath};
use crate::proxies::{Held, PathBridge};
use crate::torrents::leg_fault::LegFault;
use crate::torrents::service::fault::Shared;
use weaver_server_pipeline::torrents::net::carrier;
#[cfg(test)]
use weaver_server_pipeline::torrents::net::reachable;
pub use weaver_server_pipeline::torrents::net::{Exposure, LegKind, Shape};

// The route's own error from a dial to a peer, as the session's socket error
// carries it. It names no source, so the socket error reads as its words
// alone.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct NotDialed(pub(crate) Held<DialError>);

/// What a leg's sockets were asked for that the leg does not do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum LegLacks {
    #[error("this leg cannot listen")]
    Listening,
    #[error("the leg binds no socket of its own")]
    OwnSocket,
    #[error("tunnel datagram polling requires an owned sender")]
    PolledSends,
    #[error("this leg carries no UDP")]
    Udp,
}

impl From<LegLacks> for io::Error {
    fn from(lacks: LegLacks) -> Self {
        Self::new(io::ErrorKind::Unsupported, lacks)
    }
}

// The port mapper's client was not built: nothing holds it to the leg's
// device.
#[derive(Debug, thiserror::Error)]
#[error("the gateway's client is not held to the leg's device: {0}")]
struct GatewayUnheld(LegFault);

#[cfg(test)]
#[path = "net/i2p_tests.rs"]
mod i2p_tests;

/// Peer sockets through a leg's dialer; a leg that pins a source address
/// also listens and carries UDP on it, and any other leg carries UDP through
/// its dialer when the dialer carries datagrams.
pub struct LegSockets {
    dialer: Arc<dyn Dialer>,
    stage: Option<Arc<Revocable>>,
    source: Option<IpAddr>,
    tunnels: Arc<PeerTunnels>,
    sends: Arc<PeerSends>,
    forwarded: Arc<Forwarded>,
    // The I2P leg the dialer's exit is, when it is one.
    i2p: Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>>,
}

// The port the provider at the leg's tunnel forwards, for the one uTP
// socket peers reach through it.
#[derive(Default)]
struct Forwarded {
    // The port the forwarded TCP listener took, once the leg has one: the
    // uTP socket asked for that port is the listener's own.
    listener: Mutex<Option<u16>>,
    // Whether a uTP socket holds the forwarded port. One at a time does, so
    // another listener's uTP socket never takes it too.
    taken: std::sync::atomic::AtomicBool,
    // The port the gateway forwards now, for one that forwards on request.
    port: tokio::sync::watch::Sender<Option<u16>>,
}

// A uTP socket's hold on the forwarded port, given back when it goes.
struct ForwardedHold(Arc<Forwarded>);

impl Drop for ForwardedHold {
    fn drop(&mut self) {
        self.0.taken.store(false, Ordering::Release);
    }
}

impl Forwarded {
    // The hold for a uTP socket asked for `port`: the forwarded listener's
    // partner, or the leg's first when it has no forwarded listener.
    fn hold(self: &Arc<Self>, port: u16) -> Option<ForwardedHold> {
        let listener = *self.listener.lock().unwrap_or_else(PoisonError::into_inner);
        if listener.is_some_and(|listener| listener != port) {
            return None;
        }
        self.taken
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
            .then(|| ForwardedHold(Arc::clone(self)))
    }
}

impl LegSockets {
    pub fn new(dialer: Arc<dyn Dialer>, kind: &LegKind) -> Self {
        Self::on_stage(dialer, kind, None)
    }

    pub(super) fn on_stage(
        dialer: Arc<dyn Dialer>,
        kind: &LegKind,
        stage: Option<Arc<Revocable>>,
    ) -> Self {
        let i2p = Arc::clone(&dialer).i2p();
        Self {
            dialer,
            stage,
            source: kind.listen_ip(),
            tunnels: Arc::default(),
            sends: Arc::default(),
            forwarded: Arc::default(),
            i2p,
        }
    }

    /// Which path each of the leg's live TCP peer connections rides.
    pub fn tunnels(&self) -> Arc<PeerTunnels> {
        Arc::clone(&self.tunnels)
    }

    /// What the leg's TCP peer sockets got of the send buffer they asked
    /// for, and what their writes waited on.
    pub fn sends(&self) -> Arc<PeerSends> {
        Arc::clone(&self.sends)
    }

    // A listener on `addr`'s port: on the pinned source address, else inside
    // the leg's tunnel, where the `forwarded` one takes the port the tunnel's
    // provider forwards.
    fn listen<'a>(
        &'a self,
        addr: SocketAddr,
        forwarded: bool,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        if let Some(ip) = self.source {
            return Box::pin(async move {
                let listener =
                    tokio::net::TcpListener::bind(SocketAddr::new(ip, addr.port())).await?;
                let asked = send_buffer::send_bytes(&Purpose::Torrent);
                Ok(Box::new(Listener {
                    sized: send_buffer::size_listener(&listener, asked),
                    listener,
                    sends: self.sends(),
                }) as Box<dyn StreamListener>)
            });
        }
        let Some(inbound) = Arc::clone(&self.dialer).inbound() else {
            return Box::pin(async move { Err(LegLacks::Listening.into()) });
        };
        let tunnels = self.tunnels();
        let sends = self.sends();
        let slot = forwarded.then(|| Arc::clone(&self.forwarded));
        shared(async move {
            let listener = inbound
                .listen(addr.port(), forwarded)
                .await
                .map_err(io::Error::other)?;
            // The forwarded listener publishes each port its gateway forwards
            // for the leg's uTP socket, until it goes.
            let publishing = slot.map(|slot| {
                *slot.listener.lock().unwrap_or_else(PoisonError::into_inner) =
                    Some(listener.local_addr().port());
                let mapping = listener.mapping();
                Abort(tokio::spawn(async move {
                    let Some(mut mapping) = mapping else { return };
                    while mapping.changed().await.is_ok() {
                        let port = mapping.borrow_and_update().external_port;
                        slot.port.send_if_modified(|now| {
                            let changed = *now != port;
                            *now = port;
                            changed
                        });
                    }
                }))
            });
            Ok(Box::new(Arriving {
                listener,
                tunnels,
                sends,
                _publishing: publishing,
            }) as Box<dyn StreamListener>)
        })
    }

    // The datagrams the session's UDP rides, when not the source address.
    fn carrier(&self) -> Option<Arc<dyn DatagramTransport>> {
        self.source
            .is_none()
            .then(|| carrier(&self.dialer))
            .flatten()
    }
}

// A future the session can share between threads. The session's futures
// must be Sync and a tunnel socket's are not; nothing reaches this one but
// its poll, which holds it exclusively.
fn shared<'a, T>(future: impl Future<Output = T> + Send + 'a) -> BoxFuture<'a, T> {
    let mut future = Mutex::new(Box::pin(future));
    Box::pin(std::future::poll_fn(move |cx| {
        future
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
            .poll(cx)
    }))
}

/// The path, egress and proxies, each live TCP peer connection of a leg
/// rides, by the peer's address: the one way to tell which tunnel's bytes a
/// peer holds. Every connection is counted, those over the kernel's sockets
/// too, so a peer whose address has a connection on another path as well is
/// never taken for the asking tunnel's.
#[derive(Default)]
pub struct PeerTunnels(Mutex<PeerRides>);

// Each peer's live connections, by the egress and proxies each rides.
type PeerRides = HashMap<SocketAddr, Vec<(u32, Vec<u32>)>>;

impl PeerTunnels {
    // Count a connection to `peer` over `path` until the guard drops.
    fn hold(
        self: &Arc<Self>,
        peer: SocketAddr,
        path: &weaver_tunnel::pipe::DialPath,
    ) -> PeerTunnel {
        let rides = (path.egress, path.proxies.clone());
        self.lock().entry(peer).or_default().push(rides.clone());
        PeerTunnel {
            tunnels: Arc::clone(self),
            peer,
            rides,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PeerRides> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether every live connection to `peer` rides a path `on` takes, and
    /// it has one.
    pub fn only_on(&self, peer: SocketAddr, on: impl Fn(u32, &[u32]) -> bool) -> bool {
        self.lock().get(&peer).is_some_and(|rides| {
            !rides.is_empty() && rides.iter().all(|(egress, proxies)| on(*egress, proxies))
        })
    }
}

// One live connection counted in [`PeerTunnels`].
struct PeerTunnel {
    tunnels: Arc<PeerTunnels>,
    peer: SocketAddr,
    rides: (u32, Vec<u32>),
}

impl Drop for PeerTunnel {
    fn drop(&mut self) {
        let mut tunnels = self.tunnels.lock();
        if let Some(rides) = tunnels.get_mut(&self.peer) {
            if let Some(at) = rides.iter().position(|ride| *ride == self.rides) {
                rides.swap_remove(at);
            }
            if rides.is_empty() {
                tunnels.remove(&self.peer);
            }
        }
    }
}

// A peer connection's read half through a leg's dialer. The leg counts the
// bytes it reads, as it counts those of every connection it carries, and
// the path it rides while it is open.
struct Counted {
    read: BoxAsyncReadVectored,
    outcome: Arc<ConnectionOutcome>,
    // None for a link with no address, as an I2P one.
    _rides: Option<PeerTunnel>,
}

impl AsyncRead for Counted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.read).poll_read(cx, buf);
        self.outcome.read(buf.filled().len() - before);
        polled
    }
}

impl AsyncReadVectored for Counted {
    fn poll_read_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.read).poll_read_vectored(cx, vec);
        if let Poll::Ready(Ok(read)) = polled {
            self.outcome.read(read);
        }
        polled
    }

    fn set_read_mark(&mut self, bytes: usize) {
        self.read.set_read_mark(bytes);
    }
}

// A tunnel stream's read half whose read mark goes to the socket beneath
// it through the handle the stream was dialled with.
struct Marking {
    read: BoxAsyncReadVectored,
    mark: weaver_tunnel::ReadMark,
}

impl AsyncRead for Marking {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.read).poll_read(cx, buf)
    }
}

impl AsyncReadVectored for Marking {
    fn poll_read_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        vec: &mut [IoSliceMut<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.read).poll_read_vectored(cx, vec)
    }

    fn set_read_mark(&mut self, bytes: usize) {
        self.mark.set(bytes);
    }
}

// A kernel socket takes its read mark itself; a tunnel stream takes one
// through `mark`, when it was dialled with one. A kernel socket's writes are
// watched for `sends`.
fn halves(
    stream: DialedStream,
    mark: Option<weaver_tunnel::ReadMark>,
    sends: &Arc<PeerSends>,
) -> (BoxAsyncReadVectored, BoxAsyncWrite) {
    match stream {
        DialedStream::Socket(socket) => {
            let (read, write) = socket.into_split();
            (Box::new(read), sends.watch(write))
        }
        DialedStream::Tunnel(stream) => {
            let (read, write) = tokio::io::split(stream);
            let read: BoxAsyncReadVectored = Box::new(read.into_vectored_compat());
            let read: BoxAsyncReadVectored = match mark {
                Some(mark) => Box::new(Marking { read, mark }),
                None => read,
            };
            (read, Box::new(write))
        }
    }
}

impl LegSockets {
    // The leg's datagram socket for `addr`; one the leg binds at its source
    // address holds the receive buffer `made` names.
    fn bind_datagrams<'a>(
        &'a self,
        addr: SocketAddr,
        made: Datagrams,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        if let Some(ip) = self.source {
            // The leg's route binds it at the leg's source address, as it
            // binds every socket the leg dials from.
            let requested = SocketAddr::new(ip, addr.port());
            let bound = self.dialer.bind_local_udp(requested);
            return Box::pin(async move {
                let socket = bound.unwrap_or_else(|| Err(LegLacks::OwnSocket.into()))?;
                match made {
                    Datagrams::Utp(receive_buffer) => {
                        weaver_torrent::network::utp_datagrams(socket, requested, receive_buffer)
                    }
                    Datagrams::Buffered(receive_buffer) => {
                        weaver_torrent::network::buffered_leg_datagrams(
                            socket,
                            requested,
                            receive_buffer,
                        )
                    }
                    Datagrams::Plain => weaver_torrent::network::leg_datagrams(socket),
                }
            });
        }
        let Some(carrier) = self.carrier() else {
            return Box::pin(async move {
                if self.stage.as_ref().is_some_and(|stage| stage.is_revoked()) {
                    return Err(stopped_socket());
                }
                Ok(Arc::new(NoDatagrams::new(addr)) as Arc<dyn DatagramSocket>)
            });
        };
        // A uTP socket in a tunnel is bound on its port by name, where the
        // tunnel's listener is: the tunnel gives any other socket a port of
        // its own choosing. The one peers reach through the port the
        // tunnel's provider forwards sits on that port, as the forwarded
        // listener does: the fixed one from the start, else each one the
        // gateway forwards.
        let inbound = match made {
            Datagrams::Utp(_) => Arc::clone(&self.dialer).inbound(),
            Datagrams::Plain | Datagrams::Buffered(_) => None,
        };
        let forwarding = inbound
            .as_ref()
            .map(|inbound| inbound.forwarding())
            .filter(|forwarding| *forwarding != PortForwarding::None);
        let hold = forwarding.and_then(|_| self.forwarded.hold(addr.port()));
        let addr = match (forwarding, &hold) {
            (Some(PortForwarding::Fixed(port)), Some(_)) => SocketAddr::new(addr.ip(), port),
            _ => addr,
        };
        let follows = matches!(
            (forwarding, &hold),
            (Some(PortForwarding::NatPmp { .. }), Some(_))
        );
        let slot = Arc::clone(&self.forwarded);
        shared(async move {
            let socket = match &inbound {
                Some(inbound) => inbound.bind_datagrams(addr.port()).await,
                None => carrier.bind(addr).await,
            }
            .map_err(io::Error::other)?;
            // Bound again the way it was bound first, inside the tunnel that
            // replaces the one it is in.
            let rebind: Rebind = match &inbound {
                Some(inbound) => {
                    let inbound = Arc::clone(inbound);
                    Box::new(move |port| {
                        let inbound = Arc::clone(&inbound);
                        Box::pin(async move { inbound.bind_datagrams(port).await })
                    })
                }
                None => {
                    let carrier = Arc::clone(&carrier);
                    Box::new(move |_| {
                        let carrier = Arc::clone(&carrier);
                        Box::pin(async move { carrier.bind(addr).await })
                    })
                }
            };
            let mut carried = Carried::new(socket, addr, matches!(made, Datagrams::Utp(_)));
            carried.stage = self.stage.clone();
            let carried = carried.rebinding(rebind);
            Ok(Arc::new(match (hold, inbound) {
                (Some(hold), Some(inbound)) if follows => {
                    carried.following(inbound, addr.ip(), slot.port.subscribe(), hold)
                }
                (Some(hold), _) => carried.holding(hold),
                (None, _) => carried,
            }) as Arc<dyn DatagramSocket>)
        })
    }
}

/// What a leg's datagram socket is bound for. A receive buffer is in bytes,
/// and only a kernel socket is given one.
#[derive(Clone, Copy)]
enum Datagrams {
    Plain,
    Buffered(usize),
    Utp(usize),
}

impl SocketFactory for LegSockets {
    // A look before a TCP dial. Refused only because the tunnel's other side
    // holds past its share, the refusal's demand goes to the torrent as its
    // TCP want: while the torrent holds it, torrents press for the room and
    // that side is asked to give back. The dial meanwhile goes over uTP,
    // which waits on nothing. The leg itself holds nothing.
    fn tcp_room(&self) -> TcpRoom {
        match self.dialer.wait_room(&Purpose::Torrent) {
            Ok(()) => TcpRoom::Free,
            Err(capacity) if capacity.demand.is_empty() => TcpRoom::Full,
            Err(capacity) => TcpRoom::Crowded(TcpWant::new(capacity.demand)),
        }
    }

    fn datagram_room(&self) -> bool {
        self.dialer.has_room(&Purpose::Datagram)
    }

    fn connect_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
        Box::pin(async move {
            let target = Target {
                host: addr.ip().to_string(),
                port: addr.port(),
                purpose: Purpose::Torrent,
                addresses: vec![addr.ip()],
            };
            // The dial runs as a task of its own: its future is not Sync,
            // and the session's are.
            let dialer = Arc::clone(&self.dialer);
            let mut dial = Abort(tokio::spawn(async move { dialer.dial(&target).await }));
            let dialed = (&mut dial.0)
                .await
                .map_err(io::Error::other)?
                .map_err(|error| io::Error::other(NotDialed(Held::new(error))))?;
            let rides = self.tunnels.hold(addr, &dialed.path);
            self.sends.opened(dialed.outcome.send_buffer());
            let (read, write) = halves(dialed.stream, dialed.read_mark, &self.sends);
            let read = Counted {
                read,
                outcome: dialed.outcome,
                _rides: Some(rides),
            };
            Ok((Box::new(read) as BoxAsyncReadVectored, write))
        })
    }

    fn listen_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        self.listen(addr, false)
    }

    fn listen_peers_tcp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
        self.listen(addr, true)
    }

    fn bind_udp<'a>(
        &'a self,
        addr: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.bind_datagrams(addr, Datagrams::Plain)
    }

    fn bind_buffered_udp<'a>(
        &'a self,
        addr: SocketAddr,
        receive_buffer: usize,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.bind_datagrams(addr, Datagrams::Buffered(receive_buffer))
    }

    fn bind_utp<'a>(
        &'a self,
        addr: SocketAddr,
        receive_buffer: usize,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        self.bind_datagrams(addr, Datagrams::Utp(receive_buffer))
    }

    // Where the leg's route sends traffic toward `to` from, as its requests
    // leave.
    fn source_toward(&self, to: SocketAddr) -> Option<io::Result<IpAddr>> {
        self.dialer.source_toward(to)
    }

    // The IPv6 addresses the leg's route may send from, as its egress
    // lists them.
    fn ipv6_sources(&self) -> Option<io::Result<weaver_torrent::Ipv6Sources>> {
        self.dialer.ipv6_sources()
    }

    fn gateway_socket<'a>(
        &'a self,
        local: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        gateway_socket(&self.dialer, local)
    }

    // The leg's I2P exit, when it is an I2P hop.
    fn i2p(&self) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        self.i2p.clone()
    }
}

// A socket in the leg's tunnel, as the session's datagram socket.
struct Carried {
    // A tunnel can be replaced within the same stage. A revoked stage never returns.
    stage: Option<Arc<Revocable>>,
    // The tunnel socket it sends and receives on now; None once stopped.
    socket: Arc<CarriedSocket>,
    // Where `socket` is bound.
    bind_addr: Arc<Mutex<SocketAddr>>,
    link_mtu: Option<u16>,
    sends: Option<Arc<CarriedSends>>,
    worker: Mutex<CarriedWorker>,
    // Moves `socket` to each port the leg's gateway forwards.
    follower: Mutex<Option<Abort<()>>>,
    // Whether `socket` moves: a receive then carries on on the new one.
    moves: bool,
    // Binds `socket` again inside each tunnel that replaces its own.
    keeper: Mutex<Option<Abort<()>>>,
    // Whether `keeper` runs: a socket whose tunnel stopped is then waited
    // out, not failed.
    rebinds: bool,
    _forwarded: Option<ForwardedHold>,
}

type CarriedSocket = tokio::sync::watch::Sender<Option<Arc<dyn TunnelSocket>>>;

// Binds a carried socket again on a port, inside the tunnel that is the
// leg's now.
type Rebind = Box<
    dyn Fn(
            u16,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<Arc<dyn TunnelSocket>, weaver_tunnel::TunnelError>>
                    + Send,
            >,
        > + Send
        + Sync,
>;

const REBIND_RETRY_FIRST: std::time::Duration = std::time::Duration::from_secs(1);
const REBIND_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(30);

// The wait after the `failures`th bind in a row to fail: doubling from the
// first, up to the most.
fn rebind_retry_wait(failures: u32) -> std::time::Duration {
    REBIND_RETRY_FIRST
        .saturating_mul(1u32 << failures.saturating_sub(1).min(16))
        .min(REBIND_RETRY_MAX)
}

const CARRIED_SEND_REST_FIRST: std::time::Duration = std::time::Duration::from_millis(100);
const CARRIED_SEND_REST_MAX: std::time::Duration = std::time::Duration::from_secs(5);

// The rest after the `failures`th send in a row to fail on a socket that is
// still open: doubling from the first, up to the most.
fn carried_send_rest(failures: u32) -> std::time::Duration {
    CARRIED_SEND_REST_FIRST
        .saturating_mul(1u32 << failures.saturating_sub(1).min(16))
        .min(CARRIED_SEND_REST_MAX)
}

// What a carried socket is while its tunnel is being replaced: a link that
// is down. A packet sent is lost, nothing arrives, and it holds none of the
// tunnel's bytes, so the old socket's go back before the new one takes its
// own.
struct Parked {
    local: SocketAddr,
    link_mtu: Option<u16>,
}

#[async_trait::async_trait]
impl TunnelSocket for Parked {
    async fn send_to(&self, _: &[u8], _: SocketAddr) -> io::Result<()> {
        Ok(())
    }
    async fn recv_from(&self, _: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        std::future::pending().await
    }
    fn local_addr(&self) -> Option<SocketAddr> {
        Some(self.local)
    }
    fn link_mtu(&self) -> Option<u16> {
        self.link_mtu
    }
    fn is_closed(&self) -> bool {
        false
    }
    async fn closed(&self) {
        std::future::pending().await
    }
}

// Whether `held` is the socket `other` is.
fn same_socket(held: &Arc<dyn TunnelSocket>, other: &Arc<dyn TunnelSocket>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(held), Arc::as_ptr(other))
}

// How the worker ended, once it has.
type WorkerEnd = Option<Result<(), Shared<JoinError>>>;

struct CarriedWorker {
    task: Option<tokio::task::JoinHandle<()>>,
    completion: Option<tokio::sync::watch::Receiver<WorkerEnd>>,
}

const CARRIED_SEND_PACKETS: usize = 256;
const CARRIED_SEND_BYTES: usize = 256 * 1024;

struct CarriedPacket {
    bytes: Vec<u8>,
    target: SocketAddr,
    // A uTP data packet's departure: the worker records when it handed the
    // packet to the tunnel, so the stream times it from then.
    departure: Option<Departure>,
}

// Why nothing more is sent on a socket the tunnel carries.
#[derive(Debug, Clone, thiserror::Error)]
enum CarriedFault {
    #[error("the tunnel datagram socket stopped")]
    Stopped,
    #[error("the tunnel datagram send failed: {0}")]
    SendFailed(Shared<io::Error>),
}

impl From<CarriedFault> for io::Error {
    fn from(fault: CarriedFault) -> Self {
        Self::new(io::ErrorKind::BrokenPipe, fault)
    }
}

struct CarriedWaiter {
    key: usize,
    len: usize,
    waker: Waker,
}

#[derive(Default)]
struct CarriedPending {
    packets: VecDeque<CarriedPacket>,
    // Includes the packet currently owned by the worker.
    count: usize,
    bytes: usize,
    // Oldest first.
    waiters: VecDeque<CarriedWaiter>,
    stopped: bool,
    fault: Option<CarriedFault>,
}

impl CarriedPending {
    fn fits(&self, count: usize, bytes: usize) -> bool {
        count < CARRIED_SEND_PACKETS && bytes <= CARRIED_SEND_BYTES
    }

    // The oldest waiters the free room admits. A waiter never overtakes an
    // older one that does not fit yet; one that loses its room to another
    // sender registers again.
    fn admitted(&mut self) -> Vec<Waker> {
        let (mut count, mut bytes) = (self.count, self.bytes);
        let mut admitted = Vec::new();
        while let Some(waiter) = self.waiters.front()
            && self.fits(count, bytes + waiter.len)
        {
            count += 1;
            bytes += waiter.len;
            admitted.extend(self.waiters.pop_front().map(|waiter| waiter.waker));
        }
        admitted
    }
}

// A send the carrier refuses for its destination alone, such as one in a
// family the tunnel has no address in. That packet is lost; the socket and
// every other destination keep going.
fn fails_only_its_target(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::InvalidInput
            | io::ErrorKind::AddrNotAvailable
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
}

struct CarriedSends {
    pending: Mutex<CarriedPending>,
    ready: tokio::sync::Notify,
    terminal: tokio::sync::watch::Sender<bool>,
    // Whether the socket is bound again when its tunnel is replaced: a send
    // that fails on a closed socket is then a lost packet, not the socket's
    // end.
    rebinds: std::sync::atomic::AtomicBool,
}

impl CarriedSends {
    fn error(pending: &CarriedPending) -> io::Error {
        pending
            .fault
            .clone()
            .unwrap_or(CarriedFault::Stopped)
            .into()
    }

    fn stop(&self, fault: Option<CarriedFault>) {
        let (waiters, dropped) = {
            let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            pending.stopped = true;
            if pending.fault.is_none() {
                pending.fault = fault;
            }
            let dropped = std::mem::take(&mut pending.packets);
            pending.bytes = 0;
            pending.count = 0;
            (std::mem::take(&mut pending.waiters), dropped)
        };
        // Each packet dropped unsent tells its stream it never left, once
        // the queue's lock is released.
        drop(dropped);
        self.terminal.send_replace(true);
        self.ready.notify_one();
        for waiter in waiters {
            waiter.waker.wake();
        }
    }

    async fn run(
        self: Arc<Self>,
        mut placed: tokio::sync::watch::Receiver<Option<Arc<dyn TunnelSocket>>>,
    ) {
        let Some(mut socket) = placed.borrow_and_update().clone() else {
            return;
        };
        // Sends in a row that failed on a socket still open.
        let mut failures = 0u32;
        loop {
            let ready = self.ready.notified();
            tokio::pin!(ready);
            ready.as_mut().enable();
            let packet = {
                let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
                if pending.stopped {
                    return;
                }
                pending.packets.pop_front()
            };
            let Some(mut packet) = packet else {
                // An idle worker lets go of a socket that moved at once, so
                // the old one is not held until the next send.
                tokio::select! {
                    () = ready => {}
                    changed = placed.changed() => match changed.ok().and_then(|()| placed.borrow_and_update().clone()) {
                        Some(moved) => socket = moved,
                        None => return,
                    },
                }
                continue;
            };
            // A socket moved to another port sends every packet from there
            // on. One stopped meanwhile has dropped the queue already.
            if placed.has_changed().unwrap_or(false) {
                match placed.borrow_and_update().clone() {
                    Some(moved) => socket = moved,
                    None => return,
                }
            }
            // Handed to the tunnel now: a data packet is timed from here,
            // as libtorrent stamps a packet as late as it can, just before
            // its send (utp_stream.cpp v2.0.15:1789-1793).
            let handed_off = tokio::time::Instant::now();
            let departure = packet.departure.take();
            let sent = socket.send_to(&packet.bytes, packet.target).await;
            if let Some(departure) = departure
                && sent.is_ok()
            {
                departure.left(handed_off);
            }
            let mut replaced = false;
            let mut rest = None;
            match sent {
                Ok(()) => failures = 0,
                Err(error) if fails_only_its_target(&error) => {}
                // A datagram the path refuses for its size is that packet's
                // loss alone: a smaller one still leaves, so nothing rests.
                Err(error) if weaver_torrent::network::is_message_size_error(&error) => {}
                Err(error) if socket.is_closed() => {
                    if self.rebinds.load(Ordering::Relaxed) {
                        // The tunnel stopped under the packet, which is lost
                        // with it. The socket carries on inside its
                        // replacement.
                        replaced = true;
                    } else {
                        self.stop(Some(CarriedFault::SendFailed(error.into())));
                        return;
                    }
                }
                Err(error) => {
                    // The socket is open: the packet is lost, and the socket
                    // rests before its next send and carries on, as its
                    // receive does after an error on an open socket.
                    failures = failures.saturating_add(1);
                    let wait = carried_send_rest(failures);
                    weaver_log_throttle::warn_throttled!(
                        every = std::time::Duration::from_secs(60),
                        failures,
                        rest_ms = wait.as_millis() as u64,
                        %error,
                        "a torrent datagram send through the tunnel failed; the packet is lost and the socket rests before its next send"
                    );
                    rest = Some(wait);
                }
            }
            let waiters = {
                let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
                if pending.stopped {
                    return;
                }
                pending.count -= 1;
                pending.bytes -= packet.bytes.len();
                pending.admitted()
            };
            for waker in waiters {
                waker.wake();
            }
            if let Some(wait) = rest {
                // Senders meanwhile wait on the queue's own bound. A stop
                // ends the rest.
                let mut terminal = self.terminal.subscribe();
                tokio::select! {
                    () = tokio::time::sleep(wait) => {}
                    _ = terminal.wait_for(|stopped| *stopped) => return,
                }
            }
            if replaced {
                // Nothing more is handed to the closed socket: the next
                // packet waits for the one put in its place.
                match placed
                    .changed()
                    .await
                    .ok()
                    .and_then(|()| placed.borrow_and_update().clone())
                {
                    Some(moved) => socket = moved,
                    None => return,
                }
            }
        }
    }
}

impl Carried {
    fn new(socket: Arc<dyn TunnelSocket>, requested: SocketAddr, utp: bool) -> Self {
        let sends = utp.then(|| {
            Arc::new(CarriedSends {
                pending: Mutex::new(CarriedPending::default()),
                ready: tokio::sync::Notify::new(),
                terminal: tokio::sync::watch::channel(false).0,
                rebinds: std::sync::atomic::AtomicBool::new(false),
            })
        });
        let bind_addr = socket.local_addr().unwrap_or(requested);
        let link_mtu = socket.link_mtu();
        let socket = Arc::new(tokio::sync::watch::Sender::new(Some(socket)));
        let worker = sends
            .as_ref()
            .map(|sends| tokio::spawn(Arc::clone(sends).run(socket.subscribe())));
        Self {
            stage: None,
            bind_addr: Arc::new(Mutex::new(bind_addr)),
            link_mtu,
            socket,
            sends,
            worker: Mutex::new(CarriedWorker {
                task: worker,
                completion: None,
            }),
            follower: Mutex::new(None),
            moves: false,
            keeper: Mutex::new(None),
            rebinds: false,
            _forwarded: None,
        }
    }

    // It outlives its tunnel. When the tunnel it is bound in stops, as one
    // the leg replaces does, it is bound again through `bind` on the port it
    // holds, inside the tunnel that is the leg's then. Until that bind
    // answers it is a link that is down: what is sent is lost and nothing
    // arrives. A bind that fails is tried again, further apart each time.
    fn rebinding(mut self, bind: Rebind) -> Self {
        let placed = Arc::clone(&self.socket);
        let bind_addr = Arc::clone(&self.bind_addr);
        let link_mtu = self.link_mtu;
        let rebind = async move {
            let mut seen = placed.subscribe();
            loop {
                let Some(current) = seen.borrow_and_update().clone() else {
                    return;
                };
                tokio::select! {
                    () = current.closed() => {}
                    // Moved to another port, or stopped.
                    _ = seen.changed() => continue,
                }
                let local = *bind_addr.lock().unwrap_or_else(PoisonError::into_inner);
                let parked: Arc<dyn TunnelSocket> = Arc::new(Parked { local, link_mtu });
                // One moved or stopped meanwhile is left as it is.
                let parks = placed.send_if_modified(|now| {
                    let held = now.as_ref().is_some_and(|held| same_socket(held, &current));
                    if held {
                        *now = Some(Arc::clone(&parked));
                    }
                    held
                });
                drop(current);
                if !parks {
                    continue;
                }
                seen.borrow_and_update();
                tracing::info!(
                    port = local.port(),
                    "the tunnel under a torrent datagram socket stopped; binding it again in the tunnel's replacement"
                );
                let mut failures = 0u32;
                loop {
                    let bound = tokio::select! {
                        bound = bind(local.port()) => bound,
                        // Moved to a forwarded port, or stopped.
                        _ = seen.changed() => break,
                    };
                    match bound {
                        Ok(socket) => {
                            let addr = socket.local_addr().unwrap_or(local);
                            let placed_again = placed.send_if_modified(|now| {
                                let held =
                                    now.as_ref().is_some_and(|held| same_socket(held, &parked));
                                if held {
                                    *bind_addr.lock().unwrap_or_else(PoisonError::into_inner) =
                                        addr;
                                    *now = Some(socket);
                                }
                                held
                            });
                            if placed_again {
                                tracing::info!(
                                    port = addr.port(),
                                    "the torrent datagram socket is bound in the tunnel again"
                                );
                            }
                            break;
                        }
                        Err(error) => {
                            failures = failures.saturating_add(1);
                            let wait = rebind_retry_wait(failures);
                            weaver_log_throttle::warn_throttled!(
                                every = std::time::Duration::from_secs(60),
                                port = local.port(),
                                failures,
                                retry_ms = wait.as_millis() as u64,
                                %error,
                                "the torrent datagram socket could not be bound in the tunnel again; trying again"
                            );
                            tokio::select! {
                                () = tokio::time::sleep(wait) => {}
                                _ = seen.changed() => break,
                            }
                        }
                    }
                }
            }
        };
        // A saved route change ends the read that drives WebRTC even
        // when a bind in a replacement tunnel is still outstanding.
        let stage = self.stage.clone();
        let socket = Arc::clone(&self.socket);
        let sends = self.sends.clone();
        let keeper = tokio::spawn(async move {
            let Some(stage) = stage else {
                return rebind.await;
            };
            tokio::select! {
                biased;
                () = stage.cancelled() => {
                    if let Some(sends) = sends {
                        sends.stop(None);
                    }
                    socket.send_replace(None);
                }
                () = rebind => {}
            }
        });
        self.keeper = Mutex::new(Some(Abort(keeper)));
        self.moves = true;
        self.rebinds = true;
        if let Some(sends) = &self.sends {
            sends.rebinds.store(true, Ordering::Relaxed);
        }
        self
    }

    // It keeps the leg's forwarded port, and stays on the port it is bound.
    fn holding(mut self, hold: ForwardedHold) -> Self {
        self._forwarded = Some(hold);
        self
    }

    // It keeps the leg's forwarded port and moves to each port `forwarded`
    // names, binding there at `ip` through `inbound`. A port that cannot be
    // bound leaves it where it is until the next; none leaves it where it is.
    fn following(
        mut self,
        inbound: Arc<dyn weaver_tunnel::pipe::Inbound>,
        ip: IpAddr,
        mut forwarded: tokio::sync::watch::Receiver<Option<u16>>,
        hold: ForwardedHold,
    ) -> Self {
        let placed = Arc::clone(&self.socket);
        let bind_addr = Arc::clone(&self.bind_addr);
        let mut bound = self.bind_addr().port();
        let follower = tokio::spawn(async move {
            loop {
                let wanted = *forwarded.borrow_and_update();
                if let Some(port) = wanted.filter(|port| *port != bound) {
                    match inbound.bind_datagrams(port).await {
                        Ok(socket) => {
                            let addr = socket.local_addr().unwrap_or(SocketAddr::new(ip, port));
                            // One stopped meanwhile stays stopped. The new
                            // address is set before the socket is handed out.
                            let moved = placed.send_if_modified(|now| {
                                let live = now.is_some();
                                if live {
                                    *bind_addr.lock().unwrap_or_else(PoisonError::into_inner) =
                                        addr;
                                    *now = Some(socket);
                                }
                                live
                            });
                            if !moved {
                                return;
                            }
                            bound = port;
                        }
                        Err(error) => tracing::warn!(
                            port,
                            %error,
                            "the uTP socket could not move to the forwarded port; it stays on its own"
                        ),
                    }
                }
                if forwarded.changed().await.is_err() {
                    return;
                }
            }
        });
        self.follower = Mutex::new(Some(Abort(follower)));
        self.moves = true;
        self._forwarded = Some(hold);
        self
    }

    fn socket(&self) -> io::Result<Arc<dyn TunnelSocket>> {
        self.socket.borrow().clone().ok_or_else(stopped_socket)
    }

    fn stop(&self) {
        if let Some(sends) = &self.sends {
            sends.stop(None);
        }
        self.follower
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        self.keeper
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        self.socket.send_replace(None);
        if let Some(worker) = self
            .worker
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .task
            .as_ref()
        {
            worker.abort();
        }
    }
}

impl Drop for Carried {
    fn drop(&mut self) {
        self.stop();
    }
}

fn stopped_socket() -> io::Error {
    CarriedFault::Stopped.into()
}

// Until the socket's sends stop; never, for one with no send queue.
async fn sends_stopped(terminal: &mut Option<tokio::sync::watch::Receiver<bool>>) {
    match terminal {
        Some(terminal) => {
            let _ = terminal.changed().await;
        }
        None => std::future::pending().await,
    }
}

// Until the carried socket moves or stops; never, for one that stays.
async fn moved_socket(
    moved: &mut Option<tokio::sync::watch::Receiver<Option<Arc<dyn TunnelSocket>>>>,
) {
    let Some(moved) = moved else {
        return std::future::pending().await;
    };
    if moved.changed().await.is_err() {
        std::future::pending::<()>().await;
    }
}

impl DatagramSocket for Carried {
    fn bind_addr(&self) -> SocketAddr {
        *self
            .bind_addr
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    // A receive waiting when the socket moves carries on on the new one.
    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        shared(async move {
            let mut moved = self.moves.then(|| self.socket.subscribe());
            let mut socket = match moved.as_mut() {
                Some(moved) => moved
                    .borrow_and_update()
                    .clone()
                    .ok_or_else(stopped_socket)?,
                None => self.socket()?,
            };
            let mut terminal = self.sends.as_ref().map(|sends| sends.terminal.subscribe());
            let stopped = terminal
                .as_mut()
                .is_some_and(|terminal| *terminal.borrow_and_update());
            if !stopped {
                loop {
                    tokio::select! {
                        result = socket.recv_from(buf) => {
                            // A socket whose tunnel stopped is bound again
                            // in the replacement: the receive waits for it.
                            if !(result.is_err() && self.rebinds && socket.is_closed()) {
                                return result;
                            }
                            tokio::select! {
                                () = sends_stopped(&mut terminal) => break,
                                () = moved_socket(&mut moved) => {}
                            }
                            match self.socket.borrow().clone() {
                                Some(now) => socket = now,
                                None => break,
                            }
                        }
                        () = sends_stopped(&mut terminal) => break,
                        () = moved_socket(&mut moved) => match self.socket.borrow().clone() {
                            Some(now) => socket = now,
                            None => break,
                        },
                    }
                }
            }
            Err(match &self.sends {
                Some(sends) => CarriedSends::error(
                    &sends.pending.lock().unwrap_or_else(PoisonError::into_inner),
                ),
                None => stopped_socket(),
            })
        })
    }

    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> BoxFuture<'a, io::Result<usize>> {
        shared(async move {
            if let Some(mut sender) = self.send_handle() {
                return std::future::poll_fn(|cx| sender.poll_send_to(cx, buf, target)).await;
            }
            let revoked = || self.stage.as_ref().is_some_and(|stage| stage.is_revoked());
            if revoked() {
                return Err(stopped_socket());
            }
            let socket = self.socket()?;
            match socket.send_to(buf, target).await {
                // The tunnel stopped under the packet, which is lost with
                // it. The socket carries on inside its replacement.
                Err(_) if self.rebinds && socket.is_closed() && !revoked() => {}
                sent => sent?,
            }
            Ok(buf.len())
        })
    }

    // The tunnel's MTU: a larger packet is lost inside it.
    fn link_mtu(&self) -> Option<u16> {
        self.link_mtu
    }

    fn sender(&self) -> Option<Box<dyn DatagramSend>> {
        self.send_handle()
            .map(|sender| Box::new(sender) as Box<dyn DatagramSend>)
    }

    // Backpressure requires a caller-owned registration, so raw polling
    // cannot safely wait for queue capacity.
    fn poll_send_to(
        &self,
        _cx: &mut Context<'_>,
        _buf: &[u8],
        _target: SocketAddr,
    ) -> std::task::Poll<io::Result<usize>> {
        Poll::Ready(Err(LegLacks::PolledSends.into()))
    }

    fn poll_send_to_vectored(
        &self,
        cx: &mut Context<'_>,
        _bufs: &[IoSlice<'_>],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        self.poll_send_to(cx, &[], target)
    }

    fn shutdown(&self) -> BoxFuture<'_, io::Result<()>> {
        self.shutdown_worker()
    }
}

impl Carried {
    fn send_handle(&self) -> Option<CarriedSender> {
        self.sends.as_ref().map(|sends| CarriedSender {
            sends: Arc::clone(sends),
            stage: self.stage.clone(),
            link_mtu: self.link_mtu,
            registration: Arc::new(()),
        })
    }

    fn shutdown_worker(&self) -> BoxFuture<'_, io::Result<()>> {
        self.stop();
        let mut completion = {
            let mut worker = self.worker.lock().unwrap_or_else(PoisonError::into_inner);
            if worker.completion.is_none() {
                let (completed, completion) = tokio::sync::watch::channel(None);
                if let Some(task) = worker.task.take() {
                    // The coordinator owns the join independently of callers.
                    // Canceling a caller drops only its watch subscription.
                    tokio::spawn(async move {
                        let result = match task.await {
                            Ok(()) => Ok(()),
                            Err(error) if error.is_cancelled() => Ok(()),
                            Err(error) => Err(error.into()),
                        };
                        completed.send_replace(Some(result));
                    });
                } else {
                    completed.send_replace(Some(Ok(())));
                }
                worker.completion = Some(completion);
            }
            worker
                .completion
                .as_ref()
                .expect("shutdown completion initialized")
                .clone()
        };
        shared(async move {
            loop {
                let result = completion.borrow_and_update().clone();
                if let Some(result) = result {
                    return result.map_err(io::Error::other);
                }
                completion
                    .changed()
                    .await
                    .map_err(|_| io::Error::other(CoordinatorStopped))?;
            }
        })
    }
}

struct CarriedSender {
    sends: Arc<CarriedSends>,
    stage: Option<Arc<Revocable>>,
    link_mtu: Option<u16>,
    registration: Arc<()>,
}

impl CarriedSender {
    fn key(&self) -> usize {
        Arc::as_ptr(&self.registration) as usize
    }

    // Takes a packet of `len` bytes, copied by `copy`, for the worker to
    // send, when the queue has room. `departure` gives a data packet's
    // departure, kept only when the packet is taken.
    fn poll_enqueue(
        &mut self,
        cx: &mut Context<'_>,
        len: usize,
        target: SocketAddr,
        copy: impl FnOnce() -> Vec<u8>,
        departure: impl FnOnce() -> Option<Departure>,
    ) -> Poll<io::Result<usize>> {
        let mut pending = self
            .sends
            .pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let queued = pending
            .waiters
            .iter()
            .position(|waiter| waiter.key == self.key());
        let previous = queued.and_then(|at| pending.waiters.remove(at));
        let headers = if target.is_ipv4() { 28 } else { 48 };
        let limit = self.link_mtu.map_or(65535 - headers, |mtu| {
            usize::from(mtu).saturating_sub(headers)
        });
        // A previously issued sender can be polled before the rebind
        // task sees the revoked stage and closes the queue.
        let result =
            if pending.stopped || self.stage.as_ref().is_some_and(|stage| stage.is_revoked()) {
                Poll::Ready(Err(CarriedSends::error(&pending)))
            } else if len > limit {
                Poll::Ready(Err(weaver_torrent::network::message_size_error()))
            } else if !pending.fits(pending.count, pending.bytes + len) {
                // A waiter polled again keeps its place in line.
                let at = queued.unwrap_or(pending.waiters.len());
                pending.waiters.insert(
                    at,
                    CarriedWaiter {
                        key: self.key(),
                        len,
                        waker: cx.waker().clone(),
                    },
                );
                Poll::Pending
            } else {
                pending.packets.push_back(CarriedPacket {
                    bytes: copy(),
                    target,
                    departure: departure(),
                });
                pending.count += 1;
                pending.bytes += len;
                Poll::Ready(Ok(len))
            };
        drop(pending);
        drop(previous);
        if result.is_ready() {
            self.sends.ready.notify_one();
        }
        result
    }
}

impl Drop for CarriedSender {
    fn drop(&mut self) {
        let waiter = {
            let mut pending = self
                .sends
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let queued = pending
                .waiters
                .iter()
                .position(|waiter| waiter.key == self.key());
            queued.and_then(|at| pending.waiters.remove(at))
        };
        drop(waiter);
    }
}

// Every packet of a uTP data stream joined into one buffer for the queue.
fn joined(bufs: &[IoSlice<'_>], len: usize) -> Vec<u8> {
    let mut joined = Vec::with_capacity(len);
    for buf in bufs {
        joined.extend_from_slice(buf);
    }
    joined
}

fn joined_len(bufs: &[IoSlice<'_>]) -> usize {
    bufs.iter()
        .fold(0usize, |len, buf| len.saturating_add(buf.len()))
}

impl DatagramSend for CarriedSender {
    // Success means local acceptance. The worker alone sends the bounded
    // FIFO, so async handshakes and polled data retain their packet order.
    fn poll_send_to_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
        target: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        let len = joined_len(bufs);
        self.poll_enqueue(cx, len, target, || joined(bufs, len), || None)
    }

    // A data packet is taken for the worker, which records when it handed
    // the packet to the tunnel: the stream times it from then, not from
    // when it was queued. The tunnel cannot control fragmenting, so a size
    // probe goes as any other packet.
    fn poll_send_data(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
        target: SocketAddr,
        _fragmenting: Option<Fragmenting>,
        departure: &DepartureSlot<'_>,
    ) -> Poll<io::Result<usize>> {
        let len = joined_len(bufs);
        self.poll_enqueue(
            cx,
            len,
            target,
            || joined(bufs, len),
            || Some(departure.keep()),
        )
    }
}

// Why a session's name did not resolve, kept whole. Nothing it came from is
// its source: what reads a failed announce's chain sees this alone.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct NotResolved(DialError);

// The task that ends a tunnel's datagram worker went away before it did.
#[derive(Debug, thiserror::Error)]
#[error("the tunnel datagram shutdown coordinator stopped")]
struct CoordinatorStopped;

/// The names a session resolves on its leg: who resolves each is the leg's
/// naming, as for every other dial on the leg. A name the leg hands to its
/// proxy resolves at the exit, and no lookup is made here. The naming that
/// answers holds its answer for as long as the answer's TTL allows, so a
/// name asked again, as each announce asks its tracker's, is looked up once
/// while that holds; the answers go with the leg's naming when it changes.
pub struct LegNames(pub Arc<dyn Dialer>);

impl Resolver for LegNames {
    fn resolve<'a>(&'a self, host: &'a str, port: u16) -> BoxFuture<'a, io::Result<Resolved>> {
        shared(async move {
            let resolved = self.0.resolve(host).await;
            Ok(
                match resolved.map_err(|error| io::Error::other(NotResolved(error)))? {
                    Resolution::Addresses(addresses) => Resolved::Addresses(
                        addresses
                            .into_iter()
                            .map(|ip| SocketAddr::new(ip, port))
                            .collect(),
                    ),
                    Resolution::Unresolved => Resolved::AtExit,
                },
            )
        })
    }
}

// A task that ends when its handle is dropped.
struct Abort<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for Abort<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) struct Listener {
    listener: tokio::net::TcpListener,
    // What it got of the send buffer it asked for, which each connection it
    // accepts has.
    sized: Option<SendBuffer>,
    sends: Arc<PeerSends>,
}

impl StreamListener for Listener {
    fn local_addr(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .unwrap_or_else(|_| SocketAddr::from(([0, 0, 0, 0], 0)))
    }

    fn accept<'a>(
        &'a self,
    ) -> BoxFuture<'a, io::Result<(SocketAddr, BoxAsyncReadVectored, BoxAsyncWrite)>> {
        Box::pin(async move {
            let (stream, peer) = self.listener.accept().await?;
            self.sends.opened(self.sized);
            let (read, write) = stream.into_split();
            Ok((
                peer,
                Box::new(read) as BoxAsyncReadVectored,
                self.sends.watch(write),
            ))
        })
    }
}

// A listener inside the leg's tunnel. The leg counts the bytes each
// connection it accepts reads, as it counts those of the ones it dials. The
// forwarded one publishes its gateway's port for the leg's uTP socket.
struct Arriving {
    listener: Box<dyn Listening>,
    tunnels: Arc<PeerTunnels>,
    sends: Arc<PeerSends>,
    _publishing: Option<Abort<()>>,
}

impl StreamListener for Arriving {
    fn local_addr(&self) -> SocketAddr {
        self.listener.local_addr()
    }

    // Each word of the leg's gateway on the port it forwards, as a NAT-PMP
    // mapper's TCP report and then its UDP one, until the listener goes. The
    // gateway forwards the port over both, and the uTP socket follows it.
    fn port_mappings(&self) -> Option<PortMapReceiver> {
        let mut mapping = self.listener.mapping()?;
        let (reports, received) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while mapping.changed().await.is_ok() {
                let now = mapping.borrow_and_update().clone();
                let error = now.error.clone().map(Unmapped::Tunnel);
                let report = |protocol, error| PortMapped {
                    transport: PortmapTransport::NatPmp,
                    protocol,
                    local_port: now.external_port.unwrap_or(0),
                    external_port: now.external_port,
                    external_ip: now.external_ip,
                    error,
                };
                for report in [
                    report(PortmapProtocol::Tcp, error.clone()),
                    report(PortmapProtocol::Udp, error),
                ] {
                    if reports.send(report).is_err() {
                        return;
                    }
                }
            }
        });
        Some(received)
    }

    fn accept<'a>(
        &'a self,
    ) -> BoxFuture<'a, io::Result<(SocketAddr, BoxAsyncReadVectored, BoxAsyncWrite)>> {
        shared(async move {
            let accepted = self.listener.accept().await.map_err(io::Error::other)?;
            let peer = accepted
                .peer
                .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)));
            let rides = self.tunnels.hold(peer, &accepted.path);
            let (read, write) = halves(accepted.stream, accepted.read_mark, &self.sends);
            let read = Counted {
                read,
                outcome: accepted.outcome,
                _rides: Some(rides),
            };
            Ok((peer, Box::new(read) as BoxAsyncReadVectored, write))
        })
    }
}

/// The datagram socket of a leg that carries no UDP: nothing arrives and
/// every send is refused, so UDP trackers fail on their own.
pub struct NoDatagrams(SocketAddr);

impl NoDatagrams {
    pub fn new(addr: SocketAddr) -> Self {
        Self(addr)
    }
}

fn no_udp() -> io::Error {
    LegLacks::Udp.into()
}

impl DatagramSocket for NoDatagrams {
    fn bind_addr(&self) -> SocketAddr {
        self.0
    }

    fn recv_from<'a>(
        &'a self,
        _buf: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        Box::pin(std::future::pending())
    }

    fn send_to<'a>(
        &'a self,
        _buf: &'a [u8],
        _target: SocketAddr,
    ) -> BoxFuture<'a, io::Result<usize>> {
        Box::pin(async { Err(no_udp()) })
    }

    fn poll_send_to(
        &self,
        _cx: &mut std::task::Context<'_>,
        _buf: &[u8],
        _target: SocketAddr,
    ) -> std::task::Poll<io::Result<usize>> {
        std::task::Poll::Ready(Err(no_udp()))
    }
}

/// The HTTP clients of a session on a leg: the one for no target downloads
/// metainfo, and a tracker or web seed is asked through one held to the
/// addresses its host was checked at. A ladder leg's clients ride `bridge`,
/// the leg's own; a direct leg's route is `dialer`'s, which says where a
/// request leaves and binds the port mapper's socket. They name no client:
/// each request names the client of the torrent it is for. A ladder leg's
/// web seed transfers ride the bridge `seeds` starts, when it has one.
pub fn tracker_client(
    kind: &LegKind,
    dialer: Arc<dyn Dialer>,
    bridge: Option<PathBridge>,
    seeds: Option<SeedBridge>,
) -> Result<Arc<dyn HttpClients>, LegFault> {
    // A leg that reaches I2P has no bridge and builds no client: its
    // requests ride its I2P.
    let on_i2p = Arc::clone(&dialer).i2p().is_some();
    let bridge = match (kind, bridge) {
        (LegKind::Ladder, None) if !on_i2p => {
            return Err(LegFault::NoBridge);
        }
        (LegKind::Ladder, bridge) => bridge,
        (LegKind::System | LegKind::Interface(_) | LegKind::SourceAddress(_), _) => None,
    };
    let seeds = seeds.filter(|_| bridge.is_some());
    let base = {
        let kind = kind.clone();
        move || match &kind {
            LegKind::Interface(name) => bound_to(plain_builder(&kind), name),
            kind => Ok(plain_builder(kind)),
        }
    };
    let clients = LegClients::new(base, bridge, kind.clone(), dialer).with_seeds(seeds);
    // A leg whose clients cannot be built does not open.
    if !on_i2p {
        let _ = clients
            .client(None, &ClientShape::FETCH)
            .map_err(|error| LegFault::Client(error.into()))?;
    }
    Ok(Arc::new(clients))
}

/// Starts, the first time, the bridge a ladder leg's web seed transfers
/// ride, apart from its trackers' bridge: what they hold of the tunnel is
/// the torrent side's, not the reserve its announces are kept.
pub type SeedBridge = Arc<dyn Fn() -> Result<PathBridge, LegFault> + Send + Sync>;

// A builder leaving from the leg's source address when it pins one, and
// held to no device.
fn plain_builder(kind: &LegKind) -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder();
    #[cfg(target_os = "android")]
    let builder = crate::proxies::android_tls::configure(builder);
    match kind {
        LegKind::SourceAddress(address) => builder.local_address(*address),
        LegKind::System | LegKind::Interface(_) | LegKind::Ladder => builder,
    }
}

// The host's loopback interface, for a leg bound to it: none where a socket
// binds to a source address only, as on Windows.
#[cfg(test)]
pub(crate) const LOOPBACK_DEVICE: Option<&str> = if cfg!(target_os = "linux") {
    Some("lo")
} else if cfg!(target_os = "macos") {
    Some("lo0")
} else {
    None
};

// A leg bound to the host's loopback interface, where the host has such legs.
#[cfg(test)]
pub(crate) fn loopback_device_leg() -> Option<LegKind> {
    LOOPBACK_DEVICE.map(|device| LegKind::Interface(device.into()))
}

// A leg on the host's own sockets.
#[cfg(any(test, feature = "test-support"))]
#[expect(
    clippy::disallowed_methods,
    reason = "a test's own leg: the host's egress, for the session fakes' loopback fixtures"
)]
pub fn system_dialer() -> Arc<dyn Dialer> {
    Arc::new(weaver_tunnel::pipe::Revocable::new(Arc::new(
        weaver_tunnel::pipe::Egress::new(
            4,
            weaver_tunnel::egress::SocketEgress::System,
            std::time::Duration::from_secs(30),
        ),
    )))
}

/// A session's HTTP clients: each from `base`, through `bridge` on a leg
/// that has one, leaving as the leg's `kind` does. One client is built for
/// each target and shape, and handed back each time it is asked for again,
/// so an announce or a web seed request to a host the session asked before
/// builds no client (its TLS roots, its connector) again. The clients live
/// with the leg: a session on a new route opens a new leg, and builds its
/// own.
pub(crate) struct LegClients<F> {
    base: F,
    bridge: Option<PathBridge>,
    seeds: Option<SeedBridge>,
    kind: LegKind,
    dialer: Arc<dyn Dialer>,
    kept: Mutex<Kept>,
    built: AtomicUsize,
}

// A client's target, its host, port and checked addresses, and its shape.
type ClientKey = (String, u16, Vec<IpAddr>, ClientShape);

// The most clients a leg keeps of each kind; past it the one asked for
// longest ago is dropped, and built again when next asked for.
const CLIENTS_KEPT: usize = 1024;

// A leg's clients: those one torrent's web seeds use apart from the rest,
// so however many torrents a queue holds, their clients never push out the
// leg's tracker, metainfo and gateway clients.
#[derive(Default)]
struct Kept {
    shared: Recent,
    per_torrent: Recent,
}

impl Kept {
    fn of(&mut self, shape: &ClientShape) -> &mut Recent {
        if shape.torrent.is_some() {
            &mut self.per_torrent
        } else {
            &mut self.shared
        }
    }
}

// Clients by key, each stamped with when it was last asked for.
#[derive(Default)]
struct Recent {
    clients: HashMap<ClientKey, (reqwest::Client, u64)>,
    asked: u64,
}

impl Recent {
    fn get(&mut self, key: &ClientKey) -> Option<reqwest::Client> {
        self.asked += 1;
        let (client, asked) = self.clients.get_mut(key)?;
        *asked = self.asked;
        Some(client.clone())
    }

    fn insert(&mut self, key: ClientKey, client: reqwest::Client) {
        if self.clients.len() >= CLIENTS_KEPT {
            let oldest = self
                .clients
                .iter()
                .min_by_key(|(_, (_, asked))| *asked)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                self.clients.remove(&oldest);
            }
        }
        self.clients.insert(key, (client, self.asked));
    }
}

impl<F> LegClients<F>
where
    F: Fn() -> Result<reqwest::ClientBuilder, LegFault> + Send + Sync + 'static,
{
    pub(crate) fn new(
        base: F,
        bridge: Option<PathBridge>,
        kind: LegKind,
        dialer: Arc<dyn Dialer>,
    ) -> Self {
        Self {
            base,
            bridge,
            seeds: None,
            kind,
            dialer,
            kept: Mutex::default(),
            built: AtomicUsize::new(0),
        }
    }

    /// The leg's web seed clients ride the bridge `seeds` starts.
    pub(crate) fn with_seeds(mut self, seeds: Option<SeedBridge>) -> Self {
        self.seeds = seeds;
        self
    }

    /// How many clients the leg has built.
    #[cfg(test)]
    pub(crate) fn built(&self) -> usize {
        self.built.load(Ordering::Relaxed)
    }

    // A client for a target dials the host at an address it was checked
    // at, and follows no redirect. Through the leg's bridge, the checked
    // addresses are pinned on the leg's path and the bridge is handed the
    // name, so whichever rung dials keeps to them; with none checked, the
    // name goes on to the leg's exit, which resolves it. The gateway a port mapper asks
    // is on the local network: its client, the leg's otherwise, never goes
    // through a proxy. A client with no target looks no name up itself.
    fn builder(
        &self,
        target: Option<HttpTarget<'_>>,
        shape: &ClientShape,
    ) -> anyhow::Result<reqwest::ClientBuilder> {
        // A name on I2P goes to the leg's I2P alone. A leg with none refuses
        // it for every use, as a tracker on I2P is refused, before a
        // builder, resolver or dialer is reached.
        if target.is_some_and(|target| weaver_torrent::network::is_i2p_name(target.host))
            && Arc::clone(&self.dialer).i2p().is_none()
        {
            return Err(weaver_torrent::network::NoI2p.into());
        }
        if shape.used_for == ClientUse::Gateway {
            // The port mapper asks the gateway whatever the leg's own
            // settings make of its builder. A leg held to a device has no
            // client off it: its mapper does not run rather than ask by the
            // host's default route.
            let builder = match (self.base)() {
                Ok(builder) => builder,
                Err(error) if matches!(self.kind, LegKind::Interface(_)) => {
                    return Err(GatewayUnheld(error).into());
                }
                Err(error) => {
                    tracing::debug!(%error, "the leg's builder failed; the gateway's client is built plain");
                    plain_builder(&self.kind)
                }
            };
            // A gateway is asked at the address it was found at and no other:
            // what it answers names no host, so a redirect is its answer and
            // is not followed.
            return shape.apply(
                builder
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .dns_resolver(Arc::new(NoLookups { _keep: None })),
            );
        }
        let (host, port, addrs) = target.map_or(("", 0, &[][..]), |target| {
            (target.host, target.port, target.addrs)
        });
        let builder = (self.base)()?;
        // A web seed's client rides the leg's seed bridge, any other the
        // bridge its trackers and metainfo ride.
        let seed;
        let bridge = match &self.seeds {
            Some(seeds) if shape.torrent.is_some() => {
                seed = seeds()?;
                Some(&seed)
            }
            _ => self.bridge.as_ref(),
        };
        let builder = match bridge {
            Some(bridge) => {
                if !addrs.is_empty() && host.parse::<IpAddr>().is_err() {
                    bridge.path.pin(host, addrs.to_vec());
                }
                crate::proxies::through_bridge(builder, &bridge.bridge)?
            }
            None => crate::proxies::pinned(builder, host, port, addrs),
        };
        // A client on a bridge that is let go once unheld holds it up for as
        // long as the client lives. Through the bridge the client hands it
        // every name, so its own resolver is never asked. A target with no
        // checked address and no bridge is not looked up by the host either:
        // its name is the exit's to resolve, or no one's.
        let keep = self.bridge.as_ref().and_then(|bridge| bridge.keep.clone());
        let unchecked = addrs.is_empty() && bridge.is_none();
        shape.apply(match (target, keep) {
            (None, keep) => builder.dns_resolver(Arc::new(NoLookups { _keep: keep })),
            (Some(_), None) if unchecked => builder
                .redirect(reqwest::redirect::Policy::none())
                .dns_resolver(Arc::new(NoLookups { _keep: None })),
            (Some(_), None) => builder.redirect(reqwest::redirect::Policy::none()),
            (Some(_), keep) => builder
                .redirect(reqwest::redirect::Policy::none())
                .dns_resolver(Arc::new(NoLookups { _keep: keep })),
        })
    }
}

// The resolver of a leg's client with no target: it answers no name, so a
// name such a client meets is refused, never asked of the host's own DNS.
// Through the leg's bridge the name is handed to the leg, and this is never
// asked. It holds up the bridge its client rides, when that bridge is let go
// once unheld.
struct NoLookups {
    _keep: Option<Arc<dyn std::any::Any + Send + Sync>>,
}

impl reqwest::dns::Resolve for NoLookups {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let said = format!(
            "{}: a client with no target looks no name up",
            name.as_str()
        );
        Box::pin(async move { Err(said.into()) })
    }
}

impl<F> HttpClients for LegClients<F>
where
    F: Fn() -> Result<reqwest::ClientBuilder, LegFault> + Send + Sync + 'static,
{
    // The leg's I2P exit, when it has one: its `.i2p` requests open their
    // streams on it.
    fn i2p(&self) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        Arc::clone(&self.dialer).i2p()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "a torrent session's client, built once for its leg, target and shape"
    )]
    fn client(
        &self,
        target: Option<HttpTarget<'_>>,
        shape: &ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        // A leg that reaches I2P carries its `.i2p` requests on streams its
        // I2P opens, never on a client: a client asked of it is for a host
        // off I2P, which the leg cannot reach, and it is refused before one
        // is built, kept or handed out.
        if Arc::clone(&self.dialer).i2p().is_some() {
            return Err(weaver_torrent::network::OffI2p.into());
        }
        let key = target.map_or_else(
            || (String::new(), 0, Vec::new(), shape.clone()),
            |target| {
                (
                    target.host.to_owned(),
                    target.port,
                    target.addrs.to_vec(),
                    shape.clone(),
                )
            },
        );
        // Built under the lock, so callers racing for one key build it once.
        let mut kept = self.kept.lock().unwrap_or_else(PoisonError::into_inner);
        let kept = kept.of(shape);
        if let Some(client) = kept.get(&key) {
            return Ok(client);
        }
        let client = self.builder(target, shape)?.build()?;
        self.built.fetch_add(1, Ordering::Relaxed);
        kept.insert(key, client.clone());
        Ok(client)
    }

    // A request leaves as the leg's sockets do: through the bridge from
    // wherever the proxy exits, else from where the leg's route sends it.
    fn egress(&self, to: SocketAddr) -> Egress {
        if self.bridge.is_some() || self.kind == LegKind::Ladder {
            return Egress::Proxied;
        }
        match self.dialer.source_toward(to) {
            Some(Ok(from)) => Egress::From(from),
            Some(Err(error)) => {
                tracing::debug!(%to, %error, "the leg has no route toward the address");
                Egress::NoRoute
            }
            None => Egress::Proxied,
        }
    }

    // The IPv6 addresses a request may leave from, as `egress` says where
    // one leaves: none through the bridge, where the proxy exits.
    fn ipv6_sources(&self) -> Option<io::Result<weaver_torrent::Ipv6Sources>> {
        if self.bridge.is_some() || self.kind == LegKind::Ladder {
            return None;
        }
        self.dialer.ipv6_sources()
    }

    // The port mapper's socket, bound by the leg's route as its own
    // sockets are.
    fn gateway_socket<'a>(
        &'a self,
        local: SocketAddr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        gateway_socket(&self.dialer, local)
    }

    // The UPnP search's socket, bound by the leg's route as the mapper's
    // is: at `from`, on the leg's device or its source address, sending its
    // multicast out of the interface holding `from`.
    fn ssdp_socket<'a>(
        &'a self,
        from: std::net::Ipv4Addr,
    ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
        gateway_socket(&self.dialer, SocketAddr::from((from, 0)))
    }
}

// A socket at `local` that `dialer`'s route binds as it binds its own, for
// a port mapper to ask the gateway from.
fn gateway_socket<'a>(
    dialer: &Arc<dyn Dialer>,
    local: SocketAddr,
) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
    let bound = dialer.bind_local_udp(local);
    Box::pin(async move {
        let socket = bound.unwrap_or_else(|| Err(LegLacks::OwnSocket.into()))?;
        weaver_torrent::network::leg_datagrams(socket)
    })
}

#[cfg(any(
    target_os = "android",
    target_os = "fuchsia",
    target_os = "illumos",
    target_os = "ios",
    target_os = "linux",
    target_os = "macos",
    target_os = "solaris",
    target_os = "tvos",
    target_os = "visionos",
    target_os = "watchos",
))]
fn bound_to(
    builder: reqwest::ClientBuilder,
    name: &str,
) -> Result<reqwest::ClientBuilder, LegFault> {
    Ok(builder.interface(name))
}

#[cfg(not(any(
    target_os = "android",
    target_os = "fuchsia",
    target_os = "illumos",
    target_os = "ios",
    target_os = "linux",
    target_os = "macos",
    target_os = "solaris",
    target_os = "tvos",
    target_os = "visionos",
    target_os = "watchos",
)))]
fn bound_to(_: reqwest::ClientBuilder, _: &str) -> Result<reqwest::ClientBuilder, LegFault> {
    Err(LegFault::NoDeviceBinding)
}

#[cfg(test)]
#[path = "net/carried_tests.rs"]
mod carried_tests;

#[cfg(test)]
#[path = "net/no_i2p_tests.rs"]
mod no_i2p_tests;

#[cfg(all(test, unix))]
#[path = "net/read_mark_tests.rs"]
mod read_mark_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proxies::Rung;
    use weaver_tunnel::pipe::TransportHop;
    use weaver_tunnel::transport::{TransportKind, TransportProxy};

    fn ladder() -> LegPath {
        LegPath::Ladder {
            rungs: vec![Rung::Proxy { id: 1 }],
            direct_fallback: false,
        }
    }

    // With two tunnels on one egress, a give-back asked by one takes only
    // peers whose every live connection rides that tunnel: never one on the
    // other tunnel, one with a connection on both, or one on the kernel's
    // sockets, and a peer counts as the tunnel's once its other connection
    // is gone.
    #[test]
    fn a_give_back_takes_only_the_peers_of_the_asking_tunnel() {
        let path = |proxies: Vec<u32>| weaver_tunnel::pipe::DialPath {
            egress: 2,
            proxies,
            ..Default::default()
        };
        let ask = crate::jobs::TunnelGiveBack {
            egress: 2,
            hops: vec![11],
            torrent_routes: Vec::new(),
            owed: crate::jobs::Owed::new(|| 1, || {}),
        };
        let tunnels = Arc::new(PeerTunnels::default());
        let peer = |port| SocketAddr::from(([10, 0, 0, 1], port));
        let on = |addr| tunnels.only_on(addr, |egress, proxies| ask.rides(egress, proxies));

        let _asking = tunnels.hold(peer(1), &path(vec![11]));
        let _other = tunnels.hold(peer(2), &path(vec![13]));
        let _chained = tunnels.hold(peer(3), &path(vec![11, 12]));
        let _kernel = tunnels.hold(peer(4), &path(Vec::new()));
        let _both_asking = tunnels.hold(peer(5), &path(vec![11]));
        let both_other = tunnels.hold(peer(5), &path(vec![13]));

        assert!(on(peer(1)));
        assert!(!on(peer(2)), "a peer on the other tunnel");
        assert!(!on(peer(3)), "a peer on a tunnel stacked above it");
        assert!(!on(peer(4)), "a peer on the kernel's sockets");
        assert!(!on(peer(5)), "a peer with a connection on both tunnels");
        assert!(!on(peer(6)), "a peer with no live connection");

        drop(both_other);
        assert!(on(peer(5)), "its other connection is gone");
    }

    #[test]
    fn a_direct_leg_follows_its_egress_binding() {
        assert_eq!(
            LegKind::of(&EgressBinding::System, &LegPath::Direct),
            LegKind::System
        );
        assert_eq!(
            LegKind::of(
                &EgressBinding::Interface { name: "en1".into() },
                &LegPath::Direct
            ),
            LegKind::Interface("en1".into())
        );
        let address: IpAddr = "192.0.2.4".parse().unwrap();
        assert_eq!(
            LegKind::of(&EgressBinding::SourceAddress { address }, &LegPath::Direct),
            LegKind::SourceAddress(address)
        );
    }

    #[test]
    fn a_ladder_leg_is_a_ladder_on_any_egress() {
        for binding in [
            EgressBinding::System,
            EgressBinding::Interface { name: "en1".into() },
            EgressBinding::SourceAddress {
                address: "192.0.2.4".parse().unwrap(),
            },
        ] {
            assert_eq!(LegKind::of(&binding, &ladder()), LegKind::Ladder);
        }
    }

    #[test]
    fn dht_runs_wherever_the_leg_carries_udp() {
        for (kind, own_sockets, datagrams) in [
            (LegKind::System, true, true),
            (LegKind::Interface("en1".into()), true, true),
            (
                LegKind::SourceAddress("192.0.2.4".parse().unwrap()),
                false,
                true,
            ),
            (LegKind::Ladder, false, false),
        ] {
            let shape = kind.shape(None);
            assert_eq!(shape.own_sockets, own_sockets, "{kind:?}");
            assert_eq!(shape.datagrams, datagrams, "{kind:?}");
            assert_eq!(shape.dht, shape.datagrams, "{kind:?}");
        }
    }

    #[test]
    fn upnp_runs_on_every_leg_of_the_hosts_own_networks() {
        assert!(LegKind::System.shape(None).upnp);
        assert!(LegKind::Interface("en1".into()).shape(None).upnp);
        assert!(
            LegKind::SourceAddress("192.0.2.4".parse().unwrap())
                .shape(None)
                .upnp
        );
        assert!(!LegKind::Ladder.shape(Some(&carrying())).upnp);
        assert!(!LegKind::Ladder.shape(None).upnp);
    }

    // A leg on the host's sockets, its device or its source address, and
    // the leg's dialer.
    fn own_network_legs() -> Vec<(LegKind, Arc<dyn Dialer>)> {
        let held = |egress| -> Arc<dyn Dialer> {
            Arc::new(weaver_tunnel::pipe::Revocable::new(Arc::new(
                weaver_tunnel::pipe::Egress::new(4, egress, std::time::Duration::from_secs(30)),
            )))
        };
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let mut legs = vec![
            (LegKind::System, system_dialer()),
            (
                LegKind::SourceAddress(loopback),
                held(weaver_tunnel::egress::SocketEgress::SourceAddress(loopback)),
            ),
        ];
        if let Some(device) = LOOPBACK_DEVICE {
            legs.push((
                LegKind::Interface(device.into()),
                held(weaver_tunnel::egress::SocketEgress::Interface(
                    device.into(),
                )),
            ));
        }
        legs
    }

    // A session's port mapper asks the gateway through its leg's clients:
    // from the leg's own address, on its device or from its source address,
    // and the port and address the gateway gives come back to the session
    // as on the host's own leg.
    #[tokio::test]
    async fn each_own_network_leg_asks_the_gateway_from_its_own_sockets() {
        use weaver_torrent::natpmp::{GatewayRoute, NatPmpMapper};
        use weaver_torrent::upnp::PortMapRequest;
        use weaver_tunnel::test_support::natpmp::NatPmpGateway;

        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        for (kind, dialer) in own_network_legs() {
            let clients = tracker_client(&kind, dialer, None, None).unwrap();
            let gateway = NatPmpGateway::granting(|_| 40_001).await;
            let route = GatewayRoute {
                local_ip: loopback,
                gateway: gateway.address(),
                interface_addresses: vec![loopback],
            };
            let requests = vec![PortMapRequest {
                protocol: PortmapProtocol::Tcp,
                local_port: 6881,
                external_port: 6881,
            }];
            let (events_tx, mut events) = tokio::sync::mpsc::unbounded_channel();
            // A token never cancelled: the mapper ends with its task.
            let task = tokio::spawn(
                NatPmpMapper::new(Ok(route), requests, None, clients.clone())
                    .run(Default::default(), events_tx),
            );
            // NAT-PMP opcode 2 maps TCP.
            let granted = gateway.granted(2, 6881).await;
            assert_eq!(granted.from.ip(), loopback, "{kind:?}");
            let mapped = events.recv().await.unwrap();
            assert_eq!(mapped.transport, PortmapTransport::NatPmp, "{kind:?}");
            assert_eq!(mapped.local_port, 6881, "{kind:?}");
            assert_eq!(mapped.external_port, Some(40_001), "{kind:?}");
            assert_eq!(mapped.error, None, "{kind:?}");

            // The UPnP search's socket is the leg's too, at the address.
            let search = clients
                .ssdp_socket(std::net::Ipv4Addr::LOCALHOST)
                .await
                .unwrap();
            assert_eq!(search.bind_addr().ip(), loopback, "{kind:?}");

            task.abort();
        }
    }

    // A leg held to a device whose clients cannot be held to it builds no
    // client for the gateway, so its UPnP mapper does not run; the host's
    // own leg still builds one plain.
    #[test]
    fn a_device_leg_builds_no_gateway_client_off_its_device() {
        let failing = || -> Result<reqwest::ClientBuilder, LegFault> {
            Err(LegFault::Route(
                crate::proxies::LegDown::said("no such device").into(),
            ))
        };
        let device = LegClients::new(
            failing,
            None,
            LegKind::Interface("wv-missing0".into()),
            system_dialer(),
        );
        let error = device.client(None, &ClientShape::GATEWAY).unwrap_err();
        assert!(format!("{error:#}").contains("no such device"), "{error:#}");
        let system = LegClients::new(failing, None, LegKind::System, system_dialer());
        assert!(system.client(None, &ClientShape::GATEWAY).is_ok());
    }

    // A gateway that redirects its description or a SOAP call is not followed
    // to another service: the redirect is the answer.
    #[tokio::test]
    async fn a_gateways_redirect_is_not_followed() {
        use axum::http::{StatusCode, header};
        use std::sync::atomic::{AtomicUsize, Ordering};

        async fn serve(app: axum::Router) -> (SocketAddr, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            (addr, task)
        }
        let asked = Arc::new(AtomicUsize::new(0));
        let counted = asked.clone();
        let (other, other_task) = serve(axum::Router::new().fallback(move || {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                "another service"
            }
        }))
        .await;
        let (gateway, gateway_task) = serve(axum::Router::new().fallback(
            move |method: axum::http::Method| async move {
                let status = if method == axum::http::Method::POST {
                    StatusCode::TEMPORARY_REDIRECT
                } else {
                    StatusCode::FOUND
                };
                (status, [(header::LOCATION, format!("http://{other}/"))])
            },
        ))
        .await;
        let clients = tracker_client(&LegKind::System, system_dialer(), None, None).unwrap();
        let client = clients.client(None, &ClientShape::GATEWAY).unwrap();
        let url = format!("http://{gateway}/");
        let described = client.get(&url).send().await.unwrap();
        assert_eq!(described.status().as_u16(), 302);
        let posted = client.post(&url).body("soap").send().await.unwrap();
        assert_eq!(posted.status().as_u16(), 307);
        assert_eq!(asked.load(Ordering::SeqCst), 0);
        gateway_task.abort();
        other_task.abort();
    }

    #[test]
    fn a_ladder_leg_carries_udp_only_when_its_dialer_does() {
        let shape = LegKind::Ladder.shape(Some(&loopback_egress()));
        assert!(!shape.listen && !shape.datagrams && !shape.dht && !shape.own_sockets);
        assert_eq!(LegKind::Ladder.listen_ip(), None);

        let shape = LegKind::Ladder.shape(Some(&carrying()));
        assert!(shape.datagrams && shape.dht);
        assert!(!shape.listen && !shape.upnp && !shape.own_sockets);
    }

    // A SOCKS5 hop on the leg's egress, or an HTTP CONNECT one, aimed at
    // `endpoint`.
    fn proxy_hop(kind: TransportKind, endpoint: SocketAddr) -> Arc<dyn Dialer> {
        Arc::new(TransportHop::new(
            1,
            TransportProxy {
                kind,
                host: endpoint.ip().to_string(),
                port: endpoint.port(),
                username: None,
                password: None,
            },
            Arc::new(weaver_tunnel::pipe::Egress::new(
                4,
                weaver_tunnel::egress::SocketEgress::SourceAddress("127.0.0.1".parse().unwrap()),
                std::time::Duration::from_secs(30),
            )),
            std::time::Duration::from_secs(30),
            weaver_tunnel::pipe::Naming::Proxy,
            std::sync::Arc::new(weaver_tunnel::pipe::NamesSlot::new(
                weaver_tunnel::pipe::Names::new(weaver_tunnel::pipe::DnsChoice::System, None),
            )),
            Default::default(),
        ))
    }

    // A ladder leg on `rung`, as the runtime builds one.
    fn ladder_leg(rung: Arc<dyn Dialer>) -> Arc<dyn Dialer> {
        Arc::new(weaver_tunnel::pipe::Revocable::new(Arc::new(
            weaver_tunnel::pipe::Fallback::new(vec![rung]),
        )))
    }

    #[test]
    fn a_ladder_leg_over_a_socks5_rung_carries_udp_and_one_over_http_connect_does_not() {
        let endpoint: SocketAddr = "192.0.2.1:1080".parse().unwrap();
        let shape = LegKind::Ladder.shape(Some(&ladder_leg(proxy_hop(
            TransportKind::Socks5,
            endpoint,
        ))));
        assert!(shape.datagrams && shape.dht && shape.utp);
        assert!(!shape.listen && !shape.upnp && !shape.own_sockets);

        let shape = LegKind::Ladder.shape(Some(&ladder_leg(proxy_hop(
            TransportKind::HttpConnect,
            endpoint,
        ))));
        assert!(!shape.datagrams && !shape.dht && !shape.utp);
    }

    // The session's UDP socket on a SOCKS5 ladder leg reaches a peer from
    // the proxy's relay, and the peer's answer comes back through it.
    #[tokio::test]
    async fn a_socks5_ladder_legs_udp_rides_the_proxys_relay() {
        let double =
            weaver_tunnel::test_support::proxy::ProxyServerDouble::start_udp(None, false).await;
        let leg = ladder_leg(proxy_hop(TransportKind::Socks5, double.addr));
        let sockets = LegSockets::new(leg, &LegKind::Ladder);
        let udp = sockets
            .bind_udp(SocketAddr::from(([0, 0, 0, 0], 0)))
            .await
            .unwrap();
        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = peer.local_addr().unwrap();
        udp.send_to(b"ping", address).await.unwrap();
        let mut buffer = [0; 64];
        let (len, from) = peer.recv_from(&mut buffer).await.unwrap();
        assert_eq!(&buffer[..len], b"ping");
        assert_eq!(Some(from), double.relay_outbound());
        peer.send_to(b"pong", from).await.unwrap();
        let (len, from) = udp.recv_from(&mut buffer).await.unwrap();
        assert_eq!(&buffer[..len], b"pong");
        assert_eq!(from, address);
    }

    #[test]
    fn a_source_address_leg_listens_on_its_address() {
        let address: IpAddr = "192.0.2.4".parse().unwrap();
        let kind = LegKind::SourceAddress(address);
        assert!(kind.shape(None).listen);
        assert_eq!(kind.listen_ip(), Some(address));
        assert_eq!(kind.bind_device(), None);
        assert_eq!(LegKind::Interface("en1".into()).bind_device(), Some("en1"));
    }

    #[tokio::test]
    async fn no_datagrams_refuses_every_send() {
        let socket = NoDatagrams(SocketAddr::from(([127, 0, 0, 1], 0)));
        let error = socket
            .send_to(b"x", SocketAddr::from(([127, 0, 0, 1], 9)))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
    }

    fn loopback_egress() -> Arc<dyn Dialer> {
        Arc::new(weaver_tunnel::pipe::Revocable::new(Arc::new(
            weaver_tunnel::pipe::Egress::new(
                4,
                weaver_tunnel::egress::SocketEgress::SourceAddress("127.0.0.1".parse().unwrap()),
                std::time::Duration::from_secs(30),
            ),
        )))
    }

    // A source-address leg's sockets: peers dialed through the leg, a
    // listener and a UDP socket bound to the address.
    #[tokio::test]
    async fn a_source_address_leg_dials_listens_and_carries_udp_on_its_address() {
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let sockets = LegSockets::new(loopback_egress(), &LegKind::SourceAddress(loopback));
        let listener = sockets
            .listen_tcp(SocketAddr::from(([0, 0, 0, 0], 0)))
            .await
            .unwrap();
        assert_eq!(listener.local_addr().ip(), loopback);
        let (_read, mut write) = sockets.connect_tcp(listener.local_addr()).await.unwrap();
        let (_, mut read, _) = listener.accept().await.unwrap();
        tokio::io::AsyncWriteExt::write_all(&mut write, b"peer")
            .await
            .unwrap();
        let mut said = [0u8; 4];
        tokio::io::AsyncReadExt::read_exact(&mut read, &mut said)
            .await
            .unwrap();
        assert_eq!(&said, b"peer");

        let udp = sockets
            .bind_udp(SocketAddr::from(([0, 0, 0, 0], 0)))
            .await
            .unwrap();
        assert_eq!(udp.bind_addr().ip(), loopback);
        let other = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        udp.send_to(b"dht", other.local_addr().unwrap())
            .await
            .unwrap();
        let mut got = [0u8; 3];
        let (len, from) = other.recv_from(&mut got).await.unwrap();
        assert_eq!((&got[..len], from), (&b"dht"[..], udp.bind_addr()));
    }

    // A leg's peers, dialed and accepted, ask for the send buffer in force
    // and are counted by what they got; at 0 none asks.
    #[tokio::test]
    async fn a_legs_peers_are_counted_by_the_send_buffer_they_got() {
        const ASKED: u32 = 64 * 1024;
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        for asked in [None, std::num::NonZeroU32::new(ASKED)] {
            send_buffer::set_torrent_send_bytes(asked.map_or(0, std::num::NonZeroU32::get));
            let sockets = LegSockets::new(loopback_egress(), &LegKind::SourceAddress(loopback));
            let listener = sockets
                .listen_tcp(SocketAddr::from(([0, 0, 0, 0], 0)))
                .await
                .unwrap();
            let _dialed = sockets.connect_tcp(listener.local_addr()).await.unwrap();
            let _accepted = listener.accept().await.unwrap();
            let totals = sockets.sends().totals();
            let got = asked.map(|_| ASKED);
            assert_eq!(totals.granted, if asked.is_some() { 2 } else { 0 });
            assert_eq!((totals.capped, totals.failed), (0, 0));
            assert_eq!(totals.asked, asked);
            assert_eq!((totals.smallest, totals.largest), (got, got));
        }
    }

    // The engine's port mapper asks the leg's sockets for its route and its
    // gateway socket, as it asks the leg's clients.
    #[tokio::test]
    async fn a_source_address_legs_sockets_give_the_mapper_its_route() {
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let sockets = LegSockets::new(loopback_egress(), &LegKind::SourceAddress(loopback));
        let gateway = SocketAddr::from(([127, 0, 0, 1], 5351));
        assert_eq!(sockets.source_toward(gateway).unwrap().unwrap(), loopback);
        let socket = sockets
            .gateway_socket(SocketAddr::new(loopback, 0))
            .await
            .unwrap();
        assert_eq!(socket.bind_addr().ip(), loopback);
    }

    // A tunnel's datagrams, each socket a loopback socket that stands for
    // one inside the tunnel.
    #[derive(Default)]
    struct Tunnel {
        bound: Mutex<Vec<SocketAddr>>,
    }

    struct TunnelUdp(tokio::net::UdpSocket);

    #[async_trait::async_trait]
    impl TunnelSocket for TunnelUdp {
        async fn send_to(&self, data: &[u8], target: SocketAddr) -> io::Result<()> {
            self.0.send_to(data, target).await.map(drop)
        }
        async fn recv_from(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
            self.0.recv_from(buffer).await
        }
        fn local_addr(&self) -> Option<SocketAddr> {
            self.0.local_addr().ok()
        }
        fn link_mtu(&self) -> Option<u16> {
            Some(1280)
        }
        fn is_closed(&self) -> bool {
            false
        }
        async fn closed(&self) {
            std::future::pending().await
        }
    }

    #[async_trait::async_trait]
    impl DatagramTransport for Tunnel {
        async fn resolve(&self, host: &str) -> Result<Vec<IpAddr>, weaver_tunnel::TunnelError> {
            Ok(match host {
                "router.example" => vec!["192.0.2.7".parse().unwrap()],
                _ => Vec::new(),
            })
        }
        async fn bind(
            &self,
            peer: SocketAddr,
        ) -> Result<Arc<dyn TunnelSocket>, weaver_tunnel::TunnelError> {
            self.bound.lock().unwrap().push(peer);
            let socket = tokio::net::UdpSocket::bind("127.0.0.1:0")
                .await
                .map_err(|error| weaver_tunnel::HopFault::Above(error.into()).engine())?;
            Ok(Arc::new(TunnelUdp(socket)))
        }
    }

    // A rung whose tunnel carries datagrams.
    struct Carrying(Arc<Tunnel>);

    #[async_trait::async_trait]
    impl Dialer for Carrying {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(
            &self,
            _: &Target,
        ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
            Err(weaver_tunnel::pipe::DialError::Skipped(
                weaver_tunnel::Skip::DatagramsOnly,
            ))
        }
        async fn resolve(&self, host: &str) -> Result<Resolution, weaver_tunnel::pipe::DialError> {
            let addresses = self.0.resolve(host).await.unwrap();
            Ok(Resolution::Addresses(addresses))
        }
        fn datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
            Some(self.0.clone())
        }
        fn budget(&self) -> std::time::Duration {
            std::time::Duration::from_secs(1)
        }
        fn describe(&self) -> String {
            "carrying".into()
        }
    }

    fn carrying() -> Arc<dyn Dialer> {
        Arc::new(Carrying(Arc::default()))
    }

    #[test]
    fn ladder_utp_requires_a_datagram_carrier_even_without_incoming_connections() {
        let carried = LegKind::Ladder.shape(Some(&carrying()));
        assert!(carried.utp && carried.datagrams && !carried.listen);
        let stream_only = LegKind::Ladder.shape(Some(&loopback_egress()));
        assert!(!stream_only.utp && !stream_only.datagrams);
        assert!(!LegKind::Ladder.shape(None).utp);
    }

    #[tokio::test]
    async fn bind_utp_on_a_non_listening_ladder_uses_only_its_carrier() {
        let tunnel = Arc::new(Tunnel::default());
        let sockets = LegSockets::new(Arc::new(Carrying(tunnel.clone())), &LegKind::Ladder);
        let asked = SocketAddr::from(([0, 0, 0, 0], 6881));
        let udp = sockets.bind_utp(asked, 1024).await.unwrap();
        assert_eq!(*tunnel.bound.lock().unwrap(), [asked]);
        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let target = peer.local_addr().unwrap();
        let mut sender = udp.sender().unwrap();
        assert_eq!(
            std::future::poll_fn(|cx| sender.poll_send_to(cx, b"utp", target))
                .await
                .unwrap(),
            3
        );
        let mut bytes = [0; 3];
        let (len, from) = peer.recv_from(&mut bytes).await.unwrap();
        assert_eq!((&bytes[..len], from), (&b"utp"[..], udp.bind_addr()));
        udp.shutdown().await.unwrap();

        let blocked = LegSockets::new(loopback_egress(), &LegKind::Ladder)
            .bind_utp(asked, 1024)
            .await
            .unwrap();
        assert_eq!(
            blocked.send_to(b"utp", target).await.unwrap_err().kind(),
            io::ErrorKind::Unsupported
        );
    }

    // A ladder leg whose tunnel carries datagrams: the session's UDP binds
    // inside the tunnel, and its names resolve there.
    #[tokio::test]
    async fn a_ladder_leg_carries_udp_through_its_tunnel() {
        let tunnel = Arc::new(Tunnel::default());
        let sockets = LegSockets::new(Arc::new(Carrying(tunnel.clone())), &LegKind::Ladder);
        let asked = SocketAddr::from(([0, 0, 0, 0], 6881));
        let udp = sockets.bind_udp(asked).await.unwrap();
        assert_eq!(*tunnel.bound.lock().unwrap(), [asked]);
        assert_eq!(udp.bind_addr().ip(), IpAddr::from([127, 0, 0, 1]));
        assert_eq!(udp.link_mtu(), Some(1280), "the tunnel's MTU");

        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let sent = udp
            .send_to(b"dht", peer.local_addr().unwrap())
            .await
            .unwrap();
        assert_eq!(sent, 3);
        let mut got = [0u8; 3];
        let (len, from) = peer.recv_from(&mut got).await.unwrap();
        assert_eq!((&got[..len], from), (&b"dht"[..], udp.bind_addr()));

        peer.send_to(b"pong", udp.bind_addr()).await.unwrap();
        let mut back = [0u8; 4];
        let (len, from) = udp.recv_from(&mut back).await.unwrap();
        assert_eq!(
            (&back[..len], from),
            (&b"pong"[..], peer.local_addr().unwrap())
        );

        let resolver = LegNames(Arc::new(Carrying(tunnel.clone())));
        assert_eq!(
            resolver.resolve("router.example", 6881).await.unwrap(),
            Resolved::Addresses(vec![SocketAddr::from(([192, 0, 2, 7], 6881))])
        );
    }

    // A ladder leg's sockets: peers dialed through the leg, and neither a
    // listener nor UDP when its dialer carries no datagrams.
    #[tokio::test]
    async fn a_ladder_leg_dials_only() {
        let sockets = LegSockets::new(loopback_egress(), &LegKind::Ladder);
        let error = match sockets
            .listen_tcp(SocketAddr::from(([0, 0, 0, 0], 0)))
            .await
        {
            Ok(_) => panic!("a ladder leg listened"),
            Err(error) => error,
        };
        assert_eq!(error.kind(), io::ErrorKind::Unsupported);
        let udp = sockets
            .bind_udp(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let refused = udp
            .send_to(b"x", SocketAddr::from(([127, 0, 0, 1], 9)))
            .await
            .unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::Unsupported);
        let peer = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (_read, _write) = sockets
            .connect_tcp(peer.local_addr().unwrap())
            .await
            .unwrap();
        peer.accept().await.unwrap();
    }

    // A ladder whose last hop takes connections, here on a loopback
    // listener standing in for one inside a tunnel.
    #[derive(Default)]
    struct Accepting(Arc<std::sync::atomic::AtomicUsize>);
    struct LoopbackInbound(Arc<std::sync::atomic::AtomicUsize>);
    struct LoopbackListener(tokio::net::TcpListener, Arc<std::sync::atomic::AtomicUsize>);
    #[async_trait::async_trait]
    impl weaver_tunnel::pipe::Inbound for LoopbackInbound {
        async fn listen(
            &self,
            port: u16,
            _: bool,
        ) -> Result<Box<dyn Listening>, weaver_tunnel::TunnelError> {
            let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], port)))
                .await
                .map_err(|error| weaver_tunnel::HopFault::Above(error.into()).engine())?;
            Ok(Box::new(LoopbackListener(listener, self.0.clone())))
        }
        // It stands in for a hop whose provider forwards a port to it.
        fn forwarding(&self) -> weaver_tunnel::pipe::PortForwarding {
            weaver_tunnel::pipe::PortForwarding::Fixed(6881)
        }
        async fn bind_datagrams(
            &self,
            _: u16,
        ) -> Result<Arc<dyn TunnelSocket>, weaver_tunnel::TunnelError> {
            Err(weaver_tunnel::HopFault::Above("it carries no datagrams".into()).engine())
        }
    }
    #[async_trait::async_trait]
    impl Listening for LoopbackListener {
        fn local_addr(&self) -> SocketAddr {
            self.0.local_addr().unwrap()
        }
        async fn accept(&self) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::TunnelError> {
            let (stream, peer) = self
                .0
                .accept()
                .await
                .map_err(|error| weaver_tunnel::HopFault::Above(error.into()).engine())?;
            let outcome = Arc::new(ConnectionOutcome::default());
            let reads = self.1.clone();
            outcome.on_read(move |bytes| {
                reads.fetch_add(bytes, std::sync::atomic::Ordering::SeqCst);
            });
            Ok(weaver_tunnel::pipe::Dialed {
                stream: DialedStream::Socket(stream),
                outcome,
                path: weaver_tunnel::pipe::DialPath::default(),
                peer: Some(peer),
                source: Some(self.local_addr()),
                setup: None,
                read_mark: None,
            })
        }
    }
    #[async_trait::async_trait]
    impl Dialer for Accepting {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(
            &self,
            _: &Target,
        ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
            Err(weaver_tunnel::pipe::DialError::Skipped(
                weaver_tunnel::Skip::ConnectionsOnly,
            ))
        }
        fn inbound(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::pipe::Inbound>> {
            Some(Arc::new(LoopbackInbound(self.0.clone())))
        }
        fn budget(&self) -> std::time::Duration {
            std::time::Duration::from_secs(1)
        }
        fn describe(&self) -> String {
            "accepting".into()
        }
    }

    // A ladder leg over a WireGuard hop listens only when the hop's
    // provider forwards a port to it, a fixed one or one its gateway maps on
    // request; with none, peers outside the tunnel reach nothing, and it
    // listens on nothing.
    #[tokio::test]
    async fn a_ladder_leg_over_a_wireguard_hop_listens_only_through_a_forwarded_port() {
        use weaver_tunnel::test_support::{TEST_CLIENT_ADDRESS, WireGuardTestPeer};
        let peer = WireGuardTestPeer::start_with(Default::default()).await;
        let shape = |forwarding| {
            let hop: Arc<dyn Dialer> = wireguard_hop(1, peer.client_spec("1"), None, forwarding);
            LegKind::Ladder.shape(Some(&hop))
        };
        let none = shape(PortForwarding::None);
        assert!(!none.listen && !none.mapped);
        let fixed = shape(PortForwarding::Fixed(47001));
        assert!(fixed.listen && !fixed.mapped);
        let natpmp = shape(PortForwarding::NatPmp {
            gateway: weaver_tunnel::pipe::gateway_of(TEST_CLIENT_ADDRESS),
        });
        assert!(natpmp.listen && natpmp.mapped);
    }

    // On a leg whose gateway maps a port on request, peers reach the
    // session only once the gateway has mapped one; on a leg with a fixed
    // forwarded port, as soon as it announces it. A session that announces
    // no port is reached by no one.
    #[test]
    fn a_leg_whose_gateway_maps_on_request_is_reachable_only_once_it_has_mapped() {
        let natpmp = Shape {
            listen: true,
            mapped: true,
            ..LegKind::Ladder.shape(None)
        };
        let report = |external_port| PortMapped {
            transport: PortmapTransport::NatPmp,
            protocol: PortmapProtocol::Tcp,
            local_port: 6881,
            external_port,
            external_ip: None,
            error: None,
        };
        assert!(!reachable(6881, natpmp, &[]));
        assert!(!reachable(6881, natpmp, &[report(None)]));
        assert!(reachable(47002, natpmp, &[report(Some(47002))]));
        let fixed = Shape {
            mapped: false,
            ..natpmp
        };
        assert!(reachable(47001, fixed, &[]));
        assert!(!reachable(0, fixed, &[]));
    }

    // A ladder leg whose last hop takes connections listens through it, and
    // runs no uTP; one whose last hop does not, never listens.
    #[test]
    fn a_ladder_leg_listens_exactly_when_its_last_hop_takes_connections() {
        let accepting: Arc<dyn Dialer> = Arc::new(Accepting::default());
        let shape = LegKind::Ladder.shape(Some(&accepting));
        assert!(shape.listen && !shape.utp && !shape.upnp && !shape.own_sockets);
        for dialer in [loopback_egress(), carrying()] {
            assert!(!LegKind::Ladder.shape(Some(&dialer)).listen);
        }
        assert!(!LegKind::Ladder.shape(None).listen);
        for kind in [
            LegKind::System,
            LegKind::Interface("en1".into()),
            LegKind::SourceAddress("192.0.2.4".parse().unwrap()),
        ] {
            assert!(kind.shape(None).utp, "{kind:?}");
        }
    }

    // A peer that connects in through the leg reaches the session, which
    // sees its address, the port it listens on, and counts what it reads.
    #[tokio::test]
    async fn a_ladder_leg_takes_peers_through_its_last_hop_and_counts_their_bytes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let accepting = Arc::new(Accepting::default());
        let sockets = LegSockets::new(accepting.clone(), &LegKind::Ladder);
        let listener = sockets
            .listen_tcp(SocketAddr::from(([0, 0, 0, 0], 0)))
            .await
            .unwrap();
        let local = listener.local_addr();
        assert_eq!(local.ip(), IpAddr::from([127, 0, 0, 1]));
        let (accepted, peer) =
            tokio::join!(listener.accept(), tokio::net::TcpStream::connect(local));
        let (from, mut read, mut write) = accepted.unwrap();
        let mut peer = peer.unwrap();
        assert_eq!(from, peer.local_addr().unwrap());
        peer.write_all(b"interested").await.unwrap();
        let mut heard = [0u8; 10];
        read.read_exact(&mut heard).await.unwrap();
        assert_eq!(&heard, b"interested");
        assert_eq!(accepting.0.load(std::sync::atomic::Ordering::SeqCst), 10);
        write.write_all(b"unchoke").await.unwrap();
        let mut answer = [0u8; 7];
        peer.read_exact(&mut answer).await.unwrap();
        assert_eq!(&answer, b"unchoke");
    }

    // One WireGuard hop of a chain, as the runtime builds it: over the
    // loopback egress for the first hop, else inside the hop beneath.
    fn wireguard_hop(
        id: u32,
        spec: weaver_tunnel::WireGuardSpec,
        beneath: Option<&Arc<weaver_tunnel::pipe::SessionHop>>,
        forwarding: weaver_tunnel::pipe::PortForwarding,
    ) -> Arc<weaver_tunnel::pipe::SessionHop> {
        let egress = Arc::new(weaver_tunnel::pipe::Egress::new(
            4,
            weaver_tunnel::egress::SocketEgress::SourceAddress("127.0.0.1".parse().unwrap()),
            std::time::Duration::from_secs(30),
        ));
        let provider = weaver_tunnel::WireGuardTunnelProvider::new(
            spec,
            Arc::new(weaver_tunnel::NoopTunnelObserver),
        );
        let (provider, inner, proxies): (_, Arc<dyn Dialer>, Vec<u32>) = match beneath {
            None => (provider.with_udp_factory(egress.clone()), egress, vec![]),
            Some(beneath) => (
                provider.with_datagram_transport(
                    beneath
                        .clone()
                        .datagrams()
                        .expect("a WireGuard hop carries datagrams"),
                ),
                beneath.clone(),
                [beneath.path.proxies.clone(), vec![beneath.id]].concat(),
            ),
        };
        let provider = Arc::new(provider);
        Arc::new(weaver_tunnel::pipe::SessionHop {
            sockets: Default::default(),
            capacity: weaver_tunnel::pipe::SessionCapacity::new(Arc::new(
                tokio::sync::Semaphore::new(1),
            )),
            activity: Default::default(),
            id,
            provider: provider.clone(),
            inner,
            transport: None,
            path: weaver_tunnel::pipe::DialPath {
                egress: 4,
                proxies,
                ..Default::default()
            },
            endpoint: None,
            timeout: std::time::Duration::from_secs(30),
            naming: weaver_tunnel::pipe::Naming::proxy_servers(
                vec![weaver_tunnel::dns::DnsServer::plain(
                    weaver_tunnel::test_support::TEST_PEER_ADDRESS.into(),
                )],
                weaver_tunnel::dns::Trust::AsSent,
            ),
            tunnel_dns: Vec::new(),
            resolver: Some(provider),
            forwarding,
            failure: Default::default(),
        })
    }

    // A ladder leg whose one rung is a chain of three WireGuard hops, each
    // carried inside the one before, listens on the chain's last hop and
    // announces the port that hop's gateway forwards over NAT-PMP; a peer
    // beyond the last hop connects in on that port.
    #[tokio::test]
    async fn a_ladder_leg_over_a_three_hop_wireguard_chain_listens_on_its_last_hop() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use weaver_tunnel::pipe::PortForwarding;
        use weaver_tunnel::test_support::{
            TEST_CLIENT_ADDRESS, TEST_PEER_ADDRESS, WireGuardTestPeer, WireGuardTestPeerOptions,
            natpmp::{NatPmpGateway, PUBLIC_ADDRESS},
            test_key,
        };
        const CHAINED_PORT: u16 = 51820;
        const MAPPED: u16 = 47002;
        let gateway = NatPmpGateway::start(MAPPED).await;
        let exit = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
            private_key: test_key(53),
            udp_forward: Some((5351, gateway.address())),
            ..WireGuardTestPeerOptions::default()
        })
        .await;
        let middle = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
            private_key: test_key(52),
            udp_forward: Some((CHAINED_PORT, exit.endpoint())),
            ..WireGuardTestPeerOptions::default()
        })
        .await;
        let entry = WireGuardTestPeer::start_with(WireGuardTestPeerOptions {
            private_key: test_key(51),
            udp_forward: Some((CHAINED_PORT, middle.endpoint())),
            ..WireGuardTestPeerOptions::default()
        })
        .await;
        let chained = |peer: &WireGuardTestPeer, id: &str| weaver_tunnel::WireGuardSpec {
            endpoint_host: TEST_PEER_ADDRESS.to_string(),
            endpoint_port: CHAINED_PORT,
            ..peer.client_spec(id)
        };
        let first = wireguard_hop(1, entry.client_spec("1"), None, PortForwarding::None);
        let second = wireguard_hop(2, chained(&middle, "2"), Some(&first), PortForwarding::None);
        let last = wireguard_hop(
            3,
            chained(&exit, "3"),
            Some(&second),
            PortForwarding::NatPmp {
                gateway: weaver_tunnel::pipe::gateway_of(TEST_CLIENT_ADDRESS),
            },
        );
        let rung: Arc<dyn Dialer> = last;
        let leg: Arc<dyn Dialer> = Arc::new(weaver_tunnel::pipe::Revocable::new(Arc::new(
            weaver_tunnel::pipe::Fallback::new(vec![rung]),
        )));

        let shape = LegKind::Ladder.shape(Some(&leg));
        assert!(shape.listen && shape.utp);

        let sockets = LegSockets::new(leg, &LegKind::Ladder);
        let listener = sockets
            .listen_peers_tcp(SocketAddr::from(([0, 0, 0, 0], 0)))
            .await
            .unwrap();
        assert_eq!(listener.local_addr().ip(), IpAddr::V4(TEST_CLIENT_ADDRESS));
        let mut reports = listener
            .port_mappings()
            .expect("the last hop's gateway forwards a port");
        let report = reports.recv().await.unwrap();
        assert_eq!(report.transport, PortmapTransport::NatPmp);
        assert_eq!(report.protocol, PortmapProtocol::Tcp);
        assert_eq!(report.external_port, Some(MAPPED));
        assert_eq!(report.external_ip, Some(IpAddr::V4(PUBLIC_ADDRESS)));
        assert_eq!(report.error, None);

        // The listener moves to the forwarded port on its next accept; the
        // peer dials once it says it listens there.
        let (accepted, peer) = tokio::join!(listener.accept(), async {
            while listener.local_addr().port() != MAPPED {
                tokio::task::yield_now().await;
            }
            exit.dial_client(MAPPED).await
        });
        let (from, mut read, mut write) = accepted.unwrap();
        let mut peer = peer.unwrap();
        assert_eq!(from.ip(), IpAddr::V4(TEST_PEER_ADDRESS));
        peer.write_all(b"interested").await.unwrap();
        let mut heard = [0u8; 10];
        read.read_exact(&mut heard).await.unwrap();
        assert_eq!(&heard, b"interested");
        write.write_all(b"unchoke").await.unwrap();
        let mut answer = [0u8; 7];
        peer.read_exact(&mut answer).await.unwrap();
        assert_eq!(&answer, b"unchoke");

        // The outer hops' far sides find nothing on that port.
        assert!(entry.dial_client(MAPPED).await.is_err());
        assert!(middle.dial_client(MAPPED).await.is_err());

        // The SSL listener is not the one peers reach through the forwarded
        // port: it listens where it asked and reports no mapping.
        let other = sockets
            .listen_tcp(SocketAddr::from(([0, 0, 0, 0], 0)))
            .await
            .unwrap();
        assert_ne!(other.local_addr().port(), MAPPED);
        assert!(other.port_mappings().is_none());
    }

    // The tunnel's address on the far side's network, in the fakes below.
    const INSIDE: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(10, 2, 0, 2));

    // A tunnel's datagrams held in memory: each socket bound on its port,
    // and a datagram sent to a port reaches the socket bound there.
    struct Inside {
        ports: Mutex<HashMap<u16, Arrivals>>,
        bound: tokio::sync::watch::Sender<Vec<SocketAddr>>,
        sent: Sent,
    }

    type Arrivals = tokio::sync::mpsc::UnboundedSender<(Vec<u8>, SocketAddr)>;
    // Each datagram sent, by the port it left from.
    type Sent = Arc<tokio::sync::watch::Sender<Vec<(u16, Vec<u8>)>>>;

    impl Default for Inside {
        fn default() -> Self {
            Self {
                ports: Mutex::default(),
                bound: tokio::sync::watch::Sender::new(Vec::new()),
                sent: Arc::new(tokio::sync::watch::Sender::new(Vec::new())),
            }
        }
    }

    impl Inside {
        // Once a socket is bound on `port`.
        async fn bound_on(&self, port: u16) {
            self.bound
                .subscribe()
                .wait_for(|bound| bound.iter().any(|addr| addr.port() == port))
                .await
                .unwrap();
        }

        // A datagram from `from` to the socket bound on `port`.
        fn deliver(&self, port: u16, bytes: &[u8], from: SocketAddr) {
            let ports = self.ports.lock().unwrap();
            ports[&port].send((bytes.to_vec(), from)).unwrap();
        }
    }

    struct InsideSocket {
        addr: SocketAddr,
        arriving: tokio::sync::Mutex<tokio::sync::mpsc::UnboundedReceiver<(Vec<u8>, SocketAddr)>>,
        sent: Sent,
    }

    #[async_trait::async_trait]
    impl TunnelSocket for InsideSocket {
        async fn send_to(&self, bytes: &[u8], _: SocketAddr) -> io::Result<()> {
            let port = self.addr.port();
            self.sent
                .send_modify(|sent| sent.push((port, bytes.to_vec())));
            Ok(())
        }
        async fn recv_from(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
            let (bytes, from) = self.arriving.lock().await.recv().await.unwrap();
            buffer[..bytes.len()].copy_from_slice(&bytes);
            Ok((bytes.len(), from))
        }
        fn local_addr(&self) -> Option<SocketAddr> {
            Some(self.addr)
        }
        fn link_mtu(&self) -> Option<u16> {
            Some(1280)
        }
        fn is_closed(&self) -> bool {
            false
        }
        async fn closed(&self) {
            std::future::pending().await
        }
    }

    #[async_trait::async_trait]
    impl DatagramTransport for Inside {
        async fn resolve(&self, _: &str) -> Result<Vec<IpAddr>, weaver_tunnel::TunnelError> {
            Ok(Vec::new())
        }
        // As a tunnel does, it binds a port of its own choosing whatever
        // address it is handed: that one is the peer's.
        async fn bind(
            &self,
            _peer: SocketAddr,
        ) -> Result<Arc<dyn TunnelSocket>, weaver_tunnel::TunnelError> {
            let free = (FREE..)
                .find(|port| !self.ports.lock().unwrap().contains_key(port))
                .unwrap();
            self.bind_on(free)
        }
    }

    // The first port the stand-in gives a socket that names none.
    const FREE: u16 = 49152;

    impl Inside {
        // A socket on `port`; one a socket already holds is refused.
        fn bind_on(&self, port: u16) -> Result<Arc<dyn TunnelSocket>, weaver_tunnel::TunnelError> {
            let addr = SocketAddr::new(INSIDE, port);
            let (arrive, arriving) = tokio::sync::mpsc::unbounded_channel();
            {
                let mut ports = self.ports.lock().unwrap();
                if ports.get(&port).is_some_and(|held| !held.is_closed()) {
                    return Err(weaver_tunnel::HopFault::Above(
                        format!("port {port} is in use").into(),
                    )
                    .engine());
                }
                ports.insert(port, arrive);
            }
            self.bound.send_modify(|bound| bound.push(addr));
            Ok(Arc::new(InsideSocket {
                addr,
                arriving: tokio::sync::Mutex::new(arriving),
                sent: self.sent.clone(),
            }))
        }
    }

    // A WireGuard hop's stand-in: datagrams through `inside`, and peers in
    // through the port its provider forwards as `forwarding` says. Its
    // gateway's word on the port it forwards is `mapping`'s.
    struct Forwarding {
        inside: Arc<Inside>,
        forwarding: PortForwarding,
        mapping: tokio::sync::watch::Sender<weaver_tunnel::pipe::PortMapping>,
    }

    impl Forwarding {
        fn new(forwarding: PortForwarding) -> Arc<Self> {
            Arc::new(Self {
                inside: Arc::default(),
                forwarding,
                mapping: tokio::sync::watch::Sender::new(Default::default()),
            })
        }

        // The gateway forwards `port`, over TCP and UDP.
        fn forward(&self, port: u16) {
            self.mapping.send_replace(weaver_tunnel::pipe::PortMapping {
                external_port: Some(port),
                external_ip: Some("203.0.113.9".parse().unwrap()),
                error: None,
            });
        }
    }

    struct ForwardingInbound(Arc<Forwarding>);
    struct ForwardingListener(
        SocketAddr,
        Option<tokio::sync::watch::Receiver<weaver_tunnel::pipe::PortMapping>>,
    );

    #[async_trait::async_trait]
    impl weaver_tunnel::pipe::Inbound for ForwardingInbound {
        async fn listen(
            &self,
            port: u16,
            forwarded: bool,
        ) -> Result<Box<dyn Listening>, weaver_tunnel::TunnelError> {
            let forwarding = if forwarded {
                self.0.forwarding
            } else {
                PortForwarding::None
            };
            let port = match forwarding {
                PortForwarding::Fixed(forwarded) => forwarded,
                _ => port,
            };
            let mapping = matches!(forwarding, PortForwarding::NatPmp { .. })
                .then(|| self.0.mapping.subscribe());
            Ok(Box::new(ForwardingListener(
                SocketAddr::new(INSIDE, port),
                mapping,
            )))
        }
        fn forwarding(&self) -> PortForwarding {
            self.0.forwarding
        }
        async fn bind_datagrams(
            &self,
            port: u16,
        ) -> Result<Arc<dyn TunnelSocket>, weaver_tunnel::TunnelError> {
            self.0.inside.bind_on(port)
        }
    }

    #[async_trait::async_trait]
    impl Listening for ForwardingListener {
        fn local_addr(&self) -> SocketAddr {
            self.0
        }
        async fn accept(&self) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::TunnelError> {
            std::future::pending().await
        }
        fn mapping(
            &self,
        ) -> Option<tokio::sync::watch::Receiver<weaver_tunnel::pipe::PortMapping>> {
            self.1.clone()
        }
    }

    // The stand-in as a leg's dialer, its stages being the hop alone.
    struct ForwardingLeg(Arc<Forwarding>);

    #[async_trait::async_trait]
    impl Dialer for ForwardingLeg {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(
            &self,
            _: &Target,
        ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
            Err(weaver_tunnel::pipe::DialError::Skipped(
                weaver_tunnel::Skip::ConnectionsOnly,
            ))
        }
        fn datagrams(self: Arc<Self>) -> Option<Arc<dyn DatagramTransport>> {
            Some(self.0.inside.clone())
        }
        fn inbound(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::pipe::Inbound>> {
            Some(Arc::new(ForwardingInbound(self.0.clone())))
        }
        fn budget(&self) -> std::time::Duration {
            std::time::Duration::from_secs(1)
        }
        fn describe(&self) -> String {
            "forwarding".into()
        }
    }

    // A session's peer listener and its uTP socket on a leg of `hop`, as the
    // session binds them: the listener first, and uTP on the port it took.
    async fn peers_on(
        hop: &Arc<Forwarding>,
        asked: u16,
    ) -> (LegSockets, Box<dyn StreamListener>, Arc<dyn DatagramSocket>) {
        let sockets = LegSockets::new(Arc::new(ForwardingLeg(hop.clone())), &LegKind::Ladder);
        let listener = sockets
            .listen_peers_tcp(SocketAddr::from(([0, 0, 0, 0], asked)))
            .await
            .unwrap();
        let utp = sockets
            .bind_utp(SocketAddr::new(INSIDE, listener.local_addr().port()), 1024)
            .await
            .unwrap();
        (sockets, listener, utp)
    }

    // On a leg whose gateway forwards a port over NAT-PMP, the uTP socket
    // moves to each port it forwards: a receive already waiting carries on
    // there and gets what a peer sends to it, and the socket says it is
    // bound there. A gateway that stops forwarding leaves it where it is.
    #[tokio::test]
    async fn a_natpmp_legs_utp_socket_follows_the_forwarded_port() {
        const ASKED: u16 = 6881;
        const MAPPED: u16 = 47002;
        const MOVED: u16 = 47003;
        let hop = Forwarding::new(PortForwarding::NatPmp {
            gateway: std::net::Ipv4Addr::new(10, 2, 0, 1),
        });
        let (_sockets, _listener, utp) = peers_on(&hop, ASKED).await;
        assert_eq!(utp.bind_addr(), SocketAddr::new(INSIDE, ASKED));

        let peer = SocketAddr::from(([198, 51, 100, 4], 51413));
        let mut buffer = [0u8; 16];
        let (len, from) = {
            let mut receiving = utp.recv_from(&mut buffer);
            // The receive is waiting on the port asked for before the
            // gateway forwards one.
            let polled = std::future::poll_fn(|cx| Poll::Ready(receiving.as_mut().poll(cx))).await;
            assert!(polled.is_pending());
            hop.forward(MAPPED);
            hop.inside.bound_on(MAPPED).await;
            hop.inside.deliver(MAPPED, b"syn", peer);
            receiving.await.unwrap()
        };
        assert_eq!((&buffer[..len], from), (&b"syn"[..], peer));
        assert_eq!(utp.bind_addr(), SocketAddr::new(INSIDE, MAPPED));
        // What the session sends from here on leaves from the new port.
        let mut sender = utp.sender().unwrap();
        std::future::poll_fn(|cx| sender.poll_send_to(cx, b"ack", peer))
            .await
            .unwrap();
        hop.inside
            .sent
            .subscribe()
            .wait_for(|sent| sent.contains(&(MAPPED, b"ack".to_vec())))
            .await
            .unwrap();

        hop.forward(MOVED);
        hop.inside.bound_on(MOVED).await;
        hop.inside.deliver(MOVED, b"again", peer);
        let (len, from) = utp.recv_from(&mut buffer).await.unwrap();
        assert_eq!((&buffer[..len], from), (&b"again"[..], peer));
        assert_eq!(utp.bind_addr().port(), MOVED);

        // The gateway stops forwarding: the socket stays on the last port.
        hop.mapping.send_replace(Default::default());
        hop.inside.deliver(MOVED, b"still", peer);
        let (len, _) = utp.recv_from(&mut buffer).await.unwrap();
        assert_eq!(&buffer[..len], b"still");
        assert_eq!(utp.bind_addr().port(), MOVED);
        let bound: Vec<u16> = hop
            .inside
            .bound
            .borrow()
            .iter()
            .map(|addr| addr.port())
            .collect();
        assert_eq!(bound, [ASKED, MAPPED, MOVED]);
        utp.shutdown().await.unwrap();
    }

    // A fixed forwarded port is the uTP socket's from the start, as it is
    // the listener's; a second listener's uTP socket, the SSL one's, stays
    // on its own port.
    #[tokio::test]
    async fn a_fixed_legs_utp_socket_is_bound_on_the_forwarded_port() {
        const FIXED: u16 = 47001;
        let hop = Forwarding::new(PortForwarding::Fixed(FIXED));
        let (sockets, listener, utp) = peers_on(&hop, 6881).await;
        assert_eq!(listener.local_addr().port(), FIXED);
        assert_eq!(utp.bind_addr(), SocketAddr::new(INSIDE, FIXED));

        let ssl = sockets
            .listen_tcp(SocketAddr::from(([0, 0, 0, 0], 6882)))
            .await
            .unwrap();
        assert_eq!(ssl.local_addr().port(), 6882);
        let ssl_utp = sockets
            .bind_utp(SocketAddr::new(INSIDE, 6882), 1024)
            .await
            .unwrap();
        assert_eq!(ssl_utp.bind_addr().port(), 6882);
        let bound: Vec<u16> = hop
            .inside
            .bound
            .borrow()
            .iter()
            .map(|addr| addr.port())
            .collect();
        assert_eq!(bound, [FIXED, 6882]);
    }

    // With no port forwarded, the uTP socket is bound where it was asked.
    #[tokio::test]
    async fn an_unforwarded_legs_utp_socket_stays_on_the_port_asked() {
        let hop = Forwarding::new(PortForwarding::None);
        let (_sockets, _listener, utp) = peers_on(&hop, 6881).await;
        assert_eq!(utp.bind_addr(), SocketAddr::new(INSIDE, 6881));
        hop.forward(47002);
        let bound: Vec<u16> = hop
            .inside
            .bound
            .borrow()
            .iter()
            .map(|addr| addr.port())
            .collect();
        assert_eq!(bound, [6881]);
    }

    // The forwarded listener reports each word of its gateway as a TCP
    // mapping and then a UDP one of the same port, so the session tells
    // peers the UDP port too.
    #[tokio::test]
    async fn a_natpmp_listener_reports_the_forwarded_port_over_tcp_and_udp() {
        let hop = Forwarding::new(PortForwarding::NatPmp {
            gateway: std::net::Ipv4Addr::new(10, 2, 0, 1),
        });
        let (_sockets, listener, _utp) = peers_on(&hop, 6881).await;
        let mut reports = listener.port_mappings().unwrap();
        hop.forward(47002);
        for protocol in [PortmapProtocol::Tcp, PortmapProtocol::Udp] {
            let report = reports.recv().await.unwrap();
            assert_eq!(report.protocol, protocol);
            assert_eq!(report.transport, PortmapTransport::NatPmp);
            assert_eq!(report.external_port, Some(47002));
            assert_eq!(report.local_port, 47002);
            assert_eq!(report.error, None);
        }
    }

    // A dialer whose naming rule answers one address, or hands names on.
    struct Naming(Option<IpAddr>);

    #[async_trait::async_trait]
    impl Dialer for Naming {
        fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
            None
        }
        async fn dial(
            &self,
            _: &Target,
        ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
            Err(weaver_tunnel::pipe::DialError::Skipped(
                weaver_tunnel::Skip::NamesOnly,
            ))
        }
        async fn resolve(&self, _: &str) -> Result<Resolution, weaver_tunnel::pipe::DialError> {
            Ok(self
                .0
                .map_or(Resolution::Unresolved, |ip| Resolution::Addresses(vec![ip])))
        }
        fn budget(&self) -> std::time::Duration {
            std::time::Duration::from_secs(1)
        }
        fn describe(&self) -> String {
            "naming".into()
        }
    }

    // A leg resolves every name the session looks up by its dialer's
    // naming, and a name its dialer hands on resolves at the exit: no
    // lookup is made here, of the host's resolver or any other.
    #[tokio::test]
    async fn a_leg_resolves_names_through_its_dialer_and_hands_the_rest_on() {
        let answer: IpAddr = "192.0.2.9".parse().unwrap();
        let resolver = LegNames(Arc::new(Naming(Some(answer))));
        assert_eq!(
            resolver.resolve("router.test", 6881).await.unwrap(),
            Resolved::Addresses(vec![SocketAddr::new(answer, 6881)])
        );

        // Counted on this thread, the test's runtime's only one.
        let host_lookups =
            || weaver_tunnel::metrics::resolved_here(weaver_tunnel::metrics::Resolver::Host);
        let before = host_lookups();
        let resolver = LegNames(Arc::new(Naming(None)));
        assert_eq!(
            resolver.resolve("localhost", 6881).await.unwrap(),
            Resolved::AtExit
        );
        assert_eq!(host_lookups(), before);
    }

    #[test]
    fn a_ladder_client_needs_its_bridge() {
        assert!(tracker_client(&LegKind::Ladder, system_dialer(), None, None).is_err());
        assert!(tracker_client(&LegKind::System, system_dialer(), None, None).is_ok());
    }

    // A leg builds one client for each target and shape and hands it to
    // every request after: announces and web seed fetches to one host build
    // one each. Other checked addresses build another, and a session on a
    // new route, which opens a new leg, builds its own.
    #[test]
    fn a_leg_builds_each_client_once() {
        let leg = || {
            LegClients::new(
                || Ok(reqwest::Client::builder().no_proxy()),
                None,
                LegKind::System,
                system_dialer(),
            )
        };
        let clients = leg();
        let checked = [IpAddr::from([127, 0, 0, 1])];
        let target = || {
            Some(HttpTarget {
                host: "tracker.test",
                port: 6969,
                addrs: &checked,
            })
        };
        let announce = ClientShape::of(ClientUse::Tracker { title_case: false });
        for _ in 0..16 {
            clients.client(target(), &announce).unwrap();
            clients.client(target(), &ClientShape::FETCH).unwrap();
        }
        assert_eq!(clients.built(), 2);

        let moved = [IpAddr::from([127, 0, 0, 2])];
        let elsewhere = HttpTarget {
            host: "tracker.test",
            port: 6969,
            addrs: &moved,
        };
        clients.client(Some(elsewhere), &announce).unwrap();
        clients.client(Some(elsewhere), &announce).unwrap();
        assert_eq!(clients.built(), 3);

        let next = leg();
        next.client(target(), &announce).unwrap();
        assert_eq!(next.built(), 1);
        assert_eq!(clients.built(), 3);
    }

    // A web seed's client is its torrent's alone: a second ask for one
    // torrent's seed takes the client built for it, another torrent's seed
    // on the same host gets its own, so their requests never share a
    // connection.
    #[test]
    fn a_web_seed_client_is_its_torrents_alone() {
        let clients = LegClients::new(
            || Ok(reqwest::Client::builder().no_proxy()),
            None,
            LegKind::System,
            system_dialer(),
        );
        let checked = [IpAddr::from([127, 0, 0, 1])];
        let target = || {
            Some(HttpTarget {
                host: "seed.test",
                port: 80,
                addrs: &checked,
            })
        };
        let one = ClientShape::FETCH.for_torrent(weaver_torrent::core::Id20::new([1; 20]));
        let other = ClientShape::FETCH.for_torrent(weaver_torrent::core::Id20::new([2; 20]));
        clients.client(target(), &one).unwrap();
        clients.client(target(), &one).unwrap();
        assert_eq!(clients.built(), 1);
        clients.client(target(), &other).unwrap();
        assert_eq!(clients.built(), 2);
    }

    // Callers asking at once for one client get the one built for the
    // first of them.
    #[test]
    fn callers_asking_at_once_build_one_client() {
        let clients = LegClients::new(
            || Ok(reqwest::Client::builder().no_proxy()),
            None,
            LegKind::System,
            system_dialer(),
        );
        let checked = [IpAddr::from([127, 0, 0, 1])];
        let announce = ClientShape::of(ClientUse::Tracker { title_case: false });
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    clients
                        .client(
                            Some(HttpTarget {
                                host: "tracker.test",
                                port: 6969,
                                addrs: &checked,
                            }),
                            &announce,
                        )
                        .unwrap();
                });
            }
        });
        assert_eq!(clients.built(), 1);
    }

    // A queue's web seeds, one client per torrent past the most a leg
    // keeps, drop the client asked for longest ago, keep every other, and
    // leave the tracker's alone.
    #[test]
    fn web_seed_clients_never_push_out_the_trackers() {
        let clients = LegClients::new(
            || Ok(reqwest::Client::builder().no_proxy()),
            None,
            LegKind::System,
            system_dialer(),
        );
        let checked = [IpAddr::from([127, 0, 0, 1])];
        let target = |host| {
            Some(HttpTarget {
                host,
                port: 80,
                addrs: &checked,
            })
        };
        let announce = ClientShape::of(ClientUse::Tracker { title_case: false });
        let seed = |n: usize| {
            let mut hash = [0u8; 20];
            hash[..8].copy_from_slice(&(n as u64).to_be_bytes());
            ClientShape::FETCH.for_torrent(weaver_torrent::core::Id20::new(hash))
        };
        clients.client(target("tracker.test"), &announce).unwrap();
        for n in 1..=CLIENTS_KEPT {
            clients.client(target("seed.test"), &seed(n)).unwrap();
        }
        // The first web seed is asked for again, so the second is now the
        // one asked for longest ago.
        clients.client(target("seed.test"), &seed(1)).unwrap();
        assert_eq!(clients.built(), CLIENTS_KEPT + 1);
        clients
            .client(target("seed.test"), &seed(CLIENTS_KEPT + 1))
            .unwrap();
        let built = clients.built();
        assert_eq!(built, CLIENTS_KEPT + 2);

        // The tracker's client is still kept, and so is every web seed's but
        // the second's, the first's included.
        clients.client(target("tracker.test"), &announce).unwrap();
        for n in std::iter::once(1).chain(3..=CLIENTS_KEPT + 1) {
            clients.client(target("seed.test"), &seed(n)).unwrap();
            assert_eq!(clients.built(), built, "web seed {n}");
        }
        // The second was dropped, and is built again.
        clients.client(target("seed.test"), &seed(2)).unwrap();
        assert_eq!(clients.built(), built + 1);
    }

    // Two legs asked for the same target and shape each build their own
    // client, from one builder that counts what it is asked for: a client
    // built for one leg is never handed to the other.
    #[test]
    fn legs_never_share_a_client() {
        let builds = Arc::new(AtomicUsize::new(0));
        let leg = || {
            let builds = Arc::clone(&builds);
            LegClients::new(
                move || {
                    builds.fetch_add(1, Ordering::Relaxed);
                    Ok(reqwest::Client::builder().no_proxy())
                },
                None,
                LegKind::System,
                system_dialer(),
            )
        };
        let checked = [IpAddr::from([127, 0, 0, 1])];
        let target = || {
            Some(HttpTarget {
                host: "seed.test",
                port: 80,
                addrs: &checked,
            })
        };
        let last = leg();
        last.client(target(), &ClientShape::FETCH).unwrap();
        last.client(target(), &ClientShape::FETCH).unwrap();
        assert_eq!(builds.load(Ordering::Relaxed), 1);
        let next = leg();
        next.client(target(), &ClientShape::FETCH).unwrap();
        assert_eq!(builds.load(Ordering::Relaxed), 2);
        assert_eq!((last.built(), next.built()), (1, 1));
    }

    // A leg's client for a web seed's target dials the host at the checked
    // address without looking the name up, and hands a redirect back
    // instead of following it.
    #[tokio::test(start_paused = true)]
    async fn a_target_client_dials_the_checked_address_and_follows_nothing() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let served = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut buf = [0u8; 1024];
            while !head.ends_with(b"\r\n\r\n") {
                let read = stream.read(&mut buf).await.unwrap();
                assert!(read > 0, "the request ended early");
                head.extend_from_slice(&buf[..read]);
            }
            stream
                .write_all(
                    b"HTTP/1.1 302 Found\r\nLocation: http://elsewhere.test/\r\n\
                      Content-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
            String::from_utf8(head).unwrap()
        });

        // A direct leg's builder, kept off any proxy the host names.
        let clients = LegClients::new(
            || Ok(reqwest::Client::builder().no_proxy()),
            None,
            LegKind::System,
            system_dialer(),
        );
        let client = clients
            .client(
                Some(HttpTarget {
                    host: "seed.test",
                    port,
                    addrs: &[IpAddr::from([127, 0, 0, 1])],
                }),
                &ClientShape::FETCH,
            )
            .unwrap();
        let response = client
            .get(format!("http://seed.test:{port}/f"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::FOUND);
        let head = served.await.unwrap();
        assert!(head.starts_with("GET /f HTTP/1.1\r\n"), "{head}");
        assert!(
            head.to_ascii_lowercase()
                .contains(&format!("host: seed.test:{port}\r\n")),
            "{head}"
        );
    }

    // A leg's client with no target, the gateway's among them, looks no
    // name up: a URL naming a host fails before any lookup, of reqwest's own
    // resolver or the host's DNS, with the refusal and not a failed connect.
    #[tokio::test]
    async fn a_client_with_no_target_looks_no_name_up() {
        let port = 9;
        let clients = LegClients::new(
            || Ok(reqwest::Client::builder().no_proxy()),
            None,
            LegKind::System,
            system_dialer(),
        );
        // Counted on this thread, the test's runtime's only one.
        let host_lookups =
            || weaver_tunnel::metrics::resolved_here(weaver_tunnel::metrics::Resolver::Host);
        for shape in [ClientShape::FETCH, ClientShape::GATEWAY] {
            let before = host_lookups();
            let client = clients.client(None, &shape).unwrap();
            let error = client
                .get(format!("http://localhost:{port}/"))
                .send()
                .await
                .unwrap_err();
            let said = format!("{:?}", anyhow::Error::from(error));
            assert!(
                said.contains("a client with no target looks no name up"),
                "{said}"
            );
            assert_eq!(host_lookups(), before);
        }
    }

    // A leg whose WireGuard session has its torrent bytes full says it has
    // no TCP room, so peers connect over uTP; it has room again once the
    // tunnel frees a closed peer's socket. A leg on the kernel's sockets
    // holds no bytes and always has room.
    #[tokio::test]
    async fn a_leg_has_tcp_room_while_its_tcp_peer_share_does() {
        use weaver_tunnel::pipe::{
            PortForwarding, SessionSockets, SocketBudget, SocketClass, overhead_bytes, stream_bytes,
        };
        use weaver_tunnel::test_support::{
            TEST_PEER_ADDRESS, TEST_PEER_HTTP_PORT, WireGuardTestPeer,
        };
        let peer = WireGuardTestPeer::start().await;
        // Room for two peers on the sides: one alone, beside the idle
        // side's probe.
        let stream = stream_bytes(None);
        let tunnel = Arc::new(SessionSockets::new(
            SocketBudget {
                bytes: overhead_bytes(1420) + 3 * stream,
                reserve: stream,
                torrent_kept: 0,
                mtu: 1420,
            },
            Arc::new(crate::proxies::SplitDivider::InForce),
        ));
        let sockets = tunnel.clone();
        let hop = wireguard_hop(1, peer.client_spec("1"), None, PortForwarding::None);
        let hop = Arc::new(weaver_tunnel::pipe::SessionHop {
            sockets: sockets.clone(),
            ..Arc::into_inner(hop).unwrap()
        });
        let rung: Arc<dyn Dialer> = hop;
        let leg: Arc<dyn Dialer> = Arc::new(weaver_tunnel::pipe::Revocable::new(Arc::new(
            weaver_tunnel::pipe::Fallback::new(vec![rung]),
        )));
        let sockets = LegSockets::new(leg, &LegKind::Ladder);
        assert!(sockets.tcp_room().is_free());
        let address = SocketAddr::new(TEST_PEER_ADDRESS.into(), TEST_PEER_HTTP_PORT);
        let connected = sockets.connect_tcp(address).await.unwrap();
        assert!(!sockets.tcp_room().is_free());
        let Err(weaver_tunnel::pipe::Refused { freed, .. }) =
            tunnel.take(SocketClass::Torrent, stream)
        else {
            panic!("a full share handed out bytes");
        };
        let freed = freed.notify();
        let back = freed.notified();
        tokio::pin!(back);
        back.as_mut().enable();
        drop(connected);
        back.await;
        assert!(sockets.tcp_room().is_free());

        let kernel = LegSockets::new(loopback_egress(), &LegKind::Ladder);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(
                kernel
                    .connect_tcp(listener.local_addr().unwrap())
                    .await
                    .unwrap(),
            );
            assert!(kernel.tcp_room().is_free());
        }
    }

    // A leg refused TCP room only because usenet holds past what it is
    // given is handed the torrents' want for that room: the peer still dials
    // over uTP now, and while the want is held torrents press and usenet's
    // ask stands. A look that finds room leaves the want with its holder;
    // once torrents reach their own share a look hands out none, and the
    // press ends exactly when the holder drops its want.
    #[tokio::test]
    async fn a_leg_crowded_out_of_tcp_waits_for_the_room_and_still_dials_utp() {
        use weaver_torrent::network::TcpRoom;
        use weaver_tunnel::pipe::{
            PortForwarding, SessionSockets, SocketBudget, SocketClass, SocketPermit,
            overhead_bytes, stream_bytes,
        };
        use weaver_tunnel::test_support::WireGuardTestPeer;
        let peer = WireGuardTestPeer::start().await;
        let stream = stream_bytes(None);
        let tunnel = Arc::new(SessionSockets::new(
            SocketBudget {
                bytes: overhead_bytes(1420) + 21 * stream,
                reserve: stream,
                torrent_kept: 0,
                mtu: 1420,
            },
            Arc::new(crate::proxies::SplitDivider::Fixed(None)),
        ));
        let hop = wireguard_hop(1, peer.client_spec("1"), None, PortForwarding::None);
        let hop = Arc::new(weaver_tunnel::pipe::SessionHop {
            sockets: tunnel.clone(),
            ..Arc::into_inner(hop).unwrap()
        });
        let rung: Arc<dyn Dialer> = hop;
        let leg: Arc<dyn Dialer> = Arc::new(weaver_tunnel::pipe::Revocable::new(Arc::new(
            weaver_tunnel::pipe::Fallback::new(vec![rung]),
        )));
        let take = |class| tunnel.take(class, stream).ok().flatten();
        // Torrents hold 2 of the sides' 20; usenet and torrents then take
        // what their looks give them until the sides are full.
        let mut held: Vec<SocketPermit> = (0..2)
            .map(|_| take(SocketClass::Torrent).unwrap())
            .collect();
        let mut usenet = Vec::new();
        loop {
            let before = held.len() + usenet.len();
            while tunnel.has_room(SocketClass::Nntp, stream) {
                usenet.push(take(SocketClass::Nntp).unwrap());
            }
            while tunnel.has_room(SocketClass::Torrent, stream) {
                held.push(take(SocketClass::Torrent).unwrap());
            }
            if held.len() + usenet.len() == before {
                break;
            }
        }
        assert!(usenet.len() > 10, "usenet holds past its half");
        assert_eq!(tunnel.woken(), [false, false], "the looks woke nobody");

        let sockets = LegSockets::new(leg, &LegKind::Ladder);
        let want = sockets.tcp_room();
        assert!(
            matches!(want, TcpRoom::Crowded(_)),
            "the peer dials over uTP now"
        );
        assert!(tunnel.pressing(SocketClass::Torrent));
        assert_eq!(tunnel.woken(), [true, false], "usenet is woken");
        assert_eq!(tunnel.owed(SocketClass::Nntp), 7 * stream);
        assert!(tunnel.owes(SocketClass::Nntp));
        // Torrents grow into the room the division gave them, and the ask
        // stands while the want is held, asked once.
        while sockets.tcp_room().is_free() {
            held.push(take(SocketClass::Torrent).unwrap());
            assert!(tunnel.owes(SocketClass::Nntp), "the ask lapsed");
        }
        assert!(tunnel.pressing(SocketClass::Torrent));
        // Usenet gives back what it was asked.
        usenet.truncate(10);
        assert!(!tunnel.owes(SocketClass::Nntp));
        while sockets.tcp_room().is_free() {
            held.push(take(SocketClass::Torrent).unwrap());
        }
        assert_eq!(held.len(), 10, "torrents at their share");
        // At their own share a look hands out no want; the one held still
        // presses until its holder drops it.
        assert!(matches!(sockets.tcp_room(), TcpRoom::Full));
        assert!(tunnel.pressing(SocketClass::Torrent));
        drop(want);
        assert!(!tunnel.pressing(SocketClass::Torrent));
        assert_eq!(tunnel.woken(), [false, false], "woken once");
        assert_eq!(tunnel.owed(SocketClass::Nntp), 0);
        assert_eq!(usenet.len(), 10, "usenet at its share");
    }
}
