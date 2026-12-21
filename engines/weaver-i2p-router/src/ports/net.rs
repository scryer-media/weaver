// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Sockets for links.

use std::{
    fmt, io,
    net::SocketAddr,
    task::{Context, Poll},
};

use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::watch,
};

use super::BoxFuture;

/// Sockets on the route beneath the I2P hop.
///
/// - Every socket is on that route and no other. While the route is down or
///   disabled each call fails; none falls back to the host's own connection.
/// - The implementation refuses an address that is not publicly routable
///   (loopback, private, link-local, multicast, unspecified, documentation)
///   and port 0, wherever the router learned it. A test network that allows
///   them is its own implementation, which no production build can select.
/// - A route change raises the [`Generation`] and ends every socket opened
///   under the one before.
pub trait RouterNet: Send + Sync + 'static {
    /// A TCP link out.
    fn connect(&self, to: SocketAddr) -> BoxFuture<'_, Result<Routed<Stream>, RouteFault>>;

    /// Where other routers' TCP links arrive; None on a route that cannot
    /// accept.
    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>>;

    /// A UDP socket of `family`; None on a route that carries no UDP for it.
    fn udp(&self, family: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>>;

    /// Set the identity's retained direct port before the first bind.
    /// Forwarded ports are always selected by their own route provider.
    fn retain_port(&self, _port: u16) {}

    /// Pending relay discovery is operator demand even before publication.
    fn discovering_endpoint(&self) -> bool {
        false
    }

    /// A completed three-party peer test is evidence only. The provider
    /// decides whether to start a new generation with this endpoint.
    fn verified_endpoint(&self, _endpoint: SocketAddr) {}

    /// What the route can do now, and as it changes.
    fn capabilities(&self) -> watch::Receiver<Capabilities>;
}

/// A socket the route opened, None when it carries none of the kind.
pub type MayOpen<T> = Result<Option<Routed<Box<T>>>, RouteFault>;

/// Why the route below the router opened no socket, or ended one, by
/// cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, thiserror::Error)]
pub enum RouteFault {
    /// The route is down, disabled or changed, or the random source failed.
    #[error("the route is down")]
    Down,
    /// The address is not one the route dials: its family is off, or it is
    /// not public.
    #[error("the address is not one the route dials")]
    Refused,
    /// The route's socket limit for the router is reached.
    #[error("the router's socket limit is reached")]
    Ledger,
    /// The route's legs or tunnel are full.
    #[error("the route is at capacity")]
    Capacity,
    /// The route has no path that carries the socket now.
    #[error("the route has no path now")]
    NoPath,
    /// The host's own egress could not bind or connect.
    #[error("the route's egress failed")]
    Egress,
    /// A proxy or tunnel on the route could not be reached or kept.
    #[error("a proxy on the route failed")]
    Proxy,
    /// A proxy or tunnel on the route refused: its configuration,
    /// credentials or host key.
    #[error("a proxy on the route refused")]
    ProxyRefused,
    /// The far end refused the connection.
    #[error("the peer refused the connection")]
    PeerRefused,
    /// The far end could not be reached.
    #[error("the peer could not be reached")]
    PeerUnreachable,
    /// The dial ran out of time.
    #[error("the dial timed out")]
    TimedOut,
    /// The route already holds a socket of this kind for the router.
    #[error("the route already holds this socket")]
    InUse,
    /// The route publishes inbound addresses on both families; the router
    /// listens on one.
    #[error("the route publishes more than one inbound address")]
    Inbound,
    /// The route bound another port or family than the one it publishes.
    #[error("the route bound another address")]
    Unbound,
}

/// Which state of the route something was opened or fetched under. The
/// router drops a result whose generation is not the current one, so work
/// begun on an old route never revives on a new one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Generation(pub u64);

/// `value`, and the route generation it belongs to.
#[derive(Clone, Copy, Debug)]
pub struct Routed<T> {
    pub generation: Generation,
    pub value: T,
}

/// Which route this is, the same across restarts for the same route. The
/// router compares it with the one its identity was made on and starts with
/// a new identity when they differ.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct RouteKey(pub [u8; 32]);

impl fmt::Debug for RouteKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RouteKey(..)")
    }
}

/// What a route carries. A change is published before a socket of the new
/// generation is handed out.
#[derive(Clone, PartialEq, Eq)]
pub struct Capabilities {
    pub generation: Generation,
    /// None while the route is down or disabled; the families are then None
    /// too.
    pub route: Option<RouteKey>,
    /// None when the route carries no IPv4, or the operator turned it off.
    pub ipv4: Option<FamilyCaps>,
    /// None when the route carries no IPv6, or the operator turned it off.
    pub ipv6: Option<FamilyCaps>,
}

// Addresses and interface names are never written: `RouteKey` and
// `FamilyCaps` print none.
impl fmt::Debug for Capabilities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Capabilities")
            .field("generation", &self.generation)
            .field("route", &self.route)
            .field("ipv4", &self.ipv4)
            .field("ipv6", &self.ipv6)
            .finish()
    }
}

impl Capabilities {
    pub(crate) fn permits(&self, generation: Generation, key: Option<RouteKey>) -> bool {
        self.generation == generation
            && self
                .route
                .is_some_and(|route| key.is_none_or(|k| k == route))
    }

    pub(crate) fn current(
        caps: &tokio::sync::watch::Receiver<Self>,
        generation: Generation,
        key: Option<RouteKey>,
    ) -> bool {
        caps.borrow().permits(generation, key) && caps.has_changed().is_ok()
    }

    pub fn family(&self, family: Family) -> Option<&FamilyCaps> {
        match family {
            Family::V4 => self.ipv4.as_ref(),
            Family::V6 => self.ipv6.as_ref(),
        }
    }
}

/// What a route carries for one address family. Connecting out over TCP is
/// given.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct FamilyCaps {
    /// The largest UDP payload that fits one packet, after the route's own
    /// overhead. None: no UDP. The router decides whether it is enough.
    pub udp_payload_max: Option<u16>,
    /// The address and port others reach this router at, and how it is
    /// known. None: none can. The router publishes no other address.
    pub inbound: Option<(SocketAddr, AddressSource)>,
    /// The host interface whose MTU sets `udp_payload_max`, when the route
    /// leaves through the host's own interfaces. None on a tunnel or a
    /// proxy, or when no interface gave evidence.
    pub interface: Option<String>,
}

// The inbound address and the interface name are never written: only how
// the address is known, and whether an interface gave evidence.
impl fmt::Debug for FamilyCaps {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FamilyCaps")
            .field("udp_payload_max", &self.udp_payload_max)
            .field("inbound", &self.inbound.map(|(_, source)| source))
            .field("interface", &self.interface.is_some())
            .finish()
    }
}

/// How an inbound address is known.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AddressSource {
    /// The route's provider forwards the port.
    Forwarded,
    /// The operator configured it.
    Configured,
    /// Other hosts reported it.
    Observed,
}

/// An address family.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Family {
    V4,
    V6,
}

impl Family {
    pub fn of(addr: &SocketAddr) -> Self {
        match addr {
            SocketAddr::V4(_) => Self::V4,
            SocketAddr::V6(_) => Self::V6,
        }
    }
}

/// A TCP link's bytes.
pub type Stream = Box<dyn ByteStream>;

/// Both directions of a byte stream.
pub trait ByteStream: AsyncRead + AsyncWrite + Send + Sync + Unpin + 'static {}

impl<T: AsyncRead + AsyncWrite + Send + Sync + Unpin + 'static> ByteStream for T {}

/// Where TCP links arrive. Dropping it stops listening.
pub trait Listener: Send + Sync + 'static {
    /// The next link, and the address it came from. Dropping the future
    /// loses no link. On [`AcceptError::Final`] the router drops the
    /// listener and asks for another; on [`AcceptError::Transient`] it keeps
    /// the listener and waits before it accepts again; on
    /// [`AcceptError::Again`] it accepts the next arrival at once. On
    /// [`AcceptError::Route`] it keeps the listener and waits when the route
    /// is full ([`RouteFault::Ledger`], [`RouteFault::Capacity`]) and drops
    /// it for every other cause.
    fn accept(&self) -> BoxFuture<'_, Result<(Stream, SocketAddr), AcceptError>>;
}

/// Why [`Listener::accept`] produced no link.
#[derive(Debug, thiserror::Error)]
pub enum AcceptError {
    /// The listener is done: its route was revoked, it was closed, or its
    /// socket failed.
    #[error("listener closed: {0}")]
    Final(io::Error),
    /// The listener still works, but a socket, buffer or memory limit was
    /// reached.
    #[error("accept failed, listener kept: {0}")]
    Transient(io::Error),
    /// One arrival failed and left the backlog with the failed call; the
    /// next one is accepted at once.
    #[error("arrival failed: {0}")]
    Again(io::Error),
    /// The route below the listener refused the arrival or ended it.
    #[error("the route ended the arrival: {0}")]
    Route(RouteFault),
}

impl AcceptError {
    /// Classifies a failure of the socket's own accept by its kind. An
    /// arrival that the peer aborted or reset, or an interrupted or
    /// would-block accept, is [`AcceptError::Again`]: a peer cannot pause
    /// accepting by resetting after its SYN. Exhausted descriptors, buffers
    /// or memory are [`AcceptError::Transient`]. Every other failure ends
    /// the listener.
    pub fn classify(error: io::Error) -> Self {
        if Self::per_arrival(&error) {
            Self::Again(error)
        } else if Self::exhausted(&error) {
            Self::Transient(error)
        } else {
            Self::Final(error)
        }
    }

    /// One arrival failed: the peer aborted or reset it, or the accept was
    /// interrupted or found nothing ready.
    fn per_arrival(error: &io::Error) -> bool {
        use io::ErrorKind::*;
        matches!(
            error.kind(),
            ConnectionAborted | ConnectionReset | Interrupted | WouldBlock
        )
    }

    /// The host is out of descriptors, buffers or memory.
    fn exhausted(error: &io::Error) -> bool {
        error.kind() == io::ErrorKind::OutOfMemory || error.raw_os_error().is_some_and(exhausted)
    }
}

/// Out of descriptors (EMFILE, ENFILE), buffers (ENOBUFS) or memory
/// (ENOMEM), as the host numbers them.
fn exhausted(code: i32) -> bool {
    // WSAEMFILE, WSAENOBUFS, ERROR_NOT_ENOUGH_MEMORY, ERROR_OUTOFMEMORY.
    #[cfg(windows)]
    const CODES: &[i32] = &[10024, 10055, 8, 14];
    #[cfg(any(target_os = "linux", target_os = "android"))]
    const CODES: &[i32] = &[24, 23, 105, 12];
    #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
    const CODES: &[i32] = &[24, 23, 55, 12];
    #[cfg(not(any(unix, windows)))]
    const CODES: &[i32] = &[];
    CODES.contains(&code)
}

/// Why a send through [`Datagrams`] ended.
#[derive(Debug, thiserror::Error)]
pub enum SendError {
    /// The OS refused `batch[sent]` as larger than its path allows. The
    /// `sent` datagrams before it went; that one is dropped, and the socket
    /// stays usable.
    #[error("datagram larger than its path allows")]
    Oversize { sent: usize },
    /// The socket's own error, and final.
    #[error("datagram socket failed")]
    Socket(#[source] io::Error),
}

impl SendError {
    /// Whether the OS refused a datagram as larger than its path allows
    /// (EMSGSIZE, WSAEMSGSIZE), as the host numbers it.
    pub fn too_large(error: &io::Error) -> bool {
        #[cfg(windows)]
        const CODE: Option<i32> = Some(10040);
        #[cfg(any(target_os = "linux", target_os = "android"))]
        const CODE: Option<i32> = Some(90);
        #[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
        const CODE: Option<i32> = Some(40);
        #[cfg(not(any(unix, windows)))]
        const CODE: Option<i32> = None;
        CODE.is_some() && error.raw_os_error() == CODE
    }
}

impl From<io::Error> for SendError {
    fn from(error: io::Error) -> Self {
        Self::Socket(error)
    }
}

impl From<io::ErrorKind> for SendError {
    fn from(kind: io::ErrorKind) -> Self {
        Self::Socket(kind.into())
    }
}

/// A UDP socket, polled by the router's one task, a batch at a time.
pub trait Datagrams: Send + Sync + 'static {
    /// Sends from the front of `batch` and says how many went, at least one
    /// when ready. A datagram the destination refused counts as sent: UDP
    /// promises nothing. A datagram the OS refused as too large ends the
    /// call with [`SendError::Oversize`], and the socket stays usable.
    /// Any other error is the socket's own, and final.
    fn poll_send(
        &self,
        cx: &mut Context<'_>,
        batch: &[Outgoing<'_>],
    ) -> Poll<Result<usize, SendError>>;

    /// Fills `into` from the front, one datagram a buffer, writes what each
    /// holds to the same place in `received`, and says how many, at least
    /// one when ready. The shorter slice bounds the batch. A datagram longer
    /// than its buffer is dropped, never cut. An error is the socket's own,
    /// and final.
    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        into: &mut [&mut [u8]],
        received: &mut [Received],
    ) -> Poll<io::Result<usize>>;
}

/// A datagram to send.
#[derive(Clone, Copy)]
pub struct Outgoing<'a> {
    pub to: SocketAddr,
    pub payload: &'a [u8],
}

// The peer's address is never written.
impl fmt::Debug for Outgoing<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Outgoing")
            .field("len", &self.payload.len())
            .finish_non_exhaustive()
    }
}

/// A datagram received: its length in its buffer, and where it came from.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Received {
    pub len: usize,
    pub from: SocketAddr,
}

// The peer's address is never written.
impl fmt::Debug for Received {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Received")
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}
