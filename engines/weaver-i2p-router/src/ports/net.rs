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
    fn connect(&self, to: SocketAddr) -> BoxFuture<'_, io::Result<Routed<Stream>>>;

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
pub type MayOpen<T> = io::Result<Option<Routed<Box<T>>>>;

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
#[derive(Clone, Debug, PartialEq, Eq)]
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
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FamilyCaps {
    /// The largest UDP payload that fits one packet, after the route's own
    /// overhead. None: no UDP. The router decides whether it is enough.
    pub udp_payload_max: Option<u16>,
    /// The address and port others reach this router at, and how it is
    /// known. None: none can. The router publishes no other address.
    pub inbound: Option<(SocketAddr, AddressSource)>,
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
    /// loses no link. An error is final unless it was made by
    /// [`transient`](<dyn Listener>::transient): a final error means the
    /// listener is done (its route was revoked or it was closed), and the
    /// router drops it and asks for another. A transient error (a socket
    /// limit, or a failure of one arriving connection) leaves the listener
    /// in place, and the router waits before it accepts again.
    fn accept(&self) -> BoxFuture<'_, io::Result<(Stream, SocketAddr)>>;
}

impl dyn Listener {
    /// Wraps an accept failure that leaves the listener usable.
    pub fn transient(cause: io::Error) -> io::Error {
        io::Error::new(cause.kind(), Transient(cause))
    }

    /// Whether `error` came from [`transient`](<dyn Listener>::transient).
    pub fn is_transient(error: &io::Error) -> bool {
        error.get_ref().is_some_and(|e| e.is::<Transient>())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("accept failed, listener kept: {0}")]
struct Transient(io::Error);

/// What a failed [`Listener::accept`] means for the listener.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AcceptFailure {
    /// The listener is done; drop it and bind another.
    Final,
    /// Keep the listener and accept again after a pause.
    Transient,
}

impl AcceptFailure {
    pub(crate) fn of(error: &io::Error) -> Self {
        if <dyn Listener>::is_transient(error) {
            Self::Transient
        } else {
            Self::Final
        }
    }
}

/// A UDP socket, polled by the router's one task, a batch at a time.
pub trait Datagrams: Send + Sync + 'static {
    /// Sends from the front of `batch` and says how many went, at least one
    /// when ready. A datagram the destination refused counts as sent: UDP
    /// promises nothing. An error is the socket's own, and final.
    fn poll_send(&self, cx: &mut Context<'_>, batch: &[Outgoing<'_>]) -> Poll<io::Result<usize>>;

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
#[derive(Clone, Copy, Debug)]
pub struct Outgoing<'a> {
    pub to: SocketAddr,
    pub payload: &'a [u8],
}

/// A datagram received: its length in its buffer, and where it came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Received {
    pub len: usize,
    pub from: SocketAddr,
}
