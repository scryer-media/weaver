// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use tokio::sync::watch;
use weaver_i2p_proto::session::{
    Caller, Capabilities, DatagramKind, DatagramKinds, Fault, FirstBytes, Received, Sender,
    Unsupported,
};

use super::{DestHash, Destination, I2pTunnelProvider, SessionState};
use crate::{
    TunnelError,
    pipe::{DialError, Dialed, DialedStream, Inbound, InboundListener},
};

/// The far end of a stream an I2P leg opens.
#[derive(Clone, Copy)]
pub enum Peer<'a> {
    /// The destination whose hash this is.
    Hash(DestHash),
    /// This whole destination.
    Destination(&'a Destination),
    /// The destination the router finds for this name, an I2P host or a
    /// `.b32.i2p` name, checked by
    /// [`weaver_i2p_proto::session::check_name`] before it is looked up.
    Name(&'a str),
}

impl<'a> Peer<'a> {
    /// The peer `host` names: the destination whose hash a `.b32.i2p`
    /// name is, else the name, for the router to find.
    pub fn of_host(host: &'a str) -> Self {
        match super::hash_of_b32_host(host) {
            Some(hash) => Self::Hash(hash),
            None => Self::Name(host),
        }
    }
    // The peer, with a name refused here as the router would refuse it,
    // before anything is asked of the session.
    pub(crate) fn checked(self) -> Result<Self, DialError> {
        if let Self::Name(name) = self {
            weaver_i2p_proto::session::check_name(name)
                .map_err(|fault| DialError::I2p(weaver_i2p_proto::session::Fault::Name(fault)))?;
        }
        Ok(self)
    }
}

// A stream a tunnel is asked for by host and opens through its leg: the
// leg's failure is carried whole, never as a dial the tunnel refused.
pub(crate) fn opened_by_host(error: DialError) -> TunnelError {
    crate::HopFault::Dial(Box::new(error)).engine()
}

// A peer is never written: a log names its kind.
impl std::fmt::Debug for Peer<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Hash(_) => "Peer::Hash(..)",
            Self::Destination(_) => "Peer::Destination(..)",
            Self::Name(_) => "Peer::Name(..)",
        })
    }
}

/// An I2P leg as its consumer holds it: streams opened to a peer, and the
/// session's own destination listened on. Each layer of a route between
/// the consumer and the leg hands on its own handle, so what the handle
/// opens is the route's as a dialled stream is: counted where the route
/// counts it, and ended when the route lets the leg go.
///
/// A failure the router answered is [`DialError::I2p`], with its cause; a
/// failure of the route on the way to the router is the route's own.
///
/// A destination and a hash name only I2P, so they are handed to the router
/// as they are; neither is a name the route resolves.
#[async_trait::async_trait]
pub trait I2pLeg: Send + Sync {
    /// Where the session stands, as it changes.
    fn session_state(&self) -> watch::Receiver<SessionState>;
    /// What the session can do beyond streams.
    fn capabilities(&self) -> Capabilities;
    /// Opens a stream to `peer` at `port`, for `caller`, that sends `first`
    /// before anything else: in its first packet where the router allows,
    /// so a peer that reads it before answering has it at once.
    async fn open(
        &self,
        peer: Peer<'_>,
        port: u16,
        caller: Caller,
        first: FirstBytes<'_>,
    ) -> Result<Dialed, DialError>;
    /// Listens at the session's destination. Each accepted stream comes with
    /// the hash of the peer's destination.
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError>;
    /// Binds `port` of the session's destination for datagrams of the
    /// kinds in `takes`: the port receives no other kind. A UDP tracker's
    /// port takes raw datagrams; a DHT node's query port takes Datagram1
    /// and the port after it raw. A kind the leg does not receive is
    /// refused as [`Unsupported::Datagrams`] of that kind.
    async fn bind_datagrams(
        &self,
        port: u16,
        takes: DatagramKinds,
    ) -> Result<Box<dyn I2pDatagrams>, DialError>;
}

/// A port of the session's destination, bound for datagrams: it sends
/// any kind in the leg's [`Capabilities::sends`] and takes the kinds it
/// was bound for. Dropping
/// it unbinds the port. What it sends and takes is the route's, as an
/// opened stream is.
#[async_trait::async_trait]
pub trait I2pDatagrams: Send + Sync {
    /// The port it is bound at, the from-port of what it sends.
    fn port(&self) -> u16;
    /// Queues `payload` to `to_port` on `peer`, as `sender` names us, and
    /// says which destination it goes to. A datagram is not resent.
    fn send(
        &self,
        peer: Peer<'_>,
        to_port: u16,
        sender: Sender,
        payload: &[u8],
    ) -> Result<DestHash, DialError>;
    /// The next datagram sent to this port, of a kind it was bound for.
    /// One reader at a time.
    async fn recv(&self) -> Result<Received, DialError>;
}

/// What a leg that carries no datagrams answers a bind.
pub fn unsupported_datagrams() -> DialError {
    unsupported_kind(DatagramKind::Raw)
}

/// What a leg answers a bind for `kind`, which it does not receive.
pub fn unsupported_kind(kind: DatagramKind) -> DialError {
    DialError::I2p(Fault::Unsupported(Unsupported::Datagrams(kind)))
}

// A bare provider has no hop: what it opens is its own, and a failure is
// the router's answer or the route's below the bridge.
#[async_trait::async_trait]
impl I2pLeg for I2pTunnelProvider {
    fn session_state(&self) -> watch::Receiver<SessionState> {
        I2pTunnelProvider::session_state(self)
    }
    // A SAM session here is opened STYLE=STREAM and lists no datagram
    // kind. SAM 3.2 could carry raw and repliable datagrams with ports and
    // a protocol number (RAW and DATAGRAM subsessions of a PRIMARY session,
    // RAW SEND PROTOCOL, RAW RECEIVED PROTOCOL), but i2pd's bridge lacks
    // most of 3.2, and the I2P DHT runs on the built-in router alone.
    fn capabilities(&self) -> Capabilities {
        Capabilities::default()
    }
    // A SAM bridge shares its opens as it does; it is not told the caller.
    // SAM has no way to put bytes in the SYN: `first` is the stream's first
    // write once it is connected.
    async fn open(
        &self,
        peer: Peer<'_>,
        port: u16,
        _: Caller,
        first: FirstBytes<'_>,
    ) -> Result<Dialed, DialError> {
        let mut stream = self.open_stream(peer, port).await?;
        if !first.is_empty() {
            tokio::io::AsyncWriteExt::write_all(&mut stream, first.bytes())
                .await
                .map_err(DialError::Destination)?;
        }
        let read_mark = stream.read_mark();
        Ok(Dialed {
            stream: DialedStream::Tunnel(Box::new(stream)),
            outcome: Default::default(),
            path: Default::default(),
            peer: None,
            source: None,
            setup: None,
            read_mark,
        })
    }
    async fn listen(&self) -> Result<Box<dyn InboundListener>, TunnelError> {
        Inbound::listen(self, 0, false).await
    }
    // A SAM session here is opened for streams alone: the first kind asked
    // for is refused by name.
    async fn bind_datagrams(
        &self,
        _port: u16,
        takes: DatagramKinds,
    ) -> Result<Box<dyn I2pDatagrams>, DialError> {
        Err(takes
            .beyond(DatagramKinds::NONE)
            .map_or_else(unsupported_datagrams, unsupported_kind))
    }
}
