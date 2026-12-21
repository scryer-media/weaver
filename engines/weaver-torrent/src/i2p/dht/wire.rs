// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The two datagram ports a DHT node holds on its destination, as the
//! node sees them (i2p-www `docs/applications/bittorrent.html`, "DHT"):
//!
//! - the query port takes repliable datagrams (Datagram1, I2CP protocol 17)
//!   and every datagram the node sends leaves from it (i2psnark
//!   `sendMessage`, KRPC.java:1029-1030; i2pd `SendDatagram`,
//!   TorrentsDHT.cpp:850-880);
//! - the port after it takes raw datagrams (protocol 18): replies, errors
//!   and announces (KRPC.java:1610-1643; TorrentsTunnel.cpp:1237-1242).
//!
//! A query goes repliable to a node's query port; a reply, an error or an
//! announce goes raw to the port after it.

use std::sync::Arc;

use bytes::Bytes;
use weaver_tunnel::i2p::session::{Capabilities, DatagramKind, DatagramKinds, Origin, Sender};
use weaver_tunnel::i2p::{I2pDatagrams, I2pLeg, Peer};
use weaver_tunnel::pipe::DialError;

use crate::network::DestHash;

use super::id::QueryPort;

/// How a DHT datagram travels.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Carry {
    /// Datagram1, protocol 17: the sender's destination, signed. To and at
    /// a query port.
    Repliable,
    /// Protocol 18: no sender. To and at the port after a query port.
    Raw,
}

/// A datagram one of the node's ports took.
pub(crate) struct Inbound {
    /// For [`Carry::Repliable`], the signer's destination; for
    /// [`Carry::Raw`], the destination whose session carried it, or none
    /// when its session named no sender (i2psnark sends raw datagrams
    /// without its lease set).
    pub from: Origin,
    pub from_port: u16,
    pub carry: Carry,
    pub payload: Bytes,
}

// A datagram names no destination when written.
impl std::fmt::Debug for Inbound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inbound")
            .field("from_port", &self.from_port)
            .field("carry", &self.carry)
            .field("len", &self.payload.len())
            .finish_non_exhaustive()
    }
}

/// A node's bound pair of ports. Dropping it unbinds both.
#[async_trait::async_trait]
pub(crate) trait DhtPorts: Send + Sync {
    /// Queues `payload` from the query port to `to_port` on `to`. A
    /// datagram is not resent.
    fn send(
        &self,
        to: DestHash,
        to_port: u16,
        carry: Carry,
        payload: &[u8],
    ) -> Result<(), DialError>;
    /// The next datagram either port took. One reader at a time.
    async fn recv(&self) -> Result<Inbound, DialError>;
}

/// Where a node's ports come from: the route's I2P leg, as far as it
/// carries what the DHT needs.
#[async_trait::async_trait]
pub(crate) trait DhtDatagrams: Send + Sync {
    /// Whether the leg sends and takes both kinds the DHT needs. A leg
    /// that does not runs no DHT, and says nothing of it.
    fn carries(&self) -> bool;
    /// Binds `port` for repliable datagrams and the port after it for raw
    /// ones.
    async fn bind(&self, port: QueryPort) -> Result<Box<dyn DhtPorts>, DialError>;
}

/// The kinds the query port takes.
const QUERIES: DatagramKinds = DatagramKinds::NONE.with(DatagramKind::Datagram1);
/// The kinds the port after it takes.
const REPLIES: DatagramKinds = DatagramKinds::NONE.with(DatagramKind::Raw);

impl Carry {
    /// The kind of datagram it travels as.
    const fn kind(self) -> DatagramKind {
        match self {
            Self::Repliable => DatagramKind::Datagram1,
            Self::Raw => DatagramKind::Raw,
        }
    }

    const fn sender(self) -> Sender {
        match self {
            Self::Repliable => Sender::Repliable,
            Self::Raw => Sender::Raw,
        }
    }

    /// How a datagram of `kind` travels; none for a kind the DHT neither
    /// sends nor takes.
    const fn of(kind: DatagramKind) -> Option<Self> {
        match kind {
            DatagramKind::Datagram1 => Some(Self::Repliable),
            DatagramKind::Raw => Some(Self::Raw),
            DatagramKind::Datagram2 | DatagramKind::Datagram3 => None,
        }
    }
}

/// Whether a leg that can do `capabilities` carries a DHT: it sends and
/// takes both a query (Datagram1) and a reply (raw).
pub(crate) fn carries(capabilities: Capabilities) -> bool {
    [Carry::Repliable, Carry::Raw]
        .into_iter()
        .all(|carry| capabilities.sends.has(carry.kind()) && capabilities.takes.has(carry.kind()))
}

/// The route's I2P leg as a node's ports: the query port bound for
/// Datagram1 alone and the port after it for raw datagrams alone, as
/// i2psnark registers its two listeners (KRPC.java:629-630) and i2pd its
/// two receivers (TorrentsDHT.cpp).
pub(crate) struct LegDht {
    leg: Arc<dyn I2pLeg>,
}

impl LegDht {
    pub(crate) fn new(leg: Arc<dyn I2pLeg>) -> Self {
        Self { leg }
    }
}

#[async_trait::async_trait]
impl DhtDatagrams for LegDht {
    fn carries(&self) -> bool {
        carries(self.leg.capabilities())
    }

    async fn bind(&self, port: QueryPort) -> Result<Box<dyn DhtPorts>, DialError> {
        let queries = self.leg.bind_datagrams(port.get(), QUERIES).await?;
        let replies = self.leg.bind_datagrams(port.reply(), REPLIES).await?;
        Ok(Box::new(LegPorts { queries, replies }))
    }
}

// A node's two ports on the leg. Both are unbound when it is dropped.
struct LegPorts {
    queries: Box<dyn I2pDatagrams>,
    replies: Box<dyn I2pDatagrams>,
}

#[async_trait::async_trait]
impl DhtPorts for LegPorts {
    // Everything leaves from the query port, as both references send it:
    // a node answers to the port after the one a query came from.
    fn send(
        &self,
        to: DestHash,
        to_port: u16,
        carry: Carry,
        payload: &[u8],
    ) -> Result<(), DialError> {
        self.queries
            .send(Peer::Hash(to), to_port, carry.sender(), payload)
            .map(drop)
    }

    // Each port hands on only the kind it was bound for. A read of either
    // is dropped whole when the other comes first: neither takes a
    // datagram off its queue until it returns one.
    async fn recv(&self) -> Result<Inbound, DialError> {
        loop {
            let received = tokio::select! {
                received = self.queries.recv() => received?,
                received = self.replies.recv() => received?,
            };
            // A kind no port was bound for never comes; one that did would
            // be left unread.
            let Some(carry) = Carry::of(received.kind) else {
                continue;
            };
            return Ok(Inbound {
                from: received.peer,
                from_port: received.from_port,
                carry,
                payload: received.payload,
            });
        }
    }
}

#[cfg(test)]
mod tests;
