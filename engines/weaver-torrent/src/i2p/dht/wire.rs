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

use bytes::Bytes;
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
    /// [`Carry::Raw`], the destination whose session carried it.
    pub from: DestHash,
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
