// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A node's id, bound to the destination and query port it answers on,
//! and the 54-byte compact form a node travels in (i2p-www
//! `docs/applications/bittorrent.html`, "DHT").
//!
//! The id's first four bytes are the destination hash's; the next two are
//! the hash's XOR the query port, big-endian; the last fourteen are random
//! (i2psnark `NodeInfo.generateNID`/`verify`, NodeInfo.java:150-172; i2pd
//! `Node::VerifyID` and the `TorrentsDHT` constructor,
//! TorrentsDHT.cpp:42-45,369-372).

use std::fmt;
use std::num::NonZeroU16;

use crate::network::DestHash;
use crate::tracker::tracker_comms_udp::{Random, RandomFailed};

/// The length of a node id.
pub(crate) const ID_LEN: usize = 20;

/// The length of a compact node: id, destination hash, query port
/// (NodeInfo.java:34; i2pd `NodeInfo`, TorrentsDHT.cpp:25-40).
pub(crate) const COMPACT_NODE_LEN: usize = ID_LEN + 32 + 2;

/// A node's id. It names a party on I2P as much as its destination does,
/// so it is never written.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct NodeId([u8; ID_LEN]);

impl fmt::Debug for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NodeId(..)")
    }
}

impl NodeId {
    pub(crate) const fn new(bytes: [u8; ID_LEN]) -> Self {
        Self(bytes)
    }

    pub(crate) const fn as_bytes(&self) -> &[u8; ID_LEN] {
        &self.0
    }

    /// An id for `hash` answering on `port`, its last fourteen bytes drawn
    /// from `random`.
    pub(crate) fn generate(
        hash: &DestHash,
        port: QueryPort,
        random: &Random,
    ) -> Result<Self, RandomFailed> {
        let mut id = [0; ID_LEN];
        id[..6].copy_from_slice(&hash.as_bytes()[..6]);
        let [high, low] = port.get().to_be_bytes();
        id[4] ^= high;
        id[5] ^= low;
        super::draw::fill(random, &mut id[6..])?;
        Ok(Self(id))
    }

    /// Whether this id is the one `hash` answering on `port` may hold.
    pub(crate) fn binds(&self, hash: &DestHash, port: QueryPort) -> bool {
        let hash = hash.as_bytes();
        let [high, low] = port.get().to_be_bytes();
        self.0[..4] == hash[..4] && self.0[4] ^ high == hash[4] && self.0[5] ^ low == hash[5]
    }
}

/// The port a node takes queries on. Its replies, and announces to it, go
/// to the port after it, so the last port is not one (NodeInfo.java:92,133
/// refuses 0 and 65535; i2psnark `PeerCoordinator.gotPort` pings only
/// below 65535, PeerCoordinator.java:1708-1716).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct QueryPort(u16);

impl QueryPort {
    pub(crate) const fn new(port: u16) -> Option<Self> {
        match port {
            0 | u16::MAX => None,
            port => Some(Self(port)),
        }
    }

    /// The first port [`Self::drawn`] draws, and how many from it: i2psnark's
    /// range, 6891 to 65524 (`TrackerClient.PORT + 10` up, KRPC.java:185).
    const FIRST_DRAWN: u16 = 6891;
    const PORTS_DRAWN: NonZeroU16 = NonZeroU16::new(65524 - Self::FIRST_DRAWN + 1).unwrap();

    /// A port for a node of ours, drawn from `random`.
    pub(crate) fn drawn(random: &Random) -> Result<Self, RandomFailed> {
        let drawn = super::draw::below(random, Self::PORTS_DRAWN.into())?;
        // Below a `u16`, and the last port drawn is under 65535.
        u16::try_from(drawn)
            .ok()
            .and_then(|drawn| Self::FIRST_DRAWN.checked_add(drawn))
            .map(Self)
            .ok_or(RandomFailed)
    }

    pub(crate) const fn get(self) -> u16 {
        self.0
    }

    /// The port replies and announces go to.
    pub(crate) const fn reply(self) -> u16 {
        self.0 + 1
    }
}

/// A node as it travels: its id, its destination's hash, its query port.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct CompactNode {
    pub id: NodeId,
    pub hash: DestHash,
    pub port: QueryPort,
}

/// Why a compact node was not taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum NodeFault {
    /// Its port is 0 or 65535.
    Port,
    /// Its id is not one its destination and port may hold.
    Unbound,
}

impl CompactNode {
    /// The node in `bytes`, taken only when its id binds its destination
    /// and port.
    pub(crate) fn parse(bytes: &[u8; COMPACT_NODE_LEN]) -> Result<Self, NodeFault> {
        let (id, rest) = bytes.split_at(ID_LEN);
        let (hash, port) = rest.split_at(32);
        let mut id_bytes = [0; ID_LEN];
        id_bytes.copy_from_slice(id);
        let mut hash_bytes = [0; 32];
        hash_bytes.copy_from_slice(hash);
        let port = QueryPort::new(u16::from_be_bytes([port[0], port[1]])).ok_or(NodeFault::Port)?;
        let node = Self {
            id: NodeId(id_bytes),
            hash: DestHash::new(hash_bytes),
            port,
        };
        if !node.id.binds(&node.hash, node.port) {
            return Err(NodeFault::Unbound);
        }
        Ok(node)
    }

    pub(crate) fn write(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.id.0);
        out.extend_from_slice(self.hash.as_bytes());
        out.extend_from_slice(&self.port.get().to_be_bytes());
    }
}

/// Nodes for tests, their ids binding their destinations.
#[cfg(test)]
pub(crate) mod testing {
    use super::*;

    /// The node holding `id` at `port`; its destination hash is the one
    /// the id binds, the rest of it `fill`.
    pub(crate) fn node_with_id(id: [u8; ID_LEN], port: u16, fill: u8) -> CompactNode {
        let port = QueryPort::new(port).unwrap();
        let mut hash = [fill; 32];
        hash[..4].copy_from_slice(&id[..4]);
        let [high, low] = port.get().to_be_bytes();
        hash[4] = id[4] ^ high;
        hash[5] = id[5] ^ low;
        let node = CompactNode {
            id: NodeId(id),
            hash: DestHash::new(hash),
            port,
        };
        assert!(node.id.binds(&node.hash, node.port));
        node
    }
}
