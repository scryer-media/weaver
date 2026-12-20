// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the I2P DHT node of a session's leg counted since it started.
//! Counts only: no node, destination, id or torrent is ever written.

use serde::Serialize;

use super::dht::DhtQuery;
use super::swarm::counted;

counted! {
    /// Why a datagram the I2P DHT node took was not acted on, or a reply
    /// not sent.
    I2pDhtDropped {
        /// Its sender sent too many within the window, or is blocked.
        Limited => "limited",
        /// Not a KRPC message within the bounds.
        Unreadable => "unreadable",
        /// A query other than an announce that came raw.
        RawQuery => "raw_query",
        /// A reply or error that came repliable to the query port.
        RepliableReply => "repliable_reply",
        /// A query whose sender's id is not one its destination and port
        /// may hold.
        Unbound => "unbound",
        /// A reply or error to no query waiting.
        Unmatched => "unmatched",
        /// A reply whose id is not one the node asked may hold.
        WrongNode => "wrong_node",
        /// An announce whose token is not one we handed that node, or is
        /// past its lifetime.
        UnknownToken => "unknown_token",
        /// More datagrams waited than the node reads behind.
        Backlog => "backlog",
        /// A reply not sent: the reply budget was spent.
        Quota => "quota",
        /// A query or reply not sent, or an explore not begun: the
        /// system's random source failed.
        Random => "random",
        /// A query or reply not sent: each draw allowed gave a transaction
        /// id or token already in use.
        Taken => "taken",
    }
}

/// The I2P DHT node's counts at one moment. Each array is indexed by the
/// enum named, in its order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct I2pDhtSnapshot {
    /// Nodes in its routing table.
    pub nodes: u64,
    /// The queries it sent, by [`DhtQuery`].
    pub sent: [u64; DhtQuery::COUNT],
    /// The queries it sent that were answered, by [`DhtQuery`].
    pub answered: [u64; DhtQuery::COUNT],
    /// The queries other nodes asked it, by [`DhtQuery`].
    pub received: [u64; DhtQuery::COUNT],
    /// The datagrams not acted on and replies not sent, by
    /// [`I2pDhtDropped`].
    pub dropped: [u64; I2pDhtDropped::COUNT],
    /// Lookups begun for torrents.
    pub lookups: u64,
    /// The peers its lookups found.
    pub peers_found: u64,
}
