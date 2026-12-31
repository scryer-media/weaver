// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the I2P DHT node of a session's leg counted since it started.
//! Counts only: no node, destination, id or torrent is ever written.

use serde::Serialize;

use super::dht::DhtQuery;
use super::swarm::counted;

counted! {
    /// Why a datagram the I2P DHT node took was not acted on, a reply not
    /// sent, or a kept node not taken or kept.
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
        /// A kept node whose id is not one its destination and port may
        /// hold: refused at load, its row dropped.
        SavedUnbound => "saved_unbound",
        /// A kept row that did not decode: dropped.
        SavedUnreadable => "saved_unreadable",
        /// The kept nodes did not load: the node starts with none.
        LoadFailed => "load_failed",
        /// A save of the table did not complete: the next one carries it.
        SaveFailed => "save_failed",
    }
}

counted! {
    /// Why the I2P leg bound no ports for a DHT node, so none started.
    I2pDhtBindFailed {
        /// The leg's session is not up, still opening, or ended.
        NoSession => "no_session",
        /// The port drawn, or the one after it, is bound already.
        PortTaken => "port_taken",
        /// The router has no room for another port.
        Busy => "busy",
        /// The leg does not take a kind the DHT needs.
        Unsupported => "unsupported",
        /// The router failed otherwise.
        Router => "router",
        /// The route below the leg failed.
        Route => "route",
    }
}

/// The I2P DHT's counts at one moment: those of the node running now, all
/// zero while none runs, and the leg's binds that started none. Each array
/// is indexed by the enum named, in its order.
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
    /// The binds that started no node, by [`I2pDhtBindFailed`], since the
    /// leg's DHT was made.
    pub bind_failed: [u64; I2pDhtBindFailed::COUNT],
}
