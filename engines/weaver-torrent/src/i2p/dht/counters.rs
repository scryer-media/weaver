// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a DHT node counts. Counts only: no node, destination or id is
//! ever written.

use std::sync::atomic::{AtomicU64, Ordering};

use super::draw::Undrawn;

/// A query's method.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Method {
    Ping,
    FindNode,
    GetPeers,
    AnnouncePeer,
}

impl Method {
    pub(crate) const ALL: [Self; 4] = [
        Self::Ping,
        Self::FindNode,
        Self::GetPeers,
        Self::AnnouncePeer,
    ];

    const fn index(self) -> usize {
        match self {
            Self::Ping => 0,
            Self::FindNode => 1,
            Self::GetPeers => 2,
            Self::AnnouncePeer => 3,
        }
    }
}

/// Why a datagram a node took was not acted on, or a reply not sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Dropped {
    /// Its sender sent too many within the window, or is blocked.
    Limited,
    /// Not a KRPC message within the bounds.
    Unreadable,
    /// A query other than an announce that came raw.
    RawQuery,
    /// A reply or error that came repliable to the query port.
    RepliableReply,
    /// A query whose sender's id is not one its destination and port may
    /// hold.
    Unbound,
    /// A reply or error to no query waiting.
    Unmatched,
    /// A reply whose id is not one the node asked may hold.
    WrongNode,
    /// An announce whose token is not one we handed that node, or is past
    /// its lifetime.
    UnknownToken,
    /// More datagrams waited than the node reads behind.
    Backlog,
    /// A reply not sent: the reply budget was spent.
    Quota,
    /// A query or reply not sent, or an explore not begun: the system's
    /// random source failed.
    Random,
    /// A query or reply not sent: each draw allowed gave a transaction id
    /// or token already in use.
    Taken,
}

impl From<Undrawn> for Dropped {
    fn from(cause: Undrawn) -> Self {
        match cause {
            Undrawn::Random => Self::Random,
            Undrawn::Taken => Self::Taken,
        }
    }
}

impl Dropped {
    pub(crate) const ALL: [Self; 12] = [
        Self::Limited,
        Self::Unreadable,
        Self::RawQuery,
        Self::RepliableReply,
        Self::Unbound,
        Self::Unmatched,
        Self::WrongNode,
        Self::UnknownToken,
        Self::Backlog,
        Self::Quota,
        Self::Random,
        Self::Taken,
    ];

    const fn index(self) -> usize {
        match self {
            Self::Limited => 0,
            Self::Unreadable => 1,
            Self::RawQuery => 2,
            Self::RepliableReply => 3,
            Self::Unbound => 4,
            Self::Unmatched => 5,
            Self::WrongNode => 6,
            Self::UnknownToken => 7,
            Self::Backlog => 8,
            Self::Quota => 9,
            Self::Random => 10,
            Self::Taken => 11,
        }
    }
}

#[derive(Default)]
pub(crate) struct Counters {
    sent: [AtomicU64; Method::ALL.len()],
    answered: [AtomicU64; Method::ALL.len()],
    /// Queries other nodes asked us, by method.
    asked: [AtomicU64; Method::ALL.len()],
    nodes: AtomicU64,
    lookups: AtomicU64,
    peers_found: AtomicU64,
    dropped: [AtomicU64; Dropped::ALL.len()],
    /// Rung at every count, for a test to wait on.
    #[cfg(test)]
    changed: tokio::sync::watch::Sender<()>,
}

impl Counters {
    fn changed(&self) {
        #[cfg(test)]
        self.changed.send_replace(());
    }

    pub(crate) fn sent(&self, method: Method) {
        self.sent[method.index()].fetch_add(1, Ordering::Relaxed);
        self.changed();
    }

    pub(crate) fn answered(&self, method: Method) {
        self.answered[method.index()].fetch_add(1, Ordering::Relaxed);
        self.changed();
    }

    pub(crate) fn asked(&self, method: Method) {
        self.asked[method.index()].fetch_add(1, Ordering::Relaxed);
        self.changed();
    }

    pub(crate) fn set_nodes(&self, nodes: usize) {
        self.nodes.store(nodes as u64, Ordering::Relaxed);
        self.changed();
    }

    pub(crate) fn lookup(&self) {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        self.changed();
    }

    pub(crate) fn peers_found(&self, peers: usize) {
        self.peers_found.fetch_add(peers as u64, Ordering::Relaxed);
        self.changed();
    }

    pub(crate) fn dropped(&self, cause: Dropped) {
        self.dropped[cause.index()].fetch_add(1, Ordering::Relaxed);
        self.changed();
    }

    /// A receiver rung at every count after it was taken.
    #[cfg(test)]
    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<()> {
        self.changed.subscribe()
    }

    #[cfg(test)]
    pub(crate) fn stats(&self) -> Stats {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        Stats {
            sent: self.sent.each_ref().map(read),
            answered: self.answered.each_ref().map(read),
            asked: self.asked.each_ref().map(read),
            nodes: read(&self.nodes),
            lookups: read(&self.lookups),
            peers_found: read(&self.peers_found),
            dropped: self.dropped.each_ref().map(read),
        }
    }
}

/// A node's counts at one moment.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Stats {
    sent: [u64; Method::ALL.len()],
    answered: [u64; Method::ALL.len()],
    asked: [u64; Method::ALL.len()],
    /// Nodes in the routing table.
    pub nodes: u64,
    /// Lookups begun for torrents.
    pub lookups: u64,
    /// Peers lookups found.
    pub peers_found: u64,
    dropped: [u64; Dropped::ALL.len()],
}

#[cfg(test)]
impl Stats {
    pub(crate) fn sent(&self, method: Method) -> u64 {
        self.sent[method.index()]
    }

    pub(crate) fn answered(&self, method: Method) -> u64 {
        self.answered[method.index()]
    }

    pub(crate) fn asked(&self, method: Method) -> u64 {
        self.asked[method.index()]
    }

    pub(crate) fn dropped(&self, cause: Dropped) -> u64 {
        self.dropped[cause.index()]
    }
}
