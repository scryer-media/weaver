// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a DHT node counts. Counts only: no node, destination or id is
//! ever written.

use std::sync::atomic::{AtomicU64, Ordering};

use super::draw::Undrawn;
use crate::session_stats::i2p_dht::I2pDhtSnapshot;

/// A query's method, as the IP DHT's counts name it.
pub(crate) use crate::session_stats::dht::DhtQuery as Method;
/// Why a datagram a node took was not acted on, or a reply not sent.
pub(crate) use crate::session_stats::i2p_dht::I2pDhtDropped as Dropped;

impl From<Undrawn> for Dropped {
    fn from(cause: Undrawn) -> Self {
        match cause {
            Undrawn::Random => Self::Random,
            Undrawn::Taken => Self::Taken,
        }
    }
}

#[derive(Default)]
pub(crate) struct Counters {
    sent: [AtomicU64; Method::COUNT],
    answered: [AtomicU64; Method::COUNT],
    /// Queries other nodes asked us, by method.
    asked: [AtomicU64; Method::COUNT],
    nodes: AtomicU64,
    lookups: AtomicU64,
    peers_found: AtomicU64,
    dropped: [AtomicU64; Dropped::COUNT],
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
        self.sent[method as usize].fetch_add(1, Ordering::Relaxed);
        self.changed();
    }

    pub(crate) fn answered(&self, method: Method) {
        self.answered[method as usize].fetch_add(1, Ordering::Relaxed);
        self.changed();
    }

    pub(crate) fn asked(&self, method: Method) {
        self.asked[method as usize].fetch_add(1, Ordering::Relaxed);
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
        self.dropped[cause as usize].fetch_add(1, Ordering::Relaxed);
        self.changed();
    }

    /// A receiver rung at every count after it was taken.
    #[cfg(test)]
    pub(crate) fn subscribe(&self) -> tokio::sync::watch::Receiver<()> {
        self.changed.subscribe()
    }

    pub(crate) fn snapshot(&self) -> I2pDhtSnapshot {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        I2pDhtSnapshot {
            nodes: read(&self.nodes),
            sent: self.sent.each_ref().map(read),
            answered: self.answered.each_ref().map(read),
            received: self.asked.each_ref().map(read),
            dropped: self.dropped.each_ref().map(read),
            lookups: read(&self.lookups),
            peers_found: read(&self.peers_found),
            bind_failed: Default::default(),
        }
    }
}

/// A node's counts at one moment.
#[cfg(test)]
pub(crate) type Stats = I2pDhtSnapshot;

#[cfg(test)]
impl I2pDhtSnapshot {
    pub(crate) fn sent(&self, method: Method) -> u64 {
        self.sent[method as usize]
    }

    pub(crate) fn answered(&self, method: Method) -> u64 {
        self.answered[method as usize]
    }

    pub(crate) fn asked(&self, method: Method) -> u64 {
        self.received[method as usize]
    }

    pub(crate) fn dropped(&self, cause: Dropped) -> u64 {
        self.dropped[cause as usize]
    }
}
