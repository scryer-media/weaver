// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Inbound openings per remote destination, as a token bucket kept by its
//! theoretical arrival time. A destination may open `BURST` sessions at
//! once and one more every `INTERVAL` seconds after that. The table holds
//! at most the limit its caller reads at each admission; a full bucket
//! carries no state, so it goes when it fills, and the fullest goes first
//! when the table is at its limit.

use crate::DestHash;
use std::collections::{BTreeSet, HashMap};

pub(super) const BURST: u32 = super::PER_PEER as u32;
pub(super) const INTERVAL: u32 = 15;
/// What one destination's bucket holds: its table entry with the table's
/// spare eighth, and its entry in the order with its share of the nodes.
pub(super) const ENTRY_BYTES: usize =
    (size_of::<DestHash>() + size_of::<u32>()) * 8 / 7 + size_of::<(u32, DestHash)>() + 24;

pub(super) struct Openings {
    due: HashMap<DestHash, u32>,
    // Buckets by the time they are full again.
    order: BTreeSet<(u32, DestHash)>,
}

impl Openings {
    pub fn new() -> Self {
        Self {
            due: HashMap::new(),
            order: BTreeSet::new(),
        }
    }

    /// When the next bucket is full again, if any is held.
    pub fn deadline(&self) -> Option<u32> {
        self.order.first().map(|&(due, _)| due)
    }

    /// Drop every bucket full again by `now`: a full bucket is no
    /// different from none.
    pub fn expire(&mut self, now: u32) {
        while let Some(&(due, full)) = self.order.first()
            && due <= now
        {
            self.order.pop_first();
            self.due.remove(&full);
        }
        if self.due.is_empty() {
            self.due.shrink_to_fit();
        }
    }

    /// The bytes the buckets hold.
    pub fn bytes(&self) -> usize {
        self.due.len() * ENTRY_BYTES
    }

    /// Spend one opening for `peer`, or refuse it while its bucket is
    /// empty. The table holds at most `limit` buckets.
    pub fn admit(&mut self, peer: DestHash, now: u32, limit: usize) -> bool {
        self.expire(now);
        let due = self.due.get(&peer).map_or(now, |&due| due.max(now));
        if due > now.saturating_add((BURST - 1) * INTERVAL) {
            return false;
        }
        if !self.due.contains_key(&peer)
            && self.due.len() >= limit.max(1)
            && let Some((_, fullest)) = self.order.pop_first()
        {
            self.due.remove(&fullest);
        }
        let next = due.saturating_add(INTERVAL);
        if let Some(old) = self.due.insert(peer, next) {
            self.order.remove(&(old, peer));
        }
        self.order.insert((next, peer));
        true
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.due.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_destination_opens_a_burst_then_one_per_interval_in_a_bounded_table() {
        const CAPACITY: usize = 256;
        let mut openings = Openings::new();
        let peer = DestHash::new([1; 32]);
        for _ in 0..BURST {
            assert!(openings.admit(peer, 100, CAPACITY));
        }
        assert!(!openings.admit(peer, 100, CAPACITY));
        assert!(!openings.admit(peer, 100 + INTERVAL - 1, CAPACITY));
        assert!(openings.admit(peer, 100 + INTERVAL, CAPACITY));
        assert!(!openings.admit(peer, 100 + INTERVAL, CAPACITY));
        // Others are not held back by this one.
        assert!(openings.admit(DestHash::new([2; 32]), 100 + INTERVAL, CAPACITY));
        for n in 0..CAPACITY as u32 * 2 {
            let mut hash = [0; 32];
            hash[..4].copy_from_slice(&n.to_be_bytes());
            hash[31] = 9;
            assert!(openings.admit(DestHash::new(hash), 200, CAPACITY));
            assert!(openings.len() <= CAPACITY);
        }
        assert_eq!(openings.bytes(), CAPACITY * ENTRY_BYTES);
        // A smaller limit read at the next admission only refuses room
        // for new buckets: the fullest one goes, the rest stay.
        let mut hash = [5; 32];
        hash[0] = 0xff;
        assert!(openings.admit(DestHash::new(hash), 200, CAPACITY / 2));
        assert_eq!(openings.len(), CAPACITY);
        // Once full again, the buckets are gone without an admission,
        // and nothing is due after.
        assert_eq!(openings.deadline(), Some(200 + INTERVAL));
        openings.expire(200 + INTERVAL);
        assert_eq!(openings.len(), 0);
        assert_eq!(openings.bytes(), 0);
        assert_eq!(openings.deadline(), None);
        assert!(openings.admit(DestHash::new([3; 32]), 200 + INTERVAL, CAPACITY));
        assert_eq!(openings.len(), 1);
    }
}
