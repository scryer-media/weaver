// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Inbound openings per remote destination, as a token bucket kept by its
//! theoretical arrival time. A destination may open `BURST` sessions at
//! once and one more every `INTERVAL` seconds after that. The table holds
//! at most `CAPACITY` destinations; a full bucket carries no state, so it
//! is the first to go.

use crate::DestHash;
use std::collections::HashMap;

pub(super) const BURST: u32 = super::PER_PEER as u32;
pub(super) const INTERVAL: u32 = 15;
pub(super) const CAPACITY: usize = super::MAX_SESSIONS;

#[derive(Default)]
pub(super) struct Openings {
    due: HashMap<DestHash, u32>,
}

impl Openings {
    /// Spend one opening for `peer`, or refuse it while its bucket is empty.
    pub fn admit(&mut self, peer: DestHash, now: u32) -> bool {
        let due = self.due.get(&peer).map_or(now, |&due| due.max(now));
        if due > now.saturating_add((BURST - 1) * INTERVAL) {
            return false;
        }
        if !self.due.contains_key(&peer) && self.due.len() >= CAPACITY {
            self.due.retain(|_, due| *due > now);
            if self.due.len() >= CAPACITY
                && let Some(fullest) = self
                    .due
                    .iter()
                    .min_by_key(|&(_, due)| *due)
                    .map(|(peer, _)| *peer)
            {
                self.due.remove(&fullest);
            }
        }
        self.due.insert(peer, due.saturating_add(INTERVAL));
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
        let mut openings = Openings::default();
        let peer = DestHash::new([1; 32]);
        for _ in 0..BURST {
            assert!(openings.admit(peer, 100));
        }
        assert!(!openings.admit(peer, 100));
        assert!(!openings.admit(peer, 100 + INTERVAL - 1));
        assert!(openings.admit(peer, 100 + INTERVAL));
        assert!(!openings.admit(peer, 100 + INTERVAL));
        // Others are not held back by this one.
        assert!(openings.admit(DestHash::new([2; 32]), 100 + INTERVAL));
        for n in 0..CAPACITY as u32 * 2 {
            let mut hash = [0; 32];
            hash[..4].copy_from_slice(&n.to_be_bytes());
            hash[31] = 9;
            assert!(openings.admit(DestHash::new(hash), 200));
            assert!(openings.len() <= CAPACITY);
        }
    }
}
