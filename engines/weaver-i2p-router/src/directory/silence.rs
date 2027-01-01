// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Floodfills that let a lookup query lapse unanswered. A lookup asks them
//! after the floodfills with no recent silence, for SILENT_FOR (Java's
//! `FloodfillPeerSelector.NO_FAIL_LOOKUP_OK`, 75 s). They are never left
//! out: when only they remain, they are asked. Any answer clears one.

use super::*;
use std::collections::VecDeque;
use std::time::Duration;

pub(crate) const SILENT_FOR: Duration = Duration::from_secs(75);
// One entry of each collection, the map's at its half-full worst.
const ENTRY_BYTES: usize =
    2 * (size_of::<(RouterHash, Instant)>() + 1) + size_of::<(Instant, RouterHash)>();

/// Entries are made by silences and dropped SILENT_FOR later, or at an
/// answer; the charge follows the queue of silences, at most `limit`.
#[derive(Default)]
pub(super) struct Silence {
    since: HashMap<RouterHash, Instant>,
    // Each silence in the order it happened; one a later silence or an
    // answer replaced is skipped when it comes due.
    order: VecDeque<(Instant, RouterHash)>,
    charge: Option<Charge>,
}

impl Silence {
    pub(super) fn silent(&mut self, budget: &Budget, limit: usize, hash: RouterHash, now: Instant) {
        self.prune(now);
        if self.order.len() >= limit {
            return;
        }
        // A hint only: with no room, the floodfill is ranked as before.
        let Ok(charge) = budget.charge(Class::Directory, ENTRY_BYTES) else {
            return;
        };
        match &mut self.charge {
            Some(held) => {
                if held.merge(charge).is_err() {
                    return;
                }
            }
            None => self.charge = Some(charge),
        }
        self.since.insert(hash, now);
        self.order.push_back((now, hash));
    }

    pub(super) fn heard(&mut self, hash: &RouterHash) {
        self.since.remove(hash);
    }

    pub(super) fn demoted(&self, hash: &RouterHash, now: Instant) -> bool {
        self.since
            .get(hash)
            .is_some_and(|&at| now < at + SILENT_FOR)
    }

    /// Drops the silences SILENT_FOR old and gives back their bytes.
    pub(super) fn prune(&mut self, now: Instant) {
        let mut dropped = 0;
        while let Some(&(at, hash)) = self.order.front()
            && at + SILENT_FOR <= now
        {
            self.order.pop_front();
            if self.since.get(&hash) == Some(&at) {
                self.since.remove(&hash);
            }
            dropped += 1;
        }
        if dropped == 0 {
            return;
        }
        if self.order.is_empty() {
            *self = Self::default();
            return;
        }
        if let Some(held) = &mut self.charge {
            drop(held.take(dropped * ENTRY_BYTES));
        }
        if self.order.len() * 4 <= self.order.capacity() {
            self.order.shrink_to(self.order.len() * 2);
        }
        if self.since.len() * 4 <= self.since.capacity() {
            self.since.shrink_to(self.since.len() * 2);
        }
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> (usize, usize) {
        (
            self.order.len(),
            self.charge.as_ref().map_or(0, Charge::bytes),
        )
    }
}
