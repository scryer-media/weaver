// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Destinations whose lookups keep missing, as Java's
//! `NegativeLookupCache`: after MAX_MISSES misses for one within WINDOW of
//! its first, further lookups answer the last miss at once until the
//! window ends. Kept per address, so one destination's lookups say
//! nothing about another's.

use super::*;

pub(super) const MAX_MISSES: u8 = 3;
pub(super) const WINDOW: Duration = Duration::from_secs(120);
// Entries per lookup the address may have out at once; a miss past them
// is not remembered.
const PER_LOOKUP: usize = 2;
const ENTRY_BYTES: usize =
    2 * (size_of::<(DestHash, Miss)>() + 1) + size_of::<(Instant, DestHash)>();

#[derive(Clone, Copy)]
struct Miss {
    since: Instant,
    count: u8,
    last: Missed,
}

/// Entries are made by a miss and dropped WINDOW after it began, or at a
/// found answer; the charge follows the entries.
#[derive(Default)]
pub(super) struct Misses {
    by_target: HashMap<DestHash, Miss>,
    // Each window in the order it began; one dropped early is skipped.
    order: VecDeque<(Instant, DestHash)>,
    charge: Option<Charge>,
}

impl Misses {
    /// The miss to answer at once for `target`, if it is cached.
    pub(super) fn cached(&self, target: &DestHash, now: Instant) -> Option<Missed> {
        self.by_target
            .get(target)
            .filter(|m| m.count >= MAX_MISSES && now < m.since + WINDOW)
            .map(|m| m.last)
    }

    pub(super) fn missed(
        &mut self,
        budget: &Budget,
        target: DestHash,
        cause: Missed,
        now: Instant,
    ) {
        self.expire(now);
        if let Some(miss) = self.by_target.get_mut(&target) {
            miss.count = miss.count.saturating_add(1);
            miss.last = cause;
            return;
        }
        if self.order.len() >= PER_LOOKUP * budget.lookups_per_address() {
            return;
        }
        // Without room the miss is not remembered; lookups go out as before.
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
        self.by_target.insert(
            target,
            Miss {
                since: now,
                count: 1,
                last: cause,
            },
        );
        self.order.push_back((now, target));
    }

    pub(super) fn found(&mut self, target: &DestHash) {
        self.by_target.remove(target);
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.order.front().map(|&(since, _)| since + WINDOW)
    }

    pub(super) fn expire(&mut self, now: Instant) {
        let mut dropped = 0;
        while let Some(&(since, target)) = self.order.front()
            && since + WINDOW <= now
        {
            self.order.pop_front();
            if self
                .by_target
                .get(&target)
                .is_some_and(|m| m.since == since)
            {
                self.by_target.remove(&target);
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
        if self.by_target.len() * 4 <= self.by_target.capacity() {
            self.by_target.shrink_to(self.by_target.len() * 2);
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
