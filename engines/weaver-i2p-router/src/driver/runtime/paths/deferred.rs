// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A congested first hop holds its own FIFO. Healthy hops can use the rest
//! of the turn. Messages keep their original link charge and receipt; the
//! queue's own slots are charged to Control as they are allocated and
//! given back as they are freed. No hop holds more than its share, and a
//! full queue, or one whose next slots the class cannot cover, refuses a
//! message rather than parking the hops that are still moving.

#[cfg(test)]
mod tests;

use super::{Instant, RouterHash};
use crate::budget::{Budget, Class, Storage, grown_table, ordered_bytes, table_bytes};
use std::collections::{BTreeSet, HashMap, VecDeque};

const CAPACITY: usize = crate::address::PENDING;
const PER_HOP: usize = CAPACITY / 4;

struct Lane<T> {
    retry: Instant,
    packets: VecDeque<T>,
}

impl<T> Lane<T> {
    fn trim(&mut self) {
        // A succession of full lanes must not leave every first hop
        // retaining the capacity of the entire address queue.
        let len = self.packets.len();
        if self.packets.capacity() > crate::address::FIFO_SLACK * len {
            self.packets.shrink_to(2 * len);
        }
    }
}

pub(super) struct Deferred<T> {
    lanes: HashMap<RouterHash, Lane<T>>,
    deadlines: BTreeSet<(Instant, RouterHash)>,
    len: usize,
    // What the lanes, their slots and the deadlines hold.
    storage: Storage,
}

impl<T> Default for Deferred<T> {
    fn default() -> Self {
        Self {
            lanes: HashMap::new(),
            deadlines: BTreeSet::new(),
            len: 0,
            storage: Storage::default(),
        }
    }
}

// The slots a full lane grows to on its next push.
fn grown_slots(capacity: usize) -> usize {
    capacity.max(2) * 2
}

impl<T> Deferred<T> {
    fn bytes_with(&self, lanes: usize, slots: usize, deadlines: usize) -> usize {
        table_bytes::<(RouterHash, Lane<T>)>(lanes)
            + slots * size_of::<T>()
            + ordered_bytes::<(Instant, RouterHash)>(deadlines)
    }

    fn slots(&self) -> usize {
        self.lanes.values().map(|l| l.packets.capacity()).sum()
    }

    fn bytes(&self) -> usize {
        self.bytes_with(self.lanes.capacity(), self.slots(), self.deadlines.len())
    }

    // Charges what one more packet can allocate before it is pushed.
    fn charge_push(&mut self, budget: &Budget, peer: RouterHash) -> bool {
        let (lanes, extra, deadlines) = match self.lanes.get(&peer) {
            Some(lane) if lane.packets.len() < lane.packets.capacity() => return true,
            Some(lane) => {
                let capacity = lane.packets.capacity();
                (
                    self.lanes.capacity(),
                    grown_slots(capacity) - capacity,
                    self.deadlines.len(),
                )
            }
            None if self.lanes.len() < self.lanes.capacity() => (
                self.lanes.capacity(),
                grown_slots(0),
                self.deadlines.len() + 1,
            ),
            None => (
                grown_table(self.lanes.capacity()),
                grown_slots(0),
                self.deadlines.len() + 1,
            ),
        };
        let want = self.bytes_with(lanes, self.slots() + extra, deadlines);
        self.storage.settle(budget, Class::Control, want).is_ok()
    }

    // Settles the charge to what the queue holds now.
    fn settle(&mut self, budget: &Budget) {
        if self.lanes.is_empty() {
            self.lanes.shrink_to_fit();
        }
        let want = self.bytes();
        // Giving back never fails, and growth was charged before the push.
        let _ = self.storage.settle(budget, Class::Control, want);
    }

    pub fn expiry(&self, deadline: impl Fn(&T) -> Option<Instant>) -> Option<Instant> {
        self.lanes
            .values()
            .flat_map(|l| &l.packets)
            .filter_map(deadline)
            .min()
    }

    pub fn peers(&self) -> impl Iterator<Item = RouterHash> + '_ {
        self.lanes.keys().copied()
    }
    pub fn blocked(&self, peer: RouterHash) -> bool {
        self.lanes
            .get(&peer)
            .is_some_and(|l| l.packets.len() >= PER_HOP)
    }
    pub fn connected(&mut self, peer: RouterHash, now: Instant) {
        if let Some(lane) = self.lanes.get_mut(&peer) {
            self.deadlines.remove(&(lane.retry, peer));
            lane.retry = now;
            self.deadlines.insert((now, peer));
        }
    }
    pub fn full(&self) -> bool {
        self.len == CAPACITY
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|p| p.0)
    }

    // A fresh packet may join an existing lane. Only its head may try the
    // transport. A failed head returns ahead of all packets that followed it.
    // Ok(Some) hands back a packet whose hop has no lane; Err refuses one
    // whose hop holds its share or when the queue is full.
    pub fn append(&mut self, budget: &Budget, peer: RouterHash, item: T) -> Result<Option<T>, T> {
        let Some(lane) = self.lanes.get(&peer) else {
            return Ok(Some(item));
        };
        if lane.packets.len() >= PER_HOP || self.len >= CAPACITY || !self.charge_push(budget, peer)
        {
            return Err(item);
        }
        self.lanes.get_mut(&peer).unwrap().packets.push_back(item);
        self.len += 1;
        self.settle(budget);
        Ok(None)
    }

    // A head taken by `next` always has its place in the count back; its
    // slot is charged again, and refused when the class cannot cover it.
    // A packet that would open a lane is refused when the queue is full.
    pub fn retry(
        &mut self,
        budget: &Budget,
        peer: RouterHash,
        packet: T,
        at: Instant,
    ) -> Result<(), T> {
        if self.len >= CAPACITY || !self.charge_push(budget, peer) {
            return Err(packet);
        }
        let lane = self.lanes.entry(peer).or_insert_with(|| Lane {
            retry: at,
            packets: VecDeque::new(),
        });
        self.deadlines.remove(&(lane.retry, peer));
        lane.retry = at;
        self.deadlines.insert((at, peer));
        lane.packets.push_front(packet);
        self.len += 1;
        self.settle(budget);
        Ok(())
    }

    pub fn next(&mut self, budget: &Budget, now: Instant) -> Option<(RouterHash, T)> {
        let &(at, peer) = self.deadlines.first()?;
        if at > now {
            return None;
        }
        let lane = self.lanes.get_mut(&peer).unwrap();
        let item = lane.packets.pop_front().unwrap();
        if lane.packets.is_empty() {
            self.lanes.remove(&peer);
            self.deadlines.pop_first();
        } else {
            lane.trim();
        }
        self.len -= 1;
        self.settle(budget);
        Some((peer, item))
    }

    pub fn retain(&mut self, budget: &Budget, mut current: impl FnMut(&T) -> bool) {
        self.lanes.retain(|peer, lane| {
            let before = lane.packets.len();
            lane.packets.retain(&mut current);
            self.len -= before - lane.packets.len();
            if lane.packets.is_empty() {
                self.deadlines.remove(&(lane.retry, *peer));
                return false;
            }
            lane.trim();
            true
        });
        self.settle(budget);
    }
}
