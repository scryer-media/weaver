// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A congested first hop holds its own FIFO. Healthy hops can use the rest
//! of the turn. Messages keep their original link charge and receipt.
//! No hop holds more than its share, and a full queue refuses a message
//! rather than parking the hops that are still moving.

use super::{Instant, RouterHash};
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
}

impl<T> Default for Deferred<T> {
    fn default() -> Self {
        Self {
            lanes: HashMap::new(),
            deadlines: BTreeSet::new(),
            len: 0,
        }
    }
}

impl<T> Deferred<T> {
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
    pub fn append(&mut self, peer: RouterHash, item: T) -> Result<Option<T>, T> {
        let Some(lane) = self.lanes.get_mut(&peer) else {
            return Ok(Some(item));
        };
        if lane.packets.len() >= PER_HOP || self.len >= CAPACITY {
            return Err(item);
        }
        lane.packets.push_back(item);
        self.len += 1;
        Ok(None)
    }

    // A head taken by `next` always has its slot back. A packet that
    // would open a lane is refused when the queue is full.
    pub fn retry(&mut self, peer: RouterHash, packet: T, at: Instant) -> Result<(), T> {
        if self.len >= CAPACITY {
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
        Ok(())
    }

    pub fn next(&mut self, now: Instant) -> Option<(RouterHash, T)> {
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
        Some((peer, item))
    }

    pub fn retain(&mut self, mut current: impl FnMut(&T) -> bool) {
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
    }
}

#[test]
fn rotating_full_lanes_retains_only_the_reserved_fifo_slots() {
    let now = Instant::now();
    let mut q = Deferred::default();
    for index in 0..CAPACITY {
        let peer = RouterHash::new([index as u8; 32]);
        q.retry(peer, true, now).unwrap();
        while q.append(peer, false).is_ok_and(|v| v.is_none()) {}
        q.retain(|keep| *keep);
        let slots: usize = q.lanes.values().map(|lane| lane.packets.capacity()).sum();
        assert!(slots <= crate::address::FIFO_SLACK * q.len);
    }
    assert!(q.full());
    for _ in 0..CAPACITY {
        assert!(q.next(now).unwrap().1);
    }
    assert!(q.next(now).is_none());
}

#[test]
fn blocked_hops_preserve_order_without_parking_other_hops() {
    let now = Instant::now();
    let later = now + std::time::Duration::from_secs(1);
    let [a, b] = [1, 2].map(|v| RouterHash::new([v; 32]));
    let mut q = Deferred::default();
    q.retry(a, 1, later).unwrap();
    assert_eq!(q.append(a, 2), Ok(None));
    assert_eq!(q.append(b, 3), Ok(Some(3)));
    q.retry(b, 3, now).unwrap();
    assert_eq!(q.next(now), Some((b, 3)));
    assert_eq!(q.next(now), None);
    assert_eq!(q.next(later), Some((a, 1)));
    q.retry(a, 1, later).unwrap();
    for n in 3..=PER_HOP {
        assert_eq!(q.append(a, n), Ok(None));
    }
    assert!(q.blocked(a));
    assert!(!q.blocked(b));
    q.connected(a, now);
    assert_eq!(q.deadline(), Some(now));
    q.retain(|&n| n <= 2);
    assert!(!q.blocked(a));
    assert_eq!(q.next(later), Some((a, 1)));
    assert_eq!(q.next(later), Some((a, 2)));
    assert_eq!(q.deadline(), None);
}

#[test]
fn every_hop_keeps_to_its_share_and_a_full_queue_refuses_new_lanes() {
    let now = Instant::now();
    let mut q = Deferred::default();
    let hops: Vec<_> = (0..4).map(|v| RouterHash::new([v; 32])).collect();
    for &hop in &hops {
        q.retry(hop, 0, now).unwrap();
        for n in 1..PER_HOP {
            assert_eq!(q.append(hop, n), Ok(None));
        }
        // One hop cannot take the whole queue.
        assert_eq!(q.append(hop, PER_HOP), Err(PER_HOP));
        assert!(q.blocked(hop));
    }
    assert!(q.full());
    let fresh = RouterHash::new([9; 32]);
    assert_eq!(q.append(fresh, 7), Ok(Some(7)));
    assert_eq!(q.retry(fresh, 7, now), Err(7));
    // A head taken from a lane always goes back.
    let (hop, head) = q.next(now).unwrap();
    q.retry(hop, head, now).unwrap();
    assert!(q.full());
}
