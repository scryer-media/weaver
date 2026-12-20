// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The routing table: buckets of 8 nodes by the bits an id shares with
//! ours, the bucket holding our own id split as it fills (BEP 5; i2psnark
//! `DHTNodes` over `KBucketSet` with K = 8, DHTNodes.java:46,54; i2pd
//! `MAX_BUCKET_CAPACITY` 8, TorrentsDHT.h:106).
//!
//! - Only a node that answered us or asked us something, its id checked
//!   against the destination it came from, is entered. A node named in a
//!   reply is only asked, never entered on that word alone.
//! - At most [`MAX_NODES`] nodes (i2psnark `DHTNodes.MAX_PEERS`,
//!   DHTNodes.java:43).
//! - A node goes after [`MAX_FAILS`] + 1 queries in a row it did not answer
//!   (i2psnark `NID.timeout`, NID.java:21,44), or when it was not heard
//!   from for [`NODE_EXPIRY`] (i2psnark's longest, DHTNodes.java:40). A
//!   node that went for failing is not asked again for [`FAILED_FOR`],
//!   unless it is heard from (i2psnark's blacklist, KRPC.java:160-161).
//! - A full bucket takes a newcomer only in place of a node that failed a
//!   query or was not heard from for [`NODE_EXPIRY`]; otherwise the
//!   newcomer is turned away, as Kademlia keeps long-lived nodes.
//! - A bucket no node of which was heard from, and no lookup aimed into,
//!   for [`BUCKET_REFRESH`] is due a lookup of a random id in it (i2psnark
//!   `MAX_BUCKET_AGE`, DHTNodes.java:45,133).

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Duration;

use tokio::time::Instant;

use crate::tracker::tracker_comms_udp::{Random, RandomFailed};

use super::id::{CompactNode, ID_LEN, NodeId};

/// The most nodes a bucket holds.
pub(crate) const K: usize = 8;

/// The most nodes the table holds.
pub(crate) const MAX_NODES: usize = 799;

/// Unanswered queries in a row a node outlives.
pub(crate) const MAX_FAILS: u8 = 2;

/// How long a node not heard from is kept.
pub(crate) const NODE_EXPIRY: Duration = Duration::from_secs(30 * 60);

/// How long a bucket goes without news before it is looked into.
pub(crate) const BUCKET_REFRESH: Duration = Duration::from_secs(15 * 60);

/// How many nodes that went for failing are remembered, and for how long
/// (i2psnark `BLACKLIST_MAX_PEERS`, `BLACKLIST_CLEAN_TIME`,
/// KRPC.java:160-161).
pub(crate) const FAILED_KEPT: usize = 500;
pub(crate) const FAILED_FOR: Duration = Duration::from_secs(67 * 60);

/// The number of bits in an id: the most buckets the table splits into.
const BITS: usize = ID_LEN * 8;

/// What became of a node heard from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Heard {
    /// Entered.
    Added,
    /// Already held; its time was renewed.
    Renewed,
    /// Entered in place of a node that failed or went quiet.
    Replaced,
    /// Its bucket, or the table, is full of live nodes.
    Full,
    /// Our own id, or an id held for another destination or port.
    Refused,
}

struct Entry {
    node: CompactNode,
    heard: Instant,
    fails: u8,
}

struct Bucket {
    entries: Vec<Entry>,
    /// When a node in it was last heard from or a lookup last aimed into
    /// it.
    touched: Instant,
}

/// Nodes that went for failing, oldest first.
#[derive(Default)]
struct Failed {
    ids: HashSet<NodeId>,
    order: VecDeque<(NodeId, Instant)>,
}

impl Failed {
    fn add(&mut self, id: NodeId, now: Instant) {
        if !self.ids.insert(id) {
            return;
        }
        if self.order.len() == FAILED_KEPT
            && let Some((oldest, _)) = self.order.pop_front()
        {
            self.ids.remove(&oldest);
        }
        self.order.push_back((id, now));
    }

    /// `id` was heard from. The scan runs only when it had failed, once.
    fn forget(&mut self, id: &NodeId) {
        if self.ids.remove(id) {
            self.order.retain(|(held, _)| held != id);
        }
    }

    fn expire(&mut self, now: Instant) {
        while let Some(&(id, at)) = self.order.front() {
            if at + FAILED_FOR > now {
                break;
            }
            self.order.pop_front();
            self.ids.remove(&id);
        }
        shrink_set(&mut self.ids);
        shrink_deque(&mut self.order);
    }
}

pub(crate) struct RoutingTable {
    own: NodeId,
    /// Bucket `i` holds ids sharing exactly `i` leading bits with ours; the
    /// last holds every id sharing at least as many.
    buckets: Vec<Bucket>,
    count: usize,
    failed: Failed,
}

impl RoutingTable {
    /// An empty table. Nothing is allocated until a node is heard from.
    pub(crate) fn new(own: NodeId) -> Self {
        Self {
            own,
            buckets: Vec::new(),
            count: 0,
            failed: Failed::default(),
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.count
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Whether `id` went for failing and is not to be asked.
    pub(crate) fn is_failed(&self, id: &NodeId) -> bool {
        self.failed.ids.contains(id)
    }

    fn index(&self, id: &[u8; ID_LEN]) -> usize {
        shared_bits(self.own.as_bytes(), id).min(self.buckets.len().saturating_sub(1))
    }

    /// `node` answered us or asked us something.
    pub(crate) fn heard(&mut self, node: CompactNode, now: Instant) -> Heard {
        if node.id == self.own {
            return Heard::Refused;
        }
        self.failed.forget(&node.id);
        if self.buckets.is_empty() {
            self.buckets.push(Bucket {
                entries: Vec::new(),
                touched: now,
            });
        }
        loop {
            let index = self.index(node.id.as_bytes());
            let last = index + 1 == self.buckets.len();
            let room = self.count < MAX_NODES;
            let bucket = &mut self.buckets[index];
            if let Some(entry) = bucket.entries.iter_mut().find(|e| e.node.id == node.id) {
                if entry.node != node {
                    return Heard::Refused;
                }
                entry.heard = now;
                entry.fails = 0;
                bucket.touched = now;
                return Heard::Renewed;
            }
            if bucket.entries.len() < K && room {
                bucket.entries.push(Entry {
                    node,
                    heard: now,
                    fails: 0,
                });
                bucket.touched = now;
                self.count += 1;
                return Heard::Added;
            }
            // The worst node held: most failures, then longest quiet.
            if let Some(worst) = bucket
                .entries
                .iter_mut()
                .filter(|e| e.fails > 0 || e.heard + NODE_EXPIRY <= now)
                .max_by_key(|e| (e.fails, std::cmp::Reverse(e.heard)))
            {
                *worst = Entry {
                    node,
                    heard: now,
                    fails: 0,
                };
                bucket.touched = now;
                return Heard::Replaced;
            }
            if !(last && room && bucket.entries.len() == K && self.buckets.len() < BITS) {
                return Heard::Full;
            }
            self.split();
        }
    }

    /// Splits the last bucket: ids sharing more bits with ours than its
    /// index move to a new last bucket.
    fn split(&mut self) {
        let index = self.buckets.len() - 1;
        let own = *self.own.as_bytes();
        let Some(last) = self.buckets.last_mut() else {
            return;
        };
        let touched = last.touched;
        let moved = last
            .entries
            .extract_if(.., |entry| {
                shared_bits(&own, entry.node.id.as_bytes()) > index
            })
            .collect();
        self.buckets.push(Bucket {
            entries: moved,
            touched,
        });
    }

    /// `id` did not answer a query. Returns whether it went.
    pub(crate) fn failed(&mut self, id: &NodeId, now: Instant) -> bool {
        let index = self.index(id.as_bytes());
        let Some(bucket) = self.buckets.get_mut(index) else {
            return false;
        };
        let Some(at) = bucket.entries.iter().position(|e| e.node.id == *id) else {
            return false;
        };
        let entry = &mut bucket.entries[at];
        entry.fails = entry.fails.saturating_add(1);
        if entry.fails <= MAX_FAILS {
            return false;
        }
        bucket.entries.swap_remove(at);
        self.count -= 1;
        self.failed.add(*id, now);
        true
    }

    /// Whether a node with `id` is held.
    pub(crate) fn holds(&self, id: &NodeId) -> bool {
        self.buckets
            .get(self.index(id.as_bytes()))
            .is_some_and(|bucket| bucket.entries.iter().any(|e| e.node.id == *id))
    }

    /// Every held node, with when it was last heard from.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&CompactNode, Instant)> {
        self.buckets
            .iter()
            .flat_map(|b| b.entries.iter().map(|e| (&e.node, e.heard)))
    }

    /// The held node with `id`, if any.
    #[cfg(test)]
    pub(crate) fn get(&self, id: &NodeId) -> Option<&CompactNode> {
        let bucket = self.buckets.get(self.index(id.as_bytes()))?;
        bucket
            .entries
            .iter()
            .find(|e| e.node.id == *id)
            .map(|e| &e.node)
    }

    /// Up to `n` held nodes near `target`, nearest first, leaving out
    /// `except`. Reads the target's bucket, then those holding ids nearer
    /// ours, then those holding ids farther, until `n` are found: work
    /// bounded by the number of buckets and `n`, not the table's size.
    pub(crate) fn closest(
        &self,
        target: &[u8; ID_LEN],
        n: usize,
        except: Option<&NodeId>,
    ) -> Vec<CompactNode> {
        let mut found = Vec::new();
        if self.buckets.is_empty() || n == 0 {
            return found;
        }
        let start = self.index(target);
        let order = (start..self.buckets.len()).chain((0..start).rev());
        for index in order {
            found.extend(
                self.buckets[index]
                    .entries
                    .iter()
                    .map(|e| e.node)
                    .filter(|node| Some(&node.id) != except),
            );
            if found.len() >= n {
                break;
            }
        }
        found.sort_by_key(|node| distance(node.id.as_bytes(), target));
        found.truncate(n);
        found
    }

    /// A lookup is aimed at `target`: its bucket counts as fresh.
    pub(crate) fn touch(&mut self, target: &[u8; ID_LEN], now: Instant) {
        let index = self.index(target);
        if let Some(bucket) = self.buckets.get_mut(index) {
            bucket.touched = now;
        }
    }

    /// A random id in each bucket due a lookup, those buckets then counted
    /// as fresh.
    pub(crate) fn due(
        &mut self,
        now: Instant,
        random: &Random,
    ) -> Result<Vec<[u8; ID_LEN]>, RandomFailed> {
        let own = *self.own.as_bytes();
        let last = self.buckets.len().saturating_sub(1);
        let mut targets = Vec::new();
        for (index, bucket) in self.buckets.iter_mut().enumerate() {
            if bucket.touched + BUCKET_REFRESH > now {
                continue;
            }
            let mut target = [0; ID_LEN];
            super::draw::fill(random, &mut target)?;
            // Our leading `index` bits, then the bit that differs, except in
            // the last bucket, which holds ids sharing at least `index`.
            for bit in 0..index {
                set_bit(&mut target, bit, get_bit(&own, bit));
            }
            if index != last {
                set_bit(&mut target, index, !get_bit(&own, index));
            }
            bucket.touched = now;
            targets.push(target);
        }
        Ok(targets)
    }

    /// Drops nodes not heard from for [`NODE_EXPIRY`] and failed nodes past
    /// [`FAILED_FOR`].
    /// Drops nodes past [`NODE_EXPIRY`] and the failed past their time,
    /// and gives back the room they held: empty buckets at the end go (the
    /// last left then holds every id sharing at least its bits, as a last
    /// bucket does), and with them all of it once the table is empty.
    pub(crate) fn expire(&mut self, now: Instant) {
        for bucket in &mut self.buckets {
            let before = bucket.entries.len();
            bucket.entries.retain(|e| e.heard + NODE_EXPIRY > now);
            self.count -= before - bucket.entries.len();
            shrink_vec(&mut bucket.entries);
        }
        while self.buckets.last().is_some_and(|b| b.entries.is_empty()) {
            self.buckets.pop();
        }
        shrink_vec(&mut self.buckets);
        self.failed.expire(now);
    }

    /// The bytes the table holds beyond its own struct, counted as capacity\n    /// times entry size (a hash set's control bytes and spare slots left out).
    #[cfg(test)]
    pub(crate) fn held_bytes(&self) -> usize {
        use std::mem::size_of;
        self.buckets.capacity() * size_of::<Bucket>()
            + self
                .buckets
                .iter()
                .map(|b| b.entries.capacity() * size_of::<Entry>())
                .sum::<usize>()
            + self.failed.ids.capacity() * size_of::<NodeId>()
            + self.failed.order.capacity() * size_of::<(NodeId, Instant)>()
    }

    /// Every held node, for a test to read.
    #[cfg(test)]
    pub(crate) fn nodes(&self) -> impl Iterator<Item = &CompactNode> {
        self.buckets
            .iter()
            .flat_map(|b| b.entries.iter().map(|e| &e.node))
    }

    #[cfg(test)]
    pub(crate) fn buckets(&self) -> usize {
        self.buckets.len()
    }
}

/// The leading bits `a` and `b` share.
pub(crate) fn shared_bits(a: &[u8; ID_LEN], b: &[u8; ID_LEN]) -> usize {
    for (i, (x, y)) in a.iter().zip(b).enumerate() {
        let diff = x ^ y;
        if diff != 0 {
            return i * 8 + diff.leading_zeros() as usize;
        }
    }
    BITS
}

/// The XOR distance between `a` and `b`, compared as a big-endian number.
pub(crate) fn distance(a: &[u8; ID_LEN], b: &[u8; ID_LEN]) -> [u8; ID_LEN] {
    let mut out = [0; ID_LEN];
    for (o, (x, y)) in out.iter_mut().zip(a.iter().zip(b)) {
        *o = x ^ y;
    }
    out
}

fn get_bit(id: &[u8; ID_LEN], bit: usize) -> bool {
    id[bit / 8] & (0x80 >> (bit % 8)) != 0
}

fn set_bit(id: &mut [u8; ID_LEN], bit: usize, value: bool) {
    let mask = 0x80 >> (bit % 8);
    if value {
        id[bit / 8] |= mask;
    } else {
        id[bit / 8] &= !mask;
    }
}

/// Whether a collection holding `len` of `capacity` gives its room back:
/// all of it once empty, the spare once it holds under a quarter.
fn shrinks(len: usize, capacity: usize) -> bool {
    capacity > 0 && (len == 0 || (capacity > 16 && len < capacity / 4))
}

/// Gives back a set's room once it is empty or holds under a quarter of it.
pub(crate) fn shrink_set<T: std::hash::Hash + Eq>(set: &mut HashSet<T>) {
    if shrinks(set.len(), set.capacity()) {
        set.shrink_to_fit();
    }
}

/// Gives back a map's room once it is empty or holds under a quarter of it.
pub(crate) fn shrink_map<K: std::hash::Hash + Eq, V>(map: &mut HashMap<K, V>) {
    if shrinks(map.len(), map.capacity()) {
        map.shrink_to_fit();
    }
}

/// Gives back a queue's room once it is empty or holds under a quarter of
/// it.
pub(crate) fn shrink_deque<T>(queue: &mut VecDeque<T>) {
    if shrinks(queue.len(), queue.capacity()) {
        queue.shrink_to_fit();
    }
}

/// Gives back a list's room once it is empty or holds under a quarter of
/// it.
pub(crate) fn shrink_vec<T>(list: &mut Vec<T>) {
    if shrinks(list.len(), list.capacity()) {
        list.shrink_to_fit();
    }
}

#[cfg(test)]
mod tests;
