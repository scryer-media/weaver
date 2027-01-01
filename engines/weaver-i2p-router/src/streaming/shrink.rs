// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Collections give capacity back as their streams close. A collection
//! shrinks to twice what it holds once it holds a quarter of its
//! capacity or less, so a fill and a close return the memory, and a
//! table that hovers near one size does not grow and shrink each turn:
//! after a shrink it must double before it grows again.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    hash::Hash,
};

/// Capacity under which a collection keeps what it has.
pub(super) const FLOOR: usize = 16;
/// How many times what it holds a collection may keep.
pub(super) const SLACK: usize = 4;

pub(super) trait Shrink {
    fn held(&self) -> usize;
    /// What it can hold without growing. A hash table's removals can
    /// leave markers that lower this below its allocation until the
    /// table is emptied or rehashed.
    fn room(&self) -> usize;
    fn shrink(&mut self, to: usize);
    /// Drop the removal markers of an empty table, so its room is its
    /// allocation again.
    fn emptied(&mut self) {}
}

/// Shrink `collection` if it holds a quarter of its room or less.
/// Constant time unless it shrinks; a shrink is linear in what it holds
/// and is paid for by the removals before it.
pub(super) fn trim(collection: &mut impl Shrink) {
    let held = collection.held();
    if held == 0 {
        collection.emptied();
    }
    let room = collection.room();
    if room > FLOOR && room > SLACK * held {
        collection.shrink(2 * held);
    }
}

impl<K: Eq + Hash, V> Shrink for HashMap<K, V> {
    fn held(&self) -> usize {
        self.len()
    }
    fn room(&self) -> usize {
        self.capacity()
    }
    fn shrink(&mut self, to: usize) {
        self.shrink_to(to);
    }
    fn emptied(&mut self) {
        self.clear();
    }
}

impl<K: Eq + Hash> Shrink for HashSet<K> {
    fn held(&self) -> usize {
        self.len()
    }
    fn room(&self) -> usize {
        self.capacity()
    }
    fn shrink(&mut self, to: usize) {
        self.shrink_to(to);
    }
    fn emptied(&mut self) {
        self.clear();
    }
}

impl<T> Shrink for VecDeque<T> {
    fn held(&self) -> usize {
        self.len()
    }
    fn room(&self) -> usize {
        self.capacity()
    }
    fn shrink(&mut self, to: usize) {
        self.shrink_to(to);
    }
}

impl<T> Shrink for Vec<T> {
    fn held(&self) -> usize {
        self.len()
    }
    fn room(&self) -> usize {
        self.capacity()
    }
    fn shrink(&mut self, to: usize) {
        self.shrink_to(to);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_collection_returns_its_room_once_a_quarter_full_and_not_before() {
        let mut queue: VecDeque<u32> = (0..4096).collect();
        let full = queue.capacity();
        // Down to a quarter of its room, the room is kept.
        while queue.len() > full / SLACK {
            queue.pop_front();
            trim(&mut queue);
        }
        assert_eq!(queue.capacity(), full);
        queue.pop_front();
        trim(&mut queue);
        assert_eq!(queue.capacity(), 2 * queue.len());
        // A hash table emptied after a fill holds no more than the floor.
        let mut map = HashMap::new();
        for at in 0..4096u32 {
            map.insert(at, at);
        }
        for at in 0..4096u32 {
            map.remove(&at);
            trim(&mut map);
        }
        assert!(map.capacity() <= FLOOR, "{}", map.capacity());
        // A table that hovers at one size keeps one allocation.
        for at in 0..1024u32 {
            map.insert(at, at);
        }
        let hover = map.capacity();
        for round in 0..64u32 {
            map.remove(&round);
            trim(&mut map);
            map.insert(round, round);
            assert_eq!(map.capacity(), hover);
        }
    }
}
