// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Exact minima for admitted sessions and streams. Each has a stable slot.
//! Production pools (up to 4,000 entries) need at most three levels of
//! sixteen. A cancellation inspects at most 48 entries without a timer tick.

use std::{cmp::Reverse, collections::BinaryHeap, time::Instant};

const WIDTH: usize = 16;
type Key<T, I> = (T, I, u32);
type Level<T, I> = Box<[Option<Key<T, I>>]>;

pub(crate) struct Timers<T = Instant, I = u64> {
    levels: Vec<Level<T, I>>,
    first: Option<Key<T, I>>,
    // Free slots, lowest first, so the slots in use pack low and a lazy
    // table can give its top half back.
    free: BinaryHeap<Reverse<u32>>,
    // Free slots in the top half of the table.
    high: usize,
    limit: usize,
    lazy: bool,
}

impl<T: Copy + Ord, I: Copy + Ord> Timers<T, I> {
    /// Every slot allocated up front, for measurement against the lazy
    /// tables.
    #[cfg(test)]
    pub(crate) fn new(limit: usize) -> Self {
        let mut levels = Vec::with_capacity(3);
        let mut n = limit;
        while n > 0 {
            levels.push(vec![None; n].into_boxed_slice());
            if n <= WIDTH {
                break;
            }
            n = n.div_ceil(WIDTH);
        }
        Self {
            levels,
            first: None,
            free: (0..limit as u32).map(Reverse).collect(),
            high: limit - limit / 2,
            limit,
            lazy: false,
        }
    }

    /// Slots allocated as they are first used: the table doubles when
    /// every slot is taken, and halves when a quarter or fewer are taken
    /// and its top half is free, each at a cost linear in the slots it
    /// has, so constant per entry. With no slot taken it holds nothing.
    /// The caller bounds the entries.
    pub(crate) fn lazy() -> Self {
        Self {
            levels: Vec::new(),
            first: None,
            free: BinaryHeap::new(),
            high: 0,
            limit: u32::MAX as usize,
            lazy: true,
        }
    }

    /// As [`Self::lazy`], never past `limit` slots.
    pub(crate) fn bounded(limit: usize) -> Self {
        Self {
            limit: limit.min(u32::MAX as usize),
            ..Self::lazy()
        }
    }

    /// Back to no slots. Every slot must be free.
    pub(crate) fn reset(&mut self) {
        debug_assert!(self.first.is_none());
        debug_assert_eq!(self.free.len(), self.len());
        *self = Self {
            levels: Vec::new(),
            first: None,
            free: BinaryHeap::new(),
            high: 0,
            limit: self.limit,
            lazy: self.lazy,
        };
    }

    pub(crate) fn len(&self) -> usize {
        self.levels.first().map_or(0, |level| level.len())
    }

    /// The table over `base`, with the minimum of each row of sixteen
    /// above it.
    fn build(&mut self, base: Vec<Option<Key<T, I>>>) {
        let mut levels = vec![base.into_boxed_slice()];
        while levels.last().unwrap().len() > WIDTH {
            let upper = levels
                .last()
                .unwrap()
                .chunks(WIDTH)
                .map(|row| row.iter().flatten().min().copied())
                .collect();
            levels.push(upper);
        }
        self.levels = levels;
        let half = self.len() / 2;
        self.high = self
            .free
            .iter()
            .filter(|Reverse(index)| *index as usize >= half)
            .count();
    }

    fn grow(&mut self) {
        let len = self.len();
        let size = (len * 2).max(WIDTH).min(self.limit);
        assert!(size > len, "admitted timer");
        let mut base = self
            .levels
            .first()
            .map(|level| level.to_vec())
            .unwrap_or_default();
        base.resize(size, None);
        self.free.extend((len as u32..size as u32).map(Reverse));
        self.build(base);
    }

    /// Give back the top half while a quarter or fewer slots are taken
    /// and the top half is free, and everything when none is taken.
    fn shrink(&mut self) {
        loop {
            let len = self.len();
            let taken = len - self.free.len();
            if taken == 0 {
                self.reset();
                return;
            }
            if len <= WIDTH || taken * 4 > len || self.high < len - len / 2 {
                return;
            }
            let half = len / 2;
            let base = self.levels[0][..half].to_vec();
            debug_assert!(self.levels[0][half..].iter().all(Option::is_none));
            self.free = std::mem::take(&mut self.free)
                .into_iter()
                .filter(|Reverse(index)| (*index as usize) < half)
                .collect();
            self.build(base);
        }
    }

    fn take(&mut self) -> u32 {
        let Reverse(index) = self.free.pop().expect("admitted timer");
        if index as usize >= self.len() / 2 {
            self.high -= 1;
        }
        index
    }

    pub(crate) fn first(&self) -> Option<(T, I)> {
        self.first.map(|(due, id, _)| (due, id))
    }

    #[cfg(test)]
    pub(crate) fn heap_bytes(&self) -> usize {
        self.levels
            .iter()
            .map(|level| std::mem::size_of_val(&**level))
            .sum::<usize>()
            + self.levels.capacity() * size_of::<Level<T, I>>()
            + self.free.capacity() * size_of::<u32>()
    }

    pub(crate) fn set(&mut self, slot: &mut Option<u32>, due: T, id: I) {
        // Owners bound admission before insertion and release on removal.
        if slot.is_none() && self.free.is_empty() {
            self.grow();
        }
        let index = match *slot {
            Some(index) => index,
            None => *slot.insert(self.take()),
        };
        let key = (due, id, index);
        let mut row = index as usize;
        debug_assert!(self.levels[0][row].is_none());
        for level in &mut self.levels {
            if level[row].is_some_and(|old| old <= key) {
                return;
            }
            level[row] = Some(key);
            row /= WIDTH;
        }
        if self.first.is_none_or(|old| key < old) {
            self.first = Some(key);
        }
    }

    pub(crate) fn cancel(&mut self, slot: Option<u32>) {
        let Some(mut row) = slot.map(|i| i as usize) else {
            return;
        };
        let Some(key) = self.levels[0][row] else {
            return;
        };
        let mut replacement = None;
        for level in &mut self.levels {
            if level[row] != Some(key) {
                return;
            }
            level[row] = replacement;
            row /= WIDTH;
            let start = row * WIDTH;
            replacement = level[start..(start + WIDTH).min(level.len())]
                .iter()
                .flatten()
                .min()
                .copied();
        }
        if self.first == Some(key) {
            self.first = replacement;
        }
    }

    pub(crate) fn release(&mut self, slot: Option<u32>) {
        if let Some(index) = slot {
            self.cancel(slot);
            if index as usize >= self.len() / 2 {
                self.high += 1;
            }
            self.free.push(Reverse(index));
            if self.lazy {
                self.shrink();
            }
        }
    }

    pub(crate) fn fire(&mut self, now: T) -> Option<I> {
        let (due, id, index) = self.first?;
        if due > now {
            return None;
        }
        self.cancel(Some(index));
        Some(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::BTreeSet, time::Duration};

    #[test]
    fn exact_deadlines_match_ordered_set_across_cancellation_and_slot_reuse() {
        let start = Instant::now();
        for (count, lazy) in [8, 16, 17, 255, 256, 257, 4000]
            .into_iter()
            .flat_map(|count| [(count, false), (count, true)])
        {
            let mut timers = if lazy {
                Timers::lazy()
            } else {
                Timers::new(count)
            };
            // The hub reserves 256 bytes per link for session indices.
            assert!(timers.heap_bytes() <= 48 * count);
            let mut handles = vec![None; count];
            let mut ordered = BTreeSet::new();
            for round in 0..3 {
                let id = |i: usize| u64::MAX - i as u64;
                let due = |i: usize| {
                    let offset = if round == 0 {
                        1
                    } else {
                        1 + (i * 31 + round) % 73
                    };
                    start + Duration::from_nanos(offset as u64)
                };
                for (i, handle) in handles.iter_mut().enumerate() {
                    timers.set(handle, due(i), id(i));
                    assert!(ordered.insert((due(i), id(i))));
                    assert_eq!(timers.first(), ordered.first().copied());
                }
                assert!(timers.fire(start).is_none());
                for i in (0..count).step_by(3) {
                    timers.release(handles[i].take());
                    assert!(ordered.remove(&(due(i), id(i))));
                    assert_eq!(timers.first(), ordered.first().copied());
                }
                for i in (1..count).step_by(3) {
                    timers.cancel(handles[i]);
                    assert!(ordered.remove(&(due(i), id(i))));
                    timers.set(&mut handles[i], start, id(i));
                    assert!(ordered.insert((start, id(i))));
                    assert_eq!(timers.first(), ordered.first().copied());
                }
                while let Some((when, expected)) = ordered.pop_first() {
                    assert_eq!(timers.fire(when), Some(expected));
                    assert_eq!(timers.first(), ordered.first().copied());
                }
                assert!(timers.fire(start + Duration::from_secs(1)).is_none());
            }
            // A lazy table doubles to the slots used at once.
            let slots = if lazy {
                count.next_power_of_two().max(WIDTH)
            } else {
                count
            };
            assert_eq!(timers.len(), slots);
            assert!(timers.heap_bytes() <= 48 * slots);
            for handle in handles {
                timers.release(handle);
            }
            // With every slot free a lazy table holds nothing.
            if lazy {
                assert_eq!(timers.heap_bytes(), 0);
            } else {
                assert_eq!(timers.free.len(), slots);
            }
        }
    }

    #[test]
    fn a_lazy_table_halves_as_slots_free_and_keeps_a_slot_still_held() {
        let start = Instant::now();
        let mut timers = Timers::<Instant, u64>::lazy();
        let mut handles = vec![None; 1024];
        for (at, handle) in handles.iter_mut().enumerate() {
            timers.set(handle, start + Duration::from_nanos(at as u64), at as u64);
        }
        assert_eq!(timers.len(), 1024);
        // One slot near the top is still held: the table keeps its size.
        for handle in &mut handles[..1000] {
            timers.release(handle.take());
        }
        for handle in &mut handles[1001..] {
            timers.release(handle.take());
        }
        assert_eq!(timers.len(), 1024);
        assert_eq!(
            timers.first(),
            Some((start + Duration::from_nanos(1000), 1000))
        );
        // New entries take the lowest free slots, so the top half frees.
        let mut low = vec![None; 10];
        for (at, handle) in low.iter_mut().enumerate() {
            timers.set(handle, start, at as u64);
        }
        assert!(low.iter().all(|slot| slot.is_some_and(|index| index < 10)));
        timers.release(handles[1000].take());
        // Ten held: halved while a quarter or fewer are taken.
        assert_eq!(timers.len(), 32);
        assert_eq!(timers.first(), Some((start, 0)));
        for (at, handle) in low.iter_mut().enumerate() {
            assert_eq!(timers.fire(start), Some(at as u64));
            timers.release(handle.take());
        }
        assert_eq!(timers.heap_bytes(), 0);
    }
}
