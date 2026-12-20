//! Directory slots ordered by published time, in one bucket an hour.
//!
//! A bucket is sorted only when its oldest slots are asked for, newest
//! first so the oldest sits at the end and leaves without a shift. Slots
//! are four bytes in their bucket and four in the place column, where an
//! ordered set of `(published, hash)` keys costs ten times that.

use std::collections::BTreeMap;

use crate::RouterHash;

const HOUR_MS: u64 = 3_600_000;
// Not in the wheel.
const NOWHERE: u32 = u32::MAX;
// A removal this near the end of a sorted bucket shifts the tail rather
// than breaking the order.
const SHIFT_MOST: usize = 64;

/// The order of slots: published time, then hash.
#[derive(Clone, Copy)]
pub(crate) struct Keys<'a> {
    pub(crate) published: &'a [u64],
    pub(crate) hash: &'a [RouterHash],
}

impl Keys<'_> {
    fn key(&self, slot: u32) -> (u64, &RouterHash) {
        (self.published[slot as usize], &self.hash[slot as usize])
    }

    fn hour(&self, slot: u32) -> u64 {
        self.published[slot as usize] / HOUR_MS
    }
}

#[derive(Default)]
struct Bucket {
    slots: Vec<u32>,
    // Newest first.
    sorted: bool,
}

#[derive(Default)]
pub(crate) struct Wheel {
    hours: BTreeMap<u64, Bucket>,
    // Each slot's place in its bucket.
    at: Vec<u32>,
    len: usize,
}

impl Wheel {
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    /// Gives back the place column past `slots`, none of which is in the
    /// wheel: the directory gave those rows' charge back.
    pub(crate) fn truncate(&mut self, slots: usize) {
        debug_assert!(self.at.iter().skip(slots).all(|&at| at == NOWHERE));
        self.at.truncate(slots);
        self.at.shrink_to(slots);
    }

    /// Adds `slot`, whose key must not change until it is removed.
    pub(crate) fn insert(&mut self, keys: Keys<'_>, slot: u32) {
        let i = slot as usize;
        if self.at.len() <= i {
            self.at.resize(i + 1, NOWHERE);
        }
        debug_assert_eq!(self.at[i], NOWHERE);
        let bucket = self.hours.entry(keys.hour(slot)).or_default();
        match bucket.slots.last() {
            None => bucket.sorted = true,
            Some(&last) => bucket.sorted &= keys.key(slot) < keys.key(last),
        }
        self.at[i] = bucket.slots.len() as u32;
        bucket.slots.push(slot);
        self.len += 1;
    }

    pub(crate) fn remove(&mut self, keys: Keys<'_>, slot: u32) -> bool {
        let Some(at) = self.at.get_mut(slot as usize) else {
            return false;
        };
        let i = std::mem::replace(at, NOWHERE) as usize;
        if i == NOWHERE as usize {
            return false;
        }
        let hour = keys.hour(slot);
        let bucket = self.hours.get_mut(&hour).expect("slot in its hour");
        let len = bucket.slots.len();
        if bucket.sorted && len - 1 - i <= SHIFT_MOST {
            bucket.slots.remove(i);
            for (j, &moved) in bucket.slots.iter().enumerate().skip(i) {
                self.at[moved as usize] = j as u32;
            }
        } else {
            bucket.slots.swap_remove(i);
            if let Some(&moved) = bucket.slots.get(i) {
                self.at[moved as usize] = i as u32;
                bucket.sorted = false;
            }
        }
        if bucket.slots.is_empty() {
            self.hours.remove(&hour);
        } else if bucket.slots.len() * 4 <= bucket.slots.capacity() {
            bucket.slots.shrink_to_fit();
        }
        self.len -= 1;
        true
    }

    /// The two oldest slots, oldest first.
    pub(crate) fn oldest_two(&mut self, keys: Keys<'_>) -> [Option<u32>; 2] {
        let mut two = [None; 2];
        let mut n = 0;
        for bucket in self.hours.values_mut() {
            if !bucket.sorted {
                bucket
                    .slots
                    .sort_unstable_by(|&a, &b| keys.key(b).cmp(&keys.key(a)));
                for (j, &slot) in bucket.slots.iter().enumerate() {
                    self.at[slot as usize] = j as u32;
                }
                bucket.sorted = true;
            }
            for &slot in bucket.slots.iter().rev().take(2 - n) {
                two[n] = Some(slot);
                n += 1;
            }
            if n == 2 {
                break;
            }
        }
        two
    }

    pub(crate) fn oldest(&mut self, keys: Keys<'_>) -> Option<u32> {
        self.oldest_two(keys)[0]
    }

    /// The published time of the `n`th newest slot, from zero.
    pub(crate) fn nth_newest(&self, keys: Keys<'_>, n: usize) -> Option<u64> {
        let mut skipped = 0;
        for bucket in self.hours.values().rev() {
            let len = bucket.slots.len();
            if skipped + len <= n {
                skipped += len;
                continue;
            }
            let k = n - skipped;
            if bucket.sorted {
                return Some(keys.published[bucket.slots[k] as usize]);
            }
            let mut dates: Vec<u64> = (bucket.slots.iter())
                .map(|&s| keys.published[s as usize])
                .collect();
            let (_, &mut date, _) = dates.select_nth_unstable_by(k, |a, b| b.cmp(a));
            return Some(date);
        }
        None
    }

    /// Bytes held for each slot: its place, and its entry in a bucket.
    pub(crate) const SLOT_BYTES: usize = 2 * size_of::<u32>();
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Env, sim::Simulation};
    use std::collections::BTreeSet;
    use std::time::UNIX_EPOCH;

    // Filled and drained, the wheel's buckets go and its place column
    // gives its room back once the rows past the live ones are given back.
    #[test]
    fn a_drained_wheel_gives_its_room_back() {
        let n = 4_096u32;
        let published: Vec<u64> = (0..u64::from(n)).map(|i| i % 4 * HOUR_MS).collect();
        let hash: Vec<RouterHash> = (0..n)
            .map(|i| RouterHash::new([u8::try_from(i % 251).unwrap(); 32]))
            .collect();
        let keys = Keys {
            published: &published,
            hash: &hash,
        };
        let mut wheel = Wheel::default();
        for slot in 0..n {
            wheel.insert(keys, slot);
        }
        assert!(wheel.at.capacity() >= n as usize);
        for slot in 0..n {
            assert!(wheel.remove(keys, slot));
        }
        assert_eq!(wheel.len(), 0);
        assert!(wheel.hours.is_empty());
        wheel.truncate(0);
        assert_eq!(wheel.at.capacity(), 0);
    }

    #[test]
    fn the_wheel_orders_slots_as_an_ordered_set_of_their_keys_would() {
        let mut env = Simulation::new(UNIX_EPOCH).env(5);
        let n = 3_000u32;
        let mut published = Vec::new();
        let mut hash = Vec::new();
        for _ in 0..n {
            let mut bytes = [0u8; 40];
            env.fill(&mut bytes);
            // Few distinct hours, many ties within a millisecond.
            let ms = u64::from_le_bytes(bytes[..8].try_into().unwrap()) % (40 * HOUR_MS) / 7 * 7;
            published.push(ms);
            hash.push(RouterHash::new(bytes[8..].try_into().unwrap()));
        }
        let keys = Keys {
            published: &published,
            hash: &hash,
        };
        let mut wheel = Wheel::default();
        let mut set = BTreeSet::new();
        let mut choice = [0u8; 4];
        for step in 0..20_000u32 {
            env.fill(&mut choice);
            let slot = u32::from_le_bytes(choice) % n;
            if set.remove(&(published[slot as usize], hash[slot as usize], slot)) {
                assert!(wheel.remove(keys, slot));
            } else {
                set.insert((published[slot as usize], hash[slot as usize], slot));
                wheel.insert(keys, slot);
            }
            if step % 7 == 0 {
                // Take the oldest, as the expiry sweep does.
                let want: Vec<_> = set.iter().take(2).map(|&(_, _, s)| s).collect();
                let got: Vec<_> = wheel.oldest_two(keys).into_iter().flatten().collect();
                assert_eq!(got, want);
                if let Some(&first) = want.first() {
                    set.pop_first();
                    assert!(wheel.remove(keys, first));
                }
            }
            if step % 101 == 0 {
                for k in [0, 1, 89, 500] {
                    let want = set.iter().rev().nth(k).map(|&(date, _, _)| date);
                    assert_eq!(wheel.nth_newest(keys, k), want);
                }
            }
            assert_eq!(wheel.len(), set.len());
        }
    }
}
