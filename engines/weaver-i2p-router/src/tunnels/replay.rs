// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Keep at least 421 seconds of authenticated ephemeral keys in eight
//! fixed-size buckets of one period each. A bucket admits at most `CAP`
//! keys: at that load, a fresh key matches one of the eight live buckets
//! by chance at most once in 1,000 openings. Past it, openings are still
//! answered but not recorded until the next period begins, so a flood never
//! raises the false-match rate. An opening that is not recorded could be a
//! replay, so it takes a free slot or one whose session never carried data,
//! and is refused only when every slot carries data. A match only rejects
//! an opening, never traffic on an existing session.

use aws_lc_rs::digest::{SHA256, digest};

const PERIOD: u32 = 61;
const BUCKETS: usize = 8;
const WORDS: usize = 2048;
const HASHES: usize = 6;
/// The largest load n with BUCKETS * (1 - e^(-HASHES n / bits))^HASHES
/// at or under 1/1000, rounded down; the bound is checked in the tests.
pub(crate) const CAP: u32 = 5500;
/// What one period's bucket holds once allocated.
pub(crate) const BUCKET_BYTES: usize = WORDS * size_of::<u64>() + size_of::<Bucket>();

struct Bucket {
    epoch: u32,
    count: u32,
    bits: Vec<u64>,
}

pub(crate) struct Replay {
    buckets: [Option<Bucket>; BUCKETS],
}

impl Default for Replay {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| None),
        }
    }
}

impl Replay {
    fn indexes(key: &[u8; 32]) -> [usize; HASHES] {
        let hash = digest(&SHA256, key);
        std::array::from_fn(|i| {
            u32::from_be_bytes(hash.as_ref()[4 * i..4 * i + 4].try_into().unwrap()) as usize
                % (WORDS * 64)
        })
    }

    pub fn contains(&self, key: &[u8; 32], now: u32) -> bool {
        let indexes = Self::indexes(key);
        self.buckets.iter().flatten().any(|bucket| {
            (now / PERIOD).saturating_sub(bucket.epoch) < BUCKETS as u32
                && indexes
                    .iter()
                    .all(|&i| bucket.bits[i / 64] & (1u64 << (i % 64)) != 0)
        })
    }

    /// Whether the current period's bucket can record another key.
    pub fn admits(&self, now: u32) -> bool {
        let epoch = now / PERIOD;
        self.buckets[epoch as usize % BUCKETS]
            .as_ref()
            .is_none_or(|bucket| bucket.epoch != epoch || bucket.count < CAP)
    }

    /// The bytes the allocated buckets hold.
    pub fn bytes(&self) -> usize {
        self.buckets.iter().flatten().count() * BUCKET_BYTES
    }

    /// The bytes recording a key at `now` would allocate: a bucket for a
    /// period whose slot holds none.
    pub fn growth(&self, now: u32) -> usize {
        let epoch = now / PERIOD;
        if self.buckets[epoch as usize % BUCKETS].is_some() {
            0
        } else {
            BUCKET_BYTES
        }
    }

    /// Allocate the bucket for `now`'s period, if its slot holds none.
    pub fn open(&mut self, now: u32) {
        let epoch = now / PERIOD;
        self.buckets[epoch as usize % BUCKETS].get_or_insert_with(|| Bucket {
            epoch,
            count: 0,
            bits: vec![0; WORDS],
        });
    }

    /// When the oldest bucket can no longer match, if any is held.
    pub fn deadline(&self) -> Option<u32> {
        self.buckets
            .iter()
            .flatten()
            .map(|bucket| (bucket.epoch + BUCKETS as u32).saturating_mul(PERIOD))
            .min()
    }

    /// Free every bucket that can no longer match at `now`.
    pub fn expire(&mut self, now: u32) {
        for slot in &mut self.buckets {
            if slot
                .as_ref()
                .is_some_and(|bucket| (now / PERIOD).saturating_sub(bucket.epoch) >= BUCKETS as u32)
            {
                *slot = None;
            }
        }
    }

    /// Record an opening's key while the current period has room; past
    /// `CAP` the key is not recorded. Returns whether it was.
    pub fn insert(&mut self, key: &[u8; 32], now: u32) -> bool {
        let epoch = now / PERIOD;
        self.open(now);
        let Some(bucket) = &mut self.buckets[epoch as usize % BUCKETS] else {
            return false;
        };
        if bucket.epoch != epoch {
            bucket.epoch = epoch;
            bucket.count = 0;
            bucket.bits.fill(0);
        }
        if bucket.count >= CAP {
            return false;
        }
        bucket.count += 1;
        for i in Self::indexes(key) {
            bucket.bits[i / 64] |= 1u64 << (i % 64);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(n: u64, salt: u8) -> [u8; 32] {
        let mut key = [salt; 32];
        key[..8].copy_from_slice(&n.to_be_bytes());
        key
    }

    fn window_rate(load: u32) -> f64 {
        let bits = (WORDS * 64) as f64;
        let fill = 1.0 - (-(HASHES as f64) * f64::from(load) / bits).exp();
        BUCKETS as f64 * fill.powi(HASHES as i32)
    }

    #[test]
    fn the_cap_is_the_largest_load_within_one_false_match_in_a_thousand() {
        assert!(window_rate(CAP) <= 1e-3);
        assert!(window_rate(CAP + CAP / 100) > 1e-3);
    }

    #[test]
    fn keeps_a_full_window_and_records_nothing_past_the_cap() {
        let mut recent = Replay::default();
        for period in 0..BUCKETS as u32 {
            let now = period * PERIOD;
            for n in 0..u64::from(CAP) {
                assert!(recent.admits(now));
                assert!(recent.insert(&key(n, period as u8), now));
            }
            assert!(!recent.admits(now));
            // Past the cap a key is not recorded and the bucket is unchanged.
            assert!(!recent.insert(&key(u64::MAX, 0xee), now));
            assert!(!recent.contains(&key(u64::MAX, 0xee), now));
        }
        let now = (BUCKETS as u32 - 1) * PERIOD;
        assert!(recent.contains(&key(0, 0), now));
        let fresh = 100_000;
        let matched = (0..fresh)
            .filter(|&n| recent.contains(&key(n, 0xa5), now))
            .count();
        assert!(matched * 1000 <= fresh as usize, "{matched}");
        // The next period starts an empty bucket.
        assert!(recent.admits(BUCKETS as u32 * PERIOD));
        assert!(recent.contains(&key(0, 0), 60 + 421));
        assert!(!recent.contains(&key(0, 0), BUCKETS as u32 * PERIOD + PERIOD));
    }

    #[test]
    fn buckets_are_allocated_by_use_and_freed_once_they_cannot_match() {
        let mut recent = Replay::default();
        assert_eq!((recent.bytes(), recent.deadline()), (0, None));
        assert_eq!(recent.growth(0), BUCKET_BYTES);
        recent.insert(&key(1, 0), 0);
        assert_eq!(recent.growth(PERIOD - 1), 0);
        recent.insert(&key(2, 0), 3 * PERIOD);
        assert_eq!(recent.bytes(), 2 * BUCKET_BYTES);
        let first = recent.deadline().unwrap();
        assert_eq!(first, BUCKETS as u32 * PERIOD);
        // The key matches up to the bucket's end and not after.
        recent.expire(first - 1);
        assert!(recent.contains(&key(1, 0), first - 1));
        assert_eq!(recent.bytes(), 2 * BUCKET_BYTES);
        recent.expire(first);
        assert_eq!(recent.bytes(), BUCKET_BYTES);
        recent.expire(recent.deadline().unwrap());
        assert_eq!((recent.bytes(), recent.deadline()), (0, None));
    }
}
