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

    /// Record an opening's key while the current period has room; past
    /// `CAP` the key is not recorded. Returns whether it was.
    pub fn insert(&mut self, key: &[u8; 32], now: u32) -> bool {
        let epoch = now / PERIOD;
        let bucket = self.buckets[epoch as usize % BUCKETS].get_or_insert_with(|| Bucket {
            epoch,
            count: 0,
            bits: vec![0; WORDS],
        });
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
}
