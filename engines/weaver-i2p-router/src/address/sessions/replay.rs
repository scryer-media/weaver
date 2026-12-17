// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Keep at least 421 seconds of authenticated ephemeral keys. A fixed-size
//! filter has no full-table failure mode. A match only rejects an opening,
//! never traffic on an existing session.

use aws_lc_rs::digest::{SHA256, digest};

const PERIOD: u32 = 61;
const BUCKETS: usize = 8;
const WORDS: usize = 2048;

pub(super) struct Replay {
    buckets: [Option<(u32, Vec<u64>)>; BUCKETS],
}

impl Default for Replay {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| None),
        }
    }
}

impl Replay {
    fn indexes(key: &[u8; 32]) -> [usize; 6] {
        let hash = digest(&SHA256, key);
        std::array::from_fn(|i| {
            u32::from_be_bytes(hash.as_ref()[4 * i..4 * i + 4].try_into().unwrap()) as usize
                % (WORDS * 64)
        })
    }

    pub fn contains(&self, key: &[u8; 32], now: u32) -> bool {
        let indexes = Self::indexes(key);
        self.buckets.iter().flatten().any(|(at, bucket)| {
            (now / PERIOD).saturating_sub(*at) < BUCKETS as u32
                && indexes
                    .iter()
                    .all(|&i| bucket[i / 64] & (1u64 << (i % 64)) != 0)
        })
    }

    pub fn insert(&mut self, key: &[u8; 32], now: u32) {
        let epoch = now / PERIOD;
        let (at, bucket) =
            self.buckets[epoch as usize % BUCKETS].get_or_insert_with(|| (epoch, vec![0; WORDS]));
        if *at != epoch {
            *at = epoch;
            bucket.fill(0);
        }
        for i in Self::indexes(key) {
            bucket[i / 64] |= 1u64 << (i % 64);
        }
    }
}

#[test]
fn keeps_a_full_window_under_more_than_a_thousand_opens() {
    let mut recent = Replay::default();
    for n in 0u64..4096 {
        let mut key = [0; 32];
        key[..8].copy_from_slice(&n.to_be_bytes());
        recent.insert(&key, 60);
    }
    assert!(recent.contains(&[0; 32], 60 + 421));
    assert!(!recent.contains(&[255; 32], 61));
    assert!(!recent.contains(&[0; 32], 60 + 488));
}
