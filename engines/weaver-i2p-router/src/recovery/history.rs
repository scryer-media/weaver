// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Per-router observations. Only changes to durable rows can create
//! tombstones, even if every new peer is evicted before the next save.

use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};

use crate::{Delta, HistoryBytes, RouterHash, StoredHistory, UnixSeconds};

pub(super) const LIMIT: usize = 2600;
pub(super) const AGE: u64 = 36 * 3600;
const FORMAT: u32 = 1;

#[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
pub struct Profile {
    pub successes: u32,
    pub failures: u32,
    pub last_response_ms: Option<u32>,
}

impl Profile {
    fn encode(self) -> HistoryBytes {
        let mut data = [0; 13];
        data[..4].copy_from_slice(&self.successes.to_be_bytes());
        data[4..8].copy_from_slice(&self.failures.to_be_bytes());
        if let Some(ms) = self.last_response_ms {
            data[8] = 1;
            data[9..].copy_from_slice(&ms.to_be_bytes());
        }
        HistoryBytes::new(Bytes::copy_from_slice(&data)).expect("fixed size")
    }

    fn decode(bytes: &HistoryBytes) -> Option<Self> {
        let data: &[u8; 13] = bytes.as_bytes().as_ref().try_into().ok()?;
        Some(Self {
            successes: u32::from_be_bytes(*data.first_chunk()?),
            failures: u32::from_be_bytes(data[4..8].try_into().ok()?),
            last_response_ms: match data[8] {
                0 if data[9..] == [0; 4] => None,
                1 => Some(u32::from_be_bytes(*data.last_chunk()?)),
                _ => return None,
            },
        })
    }
}

struct Entry {
    profile: Profile,
    used: UnixSeconds,
    persisted: bool,
}

#[derive(Default)]
pub(super) struct History {
    entries: BTreeMap<RouterHash, Entry>,
    oldest: BTreeSet<(UnixSeconds, RouterHash)>,
    dirty: BTreeSet<RouterHash>,
    removed: BTreeSet<RouterHash>,
}

impl History {
    pub fn get(&self, hash: &RouterHash, now: UnixSeconds) -> Option<Profile> {
        let row = self.entries.get(hash)?;
        (row.used.0 >= now.0.saturating_sub(AGE)).then_some(row.profile)
    }

    pub fn restore(&mut self, row: StoredHistory, now: UnixSeconds) {
        if row.format_version == FORMAT
            && row.last_used_at <= now
            && row.last_used_at.0 >= now.0.saturating_sub(AGE)
            && let Some(profile) = Profile::decode(&row.history)
        {
            self.oldest.insert((row.last_used_at, row.hash));
            self.entries.insert(
                row.hash,
                Entry {
                    profile,
                    used: row.last_used_at,
                    persisted: true,
                },
            );
        } else {
            self.removed.insert(row.hash);
        }
    }

    pub fn observe(&mut self, hash: RouterHash, now: UnixSeconds, response_ms: Option<u32>) {
        self.expire(now);
        let entry = self.entries.entry(hash).or_insert_with(|| Entry {
            profile: Profile::default(),
            used: now,
            // Keep any tombstone until save. A rejected record may
            // carry a future date that would suppress this replacement.
            persisted: false,
        });
        self.oldest.remove(&(entry.used, hash));
        // A wall-clock adjustment cannot make a new observation look
        // older than the stored row and suppress its counters on upsert.
        entry.used = entry.used.max(now);
        if let Some(ms) = response_ms {
            entry.profile.successes = entry.profile.successes.saturating_add(1);
            entry.profile.last_response_ms = Some(ms);
        } else {
            entry.profile.failures = entry.profile.failures.saturating_add(1);
        }
        self.oldest.insert((entry.used, hash));
        self.dirty.insert(hash);
        self.expire(now);
    }

    pub fn expire(&mut self, now: UnixSeconds) {
        while let Some(&(used, hash)) = self.oldest.first() {
            if self.entries.len() <= LIMIT && used.0 >= now.0.saturating_sub(AGE) {
                break;
            }
            self.oldest.pop_first();
            self.dirty.remove(&hash);
            if self.entries.remove(&hash).unwrap().persisted {
                self.removed.insert(hash);
            }
        }
    }

    pub fn change_counts(&self) -> (usize, usize) {
        (self.dirty.len(), self.removed.len())
    }

    pub fn changes(&self, delta: &mut Delta) {
        delta.history = self
            .dirty
            .iter()
            .map(|&hash| {
                let row = &self.entries[&hash];
                StoredHistory {
                    hash,
                    last_used_at: row.used,
                    format_version: FORMAT,
                    history: row.profile.encode(),
                }
            })
            .collect();
        delta.history_removed.extend(&self.removed);
    }

    pub fn saved(&mut self) {
        for hash in &self.dirty {
            self.entries.get_mut(hash).unwrap().persisted = true;
        }
        self.dirty.clear();
        self.removed.clear();
    }

    pub fn retry(&mut self, written: Vec<RouterHash>, removed: Vec<RouterHash>) {
        // Retry with the latest observation, never the stale snapshot. The
        // store applies deletes before upserts, including for a replacement.
        self.dirty
            .extend(written.into_iter().filter(|h| self.entries.contains_key(h)));
        self.removed.extend(removed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_preserves_newer_observations_and_rejected_record_deletions() {
        let mut history = History::default();
        let hash = RouterHash::new([1; 32]);
        let expired = RouterHash::new([2; 32]);
        let now = UnixSeconds(100);
        history.restore(
            StoredHistory {
                hash,
                last_used_at: UnixSeconds(999),
                format_version: FORMAT,
                history: Profile::default().encode(),
            },
            now,
        );
        history.observe(hash, now, Some(1));
        history.observe(expired, now, None);
        let mut first = Delta::default();
        history.changes(&mut first);
        assert_eq!(first.history_removed, [hash]);
        history.saved();
        history.observe(hash, UnixSeconds(101), Some(2));
        history.expire(UnixSeconds(101 + AGE));
        history.retry(vec![hash, expired], first.history_removed);
        let mut retried = Delta::default();
        history.changes(&mut retried);
        assert_eq!(retried.history_removed, [hash, expired]);
        assert_eq!(retried.history.len(), 1);
        assert_eq!(retried.history[0].hash, hash);
        assert_eq!(retried.history[0].last_used_at, UnixSeconds(101));
        assert_eq!(
            Profile::decode(&retried.history[0].history)
                .unwrap()
                .successes,
            2
        );
    }
}
