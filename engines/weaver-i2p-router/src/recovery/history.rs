// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Per-router observations. Only changes to durable rows can create
//! tombstones, even if every new peer is evicted before the next save.
//!
//! Counts halve every six hours. A pool builds a tunnel about every few
//! minutes, so a peer in regular use gains tens of results within one
//! half-life: what it did in the last few hours outweighs what it did
//! the day before, and a peer that failed long ago becomes cold again.

use bytes::Bytes;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU8,
};

use crate::{Delta, HistoryBytes, RouterHash, StoredHistory, UnixSeconds};

pub(super) const LIMIT: usize = 2600;
pub(super) const AGE: u64 = 36 * 3600;
pub(super) const HALF_LIFE: u64 = 6 * 3600;
const FORMAT: u32 = 3;

/// The weight of one whole build result. A silent build is shared by its
/// hops; 840 divides evenly by every hop count up to eight.
pub const UNIT: u32 = 840;

/// What one tunnel build says about one of its hops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The tunnel was built, and its reply came back after `ms`.
    Built { ms: u32 },
    /// This hop refused the build in an authenticated reply.
    Refused,
    /// No reply came back. Any one of the build's `hops` may have dropped
    /// it, so each carries an equal share of one failure.
    Silent { hops: NonZeroU8 },
}

/// Counts are in [`UNIT`]s of one whole result.
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
pub struct Profile {
    pub successes: u32,
    pub failures: u32,
    pub last_response_ms: Option<u32>,
}

impl Profile {
    /// `behind` is how far the last halving lies before the row's use.
    fn encode(self, behind: u32) -> HistoryBytes {
        let mut data = [0; 17];
        data[..4].copy_from_slice(&self.successes.to_be_bytes());
        data[4..8].copy_from_slice(&self.failures.to_be_bytes());
        if let Some(ms) = self.last_response_ms {
            data[8] = 1;
            data[9..13].copy_from_slice(&ms.to_be_bytes());
        }
        data[13..].copy_from_slice(&behind.to_be_bytes());
        HistoryBytes::new(Bytes::copy_from_slice(&data)).expect("fixed size")
    }

    fn decode(bytes: &HistoryBytes) -> Option<(Self, u32)> {
        let data: &[u8; 17] = bytes.as_bytes().as_ref().try_into().ok()?;
        let profile = Self {
            successes: u32::from_be_bytes(*data.first_chunk()?),
            failures: u32::from_be_bytes(data[4..8].try_into().ok()?),
            last_response_ms: match data[8] {
                0 if data[9..13] == [0; 4] => None,
                1 => Some(u32::from_be_bytes(data[9..13].try_into().ok()?)),
                _ => return None,
            },
        };
        let behind = u32::from_be_bytes(*data.last_chunk()?);
        (u64::from(behind) < HALF_LIFE).then_some((profile, behind))
    }

    /// Halve the counts once for each whole half-life since `since`, and
    /// return the time of the last halving.
    fn decayed(mut self, since: UnixSeconds, now: UnixSeconds) -> (Self, UnixSeconds) {
        let halvings = now.0.saturating_sub(since.0) / HALF_LIFE;
        let shift = halvings.min(32) as u32;
        self.successes = self.successes.checked_shr(shift).unwrap_or(0);
        self.failures = self.failures.checked_shr(shift).unwrap_or(0);
        (self, UnixSeconds(since.0 + halvings * HALF_LIFE))
    }
}

struct Entry {
    profile: Profile,
    // When the counts were last halved. Never after `used`.
    since: UnixSeconds,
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
        (row.used.0 >= now.0.saturating_sub(AGE)).then(|| row.profile.decayed(row.since, now).0)
    }

    pub fn restore(&mut self, row: StoredHistory, now: UnixSeconds) {
        if row.format_version == FORMAT
            && row.last_used_at <= now
            && row.last_used_at.0 >= now.0.saturating_sub(AGE)
            && let Some((profile, behind)) = Profile::decode(&row.history)
        {
            self.oldest.insert((row.last_used_at, row.hash));
            self.entries.insert(
                row.hash,
                Entry {
                    profile,
                    since: UnixSeconds(row.last_used_at.0.saturating_sub(behind.into())),
                    used: row.last_used_at,
                    persisted: true,
                },
            );
        } else {
            self.removed.insert(row.hash);
        }
    }

    pub fn observe(&mut self, hash: RouterHash, now: UnixSeconds, outcome: Outcome) {
        self.expire(now);
        let entry = self.entries.entry(hash).or_insert_with(|| Entry {
            profile: Profile::default(),
            since: now,
            used: now,
            // Keep any tombstone until save. A rejected record may
            // carry a future date that would suppress this replacement.
            persisted: false,
        });
        self.oldest.remove(&(entry.used, hash));
        // A wall-clock adjustment cannot make a new observation look
        // older than the stored row and suppress its counters on upsert.
        entry.used = entry.used.max(now);
        (entry.profile, entry.since) = entry.profile.decayed(entry.since, entry.used);
        let profile = &mut entry.profile;
        match outcome {
            Outcome::Built { ms } => {
                profile.successes = profile.successes.saturating_add(UNIT);
                profile.last_response_ms = Some(ms);
            }
            Outcome::Refused => profile.failures = profile.failures.saturating_add(UNIT),
            Outcome::Silent { hops } => {
                let share = UNIT / u32::from(hops.get());
                profile.failures = profile.failures.saturating_add(share);
            }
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
                    history: row
                        .profile
                        .encode((row.used.0 - row.since.0).min(HALF_LIFE - 1) as u32),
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
                history: Profile::default().encode(0),
            },
            now,
        );
        history.observe(hash, now, Outcome::Built { ms: 1 });
        history.observe(expired, now, Outcome::Refused);
        let mut first = Delta::default();
        history.changes(&mut first);
        assert_eq!(first.history_removed, [hash]);
        history.saved();
        history.observe(hash, UnixSeconds(101), Outcome::Built { ms: 2 });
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
                .0
                .successes,
            2 * UNIT
        );
    }

    #[test]
    fn a_refusal_costs_one_failure_and_silence_a_share_per_hop() {
        let now = UnixSeconds(1_000);
        let [built, refused, silent] = [1, 2, 3].map(|n| RouterHash::new([n; 32]));
        let mut history = History::default();
        history.observe(built, now, Outcome::Built { ms: 30 });
        history.observe(refused, now, Outcome::Refused);
        let hops = NonZeroU8::new(3).unwrap();
        for _ in 0..3 {
            history.observe(silent, now, Outcome::Silent { hops });
        }
        let get = |hash| history.get(&hash, now).unwrap();
        assert_eq!(
            get(built),
            Profile {
                successes: UNIT,
                failures: 0,
                last_response_ms: Some(30),
            }
        );
        assert_eq!((get(refused).successes, get(refused).failures), (0, UNIT));
        // Three silent three-hop builds weigh as much as one refusal.
        assert_eq!((get(silent).successes, get(silent).failures), (0, UNIT));
        for hops in 1..=8 {
            assert_eq!(UNIT % hops, 0);
        }
    }

    #[test]
    fn counts_halve_each_half_life_and_the_halving_point_survives_a_save() {
        let hash = RouterHash::new([1; 32]);
        let start = UnixSeconds(1_000_000);
        let mut history = History::default();
        for _ in 0..8 {
            history.observe(hash, start, Outcome::Built { ms: 5 });
        }
        history.observe(hash, start, Outcome::Refused);
        let at = |h: &History, s: u64| h.get(&hash, UnixSeconds(start.0 + s)).unwrap();
        assert_eq!(at(&history, HALF_LIFE - 1).successes, 8 * UNIT);
        assert_eq!(at(&history, HALF_LIFE).successes, 4 * UNIT);
        assert_eq!(at(&history, HALF_LIFE).failures, UNIT / 2);
        assert_eq!(at(&history, 3 * HALF_LIFE).successes, UNIT);
        // Frequent use does not postpone the halving.
        let later = UnixSeconds(start.0 + HALF_LIFE / 2);
        for _ in 0..4 {
            history.observe(hash, later, Outcome::Refused);
        }
        let profile = at(&history, HALF_LIFE);
        assert_eq!(
            (profile.successes, profile.failures),
            (4 * UNIT, (5 * UNIT) / 2)
        );
        let mut delta = Delta::default();
        history.changes(&mut delta);
        let mut restored = History::default();
        restored.restore(delta.history.pop().unwrap(), later);
        let profile = at(&restored, HALF_LIFE);
        assert_eq!(
            (profile.successes, profile.failures),
            (4 * UNIT, (5 * UNIT) / 2)
        );
        // Recent failures now outweigh the older successes.
        for _ in 0..2 {
            restored.observe(hash, UnixSeconds(start.0 + HALF_LIFE), Outcome::Refused);
        }
        let profile = at(&restored, HALF_LIFE);
        assert!(profile.failures > profile.successes, "{profile:?}");
    }
}
