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
    collections::{BTreeSet, HashMap},
    num::NonZeroU8,
    time::{Duration, Instant},
};

use crate::{
    Delta, HistoryBytes, RouterHash, StoredHistory, UnixSeconds,
    budget::{Budget, Class, Shrink, Storage, grown_table, ordered_bytes, table_bytes},
};
use weaver_i2p_proto::build;

pub(crate) const LIMIT: usize = 2600;
pub(crate) const AGE: u64 = 36 * 3600;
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
    /// This hop agreed in an authenticated reply that another hop
    /// refused, after `ms`. It counts as an agreement, as i2pd
    /// (`Tunnel.cpp:195-207`, `Profiling.cpp:198-202`) and Java
    /// (`BuildHandler.java:339-374`) count it.
    Agreed { ms: u32 },
    /// This hop refused the build in an authenticated reply.
    Refused,
    /// No reply came back. Any one of the build's `hops` may have dropped
    /// it, so each carries an equal share of one failure.
    Silent { hops: NonZeroU8 },
}

/// Why a hop refused a build, by the class of its reply code. The classes
/// and their lower bounds are Java's (`TunnelHistory.java:35-41`, sorted at
/// `incrementRejected`, `TunnelHistory.java:83-96`). Codes below the first
/// bound are refusals all the same, as i2pd counts any code above zero
/// (`Profiling.cpp:190-197`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decline {
    /// Refused at random under a flood of requests.
    Probabilistic,
    /// Refused for a passing processor, job or tunnel overload.
    Transient,
    /// Refused for bandwidth: what most routers send for any refusal.
    Bandwidth,
    /// Refused for a failure of the router itself.
    Critical,
}

/// Java's `TUNNEL_REJECT_TRANSIENT_OVERLOAD` (`TunnelHistory.java:37`).
const TRANSIENT_CODE: u8 = 20;
/// Java's `TUNNEL_REJECT_BANDWIDTH` (`TunnelHistory.java:39`).
const BANDWIDTH_CODE: u8 = 30;
/// Java's `TUNNEL_REJECT_CRIT` (`TunnelHistory.java:41`).
const CRITICAL_CODE: u8 = 50;

/// Java leaves out a peer that refused for bandwidth within the last 20 s
/// (`TunnelPeerSelector.java:223-227`): the first leave of a passing
/// refusal.
const BRIEF: Duration = Duration::from_secs(20);
/// i2pd treats a peer that declined as bad for 330 s
/// (`PEER_PROFILE_DECLINED_RECENTLY_INTERVAL`, `Profiling.h:47`, read at
/// `Profiling.cpp:256-263`): the longest leave of a passing refusal, and the
/// first of a critical one.
const RECENT: Duration = Duration::from_secs(330);
/// The longest decline interval i2pd defines
/// (`PEER_PROFILE_MAX_DECLINED_INTERVAL`, `Profiling.h:48`): the longest
/// leave of a critical refusal.
const LONGEST: Duration = Duration::from_secs(4400);

impl Decline {
    /// The class of a reply code, None for an agreement. An unnamed code
    /// takes the class of the range it falls in, as Java's
    /// `TunnelHistory` does.
    pub fn of(code: build::Code) -> Option<Self> {
        use build::Code;
        Some(match code {
            Code::Agree => return None,
            Code::Probabilistic => Self::Probabilistic,
            Code::Transient => Self::Transient,
            Code::Bandwidth => Self::Bandwidth,
            Code::Critical => Self::Critical,
            Code::Unknown(code) => match code {
                0..TRANSIENT_CODE => Self::Probabilistic,
                TRANSIENT_CODE..BANDWIDTH_CODE => Self::Transient,
                BANDWIDTH_CODE..CRITICAL_CODE => Self::Bandwidth,
                CRITICAL_CODE..=u8::MAX => Self::Critical,
            },
        })
    }

    /// How long selection leaves the hop out after the `streak`th refusal
    /// in a row: the class's first leave, doubled for each refusal before
    /// it, up to the class's longest.
    fn leave(self, streak: u8) -> Duration {
        let (first, longest) = match self {
            Self::Probabilistic | Self::Transient | Self::Bandwidth => (BRIEF, RECENT),
            Self::Critical => (RECENT, LONGEST),
        };
        let doubling = 2u32.saturating_pow(u32::from(streak.saturating_sub(1)));
        first.saturating_mul(doubling).min(longest)
    }
}

/// What each hop of a refused build replied, in path order: agreed, or
/// refused with the class of its code. Held without allocation: a build
/// names at most [`build::MAX`] hops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replies {
    hops: [(RouterHash, Option<Decline>); build::MAX],
    len: usize,
}

impl Replies {
    /// The codes of `codes` against the hops of `path` they belong to.
    pub fn of(path: &[RouterHash], codes: &build::Replies) -> Self {
        let mut replies = Self {
            hops: [(RouterHash::new([0; 32]), None); build::MAX],
            len: 0,
        };
        for ((index, code), slot) in codes.iter().zip(&mut replies.hops) {
            let Some(&hash) = path.get(index) else { break };
            *slot = (hash, Decline::of(code));
            replies.len += 1;
        }
        replies
    }

    pub fn iter(&self) -> impl Iterator<Item = (RouterHash, Option<Decline>)> + '_ {
        self.hops[..self.len].iter().copied()
    }

    /// Each hop that refused, and its refusal's class.
    pub fn refusals(self) -> impl Iterator<Item = (RouterHash, Decline)> {
        self.hops
            .into_iter()
            .take(self.len)
            .filter_map(|(hop, refused)| refused.map(|class| (hop, class)))
    }
}

/// What selection reads of one router, in one lookup.
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
pub struct Standing {
    pub profile: Option<Profile>,
    /// It refused a build, and its leave has not run out.
    pub declined: bool,
}

impl From<Option<Profile>> for Standing {
    fn from(profile: Option<Profile>) -> Self {
        Self {
            profile,
            declined: false,
        }
    }
}

/// Refusals in a row since the last accepted build, and when the leave of
/// the latest runs out. Kept in memory only: a restart forgets it.
#[derive(Clone, Copy)]
pub(crate) struct Declined {
    streak: u8,
    until: Instant,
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

// Entry flags: the slot has a profile, and the store holds a row for it.
const PRESENT: u8 = 1;
const STORED: u8 = 2;

/// One router's profile, in the slot its directory gives it.
#[derive(Default, Clone, Copy)]
pub(crate) struct Entry {
    profile: Profile,
    // When the counts were last halved. Never after `used`.
    since: u32,
    used: u32,
    flags: u8,
}

impl Entry {
    fn present(&self) -> bool {
        self.flags & PRESENT != 0
    }
}

/// What a slot's profile costs, held or not.
pub(crate) const ENTRY_BYTES: usize = size_of::<Entry>();

/// A profile and any leave it is on, carried to the slot a newer record of
/// the same router takes.
pub(crate) type Carried = (Entry, Option<Declined>);

fn seconds(now: UnixSeconds) -> u32 {
    now.0.min(u64::from(u32::MAX)) as u32
}

/// What the history's sets hold at most beyond each slot's [`Entry`]
/// (which the directory's row holds): `profiles` in the age order and the
/// dirty set (a subset of them), `leaves` in the leave order, a leave
/// table of `declined` capacity, and `tombstones` owed to the store. Each
/// profile holds room for the tombstone it leaves, so forgetting one never
/// needs more.
const fn sets_bytes(profiles: usize, leaves: usize, declined: usize, tombstones: usize) -> usize {
    ordered_bytes::<(u32, u32)>(profiles)
        + ordered_bytes::<u32>(profiles)
        + ordered_bytes::<(Instant, u32)>(leaves)
        + table_bytes::<(u32, Declined)>(declined)
        + ordered_bytes::<RouterHash>(profiles + tombstones)
}

/// The most the history's sets hold: [`LIMIT`] profiles, each on leave and
/// each leaving a tombstone. Sizing only; the history charges what it
/// holds as it grows.
pub(crate) const MAX_BYTES: usize = sets_bytes(LIMIT, LIMIT, grown_table(LIMIT), 0);

/// The profiles of a directory's routers, one per slot. A router's profile
/// leaves with it: removing the router forgets it, and a row the store
/// holds for it is deleted at the next checkpoint. At most [`LIMIT`] slots
/// hold one, the least recently used leaving first.
#[derive(Default)]
pub(crate) struct History {
    // None: nothing is charged (a test's history).
    budget: Option<Budget>,
    charge: Storage,
    entries: Vec<Entry>,
    // (used, slot) of every slot with a profile.
    oldest: BTreeSet<(u32, u32)>,
    dirty: BTreeSet<u32>,
    removed: BTreeSet<RouterHash>,
    declined: HashMap<u32, Declined>,
    // When each current leave runs out, one per router on leave.
    leaves: BTreeSet<(Instant, u32)>,
}

impl History {
    /// An empty history that charges its profiles and tombstones to
    /// `budget`'s Control class as they are created.
    pub fn charged(budget: Budget) -> Self {
        Self {
            budget: Some(budget),
            ..Self::default()
        }
    }

    // What the sets hold with `grow` more of each kind.
    fn want(&self, grow: Grow) -> usize {
        let leaves = self.leaves.len() + grow.leaves;
        let declined = if self.declined.len() + grow.leaves > self.declined.capacity() {
            grown_table(self.declined.capacity())
        } else {
            self.declined.capacity()
        };
        sets_bytes(
            self.oldest.len() + grow.profiles,
            leaves,
            declined,
            self.removed.len() + grow.tombstones,
        )
    }

    // Charges what `grow` adds before it is added.
    fn room(&mut self, grow: Grow) -> bool {
        let want = self.want(grow);
        match &self.budget {
            None => true,
            Some(budget) => {
                want <= self.charge.bytes()
                    || self.charge.settle(budget, Class::Control, want).is_ok()
            }
        }
    }

    /// Gives back what profiles, leaves and tombstones that went held.
    pub fn settle(&mut self) {
        self.declined.shrink();
        let want = self.want(Grow::default());
        if let Some(budget) = &self.budget
            && want < self.charge.bytes()
        {
            let _ = self.charge.settle(budget, Class::Control, want);
        }
    }

    /// The Control bytes held for profiles and tombstones.
    #[cfg(test)]
    pub fn bytes(&self) -> usize {
        self.charge.bytes()
    }

    fn entry(&self, slot: u32) -> Option<&Entry> {
        self.entries.get(slot as usize).filter(|e| e.present())
    }

    fn entry_mut(&mut self, slot: u32) -> &mut Entry {
        let i = slot as usize;
        if i >= self.entries.len() {
            self.entries.resize(i + 1, Entry::default());
        }
        &mut self.entries[i]
    }

    pub fn get(&self, slot: u32, now: UnixSeconds) -> Option<Profile> {
        let row = self.entry(slot)?;
        (u64::from(row.used) >= now.0.saturating_sub(AGE))
            .then(|| row.profile.decayed(UnixSeconds(row.since.into()), now).0)
    }

    /// The router's profile and whether it is on leave at `at`, in one
    /// lookup.
    pub fn standing(&self, slot: u32, now: UnixSeconds, at: Instant) -> Standing {
        Standing {
            profile: self.get(slot, now),
            declined: self
                .entry(slot)
                .and_then(|_| self.declined.get(&slot))
                .is_some_and(|declined| at < declined.until),
        }
    }

    /// A refusal of `class` by a router with a profile: selection leaves it
    /// out until the refusal's leave runs out. Each refusal before the next
    /// accepted build lengthens the leave. False when the router has no
    /// profile, or Control cannot hold its leave, and so goes on no leave.
    pub fn decline(&mut self, slot: u32, at: Instant, class: Decline) -> bool {
        if self.entry(slot).is_none() || !self.room(Grow::LEAVE) {
            return false;
        }
        let streak = match self.declined.get(&slot) {
            Some(declined) => {
                self.leaves.remove(&(declined.until, slot));
                declined.streak.saturating_add(1)
            }
            None => 1,
        };
        let until = at + class.leave(streak);
        self.declined.insert(slot, Declined { streak, until });
        self.leaves.insert((until, slot));
        self.settle();
        true
    }

    /// Forget the leaves that have run out by `at`.
    pub fn end_leaves(&mut self, at: Instant) {
        // The run of refusals stays until an accepted build ends it.
        while self.leaves.first().is_some_and(|&(until, _)| until <= at) {
            self.leaves.pop_first();
        }
        self.settle();
    }

    /// Routers on leave as of the last [`Self::end_leaves`].
    pub fn on_leave(&self) -> usize {
        self.leaves.len()
    }

    /// A stored row for the router in `slot`. False when the row is
    /// unreadable or out of date; it is deleted at the next checkpoint.
    /// False too when Control cannot hold its profile or tombstone: the row
    /// is left in the store and read again at the next start.
    pub fn restore(&mut self, slot: u32, row: StoredHistory, now: UnixSeconds) -> bool {
        // A profile, or a tombstone in its place.
        if !self.room(Grow::PROFILE) {
            return false;
        }
        if row.format_version == FORMAT
            && row.last_used_at <= now
            && row.last_used_at.0 >= now.0.saturating_sub(AGE)
            && let Some((profile, behind)) = Profile::decode(&row.history)
        {
            self.drop_slot(slot);
            let used = seconds(row.last_used_at);
            *self.entry_mut(slot) = Entry {
                profile,
                since: used.saturating_sub(behind),
                used,
                flags: PRESENT | STORED,
            };
            self.oldest.insert((used, slot));
            self.settle();
            true
        } else {
            self.removed.insert(row.hash);
            self.settle();
            false
        }
    }

    /// Records one build result for the router in `slot`. A router with no
    /// profile gets one only when Control can hold it; otherwise the result
    /// is not recorded and false is returned.
    pub fn observe(&mut self, slot: u32, now: UnixSeconds, outcome: Outcome) -> bool {
        let now = seconds(now);
        let old = self.entry(slot).copied();
        if old.is_none() && !self.room(Grow::PROFILE) {
            return false;
        }
        if let Some(old) = old {
            self.oldest.remove(&(old.used, slot));
        }
        let entry = self.entry_mut(slot);
        if !entry.present() {
            // Keep any tombstone until save. A rejected record may carry a
            // future date that would suppress this replacement.
            *entry = Entry {
                profile: Profile::default(),
                since: now,
                used: now,
                flags: PRESENT,
            };
        }
        // A wall-clock adjustment cannot make a new observation look older
        // than the stored row and suppress its counters on upsert.
        entry.used = entry.used.max(now);
        let (profile, since) = entry.profile.decayed(
            UnixSeconds(entry.since.into()),
            UnixSeconds(entry.used.into()),
        );
        entry.profile = profile;
        entry.since = seconds(since);
        let profile = &mut entry.profile;
        let mut accepted = false;
        match outcome {
            Outcome::Built { ms } | Outcome::Agreed { ms } => {
                profile.successes = profile.successes.saturating_add(UNIT);
                profile.last_response_ms = Some(ms);
                accepted = true;
            }
            Outcome::Refused => profile.failures = profile.failures.saturating_add(UNIT),
            Outcome::Silent { hops } => {
                let share = UNIT / u32::from(hops.get());
                profile.failures = profile.failures.saturating_add(share);
            }
        }
        let used = entry.used;
        if accepted && let Some(declined) = self.declined.remove(&slot) {
            self.leaves.remove(&(declined.until, slot));
        }
        self.oldest.insert((used, slot));
        self.dirty.insert(slot);
        self.settle();
        true
    }

    /// A stored row for a router no slot holds: it is deleted at the next
    /// checkpoint, when Control can hold its tombstone; otherwise it stays
    /// in the store and is read again at the next start.
    pub fn forget_row(&mut self, hash: RouterHash) {
        if !self.removed.contains(&hash) && self.room(Grow::TOMBSTONE) {
            self.removed.insert(hash);
        }
    }

    /// Forgets the profiles past [`AGE`] or past [`LIMIT`], least recently
    /// used first. `hashes` names the router in each slot.
    pub fn expire(&mut self, hashes: &[RouterHash], now: UnixSeconds) {
        while let Some(&(used, slot)) = self.oldest.first() {
            if self.oldest.len() <= LIMIT && u64::from(used) >= now.0.saturating_sub(AGE) {
                break;
            }
            self.forget(slot, hashes[slot as usize]);
        }
    }

    /// Gives back the entries past `slots`, which hold no profile.
    pub fn truncate(&mut self, slots: usize) {
        if slots < self.entries.len() {
            debug_assert!(self.entries[slots..].iter().all(|e| !e.present()));
            self.entries.truncate(slots);
            self.entries.shrink_to(slots);
        }
    }

    /// The router in `slot` left the directory, and its profile with it.
    pub fn forget(&mut self, slot: u32, hash: RouterHash) {
        if let Some(entry) = self.drop_slot(slot)
            && entry.flags & STORED != 0
        {
            self.removed.insert(hash);
        }
        self.settle();
    }

    // Clears the slot's profile and leave, without a tombstone.
    fn drop_slot(&mut self, slot: u32) -> Option<Entry> {
        let entry = *self.entry(slot)?;
        self.entries[slot as usize] = Entry::default();
        self.oldest.remove(&(entry.used, slot));
        self.dirty.remove(&slot);
        if let Some(declined) = self.declined.remove(&slot) {
            self.leaves.remove(&(declined.until, slot));
        }
        Some(entry)
    }

    /// Takes the profile out of `slot` for a newer record of the router.
    pub fn detach(&mut self, slot: u32) -> Option<Carried> {
        let declined = self.declined.get(&slot).copied();
        let dirty = self.dirty.contains(&slot);
        let mut entry = self.drop_slot(slot)?;
        // A change not yet saved stays owed in the new slot.
        if dirty {
            entry.flags |= DIRTY_CARRIED;
        }
        Some((entry, declined))
    }

    /// Puts a profile [`Self::detach`] took into the router's new slot.
    pub fn attach(&mut self, slot: u32, (mut entry, declined): Carried) {
        let dirty = entry.flags & DIRTY_CARRIED != 0;
        entry.flags &= !DIRTY_CARRIED;
        *self.entry_mut(slot) = entry;
        self.oldest.insert((entry.used, slot));
        if dirty {
            self.dirty.insert(slot);
        }
        if let Some(declined) = declined {
            self.declined.insert(slot, declined);
            self.leaves.insert((declined.until, slot));
        }
    }

    /// The slots with a profile.
    pub fn profiled(&self) -> impl Iterator<Item = u32> + '_ {
        self.oldest.iter().map(|&(_, slot)| slot)
    }

    pub fn change_counts(&self) -> (usize, usize) {
        (self.dirty.len(), self.removed.len())
    }

    pub fn changes(&self, hashes: &[RouterHash], delta: &mut Delta) {
        delta.history = self
            .dirty
            .iter()
            .map(|&slot| {
                let row = &self.entries[slot as usize];
                StoredHistory {
                    hash: hashes[slot as usize],
                    last_used_at: UnixSeconds(row.used.into()),
                    format_version: FORMAT,
                    history: row
                        .profile
                        .encode((row.used - row.since).min(HALF_LIFE as u32 - 1)),
                }
            })
            .collect();
        delta.history_removed.extend(&self.removed);
    }

    pub fn saved(&mut self) {
        for &slot in &self.dirty {
            self.entries[slot as usize].flags |= STORED;
        }
        self.dirty.clear();
        self.removed.clear();
        self.settle();
    }

    /// `written` are the slots still holding a router whose row was not
    /// written.
    pub fn retry(&mut self, written: impl IntoIterator<Item = u32>, removed: Vec<RouterHash>) {
        // Retry with the latest observation, never the stale snapshot. The
        // store applies deletes before upserts, including for a replacement.
        for slot in written {
            if self.entry(slot).is_some() {
                self.dirty.insert(slot);
            }
        }
        // A tombstone Control cannot hold again stays in the store, and is
        // read again at the next start.
        for hash in removed {
            if !self.removed.contains(&hash) && self.room(Grow::TOMBSTONE) {
                self.removed.insert(hash);
            }
        }
    }
}

/// What one change adds to the history's sets.
#[derive(Clone, Copy, Default)]
struct Grow {
    profiles: usize,
    leaves: usize,
    tombstones: usize,
}

impl Grow {
    const PROFILE: Self = Self {
        profiles: 1,
        leaves: 0,
        tombstones: 0,
    };
    const LEAVE: Self = Self {
        profiles: 0,
        leaves: 1,
        tombstones: 0,
    };
    const TOMBSTONE: Self = Self {
        profiles: 0,
        leaves: 0,
        tombstones: 1,
    };
}

// Set only on a carried entry: its change was not yet saved.
const DIRTY_CARRIED: u8 = 4;

#[cfg(test)]
mod tests {
    use super::*;

    /// Profiles keyed by hash, each router in the slot of its first use.
    #[derive(Default)]
    struct Rows {
        history: History,
        hashes: Vec<RouterHash>,
    }

    impl Rows {
        fn slot(&self, hash: &RouterHash) -> Option<u32> {
            self.hashes.iter().position(|h| h == hash).map(|i| i as u32)
        }
        fn open(&mut self, hash: RouterHash) -> u32 {
            self.slot(&hash).unwrap_or_else(|| {
                self.hashes.push(hash);
                self.hashes.len() as u32 - 1
            })
        }
        fn observe(&mut self, hash: RouterHash, now: UnixSeconds, outcome: Outcome) {
            let slot = self.open(hash);
            self.history.observe(slot, now, outcome);
            self.history.expire(&self.hashes, now);
        }
        fn get(&self, hash: &RouterHash, now: UnixSeconds) -> Option<Profile> {
            self.history.get(self.slot(hash)?, now)
        }
        fn standing(&self, hash: &RouterHash, now: UnixSeconds, at: Instant) -> Standing {
            self.slot(hash)
                .map_or_else(Standing::default, |s| self.history.standing(s, now, at))
        }
        fn decline(&mut self, hash: &RouterHash, at: Instant, class: Decline) -> bool {
            self.slot(hash)
                .is_some_and(|s| self.history.decline(s, at, class))
        }
        fn end_leaves(&mut self, at: Instant) {
            self.history.end_leaves(at)
        }
        fn on_leave(&self) -> usize {
            self.history.on_leave()
        }
        fn restore(&mut self, row: StoredHistory, now: UnixSeconds) {
            let slot = self.open(row.hash);
            self.history.restore(slot, row, now);
        }
        fn expire(&mut self, now: UnixSeconds) {
            self.history.expire(&self.hashes, now)
        }
        fn changes(&self, delta: &mut Delta) {
            self.history.changes(&self.hashes, delta)
        }
        fn saved(&mut self) {
            self.history.saved()
        }
        fn retry(&mut self, written: Vec<RouterHash>, removed: Vec<RouterHash>) {
            let slots: Vec<_> = written.iter().filter_map(|h| self.slot(h)).collect();
            self.history.retry(slots, removed)
        }
    }

    #[test]
    fn profiles_are_charged_as_they_are_made_and_tombstones_need_no_more() {
        let budget = Budget::new(64).unwrap();
        let base = budget.used(Class::Control);
        let mut history = Rows {
            history: History::charged(budget.clone()),
            hashes: Vec::new(),
        };
        assert_eq!(history.history.bytes(), 0);
        let now = UnixSeconds(1_000);
        let [kept, refused] = [1, 2].map(|n| RouterHash::new([n; 32]));
        history.observe(kept, now, Outcome::Built { ms: 1 });
        let one = history.history.bytes();
        assert!(one > 0);
        assert_eq!(budget.used(Class::Control), base + one);
        // Stored, then forgotten: its tombstone fits in what it held.
        history.changes(&mut Delta::default());
        history.saved();
        history.expire(UnixSeconds(now.0 + AGE + 1));
        assert!(history.get(&kept, now).is_none());
        assert!((1..=one).contains(&history.history.bytes()));
        history.changes(&mut Delta::default());
        history.saved();
        assert_eq!(history.history.bytes(), 0);
        assert_eq!(budget.used(Class::Control), base);
        // A profile Control cannot hold is not made, and nothing is held.
        let all = budget
            .charge(Class::Control, budget.free(Class::Control))
            .unwrap();
        let slot = history.open(refused);
        assert!(!history.history.observe(slot, now, Outcome::Built { ms: 1 }));
        assert!(history.get(&refused, now).is_none());
        assert_eq!(history.history.bytes(), 0);
        drop(all);
        assert!(history.history.observe(slot, now, Outcome::Built { ms: 1 }));
        assert_eq!(history.history.bytes(), one);
    }

    #[test]
    fn retry_preserves_newer_observations_and_rejected_record_deletions() {
        let mut history = Rows::default();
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
        let mut history = Rows::default();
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
    fn a_refusal_sends_its_hop_on_leave_by_class_longer_in_a_row_until_an_accept() {
        use Decline::*;
        for (codes, class) in [
            (1..=19, Probabilistic),
            (20..=29, Transient),
            (30..=49, Bandwidth),
            (50..=255, Critical),
        ] {
            for code in codes {
                assert_eq!(
                    Decline::of(build::Code::from_wire(code)),
                    Some(class),
                    "{code}"
                );
            }
        }
        let secs = |class: Decline, streak| class.leave(streak).as_secs();
        for class in [Probabilistic, Transient, Bandwidth] {
            let leaves: Vec<_> = (1..=7).map(|n| secs(class, n)).collect();
            assert_eq!(leaves, [20, 40, 80, 160, 320, 330, 330]);
        }
        let leaves: Vec<_> = (1..=6).map(|n| secs(Critical, n)).collect();
        assert_eq!(leaves, [330, 660, 1320, 2640, 4400, 4400]);
        assert_eq!(secs(Critical, u8::MAX), 4400);

        let now = UnixSeconds(1_000);
        let start = Instant::now();
        let at = |s| start + Duration::from_secs(s);
        let hash = RouterHash::new([1; 32]);
        let mut history = Rows::default();
        // Only a router with a row can go on leave.
        assert!(!history.decline(&hash, start, Bandwidth));
        assert_eq!(history.standing(&hash, now, start), Standing::default());
        assert_eq!(history.on_leave(), 0);
        history.observe(hash, now, Outcome::Refused);
        assert!(history.decline(&hash, start, Bandwidth));
        assert_eq!(history.on_leave(), 1);
        history.end_leaves(at(19));
        assert_eq!(history.on_leave(), 1);
        history.end_leaves(at(20));
        assert_eq!(history.on_leave(), 0);
        let declined = |h: &Rows, s| h.standing(&hash, now, at(s)).declined;
        assert!(declined(&history, 0) && declined(&history, 19));
        assert!(!declined(&history, 20));
        // A second refusal in a row, after the first leave ran out.
        history.observe(hash, now, Outcome::Refused);
        assert!(history.decline(&hash, at(20), Bandwidth));
        assert!(declined(&history, 59) && !declined(&history, 60));
        // A refusal during a leave replaces it rather than adding one.
        assert!(history.decline(&hash, at(20), Bandwidth));
        assert_eq!(history.on_leave(), 1);
        // A timeout names no hop: it neither starts nor ends a leave.
        let three = NonZeroU8::new(3).unwrap();
        history.observe(hash, now, Outcome::Silent { hops: three });
        assert!(declined(&history, 59));
        // An accepted build ends the leave and the run of refusals.
        history.observe(hash, now, Outcome::Built { ms: 9 });
        assert!(!declined(&history, 21));
        assert_eq!(history.on_leave(), 0);
        history.observe(hash, now, Outcome::Refused);
        history.decline(&hash, at(100), Critical);
        assert!(declined(&history, 429) && !declined(&history, 430));
        // The leave is never saved: a restored row starts with none.
        let mut delta = Delta::default();
        history.changes(&mut delta);
        let mut restored = Rows::default();
        restored.restore(delta.history.pop().unwrap(), now);
        assert!(!restored.standing(&hash, now, at(100)).declined);
        let silent = RouterHash::new([2; 32]);
        history.observe(silent, now, Outcome::Silent { hops: three });
        assert!(!history.standing(&silent, now, start).declined);
    }

    #[test]
    fn every_hop_of_a_refused_reply_counts_each_refuser_on_its_own_leave() {
        let [first, second, third] = [1, 2, 3].map(|n| RouterHash::new([n; 32]));
        let codes = build::Replies::from_codes(&[
            build::Code::Bandwidth,
            build::Code::Agree,
            build::Code::Critical,
        ]);
        let replies = Replies::of(&[first, second, third], &codes);
        assert_eq!(
            replies.iter().collect::<Vec<_>>(),
            [
                (first, Some(Decline::Bandwidth)),
                (second, None),
                (third, Some(Decline::Critical))
            ]
        );
        let now = UnixSeconds(1_000);
        let start = Instant::now();
        let mut history = Rows::default();
        for (hop, refused) in replies.iter() {
            let outcome = match refused {
                Some(_) => Outcome::Refused,
                None => Outcome::Agreed { ms: 70 },
            };
            history.observe(hop, now, outcome);
        }
        for (hop, class) in replies.refusals() {
            history.decline(&hop, start, class);
        }
        let on_leave = |hash, s| {
            history
                .standing(&hash, now, start + Duration::from_secs(s))
                .declined
        };
        assert!(on_leave(first, 19) && !on_leave(first, 20));
        assert!(on_leave(third, 329) && !on_leave(third, 330));
        assert!(!on_leave(second, 0));
        let get = |hash| history.get(&hash, now).unwrap();
        assert_eq!(
            get(second),
            Profile {
                successes: UNIT,
                failures: 0,
                last_response_ms: Some(70),
            }
        );
        assert_eq!((get(first).failures, get(third).failures), (UNIT, UNIT));
        // A path shorter than the codes keeps only the hops it names.
        assert_eq!(Replies::of(&[first], &codes).iter().count(), 1);
    }

    #[test]
    fn selection_skips_a_hop_on_leave_while_others_remain_and_builds_through_it_alone() {
        use crate::{
            budget::Budget,
            directory::Directory,
            sim::Simulation,
            tunnels::select::{
                choose,
                tests::{LOCAL, NOW, peer},
            },
        };
        use std::time::UNIX_EPOCH;

        let sim = Simulation::new(UNIX_EPOCH + Duration::from_millis(NOW));
        let mut env = sim.env(23);
        let clock = sim.env(24);
        let budget = Budget::new(64).unwrap();
        let mut dir = Directory::new(budget.clone()).unwrap();
        let mut alone = Directory::new(budget.clone()).unwrap();
        let busy = peer(1, &["192.0.2.1"], b"", b"XR");
        let hash = busy.hash();
        alone.direct(peer(1, &["192.0.2.1"], b"", b"XR")).unwrap();
        dir.direct(busy).unwrap();
        for (seed, host) in [(2, "198.51.100.1"), (3, "203.0.113.1")] {
            dir.direct(peer(seed, &[host], b"", b"XR")).unwrap();
        }
        let seconds = UnixSeconds(NOW / 1000);
        // Every hop proven alike, so one refusal is not what leaves it out.
        let mut history = Rows::default();
        for record in dir.iter() {
            for _ in 0..3 {
                history.observe(record.hash(), seconds, Outcome::Built { ms: 10 });
            }
        }
        let picks = |dir: &Directory, history: &Rows, env: &mut _| {
            let at = crate::Env::now(&clock);
            (0..64)
                .filter(|_| {
                    let path = choose(dir, LOCAL, 1, env, &budget, |h| {
                        history.standing(&h, seconds, at)
                    })
                    .unwrap();
                    path[0].hash() == hash
                })
                .count()
        };
        // Before any refusal the hop is drawn.
        assert!(picks(&dir, &history, &mut env) > 0);
        history.observe(hash, seconds, Outcome::Refused);
        history.decline(&hash, crate::Env::now(&clock), Decline::Bandwidth);
        assert_eq!(picks(&dir, &history, &mut env), 0);
        // With no other candidate the build still goes out through it.
        assert_eq!(picks(&alone, &history, &mut env), 64);
        sim.advance(Duration::from_secs(19));
        assert_eq!(picks(&dir, &history, &mut env), 0);
        sim.advance(Duration::from_secs(1));
        assert!(picks(&dir, &history, &mut env) > 0);
        // A second refusal in a row doubles the leave.
        history.observe(hash, seconds, Outcome::Refused);
        history.decline(&hash, crate::Env::now(&clock), Decline::Bandwidth);
        sim.advance(Duration::from_secs(39));
        assert_eq!(picks(&dir, &history, &mut env), 0);
        sim.advance(Duration::from_secs(1));
        assert!(picks(&dir, &history, &mut env) > 0);
        // An accept clears the run: the next leave is the first again.
        history.observe(hash, seconds, Outcome::Built { ms: 10 });
        history.observe(hash, seconds, Outcome::Refused);
        history.decline(&hash, crate::Env::now(&clock), Decline::Bandwidth);
        sim.advance(Duration::from_secs(20));
        assert!(picks(&dir, &history, &mut env) > 0);
        // A timed-out build sends none of its hops on leave.
        let hops = NonZeroU8::new(3).unwrap();
        for _ in 0..3 {
            history.observe(hash, seconds, Outcome::Silent { hops });
        }
        assert!(picks(&dir, &history, &mut env) > 0);
    }

    #[test]
    fn counts_halve_each_half_life_and_the_halving_point_survives_a_save() {
        let hash = RouterHash::new([1; 32]);
        let start = UnixSeconds(1_000_000);
        let mut history = Rows::default();
        for _ in 0..8 {
            history.observe(hash, start, Outcome::Built { ms: 5 });
        }
        history.observe(hash, start, Outcome::Refused);
        let at = |h: &Rows, s: u64| h.get(&hash, UnixSeconds(start.0 + s)).unwrap();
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
        let mut restored = Rows::default();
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
