// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The upload limits' two users, seeding and posting, and what each is given
//! of them: even shares, a share left unused lent to the other, by the same
//! predicate that shares the download limit between usenet and torrents.
//! Globally and on each egress alike.
//!
//! Posting's side lives here, in memory: its open lanes and the bytes they
//! sent, per egress. Nothing of it is stored; an egress's upload count is
//! the egress's own, charged beside it.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use tokio::time::Instant;

use super::limits::{lower, per_second, share_out};

/// What seeding is allowed and uses on one egress it runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EgressUpload {
    pub egress_id: u32,
    /// What the egress allows uploads now: its own cap under its quota
    /// state. `None` is no limit.
    pub allowance: Option<u64>,
    /// What seeding sent at on the egress over the last measurement, in
    /// bytes per second.
    pub seeding_used: u64,
}

/// The other user of each egress's upload allowance, as seeding sees it.
pub trait UploadPartner: Send + Sync {
    /// Seeding's part of each egress's allowance, in `egresses` order. An
    /// egress the partner does not use is all seeding's.
    fn share_egresses(&self, egresses: &[EgressUpload]) -> Vec<Option<u64>>;
}

// The rates one user was held to: the lowest between the last two
// measurements, the lowest since, and the one in force.
#[derive(Debug, Clone, Copy, Default)]
struct Given {
    given: Option<u64>,
    held: Option<u64>,
    applied: Option<u64>,
}

impl Given {
    fn apply(&mut self, rate: Option<u64>) {
        self.applied = rate;
        self.held = lower(self.held, rate);
    }

    fn tick(&mut self) {
        self.given = std::mem::replace(&mut self.held, self.applied);
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct Pair {
    seeding: Given,
    posting: Given,
}

impl Pair {
    fn tick(&mut self) {
        self.seeding.tick();
        self.posting.tick();
    }
}

#[derive(Debug, Default)]
struct State {
    // Each egress's name, as the operator saved it.
    names: HashMap<u32, String>,
    // Posting lanes open on each egress.
    lanes: HashMap<u32, u32>,
    // Bytes posting sent over each egress, ever, and as last measured.
    sent: HashMap<u32, u64>,
    seen: HashMap<u32, u64>,
    seen_at: Option<Instant>,
    // What posting sent at over each egress between the last two
    // measurements, in bytes per second.
    used: HashMap<u32, u64>,
    global: Pair,
    // Posting's part of the global upload limit. `None` is no limit.
    global_grant: Option<u64>,
    egresses: HashMap<u32, Pair>,
    // Posting's part of each egress's allowance, on the egresses seeding
    // runs on. An egress absent here is posting's alone.
    egress_grants: HashMap<u32, Option<u64>>,
}

impl State {
    fn active(&self) -> bool {
        self.lanes.values().any(|&lanes| lanes > 0)
    }
}

/// Posting's side of the upload limits.
pub struct PostingUpload {
    state: Mutex<State>,
    // Rings when posting's global grant opens or closes.
    grants: tokio::sync::watch::Sender<u64>,
}

impl Default for PostingUpload {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            grants: tokio::sync::watch::channel(0).0,
        }
    }
}

// Even shares of `cap`, seeding's first.
fn halves(cap: u64) -> [u64; 2] {
    [cap - cap / 2, cap / 2]
}

impl PostingUpload {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Learn each egress's name.
    pub fn set_names(&self, names: impl IntoIterator<Item = (u32, String)>) {
        self.state().names = names.into_iter().collect();
    }

    /// The egress's name, or its id while it has none.
    pub fn name(&self, egress: u32) -> String {
        self.state()
            .names
            .get(&egress)
            .cloned()
            .unwrap_or_else(|| egress.to_string())
    }

    /// A posting lane opened on `egress`, or closed.
    pub fn lane(&self, egress: u32, opened: bool) {
        let mut state = self.state();
        let lanes = state.lanes.entry(egress).or_default();
        *lanes = match opened {
            true => lanes.saturating_add(1),
            false => lanes.saturating_sub(1),
        };
        if *lanes == 0 {
            state.lanes.remove(&egress);
        }
    }

    /// `bytes` of article text went out over `egress`.
    pub fn charge(&self, egress: u32, bytes: u64) {
        let mut state = self.state();
        let sent = state.sent.entry(egress).or_default();
        *sent = sent.saturating_add(bytes);
    }

    /// Bytes posting sent over `egress` since the process began.
    pub fn sent(&self, egress: u32) -> u64 {
        self.state().sent.get(&egress).copied().unwrap_or(0)
    }

    /// Whether a posting lane is open on any egress.
    pub fn active(&self) -> bool {
        self.state().active()
    }

    /// Measure what posting sent at over each egress since it was last
    /// measured. Run on the tick that measures seeding, so the two shares
    /// follow measurements over the same time.
    pub fn sample(&self) {
        let now = Instant::now();
        let mut state = self.state();
        let state = &mut *state;
        match state.seen_at {
            None => state.used.clear(),
            Some(then) => {
                let elapsed = now - then;
                state.used = state
                    .sent
                    .iter()
                    .map(|(&egress, &sent)| {
                        let seen = state.seen.get(&egress).copied().unwrap_or(0);
                        (egress, per_second(sent.saturating_sub(seen), elapsed))
                    })
                    .collect();
            }
        }
        state.seen.clone_from(&state.sent);
        state.seen_at = Some(now);
        state.global.tick();
        for pair in state.egresses.values_mut() {
            pair.tick();
        }
    }

    /// Share the global upload limit `cap` between seeding and posting, and
    /// return seeding's part. Seeding is `seeding` when torrents run at all,
    /// and sent at `seeding_used` over the last measurement. With no posting
    /// lane open seeding keeps all of `cap`; with no seeding posting does.
    pub fn share_global(&self, cap: Option<u64>, seeding: bool, seeding_used: u64) -> Option<u64> {
        let mut state = self.state();
        let (seeding_rate, posting_rate) = match cap {
            None => (None, None),
            Some(cap) => {
                let posting_used = state.used.values().sum();
                let [shared_seeding, shared_posting] = share_out(
                    cap,
                    &halves(cap),
                    &[state.global.seeding.given, state.global.posting.given],
                    &[seeding_used, posting_used],
                )[..] else {
                    unreachable!("two sides in, two rates out")
                };
                match (seeding, state.active()) {
                    (true, true) => (Some(shared_seeding), Some(shared_posting)),
                    (true, false) => (Some(cap), Some(shared_posting)),
                    (false, _) => (Some(cap), Some(cap)),
                }
            }
        };
        state.global.seeding.apply(seeding_rate);
        state.global.posting.apply(posting_rate);
        let was_closed = state.global_grant == Some(0);
        state.global_grant = posting_rate;
        drop(state);
        if was_closed != (posting_rate == Some(0)) {
            self.grants
                .send_modify(|revision| *revision = revision.wrapping_add(1));
        }
        seeding_rate
    }

    /// Posting's part of the global upload limit now.
    pub fn global_grant(&self) -> Option<u64> {
        self.state().global_grant
    }

    /// Posting's part of `egress`'s allowance now, when seeding runs on it
    /// too; `None` leaves posting the whole allowance.
    pub fn egress_grant(&self, egress: u32) -> Option<u64> {
        self.state().egress_grants.get(&egress).copied().flatten()
    }

    /// Rings when posting's global grant opens or closes.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.grants.subscribe()
    }
}

impl UploadPartner for PostingUpload {
    fn share_egresses(&self, egresses: &[EgressUpload]) -> Vec<Option<u64>> {
        let mut state = self.state();
        let state = &mut *state;
        state
            .egresses
            .retain(|egress, _| egresses.iter().any(|entry| entry.egress_id == *egress));
        state.egress_grants.clear();
        egresses
            .iter()
            .map(|entry| {
                let pair = state.egresses.entry(entry.egress_id).or_default();
                let (seeding, posting) = match entry.allowance {
                    None => (None, None),
                    Some(allowance) => {
                        let posting_used = state.used.get(&entry.egress_id).copied().unwrap_or(0);
                        let [seeding, posting] = share_out(
                            allowance,
                            &halves(allowance),
                            &[pair.seeding.given, pair.posting.given],
                            &[entry.seeding_used, posting_used],
                        )[..] else {
                            unreachable!("two sides in, two rates out")
                        };
                        match state.lanes.get(&entry.egress_id).is_some_and(|&n| n > 0) {
                            true => (Some(seeding), Some(posting)),
                            false => (Some(allowance), Some(posting)),
                        }
                    }
                };
                pair.seeding.apply(seeding);
                pair.posting.apply(posting);
                state.egress_grants.insert(entry.egress_id, posting);
                seeding
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
