// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Passkey ceremonies between their start and their finish.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use scryer_media_auth::{RandomSource, RandomUnavailable, Secret};

// How long an authenticator may take to answer, in seconds.
pub const CEREMONY_TTL_SECS: i64 = 5 * 60;
const ID_BYTES: usize = 32;

struct Ceremony<State> {
    id: Secret,
    started_at: i64,
    // The browser origin it was started from, and the only one it ends on.
    origin: String,
    state: State,
}

impl<State> Ceremony<State> {
    fn waits_at(&self, now: i64) -> bool {
        now >= self.started_at && now - self.started_at < CEREMONY_TTL_SECS
    }
}

// Oldest first, never more than `most`.
pub(super) struct Ceremonies<State> {
    most: usize,
    waiting: Mutex<VecDeque<Ceremony<State>>>,
}

impl<State> Ceremonies<State> {
    pub(super) fn new(most: usize) -> Self {
        Self {
            most,
            waiting: Mutex::new(VecDeque::new()),
        }
    }

    // Keeps `state` and returns the id that takes it out again.
    pub(super) fn put(
        &self,
        random: &dyn RandomSource,
        now: i64,
        origin: &str,
        state: State,
    ) -> Result<Secret, RandomUnavailable> {
        let mut bytes = [0u8; ID_BYTES];
        random.fill(&mut bytes)?;
        let id = Secret::new(URL_SAFE_NO_PAD.encode(bytes));
        let mut waiting = self.waiting();
        waiting.retain(|ceremony| ceremony.waits_at(now));
        while waiting.len() >= self.most {
            waiting.pop_front();
        }
        waiting.push_back(Ceremony {
            id: id.clone(),
            started_at: now,
            origin: origin.to_string(),
            state,
        });
        Ok(id)
    }

    // Takes the ceremony `id` names out for good, whatever comes of it. `None`
    // for one that expired or was started on another origin.
    pub(super) fn take(&self, now: i64, origin: &str, id: &str) -> Option<State> {
        let mut waiting = self.waiting();
        let at = waiting
            .iter()
            .position(|ceremony| ceremony.id.matches(id))?;
        waiting
            .remove(at)
            .filter(|ceremony| ceremony.waits_at(now) && ceremony.origin == origin)
            .map(|ceremony| ceremony.state)
    }

    fn waiting(&self) -> MutexGuard<'_, VecDeque<Ceremony<State>>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
