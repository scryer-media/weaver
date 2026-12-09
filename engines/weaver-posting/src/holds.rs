// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a running job's lanes wait instead of posting: its egress's upload
// quota or a zero limit holds them, its route has no leg up, a server has
// long been unreachable, or every connection is taken by other work. Kept in
// memory and read by whoever watches the job; nothing here is saved.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

use weaver_nntp::upload::{UploadHold, UploadHoldCode};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PostHoldCode {
    // The egress's upload quota is past its soft or hard cap.
    UploadQuota,
    // An upload limit of zero is in force on the egress.
    UploadLimitZero,
    // The job's posting route has no leg up.
    RouteDown,
    // A server the lanes wait to redial has had connection faults and has
    // accepted no article for `UNREACHABLE_AFTER`.
    ServerUnreachable,
    // Every connection of the servers the lanes come from is taken by work
    // in flight, downloads included.
    ConnectionsBusy,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PostHold {
    pub code: PostHoldCode,
    // The egress that holds the lanes; none for a route with no leg up, an
    // unreachable server or connections all taken.
    pub egress: Option<String>,
}

impl From<UploadHold> for PostHold {
    fn from(hold: UploadHold) -> Self {
        Self {
            code: match hold.code {
                UploadHoldCode::Quota => PostHoldCode::UploadQuota,
                UploadHoldCode::LimitZero => PostHoldCode::UploadLimitZero,
            },
            egress: Some(hold.egress),
        }
    }
}

// The lanes of one job that wait on a hold, and those sending an article.
#[derive(Debug, Default)]
pub struct LaneHolds {
    state: Mutex<Held>,
    changed: Condvar,
    sending: AtomicU32,
}

#[derive(Debug, Default)]
struct Held {
    lanes: u32,
    // The hold a lane last waited on.
    last: Option<PostHold>,
}

impl LaneHolds {
    // The job's hold: the one its lanes wait on while at least one waits and
    // none is sending an article. A job with a lane still posting is not
    // held.
    pub fn current(&self) -> Option<PostHold> {
        self.current_in(&self.state())
    }

    // A lane begins waiting on `hold`; it waits until the guard drops.
    pub(crate) fn hold(&self, hold: PostHold) -> Holding<'_> {
        let mut state = self.state();
        state.lanes += 1;
        state.last = Some(hold);
        drop(state);
        self.changed.notify_all();
        Holding { holds: self }
    }

    // A lane is sending an article until the guard drops.
    pub(crate) fn sending(&self) -> Sending<'_> {
        self.sending.fetch_add(1, Ordering::AcqRel);
        Sending { holds: self }
    }

    // Wait until the job is held, and return its hold.
    #[cfg(test)]
    pub(crate) fn wait_held(&self) -> PostHold {
        let mut state = self.state();
        loop {
            if let Some(hold) = self.current_in(&state) {
                return hold;
            }
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    // Wait until no lane waits on a hold.
    #[cfg(test)]
    pub(crate) fn wait_released(&self) {
        let mut state = self.state();
        while state.lanes > 0 {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn current_in(&self, state: &Held) -> Option<PostHold> {
        (state.lanes > 0 && self.sending.load(Ordering::Acquire) == 0)
            .then(|| state.last.clone())
            .flatten()
    }

    fn state(&self) -> MutexGuard<'_, Held> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) struct Holding<'a> {
    holds: &'a LaneHolds,
}

impl Holding<'_> {
    // The lane still waits, now on `hold`.
    pub(crate) fn set(&self, hold: PostHold) {
        self.holds.state().last = Some(hold);
        self.holds.changed.notify_all();
    }
}

impl Drop for Holding<'_> {
    fn drop(&mut self) {
        self.holds.state().lanes -= 1;
        self.holds.changed.notify_all();
    }
}

pub(crate) struct Sending<'a> {
    holds: &'a LaneHolds,
}

impl Drop for Sending<'_> {
    fn drop(&mut self) {
        // Under the state lock, so a test waiting for the job to be held
        // hears the last article end.
        let _state = self.holds.state();
        self.holds.sending.fetch_sub(1, Ordering::AcqRel);
        drop(_state);
        self.holds.changed.notify_all();
    }
}
