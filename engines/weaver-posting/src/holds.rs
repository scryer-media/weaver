// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a running job's lanes wait instead of posting: its route has no leg
// up, its egress's upload quota or a zero limit holds them, every connection
// is taken by other work, a server is backing off after connection faults or
// has long been unreachable, or a server will not give a lane now. Kept in
// memory and read by whoever watches the job; nothing here is saved.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

use weaver_nntp::upload::{UploadHold, UploadHoldCode};

// In the order a job held for more than one reason reports them: the first
// that any waiting lane waits on is the job's hold. A route with no leg up
// comes first, since nothing goes out on it whatever else holds; then an
// egress holding new articles, a zero limit before a quota, since only the
// operator lifts it; then connections all taken, which ends as soon as one
// comes back; then a server that refused the job and is set aside until it
// is tried again, posting not permitted before a refused account; then a
// server backing off, unreachable before still trying; last a server that
// will not give a lane for now.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PostHoldCode {
    // The job's posting route has no leg up.
    RouteDown,
    // An upload limit of zero is in force on the egress.
    UploadLimitZero,
    // The egress's upload quota is past its soft or hard cap.
    UploadQuota,
    // Every connection of the servers the lanes come from is taken by work
    // in flight, downloads included.
    ConnectionsBusy,
    // Every server the job may post to refused it, each because it does not
    // allow posting, or its settings forbid the session: the lanes wait for
    // the first to be tried again.
    PostingNotPermitted,
    // Every server the job may post to refused it, one at least because it
    // refused the account or the login: the lanes wait for the first to be
    // tried again.
    ServerRefused,
    // A server the lanes wait to redial has had connection faults and has
    // accepted no article for `POST_UNREACHABLE_AFTER`.
    ServerUnreachable,
    // A server the lanes wait to redial has had connection faults, or the
    // pool holds it off after errors, and the lanes wait before dialling it
    // again.
    ServerBackingOff,
    // A server gives no lane for now: it says it is over its limit, or its
    // posting route has no room for the lane. The lanes ask again shortly.
    ServerBusy,
}

const CODES: usize = 9;

impl PostHoldCode {
    // Its place in the order above.
    fn rank(self) -> usize {
        match self {
            Self::RouteDown => 0,
            Self::UploadLimitZero => 1,
            Self::UploadQuota => 2,
            Self::ConnectionsBusy => 3,
            Self::PostingNotPermitted => 4,
            Self::ServerRefused => 5,
            Self::ServerUnreachable => 6,
            Self::ServerBackingOff => 7,
            Self::ServerBusy => 8,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PostHold {
    pub code: PostHoldCode,
    // The egress that holds the lanes; none for every code but the upload
    // ones.
    pub egress: Option<String>,
}

impl PostHold {
    pub(crate) fn of(code: PostHoldCode) -> Self {
        Self { code, egress: None }
    }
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

// The job's hold: one for the whole job, whatever its lanes each wait on.
//
// It shows from the moment a lane begins to wait while no lane is sending,
// as the first in the order of `PostHoldCode` that a waiting lane waits on.
// It stays while a lane goes from one wait to the next, through a retry or
// a dial in between: it clears only when a lane sends, or the job ends.
#[derive(Debug, Default)]
pub struct LaneHolds {
    state: Mutex<Held>,
    changed: Condvar,
    sending: AtomicU32,
}

#[derive(Debug, Default)]
struct Held {
    // Lanes waiting, by the rank of what they wait on, and the hold the
    // last of them to begin waiting on it gave.
    waiting: [u32; CODES],
    last: [Option<PostHold>; CODES],
    // The job's hold, shown while no lane sends.
    shown: Option<PostHold>,
}

impl Held {
    #[cfg(test)]
    fn lanes(&self) -> u32 {
        self.waiting.iter().sum()
    }

    // What the waiting lanes wait on, first in the order; none when no lane
    // waits.
    fn first(&self) -> Option<PostHold> {
        let rank = self.waiting.iter().position(|&lanes| lanes > 0)?;
        self.last[rank].clone()
    }

    // A lane began or ended a wait: while any waits, the job's hold is the
    // first of theirs. Once none waits it is kept: the lanes are between
    // two waits.
    fn changed(&mut self) {
        if let Some(first) = self.first() {
            self.shown = Some(first);
        }
    }
}

impl LaneHolds {
    // The job's hold, while no lane sends.
    pub fn current(&self) -> Option<PostHold> {
        self.current_in(&self.state())
    }

    // A lane begins waiting on `hold`; it waits until the guard drops.
    pub(crate) fn hold(&self, hold: PostHold) -> Holding<'_> {
        let rank = hold.code.rank();
        let mut state = self.state();
        state.waiting[rank] += 1;
        state.last[rank] = Some(hold);
        state.changed();
        drop(state);
        self.changed.notify_all();
        Holding {
            holds: self,
            rank: std::cell::Cell::new(rank),
        }
    }

    // A lane is sending until the guard drops: an article, or a batch of
    // checks. The job's hold clears.
    pub(crate) fn sending(&self) -> Sending<'_> {
        let mut state = self.state();
        self.sending.fetch_add(1, Ordering::AcqRel);
        state.shown = None;
        drop(state);
        self.changed.notify_all();
        Sending { holds: self }
    }

    // The job ended: it is held no more.
    pub(crate) fn ended(&self) {
        self.state().shown = None;
        self.changed.notify_all();
    }

    // Wait until the job is held, and return its hold.
    #[cfg(test)]
    pub(crate) fn wait_held(&self) -> PostHold {
        self.wait_for(|hold| hold.cloned())
    }

    #[cfg(test)]
    fn wait_for<T>(&self, until: impl Fn(Option<&PostHold>) -> Option<T>) -> T {
        let mut state = self.state();
        loop {
            if let Some(found) = until(self.current_in(&state).as_ref()) {
                return found;
            }
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    // Wait until `lanes` lanes wait on a hold.
    #[cfg(test)]
    pub(crate) fn wait_holding(&self, lanes: u32) {
        let mut state = self.state();
        while state.lanes() != lanes {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    // Wait until no lane waits on a hold.
    #[cfg(test)]
    pub(crate) fn wait_released(&self) {
        self.wait_holding(0);
    }

    fn current_in(&self, state: &Held) -> Option<PostHold> {
        if self.sending.load(Ordering::Acquire) > 0 {
            return None;
        }
        state.shown.clone()
    }

    fn state(&self) -> MutexGuard<'_, Held> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub(crate) struct Holding<'a> {
    holds: &'a LaneHolds,
    rank: std::cell::Cell<usize>,
}

impl Holding<'_> {
    // The lane still waits, now on `hold`.
    pub(crate) fn set(&self, hold: PostHold) {
        let rank = hold.code.rank();
        let mut state = self.holds.state();
        state.waiting[self.rank.get()] -= 1;
        state.waiting[rank] += 1;
        state.last[rank] = Some(hold);
        self.rank.set(rank);
        state.changed();
        drop(state);
        self.holds.changed.notify_all();
    }
}

impl Drop for Holding<'_> {
    fn drop(&mut self) {
        let mut state = self.holds.state();
        state.waiting[self.rank.get()] -= 1;
        state.changed();
        drop(state);
        self.holds.changed.notify_all();
    }
}

pub(crate) struct Sending<'a> {
    holds: &'a LaneHolds,
}

impl Drop for Sending<'_> {
    fn drop(&mut self) {
        // Under the state lock, so a test waiting for the job to be held
        // hears the send end. A lane still waiting holds the job again; with
        // none, a lane has sent since the last wait, and the job is not
        // held.
        let mut state = self.holds.state();
        self.holds.sending.fetch_sub(1, Ordering::AcqRel);
        state.shown = state.first();
        drop(state);
        self.holds.changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hold(code: PostHoldCode) -> PostHold {
        PostHold::of(code)
    }

    // Lanes waiting for different reasons hold the job for the first in the
    // order route down, upload hold (zero limit, then quota), connections
    // busy, refusal (posting not permitted, then a refused account),
    // back-off (unreachable, then backing off), busy; whatever the
    // order they began in.
    #[test]
    fn mixed_waits_report_the_first_by_precedence() {
        use PostHoldCode::*;
        let order = [
            RouteDown,
            UploadLimitZero,
            UploadQuota,
            ConnectionsBusy,
            PostingNotPermitted,
            ServerRefused,
            ServerUnreachable,
            ServerBackingOff,
            ServerBusy,
        ];
        for first in 0..order.len() {
            let holds = LaneHolds::default();
            // Begun from the last in the order to the first, so each new
            // one comes first.
            let mut guards: Vec<_> = order[first..]
                .iter()
                .rev()
                .map(|&code| holds.hold(hold(code)))
                .collect();
            assert_eq!(holds.current(), Some(hold(order[first])));
            // The first ends: the next in the order holds the job.
            guards.pop();
            if first + 1 < order.len() {
                assert_eq!(holds.current(), Some(hold(order[first + 1])));
            }
            // Begun the other way, the first still comes first.
            let holds = LaneHolds::default();
            let _guards: Vec<_> = order[first..]
                .iter()
                .map(|&code| holds.hold(hold(code)))
                .collect();
            assert_eq!(holds.current(), Some(hold(order[first])));
        }
    }

    // A lane that goes from one wait to the next leaves the job held between
    // the two: every read between them is the same hold.
    #[test]
    fn the_hold_stays_between_a_lanes_waits() {
        let holds = LaneHolds::default();
        let busy = hold(PostHoldCode::ConnectionsBusy);
        for _ in 0..3 {
            drop(holds.hold(busy.clone()));
            assert_eq!(holds.current(), Some(busy.clone()));
        }
    }

    // A lane that sends clears the hold, and a lane waiting after the send
    // holds the job again.
    #[test]
    fn a_send_clears_the_hold() {
        let holds = LaneHolds::default();
        drop(holds.hold(hold(PostHoldCode::ServerBusy)));
        assert!(holds.current().is_some());
        let sending = holds.sending();
        assert_eq!(holds.current(), None);
        drop(sending);
        assert_eq!(holds.current(), None, "sent, and no lane waits");
        let waiting = holds.hold(hold(PostHoldCode::ServerBusy));
        let sending = holds.sending();
        assert_eq!(holds.current(), None, "a lane sends");
        drop(sending);
        assert_eq!(holds.current(), Some(hold(PostHoldCode::ServerBusy)));
        drop(waiting);
        holds.ended();
        assert_eq!(holds.current(), None, "the job ended");
    }
}
