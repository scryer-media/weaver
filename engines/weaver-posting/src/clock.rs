// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The time a posting job reads, and its waits for a time to come. The
// driver reads no clock and sleeps nowhere else, so a test can drive it.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// What a job's threads wait on: a condition variable, and a count of the
// times it was rung, so a clock driven by a test can tell a thread that waits
// from one that was rung and has not yet looked again. A clone is the same
// one.
#[derive(Debug, Default, Clone)]
pub struct Woken(Arc<Rung>);

#[derive(Debug, Default)]
struct Rung {
    condvar: Condvar,
    rings: AtomicU64,
}

impl Woken {
    pub fn new() -> Self {
        Self::default()
    }

    // Wake every thread that waits on it.
    pub fn notify_all(&self) {
        self.0.rings.fetch_add(1, Ordering::AcqRel);
        self.0.condvar.notify_all();
    }

    pub fn condvar(&self) -> &Condvar {
        &self.0.condvar
    }

    // How many times it was rung.
    pub fn rings(&self) -> u64 {
        self.0.rings.load(Ordering::Acquire)
    }
}

pub trait Clock: Sync {
    // Time since the clock's start.
    fn now(&self) -> Duration;

    // Time since the Unix epoch, for the dates a job records.
    fn unix_time(&self) -> Duration;

    // Wait on `woken` with `guard` until it is notified or the clock reaches
    // `deadline`, if one is given. A wake for no reason is allowed.
    fn wait<'a, T>(
        &self,
        woken: &Woken,
        guard: MutexGuard<'a, T>,
        deadline: Option<Duration>,
    ) -> MutexGuard<'a, T>;

    // `wake` notifies a job's waiters under their lock. A clock that moves
    // other than with real time calls it each time it moves.
    fn on_move(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        let _ = wake;
    }
}

// Real time.
pub struct SystemClock {
    start: Instant,
}

impl SystemClock {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Clock for SystemClock {
    fn now(&self) -> Duration {
        self.start.elapsed()
    }

    fn unix_time(&self) -> Duration {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
    }

    fn wait<'a, T>(
        &self,
        woken: &Woken,
        guard: MutexGuard<'a, T>,
        deadline: Option<Duration>,
    ) -> MutexGuard<'a, T> {
        let condvar = woken.condvar();
        match deadline {
            None => condvar.wait(guard).unwrap_or_else(PoisonError::into_inner),
            Some(deadline) => {
                let left = deadline.saturating_sub(self.now());
                condvar
                    .wait_timeout(guard, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0
            }
        }
    }
}
