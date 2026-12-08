// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The time a posting job reads, and its waits for a time to come. The
// driver reads no clock and sleeps nowhere else, so a test can drive it.

use std::sync::{Arc, Condvar, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub trait Clock: Sync {
    // Time since the clock's start.
    fn now(&self) -> Duration;

    // Time since the Unix epoch, for the dates a job records.
    fn unix_time(&self) -> Duration;

    // Wait on `woken` with `guard` until it is notified or the clock reaches
    // `deadline`, if one is given. A wake for no reason is allowed.
    fn wait<'a, T>(
        &self,
        woken: &Condvar,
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
        woken: &Condvar,
        guard: MutexGuard<'a, T>,
        deadline: Option<Duration>,
    ) -> MutexGuard<'a, T> {
        match deadline {
            None => woken.wait(guard).unwrap_or_else(PoisonError::into_inner),
            Some(deadline) => {
                let left = deadline.saturating_sub(self.now());
                woken
                    .wait_timeout(guard, left)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0
            }
        }
    }
}
