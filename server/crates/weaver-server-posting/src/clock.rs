// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The clock posting runs read: a time source, real time unless the service
// is built with another, with the dates a job records read from a fixed
// instant where a test sets one, so its NZB comes out the same in every run.

use std::sync::{Arc, MutexGuard, PoisonError};
use std::time::Duration;

use weaver_posting::{Clock, SystemClock, Woken};

// Where a posting run's time comes from. Unlike `Clock`, it can sit behind
// a pointer: a wait is split into `park`, made under the waiter's lock, and
// `unpark`, once the waiter has woken.
pub trait TimeSource: Send + Sync {
    // Time since the source's start.
    fn now(&self) -> Duration;

    // Time since the Unix epoch.
    fn unix_time(&self) -> Duration;

    // A thread is to wait on `woken` until it is rung or the source reaches
    // `deadline`, if one is given.
    fn park(&self, woken: &Woken, deadline: Option<Duration>) -> Parking;

    // The thread parked as `ticket` has woken.
    fn unpark(&self, ticket: u64);

    // See `Clock::on_move`.
    fn on_move(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        let _ = wake;
    }
}

// How a thread waits that `TimeSource::park` was asked about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parking {
    // The deadline has come: it does not wait.
    Due,
    // It waits until rung, or for `timeout` when one is given; then it is
    // `ticket` to `unpark`.
    Wait {
        timeout: Option<Duration>,
        ticket: u64,
    },
}

// Real time.
struct RealTime(SystemClock);

impl TimeSource for RealTime {
    fn now(&self) -> Duration {
        self.0.now()
    }

    fn unix_time(&self) -> Duration {
        self.0.unix_time()
    }

    fn park(&self, _: &Woken, deadline: Option<Duration>) -> Parking {
        let timeout = deadline.map(|deadline| deadline.saturating_sub(self.now()));
        if timeout == Some(Duration::ZERO) {
            return Parking::Due;
        }
        Parking::Wait { timeout, ticket: 0 }
    }

    fn unpark(&self, _: u64) {}
}

pub struct PostingClock {
    source: Arc<dyn TimeSource>,
    unix: Option<Duration>,
}

impl Default for PostingClock {
    fn default() -> Self {
        Self::system()
    }
}

impl PostingClock {
    pub fn system() -> Self {
        Self::from_source(Arc::new(RealTime(SystemClock::new())), None)
    }

    // Real time, with every date read as `unix` since the epoch.
    pub fn fixed_unix(unix: Duration) -> Self {
        Self::from_source(Arc::new(RealTime(SystemClock::new())), Some(unix))
    }

    // Time from `source`, with every date read as `unix` since the epoch
    // when one is given.
    pub fn from_source(source: Arc<dyn TimeSource>, unix: Option<Duration>) -> Self {
        Self { source, unix }
    }

    // Milliseconds since the Unix epoch, for the times a row records.
    pub fn unix_ms(&self) -> i64 {
        i64::try_from(self.unix_time().as_millis()).unwrap_or(i64::MAX)
    }
}

impl Clock for PostingClock {
    fn now(&self) -> Duration {
        self.source.now()
    }

    fn unix_time(&self) -> Duration {
        self.unix.unwrap_or_else(|| self.source.unix_time())
    }

    fn wait<'a, T>(
        &self,
        woken: &Woken,
        guard: MutexGuard<'a, T>,
        deadline: Option<Duration>,
    ) -> MutexGuard<'a, T> {
        let Parking::Wait { timeout, ticket } = self.source.park(woken, deadline) else {
            return guard;
        };
        let condvar = woken.condvar();
        let guard = match timeout {
            None => condvar.wait(guard).unwrap_or_else(PoisonError::into_inner),
            Some(timeout) => {
                condvar
                    .wait_timeout(guard, timeout)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0
            }
        };
        self.source.unpark(ticket);
        guard
    }

    fn on_move(&self, wake: Arc<dyn Fn() + Send + Sync>) {
        self.source.on_move(wake);
    }
}
