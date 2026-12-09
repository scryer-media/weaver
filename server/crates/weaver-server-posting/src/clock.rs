// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The clock posting runs read: real time, with the dates a job records
// read from a fixed instant where a test sets one, so its NZB comes out the
// same in every run.

use std::sync::{Condvar, MutexGuard};
use std::time::Duration;

use weaver_posting::{Clock, SystemClock};

#[derive(Default)]
pub struct PostingClock {
    system: SystemClock,
    unix: Option<Duration>,
}

impl PostingClock {
    pub fn system() -> Self {
        Self::default()
    }

    // Real time, with every date read as `unix` since the epoch.
    pub fn fixed_unix(unix: Duration) -> Self {
        Self {
            system: SystemClock::new(),
            unix: Some(unix),
        }
    }

    // Milliseconds since the Unix epoch, for the times a row records.
    pub fn unix_ms(&self) -> i64 {
        i64::try_from(self.unix_time().as_millis()).unwrap_or(i64::MAX)
    }
}

impl Clock for PostingClock {
    fn now(&self) -> Duration {
        self.system.now()
    }

    fn unix_time(&self) -> Duration {
        self.unix.unwrap_or_else(|| self.system.unix_time())
    }

    fn wait<'a, T>(
        &self,
        woken: &Condvar,
        guard: MutexGuard<'a, T>,
        deadline: Option<Duration>,
    ) -> MutexGuard<'a, T> {
        self.system.wait(woken, guard, deadline)
    }
}
