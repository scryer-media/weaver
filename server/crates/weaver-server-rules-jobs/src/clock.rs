// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The time as the rules service reads it, with one task that rings when the
// hour changes.

use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use weaver_server_composition::clock;
use weaver_server_rules::Clock;

const HOUR_MS: i64 = 3_600_000;

/// The machine's own time.
pub struct SystemClock {
    hours: watch::Receiver<u64>,
    ringer: JoinHandle<()>,
}

fn machine_ms() -> i64 {
    clock::Clock::unix_ms(&clock::SystemClock)
}

// The hour since the Unix epoch, 0 before it.
fn hour(at_ms: i64) -> u64 {
    u64::try_from(at_ms.div_euclid(HOUR_MS)).unwrap_or(0)
}

fn until_next_hour(at_ms: i64) -> Duration {
    Duration::from_millis((HOUR_MS - at_ms.rem_euclid(HOUR_MS)).unsigned_abs())
}

impl SystemClock {
    /// Follows the hours from here on. Called on the async runtime.
    pub fn new() -> Self {
        let (bell, hours) = watch::channel(hour(machine_ms()));
        Self {
            hours,
            ringer: tokio::spawn(ring(bell, machine_ms)),
        }
    }
}

impl Default for SystemClock {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for SystemClock {
    fn drop(&mut self) {
        self.ringer.abort();
    }
}

// Sleeps to the end of each hour. The time is read again after each sleep: a
// machine's clock may be set, or run apart from the timer.
pub(crate) async fn ring(bell: watch::Sender<u64>, now_ms: impl Fn() -> i64) {
    loop {
        tokio::time::sleep(until_next_hour(now_ms())).await;
        let now = hour(now_ms());
        bell.send_if_modified(|hour| std::mem::replace(hour, now) != now);
    }
}

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        machine_ms()
    }

    fn hours(&self) -> watch::Receiver<u64> {
        self.hours.clone()
    }
}
