// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! When data may leave. The congestion window decides how much.
//!
//! The token bucket of RFC 9002 section 7.7, filled at N * cwnd / srtt with
//! its N of 1.25. It holds the initial window, or what the rate adds in one
//! step of the caller's timer when that is more: a sender that only its
//! timer wakes still sends at the rate. On a round trip of a step or less
//! that is more than a window, and only the window limits.

use super::{
    MTU, PROBE_MTU,
    send::{INITIAL_CWND, PAYLOAD},
};
use std::time::{Duration, Instant};

/// The step of the timer that wakes the sender.
pub(super) const TICK: Duration = Duration::from_millis(1);
const GAIN: f64 = 1.25;
// A packet may leave while anything is left in the bucket, so the last one
// of a burst is not counted.
const BURST: usize = INITIAL_CWND - PAYLOAD;
const _: () = assert!(BURST + PROBE_MTU <= 14_720 && INITIAL_CWND <= 10 * MTU);

/// Bytes in a second for a window in each smoothed round trip.
#[derive(Clone, Copy)]
pub(super) struct Rate(f64);

impl Rate {
    pub fn new(window: usize, srtt: Duration) -> Self {
        Self(GAIN * window as f64 / srtt.as_secs_f64().max(1e-9))
    }

    fn bucket(self) -> f64 {
        (self.0 * TICK.as_secs_f64()).max(BURST as f64)
    }
}

#[derive(Default)]
pub(super) struct Pacer {
    /// Bytes taken from the bucket and not yet filled in again.
    taken: f64,
    /// When `taken` was last brought up to date.
    at: Option<Instant>,
    #[cfg(test)]
    pub off: bool,
}

impl Pacer {
    pub fn reset(&mut self) {
        self.taken = 0.0;
        self.at = None;
    }

    /// When the next packet may leave, if not yet at `now`.
    pub fn wait(&mut self, now: Instant, rate: Rate) -> Option<Instant> {
        #[cfg(test)]
        if self.off {
            return None;
        }
        let Some(since) = self.at.replace(now) else {
            // What left before a round trip was measured has gone by.
            self.taken = 0.0;
            return None;
        };
        let filled = rate.0 * now.saturating_duration_since(since).as_secs_f64();
        self.taken = (self.taken - filled).max(0.0);
        let over = self.taken - rate.bucket();
        (over > 0.0).then(|| now + Duration::from_secs_f64(over / rate.0) + Duration::from_nanos(1))
    }

    pub fn sent(&mut self, bytes: usize) {
        self.taken += bytes as f64;
    }
}
