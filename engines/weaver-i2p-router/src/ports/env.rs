// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The clock and randomness.

use std::time::{Instant, SystemTime};

/// Time and randomness, real in production and simulated in tests.
///
/// It is read per packet, so the router takes it as a type parameter and
/// not behind a pointer. The cryptography library draws what its own key
/// generation needs by itself; that randomness does not come from here.
pub trait Env: Send + 'static {
    /// A clock that never goes back, for timers.
    fn now(&self) -> Instant;

    /// The date, for what the protocol dates.
    fn wall(&self) -> SystemTime;

    /// Unix milliseconds for I2NP and signed router records.
    fn wall_millis(&self) -> Option<u64> {
        self.wall()
            .duration_since(SystemTime::UNIX_EPOCH)
            .ok()?
            .as_millis()
            .try_into()
            .ok()
    }

    /// Whole Unix seconds for leases and SSU2. NTCP2 rounds to nearest.
    fn wall_seconds(&self) -> Option<u32> {
        (self.wall_millis()? / 1000).try_into().ok()
    }

    /// Fills `bytes` with randomness fit for keys. It does not fail: an
    /// environment whose source can fail reports that through
    /// [`Env::random_failed`] instead.
    fn fill(&mut self, bytes: &mut [u8]);

    /// Says whether the source can be drawn from. The router asks once,
    /// before it draws a key. A source that has failed a draw stays
    /// failed, so this fails whenever [`Env::random_failed`] holds.
    /// Nothing is taken from the stream `fill` returns, so a
    /// deterministic environment keeps its sequence.
    fn check_random(&mut self) -> std::io::Result<()> {
        if self.random_failed() {
            return Err(std::io::Error::other("random source unavailable"));
        }
        Ok(())
    }

    /// Whether a draw has failed. Bytes from a failed draw are not
    /// random, so the router stops at its next turn, and the environment
    /// keeps everything drawn after the failure off the network. Every
    /// long-lived or persisted secret is checked against this right after
    /// its draw, before it is signed with, stored or sent. Nothing clears
    /// it within a process.
    fn random_failed(&self) -> bool {
        false
    }
}
