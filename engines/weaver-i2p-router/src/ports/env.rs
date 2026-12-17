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

    /// Fills `bytes` with randomness fit for keys.
    fn fill(&mut self, bytes: &mut [u8]);
}
