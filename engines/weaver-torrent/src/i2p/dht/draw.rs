// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The DHT's random draws, every one read from its [`Random`]: the
//! system's source (`getrandom`, [`system_random`]) outside tests. A draw
//! the source cannot give fails as [`RandomFailed`]; nothing falls back to
//! a fixed value.
//!
//! [`system_random`]: crate::tracker::tracker_comms_udp::system_random

use std::num::NonZeroU32;

use crate::tracker::tracker_comms_udp::{Random, RandomFailed};

/// Why no fresh value was drawn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Undrawn {
    /// The system's random source failed.
    Random,
    /// Every draw allowed gave a value already in use.
    Taken,
}

impl From<RandomFailed> for Undrawn {
    fn from(RandomFailed: RandomFailed) -> Self {
        Self::Random
    }
}

/// Fills `bytes` from `random`.
pub(crate) fn fill(random: &Random, bytes: &mut [u8]) -> Result<(), RandomFailed> {
    random(bytes).map_err(|_| RandomFailed)
}

/// A number below `n`, each as likely as the next: a draw at or past the
/// last whole multiple of `n` a `u32` holds is drawn again.
pub(crate) fn below(random: &Random, n: NonZeroU32) -> Result<u32, RandomFailed> {
    let n = u64::from(n.get());
    let span = 1u64 << u32::BITS;
    let width = span / n;
    loop {
        let mut bytes = [0; 4];
        fill(random, &mut bytes)?;
        let drawn = u64::from(u32::from_be_bytes(bytes));
        // Below `n`, which is a `u32`.
        if drawn < width * n
            && let Ok(drawn) = u32::try_from(drawn / width)
        {
            return Ok(drawn);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// A source giving `draws` in turn, each as four big-endian bytes.
    fn giving(draws: Vec<u32>) -> Random {
        let next = Arc::new(AtomicUsize::new(0));
        Arc::new(move |bytes: &mut [u8]| {
            let draw = draws[next.fetch_add(1, Ordering::Relaxed)];
            bytes.copy_from_slice(&draw.to_be_bytes());
            Ok(())
        })
    }

    fn n(n: u32) -> NonZeroU32 {
        NonZeroU32::new(n).unwrap()
    }

    // 2^32 is one past a multiple of 3: its last value is drawn again, and
    // the rest fall in three equal widths.
    #[test]
    fn a_draw_past_the_last_whole_multiple_is_drawn_again() {
        let width = (1u64 << 32) / 3;
        let last = u32::try_from(width * 3 - 1).unwrap();
        let random = giving(vec![u32::MAX, 0]);
        assert_eq!(below(&random, n(3)), Ok(0));
        let random = giving(vec![last]);
        assert_eq!(below(&random, n(3)), Ok(2));
        let random = giving(vec![u32::try_from(width).unwrap()]);
        assert_eq!(below(&random, n(3)), Ok(1));
    }

    #[test]
    fn a_failed_source_fails_the_draw() {
        let failing: Random = Arc::new(|_: &mut [u8]| Err(getrandom::Error::UNEXPECTED));
        assert_eq!(below(&failing, n(41)), Err(RandomFailed));
        assert_eq!(fill(&failing, &mut [0; 8]), Err(RandomFailed));
    }
}
