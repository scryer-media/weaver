// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Process-wide limits on how often an article whose sends are lost is sent.
//
// Production always runs on [`SendLimits::PRODUCTION`]. A test harness that
// makes a server fail every send, and cannot afford to wait out every one of
// them, may install smaller limits once, at process start, before any job
// runs.

use std::num::NonZeroU32;
use std::sync::OnceLock;

// Sends of an article lost under one Message-ID before the article goes out
// under its next one. A send is lost when its connection goes after some of
// the body was sent, or when its reply is lost and a check does not find
// the article; both count here alike.
pub const LOST_SENDS_PER_ID: u32 = 5;

// New Message-IDs an article is given for lost sends before it fails with
// `PartFailure::ConnectionDrops`, or `PartFailure::ServerErrors` when the
// server answered the last of them.
pub const LOST_SEND_REPOSTS: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendLimits {
    // See [`LOST_SENDS_PER_ID`].
    pub lost_sends_per_id: NonZeroU32,
    // See [`LOST_SEND_REPOSTS`].
    pub lost_send_reposts: u32,
}

impl SendLimits {
    // The limits every production process runs on.
    pub const PRODUCTION: SendLimits = SendLimits {
        lost_sends_per_id: NonZeroU32::new(LOST_SENDS_PER_ID).unwrap(),
        lost_send_reposts: LOST_SEND_REPOSTS,
    };

    // `<sends per Message-ID>x<new Message-IDs>`, such as `2x1`.
    pub fn parse(text: &str) -> Option<SendLimits> {
        let (sends, reposts) = text.trim().split_once('x')?;
        Some(SendLimits {
            lost_sends_per_id: sends.parse().ok()?,
            lost_send_reposts: reposts.parse().ok()?,
        })
    }
}

static LIMITS: OnceLock<SendLimits> = OnceLock::new();

// The limits this process runs on: whatever [`install`] set, or
// [`SendLimits::PRODUCTION`] if nothing was installed before first use.
pub fn send_limits() -> &'static SendLimits {
    LIMITS.get_or_init(|| SendLimits::PRODUCTION)
}

// Sets this process's limits. Must be called at process start: the first
// [`send_limits`] call fixes them for the life of the process, after which
// this returns the rejected value.
pub fn install(limits: SendLimits) -> Result<(), SendLimits> {
    LIMITS.set(limits)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_process_with_nothing_installed_runs_on_production() {
        assert_eq!(*send_limits(), SendLimits::PRODUCTION);
        assert_eq!(SendLimits::parse("5x3"), Some(SendLimits::PRODUCTION));
        assert_eq!(
            install(SendLimits::PRODUCTION),
            Err(SendLimits::PRODUCTION),
            "the first use fixes them"
        );
    }

    #[test]
    fn limits_that_make_no_sense_are_not_read() {
        for text in ["", "5", "0x3", "x3", "5x", "-1x1", "5x3x1"] {
            assert_eq!(SendLimits::parse(text), None, "{text:?}");
        }
    }
}
