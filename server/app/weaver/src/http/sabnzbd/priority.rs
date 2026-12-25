// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! SABnzbd's priority numbers and names beside Weaver's three levels.

use weaver_server_api::{PRIORITY_ATTRIBUTE_KEY, QueuePriority};

// The level a job has.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Priority {
    High,
    Normal,
    Low,
}

impl Priority {
    // A job with no level, or one Weaver does not know, is a normal one.
    pub(super) fn of_job(metadata: &[(String, String)]) -> Self {
        let level = metadata
            .iter()
            .rev()
            .find(|(key, _)| key.eq_ignore_ascii_case(PRIORITY_ATTRIBUTE_KEY))
            .and_then(|(_, value)| QueuePriority::parse(value).ok());
        match level {
            Some(QueuePriority::High) => Self::High,
            Some(QueuePriority::Low) => Self::Low,
            Some(QueuePriority::Normal) | None => Self::Normal,
        }
    }

    // The value the job keeps.
    pub(super) fn stored(self) -> &'static str {
        match self {
            Self::High => QueuePriority::High,
            Self::Normal => QueuePriority::Normal,
            Self::Low => QueuePriority::Low,
        }
        .as_str()
    }

    // The name a queue slot shows.
    pub(super) fn shown(self) -> &'static str {
        match self {
            Self::High => "High",
            Self::Normal => "Normal",
            Self::Low => "Low",
        }
    }

    pub(super) fn number(self) -> i64 {
        match self {
            Self::High => 1,
            Self::Normal => 0,
            Self::Low => -1,
        }
    }
}

// The priority a client asks for. Three of SABnzbd's numbers are not levels:
// one takes the category's, one adds or leaves the job paused, one ends it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Asked {
    Repair,
    Force,
    High,
    Normal,
    Low,
    Paused,
    Stop,
    Default,
}

impl Asked {
    // The number of `Default`.
    pub(super) const DEFAULT_NUMBER: i64 = -100;

    pub(super) fn of_number(number: i64) -> Option<Self> {
        match number {
            3 => Some(Self::Repair),
            2 => Some(Self::Force),
            1 => Some(Self::High),
            0 => Some(Self::Normal),
            -1 => Some(Self::Low),
            -2 => Some(Self::Paused),
            -4 => Some(Self::Stop),
            Self::DEFAULT_NUMBER => Some(Self::Default),
            _ => None,
        }
    }

    // The level it stands for. Weaver has nothing above high: no job runs
    // while the queue is paused, so a forced one is a high one.
    pub(super) fn level(self) -> Priority {
        match self {
            Self::Repair | Self::Force | Self::High => Priority::High,
            Self::Low => Priority::Low,
            Self::Normal | Self::Paused | Self::Stop | Self::Default => Priority::Normal,
        }
    }
}
