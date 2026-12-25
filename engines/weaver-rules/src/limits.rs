// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use core::num::{NonZeroU32, NonZeroUsize};
use core::time::Duration;

/// The stack a thread must have when it calls [`crate::check`],
/// [`crate::Engine::build`] or [`crate::Evaluator::judge`]. With less, a rule
/// that was accepted can still end the process.
pub const MIN_STACK_BYTES: usize = 2 * 1024 * 1024;

/// What one rule and one input document may cost.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Wall-clock budget for one rule on one subject.
    pub eval_time: Duration,
    /// Units of work between two looks at the clock.
    pub timer_check_interval: NonZeroU32,
    /// Bytes in a rule's stored source.
    pub source_bytes: NonZeroUsize,
    /// Lines in a rule's stored source.
    pub source_lines: NonZeroUsize,
    /// Characters in one line of a rule's stored source.
    pub source_columns: NonZeroU32,
    /// Bound on one input document, as [`crate::Input::size`] counts it.
    pub input_bytes: usize,
}
