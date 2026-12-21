// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The engine's random draws, each read from the system's source
//! (`getrandom`). A draw the source cannot give stops the process: nothing
//! falls back to another generator.

use rand::{
    RngExt,
    distr::{Distribution, StandardUniform},
    rand_core::UnwrapErr,
    rngs::SysRng,
};

/// A generator for `rand`'s picks (ranges, shuffles, samples) whose every
/// draw is read from the system's source.
pub(crate) fn system() -> UnwrapErr<SysRng> {
    UnwrapErr(SysRng)
}

/// A value drawn from the system's source.
pub(crate) fn draw<T>() -> T
where
    StandardUniform: Distribution<T>,
{
    system().random()
}

/// Fills `dest` from the system's source.
pub(crate) fn fill(dest: &mut [u8]) {
    getrandom::fill(dest).expect("system randomness");
}
