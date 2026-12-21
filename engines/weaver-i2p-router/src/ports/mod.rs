// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What the router asks of the program it lives in.

use std::{future::Future, pin::Pin};

pub mod bootstrap;
pub mod env;
pub mod net;
pub mod store;

/// The answer of a port that takes time.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[cfg(test)]
mod tests;
