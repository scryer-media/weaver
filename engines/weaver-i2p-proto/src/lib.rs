// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! I2P's wire formats and the cryptography they use.
//!
//! This crate reads bytes that strangers sent. It does no I/O, reads no
//! clock and runs on no async runtime: bytes, times and randomness are its
//! arguments. Every parser is given its input's length limit first.

#![deny(unsafe_code)]

mod ids;

pub use ids::{DestHash, RouterHash};

/// The longest router record read or kept, in bytes.
pub const ROUTER_INFO_MAX: usize = 3072;
