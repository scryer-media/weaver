// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! I2P's wire formats and the cryptography they use.
//!
//! This crate reads bytes that strangers sent. It does no I/O, reads no
//! clock and runs on no async runtime. The caller supplies times and random
//! input except for ML-KEM, which draws randomness inside AWS-LC.
//! Every parser checks its input's size before decoding.

#![deny(unsafe_code)]

pub mod build;
pub mod cipher;
pub mod datagram;
pub mod elligator;
pub mod frame;
pub mod i2np;
mod ids;
pub mod lease;
pub mod noise;
pub mod ntcp2;
pub mod ratchet;
mod reader;
pub mod record;
pub mod router_store;
pub mod routing;
pub mod session;
pub mod signature;
pub mod ssu2;
pub mod streaming;
pub mod su3;
pub mod termination;
pub mod tunnel;

pub use ids::{DestHash, RouterHash};

/// The longest router record read or kept, in bytes.
pub const ROUTER_INFO_MAX: usize = 3072;
