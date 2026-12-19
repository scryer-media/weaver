// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The proposed I2P starter list, built into the binary. Reading it contacts
//! no host, requests no reseed and changes no trust: the operator previews
//! and confirms it like any other list.

/// The largest list accepted for preview or import.
pub const MAX_BYTES: usize = 1 << 20;

/// The default HTTPS reseed hosts and SU3 signer certificates i2pd ships,
/// and the open trackers i2psnark knows by name,
/// in the v1 list format.
pub const PROPOSED: &str = include_str!("../../../../api/i2p/starter-list.json");

const _: () = assert!(PROPOSED.len() <= MAX_BYTES);
