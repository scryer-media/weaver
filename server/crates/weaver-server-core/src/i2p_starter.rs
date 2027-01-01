// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Keeps the signed I2P starter list current while the operator has that on.
//! What is in effect, and what of it the operator adds, is `I2pLists`'s.

mod fetch;
mod service;

pub use service::StarterListService;
