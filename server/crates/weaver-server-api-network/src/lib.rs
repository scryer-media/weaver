// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

pub mod dns;
pub mod networking;
pub mod proxies;
pub mod servers;
pub mod smb_discovery;
pub mod smb_shares;
pub mod speed_test;
pub mod vpn_providers;
