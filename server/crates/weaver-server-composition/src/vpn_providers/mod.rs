// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The VPN provider seam lives in weaver-server-net-runtime; the tests below
// open the composed database.
pub use weaver_server_net_runtime::vpn_providers::*;

#[cfg(test)]
mod tests;
