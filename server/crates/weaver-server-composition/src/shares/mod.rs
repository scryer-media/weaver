// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The shares live in weaver-server-net-runtime. The tests that open the
// composed database are here.
pub use weaver_server_net_runtime::shares::*;

#[cfg(test)]
mod discovery_tests;
#[cfg(test)]
mod tests;
