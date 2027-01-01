// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// It is weaver-server-postproc's. The tests open the composed database, so
// they stay here under the same module path.
pub use weaver_server_postproc::post_processing::rule::*;

#[cfg(all(test, unix))]
mod tests;
