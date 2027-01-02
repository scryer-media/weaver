// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Torrents and RSS feeds.

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

pub mod rss;
pub mod torrents;
