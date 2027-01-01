// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub const MAX_QUEUE_PAGE_SIZE: usize = 500;

/// The torrents a `torrents` page holds when `first` is not given.
pub const DEFAULT_TORRENT_PAGE: usize = 100;

/// The most torrents a `torrents` page holds: the most a queue page holds.
pub const MAX_TORRENT_PAGE: usize = crate::resolve::paging::MAX_QUEUE_PAGE_SIZE;
