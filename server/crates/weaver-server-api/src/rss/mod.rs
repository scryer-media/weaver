// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub mod types;

#[cfg(test)]
pub(crate) use weaver_server_core::rss::{FeedUnfetched, FeedUnread};
pub use weaver_server_core::rss::{RssFeedSyncReport, RssService, RssServiceError, RssSyncReport};

pub use crate::schema::rss_mutation as mutation;
pub use crate::schema::rss_query as query;
