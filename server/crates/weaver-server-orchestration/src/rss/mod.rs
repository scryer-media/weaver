// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// RSS above the pipeline: the pipeline's RSS, plus the service
// and its poller, which submit to the scheduler.
pub use weaver_server_composition::rss::*;

mod announcing;
mod holding;
mod matching;
mod owned;
mod poller;
mod searching;
pub mod service;

pub use announcing::{AnnounceRefusal, Announced, Announcement};
pub use searching::{SEARCH_TIMINGS, SearchNow, SearchSourceFault, SearchTimings};
pub use service::{
    FeedUnfetched, FeedUnread, ItemFault, RssFeedSyncReport, RssService, RssServiceError,
    RssSyncReport, SyncFault,
};
