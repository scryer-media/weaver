// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::{Context, Result};
use weaver_server_core::Database;

use crate::torrents::left_out;

// Refuses, in a build without RSS feeds, what changes or asks one.
pub fn require_rss_feeds(ctx: &Context<'_>) -> Result<()> {
    let rss_feeds = ctx.data::<Database>()?.rss_feeds();
    rss_feeds.required().map_err(left_out)
}
