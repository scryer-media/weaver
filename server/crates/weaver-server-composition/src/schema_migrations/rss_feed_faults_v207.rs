// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 207 is SQL alone: a feed's row takes the cause of a failed poll.
//! Upgraded from 206 a failure keeps its text, and 214 gives it its cause.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// A feed whose last poll failed, as 206 held it.
pub(crate) const A_FAILED_FEED: &str = "
    INSERT INTO rss_feeds (id, name, url, last_error, consecutive_failures)
        VALUES (9, 'Feed', 'https://example.invalid/', 'HTTP error: timed out', 2);";

pub(crate) async fn the_feed_keeps_its_text(db: &StoreDatastore) {
    let row = SqlRuntime::fetch_optional(
        db.read_exec(),
        "SELECT last_error, last_fault FROM rss_feeds WHERE id = 9",
        &[],
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        row.opt_text("last_error").unwrap().as_deref(),
        Some("HTTP error: timed out")
    );
    assert_eq!(
        row.opt_text("last_fault").unwrap().as_deref(),
        Some("unknown")
    );
}

#[tokio::test]
async fn a_feed_that_had_failed_keeps_its_text() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(206, &directory, A_FAILED_FEED).await;
    the_feed_keeps_its_text(&db.datastore()).await;
}
