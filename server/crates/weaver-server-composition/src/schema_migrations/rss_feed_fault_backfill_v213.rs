// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 213 is SQL alone: a failed poll stored with its text and no cause
//! takes the code of a cause not known.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// A feed as 212 held it that never failed, one that failed before its cause
/// was stored, and one that failed since.
pub(crate) const FEEDS: &str = "
    INSERT INTO rss_feeds (id, name, url, last_error, last_fault, consecutive_failures)
        VALUES (1, 'Answered', 'https://example.invalid/', NULL, NULL, 0),
               (2, 'Before', 'https://example.invalid/', 'HTTP error: timed out', NULL, 2),
               (3, 'Since', 'https://example.invalid/', 'no such host', 'resolve', 1);";

pub(crate) async fn only_a_failure_without_a_cause_takes_one(db: &StoreDatastore) {
    let rows = SqlRuntime::fetch_all(
        db.read_exec(),
        "SELECT last_error, last_fault FROM rss_feeds ORDER BY id",
        &[],
    )
    .await
    .unwrap();
    let held: Vec<_> = rows
        .iter()
        .map(|row| {
            (
                row.opt_text("last_error").unwrap(),
                row.opt_text("last_fault").unwrap(),
            )
        })
        .collect();
    assert_eq!(
        held,
        [
            (None, None),
            (Some("HTTP error: timed out".into()), Some("unknown".into())),
            (Some("no such host".into()), Some("resolve".into())),
        ]
    );
}

#[tokio::test]
async fn a_failure_stored_without_a_cause_has_one_not_known() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(212, &directory, FEEDS).await;
    only_a_failure_without_a_cause_takes_one(&db.datastore()).await;
}
