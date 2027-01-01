// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What the last release check found, in its row.

use crate::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};
use crate::persistence::{Database, StateError};

// The most each text may weigh, as the table's own checks have it.
const MAX_VERSION: usize = 128;
const MAX_URL: usize = 2048;
const MAX_ETAG: usize = 256;

// The part of `UpdateStatus` that survives a restart.
//
// Transient fields (`checking`, `last_error`) are deliberately excluded, and
// `update_available` is recomputed against the running binary on load so an
// upgraded install does not come back up still advertising the version it now
// runs. The conditional-request validator rides along so a restart revalidates
// with a `304` instead of spending a fresh rate-limit unit.
#[derive(Debug, Clone, Default)]
pub(super) struct Found {
    pub(super) latest_version: Option<String>,
    pub(super) release_url: Option<String>,
    pub(super) published_at_epoch_ms: Option<i64>,
    pub(super) last_successful_check_at_epoch_ms: Option<i64>,
    pub(super) etag: Option<String>,
}

// A text past its bound is not kept: the next check learns it again.
fn bounded(text: Option<String>, most: usize) -> SqlArg {
    SqlArg::OptText(text.filter(|text| (1..=most).contains(&text.len())))
}

fn found(row: &SqlRow) -> Result<Found, StateError> {
    Ok(Found {
        latest_version: row.opt_text("latest_version")?,
        release_url: row.opt_text("release_url")?,
        published_at_epoch_ms: row.opt_i64("published_at_ms")?,
        last_successful_check_at_epoch_ms: row.opt_i64("succeeded_at_ms")?,
        etag: row.opt_text("etag")?,
    })
}

pub(super) fn load(db: &Database) -> Option<Found> {
    let store = db.datastore();
    let read = db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_optional(
            store.read_exec(),
            "SELECT latest_version, release_url, published_at_ms, succeeded_at_ms, etag
               FROM release_check WHERE id = 1",
            &[],
        )
        .await?
        .as_ref()
        .map(found)
        .transpose()
    });
    read.unwrap_or_else(|error: StateError| {
        tracing::warn!(error = %error, "failed to read what the last release check found");
        None
    })
}

pub(super) fn save(db: &Database, found: Found) -> Result<(), StateError> {
    let store = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            store.write_exec(),
            "INSERT INTO release_check
                 (id, latest_version, release_url, published_at_ms, succeeded_at_ms, etag)
             VALUES (1, {}, {}, {}, {}, {})
             ON CONFLICT (id) DO UPDATE SET latest_version = excluded.latest_version,
                 release_url = excluded.release_url,
                 published_at_ms = excluded.published_at_ms,
                 succeeded_at_ms = excluded.succeeded_at_ms,
                 etag = excluded.etag",
            &[
                bounded(found.latest_version, MAX_VERSION),
                bounded(found.release_url, MAX_URL),
                SqlArg::OptI64(found.published_at_epoch_ms),
                SqlArg::OptI64(found.last_successful_check_at_epoch_ms),
                bounded(found.etag, MAX_ETAG),
            ],
        )
        .await?;
        Ok(())
    })
}
