// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 213 is SQL alone: a failed upgrade run stored with its text and
//! no cause takes the cause its text says.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// A run as 212 held it, failed with `error`.
pub(crate) fn held(status: &str, error: &str) -> String {
    format!(
        "INSERT INTO settings (key, value) VALUES ('application_upgrade_run', \
         '{{\"run_id\":\"r\",\"status\":\"{status}\",\"phase\":\"restarting\",\"error\":{error}}}');"
    )
}

async fn stored(db: &StoreDatastore) -> String {
    SqlRuntime::fetch_all(
        db.read_exec(),
        "SELECT value FROM settings WHERE key = 'application_upgrade_run'",
        &[],
    )
    .await
    .unwrap()[0]
        .text("value")
        .unwrap()
}

pub(crate) const RUNS: [(&str, &str, Option<&str>); 6] = [
    (
        "failed",
        "\"upgrade did not boot the expected version; backups preserved\"",
        Some("unexpected_boot"),
    ),
    (
        "failed",
        "\"Windows restarted, but the upgrade it was waiting for did not install and the previous version is still running. Installer log: C:/x.log\"",
        Some("reboot_did_not_install"),
    ),
    (
        "failed",
        "\"The upgrade waited seven days for a Windows restart to finish installing it.\"",
        Some("reboot_wait_expired"),
    ),
    (
        "failed",
        "\"HTTP status server error (504 Gateway Timeout) for url (https://github.com/releases/manifest.json)\"",
        Some("release_host_unavailable"),
    ),
    ("failed", "\"no space left\"", Some("other")),
    ("completed", "null", None),
];

pub(crate) async fn the_run_has_the_cause(db: &StoreDatastore, cause: Option<&str>) {
    let value = stored(db).await;
    let expected = cause.map_or_else(
        || "{\"run_id\"".to_string(),
        |cause| format!("{{\"failure\":\"{cause}\",\"run_id\""),
    );
    assert!(value.starts_with(&expected), "{value}");
}

#[tokio::test]
async fn a_failed_run_takes_the_cause_its_text_says() {
    for (status, error, cause) in RUNS {
        let directory = tempfile::tempdir().unwrap();
        let db = upgraded_from(212, &directory, &held(status, error)).await;
        the_run_has_the_cause(&db.datastore(), cause).await;
    }
}
