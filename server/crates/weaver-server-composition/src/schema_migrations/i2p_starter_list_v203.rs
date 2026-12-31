// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 203 is SQL alone; its tests are here, beside those of the
//! steps written in Rust.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// What 202 held once a list was accepted: its source, its signer with the
/// key `certificate` spells, and the release it was fetched as.
pub(crate) fn an_accepted_list(certificate: &str) -> String {
    format!(
        "INSERT INTO i2p_bootstrap_source (source_id, position, kind, location, operator)
         VALUES (1, 0, 'https', 'https://seed.invalid/', 'someone');
         INSERT INTO i2p_bootstrap_signer (signer_id, certificate, added_at)
         VALUES ('someone@seed.invalid', {certificate}, 7);
         INSERT INTO settings (key, value) VALUES ('i2p_starter_release', '2')"
    )
}

async fn count(db: &StoreDatastore, table: &str) -> i64 {
    SqlRuntime::fetch_optional(
        db.read_exec(),
        &format!("SELECT COUNT(*) AS held FROM {table}"),
        &[],
    )
    .await
    .unwrap()
    .unwrap()
    .i64("held")
    .unwrap()
}

pub(crate) async fn it_is_the_own_list(db: &StoreDatastore) {
    assert_eq!(
        count(
            db,
            "i2p_bootstrap_source WHERE location = 'https://seed.invalid/' AND operator = 'someone'"
        )
        .await,
        1
    );
    assert_eq!(
        count(
            db,
            "i2p_bootstrap_signer WHERE signer_id = 'someone@seed.invalid' AND added_at = 7"
        )
        .await,
        1
    );
    assert_eq!(
        count(db, "settings WHERE key = 'i2p_starter_release'").await,
        0
    );
    // No choice is made for the operator and nothing counts as fetched.
    assert_eq!(count(db, "i2p_list_settings").await, 0);
    assert_eq!(count(db, "i2p_signed_list").await, 0);
}

#[tokio::test]
async fn a_list_accepted_before_is_the_operators_own() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(202, &directory, &an_accepted_list("zeroblob(512)")).await;
    it_is_the_own_list(&db.datastore()).await;
}
