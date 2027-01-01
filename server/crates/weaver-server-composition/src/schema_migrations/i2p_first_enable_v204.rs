// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migrations 204 and 205 are SQL alone; their tests are here, beside those
//! of the steps written in Rust.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// An I2P proxy as 203 held it.
pub(crate) fn an_i2p_proxy(mode: &str, enabled: bool) -> String {
    format!(
        r#"INSERT INTO proxy_profiles (id, config) VALUES
           (3, '{{"id":3,"kind":"I2p","enabled":{enabled},"i2p_mode":"{mode}"}}')"#
    )
}

/// What 204 held of a release check.
pub(crate) const A_RELEASE_CHECK: &str = r#"INSERT INTO settings (key, value) VALUES
    ('update_check_state', '{"latest_version":"9.8.7","release_url":"https://example.invalid/r","published_at_epoch_ms":5,"last_successful_check_at_epoch_ms":6,"etag":"\"x\""}')"#;

pub(crate) async fn confirmed(db: &StoreDatastore) -> bool {
    SqlRuntime::fetch_optional(
        db.read_exec(),
        "SELECT confirmed FROM i2p_first_enable WHERE confirmed = 1",
        &[],
    )
    .await
    .unwrap()
    .is_some()
}

pub(crate) async fn the_check_has_its_row(db: &StoreDatastore) {
    let row = SqlRuntime::fetch_optional(db.read_exec(), "SELECT * FROM release_check", &[])
        .await
        .unwrap()
        .unwrap();
    let text = |column: &str| row.opt_text(column).unwrap();
    assert_eq!(text("latest_version").as_deref(), Some("9.8.7"));
    assert_eq!(
        text("release_url").as_deref(),
        Some("https://example.invalid/r")
    );
    assert_eq!(text("etag"), None);
    assert_eq!(row.opt_i64("published_at_ms").unwrap(), Some(5));
    assert_eq!(row.opt_i64("succeeded_at_ms").unwrap(), Some(6));
    let left = SqlRuntime::fetch_optional(
        db.read_exec(),
        "SELECT key FROM settings WHERE key = 'update_check_state'",
        &[],
    );
    assert!(left.await.unwrap().is_none());
}

#[tokio::test]
async fn a_router_already_enabled_counts_as_confirmed_and_no_other() {
    for (mode, enabled, expected) in [
        ("BuiltIn", true, true),
        ("BuiltIn", false, false),
        ("External", true, false),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let db = upgraded_from(203, &directory, &an_i2p_proxy(mode, enabled)).await;
        assert_eq!(
            confirmed(&db.datastore()).await,
            expected,
            "{mode} {enabled}"
        );
    }
}

// The rebuilt table keeps the row there was.
#[tokio::test]
async fn the_routers_settings_outlive_the_wider_dns_choice() {
    let directory = tempfile::tempdir().unwrap();
    let rows = "INSERT INTO i2p_router_settings VALUES
        (1, 20, 30, 0, 1, 128, 64, 128, 8, 1, 0, 17777, NULL, NULL, 2, 0, 4, 80, 1000, 600000,
         9, 0, 1, 0, 1)";
    let db = upgraded_from(203, &directory, rows).await.datastore();
    let row = SqlRuntime::fetch_optional(
        db.read_exec(),
        "SELECT * FROM i2p_router_settings WHERE id = 1",
        &[],
    )
    .await
    .unwrap()
    .unwrap();
    for (column, value) in [
        ("bandwidth_in_kib", 20),
        ("bandwidth_out_kib", 30),
        ("inherit_inbound", 0),
        ("memory_mib", 128),
        ("listen_port", 17777),
        ("reachability", 2),
        ("dns_profile_id", 9),
        ("auto_tcp", 1),
        ("auto_udp", 0),
    ] {
        assert_eq!(row.i64(column).unwrap(), value, "{column}");
    }
    let system = "UPDATE i2p_router_settings SET dns_profile_id = 0 WHERE id = 1";
    SqlRuntime::execute(db.write_exec(), system, &[])
        .await
        .unwrap();
}

#[tokio::test]
async fn a_release_check_moves_out_of_the_settings() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(204, &directory, A_RELEASE_CHECK).await;
    the_check_has_its_row(&db.datastore()).await;
}
