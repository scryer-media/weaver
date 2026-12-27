// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 204 is SQL alone; its tests are here, beside those of the steps
//! written in Rust.

use super::i2p_source_kinds_v201::upgraded_from;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

/// An I2P proxy as 203 held it.
pub(crate) fn an_i2p_proxy(mode: &str, enabled: bool) -> String {
    format!(
        r#"INSERT INTO proxy_profiles (id, config) VALUES
           (3, '{{"id":3,"kind":"I2p","enabled":{enabled},"i2p_mode":"{mode}"}}')"#
    )
}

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
