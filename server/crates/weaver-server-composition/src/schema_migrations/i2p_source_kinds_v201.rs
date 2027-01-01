// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Migration 201 is SQL alone; its tests are here, beside those of the
//! steps written in Rust.

use super::{embedded_catalog, embedded_payload_bytes, replay_catalog_into_fresh_db};
use crate::persistence::connection::Database;
use crate::persistence::sql_runtime::{SqlRuntime, StoreDatastore};

// The digest of an upload, as 200 stored it: 64 hexadecimal digits.
const DIGEST: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

/// Two sources of 200: an HTTPS one and one that is a path as long as a
/// digest is.
pub(crate) fn a_path() -> String {
    format!(
        "INSERT INTO i2p_bootstrap_source (source_id, position, kind, location, operator)
         VALUES (1, 0, 'https', 'https://seed.invalid/list', 'someone'),
                (2, 1, 'file', '/{}', NULL)",
        "a".repeat(63)
    )
}

/// An upload of 200 and its bytes, spelled for `engine`.
pub(crate) fn an_upload(bytes: &str) -> String {
    format!(
        "INSERT INTO i2p_bootstrap_source (source_id, position, kind, location)
         VALUES (0, 0, 'file', '{DIGEST}');
         INSERT INTO i2p_bootstrap_file (source_id, format_version, su3)
         VALUES (0, 1, {bytes})"
    )
}

pub(super) async fn upgraded_from(
    version: i64,
    directory: &tempfile::TempDir,
    rows: &str,
) -> Database {
    let path = directory.path().join("weaver.db");
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true),
        )
        .await
        .unwrap();
    let catalog = embedded_catalog().unwrap();
    let payload = embedded_payload_bytes().unwrap();
    replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(version), true)
        .await
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(rows))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    tokio::task::spawn_blocking(move || Database::open(&path).unwrap())
        .await
        .unwrap()
}

// Each source as its id, kind and location, in the list's order.
async fn sources(db: &StoreDatastore) -> Vec<(i64, String, String)> {
    SqlRuntime::fetch_all(
        db.read_exec(),
        "SELECT source_id, kind, location FROM i2p_bootstrap_source ORDER BY position",
        &[],
    )
    .await
    .unwrap()
    .iter()
    .map(|row| {
        (
            row.i64("source_id").unwrap(),
            row.text("kind").unwrap(),
            row.text("location").unwrap(),
        )
    })
    .collect()
}

pub(crate) async fn a_path_is_gone(db: &StoreDatastore) {
    assert_eq!(
        sources(db).await,
        [(1, "https".into(), "https://seed.invalid/list".into())]
    );
}

pub(crate) async fn an_upload_is_kept(db: &StoreDatastore) {
    assert_eq!(sources(db).await, [(0, "upload".into(), DIGEST.to_owned())]);
    let held = async || {
        SqlRuntime::fetch_optional(
            db.read_exec(),
            "SELECT su3 FROM i2p_bootstrap_file WHERE source_id = 0",
            &[],
        )
        .await
        .unwrap()
        .map(|row| row.bytes("su3").unwrap())
    };
    assert_eq!(held().await, Some(vec![1, 2, 3]));
    // The bytes still leave with their source.
    SqlRuntime::execute(db.write_exec(), "DELETE FROM i2p_bootstrap_source", &[])
        .await
        .unwrap();
    assert_eq!(held().await, None);
}

#[tokio::test]
async fn a_source_that_is_a_server_path_leaves() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(200, &directory, &a_path()).await;
    a_path_is_gone(&db.datastore()).await;
}

#[tokio::test]
async fn an_uploaded_file_keeps_its_source_and_its_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let db = upgraded_from(200, &directory, &an_upload("X'010203'")).await;
    an_upload_is_kept(&db.datastore()).await;
}
