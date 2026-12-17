// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Test support for the PostgreSQL tests, which each run in a schema of their
// own on the server WEAVER_TEST_POSTGRES_URL names.

use sqlx::Connection;

use super::sql_runtime::{SqlArg, SqlConn};

// The advisory lock that orders the pg_trgm install across test processes.
const PG_TRGM_LOCK: i64 = 0x7765_6176_7472_676d;

// Installs pg_trgm in `public` of the database `base_url` names, unless the
// database already has it. pg_trgm exists once per database: a test schema
// that migrated first would otherwise take it, and its DROP SCHEMA ... CASCADE
// would drop it from under every other test. Call before creating a schema.
pub async fn ensure_pg_trgm_in_public(base_url: &str) {
    let mut conn = sqlx::PgConnection::connect(base_url).await.unwrap();
    let mut sql = SqlConn::Postgres(&mut conn);
    sql.execute("SELECT pg_advisory_lock({})", &[SqlArg::I64(PG_TRGM_LOCK)])
        .await
        .unwrap();
    let created = sql
        .execute("CREATE EXTENSION IF NOT EXISTS pg_trgm SCHEMA public", &[])
        .await;
    sql.execute(
        "SELECT pg_advisory_unlock({})",
        &[SqlArg::I64(PG_TRGM_LOCK)],
    )
    .await
    .unwrap();
    conn.close().await.unwrap();
    created.unwrap();
}
