// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Test support for the PostgreSQL tests, which each run in a schema of their
// own on the server WEAVER_TEST_POSTGRES_URL names.

use super::sql_runtime::{SqlArg, SqlRuntime, StoreDatastore};
use crate::persistence::WriteLabel;

// The advisory lock that orders the pg_trgm install across test processes.
const PG_TRGM_LOCK: i64 = 0x7765_6176_7472_676d;

// Installs pg_trgm in `public` of the database `admin` is connected to, unless
// the database already has it. pg_trgm exists once per database: a test schema
// that migrated first would otherwise take it, and its DROP SCHEMA ... CASCADE
// would drop it from under every other test. Call before creating a schema.
pub async fn ensure_pg_trgm_in_public(admin: &sqlx::PgPool) {
    let store = StoreDatastore::Postgres {
        pool: admin.clone(),
    };
    SqlRuntime::run_in_transaction(&store, WriteLabel::Test, |tx| {
        Box::pin(async move {
            tx.execute(
                "SELECT pg_advisory_xact_lock({})",
                &[SqlArg::I64(PG_TRGM_LOCK)],
            )
            .await?;
            tx.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm SCHEMA public", &[])
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}
