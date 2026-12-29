// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Set WEAVER_TEST_POSTGRES_URL to a test database with CREATE SCHEMA rights.
//! Each test runs the router migrations in its own schema through the server's pool.

use super::*;
use crate::persistence::WriteLabel;
use crate::persistence::sql_services::{MigrationRunner, PostgresServices};

struct RouterMigration(String);

impl MigrationRunner for RouterMigration {
    async fn sqlite_version(&self, _: &sqlx::SqlitePool) -> SqlResult<Option<i64>> {
        unreachable!()
    }

    async fn migrate_sqlite(&self, _: &sqlx::SqlitePool) -> SqlResult<()> {
        unreachable!()
    }

    async fn postgres_version(&self, _: &sqlx::PgPool) -> SqlResult<Option<i64>> {
        Ok(None)
    }

    async fn migrate_postgres(&self, pool: &sqlx::PgPool) -> SqlResult<()> {
        let db = StoreDatastore::Postgres { pool: pool.clone() };
        let schema = self.0.clone();
        Sql::run_in_transaction(&db, WriteLabel::Test, move |tx| {
            let schema = schema.clone();
            Box::pin(async move {
                tx.execute(&format!("CREATE SCHEMA {schema}"), &[]).await?;
                let active = tx
                    .fetch_optional("SELECT current_schema()::text AS active", &[])
                    .await?
                    .ok_or_else(refused)?;
                assert_eq!(active.text("active")?, schema);
                for statement in POSTGRES
                    .iter()
                    .flat_map(|step| step.split(';'))
                    .filter(|sql| !sql.trim().is_empty())
                {
                    tx.execute(statement, &[]).await?;
                }
                Ok(())
            })
        })
        .await
    }
}

async fn with_store<F>(check: impl FnOnce(SqlRouterStore) -> F)
where
    F: Future<Output = ()> + Send + 'static,
{
    let Some(base) = std::env::var("WEAVER_TEST_POSTGRES_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
    else {
        eprintln!("skipping I2P PostgreSQL contract without WEAVER_TEST_POSTGRES_URL");
        return;
    };
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).unwrap();
    let schema = format!("weaver_test_i2p_{:032x}", u128::from_be_bytes(nonce));
    let mut url = url::Url::parse(&base).unwrap();
    url.query_pairs_mut()
        .append_pair("options", &format!("-csearch_path={schema}"));
    let services = PostgresServices::new(url, RouterMigration(schema.clone()))
        .await
        .unwrap();
    let db = services.datastore();
    let store = SqlRouterStore::new(db.clone(), &EncryptionKey::generate()).unwrap();
    // Even an assertion failure must leave no schema behind.
    let result = tokio::spawn(check(store)).await;
    Sql::execute(
        db.write_exec(),
        &format!("DROP SCHEMA {schema} CASCADE"),
        &[],
    )
    .await
    .unwrap();
    services.pool().close().await;
    result.unwrap();
}

#[tokio::test]
async fn identity_durability_rollback_and_invalidation() {
    with_store(async |s| {
        check_identity(&s).await;
        check_generations(&s).await;
        s.reset_identity().await.unwrap();

        // Require durable writes even when the server pool normally uses off.
        Sql::execute(
            s.sql.db.write_exec(),
            "ALTER TABLE i2p_router ADD CHECK (current_setting('synchronous_commit') = 'on')",
            &[],
        )
        .await
        .unwrap();
        let mut old = identity();
        old.published = None;
        old.last_shutdown_at = None;
        s.commit_identity(&old).await.unwrap();

        // A deferred constraint lets the upsert finish, then rejects COMMIT.
        for sql in [
            "CREATE TABLE allowed_port (port BIGINT PRIMARY KEY)",
            "INSERT INTO allowed_port VALUES (23040)",
            "ALTER TABLE i2p_router ADD FOREIGN KEY (listen_port)
             REFERENCES allowed_port(port) DEFERRABLE INITIALLY DEFERRED",
        ] {
            Sql::execute(s.sql.db.write_exec(), sql, &[]).await.unwrap();
        }
        let mut replacement = old.clone();
        replacement.keys[0] = 42;
        replacement.listen_port += 1;
        assert!(s.commit_identity(&replacement).await.is_err());
        let reopened = SqlRouterStore::new(s.sql.db.clone(), &s.key).unwrap();
        assert!(reopened.load_identity().await.unwrap().as_ref() == Some(&old));
        replacement.listen_port = old.listen_port;
        reopened.commit_identity(&replacement).await.unwrap();
        assert!(s.load_identity().await.unwrap().as_ref() == Some(&replacement));
    })
    .await;
}

#[tokio::test]
#[ignore = "directory storage profile on the disposable PostgreSQL fixture"]
async fn directory_storage_profile() {
    with_store(async |s| storage::profile(&s).await).await;
}

#[tokio::test]
async fn directory_checkpoint_order_and_cross_batch_rollback() {
    with_store(async |s| check_checkpoint(&s).await).await;
}

#[tokio::test]
async fn directory_batches_rollback_invalidation_and_pruning() {
    with_store(async |s| {
        check_directory(&s).await;
        let prune = check_pruning(&s).await;
        assert!(!s.prune(prune).await.unwrap());
        s.save(Delta::default()).await.unwrap();
    })
    .await;
}

#[tokio::test]
async fn settings_sources_and_atomic_list_replacement() {
    with_store(async |s| {
        check_settings(&s).await;
        check_upload(&s).await;
        check_sources(&s).await;
        check_accept_list(&s).await;
        check_starter_list(&s).await;
    })
    .await;
}

#[tokio::test]
async fn canonical_names_and_capacity() {
    with_store(async |s| check_names(&s).await).await;
    with_store(names::check_paging).await;
    with_store(names::check_origin).await;
}
