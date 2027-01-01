// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::StateError;
#[cfg(test)]
use crate::migration_assets::CompiledMigrationCatalog;
use crate::migration_assets::MigrationInstallKind;
#[cfg(test)]
use crate::migration_assets::{CompiledMigrationStep, EngineScope};
use crate::persistence::sql_runtime::SqlConn;
use crate::schema_migrations::{
    MigrationMode, candidate_attributes_v160, egress_quotas_v53, history_attributes_v159,
    history_release_name_v87, history_retention_v89, history_search_key_v88, job_attributes_v157,
    networking_bandwidth_v94, nzb_tables_v85, proxy_dns_v125, proxy_resolver_v64,
    rss_attributes_v158, script_concurrency_v58, script_instances_v55, server_limit_v92,
    stored_forms_v200, torrent_metainfo_outputs_v140, torrent_private_v126,
    torrent_saved_peers_v156, tracker_hosts_v105, unwanted_extensions_v56,
};
pub(crate) use runner::max_recorded_migration_version;
use sqlx::{AssertSqlSafe, PgPool};
use weaver_server_db::persistence::store_fault::MigrationFault;
use weaver_server_migrations::postgres_migrations as runner;
use weaver_server_migrations::schema_migrations::db_err;

struct DomainHooks;

impl runner::PostgresMigrationHooks for DomainHooks {
    async fn run_rust_hook(
        hook_id: &str,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        version: i64,
        install_kind: MigrationInstallKind,
    ) -> Result<(), StateError> {
        run_postgres_rust_hook(hook_id, tx, version, install_kind).await
    }
}

pub(crate) async fn run_migrations(pool: &PgPool, mode: MigrationMode) -> Result<(), StateError> {
    runner::run_migrations::<DomainHooks>(pool, matches!(mode, MigrationMode::ValidateOnly)).await
}

#[cfg(test)]
pub(crate) async fn replay_catalog_into_fresh_db(
    pool: &PgPool,
    catalog: &CompiledMigrationCatalog,
    payload_bytes: &[u8],
    through_version: Option<i64>,
) -> Result<(), StateError> {
    runner::replay_catalog_into_fresh_db::<DomainHooks>(
        pool,
        catalog,
        payload_bytes,
        through_version,
    )
    .await
}

async fn run_postgres_rust_hook(
    hook_id: &str,
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    _version: i64,
    _install_kind: MigrationInstallKind,
) -> Result<(), StateError> {
    crate::migration_hook_ids::validate_migration_hook_id(hook_id)
        .map_err(|error| StateError::from(MigrationFault::UnknownHook(error.0)))?;
    match hook_id {
        "restart_active_jobs_drop_active_segments_v28" => {
            restart_active_jobs_drop_active_segments_v28(tx).await
        }
        egress_quotas_v53::HOOK_ID => {
            egress_quotas_v53::move_isp_cap_to_system_egress(&mut SqlConn::Postgres(tx)).await
        }
        script_instances_v55::HOOK_ID => {
            script_instances_v55::move_script_wiring_to_instances(&mut SqlConn::Postgres(tx)).await
        }
        unwanted_extensions_v56::HOOK_ID => {
            unwanted_extensions_v56::fill_default_unwanted_extensions(&mut SqlConn::Postgres(tx))
                .await
        }
        script_concurrency_v58::HOOK_ID => {
            script_concurrency_v58::raise_script_concurrency(&mut SqlConn::Postgres(tx)).await
        }
        proxy_resolver_v64::HOOK_ID => {
            proxy_resolver_v64::name_proxy_resolvers(&mut SqlConn::Postgres(tx)).await
        }
        nzb_tables_v85::HOOK_ID => {
            nzb_tables_v85::move_nzbs_and_outlines(&mut SqlConn::Postgres(tx)).await
        }
        history_release_name_v87::HOOK_ID => {
            history_release_name_v87::fill_history_release_names(&mut SqlConn::Postgres(tx)).await
        }
        history_search_key_v88::HOOK_ID => {
            history_search_key_v88::fill_history_search_keys_and_fuzzy(&mut SqlConn::Postgres(tx))
                .await
        }
        history_retention_v89::HOOK_ID => {
            history_retention_v89::seed_history_retention(&mut SqlConn::Postgres(tx)).await
        }
        server_limit_v92::HOOK_ID => {
            server_limit_v92::trim_servers_to_limit(&mut SqlConn::Postgres(tx)).await
        }
        networking_bandwidth_v94::HOOK_ID => {
            networking_bandwidth_v94::move_bandwidth_to_networking(&mut SqlConn::Postgres(tx)).await
        }
        tracker_hosts_v105::HOOK_ID => {
            tracker_hosts_v105::fill_tracker_hosts(&mut SqlConn::Postgres(tx)).await
        }
        proxy_dns_v125::HOOK_ID => {
            proxy_dns_v125::dns_profiles_from_proxies(&mut SqlConn::Postgres(tx)).await
        }
        torrent_private_v126::HOOK_ID => {
            torrent_private_v126::fill_torrent_private(&mut SqlConn::Postgres(tx)).await
        }
        torrent_metainfo_outputs_v140::HOOK_ID => {
            torrent_metainfo_outputs_v140::move_torrent_metainfo_outputs(&mut SqlConn::Postgres(tx))
                .await
        }
        torrent_saved_peers_v156::HOOK_ID => {
            torrent_saved_peers_v156::move_torrent_saved_peers(&mut SqlConn::Postgres(tx)).await
        }
        job_attributes_v157::HOOK_ID => {
            job_attributes_v157::move_job_attributes(&mut SqlConn::Postgres(tx)).await
        }
        rss_attributes_v158::HOOK_ID => {
            rss_attributes_v158::move_rss_attributes(&mut SqlConn::Postgres(tx)).await
        }
        history_attributes_v159::HOOK_ID => {
            history_attributes_v159::move_history_attributes(&mut SqlConn::Postgres(tx)).await
        }
        candidate_attributes_v160::HOOK_ID => {
            candidate_attributes_v160::move_candidate_attributes(&mut SqlConn::Postgres(tx)).await
        }
        stored_forms_v200::HOOK_ID => {
            stored_forms_v200::store_one_form(
                &mut SqlConn::Postgres(tx),
                jiff::Timestamp::now().as_second(),
            )
            .await
        }
        other => Err(StateError::from(MigrationFault::PostgresHookMissing(
            other.to_owned(),
        ))),
    }
}

#[cfg(test)]
fn implemented_postgres_rust_hooks() -> &'static [&'static str] {
    &[
        "restart_active_jobs_drop_active_segments_v28",
        egress_quotas_v53::HOOK_ID,
        script_instances_v55::HOOK_ID,
        unwanted_extensions_v56::HOOK_ID,
        script_concurrency_v58::HOOK_ID,
        proxy_resolver_v64::HOOK_ID,
        nzb_tables_v85::HOOK_ID,
        history_release_name_v87::HOOK_ID,
        history_search_key_v88::HOOK_ID,
        history_retention_v89::HOOK_ID,
        server_limit_v92::HOOK_ID,
        networking_bandwidth_v94::HOOK_ID,
        tracker_hosts_v105::HOOK_ID,
        proxy_dns_v125::HOOK_ID,
        torrent_private_v126::HOOK_ID,
        torrent_metainfo_outputs_v140::HOOK_ID,
        torrent_saved_peers_v156::HOOK_ID,
        job_attributes_v157::HOOK_ID,
        rss_attributes_v158::HOOK_ID,
        history_attributes_v159::HOOK_ID,
        candidate_attributes_v160::HOOK_ID,
        stored_forms_v200::HOOK_ID,
    ]
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: Postgres, no writer gate; the migration run is alone at startup"
)]
async fn restart_active_jobs_drop_active_segments_v28(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<(), StateError> {
    for table in [
        "active_file_progress",
        "active_files",
        "active_file_identities",
        "active_par2",
        "active_par2_files",
        "active_extracted",
        "active_failed_extractions",
        "active_extraction_chunks",
        "active_archive_headers",
        "active_rar_volume_facts",
        "active_detected_archives",
        "active_volume_status",
        "active_rar_verified_suspect",
    ] {
        let sql = format!("DELETE FROM {table}");
        sqlx::query(AssertSqlSafe(sql.as_str()))
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
    }

    sqlx::query(
        "UPDATE active_jobs
         SET download_state = 'queued',
             post_state = 'idle',
             error = NULL,
             queued_repair_at_epoch_ms = NULL,
             queued_extract_at_epoch_ms = NULL,
             paused_resume_status = CASE
                 WHEN status = 'paused' OR run_state = 'paused' THEN 'queued'
                 ELSE NULL
             END,
             paused_resume_download_state = CASE
                 WHEN status = 'paused' OR run_state = 'paused' THEN 'queued'
                 ELSE NULL
             END,
             paused_resume_post_state = CASE
                 WHEN status = 'paused' OR run_state = 'paused' THEN 'idle'
                 ELSE NULL
             END,
             status = CASE
                 WHEN status = 'paused' OR run_state = 'paused' THEN 'paused'
                 ELSE 'queued'
             END,
             run_state = CASE
                 WHEN status = 'paused' OR run_state = 'paused' THEN 'paused'
                 ELSE 'active'
             END",
    )
    .execute(&mut **tx)
    .await
    .map_err(db_err)?;

    sqlx::query("DROP TABLE IF EXISTS active_segments")
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn future_postgres_rust_migrations_require_implemented_hooks() {
        let catalog = crate::schema_migrations::embedded_catalog().unwrap();
        let baseline = catalog
            .latest_baseline_at_or_below_for_engine(catalog.max_version(), EngineScope::Postgres)
            .unwrap();
        let implemented_hooks = implemented_postgres_rust_hooks();
        let mut offenders = Vec::new();

        for migration in catalog
            .migrations
            .iter()
            .filter(|migration| migration.version > baseline.through_version)
        {
            for step in &migration.steps {
                let CompiledMigrationStep::Rust {
                    hook_id, engine, ..
                } = step
                else {
                    continue;
                };
                if engine.applies_to(EngineScope::Postgres)
                    && !implemented_hooks.contains(&hook_id.as_str())
                {
                    offenders.push(format!(
                        "{} uses unimplemented PostgreSQL hook {hook_id}",
                        migration.key
                    ));
                }
            }
        }

        assert!(
            offenders.is_empty(),
            "PostgreSQL-applicable Rust migration hooks need explicit implementations: {}",
            offenders.join(", ")
        );
    }

    // Provisions an isolated schema on the server named by WEAVER_TEST_POSTGRES_URL
    // and returns an admin pool, the schema name, and a pool whose search_path is
    // pinned to that schema. Returns None (test skips) when the env var is unset or
    // empty, mirroring the pattern in persistence/connection/tests.rs.
    async fn create_scoped_pool() -> Option<(PgPool, String, PgPool)> {
        use std::time::{SystemTime, UNIX_EPOCH};

        let Ok(base_url) = std::env::var("WEAVER_TEST_POSTGRES_URL") else {
            eprintln!("skipping postgres migration test; WEAVER_TEST_POSTGRES_URL is not set");
            return None;
        };
        if base_url.trim().is_empty() {
            eprintln!("skipping postgres migration test; WEAVER_TEST_POSTGRES_URL is empty");
            return None;
        }

        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let schema = format!("weaver_mig_test_{}_{}", std::process::id(), suffix);
        let admin_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&base_url)
            .await
            .unwrap();
        crate::persistence::test_postgres::ensure_pg_trgm_in_public(&admin_pool).await;
        sqlx::query(AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin_pool)
            .await
            .unwrap();

        let separator = if base_url.contains('?') { '&' } else { '?' };
        let target_url = format!("{base_url}{separator}options=-csearch_path%3D{schema}");
        let scoped_pool = match sqlx::postgres::PgPoolOptions::new()
            .max_connections(2)
            .connect(&target_url)
            .await
        {
            Ok(pool) => pool,
            Err(error) => {
                drop_schema(&admin_pool, &schema).await;
                panic!("could not connect to the test schema: {error}");
            }
        };

        Some((admin_pool, schema, scoped_pool))
    }

    async fn drop_schema(admin_pool: &PgPool, schema: &str) {
        sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(admin_pool)
            .await
            .unwrap();
        admin_pool.close().await;
    }

    // Runs `body` over a schema of its own and drops the schema after it,
    // whether the body passed or panicked; a panic then goes on. Skips, as
    // `create_scoped_pool` does, when no server is named.
    async fn in_scoped_schema<F, Fut>(body: F)
    where
        F: FnOnce(PgPool) -> Fut,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let Some((admin_pool, schema, pool)) = create_scoped_pool().await else {
            return;
        };
        let ran = tokio::spawn(body(pool.clone())).await;
        pool.close().await;
        // The drop runs on its own task too, so a panic in it cannot hide
        // the body's: the body's panic goes on first.
        let dropped = tokio::spawn(async move { drop_schema(&admin_pool, &schema).await }).await;
        if let Err(error) = ran {
            match error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(error) => panic!("the test body did not finish: {error}"),
            }
        }
        // The body passed: a drop that failed fails the test.
        if let Err(error) = dropped {
            match error.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(error) => panic!("the schema drop did not finish: {error}"),
            }
        }
    }

    // A schema stamped through `version`, upgraded from there to the
    // current one after `seed` writes its rows at that version.
    async fn upgrade_from<F, Fut>(pool: &PgPool, version: i64, seed: F)
    where
        F: FnOnce(PgPool) -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let catalog = crate::schema_migrations::embedded_catalog().unwrap();
        let payload = crate::schema_migrations::embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(pool, &catalog, &payload, Some(version))
            .await
            .unwrap();
        let stamped: i64 =
            sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations WHERE success = TRUE")
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(stamped, version, "the fixture starts at {version}");
        seed(pool.clone()).await;
        run_migrations(pool, MigrationMode::Apply)
            .await
            .expect("the upgrade applies");
        let current: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(pool)
            .await
            .unwrap();
        assert_eq!(current, catalog.max_version());
    }

    // Each index of `table` in the test schema, by name, with its definition.
    async fn indexes_of(pool: &PgPool, table: &str) -> std::collections::BTreeMap<String, String> {
        sqlx::query_as::<_, (String, String)>(
            "SELECT indexname, indexdef FROM pg_indexes
              WHERE schemaname = current_schema() AND tablename = $1",
        )
        .bind(table)
        .fetch_all(pool)
        .await
        .unwrap()
        .into_iter()
        .collect()
    }

    async fn insert_kept_torrent(
        pool: &PgPool,
        job_id: i64,
        files_dir: Option<&str>,
        storage_dir: Option<&str>,
    ) {
        sqlx::query(
            "INSERT INTO torrents
                (job_id, infohash_v1, name, source, added_at_ms, state, files_dir, storage_dir)
             VALUES ($1, $2, $3, 'magnet', $1, 'downloading', $4, $5)",
        )
        .bind(job_id)
        .bind(vec![u8::try_from(job_id).unwrap(); 20])
        .bind(format!("torrent-{job_id}"))
        .bind(files_dir)
        .bind(storage_dir)
        .execute(pool)
        .await
        .unwrap();
    }

    // 0120: a torrent list's page is served in added order, the whole list's
    // and a category's, and the category index it supersedes is gone.
    #[tokio::test]
    async fn postgres_0120_orders_torrents_by_added_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 119, |_| async {}).await;
            let indexes = indexes_of(&pool, "torrents").await;
            assert!(
                indexes["idx_torrents_added"].ends_with("(added_at_ms, job_id)"),
                "{indexes:?}"
            );
            assert!(
                indexes["idx_torrents_category_added"]
                    .ends_with("(category_id, added_at_ms, job_id)"),
                "{indexes:?}"
            );
            assert!(
                !indexes.contains_key("idx_torrents_category"),
                "{indexes:?}"
            );
        })
        .await;
    }

    // 0126: a torrent row keeps its privacy, filled for each torrent kept
    // before it from its metainfo, a page at a time across more than one
    // page; a magnet with none and a metainfo that does not read stay
    // public. Two indexes serve a privacy's list in the order of adding.
    #[tokio::test]
    async fn postgres_0126_fills_each_torrents_privacy_when_configured() {
        use crate::schema_migrations::torrent_private_v126::tiny_metainfo;
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 125, |pool| async move {
                for job_id in 1..=200_i64 {
                    let metainfo = match job_id % 4 {
                        0 => Some(tiny_metainfo(&format!("t{job_id}"), true)),
                        1 => Some(tiny_metainfo(&format!("t{job_id}"), false)),
                        2 => None,
                        _ => Some(b"not bencode".to_vec()),
                    };
                    sqlx::query(
                        "INSERT INTO torrents
                            (job_id, infohash_v1, name, source, added_at_ms, state, metainfo)
                         VALUES ($1, $2, 'privacy', 'magnet', $1, 'queued', $3)",
                    )
                    .bind(job_id)
                    .bind(job_id.to_be_bytes().repeat(3)[..20].to_vec())
                    .bind(metainfo)
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            })
            .await;
            let private: Vec<i64> =
                sqlx::query_scalar("SELECT job_id FROM torrents WHERE private ORDER BY job_id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                private,
                (1..=200)
                    .filter(|job_id| job_id % 4 == 0)
                    .collect::<Vec<_>>()
            );
            let indexes = indexes_of(&pool, "torrents").await;
            assert!(
                indexes["idx_torrents_private_added"]
                    .ends_with("(private, added_at_ms, job_id, category_id)"),
                "{indexes:?}"
            );
            assert!(
                indexes["idx_torrents_category_private_added"]
                    .ends_with("(category_id, private, added_at_ms, job_id)"),
                "{indexes:?}"
            );
        })
        .await;
    }

    // 0200: a key's scope and the setup mark take the form Weaver writes, a
    // value already in it is kept, and a key stored without a scope is a
    // control key.
    #[tokio::test]
    async fn postgres_0200_stores_one_form_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 199, |pool| async move {
                sqlx::raw_sql(
                    "INSERT INTO api_keys (id, name, key_hash, scope, created_at) VALUES
                        (1, 'old', '\\x01', 'integration', 1),
                        (2, 'read', '\\x02', 'read', 1);
                     INSERT INTO settings (key, value)
                        VALUES ('auth.setup_completed_v1', 'configured'),
                               ('mcp_enabled', ' False'), ('access_mode', 'no_login ')
                        ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                )
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            sqlx::query(
                "INSERT INTO api_keys (id, name, key_hash, created_at) VALUES (3, 'none', $1, 1)",
            )
            .bind(vec![3_u8])
            .execute(&pool)
            .await
            .unwrap();
            let scopes: Vec<String> = sqlx::query_scalar("SELECT scope FROM api_keys ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();
            assert_eq!(scopes, ["control", "read", "control"]);
            let mark: String = sqlx::query_scalar(
                "SELECT value FROM settings WHERE key = 'auth.setup_completed_v1'",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(mark.parse::<i64>().unwrap() > 0);
            let forms: Vec<String> = sqlx::query_scalar(
                "SELECT value FROM settings WHERE key IN ('access_mode', 'mcp_enabled') ORDER BY key",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(forms, ["no_login", "false"]);
        })
        .await;
    }

    // 0201: a source that is a path on the server leaves.
    #[tokio::test]
    async fn postgres_0201_drops_a_server_path_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::i2p_source_kinds_v201::{a_path, a_path_is_gone};

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 200, |pool| async move {
                sqlx::raw_sql(sqlx::AssertSqlSafe(a_path()))
                    .execute(&pool)
                    .await
                    .unwrap();
            })
            .await;
            a_path_is_gone(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0201: an uploaded file keeps its source and its bytes.
    #[tokio::test]
    async fn postgres_0201_keeps_an_upload_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::i2p_source_kinds_v201::{an_upload, an_upload_is_kept};

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 200, |pool| async move {
                sqlx::raw_sql(sqlx::AssertSqlSafe(an_upload("'\\x010203'::bytea")))
                    .execute(&pool)
                    .await
                    .unwrap();
            })
            .await;
            an_upload_is_kept(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0203: a list accepted before is the operator's own, and the release
    // it was fetched as leaves the settings.
    #[tokio::test]
    async fn postgres_0203_keeps_an_accepted_list_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::i2p_starter_list_v203::{
            an_accepted_list, it_is_the_own_list,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 202, |pool| async move {
                sqlx::raw_sql(sqlx::AssertSqlSafe(an_accepted_list(
                    "decode(repeat('01', 512), 'hex')",
                )))
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            it_is_the_own_list(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0204: a router already enabled is not asked to confirm, and System is a
    // DNS profile the router may have.
    #[tokio::test]
    async fn postgres_0204_counts_an_enabled_router_as_confirmed_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::i2p_first_enable_v204::{an_i2p_proxy, confirmed};

        for (mode, enabled, expected) in [("BuiltIn", true, true), ("BuiltIn", false, false)] {
            in_scoped_schema(|pool| async move {
                upgrade_from(&pool, 203, |pool| async move {
                    sqlx::raw_sql(sqlx::AssertSqlSafe(an_i2p_proxy(mode, enabled)))
                        .execute(&pool)
                        .await
                        .unwrap();
                })
                .await;
                let system = sqlx::query_scalar::<_, String>(
                    "SELECT pg_get_constraintdef(oid) FROM pg_constraint
                      WHERE conrelid = 'i2p_router_settings'::regclass
                        AND conname = 'i2p_router_settings_dns_profile_id_check'",
                )
                .fetch_one(&pool)
                .await
                .unwrap();
                assert!(system.contains(">= 0"), "{system}");
                assert_eq!(
                    confirmed(&StoreDatastore::Postgres { pool }).await,
                    expected
                );
            })
            .await;
        }
    }

    // 0205: what a release check found moves to a row of its own.
    #[tokio::test]
    async fn postgres_0205_moves_a_release_check_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::i2p_first_enable_v204::{
            A_RELEASE_CHECK, the_check_has_its_row,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 204, |pool| async move {
                sqlx::raw_sql(A_RELEASE_CHECK).execute(&pool).await.unwrap();
            })
            .await;
            the_check_has_its_row(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0206: a link holds its secret, and leaves with its owner.
    #[tokio::test]
    async fn postgres_0206_links_hold_their_secret_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::secret_links_v206::{
            OWNERS, links_hold_their_secret_and_leave_with_their_owner,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 205, |pool| async move {
                sqlx::raw_sql(OWNERS).execute(&pool).await.unwrap();
            })
            .await;
            links_hold_their_secret_and_leave_with_their_owner(&StoreDatastore::Postgres { pool })
                .await;
        })
        .await;
    }

    // 0207: a feed that had failed keeps its text.
    #[tokio::test]
    async fn postgres_0207_a_failed_feed_keeps_its_text_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::rss_feed_faults_v207::{
            A_FAILED_FEED, the_feed_keeps_its_text,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 206, |pool| async move {
                sqlx::raw_sql(A_FAILED_FEED).execute(&pool).await.unwrap();
            })
            .await;
            the_feed_keeps_its_text(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0208: browsing I2P sites starts off, and is held from there.
    #[tokio::test]
    async fn postgres_0208_browsing_starts_off_and_is_held_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::i2p_browsing_v208::browsing_starts_off_and_is_held;

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 207, |_| async {}).await;
            browsing_starts_off_and_is_held(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0209: I2P sites marked as favourites come first, and are bounded.
    #[tokio::test]
    async fn postgres_0209_favorites_come_first_and_are_bounded_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::i2p_site_favorites_v209::{
            favorites_are_bounded, favorites_come_first_and_outlast_the_book,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 208, |_| async {}).await;
            favorites_come_first_and_outlast_the_book(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 208, |_| async {}).await;
            favorites_are_bounded(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0211: what was chosen for each I2P site's scripts is held, those off
    // before it with it, and the oldest goes first.
    #[tokio::test]
    async fn postgres_0211_holds_what_was_chosen_for_a_sites_scripts_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::i2p_site_scripts_v211::{
            OFF_BEFORE, scripts_are_as_last_chosen, scripts_off_before_stay_off,
            the_site_set_longest_ago_goes_first,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 210, |pool| async move {
                sqlx::query(OFF_BEFORE).execute(&pool).await.unwrap();
            })
            .await;
            scripts_off_before_stay_off(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 210, |_| async {}).await;
            scripts_are_as_last_chosen(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 210, |_| async {}).await;
            the_site_set_longest_ago_goes_first(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0215: a proxy a key was registered for before it keeps its row, with
    // the DNS servers that key came with not known.
    #[tokio::test]
    async fn postgres_0215_a_proxy_registered_before_it_keeps_its_row_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::registered_dns_servers_v215::{
            PROXY, a_proxy_before_it_has_none_known,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 214, |pool| async move {
                sqlx::raw_sql(PROXY).execute(&pool).await.unwrap();
            })
            .await;
            a_proxy_before_it_has_none_known(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0214: a failed poll stored without its cause takes the code of one not
    // known.
    #[tokio::test]
    async fn postgres_0214_a_failure_without_a_cause_takes_one_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::rss_feed_fault_backfill_v214::{
            FEEDS, only_a_failure_without_a_cause_takes_one,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 213, |pool| async move {
                sqlx::raw_sql(FEEDS).execute(&pool).await.unwrap();
            })
            .await;
            only_a_failure_without_a_cause_takes_one(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0216: the script runs of rules that have not begun are held once each, and
    // go with their rule.
    #[tokio::test]
    async fn postgres_0216_holds_the_script_runs_of_rules_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::rule_script_runs_v216::{
            RULES, runs_are_held_once_and_go_with_their_rule,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 215, |pool| async move {
                sqlx::raw_sql(RULES).execute(&pool).await.unwrap();
            })
            .await;
            runs_are_held_once_and_go_with_their_rule(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0218: a torrent's row and a history row take where their folder leads, and
    // those from before have none.
    #[tokio::test]
    async fn postgres_0218_records_where_a_torrents_folder_leads_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::torrent_resolved_folder_v218::{
            earlier_rows_have_no_folder_recorded, rows,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 217, |pool| async move {
                let rows = rows("'\\x0707070707070707070707070707070707070707'::bytea");
                sqlx::raw_sql(sqlx::AssertSqlSafe(rows))
                    .execute(&pool)
                    .await
                    .unwrap();
            })
            .await;
            earlier_rows_have_no_folder_recorded(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0212: the icon of a site shown is held as last saved, and the oldest goes
    // first.
    #[tokio::test]
    async fn postgres_0212_holds_the_icons_of_sites_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::i2p_site_icons_v212::{
            an_own_site_takes_its_icon_with_it, icons_are_as_last_saved,
            the_icon_saved_longest_ago_goes_first,
        };

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 211, |_| async {}).await;
            icons_are_as_last_saved(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 211, |_| async {}).await;
            the_icon_saved_longest_ago_goes_first(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 211, |_| async {}).await;
            an_own_site_takes_its_icon_with_it(&StoreDatastore::Postgres { pool }).await;
        })
        .await;
    }

    // 0213: a failed upgrade run stored without its cause takes the one its
    // text says.
    #[tokio::test]
    async fn postgres_0213_a_failed_upgrade_takes_its_cause_when_configured() {
        use crate::persistence::sql_runtime::StoreDatastore;
        use crate::schema_migrations::upgrade_run_failure_v213::{
            RUNS, held, the_run_has_the_cause,
        };

        for (status, error, cause) in RUNS {
            in_scoped_schema(|pool| async move {
                upgrade_from(&pool, 212, |pool| async move {
                    sqlx::raw_sql(AssertSqlSafe(held(status, error)))
                        .execute(&pool)
                        .await
                        .unwrap();
                })
                .await;
                the_run_has_the_cause(&StoreDatastore::Postgres { pool }, cause).await;
            })
            .await;
        }
    }

    // 0200: a tracker rule's client is one a torrent may go as.
    #[tokio::test]
    async fn postgres_0200_rewrites_a_rules_client_when_configured() {
        use crate::schema_migrations::stored_forms_v200::tests::{PRESENT_CLIENTS, RULE_CLIENTS};

        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 199, |pool| async move {
                sqlx::raw_sql(RULE_CLIENTS).execute(&pool).await.unwrap();
            })
            .await;
            let clients: Vec<Option<String>> =
                sqlx::query_scalar("SELECT client FROM tracker_rules ORDER BY id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            let clients: Vec<_> = clients.iter().map(Option::as_deref).collect();
            assert_eq!(clients, PRESENT_CLIENTS);
        })
        .await;
    }

    // 0200: each failed job is given the code of its cause.
    #[tokio::test]
    async fn postgres_0200_codes_each_failure_when_configured() {
        use crate::schema_migrations::stored_forms_v200::tests::{
            HISTORY_CAUSES, OLDER_FAILURES, QUEUE_CAUSES, assert_coded_facts,
        };
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 199, |pool| async move {
                sqlx::raw_sql(sqlx::AssertSqlSafe(
                    OLDER_FAILURES.replace("X'00'", "'\\x00'::bytea"),
                ))
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            for (table, expected) in [
                ("job_history", HISTORY_CAUSES.as_slice()),
                ("active_jobs", QUEUE_CAUSES.as_slice()),
            ] {
                let stored: Vec<(i64, Option<String>)> = sqlx::query_as(sqlx::AssertSqlSafe(
                    format!("SELECT job_id, failure_cause FROM {table} ORDER BY job_id"),
                ))
                .fetch_all(&pool)
                .await
                .unwrap();
                assert_eq!(
                    stored
                        .iter()
                        .map(|(id, code)| (*id, code.as_deref()))
                        .collect::<Vec<_>>(),
                    expected,
                    "{table}"
                );
            }
            let facts: String = sqlx::query_scalar(
                "SELECT post_processing_outcome FROM active_jobs WHERE job_id = 104",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_coded_facts(&facts);
        })
        .await;
    }

    // 0200: why the feed gave a post up is kept as its kind and figures.
    #[tokio::test]
    async fn postgres_0200_rewrites_each_feed_verdict_when_configured() {
        use crate::schema_migrations::stored_forms_v200::tests::{
            OLDER_VERDICTS, assert_present_verdicts,
        };
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 199, |pool| async move {
                sqlx::raw_sql(sqlx::AssertSqlSafe(
                    OLDER_VERDICTS.replace("X'00'", "'\\x00'::bytea"),
                ))
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            let stored: Vec<(i64, Option<String>)> =
                sqlx::query_as("SELECT job_id, feed_verdict FROM active_jobs ORDER BY job_id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_present_verdicts(&stored);
        })
        .await;
    }

    // 0121: a torrent row carries its removal, NULL unless one is under
    // way, and the torrents being removed are found by a partial index.
    #[tokio::test]
    async fn postgres_0121_adds_torrent_retiring_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 120, |pool| async move {
                insert_kept_torrent(&pool, 1, None, Some("/save/a")).await;
            })
            .await;
            let (kind, nullable): (String, String) = sqlx::query_as(
                "SELECT data_type, is_nullable FROM information_schema.columns
                  WHERE table_schema = current_schema()
                    AND table_name = 'torrents' AND column_name = 'retiring'",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!((kind.as_str(), nullable.as_str()), ("text", "YES"));
            let retiring: Option<String> =
                sqlx::query_scalar("SELECT retiring FROM torrents WHERE job_id = 1")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                retiring, None,
                "a torrent kept before it is not being removed"
            );
            let indexes = indexes_of(&pool, "torrents").await;
            let partial = &indexes["idx_torrents_retiring"];
            assert!(partial.contains("(job_id)"), "{partial}");
            assert!(
                partial.contains("WHERE (retiring IS NOT NULL)"),
                "{partial}"
            );
        })
        .await;
    }

    // 0122: a history row's files have a table of their own, and each
    // torrent kept before it holds its whole folder, as spelled, its files'
    // folder before its storage folder, until its next start writes its own.
    #[tokio::test]
    async fn postgres_0122_holds_each_kept_torrents_folder_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 121, |pool| async move {
                insert_kept_torrent(&pool, 1, Some("/files/a"), Some("/save/a")).await;
                insert_kept_torrent(&pool, 2, None, Some("/save/b")).await;
                insert_kept_torrent(&pool, 3, None, None).await;
            })
            .await;
            let held: Vec<(i64, String)> =
                sqlx::query_as("SELECT job_id, path FROM torrent_held_paths ORDER BY job_id, path")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                held,
                vec![(1, "/files/a".to_string()), (2, "/save/b".to_string())]
            );
            let set: Vec<bool> =
                sqlx::query_scalar("SELECT held_set FROM torrents ORDER BY job_id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                set,
                vec![false, false, false],
                "no torrent's rows are its own yet"
            );
            let by_path =
                &indexes_of(&pool, "torrent_held_paths").await["idx_torrent_held_paths_path"];
            assert!(by_path.contains(r#"(path COLLATE "C")"#), "{by_path}");

            let files: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_history_files")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(files, 0, "no history row lists files before it");
            sqlx::query("INSERT INTO job_history_files (job_id, path) VALUES (1, '/files/a/x')")
                .execute(&pool)
                .await
                .unwrap();
            let whole: bool =
                sqlx::query_scalar("SELECT whole FROM job_history_files WHERE job_id = 1")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert!(!whole, "a listed file is a file unless it is said whole");
        })
        .await;
    }

    // 0123: the RSS items held while torrents are off are found by a
    // partial index of their own.
    #[tokio::test]
    async fn postgres_0123_indexes_rss_items_held_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 122, |_| async move {}).await;
            let indexes = indexes_of(&pool, "rss_seen_items").await;
            let partial = &indexes["idx_rss_seen_waiting"];
            assert!(partial.contains("(feed_id)"), "{partial}");
            assert!(
                partial.contains("WHERE (decision = 'waiting'::text)"),
                "{partial}"
            );
        })
        .await;
    }

    // 0185: history's files are no longer looked up by path; what each entry
    // lists stays.
    #[tokio::test]
    async fn postgres_0185_drops_the_lookup_of_history_files_by_path_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 184, |pool| async move {
                let indexes = indexes_of(&pool, "job_history_files").await;
                assert!(indexes.contains_key("idx_job_history_files_path"));
                sqlx::query("INSERT INTO job_history_files (job_id, path) VALUES (1, '/files/a')")
                    .execute(&pool)
                    .await
                    .unwrap();
            })
            .await;
            let indexes = indexes_of(&pool, "job_history_files").await;
            assert!(!indexes.contains_key("idx_job_history_files_path"));
            let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_history_files")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(kept, 1);
        })
        .await;
    }

    // 0186: sessions kept before the sign-in provider were signed in with the
    // password, and there is at most one provider.
    #[tokio::test]
    async fn postgres_0186_keeps_password_sessions_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 185, |pool| async move {
                sqlx::query(
                    "INSERT INTO browser_sessions
                        (token_hash, csrf_verifier, origin, remembered, created_at, expires_at)
                     VALUES ('session', 'verifier', 'http://localhost', TRUE, 1, 4102444800)",
                )
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            let kept: (String, Option<String>) =
                sqlx::query_as("SELECT sign_in, sign_in_subject FROM browser_sessions")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(kept, ("password".to_owned(), None));
            for (id, kept) in [(1_i64, true), (1, false), (2, false)] {
                let saved = sqlx::query(
                    "INSERT INTO oidc_provider
                        (id, display_name, issuer, client_id, client_secret, extra_scopes,
                         groups_claim, enabled, password_login_disabled)
                     VALUES ($1, 'n', 'i', 'c', 's', '', 'groups', FALSE, FALSE)",
                )
                .bind(id)
                .execute(&pool)
                .await;
                assert_eq!(saved.is_ok(), kept, "id {id}");
            }
        })
        .await;
    }

    // 0135: signing keys are derived from the master key, so the stored
    // signing secret goes, whether it was written plain or sealed.
    #[tokio::test]
    async fn postgres_0135_deletes_the_stored_signing_secret_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 134, |pool| async move {
                for (key, value) in [
                    ("auth.jwt_signing_secret", "enc:v1:sealed-secret"),
                    ("auth.username", "admin"),
                ] {
                    sqlx::query("INSERT INTO settings (key, value) VALUES ($1, $2)")
                        .bind(key)
                        .bind(value)
                        .execute(&pool)
                        .await
                        .unwrap();
                }
                sqlx::query(
                    "INSERT INTO browser_sessions
                        (token_hash, csrf_verifier, origin, remembered, created_at, expires_at)
                     VALUES ('session', 'verifier', 'http://localhost', TRUE, 1, 4102444800)",
                )
                .execute(&pool)
                .await
                .unwrap();
                sqlx::query(
                    "INSERT INTO browser_session_verifications (token_hash, verified_at)
                     VALUES ('session', 2)",
                )
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            let keys: Vec<String> =
                sqlx::query_scalar("SELECT key FROM settings WHERE key LIKE 'auth.%' ORDER BY key")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(keys, vec!["auth.username".to_string()]);
            // Every browser session ends, with its verification.
            for query in [
                "SELECT COUNT(*) FROM browser_sessions",
                "SELECT COUNT(*) FROM browser_session_verifications",
            ] {
                let rows: i64 = sqlx::query_scalar(query).fetch_one(&pool).await.unwrap();
                assert_eq!(rows, 0, "{query}");
            }
        })
        .await;
    }

    // 0137: each rule's pattern becomes its one host and its name, the
    // pattern without `*.` unless a rule holds that bare host; deleting a
    // rule deletes its hosts, and names collide whatever their case.
    #[tokio::test]
    async fn postgres_0137_names_tracker_rules_and_moves_their_hosts_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 136, |pool| async move {
                for (id, pattern) in [
                    (1, "*.iptorrents.com"),
                    (2, "*.example.org"),
                    (3, "example.org"),
                ] {
                    sqlx::query(
                        "INSERT INTO tracker_rules (id, host_pattern, created_at_ms, updated_at_ms)
                         VALUES ($1, $2, 1, 1)",
                    )
                    .bind(id)
                    .bind(pattern)
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            })
            .await;
            let rows: Vec<(i64, String, String, i32)> = sqlx::query_as(
                "SELECT r.id, r.name, h.pattern, h.position
                   FROM tracker_rules r JOIN tracker_rule_hosts h ON h.rule_id = r.id
                  ORDER BY r.id",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(
                rows,
                vec![
                    (
                        1,
                        "iptorrents.com".to_owned(),
                        "*.iptorrents.com".to_owned(),
                        0
                    ),
                    (2, "*.example.org".to_owned(), "*.example.org".to_owned(), 0),
                    (3, "example.org".to_owned(), "example.org".to_owned(), 0),
                ]
            );
            sqlx::query("DELETE FROM tracker_rules WHERE id = 1")
                .execute(&pool)
                .await
                .unwrap();
            let hosts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tracker_rule_hosts")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(hosts, 2);
            let clash = sqlx::query(
                "INSERT INTO tracker_rules (id, name, created_at_ms, updated_at_ms)
                 VALUES (9, 'EXAMPLE.ORG', 1, 1)",
            )
            .execute(&pool)
            .await;
            assert!(clash.is_err());
        })
        .await;
    }

    // 0140: each torrent's metainfo and placed files leave its row for
    // tables of their own, across more than one page: a metainfo is copied
    // byte for byte and a torrent with none takes no row, each placed file
    // keeps its index as its place, a name listed twice keeps its first, a
    // list that does not read leaves none, and both columns are gone.
    #[tokio::test]
    async fn postgres_0140_moves_metainfo_and_placed_files_when_configured() {
        let kind = |job_id: i64| job_id % 4;
        let metainfo =
            move |job_id: i64| (kind(job_id) != 1).then(|| vec![job_id as u8; 3 + job_id as usize]);
        let outputs = move |job_id: i64| match kind(job_id) {
            0 => Some(format!(r#"["{job_id}.mkv","subs/{job_id}.srt"]"#)),
            1 => None,
            2 => Some(r#"["a.mkv","b.srt","a.mkv","c.nfo"]"#.to_owned()),
            _ => Some("not a list".to_owned()),
        };
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 139, |pool| async move {
                for job_id in 1..=150_i64 {
                    sqlx::query(
                        "INSERT INTO torrents
                            (job_id, infohash_v1, name, source, added_at_ms, state,
                             metainfo, outputs)
                         VALUES ($1, $2, 'moved', 'metainfo', $1, 'queued', $3, $4)",
                    )
                    .bind(job_id)
                    .bind(job_id.to_be_bytes().repeat(3)[..20].to_vec())
                    .bind(metainfo(job_id))
                    .bind(outputs(job_id))
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            })
            .await;
            let moved: Vec<(i64, Vec<u8>)> =
                sqlx::query_as("SELECT job_id, metainfo FROM torrent_metainfo ORDER BY job_id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(
                moved,
                (1..=150_i64)
                    .filter_map(|job_id| metainfo(job_id).map(|bytes| (job_id, bytes)))
                    .collect::<Vec<_>>()
            );
            let placed: Vec<(i64, i64, String)> = sqlx::query_as(
                "SELECT job_id, place, name FROM torrent_outputs ORDER BY job_id, place",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            let expected: Vec<(i64, i64, String)> = (1..=150_i64)
                .flat_map(|job_id| match kind(job_id) {
                    0 => vec![
                        (job_id, 0, format!("{job_id}.mkv")),
                        (job_id, 1, format!("subs/{job_id}.srt")),
                    ],
                    2 => vec![
                        (job_id, 0, "a.mkv".to_owned()),
                        (job_id, 1, "b.srt".to_owned()),
                        (job_id, 3, "c.nfo".to_owned()),
                    ],
                    _ => Vec::new(),
                })
                .collect();
            assert_eq!(placed, expected);
            let left: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.columns
                  WHERE table_schema = current_schema() AND table_name = 'torrents'
                    AND column_name IN ('metainfo', 'outputs')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(left, 0);
        })
        .await;
    }

    // 0145: a server kept before it may not be posted to, and neither may
    // one added after it that does not say.
    #[tokio::test]
    async fn postgres_0145_leaves_every_server_not_allowed_posting_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 144, |pool| async move {
                sqlx::query(
                    "INSERT INTO servers (id, host, port, tls, connections, active, priority, backfill)
                     VALUES (1, 'news.example.test', 563, TRUE, 8, TRUE, 0, FALSE)",
                )
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            sqlx::query(
                "INSERT INTO servers (id, host, port, tls, connections, active, priority, backfill)
                 VALUES (2, 'news2.example.test', 563, TRUE, 8, TRUE, 0, FALSE)",
            )
            .execute(&pool)
            .await
            .unwrap();
            let allowed: Vec<(i64, bool)> =
                sqlx::query_as("SELECT id::BIGINT, posting_allowed FROM servers ORDER BY id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(allowed, vec![(1, false), (2, false)]);
        })
        .await;
    }

    // 0146: the upload and posting tables come in empty over a database at
    // 145 and take a job (a usenet post unless told otherwise), its state and
    // a profile.
    #[tokio::test]
    async fn postgres_0146_adds_the_upload_and_posting_tables_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 145, |_pool| async move {}).await;
            let jobs: i64 = sqlx::query_scalar("SELECT COUNT(*)::BIGINT FROM upload_jobs")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(jobs, 0);
            sqlx::query(
                "INSERT INTO upload_jobs (id, name, status, created_at, base_dir)
                 VALUES (10000, 'job', 0, 1, '/base')",
            )
            .execute(&pool)
            .await
            .unwrap();
            let kind: i64 = sqlx::query_scalar("SELECT kind FROM upload_jobs WHERE id = 10000")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(kind, 0, "a job is a usenet post unless told otherwise");
            sqlx::query(
                "INSERT INTO upload_job_state (job_id, plan_format, plan)
                 VALUES (10000, 1, '\\x00'::bytea)",
            )
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query("INSERT INTO posting_profiles (name, settings) VALUES ('p', '{}')")
                .execute(&pool)
                .await
                .unwrap();
            let duplicate =
                sqlx::query("INSERT INTO posting_profiles (name, settings) VALUES ('p', '{}')")
                    .execute(&pool)
                    .await;
            assert!(duplicate.is_err(), "a profile name is unique");
        })
        .await;
    }

    // 0147: graph_recovery, there from 0067 to 146, is gone, and the graph
    // tables beside it stay.
    #[tokio::test]
    async fn postgres_0147_drops_graph_recovery_when_configured() {
        in_scoped_schema(|pool| async move {
            let tables = |pool: PgPool| async move {
                sqlx::query_scalar::<_, String>(
                    "SELECT table_name::TEXT FROM information_schema.tables
                      WHERE table_schema = current_schema()
                        AND table_name IN ('graph_recovery', 'graph_nodes', 'graph_holds')
                      ORDER BY table_name",
                )
                .fetch_all(&pool)
                .await
                .unwrap()
            };
            upgrade_from(&pool, 146, |pool| async move {
                assert_eq!(
                    tables(pool).await,
                    vec!["graph_holds", "graph_nodes", "graph_recovery"]
                );
            })
            .await;
            assert_eq!(tables(pool).await, vec!["graph_holds", "graph_nodes"]);
        })
        .await;
    }

    // 0149: torrent upload jobs keep their options in `upload_torrents`, one
    // row per job; a job written before keeps its kind.
    #[tokio::test]
    async fn postgres_0149_adds_the_torrent_upload_table_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 148, |pool| async move {
                sqlx::query(
                    "INSERT INTO upload_jobs (id, name, status, created_at, base_dir)
                     VALUES (10000, 'job', 0, 1, '/base')",
                )
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            let kind: i64 = sqlx::query_scalar("SELECT kind FROM upload_jobs WHERE id = 10000")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(kind, 0);
            let insert = "INSERT INTO upload_torrents (job_id, source_path, format, piece_length,
                 requested_piece_length, total_pieces, private, ignore_dotfiles, start_seeding)
                 VALUES (10000, '/base/a', 3, 16384, 0, 1, 0, 1, 1)";
            sqlx::query(insert).execute(&pool).await.unwrap();
            assert!(
                sqlx::query(insert).execute(&pool).await.is_err(),
                "one torrent row per job"
            );
            let texts = "INSERT INTO upload_torrent_texts (job_id, trackers, web_seeds)
                 VALUES (10000, '[]', '[]')";
            sqlx::query(texts).execute(&pool).await.unwrap();
            assert!(
                sqlx::query(texts).execute(&pool).await.is_err(),
                "one text row per job"
            );
        })
        .await;
    }

    // 0150: an upload job kept before it reads no accepted articles, and the
    // count is stored once a run ends.
    #[tokio::test]
    async fn postgres_0150_gives_upload_jobs_an_accepted_article_count_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 149, |pool| async move {
                sqlx::query(
                    "INSERT INTO upload_jobs (id, name, status, created_at, base_dir)
                     VALUES (10000, 'job', 0, 1, '/base')",
                )
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            let kept: i64 =
                sqlx::query_scalar("SELECT accepted_articles FROM upload_jobs WHERE id = 10000")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(kept, 0);
            sqlx::query("UPDATE upload_jobs SET accepted_articles = 7 WHERE id = 10000")
                .execute(&pool)
                .await
                .unwrap();
            let stored: i64 =
                sqlx::query_scalar("SELECT accepted_articles FROM upload_jobs WHERE id = 10000")
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(stored, 7);
        })
        .await;
    }

    // 0151: an upload job kept before chose no servers, and a job's choice
    // is stored as given.
    #[tokio::test]
    async fn postgres_0151_gives_upload_jobs_their_chosen_servers_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 150, |pool| async move {
                sqlx::query(
                    "INSERT INTO upload_jobs (id, name, status, created_at, base_dir)
                     VALUES (10000, 'job', 0, 1, '/base')",
                )
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            let servers = |pool: PgPool| async move {
                sqlx::query_scalar::<_, Option<String>>(
                    "SELECT servers FROM upload_jobs WHERE id = 10000",
                )
                .fetch_one(&pool)
                .await
                .unwrap()
            };
            assert_eq!(servers(pool.clone()).await, None);
            sqlx::query("UPDATE upload_jobs SET servers = '[3,1]' WHERE id = 10000")
                .execute(&pool)
                .await
                .unwrap();
            assert_eq!(servers(pool).await.as_deref(), Some("[3,1]"));
        })
        .await;
    }

    // 0152: an upload job kept before has no failure reason or last try, and
    // a failed job's are stored as given.
    #[tokio::test]
    async fn postgres_0152_gives_upload_jobs_a_failure_reason_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 151, |pool| async move {
                sqlx::query(
                    "INSERT INTO upload_jobs (id, name, status, created_at, base_dir)
                     VALUES (10000, 'job', 0, 1, '/base')",
                )
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            let failure = |pool: PgPool| async move {
                sqlx::query_as::<_, (Option<String>, Option<i64>, Option<i64>)>(
                    "SELECT error_reason, failed_reply_code, failed_message_ids \
                     FROM upload_jobs WHERE id = 10000",
                )
                .fetch_one(&pool)
                .await
                .unwrap()
            };
            assert_eq!(failure(pool.clone()).await, (None, None, None));
            sqlx::query(
                "UPDATE upload_jobs SET error_reason = 'REJECTED', failed_reply_code = 441, \
                 failed_message_ids = 2 WHERE id = 10000",
            )
            .execute(&pool)
            .await
            .unwrap();
            assert_eq!(
                failure(pool).await,
                (Some("REJECTED".to_owned()), Some(441), Some(2))
            );
        })
        .await;
    }

    // 0153: a magnet's web seeds before its metainfo, one row a place and
    // a URL, gone with their torrent.
    #[tokio::test]
    async fn postgres_0153_adds_the_pending_web_seeds_table_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 152, |pool| async move {
                sqlx::query(
                    "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
                     VALUES (7, $1, 'saved', 'magnet', 1, 'queued')",
                )
                .bind(vec![7_u8; 20])
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            let insert = "INSERT INTO torrent_pending_web_seeds (job_id, position, url, named_by)
                          VALUES (7, $1, $2, $3)";
            for (position, url, named_by) in [(0_i64, "a", "torrent"), (1, "b", "operator")] {
                sqlx::query(insert)
                    .bind(position)
                    .bind(url)
                    .bind(named_by)
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            for (position, url, named_by, why) in [
                (1_i64, "c", "operator", "one seed a place"),
                (2, "c", "tracker", "named by the link or the operator"),
            ] {
                assert!(
                    sqlx::query(insert)
                        .bind(position)
                        .bind(url)
                        .bind(named_by)
                        .execute(&pool)
                        .await
                        .is_err(),
                    "{why}"
                );
            }
            let rows: Vec<(i64, String, String)> = sqlx::query_as(
                "SELECT position, url, named_by FROM torrent_pending_web_seeds
                  WHERE job_id = 7 ORDER BY position",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(
                rows,
                vec![
                    (0, "a".to_owned(), "torrent".to_owned()),
                    (1, "b".to_owned(), "operator".to_owned()),
                ]
            );
            sqlx::query("DELETE FROM torrents WHERE job_id = 7")
                .execute(&pool)
                .await
                .unwrap();
            let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrent_pending_web_seeds")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(left, 0, "the rows go with their torrent");
        })
        .await;
    }

    // 0155: the web seeds the operator named, one row a torrent and a URL's
    // keyed digest, gone with their torrent.
    #[tokio::test]
    async fn postgres_0155_adds_the_operator_web_seeds_table_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 154, |pool| async move {
                sqlx::query(
                    "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
                     VALUES (7, $1, 'saved', 'file', 1, 'queued')",
                )
                .bind(vec![7_u8; 20])
                .execute(&pool)
                .await
                .unwrap();
            })
            .await;
            let insert = "INSERT INTO torrent_operator_web_seeds (job_id, url_key) VALUES ($1, $2)";
            for key in [vec![1_u8; 32], vec![2_u8; 32]] {
                sqlx::query(insert)
                    .bind(7_i64)
                    .bind(key)
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            for (job_id, why) in [(7_i64, "one row a seed"), (8, "only a torrent's seeds")] {
                assert!(
                    sqlx::query(insert)
                        .bind(job_id)
                        .bind(vec![1_u8; 32])
                        .execute(&pool)
                        .await
                        .is_err(),
                    "{why}"
                );
            }
            let rows: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM torrent_operator_web_seeds WHERE job_id = 7",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(rows, 2);
            sqlx::query("DELETE FROM torrents WHERE job_id = 7")
                .execute(&pool)
                .await
                .unwrap();
            let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrent_operator_web_seeds")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(left, 0, "the rows go with their torrent");
        })
        .await;
    }

    // 0156: each torrent's saved lists move from its ledger row to the two
    // tables; a list that does not read is skipped alone; the bans become
    // the operator's, made in the order listed; the columns go, and the
    // rows go with their torrent.
    #[tokio::test]
    async fn postgres_0156_moves_the_saved_peers_and_bans_when_configured() {
        in_scoped_schema(|pool| async move {
            upgrade_from(&pool, 155, |pool| async move {
                for (job_id, peers, banned) in [
                    (7_i64, r#"["10.0.0.1:6881"]"#, r#"["10.0.0.9","10.0.0.3:6881"]"#),
                    (8, "not a list", r#"["10.0.0.8"]"#),
                ] {
                    sqlx::query(
                        "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
                         VALUES ($1, $2, 'saved', 'file', 1, 'queued')",
                    )
                    .bind(job_id)
                    .bind(vec![job_id as u8; 20])
                    .execute(&pool)
                    .await
                    .unwrap();
                    sqlx::query(
                        "INSERT INTO torrent_counters (job_id, peers, banned_peers)
                         VALUES ($1, $2, $3)",
                    )
                    .bind(job_id)
                    .bind(peers)
                    .bind(banned)
                    .execute(&pool)
                    .await
                    .unwrap();
                }
            })
            .await;
            let columns: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.columns
                  WHERE table_schema = current_schema() AND table_name = 'torrent_counters'
                    AND column_name IN ('peers', 'banned_peers', 'found_peers')",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(columns, 0);
            let bans: Vec<(i64, Vec<u8>, i32, i16, i64)> = sqlx::query_as(
                "SELECT job_id, addr, port, operator, made FROM torrent_bans ORDER BY job_id, made",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert_eq!(
                bans,
                vec![
                    (7, vec![10, 0, 0, 9], 0, 1, 0),
                    (7, vec![10, 0, 0, 3], 0, 1, 1),
                    (8, vec![10, 0, 0, 8], 0, 1, 0),
                ]
            );
            let peers: Vec<i64> =
                sqlx::query_scalar("SELECT job_id FROM torrent_saved_peers ORDER BY job_id")
                    .fetch_all(&pool)
                    .await
                    .unwrap();
            assert_eq!(peers, vec![7], "a list that does not read is skipped alone");
            sqlx::query("DELETE FROM torrents WHERE job_id = 7")
                .execute(&pool)
                .await
                .unwrap();
            for count in [
                "SELECT COUNT(*) FROM torrent_bans WHERE job_id = 7",
                "SELECT COUNT(*) FROM torrent_saved_peers WHERE job_id = 7",
            ] {
                let left: i64 = sqlx::query_scalar(count)
                    .fetch_one(&pool)
                .await
                .unwrap();
                assert_eq!(left, 0, "the rows go with their torrent");
            }
        })
        .await;
    }

    async fn insert_v26_history_row(pool: &PgPool, job_id: i64, metadata: Option<&str>) {
        sqlx::query(
            "INSERT INTO job_history
                (job_id, name, status, total_bytes, downloaded_bytes,
                 optional_recovery_bytes, optional_recovery_downloaded_bytes,
                 failed_bytes, health, created_at, completed_at, metadata)
             VALUES ($1, $2, 'complete', 0, 0, 0, 0, 0, 1000, 10, 20, $3)",
        )
        .bind(job_id)
        .bind(format!("job-{job_id}"))
        .bind(metadata)
        .execute(pool)
        .await
        .unwrap();
    }

    // A Postgres install upgrading from schema <= 26 that carries a corrupt
    // job_history.metadata row (unparseable text or valid-but-non-array JSON)
    // must not hard-fail on the 0027/0030 backfills or the 159 move. Corrupt
    // rows contribute no attributes; a well-formed array row backfills and has
    // its diagnostic-only keys stripped by 0030.
    #[tokio::test]
    async fn postgres_upgrade_from_v26_tolerates_corrupt_metadata_when_configured() {
        let Some((admin_pool, schema, pool)) = create_scoped_pool().await else {
            return;
        };

        let catalog = crate::schema_migrations::embedded_catalog().unwrap();
        let payload = crate::schema_migrations::embedded_payload_bytes().unwrap();

        // Build a schema stamped exactly through migration 26 (baseline 25 + 26),
        // so run_migrations() below drives the real <=26 -> current upgrade path
        // over pre-existing data, exactly reproducing the reported landmine.
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(26))
            .await
            .unwrap();
        let stamped_max: i64 =
            sqlx::query_scalar("SELECT MAX(version) FROM _sqlx_migrations WHERE success = TRUE")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stamped_max, 26, "test fixture must start at schema 26");

        // Row 1: well-formed metadata array with a public attribute plus the two
        // diagnostic-only keys that 0027 excludes and 0030 strips.
        let good_metadata = weaver_json::to_string(&vec![
            ("*scryer_title_id".to_string(), "title-a".to_string()),
            (
                "__weaver_diagnostic_source_job_id".to_string(),
                "42".to_string(),
            ),
            (
                "__weaver_diagnostic_include_server_hostnames".to_string(),
                "false".to_string(),
            ),
        ])
        .unwrap();
        insert_v26_history_row(&pool, 1, Some(&good_metadata)).await;
        // Row 2: unparseable text - `::jsonb` would raise here pre-fix.
        insert_v26_history_row(&pool, 2, Some("this is not json{")).await;
        // Row 3: valid JSON but an object, not an array - jsonb_array_elements and
        // jsonb_typeof(...::jsonb) would each mishandle/raise pre-fix.
        insert_v26_history_row(&pool, 3, Some(r#"{"unexpected":"object"}"#)).await;
        // Row 4: NULL metadata (the common case) must be untouched.
        insert_v26_history_row(&pool, 4, None).await;

        // The whole <=26 -> current upgrade must succeed despite the corrupt rows.
        run_migrations(&pool, MigrationMode::Apply)
            .await
            .expect("upgrade across corrupt metadata rows must not fail");

        let schema_version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(schema_version, catalog.max_version());

        // Every history row survived the upgrade.
        let jobs: Vec<i64> = sqlx::query_scalar("SELECT job_id FROM job_history ORDER BY job_id")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(jobs, vec![1, 2, 3, 4]);

        // Migration 159 moved each row's list to attribute rows and dropped
        // the column, so the lists are read from those rows. Only the good
        // array row has any: its public attribute alone, the diagnostic keys
        // excluded (0027) and stripped (0030) before the move. The corrupt,
        // non-array and NULL rows contribute none.
        let attrs: Vec<(i64, i64, String, String, i64)> = sqlx::query_as(
            "SELECT job_id, position, key, value, CAST(public AS BIGINT) FROM job_history_attributes
              ORDER BY job_id, position",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            attrs,
            vec![(
                1_i64,
                0_i64,
                "*scryer_title_id".to_string(),
                "title-a".to_string(),
                1_i64
            )],
            "corrupt rows must contribute no attributes; good row keeps only its public attr"
        );
        let metadata_columns: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.columns
              WHERE table_schema = current_schema()
                AND table_name = 'job_history' AND column_name = 'metadata'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(metadata_columns, 0, "159 drops the metadata column");

        pool.close().await;
        sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin_pool)
            .await
            .unwrap();
        admin_pool.close().await;
    }

    // A weaver-v0.6.9 Postgres install already applied migration 27 and stored
    // its pre-edit checksum. After 0027's payload is edited in place the embedded
    // checksum differs, so without the supersede amnesty startup validation would
    // hard-fail with "checksum mismatch". This proves the amnesty lets such an
    // install continue and no-op cleanly.
    #[tokio::test]
    async fn postgres_supersede_amnesty_accepts_pre_edit_v27_ledger_when_configured() {
        let Some((admin_pool, schema, pool)) = create_scoped_pool().await else {
            return;
        };

        let catalog = crate::schema_migrations::embedded_catalog().unwrap();
        let payload = crate::schema_migrations::embedded_payload_bytes().unwrap();

        // Fully migrate to current, then rewrite the migration-27 ledger checksum
        // to the pre-edit weaver-v0.6.9 value to emulate an install that applied
        // the old payload before the fix shipped.
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, None)
            .await
            .unwrap();

        const V27_PRE_EDIT_CHECKSUM_HEX: &str =
            "e05da91d94e32687581efb95f0cbeb0562d3aa5617d74b2d3254395f3ea1d286";
        let old_checksum = (0..V27_PRE_EDIT_CHECKSUM_HEX.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&V27_PRE_EDIT_CHECKSUM_HEX[i..i + 2], 16).unwrap())
            .collect::<Vec<u8>>();
        // Sanity: the current embedded checksum must actually differ, otherwise
        // this test proves nothing.
        assert_ne!(
            catalog.find_migration(27).unwrap().checksum,
            old_checksum,
            "embedded v27 checksum unexpectedly equals the pre-edit value"
        );
        sqlx::query("UPDATE _sqlx_migrations SET checksum = $1 WHERE version = 27")
            .bind(&old_checksum)
            .execute(&pool)
            .await
            .unwrap();

        // Read-only validation must accept the superseded checksum...
        run_migrations(&pool, MigrationMode::ValidateOnly)
            .await
            .expect("validate-only must accept the superseded v27 ledger checksum");
        // ...and a normal startup run must no-op without a checksum-mismatch error.
        run_migrations(&pool, MigrationMode::Apply)
            .await
            .expect("apply must accept the superseded v27 ledger checksum");

        // A genuinely wrong checksum for a different migration must still be
        // rejected, confirming the amnesty is narrow.
        sqlx::query("UPDATE _sqlx_migrations SET checksum = $1 WHERE version = 26")
            .bind(vec![0xAB_u8; 32])
            .execute(&pool)
            .await
            .unwrap();
        let err = run_migrations(&pool, MigrationMode::ValidateOnly)
            .await
            .expect_err("a corrupted v26 checksum must still be rejected");
        assert!(
            err.to_string().contains("checksum mismatch"),
            "unexpected error: {err}"
        );

        pool.close().await;
        sqlx::query(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&admin_pool)
            .await
            .unwrap();
        admin_pool.close().await;
    }
}
