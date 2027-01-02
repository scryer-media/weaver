// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::StateError;
use crate::migration_assets::{
    CompiledMigration, CompiledMigrationCatalog, CompiledMigrationStep, MigrationInstallKind,
};
use crate::migration_hook_ids;
use crate::persistence::sql_runtime::SqlConn;
#[cfg(test)]
use runner::ensure_migration_ledger_shape;
#[cfg(test)]
use runner::execute_sql;
use runner::{db_err, sqlite_connect_options};
pub use runner::{embedded_catalog, max_recorded_migration_version};
#[cfg(any(test, feature = "test-support"))]
pub use runner::{embedded_payload_bytes, validate_payload_checksum};
#[cfg(test)]
use sqlx::AssertSqlSafe;
use sqlx::SqlitePool;
use sqlx::sqlite::SqlitePoolOptions;
use std::path::{Path, PathBuf};
use weaver_server_db::persistence::store_fault::{MigrationFault, WorkerFault};
use weaver_server_migrations::schema_migrations as runner;

pub(crate) use weaver_server_migrations::schema_migrations::candidate_attributes_v160;
pub(crate) mod egress_quotas_v53;
pub(crate) use weaver_server_migrations::schema_migrations::history_attributes_v159;
pub(crate) mod history_release_name_v87;
pub(crate) mod history_retention_v89;
pub(crate) mod history_search_key_v88;
mod history_swept_v91;
#[cfg(test)]
pub(crate) mod i2p_browsing_v208;
#[cfg(test)]
pub(crate) mod i2p_first_enable_v204;
#[cfg(test)]
pub(crate) mod i2p_site_favorites_v209;
#[cfg(test)]
pub(crate) mod i2p_site_icons_v212;
#[cfg(test)]
pub(crate) mod i2p_site_scripts_v211;
#[cfg(test)]
pub(crate) mod i2p_source_kinds_v201;
#[cfg(test)]
pub(crate) mod i2p_starter_list_v203;
pub(crate) mod networking_bandwidth_v94;
pub(crate) mod nzb_tables_v85;
pub(crate) mod proxy_dns_v125;
pub(crate) mod proxy_resolver_v64;
#[cfg(test)]
pub(crate) mod registered_dns_servers_v215;
#[cfg(test)]
pub(crate) mod rss_feed_fault_backfill_v214;
#[cfg(test)]
pub(crate) mod rss_feed_faults_v207;
#[cfg(test)]
pub(crate) mod rule_script_runs_v216;
pub(crate) mod script_concurrency_v58;
pub(crate) mod script_instances_v55;
#[cfg(test)]
pub(crate) mod secret_links_v206;
pub(crate) mod server_limit_v92;
pub(crate) mod stored_forms_v200;
pub(crate) use weaver_server_migrations::schema_migrations::job_attributes_v157;
pub(crate) use weaver_server_migrations::schema_migrations::rss_attributes_v158;
pub(crate) use weaver_server_migrations::schema_migrations::torrent_metainfo_outputs_v140;
pub(crate) use weaver_server_migrations::schema_migrations::torrent_saved_peers_v156;
pub mod torrent_private_v126;
#[cfg(test)]
pub(crate) mod torrent_resolved_folder_v218;
#[cfg(test)]
pub(crate) mod upgrade_run_failure_v213;
pub(crate) use weaver_server_migrations::schema_migrations::tracker_hosts_v105;
pub(crate) mod unwanted_extensions_v56;

#[cfg(test)]
use runner::CURRENT_SCHEMA_VERSION;
use runner::{
    adopt_legacy_schema_to_21, restart_active_jobs_drop_active_segments_v28, upgrade_to_schema_22,
    upgrade_to_schema_23, upgrade_to_schema_25,
};
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationMode {
    Apply,
    ValidateOnly,
}

pub fn run_embedded_migrations_on_path_blocking(path: &Path) -> Result<(), StateError> {
    let path = path.to_path_buf();
    let handle = std::thread::spawn(move || run_embedded_migrations_on_path_thread(path));
    handle
        .join()
        .map_err(|_| StateError::from(WorkerFault::MigrationPanicked))?
}

fn run_embedded_migrations_on_path_thread(path: PathBuf) -> Result<(), StateError> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(db_err)?;
    runtime.block_on(async move {
        let options = sqlite_connect_options(&path);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .map_err(db_err)?;
        let result = run_embedded_migrations(&pool, MigrationMode::Apply).await;
        pool.close().await;
        result
    })
}

struct DomainHooks;

impl runner::SqliteMigrationHooks for DomainHooks {
    async fn run_committed_prework(
        pool: &SqlitePool,
        migration: &CompiledMigration,
    ) -> Result<(), StateError> {
        run_committed_prework(pool, migration).await
    }
    async fn run_rust_hook(
        hook_id: &str,
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        version: i64,
        install_kind: MigrationInstallKind,
    ) -> Result<(), StateError> {
        run_rust_hook(hook_id, tx, version, install_kind).await
    }
}

pub async fn run_embedded_migrations(
    pool: &SqlitePool,
    mode: MigrationMode,
) -> Result<(), StateError> {
    runner::run_embedded_migrations::<DomainHooks>(
        pool,
        matches!(mode, MigrationMode::ValidateOnly),
    )
    .await
}

pub async fn replay_catalog_into_fresh_db(
    pool: &SqlitePool,
    catalog: &CompiledMigrationCatalog,
    payload_bytes: &[u8],
    through_version: Option<i64>,
    enable_baselines: bool,
) -> Result<(), StateError> {
    runner::replay_catalog_into_fresh_db::<DomainHooks>(
        pool,
        catalog,
        payload_bytes,
        through_version,
        enable_baselines,
    )
    .await
}

#[cfg(test)]
async fn apply_version_range(
    pool: &SqlitePool,
    catalog: &CompiledMigrationCatalog,
    payload_bytes: &[u8],
    install_kind: MigrationInstallKind,
    start_version: i64,
    target_version: i64,
) -> Result<(), StateError> {
    runner::apply_version_range::<DomainHooks>(
        pool,
        catalog,
        payload_bytes,
        install_kind,
        start_version,
        target_version,
    )
    .await
}

#[cfg(test)]
async fn apply_single_migration(
    pool: &SqlitePool,
    migration: &CompiledMigration,
    payload_bytes: &[u8],
    install_kind: MigrationInstallKind,
) -> Result<(), StateError> {
    runner::apply_single_migration::<DomainHooks>(pool, migration, payload_bytes, install_kind)
        .await
}

// The part of a migration too large for one transaction: it runs first and
// commits as it goes, and must carry on where it stopped if it is run again.
async fn run_committed_prework(
    pool: &SqlitePool,
    migration: &CompiledMigration,
) -> Result<(), StateError> {
    for step in &migration.steps {
        if let CompiledMigrationStep::Rust { hook_id, .. } = step {
            if hook_id.as_str() == nzb_tables_v85::HOOK_ID {
                nzb_tables_v85::move_nzbs_in_committed_batches(pool).await?;
            } else if hook_id.as_str() == history_attributes_v159::HOOK_ID {
                nzb_tables_v85::run_committed_batches(
                    pool,
                    nzb_tables_v85::CommittedBatches::HistoryAttributes,
                )
                .await?;
            } else if hook_id.as_str() == candidate_attributes_v160::HOOK_ID {
                nzb_tables_v85::run_committed_batches(
                    pool,
                    nzb_tables_v85::CommittedBatches::CandidateAttributes,
                )
                .await?;
            } else if hook_id.as_str() == stored_forms_v200::HOOK_ID {
                for batches in [
                    nzb_tables_v85::CommittedBatches::FailureCauses,
                    nzb_tables_v85::CommittedBatches::EventKinds,
                ] {
                    nzb_tables_v85::run_committed_batches(pool, batches).await?;
                }
            }
        }
    }
    Ok(())
}

async fn run_rust_hook(
    hook_id: &str,
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    version: i64,
    install_kind: MigrationInstallKind,
) -> Result<(), StateError> {
    migration_hook_ids::validate_migration_hook_id(hook_id)
        .map_err(|error| StateError::from(MigrationFault::UnknownHook(error.0)))?;
    match hook_id {
        "adopt_legacy_schema_to_21" => adopt_legacy_schema_to_21(tx, version, install_kind).await,
        "upgrade_to_schema_22" => upgrade_to_schema_22(tx).await,
        "upgrade_to_schema_23" => upgrade_to_schema_23(tx).await,
        "upgrade_to_schema_25" => upgrade_to_schema_25(tx).await,
        "restart_active_jobs_drop_active_segments_v28" => {
            restart_active_jobs_drop_active_segments_v28(tx).await
        }
        egress_quotas_v53::HOOK_ID => {
            egress_quotas_v53::move_isp_cap_to_system_egress(&mut SqlConn::Sqlite(tx)).await
        }
        script_instances_v55::HOOK_ID => {
            script_instances_v55::move_script_wiring_to_instances(&mut SqlConn::Sqlite(tx)).await
        }
        unwanted_extensions_v56::HOOK_ID => {
            unwanted_extensions_v56::fill_default_unwanted_extensions(&mut SqlConn::Sqlite(tx))
                .await
        }
        script_concurrency_v58::HOOK_ID => {
            script_concurrency_v58::raise_script_concurrency(&mut SqlConn::Sqlite(tx)).await
        }
        proxy_resolver_v64::HOOK_ID => {
            proxy_resolver_v64::name_proxy_resolvers(&mut SqlConn::Sqlite(tx)).await
        }
        nzb_tables_v85::HOOK_ID => {
            nzb_tables_v85::move_nzbs_and_outlines(&mut SqlConn::Sqlite(tx)).await
        }
        history_release_name_v87::HOOK_ID => {
            history_release_name_v87::fill_history_release_names(&mut SqlConn::Sqlite(tx)).await
        }
        history_search_key_v88::HOOK_ID => {
            history_search_key_v88::fill_history_search_keys_and_fuzzy(&mut SqlConn::Sqlite(tx))
                .await
        }
        history_retention_v89::HOOK_ID => {
            history_retention_v89::seed_history_retention(&mut SqlConn::Sqlite(tx)).await
        }
        server_limit_v92::HOOK_ID => {
            server_limit_v92::trim_servers_to_limit(&mut SqlConn::Sqlite(tx)).await
        }
        networking_bandwidth_v94::HOOK_ID => {
            networking_bandwidth_v94::move_bandwidth_to_networking(&mut SqlConn::Sqlite(tx)).await
        }
        tracker_hosts_v105::HOOK_ID => {
            tracker_hosts_v105::fill_tracker_hosts(&mut SqlConn::Sqlite(tx)).await
        }
        proxy_dns_v125::HOOK_ID => {
            proxy_dns_v125::dns_profiles_from_proxies(&mut SqlConn::Sqlite(tx)).await
        }
        torrent_private_v126::HOOK_ID => {
            torrent_private_v126::fill_torrent_private(&mut SqlConn::Sqlite(tx)).await
        }
        torrent_metainfo_outputs_v140::HOOK_ID => {
            torrent_metainfo_outputs_v140::move_torrent_metainfo_outputs(&mut SqlConn::Sqlite(tx))
                .await
        }
        torrent_saved_peers_v156::HOOK_ID => {
            torrent_saved_peers_v156::move_torrent_saved_peers(&mut SqlConn::Sqlite(tx)).await
        }
        job_attributes_v157::HOOK_ID => {
            job_attributes_v157::move_job_attributes(&mut SqlConn::Sqlite(tx)).await
        }
        rss_attributes_v158::HOOK_ID => {
            rss_attributes_v158::move_rss_attributes(&mut SqlConn::Sqlite(tx)).await
        }
        stored_forms_v200::HOOK_ID => {
            stored_forms_v200::store_one_form_past_history(
                &mut SqlConn::Sqlite(tx),
                jiff::Timestamp::now().as_second(),
            )
            .await
        }
        // The committed prework moved every row before this transaction
        // began, and the transaction begins only once it has finished.
        history_attributes_v159::HOOK_ID | candidate_attributes_v160::HOOK_ID => Ok(()),
        other => Err(StateError::from(MigrationFault::UnknownHook(
            other.to_owned(),
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migration_assets::{
        ChecksumAlgorithm, CompiledMigration, CompiledMigrationStep, EngineScope, PayloadSlice,
        StepScope,
    };
    use crate::operations::backup::OperationsBackupLogicalInternalQueries;
    use crate::proxies::ProxiesNetworkPersistenceQueries;
    use crate::servers::queries::ServersQueries;
    use crate::torrents::persistence::TorrentsPersistenceJobHistoryFilesInternalQueries;
    use sqlx::sqlite::SqlitePoolOptions;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn current_schema_version_matches_embedded_catalog_max() {
        // Guards against bumping the migration manifest (adding migration N)
        // without bumping CURRENT_SCHEMA_VERSION, which silently shifts the
        // legacy-adoption acceptance range.
        let catalog = embedded_catalog().unwrap();
        assert_eq!(CURRENT_SCHEMA_VERSION, catalog.max_version());
    }

    // 0137 rebuilds tracker_rules without its pattern: each rule keeps every
    // column, its pattern becomes its one host, and its name is the pattern
    // without `*.` unless a rule holds that bare host. Deleting a rule
    // deletes its hosts, and names collide whatever their case.
    #[tokio::test]
    async fn migration_137_names_tracker_rules_and_moves_their_hosts() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&pool)
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(136), true)
            .await
            .unwrap();
        for (id, pattern) in [
            (1, "*.iptorrents.com"),
            (2, "*.example.org"),
            (3, "example.org"),
        ] {
            sqlx::query(
                "INSERT INTO tracker_rules
                    (id, host_pattern, seeding, never_pause, created_at_ms, updated_at_ms,
                     client, torrent_route, dht, forced, peer_utp, prefer_seeding)
                 VALUES (?, ?, '{}', 1, 5, 6, 'qbittorrent', 1, 0, 1, 0, 'tcp')",
            )
            .bind(id)
            .bind(pattern)
            .execute(&pool)
            .await
            .unwrap();
        }

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            137,
            137,
        )
        .await
        .unwrap();

        let rows: Vec<(i64, String, String, i64)> = sqlx::query_as(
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
        let kept: (String, i64, i64, i64, String, i64, i64, i64, i64, String) = sqlx::query_as(
            "SELECT seeding, never_pause, created_at_ms, updated_at_ms, client,
                    torrent_route, dht, forced, peer_utp, prefer_seeding
               FROM tracker_rules WHERE id = 2",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            kept,
            (
                "{}".to_owned(),
                1,
                5,
                6,
                "qbittorrent".to_owned(),
                1,
                0,
                1,
                0,
                "tcp".to_owned()
            )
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
        let old: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE name = 'tracker_rules_v96'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(old, 0);
    }

    // 0145: a server kept before it may not be posted to, and neither may
    // one added after it that does not say.
    #[tokio::test]
    async fn migration_145_leaves_every_server_not_allowed_posting() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(144), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO servers (id, host, port, tls, connections, active, priority, backfill)
             VALUES (1, 'news.example.test', 563, 1, 8, 1, 0, 0)",
        )
        .execute(&pool)
        .await
        .unwrap();

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            145,
            145,
        )
        .await
        .unwrap();

        sqlx::query(
            "INSERT INTO servers (id, host, port, tls, connections, active, priority, backfill)
             VALUES (2, 'news2.example.test', 563, 1, 8, 1, 0, 0)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let allowed: Vec<(i64, bool)> =
            sqlx::query_as("SELECT id, posting_allowed FROM servers ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(allowed, vec![(1, false), (2, false)]);
    }

    // 0146: the upload and posting tables come in empty over a database at
    // 145, take a job (a usenet post unless told otherwise), its state and a
    // profile, and serve the job reads by index.
    #[tokio::test]
    async fn migration_146_adds_the_upload_and_posting_tables() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(145), true)
            .await
            .unwrap();
        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            146,
            146,
        )
        .await
        .unwrap();

        let jobs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM upload_jobs")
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
            "INSERT INTO upload_job_state (job_id, plan_format, plan) VALUES (10000, 1, X'00')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO posting_profiles (name, settings) VALUES ('p', '{\"version\":1}')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let duplicate =
            sqlx::query("INSERT INTO posting_profiles (name, settings) VALUES ('p', '{}')")
                .execute(&pool)
                .await;
        assert!(duplicate.is_err(), "a profile name is unique");

        for (sql, index) in [
            (
                "EXPLAIN QUERY PLAN SELECT id FROM upload_jobs WHERE status = 0 ORDER BY id LIMIT 1",
                "upload_jobs_status_id",
            ),
            (
                "EXPLAIN QUERY PLAN SELECT id FROM upload_jobs WHERE settled_at < 5 ORDER BY settled_at LIMIT 10",
                "upload_jobs_settled_at",
            ),
        ] {
            let plan: Vec<(i64, i64, i64, String)> =
                sqlx::query_as(sql).fetch_all(&pool).await.unwrap();
            assert!(
                plan.iter().any(|(_, _, _, detail)| detail.contains(index)),
                "{sql}: {plan:?}"
            );
        }
    }

    // 0147: graph_recovery, there from 0067 to 146, is gone, and the graph
    // tables beside it stay.
    #[tokio::test]
    async fn migration_147_drops_graph_recovery() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(146), true)
            .await
            .unwrap();
        let tables = |pool: SqlitePool| async move {
            sqlx::query_scalar::<_, String>(
                "SELECT name FROM sqlite_master
                  WHERE type = 'table' AND name IN ('graph_recovery', 'graph_nodes', 'graph_holds')
                  ORDER BY name",
            )
            .fetch_all(&pool)
            .await
            .unwrap()
        };
        assert_eq!(
            tables(pool.clone()).await,
            vec!["graph_holds", "graph_nodes", "graph_recovery"]
        );

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            147,
            147,
        )
        .await
        .unwrap();

        assert_eq!(tables(pool).await, vec!["graph_holds", "graph_nodes"]);
    }

    // 0149: torrent upload jobs keep their options in `upload_torrents`, and
    // the pick and counts range on the kind first.
    #[tokio::test]
    async fn migration_149_adds_the_torrent_upload_table() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(148), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO upload_jobs (id, name, status, created_at, base_dir, staging_bytes)
             VALUES (10000, 'job', 0, 1, '/base', 7)",
        )
        .execute(&pool)
        .await
        .unwrap();
        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            149,
            149,
        )
        .await
        .unwrap();

        let kept: (i64, i64) =
            sqlx::query_as("SELECT kind, staging_bytes FROM upload_jobs WHERE id = 10000")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            kept,
            (0, 7),
            "a job written before keeps its kind and staging"
        );
        sqlx::query(
            "INSERT INTO upload_torrents (job_id, source_path, format, piece_length,
             requested_piece_length, total_pieces, private, ignore_dotfiles, start_seeding)
             VALUES (10000, '/base/a', 3, 16384, 0, 1, 0, 1, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        let duplicate = sqlx::query(
            "INSERT INTO upload_torrents (job_id, source_path, format, piece_length,
             requested_piece_length, total_pieces, private, ignore_dotfiles, start_seeding)
             VALUES (10000, '/base/b', 3, 16384, 0, 1, 0, 1, 1)",
        )
        .execute(&pool)
        .await;
        assert!(duplicate.is_err(), "one torrent row per job");
        let texts = "INSERT INTO upload_torrent_texts (job_id, trackers, web_seeds)
             VALUES (10000, '[]', '[]')";
        sqlx::query(texts).execute(&pool).await.unwrap();
        assert!(
            sqlx::query(texts).execute(&pool).await.is_err(),
            "one text row per job"
        );

        for (sql, index) in [
            (
                "EXPLAIN QUERY PLAN SELECT id FROM upload_jobs WHERE kind = 0 AND status = 0 \
                 ORDER BY id LIMIT 1",
                "upload_jobs_kind_status_id",
            ),
            (
                "EXPLAIN QUERY PLAN SELECT MIN(staging_bytes) FROM upload_jobs \
                 WHERE kind = 0 AND status = 0",
                "upload_jobs_kind_status_staging",
            ),
            (
                "EXPLAIN QUERY PLAN SELECT status, COUNT(*) FROM upload_jobs \
                 WHERE kind = 1 AND status < 6 GROUP BY status",
                "upload_jobs_kind_status",
            ),
            (
                "EXPLAIN QUERY PLAN SELECT id FROM upload_jobs WHERE status = 0 ORDER BY id DESC LIMIT 5",
                "upload_jobs_status_id",
            ),
            (
                "EXPLAIN QUERY PLAN SELECT id FROM upload_jobs WHERE kind = 1 AND status = 9 \
                 ORDER BY id DESC LIMIT 256",
                "upload_jobs_kind_status_id",
            ),
            (
                "EXPLAIN QUERY PLAN SELECT trackers FROM upload_torrent_texts WHERE job_id = 1",
                "upload_torrent_texts",
            ),
        ] {
            let plan: Vec<(i64, i64, i64, String)> =
                sqlx::query_as(sql).fetch_all(&pool).await.unwrap();
            assert!(
                plan.iter().any(|(_, _, _, detail)| detail.contains(index)),
                "{sql}: {plan:?}"
            );
        }
        let gone: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE name = 'upload_jobs_status_staging'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(gone, 0, "the kind-blind staging index is dropped");
    }

    // 0170: a job's archive password is read by its key.
    #[tokio::test]
    async fn migration_170_adds_the_upload_job_passwords_table() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(170), true)
            .await
            .unwrap();
        let sql = "EXPLAIN QUERY PLAN SELECT password FROM upload_job_passwords WHERE job_id = 1";
        let plan: Vec<(i64, i64, i64, String)> =
            sqlx::query_as(sql).fetch_all(&pool).await.unwrap();
        assert!(
            plan.iter()
                .any(|(_, _, _, detail)| detail.contains("upload_job_passwords")),
            "{sql}: {plan:?}"
        );
    }

    // 0150: an upload job kept before it reads no accepted articles, and the
    // count is stored once a run ends.
    #[tokio::test]
    async fn migration_150_gives_upload_jobs_an_accepted_article_count() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(149), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO upload_jobs (id, name, status, created_at, base_dir)
             VALUES (10000, 'job', 0, 1, '/base')",
        )
        .execute(&pool)
        .await
        .unwrap();

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            150,
            150,
        )
        .await
        .unwrap();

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
    }

    // A paired device is found by its token's hash through an index, and one
    // token names one device.
    #[tokio::test]
    async fn the_paired_devices_migration_indexes_its_lookup() {
        let catalog = embedded_catalog().unwrap();
        let version = catalog
            .migrations
            .iter()
            .find(|migration| migration.description.starts_with("Devices paired"))
            .unwrap()
            .version;
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(version - 1), true)
            .await
            .unwrap();
        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            version,
            version,
        )
        .await
        .unwrap();
        let insert = "INSERT INTO paired_devices (token_hash, platform, paired_at, last_seen_at)
                      VALUES (x'01', 'mac', 1, 1)";
        sqlx::query(insert).execute(&pool).await.unwrap();
        assert!(sqlx::query(insert).execute(&pool).await.is_err());
        let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
            "EXPLAIN QUERY PLAN SELECT id FROM paired_devices WHERE token_hash = x'01'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert!(
            plan.iter().all(|(.., step)| step.starts_with("SEARCH")),
            "{plan:?}"
        );
    }

    // Every lookup of the OAuth tables goes through an index, and what belongs
    // to an app or a link goes with it.
    #[tokio::test]
    async fn the_oauth_migration_indexes_its_lookups_and_cascades() {
        let catalog = embedded_catalog().unwrap();
        let version = catalog
            .migrations
            .iter()
            .find(|migration| migration.description.starts_with("OAuth clients"))
            .unwrap()
            .version;
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(version - 1), true)
            .await
            .unwrap();
        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            version,
            version,
        )
        .await
        .unwrap();
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&pool)
            .await
            .unwrap();
        for statement in [
            "INSERT INTO oauth_clients (client_id, name, created_at) VALUES ('c', 'n', 1), ('d', 'n', 1)",
            "INSERT INTO oauth_client_redirect_uris VALUES ('c', 'https://c/'), ('d', 'https://d/')",
            "INSERT INTO oauth_grants (id, client_id, redirect_uri, scope, created_at, last_used_at)
             VALUES (1, 'c', 'https://c/', 'read', 1, 1), (2, 'd', 'https://d/', 'read', 1, 1)",
            "INSERT INTO oauth_codes VALUES (x'01', 'c', 'https://c/', 'read', 'x', 9, 2, 1),
                                            (x'02', 'c', 'https://c/', 'read', 'x', 9, NULL, NULL)",
            "INSERT INTO oauth_tokens
                (grant_id, refresh_hash, access_hash, access_expires_at, refresh_expires_at, created_at)
             VALUES (1, x'01', x'01', 9, 9, 1), (2, x'02', x'02', 9, 9, 1)",
        ] {
            sqlx::query(statement).execute(&pool).await.unwrap();
        }
        for (statement, index) in [
            (
                "SELECT grant_id FROM oauth_tokens WHERE access_hash = x'01'",
                "idx_oauth_tokens_access",
            ),
            (
                "SELECT grant_id FROM oauth_tokens WHERE refresh_hash = x'01'",
                "idx_oauth_tokens_refresh",
            ),
            (
                "DELETE FROM oauth_tokens WHERE grant_id = 1 AND refresh_expires_at <= 1",
                "idx_oauth_tokens_grant",
            ),
            (
                "DELETE FROM oauth_grants WHERE id IN (
                     SELECT grant_id FROM oauth_tokens
                     WHERE consumed_at IS NULL AND refresh_expires_at <= 1
                     ORDER BY refresh_expires_at LIMIT 10)",
                "idx_oauth_tokens_expiry",
            ),
            (
                "SELECT g.id FROM oauth_grants g
                 JOIN oauth_clients c ON c.client_id = g.client_id
                 WHERE (SELECT t.refresh_expires_at FROM oauth_tokens t
                     WHERE t.grant_id = g.id AND t.consumed_at IS NULL) > 1
                 ORDER BY g.id DESC LIMIT 50 OFFSET 0",
                "idx_oauth_tokens_live",
            ),
            (
                "DELETE FROM oauth_codes WHERE expires_at <= 1",
                "idx_oauth_codes_expiry",
            ),
            (
                "DELETE FROM oauth_clients WHERE created_at < 1 AND NOT EXISTS
                    (SELECT 1 FROM oauth_grants g WHERE g.client_id = oauth_clients.client_id)",
                "idx_oauth_grants_client",
            ),
        ] {
            let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "EXPLAIN QUERY PLAN {statement}"
            )))
            .fetch_all(&pool)
            .await
            .unwrap();
            assert!(
                plan.iter().any(|(.., step)| step.contains(index)),
                "{statement}: {plan:?}"
            );
        }

        let counts = "SELECT (SELECT COUNT(*) FROM oauth_client_redirect_uris),
                             (SELECT COUNT(*) FROM oauth_grants),
                             (SELECT COUNT(*) FROM oauth_codes),
                             (SELECT COUNT(*) FROM oauth_tokens)";
        for (statement, left) in [
            ("DELETE FROM oauth_grants WHERE id = 1", (2, 1, 1, 1)),
            (
                "DELETE FROM oauth_clients WHERE client_id = 'c'",
                (1, 1, 0, 1),
            ),
            (
                "DELETE FROM oauth_clients WHERE client_id = 'd'",
                (0, 0, 0, 0),
            ),
        ] {
            sqlx::query(statement).execute(&pool).await.unwrap();
            let kept: (i64, i64, i64, i64) = sqlx::query_as(counts).fetch_one(&pool).await.unwrap();
            assert_eq!(kept, left, "{statement}");
        }
    }

    // One secret, one row for each recovery code, one passkey for each
    // credential, and an index behind every lookup.
    #[tokio::test]
    async fn the_one_time_code_and_passkey_migration_keys_its_tables() {
        let catalog = embedded_catalog().unwrap();
        let version = catalog
            .migrations
            .iter()
            .find(|migration| migration.description.starts_with("One-time codes"))
            .unwrap()
            .version;
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(version - 1), true)
            .await
            .unwrap();
        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            version,
            version,
        )
        .await
        .unwrap();
        let code = "INSERT INTO one_time_code (id, secret, algorithm, digits, period_seconds)
                    VALUES";
        let recovery = "INSERT INTO one_time_recovery_codes (code_hash) VALUES";
        let passkey = "INSERT INTO passkeys (credential_id, name, rp_id, user_handle, created_at,
                           credential_format, credential) VALUES";
        for (statement, kept) in [
            (format!("{code} (1, 's', 'SHA1', 6, 30)"), true),
            (format!("{code} (1, 's', 'SHA1', 6, 30)"), false),
            (format!("{code} (2, 's', 'SHA1', 6, 30)"), false),
            (format!("{recovery} (x'01'), (x'02')"), true),
            (format!("{recovery} (x'01')"), false),
            (
                format!("{passkey} (x'01', 'n', 'h', x'02', 1, 1, x'03')"),
                true,
            ),
            (
                format!("{passkey} (x'01', 'n', 'i', x'02', 1, 1, x'03')"),
                false,
            ),
        ] {
            let saved = sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
                .execute(&pool)
                .await;
            assert_eq!(saved.is_ok(), kept, "{statement}");
        }
        for (statement, index) in [
            (
                "SELECT id FROM passkeys WHERE credential_id = x'01'",
                "idx_passkeys_credential",
            ),
            (
                "SELECT id FROM passkeys WHERE rp_id = 'h' ORDER BY id LIMIT 1",
                "idx_passkeys_rp",
            ),
            (
                "UPDATE one_time_recovery_codes SET used_at = 1
                 WHERE code_hash = x'01' AND used_at IS NULL",
                "sqlite_autoindex_one_time_recovery_codes_1",
            ),
        ] {
            let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
                "EXPLAIN QUERY PLAN {statement}"
            )))
            .fetch_all(&pool)
            .await
            .unwrap();
            assert!(
                plan.iter()
                    .all(|(.., step)| step.contains(index) && !step.contains("TEMP B-TREE")),
                "{statement}: {plan:?}"
            );
        }
    }

    // Sessions kept before the sign-in provider were signed in with the
    // password, and there is at most one provider.
    #[tokio::test]
    async fn the_sign_in_provider_migration_keeps_password_sessions() {
        let catalog = embedded_catalog().unwrap();
        let version = catalog
            .migrations
            .iter()
            .find(|migration| migration.description.starts_with("OpenID Connect provider"))
            .unwrap()
            .version;
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(version - 1), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO browser_sessions
                (token_hash, csrf_verifier, origin, created_at, expires_at)
             VALUES ('hash', 'csrf', 'http://localhost', 1, 2)",
        )
        .execute(&pool)
        .await
        .unwrap();

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            version,
            version,
        )
        .await
        .unwrap();

        let kept: (String, Option<String>) =
            sqlx::query_as("SELECT sign_in, sign_in_subject FROM browser_sessions")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(kept, ("password".to_string(), None));

        // Ending one account's sessions reads the unexpired ones by the
        // expiry index, not the whole table.
        let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
            "EXPLAIN QUERY PLAN UPDATE browser_sessions SET revoked_at = ?1
             WHERE expires_at > ?2 AND revoked_at IS NULL
               AND sign_in = ?3 AND sign_in_subject = ?4",
        )
        .bind(1_i64)
        .bind(1_i64)
        .bind("oidc")
        .bind("subject")
        .fetch_all(&pool)
        .await
        .unwrap();
        assert!(
            plan.iter()
                .any(|(.., step)| step.contains("idx_browser_sessions_expiry")),
            "{plan:?}"
        );
        for (id, kept) in [(1, true), (1, false), (2, false)] {
            let saved = sqlx::query(
                "INSERT INTO oidc_provider
                    (id, display_name, issuer, client_id, client_secret, extra_scopes,
                     groups_claim, enabled, password_login_disabled)
                 VALUES (?1, 'n', 'i', 'c', 's', '', 'groups', 0, 0)",
            )
            .bind(id)
            .execute(&pool)
            .await;
            assert_eq!(saved.is_ok(), kept, "id {id}");
        }
    }

    // 0151: an upload job kept before chose no servers, and a job's choice
    // is stored as given.
    #[tokio::test]
    async fn migration_151_gives_upload_jobs_their_chosen_servers() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(150), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO upload_jobs (id, name, status, created_at, base_dir)
             VALUES (10000, 'job', 0, 1, '/base')",
        )
        .execute(&pool)
        .await
        .unwrap();

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            151,
            151,
        )
        .await
        .unwrap();

        let servers = |pool: SqlitePool| async move {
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
    }

    // 0152: an upload job kept before has no failure reason or last try, and
    // a failed job's are stored as given.
    #[tokio::test]
    async fn migration_152_gives_upload_jobs_a_failure_reason_and_last_try() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(151), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO upload_jobs (id, name, status, created_at, base_dir)
             VALUES (10000, 'job', 0, 1, '/base')",
        )
        .execute(&pool)
        .await
        .unwrap();

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            152,
            152,
        )
        .await
        .unwrap();

        let failure = |pool: SqlitePool| async move {
            sqlx::query_as::<_, (Option<String>, Option<String>, Option<i64>, Option<i64>)>(
                "SELECT error_reason, failed_stage, failed_reply_code, failed_sends \
                 FROM upload_jobs WHERE id = 10000",
            )
            .fetch_one(&pool)
            .await
            .unwrap()
        };
        assert_eq!(failure(pool.clone()).await, (None, None, None, None));
        sqlx::query(
            "UPDATE upload_jobs SET error_reason = 'REJECTED', failed_stage = 'AT_POST', \
             failed_reply_code = 441, failed_sends = 3 WHERE id = 10000",
        )
        .execute(&pool)
        .await
        .unwrap();
        assert_eq!(
            failure(pool).await,
            (
                Some("REJECTED".to_owned()),
                Some("AT_POST".to_owned()),
                Some(441),
                Some(3)
            )
        );
    }

    // 0153: a magnet's web seeds before its metainfo get a table keyed by
    // the torrent and their place, read by job id and gone with the torrent.
    #[tokio::test]
    async fn migration_153_adds_the_pending_web_seeds_table() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&pool)
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(152), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
             VALUES (7, ?, 'saved', 'magnet', 1, 'queued')",
        )
        .bind(vec![7_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            153,
            153,
        )
        .await
        .unwrap();

        let none: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrent_pending_web_seeds")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(none, 0, "nothing is backfilled");
        let insert = "INSERT INTO torrent_pending_web_seeds (job_id, position, url, named_by)
                      VALUES (7, ?, ?, ?)";
        for (position, url, named_by) in [(0, "a", "torrent"), (1, "b", "operator")] {
            sqlx::query(insert)
                .bind(position)
                .bind(url)
                .bind(named_by)
                .execute(&pool)
                .await
                .unwrap();
        }
        for (position, url, named_by, why) in [
            (1, "c", "operator", "one seed a place"),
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
        let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
            "EXPLAIN QUERY PLAN SELECT job_id, url, named_by FROM torrent_pending_web_seeds \
             WHERE job_id IN (7, 8) ORDER BY job_id, position",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert!(
            plan.iter()
                .all(|(_, _, _, detail)| !detail.starts_with("SCAN")
                    && !detail.contains("TEMP B-TREE")),
            "{plan:?}"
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
    }

    // 0155: the web seeds the operator named, one row a torrent and a URL's
    // keyed digest, read by job id and gone with the torrent.
    #[tokio::test]
    async fn migration_155_adds_the_operator_web_seeds_table() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&pool)
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(154), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
             VALUES (7, ?, 'saved', 'file', 1, 'queued')",
        )
        .bind(vec![7_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            155,
            155,
        )
        .await
        .unwrap();

        let none: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrent_operator_web_seeds")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(none, 0, "nothing is backfilled");
        let insert = "INSERT INTO torrent_operator_web_seeds (job_id, url_key) VALUES (?, ?)";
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
        let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
            "EXPLAIN QUERY PLAN SELECT job_id, url_key FROM torrent_operator_web_seeds \
             WHERE job_id IN (7, 8)",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert!(
            plan.iter()
                .all(|(_, _, _, detail)| !detail.starts_with("SCAN")),
            "{plan:?}"
        );
        sqlx::query("DELETE FROM torrents WHERE job_id = 7")
            .execute(&pool)
            .await
            .unwrap();
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrent_operator_web_seeds")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(left, 0, "the rows go with their torrent");
    }

    // 0156: each torrent's saved lists move from its ledger row to the two
    // tables, a page at a time. A list that does not read is skipped alone;
    // the bans become the operator's of their address, the newest kept to
    // the bound; the columns go.
    #[tokio::test]
    async fn migration_156_moves_the_saved_peers_and_bans_to_their_tables() {
        use weaver_server_torrent_store::torrents::saved_peers::{MAX_OPERATOR_BANS, decode_peers};

        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&pool)
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(155), true)
            .await
            .unwrap();
        let address = |n: usize| std::net::Ipv4Addr::from(0x0a01_0000 + n as u32);
        // Torrent 70 is past the first page of 64, and lists one ban more
        // than the bound, its oldest and newest as endpoints.
        let mut many: Vec<String> = (0..=MAX_OPERATOR_BANS)
            .map(|n| address(n).to_string())
            .collect();
        many[0] = format!("{}:6881", address(0));
        many[MAX_OPERATOR_BANS] = format!("{}:6881", address(MAX_OPERATOR_BANS));
        let many = weaver_json::to_string(&many).unwrap();
        for job_id in 1..=70_i64 {
            sqlx::query(
                "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
                 VALUES (?, ?, 'saved', 'file', 1, 'queued')",
            )
            .bind(job_id)
            .bind(vec![job_id as u8; 20])
            .execute(&pool)
            .await
            .unwrap();
            let (peers, banned, found) = match job_id {
                1 => (r#"["10.0.0.1:6881"]"#, "not a list".to_owned(), None),
                2 => ("not a list", r#"["10.0.0.9"]"#.to_owned(), None),
                3 => (
                    r#"["10.0.0.2:6881"]"#,
                    r#"["10.0.0.9","10.0.0.5","10.0.0.3:6881","10.0.0.5:7"]"#.to_owned(),
                    None,
                ),
                70 => (
                    r#"["10.0.0.1:6881","[2001:db8::1]:51413","10.0.0.1:6881"]"#,
                    many.clone(),
                    Some(r#"["[2001:db8::1]:51413"]"#),
                ),
                _ => (r#"["10.0.0.2:6881"]"#, r#"["10.0.0.9"]"#.to_owned(), None),
            };
            sqlx::query(
                "INSERT INTO torrent_counters (job_id, peers, banned_peers, found_peers)
                 VALUES (?, ?, ?, ?)",
            )
            .bind(job_id)
            .bind(peers)
            .bind(banned)
            .bind(found)
            .execute(&pool)
            .await
            .unwrap();
        }
        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            156,
            156,
        )
        .await
        .unwrap();

        assert_eq!(
            pragma_column_count(
                &pool,
                "torrent_counters",
                &["peers", "banned_peers", "found_peers"]
            )
            .await,
            0
        );
        let bans = |job_id: i64| {
            let pool = pool.clone();
            async move {
                sqlx::query_as::<_, (Vec<u8>, i64, i64)>(
                    "SELECT addr, port, operator FROM torrent_bans WHERE job_id = ? ORDER BY made",
                )
                .bind(job_id)
                .fetch_all(&pool)
                .await
                .unwrap()
            }
        };
        let peers = |job_id: i64| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, Vec<u8>>(
                    "SELECT peers FROM torrent_saved_peers WHERE job_id = ?",
                )
                .bind(job_id)
                .fetch_optional(&pool)
                .await
                .unwrap()
                .map(|value| decode_peers(&value).unwrap())
            }
        };
        let one: std::net::SocketAddr = "10.0.0.1:6881".parse().unwrap();
        let two: std::net::SocketAddr = "10.0.0.2:6881".parse().unwrap();
        let six: std::net::SocketAddr = "[2001:db8::1]:51413".parse().unwrap();
        assert!(bans(1).await.is_empty());
        assert_eq!(peers(1).await, Some((vec![one], Vec::new())));
        assert_eq!(bans(2).await, [(vec![10, 0, 0, 9], 0, 1)]);
        assert_eq!(peers(2).await, None);
        // Made in the order the list saved them, each address at its last
        // listing; not in the order of their keys.
        assert_eq!(
            bans(3).await,
            [
                (vec![10, 0, 0, 9], 0, 1),
                (vec![10, 0, 0, 3], 0, 1),
                (vec![10, 0, 0, 5], 0, 1)
            ]
        );
        for job_id in 4..70 {
            assert_eq!(bans(job_id).await, [(vec![10, 0, 0, 9], 0, 1)]);
        }
        for job_id in 3..70 {
            assert_eq!(peers(job_id).await, Some((vec![two], Vec::new())));
        }
        let held = bans(70).await;
        assert_eq!(held.len(), MAX_OPERATOR_BANS);
        let made: Vec<i64> =
            sqlx::query_scalar("SELECT made FROM torrent_bans WHERE job_id = 70 ORDER BY made")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(made, (0..MAX_OPERATOR_BANS as i64).collect::<Vec<_>>());
        assert_eq!(held[0].0, address(1).octets().to_vec());
        assert!(
            held.iter()
                .all(|(_, port, operator)| *port == 0 && *operator == 1)
        );
        let newest = address(MAX_OPERATOR_BANS).octets().to_vec();
        assert!(held.iter().any(|(addr, _, _)| *addr == newest));
        let oldest = address(0).octets().to_vec();
        assert!(!held.iter().any(|(addr, _, _)| *addr == oldest));
        assert_eq!(peers(70).await, Some((vec![one, six], vec![six])));

        sqlx::query("DELETE FROM torrents WHERE job_id = 70")
            .execute(&pool)
            .await
            .unwrap();
        assert!(bans(70).await.is_empty());
        assert_eq!(peers(70).await, None);
    }

    #[tokio::test]
    async fn migration_135_deletes_the_stored_signing_secret() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        // The secret was written plain by old builds and sealed by later ones.
        let sealed = crate::persistence::encryption::seal_value(
            &crate::persistence::encryption::EncryptionKey::generate(),
            &"ab".repeat(32),
        )
        .unwrap();
        for stored in ["ab".repeat(32), sealed] {
            let pool = SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .unwrap();
            replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(134), true)
                .await
                .unwrap();
            for (key, value) in [
                ("auth.jwt_signing_secret", stored.as_str()),
                ("auth.username", "admin"),
            ] {
                sqlx::query("INSERT INTO settings (key, value) VALUES (?, ?)")
                    .bind(key)
                    .bind(value)
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            sqlx::query(
                "INSERT INTO browser_sessions
                    (token_hash, csrf_verifier, origin, remembered, created_at, expires_at)
                 VALUES ('session', 'verifier', 'http://localhost', 1, 1, 4102444800)",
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

            apply_version_range(
                &pool,
                &catalog,
                &payload,
                MigrationInstallKind::Upgrade,
                135,
                135,
            )
            .await
            .unwrap();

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
        }
    }

    #[tokio::test]
    async fn migration_39_forgets_only_orphaned_duplicate_identities() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(38), true)
            .await
            .unwrap();

        for job_id in [100_i64, 101, 102] {
            sqlx::query(
                "INSERT INTO duplicate_job_snapshots
                    (job_id, lifecycle, normalized_name, admission_action, origin, created_at, updated_at)
                 VALUES (?, 'succeeded', ?, 'accept', 'api', 1, 1)",
            )
            .bind(job_id)
            .bind(format!("release-{job_id}"))
            .execute(&pool)
            .await
            .unwrap();
        }
        sqlx::query(
            "INSERT INTO active_jobs
                (job_id, nzb_hash, nzb_path, output_dir, status, error, created_at, category, metadata)
             VALUES (101, ?, 'active.nzb', 'active-output', 'queued', NULL, 1, NULL, NULL)",
        )
        .bind(vec![1_u8; 32])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO job_history
                (job_id, name, status, total_bytes, downloaded_bytes,
                 optional_recovery_bytes, optional_recovery_downloaded_bytes,
                 failed_bytes, health, created_at, completed_at)
             VALUES (102, 'history', 'complete', 0, 0, 0, 0, 0, 1000, 1, 2)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO job_fingerprints
                (job_id, fingerprint_kind, fingerprint_version, fingerprint_digest, created_at)
             VALUES (100, 'raw_nzb', 1, ?, 1)",
        )
        .bind(vec![1_u8; 32])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO duplicate_admission_claims
                (fingerprint_kind, fingerprint_version, fingerprint_digest, job_id, claimed_at)
             VALUES ('raw_nzb', 1, ?, 100, 1)",
        )
        .bind(vec![1_u8; 32])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO submission_idempotency
                (caller_scope, idempotency_key, request_hash, job_id, created_at)
             VALUES ('test', 'orphan', ?, 100, 1)",
        )
        .bind(vec![2_u8; 32])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO semantic_duplicate_groups (group_id, normalized_key, created_at, updated_at)
             VALUES (1, 'orphan', 1, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO semantic_duplicate_candidates
                (job_id, group_id, score, candidate_state, created_at, updated_at)
             VALUES (100, 1, 100, 'active', 1, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            39,
            39,
        )
        .await
        .unwrap();

        let retained: Vec<i64> =
            sqlx::query_scalar("SELECT job_id FROM duplicate_job_snapshots ORDER BY job_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(retained, vec![101, 102]);
        let forgotten: Vec<i64> =
            sqlx::query_scalar("SELECT job_id FROM forgotten_duplicate_identities ORDER BY job_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(forgotten, vec![100]);
        for table in [
            "job_fingerprints",
            "duplicate_admission_claims",
            "submission_idempotency",
            "semantic_duplicate_candidates",
            "semantic_duplicate_groups",
        ] {
            let count: i64 = match table {
                "job_fingerprints" => sqlx::query_scalar("SELECT COUNT(*) FROM job_fingerprints"),
                "duplicate_admission_claims" => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM duplicate_admission_claims")
                }
                "submission_idempotency" => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM submission_idempotency")
                }
                "semantic_duplicate_candidates" => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM semantic_duplicate_candidates")
                }
                "semantic_duplicate_groups" => {
                    sqlx::query_scalar("SELECT COUNT(*) FROM semantic_duplicate_groups")
                }
                _ => unreachable!("test table allowlist is exhaustive"),
            }
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(count, 0, "{table} should not retain orphaned data");
        }
    }

    type PausedActiveJobRow = (
        String,
        String,
        String,
        String,
        Option<String>,
        Option<f64>,
        Option<f64>,
        Option<String>,
        Option<String>,
        Option<String>,
    );

    async fn open_test_pool(path: &Path) -> sqlx::SqlitePool {
        SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlite_connect_options(path))
            .await
            .unwrap()
    }

    async fn execute_batch(pool: &sqlx::SqlitePool, sql: &str) {
        let mut tx = pool.begin().await.unwrap();
        execute_sql(&mut tx, sql).await.unwrap();
        tx.commit().await.unwrap();
    }

    async fn sqlite_table_exists(pool: &sqlx::SqlitePool, table: &str) -> bool {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
        )
        .bind(table)
        .fetch_one(pool)
        .await
        .unwrap();
        count > 0
    }

    #[tokio::test]
    async fn fresh_install_uses_baseline_and_stamps_version() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();

        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(21), true)
            .await
            .unwrap();

        let version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, 21);
        let stamped: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stamped, 1);
    }

    #[tokio::test]
    async fn max_recorded_migration_version_reports_the_pre_run_ledger() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();

        // Nothing has ever migrated this database, so there is no ledger to read.
        assert_eq!(max_recorded_migration_version(&pool).await.unwrap(), None);

        // A ledger with no rows still records nothing.
        ensure_migration_ledger_shape(&pool).await.unwrap();
        assert_eq!(max_recorded_migration_version(&pool).await.unwrap(), None);

        // A directory an older release line left behind reports that line's
        // last migration, which is what identifies it as an upgrade.
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(39), true)
            .await
            .unwrap();
        assert_eq!(
            max_recorded_migration_version(&pool).await.unwrap(),
            Some(39)
        );

        run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .unwrap();
        assert_eq!(
            max_recorded_migration_version(&pool).await.unwrap(),
            Some(CURRENT_SCHEMA_VERSION)
        );
    }

    #[tokio::test]
    async fn previous_release_schema_upgrades_to_current_and_opens() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("previous-release.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(50), true)
            .await
            .unwrap();
        assert_eq!(
            max_recorded_migration_version(&pool).await.unwrap(),
            Some(50)
        );
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, CURRENT_SCHEMA_VERSION);
        pool.close().await;
        let db = crate::Database::open(&db_path).unwrap();
        db.validate_backup_catalog().unwrap();
        assert_eq!(db.list_egress_interfaces().unwrap().len(), 1);
    }

    // A database at 0.16.16's last schema, 92, upgrades to the current one
    // and keeps what 0.16.16 stored: a finished job with the release name,
    // search key, archive and sweep 0.16.16's migrations added, its archived
    // files, a waiting job with its stored NZB, and a server. The finished
    // job reads as an NZB job.
    #[tokio::test]
    async fn the_0_16_16_schema_upgrades_to_current_and_keeps_its_data() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("v0.16.16.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(92), true)
            .await
            .unwrap();
        assert_eq!(
            max_recorded_migration_version(&pool).await.unwrap(),
            Some(92)
        );
        sqlx::query(
            "INSERT INTO active_jobs
                (job_id, nzb_hash, nzb_path, output_dir, status, error, created_at, category,
                 metadata, staging_dir, nzb_title)
             VALUES (101, ?, 'active.nzb', 'active-output', 'queued', NULL, 1, NULL, NULL,
                     'staging', 'Waiting.Release')",
        )
        .bind(vec![1_u8; 32])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO job_nzbs (job_id, nzb_zstd) VALUES (101, ?)")
            .bind(vec![7_u8; 16])
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO job_history
                (job_id, name, status, total_bytes, downloaded_bytes,
                 optional_recovery_bytes, optional_recovery_downloaded_bytes,
                 failed_bytes, health, created_at, completed_at,
                 release_name, search_key, archived_at, archived_file_count,
                 archived_file_bytes, files_swept_at)
             VALUES (102, 'history', 'complete', 10, 10, 0, 0, 0, 1000, 1, 2,
                     'Finished.Release.2026', 'finished release 2026', 3, 1, 10, 4)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO job_history_archived_files (job_id, ordinal, rel_path, size_bytes)
             VALUES (102, 0, 'Finished.Release.2026.mkv', 10)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO servers (id, host, port, tls, connections, active, priority, backfill)
             VALUES (1, 'news.example.test', 563, 1, 8, 1, 0, 0)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        assert_eq!(CURRENT_SCHEMA_VERSION, 218);
        assert_eq!(
            max_recorded_migration_version(&pool).await.unwrap(),
            Some(CURRENT_SCHEMA_VERSION)
        );
        let version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, CURRENT_SCHEMA_VERSION);
        let finished: (
            String,
            String,
            Option<i64>,
            Option<i64>,
            Option<i64>,
            String,
        ) = sqlx::query_as(
            "SELECT release_name, search_key, archived_at, archived_file_count,
                        files_swept_at, protocol
                   FROM job_history WHERE job_id = 102",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            finished,
            (
                "Finished.Release.2026".to_string(),
                "finished release 2026".to_string(),
                Some(3),
                Some(1),
                Some(4),
                "nzb".to_string()
            )
        );
        let archived: (String, i64) = sqlx::query_as(
            "SELECT rel_path, size_bytes FROM job_history_archived_files WHERE job_id = 102",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(archived, ("Finished.Release.2026.mkv".to_string(), 10));
        let waiting: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT staging_dir, nzb_title FROM active_jobs WHERE job_id = 101")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            waiting,
            (
                Some("staging".to_string()),
                Some("Waiting.Release".to_string())
            )
        );
        let nzb: Vec<u8> = sqlx::query_scalar("SELECT nzb_zstd FROM job_nzbs WHERE job_id = 101")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(nzb, vec![7_u8; 16]);
        let host: String = sqlx::query_scalar("SELECT host FROM servers WHERE id = 1")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(host, "news.example.test");
        pool.close().await;
        let db = crate::Database::open(&db_path).unwrap();
        db.validate_backup_catalog().unwrap();
        let servers = db.list_servers().unwrap();
        assert_eq!(servers.len(), 1);
        assert!(!servers[0].posting_allowed);
    }

    #[tokio::test]
    async fn fresh_install_runs_remaining_migrations_to_current_schema() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let expected_migrations = embedded_catalog().unwrap().migrations.len() as i64;

        run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .unwrap();

        let version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, CURRENT_SCHEMA_VERSION);

        let stamped: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stamped, expected_migrations);

        let tls_ca_cert_cols: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pragma_table_info('servers') WHERE name = 'tls_ca_cert'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(tls_ca_cert_cols, 1);

        let diagnostic_cols: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pragma_table_info('job_history')
             WHERE name IN ('last_diagnostic_id', 'last_diagnostic_uploaded_at_epoch_ms')",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(diagnostic_cols, 0);
        assert!(!sqlite_table_exists(&pool, "diagnostic_runs").await);

        // The stored NZB has its own table since schema 84.
        let nzb_cols: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pragma_table_info('active_jobs') WHERE name = 'nzb_zstd'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(nzb_cols, 0);
        assert!(sqlite_table_exists(&pool, "job_nzbs").await);
        assert!(!sqlite_table_exists(&pool, "active_segments").await);

        let server_limit_cols: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pragma_table_info('servers')
             WHERE name IN (
                'max_download_speed',
                'download_quota_enabled',
                'download_quota_limit_bytes',
                'download_quota_period',
                'download_quota_reset_time_minutes_local',
                'download_quota_weekly_reset_weekday',
                'download_quota_monthly_reset_day'
             )",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(server_limit_cols, 7);
        assert!(sqlite_table_exists(&pool, "server_download_usage").await);
        let usage_cascade: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pragma_foreign_key_list('server_download_usage')
             WHERE \"table\" = 'servers' AND \"from\" = 'server_id' AND on_delete = 'CASCADE'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(usage_cascade, 1);
    }

    // Status exists from the first script-output schema and never needs to
    // parse a result blob during upgrade.
    #[tokio::test]
    async fn sqlite_script_output_status_is_present_from_creation() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(52), true)
            .await
            .unwrap();

        for (seq, status) in [(1_i64, "succeeded"), (2, "timed_out")] {
            sqlx::query(
                "INSERT INTO script_outputs
                    (id, job_id, event, script, seq, raw_bytes, truncated, output, stored_bytes,
                     result_json, created_at, status)
                 VALUES (?, NULL, 'scan', 'scan.sh', ?, 0, 0, x'', 0, 'invalid JSON', 1, ?)",
            )
            .bind(format!("run-{seq}"))
            .bind(seq)
            .bind(status)
            .execute(&pool)
            .await
            .unwrap();
        }

        run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .unwrap();

        let statuses: Vec<(String, String)> =
            sqlx::query_as("SELECT id, status FROM script_outputs ORDER BY seq")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            statuses,
            [
                ("run-1".to_string(), "succeeded".to_string()),
                ("run-2".to_string(), "timed_out".to_string()),
            ]
        );
    }

    // The proven BODY pipelining depth is optional: a server that has never
    // been measured must read back as NULL, not as a depth nobody proved.
    #[tokio::test]
    async fn sqlite_v45_upgrade_adds_a_nullable_server_pipelining_depth() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();

        run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .unwrap();

        let (count, notnull): (i64, i64) = sqlx::query_as(
            "SELECT COUNT(*), COALESCE(MAX(\"notnull\"), 0) FROM pragma_table_info('servers')
             WHERE name = 'pipelining_depth'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(count, 1);
        assert_eq!(notnull, 0);

        sqlx::query(
            "INSERT INTO servers (id, host, port, tls, username, password, connections, active,
                                  supports_pipelining, priority, backfill, retention_days)
             VALUES (1, 'news.example.com', 563, 1, NULL, NULL, 8, 1, 1, 0, 0, 0)",
        )
        .execute(&pool)
        .await
        .unwrap();

        let depth: Option<i64> =
            sqlx::query_scalar("SELECT pipelining_depth FROM servers WHERE id = 1")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(depth, None);

        sqlx::query("UPDATE servers SET pipelining_depth = 8 WHERE id = 1")
            .execute(&pool)
            .await
            .unwrap();
        let depth: Option<i64> =
            sqlx::query_scalar("SELECT pipelining_depth FROM servers WHERE id = 1")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(depth, Some(8));
    }

    // A job that was active or finished before migration 74 keeps its row
    // when the engine column goes, active or finished.
    #[tokio::test]
    async fn sqlite_migration_74_drops_the_engine_column_and_keeps_jobs() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-graph-engine.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(73), true)
            .await
            .unwrap();
        assert_eq!(
            pragma_column_count(&pool, "active_jobs", &["engine"]).await,
            1
        );
        sqlx::query(
            "INSERT INTO active_jobs
                (job_id, nzb_hash, nzb_path, output_dir, status, error, created_at, category, metadata, engine)
             VALUES (101, ?, 'active.nzb', 'active-output', 'queued', NULL, 1, NULL, NULL, 'classic')",
        )
        .bind(vec![1_u8; 32])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO job_history
                (job_id, name, status, total_bytes, downloaded_bytes,
                 optional_recovery_bytes, optional_recovery_downloaded_bytes,
                 failed_bytes, health, created_at, completed_at, engine)
             VALUES (102, 'history', 'complete', 0, 0, 0, 0, 0, 1000, 1, 2, 'classic')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        assert_eq!(
            pragma_column_count(&pool, "active_jobs", &["engine"]).await,
            0
        );
        assert_eq!(
            pragma_column_count(&pool, "job_history", &["engine"]).await,
            0
        );
        let active: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM active_jobs WHERE job_id = 101")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(active, 1);
        let finished: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM job_history WHERE job_id = 102")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(finished, 1);
        pool.close().await;
    }

    // Migration 104 gives each torrent its saved peers and bans: an existing
    // torrent starts with none. They sit on its ledger row once the lean
    // resume migration moves them there, and in tables of their own from
    // 156.
    #[tokio::test]
    async fn sqlite_migration_85_gives_torrents_saved_peers_and_bans() {
        let columns = ["peers", "banned_peers"];
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let temp = tempfile::tempdir().unwrap();

        let fresh = open_test_pool(&temp.path().join("fresh.db")).await;
        replay_catalog_into_fresh_db(&fresh, &catalog, &payload, None, true)
            .await
            .unwrap();
        assert_eq!(pragma_column_count(&fresh, "torrents", &columns).await, 0);
        assert_eq!(
            pragma_column_count(&fresh, "torrent_counters", &columns).await,
            0
        );
        fresh.close().await;

        let db_path = temp.path().join("pre-torrent-peers.db");
        let pool = open_test_pool(&db_path).await;
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(101), true)
            .await
            .unwrap();
        assert_eq!(pragma_column_count(&pool, "torrents", &columns).await, 0);
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
             VALUES (7, ?, 'saved', 'magnet', 1, 'queued')",
        )
        .bind(vec![7_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let row: (String, i64, i64) = sqlx::query_as(
            "SELECT torrents.name,
                    (SELECT COUNT(*) FROM torrent_bans WHERE job_id = 7),
                    (SELECT COUNT(*) FROM torrent_saved_peers WHERE job_id = 7)
               FROM torrents JOIN torrent_counters USING (job_id) WHERE job_id = 7",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(row, ("saved".to_string(), 0, 0));
        pool.close().await;
    }

    // The lean resume migration keeps only what a torrent's next start
    // needs: the peers and bans move from the torrent's row to its ledger
    // row, a torrent with no ledger row gets one, and the columns nothing
    // reads back go.
    #[tokio::test]
    async fn sqlite_lean_resume_migration_moves_peers_to_the_ledger_row() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let gone_torrents = ["peers", "banned_peers", "private"];
        let gone_counters = [
            "checked_bytes",
            "last_announce_uploaded_bytes",
            "updated_at_ms",
        ];

        let fresh = open_test_pool(&temp.path().join("fresh.db")).await;
        replay_catalog_into_fresh_db(&fresh, &catalog, &payload, None, true)
            .await
            .unwrap();
        // Of the three, only the privacy is back, from 126, as a column the
        // add writes.
        assert_eq!(
            pragma_column_count(&fresh, "torrents", &gone_torrents).await,
            1
        );
        assert_eq!(
            pragma_column_count(&fresh, "torrent_counters", &gone_counters).await,
            0
        );
        assert_eq!(
            pragma_column_count(
                &fresh,
                "torrent_counters",
                &["failed_bytes", "redundant_bytes"]
            )
            .await,
            2
        );
        fresh.close().await;

        let db_path = temp.path().join("pre-lean-resume.db");
        let pool = open_test_pool(&db_path).await;
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(107), true)
            .await
            .unwrap();
        assert_eq!(
            pragma_column_count(&pool, "torrents", &gone_torrents).await,
            3
        );
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state,
                                   peers, banned_peers, private)
             VALUES (7, ?, 'ledger', 'magnet', 1, 'queued',
                     '[\"10.0.0.1:6881\"]', '[\"10.0.0.9\"]', 1),
                    (8, ?, 'bare', 'magnet', 2, 'queued', NULL, '[\"10.0.0.8\"]', 0)",
        )
        .bind(vec![7_u8; 20])
        .bind(vec![8_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO torrent_counters (job_id, uploaded_bytes, checked_bytes, updated_at_ms)
             VALUES (7, 42, 40, 5)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        assert_eq!(
            pragma_column_count(&pool, "torrents", &gone_torrents).await,
            1
        );
        assert_eq!(
            pragma_column_count(&pool, "torrent_counters", &gone_counters).await,
            0
        );
        // The ledger rows the migration made carry the lists on, as 156
        // moves them to tables of their own.
        let rows: Vec<(i64, i64)> =
            sqlx::query_as("SELECT job_id, uploaded_bytes FROM torrent_counters ORDER BY job_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(rows, [(7, 42), (8, 0)]);
        let bans: Vec<(i64, Vec<u8>, i64, i64)> =
            sqlx::query_as("SELECT job_id, addr, port, operator FROM torrent_bans ORDER BY job_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            bans,
            [(7, vec![10, 0, 0, 9], 0, 1), (8, vec![10, 0, 0, 8], 0, 1)]
        );
        let peers: Vec<(i64, Vec<u8>)> =
            sqlx::query_as("SELECT job_id, peers FROM torrent_saved_peers ORDER BY job_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        let mut one = vec![1, 0, 4, 10, 0, 0, 1];
        one.extend([0; 12]);
        one.extend(6881_u16.to_be_bytes());
        assert_eq!(peers, [(7, one)]);
        // The ledger keeps the wasted bytes, from none for every torrent.
        let wasted: Vec<(i64, i64, i64)> = sqlx::query_as(
            "SELECT job_id, failed_bytes, redundant_bytes
               FROM torrent_counters ORDER BY job_id",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(wasted, [(7, 0, 0), (8, 0, 0)]);
        pool.close().await;
    }

    // Migration 105 keeps the hosts the torrents already announce to, each once
    // and as a rule matches it.
    #[tokio::test]
    async fn sqlite_migration_86_fills_tracker_hosts_from_the_torrents() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-tracker-hosts.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(104), true)
            .await
            .unwrap();
        for (job_id, hash) in [(7_i64, 7_u8), (8, 8)] {
            sqlx::query(
                "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
                 VALUES (?, ?, 'hosts', 'magnet', 1, 'queued')",
            )
            .bind(job_id)
            .bind(vec![hash; 20])
            .execute(&pool)
            .await
            .unwrap();
        }
        sqlx::query(
            "INSERT INTO torrent_trackers (job_id, tier, url)
             VALUES (7, 0, 'https://Tracker.Invalid./k1/announce'),
                    (7, 1, 'udp://tracker.invalid:6969'),
                    (8, 0, 'udp://Bücher.invalid:80'),
                    (8, 1, 'not a url')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let hosts: Vec<String> = sqlx::query_scalar("SELECT host FROM tracker_hosts ORDER BY host")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(hosts, ["tracker.invalid", "xn--bcher-kva.invalid"]);
        pool.close().await;
    }

    // Migration 120 lets a torrent list read its page in the order the
    // torrents were added: the existing torrents stay, the two ordered
    // indexes exist, the category-only index they cover is gone, and a page
    // of every torrent or of one category walks an index instead of sorting.
    #[tokio::test]
    async fn sqlite_migration_120_orders_the_torrent_list_by_an_index() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-list-order.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(119), true)
            .await
            .unwrap();
        for (job_id, category) in [(7_i64, Some(3_i64)), (8, None), (9, Some(3)), (10, Some(4))] {
            sqlx::query(
                "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state, category_id)
                 VALUES (?, ?, 'order', 'magnet', ?, 'queued', ?)",
            )
            .bind(job_id)
            .bind(vec![job_id as u8; 20])
            .bind(100 - job_id)
            .bind(category)
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT name FROM sqlite_master
             WHERE type = 'index' AND tbl_name = 'torrents' AND name LIKE 'idx_torrents_%'
             ORDER BY name",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            indexes,
            [
                "idx_torrents_added",
                "idx_torrents_category_added",
                "idx_torrents_category_private_added",
                "idx_torrents_files_dir",
                "idx_torrents_move_to",
                "idx_torrents_private_added",
                "idx_torrents_retiring",
                "idx_torrents_save_path",
                "idx_torrents_storage_dir",
                "idx_torrents_title_key",
                "idx_torrents_title_key_bare",
                "idx_torrents_title_key_bare_unfinished",
                "idx_torrents_title_key_unfinished",
                "idx_torrents_total_length"
            ]
        );
        let page: Vec<i64> = sqlx::query_scalar(
            "SELECT job_id FROM torrents ORDER BY added_at_ms, job_id LIMIT 10 OFFSET 0",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(page, [10, 9, 8, 7]);
        for (query, index) in [
            (
                "SELECT job_id FROM torrents ORDER BY added_at_ms, job_id LIMIT 10 OFFSET 0",
                "idx_torrents_added",
            ),
            (
                "SELECT job_id FROM torrents WHERE category_id IN (3)
                 ORDER BY added_at_ms, job_id LIMIT 10 OFFSET 0",
                "idx_torrents_category_added",
            ),
        ] {
            let plan = explain(&pool, query).await;
            assert!(
                plan.iter().any(|step| step.contains(index)),
                "{query}: {plan:?}"
            );
            assert!(
                !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                "{query}: {plan:?}"
            );
        }

        // The list's own statements for two categories and more, with and
        // without the torrents in none: each category walks its index in
        // the order of adding, and the compound merges them unsorted, to the
        // rows `IN` keeps, in the same order.
        use crate::persistence::sql_runtime::{SqlArg, SqlEngine};
        use crate::torrents::queries::{CategoryIds, TorrentListFilter, list_statements};
        for (ids, none, kept) in [
            (vec![3, 4], false, vec![10, 9, 7]),
            (vec![3, 4, 5], false, vec![10, 9, 7]),
            (vec![4, 3], true, vec![10, 9, 8, 7]),
            (vec![3], true, vec![9, 8, 7]),
        ] {
            let filter = TorrentListFilter {
                categories: Some(CategoryIds {
                    ids: ids.clone(),
                    none,
                    known: vec![3, 4, 5],
                    ..CategoryIds::default()
                }),
                hashes: None,
                private: None,
            };
            let statements = list_statements(SqlEngine::Sqlite, &filter, 0, Some(10));
            assert_eq!(statements.len(), 1);
            let (sql, args) = &statements[0];
            let sql = sql.replace("{}", "?");
            let bind = |query: &str| {
                let mut statement = sqlx::query(sqlx::AssertSqlSafe(query.to_owned()));
                for arg in args {
                    let SqlArg::I64(value) = arg else {
                        panic!("a category list binds integers")
                    };
                    statement = statement.bind(*value);
                }
                statement
            };
            let plan: Vec<String> = {
                use sqlx::Row;
                bind(&format!("EXPLAIN QUERY PLAN {sql}"))
                    .fetch_all(&pool)
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| row.get::<String, _>("detail"))
                    .collect()
            };
            assert!(
                plan.iter()
                    .filter(|step| step.contains("idx_torrents_category_added"))
                    .count()
                    >= ids.len(),
                "{sql}: {plan:?}"
            );
            assert!(
                !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                "{sql}: {plan:?}"
            );
            let rows: Vec<i64> = {
                use sqlx::Row;
                bind(&sql)
                    .fetch_all(&pool)
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| row.get::<i64, _>("job_id"))
                    .collect()
            };
            assert_eq!(rows, kept, "{ids:?}, none {none}");
        }
        pool.close().await;
    }

    // Migration 126 keeps a torrent's privacy in the table: each torrent
    // kept before it takes the privacy its metainfo reads as, a page of rows
    // at a time across more than one page, a magnet with none and a
    // metainfo that does not read stay public, and the list's own
    // statements for a privacy, alone or in a category, walk the privacy's
    // indexes in the order of adding, unsorted.
    #[tokio::test]
    async fn sqlite_migration_126_fills_each_torrents_privacy_from_its_metainfo() {
        use crate::persistence::sql_runtime::{SqlArg, SqlEngine};
        use crate::schema_migrations::torrent_private_v126::tiny_metainfo;
        use crate::torrents::queries::{
            CategoryIds, TorrentListFilter, count_statements, list_statements,
        };
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-list-private.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(125), true)
            .await
            .unwrap();
        // 200 torrents, more than three pages of the step's 64: by job id,
        // private, public, a magnet with no metainfo, and one whose
        // metainfo does not read.
        let kind = |job_id: i64| job_id % 4;
        for job_id in 1..=200_i64 {
            let metainfo = match kind(job_id) {
                0 => Some(tiny_metainfo(&format!("t{job_id}"), true)),
                1 => Some(tiny_metainfo(&format!("t{job_id}"), false)),
                2 => None,
                _ => Some(b"not bencode".to_vec()),
            };
            sqlx::query(
                "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state,
                                       category_id, metainfo)
                 VALUES (?, ?, 'privacy', 'magnet', ?, 'queued', ?, ?)",
            )
            .bind(job_id)
            .bind(job_id.to_be_bytes().repeat(3)[..20].to_vec())
            .bind(1000 - job_id / 2)
            .bind((job_id % 3 == 0).then_some(3_i64))
            .bind(metainfo)
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let private: Vec<i64> =
            sqlx::query_scalar("SELECT job_id FROM torrents WHERE private = 1 ORDER BY job_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            private,
            (1..=200)
                .filter(|job_id| kind(*job_id) == 0)
                .collect::<Vec<_>>()
        );
        let public: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrents WHERE private = 0")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(public, 150);

        let bind_all = |query: String, args: &[SqlArg]| {
            let mut statement = sqlx::query(sqlx::AssertSqlSafe(query));
            for arg in args {
                statement = match arg {
                    SqlArg::I64(value) => statement.bind(*value),
                    SqlArg::Bool(value) => statement.bind(*value),
                    other => panic!("a privacy list binds no {other:?}"),
                };
            }
            statement
        };
        for (categories, index) in [
            (None, "idx_torrents_private_added"),
            (
                Some(CategoryIds {
                    ids: vec![3],
                    none: false,
                    known: vec![3, 4],
                    ..CategoryIds::default()
                }),
                "idx_torrents_category_private_added",
            ),
            (
                Some(CategoryIds {
                    ids: vec![3],
                    none: true,
                    known: vec![3, 4],
                    ..CategoryIds::default()
                }),
                "idx_torrents_category_private_added",
            ),
        ] {
            for private in [true, false] {
                let filter = TorrentListFilter {
                    categories: categories.clone(),
                    hashes: None,
                    private: Some(private),
                };
                let statements = list_statements(SqlEngine::Sqlite, &filter, 5, Some(20));
                assert_eq!(statements.len(), 1);
                let (sql, args) = &statements[0];
                let sql = sql.replace("{}", "?");
                let plan: Vec<String> = {
                    use sqlx::Row;
                    bind_all(format!("EXPLAIN QUERY PLAN {sql}"), args)
                        .fetch_all(&pool)
                        .await
                        .unwrap()
                        .iter()
                        .map(|row| row.get::<String, _>("detail"))
                        .collect()
                };
                assert!(
                    plan.iter().any(|step| step.contains(index)),
                    "{sql}: {plan:?}"
                );
                assert!(
                    !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                    "{sql}: {plan:?}"
                );
                assert!(
                    !plan
                        .iter()
                        .any(|step| step.starts_with("SCAN torrents") && !step.contains("INDEX")),
                    "{sql}: {plan:?}"
                );
                // The page is the one `ORDER BY` over the privacy gives.
                let rows: Vec<i64> = {
                    use sqlx::Row;
                    bind_all(sql.clone(), args)
                        .fetch_all(&pool)
                        .await
                        .unwrap()
                        .iter()
                        .map(|row| row.get::<i64, _>("job_id"))
                        .collect()
                };
                let in_category = |category: Option<i64>| match &categories {
                    None => true,
                    Some(categories) => {
                        category.is_some_and(|id| categories.ids.contains(&(id as u32)))
                            || (categories.none
                                && category
                                    .is_none_or(|id| !categories.known.contains(&(id as u32))))
                    }
                };
                let every: Vec<(i64, i64, Option<i64>)> = sqlx::query_as(
                    "SELECT added_at_ms, job_id, category_id FROM torrents
                      WHERE private = ? ORDER BY added_at_ms, job_id",
                )
                .bind(private)
                .fetch_all(&pool)
                .await
                .unwrap();
                let kept: Vec<i64> = every
                    .iter()
                    .filter(|(_, _, category)| in_category(*category))
                    .map(|(_, job_id, _)| *job_id)
                    .collect();
                assert_eq!(
                    rows,
                    kept.iter().skip(5).take(20).copied().collect::<Vec<_>>(),
                    "{categories:?}, private {private}"
                );
                for (sql, args) in count_statements(SqlEngine::Sqlite, &filter) {
                    let sql = sql.replace("{}", "?");
                    let plan: Vec<String> = {
                        use sqlx::Row;
                        bind_all(format!("EXPLAIN QUERY PLAN {sql}"), &args)
                            .fetch_all(&pool)
                            .await
                            .unwrap()
                            .iter()
                            .map(|row| row.get::<String, _>("detail"))
                            .collect()
                    };
                    assert!(
                        !plan.iter().any(
                            |step| step.starts_with("SCAN torrents") && !step.contains("INDEX")
                        ),
                        "{sql}: {plan:?}"
                    );
                }
            }
        }
        pool.close().await;
    }

    // Migration 140 moves each torrent's metainfo and placed files out of its
    // row, across more than one page of the step's 64 rows: a metainfo is
    // copied byte for byte and a torrent with none takes no row, each placed
    // file keeps its index in the list as its place, a name listed twice
    // keeps its first, a list that does not read leaves none, and both
    // columns are gone from the row.
    #[tokio::test]
    async fn sqlite_migration_140_moves_metainfo_and_placed_files_to_their_tables() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-torrent-blobs.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(139), true)
            .await
            .unwrap();
        // By job id: a metainfo and two placed files, no metainfo and no
        // list, a list naming a file twice, and a list that does not read.
        let kind = |job_id: i64| job_id % 4;
        let metainfo =
            |job_id: i64| (kind(job_id) != 1).then(|| vec![job_id as u8; 3 + job_id as usize]);
        let outputs = |job_id: i64| match kind(job_id) {
            0 => Some(format!(r#"["{job_id}.mkv","subs/{job_id}.srt"]"#)),
            1 => None,
            2 => Some(r#"["a.mkv","b.srt","a.mkv","c.nfo"]"#.to_owned()),
            _ => Some("not a list".to_owned()),
        };
        for job_id in 1..=150_i64 {
            sqlx::query(
                "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state,
                                       metainfo, outputs)
                 VALUES (?, ?, 'moved', 'metainfo', ?, 'queued', ?, ?)",
            )
            .bind(job_id)
            .bind(job_id.to_be_bytes().repeat(3)[..20].to_vec())
            .bind(job_id)
            .bind(metainfo(job_id))
            .bind(outputs(job_id))
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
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
        assert_eq!(
            pragma_column_count(&pool, "torrents", &["metainfo", "outputs"]).await,
            0
        );
        let kept: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrents")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(kept, 150);
        pool.close().await;
    }

    // Migration 157 moves every queued job's and torrent's attributes to rows
    // of their own, over more than a page of jobs: each list reads back as
    // it was, duplicates, order and a record of full file names kept, one
    // past the attribute bounds whole, one with elements that are not pairs
    // as its pairs, and one that is null or not a list as none. Both columns
    // and the queue's password index go.
    #[tokio::test]
    async fn sqlite_migration_157_moves_attributes_to_their_rows() {
        use weaver_server_base::ingest::metadata::FULL_FILE_NAMES_METADATA_KEY;
        use weaver_server_jobs::jobs::attribute_store::StoredAttributes;
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-job-attributes.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(156), true)
            .await
            .unwrap();
        let pair = |key: &str, value: String| (key.to_owned(), value);
        let record = r#"[{"name":"a.mkv","full_name":"A long name.mkv"},{"name":"b.nfo","full_name":"B.nfo"}]"#;
        // By job id: duplicates in order, none, a record of full file names
        // between two pairs, a list that does not read, a list past every
        // bound, and a record written otherwise, an ordinary pair.
        let stored = |job_id: i64| -> Option<String> {
            let list = match job_id % 6 {
                0 => vec![
                    pair("drone", format!("{job_id}")),
                    pair("Drone", "b".into()),
                    pair("drone", format!("{job_id}")),
                ],
                1 => return None,
                2 => vec![
                    pair("x", "1".into()),
                    pair(FULL_FILE_NAMES_METADATA_KEY, record.into()),
                    pair("__weaver_validated_archive_password", "sealed".into()),
                ],
                3 if job_id % 12 == 3 => return Some("not a list".to_owned()),
                3 => return Some(r#"[["a","1"],["broken"],7,["b","2"]]"#.to_owned()),
                4 => (0..300)
                    .map(|index| pair(&"k".repeat(300), format!("{index}")))
                    .collect(),
                _ => vec![pair(FULL_FILE_NAMES_METADATA_KEY, format!(" {record}"))],
            };
            Some(weaver_json::to_string(&list).unwrap())
        };
        // A list's key and value pairs, any other element passed over.
        let expected = |job_id: i64| -> Vec<(String, String)> {
            match job_id % 12 {
                3 => Vec::new(),
                9 => vec![pair("a", "1".into()), pair("b", "2".into())],
                _ => stored(job_id)
                    .and_then(|text| weaver_json::from_str(&text).ok())
                    .unwrap_or_default(),
            }
        };
        const QUEUED: i64 = 300;
        for job_id in 1..=QUEUED {
            sqlx::query(
                "INSERT INTO active_jobs (job_id, nzb_hash, nzb_path, output_dir, status,
                     download_state, post_state, run_state, created_at, metadata)
                 VALUES (?, zeroblob(32), 'job.nzb', 'out', 'queued', 'queued', 'idle',
                         'active', 1, ?)",
            )
            .bind(job_id)
            .bind(stored(job_id))
            .execute(&pool)
            .await
            .unwrap();
        }
        for job_id in QUEUED + 1..=QUEUED + 12 {
            sqlx::query(
                "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state,
                                       metadata)
                 VALUES (?, ?, 'moved', 'metainfo', ?, 'queued', ?)",
            )
            .bind(job_id)
            .bind(job_id.to_be_bytes().repeat(3)[..20].to_vec())
            .bind(job_id)
            .bind(stored(job_id))
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let rows: Vec<(i64, i64, String, String)> = sqlx::query_as(
            "SELECT job_id, position, key, value FROM job_attributes ORDER BY job_id, position",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let names: Vec<(i64, i64, String, String)> = sqlx::query_as(
            "SELECT job_id, position, name, full_name FROM job_full_file_names \
             ORDER BY job_id, position",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        for job_id in 1..=QUEUED + 12 {
            let held = StoredAttributes {
                rows: rows
                    .iter()
                    .filter(|row| row.0 == job_id)
                    .map(|(_, position, key, value)| (*position, key.clone(), value.clone()))
                    .collect(),
                names: names
                    .iter()
                    .filter(|row| row.0 == job_id)
                    .map(|(_, position, name, full_name)| {
                        (
                            *position,
                            weaver_server_base::ingest::metadata::FullFileName {
                                name: name.clone(),
                                full_name: full_name.clone(),
                            },
                        )
                    })
                    .collect(),
            };
            if job_id % 6 == 2 {
                assert_eq!(held.names.len(), 2, "{job_id}");
                assert_eq!(held.rows.len(), 2, "{job_id}");
            }
            assert_eq!(held.list(), expected(job_id), "{job_id}");
        }
        for table in ["active_jobs", "torrents"] {
            assert_eq!(pragma_column_count(&pool, table, &["metadata"]).await, 0);
        }
        let index: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master \
             WHERE name = 'idx_active_jobs_validated_archive_password'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(index, 0);
        pool.close().await;
    }

    // Migration 158 moves each feed's and rule's attribute list to rows of
    // its own, over more than a page of feeds: each list reads back as it
    // was, duplicates and order kept, one past the attribute bounds whole,
    // one with elements that are not pairs as its pairs, and one that is null
    // or not a list as none. Both columns go, and a
    // feed's removal takes its rows and its rules' rows with it.
    #[tokio::test]
    async fn sqlite_migration_158_moves_rss_attributes_to_their_rows() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-rss-attributes.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(157), true)
            .await
            .unwrap();
        let pair = |key: &str, value: String| (key.to_owned(), value);
        let stored = |id: i64| -> Option<String> {
            let list = match id % 5 {
                0 => vec![
                    pair("drone", format!("{id}")),
                    pair("Drone", "b".into()),
                    pair("drone", format!("{id}")),
                ],
                1 => return None,
                2 => return Some(r#"[["a","1"],["broken"],{"k":"v"},["b","2"]]"#.to_owned()),
                3 => (0..300)
                    .map(|index| pair(&"k".repeat(300), format!("{index}")))
                    .collect(),
                _ => return Some("not a list".to_owned()),
            };
            Some(weaver_json::to_string(&list).unwrap())
        };
        // A list's key and value pairs, any other element passed over.
        let expected = |id: i64| -> Vec<(String, String)> {
            if id % 5 == 2 {
                return vec![pair("a", "1".into()), pair("b", "2".into())];
            }
            stored(id)
                .and_then(|text| weaver_json::from_str(&text).ok())
                .unwrap_or_default()
        };
        const FEEDS: i64 = 300;
        for id in 1..=FEEDS {
            sqlx::query(
                "INSERT INTO rss_feeds (id, name, url, default_metadata) VALUES (?, 'f', 'u', ?)",
            )
            .bind(id)
            .bind(stored(id))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO rss_rules (id, feed_id, sort_order, action, metadata)
                 VALUES (?, ?, 0, 'accept', ?)",
            )
            .bind(id)
            .bind(id)
            .bind(stored(id + 2))
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        for (table, owner, shift) in [
            ("rss_feed_attributes", "feed_id", 0),
            ("rss_rule_attributes", "rule_id", 2),
        ] {
            let rows: Vec<(i64, i64, String, String)> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT {owner}, position, key, value FROM {table} ORDER BY {owner}, position"
            )))
            .fetch_all(&pool)
            .await
            .unwrap();
            for id in 1..=FEEDS {
                let held: Vec<(i64, String, String)> = rows
                    .iter()
                    .filter(|row| row.0 == id)
                    .map(|(_, position, key, value)| (*position, key.clone(), value.clone()))
                    .collect();
                assert!(
                    held.iter()
                        .enumerate()
                        .all(|(index, row)| row.0 == index as i64),
                    "{table} {id}"
                );
                let list: Vec<(String, String)> = held
                    .into_iter()
                    .map(|(_, key, value)| (key, value))
                    .collect();
                assert_eq!(list, expected(id + shift), "{table} {id}");
            }
        }
        assert_eq!(
            pragma_column_count(&pool, "rss_feeds", &["default_metadata"]).await,
            0
        );
        assert_eq!(
            pragma_column_count(&pool, "rss_rules", &["metadata"]).await,
            0
        );

        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&pool)
            .await
            .unwrap();
        // Feed 3 holds 300 rows and its rule 3 holds three.
        sqlx::query("DELETE FROM rss_feeds WHERE id = 3")
            .execute(&pool)
            .await
            .unwrap();
        for (table, owner) in [
            ("rss_feed_attributes", "feed_id"),
            ("rss_rule_attributes", "rule_id"),
        ] {
            let left: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
                "SELECT COUNT(*) FROM {table} WHERE {owner} = 3"
            )))
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(left, 0, "{table}");
        }
        pool.close().await;
    }

    // Migration 158's pages stop at 16 MiB of lists: two lists that fill the
    // bound exactly share a page, one past it starts the next, a list larger
    // than the bound is a page alone, and the feeds after each cut still
    // move. Every list reads back whole.
    #[tokio::test]
    async fn sqlite_migration_158_moves_lists_across_its_byte_bound() {
        const MIB: usize = 1024 * 1024;
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("rss-page-bound.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(157), true)
            .await
            .unwrap();
        // `[["k","…"]]` is ten bytes beside its value.
        let list = |bytes: usize| -> String {
            let text = weaver_json::to_string(&vec![("k", "v".repeat(bytes - 10))]).unwrap();
            assert_eq!(text.len(), bytes);
            text
        };
        let sizes = [
            8 * MIB,
            8 * MIB,
            8 * MIB + 1,
            16 * MIB + 1,
            16,
            16 * MIB,
            16,
        ];
        for (index, size) in sizes.iter().enumerate() {
            sqlx::query(
                "INSERT INTO rss_feeds (id, name, url, default_metadata) VALUES (?, 'f', 'u', ?)",
            )
            .bind(index as i64 + 1)
            .bind(list(*size))
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let rows: Vec<(i64, i64, String, i64)> = sqlx::query_as(
            "SELECT feed_id, position, key, CAST(length(value) AS INTEGER) \
               FROM rss_feed_attributes ORDER BY feed_id, position",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let expected: Vec<(i64, i64, String, i64)> = sizes
            .iter()
            .enumerate()
            .map(|(index, size)| (index as i64 + 1, 0, "k".to_owned(), *size as i64 - 10))
            .collect();
        assert_eq!(rows, expected);
        pool.close().await;
    }

    // Migration 159 moves each finished job's attribute list to rows of its
    // own, over more than a page of jobs and after a run cut short one page
    // in: every pair at its index, duplicates and order kept, each marked
    // public as the History filters judge it, and a list that is null or does
    // not read as none. The column and the old table go, the filters find
    // exactly the jobs the old table found, through their indexes, and a
    // job's removal takes its rows.
    #[tokio::test]
    async fn sqlite_migration_159_moves_history_attributes_to_their_rows() {
        use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlEngine};
        use weaver_server_history::history::model::{
            HistoryFilter, HistoryMetadataEquals, HistoryOrder, HistoryOrderKey,
        };
        use weaver_server_history::history::queries::{
            append_history_from_clause, append_history_pagination,
            append_history_row_filter_predicates, history_list_order_sql, history_order_sql,
        };
        use weaver_server_jobs::jobs::attributes::is_public_history_attribute_key;
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-history-attributes.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(158), true)
            .await
            .unwrap();
        let pair = |key: &str, value: String| (key.to_owned(), value);
        let stored = |id: i64| -> Option<String> {
            let list = match id % 6 {
                0 => vec![
                    pair("drone", format!("{}", id % 4)),
                    pair("Drone", "b".into()),
                    pair("drone", format!("{}", id % 4)),
                    pair("__weaver_diagnostic_source_job_id", "1".into()),
                    pair("weaver.full_file_names", "[]".into()),
                    pair("*scryer_title_id", format!("t{}", id % 3)),
                ],
                1 => return None,
                2 => return Some(r#"[["a","1"],["broken"],["b","2"],["a","1"]]"#.to_owned()),
                3 => (0..300)
                    .map(|index| pair(&"k".repeat(300), format!("{}", index % 7)))
                    .collect(),
                4 => return Some("not a list".to_owned()),
                _ => vec![
                    pair("rss.item_url", format!("https://feed.invalid/{id}")),
                    pair("*scryer_title_id", format!("t{}", id % 3)),
                    pair("drone", "x".into()),
                ],
            };
            Some(weaver_json::to_string(&list).unwrap())
        };
        // A list's key and value pairs, any other element passed over.
        let expected = |id: i64| -> Vec<(String, String)> {
            if id % 6 == 2 {
                return vec![
                    pair("a", "1".into()),
                    pair("b", "2".into()),
                    pair("a", "1".into()),
                ];
            }
            stored(id)
                .and_then(|text| weaver_json::from_str(&text).ok())
                .unwrap_or_default()
        };
        const JOBS: i64 = 300;
        for id in 1..=JOBS {
            let completed_at = 1_000 + (id * 7) % 50;
            sqlx::query(
                "INSERT INTO job_history
                    (job_id, name, status, total_bytes, downloaded_bytes,
                     optional_recovery_bytes, optional_recovery_downloaded_bytes,
                     failed_bytes, health, created_at, completed_at, metadata,
                     category)
                 VALUES (?, 'history', 'complete', 1, 1, 0, 0, 0, 1000, 10, ?, ?, ?)",
            )
            .bind(id)
            .bind(completed_at)
            .bind(stored(id))
            .bind(if id % 4 < 2 { "tv" } else { "movies" })
            .execute(&pool)
            .await
            .unwrap();
            // The old table, as its writer kept it: public pairs once each.
            let public: std::collections::BTreeSet<(String, String)> = expected(id)
                .into_iter()
                .filter(|(key, _)| is_public_history_attribute_key(key))
                .collect();
            for (key, value) in public {
                sqlx::query(
                    "INSERT INTO job_history_attributes (job_id, key, value, completed_at)
                     VALUES (?, ?, ?, ?)",
                )
                .bind(id)
                .bind(key)
                .bind(value)
                .bind(completed_at)
                .execute(&pool)
                .await
                .unwrap();
            }
        }

        let order = history_order_sql(HistoryFilter::default().order, SqlEngine::Sqlite);
        let quoted = |text: &str| format!("'{}'", text.replace('\'', "''"));
        // Each filter: a pair, a key, and a category beside them. Jobs of
        // kind 0 and 2 hold a public pair twice, and many jobs share a
        // finish time.
        type Filter<'a> = (Option<(&'a str, &'a str)>, Option<&'a str>, Option<&'a str>);
        let filters: Vec<Filter> = vec![
            (Some(("drone", "0")), None, None),
            (Some(("drone", "x")), None, None),
            (Some(("Drone", "b")), None, None),
            (Some(("a", "1")), None, None),
            (Some(("*scryer_title_id", "t2")), Some("drone"), None),
            (Some(("*scryer_title_id", "t0")), Some("Drone"), None),
            (Some(("*scryer_title_id", "t2")), Some("Drone"), None),
            (Some(("rss.item_url", "https://feed.invalid/5")), None, None),
            (None, Some("drone"), None),
            (None, Some("b"), None),
            (None, Some("*scryer_title_id"), None),
            (None, Some("__weaver_diagnostic_source_job_id"), None),
            (None, Some("weaver.full_file_names"), None),
            (None, Some("k"), None),
            (Some(("drone", "x")), None, Some("tv")),
            (Some(("a", "1")), None, Some("movies")),
            (Some(("*scryer_title_id", "t2")), Some("drone"), Some("tv")),
            (None, Some("drone"), Some("movies")),
            (None, Some("a"), Some("tv")),
        ];
        // The filters' SQL before this migration, over the old table.
        let old_sql = |(equals, has, category): Filter| -> String {
            let category = category
                .map(|category| format!(" AND h.category = {}", quoted(category)))
                .unwrap_or_default();
            match (equals, has) {
                (Some((key, value)), has) => {
                    let mut sql = format!(
                        "SELECT h.job_id FROM job_history_attributes a
                           JOIN job_history h ON h.job_id = a.job_id
                          WHERE a.key = {} AND a.value = {}",
                        quoted(key),
                        quoted(value)
                    );
                    if let Some(has) = has.filter(|has| *has != key) {
                        sql.push_str(&format!(
                            " AND EXISTS (SELECT 1 FROM job_history_attributes ak
                                           WHERE ak.job_id = h.job_id AND ak.key = {})",
                            quoted(has)
                        ));
                    }
                    format!("{sql}{category}{order}")
                }
                (None, Some(key)) => format!(
                    "SELECT h.job_id FROM (SELECT DISTINCT job_id FROM job_history_attributes
                                            WHERE key = {}) a
                       JOIN job_history h ON h.job_id = a.job_id WHERE 1=1{category}{order}",
                    quoted(key)
                ),
                (None, None) => unreachable!(),
            }
        };
        let ids = |rows: Vec<(i64,)>| rows.into_iter().map(|(id,)| id).collect::<Vec<_>>();
        let mut before = Vec::new();
        for filter in &filters {
            let rows: Vec<(i64,)> = sqlx::query_as(AssertSqlSafe(old_sql(*filter)))
                .fetch_all(&pool)
                .await
                .unwrap();
            before.push(ids(rows));
        }
        assert_eq!(
            before.iter().map(Vec::len).collect::<Vec<_>>(),
            [
                25, 50, 50, 50, 50, 50, 0, 0, 100, 50, 100, 0, 0, 0, 25, 25, 25, 50, 25
            ],
            "found by each filter"
        );

        // A run cut short after its first page, committed.
        {
            let mut conn = pool.acquire().await.unwrap();
            let mut sql = SqlConn::Sqlite(&mut conn);
            let after = history_attributes_v159::prepare(&mut sql).await.unwrap();
            assert_eq!(after, i64::MIN);
            let last = history_attributes_v159::move_page(&mut sql, after)
                .await
                .unwrap();
            assert_eq!(last, Some(history_attributes_v159::PAGE_ROWS));
        }
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let rows: Vec<(i64, i64, String, String, i64, i64)> = sqlx::query_as(
            "SELECT job_id, position, key, value, public, completed_at \
               FROM job_history_attributes ORDER BY job_id, position",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        for id in 1..=JOBS {
            let held: Vec<&(i64, i64, String, String, i64, i64)> =
                rows.iter().filter(|row| row.0 == id).collect();
            assert!(
                held.iter()
                    .enumerate()
                    .all(|(index, row)| row.1 == index as i64
                        && row.5 == 1_000 + (id * 7) % 50
                        && row.4 == i64::from(is_public_history_attribute_key(&row.2))),
                "{id}"
            );
            let list: Vec<(String, String)> = held
                .iter()
                .map(|row| (row.2.clone(), row.3.clone()))
                .collect();
            assert_eq!(list, expected(id), "{id}");
        }
        let private: Vec<(String, i64)> = sqlx::query_as(
            "SELECT DISTINCT key, public FROM job_history_attributes \
              WHERE key IN ('__weaver_diagnostic_source_job_id', 'weaver.full_file_names', \
                            'rss.item_url') ORDER BY key",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            private,
            vec![
                ("__weaver_diagnostic_source_job_id".to_owned(), 0),
                ("rss.item_url".to_owned(), 0),
                ("weaver.full_file_names".to_owned(), 0),
            ]
        );
        assert_eq!(
            pragma_column_count(&pool, "job_history", &["metadata"]).await,
            0
        );
        let names: Vec<(String,)> = sqlx::query_as(
            "SELECT name FROM sqlite_master \
              WHERE name LIKE '%job_history_attributes%' OR name LIKE '%validated_archive%' \
              ORDER BY name",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        let names: Vec<String> = names.into_iter().map(|(name,)| name).collect();
        assert_eq!(
            names,
            [
                "idx_job_history_attributes_job_key_position",
                "idx_job_history_attributes_job_key_value_position",
                "idx_job_history_attributes_key_completed_job",
                "idx_job_history_attributes_key_value_completed_job",
                "idx_job_history_attributes_validated_archive_password",
                "job_history_attributes",
                "sqlite_autoindex_job_history_attributes_1",
            ]
        );

        // The filters as the History list now runs them.
        let new_filter = |(equals, has, category): Filter,
                          limit: Option<u32>,
                          offset: Option<u32>,
                          order: HistoryOrder| HistoryFilter {
            metadata_equals: equals.map(|(key, value)| HistoryMetadataEquals {
                key: key.to_owned(),
                value: value.to_owned(),
            }),
            metadata_has_key: has.map(str::to_owned),
            category: category.map(str::to_owned),
            statuses: Some(vec![crate::jobs::model::HistoryStatus::Complete]),
            limit,
            offset,
            order,
            ..HistoryFilter::default()
        };
        let new_sql = |filter: HistoryFilter| {
            let mut sql = String::from("SELECT h.job_id FROM ");
            let mut args = Vec::new();
            append_history_from_clause(&mut sql, &mut args, &filter);
            append_history_row_filter_predicates(&mut sql, &mut args, &filter, SqlEngine::Sqlite);
            sql.push_str(&history_list_order_sql(&filter, SqlEngine::Sqlite));
            append_history_pagination(&mut sql, &mut args, &filter);
            for arg in args {
                let literal = match arg {
                    SqlArg::Text(text) => quoted(&text),
                    SqlArg::I64(value) => value.to_string(),
                    other => panic!("{other:?}"),
                };
                sql = sql.replacen("{}", &literal, 1);
            }
            sql
        };
        let newest = HistoryOrder::default();
        let oldest = HistoryOrder {
            descending: false,
            ..newest
        };
        let by_name = HistoryOrder {
            key: HistoryOrderKey::Name,
            ..newest
        };
        let fetch = |sql: String| {
            let pool = pool.clone();
            async move {
                let rows: Vec<(i64,)> = sqlx::query_as(AssertSqlSafe(sql))
                    .fetch_all(&pool)
                    .await
                    .unwrap();
                ids(rows)
            }
        };
        for (filter, found) in filters.iter().zip(&before) {
            // The whole list, then pages of 7 that cut through jobs sharing
            // a finish time: each the old list's slice.
            assert_eq!(
                &fetch(new_sql(new_filter(*filter, None, None, newest))).await,
                found,
                "{filter:?}"
            );
            for offset in (0..found.len() + 7).step_by(7) {
                let page = fetch(new_sql(new_filter(
                    *filter,
                    Some(7),
                    Some(offset as u32),
                    newest,
                )))
                .await;
                let end = (offset + 7).min(found.len());
                assert_eq!(page, found[offset.min(end)..end], "{filter:?} at {offset}");
            }
            // Oldest first is the old list's reverse: the order is total.
            let mut reversed = found.clone();
            reversed.reverse();
            assert_eq!(
                fetch(new_sql(new_filter(*filter, None, None, oldest))).await,
                reversed,
                "{filter:?}"
            );
            // Another order holds the same jobs.
            let mut named = fetch(new_sql(new_filter(*filter, None, None, by_name))).await;
            named.sort_unstable();
            let mut sorted = found.clone();
            sorted.sort_unstable();
            assert_eq!(named, sorted, "{filter:?}");
        }

        // A page of either filter comes off its partial index in the
        // index's own order, a job's later copies of the pair passed over by
        // the job's key and the job read by its own: no sort, no table scan,
        // with or without the other filters.
        for (filter, index) in [
            (
                (Some(("drone", "0")), None, None),
                "idx_job_history_attributes_key_value_completed_job",
            ),
            (
                (Some(("drone", "x")), Some("*scryer_title_id"), Some("tv")),
                "idx_job_history_attributes_key_value_completed_job",
            ),
            (
                (None, Some("drone"), None),
                "idx_job_history_attributes_key_completed_job",
            ),
            (
                (None, Some("drone"), Some("movies")),
                "idx_job_history_attributes_key_completed_job",
            ),
        ] {
            for order in [newest, oldest] {
                let statement = new_sql(new_filter(filter, Some(50), Some(7), order));
                let plan = explain(&pool, &statement).await;
                eprintln!("plan {filter:?} {order:?}: {plan:?}");
                assert!(
                    plan.first().is_some_and(
                        |step| step.starts_with(&format!("SEARCH a USING INDEX {index} ("))
                    ),
                    "{statement}: {plan:?}"
                );
                // A job's earlier copy of the key, or of the pair, is one
                // seek, not a walk of its rows.
                let duplicate = match filter.0 {
                    Some(_) => {
                        "SEARCH d USING COVERING INDEX \
                         idx_job_history_attributes_job_key_value_position \
                         (job_id=? AND key=? AND value=? AND position<?)"
                    }
                    None => {
                        "SEARCH d USING COVERING INDEX \
                         idx_job_history_attributes_job_key_position \
                         (job_id=? AND key=? AND position<?)"
                    }
                };
                assert!(
                    plan.iter().any(|step| step == duplicate),
                    "{statement}: {plan:?}"
                );
                assert!(
                    plan.iter()
                        .any(|step| step == "SEARCH h USING INTEGER PRIMARY KEY (rowid=?)"),
                    "{statement}: {plan:?}"
                );
                assert!(
                    !plan
                        .iter()
                        .any(|step| step.starts_with("SCAN") || step.contains("TEMP B-TREE")),
                    "{statement}: {plan:?}"
                );
            }
        }
        let page: Vec<i64> = (1..=50).collect();
        for (statement, _) in weaver_server_db::persistence::attribute_rows::JOB_HISTORY_ATTRIBUTES
            .reads(SqlEngine::Sqlite, &page)
        {
            let mut statement = statement;
            for id in &page {
                statement = statement.replacen("{}", &id.to_string(), 1);
            }
            let plan = explain(&pool, &statement).await;
            eprintln!("plan page read: {plan:?}");
            assert!(
                !plan
                    .iter()
                    .any(|step| step.starts_with("SCAN") || step.contains("TEMP B-TREE")),
                "{statement}: {plan:?}"
            );
        }

        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&pool)
            .await
            .unwrap();
        // Job 3 holds 300 rows.
        sqlx::query("DELETE FROM job_history WHERE job_id = 3")
            .execute(&pool)
            .await
            .unwrap();
        let left: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM job_history_attributes WHERE job_id = 3")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(left, 0);
        pool.close().await;
    }

    // Migration 160 moves each duplicate candidate's attribute list to rows
    // of its own, over more than a page of candidates and after a run cut
    // short one page in: every pair at its index, duplicates and order kept,
    // and a list that is null or does not read as none. The column goes, and
    // a candidate's removal takes its rows.
    #[tokio::test]
    async fn sqlite_migration_160_moves_candidate_attributes_to_their_rows() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-candidate-attributes.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(159), true)
            .await
            .unwrap();
        let pair = |key: &str, value: String| (key.to_owned(), value);
        let stored = |id: i64| -> Option<String> {
            let list = match id % 5 {
                0 => vec![
                    pair("drone", format!("{}", id % 4)),
                    pair("Drone", "b".into()),
                    pair("drone", format!("{}", id % 4)),
                    pair("*scryer_title_id", format!("t{}", id % 3)),
                ],
                1 => return None,
                2 => return Some(r#"[["a","1"],["broken"],["b","2"],["a","1"]]"#.to_owned()),
                3 => (0..300)
                    .map(|index| pair(&"k".repeat(300), format!("{}", index % 7)))
                    .collect(),
                _ => return Some("not a list".to_owned()),
            };
            Some(weaver_json::to_string(&list).unwrap())
        };
        let expected = |id: i64| -> Vec<(String, String)> {
            if id % 5 == 2 {
                return vec![
                    pair("a", "1".into()),
                    pair("b", "2".into()),
                    pair("a", "1".into()),
                ];
            }
            stored(id)
                .and_then(|text| weaver_json::from_str(&text).ok())
                .unwrap_or_default()
        };
        const JOBS: i64 = 300;
        sqlx::query(
            "INSERT INTO semantic_duplicate_groups (group_id, normalized_key, created_at, updated_at)
             VALUES (1, 'release', 1, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        for id in 1..=JOBS {
            sqlx::query(
                "INSERT INTO duplicate_job_snapshots
                    (job_id, lifecycle, normalized_name, admission_action, origin,
                     created_at, updated_at)
                 VALUES (?, 'succeeded', ?, 'accept', 'api', 1, 1)",
            )
            .bind(id)
            .bind(format!("release-{id}"))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO semantic_duplicate_candidates
                    (job_id, group_id, score, candidate_state, source_metadata_json,
                     created_at, updated_at)
                 VALUES (?, 1, ?, 'parked', ?, 1, 1)",
            )
            .bind(id)
            .bind(id)
            .bind(stored(id))
            .execute(&pool)
            .await
            .unwrap();
        }

        // A run cut short after its first page, committed.
        {
            let mut conn = pool.acquire().await.unwrap();
            let mut sql = SqlConn::Sqlite(&mut conn);
            let after = candidate_attributes_v160::prepare(&mut sql).await.unwrap();
            assert_eq!(after, i64::MIN);
            let last = candidate_attributes_v160::move_page(&mut sql, after)
                .await
                .unwrap();
            assert_eq!(last, Some(candidate_attributes_v160::PAGE_ROWS));
        }
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let rows: Vec<(i64, i64, String, String)> = sqlx::query_as(
            "SELECT job_id, position, key, value \
               FROM semantic_duplicate_candidate_attributes ORDER BY job_id, position",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        for id in 1..=JOBS {
            let held: Vec<&(i64, i64, String, String)> =
                rows.iter().filter(|row| row.0 == id).collect();
            assert!(
                held.iter()
                    .enumerate()
                    .all(|(index, row)| row.1 == index as i64),
                "{id}"
            );
            let list: Vec<(String, String)> = held
                .iter()
                .map(|row| (row.2.clone(), row.3.clone()))
                .collect();
            assert_eq!(list, expected(id), "{id}");
        }
        assert_eq!(
            pragma_column_count(
                &pool,
                "semantic_duplicate_candidates",
                &["source_metadata_json"]
            )
            .await,
            0
        );

        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&pool)
            .await
            .unwrap();
        // Candidate 3 holds 300 rows; its snapshot's removal takes it.
        sqlx::query("DELETE FROM duplicate_job_snapshots WHERE job_id = 3")
            .execute(&pool)
            .await
            .unwrap();
        let left: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM semantic_duplicate_candidate_attributes WHERE job_id = 3",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(left, 0);
        pool.close().await;
    }

    // A job's attributes and full file names are read, replaced and deleted
    // by their key, and the password lookup and RSS pages by the key's
    // index: no table scan and no sort of their own.
    #[tokio::test]
    async fn job_attributes_are_read_by_key() {
        let temp = tempfile::tempdir().unwrap();
        let pool = open_test_pool(&temp.path().join("attributes.db")).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, None, true)
            .await
            .unwrap();
        for query in [
            "SELECT job_id AS owner, position, key, value FROM job_attributes \
             WHERE job_id = 7 ORDER BY position",
            "SELECT job_id AS owner, position, key, value FROM job_attributes \
             WHERE job_id IN (7, 8, 9) ORDER BY job_id, position",
            "SELECT job_id, position, name, full_name FROM job_full_file_names \
             WHERE job_id IN (7, 8, 9) ORDER BY job_id, position",
            "DELETE FROM job_attributes WHERE job_id = 7 AND position >= 3",
            "DELETE FROM job_attributes WHERE job_id IN (7, 8)",
            "DELETE FROM job_full_file_names WHERE job_id = 7 AND position IN (1, 2)",
            weaver_server_jobs::jobs::archive_password::VALIDATED_ARCHIVE_PASSWORD_ACTIVE_SQL,
            "SELECT DISTINCT a.job_id FROM job_attributes a \
              WHERE a.key IN ('rss.item_url', 'rss.item_id') AND a.job_id > 7 \
                AND EXISTS (SELECT 1 FROM active_jobs o WHERE o.job_id = a.job_id) \
              ORDER BY a.job_id LIMIT 64",
            "SELECT feed_id AS owner, position, key, value FROM rss_feed_attributes \
             WHERE feed_id IN (7, 8, 9) ORDER BY feed_id, position",
            "SELECT rule_id AS owner, position, key, value FROM rss_rule_attributes \
             WHERE rule_id = 7 ORDER BY position",
            "DELETE FROM rss_rule_attributes WHERE rule_id = 7 AND position >= 3",
        ] {
            let plan = explain(&pool, query).await;
            assert!(
                !plan.iter().any(|step| step.starts_with("SCAN")),
                "{query}: {plan:?}"
            );
            if !query.contains("DISTINCT") {
                assert!(
                    !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                    "{query}: {plan:?}"
                );
            }
        }
        pool.close().await;
    }

    // The reads and writes of a torrent's metainfo and placed files walk
    // their tables by key: no table scan and no sort of their own.
    #[tokio::test]
    async fn torrent_metainfo_and_placed_files_are_read_by_key() {
        let temp = tempfile::tempdir().unwrap();
        let pool = open_test_pool(&temp.path().join("keyed.db")).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, None, true)
            .await
            .unwrap();
        let sizes = weaver_server_torrent_store::torrents::queries::METAINFO_SIZES;
        let page = crate::torrents::persistence::TORRENT_OUTPUTS_PAGE.replacen("{}", "7", 1);
        let page = page.replacen("{}", "50", 1).replacen("{}", "100", 1);
        for query in [
            page,
            "SELECT name FROM torrent_outputs WHERE job_id = 7 ORDER BY place".to_owned(),
            "SELECT job_id, name FROM torrent_outputs WHERE job_id IN (7, 8, 9) \
             ORDER BY job_id, place"
                .to_owned(),
            "SELECT CAST(COALESCE(MAX(place), -1) + 1 AS BIGINT) AS next \
             FROM torrent_outputs WHERE job_id = 7"
                .to_owned(),
            "DELETE FROM torrent_outputs WHERE job_id = 7 AND name IN ('a', 'b')".to_owned(),
            "DELETE FROM torrent_outputs WHERE job_id = 7".to_owned(),
            "SELECT job_id, metainfo FROM torrent_metainfo WHERE job_id IN (7, 8, 9)".to_owned(),
            "SELECT metainfo FROM torrent_metainfo WHERE job_id = 7".to_owned(),
            format!("{sizes} AND t.job_id IN (7, 8, 9) ORDER BY t.job_id"),
            format!("{sizes} AND t.job_id > 7 AND t.job_id <= 90 ORDER BY t.job_id LIMIT 10"),
        ] {
            let plan = explain(&pool, &query).await;
            assert!(
                !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                "{query}: {plan:?}"
            );
            assert!(
                !plan.iter().any(|step| {
                    (step.starts_with("SCAN torrent_outputs")
                        || step.starts_with("SCAN torrent_metainfo")
                        || step.starts_with("SCAN m"))
                        && !step.contains("INDEX")
                }),
                "{query}: {plan:?}"
            );
        }
        pool.close().await;
    }

    // A lookup of the torrents' files, and the page of torrents still to
    // index, are ranges of an index in order: nothing scanned or sorted.
    #[tokio::test]
    async fn torrent_files_are_looked_up_in_an_index() {
        use crate::torrents::file_index::{BACKFILL_PAGE_SQL, FilesOf, OF_TOTAL_SQL};
        use crate::torrents::search_sources::{HashColumn, held_hashes_sql, held_within_sql};
        use crate::torrents::title_key::{Held, by_title_sql};
        use crate::torrents::usenet_sources::{
            USENET_OF_LENGTH_SQL, USENET_OF_TOTAL_SQL, usenet_by_title_sql, usenet_files_sql,
        };
        let temp = tempfile::tempdir().unwrap();
        let pool = open_test_pool(&temp.path().join("files.db")).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, None, true)
            .await
            .unwrap();
        let titled = |held, sized| by_title_sql(held, sized).replace("= {}", "= x'00'");
        let blobs = |sql: String| sql.replace("{}", "x'00'");
        let usenet_titled = |sized| usenet_by_title_sql(sized).replace("= {}", "= x'00'");
        let rooted = |of: FilesOf| of.by_root_sql().replacen("{}", "x'00'", 1);
        for (query, index) in [
            (
                FilesOf::Ended.by_length_sql(),
                Some("idx_torrent_file_lengths_length"),
            ),
            (
                FilesOf::Unfinished.by_length_sql(),
                Some("idx_torrent_file_lengths_length"),
            ),
            (&rooted(FilesOf::Ended), Some("idx_torrent_file_roots_root")),
            (
                &rooted(FilesOf::Unfinished),
                Some("idx_torrent_file_roots_root"),
            ),
            (OF_TOTAL_SQL, Some("idx_torrents_total_length")),
            (
                USENET_OF_LENGTH_SQL,
                Some("idx_cross_seed_usenet_files_length"),
            ),
            (
                USENET_OF_TOTAL_SQL,
                Some("idx_cross_seed_usenet_jobs_total"),
            ),
            (&usenet_files_sql(2), Some("job_id=?")),
            (
                &usenet_titled(false),
                Some("idx_cross_seed_usenet_jobs_title ("),
            ),
            (
                &usenet_titled(false),
                Some("idx_cross_seed_usenet_jobs_title_bare ("),
            ),
            (
                &usenet_titled(true),
                Some("idx_cross_seed_usenet_jobs_title ("),
            ),
            (
                &usenet_titled(true),
                Some("idx_cross_seed_usenet_jobs_title_bare ("),
            ),
            (BACKFILL_PAGE_SQL, None),
            (
                &titled(Held::Complete, false),
                Some("idx_torrents_title_key ("),
            ),
            (
                &titled(Held::Complete, false),
                Some("idx_torrents_title_key_bare ("),
            ),
            (
                &titled(Held::Complete, true),
                Some("idx_torrents_title_key ("),
            ),
            (
                &titled(Held::Complete, true),
                Some("idx_torrents_title_key_bare ("),
            ),
            (
                &titled(Held::Unfinished, false),
                Some("idx_torrents_title_key_unfinished ("),
            ),
            (
                &titled(Held::Unfinished, true),
                Some("idx_torrents_title_key_bare_unfinished ("),
            ),
            (
                &blobs(held_hashes_sql(HashColumn::V1, 3)),
                Some("infohash_v1=?"),
            ),
            (
                &blobs(held_hashes_sql(HashColumn::V2, 3)),
                Some("infohash_v2=?"),
            ),
            (
                &blobs(held_within_sql(3)),
                Some("infohash_v2>? AND infohash_v2<?"),
            ),
        ] {
            let query = query.replace("{}", "7");
            let plan = explain(&pool, &query).await;
            assert!(
                plan.iter()
                    .all(|step| !scans(step) && !step.contains("TEMP B-TREE")),
                "{query}: {plan:?}"
            );
            if let Some(index) = index {
                assert!(
                    plan.iter().any(|step| step.contains(index)),
                    "{query}: {plan:?}"
                );
            }
        }
        pool.close().await;
    }

    // Who else lists a file at a path is a range of the path index for each
    // path, and the page of torrents still to index one of their key.
    #[tokio::test]
    async fn torrent_file_paths_are_looked_up_in_an_index() {
        use crate::torrents::{file_paths, shared};
        let temp = tempfile::tempdir().unwrap();
        let pool = open_test_pool(&temp.path().join("paths.db")).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, None, true)
            .await
            .unwrap();
        for (query, index) in [
            (
                shared::LISTED_SQL.replacen("{among}", "x'00', x'01'", 1),
                Some("idx_torrent_file_paths_path"),
            ),
            (shared::UNINDEXED_SQL.to_owned(), None),
            (file_paths::BACKFILL_PAGE_SQL.to_owned(), None),
            (
                file_paths::LISTED_AT_SQL.to_owned(),
                Some("idx_torrent_file_paths_path"),
            ),
            (
                file_paths::PLACED_NAME_SQL.to_owned(),
                Some("sqlite_autoindex_torrent_outputs_"),
            ),
            (
                crate::torrents::persistence::HISTORY_FILE_AT_SQL.to_owned(),
                Some("sqlite_autoindex_job_history_files_"),
            ),
            (
                shared::PLACED_SQL
                    .replacen("{path}", "h.path", 1)
                    .replacen("{among}", "'a', 'b'", 1),
                Some("idx_torrent_held_paths_path"),
            ),
        ] {
            let query = query.replace("{}", "7");
            let plan = explain(&pool, &query).await;
            assert!(
                plan.iter()
                    .all(|step| !step.contains("SCAN") && !step.contains("TEMP B-TREE")),
                "{query}: {plan:?}"
            );
            if let Some(index) = index {
                assert!(
                    plan.iter().any(|step| step.contains(index)),
                    "{query}: {plan:?}"
                );
            }
        }
        pool.close().await;
    }

    // Whether a torrent's row names a folder is one probe of each index for
    // each folder asked about.
    #[tokio::test]
    async fn the_folders_torrents_name_are_looked_up_in_their_indexes() {
        let temp = tempfile::tempdir().unwrap();
        let pool = open_test_pool(&temp.path().join("folders.db")).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, None, true)
            .await
            .unwrap();
        for but in [&[][..], &[crate::JobId(7)]] {
            let query = crate::torrents::protected::named_sql(2, but).replace("{}", "'a'");
            let plan = explain(&pool, &query).await;
            for index in [
                "idx_torrents_storage_dir",
                "idx_torrents_files_dir",
                "idx_torrents_save_path",
                "idx_torrents_move_to",
            ] {
                let searched =
                    |step: &String| step.starts_with("SEARCH t ") && step.contains(index);
                assert!(plan.iter().any(searched), "{index}: {plan:?}");
            }
            assert!(!plan.iter().any(|step| step.starts_with("SCAN t")));
        }
        pool.close().await;
    }

    // Removing a source finds the torrents placed from it in an index.
    #[tokio::test]
    async fn a_removed_source_finds_its_cross_seeds_in_an_index() {
        let temp = tempfile::tempdir().unwrap();
        let pool = open_test_pool(&temp.path().join("cross.db")).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, None, true)
            .await
            .unwrap();
        for (query, index) in [
            (
                "SELECT job_id FROM torrent_cross_seeds WHERE source_job_id = 7",
                "idx_torrent_cross_seeds_source",
            ),
            (
                "SELECT job_id FROM torrent_cross_seeds WHERE usenet_job_id = 7",
                "idx_torrent_cross_seeds_usenet",
            ),
            (
                "UPDATE torrent_cross_seeds SET origin_id = NULL \
                  WHERE origin = 'feed' AND origin_id = 7",
                "idx_torrent_cross_seeds_origin",
            ),
            (
                "SELECT 1 FROM cross_seed_snatches WHERE at < 7 LIMIT 1",
                "idx_cross_seed_snatches_at",
            ),
            (
                "SELECT 1 FROM cross_seed_snatch_metainfo WHERE at < 7 LIMIT 1",
                "idx_cross_seed_snatch_metainfo_at",
            ),
            (
                "DELETE FROM cross_seed_snatches WHERE origin = 'feed' AND origin_id = 7",
                "origin=? AND origin_id=?",
            ),
            (
                "SELECT link_kind FROM torrent_cross_seeds WHERE job_id IN (7, 8)",
                "INTEGER PRIMARY KEY",
            ),
        ] {
            let plan = explain(&pool, query).await;
            assert!(
                plan.iter()
                    .all(|step| step.starts_with("SEARCH") && step.contains(index)),
                "{query}: {plan:?}"
            );
        }
        pool.close().await;
    }

    // The torrents to search a source for are read by page: those never
    // searched for past an id, those searched for before by when, and none
    // of either is sorted. When it was last searched is one step.
    #[tokio::test]
    async fn the_torrents_to_search_for_are_read_in_an_index() {
        use crate::torrents::model::CrossSeedSourceKind;
        use crate::torrents::search_sources::{
            LAST_SEARCHES_SQL, due_on_sql, never_searched_sql, search_again_sql, searchee_sql,
        };
        let temp = tempfile::tempdir().unwrap();
        let pool = open_test_pool(&temp.path().join("searched.db")).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, None, true)
            .await
            .unwrap();
        for (query, first) in [
            (
                never_searched_sql(false),
                &["SEARCH t USING INTEGER PRIMARY KEY"][..],
            ),
            (
                never_searched_sql(true),
                &[
                    "SEARCH t USING INTEGER PRIMARY KEY",
                    "SEARCH j USING INTEGER PRIMARY KEY",
                ],
            ),
            (search_again_sql(false), &["idx_cross_seed_searches_last"]),
            (search_again_sql(true), &["idx_cross_seed_searches_last"]),
            (
                searchee_sql(CrossSeedSourceKind::Torrent),
                &["SEARCH t USING INTEGER PRIMARY KEY"],
            ),
            (
                searchee_sql(CrossSeedSourceKind::Usenet),
                &["SEARCH j USING INTEGER PRIMARY KEY"],
            ),
        ] {
            let query = query.replace("{}", "7");
            let plan = explain(&pool, &query).await;
            for step in first {
                assert!(
                    plan.iter().any(|found| found.contains(step)),
                    "{query}: {plan:?}"
                );
            }
            assert!(
                plan.iter()
                    .all(|step| !scans(step) && !step.contains("TEMP B-TREE")),
                "{query}: {plan:?}"
            );
        }
        // What one job is searched for as is a step of a key, and each of the
        // few sources is looked at for it.
        let plan = explain(&pool, &due_on_sql().replace("{}", "7")).await;
        for step in [
            "SEARCH t USING INTEGER PRIMARY KEY",
            "SEARCH j USING INTEGER PRIMARY KEY",
        ] {
            assert!(plan.iter().any(|found| found.contains(step)), "{plan:?}");
        }
        for table in ["t", "j", "s", "q"] {
            let scan = format!("SCAN {table} ");
            assert!(
                !plan
                    .iter()
                    .any(|step| format!("{step} ").starts_with(&scan)),
                "{plan:?}"
            );
        }
        // Each of the few sources, and one step of an index for it.
        let plan = explain(&pool, LAST_SEARCHES_SQL).await;
        assert!(
            plan.iter().any(|step| step.starts_with("SEARCH s ")
                && step.contains("idx_cross_seed_searches_last")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .all(|step| !step.starts_with("SCAN s ") && !step.contains("TEMP B-TREE")),
            "{plan:?}"
        );
        pool.close().await;
    }

    // The cross-seeds of a torrent and the list of what they were asked for
    // are ranges of an index in order, and each count is one.
    #[tokio::test]
    async fn cross_seeds_are_listed_and_counted_in_an_index() {
        use crate::torrents::cross_seed::{COUNT_MADE_FROM_SQL, MADE_FROM_SQL};
        use crate::torrents::snatches::{SNATCH_LIST_SQL, UNDECIDED_SNATCHES_SQL};
        let temp = tempfile::tempdir().unwrap();
        let pool = open_test_pool(&temp.path().join("listed.db")).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, None, true)
            .await
            .unwrap();
        for (query, index) in [
            (MADE_FROM_SQL, "idx_torrent_cross_seeds_source"),
            (COUNT_MADE_FROM_SQL, "idx_torrent_cross_seeds_source"),
            (SNATCH_LIST_SQL, "idx_cross_seed_snatches_at"),
            (
                UNDECIDED_SNATCHES_SQL.as_str(),
                "idx_cross_seed_snatches_undecided",
            ),
        ] {
            let query = query.replace("{}", "7");
            let plan = explain(&pool, &query).await;
            assert!(
                plan.iter().any(|step| step.contains(index))
                    && plan.iter().all(|step| !step.contains("SCAN")),
                "{query}: {plan:?}"
            );
            assert!(
                plan.iter().all(|step| !step.contains("TEMP B-TREE")),
                "{query}: {plan:?}"
            );
        }
        pool.close().await;
    }

    // Whether a step reads the whole of a table, but for the few categories
    // left out of cross-seeding, which a query reads once.
    fn scans(step: &str) -> bool {
        step.contains("SCAN") && !step.starts_with("SCAN x")
    }

    async fn explain(pool: &sqlx::SqlitePool, query: &str) -> Vec<String> {
        use sqlx::Row;
        sqlx::query(sqlx::AssertSqlSafe(format!("EXPLAIN QUERY PLAN {query}")))
            .fetch_all(pool)
            .await
            .unwrap()
            .iter()
            .map(|row| row.get::<String, _>("detail"))
            .collect()
    }

    // Migration 106 gives each torrent its own upload and download limits: a
    // fresh database has them, and an existing torrent is unlimited both
    // ways.
    #[tokio::test]
    async fn sqlite_migration_87_gives_torrents_their_own_rate_limits() {
        let columns = ["upload_limit", "download_limit"];
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let temp = tempfile::tempdir().unwrap();

        let fresh = open_test_pool(&temp.path().join("fresh.db")).await;
        replay_catalog_into_fresh_db(&fresh, &catalog, &payload, None, true)
            .await
            .unwrap();
        assert_eq!(pragma_column_count(&fresh, "torrents", &columns).await, 2);
        fresh.close().await;

        let db_path = temp.path().join("pre-rate-limits.db");
        let pool = open_test_pool(&db_path).await;
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(105), true)
            .await
            .unwrap();
        assert_eq!(pragma_column_count(&pool, "torrents", &columns).await, 0);
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
             VALUES (7, ?, 'limits', 'magnet', 1, 'queued')",
        )
        .bind(vec![7_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        assert_eq!(pragma_column_count(&pool, "torrents", &columns).await, 2);
        let row: (String, Option<i64>, Option<i64>) = sqlx::query_as(
            "SELECT name, upload_limit, download_limit FROM torrents WHERE job_id = 7",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(row, ("limits".to_string(), None, None));
        pool.close().await;
    }

    // The file-priority migration gives each torrent one
    // value for its file levels, none set, and its sequential and
    // first-and-last toggles, both off, and drops the file rows: their path
    // and length are the metainfo's, and `selected` held only whether the
    // file was padding.
    #[tokio::test]
    async fn sqlite_file_priority_migration_keeps_levels_on_the_torrent() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let columns = ["file_priorities", "sequential", "first_last_piece_first"];
        async fn has_file_rows(pool: &sqlx::SqlitePool) -> bool {
            sqlx::query_scalar::<_, i64>(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'torrent_files'",
            )
            .fetch_one(pool)
            .await
            .unwrap()
                > 0
        }

        let fresh = open_test_pool(&temp.path().join("fresh.db")).await;
        replay_catalog_into_fresh_db(&fresh, &catalog, &payload, None, true)
            .await
            .unwrap();
        assert_eq!(pragma_column_count(&fresh, "torrents", &columns).await, 3);
        assert!(!has_file_rows(&fresh).await);
        fresh.close().await;

        let db_path = temp.path().join("pre-file-priority.db");
        let pool = open_test_pool(&db_path).await;
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(106), true)
            .await
            .unwrap();
        assert_eq!(pragma_column_count(&pool, "torrents", &columns).await, 0);
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
             VALUES (7, ?, 'levels', 'metainfo', 1, 'queued')",
        )
        .bind(vec![7_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO torrent_files (job_id, file_index, path, length, selected)
             VALUES (7, 0, 'a.bin', 10, 1), (7, 1, '.pad/1', 6, 0)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        assert!(!has_file_rows(&pool).await);
        let row: (Option<String>, bool, bool) = sqlx::query_as(
            "SELECT file_priorities, sequential, first_last_piece_first
               FROM torrents WHERE job_id = 7",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(row, (None, false, false));
        pool.close().await;
    }

    #[tokio::test]
    async fn sqlite_migration_165_existing_rules_inherit_webrtc() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-webrtc.db");
        let pool = open_test_pool(&db_path).await;
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(164), true)
            .await
            .unwrap();
        assert_eq!(
            pragma_column_count(&pool, "tracker_rules", &["webrtc"]).await,
            0
        );
        sqlx::query(
            "INSERT INTO tracker_rules (id, name, dht, created_at_ms, updated_at_ms)
             VALUES (7, 'kept', 0, 1, 1)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
        run_embedded_migrations_on_path_blocking(&db_path).unwrap();
        let pool = open_test_pool(&db_path).await;
        let fields: (Option<bool>, Option<bool>) =
            sqlx::query_as("SELECT dht, webrtc FROM tracker_rules WHERE id = 7")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(fields, (Some(false), None));
        pool.close().await;
    }

    // Migration 164 adds the I2P mark to every torrent, off for a torrent
    // kept before it: its trackers mark it again as it is restored.
    #[tokio::test]
    async fn sqlite_migration_164_adds_the_i2p_mark_off() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-i2p-mark.db");
        let pool = open_test_pool(&db_path).await;
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(163), true)
            .await
            .unwrap();
        assert_eq!(pragma_column_count(&pool, "torrents", &["i2p"]).await, 0);
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
             VALUES (7, ?, 'kept', 'metainfo', 1, 'queued')",
        )
        .bind(vec![7_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        assert_eq!(pragma_column_count(&pool, "torrents", &["i2p"]).await, 1);
        let i2p: bool = sqlx::query_scalar("SELECT i2p FROM torrents WHERE job_id = 7")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(!i2p);
        pool.close().await;
    }

    // Migration 97 keeps each tracker's place in the announce list and drops
    // the announce columns, which the session answers instead.
    #[tokio::test]
    async fn sqlite_migration_78_keeps_only_the_tracker_listing() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-tracker-listing.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(96), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
             VALUES (7, ?, 'listing', 'magnet', 1, 'queued')",
        )
        .bind(vec![7_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO torrent_trackers (job_id, tier, url, status, seeders)
             VALUES (7, 0, 'http://a/announce', 'working', 3),
                    (7, 1, 'udp://b:80', 'not_contacted', NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let dropped = [
            "status",
            "last_announce_ms",
            "next_announce_ms",
            "message",
            "seeders",
            "leechers",
        ];
        assert_eq!(
            pragma_column_count(&pool, "torrent_trackers", &dropped).await,
            0
        );
        let rows: Vec<(i64, i64, String)> =
            sqlx::query_as("SELECT job_id, tier, url FROM torrent_trackers ORDER BY tier")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            rows,
            vec![
                (7, 0, "http://a/announce".to_string()),
                (7, 1, "udp://b:80".to_string()),
            ]
        );
        let sql: String = sqlx::query_scalar(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'torrent_trackers'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(sql.contains("WITHOUT ROWID"), "{sql}");
        sqlx::query("DELETE FROM torrents WHERE job_id = 7")
            .execute(&pool)
            .await
            .unwrap();
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM torrent_trackers")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(left, 0);
        pool.close().await;
    }

    // Migration 154 renames the stored peer encryption `prefer` to
    // `allowed`, in the global setting and in every tracker rule that set
    // it; every other value and every other row stay as they were.
    #[tokio::test]
    async fn sqlite_migration_154_names_prefer_encryption_allowed() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(153), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO settings (key, value)
             VALUES ('torrent.encryption', 'prefer'), ('torrent.upnp', 'prefer')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO tracker_rules (id, name, created_at_ms, updated_at_ms, encryption)
             VALUES (1, 'a', 1, 1, 'prefer'), (2, 'b', 1, 1, 'require'),
                    (3, 'c', 1, 1, 'disabled'), (4, 'd', 1, 1, NULL)",
        )
        .execute(&pool)
        .await
        .unwrap();
        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            154,
            154,
        )
        .await
        .unwrap();

        let settings: Vec<(String, String)> = sqlx::query_as(
            "SELECT key, value FROM settings WHERE key LIKE 'torrent.%' ORDER BY key",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            settings,
            vec![
                ("torrent.encryption".to_owned(), "allowed".to_owned()),
                ("torrent.upnp".to_owned(), "prefer".to_owned()),
            ]
        );
        let rules: Vec<(i64, Option<String>)> =
            sqlx::query_as("SELECT id, encryption FROM tracker_rules ORDER BY id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            rules,
            vec![
                (1, Some("allowed".to_owned())),
                (2, Some("require".to_owned())),
                (3, Some("disabled".to_owned())),
                (4, None),
            ]
        );
    }

    // Migration 111 records who named each tracker; every row before it is
    // the torrent's, as nothing recorded which were added by hand.
    #[tokio::test]
    async fn sqlite_migration_92_marks_every_existing_tracker_the_torrents() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-tracker-named-by.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(110), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
             VALUES (7, ?, 'named', 'magnet', 1, 'queued')",
        )
        .bind(vec![7_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO torrent_trackers (job_id, tier, url)
             VALUES (7, 0, 'http://a/announce'), (7, 1, 'udp://b:80')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let rows: Vec<(i64, String, String)> =
            sqlx::query_as("SELECT tier, url, named_by FROM torrent_trackers ORDER BY tier")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            rows,
            vec![
                (0, "http://a/announce".to_string(), "torrent".to_string()),
                (1, "udp://b:80".to_string(), "torrent".to_string()),
            ]
        );
        let other = sqlx::query(
            "INSERT INTO torrent_trackers (job_id, tier, url, named_by)
             VALUES (7, 2, 'http://c/announce', 'peer')",
        )
        .execute(&pool)
        .await;
        assert!(other.is_err(), "{other:?}");
        pool.close().await;
    }

    // Migration 112 forgets the mapped ports a test kept for routes; the
    // settings beside them stay.
    #[tokio::test]
    async fn sqlite_migration_93_forgets_saved_mapped_ports() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-forget-mapped-ports.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(111), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO settings (key, value)
             VALUES ('torrent.mapped_ports', '{\"r\":40001}'), ('torrent.session_slots', '{}')",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let keys: Vec<String> =
            sqlx::query_scalar("SELECT key FROM settings WHERE key LIKE 'torrent.%' ORDER BY key")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(keys, vec!["torrent.session_slots".to_string()]);
        pool.close().await;
    }

    // A database at 120 upgrades to the current schema: each torrent it
    // holds stays live, with no history row kept on it, and the start finds
    // the torrents a removal left retiring by their index.
    #[tokio::test]
    async fn sqlite_migration_120_torrents_upgrade_with_no_kept_history_row() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("v120.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(120), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state)
             VALUES (7, ?, 'kept', 'magnet', 1, 'queued')",
        )
        .bind(vec![7_u8; 20])
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let rows: Vec<(i64, Option<String>)> =
            sqlx::query_as("SELECT job_id, retiring FROM torrents")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(rows, vec![(7, None)]);
        let detail: Vec<(i64, i64, i64, String)> = sqlx::query_as(
            "EXPLAIN QUERY PLAN SELECT job_id, retiring FROM torrents WHERE retiring IS NOT NULL",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert!(
            detail
                .iter()
                .any(|(_, _, _, step)| step.contains("idx_torrents_retiring")),
            "{detail:?}"
        );
        pool.close().await;
        let db = crate::Database::open(&db_path).unwrap();
        db.validate_backup_catalog().unwrap();
    }

    // A database at 122 upgrades to the current schema with the RSS items
    // held while torrents are off found by their index, never by a scan of
    // every seen item.
    #[tokio::test]
    async fn sqlite_migration_123_finds_rss_items_held_by_their_index() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("v122.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(122), true)
            .await
            .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        for query in [
            "EXPLAIN QUERY PLAN SELECT 1 FROM rss_seen_items WHERE decision = 'waiting' LIMIT 1",
            "EXPLAIN QUERY PLAN SELECT feed_id FROM rss_seen_items WHERE decision = 'waiting'",
        ] {
            let detail: Vec<(i64, i64, i64, String)> =
                sqlx::query_as(query).fetch_all(&pool).await.unwrap();
            assert!(
                detail
                    .iter()
                    .any(|(_, _, _, step)| step.contains("idx_rss_seen_waiting")),
                "{query}: {detail:?}"
            );
        }
        pool.close().await;
    }

    // A database at 130 upgrades to the current schema with its data used rows
    // kept, and the expiry of a removed server's kept rows, and the read of
    // when the next is due, served by an index, never by a scan.
    #[tokio::test]
    async fn sqlite_migration_131_serves_usage_expiry_by_index() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("v130.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(130), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO usage_daily (day, consumer_kind, consumer_id, bytes_downloaded)
             VALUES ('2026-11-02', 'server', 'removed-3-1', 10),
                    ('2026-11-02', 'server', '4', 20)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO usage_removed_servers (consumer_id, server_id, host, remove_at)
             VALUES ('removed-3-1', 3, 'news.example', 1000)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let kept: Vec<(String, i64)> = sqlx::query_as(
            "SELECT consumer_id, bytes_downloaded FROM usage_daily ORDER BY consumer_id",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            kept,
            vec![("4".to_string(), 20), ("removed-3-1".to_string(), 10)]
        );
        for (query, index) in [
            (
                "DELETE FROM usage_daily WHERE consumer_kind = 'server' AND consumer_id IN
                    (SELECT consumer_id FROM usage_removed_servers WHERE remove_at <= 1000)",
                "idx_usage_daily_consumer",
            ),
            (
                "DELETE FROM usage_daily WHERE consumer_kind = 'server' AND consumer_id IN
                    (SELECT consumer_id FROM usage_removed_servers WHERE remove_at <= 1000)",
                "idx_usage_removed_servers_remove_at",
            ),
            (
                "DELETE FROM usage_removed_servers WHERE remove_at <= 1000",
                "idx_usage_removed_servers_remove_at",
            ),
            (
                "SELECT MIN(remove_at) FROM usage_removed_servers",
                "idx_usage_removed_servers_remove_at",
            ),
        ] {
            let plan = explain(&pool, query).await;
            assert!(
                plan.iter().any(|step| step.contains(index)),
                "{query}: {plan:?}"
            );
        }
        pool.close().await;
    }

    // A database at 0.16.16's schema (92) or at 120 upgrades to the current
    // one with the history files list there and empty: a history row it
    // held lists no files, its archive goes by its marked folders as before,
    // and a read of one job's list is served by the list's key.
    #[tokio::test]
    async fn sqlite_upgrades_from_0_16_16_and_120_add_an_empty_history_files_list() {
        for from in [92, 120] {
            let temp = tempfile::tempdir().unwrap();
            let db_path = temp.path().join(format!("v{from}.db"));
            let pool = open_test_pool(&db_path).await;
            let catalog = embedded_catalog().unwrap();
            let payload = embedded_payload_bytes().unwrap();
            replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(from), true)
                .await
                .unwrap();
            sqlx::query(
                "INSERT INTO job_history
                    (job_id, name, status, total_bytes, downloaded_bytes,
                     optional_recovery_bytes, optional_recovery_downloaded_bytes,
                     failed_bytes, health, created_at, completed_at)
                 VALUES (102, 'history', 'complete', 10, 10, 0, 0, 0, 1000, 1, 2)",
            )
            .execute(&pool)
            .await
            .unwrap();
            pool.close().await;

            run_embedded_migrations_on_path_blocking(&db_path).unwrap();

            let pool = open_test_pool(&db_path).await;
            let version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(version, CURRENT_SCHEMA_VERSION, "from {from}");
            let listed: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM job_history_files")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(listed, 0, "from {from}");
            let detail: Vec<(i64, i64, i64, String)> = sqlx::query_as(
                "EXPLAIN QUERY PLAN SELECT job_id, path, whole FROM job_history_files WHERE job_id IN (102, 103)",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert!(
                detail
                    .iter()
                    .any(|(_, _, _, step)| step.contains("sqlite_autoindex_job_history_files")),
                "from {from}: {detail:?}"
            );
            // The paths live torrents hold under a folder history removes
            // from are found by the path index, never a scan.
            let detail: Vec<(i64, i64, i64, String)> = sqlx::query_as(
                "EXPLAIN QUERY PLAN SELECT DISTINCT h.path FROM torrent_held_paths h \
                 JOIN torrents t ON t.job_id = h.job_id WHERE t.retiring IS NULL AND \
                 (h.path = '/d' OR (h.path >= '/d/' AND h.path < '/d0'))",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert!(
                detail
                    .iter()
                    .any(|(_, _, _, step)| step.contains("idx_torrent_held_paths_path")),
                "from {from}: {detail:?}"
            );
            let detail_above: Vec<(i64, i64, i64, String)> = sqlx::query_as(
                "EXPLAIN QUERY PLAN SELECT DISTINCT h.path FROM torrent_held_paths h \
                 JOIN torrents t ON t.job_id = h.job_id WHERE t.retiring IS NULL AND \
                 h.path IN ('/', '/e')",
            )
            .fetch_all(&pool)
            .await
            .unwrap();
            assert!(
                detail_above
                    .iter()
                    .any(|(_, _, _, step)| step.contains("idx_torrent_held_paths_path")),
                "from {from}: {detail_above:?}"
            );
            for step in detail.iter().chain(&detail_above) {
                assert!(
                    !step.3.starts_with("SCAN h") && !step.3.starts_with("SCAN torrent_held_paths"),
                    "from {from}: {step:?}"
                );
            }
            pool.close().await;
            let db = crate::Database::open(&db_path).unwrap();
            db.validate_backup_catalog().unwrap();
            assert!(
                db.job_history_files(&[crate::JobId(102)])
                    .unwrap()
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn sqlite_v31_upgrade_adds_server_download_limit_defaults() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(31), true)
            .await
            .unwrap();
        execute_batch(
            &pool,
            "INSERT INTO servers
                (id, host, port, tls, connections, active, supports_pipelining,
                 priority, backfill, retention_days)
             VALUES (1, 'news.example.com', 563, 1, 4, 1, 0, 0, 0, 0)",
        )
        .await;

        run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .unwrap();

        let defaults: (i64, i64, i64, String, i64, String, i64) = sqlx::query_as(
            "SELECT max_download_speed, download_quota_enabled,
                    download_quota_limit_bytes, download_quota_period,
                    download_quota_reset_time_minutes_local,
                    download_quota_weekly_reset_weekday,
                    download_quota_monthly_reset_day
               FROM servers WHERE id = 1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            defaults,
            (0, 0, 0, "one_time".to_string(), 0, "mon".to_string(), 1)
        );
        assert!(sqlite_table_exists(&pool, "server_download_usage").await);
    }

    #[tokio::test]
    async fn sqlite_v28_restarts_active_jobs_and_drops_active_segments() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(27), true)
            .await
            .unwrap();
        assert!(sqlite_table_exists(&pool, "active_segments").await);

        execute_batch(
            &pool,
            "INSERT INTO active_jobs (
                 job_id, nzb_hash, nzb_path, output_dir, status, download_state, post_state,
                 run_state, error, created_at, queued_repair_at_epoch_ms,
                 queued_extract_at_epoch_ms, paused_resume_status,
                 paused_resume_download_state, paused_resume_post_state, nzb_zstd
             ) VALUES
                 (1, X'010203', '/tmp/a.nzb', '/tmp/a', 'downloading', 'fetching',
                  'repairing', 'active', 'boom', 100, 11.0, 12.0, NULL, NULL, NULL, X'01'),
                 (2, X'040506', '/tmp/b.nzb', '/tmp/b', 'paused', 'fetching',
                  'extracting', 'paused', 'wait', 200, 21.0, 22.0, 'checking',
                  'checking', 'extracting', X'02');
             INSERT INTO active_segments VALUES (1, 0, 0, 0, 10, 123);
             INSERT INTO active_file_progress VALUES (1, 0, 10);
             INSERT INTO active_files VALUES (1, 0, 'payload.bin', X'01010101010101010101010101010101');
             INSERT INTO active_par2 VALUES (1, 8, 1);
             INSERT INTO active_par2_files VALUES (1, 0, 'repair.par2', 1, 1);
             INSERT INTO active_extracted (job_id, member_name, output_path, output_size)
                 VALUES (1, 'payload.bin', '/tmp/a/payload.bin', 10);
             INSERT INTO active_failed_extractions VALUES (1, 'bad.bin');
             INSERT INTO active_extraction_chunks (
                 job_id, set_name, member_name, volume_index, bytes_written,
                 temp_path, start_offset, end_offset, verified, appended
             ) VALUES (1, 'set', 'payload.bin', 0, 10, '/tmp/chunk', 0, 10, 1, 1);
             INSERT INTO active_archive_headers VALUES (1, 'set', X'AA');
             INSERT INTO active_rar_volume_facts VALUES (1, 'set', 0, X'BB');
             INSERT INTO active_detected_archives VALUES (1, 0, 'rar', 'set', 0);
             INSERT INTO active_volume_status VALUES (1, 'set', 0, 1, 1, 0);
             INSERT INTO active_rar_verified_suspect VALUES (1, 'set', 0);
             INSERT INTO active_file_identities (
                 job_id, file_index, source_filename, current_filename,
                 classification_source
             ) VALUES (1, 0, 'payload.bin', 'payload.bin', 'declared');",
        )
        .await;

        run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .unwrap();

        let version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, CURRENT_SCHEMA_VERSION);
        assert!(!sqlite_table_exists(&pool, "active_segments").await);

        for table in [
            "active_file_progress",
            "active_files",
            "active_extracted",
            "active_detected_archives",
            "active_file_identities",
        ] {
            let sql = format!("SELECT COUNT(*) FROM {table}");
            let count: i64 = sqlx::query_scalar(AssertSqlSafe(sql.as_str()))
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(count, 0, "{table} should be cleared");
        }

        let active: (
            String,
            String,
            String,
            String,
            Option<String>,
            Option<f64>,
            Option<f64>,
        ) = sqlx::query_as(
            "SELECT status, download_state, post_state, run_state, error,
                        queued_repair_at_epoch_ms, queued_extract_at_epoch_ms
                 FROM active_jobs WHERE job_id = 1",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            active,
            (
                "queued".to_string(),
                "queued".to_string(),
                "idle".to_string(),
                "active".to_string(),
                None,
                None,
                None,
            )
        );

        let paused: PausedActiveJobRow = sqlx::query_as(
            "SELECT status, download_state, post_state, run_state, error,
                    queued_repair_at_epoch_ms, queued_extract_at_epoch_ms,
                    paused_resume_status, paused_resume_download_state,
                    paused_resume_post_state
             FROM active_jobs WHERE job_id = 2",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            paused,
            (
                "paused".to_string(),
                "queued".to_string(),
                "idle".to_string(),
                "paused".to_string(),
                None,
                None,
                None,
                Some("queued".to_string()),
                Some("queued".to_string()),
                Some("idle".to_string()),
            )
        );
    }

    #[tokio::test]
    async fn sqlite_history_attribute_migration_backfills_public_metadata() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(26), true)
            .await
            .unwrap();

        let metadata = weaver_json::to_string(&vec![
            ("*scryer_title_id".to_string(), "title-a".to_string()),
            (
                crate::history::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
                "req-1".to_string(),
            ),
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
        sqlx::query(
            "INSERT INTO job_history
                (job_id, name, status, total_bytes, downloaded_bytes,
                 optional_recovery_bytes, optional_recovery_downloaded_bytes,
                 failed_bytes, health, created_at, completed_at, metadata)
             VALUES (1, 'history', 'complete', 1, 1, 0, 0, 0, 1000, 10, 20, ?)",
        )
        .bind(metadata)
        .execute(&pool)
        .await
        .unwrap();

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            27,
            27,
        )
        .await
        .unwrap();

        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT key, value FROM job_history_attributes ORDER BY key")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            rows,
            vec![("*scryer_title_id".to_string(), "title-a".to_string())]
        );

        apply_version_range(
            &pool,
            &catalog,
            &payload,
            MigrationInstallKind::Upgrade,
            28,
            30,
        )
        .await
        .unwrap();

        let stored_metadata: String =
            sqlx::query_scalar("SELECT metadata FROM job_history WHERE job_id = 1")
                .fetch_one(&pool)
                .await
                .unwrap();
        let metadata_pairs: Vec<(String, String)> =
            weaver_json::from_str(&stored_metadata).unwrap();
        assert_eq!(
            metadata_pairs,
            vec![
                ("*scryer_title_id".to_string(), "title-a".to_string()),
                (
                    crate::history::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
                    "req-1".to_string()
                )
            ]
        );
    }

    #[tokio::test]
    async fn direct_upgrade_from_v3_adds_legacy_columns() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("legacy-v3.db");
        let pool = open_test_pool(&db_path).await;
        execute_batch(
            &pool,
            "CREATE TABLE schema_version (version INTEGER NOT NULL);
             INSERT INTO schema_version (version) VALUES (3);
             CREATE TABLE servers (
                 id                  INTEGER PRIMARY KEY NOT NULL,
                 host                TEXT NOT NULL,
                 port                INTEGER NOT NULL,
                 tls                 INTEGER NOT NULL DEFAULT 1,
                 username            TEXT,
                 password            TEXT,
                 connections         INTEGER NOT NULL DEFAULT 10,
                 active              INTEGER NOT NULL DEFAULT 1,
                 supports_pipelining INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE active_extraction_chunks (
                 job_id        INTEGER NOT NULL,
                 set_name      TEXT NOT NULL,
                 member_name   TEXT NOT NULL,
                 volume_index  INTEGER NOT NULL,
                 bytes_written INTEGER NOT NULL,
                 temp_path     TEXT NOT NULL,
                 verified      INTEGER NOT NULL DEFAULT 0,
                 PRIMARY KEY (job_id, set_name, member_name, volume_index)
              ) WITHOUT ROWID;",
        )
        .await;
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, CURRENT_SCHEMA_VERSION);

        assert_eq!(
            pragma_column_count(&pool, "servers", &["priority", "tls_ca_cert"]).await,
            2
        );
        // A later version drops the table these columns were added to.
        assert!(!sqlite_table_exists(&pool, "active_extraction_chunks").await);
    }

    #[tokio::test]
    async fn direct_upgrade_from_v20_runs_cleanup_and_backfill() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("legacy-v20.db");
        let nzb_path = temp.path().join("fixture.nzb");
        std::fs::write(&nzb_path, b"<nzb>fixture</nzb>").unwrap();

        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let metrics_cutoff_epoch_sec =
            now - crate::operations::metrics_store::RAW_METRICS_RETENTION_SECS;

        let pool = open_test_pool(&db_path).await;
        execute_batch(
            &pool,
            "PRAGMA journal_mode=WAL;
             CREATE TABLE schema_version (version INTEGER NOT NULL);
             INSERT INTO schema_version (version) VALUES (20);
             CREATE TABLE servers (
                 id                  INTEGER PRIMARY KEY NOT NULL,
                 host                TEXT NOT NULL,
                 port                INTEGER NOT NULL,
                 tls                 INTEGER NOT NULL DEFAULT 1,
                 username            TEXT,
                 password            TEXT,
                 connections         INTEGER NOT NULL DEFAULT 10,
                 active              INTEGER NOT NULL DEFAULT 1,
                 supports_pipelining INTEGER NOT NULL DEFAULT 0,
                 priority            INTEGER NOT NULL DEFAULT 0
             );
             CREATE TABLE job_history (
                 job_id           INTEGER PRIMARY KEY NOT NULL,
                 name             TEXT NOT NULL,
                 status           TEXT NOT NULL,
                 error_message    TEXT,
                 total_bytes      INTEGER NOT NULL DEFAULT 0,
                 downloaded_bytes INTEGER NOT NULL DEFAULT 0,
                 failed_bytes     INTEGER NOT NULL DEFAULT 0,
                 health           INTEGER NOT NULL DEFAULT 1000,
                 category         TEXT,
                 output_dir       TEXT,
                 nzb_path         TEXT,
                 created_at       INTEGER NOT NULL,
                 completed_at     INTEGER NOT NULL,
                 metadata         TEXT
             );
             CREATE TABLE active_jobs (
                 job_id       INTEGER PRIMARY KEY NOT NULL,
                 nzb_hash     BLOB NOT NULL,
                 nzb_path     TEXT NOT NULL,
                 output_dir   TEXT NOT NULL,
                 status       TEXT NOT NULL DEFAULT 'downloading',
                 error        TEXT,
                 created_at   INTEGER NOT NULL,
                 category     TEXT,
                 metadata     TEXT
             );
             CREATE TABLE integration_events (
                 id           INTEGER PRIMARY KEY AUTOINCREMENT,
                 timestamp    INTEGER NOT NULL,
                 kind         TEXT NOT NULL,
                 item_id      INTEGER,
                 payload_json TEXT NOT NULL
             );
              CREATE TABLE metrics_scrapes (
                  scraped_at_epoch_sec INTEGER PRIMARY KEY NOT NULL,
                  body_zstd            BLOB NOT NULL
              ) WITHOUT ROWID;",
        )
        .await;
        sqlx::query(
            "INSERT INTO servers (
                 id, host, port, tls, username, password, connections, active, supports_pipelining, priority
             ) VALUES (?, ?, ?, ?, NULL, NULL, ?, ?, ?, ?)",
        )
        .bind(1_i64)
        .bind("news.example.com")
        .bind(563_i64)
        .bind(1_i64)
        .bind(20_i64)
        .bind(1_i64)
        .bind(1_i64)
        .bind(0_i64)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO job_history (
                 job_id, name, status, error_message, total_bytes, downloaded_bytes,
                 failed_bytes, health, category, output_dir, nzb_path, created_at,
                 completed_at, metadata
             ) VALUES (
                 ?, ?, ?, NULL, 0, 0, 0, 1000, NULL, NULL, ?, ?, ?, NULL
             )",
        )
        .bind(41_i64)
        .bind("history")
        .bind("complete")
        .bind(nzb_path.to_string_lossy().to_string())
        .bind(now - 120)
        .bind(now - 60)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO active_jobs (
                 job_id, nzb_hash, nzb_path, output_dir, status, error, created_at, category, metadata
             ) VALUES (?, ?, ?, ?, ?, NULL, ?, NULL, NULL)",
        )
        .bind(42_i64)
        .bind(vec![1_u8, 2_u8, 3_u8])
        .bind(nzb_path.to_string_lossy().to_string())
        .bind(temp.path().join("out").to_string_lossy().to_string())
        .bind("downloading")
        .bind(now - 30)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO integration_events (timestamp, kind, item_id, payload_json)
             VALUES (?, ?, ?, ?)",
        )
        .bind(now * 1000)
        .bind("ITEM_CREATED")
        .bind(7_i64)
        .bind("{\"kind\":\"ITEM_CREATED\"}")
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO metrics_scrapes (scraped_at_epoch_sec, body_zstd) VALUES (?, ?)")
            .bind(metrics_cutoff_epoch_sec - 60)
            .bind(vec![1_u8])
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("INSERT INTO metrics_scrapes (scraped_at_epoch_sec, body_zstd) VALUES (?, ?)")
            .bind(metrics_cutoff_epoch_sec + 60)
            .bind(vec![2_u8])
            .execute(&pool)
            .await
            .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let expected_nzb_bytes =
            crate::ingest::load_persisted_nzb_storage_bytes(&nzb_path).unwrap();
        let pool = open_test_pool(&db_path).await;

        let version: i64 = sqlx::query_scalar("SELECT version FROM schema_version")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(version, CURRENT_SCHEMA_VERSION);

        let stamped: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(stamped, embedded_catalog().unwrap().migrations.len() as i64);

        let integration_events: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM integration_events")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(integration_events, 0);

        let legacy_metrics_tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'metrics_scrapes'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(legacy_metrics_tables, 0);

        let retained_metrics_history_chunks: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM metrics_history_chunks")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(retained_metrics_history_chunks, 0);

        assert_eq!(
            pragma_column_count(
                &pool,
                "job_history",
                &[
                    "optional_recovery_bytes",
                    "optional_recovery_downloaded_bytes",
                    "nzb_zstd"
                ]
            )
            .await,
            2
        );
        assert_eq!(
            pragma_column_count(
                &pool,
                "active_jobs",
                &[
                    "normalization_retried",
                    "queued_repair_at_epoch_ms",
                    "queued_extract_at_epoch_ms",
                    "paused_resume_status",
                    "download_state",
                    "post_state",
                    "run_state",
                    "paused_resume_download_state",
                    "paused_resume_post_state",
                ]
            )
            .await,
            9
        );

        let job_history_nzb: Vec<u8> =
            sqlx::query_scalar("SELECT nzb_zstd FROM job_nzbs WHERE job_id = 41")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(job_history_nzb, expected_nzb_bytes);

        let active_job_nzb: Vec<u8> =
            sqlx::query_scalar("SELECT nzb_zstd FROM job_nzbs WHERE job_id = 42")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(active_job_nzb, expected_nzb_bytes);
    }

    #[test]
    fn embedded_payload_checksum_validates() {
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        validate_payload_checksum(&catalog, &payload).unwrap();
    }

    #[tokio::test]
    async fn sqlite_migration_replay_skips_postgres_only_steps() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        ensure_migration_ledger_shape(&pool).await.unwrap();

        let payload = b"CREATE TABLE postgres_only_marker (id INTEGER PRIMARY KEY);";
        let migration = CompiledMigration {
            version: 9_999,
            description: "postgres only synthetic step".to_string(),
            key: "9999_postgres_only_synthetic_step".to_string(),
            filename: "synthetic.sql".to_string(),
            checksum_algo: ChecksumAlgorithm::Blake3,
            checksum: ChecksumAlgorithm::Blake3.digest(payload),
            legacy_line_ending_checksums: Vec::new(),
            steps: vec![CompiledMigrationStep::Sql {
                file: "synthetic.sql".to_string(),
                engine: EngineScope::Postgres,
                scope: StepScope::All,
                payload: PayloadSlice {
                    start: 0,
                    len: payload.len() as u64,
                },
            }],
        };

        apply_single_migration(
            &pool,
            &migration,
            payload,
            MigrationInstallKind::FreshInstall,
        )
        .await
        .unwrap();

        let marker_tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)
               FROM sqlite_master
              WHERE type = 'table'
                AND name = 'postgres_only_marker'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(marker_tables, 0);

        let stamped: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM _sqlx_migrations WHERE version = 9999")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stamped, 1);
    }

    // Migration 191 keeps every queued event and every result as a script's.
    #[tokio::test]
    async fn sqlite_migration_191_keeps_queued_events_and_results_as_scripts() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-queue-handlers.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(190), true)
            .await
            .unwrap();
        sqlx::query(
            "INSERT INTO script_event_queue (run_id, job_id, event, priority, seq, state, payload, created_at, occurrence)
             VALUES ('script-event-1', 5, 'NZB_ADDED', 3, 1, 'queued', '{}', 7, 0)",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO script_outputs (id, job_id, event, script, seq, raw_bytes, truncated, output, stored_bytes, result_json, status, created_at)
             VALUES ('script-output-1', 5, 'queue:NZB_ADDED', 'a.sh', 2, 0, 0, x'', 0, '{}', 'succeeded', 7)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let queued: (String, String, Option<i64>, i64, i64, Option<String>) = sqlx::query_as(
            "SELECT run_id, handler, handler_id, attempts, due_at, delivery_id FROM script_event_queue",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            queued,
            ("script-event-1".into(), "script".into(), None, 0, 0, None)
        );
        let result: (String, String, Option<i64>) =
            sqlx::query_as("SELECT id, handler, handler_id FROM script_outputs")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(result, ("script-output-1".into(), "script".into(), None));
        pool.close().await;
    }

    // Migration 184 drops what was on disk before a torrent, and keeps the
    // torrent as it was.
    #[tokio::test]
    async fn sqlite_migration_184_drops_what_was_there_before_a_torrent() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-adopted-dropped.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(183), true)
            .await
            .unwrap();
        for (job_id, adopted) in [(1, Some(r#"{"all_files":true,"dirs":[""]}"#)), (2, None)] {
            sqlx::query(
                "INSERT INTO torrents (job_id, infohash_v1, name, source, added_at_ms, state,
                                       adopted)
                 VALUES (?, ?, 'kept', 'metainfo', 7, 'seeding', ?)",
            )
            .bind(job_id)
            .bind(vec![job_id as u8; 20])
            .bind(adopted)
            .execute(&pool)
            .await
            .unwrap();
        }
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        assert_eq!(
            pragma_column_count(&pool, "torrents", &["adopted"]).await,
            0
        );
        let kept: Vec<(i64, String, i64, String)> =
            sqlx::query_as("SELECT job_id, name, added_at_ms, state FROM torrents ORDER BY job_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            kept,
            [1, 2].map(|id| (id, "kept".to_owned(), 7, "seeding".to_owned()))
        );
        pool.close().await;
    }

    // Migration 185 drops the lookup of history's files by path, and keeps
    // what each entry lists, read by its job.
    #[tokio::test]
    async fn sqlite_migration_185_drops_the_lookup_of_history_files_by_path() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-history-lookup-dropped.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(184), true)
            .await
            .unwrap();
        let indexes = "SELECT COUNT(*) FROM sqlite_master
                        WHERE type = 'index' AND name = 'idx_job_history_files_path'";
        let there: i64 = sqlx::query_scalar(indexes).fetch_one(&pool).await.unwrap();
        assert_eq!(there, 1);
        sqlx::query(
            "INSERT INTO job_history_files (job_id, path, whole)
             VALUES (1, '/files/a', 0), (2, '/files/a', 0)",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let there: i64 = sqlx::query_scalar(indexes).fetch_one(&pool).await.unwrap();
        assert_eq!(there, 0);
        let kept: Vec<(i64, String)> =
            sqlx::query_as("SELECT job_id, path FROM job_history_files ORDER BY job_id")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(kept, [1, 2].map(|id| (id, "/files/a".to_owned())));
        for query in [
            "SELECT job_id, path, whole FROM job_history_files WHERE job_id IN (1, 2)",
            "SELECT path FROM job_history_files \
              WHERE (job_id = 1 AND path = 'a') OR (job_id = 2 AND path = 'b')",
        ] {
            let plan = explain(&pool, query).await;
            assert!(
                !plan.iter().any(|step| step.starts_with("SCAN")),
                "{query}: {plan:?}"
            );
        }
        pool.close().await;
    }

    // Every row of `sql`, each as one text.
    async fn texts(pool: &SqlitePool, sql: &'static str) -> Vec<String> {
        sqlx::query_scalar(sql).fetch_all(pool).await.unwrap()
    }

    #[tokio::test]
    async fn sqlite_migration_189_keeps_every_instance_and_what_refers_to_it() {
        // Written against the order of their ids, so an order taken from the
        // key shows.
        const INSTANCES: &str =
            "SELECT id || '|' || name || '|' || script || '|' || trigger_kind || '|'
                    || trigger_detail || '|' || enabled || '|' || blocking || '|'
                    || COALESCE(timeout_seconds, 'none') || '|' || schedule_days || '|'
                    || schedule_times || '|' || run_at_startup || '|' || run_order || '|'
                    || created_at_ms || '|' || updated_at_ms
             FROM script_instances ORDER BY rowid";
        const INPUTS: &str = "SELECT instance_id || '|' || name || '|' || value || '|'
                    || COALESCE(secret_id, 'none') || '|' || COALESCE(sealed_value, 'none')
                    || '|' || position
             FROM script_instance_inputs ORDER BY rowid";
        const CATEGORIES: &str = "SELECT instance_id || '|' || category
             FROM script_instance_categories ORDER BY rowid";
        const FEEDS: &str = "SELECT feed_id || '|' || instance_id || '|' || run_order
             FROM feed_scripts ORDER BY rowid";
        const OUTPUTS: &str = "SELECT id || '|' || COALESCE(job_id, 'none') || '|' || event || '|'
                    || script || '|' || seq || '|' || raw_bytes || '|' || truncated || '|'
                    || hex(output) || '|' || stored_bytes || '|' || result_json || '|'
                    || status || '|' || created_at || '|' || COALESCE(instance_id, 'none')
             FROM script_outputs ORDER BY rowid";
        // Without the index migration 191 adds to the outputs.
        const INDEXES: &str = "SELECT name || '|' || tbl_name || '|' || COALESCE(sql, 'key')
             FROM sqlite_master
             WHERE type = 'index' AND name NOT LIKE 'sqlite_autoindex%'
               AND name <> 'script_outputs_target_seq'
               AND tbl_name IN ('script_instances', 'script_instance_inputs',
                                'script_instance_categories', 'feed_scripts', 'script_outputs')
             ORDER BY name";
        // Without the webhooks migration 192 adds, and the finished Usenet
        // jobs and what is left out of migration 202.
        const REFERENCES: &str = "SELECT m.name || '|' || f.\"from\" || '|' || f.\"table\" || '|'
                    || f.\"to\" || '|' || f.on_delete
             FROM sqlite_master m JOIN pragma_foreign_key_list(m.name) f
             WHERE m.type = 'table' AND m.name NOT LIKE 'webhook%'
               AND m.name NOT LIKE 'cross_seed_usenet%'
               AND m.name NOT LIKE 'cross_seed_excluded%'
               AND m.name NOT IN ('search_source_secrets', 'rss_feed_secrets',
                                  'script_instance_input_secrets', 'dns_server_list_secrets',
                                  'setting_secrets', 'rule_script_runs') ORDER BY 1";
        const ALL: [&str; 7] = [
            INSTANCES, INPUTS, CATEGORIES, FEEDS, OUTPUTS, INDEXES, REFERENCES,
        ];
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("rule-trigger.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(188), true)
            .await
            .unwrap();
        sqlx::raw_sql(
            "INSERT INTO script_instances VALUES
                 ('z', 'After', 'a.sh', 'post_processing', '', 1, 1, 60, '', '', 0, 4, 1, 2),
                 ('m', 'Added', 'b.sh', 'queue', 'NZB_ADDED', 0, 0, NULL, '', '', 0, 3, 3, 4),
                 ('a', 'Scan', 'c.sh', 'scan', '', 1, 1, NULL, '', '', 0, 2, 5, 6),
                 ('k', 'Night', 'd.sh', 'schedule', '', 1, 0, 9, 'mon', '07:00', 1, 1, 7, 8),
                 ('b', 'Feed', 'e.sh', 'feed', '', 1, 1, NULL, '', '', 0, 0, 9, 10);
             INSERT INTO secrets VALUES ('s', 'Key', 'key', 'sealed-key', 1, 1);
             INSERT INTO script_instance_inputs VALUES
                 ('z', 'Plain', 'value', NULL, NULL, 1),
                 ('z', 'Linked', '', 's', NULL, 0),
                 ('b', 'Sealed', '', NULL, 'sealed-own', 0);
             INSERT INTO script_instance_categories VALUES ('z', 'tv'), ('m', 'books');
             INSERT INTO rss_feeds (id, name, url) VALUES (7, 'feed', 'https://example.invalid/');
             INSERT INTO feed_scripts VALUES (7, 'b', 0);
             INSERT INTO script_outputs VALUES
                 ('two', 1, 'post_processing', 'a.sh', 2, 3, 0, X'0102', 2, '{}', 'succeeded', 5, 'z'),
                 ('one', NULL, 'feed:7', 'e.sh', 1, 3, 1, X'03', 1, '{}', 'failed', 4, 'b'),
                 ('old', 1, 'scan', 'gone.sh', 3, 0, 0, X'', 0, '{}', 'succeeded', 6, NULL);",
        )
        .execute(&pool)
        .await
        .unwrap();
        let mut before = Vec::new();
        for sql in ALL {
            before.push(texts(&pool, sql).await);
        }
        assert_eq!(
            before.iter().take(5).map(Vec::len).collect::<Vec<_>>(),
            [5, 3, 2, 1, 3]
        );
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        for (sql, before) in ALL.into_iter().zip(before) {
            assert_eq!(texts(&pool, sql).await, before, "{sql}");
        }
        assert!(
            sqlx::query("PRAGMA foreign_key_check")
                .fetch_all(&pool)
                .await
                .unwrap()
                .is_empty()
        );
        let add = "INSERT INTO script_instances
                       (id, name, script, trigger_kind, enabled, blocking, run_order,
                        created_at_ms, updated_at_ms)
                   VALUES (?, 'n', 'f.sh', ?, 1, 1, 5, 1, 1)";
        sqlx::query(add)
            .bind("r")
            .bind("rule")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            sqlx::query(add)
                .bind("x")
                .bind("cron")
                .execute(&pool)
                .await
                .is_err()
        );
        pool.close().await;
    }

    // Migration 190 adds the folders scripts may write, with none in it.
    #[tokio::test]
    async fn sqlite_migration_190_adds_the_script_folders() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("pre-script-folders.db");
        let pool = open_test_pool(&db_path).await;
        let catalog = embedded_catalog().unwrap();
        let payload = embedded_payload_bytes().unwrap();
        replay_catalog_into_fresh_db(&pool, &catalog, &payload, Some(189), true)
            .await
            .unwrap();
        pool.close().await;

        run_embedded_migrations_on_path_blocking(&db_path).unwrap();

        let pool = open_test_pool(&db_path).await;
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM script_confinement_paths")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, 0);
        for (place, inserted) in [(0, true), (0, false)] {
            let result = sqlx::query(
                "INSERT INTO script_confinement_paths (position, path) VALUES (?, '/library')",
            )
            .bind(place)
            .execute(&pool)
            .await;
            assert_eq!(result.is_ok(), inserted);
        }
        pool.close().await;
    }

    // A connection caches the schema it last read; a migration that drops a
    // column added through another connection fails on that cache.
    #[tokio::test]
    async fn a_migration_drops_a_column_another_connection_added() {
        use sqlx::Connection as _;
        let dir = tempfile::tempdir().unwrap();
        let url = format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("stale.db").display()
        );
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .unwrap();
        ensure_migration_ledger_shape(&pool).await.unwrap();
        sqlx::raw_sql("CREATE TABLE stale (id INTEGER PRIMARY KEY);")
            .execute(&pool)
            .await
            .unwrap();
        let mut other = sqlx::SqliteConnection::connect(&url).await.unwrap();
        sqlx::raw_sql("ALTER TABLE stale ADD COLUMN gone INTEGER;")
            .execute(&mut other)
            .await
            .unwrap();
        other.close().await.unwrap();

        let payload = b"ALTER TABLE stale DROP COLUMN gone;";
        let migration = CompiledMigration {
            version: 9_998,
            description: "drops a column another connection added".to_string(),
            key: "9998_drop_gone".to_string(),
            filename: "synthetic.sql".to_string(),
            checksum_algo: ChecksumAlgorithm::Blake3,
            checksum: ChecksumAlgorithm::Blake3.digest(payload),
            legacy_line_ending_checksums: Vec::new(),
            steps: vec![CompiledMigrationStep::Sql {
                file: "synthetic.sql".to_string(),
                engine: EngineScope::Sqlite,
                scope: StepScope::All,
                payload: PayloadSlice {
                    start: 0,
                    len: payload.len() as u64,
                },
            }],
        };
        apply_single_migration(&pool, &migration, payload, MigrationInstallKind::Upgrade)
            .await
            .unwrap();

        let columns: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pragma_table_info('stale') WHERE name = 'gone'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(columns, 0);
    }

    #[tokio::test]
    async fn apply_rejects_failed_migration_rows_before_replay() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        let catalog = embedded_catalog().unwrap();
        ensure_migration_ledger_shape(&pool).await.unwrap();
        let migration = catalog.find_migration(21).unwrap();

        sqlx::query(
            "INSERT INTO _sqlx_migrations
                (version, description, success, checksum, execution_time, checksum_algo)
             VALUES (?1, ?2, 0, ?3, 0, ?4)",
        )
        .bind(migration.version)
        .bind(&migration.description)
        .bind(&migration.checksum)
        .bind(migration.checksum_algo.as_str())
        .execute(&pool)
        .await
        .unwrap();

        let error = run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .unwrap_err();
        let message = error.to_string();
        assert!(message.contains("failed migration version 21"));
        assert!(message.contains("_sqlx_migrations"));
    }

    #[test]
    fn checksum_algorithm_name_is_explicit() {
        assert_eq!(ChecksumAlgorithm::Blake3.as_str(), "blake3");
    }

    #[test]
    fn superseded_v27_ledger_checksum_is_accepted_but_current_uses_normal_path() {
        // A pre-edit weaver-v0.6.9 install stores this blake3 checksum for
        // migration 27 in its ledger. Editing 0027's Postgres payload changes the
        // embedded checksum, so this historical value must remain acceptable via
        // the amnesty or every already-upgraded install would fail startup.
        const V27_PRE_EDIT_CHECKSUM_HEX: &str =
            "e05da91d94e32687581efb95f0cbeb0562d3aa5617d74b2d3254395f3ea1d286";
        let old_checksum = (0..V27_PRE_EDIT_CHECKSUM_HEX.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&V27_PRE_EDIT_CHECKSUM_HEX[i..i + 2], 16).unwrap())
            .collect::<Vec<u8>>();

        assert!(crate::migration_assets::is_superseded_migration_checksum(
            27,
            "blake3",
            &old_checksum
        ));

        // The current embedded checksum is different and is NOT itself in the
        // amnesty list (it validates through the normal equality path).
        let catalog = embedded_catalog().unwrap();
        let current = catalog.find_migration(27).unwrap();
        assert_ne!(
            crate::migration_assets::checksum_hex(&current.checksum),
            V27_PRE_EDIT_CHECKSUM_HEX
        );
        assert!(!crate::migration_assets::is_superseded_migration_checksum(
            27,
            current.checksum_algo.as_str(),
            &current.checksum
        ));

        // The amnesty is exact: a wrong version or a random checksum is rejected.
        assert!(!crate::migration_assets::is_superseded_migration_checksum(
            26,
            "blake3",
            &old_checksum
        ));
        assert!(!crate::migration_assets::is_superseded_migration_checksum(
            27,
            "blake3",
            &[0xAB; 32]
        ));
    }

    // A database written by a build whose checkout carried CRLF SQL (the
    // released Windows binary) must open under a build from an LF checkout,
    // and must come out of that startup holding the canonical checksum so the
    // next open takes the plain equality path.
    #[tokio::test]
    async fn legacy_line_ending_ledger_checksum_opens_and_is_healed() {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .unwrap();

        let catalog = embedded_catalog().unwrap();
        // Pick a migration whose body actually has line breaks, so a CRLF form
        // exists at all.
        let migration = catalog
            .migrations
            .iter()
            .find(|migration| !migration.legacy_line_ending_checksums.is_empty())
            .expect("at least one embedded migration must have a CRLF variant");
        let legacy = migration.legacy_line_ending_checksums[0].clone();
        assert_ne!(legacy, migration.checksum);

        sqlx::query("UPDATE _sqlx_migrations SET checksum = ?1 WHERE version = ?2")
            .bind(&legacy)
            .bind(migration.version)
            .execute(&pool)
            .await
            .unwrap();

        run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .expect("a CRLF-era ledger checksum must be accepted");

        let healed: Vec<u8> =
            sqlx::query_scalar("SELECT checksum FROM _sqlx_migrations WHERE version = ?1")
                .bind(migration.version)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            healed, migration.checksum,
            "the ledger must be rewritten to the canonical checksum"
        );

        // And the amnesty stays narrow: a body that is genuinely different
        // still fails.
        sqlx::query("UPDATE _sqlx_migrations SET checksum = ?1 WHERE version = ?2")
            .bind(vec![0xABu8; 32])
            .bind(migration.version)
            .execute(&pool)
            .await
            .unwrap();
        let err = run_embedded_migrations(&pool, MigrationMode::Apply)
            .await
            .expect_err("an unrelated checksum must still be rejected");
        assert!(
            err.to_string().contains("checksum mismatch"),
            "unexpected error: {err}"
        );
    }

    async fn pragma_column_count(pool: &sqlx::SqlitePool, table: &str, columns: &[&str]) -> i64 {
        let joined = columns
            .iter()
            .map(|column| format!("'{column}'"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql =
            format!("SELECT COUNT(*) FROM pragma_table_info('{table}') WHERE name IN ({joined})");
        sqlx::query_scalar(AssertSqlSafe(sql))
            .fetch_one(pool)
            .await
            .unwrap()
    }

    // The batched held-path writes and the tag reads that replaced the
    // per-torrent statements and the whole-table read each go through a
    // key or index of the current schema, with no table walked and no sort.
    #[tokio::test]
    async fn held_path_batches_and_tag_reads_are_served_by_keys() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("current.db");
        run_embedded_migrations_on_path_blocking(&db_path).unwrap();
        let pool = open_test_pool(&db_path).await;
        for (query, step) in [
            (
                "DELETE FROM torrent_held_paths WHERE job_id IN (1, 2, 3)",
                "SEARCH torrent_held_paths USING INDEX sqlite_autoindex_torrent_held_paths_1 (job_id=?)",
            ),
            (
                "UPDATE torrents SET held_set = 1 WHERE job_id IN (1, 2, 3)",
                "USING INTEGER PRIMARY KEY (rowid=?)",
            ),
            (
                "SELECT tag FROM job_tags WHERE job_id = 7",
                "USING COVERING INDEX sqlite_autoindex_job_tags_1 (job_id=?)",
            ),
            (
                "SELECT tag, COUNT(*) AS jobs FROM job_tags GROUP BY tag",
                "USING COVERING INDEX idx_job_tags_tag",
            ),
        ] {
            let plan = explain(&pool, query).await;
            assert!(
                plan.iter().any(|detail| detail.contains(step)),
                "{query}: {plan:?}"
            );
            assert!(
                !plan.iter().any(|detail| detail.contains("TEMP B-TREE")),
                "{query}: {plan:?}"
            );
        }
        pool.close().await;
    }
}
