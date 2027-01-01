// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::faults::{BackupFault, RestoreWarning};
use super::*;
use crate::history::event_kind::{EventKind, StoredEventKind};
use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::history::queries::HistoryQueries;
use crate::history::timeline::HistoryTimelineQueries;
use crate::jobs::queries::JobsQueries;
use crate::operations::backup::OperationsBackupLogicalInternalQueries;
use crate::operations::recovery::credentials::StoredCredentialQueries;
use crate::servers::persistence::ServersPersistenceInternalQueries;
use crate::servers::queries::ServersQueries;
use crate::servers::repository::ServersRepositoryQueries;
use crate::settings::persistence::SettingsPersistenceQueries;
use crate::settings::queries::SettingsQueries;
use crate::settings::service::SettingsServiceQueries;
use crate::tags::TagsQueries;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc as StdArc;
use weaver_server_base::date_text::{Fraction, UtcMark, rfc3339};
use weaver_server_db::persistence::WriteLabel;

use crate::JobHistoryRow;
use crate::categories::CategoryConfig;
use crate::jobs::stored_word::StoredWord;
use crate::operations::backup::manifest::BackupInstanceSecrets;
use crate::persistence::sql_runtime::{SqlConn, SqlEngine, SqlRuntime};
use crate::settings::Config;
use crate::{PipelineMetrics, SharedPipelineState};
use tokio::sync::{RwLock, broadcast};

#[derive(Clone)]
struct RuntimeCapture {
    state: SharedPipelineState,
}

impl Default for RuntimeCapture {
    fn default() -> Self {
        Self {
            state: SharedPipelineState::new(PipelineMetrics::new(), vec![]),
        }
    }
}

fn open_temp_db() -> Database {
    Database::open_in_memory().unwrap()
}

fn execute_sql(db: &Database, statements: Vec<&'static str>) {
    let store = db.datastore();
    db.run_sql_blocking_local(move || async move {
        SqlRuntime::run_serialized_sqlite_connection(
            &store,
            WriteLabel::Test,
            |mut connection| async move {
                let mut conn = SqlConn::Sqlite(&mut connection);
                for statement in statements {
                    conn.execute(statement, &[]).await?;
                }
                Ok(())
            },
        )
        .await
    })
    .unwrap();
}

fn query_count(db: &Database, table: &'static str) -> i64 {
    let store = db.datastore();
    db.run_sql_blocking_local(move || async move {
        let query = format!("SELECT COUNT(*) FROM {table}");
        SqlRuntime::fetch_optional(store.read_exec(), &query, &[])
            .await?
            .expect("count row")
            .i64_at(0)
    })
    .unwrap()
}

fn build_service(
    mut db: Database,
    mut config: Config,
) -> (
    BackupService,
    RuntimeCapture,
    StdArc<crate::servers::transfer_policy::ServerTransferPolicyRegistry>,
) {
    if db.encryption_key().is_none() {
        db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
    }
    let capture = RuntimeCapture::default();
    let transfer_policy = StdArc::new(
        crate::servers::transfer_policy::ServerTransferPolicyRegistry::new(
            db.clone(),
            &config.servers,
        )
        .unwrap(),
    );
    let restore_locator_dir = db
        .database_target()
        .sqlite_path()
        .ok()
        .flatten()
        .and_then(|path| path.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from(&config.data_dir));
    // Persisted source paths remain portable fixture values; retained archives
    // live in this test database's isolated directory.
    if config.data_dir == "/old/data" {
        config.data_dir = restore_locator_dir.display().to_string();
    }
    let shared_config = StdArc::new(RwLock::new(config));
    let handle = test_scheduler_handle(capture.clone());
    handle.set_server_transfer_policy(StdArc::clone(&transfer_policy));
    let rss = RssService::new(handle.clone(), shared_config.clone(), db.clone());
    (
        BackupService::new(handle, shared_config, db, rss, restore_locator_dir),
        capture,
        transfer_policy,
    )
}

fn test_scheduler_handle(capture: RuntimeCapture) -> SchedulerHandle {
    let (events, _) = broadcast::channel(16);
    SchedulerHandle::new(events, capture.state)
}

fn sample_server(id: u32) -> crate::servers::ServerConfig {
    crate::servers::ServerConfig {
        id,
        host: format!("news-{id}.example.com"),
        port: 563,
        tls: true,
        username: None,
        password: None,
        connections: 2,
        active: true,
        supports_pipelining: true,
        pipelining_depth: None,
        tls_name_mismatch_certificate_der: None,
        posting_allowed: false,
        priority: 0,
        backfill: false,
        retention_days: 0,
        max_download_speed: 0,
        download_quota: crate::servers::ServerDownloadQuotaConfig::default(),
        tls_ca_cert: None,
    }
}

fn sample_config() -> Config {
    Config {
        upload_cap: None,
        seeding: None,
        torrent: Default::default(),
        posting: Default::default(),
        data_dir: "/old/data".into(),
        hardware_profile: None,
        intermediate_dir: Some("/old/data/intermediate".into()),
        complete_dir: Some("/old/data/complete".into()),
        servers: vec![],
        categories: vec![
            CategoryConfig {
                share_dest: None,
                incomplete: Default::default(),
                content_layout: None,
                upload_cap: Default::default(),
                seeding: None,
                torrent_route: false,
                unpack: None,
                id: 1,
                name: "tv".into(),
                dest_dir: Some("/old/data/complete/tv".into()),
                aliases: String::new(),
            },
            CategoryConfig {
                share_dest: None,
                incomplete: Default::default(),
                content_layout: None,
                upload_cap: Default::default(),
                seeding: None,
                torrent_route: false,
                unpack: None,
                id: 2,
                name: "movies".into(),
                dest_dir: Some("/mnt/media/movies".into()),
                aliases: String::new(),
            },
        ],
        retry: None,
        bandwidth: crate::proxies::Bandwidth {
            download_bps: Some(1234),
            upload_bps: None,
            split: None,
        },
        propagation_delay_secs: None,
        max_concurrent_nzbs: None,
        cleanup_after_extract: Some(true),
        delete_failed_job_files: None,
        history_retention_days: None,
        watch_folder: crate::watch_folder::WatchFolderConfig::default(),
        duplicate_policy: Default::default(),
        direct_store: None,
        delivery_naming: None,
        metrics: Default::default(),
        config_path: None,
    }
}

fn populate_source_db(db: &Database) {
    db.save_config(&sample_config()).unwrap();
    db.insert_job_history(&JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: 41,
        job_hash: None,
        name: "Backup Fixture".into(),
        status: crate::jobs::model::HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 10,
        downloaded_bytes: 10,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: Some("tv".into()),
        output_dir: Some("/old/data/complete/tv/fixture".into()),
        nzb_path: None,
        created_at: 1,
        completed_at: 2,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
}

#[test]
fn external_category_paths_require_manual_mapping() {
    let config = sample_config();
    let remaps = required_category_remaps(&config);
    assert_eq!(remaps.len(), 1);
    assert_eq!(remaps[0].category_name, "movies");
}

#[tokio::test]
async fn password_protected_backup_roundtrip_inspects() {
    let source_db = open_temp_db();
    populate_source_db(&source_db);
    let (service, _, _) = build_service(source_db, sample_config());

    let artifact = service
        .create_backup(Some("secret-pass".into()))
        .await
        .unwrap();
    assert!(artifact.filename.ends_with(".enc"));
    assert!(service.backups().await.unwrap().is_empty());
    let artifact_path = artifact.path.clone();

    let temp = tempfile::NamedTempFile::new().unwrap();
    std::fs::copy(&artifact.path, temp.path()).unwrap();
    drop(artifact);
    assert!(!artifact_path.exists());

    let inspect = service
        .inspect_backup(temp.path(), Some("secret-pass".into()))
        .await
        .unwrap();
    assert_eq!(
        inspect.manifest.scope.known(),
        Some(BackupScope::StableState)
    );
    assert_eq!(inspect.required_category_remaps.len(), 1);
    assert_eq!(inspect.required_category_remaps[0].category_name, "movies");

    let error = service
        .inspect_backup(temp.path(), Some("wrong-pass".into()))
        .await
        .unwrap_err();
    assert!(
        matches!(error, BackupServiceError::InvalidPassword),
        "{error:?}"
    );
}

#[tokio::test]
async fn logical_v2_postgres_source_restores_to_sqlite_and_postgres() {
    let Some((source_db, admin, schema)) =
        open_postgres_backup_test_db("logical_postgres_source").await
    else {
        return;
    };
    populate_source_db(&source_db);
    let (source_service, _, _) = build_service(source_db.clone(), sample_config());
    let artifact = source_service
        .create_backup(Some("cross-engine-secret".into()))
        .await
        .unwrap();
    let inspect = source_service
        .inspect_backup(&artifact.path, Some("cross-engine-secret".into()))
        .await
        .unwrap();
    assert_eq!(
        inspect.manifest.source_engine.known(),
        Some(SqlEngine::Postgres)
    );

    let target_root = tempfile::tempdir().unwrap();
    let target_db = open_temp_db();
    let mut target_config = sample_config();
    target_config.data_dir = target_root.path().to_string_lossy().into_owned();
    let (target_service, _, _) = build_service(target_db.clone(), target_config);
    target_service
        .restore_backup(
            &artifact.path,
            Some("cross-engine-secret".into()),
            RestoreOptions {
                data_dir: target_root.path().to_string_lossy().into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: vec![CategoryRemapInput {
                    category_name: "movies".into(),
                    new_dest_dir: target_root
                        .path()
                        .join("complete/movies")
                        .to_string_lossy()
                        .into_owned(),
                }],
            },
        )
        .await
        .unwrap();
    drop(target_service);
    let (restored, outcome) = apply_pending_restore(target_db, target_root.path()).unwrap();
    assert!(outcome.is_some());
    assert_eq!(
        restored.get_job_history(41).unwrap().unwrap().output_dir,
        Some(
            target_root
                .path()
                .join("complete/tv/fixture")
                .to_string_lossy()
                .into_owned()
        )
    );

    let Some((postgres_target, target_admin, target_schema)) =
        open_postgres_backup_test_db("logical_postgres_target").await
    else {
        panic!("PostgreSQL source was available but a target schema could not be created");
    };
    let postgres_root = tempfile::tempdir().unwrap();
    let mut postgres_config = sample_config();
    postgres_config.data_dir = postgres_root.path().to_string_lossy().into_owned();
    let (postgres_service, _, _) = build_service(postgres_target.clone(), postgres_config);
    postgres_service
        .restore_backup(
            &artifact.path,
            Some("cross-engine-secret".into()),
            RestoreOptions {
                data_dir: postgres_root.path().to_string_lossy().into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: vec![CategoryRemapInput {
                    category_name: "movies".into(),
                    new_dest_dir: postgres_root
                        .path()
                        .join("complete/movies")
                        .to_string_lossy()
                        .into_owned(),
                }],
            },
        )
        .await
        .unwrap();
    drop(postgres_service);
    let (postgres_restored, outcome) =
        apply_pending_restore(postgres_target, postgres_root.path()).unwrap();
    assert!(outcome.is_some());
    assert_eq!(
        postgres_restored
            .get_job_history(41)
            .unwrap()
            .unwrap()
            .output_dir,
        Some(
            postgres_root
                .path()
                .join("complete/tv/fixture")
                .to_string_lossy()
                .into_owned()
        )
    );
    drop(postgres_restored);
    drop_postgres_backup_test_schema(target_admin, target_schema).await;

    drop(source_service);
    drop(source_db);
    drop_postgres_backup_test_schema(admin, schema).await;
}

#[tokio::test]
async fn logical_backup_rejects_a_master_key_that_cannot_decrypt_its_data() {
    let mut source_db = open_temp_db();
    source_db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
    let mut config = sample_config();
    let mut server = sample_server(1);
    server.username = Some("backup-user".into());
    server.password = Some("backup-password".into());
    config.servers = vec![server];
    source_db.save_config(&config).unwrap();
    let (service, _, _) = build_service(source_db, config);
    let artifact = service
        .create_backup(Some("secret-pass".into()))
        .await
        .unwrap();

    let unpacked = tempfile::tempdir().unwrap();
    let mut manifest =
        archive::unpack_bundle_archive(&artifact.path, unpacked.path(), Some("secret-pass".into()))
            .unwrap();
    let secrets = BackupInstanceSecrets {
        encryption_master_key: crate::persistence::encryption::EncryptionKey::generate()
            .to_base64(),
        key_source: StoredWord::read("test".into()),
    };
    let secrets_bytes = weaver_json::to_vec_pretty(&secrets).unwrap();
    std::fs::write(
        unpacked.path().join("instance-secrets.json"),
        &secrets_bytes,
    )
    .unwrap();
    manifest.part_checksums.insert(
        "instance-secrets.json".into(),
        blake3::hash(&secrets_bytes).to_hex().to_string(),
    );
    std::fs::write(
        unpacked.path().join("manifest.json"),
        weaver_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    // The archive writer renames its staging file over the destination, which
    // Windows refuses while another handle holds that destination open.
    let tampered_dir = tempfile::tempdir().unwrap();
    let tampered = tampered_dir.path().join("tampered.enc");
    archive::write_bundle_archive(&tampered, "secret-pass", unpacked.path()).unwrap();

    let error = service
        .inspect_backup(&tampered, Some("secret-pass".into()))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            BackupServiceError::Validation(BackupFault::DataNotOfItsKey(_))
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn logical_backup_preserves_only_terminal_duplicate_identity_graphs() {
    let source_db = open_temp_db();
    source_db.save_config(&sample_config()).unwrap();
    execute_sql(
        &source_db,
        vec![
            "INSERT INTO duplicate_job_snapshots
                (job_id, lifecycle, normalized_name, admission_action, origin, created_at, updated_at)
             VALUES (20001, 'succeeded', 'terminal', 'accept', 'api', 1, 1)",
            "INSERT INTO duplicate_job_snapshots
                (job_id, lifecycle, normalized_name, admission_action, origin, created_at, updated_at)
             VALUES (20002, 'active', 'active', 'accept', 'api', 1, 1)",
            "INSERT INTO job_fingerprints
                (job_id, fingerprint_kind, fingerprint_version, fingerprint_digest, created_at)
             VALUES (20001, 'name', 1, X'01', 1)",
            "INSERT INTO job_fingerprints
                (job_id, fingerprint_kind, fingerprint_version, fingerprint_digest, created_at)
             VALUES (20002, 'name', 1, X'02', 1)",
            "INSERT INTO duplicate_admission_claims
                (fingerprint_kind, fingerprint_version, fingerprint_digest, job_id, claimed_at)
             VALUES ('name', 1, X'01', 20001, 1)",
            "INSERT INTO duplicate_admission_claims
                (fingerprint_kind, fingerprint_version, fingerprint_digest, job_id, claimed_at)
             VALUES ('name', 1, X'02', 20002, 1)",
            "INSERT INTO submission_idempotency
                (caller_scope, idempotency_key, request_hash, job_id, created_at)
             VALUES ('admin', 'terminal', X'01', 20001, 1)",
            "INSERT INTO submission_idempotency
                (caller_scope, idempotency_key, request_hash, job_id, created_at)
             VALUES ('admin', 'active', X'02', 20002, 1)",
            "INSERT INTO semantic_duplicate_groups
                (group_id, normalized_key, created_at, updated_at)
             VALUES (1, 'group', 1, 1)",
            "INSERT INTO semantic_duplicate_candidates
                (job_id, group_id, score, candidate_state, created_at, updated_at)
             VALUES (20001, 1, 100, 'active', 1, 1)",
            "INSERT INTO semantic_duplicate_candidates
                (job_id, group_id, score, candidate_state, created_at, updated_at)
             VALUES (20002, 1, 90, 'active', 1, 1)",
            "INSERT INTO semantic_duplicate_candidate_attributes (job_id, position, key, value)
             VALUES (20001, 0, 'b', '2'), (20001, 1, 'a', '1'), (20002, 0, 'c', '3')",
            "INSERT INTO forgotten_duplicate_identities (job_id, forgotten_at)
             VALUES (19999, 1)",
        ],
    );
    let (source_service, _, _) = build_service(source_db, sample_config());
    let artifact = source_service
        .create_backup(Some("duplicate-secret".into()))
        .await
        .unwrap();

    let target_root = tempfile::tempdir().unwrap();
    let target_db = open_temp_db();
    let mut target_config = sample_config();
    target_config.data_dir = target_root.path().to_string_lossy().into_owned();
    let (target_service, _, _) = build_service(target_db.clone(), target_config);
    target_service
        .restore_backup(
            &artifact.path,
            Some("duplicate-secret".into()),
            RestoreOptions {
                data_dir: target_root.path().to_string_lossy().into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: vec![CategoryRemapInput {
                    category_name: "movies".into(),
                    new_dest_dir: target_root
                        .path()
                        .join("movies")
                        .to_string_lossy()
                        .into_owned(),
                }],
            },
        )
        .await
        .unwrap();
    drop(target_service);
    let (restored, outcome) = apply_pending_restore(target_db, target_root.path()).unwrap();
    assert!(outcome.is_some());

    for table in [
        "duplicate_job_snapshots",
        "job_fingerprints",
        "duplicate_admission_claims",
        "submission_idempotency",
        "semantic_duplicate_groups",
        "semantic_duplicate_candidates",
        "forgotten_duplicate_identities",
    ] {
        assert_eq!(query_count(&restored, table), 1, "{table}");
    }
    // The terminal candidate's two attributes, not the active one's.
    assert_eq!(
        query_count(&restored, "semantic_duplicate_candidate_attributes"),
        2
    );
    assert!(restored.initialize_next_job_id_counter().unwrap() > 20001);
}

// A candidate whose history entry retention pruned keeps its identity with
// its stored source cleared, and a backup of it restores the same.
#[tokio::test]
async fn logical_backup_restores_a_pruned_candidate_without_its_source() {
    let source_db = open_temp_db();
    source_db.save_config(&sample_config()).unwrap();
    execute_sql(
        &source_db,
        vec![
            "INSERT INTO duplicate_job_snapshots
                (job_id, lifecycle, normalized_name, admission_action, origin, created_at, updated_at)
             VALUES (20001, 'succeeded', 'terminal', 'accept', 'api', 1, 1)",
            "INSERT INTO semantic_duplicate_groups
                (group_id, normalized_key, created_at, updated_at)
             VALUES (1, 'group', 1, 1)",
            "INSERT INTO semantic_duplicate_candidates
                (job_id, group_id, score, candidate_state, source_nzb_zstd, source_filename,
                 source_password, source_category, created_at, updated_at)
             VALUES (20001, 1, 100, 'active', X'01', 'pruned.nzb', 'secret', 'movies', 1, 1)",
            "INSERT INTO semantic_duplicate_candidate_attributes (job_id, position, key, value)
             VALUES (20001, 0, 'a', '1')",
        ],
    );
    source_db.insert_job_history(&finished_job(20001)).unwrap();
    source_db
        .delete_job_histories(
            &[crate::JobId(20001)],
            crate::DuplicateIdentityOnDelete::Keep,
        )
        .unwrap();
    let (source_service, _, _) = build_service(source_db, sample_config());
    let artifact = source_service
        .create_backup(Some("pruned-secret".into()))
        .await
        .unwrap();

    let target_root = tempfile::tempdir().unwrap();
    let target_db = open_temp_db();
    let mut target_config = sample_config();
    target_config.data_dir = target_root.path().to_string_lossy().into_owned();
    let (target_service, _, _) = build_service(target_db.clone(), target_config);
    target_service
        .restore_backup(
            &artifact.path,
            Some("pruned-secret".into()),
            RestoreOptions {
                data_dir: target_root.path().to_string_lossy().into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: vec![CategoryRemapInput {
                    category_name: "movies".into(),
                    new_dest_dir: target_root
                        .path()
                        .join("movies")
                        .to_string_lossy()
                        .into_owned(),
                }],
            },
        )
        .await
        .unwrap();
    drop(target_service);
    let (restored, outcome) = apply_pending_restore(target_db, target_root.path()).unwrap();
    assert!(outcome.is_some());

    assert_eq!(query_count(&restored, "job_history"), 0);
    assert_eq!(query_count(&restored, "semantic_duplicate_candidates"), 1);
    assert_eq!(
        query_count(&restored, "semantic_duplicate_candidate_attributes"),
        0
    );
    let store = restored.datastore();
    let cleared = restored
        .run_sql_blocking_local(move || async move {
            SqlRuntime::fetch_optional(
                store.read_exec(),
                "SELECT COUNT(*) FROM semantic_duplicate_candidates
                  WHERE job_id = 20001 AND score = 100 AND source_nzb_zstd IS NULL
                    AND source_filename IS NULL AND source_password IS NULL
                    AND source_category IS NULL",
                &[],
            )
            .await?
            .expect("count row")
            .i64_at(0)
        })
        .unwrap();
    assert_eq!(cleared, 1);
    restored.migrate_plaintext_credentials().unwrap();
    restored
        .validate_encrypted_credentials(restored.encryption_key().unwrap())
        .unwrap();
}

#[tokio::test]
async fn a_failed_database_import_leaves_the_restore_pending_and_recoverable() {
    let source_root = tempfile::tempdir().unwrap();
    let mut source_config = sample_config();
    source_config.data_dir = source_root.path().to_string_lossy().into_owned();
    for category in &mut source_config.categories {
        category.dest_dir = Some(
            source_root
                .path()
                .join("complete")
                .join(&category.name)
                .to_string_lossy()
                .into_owned(),
        );
    }
    let source_db = open_temp_db();
    populate_source_db(&source_db);
    source_db.save_config(&source_config).unwrap();
    let (source_service, _, _) = build_service(source_db, source_config.clone());
    let artifact = source_service
        .create_backup(Some("backup-secret".into()))
        .await
        .unwrap();
    let archive = tempfile::NamedTempFile::new().unwrap();
    std::fs::copy(&artifact.path, archive.path()).unwrap();

    let target_root = tempfile::tempdir().unwrap();
    let target_db_path = target_root.path().join("target.db");
    let target_db = Database::open(&target_db_path).unwrap();
    let mut target_config = source_config;
    target_config.data_dir = target_root.path().to_string_lossy().into_owned();
    let (target_service, _, _) = build_service(target_db.clone(), target_config);
    target_service
        .restore_backup(
            archive.path(),
            Some("backup-secret".into()),
            RestoreOptions {
                data_dir: target_root.path().to_string_lossy().into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: ["tv", "movies"]
                    .into_iter()
                    .map(|category_name| CategoryRemapInput {
                        category_name: category_name.into(),
                        new_dest_dir: target_root
                            .path()
                            .join("complete")
                            .join(category_name)
                            .to_string_lossy()
                            .into_owned(),
                    })
                    .collect(),
            },
        )
        .await
        .unwrap();

    super::pending::set_restore_test_fail_database_import(true);
    assert!(apply_pending_restore(target_db, target_root.path()).is_err());
    let pending = super::pending::pending_restore_status(target_root.path()).unwrap();
    assert!(
        pending.error.is_some(),
        "a failed import must leave the pending restore visible so it can be retried"
    );

    let reopened = Database::open(&target_db_path).unwrap();
    assert!(apply_pending_restore(reopened, target_root.path()).is_ok());
}

#[tokio::test]
async fn plaintext_archive_cannot_claim_the_bundle_v2_format() {
    let root = tempfile::tempdir().unwrap();
    let source_db = Database::open(&root.path().join("source.db")).unwrap();
    source_db.save_config(&sample_config()).unwrap();
    let exported_db = root.path().join("backup.db");
    source_db.export_stable_state(&exported_db).unwrap();
    let mut manifest: BackupManifest = weaver_json::from_slice(&plain_test_manifest()).unwrap();
    manifest.format_version =
        super::manifest::BackupFormatVersion::Named(super::manifest::BundleFormat::V2.into());
    let archive_path = root.path().join("ambiguous-v2.tar.zst");
    archive::write_plain_archive(&archive_path, &manifest, &exported_db).unwrap();

    let target_db = open_temp_db();
    let (service, _, _) = build_service(target_db, sample_config());
    let error = service
        .inspect_backup(&archive_path, None)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        BackupServiceError::UnsupportedFormat(ref format)
            if format == super::manifest::BACKUP_FORMAT_VERSION
    ));
}

#[tokio::test]
async fn legacy_plaintext_archive_rejects_trailing_bytes() {
    use std::io::Write as _;

    let root = tempfile::tempdir().unwrap();
    let source_db = Database::open(&root.path().join("source.db")).unwrap();
    source_db.save_config(&sample_config()).unwrap();
    let exported_db = root.path().join("backup.db");
    source_db.export_stable_state(&exported_db).unwrap();
    let manifest: BackupManifest = weaver_json::from_slice(&plain_test_manifest()).unwrap();
    let archive_path = root.path().join("legacy-trailing.tar.zst");
    archive::write_plain_archive(&archive_path, &manifest, &exported_db).unwrap();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&archive_path)
        .unwrap()
        .write_all(b"undeclared trailing bytes")
        .unwrap();

    let target_db = open_temp_db();
    let (service, _, _) = build_service(target_db, sample_config());
    let error = service
        .inspect_backup(&archive_path, None)
        .await
        .unwrap_err();

    let message = error.to_string();
    assert!(
        message.contains("zstd")
            || message.contains("frame")
            || message.contains("Unknown frame descriptor"),
        "unexpected trailing-data error: {message}"
    );
}

#[tokio::test]
async fn new_backup_requires_a_nonblank_password() {
    let source_db = open_temp_db();
    populate_source_db(&source_db);
    let (service, _, _) = build_service(source_db, sample_config());

    assert!(matches!(
        service.create_backup(None).await,
        Err(BackupServiceError::PasswordRequired)
    ));
    assert!(matches!(
        service.create_backup(Some("   ".into())).await,
        Err(BackupServiceError::PasswordRequired)
    ));
}

// The SQLite export reads through one read-only snapshot transaction on the
// live WAL database instead of a `VACUUM INTO` copy. This pins the property
// that decision relies on: rows committed while the export is running must
// not appear partially, so every exported `job_events` row still references
// an exported `job_history` job.
#[tokio::test]
async fn sqlite_export_snapshot_stays_closed_while_history_grows_concurrently() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let root = tempfile::tempdir().unwrap();
    let db = Database::open(&root.path().join("source.db")).unwrap();
    populate_source_db(&db);
    for sequence in 0..500_i64 {
        db.insert_job_event(41, sequence, EventKind::DownloadStarted, "seed event", None)
            .unwrap();
    }

    let stop = StdArc::new(AtomicBool::new(false));
    let writer_stop = StdArc::clone(&stop);
    let writer_db = db.clone();
    let writer = std::thread::spawn(move || {
        let mut inserted = 0_u64;
        while !writer_stop.load(Ordering::Acquire) {
            let job_id = 50_000 + inserted;
            writer_db
                .insert_job_history(&JobHistoryRow {
                    output_share: None,
                    failure: None,
                    protocol: crate::jobs::Protocol::Nzb,
                    job_id,
                    job_hash: None,
                    name: format!("Concurrent Fixture {job_id}"),
                    status: crate::jobs::model::HistoryStatus::Complete,
                    failure_cause: None,
                    error_message: None,
                    total_bytes: 1,
                    downloaded_bytes: 1,
                    optional_recovery_bytes: 0,
                    optional_recovery_downloaded_bytes: 0,
                    failed_bytes: 0,
                    health: 1000,
                    category: None,
                    output_dir: None,
                    nzb_path: None,
                    created_at: 1,
                    completed_at: 2,
                    metadata: Default::default(),
                    server_attribution: None,
                    archived_at: None,
                })
                .unwrap();
            writer_db
                .insert_job_event(
                    job_id,
                    1,
                    EventKind::DownloadStarted,
                    "concurrent event",
                    None,
                )
                .unwrap();
            inserted += 1;
        }
        inserted
    });

    let export_db = db.clone();
    let export = tokio::task::spawn_blocking(move || export_db.export_logical_backup())
        .await
        .unwrap()
        .unwrap();
    stop.store(true, Ordering::Release);
    let concurrent_rows = writer.join().unwrap();
    assert!(concurrent_rows > 0, "concurrent writer never inserted");

    let staging = export.staging.path();
    let history_ids = logical::read_table_objects(staging, "job_history")
        .unwrap()
        .into_iter()
        .map(|row| {
            row.get("job_id")
                .and_then(serde_json::Value::as_i64)
                .unwrap()
        })
        .collect::<std::collections::BTreeSet<_>>();
    let event_job_ids = logical::read_table_objects(staging, "job_events")
        .unwrap()
        .into_iter()
        .map(|row| {
            row.get("job_id")
                .and_then(serde_json::Value::as_i64)
                .unwrap()
        })
        .collect::<std::collections::BTreeSet<_>>();

    assert!(history_ids.contains(&41));
    assert!(
        event_job_ids.is_subset(&history_ids),
        "exported events reference jobs missing from the snapshot: {:?}",
        event_job_ids.difference(&history_ids).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn backup_flushes_live_server_download_usage_before_export() {
    let source_db = open_temp_db();
    let mut config = sample_config();
    config.servers = vec![sample_server(7)];
    source_db.save_config(&config).unwrap();
    let (service, _, transfer_policy) = build_service(source_db.clone(), config);

    let control = transfer_policy
        .transfer_registry()
        .control(weaver_nntp::transfer::StableServerId(7));
    let mut permit = control.try_reserve(0).unwrap();
    permit.record_blocking(4_321);
    drop(permit);
    assert!(
        source_db
            .server_download_usage(7)
            .unwrap()
            .is_none_or(|usage| usage.lifetime_bytes == 0)
    );

    let artifact = service
        .create_backup(Some("backup-secret".into()))
        .await
        .unwrap();
    let archive = tempfile::NamedTempFile::new().unwrap();
    std::fs::copy(&artifact.path, archive.path()).unwrap();
    let unpacked = tempfile::tempdir().unwrap();
    archive::unpack_bundle_archive(
        archive.path(),
        unpacked.path(),
        Some("backup-secret".into()),
    )
    .unwrap();
    let rows = logical::read_table_objects(unpacked.path(), "server_download_usage").unwrap();
    let usage = rows
        .iter()
        .find(|row| row.get("server_id").and_then(serde_json::Value::as_i64) == Some(7))
        .unwrap();
    assert_eq!(
        usage
            .get("lifetime_bytes")
            .and_then(serde_json::Value::as_i64),
        Some(4_321)
    );
}

#[tokio::test]
async fn backup_waits_for_queued_database_writes_before_opening_its_snapshot() {
    let source_db = open_temp_db();
    populate_source_db(&source_db);
    let (service, _, _) = build_service(source_db.clone(), sample_config());
    let (started_tx, started_rx) = std::sync::mpsc::sync_channel(0);
    let (release_tx, release_rx) = std::sync::mpsc::sync_channel(0);
    source_db
        .try_queue_write(WriteLabel::Test, move |_db| {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        })
        .unwrap();
    source_db
        .try_queue_write(WriteLabel::Test, move |db| {
            db.insert_job_event(
                41,
                99,
                StoredEventKind::of_stored("backup_flush"),
                "queued write reached the backup snapshot",
                None,
            )
        })
        .unwrap();
    tokio::task::spawn_blocking(move || started_rx.recv())
        .await
        .unwrap()
        .unwrap();

    let task = tokio::spawn(async move {
        service
            .create_backup(Some("queued-write-secret".into()))
            .await
    });
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    assert!(
        !task.is_finished(),
        "backup must wait for the ordered writer queue"
    );
    release_tx.send(()).unwrap();
    let artifact = task.await.unwrap().unwrap();

    let unpacked = tempfile::tempdir().unwrap();
    archive::unpack_bundle_archive(
        &artifact.path,
        unpacked.path(),
        Some("queued-write-secret".into()),
    )
    .unwrap();
    let rows = logical::read_table_objects(unpacked.path(), "job_events").unwrap();
    assert!(rows.iter().any(|row| {
        row.get("message").and_then(serde_json::Value::as_str)
            == Some("queued write reached the backup snapshot")
    }));
}

#[tokio::test]
#[ignore = "100k-row streaming backup stress"]
async fn logical_export_streams_one_hundred_thousand_rows() {
    let source_db = open_temp_db();
    populate_source_db(&source_db);
    execute_sql(
        &source_db,
        vec![
            "WITH digits(value) AS (
                 VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)
             )
             INSERT INTO job_events (job_id, timestamp, kind, message, file_id)
             SELECT 41,
                    a.value + 10 * b.value + 100 * c.value
                        + 1000 * d.value + 10000 * e.value,
                    'info',
                    'backup streaming stress event',
                    NULL
               FROM digits a
               CROSS JOIN digits b
               CROSS JOIN digits c
               CROSS JOIN digits d
               CROSS JOIN digits e",
        ],
    );
    let (service, _, _) = build_service(source_db, sample_config());

    let artifact = service
        .create_backup(Some("streaming-stress-secret".into()))
        .await
        .unwrap();
    let unpacked = tempfile::tempdir().unwrap();
    let manifest = archive::unpack_bundle_archive(
        &artifact.path,
        unpacked.path(),
        Some("streaming-stress-secret".into()),
    )
    .unwrap();

    assert_eq!(manifest.tables["job_events"].rows, 100_000);
}

#[test]
fn logical_table_rows_may_exceed_sixteen_mib_within_the_backup_limit() {
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join("tables")).unwrap();
    let payload = "x".repeat(16 * 1024 * 1024 + 1);
    let row = serde_json::json!({ "payload": payload });
    let mut bytes = serde_json::to_vec(&row).unwrap();
    bytes.push(b'\n');
    let checksum = blake3::hash(&bytes).to_hex().to_string();
    std::fs::write(root.path().join("tables/large.ndjson"), bytes).unwrap();
    let expected = BTreeMap::from([(
        "large".into(),
        logical::TablePartMetadata {
            rows: 1,
            columns: vec!["payload".into()],
            checksum,
        },
    )]);

    logical::verify_table_parts(root.path(), &expected).unwrap();
    let rows = logical::read_table_objects(root.path(), "large").unwrap();
    assert_eq!(
        rows[0]
            .get("payload")
            .and_then(serde_json::Value::as_str)
            .map(str::len),
        Some(16 * 1024 * 1024 + 1)
    );
}

#[test]
fn background_egress_usage_keeps_a_restore_target_pristine() {
    let db = open_temp_db();
    db.save_config(&Config {
        servers: vec![sample_server(1)],
        ..sample_config()
    })
    .unwrap();
    let usage = crate::servers::ServerDownloadUsage {
        server_id: 0,
        lifetime_bytes: 45_890,
        quota_baseline_bytes: 0,
        window_start: None,
        window_end: None,
        updated_at: jiff::Timestamp::now(),
    };
    db.upsert_egress_download_usage(&usage).unwrap();
    assert!(db.restore_target_is_pristine().unwrap());

    // NNTP download usage must still prevent replacing a used instance,
    // even if its quota was reset and no job rows remain.
    db.upsert_server_download_usage(&crate::servers::ServerDownloadUsage {
        server_id: 1,
        quota_baseline_bytes: usage.lifetime_bytes,
        ..usage
    })
    .unwrap();
    assert!(!db.restore_target_is_pristine().unwrap());
}

#[test]
fn durable_duplicate_identity_makes_a_restore_target_non_pristine() {
    let db = open_temp_db();
    assert!(db.restore_target_is_pristine().unwrap());
    execute_sql(
        &db,
        vec![
            "INSERT INTO forgotten_duplicate_identities (job_id, forgotten_at)
             VALUES (29999, 1)",
        ],
    );
    assert!(!db.restore_target_is_pristine().unwrap());
    assert_eq!(db.max_job_id_all().unwrap(), 29_999);
    assert_eq!(db.initialize_next_job_id_counter().unwrap(), 30_000);
}

fn write_plain_test_archive(path: &Path, entries: &[(&str, &[u8])]) {
    let file = File::create(path).unwrap();
    let encoder = zstd::stream::write::Encoder::new(file, 1).unwrap();
    let mut tar = tar::Builder::new(encoder);
    for (name, bytes) in entries {
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tar.append_data(&mut header, *name, *bytes).unwrap();
    }
    let encoder = tar.into_inner().unwrap();
    encoder.finish().unwrap();
}

fn write_plain_test_archive_with_extra_header(path: &Path, header: &tar::Header) {
    write_plain_test_archive_with_extra_entry(path, header, std::io::empty());
}

fn write_plain_test_archive_with_extra_entry(
    path: &Path,
    header: &tar::Header,
    payload: impl std::io::Read,
) {
    let file = File::create(path).unwrap();
    let encoder = zstd::stream::write::Encoder::new(file, 1).unwrap();
    let mut tar = tar::Builder::new(encoder);
    for (name, bytes) in [
        ("manifest.json", plain_test_manifest()),
        ("backup.db", b"sqlite".to_vec()),
    ] {
        let mut regular = tar::Header::new_gnu();
        regular.set_size(bytes.len() as u64);
        regular.set_mode(0o644);
        regular.set_cksum();
        tar.append_data(&mut regular, name, bytes.as_slice())
            .unwrap();
    }
    tar.append(header, payload).unwrap();
    let encoder = tar.into_inner().unwrap();
    encoder.finish().unwrap();
}

fn plain_test_manifest() -> Vec<u8> {
    weaver_json::to_vec(&weaver_json::json!({
        "format_version": 1,
        "scope": BackupScope::StableState.as_str(),
        "created_at_epoch_ms": 0,
        "weaver_schema_version": 0,
        "included_tables": [],
        "source_paths": {
            "data_dir": "/data",
            "intermediate_dir": "/data/intermediate",
            "complete_dir": "/data/complete"
        },
        "encrypted": false,
        "managed_packages": [],
        "notes": []
    }))
    .unwrap()
}

#[test]
fn unpack_plain_archive_rejects_unexpected_entries() {
    let tempdir = tempfile::tempdir().unwrap();
    let archive_path = tempdir.path().join("bad.tar.zst");
    let output_dir = tempdir.path().join("out");
    std::fs::create_dir(&output_dir).unwrap();

    let manifest = plain_test_manifest();
    write_plain_test_archive(
        &archive_path,
        &[
            ("manifest.json", manifest.as_slice()),
            ("backup.db", b"sqlite".as_slice()),
            ("extra.txt", b"nope".as_slice()),
        ],
    );

    let error = archive::unpack_plain_archive(&archive_path, &output_dir).unwrap_err();
    assert!(error.to_string().contains("unexpected entry extra.txt"));
    assert!(!output_dir.join("extra.txt").exists());
}

#[test]
fn unpack_plain_archive_rejects_duplicate_entries() {
    let tempdir = tempfile::tempdir().unwrap();
    let archive_path = tempdir.path().join("duplicate.tar.zst");
    let output_dir = tempdir.path().join("out");
    std::fs::create_dir(&output_dir).unwrap();
    let manifest = plain_test_manifest();
    write_plain_test_archive(
        &archive_path,
        &[
            ("manifest.json", manifest.as_slice()),
            ("backup.db", b"first".as_slice()),
            ("backup.db", b"second".as_slice()),
        ],
    );

    let error = archive::unpack_plain_archive(&archive_path, &output_dir).unwrap_err();
    assert!(error.to_string().contains("duplicate path"));
}

#[test]
fn unpack_plain_archive_rejects_links() {
    let tempdir = tempfile::tempdir().unwrap();
    let archive_path = tempdir.path().join("link.tar.zst");
    let output_dir = tempdir.path().join("out");
    std::fs::create_dir(&output_dir).unwrap();
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(tar::EntryType::Symlink);
    header.set_path("managed-link").unwrap();
    header.set_link_name("backup.db").unwrap();
    header.set_size(0);
    header.set_mode(0o777);
    header.set_cksum();
    write_plain_test_archive_with_extra_header(&archive_path, &header);

    let error = archive::unpack_plain_archive(&archive_path, &output_dir).unwrap_err();
    assert!(error.to_string().contains("unsupported entry"));
    assert!(!output_dir.join("managed-link").exists());
}

#[test]
fn unpack_plain_archive_rejects_gnu_long_name_metadata() {
    let tempdir = tempfile::tempdir().unwrap();
    let archive_path = tempdir.path().join("long-name.tar.zst");
    let output_dir = tempdir.path().join("out");
    std::fs::create_dir(&output_dir).unwrap();
    let payload = vec![b'a'; 4098];
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(tar::EntryType::GNULongName);
    header.set_size(payload.len() as u64);
    header.set_mode(0o600);
    header.set_cksum();
    write_plain_test_archive_with_extra_entry(
        &archive_path,
        &header,
        std::io::Cursor::new(payload),
    );

    let error = archive::unpack_plain_archive(&archive_path, &output_dir).unwrap_err();
    assert!(error.to_string().contains("unsupported entry"));
}

#[test]
fn unpack_plain_archive_rejects_traversal() {
    let tempdir = tempfile::tempdir().unwrap();
    let archive_path = tempdir.path().join("traversal.tar.zst");
    let output_dir = tempdir.path().join("out");
    std::fs::create_dir(&output_dir).unwrap();
    let mut header = tar::Header::new_gnu();
    header.set_entry_type(tar::EntryType::Regular);
    header.set_size(0);
    header.set_mode(0o644);
    header.as_mut_bytes()[..9].copy_from_slice(b"../escape");
    header.set_cksum();
    write_plain_test_archive_with_extra_header(&archive_path, &header);

    let error = archive::unpack_plain_archive(&archive_path, &output_dir).unwrap_err();
    assert!(error.to_string().contains("unsafe or duplicate path"));
    assert!(!tempdir.path().join("escape").exists());
}

#[test]
fn unpack_plain_archive_requires_manifest() {
    let tempdir = tempfile::tempdir().unwrap();
    let archive_path = tempdir.path().join("missing-manifest.tar.zst");
    let output_dir = tempdir.path().join("out");
    std::fs::create_dir(&output_dir).unwrap();
    write_plain_test_archive(&archive_path, &[("backup.db", b"sqlite".as_slice())]);

    let error = archive::unpack_plain_archive(&archive_path, &output_dir).unwrap_err();

    assert!(error.to_string().contains("missing manifest.json"));
}

#[test]
fn unpack_plain_archive_requires_backup_db() {
    let tempdir = tempfile::tempdir().unwrap();
    let archive_path = tempdir.path().join("missing-db.tar.zst");
    let output_dir = tempdir.path().join("out");
    std::fs::create_dir(&output_dir).unwrap();
    let manifest = plain_test_manifest();
    write_plain_test_archive(&archive_path, &[("manifest.json", manifest.as_slice())]);

    let error = archive::unpack_plain_archive(&archive_path, &output_dir).unwrap_err();

    assert!(error.to_string().contains("missing backup.db"));
}

#[tokio::test]
async fn restore_requires_category_remap_for_external_paths() {
    let source_db = open_temp_db();
    populate_source_db(&source_db);
    let (source_service, _, _) = build_service(source_db, sample_config());

    let artifact = source_service
        .create_backup(Some("backup-secret".into()))
        .await
        .unwrap();
    let archive = tempfile::NamedTempFile::new().unwrap();
    std::fs::copy(&artifact.path, archive.path()).unwrap();

    let target_db = open_temp_db();
    target_db
        .save_config(&Config {
            upload_cap: None,
            seeding: None,
            torrent: Default::default(),
            posting: Default::default(),
            data_dir: "/bootstrap".into(),
            hardware_profile: None,
            intermediate_dir: None,
            complete_dir: None,
            servers: vec![],
            categories: vec![],
            retry: None,
            bandwidth: Default::default(),
            propagation_delay_secs: None,
            max_concurrent_nzbs: None,
            cleanup_after_extract: Some(true),
            delete_failed_job_files: None,
            history_retention_days: None,
            watch_folder: crate::watch_folder::WatchFolderConfig::default(),
            duplicate_policy: Default::default(),
            direct_store: None,
            delivery_naming: None,
            metrics: Default::default(),
            config_path: None,
        })
        .unwrap();

    let (target_service, _, _) = build_service(
        target_db.clone(),
        Config {
            upload_cap: None,
            seeding: None,
            torrent: Default::default(),
            posting: Default::default(),
            data_dir: "/bootstrap".into(),
            hardware_profile: None,
            intermediate_dir: None,
            complete_dir: None,
            servers: vec![],
            categories: vec![],
            retry: None,
            bandwidth: Default::default(),
            propagation_delay_secs: None,
            max_concurrent_nzbs: None,
            cleanup_after_extract: Some(true),
            delete_failed_job_files: None,
            history_retention_days: None,
            watch_folder: crate::watch_folder::WatchFolderConfig::default(),
            duplicate_policy: Default::default(),
            direct_store: None,
            delivery_naming: None,
            metrics: Default::default(),
            config_path: None,
        },
    );

    // The restore target has to be absolute on the host running the test.
    let new_data = tempfile::tempdir().unwrap();
    let err = target_service
        .restore_backup(
            archive.path(),
            Some("backup-secret".into()),
            RestoreOptions {
                data_dir: new_data.path().to_string_lossy().into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: vec![],
            },
        )
        .await
        .unwrap_err();

    assert!(matches!(
        err,
        BackupServiceError::MissingCategoryRemaps(ref names) if names == "movies"
    ));
    assert_eq!(target_db.load_config().unwrap().data_dir, "/bootstrap");
    assert!(
        target_db
            .list_job_history(&HistoryFilter::default())
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn logical_restore_persists_selected_paths_when_source_used_defaults() {
    let source_db = open_temp_db();
    populate_source_db(&source_db);
    let mut source_config = sample_config();
    source_config.intermediate_dir = None;
    source_config.complete_dir = None;
    source_db.save_config(&source_config).unwrap();
    let (source_service, _, _) = build_service(source_db, source_config);
    let artifact = source_service
        .create_backup(Some("path-secret".into()))
        .await
        .unwrap();

    let target_root = tempfile::tempdir().unwrap();
    let restored_root = target_root.path().join("restored");
    let intermediate = target_root.path().join("custom-work");
    let complete = target_root.path().join("custom-complete");
    let target_db = open_temp_db();
    let mut target_config = sample_config();
    target_config.data_dir = target_root.path().to_string_lossy().into_owned();
    let (target_service, _, _) = build_service(target_db.clone(), target_config);
    target_service
        .restore_backup(
            &artifact.path,
            Some("path-secret".into()),
            RestoreOptions {
                data_dir: restored_root.to_string_lossy().into_owned(),
                intermediate_dir: Some(intermediate.to_string_lossy().into_owned()),
                complete_dir: Some(complete.to_string_lossy().into_owned()),
                category_remaps: vec![CategoryRemapInput {
                    category_name: "movies".into(),
                    new_dest_dir: target_root
                        .path()
                        .join("movies")
                        .to_string_lossy()
                        .into_owned(),
                }],
            },
        )
        .await
        .unwrap();
    drop(target_service);

    let (restored_db, outcome) = apply_pending_restore(target_db, target_root.path()).unwrap();
    assert!(outcome.is_some());
    let restored = restored_db.load_config().unwrap();
    assert_eq!(restored.intermediate_dir.as_deref(), intermediate.to_str());
    assert_eq!(restored.complete_dir.as_deref(), complete.to_str());
    assert_eq!(
        restored
            .categories
            .iter()
            .find(|category| category.name == "tv")
            .and_then(|category| category.dest_dir.as_deref()),
        complete.join("tv").to_str()
    );
}

#[tokio::test]
async fn a_restore_brings_back_history_tags_and_every_tag_made() {
    let source_db = open_temp_db();
    populate_source_db(&source_db);
    let history = crate::jobs::JobId(41);
    source_db.add_job_tags(&[history], ["kept"]).unwrap();
    // A queued job does not come back, so neither do its tags.
    source_db
        .tag_new_job(crate::jobs::JobId(500), ["queued"])
        .unwrap();
    source_db.create_tags(["spare"]).unwrap();
    let (source_service, _, _) = build_service(source_db, sample_config());
    let artifact = source_service
        .create_backup(Some("tag-secret".into()))
        .await
        .unwrap();

    let target_root = tempfile::tempdir().unwrap();
    let target_db = open_temp_db();
    let mut target_config = sample_config();
    target_config.data_dir = target_root.path().to_string_lossy().into_owned();
    let (target_service, _, _) = build_service(target_db.clone(), target_config);
    target_service
        .restore_backup(
            &artifact.path,
            Some("tag-secret".into()),
            RestoreOptions {
                data_dir: target_root
                    .path()
                    .join("restored")
                    .to_string_lossy()
                    .into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: vec![CategoryRemapInput {
                    category_name: "movies".into(),
                    new_dest_dir: target_root
                        .path()
                        .join("movies")
                        .to_string_lossy()
                        .into_owned(),
                }],
            },
        )
        .await
        .unwrap();
    drop(target_service);

    let (restored_db, outcome) = apply_pending_restore(target_db, target_root.path()).unwrap();
    assert!(outcome.is_some());
    assert_eq!(restored_db.job_tags(history).unwrap(), ["kept"]);
    assert!(
        restored_db
            .job_tags(crate::jobs::JobId(500))
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        restored_db.tag_snapshot().unwrap().made(),
        ["kept", "queued", "spare"]
    );
}

// A restore brings back what posting is set to: a server's leave to post
// and its posting route, the switch, the defaults and the profiles. An
// upload job, settled or not, is reset by the catalog's rule and does not
// come back.
#[tokio::test]
async fn a_restore_brings_back_posting_settings_and_routes_but_no_upload_job() {
    use crate::posting::store::{
        NewUploadJob, PostingSettings, PostingStore, RunTotals, Settle, UploadCounters, UploadKind,
        UploadStatus,
    };
    use crate::proxies::{
        Consumer, LegPath, ProxiesPersistenceQueries, RouteLeg, RoutingPolicy, SYSTEM_EGRESS_ID,
    };

    let source_db = open_temp_db();
    let mut source_config = sample_config();
    let mut server = sample_server(1);
    server.posting_allowed = true;
    source_config.servers = vec![server];
    source_config.posting.enabled = true;
    source_db.save_config(&source_config).unwrap();
    let route = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: SYSTEM_EGRESS_ID,
            weight: 100,
            path: LegPath::Direct,
        }],
        ..Default::default()
    };
    source_db
        .save_proxy_routing_policy(Consumer::Post(1), &route)
        .unwrap();
    // As stored: saving fills in the route's DNS profile.
    let route = source_db
        .saved_routing_policy(Consumer::Post(1))
        .unwrap()
        .unwrap();
    let posting = PostingStore::new(source_db.clone());
    let defaults = PostingSettings {
        groups: Some(vec!["alt.binaries.test".into()]),
        from: Some("poster <poster@example.com>".into()),
        ..Default::default()
    };
    posting.save_defaults(&defaults).unwrap();
    let profile = PostingSettings {
        groups: Some(vec!["alt.binaries.misc".into()]),
        ..Default::default()
    };
    posting.save_profile("public", &profile, &[]).unwrap();
    let job = posting
        .create(NewUploadJob {
            kind: UploadKind::Usenet,
            name: "settled".into(),
            created_at: 1,
            profile_name: Some("public".into()),
            base_dir: "/old/data/upload".into(),
            total_bytes: 10,
            total_articles: 1,
            staging_bytes: 0,
            plan_format: 1,
            plan: vec![1],
            tags: vec!["posted".into()],
            servers: Vec::new(),
            password: None,
        })
        .unwrap();
    posting.start(job, 2, "/old/data/intermediate").unwrap();
    posting
        .settle(
            job,
            Settle {
                status: UploadStatus::Posted,
                settled_at: 3,
                counters: UploadCounters {
                    posted_articles: 1,
                    ..Default::default()
                },
                totals: Some(RunTotals {
                    bytes: 10,
                    articles: 1,
                }),
                error: None,
                failure: None,
                nzb: None,
            },
        )
        .unwrap();
    assert!(posting.job(job).unwrap().is_some());
    let (source_service, _, _) = build_service(source_db, source_config);
    let artifact = source_service
        .create_backup(Some("posting-secret".into()))
        .await
        .unwrap();

    let target_root = tempfile::tempdir().unwrap();
    let target_db = open_temp_db();
    let mut target_config = sample_config();
    target_config.data_dir = target_root.path().to_string_lossy().into_owned();
    let (target_service, _, _) = build_service(target_db.clone(), target_config);
    target_service
        .restore_backup(
            &artifact.path,
            Some("posting-secret".into()),
            RestoreOptions {
                data_dir: target_root
                    .path()
                    .join("restored")
                    .to_string_lossy()
                    .into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: vec![CategoryRemapInput {
                    category_name: "movies".into(),
                    new_dest_dir: target_root
                        .path()
                        .join("movies")
                        .to_string_lossy()
                        .into_owned(),
                }],
            },
        )
        .await
        .unwrap();
    drop(target_service);

    let (restored_db, outcome) = apply_pending_restore(target_db, target_root.path()).unwrap();
    assert!(outcome.is_some());
    let config = restored_db.load_config().unwrap();
    assert!(config.posting.enabled);
    assert_eq!(config.servers.len(), 1);
    assert!(config.servers[0].posting_allowed);
    assert_eq!(
        restored_db.saved_routing_policy(Consumer::Post(1)).unwrap(),
        Some(route)
    );
    let restored = PostingStore::new(restored_db.clone());
    assert_eq!(restored.defaults().unwrap(), defaults);
    let profiles = restored.profiles().unwrap();
    assert_eq!(profiles.len(), 1);
    assert_eq!(profiles[0].name, "public");
    assert_eq!(profiles[0].settings, profile);
    assert_eq!(restored.job(job).unwrap(), None);
    assert_eq!(query_count(&restored_db, "upload_jobs"), 0);
    assert_eq!(query_count(&restored_db, "upload_job_state"), 0);
    assert_eq!(query_count(&restored_db, "upload_torrents"), 0);
    assert_eq!(query_count(&restored_db, "upload_torrent_texts"), 0);
}

#[tokio::test]
async fn staged_restore_rewrites_paths_without_mutating_the_live_runtime() {
    let source_db = open_temp_db();
    populate_source_db(&source_db);
    let mut source_config = sample_config();
    source_config.servers = vec![sample_server(7), sample_server(8)];
    source_db.save_config(&source_config).unwrap();
    let (source_service, _, source_policy) = build_service(source_db, source_config);
    let source_control = source_policy
        .transfer_registry()
        .control(weaver_nntp::transfer::StableServerId(7));
    let mut source_permit = source_control.try_reserve(0).unwrap();
    source_permit.record_blocking(9_000);
    drop(source_permit);
    let stray_source_control = source_policy
        .transfer_registry()
        .control(weaver_nntp::transfer::StableServerId(8));
    let mut stray_source_permit = stray_source_control.try_reserve(0).unwrap();
    stray_source_permit.record_blocking(1_000);
    drop(stray_source_permit);

    let artifact = source_service
        .create_backup(Some("backup-secret".into()))
        .await
        .unwrap();
    let archive = tempfile::NamedTempFile::new().unwrap();
    std::fs::copy(&artifact.path, archive.path()).unwrap();

    let target_root = tempfile::tempdir().unwrap();
    let restored_root = target_root.path().join("restored");
    let movies_root = target_root.path().join("media").join("movies");
    let mut bootstrap = sample_config();
    bootstrap.data_dir = target_root.path().to_string_lossy().into_owned();
    bootstrap.intermediate_dir = None;
    bootstrap.complete_dir = None;
    bootstrap.servers = vec![sample_server(7)];
    bootstrap.categories.clear();
    bootstrap.bandwidth = Default::default();
    let mut target_db = open_temp_db();
    target_db.save_config(&bootstrap).unwrap();

    let (target_service, capture, target_policy) = build_service(target_db.clone(), bootstrap);
    let stale_control = target_policy
        .transfer_registry()
        .control(weaver_nntp::transfer::StableServerId(7));
    let mut stale_permit = stale_control.try_reserve(0).unwrap();
    stale_permit.record_blocking(50_000);
    drop(stale_permit);
    let stray_control = target_policy
        .transfer_registry()
        .control(weaver_nntp::transfer::StableServerId(8));
    let mut stray_permit = stray_control.try_reserve(0).unwrap();
    stray_permit.record_blocking(75_000);
    drop(stray_permit);

    let report = target_service
        .restore_backup(
            archive.path(),
            Some("backup-secret".into()),
            RestoreOptions {
                data_dir: restored_root.to_string_lossy().into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: vec![CategoryRemapInput {
                    category_name: "movies".into(),
                    new_dest_dir: movies_root.to_string_lossy().into_owned(),
                }],
            },
        )
        .await
        .unwrap();

    assert!(report.staged);
    assert!(!report.restored);
    assert_eq!(
        target_db.load_config().unwrap().data_dir,
        target_root.path().to_string_lossy()
    );
    assert!(!capture.state.has_runtime_paths());
    assert_eq!(capture.state.job_revision(), 0);
    assert_eq!(target_policy.snapshot(7).unwrap().lifetime_bytes, 50_000);

    let (restored_target_db, outcome) =
        apply_pending_restore(target_db, target_root.path()).unwrap();
    target_db = restored_target_db;
    outcome.unwrap();
    let restored = target_db.load_config().unwrap();
    assert_eq!(restored.data_dir, restored_root.to_string_lossy());
    assert_eq!(restored.complete_dir(), restored_root.join("complete"));
    let tv = restored
        .categories
        .iter()
        .find(|category| category.name == "tv")
        .unwrap();
    assert_eq!(
        tv.dest_dir.as_deref(),
        Some(
            restored_root
                .join("complete")
                .join("tv")
                .to_string_lossy()
                .as_ref()
        )
    );
    let movies = restored
        .categories
        .iter()
        .find(|category| category.name == "movies")
        .unwrap();
    assert_eq!(
        movies.dest_dir.as_deref(),
        Some(movies_root.to_string_lossy().as_ref())
    );
    assert_eq!(
        target_db
            .list_job_history(&HistoryFilter::default())
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        target_db
            .server_download_usage(7)
            .unwrap()
            .unwrap()
            .lifetime_bytes,
        9_000
    );
    assert_eq!(
        target_db
            .server_download_usage(8)
            .unwrap()
            .unwrap()
            .lifetime_bytes,
        1_000
    );
}

#[tokio::test]
async fn backup_catalog_rejects_an_unclassified_application_table() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("catalog.db");
    let db = Database::open(&path).unwrap();
    db.validate_backup_catalog().unwrap();

    execute_sql(
        &db,
        vec!["CREATE TABLE unclassified_test_table (id INTEGER PRIMARY KEY)"],
    );

    let error = db.validate_backup_catalog().unwrap_err();
    assert!(error.to_string().contains("unclassified_test_table"));
}

#[tokio::test]
async fn sqlite_restore_resumes_after_every_promotion_phase() {
    use super::pending::{PromotionPhase, set_restore_test_fail_after};

    let source_db = open_temp_db();
    populate_source_db(&source_db);
    source_db
        .set_setting("last_started_version", "0.13.0")
        .unwrap();
    let (source_service, _, _) = build_service(source_db, sample_config());
    source_service
        .update_auto_backup_settings(AutoBackupSettingsInput {
            enabled: true,
            daily_time_local: "03:00".into(),
            set_auto_backup_key: Some("automatic restore password".into()),
            clear_auto_backup_key: false,
        })
        .await
        .unwrap();
    let artifact = source_service
        .create_backup(Some("crash-secret".into()))
        .await
        .unwrap();

    for phase in [
        PromotionPhase::Validated,
        PromotionPhase::DatabasePrepared,
        PromotionPhase::DatabaseInstalled,
        PromotionPhase::KeyPromoted,
    ] {
        let current_root = tempfile::tempdir().unwrap();
        let restored_root = tempfile::tempdir().unwrap();
        let target_path = current_root.path().join("weaver.db");
        let target_db = Database::open(&target_path).unwrap();
        let mut target_config = sample_config();
        let current_data_dir = current_root.path().join("custom-data");
        target_config.data_dir = current_data_dir.to_string_lossy().into_owned();
        target_db.save_config(&target_config).unwrap();
        let (target_service, _, _) = build_service(target_db.clone(), target_config);
        target_service
            .restore_backup(
                &artifact.path,
                Some("crash-secret".into()),
                RestoreOptions {
                    data_dir: restored_root.path().to_string_lossy().into_owned(),
                    intermediate_dir: None,
                    complete_dir: None,
                    category_remaps: vec![CategoryRemapInput {
                        category_name: "movies".into(),
                        new_dest_dir: restored_root
                            .path()
                            .join("complete/movies")
                            .to_string_lossy()
                            .into_owned(),
                    }],
                },
            )
            .await
            .unwrap();
        drop(target_service);
        assert!(
            current_root
                .path()
                .join("restore-pending-location")
                .is_file()
        );

        set_restore_test_fail_after(Some(phase));
        let error = apply_pending_restore(target_db, current_root.path())
            .err()
            .unwrap_or_else(|| panic!("restore failpoint should interrupt after {phase:?}"));
        assert!(error.to_string().contains("injected restore interruption"));
        let pending = super::pending::pending_restore_status(current_root.path()).unwrap();
        assert!(pending.error.is_some());

        super::upgrade::prepare_upgrade_backup_for_target(
            &crate::persistence::database_target::DatabaseTarget::SqlitePath(target_path.clone()),
            current_root.path(),
            "0.14.2",
            |_| panic!("pending restore must promote its key before automatic backup preflight"),
        )
        .await
        .unwrap();
        let reopened = Database::open(&target_path).unwrap();
        let (restored, _) = apply_pending_restore(reopened, current_root.path()).unwrap();
        assert_eq!(
            restored.load_config().unwrap().data_dir,
            restored_root.path().to_string_lossy()
        );
        assert_eq!(
            restored
                .list_job_history(&HistoryFilter::default())
                .unwrap()
                .len(),
            1,
            "restore did not recover after {phase:?}"
        );
        assert_eq!(
            restored
                .get_setting("last_started_version")
                .unwrap()
                .as_deref(),
            Some("0.13.0"),
            "preflight must not change the restored version marker"
        );
        assert!(!current_data_dir.join("restore-pending").exists());
        assert!(
            !current_root
                .path()
                .join("restore-pending-location")
                .exists()
        );
        assert!(
            !restored_root
                .path()
                .join("restore-pending-location")
                .exists()
        );
    }
}

#[tokio::test]
async fn postgres_restore_resumes_after_every_promotion_phase() {
    use super::pending::{PromotionPhase, set_restore_test_fail_after};

    let source_db = open_temp_db();
    populate_source_db(&source_db);
    let (source_service, _, _) = build_service(source_db, sample_config());
    let artifact = source_service
        .create_backup(Some("postgres-crash-secret".into()))
        .await
        .unwrap();

    for phase in [
        PromotionPhase::Validated,
        PromotionPhase::DatabaseInstalled,
        PromotionPhase::KeyPromoted,
    ] {
        let Some((target_db, admin, schema)) =
            open_postgres_backup_test_db("postgres_restore_resume").await
        else {
            return;
        };
        let target = target_db.database_target().clone();
        let current_root = tempfile::tempdir().unwrap();
        let restored_root = tempfile::tempdir().unwrap();
        let mut target_config = sample_config();
        target_config.data_dir = current_root.path().to_string_lossy().into_owned();
        let (target_service, _, _) = build_service(target_db.clone(), target_config);
        target_service
            .restore_backup(
                &artifact.path,
                Some("postgres-crash-secret".into()),
                RestoreOptions {
                    data_dir: restored_root.path().to_string_lossy().into_owned(),
                    intermediate_dir: None,
                    complete_dir: None,
                    category_remaps: vec![CategoryRemapInput {
                        category_name: "movies".into(),
                        new_dest_dir: restored_root
                            .path()
                            .join("complete/movies")
                            .to_string_lossy()
                            .into_owned(),
                    }],
                },
            )
            .await
            .unwrap();
        drop(target_service);

        set_restore_test_fail_after(Some(phase));
        let error = apply_pending_restore(target_db, current_root.path())
            .err()
            .unwrap_or_else(|| panic!("restore failpoint should interrupt after {phase:?}"));
        assert!(error.to_string().contains("injected restore interruption"));

        let reopened = Database::open_target(target).unwrap();
        let (restored, outcome) = apply_pending_restore(reopened, current_root.path()).unwrap();
        assert!(outcome.is_some());
        assert_eq!(
            restored
                .list_job_history(&HistoryFilter::default())
                .unwrap()
                .len(),
            1,
            "PostgreSQL restore did not recover after {phase:?}"
        );
        assert_eq!(
            restored.load_config().unwrap().data_dir,
            restored_root.path().to_string_lossy()
        );
        drop(restored);
        drop_postgres_backup_test_schema(admin, schema).await;
    }
}

#[tokio::test]
async fn sqlite_restore_distinguishes_an_installed_database_from_a_lost_prepared_file() {
    use super::pending::{PromotionPhase, set_restore_test_fail_after};

    let source_db = open_temp_db();
    populate_source_db(&source_db);
    let (source_service, _, _) = build_service(source_db, sample_config());
    let artifact = source_service
        .create_backup(Some("marker-secret".into()))
        .await
        .unwrap();

    for installed_before_journal in [false, true] {
        let current_root = tempfile::tempdir().unwrap();
        let restored_root = tempfile::tempdir().unwrap();
        let target_path = current_root.path().join("weaver.db");
        let target_db = Database::open(&target_path).unwrap();
        let mut target_config = sample_config();
        let current_data_dir = current_root.path().join("custom-data");
        target_config.data_dir = current_data_dir.to_string_lossy().into_owned();
        target_db.save_config(&target_config).unwrap();
        let (target_service, _, _) = build_service(target_db.clone(), target_config);
        target_service
            .restore_backup(
                &artifact.path,
                Some("marker-secret".into()),
                RestoreOptions {
                    data_dir: restored_root.path().to_string_lossy().into_owned(),
                    intermediate_dir: None,
                    complete_dir: None,
                    category_remaps: vec![CategoryRemapInput {
                        category_name: "movies".into(),
                        new_dest_dir: restored_root
                            .path()
                            .join("complete/movies")
                            .to_string_lossy()
                            .into_owned(),
                    }],
                },
            )
            .await
            .unwrap();
        drop(target_service);

        set_restore_test_fail_after(Some(PromotionPhase::DatabasePrepared));
        assert!(apply_pending_restore(target_db, current_root.path()).is_err());
        let pending = super::pending::pending_restore_status(current_root.path()).unwrap();
        let prepared = current_root.path().join(format!(
            ".weaver-restore-{}.prepared.db",
            pending.restore_id
        ));
        assert!(prepared.is_file());

        if installed_before_journal {
            for suffix in ["-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", target_path.display()));
            }
            std::fs::remove_file(&target_path).unwrap();
            std::fs::rename(&prepared, &target_path).unwrap();

            let reopened = Database::open(&target_path).unwrap();
            let (restored, outcome) = apply_pending_restore(reopened, current_root.path()).unwrap();
            assert!(outcome.is_some());
            assert_eq!(
                restored.load_config().unwrap().data_dir,
                restored_root.path().to_string_lossy()
            );
        } else {
            std::fs::remove_file(&prepared).unwrap();
            let reopened = Database::open(&target_path).unwrap();
            let error = match apply_pending_restore(reopened, current_root.path()) {
                Ok(_) => panic!("lost prepared database must not be treated as installed"),
                Err(error) => error,
            };
            assert!(
                error
                    .to_string()
                    .contains("disappeared before it was installed"),
                "{error:?}"
            );
            let original = Database::open(&target_path).unwrap();
            assert_eq!(
                original.load_config().unwrap().data_dir,
                current_data_dir.to_string_lossy()
            );
            assert!(!restored_root.path().join("encryption.key").exists());
        }
    }
}

#[tokio::test]
async fn default_backup_path_supports_relative_data_directories() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(&root.path().join("state.db")).unwrap();
    let mut config = sample_config();
    config.data_dir = "relative-data".into();
    let (service, _, _) = build_service(db, config);
    let settings = service.backup_settings().await.unwrap();
    assert_eq!(
        PathBuf::from(settings.backup_path),
        std::env::current_dir()
            .unwrap()
            .join("relative-data/backups")
    );
    assert!(settings.custom_backup_path.is_none());
    assert!(
        service
            .update_backup_settings(Some("relative-custom-backups".into()))
            .await
            .unwrap_err()
            .to_string()
            .contains("backup path must be absolute")
    );
}

#[tokio::test]
async fn stored_backup_lifecycle_and_execution_guards() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(&root.path().join("state.db")).unwrap();
    populate_source_db(&db);
    let (service, _, _) = build_service(db, sample_config());
    let directory = root.path().join("stored");
    service
        .update_backup_settings(Some(directory.display().to_string()))
        .await
        .unwrap();
    let write_guard = service.inner.op_lock.lock().await;
    let (manual, manual_done) = service
        .begin_backup(Some("manual password".into()), BackupTrigger::Manual)
        .await
        .unwrap();
    assert_eq!(manual.status, BackupArtifactStatus::Creating);
    assert!(
        service
            .create_stored_backup(Some("second password".into()))
            .await
            .unwrap_err()
            .to_string()
            .contains("manual backup is already running")
    );
    let (auto, auto_done) = service
        .begin_backup(Some("automatic password".into()), BackupTrigger::Auto)
        .await
        .unwrap();
    assert_ne!(manual.filename, auto.filename);
    assert_eq!(service.backups().await.unwrap().len(), 2);
    assert!(service.backup_artifact(&manual.filename).await.is_err());
    assert!(service.delete_backup(&manual.filename).await.is_err());
    assert!(service.update_backup_settings(None).await.is_err());
    drop(write_guard);
    assert_eq!(
        manual_done.await.unwrap().unwrap().status,
        BackupArtifactStatus::Ready
    );
    assert_eq!(
        auto_done.await.unwrap().unwrap().status,
        BackupArtifactStatus::Ready
    );
    let artifact = service.backup_artifact(&manual.filename).await.unwrap();
    let (_, path, _temporary_directory) = artifact.into_parts();
    assert!(path.exists());
    let token = service
        .create_download_token(&manual.filename)
        .await
        .unwrap();
    assert!(
        service
            .consume_download_token(&manual.filename, &token)
            .await
    );
    assert!(
        !service
            .consume_download_token(&manual.filename, &token)
            .await
    );
    let token = service
        .create_download_token(&manual.filename)
        .await
        .unwrap();
    assert!(!service.consume_download_token(&auto.filename, &token).await);
    assert!(service.backup_artifact("../escape.enc").await.is_err());
    assert!(service.delete_backup(&manual.filename).await.unwrap());
    assert!(!path.exists());
    assert!(
        !directory
            .join(format!("{}.metadata.json", manual.filename))
            .exists()
    );
    assert!(!service.delete_backup(&manual.filename).await.unwrap());
}

#[tokio::test]
async fn backup_shutdown_drains_detached_runs_and_rejects_new_admission() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(&root.path().join("state.db")).unwrap();
    let (service, _, _) = build_service(db, sample_config());
    service
        .update_backup_settings(Some(root.path().join("backups").display().to_string()))
        .await
        .unwrap();
    let write_guard = service.inner.op_lock.lock().await;
    let (manual, manual_done) = service
        .begin_backup(Some("archive password".into()), BackupTrigger::Manual)
        .await
        .unwrap();
    let (automatic, automatic_done) = service
        .begin_backup(Some("archive password".into()), BackupTrigger::Auto)
        .await
        .unwrap();
    // Dropped HTTP/scheduler waiters detach these tasks. The service must still
    // own their lifecycle through metadata publication and automatic retention.
    drop(manual_done);
    drop(automatic_done);
    let draining = service.clone();
    let shutdown = tokio::spawn(async move { draining.shutdown().await });
    while !service
        .inner
        .shutting_down
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        tokio::task::yield_now().await;
    }
    assert!(
        service
            .create_stored_backup(Some("archive password".into()))
            .await
            .is_err()
    );
    shutdown.await.unwrap();
    // Cancellation must not wait for admission to the archive writer.
    drop(write_guard);
    let rows = service.backups().await.unwrap();
    for filename in [&manual.filename, &automatic.filename] {
        let info = rows.iter().find(|row| &row.filename == filename).unwrap();
        assert_eq!(info.status, BackupArtifactStatus::Failed);
        assert!(
            info.error
                .as_deref()
                .unwrap()
                .contains("cancelled during shutdown")
        );
    }
    for trigger in [BackupTrigger::Manual, BackupTrigger::Auto] {
        let error = match service
            .begin_backup(Some("archive password".into()), trigger)
            .await
        {
            Ok(_) => panic!("shutdown must reject new backup work"),
            Err(error) => error,
        };
        assert!(error.to_string().contains("shutting down"));
    }
    assert!(service.inner.manual_lock.try_lock().is_ok());
    assert!(service.inner.auto_lock.try_lock().is_ok());
}

#[tokio::test]
async fn completed_backup_artifact_keeps_its_original_storage_directory() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(&root.path().join("state.db")).unwrap();
    let (service, _, _) = build_service(db, sample_config());
    let original = root.path().join("original");
    service
        .update_backup_settings(Some(original.display().to_string()))
        .await
        .unwrap();
    let (info, artifact, finished) = service
        .begin_backup_with_artifact(Some("archive password".into()), BackupTrigger::Manual)
        .await
        .unwrap();
    finished.await.unwrap().unwrap();
    service
        .update_backup_settings(Some(root.path().join("replacement").display().to_string()))
        .await
        .unwrap();
    assert!(service.backups().await.unwrap().is_empty());
    let (filename, path, _temporary_directory) = artifact.into_parts();
    assert_eq!(filename, info.filename);
    assert_eq!(path, original.join(&filename));
    let unpacked = super::create_backup_temp_dir().unwrap();
    super::archive::unpack_bundle_archive(&path, unpacked.path(), Some("archive password".into()))
        .unwrap();
}

#[tokio::test]
async fn automatic_backup_key_is_encrypted_and_restored_with_settings() {
    let root = tempfile::tempdir().unwrap();
    let mut db = Database::open(&root.path().join("state.db")).unwrap();
    db.set_encryption_key(crate::persistence::encryption::EncryptionKey::generate());
    populate_source_db(&db);
    let (service, _, _) = build_service(db.clone(), sample_config());
    let input = |enabled, key, clear| AutoBackupSettingsInput {
        enabled,
        daily_time_local: "03:00".into(),
        set_auto_backup_key: key,
        clear_auto_backup_key: clear,
    };
    assert!(
        service
            .update_auto_backup_settings(input(true, None, false))
            .await
            .is_err()
    );
    assert!(
        service
            .update_auto_backup_settings(input(false, Some(" a b c ".into()), false))
            .await
            .is_err()
    );
    let settings = service
        .update_auto_backup_settings(input(true, Some("archive password".into()), false))
        .await
        .unwrap();
    assert!(settings.auto_backup_key_present);
    assert!(settings.next_run_at.is_some());
    let stored = db
        .get_setting(super::automatic::AUTO_SETTINGS_KEY)
        .unwrap()
        .unwrap();
    assert!(!stored.contains("archive password"));
    assert!(stored.contains("enc:v1:"));
    assert!(db.has_encrypted_credentials().unwrap());
    db.validate_encrypted_credentials(db.encryption_key().unwrap())
        .unwrap();
    assert!(
        db.validate_encrypted_credentials(
            &crate::persistence::encryption::EncryptionKey::generate()
        )
        .is_err()
    );
    assert!(
        service
            .update_auto_backup_settings(input(true, None, true))
            .await
            .is_err()
    );
    let info = service.run_auto_backup().await.unwrap().unwrap();
    assert_eq!(info.trigger, BackupTrigger::Auto);
    assert_eq!(info.status, BackupArtifactStatus::Ready);
    let (_, artifact, _temporary_directory) = service
        .backup_artifact(&info.filename)
        .await
        .unwrap()
        .into_parts();
    let unpacked = super::create_backup_temp_dir().unwrap();
    let manifest = super::archive::unpack_bundle_archive(
        &artifact,
        unpacked.path(),
        Some("archive password".into()),
    )
    .unwrap();
    let imported = Database::open(&root.path().join("imported.db")).unwrap();
    imported
        .import_logical_backup(
            &unpacked.path().join("tables"),
            &manifest.tables,
            manifest.weaver_schema_version,
        )
        .unwrap();
    assert_eq!(
        imported
            .get_setting(super::automatic::AUTO_SETTINGS_KEY)
            .unwrap()
            .as_deref(),
        Some(stored.as_str())
    );
    let inspect = service
        .inspect_backup(&artifact, Some("archive password".into()))
        .await
        .unwrap();
    assert!(
        inspect
            .warnings
            .contains(&RestoreWarning::CarriesAutomaticSchedule)
    );
    service
        .update_auto_backup_settings(input(false, None, true))
        .await
        .unwrap();
    assert!(
        !service
            .auto_backup_settings()
            .await
            .unwrap()
            .auto_backup_key_present
    );
    assert!(service.run_auto_backup().await.unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn backup_download_tokens_expire_without_wall_clock_waits() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(&root.path().join("state.db")).unwrap();
    let (service, _, _) = build_service(db, sample_config());
    let now = tokio::time::Instant::now();
    service
        .inner
        .download_tokens
        .lock()
        .await
        .insert("expired".into(), ("archive".into(), now));
    service.inner.download_tokens.lock().await.insert(
        "live".into(),
        ("archive".into(), now + std::time::Duration::from_secs(60)),
    );
    assert!(!service.consume_download_token("archive", "expired").await);
    assert!(service.consume_download_token("archive", "live").await);
}

#[tokio::test(start_paused = true)]
async fn automatic_scheduler_follows_injected_calendar_and_settings_without_duplicate_runs() {
    use jiff::{SignedDuration, Timestamp};
    use std::sync::atomic::{AtomicI64, Ordering};
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(&root.path().join("state.db")).unwrap();
    populate_source_db(&db);
    let (service, _, _) = build_service(db, sample_config());
    service
        .update_auto_backup_settings(AutoBackupSettingsInput {
            enabled: true,
            daily_time_local: "03:00".into(),
            set_auto_backup_key: Some("automatic password".into()),
            clear_auto_backup_key: false,
        })
        .await
        .unwrap();
    let zone = weaver_server_base::local_zone::local_zone();
    let before = jiff::civil::date(2026, 1, 2)
        .at(2, 59, 0, 0)
        .to_zoned_datetime(zone.clone())
        .unwrap();
    let reported =
        |at: jiff::ZonedDateTime| rfc3339(at.timestamp(), Fraction::Shortest, UtcMark::Numeric);
    let clock = StdArc::new(AtomicI64::new(before.timestamp().as_second()));
    // Keep Tokio from auto-advancing past blocking database/archive work. Only
    // the paired calendar + timer advances below move the simulated clocks.
    let runnable = tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    });
    let source = clock.clone();
    let scheduler = service.start_auto_backup_scheduler_with_clock(move || {
        Timestamp::from_second(source.load(Ordering::SeqCst))
            .unwrap()
            .to_zoned_datetime(zone.clone())
    });
    let scheduled = reported(&before + SignedDuration::from_mins(1));
    while service.inner.next_run.read().unwrap().as_deref() != Some(scheduled.as_str()) {
        tokio::task::yield_now().await;
    }
    assert!(service.backups().await.unwrap().is_empty());
    clock.fetch_add(60, Ordering::SeqCst);
    tokio::time::advance(std::time::Duration::from_secs(60)).await;
    let first = loop {
        let backups = service.backups().await.unwrap();
        if let Some(info) = backups
            .into_iter()
            .find(|info| info.status == BackupArtifactStatus::Ready)
        {
            break info;
        }
        tokio::task::yield_now().await;
    };
    let tomorrow = reported(&before + SignedDuration::from_mins(24 * 60 + 1));
    while service.inner.next_run.read().unwrap().as_deref() != Some(tomorrow.as_str()) {
        tokio::task::yield_now().await;
    }
    service
        .update_auto_backup_settings(AutoBackupSettingsInput {
            enabled: true,
            daily_time_local: "04:00".into(),
            set_auto_backup_key: None,
            clear_auto_backup_key: false,
        })
        .await
        .unwrap();
    let changed = reported(&before + SignedDuration::from_mins(61));
    while service.inner.next_run.read().unwrap().as_deref() != Some(changed.as_str()) {
        tokio::task::yield_now().await;
    }
    assert_eq!(service.backups().await.unwrap().len(), 1);
    assert_eq!(service.backups().await.unwrap()[0].filename, first.filename);
    service
        .update_auto_backup_settings(AutoBackupSettingsInput {
            enabled: false,
            daily_time_local: "04:00".into(),
            set_auto_backup_key: None,
            clear_auto_backup_key: false,
        })
        .await
        .unwrap();
    while service.inner.next_run.read().unwrap().is_some() {
        tokio::task::yield_now().await;
    }
    scheduler.abort();
    runnable.abort();
}

#[tokio::test]
async fn failed_automatic_backup_never_prunes_retained_ready_artifacts() {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(&root.path().join("state.db")).unwrap();
    let (service, _, _) = build_service(db.clone(), sample_config());
    let directory = root.path().join("backups");
    service
        .update_backup_settings(Some(directory.display().to_string()))
        .await
        .unwrap();
    let mut filenames = Vec::new();
    for _ in 0..5 {
        let mut info = super::stored::new_backup_info(
            BackupTrigger::Auto,
            SqlEngine::Sqlite,
            env!("CARGO_PKG_VERSION"),
        )
        .unwrap();
        info.status = BackupArtifactStatus::Ready;
        std::fs::write(directory.join(&info.filename), b"retained fixture").unwrap();
        super::stored::write_metadata(&directory, &info).unwrap();
        filenames.push(info.filename);
    }
    // Refuse an unclassified table during export, after the Creating row exists.
    execute_sql(
        &db,
        vec!["CREATE TABLE unclassified_backup_fixture (id INTEGER)"],
    );
    let (failed, finished) = service
        .begin_backup(Some("automatic password".into()), BackupTrigger::Auto)
        .await
        .unwrap();
    assert!(finished.await.unwrap().is_err());
    let rows = service.backups().await.unwrap();
    assert_eq!(
        rows.iter()
            .find(|row| row.filename == failed.filename)
            .unwrap()
            .status,
        BackupArtifactStatus::Failed
    );
    for filename in filenames {
        assert!(directory.join(&filename).is_file());
        assert_eq!(
            rows.iter()
                .find(|row| row.filename == filename)
                .unwrap()
                .status,
            BackupArtifactStatus::Ready
        );
    }
}

fn finished_job(job_id: u64) -> JobHistoryRow {
    JobHistoryRow {
        output_share: None,
        failure: None,
        job_id,
        job_hash: None,
        name: format!("job-{job_id}"),
        status: crate::jobs::model::HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 10,
        downloaded_bytes: 10,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: None,
        nzb_path: Some(format!("/nzbs/job-{job_id}.nzb")),
        created_at: 1,
        completed_at: 2,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
        protocol: crate::jobs::Protocol::Nzb,
    }
}

// A bundle written before schema 92 never passed through the step that
// trims a stored server list, so the restore runs it: 53 servers come back
// as 50, by the upgrade's rule. Server 1 is the primary; of the others, on
// level 1, the two disabled go first and then the newest. The same bundle
// written at the current schema is restored as it is.
#[test]
fn a_bundle_older_than_the_server_limit_step_restores_within_the_limit() {
    let root = tempfile::tempdir().unwrap();
    let source = Database::open(&root.path().join("source.db")).unwrap();
    for id in 1..=53u32 {
        let mut server = sample_server(id);
        server.priority = u32::from(id != 1);
        server.active = id != 10 && id != 20;
        source.insert_server_past_limit(&server).unwrap();
    }
    let export = source.export_logical_backup().unwrap();
    let tables = export.staging.path().join("tables");
    let ids = |db: &Database| {
        db.list_servers()
            .unwrap()
            .into_iter()
            .map(|server| server.id)
            .collect::<Vec<_>>()
    };

    let older = Database::open(&root.path().join("older.db")).unwrap();
    older
        .import_logical_backup(&tables, &export.tables, 91)
        .unwrap();
    assert_eq!(
        ids(&older),
        (1..=52)
            .filter(|id| ![10, 20].contains(id))
            .collect::<Vec<_>>()
    );

    let current = Database::open(&root.path().join("current.db")).unwrap();
    current
        .import_logical_backup(&tables, &export.tables, export.schema_version)
        .unwrap();
    assert_eq!(ids(&current).len(), 53);
}

// A finished job's stored NZB travels with its history in a backup, and
// one in a bundle written while it sat on the history row restores to its
// own table. An NZB no finished job owns stays out of the bundle.
#[test]
fn a_finished_jobs_stored_nzb_travels_with_its_history() {
    let root = tempfile::tempdir().unwrap();
    let source = Database::open(&root.path().join("source.db")).unwrap();
    source.insert_job_history(&finished_job(41)).unwrap();
    source.insert_job_history(&finished_job(43)).unwrap();
    execute_sql(
        &source,
        vec![
            "INSERT INTO job_nzbs (job_id, nzb_zstd) VALUES (41, x'0102030405')",
            "INSERT INTO job_nzbs (job_id, nzb_zstd) VALUES (99, x'09')",
        ],
    );
    let export = source.export_logical_backup().unwrap();
    let staging = export.staging.path();
    let exported = logical::read_table_objects(staging, "job_nzbs").unwrap();
    assert_eq!(exported.len(), 1);
    assert_eq!(
        exported[0].get("job_id").and_then(|id| id.as_i64()),
        Some(41)
    );

    let restored = Database::open(&root.path().join("restored.db")).unwrap();
    restored
        .import_logical_backup(
            &staging.join("tables"),
            &export.tables,
            export.schema_version,
        )
        .unwrap();
    let (_, nzb) = restored
        .load_history_job_persisted_nzb(41)
        .unwrap()
        .unwrap();
    assert_eq!(nzb, Some(vec![1, 2, 3, 4, 5]));
    let (_, none) = restored
        .load_history_job_persisted_nzb(43)
        .unwrap()
        .unwrap();
    assert_eq!(none, None);
    assert_eq!(query_count(&restored, "job_nzbs"), 1);

    // The same bundle as a build below schema 85 wrote it: the NZB on the
    // history row, and no table of its own.
    let tables = staging.join("tables");
    std::fs::remove_file(tables.join("job_nzbs.ndjson")).unwrap();
    let mut older = export.tables.clone();
    older.remove("job_nzbs");
    let history_path = tables.join("job_history.ndjson");
    let rows = std::fs::read_to_string(&history_path)
        .unwrap()
        .lines()
        .map(|line| {
            let mut row: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(line).unwrap();
            let nzb = match row.get("job_id").and_then(|id| id.as_i64()) {
                Some(41) => serde_json::json!({"__weaver_type": "blob", "base64": "AQIDBAU="}),
                _ => serde_json::Value::Null,
            };
            row.insert("nzb_zstd".into(), nzb);
            serde_json::to_string(&row).unwrap()
        })
        .collect::<Vec<_>>();
    std::fs::write(&history_path, rows.join("\n") + "\n").unwrap();
    older
        .get_mut("job_history")
        .unwrap()
        .columns
        .push("nzb_zstd".into());
    let restored = Database::open(&root.path().join("older.db")).unwrap();
    restored.import_logical_backup(&tables, &older, 84).unwrap();
    let (_, nzb) = restored
        .load_history_job_persisted_nzb(41)
        .unwrap()
        .unwrap();
    assert_eq!(nzb, Some(vec![1, 2, 3, 4, 5]));
    let (_, none) = restored
        .load_history_job_persisted_nzb(43)
        .unwrap()
        .unwrap();
    assert_eq!(none, None);
    assert_eq!(query_count(&restored, "job_nzbs"), 1);
}

// Every duplicate candidate's attribute row, in key order.
fn candidate_attribute_rows(db: &Database) -> Vec<(i64, i64, String, String)> {
    let store = db.datastore();
    db.run_sql_blocking_local(move || async move {
        SqlRuntime::fetch_all(
            store.read_exec(),
            "SELECT job_id, position, key, value FROM semantic_duplicate_candidate_attributes
              ORDER BY job_id, position",
            &[],
        )
        .await?
        .into_iter()
        .map(|row| {
            Ok((
                row.i64("job_id")?,
                row.i64("position")?,
                row.text("key")?,
                row.text("value")?,
            ))
        })
        .collect()
    })
    .unwrap()
}

// A finished duplicate candidate's attributes travel with it in a backup,
// and the lists of a bundle written while they sat on the candidate row
// restore to their rows: pairs in order, duplicates kept, any other element
// passed over and text that is not a list as none.
#[test]
fn a_duplicate_candidates_attributes_travel_with_it() {
    let root = tempfile::tempdir().unwrap();
    let source = Database::open(&root.path().join("source.db")).unwrap();
    execute_sql(
        &source,
        vec![
            "INSERT INTO duplicate_job_snapshots
                (job_id, lifecycle, normalized_name, admission_action, origin, created_at, updated_at)
             VALUES (51, 'succeeded', 'a', 'accept', 'api', 1, 1),
                    (52, 'failed', 'b', 'accept', 'api', 1, 1),
                    (53, 'cancelled', 'c', 'accept', 'api', 1, 1)",
            "INSERT INTO semantic_duplicate_groups (group_id, normalized_key, created_at, updated_at)
             VALUES (1, 'group', 1, 1)",
            "INSERT INTO semantic_duplicate_candidates
                (job_id, group_id, score, candidate_state, created_at, updated_at)
             VALUES (51, 1, 100, 'active', 1, 1),
                    (52, 1, 90, 'nonblocking', 1, 1),
                    (53, 1, 80, 'suppressed', 1, 1)",
            "INSERT INTO semantic_duplicate_candidate_attributes (job_id, position, key, value)
             VALUES (51, 0, 'b', '2'), (51, 1, 'a', '1'), (51, 2, 'b', '2'), (52, 0, 'c', '3')",
        ],
    );
    let held = |rows: &[(i64, i64, &str, &str)]| {
        rows.iter()
            .map(|(job, position, key, value)| {
                (*job, *position, (*key).to_owned(), (*value).to_owned())
            })
            .collect::<Vec<_>>()
    };
    let export = source.export_logical_backup().unwrap();
    let staging = export.staging.path();
    let tables = staging.join("tables");
    let restored = Database::open(&root.path().join("restored.db")).unwrap();
    restored
        .import_logical_backup(&tables, &export.tables, export.schema_version)
        .unwrap();
    assert_eq!(
        candidate_attribute_rows(&restored),
        held(&[
            (51, 0, "b", "2"),
            (51, 1, "a", "1"),
            (51, 2, "b", "2"),
            (52, 0, "c", "3"),
        ])
    );

    // The same bundle as a build below schema 160 wrote it: each list on its
    // candidate row, and no table of its own.
    std::fs::remove_file(tables.join("semantic_duplicate_candidate_attributes.ndjson")).unwrap();
    let mut older = export.tables.clone();
    older.remove("semantic_duplicate_candidate_attributes");
    let candidates_path = tables.join("semantic_duplicate_candidates.ndjson");
    let rows = std::fs::read_to_string(&candidates_path)
        .unwrap()
        .lines()
        .map(|line| {
            let mut row: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(line).unwrap();
            let list = match row.get("job_id").and_then(|id| id.as_i64()) {
                Some(51) => r#"[["b","2"],["broken"],["a","1"],7,["b","2"]]"#.into(),
                Some(52) => "not a list".into(),
                _ => serde_json::Value::Null,
            };
            row.insert("source_metadata_json".into(), list);
            serde_json::to_string(&row).unwrap()
        })
        .collect::<Vec<_>>();
    std::fs::write(&candidates_path, rows.join("\n") + "\n").unwrap();
    older
        .get_mut("semantic_duplicate_candidates")
        .unwrap()
        .columns
        .push("source_metadata_json".into());
    let restored = Database::open(&root.path().join("older.db")).unwrap();
    restored
        .import_logical_backup(&tables, &older, 159)
        .unwrap();
    assert_eq!(query_count(&restored, "semantic_duplicate_candidates"), 3);
    assert_eq!(
        candidate_attribute_rows(&restored),
        held(&[(51, 0, "b", "2"), (51, 1, "a", "1"), (51, 2, "b", "2")])
    );
}

#[tokio::test]
async fn status_and_restore_wait_for_the_database_off_the_runtime() {
    use weaver_server_db::persistence::executor::blocking_call_probe;

    let db = open_temp_db();
    let (service, _, _) = build_service(db.clone(), sample_config());

    // This runtime has one thread: a wait on it would be recorded here.
    blocking_call_probe::arm();
    let status = service.status().await;
    assert!(blocking_call_probe::take().is_empty());
    assert!(status.is_ok());

    populate_source_db(&db);
    // A whole path as the host writes one, so the options are taken.
    let data = tempfile::tempdir().unwrap();
    blocking_call_probe::arm();
    let refused = service
        .restore_backup(
            Path::new("no-such-archive"),
            None,
            RestoreOptions {
                data_dir: data.path().to_string_lossy().into_owned(),
                intermediate_dir: None,
                complete_dir: None,
                category_remaps: Vec::new(),
            },
        )
        .await;
    assert!(blocking_call_probe::take().is_empty());
    assert!(matches!(refused, Err(BackupServiceError::NotPristine)));
}
