// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::auth::CallerScope;
use crate::auth::api_keys::AuthApiKeysQueries;
use crate::bandwidth::persistence::BandwidthPersistenceInternalQueries;
use crate::bandwidth::queries::BandwidthQueries;
use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::history::queries::HistoryQueries;
use crate::history::timeline::HistoryTimelineQueries;
use crate::operations::metrics_store::OperationsMetricsStoreQueries;
use crate::rss::RssPersistenceQueries;
use crate::rss::RssQueries;
use crate::servers::repository::ServersRepositoryQueries;
use crate::settings::service::SettingsServiceQueries;
use std::path::Path;

use crate::categories::CategoryConfig;
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
use crate::servers::{ServerConfig, ServerDownloadUsage};
use crate::settings::{Config, RetryOverrides};
use crate::{
    HistoryFilter, JobEvent, JobHistoryRow, RssFeedRow, RssRuleAction, RssRuleRow, RssSeenItemRow,
};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use weaver_server_base::operations::metrics::PipelineMetrics;

async fn open_artifact_pool(path: &Path) -> sqlx::SqlitePool {
    SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(path)
                .create_if_missing(false)
                .foreign_keys(true),
        )
        .await
        .unwrap()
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
        servers: vec![ServerConfig {
            id: 1,
            host: "news.example.com".into(),
            port: 563,
            tls: true,
            username: Some("user".into()),
            password: Some("pass".into()),
            connections: 20,
            active: true,
            supports_pipelining: true,
            pipelining_depth: None,
            tls_name_mismatch_certificate_der: Some(vec![0x30, 0x82, 0x01, 0x0a]),
            posting_allowed: true,
            priority: 0,
            backfill: false,
            retention_days: 0,
            max_download_speed: 2_000_000,
            download_quota: crate::servers::ServerDownloadQuotaConfig {
                enabled: true,
                limit_bytes: 10_000_000,
                period: crate::servers::ServerDownloadQuotaPeriod::Daily,
                reset_time_minutes_local: 60,
                weekly_reset_weekday: crate::bandwidth::QuotaWeekday::Mon,
                monthly_reset_day: 1,
            },
            tls_ca_cert: None,
        }],
        categories: vec![CategoryConfig {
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
            aliases: "shows".into(),
        }],
        retry: Some(RetryOverrides {
            max_retries: Some(4),
            base_delay_secs: Some(1.0),
            multiplier: Some(2.0),
        }),
        bandwidth: crate::proxies::Bandwidth {
            download_bps: Some(42),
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

#[cfg(unix)]
#[test]
fn backup_temp_directory_is_owner_only() {
    let directory = create_backup_temp_dir().unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        assert_eq!(
            std::fs::metadata(directory.path())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }
}

#[tokio::test]
async fn export_and_import_stable_state_roundtrip() {
    let src = Database::open_in_memory().unwrap();
    src.save_config(&sample_config()).unwrap();
    src.add_metered_bandwidth_usage_minutes(&[(42, true, 120), (42, false, 300)])
        .unwrap();
    let usage_updated_at = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    src.upsert_server_download_usage(&crate::servers::ServerDownloadUsage {
        server_id: 1,
        lifetime_bytes: 8_000,
        quota_baseline_bytes: 3_000,
        window_start: Some(usage_updated_at),
        window_end: Some(usage_updated_at + chrono::Duration::days(1)),
        updated_at: usage_updated_at,
    })
    .unwrap();
    let hash = [7u8; 32];
    src.insert_api_key("integration", &hash, CallerScope::Control)
        .unwrap();
    src.insert_job_history(&JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: 77,
        job_hash: None,
        name: "test".into(),
        status: crate::jobs::model::HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 123,
        downloaded_bytes: 123,
        optional_recovery_bytes: 45,
        optional_recovery_downloaded_bytes: 12,
        failed_bytes: 0,
        health: 1000,
        category: Some("tv".into()),
        output_dir: Some("/old/data/complete/tv/test".into()),
        nzb_path: Some("/old/data/.weaver-nzbs/77.nzb".into()),
        created_at: 1,
        completed_at: 2,
        metadata: [
            ("k", "v"),
            ("__weaver_diagnostic_source_job_id", "77"),
            ("__weaver_diagnostic_include_server_hostnames", "false"),
        ]
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .into(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    src.insert_job_events(&[JobEvent {
        job_id: 77,
        timestamp: 2,
        kind: crate::history::event_kind::EventKind::JobCompleted.into(),
        message: "done".into(),
        file_id: None,
    }])
    .unwrap();
    src.insert_rss_feed(&RssFeedRow {
        scripts: Vec::new(),
        id: 1,
        name: "feed".into(),
        url: "https://example.com/rss".into(),
        enabled: true,
        poll_interval_secs: 900,
        username: None,
        password: None,
        default_category: Some("tv".into()),
        default_metadata: vec![("source".into(), "rss".into())],
        etag: Some("etag".into()),
        last_modified: None,
        last_polled_at: Some(1),
        last_success_at: Some(1),
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
    })
    .unwrap();
    src.insert_rss_rule(&RssRuleRow {
        id: 1,
        feed_id: 1,
        sort_order: 0,
        enabled: true,
        action: RssRuleAction::Accept,
        title_regex: Some(".*".into()),
        item_categories: vec!["tv".into()],
        min_size_bytes: None,
        max_size_bytes: None,
        category_override: Some("tv".into()),
        metadata: vec![("tag".into(), "value".into())],
    })
    .unwrap();
    src.insert_rss_seen_item(&RssSeenItemRow {
        feed_id: 1,
        item_id: "guid-1".into(),
        item_title: "release".into(),
        published_at: Some(5),
        size_bytes: Some(10),
        decision: crate::RssSeenDecision::Accepted,
        seen_at: 6,
        job_id: Some(77),
        item_url: Some("https://example.com/file.nzb".into()),
        error: None,
    })
    .unwrap();

    let temp = tempfile::NamedTempFile::new().unwrap();
    let info = src.export_stable_state(temp.path()).unwrap();
    assert_eq!(info.schema_version, src.schema_version().unwrap());
    assert!(info.included_tables.iter().any(|t| t == "settings"));
    assert!(
        info.included_tables
            .iter()
            .any(|t| t == "server_download_usage")
    );
    assert!(
        !info
            .included_tables
            .iter()
            .any(|t| t == "integration_events")
    );

    let export_pool = open_artifact_pool(temp.path()).await;
    let integration_events_tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'integration_events'",
    )
    .fetch_one(&export_pool)
    .await
    .unwrap();
    assert_eq!(integration_events_tables, 0);
    export_pool.close().await;

    // The instance key comes back with the state it encrypted: a seen
    // item's link is encrypted under it.
    let mut dest = Database::open_in_memory().unwrap();
    dest.set_encryption_key(src.encryption_key().unwrap().clone());
    assert!(dest.restore_target_is_pristine().unwrap());
    dest.import_stable_state(temp.path()).unwrap();
    assert_eq!(dest.sum_bandwidth_usage_minutes(42, 43).unwrap(), 420);
    assert_eq!(
        dest.sum_metered_bandwidth_usage_minutes(42, 43).unwrap(),
        120
    );

    let restored = dest.load_config().unwrap();
    assert_eq!(restored.data_dir, "/old/data");
    assert_eq!(restored.servers.len(), 1);
    // A legacy import never gives a server leave to post.
    assert!(!restored.servers[0].posting_allowed);
    assert_eq!(restored.servers[0].max_download_speed, 2_000_000);
    assert_eq!(
        restored.servers[0].tls_name_mismatch_certificate_der,
        Some(vec![0x30, 0x82, 0x01, 0x0a])
    );
    assert!(restored.servers[0].download_quota.enabled);
    assert_eq!(restored.servers[0].download_quota.limit_bytes, 10_000_000);
    let restored_usage = dest.server_download_usage(1).unwrap().unwrap();
    assert_eq!(restored_usage.lifetime_bytes, 8_000);
    assert_eq!(restored_usage.quota_baseline_bytes, 3_000);
    assert_eq!(restored_usage.updated_at, usage_updated_at);
    assert_eq!(restored.categories.len(), 1);
    assert_eq!(dest.list_api_keys().unwrap().len(), 1);
    let history = dest
        .list_job_history(&HistoryFilter {
            attributes: true,
            ..HistoryFilter::default()
        })
        .unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].optional_recovery_bytes, 45);
    assert_eq!(history[0].optional_recovery_downloaded_bytes, 12);
    assert_eq!(
        &history[0].metadata[..],
        [("k".to_string(), "v".to_string())]
    );
    assert_eq!(dest.get_job_events(77).unwrap().len(), 1);
    let feeds = dest.list_rss_feeds().unwrap();
    assert_eq!(feeds.len(), 1);
    assert_eq!(
        feeds[0].default_metadata,
        vec![("source".to_string(), "rss".to_string())]
    );
    let rules = dest.list_rss_rules(1).unwrap();
    assert_eq!(rules.len(), 1);
    assert_eq!(
        rules[0].metadata,
        vec![("tag".to_string(), "value".to_string())]
    );
    assert!(dest.rss_seen_item_exists(1, "guid-1").unwrap());
    assert!(
        dest.list_integration_events_after(None, None, None)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn restore_target_is_not_pristine_with_history() {
    let db = Database::open_in_memory().unwrap();
    assert!(db.restore_target_is_pristine().unwrap());
    db.insert_job_history(&JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: 1,
        job_hash: None,
        name: "x".into(),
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
        completed_at: 1,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
    assert!(!db.restore_target_is_pristine().unwrap());
}

#[test]
fn idle_metrics_history_does_not_make_restore_target_non_pristine() {
    let db = Database::open_in_memory().unwrap();
    let metrics = PipelineMetrics::new();
    db.record_metrics_history_sample(10, &metrics.snapshot(), &[])
        .unwrap();

    assert_eq!(
        db.list_metrics_history_chunks(crate::MetricsHistoryTier::Raw10s)
            .unwrap()
            .len(),
        1
    );
    assert!(db.restore_target_is_pristine().unwrap());
}

#[test]
fn zero_value_server_usage_does_not_make_restore_target_non_pristine() {
    let db = Database::open_in_memory().unwrap();
    db.save_config(&sample_config()).unwrap();
    let mut usage = ServerDownloadUsage::empty(1);
    db.upsert_server_download_usage(&usage).unwrap();
    assert!(db.restore_target_is_pristine().unwrap());

    usage.lifetime_bytes = 1;
    db.upsert_server_download_usage(&usage).unwrap();
    assert!(!db.restore_target_is_pristine().unwrap());
}

#[tokio::test]
async fn import_stable_state_ignores_legacy_integration_events_table() {
    let src = Database::open_in_memory().unwrap();
    src.save_config(&sample_config()).unwrap();

    let temp = tempfile::NamedTempFile::new().unwrap();
    src.export_stable_state(temp.path()).unwrap();

    let legacy_pool = open_artifact_pool(temp.path()).await;
    let store = artifact_datastore(&legacy_pool);
    SqlRuntime::execute(
        store.write_exec(),
        "CREATE TABLE integration_events (
             id           INTEGER PRIMARY KEY AUTOINCREMENT,
             timestamp    INTEGER NOT NULL,
             kind         TEXT NOT NULL,
             item_id      INTEGER,
             payload_json TEXT NOT NULL
         )",
        &[],
    )
    .await
    .unwrap();
    SqlRuntime::execute(
        store.write_exec(),
        "INSERT INTO integration_events (timestamp, kind, item_id, payload_json)
         VALUES ({}, {}, {}, {})",
        &[
            SqlArg::I64(1),
            SqlArg::Text("ITEM_CREATED".into()),
            SqlArg::I64(77),
            SqlArg::Text("{}".into()),
        ],
    )
    .await
    .unwrap();
    legacy_pool.close().await;

    let dest = Database::open_in_memory().unwrap();
    dest.import_stable_state(temp.path()).unwrap();

    let restored = dest.load_config().unwrap();
    assert_eq!(restored.data_dir, "/old/data");
    assert!(
        dest.list_integration_events_after(None, None, None)
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn import_stable_state_defaults_limits_missing_from_old_archive_schema() {
    let src = Database::open_in_memory().unwrap();
    src.save_config(&sample_config()).unwrap();

    let temp = tempfile::NamedTempFile::new().unwrap();
    src.export_stable_state(temp.path()).unwrap();

    let legacy_pool = open_artifact_pool(temp.path()).await;
    let store = artifact_datastore(&legacy_pool);
    SqlRuntime::execute(store.write_exec(), "DROP TABLE server_download_usage", &[])
        .await
        .unwrap();
    for column in [
        "max_download_speed",
        "download_quota_enabled",
        "download_quota_limit_bytes",
        "download_quota_period",
        "download_quota_reset_time_minutes_local",
        "download_quota_weekly_reset_weekday",
        "download_quota_monthly_reset_day",
        "tls_name_mismatch_certificate_der",
    ] {
        let statement = format!("ALTER TABLE servers DROP COLUMN {column}");
        SqlRuntime::execute(store.write_exec(), &statement, &[])
            .await
            .unwrap();
    }
    legacy_pool.close().await;

    let dest = Database::open_in_memory().unwrap();
    dest.import_stable_state(temp.path()).unwrap();

    let restored = dest.load_config().unwrap();
    assert_eq!(restored.servers.len(), 1);
    assert_eq!(restored.servers[0].host, "news.example.com");
    assert_eq!(restored.servers[0].max_download_speed, 0);
    assert_eq!(restored.servers[0].tls_name_mismatch_certificate_der, None);
    assert_eq!(
        restored.servers[0].download_quota,
        crate::servers::ServerDownloadQuotaConfig::default()
    );
    assert_eq!(dest.server_download_usage(1).unwrap(), None);
}

// A bundle from before the RSS attribute tables keeps each feed's and
// rule's attributes as a JSON list on its row; the import carries each
// list's key and value pairs, in order and with their duplicates, passes
// over any other element, and carries text that is not a list as none.
#[tokio::test]
async fn a_legacy_bundles_rss_attribute_lists_come_back_as_rows() {
    let src = Database::open_in_memory().unwrap();
    let feed = |id: u32| RssFeedRow {
        scripts: Vec::new(),
        id,
        name: format!("feed {id}"),
        url: format!("https://example.com/{id}"),
        enabled: true,
        poll_interval_secs: 900,
        username: None,
        password: None,
        default_category: None,
        default_metadata: Vec::new(),
        etag: None,
        last_modified: None,
        last_polled_at: None,
        last_success_at: None,
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
    };
    for id in 1..=3 {
        src.insert_rss_feed(&feed(id)).unwrap();
    }
    src.insert_rss_rule(&RssRuleRow {
        id: 1,
        feed_id: 1,
        sort_order: 0,
        enabled: true,
        action: RssRuleAction::Accept,
        title_regex: None,
        item_categories: Vec::new(),
        min_size_bytes: None,
        max_size_bytes: None,
        category_override: None,
        metadata: Vec::new(),
    })
    .unwrap();

    let temp = tempfile::NamedTempFile::new().unwrap();
    src.export_stable_state(temp.path()).unwrap();

    let legacy_pool = open_artifact_pool(temp.path()).await;
    let store = artifact_datastore(&legacy_pool);
    for statement in [
        "DROP TABLE rss_feed_attributes",
        "DROP TABLE rss_rule_attributes",
        "ALTER TABLE rss_feeds ADD COLUMN default_metadata TEXT",
        "ALTER TABLE rss_rules ADD COLUMN metadata TEXT",
        r#"UPDATE rss_feeds SET default_metadata = '[["a","1"],["a","2"],["b","3"]]' WHERE id = 1"#,
        r#"UPDATE rss_feeds SET default_metadata = '[["broken"],["a","1"],7,["b","2"]]' WHERE id = 2"#,
        "UPDATE rss_feeds SET default_metadata = 'not json' WHERE id = 3",
        r#"UPDATE rss_rules SET metadata = '[["tag","value"]]' WHERE id = 1"#,
    ] {
        SqlRuntime::execute(store.write_exec(), statement, &[])
            .await
            .unwrap();
    }
    legacy_pool.close().await;

    let dest = Database::open_in_memory().unwrap();
    dest.import_stable_state(temp.path()).unwrap();

    let pairs = |list: &[(&str, &str)]| -> Vec<(String, String)> {
        list.iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    };
    let feeds = dest.list_rss_feeds().unwrap();
    assert_eq!(feeds.len(), 3);
    assert_eq!(
        feeds[0].default_metadata,
        pairs(&[("a", "1"), ("a", "2"), ("b", "3")])
    );
    assert_eq!(feeds[1].default_metadata, pairs(&[("a", "1"), ("b", "2")]));
    assert!(feeds[2].default_metadata.is_empty());
    assert_eq!(
        dest.list_rss_rules(1).unwrap()[0].metadata,
        pairs(&[("tag", "value")])
    );
}

// A bundle from before the history attribute rows keeps each history row's
// attributes as a JSON list on the row, beside the old table of its public
// pairs; the import carries each list's key and value pairs, in order and
// with their duplicates, from the list and not from the old table, passes
// over any other element, carries text that is not a list as none, and
// still leaves out the keys a restore never brings back.
#[tokio::test]
async fn a_legacy_bundles_history_attribute_lists_come_back_as_rows() {
    let src = Database::open_in_memory().unwrap();
    let row = |job_id: u64| JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id,
        job_hash: None,
        name: format!("job {job_id}"),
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
        completed_at: job_id as i64,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    };
    for job_id in 1..=3 {
        src.insert_job_history(&row(job_id)).unwrap();
    }

    let temp = tempfile::NamedTempFile::new().unwrap();
    src.export_stable_state(temp.path()).unwrap();

    let legacy_pool = open_artifact_pool(temp.path()).await;
    let store = artifact_datastore(&legacy_pool);
    for statement in [
        "DROP TABLE job_history_attributes",
        "CREATE TABLE job_history_attributes (
             job_id INTEGER NOT NULL,
             key TEXT NOT NULL,
             value TEXT NOT NULL,
             PRIMARY KEY (job_id, key, value)
         )",
        "ALTER TABLE job_history ADD COLUMN metadata TEXT",
        r#"UPDATE job_history SET metadata = '[["a","1"],["a","1"],["__weaver_diagnostic_source_job_id","9"],["b","2"]]' WHERE job_id = 1"#,
        r#"UPDATE job_history SET metadata = '[["a","1"],["broken"],{"k":"v"},["c","3"]]' WHERE job_id = 2"#,
        "UPDATE job_history SET metadata = 'not json' WHERE job_id = 3",
        // The old table's stale pair is not the list's.
        "INSERT INTO job_history_attributes (job_id, key, value) VALUES (1, 'stale', 'x')",
    ] {
        SqlRuntime::execute(store.write_exec(), statement, &[])
            .await
            .unwrap();
    }
    legacy_pool.close().await;

    let dest = Database::open_in_memory().unwrap();
    dest.import_stable_state(temp.path()).unwrap();

    let history = dest
        .list_job_history(&HistoryFilter {
            attributes: true,
            ..HistoryFilter::default()
        })
        .unwrap();
    let by_job = |job_id: u64| -> Vec<(String, String)> {
        history
            .iter()
            .find(|row| row.job_id == job_id)
            .expect("restored")
            .metadata
            .to_vec()
    };
    let pairs = |list: &[(&str, &str)]| -> Vec<(String, String)> {
        list.iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    };
    assert_eq!(history.len(), 3);
    assert_eq!(by_job(1), pairs(&[("a", "1"), ("a", "1"), ("b", "2")]));
    assert_eq!(by_job(2), pairs(&[("a", "1"), ("c", "3")]));
    assert!(by_job(3).is_empty());
    // The History filters find the carried rows.
    let found = dest
        .list_job_history(&HistoryFilter {
            metadata_has_key: Some("c".into()),
            ..HistoryFilter::default()
        })
        .unwrap();
    assert_eq!(found.iter().map(|row| row.job_id).collect::<Vec<_>>(), [2]);
}

#[tokio::test]
async fn postgres_export_and_import_use_the_portable_sqlite_backup() {
    let Some((source, source_admin, source_schema)) =
        open_postgres_backup_test_db("portable_source").await
    else {
        return;
    };
    source.save_config(&sample_config()).unwrap();
    let backup = tempfile::NamedTempFile::new().unwrap();
    let export = source.export_stable_state(backup.path()).unwrap();
    assert_eq!(export.included_tables, LEGACY_V1_STABLE_TABLES);

    let portable = Database::open(backup.path()).unwrap();
    let portable_config = portable.load_config().unwrap();
    assert_eq!(portable_config.data_dir, "/old/data");
    assert_eq!(portable_config.servers[0].host, "news.example.com");
    assert_eq!(portable_config.categories[0].name, "tv");
    drop(portable);

    let Some((target, target_admin, target_schema)) =
        open_postgres_backup_test_db("portable_target").await
    else {
        drop(source);
        drop_postgres_backup_test_schema(source_admin, source_schema).await;
        return;
    };
    target.import_stable_state(backup.path()).unwrap();
    let target_config = target.load_config().unwrap();
    assert_eq!(target_config.data_dir, "/old/data");
    assert_eq!(target_config.servers[0].host, "news.example.com");
    // The source allows posting; a legacy import never does.
    assert!(sample_config().servers[0].posting_allowed);
    assert!(!target_config.servers[0].posting_allowed);
    assert_eq!(target_config.categories[0].name, "tv");

    drop(source);
    drop(target);
    drop_postgres_backup_test_schema(source_admin, source_schema).await;
    drop_postgres_backup_test_schema(target_admin, target_schema).await;
}

// A legacy backup's key check reads values sealed as bytes too: a torrent
// file sealed with another key, or met with no key, refuses the backup as a
// sealed text value does.
#[tokio::test]
async fn a_legacy_backup_with_a_sealed_blob_is_proved_against_the_key() {
    use crate::persistence::encryption::{EncryptionKey, encrypt_bytes};
    let key = EncryptionKey::generate();
    let other = EncryptionKey::generate();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true),
        )
        .await
        .unwrap();
    let store = artifact_datastore(&pool);
    SqlRuntime::execute(
        store.write_exec(),
        "CREATE TABLE torrents (job_id INTEGER PRIMARY KEY, metainfo BLOB) WITHOUT ROWID",
        &[],
    )
    .await
    .unwrap();
    // A blob in the clear is no sealed value: nothing to prove, key or not.
    SqlRuntime::execute(
        store.write_exec(),
        "INSERT INTO torrents (job_id, metainfo) VALUES (1, {})",
        &[SqlArg::Bytes(b"d4:infod4:name3:onee".to_vec())],
    )
    .await
    .unwrap();
    super::logical::validate_legacy_encryption_key(&path, None)
        .await
        .unwrap();

    SqlRuntime::execute(
        store.write_exec(),
        "INSERT INTO torrents (job_id, metainfo) VALUES (2, {})",
        &[SqlArg::Bytes(
            encrypt_bytes(&key, b"d4:infod4:name3:twoee").unwrap(),
        )],
    )
    .await
    .unwrap();
    pool.close().await;
    super::logical::validate_legacy_encryption_key(&path, Some(&key))
        .await
        .unwrap();
    assert!(
        super::logical::validate_legacy_encryption_key(&path, Some(&other))
            .await
            .is_err()
    );
    let refused = super::logical::validate_legacy_encryption_key(&path, None)
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("no encryption key"),
        "{refused}"
    );
}
