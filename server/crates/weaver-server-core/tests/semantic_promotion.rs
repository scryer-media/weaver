// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Tests write their own fixtures on raw connections.

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]
#![expect(
    clippy::disallowed_methods,
    reason = "writer gate: tests write their own fixtures on raw connections"
)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use weaver_server_core::jobs::duplicate_persistence::JobsDuplicatePersistenceAdmitDuplicateSubmissionQueries;
use weaver_server_core::jobs::queries::JobsQueries;
use weaver_server_disk::store::Location;

use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use tempfile::TempDir;
use tokio::sync::{RwLock, broadcast};
use weaver_model::files::FileRole;
use weaver_nntp::client::{NntpClient, NntpClientConfig};
use weaver_server_core::ingest::{
    SubmitNzbError, compress_nzb_bytes, materialize_semantic_promotion,
};
use weaver_server_core::jobs::working_dir::compute_working_dir;
use weaver_server_core::runtime::system_profile::{
    CpuProfile, DiskProfile, FilesystemType, MemoryProfile, SimdSupport, StorageClass,
    SystemProfile,
};
use weaver_server_core::settings::{Config, SharedConfig};
use weaver_server_core::watch_folder::WatchFolderConfig;
use weaver_server_core::{
    Database, DuplicateAdmission, DuplicateAdmissionRequest, DuplicateMode, DuplicatePolicy,
    FileSpec, FingerprintEvidence, JobId, JobSpec, Pipeline, PipelineMetrics, SchedulerError,
    SchedulerHandle, SegmentSpec, SemanticCandidateSource, SemanticCandidateState,
    SemanticDuplicate, SemanticDuplicateLifecycleEvent, SemanticPromotionState,
    SharedPipelineState, SubmissionOrigin, semantic_duplicate_lifecycle_metrics_snapshot,
};

struct Harness {
    temp_dir: TempDir,
    db_path: PathBuf,
    handle: SchedulerHandle,
    db: Database,
    pipeline_task: tokio::task::JoinHandle<()>,
}

impl Harness {
    async fn new() -> Self {
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("weaver.db");
        let data_dir = temp_dir.path().join("data");
        let intermediate_dir = temp_dir.path().join("intermediate");
        let complete_dir = temp_dir.path().join("complete");
        let db = Database::open(&db_path).unwrap();
        let config: SharedConfig = Arc::new(RwLock::new(Config {
            upload_cap: None,
            seeding: None,
            torrent: Default::default(),
            posting: Default::default(),
            data_dir: data_dir.display().to_string(),
            hardware_profile: None,
            intermediate_dir: Some(intermediate_dir.display().to_string()),
            complete_dir: Some(complete_dir.display().to_string()),
            servers: vec![],
            categories: vec![],
            retry: None,
            bandwidth: Default::default(),
            propagation_delay_secs: None,
            max_concurrent_nzbs: None,
            cleanup_after_extract: Some(true),
            delete_failed_job_files: None,
            history_retention_days: None,
            watch_folder: WatchFolderConfig::default(),
            duplicate_policy: Default::default(),
            direct_store: None,
            delivery_naming: None,
            metrics: Default::default(),
            config_path: None,
        }));
        let (event_tx, _) = broadcast::channel(1024);
        let state = SharedPipelineState::new(PipelineMetrics::new(), vec![]);
        let handle = SchedulerHandle::new(event_tx.clone(), state.clone());
        let nntp = NntpClient::new(NntpClientConfig {
            servers: vec![],
            max_idle_age: Duration::from_secs(1),
            max_retries_per_server: 1,
            soft_timeout: Duration::from_secs(15),
        });
        let profile = SystemProfile {
            cpu: CpuProfile {
                physical_cores: 4,
                logical_cores: 4,
                simd: SimdSupport::default(),
                cgroup_limit: None,
            },
            memory: MemoryProfile {
                total_bytes: 8 * 1024 * 1024 * 1024,
                available_bytes: 8 * 1024 * 1024 * 1024,
                cgroup_limit: None,
                guessed: false,
            },
            disk: DiskProfile {
                storage_class: StorageClass::Ssd,
                filesystem: FilesystemType::Apfs,
                sequential_write_mbps: 1000.0,
                random_read_iops: 50_000.0,
                same_filesystem: true,
            },
        };
        let backlog_base_bytes = 16 * 1024 * 1024;
        let mut pipeline = Pipeline::new(
            event_tx,
            nntp,
            backlog_base_bytes,
            profile,
            data_dir,
            Location::local(intermediate_dir),
            Location::local(complete_dir),
            0,
            4,
            vec![],
            weaver_server_core::jobs::HoldSet::default(),
            state,
            db.clone(),
            config,
            weaver_server_core::runtime::StartupDiskGate::opened(),
            std::sync::Arc::new(weaver_server_core::operations::VolumeWriters::new()),
            std::sync::Arc::new(weaver_server_core::operations::VolumeBuffers::new()),
        )
        .await
        .unwrap();
        let pipeline_task = tokio::spawn(async move { pipeline.run().await });
        Self {
            temp_dir,
            db_path,
            handle,
            db,
            pipeline_task,
        }
    }

    async fn expire_promotion_lease(&self, job_id: JobId, generation: i64) {
        let options = SqliteConnectOptions::new()
            .filename(&self.db_path)
            .create_if_missing(false);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .unwrap();
        let changed = sqlx::query(
            "UPDATE semantic_duplicate_candidates
             SET promotion_lease_expires_at = 0
             WHERE job_id = ? AND promotion_state = 'claimed' AND promotion_generation = ?",
        )
        .bind(job_id.0 as i64)
        .bind(generation)
        .execute(&pool)
        .await
        .unwrap()
        .rows_affected();
        pool.close().await;
        assert_eq!(changed, 1);
    }

    async fn shutdown(self) {
        self.handle.shutdown().await.unwrap();
        self.pipeline_task.await.unwrap();
    }
}

fn source_nzb_zstd() -> Vec<u8> {
    compress_nzb_bytes(
        br#"<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
              <file poster="test" date="1700000000" subject="fallback-source.bin">
                <groups><group>alt.binaries.test</group></groups>
                <segments><segment bytes="10" number="1">fallback-source@example.com</segment></segments>
              </file>
            </nzb>"#,
    )
    .unwrap()
}

// A source's attributes: a key twice, case apart, out of key order.
fn source_metadata() -> Vec<(String, String)> {
    [
        ("test", "semantic-promotion"),
        ("b", "2"),
        ("a", "1"),
        ("test", "semantic-promotion"),
        ("A", "1"),
    ]
    .into_iter()
    .map(|(key, value)| (key.to_string(), value.to_string()))
    .collect()
}

fn score_spec(name: &str, message_id: &str) -> JobSpec {
    JobSpec {
        name: name.to_string(),
        password: None,
        total_bytes: 10,
        category: None,
        metadata: Default::default(),
        files: vec![FileSpec {
            filename: format!("{name}.bin"),
            role: FileRole::Standalone,
            groups: vec!["alt.binaries.test".to_string()],
            posted_at_epoch: None,
            segments: vec![SegmentSpec {
                ordinal: 0,
                article_number: 1,
                bytes: 10,
                message_ids: weaver_server_core::MessageIds::new(vec![message_id.to_string()]),
            }],
        }],
    }
}

fn score_request(spec: &JobSpec, raw_hash_byte: u8, score: i64) -> DuplicateAdmissionRequest {
    DuplicateAdmissionRequest {
        evidence: FingerprintEvidence::from_validated_spec(spec, [raw_hash_byte; 32]),
        mode: DuplicateMode::Score,
        semantic: SemanticDuplicate::from_source("lease-owner-race", score),
        semantic_source: Some(SemanticCandidateSource {
            nzb_zstd: source_nzb_zstd(),
            filename: Some("fallback-source.nzb".to_string()),
            password: None,
            category: None,
            metadata: source_metadata(),
        }),
        origin: SubmissionOrigin::Api,
        idempotency: None,
        policy: DuplicatePolicy::default(),
    }
}

fn admission_job_id(admission: DuplicateAdmission) -> JobId {
    match admission {
        DuplicateAdmission::Accepted { job_id, .. } | DuplicateAdmission::Parked { job_id, .. } => {
            job_id
        }
        outcome => panic!("expected semantic admission, got {outcome:?}"),
    }
}

#[tokio::test]
async fn expired_promotion_owner_cannot_materialize_after_reclaim() {
    let harness = Harness::new().await;
    let metric_count = |event| {
        semantic_duplicate_lifecycle_metrics_snapshot()
            .into_iter()
            .find(|metric| metric.event == event)
            .map_or_default(|metric| metric.count)
    };
    let before_recovery = metric_count(SemanticDuplicateLifecycleEvent::PromotionRecovery);
    let before_failure = metric_count(SemanticDuplicateLifecycleEvent::PromotionFailure);
    let before_promote = metric_count(SemanticDuplicateLifecycleEvent::Promote);
    let incumbent = score_spec("lease-incumbent", "lease-incumbent@example.com");
    let fallback = score_spec("lease-fallback", "lease-fallback@example.com");
    let incumbent_job = admission_job_id(
        harness
            .db
            .admit_duplicate_submission(&score_request(&incumbent, 1, 100))
            .unwrap(),
    );
    let fallback_job = admission_job_id(
        harness
            .db
            .admit_duplicate_submission(&score_request(&fallback, 2, 90))
            .unwrap(),
    );
    assert_eq!(
        harness
            .db
            .semantic_candidate_snapshot(fallback_job)
            .unwrap()
            .unwrap()
            .state,
        SemanticCandidateState::Parked
    );

    assert!(
        harness
            .db
            .mark_semantic_candidate_bad(incumbent_job)
            .unwrap()
    );
    let stale_owner = harness
        .db
        .claim_semantic_promotion(incumbent_job)
        .unwrap()
        .expect("fallback should be claimed");
    assert_eq!(stale_owner.job_id, fallback_job);
    assert_eq!(
        stale_owner.source.filename.as_deref(),
        Some("fallback-source.nzb")
    );
    assert_eq!(stale_owner.source.nzb_zstd, source_nzb_zstd());
    assert_eq!(stale_owner.source.metadata, source_metadata());
    harness
        .expire_promotion_lease(fallback_job, stale_owner.generation)
        .await;

    let mut recovered = harness.db.reconcile_semantic_promotion_claims(8).unwrap();
    assert_eq!(recovered.len(), 1);
    let current_owner = recovered.pop().unwrap();
    assert_eq!(current_owner.job_id, fallback_job);
    assert_eq!(current_owner.generation, stale_owner.generation + 1);
    assert_eq!(
        current_owner.source.filename.as_deref(),
        Some("fallback-source.nzb")
    );
    assert_eq!(current_owner.source.nzb_zstd, source_nzb_zstd());
    assert_eq!(current_owner.source.metadata, source_metadata());

    let work_dir = compute_working_dir(
        &Location::local(harness.temp_dir.path().join("intermediate")),
        fallback_job,
        "fallback-source",
    );
    assert!(!work_dir.exists());

    let stale = materialize_semantic_promotion(&harness.db, &harness.handle, stale_owner)
        .await
        .unwrap_err();
    assert!(matches!(
        stale,
        SubmitNzbError::Scheduler(SchedulerError::SemanticSuperseded)
    ));
    assert!(
        !work_dir.exists(),
        "stale owner created a persistent workdir"
    );
    assert!(harness.handle.get_job(fallback_job).is_err());
    assert!(harness.db.load_active_jobs().unwrap().is_empty());
    let claimed = harness
        .db
        .semantic_candidate_snapshot(fallback_job)
        .unwrap()
        .unwrap();
    assert_eq!(claimed.state, SemanticCandidateState::Active);
    assert_eq!(claimed.promotion_state, SemanticPromotionState::Claimed);
    assert!(claimed.source_stored);

    // A promoted job enters the queue without ever passing through
    // `submit_nzb`, so it is this call — not the original admission — that has
    // to account for it in `weaver_jobs_submitted_total`.
    let promoted_submissions = |handle: &SchedulerHandle| {
        handle
            .job_lifecycle_metrics_snapshot()
            .submitted
            .into_iter()
            .filter(|row| row.origin == SubmissionOrigin::InternalRedownload)
            .map(|row| row.count)
            .sum::<u64>()
    };
    assert_eq!(promoted_submissions(&harness.handle), 0);

    assert_eq!(
        materialize_semantic_promotion(&harness.db, &harness.handle, current_owner)
            .await
            .unwrap(),
        fallback_job
    );
    assert_eq!(promoted_submissions(&harness.handle), 1);
    assert!(harness.handle.get_job(fallback_job).is_ok());
    let active_jobs = harness.db.load_active_jobs().unwrap();
    assert_eq!(active_jobs.len(), 1);
    assert!(active_jobs.contains_key(&fallback_job));
    assert_eq!(
        harness
            .db
            .semantic_candidate_snapshot(fallback_job)
            .unwrap()
            .unwrap()
            .promotion_state,
        SemanticPromotionState::None
    );
    assert!(metric_count(SemanticDuplicateLifecycleEvent::PromotionRecovery) > before_recovery);
    assert!(metric_count(SemanticDuplicateLifecycleEvent::PromotionFailure) > before_failure);
    assert!(metric_count(SemanticDuplicateLifecycleEvent::Promote) > before_promote);
    harness.shutdown().await;
}
