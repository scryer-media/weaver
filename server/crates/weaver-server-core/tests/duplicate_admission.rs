// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;
use std::sync::{Arc, Barrier};
use weaver_server_core::history::nzbget_state::HistoryNzbgetStateQueries;
use weaver_server_core::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use weaver_server_core::history::queries::HistoryQueries;
use weaver_server_core::jobs::duplicate_persistence::JobsDuplicatePersistenceAdmitDuplicateSubmissionQueries;
use weaver_server_core::jobs::duplicate_persistence::JobsDuplicatePersistenceApplySemanticTerminalCauseQueries;
use weaver_server_core::jobs::persistence::JobsPersistenceQueries;
use weaver_server_core::operations::recovery::credentials::StoredCredentialQueries;
use weaver_server_core::persistence::WriteLabel;
use weaver_server_disk::store::Location;

use weaver_model::files::FileRole;
use weaver_server_core::ingest::{
    compress_nzb_bytes, reconcile_duplicate_fingerprint_backfill,
    run_duplicate_fingerprint_backfill_batch,
};
use weaver_server_core::{
    ActiveJob, CallerScopedIdempotency, Database, DuplicateAction, DuplicateAdmission,
    DuplicateAdmissionRequest, DuplicateBackfillState, DuplicateIdentityOnDelete, DuplicateMode,
    DuplicatePolicy, FileSpec, FingerprintEvidence, FingerprintKind, JobHistoryRow, JobId, JobSpec,
    SegmentSpec, SemanticCandidateSource, SemanticCandidateState, SemanticDuplicate,
    SemanticDuplicateLifecycleEvent, SemanticPromotionState, SemanticTerminalCause,
    SubmissionOrigin, normalize_semantic_duplicate_key, record_semantic_duplicate_lifecycle_metric,
    semantic_duplicate_lifecycle_metrics_snapshot,
};

fn spec(files: Vec<Vec<(&str, u32)>>) -> JobSpec {
    JobSpec {
        name: "The.Release-Name".to_string(),
        password: None,
        files: files
            .into_iter()
            .enumerate()
            .map(|(file_index, segments)| FileSpec {
                filename: format!("payload-{file_index}.rar"),
                role: FileRole::Unknown,
                groups: vec![],
                posted_at_epoch: None,
                segments: segments
                    .into_iter()
                    .enumerate()
                    .map(|(ordinal, (message_id, bytes))| SegmentSpec {
                        ordinal: ordinal as u32,
                        article_number: ordinal as u32 + 1,
                        bytes,
                        message_ids: weaver_server_core::MessageIds::new(vec![
                            message_id.to_string(),
                        ]),
                    })
                    .collect(),
            })
            .collect(),
        total_bytes: 0,
        category: None,
        metadata: Default::default(),
    }
}

fn request(spec: &JobSpec, raw_hash_byte: u8) -> DuplicateAdmissionRequest {
    DuplicateAdmissionRequest {
        evidence: FingerprintEvidence::from_validated_spec(spec, [raw_hash_byte; 32]),
        mode: DuplicateMode::Enforce,
        semantic: None,
        semantic_source: None,
        origin: SubmissionOrigin::Api,
        idempotency: None,
        policy: DuplicatePolicy::default(),
    }
}

fn score_request(
    spec: &JobSpec,
    raw_hash_byte: u8,
    key: &str,
    score: i64,
) -> DuplicateAdmissionRequest {
    let mut request = request(spec, raw_hash_byte);
    request.mode = DuplicateMode::Score;
    request.semantic = SemanticDuplicate::from_source(key, score);
    request.semantic_source = Some(SemanticCandidateSource {
        nzb_zstd: vec![raw_hash_byte],
        filename: Some(format!("candidate-{raw_hash_byte}.nzb")),
        password: None,
        category: None,
        metadata: vec![("origin".to_string(), "test".to_string())],
    });
    request
}

fn accepted(admission: DuplicateAdmission) -> (weaver_server_core::JobId, DuplicateAction) {
    match admission {
        DuplicateAdmission::Accepted {
            job_id, decision, ..
        } => (job_id, decision.action),
        other => panic!("expected accepted admission, got {other:?}"),
    }
}

fn history(job_id: u64, status: weaver_server_core::jobs::model::HistoryStatus) -> JobHistoryRow {
    JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id,
        job_hash: None,
        name: "The.Release-Name".to_string(),
        status,
        failure_cause: None,
        error_message: None,
        total_bytes: 0,
        downloaded_bytes: 0,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1_000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at: 1,
        completed_at: 2,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    }
}

fn active_backfill_job(job_id: u64, nzb_zstd: Vec<u8>) -> ActiveJob {
    ActiveJob {
        job_id: JobId(job_id),
        nzb_hash: [job_id as u8; 32],
        nzb_path: PathBuf::from(format!("job-{job_id}.nzb")),
        nzb_zstd,
        output_dir: Location::local(PathBuf::from(format!("output-{job_id}"))),
        created_at: job_id,
        category: None,
        metadata: Vec::new(),
        status: weaver_server_core::jobs::model::ActiveStatus::Queued,
        download_state: weaver_server_core::jobs::model::DownloadState::Queued,
        post_state: weaver_server_core::jobs::model::PostState::Idle,
        run_state: weaver_server_core::jobs::model::RunState::Active,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        password_override: None,
        supplied_password_candidates: Vec::new(),
    }
}

#[test]
fn sqlite_admission_enforces_default_status_matrix() {
    let db = Database::open_in_memory().unwrap();
    let original = spec(vec![vec![("one@example", 10), ("two@example", 20)]]);
    let (first, action) = accepted(
        db.admit_duplicate_submission(&request(&original, 1))
            .unwrap(),
    );
    assert_eq!(action, DuplicateAction::Accept);
    db.activate_duplicate_admission(first).unwrap();

    let blocked = db
        .admit_duplicate_submission(&request(&original, 2))
        .unwrap();
    assert!(matches!(blocked, DuplicateAdmission::Blocked { .. }));

    let bytes_changed = spec(vec![vec![("one@example", 11), ("two@example", 20)]]);
    let (bytes_changed_job, action) = accepted(
        db.admit_duplicate_submission(&request(&bytes_changed, 3))
            .unwrap(),
    );
    assert_eq!(action, DuplicateAction::Pause);
    db.insert_job_history(&history(
        bytes_changed_job.0,
        weaver_server_core::jobs::model::HistoryStatus::Failed,
    ))
    .unwrap();

    let articles_reordered = spec(vec![vec![("two@example", 20), ("one@example", 10)]]);
    let (_, action) = accepted(
        db.admit_duplicate_submission(&request(&articles_reordered, 4))
            .unwrap(),
    );
    assert_eq!(action, DuplicateAction::Warn);

    db.insert_job_history(&history(
        first.0,
        weaver_server_core::jobs::model::HistoryStatus::Failed,
    ))
    .unwrap();
    let (_, action) = accepted(
        db.admit_duplicate_submission(&request(&original, 5))
            .unwrap(),
    );
    assert_eq!(action, DuplicateAction::Warn);
}

#[test]
fn idempotency_conflicts_even_when_force_bypasses_duplicates() {
    let db = Database::open_in_memory().unwrap();
    let original = spec(vec![vec![("one@example", 10)]]);
    let key = CallerScopedIdempotency::new("graphql:user-1", "request-1").unwrap();
    let mut first_request = request(&original, 7);
    first_request.idempotency = Some(key.clone());
    let (first, _) = accepted(db.admit_duplicate_submission(&first_request).unwrap());

    assert!(matches!(
        db.admit_duplicate_submission(&first_request).unwrap(),
        DuplicateAdmission::Idempotent { job_id, .. } if job_id == first
    ));

    let mut conflicting = request(&spec(vec![vec![("other@example", 10)]]), 8);
    conflicting.mode = DuplicateMode::Force;
    conflicting.idempotency = Some(key);
    assert!(matches!(
        db.admit_duplicate_submission(&conflicting).unwrap(),
        DuplicateAdmission::IdempotencyConflict { job_id } if job_id == first
    ));
}

#[test]
fn user_history_deletion_forgets_identity_and_allows_resubmission() {
    let db = Database::open_in_memory().unwrap();
    let original = spec(vec![vec![("one@example", 10)]]);
    let (job_id, _) = accepted(
        db.admit_duplicate_submission(&request(&original, 9))
            .unwrap(),
    );
    db.activate_duplicate_admission(job_id).unwrap();
    db.insert_job_history(&history(
        job_id.0,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();
    assert!(
        db.delete_job_history_and_forget_duplicate_identity(job_id.0)
            .unwrap()
    );
    assert!(db.duplicate_snapshot(job_id).unwrap().is_none());
    assert!(db.forget_duplicate_identity(job_id).unwrap());
    assert!(matches!(
        db.admit_duplicate_submission(&request(&original, 10))
            .unwrap(),
        DuplicateAdmission::Accepted { .. }
    ));
}

#[test]
fn nzbget_hidden_history_keeps_duplicate_identity() {
    let db = Database::open_in_memory().unwrap();
    let original = spec(vec![vec![("hidden@example", 10)]]);
    let (job_id, _) = accepted(
        db.admit_duplicate_submission(&request(&original, 13))
            .unwrap(),
    );
    db.activate_duplicate_admission(job_id).unwrap();
    db.insert_job_history(&history(
        job_id.0,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();

    assert!(db.set_nzbget_history_hidden(job_id.0, true).unwrap());
    assert!(
        !db.set_nzbget_history_hidden(job_id.0 + 1_000, true)
            .unwrap()
    );
    let states = db.nzbget_history_states(&[job_id.0]).unwrap();
    assert!(states[&job_id.0].hidden);

    // The hidden row is still history: the row stays in the table and the
    // duplicate identity it owns still blocks the same release.
    assert!(db.get_job_history(job_id.0).unwrap().is_some());
    assert!(db.duplicate_snapshot(job_id).unwrap().is_some());
    assert!(matches!(
        db.admit_duplicate_submission(&request(&original, 14))
            .unwrap(),
        DuplicateAdmission::Blocked { .. }
    ));

    assert!(
        db.delete_job_history_and_forget_duplicate_identity(job_id.0)
            .unwrap()
    );
    assert!(db.nzbget_history_states(&[job_id.0]).unwrap().is_empty());
}

#[test]
fn user_batch_history_delete_forgets_only_history_identities() {
    let db = Database::open_in_memory().unwrap();
    let first_spec = spec(vec![vec![("one@example", 10)]]);
    let second_spec = spec(vec![vec![("two@example", 10)]]);
    let active_spec = spec(vec![vec![("three@example", 10)]]);

    let (first, _) = accepted(
        db.admit_duplicate_submission(&request(&first_spec, 11))
            .unwrap(),
    );
    let (second, _) = accepted(
        db.admit_duplicate_submission(&request(&second_spec, 12))
            .unwrap(),
    );
    let (active, _) = accepted(
        db.admit_duplicate_submission(&request(&active_spec, 13))
            .unwrap(),
    );
    db.activate_duplicate_admission(first).unwrap();
    db.activate_duplicate_admission(second).unwrap();
    db.activate_duplicate_admission(active).unwrap();
    db.insert_job_history(&history(
        first.0,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();
    db.insert_job_history(&history(
        second.0,
        weaver_server_core::jobs::model::HistoryStatus::Failed,
    ))
    .unwrap();

    // The active job has no history row, so the batch skips it and its
    // identity stays.
    assert_eq!(
        db.delete_job_histories_and_forget_duplicate_identities(&[first, second, active])
            .unwrap(),
        vec![first, second]
    );
    assert!(db.duplicate_snapshot(first).unwrap().is_none());
    assert!(db.duplicate_snapshot(second).unwrap().is_none());
    assert!(db.duplicate_snapshot(active).unwrap().is_some());
    assert!(matches!(
        db.admit_duplicate_submission(&request(&first_spec, 14))
            .unwrap(),
        DuplicateAdmission::Accepted { .. }
    ));
}

#[test]
fn batched_history_delete_sweeps_every_emptied_group_and_keeps_the_rest() {
    let db = Database::open_in_memory().unwrap();
    let candidate = |db: &Database, byte: u8, key: &str| match db
        .admit_duplicate_submission(&score_request(
            &spec(vec![vec![(&*format!("{key}-{byte}@example"), 10)]]),
            byte,
            key,
            10,
        ))
        .unwrap()
    {
        DuplicateAdmission::Accepted { job_id, .. } => {
            db.activate_duplicate_admission(job_id).unwrap();
            job_id
        }
        DuplicateAdmission::Parked { job_id, .. } => job_id,
        outcome => panic!("expected an admitted candidate, got {outcome:?}"),
    };
    // Group B is founded first, so its id is not the highest one: a fresh
    // group for the same key can only get a new id if the old row is gone.
    let b1 = candidate(&db, 31, "group-b");
    let b2 = candidate(&db, 32, "group-b");
    let a1 = candidate(&db, 33, "group-a");
    let a2 = candidate(&db, 34, "group-a");
    let group_b = db
        .semantic_candidate_snapshot(b1)
        .unwrap()
        .unwrap()
        .group_id;
    let group_a = db
        .semantic_candidate_snapshot(a2)
        .unwrap()
        .unwrap()
        .group_id;
    for job_id in [b1, b2, a1] {
        db.insert_job_history(&history(
            job_id.0,
            weaver_server_core::jobs::model::HistoryStatus::Complete,
        ))
        .unwrap();
    }

    assert_eq!(
        db.delete_job_histories_and_forget_duplicate_identities(&[b1, b2, a1])
            .unwrap(),
        vec![b1, b2, a1]
    );

    // Group A still has a member, so the sweep keeps it.
    let survivor = db.semantic_candidate_snapshot(a2).unwrap().unwrap();
    assert_eq!(survivor.group_id, group_a);
    assert_eq!(survivor.normalized_key, "group-a");
    for job_id in [b1, b2, a1] {
        assert!(db.semantic_candidate_snapshot(job_id).unwrap().is_none());
    }
    // Both of group B's members went in the one batch; the sweep after them
    // removed the emptied group, so the key founds a new one.
    let refounded = candidate(&db, 35, "group-b");
    let refounded_group = db
        .semantic_candidate_snapshot(refounded)
        .unwrap()
        .unwrap()
        .group_id;
    assert_ne!(refounded_group, group_b);
}

// The job ids `sql` (the stale admissions read, or a variant of it) answers
// at `now`.
fn stale_ids(db: &Database, sql: String, now: i64) -> Vec<i64> {
    use weaver_server_core::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let store = db.datastore();
    let mut ids = db
        .run_sql_blocking_local(move || async move {
            SqlRuntime::fetch_all(
                store.read_exec(),
                &sql,
                &[
                    SqlArg::Text("reserved".into()),
                    SqlArg::Text("active".into()),
                    SqlArg::I64(now),
                ],
            )
            .await?
            .iter()
            .map(|row| row.i64("job_id"))
            .collect::<Result<Vec<_>, _>>()
        })
        .unwrap();
    ids.sort_unstable();
    ids
}

// The stale admissions read is a range search of the reservation index, not
// a scan of every snapshot, and answers the rows the unindexed read answers:
// live reservations that ran out by `now` with no job behind them.
#[test]
fn stale_admissions_search_the_reservation_index_and_answer_as_a_scan_does() {
    use weaver_server_core::jobs::duplicate_persistence::STALE_ADMISSIONS_SQL;
    use weaver_server_core::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&active_backfill_job(2, vec![0]))
        .unwrap();
    let store = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&store, WriteLabel::Test, |tx| {
            Box::pin(async move {
                for (job_id, lifecycle, expires_at) in [
                    (1, "reserved", Some(100)),
                    (2, "active", Some(100)),
                    (3, "active", Some(100)),
                    (4, "reserved", Some(4_000_000_000)),
                    (5, "succeeded", None),
                    (6, "parked", None),
                    (7, "failed", Some(100)),
                    (8, "reserved", Some(1_000)),
                ] {
                    tx.execute(
                        "INSERT INTO duplicate_job_snapshots
                            (job_id, lifecycle, normalized_name, admission_action, origin,
                             created_at, updated_at, reservation_expires_at)
                         VALUES ({}, {}, 'seeded', 'accept', 'api', 1, 1, {})",
                        &[
                            SqlArg::I64(job_id),
                            SqlArg::Text(lifecycle.into()),
                            SqlArg::OptI64(expires_at),
                        ],
                    )
                    .await?;
                }
                Ok(())
            })
        })
        .await
    })
    .unwrap();

    let store = db.datastore();
    let plan = db
        .run_sql_blocking_local(move || async move {
            SqlRuntime::fetch_all(
                store.read_exec(),
                &format!("EXPLAIN QUERY PLAN {STALE_ADMISSIONS_SQL}"),
                &[
                    SqlArg::Text("reserved".into()),
                    SqlArg::Text("active".into()),
                    SqlArg::I64(1_000),
                ],
            )
            .await?
            .iter()
            .map(|row| row.text("detail"))
            .collect::<Result<Vec<_>, _>>()
        })
        .unwrap();
    assert!(
        plan.iter().any(|step| step.starts_with("SEARCH s")
            && step.contains("USING INDEX idx_duplicate_job_snapshots_reservation")),
        "{plan:?}"
    );
    assert!(
        !plan.iter().any(|step| step.starts_with("SCAN s")),
        "{plan:?}"
    );

    let unindexed = STALE_ADMISSIONS_SQL.replace(
        "duplicate_job_snapshots AS s",
        "duplicate_job_snapshots AS s NOT INDEXED",
    );
    assert_ne!(unindexed, STALE_ADMISSIONS_SQL);
    for now in [99, 100, 999, 1_000, 5_000_000_000] {
        assert_eq!(
            stale_ids(&db, STALE_ADMISSIONS_SQL.to_string(), now),
            stale_ids(&db, unindexed.clone(), now),
            "at {now}"
        );
    }
    assert_eq!(
        stale_ids(&db, STALE_ADMISSIONS_SQL.to_string(), 1_000),
        vec![1, 3, 8]
    );

    // An admission clears exactly those; the rest keep their snapshots.
    accepted(
        db.admit_duplicate_submission(&request(&spec(vec![vec![("fresh@example", 10)]]), 61))
            .unwrap(),
    );
    for (job_id, kept) in [
        (1, false),
        (2, true),
        (3, false),
        (4, true),
        (5, true),
        (6, true),
        (7, true),
        (8, false),
    ] {
        assert_eq!(
            db.duplicate_snapshot(JobId(job_id)).unwrap().is_some(),
            kept,
            "job {job_id}"
        );
    }
}

// Whether `job_id` has a `forgotten_duplicate_identities` tombstone.
fn tombstoned(db: &Database, job_id: JobId) -> bool {
    use weaver_server_core::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let store = db.datastore();
    db.run_sql_blocking_local(move || async move {
        Ok(SqlRuntime::fetch_optional(
            store.read_exec(),
            "SELECT 1 AS known FROM forgotten_duplicate_identities WHERE job_id = {}",
            &[SqlArg::I64(job_id.0 as i64)],
        )
        .await?
        .is_some())
    })
    .unwrap()
}

// The fingerprint kinds by which `decision` matched `job_id`, sorted.
fn matched(
    decision: &weaver_server_core::DuplicateDecision,
    job_id: JobId,
) -> Vec<FingerprintKind> {
    let mut kinds = decision
        .matches
        .iter()
        .filter(|entry| entry.job_id == job_id)
        .map(|entry| entry.fingerprint.kind)
        .collect::<Vec<_>>();
    kinds.sort_by_key(|kind| kind.as_str());
    kinds.dedup();
    kinds
}

fn decision_of(admission: &DuplicateAdmission) -> &weaver_server_core::DuplicateDecision {
    match admission {
        DuplicateAdmission::Accepted { decision, .. }
        | DuplicateAdmission::Parked { decision, .. }
        | DuplicateAdmission::Blocked { decision } => decision,
        other => panic!("expected a duplicate decision, got {other:?}"),
    }
}

// A completed job whose history entry retention pruned is still recognised
// by every identity the admission check reads: the idempotency key, and each
// fingerprint kind with the action the default policy gives a succeeded job.
// Retention writes no tombstone.
#[test]
fn retention_keeps_every_identity_of_a_pruned_job() {
    let db = Database::open_in_memory().unwrap();
    let original = spec(vec![vec![("one@example", 10), ("two@example", 20)]]);
    let key = CallerScopedIdempotency::new("graphql:user-1", "retained").unwrap();
    let mut first_request = request(&original, 1);
    first_request.idempotency = Some(key.clone());
    let (first, _) = accepted(db.admit_duplicate_submission(&first_request).unwrap());
    db.activate_duplicate_admission(first).unwrap();
    db.insert_job_history(&history(
        first.0,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();

    assert_eq!(
        db.delete_job_histories(&[first], DuplicateIdentityOnDelete::Keep)
            .unwrap(),
        vec![first]
    );
    assert!(db.get_job_history(first.0).unwrap().is_none());
    assert!(db.duplicate_snapshot(first).unwrap().is_some());
    assert!(!tombstoned(&db, first));

    // The same key still names the pruned job.
    assert!(matches!(
        db.admit_duplicate_submission(&first_request).unwrap(),
        DuplicateAdmission::Idempotent { job_id, .. } if job_id == first
    ));

    // The same release: every fingerprint kind matches, and it is blocked.
    let same = db
        .admit_duplicate_submission(&request(&original, 2))
        .unwrap();
    assert!(matches!(same, DuplicateAdmission::Blocked { .. }));
    let mut every = vec![
        FingerprintKind::StrictArticleLayout,
        FingerprintKind::ArticleLayout,
        FingerprintKind::ArticleSet,
        FingerprintKind::NormalizedName,
    ];
    every.sort_by_key(|kind| kind.as_str());
    assert_eq!(matched(decision_of(&same), first), every);

    // Article layout without the strict match: paused.
    let bytes_changed = db
        .admit_duplicate_submission(&request(
            &spec(vec![vec![("one@example", 11), ("two@example", 20)]]),
            3,
        ))
        .unwrap();
    assert_eq!(decision_of(&bytes_changed).action, DuplicateAction::Pause);
    assert!(matched(decision_of(&bytes_changed), first).contains(&FingerprintKind::ArticleLayout));

    // The article set alone: warned.
    let reordered = db
        .admit_duplicate_submission(&request(
            &spec(vec![vec![("two@example", 20), ("one@example", 10)]]),
            4,
        ))
        .unwrap();
    assert_eq!(decision_of(&reordered).action, DuplicateAction::Warn);
    assert!(matched(decision_of(&reordered), first).contains(&FingerprintKind::ArticleSet));

    // The name alone: warned.
    let renamed_only = db
        .admit_duplicate_submission(&request(&spec(vec![vec![("other@example", 10)]]), 5))
        .unwrap();
    assert_eq!(decision_of(&renamed_only).action, DuplicateAction::Warn);
    assert_eq!(
        matched(decision_of(&renamed_only), first),
        vec![FingerprintKind::NormalizedName]
    );
}

// A candidate's stored source as its row holds it: whether it has a
// compressed NZB, its file name, raw (stored) password and category, and how
// many attribute rows it has.
type StoredSource = (bool, Option<String>, Option<String>, Option<String>, i64);

fn stored_source(db: &Database, job_id: JobId) -> StoredSource {
    use weaver_server_core::persistence::sql_runtime::{SqlArg, SqlRuntime};
    let store = db.datastore();
    db.run_sql_blocking_local(move || async move {
        let row = SqlRuntime::fetch_optional(
            store.read_exec(),
            "SELECT c.source_nzb_zstd IS NOT NULL AS has_nzb, c.source_filename,
                    c.source_password, c.source_category,
                    (SELECT COUNT(*) FROM semantic_duplicate_candidate_attributes AS a
                      WHERE a.job_id = c.job_id) AS attributes
             FROM semantic_duplicate_candidates AS c WHERE c.job_id = {}",
            &[SqlArg::I64(job_id.0 as i64)],
        )
        .await?
        .expect("candidate row");
        Ok((
            row.i64("has_nzb")? != 0,
            row.opt_text("source_filename")?,
            row.opt_text("source_password")?,
            row.opt_text("source_category")?,
            row.i64("attributes")?,
        ))
    })
    .unwrap()
}

// A SCORE winner whose history entry retention pruned still holds its group:
// the same release at no better score is parked behind it. Its stored source
// is cleared and its attribute rows go; a parked member of the group keeps
// its own, its summary still reads, and the stored credentials still check.
#[test]
fn retention_keeps_a_pruned_semantic_winner() {
    let db = Database::open_in_memory().unwrap();
    let mut winner_request = score_request(
        &spec(vec![vec![("winner@example", 10)]]),
        41,
        "semantic-release",
        10,
    );
    let source = winner_request.semantic_source.as_mut().unwrap();
    source.password = Some("winner-password".into());
    source.category = Some("movies".into());
    let (winner, _) = accepted(db.admit_duplicate_submission(&winner_request).unwrap());
    let mut member_request = score_request(
        &spec(vec![vec![("member@example", 10)]]),
        40,
        "semantic-release",
        5,
    );
    member_request.semantic_source.as_mut().unwrap().password = Some("member-password".into());
    let member = match db.admit_duplicate_submission(&member_request).unwrap() {
        DuplicateAdmission::Parked { job_id, .. } => job_id,
        outcome => panic!("expected a parked member, got {outcome:?}"),
    };
    let member_before = stored_source(&db, member);
    assert_eq!(
        (&member_before.1, member_before.2.is_some(), member_before.4),
        (&Some("candidate-40.nzb".to_string()), true, 1)
    );
    let winner_before = stored_source(&db, winner);
    assert!(winner_before.0 && winner_before.2.is_some() && winner_before.4 == 1);

    db.activate_duplicate_admission(winner).unwrap();
    db.insert_job_history(&history(
        winner.0,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();
    db.delete_job_histories(&[winner, member], DuplicateIdentityOnDelete::Keep)
        .unwrap();

    let pruned = db.semantic_candidate_snapshot(winner).unwrap().unwrap();
    assert_eq!(pruned.score, 10);
    assert_eq!(pruned.state, SemanticCandidateState::Active);
    assert!(!pruned.source_stored);
    assert_eq!(stored_source(&db, winner), (false, None, None, None, 0));
    assert_eq!(stored_source(&db, member), member_before);

    let summaries = db.duplicate_summaries(&[winner, member]).unwrap();
    let member_summary = summaries[&member].semantic.as_ref().unwrap();
    assert_eq!(member_summary.state, SemanticCandidateState::Parked);
    assert!(member_summary.source_stored);
    assert!(!summaries[&winner].semantic.as_ref().unwrap().source_stored);

    db.migrate_plaintext_credentials().unwrap();
    assert!(db.has_encrypted_credentials().unwrap());
    db.validate_encrypted_credentials(db.encryption_key().unwrap())
        .unwrap();

    assert!(matches!(
        db.admit_duplicate_submission(&score_request(
            &spec(vec![vec![("again@example", 10)]]),
            42,
            "semantic-release",
            10,
        ))
        .unwrap(),
        DuplicateAdmission::Parked { .. }
    ));
}

// The same job deleted by an operator is forgotten: nothing matches it, the
// same key and release are accepted anew, and its tombstone is written.
#[test]
fn operator_delete_forgets_what_retention_keeps() {
    let db = Database::open_in_memory().unwrap();
    let original = spec(vec![vec![("one@example", 10), ("two@example", 20)]]);
    let key = CallerScopedIdempotency::new("graphql:user-1", "forgotten").unwrap();
    let mut first_request = request(&original, 1);
    first_request.idempotency = Some(key);
    let (first, _) = accepted(db.admit_duplicate_submission(&first_request).unwrap());
    db.activate_duplicate_admission(first).unwrap();
    db.insert_job_history(&history(
        first.0,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();

    assert_eq!(
        db.delete_job_histories(&[first], DuplicateIdentityOnDelete::Forget)
            .unwrap(),
        vec![first]
    );
    assert!(db.duplicate_snapshot(first).unwrap().is_none());
    assert!(tombstoned(&db, first));

    let again = db.admit_duplicate_submission(&first_request).unwrap();
    assert!(matches!(again, DuplicateAdmission::Accepted { job_id, .. } if job_id != first));
    assert!(matched(decision_of(&again), first).is_empty());
}

// A SCORE winner an operator deleted leaves its group: the same release at
// the same score is admitted, not parked.
#[test]
fn operator_delete_forgets_a_semantic_winner() {
    let db = Database::open_in_memory().unwrap();
    let (winner, _) = accepted(
        db.admit_duplicate_submission(&score_request(
            &spec(vec![vec![("winner@example", 10)]]),
            43,
            "semantic-forgotten",
            10,
        ))
        .unwrap(),
    );
    db.activate_duplicate_admission(winner).unwrap();
    db.insert_job_history(&history(
        winner.0,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();
    db.delete_job_histories(&[winner], DuplicateIdentityOnDelete::Forget)
        .unwrap();
    assert!(db.semantic_candidate_snapshot(winner).unwrap().is_none());
    assert!(tombstoned(&db, winner));

    assert!(matches!(
        db.admit_duplicate_submission(&score_request(
            &spec(vec![vec![("again@example", 10)]]),
            44,
            "semantic-forgotten",
            10,
        ))
        .unwrap(),
        DuplicateAdmission::Accepted { .. }
    ));
}

// Forgetting a pruned job's identity by its id works with its history entry
// gone, and writes its tombstone.
#[test]
fn a_pruned_job_identity_can_still_be_forgotten() {
    let db = Database::open_in_memory().unwrap();
    let original = spec(vec![vec![("pruned@example", 10)]]);
    let (job_id, _) = accepted(
        db.admit_duplicate_submission(&request(&original, 51))
            .unwrap(),
    );
    db.activate_duplicate_admission(job_id).unwrap();
    db.insert_job_history(&history(
        job_id.0,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();
    db.delete_job_histories(&[job_id], DuplicateIdentityOnDelete::Keep)
        .unwrap();

    assert!(db.forget_duplicate_identity(job_id).unwrap());
    assert!(db.duplicate_snapshot(job_id).unwrap().is_none());
    assert!(tombstoned(&db, job_id));
    assert!(matches!(
        db.admit_duplicate_submission(&request(&original, 52))
            .unwrap(),
        DuplicateAdmission::Accepted { .. }
    ));
}

#[test]
fn backfill_checkpoint_is_resumable() {
    let db = Database::open_in_memory().unwrap();
    assert!(db.duplicate_backfill_state().unwrap().is_none());
    db.save_duplicate_backfill_state(DuplicateBackfillState {
        cursor_job_id: Some(weaver_server_core::JobId(42)),
        completed_at: None,
    })
    .unwrap();
    assert_eq!(
        db.duplicate_backfill_state()
            .unwrap()
            .unwrap()
            .cursor_job_id,
        Some(weaver_server_core::JobId(42))
    );
}

#[tokio::test]
async fn fingerprint_backfill_resumes_and_is_idempotent() {
    let db = Database::open_in_memory().unwrap();
    let nzb_zstd = compress_nzb_bytes(
        br#"<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
              <file poster="test@test.com" date="1234567890" subject="fixture - &quot;file.rar&quot; yEnc (1/1)">
                <groups><group>alt.binaries.test</group></groups>
                <segments><segment bytes="500000" number="1">fixture-seg@test.com</segment></segments>
              </file>
            </nzb>"#,
    )
    .unwrap();
    for job_id in 1..=65 {
        let payload = if job_id == 1 {
            vec![0]
        } else {
            nzb_zstd.clone()
        };
        db.create_active_job(&active_backfill_job(job_id, payload))
            .unwrap();
    }
    // History can legitimately outlive its persisted NZB; it must not stall
    // the cursor after an otherwise valid resume page.
    db.insert_job_history(&history(
        66,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();

    let first = run_duplicate_fingerprint_backfill_batch(&db).await.unwrap();
    assert_eq!(first.scanned, 64);
    assert_eq!(first.backfilled, 63);
    assert_eq!(first.skipped, 1);
    assert!(!first.completed);
    assert!(db.duplicate_snapshot(JobId(64)).unwrap().is_some());
    assert!(db.duplicate_snapshot(JobId(65)).unwrap().is_none());

    let second = reconcile_duplicate_fingerprint_backfill(&db, 2)
        .await
        .unwrap();
    assert_eq!(second.scanned, 2);
    assert_eq!(second.backfilled, 1);
    assert_eq!(second.skipped, 1);
    assert!(second.completed);
    assert!(db.duplicate_snapshot(JobId(65)).unwrap().is_some());

    let replay = run_duplicate_fingerprint_backfill_batch(&db).await.unwrap();
    assert_eq!(replay.scanned, 0);
    assert!(replay.completed);
    assert_eq!(
        db.duplicate_backfill_state()
            .unwrap()
            .unwrap()
            .cursor_job_id,
        Some(JobId(66))
    );
}

#[test]
fn score_admission_keeps_ties_parked_and_promotes_higher_scores() {
    let db = Database::open_in_memory().unwrap();
    let incumbent = spec(vec![vec![("incumbent@example", 10)]]);
    let tie = spec(vec![vec![("tie@example", 10)]]);
    let upgrade = spec(vec![vec![("upgrade@example", 10)]]);

    let first = match db
        .admit_duplicate_submission(&score_request(&incumbent, 21, "  Group－A  ", 10))
        .unwrap()
    {
        DuplicateAdmission::Accepted {
            job_id,
            semantic: Some(semantic),
            ..
        } => {
            assert_eq!(semantic.state, SemanticCandidateState::Active);
            assert_eq!(semantic.normalized_key, "group-a");
            job_id
        }
        outcome => panic!("expected active score candidate, got {outcome:?}"),
    };

    let parked = match db
        .admit_duplicate_submission(&score_request(&tie, 22, "group-a", 10))
        .unwrap()
    {
        DuplicateAdmission::Parked {
            job_id, semantic, ..
        } => {
            assert_eq!(semantic.state, SemanticCandidateState::Parked);
            job_id
        }
        outcome => panic!("expected tied candidate to park, got {outcome:?}"),
    };
    assert_eq!(
        db.duplicate_snapshot(parked).unwrap().unwrap().lifecycle,
        weaver_server_core::DuplicateJobLifecycle::Parked
    );

    let upgraded = match db
        .admit_duplicate_submission(&score_request(&upgrade, 23, "GROUP-A", 11))
        .unwrap()
    {
        DuplicateAdmission::Accepted {
            job_id,
            semantic: Some(semantic),
            ..
        } if semantic.state == SemanticCandidateState::Active
            && semantic.superseded_job_id == Some(first) =>
        {
            job_id
        }
        outcome => panic!("expected higher score candidate to supersede, got {outcome:?}"),
    };
    assert_eq!(
        db.semantic_candidate_snapshot(first)
            .unwrap()
            .unwrap()
            .state,
        SemanticCandidateState::Parked
    );
    assert!(
        db.semantic_candidate_snapshot(first)
            .unwrap()
            .unwrap()
            .source_stored
    );

    db.insert_job_history(&history(
        first.0,
        weaver_server_core::jobs::model::HistoryStatus::Cancelled,
    ))
    .unwrap();
    let superseded = db.semantic_candidate_snapshot(first).unwrap().unwrap();
    assert_eq!(superseded.state, SemanticCandidateState::Parked);
    assert!(superseded.source_stored);
    let summaries = db.duplicate_summaries(&[first, upgraded]).unwrap();
    let parked = summaries[&first].semantic.as_ref().unwrap();
    assert_eq!(parked.state, SemanticCandidateState::Parked);
    assert!(parked.source_stored);
    assert_eq!(
        summaries[&first].fingerprints,
        db.duplicate_summaries(&[first]).unwrap()[&first].fingerprints
    );
    assert!(!summaries[&first].fingerprints.is_empty());
    assert!(summaries[&upgraded].semantic.is_some());
    assert!(db.semantic_candidate_snapshot(upgraded).unwrap().is_some());
}

#[test]
fn all_disables_semantic_grouping_but_not_article_fingerprint_policy() {
    let db = Database::open_in_memory().unwrap();
    let original = spec(vec![vec![("same@example", 10)]]);
    let mut first = score_request(&original, 31, "group-a", 100);
    first.mode = DuplicateMode::All;
    first.semantic = None;
    first.semantic_source = None;
    let (job_id, _) = accepted(db.admit_duplicate_submission(&first).unwrap());
    db.activate_duplicate_admission(job_id).unwrap();

    let mut duplicate = score_request(&original, 32, "group-a", 1);
    duplicate.mode = DuplicateMode::All;
    assert!(matches!(
        db.admit_duplicate_submission(&duplicate).unwrap(),
        DuplicateAdmission::Blocked { .. }
    ));
}

#[test]
fn semantic_keys_use_nfkc_and_full_case_folding() {
    assert_eq!(
        normalize_semantic_duplicate_key("  ＳＴＲＡＳＳＥ  "),
        normalize_semantic_duplicate_key("Straße")
    );
    assert_eq!(
        normalize_semantic_duplicate_key("ΟΣ"),
        normalize_semantic_duplicate_key("ος")
    );
    assert_eq!(normalize_semantic_duplicate_key(" \u{3000} "), None);
}

// What an ended job is to the duplicates held in reserve for it: decided by
// how it ended and by its cause, and by what the download counted against
// its articles only where lost articles are behind the failure.
#[test]
fn an_ended_job_is_judged_by_its_cause() {
    use weaver_server_core::jobs::job_failure::JobFailureCode;
    use weaver_server_core::jobs::model::HistoryStatus;
    let outage = Some(SemanticTerminalCause::ServerAuthQuotaOrOutage);
    for (failure, articles, expected) in [
        (
            JobFailureCode::RepairFailed,
            None,
            SemanticTerminalCause::RepairFailure,
        ),
        (
            JobFailureCode::RepairFailed,
            outage,
            SemanticTerminalCause::ServerAuthQuotaOrOutage,
        ),
        (
            JobFailureCode::MissingArticles,
            None,
            SemanticTerminalCause::MissingArticlesOrLowHealth,
        ),
        (
            JobFailureCode::MissingArticles,
            outage,
            SemanticTerminalCause::ServerAuthQuotaOrOutage,
        ),
        (
            JobFailureCode::ServersUnavailable,
            None,
            SemanticTerminalCause::ServerAuthQuotaOrOutage,
        ),
        (
            JobFailureCode::PasswordRequired,
            outage,
            SemanticTerminalCause::PasswordFailure,
        ),
        (
            JobFailureCode::ArchiveUnreadable,
            Some(SemanticTerminalCause::MissingArticlesOrLowHealth),
            SemanticTerminalCause::ArchiveOrUnpackFailure,
        ),
        (
            JobFailureCode::DiskFull,
            Some(SemanticTerminalCause::MissingArticlesOrLowHealth),
            SemanticTerminalCause::DiskOrPermissionFailure,
        ),
        (
            JobFailureCode::Shutdown,
            None,
            SemanticTerminalCause::Shutdown,
        ),
    ] {
        for status in [HistoryStatus::Failed, HistoryStatus::Partial] {
            assert_eq!(
                SemanticTerminalCause::of_ended(status, Some(failure), articles),
                expected,
                "{status:?} {failure:?} {articles:?}"
            );
        }
        assert_eq!(
            SemanticTerminalCause::of_ended(HistoryStatus::Complete, Some(failure), articles),
            SemanticTerminalCause::Success
        );
        assert_eq!(
            SemanticTerminalCause::of_ended(HistoryStatus::Cancelled, Some(failure), articles),
            SemanticTerminalCause::UserCancelled
        );
    }
    // Weaver stopping, or a disk or server of the operator's, costs a job no
    // other copy of it would survive.
    for code in JobFailureCode::ALL {
        let promoted = SemanticTerminalCause::of_ended(HistoryStatus::Failed, Some(*code), None)
            .is_promotable();
        let another_copy_may_do = matches!(
            code,
            JobFailureCode::MissingArticles
                | JobFailureCode::CorruptArticles
                | JobFailureCode::FilesDamaged
                | JobFailureCode::RepairFailed
                | JobFailureCode::PasswordRequired
                | JobFailureCode::ArchiveUnreadable
                | JobFailureCode::ExtractionLimit
                | JobFailureCode::ExtractionDeadline
                | JobFailureCode::MemoryLimit
                | JobFailureCode::UnwantedContent
        );
        assert_eq!(promoted, another_copy_may_do, "{code:?}");
    }
}

// The words of a failure decide nothing: a row whose text names a password
// and whose cause is the disk promotes no other copy, and one whose text
// says nothing and whose cause is a password does.
#[test]
fn a_reserve_is_promoted_by_the_stored_cause_and_never_by_the_words() {
    use weaver_server_core::jobs::job_failure::JobFailureCode;
    for (id, cause, words, promotion) in [
        (
            201,
            JobFailureCode::DiskFull,
            "invalid password for encrypted archive",
            SemanticPromotionState::None,
        ),
        (
            203,
            JobFailureCode::PasswordRequired,
            "no space left on device",
            SemanticPromotionState::Pending,
        ),
    ] {
        let db = Database::open_in_memory().unwrap();
        let first = spec(vec![vec![("cause-first@example", 10)]]);
        let second = spec(vec![vec![("cause-second@example", 10)]]);
        let job = accepted(
            db.admit_duplicate_submission(&score_request(&first, id, "by-cause", 100))
                .unwrap(),
        )
        .0;
        db.admit_duplicate_submission(&score_request(&second, id + 1, "by-cause", 90))
            .unwrap();
        let mut row = history(
            job.0,
            weaver_server_core::jobs::model::HistoryStatus::Failed,
        );
        row.failure_cause = Some(cause.into());
        row.error_message = Some(words.to_string());
        db.insert_job_history(&row).unwrap();
        let snapshot = db.semantic_candidate_snapshot(job).unwrap().unwrap();
        assert_eq!(snapshot.promotion_state, promotion, "{cause:?}");
    }
}

// Each status a history row is written with moves the job's identity to one
// lifecycle.
#[test]
fn every_history_status_maps_to_one_lifecycle() {
    use weaver_server_core::jobs::duplicate::DuplicateJobLifecycle;
    use weaver_server_core::jobs::duplicate_persistence::history_lifecycle;
    use weaver_server_core::jobs::model::HistoryStatus;
    let table = [
        (HistoryStatus::Complete, DuplicateJobLifecycle::Succeeded),
        (HistoryStatus::Partial, DuplicateJobLifecycle::Failed),
        (HistoryStatus::Failed, DuplicateJobLifecycle::Failed),
        (HistoryStatus::Cancelled, DuplicateJobLifecycle::Cancelled),
    ];
    assert_eq!(table.map(|(status, _)| status), HistoryStatus::ALL);
    for (status, lifecycle) in table {
        assert_eq!(history_lifecycle(status), lifecycle, "{status:?}");
    }
}

// The stored words are the ones history has always held, each reads back
// as itself, and no other word reads as a status.
#[test]
fn history_status_words_round_trip_and_nothing_else_parses() {
    use weaver_server_core::jobs::model::HistoryStatus;
    assert_eq!(
        HistoryStatus::ALL.map(HistoryStatus::as_str),
        ["complete", "partial", "failed", "cancelled"]
    );
    for status in HistoryStatus::ALL {
        assert_eq!(HistoryStatus::parse(status.as_str()), Some(status));
        assert_eq!(HistoryStatus::of_stored(status.as_str()), status);
    }
    for word in [
        "",
        "succeeded",
        "paused",
        "downloading",
        "queued",
        "Complete",
        " failed",
    ] {
        assert_eq!(HistoryStatus::parse(word), None, "{word:?}");
        assert_eq!(
            HistoryStatus::of_stored(word),
            HistoryStatus::Failed,
            "{word:?}"
        );
    }
}

// Written by either history writer, every status moves an admitted job's
// identity to its lifecycle and ends its reservation, so a later
// admission's sweep of lapsed reservations leaves it alone.
#[test]
fn every_history_status_ends_the_reservation_and_keeps_the_identity() {
    use weaver_server_core::history::persistence::insert_job_histories_tx;
    use weaver_server_core::jobs::duplicate_persistence::history_lifecycle;
    use weaver_server_core::jobs::model::HistoryStatus;
    use weaver_server_core::persistence::sql_runtime::SqlRuntime;
    let db = Database::open_in_memory().unwrap();
    let mut written = Vec::new();
    for (index, status) in HistoryStatus::ALL.into_iter().enumerate() {
        for batch in [false, true] {
            let byte = 20 + (index * 2 + usize::from(batch)) as u8;
            let (job_id, _) = accepted(
                db.admit_duplicate_submission(&request(
                    &spec(vec![vec![(&*format!("status-{byte}@example"), 10)]]),
                    byte,
                ))
                .unwrap(),
            );
            db.activate_duplicate_admission(job_id).unwrap();
            assert!(
                db.duplicate_snapshot(job_id)
                    .unwrap()
                    .unwrap()
                    .reservation_expires_at
                    .is_some()
            );
            let row = history(job_id.0, status);
            if batch {
                let store = db.datastore();
                db.run_sql_blocking(async move {
                    SqlRuntime::run_in_transaction(&store, WriteLabel::Test, |tx| {
                        let row = row.clone();
                        Box::pin(async move { insert_job_histories_tx(tx, &[&row]).await })
                    })
                    .await
                })
                .unwrap();
            } else {
                db.insert_job_history(&row).unwrap();
            }
            written.push((job_id, status, batch));
        }
    }
    accepted(
        db.admit_duplicate_submission(&request(&spec(vec![vec![("later@example", 10)]]), 90))
            .unwrap(),
    );
    for (job_id, status, batch) in written {
        let snapshot = db
            .duplicate_snapshot(job_id)
            .unwrap()
            .unwrap_or_else(|| panic!("{status:?} batch={batch}: identity forgotten"));
        assert_eq!(
            snapshot.lifecycle,
            history_lifecycle(status),
            "{status:?} batch={batch}"
        );
        assert_eq!(
            snapshot.reservation_expires_at, None,
            "{status:?} batch={batch}"
        );
    }
}

#[test]
fn promotable_failure_claims_and_releases_best_parked_candidate() {
    let db = Database::open_in_memory().unwrap();
    let failed = spec(vec![vec![("failed@example", 10)]]);
    let fallback = spec(vec![vec![("fallback@example", 10)]]);
    let failed_job = accepted(
        db.admit_duplicate_submission(&score_request(&failed, 41, "group-promote", 100))
            .unwrap(),
    )
    .0;
    let mut fallback_request = score_request(&fallback, 42, "group-promote", 90);
    fallback_request.semantic_source.as_mut().unwrap().password = Some("fallback-password".into());
    let fallback_job = match db.admit_duplicate_submission(&fallback_request).unwrap() {
        DuplicateAdmission::Parked { job_id, .. } => job_id,
        outcome => panic!("expected parked fallback, got {outcome:?}"),
    };

    let mut failed_history = history(
        failed_job.0,
        weaver_server_core::jobs::model::HistoryStatus::Failed,
    );
    failed_history.failure_cause =
        Some(weaver_server_core::jobs::job_failure::JobFailureCode::RepairFailed.into());
    failed_history.error_message = Some("PAR2 repair failed".to_string());
    db.insert_job_history(&failed_history).unwrap();
    let failed_snapshot = db.semantic_candidate_snapshot(failed_job).unwrap().unwrap();
    assert_eq!(failed_snapshot.state, SemanticCandidateState::Nonblocking);
    assert_eq!(
        failed_snapshot.terminal_cause,
        Some(SemanticTerminalCause::RepairFailure)
    );
    assert_eq!(
        failed_snapshot.promotion_state,
        SemanticPromotionState::Pending
    );

    let claim = db
        .claim_semantic_promotion(failed_job)
        .unwrap()
        .expect("promotable failure should claim fallback");
    assert_eq!(claim.job_id, fallback_job);
    assert_eq!(claim.source.nzb_zstd, vec![42]);
    assert_eq!(claim.source.password.as_deref(), Some("fallback-password"));
    assert!(db.has_encrypted_credentials().unwrap());
    assert!(
        db.validate_encrypted_credentials(
            &weaver_server_core::persistence::encryption::EncryptionKey::generate()
        )
        .is_err()
    );
    let claimed = db
        .semantic_candidate_snapshot(fallback_job)
        .unwrap()
        .unwrap();
    assert_eq!(claimed.state, SemanticCandidateState::Active);
    assert_eq!(claimed.promotion_state, SemanticPromotionState::Claimed);

    db.release_semantic_promotion_claim(fallback_job, claim.generation)
        .unwrap();
    let released = db
        .semantic_candidate_snapshot(fallback_job)
        .unwrap()
        .unwrap();
    assert_eq!(released.state, SemanticCandidateState::Parked);
    assert_eq!(released.promotion_state, SemanticPromotionState::None);
}

#[test]
fn a_cause_the_pipeline_names_overrides_the_rows_own() {
    let db = Database::open_in_memory().unwrap();
    let winner = spec(vec![vec![("typed-winner@example", 10)]]);
    let fallback = spec(vec![vec![("typed-fallback@example", 10)]]);
    let winner_job = accepted(
        db.admit_duplicate_submission(&score_request(&winner, 91, "typed-terminal", 100))
            .unwrap(),
    )
    .0;
    let _fallback_job = db
        .admit_duplicate_submission(&score_request(&fallback, 92, "typed-terminal", 90))
        .unwrap();
    let mut history = history(
        winner_job.0,
        weaver_server_core::jobs::model::HistoryStatus::Failed,
    );
    history.failure_cause =
        Some(weaver_server_core::jobs::job_failure::JobFailureCode::RepairFailed.into());
    history.error_message = Some("PAR2 repair failed".to_string());
    db.insert_job_history(&history).unwrap();

    db.apply_semantic_terminal_cause(winner_job, SemanticTerminalCause::ServerAuthQuotaOrOutage)
        .unwrap();
    let snapshot = db.semantic_candidate_snapshot(winner_job).unwrap().unwrap();
    assert_eq!(
        snapshot.terminal_cause,
        Some(SemanticTerminalCause::ServerAuthQuotaOrOutage)
    );
    assert_eq!(snapshot.promotion_state, SemanticPromotionState::None);
    assert!(db.claim_semantic_promotion(winner_job).unwrap().is_none());
}

// The refusal's text names a password, which alone would promote another copy
// of a job that only its share refused.
#[test]
fn a_failed_share_send_promotes_nothing_whatever_its_text_says() {
    use weaver_server_core::jobs::share_send::{ShareSendFailure, ShareSendFailureCode};

    let db = Database::open_in_memory().unwrap();
    let sent = spec(vec![vec![("unsent@example", 10)]]);
    let fallback = spec(vec![vec![("unsent-fallback@example", 10)]]);
    let sent_job = accepted(
        db.admit_duplicate_submission(&score_request(&sent, 95, "unsent", 100))
            .unwrap(),
    )
    .0;
    let _fallback_job = db
        .admit_duplicate_submission(&score_request(&fallback, 96, "unsent", 90))
        .unwrap();
    let mut history = history(
        sent_job.0,
        weaver_server_core::jobs::model::HistoryStatus::Failed,
    );
    history.failure_cause =
        Some(weaver_server_core::jobs::job_failure::JobFailureCode::ShareSendFailed.into());
    history.error_message = Some(
        "could not send the files to the share: the server refused the user name or password"
            .to_string(),
    );
    history.failure = Some(ShareSendFailure {
        code: ShareSendFailureCode::SignInRefused,
        file: None,
    });
    db.insert_job_history(&history).unwrap();
    let snapshot = db.semantic_candidate_snapshot(sent_job).unwrap().unwrap();
    assert_eq!(
        snapshot.terminal_cause,
        Some(SemanticTerminalCause::DiskOrPermissionFailure)
    );
    assert_eq!(snapshot.promotion_state, SemanticPromotionState::None);
}

// A row stored with the server cause, as a job failing past a refusing
// server was before its cause became the missing articles, still reads back
// with that cause and still promotes nothing.
#[test]
fn a_stored_server_cause_still_decodes_and_promotes_nothing() {
    assert_eq!(
        SemanticTerminalCause::from_persisted(
            SemanticTerminalCause::ServerAuthQuotaOrOutage.as_str()
        ),
        Some(SemanticTerminalCause::ServerAuthQuotaOrOutage)
    );
    assert!(!SemanticTerminalCause::ServerAuthQuotaOrOutage.is_promotable());
    let db = Database::open_in_memory().unwrap();
    let stored = spec(vec![vec![("stored-server@example", 10)]]);
    let fallback = spec(vec![vec![("stored-fallback@example", 10)]]);
    let stored_job = accepted(
        db.admit_duplicate_submission(&score_request(&stored, 93, "stored-server", 100))
            .unwrap(),
    )
    .0;
    let _fallback_job = db
        .admit_duplicate_submission(&score_request(&fallback, 94, "stored-server", 90))
        .unwrap();
    let mut history = history(
        stored_job.0,
        weaver_server_core::jobs::model::HistoryStatus::Failed,
    );
    history.failure_cause =
        Some(weaver_server_core::jobs::job_failure::JobFailureCode::ServersUnavailable.into());
    history.error_message = Some("NNTP access denied".to_string());
    db.insert_job_history(&history).unwrap();
    let snapshot = db.semantic_candidate_snapshot(stored_job).unwrap().unwrap();
    assert_eq!(
        snapshot.terminal_cause,
        Some(SemanticTerminalCause::ServerAuthQuotaOrOutage)
    );
    assert_eq!(snapshot.promotion_state, SemanticPromotionState::None);
    assert!(db.claim_semantic_promotion(stored_job).unwrap().is_none());
    assert!(
        db.reconcile_semantic_promotion_claims(8)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn successful_lower_score_is_suppressed_not_redownloaded_after_upgrade_failure() {
    let db = Database::open_in_memory().unwrap();
    let lower = spec(vec![vec![("success@example", 10)]]);
    let upgrade = spec(vec![vec![("upgrade@example", 10)]]);
    let parked = spec(vec![vec![("parked@example", 10)]]);
    let lower_job = accepted(
        db.admit_duplicate_submission(&score_request(&lower, 51, "successful-winner", 10))
            .unwrap(),
    )
    .0;
    db.insert_job_history(&history(
        lower_job.0,
        weaver_server_core::jobs::model::HistoryStatus::Complete,
    ))
    .unwrap();
    assert_eq!(
        db.semantic_candidate_snapshot(lower_job)
            .unwrap()
            .unwrap()
            .terminal_cause,
        Some(SemanticTerminalCause::Success)
    );

    let upgrade_job = accepted(
        db.admit_duplicate_submission(&score_request(&upgrade, 52, "successful-winner", 20))
            .unwrap(),
    )
    .0;
    assert_eq!(
        db.semantic_candidate_snapshot(lower_job)
            .unwrap()
            .unwrap()
            .state,
        SemanticCandidateState::Suppressed
    );
    let parked_job = match db
        .admit_duplicate_submission(&score_request(&parked, 53, "successful-winner", 5))
        .unwrap()
    {
        DuplicateAdmission::Parked { job_id, .. } => job_id,
        outcome => panic!("expected parked lower candidate, got {outcome:?}"),
    };

    let mut failed_upgrade = history(
        upgrade_job.0,
        weaver_server_core::jobs::model::HistoryStatus::Failed,
    );
    failed_upgrade.error_message = Some("archive unpack failed".to_string());
    db.insert_job_history(&failed_upgrade).unwrap();
    // Defense in depth: the parked score-5 source must not resurrect after
    // the score-20 upgrade fails because score-10 already succeeded.
    assert!(db.claim_semantic_promotion(upgrade_job).unwrap().is_none());
    assert_eq!(
        db.semantic_candidate_snapshot(parked_job)
            .unwrap()
            .unwrap()
            .state,
        SemanticCandidateState::Parked
    );
    assert_eq!(
        db.semantic_candidate_snapshot(lower_job)
            .unwrap()
            .unwrap()
            .state,
        SemanticCandidateState::Suppressed
    );
}

#[tokio::test]
async fn explicit_forget_tombstone_prevents_backfill_resurrection() {
    let db = Database::open_in_memory().unwrap();
    let nzb_zstd = compress_nzb_bytes(
        br#"<nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
              <file poster="test@test.com" date="1234567890" subject="fixture - &quot;file.rar&quot; yEnc (1/1)">
                <groups><group>alt.binaries.test</group></groups>
                <segments><segment bytes="500000" number="1">fixture-seg@test.com</segment></segments>
              </file>
            </nzb>"#,
    )
    .unwrap();
    db.create_active_job(&active_backfill_job(71, nzb_zstd.clone()))
        .unwrap();
    assert_eq!(
        run_duplicate_fingerprint_backfill_batch(&db)
            .await
            .unwrap()
            .backfilled,
        1
    );
    assert!(db.forget_duplicate_identity(JobId(71)).unwrap());
    assert!(db.duplicate_snapshot(JobId(71)).unwrap().is_none());

    // Replaying from before the forgotten job cannot restore its snapshot even
    // though its persisted active NZB remains available for normal recovery.
    db.save_duplicate_backfill_state(DuplicateBackfillState {
        cursor_job_id: None,
        completed_at: None,
    })
    .unwrap();
    let replay = run_duplicate_fingerprint_backfill_batch(&db).await.unwrap();
    assert_eq!(replay.scanned, 0);
    assert!(db.duplicate_snapshot(JobId(71)).unwrap().is_none());

    // Forget is also authoritative during the first backfill window, before a
    // snapshot exists at all. Only a truly unknown ID returns false.
    db.create_active_job(&active_backfill_job(72, nzb_zstd))
        .unwrap();
    assert!(db.forget_duplicate_identity(JobId(72)).unwrap());
    assert!(!db.forget_duplicate_identity(JobId(73)).unwrap());
    db.save_duplicate_backfill_state(DuplicateBackfillState {
        cursor_job_id: None,
        completed_at: None,
    })
    .unwrap();
    assert_eq!(
        run_duplicate_fingerprint_backfill_batch(&db)
            .await
            .unwrap()
            .scanned,
        0
    );
    assert!(db.duplicate_snapshot(JobId(72)).unwrap().is_none());
}

#[test]
fn higher_score_supersession_preserves_reserved_lower_candidate_for_promotion() {
    let db = Database::open_in_memory().unwrap();
    let lower = spec(vec![vec![("reserved-lower@example", 10)]]);
    let higher = spec(vec![vec![("reserved-higher@example", 10)]]);
    let lower_job = accepted(
        db.admit_duplicate_submission(&score_request(&lower, 81, "pre-enqueue-race", 10))
            .unwrap(),
    )
    .0;
    let higher_job = accepted(
        db.admit_duplicate_submission(&score_request(&higher, 82, "pre-enqueue-race", 20))
            .unwrap(),
    )
    .0;

    // This is the deterministic database half of the pre-enqueue race: the
    // incumbent is no longer authoritative, but its stored NZB remains a real
    // parked candidate rather than being released/deleted by the stale submit.
    assert_eq!(
        db.semantic_candidate_snapshot(lower_job)
            .unwrap()
            .unwrap()
            .state,
        SemanticCandidateState::Parked
    );
    let mut failed_higher = history(
        higher_job.0,
        weaver_server_core::jobs::model::HistoryStatus::Failed,
    );
    failed_higher.failure_cause =
        Some(weaver_server_core::jobs::job_failure::JobFailureCode::CorruptArticles.into());
    db.insert_job_history(&failed_higher).unwrap();
    let claim = db
        .claim_semantic_promotion(higher_job)
        .unwrap()
        .expect("the retained lower candidate must remain promotable");
    assert_eq!(claim.job_id, lower_job);
    assert_eq!(claim.source.nzb_zstd, vec![81]);
}

// A name fingerprint stored before the name was the release title as posted
// carries version 1. Even with the same digest it never matches a new one.
#[test]
fn a_stored_old_version_name_fingerprint_never_matches() {
    let db = Database::open_in_memory().unwrap();
    let old = spec(vec![vec![("old-name@example", 10)]]);
    let mut old_request = request(&old, 111);
    for fingerprint in &mut old_request.evidence.fingerprints {
        if fingerprint.kind == FingerprintKind::NormalizedName {
            fingerprint.version = 1;
        }
    }
    accepted(db.admit_duplicate_submission(&old_request).unwrap());

    let new = spec(vec![vec![("new-name@example", 10)]]);
    let (_, action) = accepted(db.admit_duplicate_submission(&request(&new, 112)).unwrap());
    assert_eq!(action, DuplicateAction::Accept);

    // The same two jobs, both current, do match by name.
    let again = spec(vec![vec![("again-name@example", 10)]]);
    let (_, action) = accepted(
        db.admit_duplicate_submission(&request(&again, 113))
            .unwrap(),
    );
    assert_eq!(action, DuplicateAction::Warn);
}

#[test]
fn bulk_duplicate_summaries_return_persisted_action_and_evidence_in_one_contract() {
    let db = Database::open_in_memory().unwrap();
    let first = spec(vec![vec![("summary-one@example", 10)]]);
    let second = spec(vec![vec![("summary-two@example", 20)]]);
    let first_job = accepted(
        db.admit_duplicate_submission(&request(&first, 101))
            .unwrap(),
    )
    .0;
    let second_job = accepted(
        db.admit_duplicate_submission(&request(&second, 102))
            .unwrap(),
    )
    .0;

    let summaries = db
        .duplicate_summaries(&[second_job, first_job, first_job])
        .unwrap();
    assert_eq!(summaries.len(), 2);
    let first_summary = summaries.get(&first_job).unwrap();
    assert_eq!(first_summary.admission_action, DuplicateAction::Accept);
    assert_eq!(first_summary.admission_reason, None);
    assert_eq!(first_summary.snapshot.job_id, first_job);
    assert!(!first_summary.fingerprints.is_empty());
    assert!(first_summary.semantic.is_none());
    let second_summary = summaries.get(&second_job).unwrap();
    assert_eq!(second_summary.snapshot.job_id, second_job);
    assert_eq!(second_summary.admission_action, DuplicateAction::Warn);
    assert_eq!(
        second_summary.admission_reason,
        Some(FingerprintKind::NormalizedName)
    );
}

#[test]
fn semantic_lifecycle_metrics_are_fixed_cardinality_events() {
    let before = semantic_duplicate_lifecycle_metrics_snapshot()
        .into_iter()
        .find(|metric| metric.event == SemanticDuplicateLifecycleEvent::PromotionFailure)
        .map_or_default(|metric| metric.count);
    record_semantic_duplicate_lifecycle_metric(SemanticDuplicateLifecycleEvent::PromotionFailure);
    let metrics = semantic_duplicate_lifecycle_metrics_snapshot();
    assert_eq!(
        metrics
            .iter()
            .find(|metric| metric.event == SemanticDuplicateLifecycleEvent::PromotionFailure)
            .map(|metric| metric.count),
        Some(before + 1)
    );
    assert_eq!(
        SemanticDuplicateLifecycleEvent::ALL
            .iter()
            .map(|event| event.as_str())
            .collect::<Vec<_>>(),
        [
            "park",
            "supersede",
            "promote",
            "promotion_recovery",
            "promotion_retry",
            "promotion_failure",
            "promotion_no_fallback",
        ]
    );
}

#[test]
fn sqlite_concurrent_initial_score_claim_has_one_lease_owner() {
    let db = Database::open_in_memory().unwrap();
    let incumbent = spec(vec![vec![("claim-incumbent@example", 10)]]);
    let fallback = spec(vec![vec![("claim-fallback@example", 10)]]);
    let incumbent_job = accepted(
        db.admit_duplicate_submission(&score_request(&incumbent, 111, "sqlite-lease", 100))
            .unwrap(),
    )
    .0;
    let fallback_job = match db
        .admit_duplicate_submission(&score_request(&fallback, 112, "sqlite-lease", 90))
        .unwrap()
    {
        DuplicateAdmission::Parked { job_id, .. } => job_id,
        outcome => panic!("expected parked fallback, got {outcome:?}"),
    };
    assert!(db.mark_semantic_candidate_bad(incumbent_job).unwrap());

    let barrier = Arc::new(Barrier::new(3));
    let owners = (0..2)
        .map(|_| {
            let db = db.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                db.claim_semantic_promotion(incumbent_job).unwrap()
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    let claims = owners
        .into_iter()
        .filter_map(|owner| owner.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].job_id, fallback_job);
    let snapshot = db
        .semantic_candidate_snapshot(fallback_job)
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.state, SemanticCandidateState::Active);
    assert_eq!(snapshot.promotion_state, SemanticPromotionState::Claimed);
}

#[test]
fn semantic_lifecycle_metrics_record_durable_transitions_without_identity_labels() {
    let metric_count = |event| {
        semantic_duplicate_lifecycle_metrics_snapshot()
            .into_iter()
            .find(|metric| metric.event == event)
            .map_or_default(|metric| metric.count)
    };
    let before_park = metric_count(SemanticDuplicateLifecycleEvent::Park);
    let before_supersede = metric_count(SemanticDuplicateLifecycleEvent::Supersede);
    let before_retry = metric_count(SemanticDuplicateLifecycleEvent::PromotionRetry);
    let before_no_fallback = metric_count(SemanticDuplicateLifecycleEvent::PromotionNoFallback);

    let db = Database::open_in_memory().unwrap();
    let first = spec(vec![vec![("metric-first@example", 10)]]);
    let parked = spec(vec![vec![("metric-parked@example", 10)]]);
    let upgrade = spec(vec![vec![("metric-upgrade@example", 10)]]);
    let first_job = accepted(
        db.admit_duplicate_submission(&score_request(&first, 121, "metric-group", 100))
            .unwrap(),
    )
    .0;
    let _parked_job = match db
        .admit_duplicate_submission(&score_request(&parked, 122, "metric-group", 90))
        .unwrap()
    {
        DuplicateAdmission::Parked { job_id, .. } => job_id,
        outcome => panic!("expected parked candidate, got {outcome:?}"),
    };
    let upgrade_job = accepted(
        db.admit_duplicate_submission(&score_request(&upgrade, 123, "metric-group", 110))
            .unwrap(),
    )
    .0;
    assert!(db.mark_semantic_candidate_bad(upgrade_job).unwrap());
    let retry = db
        .claim_semantic_promotion(upgrade_job)
        .unwrap()
        .expect("superseded candidate should be claimable");
    assert_eq!(retry.job_id, first_job);
    assert!(
        db.release_semantic_promotion_claim(retry.job_id, retry.generation)
            .unwrap()
    );

    let no_fallback = spec(vec![vec![("metric-none@example", 10)]]);
    let no_fallback_job = accepted(
        db.admit_duplicate_submission(&score_request(&no_fallback, 124, "metric-none", 100))
            .unwrap(),
    )
    .0;
    assert!(db.mark_semantic_candidate_bad(no_fallback_job).unwrap());
    assert!(
        db.claim_semantic_promotion(no_fallback_job)
            .unwrap()
            .is_none()
    );

    assert!(metric_count(SemanticDuplicateLifecycleEvent::Park) > before_park);
    assert!(metric_count(SemanticDuplicateLifecycleEvent::Supersede) > before_supersede);
    assert!(metric_count(SemanticDuplicateLifecycleEvent::PromotionRetry) > before_retry);
    assert!(
        metric_count(SemanticDuplicateLifecycleEvent::PromotionNoFallback) > before_no_fallback
    );
}
