// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::history::queries::HistoryQueries;
use crate::jobs::model::ActiveStatus;
use crate::jobs::model::HistoryStatus;
use crate::jobs::model::StoredStatus;
use crate::jobs::persistence::CompletedHashProvenance;
use crate::jobs::persistence::JobsPersistenceInternalQueries;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::queries::JobsQueries;
use crate::jobs::repository::JobsRepositoryQueries;
use crate::post_processing::effects::PostProcessingEffectsQueries;
use std::collections::HashMap;
use std::path::PathBuf;
use weaver_server_disk::store::Location;
use weaver_server_postproc::post_processing::job_repository::LeftFiles;

use crate::StateError;
use crate::jobs::assembly::{DetectedArchiveIdentity, DetectedArchiveKind};
use crate::jobs::{ActiveFileIdentity, FileIdentitySource};
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
use crate::{ActiveJob, Database, HistoryFilter, HistoryMetadataEquals, JobHistoryRow, JobId};

fn fetch_i64(db: &Database, sql: impl Into<String>, args: Vec<SqlArg>) -> i64 {
    let datastore = db.datastore();
    let sql = sql.into();
    db.run_sql_blocking_read(async move {
        let row = SqlRuntime::fetch_optional(datastore.read_exec(), &sql, &args)
            .await?
            .ok_or_else(|| StateError::Database(sqlx::Error::RowNotFound.into()))?;
        row.i64_at(0)
    })
    .unwrap()
}

fn fetch_text(db: &Database, sql: impl Into<String>, args: Vec<SqlArg>, column: &str) -> String {
    let datastore = db.datastore();
    let sql = sql.into();
    let column = column.to_string();
    db.run_sql_blocking(async move {
        let row = SqlRuntime::fetch_optional(datastore.read_exec(), &sql, &args)
            .await?
            .ok_or_else(|| StateError::Database(sqlx::Error::RowNotFound.into()))?;
        row.text(&column)
    })
    .unwrap()
}

fn execute_sql(db: &Database, sql: impl Into<String>, args: Vec<SqlArg>) {
    let datastore = db.datastore();
    let sql = sql.into();
    db.run_sql_blocking_read(async move {
        SqlRuntime::execute(datastore.write_exec(), &sql, &args).await?;
        Ok(())
    })
    .unwrap()
}

fn sample_nzb_zstd() -> Vec<u8> {
    crate::ingest::compress_nzb_bytes(
        br#"<?xml version="1.0" encoding="UTF-8"?>
        <nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">
          <file poster="poster" date="1700000000" subject="sample">
            <groups><group>alt.binaries.test</group></groups>
            <segments>
              <segment bytes="10" number="1">abc@test</segment>
            </segments>
          </file>
        </nzb>"#,
    )
    .unwrap()
}

fn sample_job(id: u64) -> ActiveJob {
    ActiveJob {
        job_id: JobId(id),
        nzb_hash: [0xAA; 32],
        nzb_path: PathBuf::from(format!("/tmp/test_{id}.nzb")),
        nzb_zstd: sample_nzb_zstd(),
        output_dir: Location::local(PathBuf::from(format!("/tmp/output_{id}"))),
        created_at: 1700000000 + id,
        category: None,
        metadata: vec![],
        status: ActiveStatus::Queued,
        download_state: crate::jobs::model::DownloadState::Queued,
        post_state: crate::jobs::model::PostState::Idle,
        run_state: crate::jobs::model::RunState::Active,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        password_override: None,
        supplied_password_candidates: Vec::new(),
    }
}

#[test]
fn create_and_load_active_job() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();

    let jobs = db.load_active_jobs().unwrap();
    assert_eq!(jobs.len(), 1);
    let job = &jobs[&JobId(1)];
    assert_eq!(job.nzb_path, PathBuf::from("/tmp/test_1.nzb"));
    assert_eq!(job.status, StoredStatus::Known(ActiveStatus::Queued));
    assert!(job.complete_files.is_empty());
}

#[test]
fn create_active_job_with_file_identities_roundtrips_initial_state() {
    let db = Database::open_in_memory().unwrap();
    let identities = vec![
        ActiveFileIdentity {
            file_index: 0,
            source_filename: "archive.rar".to_string(),
            current_filename: "archive.rar".to_string(),
            canonical_filename: None,
            classification: Some(DetectedArchiveIdentity {
                kind: DetectedArchiveKind::Rar,
                set_name: "archive".to_string(),
                volume_index: Some(0),
            }),
            classification_source: FileIdentitySource::Declared,
        },
        ActiveFileIdentity {
            file_index: 1,
            source_filename: "archive.r00".to_string(),
            current_filename: "archive.r00".to_string(),
            canonical_filename: Some("archive.part02.rar".to_string()),
            classification: Some(DetectedArchiveIdentity {
                kind: DetectedArchiveKind::Rar,
                set_name: "archive".to_string(),
                volume_index: Some(1),
            }),
            classification_source: FileIdentitySource::Probe,
        },
    ];

    db.create_active_job_with_file_identities(&sample_job(1), &identities)
        .unwrap();
    db.complete_file(JobId(1), 0, "archive.rar", &[0x10; 16])
        .unwrap();
    db.complete_file(JobId(1), 1, "archive.r00", &[0x11; 16])
        .unwrap();

    let jobs = db.load_active_jobs().unwrap();
    let job = &jobs[&JobId(1)];
    assert_eq!(job.status, StoredStatus::Known(ActiveStatus::Queued));
    assert_eq!(job.file_identities.len(), 2);
    assert_eq!(job.file_identities.get(&0), Some(&identities[0]));
    assert_eq!(job.file_identities.get(&1), Some(&identities[1]));
}

#[test]
fn complete_file_and_load() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    db.complete_file(JobId(1), 0, "data.rar", &[0x11; 16])
        .unwrap();
    db.complete_file(JobId(1), 1, "data.r00", &[0x22; 16])
        .unwrap();

    let jobs = db.load_active_jobs().unwrap();
    assert_eq!(jobs[&JobId(1)].complete_files.len(), 2);

    let hashes = db.load_complete_file_hashes_any(JobId(1)).unwrap();
    assert_eq!(hashes[&0], [0x11; 16]);
    assert_eq!(hashes[&1], [0x22; 16]);
}

#[test]
fn set_status() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    db.set_active_job_status(JobId(1), ActiveStatus::Verifying, None)
        .unwrap();

    let jobs = db.load_active_jobs().unwrap();
    assert_eq!(
        jobs[&JobId(1)].status,
        StoredStatus::Known(ActiveStatus::Verifying)
    );
}

#[test]
fn set_runtime_state_roundtrip() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    db.set_active_job_runtime(
        JobId(1),
        ActiveStatus::Paused,
        None,
        None,
        None,
        None,
        Some(12_345.0),
        Some(67_890.0),
        Some(ActiveStatus::QueuedExtract),
        None,
        None,
    )
    .unwrap();

    let jobs = db.load_active_jobs().unwrap();
    let recovered = &jobs[&JobId(1)];
    assert_eq!(recovered.status, StoredStatus::Known(ActiveStatus::Paused));
    assert_eq!(recovered.queued_repair_at_epoch_ms, Some(12_345.0));
    assert_eq!(recovered.queued_extract_at_epoch_ms, Some(67_890.0));
    assert_eq!(
        recovered.paused_resume_status,
        Some(StoredStatus::Known(ActiveStatus::QueuedExtract))
    );
}

#[test]
fn archive_job_moves_to_history() {
    let db = Database::open_in_memory().unwrap();
    let mut job = sample_job(1);
    job.metadata = vec![
        ("drone".to_owned(), "1".to_owned()),
        (
            weaver_server_base::ingest::metadata::FULL_FILE_NAMES_METADATA_KEY.to_owned(),
            r#"[{"name":"a.mkv","full_name":"A long name.mkv"}]"#.to_owned(),
        ),
    ];
    db.create_active_job(&job).unwrap();
    assert_eq!(
        db.load_active_jobs().unwrap()[&JobId(1)].metadata,
        job.metadata
    );
    assert_eq!(
        fetch_i64(&db, "SELECT COUNT(*) FROM job_full_file_names", vec![]),
        1
    );
    db.save_job_script_effects(
        1,
        &crate::post_processing::effects::JobScriptEffects {
            parameters: [("script_key".into(), "script-value".into())].into(),
            directory: Some("/tmp/script-working".into()),
            final_directory: Some("/tmp/script-final".into()),
            marked_bad: true,
        },
    )
    .unwrap();

    let history = JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: 1,
        job_hash: None,
        name: "test.nzb".to_string(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 1_000_000,
        downloaded_bytes: 1_000_000,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: Some("/tmp/output_1".to_string()),
        nzb_path: Some("/tmp/test_1.nzb".to_string()),
        created_at: 1700000001,
        completed_at: 1700001000,
        metadata: [
            ("archive_key".to_string(), "archive-value".to_string()),
            (
                crate::history::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
                "req-archive".to_string(),
            ),
        ]
        .into(),
        server_attribution: None,
        archived_at: None,
    };
    db.archive_job(JobId(1), &history).unwrap();

    // Active tables should be empty, the job's attributes with them.
    let jobs = db.load_active_jobs().unwrap();
    assert!(jobs.is_empty());
    for table in ["job_attributes", "job_full_file_names"] {
        assert_eq!(
            fetch_i64(&db, format!("SELECT COUNT(*) FROM {table}"), vec![]),
            0,
            "{table}"
        );
    }

    // History should have the entry.
    let hist = db
        .list_job_history(&HistoryFilter {
            attributes: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(hist.len(), 1);
    assert_eq!(hist[0].name, "test.nzb");
    assert_eq!(hist[0].output_dir, history.output_dir);
    assert!(
        hist[0]
            .metadata
            .iter()
            .any(|(_, value)| value == "script-value")
    );
    assert!(db.job_script_effects(1).unwrap().marked_bad);
    assert_eq!(
        db.count_job_history(&HistoryFilter {
            metadata_equals: Some(HistoryMetadataEquals {
                key: "archive_key".to_string(),
                value: "archive-value".to_string(),
            }),
            ..Default::default()
        })
        .unwrap(),
        1
    );
    assert_eq!(
        db.count_job_history(&HistoryFilter {
            metadata_has_key: Some(crate::history::CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string()),
            ..Default::default()
        })
        .unwrap(),
        0
    );
    // Restart removes the old history bundle before running the new attempt.
    db.delete_job_history(1).unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    let effects = db.job_script_effects(1).unwrap();
    assert!(effects.parameters.is_empty());
    assert!(effects.directory.is_none());
    assert!(effects.final_directory.is_none());
    assert!(!effects.marked_bad);
}

#[test]
fn postprocessing_relocation_replaces_the_earlier_queue_destination() {
    use crate::post_processing::directives::Directive;
    use crate::post_processing::effects::{apply_job_directive, apply_queue_directive};
    use crate::post_processing::model::PipelineOutcome;
    use crate::post_processing::runner::{CompatibilityFacts, JobExecutionContext};

    let temp = tempfile::tempdir().unwrap();
    let complete = temp.path().canonicalize().unwrap();
    let first = complete.join("first");
    let relocated = complete.join("relocated");
    std::fs::create_dir(&first).unwrap();
    let db = Database::open_in_memory().unwrap();
    let mut active = sample_job(1);
    active.output_dir = Location::local(first.clone());
    db.create_active_job(&active).unwrap();
    let mut context = JobExecutionContext {
        job_id: 1,
        name: "relocation".into(),
        nzb_filename: "relocation.nzb".into(),
        category: None,
        group: None,
        source_url: None,
        working_directory: first.clone(),
        final_directory: first.clone(),
        pipeline_outcome: PipelineOutcome::Succeeded,
        par_status: 0,
        unpack_status: 0,
        compatibility: CompatibilityFacts {
            complete_dir: Some(complete),
            ..Default::default()
        },
    };
    apply_queue_directive(
        &db,
        &mut context,
        Directive::FinalDirectory(first.to_string_lossy().into_owned()),
    )
    .unwrap();
    std::fs::write(first.join("payload.bin"), b"payload").unwrap();
    crate::jobs::working_dir::mark_weaver_owned_output_dir(&Location::local(&first), JobId(1))
        .unwrap();
    std::fs::rename(&first, &relocated).unwrap();
    apply_job_directive(
        &db,
        &mut context,
        Directive::Directory(relocated.to_string_lossy().into_owned()),
    )
    .unwrap();
    apply_job_directive(
        &db,
        &mut context,
        Directive::Parameter {
            name: "later".into(),
            value: "value".into(),
        },
    )
    .unwrap();
    let effects = db.job_script_effects(1).unwrap();
    assert_eq!(effects.directory, Some(relocated.clone()));
    assert!(effects.final_directory.is_none());
    assert_eq!(context.working_directory, relocated);
    assert_eq!(context.final_directory, relocated);
    assert!(context.compatibility.final_directory_override.is_none());
    assert_eq!(
        db.load_active_jobs().unwrap()[&JobId(1)].output_dir,
        relocated
    );
    assert!(crate::jobs::working_dir::is_weaver_owned_output_dir(
        &Location::local(&relocated)
    ));
    assert_eq!(
        std::fs::read(relocated.join("payload.bin")).unwrap(),
        b"payload"
    );
    assert!(!first.exists());
}

#[test]
fn script_parameter_budget_refuses_growth_without_partial_persistence() {
    use crate::post_processing::effects::JobScriptEffects;
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    let initial = JobScriptEffects {
        parameters: [("first".into(), "a".repeat(512 * 1024))].into(),
        ..Default::default()
    };
    db.save_job_script_effects(1, &initial).unwrap();
    let excess = JobScriptEffects {
        parameters: [("second".into(), "b".repeat(512 * 1024))].into(),
        ..Default::default()
    };
    assert!(
        db.save_job_script_effects(1, &excess)
            .unwrap_err()
            .to_string()
            .contains("1 MiB")
    );
    assert_eq!(
        db.job_script_effects(1).unwrap().parameters,
        initial.parameters
    );
    assert!(
        !db.load_active_jobs().unwrap()[&JobId(1)]
            .metadata
            .iter()
            .any(|(name, _)| name == "second")
    );
}

#[test]
fn metadata_edit_refreshes_the_warm_script_effects_cache() {
    use crate::jobs::model::{FieldUpdate, JobUpdate};
    use crate::post_processing::effects::JobScriptEffects;
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(7)).unwrap();
    let emitted = JobScriptEffects {
        parameters: [("chain".into(), "emitted".into())].into(),
        ..Default::default()
    };
    db.save_job_script_effects(7, &emitted).unwrap();
    assert_eq!(
        db.job_script_effects(7).unwrap().parameters,
        emitted.parameters
    );

    db.update_active_job(
        JobId(7),
        &JobUpdate {
            metadata: FieldUpdate::Set(vec![("edited".into(), "value".into())]),
            ..Default::default()
        },
    )
    .unwrap();

    let parameters = db.job_script_effects(7).unwrap().parameters;
    assert_eq!(parameters.get("edited").map(String::as_str), Some("value"));
    assert_eq!(parameters.get("chain").map(String::as_str), Some(""));
}

#[test]
fn cancellation_archive_preserves_directives_newer_than_the_runtime_snapshot() {
    use crate::post_processing::effects::JobScriptEffects;
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(42)).unwrap();
    let history = JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: 42,
        job_hash: None,
        name: "cancelled-script".into(),
        status: HistoryStatus::Cancelled,
        failure_cause: None,
        error_message: None,
        total_bytes: 10,
        downloaded_bytes: 10,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: Some("/tmp/old-output".into()),
        nzb_path: None,
        created_at: 1,
        completed_at: 2,
        metadata: [
            ("chain".to_string(), "stale".to_string()),
            ("keep".to_string(), "input".to_string()),
        ]
        .into(),
        server_attribution: None,
        archived_at: None,
    };
    let effects = JobScriptEffects {
        parameters: [("chain".into(), "emitted".into())].into_iter().collect(),
        directory: Some(PathBuf::from("/tmp/moved-output")),
        ..Default::default()
    };
    db.save_job_script_effects(42, &effects).unwrap();
    db.archive_job(JobId(42), &history).unwrap();
    let archived = db.get_job_history(42).unwrap().unwrap();
    let parameters: HashMap<String, String> = archived.metadata.iter().cloned().collect();
    assert_eq!(parameters["chain"], "emitted");
    assert_eq!(parameters["keep"], "input");
    assert_eq!(archived.output_dir.as_deref(), Some("/tmp/moved-output"));
    assert!(db.save_job_script_effects(42, &effects).is_err());
}

#[test]
fn archive_job_conflict_preserves_persisted_nzb_bytes_when_active_row_is_gone() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();

    let mut history = JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: 1,
        job_hash: None,
        name: "test.nzb".to_string(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 1_000_000,
        downloaded_bytes: 1_000_000,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: Some("/tmp/output_1".to_string()),
        nzb_path: Some("/tmp/original.nzb".to_string()),
        created_at: 1_700_000_001,
        completed_at: 1_700_000_010,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    };
    db.archive_job(JobId(1), &history).unwrap();
    let (_, expected_nzb_zstd) = db.load_history_job_persisted_nzb(1).unwrap().unwrap();

    history.status = HistoryStatus::Failed;
    history.error_message = Some("late archive rewrite".to_string());
    history.nzb_path = None;
    db.archive_job(JobId(1), &history).unwrap();

    let (path, nzb_zstd) = db.load_history_job_persisted_nzb(1).unwrap().unwrap();
    assert_eq!(path, PathBuf::from("job-1.nzb"));
    assert_eq!(nzb_zstd, expected_nzb_zstd);
    assert!(db.get_job_history(1).unwrap().unwrap().nzb_path.is_none());
}

fn finished(job_id: u64) -> JobHistoryRow {
    JobHistoryRow {
        output_share: None,
        failure: None,
        job_id,
        job_hash: None,
        name: format!("job-{job_id}.nzb"),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 1_000,
        downloaded_bytes: 1_000,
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
        protocol: crate::jobs::Protocol::Nzb,
    }
}

fn stored_nzbs(db: &Database, job_id: u64) -> i64 {
    fetch_i64(
        db,
        "SELECT COUNT(*) FROM job_nzbs WHERE job_id = {}",
        vec![SqlArg::I64(job_id as i64)],
    )
}

// The narrow read of how and where a job ended gives what the whole row
// gives of it, for every status, folder, protocol and archive time, with
// metadata and server attribution on the row or not, and nothing for an id
// with no row.
#[test]
fn the_output_of_a_history_row_is_what_the_whole_row_holds() {
    let db = Database::open_in_memory().unwrap();
    let mut id = 0;
    for status in ["complete", "failed", "partial", "cancelled", "odd"] {
        for output_dir in [None, Some("/downloads/a job")] {
            for protocol in [crate::jobs::Protocol::Nzb, crate::jobs::Protocol::Torrent] {
                for archived_at in [None, Some(77)] {
                    id += 1;
                    let mut row = finished(id);
                    row.output_dir = output_dir.map(str::to_string);
                    row.protocol = protocol;
                    row.archived_at = archived_at;
                    if id % 2 == 0 {
                        row.metadata = [("k".to_string(), "v".to_string())].into();
                        row.server_attribution = Some("{}".to_string());
                    }
                    // As stored: no writer uses `odd`.
                    db.insert_stored_job_history(&row, status).unwrap();
                }
            }
        }
    }
    assert_eq!(id, 40);
    for job_id in 1..=id {
        let whole = db.get_job_history(job_id).unwrap().unwrap();
        let output = db.job_history_output(job_id).unwrap().unwrap();
        assert_eq!(
            (
                output.status,
                output.output_dir,
                output.protocol,
                output.archived_at
            ),
            (
                whole.status,
                whole.output_dir,
                whole.protocol,
                whole.archived_at
            ),
            "job {job_id}"
        );
    }
    assert!(db.get_job_history(id + 1).unwrap().is_none());
    assert_eq!(db.job_history_output(id + 1).unwrap(), None);
}

// Finishing a job keeps its stored NZB where it is, for its history to read;
// deleting the history row removes it.
#[test]
fn a_finished_jobs_stored_nzb_stays_until_its_history_goes() {
    let db = Database::open_in_memory().unwrap();
    for id in [1, 2] {
        db.create_active_job(&sample_job(id)).unwrap();
        db.archive_job(JobId(id), &finished(id)).unwrap();
        assert_eq!(stored_nzbs(&db, id), 1);
        let (_, nzb) = db.load_history_job_persisted_nzb(id).unwrap().unwrap();
        assert_eq!(nzb, Some(sample_nzb_zstd()));
    }
    assert!(db.delete_job_history(1).unwrap());
    assert_eq!(stored_nzbs(&db, 1), 0);
    assert_eq!(stored_nzbs(&db, 2), 1);
    // A history row with no stored NZB reads none, as before.
    db.insert_job_history(&finished(3)).unwrap();
    let (_, nzb) = db.load_history_job_persisted_nzb(3).unwrap().unwrap();
    assert_eq!(nzb, None);
}

// Retention and the operator's history delete take the stored NZBs of the
// jobs they remove, a whole set in one transaction, and leave the rest.
#[test]
fn a_history_delete_takes_the_stored_nzbs_of_the_jobs_it_removes() {
    let db = Database::open_in_memory().unwrap();
    for id in 1..=5 {
        db.create_active_job(&sample_job(id)).unwrap();
        db.archive_job(JobId(id), &finished(id)).unwrap();
    }
    let deleted = db
        .delete_job_histories_and_forget_duplicate_identities(&[JobId(1), JobId(3), JobId(4)])
        .unwrap();
    assert_eq!(deleted.len(), 3);
    for (id, kept) in [(1, 0), (2, 1), (3, 0), (4, 0), (5, 1)] {
        assert_eq!(stored_nzbs(&db, id), kept, "job {id}");
    }
}

// A job deleted from the queue takes its stored NZB, unless a history row of
// the same id still owns it; that row's delete then takes it.
#[test]
fn deleting_an_active_job_takes_its_stored_nzb_unless_its_history_keeps_it() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    db.delete_active_job(JobId(1)).unwrap();
    assert_eq!(stored_nzbs(&db, 1), 0);

    db.insert_job_history(&finished(2)).unwrap();
    db.create_active_job(&sample_job(2)).unwrap();
    db.delete_active_job(JobId(2)).unwrap();
    assert_eq!(stored_nzbs(&db, 2), 1);
    let (_, nzb) = db.load_history_job_persisted_nzb(2).unwrap().unwrap();
    assert_eq!(nzb, Some(sample_nzb_zstd()));
    assert!(db.delete_job_history(2).unwrap());
    assert_eq!(stored_nzbs(&db, 2), 0);
}

// The start-up sweep removes stored NZBs that neither a queued nor a finished
// job owns, more than one chunk of them, and keeps every other.
#[test]
fn the_orphan_sweep_keeps_the_stored_nzbs_a_job_owns() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    db.create_active_job(&sample_job(2)).unwrap();
    db.archive_job(JobId(2), &finished(2)).unwrap();
    for id in 100..200 {
        execute_sql(
            &db,
            "INSERT INTO job_nzbs (job_id, nzb_zstd) VALUES ({}, x'01')",
            vec![SqlArg::I64(id)],
        );
    }
    execute_sql(
        &db,
        "INSERT INTO active_file_progress (job_id, file_index, coverage) VALUES (150, 0, x'00')",
        vec![],
    );
    let counts = db.prune_orphan_active_state(JobId(1000)).unwrap();
    assert_eq!(counts.job_nzbs, 100);
    assert_eq!(counts.active_file_progress, 1);
    assert_eq!(counts.total_removed(), 101);
    assert_eq!(stored_nzbs(&db, 1), 1);
    assert_eq!(stored_nzbs(&db, 2), 1);
    assert_eq!(fetch_i64(&db, "SELECT COUNT(*) FROM job_nzbs", vec![]), 2);
    assert_eq!(
        db.prune_orphan_active_state(JobId(1000))
            .unwrap()
            .total_removed(),
        0
    );
}

#[test]
fn delete_active_job_cleans_all() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    db.complete_file(JobId(1), 0, "f.rar", &[0; 16]).unwrap();

    db.delete_active_job(JobId(1)).unwrap();

    let jobs = db.load_active_jobs().unwrap();
    assert!(jobs.is_empty());
}

#[test]
fn max_job_id_all_spans_both_tables() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(5)).unwrap();

    let history = JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: 10,
        job_hash: None,
        name: "old.nzb".to_string(),
        status: HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 0,
        downloaded_bytes: 0,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at: 0,
        completed_at: 0,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    };
    db.insert_job_history(&history).unwrap();

    assert_eq!(db.max_job_id_all().unwrap(), 10);
}

#[test]
fn multiple_jobs_isolated() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    db.create_active_job(&sample_job(2)).unwrap();

    db.delete_active_job(JobId(1)).unwrap();

    let jobs = db.load_active_jobs().unwrap();
    assert_eq!(jobs.len(), 1);
    assert!(jobs.contains_key(&JobId(2)));
}

#[test]
fn metadata_roundtrip() {
    let db = Database::open_in_memory().unwrap();
    let mut job = sample_job(1);
    job.metadata = vec![
        ("title".to_string(), "My Movie".to_string()),
        ("year".to_string(), "2024".to_string()),
    ];
    job.category = Some("movies".to_string());
    db.create_active_job(&job).unwrap();

    let jobs = db.load_active_jobs().unwrap();
    let recovered = &jobs[&JobId(1)];
    assert_eq!(recovered.category, Some("movies".to_string()));
    assert_eq!(recovered.metadata.len(), 2);
    assert_eq!(
        recovered.metadata[0],
        ("title".to_string(), "My Movie".to_string())
    );
}

#[test]
fn active_file_identity_roundtrip() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    db.complete_file(JobId(1), 7, "show.part001.rar", &[0x77; 16])
        .unwrap();
    db.save_file_identity(
        JobId(1),
        &ActiveFileIdentity {
            file_index: 7,
            source_filename: "51273aad56a8b904e96928935278a627.101".to_string(),
            current_filename: "show.part001.rar".to_string(),
            canonical_filename: Some("show.part001.rar".to_string()),
            classification: Some(DetectedArchiveIdentity {
                kind: DetectedArchiveKind::Rar,
                set_name: "show".to_string(),
                volume_index: Some(1),
            }),
            classification_source: FileIdentitySource::Par2,
        },
    )
    .unwrap();

    let jobs = db.load_active_jobs().unwrap();
    let recovered = &jobs[&JobId(1)];
    let identity = recovered
        .file_identities
        .get(&7)
        .expect("persisted file identity should reload");
    assert_eq!(
        identity.source_filename,
        "51273aad56a8b904e96928935278a627.101"
    );
    assert_eq!(identity.current_filename, "show.part001.rar");
    assert_eq!(
        identity.canonical_filename.as_deref(),
        Some("show.part001.rar")
    );
    assert_eq!(identity.classification_source, FileIdentitySource::Par2);
    assert!(matches!(
        identity
            .classification
            .as_ref()
            .map(|classification| &classification.kind),
        Some(DetectedArchiveKind::Rar)
    ));
    assert_eq!(
        fetch_text(
            &db,
            "SELECT filename FROM active_files WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(1), SqlArg::I64(7)],
            "filename",
        ),
        "show.part001.rar"
    );

    db.save_file_identity(
        JobId(1),
        &ActiveFileIdentity {
            file_index: 7,
            source_filename: "51273aad56a8b904e96928935278a627.101".to_string(),
            current_filename: "show.part01.rar".to_string(),
            canonical_filename: Some("show.part01.rar".to_string()),
            classification: Some(DetectedArchiveIdentity {
                kind: DetectedArchiveKind::Rar,
                set_name: "show".to_string(),
                volume_index: Some(0),
            }),
            classification_source: FileIdentitySource::Par2,
        },
    )
    .unwrap();
    assert_eq!(
        fetch_text(
            &db,
            "SELECT filename FROM active_files WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(1), SqlArg::I64(7)],
            "filename",
        ),
        "show.part01.rar"
    );
}

#[test]
fn archive_job_uses_requested_job_id_for_history_row() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(7)).unwrap();

    db.archive_job(
        JobId(7),
        &JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id: 999,
            job_hash: None,
            name: "mismatch.nzb".to_string(),
            status: HistoryStatus::Complete,
            failure_cause: None,
            error_message: None,
            total_bytes: 10,
            downloaded_bytes: 10,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: Some("/tmp/output_7".to_string()),
            nzb_path: Some("/tmp/test_7.nzb".to_string()),
            created_at: 1_700_000_001,
            completed_at: 1_700_000_010,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        },
    )
    .unwrap();

    let archived = db.get_job_history(7).unwrap().unwrap();
    assert_eq!(archived.job_id, 7);
    assert_eq!(archived.name, "mismatch.nzb");
    assert!(db.get_job_history(999).unwrap().is_none());
    assert!(db.load_active_jobs().unwrap().is_empty());
}

#[test]
fn late_active_state_writes_noop_after_archive() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    db.archive_job(
        JobId(1),
        &JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id: 1,
            job_hash: None,
            name: "test.nzb".to_string(),
            status: HistoryStatus::Complete,
            failure_cause: None,
            error_message: None,
            total_bytes: 10,
            downloaded_bytes: 10,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: Some("/tmp/output_1".to_string()),
            nzb_path: Some("/tmp/test_1.nzb".to_string()),
            created_at: 1_700_000_001,
            completed_at: 1_700_000_010,
            metadata: Default::default(),
            server_attribution: None,
            archived_at: None,
        },
    )
    .unwrap();

    db.complete_file(JobId(1), 0, "late.rar", &[0x11; 16])
        .unwrap();

    for table in [
        "active_file_progress",
        "active_files",
        "active_extracted",
        "active_detected_archives",
    ] {
        let count = fetch_i64(&db, format!("SELECT COUNT(*) FROM {table}"), vec![]);
        assert_eq!(count, 0, "{table} should remain empty after late writes");
    }
}

#[test]
fn prune_orphan_active_state_removes_only_orphans() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    execute_sql(
        &db,
        "INSERT INTO active_file_progress
         (job_id, file_index, coverage)
         VALUES (1, 0, x'00'), (100, 0, x'00'), (1000, 0, x'00')",
        vec![],
    );
    execute_sql(
        &db,
        "INSERT INTO active_detected_archives
         (job_id, file_index, kind, set_name, volume_index)
         VALUES (102, 0, 'rar', 'set', 0)",
        vec![],
    );

    // Job 1000 is numbered at the floor: a job created after the floor was
    // taken, whose own row may not be written yet. It is left alone.
    let counts = db.prune_orphan_active_state(JobId(1000)).unwrap();
    assert_eq!(counts.active_file_progress, 1);
    assert_eq!(counts.active_detected_archives, 1);
    assert_eq!(counts.total_removed(), 2);
    assert_eq!(
        fetch_i64(
            &db,
            "SELECT COUNT(*) FROM active_file_progress WHERE job_id = 1000",
            vec![],
        ),
        1
    );
    // Run once more, it finds nothing left below the floor.
    assert_eq!(
        db.prune_orphan_active_state(JobId(1000))
            .unwrap()
            .total_removed(),
        0
    );

    let remaining_progress = fetch_i64(
        &db,
        "SELECT COUNT(*) FROM active_file_progress WHERE job_id = 1",
        vec![],
    );
    assert_eq!(remaining_progress, 1);
}

fn bulk_identity(file_index: u32, current_filename: &str) -> ActiveFileIdentity {
    ActiveFileIdentity {
        file_index,
        source_filename: format!("source-{file_index}.bin"),
        current_filename: current_filename.to_string(),
        canonical_filename: None,
        classification: Some(DetectedArchiveIdentity {
            kind: DetectedArchiveKind::Rar,
            set_name: "show".to_string(),
            volume_index: Some(file_index),
        }),
        classification_source: FileIdentitySource::Probe,
    }
}

#[test]
fn save_file_identities_bulk_upserts_and_updates_active_files_filename() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    // active_files rows must exist for the sibling filename update to match.
    db.complete_file(JobId(1), 0, "old-0.rar", &[0x10; 16])
        .unwrap();
    db.complete_file(JobId(1), 1, "old-1.rar", &[0x11; 16])
        .unwrap();

    let identities = vec![
        bulk_identity(0, "show.part01.rar"),
        bulk_identity(1, "show.part02.rar"),
    ];
    db.save_file_identities(JobId(1), &identities).unwrap();

    let jobs = db.load_active_jobs().unwrap();
    let recovered = &jobs[&JobId(1)];
    assert_eq!(recovered.file_identities.len(), 2);
    assert_eq!(
        recovered
            .file_identities
            .get(&0)
            .map(|i| i.current_filename.as_str()),
        Some("show.part01.rar")
    );
    // The sibling active_files.filename update mirrors save_file_identity.
    assert_eq!(
        fetch_text(
            &db,
            "SELECT filename FROM active_files WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(1), SqlArg::I64(0)],
            "filename",
        ),
        "show.part01.rar"
    );
    assert_eq!(
        fetch_text(
            &db,
            "SELECT filename FROM active_files WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(1), SqlArg::I64(1)],
            "filename",
        ),
        "show.part02.rar"
    );

    // Re-running with a new current_filename upserts in place (idempotent shape).
    let identities = vec![bulk_identity(0, "show.part1.rar")];
    db.save_file_identities(JobId(1), &identities).unwrap();
    let jobs = db.load_active_jobs().unwrap();
    assert_eq!(
        jobs[&JobId(1)]
            .file_identities
            .get(&0)
            .map(|i| i.current_filename.as_str()),
        Some("show.part1.rar")
    );
    assert_eq!(
        fetch_text(
            &db,
            "SELECT filename FROM active_files WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(1), SqlArg::I64(0)],
            "filename",
        ),
        "show.part1.rar"
    );
}

#[test]
fn save_file_identities_guards_absent_job() {
    let db = Database::open_in_memory().unwrap();
    // No active job row: neither the identity upsert nor the filename update runs.
    db.save_file_identities(JobId(404), &[bulk_identity(0, "ghost.rar")])
        .unwrap();
    let count = fetch_i64(&db, "SELECT COUNT(*) FROM active_file_identities", vec![]);
    assert_eq!(count, 0);
}

#[test]
fn save_file_identities_chunks_beyond_sqlite_bind_limit() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    // 1200 identities at 9 binds/row exceeds the ~900 SQLite bind budget.
    let identities: Vec<ActiveFileIdentity> = (0..1200)
        .map(|i| bulk_identity(i, &format!("file-{i}.rar")))
        .collect();
    db.save_file_identities(JobId(1), &identities).unwrap();

    let count = fetch_i64(
        &db,
        "SELECT COUNT(*) FROM active_file_identities WHERE job_id = 1",
        vec![],
    );
    assert_eq!(count, 1200);
}

#[test]
fn complete_files_bulk_upserts_hashes_and_is_idempotent() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();

    let entries = vec![
        (0u32, "data.rar".to_string(), Some([0x11; 16])),
        (1u32, "data.r00".to_string(), None),
    ];
    db.complete_files(JobId(1), &entries, CompletedHashProvenance::Streamed)
        .unwrap();

    let jobs = db.load_active_jobs().unwrap();
    assert_eq!(jobs[&JobId(1)].complete_files.len(), 2);
    let hashes = db.load_complete_file_hashes_any(JobId(1)).unwrap();
    assert_eq!(hashes[&0], [0x11; 16]);
    // The hashless entry is complete but carries no md5.
    assert!(!hashes.contains_key(&1));

    // Re-run upserts the filename/hash in place.
    let entries = vec![(0u32, "data-renamed.rar".to_string(), Some([0x22; 16]))];
    db.complete_files(JobId(1), &entries, CompletedHashProvenance::Streamed)
        .unwrap();
    assert_eq!(
        fetch_text(
            &db,
            "SELECT filename FROM active_files WHERE job_id = {} AND file_index = {}",
            vec![SqlArg::I64(1), SqlArg::I64(0)],
            "filename",
        ),
        "data-renamed.rar"
    );
    let hashes = db.load_complete_file_hashes_any(JobId(1)).unwrap();
    assert_eq!(hashes[&0], [0x22; 16]);
}

#[test]
fn complete_files_guards_absent_job() {
    let db = Database::open_in_memory().unwrap();
    db.complete_files(
        JobId(7),
        &[(0u32, "ghost.rar".to_string(), Some([0x01; 16]))],
        CompletedHashProvenance::Streamed,
    )
    .unwrap();
    let count = fetch_i64(&db, "SELECT COUNT(*) FROM active_files", vec![]);
    assert_eq!(count, 0);
}

#[test]
fn complete_files_chunks_beyond_sqlite_bind_limit() {
    let db = Database::open_in_memory().unwrap();
    db.create_active_job(&sample_job(1)).unwrap();
    // 1500 files at 4 binds/row exceeds the ~900 SQLite bind budget.
    let entries: Vec<(u32, String, Option<[u8; 16]>)> = (0..1500)
        .map(|i| (i, format!("file-{i}.rar"), Some([(i % 256) as u8; 16])))
        .collect();
    db.complete_files(JobId(1), &entries, CompletedHashProvenance::Streamed)
        .unwrap();

    let count = fetch_i64(
        &db,
        "SELECT COUNT(*) FROM active_files WHERE job_id = 1",
        vec![],
    );
    assert_eq!(count, 1500);
}

// A job submitted with a password says so on its history row, which keeps no
// password; one submitted without says nothing.
#[test]
fn archive_job_records_that_the_job_had_a_submitted_password() {
    use crate::history::attributes::{
        SUBMITTED_PASSWORD_ATTRIBUTE_KEY, history_metadata_has_password,
    };

    let db = Database::open_in_memory().unwrap();
    let mut with_password = sample_job(1);
    with_password.password_override = Some("submitted-secret".into());
    db.create_active_job(&with_password).unwrap();
    let mut without_password = sample_job(2);
    without_password.password_override = Some(String::new());
    db.create_active_job(&without_password).unwrap();

    for job_id in [1, 2] {
        let history = JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id,
            job_hash: None,
            name: format!("test-{job_id}.nzb"),
            status: HistoryStatus::Complete,
            failure_cause: None,
            error_message: None,
            total_bytes: 1_000,
            downloaded_bytes: 1_000,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: 1000,
            category: None,
            output_dir: Some(format!("/tmp/output_{job_id}")),
            nzb_path: None,
            created_at: 1700000001,
            completed_at: 1700001000,
            metadata: [("Origin".to_string(), "e2e".to_string())].into(),
            server_attribution: None,
            archived_at: None,
        };
        db.archive_job(JobId(job_id), &history).unwrap();
    }

    let metadata = |job_id| {
        db.get_job_history(job_id)
            .unwrap()
            .unwrap()
            .metadata
            .to_vec()
    };
    let first = metadata(1);
    assert!(history_metadata_has_password(&first));
    assert!(first.contains(&("Origin".to_string(), "e2e".to_string())));
    assert!(first.contains(&(
        SUBMITTED_PASSWORD_ATTRIBUTE_KEY.to_string(),
        "1".to_string()
    )));
    assert!(
        !first
            .iter()
            .any(|(_, value)| value.contains("submitted-secret"))
    );
    assert!(!history_metadata_has_password(&metadata(2)));
}

fn fetch_column(
    db: &Database,
    sql: String,
    args: Vec<SqlArg>,
    column: &'static str,
) -> Vec<String> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args)
            .await?
            .into_iter()
            .map(|row| match column {
                "job_id" => row.i64(column).map(|id| id.to_string()),
                _ => row.text(column),
            })
            .collect::<Result<Vec<_>, _>>()
    })
    .unwrap()
}

// The orphan finder seeks each job id on the table's job-id key, in every
// table it walks, never reading the table through.
#[test]
fn the_orphan_finder_seeks_job_ids_in_every_table() {
    let db = Database::open_in_memory().unwrap();
    for table in super::ACTIVE_JOB_CHILD_TABLES {
        let sql = super::orphan_jobs_sql(table);
        let binds = sql.matches("{}").count();
        let plan = fetch_column(
            &db,
            format!("EXPLAIN QUERY PLAN {sql}"),
            vec![SqlArg::I64(100); binds],
            "detail",
        );
        assert!(
            plan.iter()
                .all(|line| !line.starts_with(&format!("SCAN {table}"))),
            "{table} is read through: {plan:?}"
        );
        assert!(
            plan.iter()
                .any(|line| line.starts_with(&format!("SEARCH {table}"))),
            "{table} is not sought: {plan:?}"
        );
    }
}

// The same jobs as the `DISTINCT` read found, over a table with many rows
// per job: orphans below the bound, not jobs with an active row, not jobs at
// or past the bound.
#[test]
fn the_orphan_finder_finds_what_the_distinct_read_did() {
    let db = Database::open_in_memory().unwrap();
    for id in [2, 5, 9, 40] {
        db.create_active_job(&sample_job(id)).unwrap();
    }
    execute_sql(
        &db,
        "CREATE TABLE orphan_probe (job_id INTEGER NOT NULL, part INTEGER NOT NULL, \
         PRIMARY KEY (job_id, part))",
        vec![],
    );
    for job in [1_i64, 2, 3, 5, 7, 9, 11, 12, 30, 40, 41, 50, 51] {
        for part in 0..20_i64 {
            execute_sql(
                &db,
                "INSERT INTO orphan_probe (job_id, part) VALUES ({}, {})",
                vec![SqlArg::I64(job), SqlArg::I64(part)],
            );
        }
    }
    let sorted = |mut ids: Vec<String>| {
        ids.sort_by_key(|id| id.parse::<i64>().unwrap());
        ids
    };
    for below in [0_i64, 1, 2, 6, 41, 50, 51, 1_000] {
        let distinct = sorted(fetch_column(
            &db,
            "SELECT DISTINCT job_id FROM orphan_probe
              WHERE job_id < {} AND NOT EXISTS (
                  SELECT 1 FROM active_jobs WHERE active_jobs.job_id = orphan_probe.job_id
              )"
            .to_string(),
            vec![SqlArg::I64(below)],
            "job_id",
        ));
        let sql = super::orphan_jobs_sql("orphan_probe");
        let binds = sql.matches("{}").count();
        let sought = sorted(fetch_column(
            &db,
            sql,
            vec![SqlArg::I64(below); binds],
            "job_id",
        ));
        assert_eq!(sought, distinct, "below {below}");
    }
}

// The start-up credential reads, each with the index it must walk.
fn credential_reads() -> [(&'static str, &'static [(&'static str, &'static str)]); 4] {
    [
        (
            crate::jobs::archive_password::VALIDATED_ARCHIVE_PASSWORD_ACTIVE_SQL,
            &[("job_attributes", "idx_job_attributes_key")],
        ),
        (
            crate::jobs::archive_password::VALIDATED_ARCHIVE_PASSWORD_HISTORY_SQL,
            &[(
                "job_history_attributes",
                "idx_job_history_attributes_validated_archive_password",
            )],
        ),
        (
            crate::operations::recovery::credentials::ACTIVE_JOB_PASSWORDS_SQL,
            &[("active_jobs", "idx_active_jobs_password")],
        ),
        (
            crate::operations::recovery::credentials::ACTIVE_JOB_PASSWORD_CANDIDATES_SQL,
            &[("active_jobs", "idx_active_jobs_password_candidates")],
        ),
    ]
}

// Each credential read walks its partial index, or seeks its key's index,
// never the whole table.
#[test]
fn the_credential_reads_walk_only_the_rows_that_hold_one() {
    let db = Database::open_in_memory().unwrap();
    for (sql, tables) in credential_reads() {
        let plan = fetch_column(&db, format!("EXPLAIN QUERY PLAN {sql}"), vec![], "detail");
        for (table, index) in tables {
            let scans = plan
                .iter()
                .filter(|line| {
                    line.starts_with(&format!("SCAN {table}"))
                        || line.starts_with(&format!("SEARCH {table}"))
                })
                .collect::<Vec<_>>();
            assert!(
                !scans.is_empty() && scans.iter().all(|line| line.contains(index)),
                "{table} is not read through {index}: {plan:?}"
            );
        }
    }
}

// The same rows, in the same order, as each read gave reading its tables
// through, over a queue and history where only some jobs hold a credential.
#[test]
fn the_credential_reads_find_what_the_table_reads_did() {
    let db = Database::open_in_memory().unwrap();
    for id in 1..=30 {
        db.create_active_job(&sample_job(id)).unwrap();
    }
    for id in 31..=60 {
        db.insert_job_history(&finished(id)).unwrap();
    }
    for id in (1..=60).filter(|id| id % 3 == 0) {
        if id <= 30 {
            execute_sql(
                &db,
                "INSERT INTO job_attributes (job_id, position, key, value) \
                 VALUES ({}, 1000, '__weaver_validated_archive_password', {})",
                vec![SqlArg::I64(id), SqlArg::Text(format!("sealed-{id}"))],
            );
            continue;
        }
        execute_sql(
            &db,
            "INSERT INTO job_history_attributes (job_id, position, key, value, public, completed_at) \
             VALUES ({}, 0, '__weaver_validated_archive_password', {}, 0, 2)",
            vec![SqlArg::I64(id), SqlArg::Text(format!("sealed-{id}"))],
        );
    }
    for id in (1..=30).filter(|id| id % 4 == 0) {
        execute_sql(
            &db,
            "UPDATE active_jobs SET password = {} WHERE job_id = {}",
            vec![
                SqlArg::Text(format!("sealed-password-{id}")),
                SqlArg::I64(id),
            ],
        );
    }
    for id in (1..=30).filter(|id| id % 5 == 0) {
        execute_sql(
            &db,
            "UPDATE active_jobs SET password_candidates = {} WHERE job_id = {}",
            vec![
                SqlArg::Text(format!("sealed-candidates-{id}")),
                SqlArg::I64(id),
            ],
        );
    }
    for (sql, tables) in credential_reads() {
        let mut through = sql.to_string();
        for (table, _) in tables {
            through = through.replace(
                &format!("FROM {table} WHERE"),
                &format!("FROM {table} NOT INDEXED WHERE"),
            );
        }
        let plan = fetch_column(
            &db,
            format!("EXPLAIN QUERY PLAN {through}"),
            vec![],
            "detail",
        );
        assert!(
            plan.iter().all(|line| !line.contains("INDEX")),
            "the old read used an index: {plan:?}"
        );
        let column = if sql.starts_with("SELECT value") {
            "value"
        } else {
            "password"
        };
        let indexed = fetch_column(&db, sql.to_string(), vec![], column);
        assert!(!indexed.is_empty(), "nothing seeded for {sql}");
        assert_eq!(indexed, fetch_column(&db, through, vec![], column), "{sql}");
    }
}

// Moving a job into history writes the files it left not whole beside its
// row; finishing again replaces the list, and deleting the entry removes it.
#[tokio::test(flavor = "multi_thread")]
async fn the_files_a_job_left_not_whole_go_with_its_history_row() {
    let db = Database::open_in_memory().unwrap();
    let archive = |row: &JobHistoryRow, incomplete: Option<&[&str]>| {
        db.create_active_job(&sample_job(7)).unwrap();
        db.try_queue_delivered_archive(
            JobId(7),
            row.clone(),
            None,
            LeftFiles {
                incomplete: incomplete
                    .map(|paths| paths.iter().map(|path| path.to_string()).collect()),
                sources: None,
            },
        )
        .unwrap()
    };
    let among = |paths: &[&str]| {
        let mut found: Vec<String> = db
            .incomplete_history_files_among(7, paths.iter().map(|path| path.to_string()).collect())
            .unwrap()
            .into_iter()
            .collect();
        found.sort();
        found
    };
    let asked = ["E01.mkv", "E02.mkv", "Sub/E03.mkv", "E04.mkv"];
    let stored = || {
        fetch_i64(
            &db,
            "SELECT COUNT(*) FROM job_history_incomplete_files WHERE job_id = {}",
            vec![SqlArg::I64(7)],
        )
    };

    let mut partial = finished(7);
    partial.status = HistoryStatus::Partial;
    archive(&partial, Some(&["E02.mkv", "Sub/E03.mkv", "E02.mkv"]))
        .await
        .unwrap();
    assert_eq!(among(&asked), ["E02.mkv", "Sub/E03.mkv"]);
    assert_eq!(stored(), 2);
    assert!(db.history_incomplete_files_recorded(7).unwrap());

    // Finished again, whole this time.
    archive(&finished(7), Some(&[])).await.unwrap();
    assert!(among(&asked).is_empty());
    assert!(db.history_incomplete_files_recorded(7).unwrap());

    // Archived with nothing to say which files are whole: the old list goes
    // and the entry says it has none.
    archive(&partial, Some(&["E01.mkv"])).await.unwrap();
    archive(&partial, None).await.unwrap();
    assert_eq!(stored(), 0);
    assert!(!db.history_incomplete_files_recorded(7).unwrap());

    archive(&partial, Some(&["E04.mkv"])).await.unwrap();
    assert_eq!(among(&asked), ["E04.mkv"]);
    assert!(db.delete_job_history(7).unwrap());
    assert_eq!(stored(), 0);
}

// What a finished job has for a cross-seed is written with its history row,
// and only for a caller that names files: finishing again replaces it, a new
// name is found by, and it leaves with the entry or its files. A torrent of
// the same id keeps its own searches.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_job_has_for_a_cross_seed_goes_with_its_history_row() {
    use crate::history::nzbget_state::HistoryNzbgetStateQueries;
    use crate::history::persistence::HistoryPersistenceRecordArchivedHistoryFilesInternalQueries;
    use crate::jobs::model::JobUpdate;
    use crate::torrents::test_fixture::LookupReads;
    use crate::torrents::usenet_sources::UsenetSourceQueries;
    use weaver_server_history::history::cross_seed_sources::SourceFile;
    let db = Database::open_in_memory().unwrap();
    let finish = |sources: Option<&[(&str, u64)]>| {
        db.create_active_job(&sample_job(7)).unwrap();
        let sources = sources.map(|files| {
            let files = files.iter().map(|(path, length)| SourceFile {
                path: path.to_string(),
                length: *length,
            });
            files.collect()
        });
        let row = JobHistoryRow {
            name: "tool-1.2".into(),
            output_dir: Some("/data/tool-1.2".into()),
            ..finished(7)
        };
        let left = LeftFiles {
            incomplete: None,
            sources,
        };
        db.try_queue_delivered_archive(JobId(7), row, None, left)
            .unwrap()
    };
    let rows = || {
        [
            "cross_seed_usenet_jobs",
            "cross_seed_usenet_files",
            "cross_seed_searches",
        ]
        .map(|table| fetch_i64(&db, format!("SELECT COUNT(*) FROM {table}"), vec![]))
    };
    let searched = |id: i64| {
        let datastore = db.datastore();
        db.run_sql_blocking(async move {
            for subject in ["torrent", "usenet"] {
                SqlRuntime::execute(
                    datastore.write_exec(),
                    "INSERT INTO cross_seed_searches \
                            (job_id, subject, search_source_id, first_at, last_at) \
                     VALUES ({}, {}, {}, 1, 1)",
                    &[
                        SqlArg::I64(7),
                        SqlArg::Text(subject.into()),
                        SqlArg::I64(id),
                    ],
                )
                .await?;
            }
            Ok(())
        })
        .unwrap();
    };
    let execute = |sql: &'static str| {
        let datastore = db.datastore();
        db.run_sql_blocking(
            async move { SqlRuntime::execute(datastore.write_exec(), sql, &[]).await },
        )
        .unwrap();
    };
    execute(
        "INSERT INTO cross_seed_search_sources (id, name, method, url, enabled) \
         VALUES (1, 'A source', 'get', 'https://files.test/', 1)",
    );

    finish(None).await.unwrap();
    assert_eq!(rows(), [0, 0, 0]);

    finish(Some(&[("tool-1.2.iso", 900), ("empty", 0)]))
        .await
        .unwrap();
    assert_eq!(rows(), [1, 2, 0]);
    let about = |size| crate::torrents::file_index::SizeLeeway::ROUNDED.about(size);
    let held = |name: &str| db.usenet_job_titled(name, Some(about(1_000))).unwrap();
    assert!(!held("Tool 1.2"));
    searched(1);
    finish(Some(&[("b/tool-1.2.iso", 600), ("a.txt", 400)]))
        .await
        .unwrap();
    // The searches of what it was before go too.
    assert_eq!(rows(), [1, 2, 1]);
    let source = db.usenet_source(JobId(7)).unwrap().unwrap();
    assert_eq!(source.dir, "/data/tool-1.2");
    let files = source.files.iter().map(|file| (&*file.path, file.length));
    assert_eq!(
        files.collect::<Vec<_>>(),
        [("a.txt", 400), ("b/tool-1.2.iso", 600)]
    );
    assert!(held("Tool 1.2") && !held("Other 3.4"));
    assert!(
        !db.usenet_job_titled("Tool 1.2", Some(about(2_000)))
            .unwrap()
    );
    for (size, there) in [(1_000, true), (1_015, true), (1_100, false)] {
        assert_eq!(
            db.holds_usenet_job_of_about(about(size)).unwrap(),
            there,
            "{size}"
        );
    }

    let renamed = JobUpdate {
        name: Some("Other 3.4".into()),
        ..JobUpdate::default()
    };
    assert!(db.update_job_history_fields(7, &renamed).unwrap());
    assert!(!held("Tool 1.2") && held("Other 3.4"));

    execute("DELETE FROM cross_seed_searches");
    searched(1);
    db.stamp_history_archived(&[JobId(7)], 9).unwrap();
    assert_eq!(rows(), [0, 0, 1]);
    assert_eq!(db.usenet_source(JobId(7)).unwrap(), None);

    execute("DELETE FROM cross_seed_searches");
    finish(Some(&[("a.txt", 400)])).await.unwrap();
    searched(1);
    assert_eq!(rows(), [1, 1, 2]);
    assert!(db.delete_job_history(7).unwrap());
    assert_eq!(rows(), [0, 0, 1]);
}

#[test]
fn a_send_is_kept_with_its_job_and_leaves_with_it() {
    use crate::jobs::JobsShareSendPersistenceQueries;
    use crate::jobs::share_send::{SendCheckpoint, SendingFile, ShareSendRow};
    let db = Database::open_in_memory().unwrap();
    let mut send = ShareSendRow {
        share_id: 4,
        dest_dir: "Media/Job".into(),
        file: Some(SendingFile {
            rel: "sub/film.mkv".into(),
            checkpoint: Some(SendCheckpoint::new(vec![1, 2, 3]).unwrap()),
        }),
        sent: false,
    };
    // A job not in the queue gets no row.
    db.save_share_send(JobId(1), &send).unwrap();
    assert_eq!(db.load_share_send(JobId(1)).unwrap(), None);

    db.create_active_job(&sample_job(1)).unwrap();
    db.save_share_send(JobId(1), &send).unwrap();
    assert_eq!(db.load_share_send(JobId(1)).unwrap(), Some(send.clone()));
    send.file = None;
    send.sent = true;
    db.save_share_send(JobId(1), &send).unwrap();
    assert_eq!(db.load_share_send(JobId(1)).unwrap(), Some(send));

    use crate::history::cache::HistoryCacheQueries;
    // A job sent before the port was kept has none.
    for (id, port) in [(1, Some(1445)), (2, Some(u16::MAX)), (3, None)] {
        let output_share = Some(crate::jobs::share_send::OutputShare {
            share_id: 4,
            host: "nas.invalid".into(),
            port,
            share: "media".into(),
            path: "Media/Job".into(),
        });
        let mut history = finished(id);
        history.output_share = output_share.clone();
        if id != 1 {
            db.create_active_job(&sample_job(id)).unwrap();
        }
        // A job's move to history, and a row written on its own.
        db.archive_job(JobId(id), &history).unwrap();
        history.job_id = 1_000 + id;
        db.insert_job_history(&history).unwrap();
        for id in [id, 1_000 + id] {
            // What the database holds, not the row kept in memory.
            db.invalidate_job_history_cache(id);
            assert_eq!(
                db.get_job_history(id).unwrap().unwrap().output_share,
                output_share
            );
        }
    }
    assert_eq!(db.load_share_send(JobId(1)).unwrap(), None);
}

#[test]
fn the_files_a_job_sent_are_kept_with_it_and_leave_with_it() {
    use crate::history::queries::{SentFileAt, SentFileTotals, SentFiles};
    use crate::jobs::JobsShareSendPersistenceQueries;
    use crate::jobs::share_send::{OutputShare, SentFile, ShareSendRow};

    let db = Database::open_in_memory().unwrap();
    let send = ShareSendRow {
        share_id: 4,
        dest_dir: "Media/Job".into(),
        file: None,
        sent: true,
    };
    // More than one statement holds.
    let files: std::sync::Arc<[SentFile]> = (0..9_000_u64)
        .map(|at| SentFile {
            rel_path: format!("disc/{at:05}.bin"),
            size_bytes: at,
        })
        .collect();
    let paths = |id, which, from, limit| -> Vec<(u64, String)> {
        db.list_sent_files(id, which, from, limit)
            .unwrap()
            .into_iter()
            .map(|SentFileAt { at, file }| (at, file.rel_path))
            .collect()
    };
    let totals = |id| db.sent_file_totals(id).unwrap();
    let all = SentFileTotals {
        count: 9_000,
        bytes: 9_000 * 8_999 / 2,
    };

    // A job not in the queue is not marked sent and lists nothing.
    db.save_share_sent(JobId(1), &send, files.clone()).unwrap();
    assert_eq!(db.load_share_send(JobId(1)).unwrap(), None);
    assert_eq!(totals(1), None);

    for id in 1..=3 {
        db.create_active_job(&sample_job(id)).unwrap();
        db.save_share_sent(JobId(id), &send, files.clone()).unwrap();
        assert_eq!(db.load_share_send(JobId(id)).unwrap(), Some(send.clone()));
        assert_eq!(totals(id), Some(all));
    }
    // Written again, the list is the new one and not both.
    db.save_share_sent(JobId(1), &send, files.clone()).unwrap();
    assert_eq!(totals(1), Some(all));
    assert_eq!(
        paths(1, SentFiles::All, 8_998, 10),
        [
            (8_998, "disc/08998.bin".to_string()),
            (8_999, "disc/08999.bin".to_string())
        ]
    );

    // On its share, the entry keeps them until it is deleted.
    let mut history = finished(1);
    history.status = HistoryStatus::Partial;
    history.output_share = Some(OutputShare {
        share_id: 4,
        host: "nas.invalid".into(),
        port: None,
        share: "media".into(),
        path: "Media/Job".into(),
    });
    db.archive_job(JobId(1), &history).unwrap();
    assert_eq!(totals(1), Some(all));
    execute_sql(
        &db,
        "INSERT INTO job_history_incomplete_files (job_id, path) VALUES (1, 'disc/00001.bin')",
        vec![],
    );
    assert_eq!(
        paths(1, SentFiles::Whole, 0, 2),
        [
            (0, "disc/00000.bin".to_string()),
            (2, "disc/00002.bin".to_string())
        ]
    );
    assert!(db.delete_job_history(1).unwrap());
    assert_eq!(totals(1), None);

    // Ended without its share, or dropped from the queue: none are left.
    db.archive_job(JobId(2), &finished(2)).unwrap();
    assert_eq!(totals(2), None);
    db.delete_active_job(JobId(3)).unwrap();
    assert_eq!(totals(3), None);
    assert_eq!(
        fetch_i64(&db, "SELECT COUNT(*) FROM job_sent_files", vec![]),
        0
    );
}

#[test]
fn every_share_send_failure_is_kept_with_its_file() {
    use crate::history::cache::HistoryCacheQueries;
    use crate::jobs::share_send::{ShareSendFailure, ShareSendFailureCode};

    let db = Database::open_in_memory().unwrap();
    // What the database holds, not the rows kept in memory.
    let stored = |id| {
        db.invalidate_job_history_cache(id);
        db.get_job_history(id).unwrap().unwrap()
    };
    for (id, code) in (1..).zip(ShareSendFailureCode::ALL) {
        let failure = Some(ShareSendFailure {
            code: *code,
            file: (id % 2 == 0).then(|| format!("extras/{id}.mkv")),
        });
        let mut history = finished(id);
        history.status = HistoryStatus::Failed;
        history.failure = failure.clone();
        // A job's move to history, and a row written on its own.
        db.create_active_job(&sample_job(id)).unwrap();
        db.archive_job(JobId(id), &history).unwrap();
        history.job_id = 1_000 + id;
        db.insert_job_history(&history).unwrap();
        for id in [id, 1_000 + id] {
            assert_eq!(stored(id).failure, failure);
        }
    }

    // A job that ends again keeps nothing of the failure.
    db.create_active_job(&sample_job(2)).unwrap();
    db.archive_job(JobId(2), &finished(2)).unwrap();
    assert_eq!(stored(2).failure, None);

    // A code a later version stored reads as none, and the row still reads.
    execute_sql(
        &db,
        "UPDATE job_history SET failure_code = 'later' WHERE job_id = 4",
        Vec::new(),
    );
    assert_eq!(stored(4).failure, None);
}
