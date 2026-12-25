// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::history::persistence::HistoryPersistenceInsertJobHistoryQueries;
use crate::post_processing::instances::PostProcessingInstancesQueries;
use crate::post_processing::instances::ScriptInstanceDraft;
use crate::post_processing::model::ScriptName;
use crate::post_processing::output::PostProcessingOutputQueries;
use crate::post_processing::settings::PostProcessingSettingsQueries;
#[cfg(unix)]
use crate::tags::TagsQueries;

// Re-executed as the real supervisor by `tag_reporting_queue_script_for_test`.
#[test]
fn post_processing_supervisor_child() {
    super::post_processing_supervisor_child_for_test();
}

fn configured() -> (Database, tempfile::TempDir) {
    configured_on(Database::open_in_memory().unwrap())
}

fn configured_on(db: Database) -> (Database, tempfile::TempDir) {
    let data = tempfile::tempdir().unwrap();
    let scripts = db
        .initialize_post_processing_script_directory(data.path(), None)
        .unwrap();
    std::fs::write(
        scripts.join("queue.sh"),
        "#!/bin/sh\n### NZBGET QUEUE SCRIPT ###\nexit 0\n",
    )
    .unwrap();
    db.save_post_processing_settings(&PostProcessingSettings {
        execution_enabled: true,
        ..Default::default()
    })
    .unwrap();
    // One instance for each thing that can happen to a download.
    for event in QueueEvent::ALL {
        db.create_script_instance(queue_instance(event)).unwrap();
    }
    (db, data)
}

fn queue_instance(event: QueueEvent) -> ScriptInstanceDraft {
    ScriptInstanceDraft::new(
        ScriptName::new("queue.sh").unwrap(),
        InstanceTrigger::Queue(event),
    )
}

fn event(job_id: u64, event: QueueEvent) -> EventContext {
    EventContext {
        about: About::Other,
        job_id: Some(job_id),
        event: ScriptEventLabel::Queue(event),
        category: None,
        cwd: PathBuf::new(),
        env: BTreeMap::new(),
        facts: Default::default(),
        instances: None,
        scratch: None,
    }
}

// An event queued before `about` was stored is still read.
#[test]
fn a_stored_event_that_says_not_what_it_is_about_is_read() {
    let mut upload = event(1, QueueEvent::NzbAdded);
    upload.about = About::Upload;
    let mut stored = weaver_json::to_value(&upload).unwrap();
    let read = |stored: &weaver_json::Value| {
        let read: EventContext = weaver_json::from_str(&stored.to_string()).unwrap();
        (read.about, read.job_id)
    };
    assert_eq!(read(&stored), (About::Upload, Some(1)));
    assert!(stored.as_object_mut().unwrap().remove("about").is_some());
    assert_eq!(read(&stored), (About::Other, Some(1)));
}

#[test]
fn queue_priority_supersession_and_recovery_are_durable() {
    let (db, _data) = configured();
    let file = db
        .enqueue_script_event(&event(1, QueueEvent::FileDownloaded), 1)
        .unwrap()
        .unwrap();
    let added = db
        .enqueue_script_event(&event(2, QueueEvent::NzbAdded), 2)
        .unwrap()
        .unwrap();
    let deleted = db
        .enqueue_script_event(&event(3, QueueEvent::NzbDeleted), 3)
        .unwrap()
        .unwrap();
    assert_eq!(db.claim_script_event().unwrap().unwrap().0, deleted);
    db.recover_script_events().unwrap();
    assert!(db.script_event_finished(&deleted).unwrap());
    assert!(!db.script_event_finished(&added).unwrap());
    let downloaded = db
        .enqueue_script_event(&event(1, QueueEvent::NzbDownloaded), 4)
        .unwrap()
        .unwrap();
    assert!(db.script_event_finished(&file).unwrap());
    assert_eq!(db.claim_script_event().unwrap().unwrap().0, downloaded);
    db.finish_script_event(&downloaded).unwrap();
    assert_eq!(
        db.downloaded_script_event(1, QueueEvent::NzbDownloaded)
            .unwrap(),
        Some((downloaded, true))
    );
    assert_eq!(db.claim_script_event().unwrap().unwrap().0, added);
    assert!(db.claim_script_event().unwrap().is_none());
}

// After a restart, the event that was running stays interrupted and is never
// claimed again, and the job's events that had not started run as usual.
#[test]
fn a_restart_runs_a_jobs_unstarted_events_and_never_the_one_that_was_running() {
    let (db, _data) = configured();
    let running = db
        .enqueue_script_event(&event(60, QueueEvent::NzbAdded), 1)
        .unwrap()
        .unwrap();
    assert_eq!(db.claim_script_event().unwrap().unwrap().0, running);
    let waiting = db
        .enqueue_script_event(&event(60, QueueEvent::FileDownloaded), 2)
        .unwrap()
        .unwrap();
    // The job's next event waits while one of its events runs.
    assert!(db.claim_script_event().unwrap().is_none());

    db.recover_script_events().unwrap();

    let state = |run_id: &str| {
        let datastore = db.datastore();
        let run_id = run_id.to_string();
        db.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT state FROM script_event_queue WHERE run_id = {}",
                &[SqlArg::Text(run_id)],
            )
            .await?
            .expect("the event is kept")
            .text("state")
        })
        .unwrap()
    };
    assert_eq!(state(&running), "interrupted");
    assert_eq!(state(&waiting), "queued");
    assert_eq!(db.claim_script_event().unwrap().unwrap().0, waiting);
    assert!(db.claim_script_event().unwrap().is_none());
    assert_eq!(state(&running), "interrupted");
}

#[test]
fn file_event_deduplication_and_interval_use_the_specific_job() {
    let (db, _data) = configured();
    let context = event(7, QueueEvent::FileDownloaded);
    let first = db.enqueue_script_event(&context, 1000).unwrap().unwrap();
    assert!(db.enqueue_script_event(&context, 2000).unwrap().is_none());
    db.finish_script_event(&first).unwrap();
    let second = db.enqueue_script_event(&context, 2000).unwrap().unwrap();
    db.finish_script_event(&second).unwrap();
    let mut settings = db.post_processing_settings().unwrap();
    settings.event_scripts.file_downloaded_event_interval = 10;
    db.save_post_processing_settings(&settings).unwrap();
    assert!(db.enqueue_script_event(&context, 11999).unwrap().is_none());
    assert!(
        db.enqueue_script_event(&event(8, QueueEvent::FileDownloaded), 11999)
            .unwrap()
            .is_some()
    );
    assert!(db.enqueue_script_event(&context, 12000).unwrap().is_some());
    settings.event_scripts.file_downloaded_event_interval = -1;
    db.save_post_processing_settings(&settings).unwrap();
    assert!(
        db.enqueue_script_event(&event(9, QueueEvent::FileDownloaded), 12000)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn deleted_jobs_drop_pending_nonterminal_events_without_execution() {
    let (db, _data) = configured();
    let run = db
        .enqueue_script_event(&event(5, QueueEvent::NzbAdded), 1)
        .unwrap()
        .unwrap();
    drain_queue(db.clone()).await.unwrap();
    assert!(db.script_event_finished(&run).unwrap());
    assert_eq!(db.queue_script_count().unwrap(), 0);
    assert!(db.event_script_results(5).unwrap().is_empty());
}

#[test]
fn disabled_execution_has_no_queue_side_effects() {
    let (db, _data) = configured();
    db.save_post_processing_settings(&PostProcessingSettings::default())
        .unwrap();
    assert!(
        db.enqueue_script_event(&event(1, QueueEvent::NzbAdded), 1)
            .unwrap()
            .is_none()
    );
    assert_eq!(db.queue_script_count().unwrap(), 0);
}

#[test]
fn queue_environment_uses_nzb_identity_and_all_status_fields() {
    let context = EventContext::from_job(
        &JobExecutionContext {
            job_id: 42,
            name: "sample".into(),
            nzb_filename: "sample.nzb".into(),
            category: None,
            group: None,
            source_url: Some("https://example.invalid/file.nzb".into()),
            working_directory: PathBuf::new(),
            final_directory: PathBuf::new(),
            pipeline_outcome: super::super::model::PipelineOutcome::Succeeded,
            par_status: 0,
            unpack_status: 0,
            compatibility: Default::default(),
        },
        QueueEvent::NzbDownloaded,
    );
    assert_eq!(context.env["NZBNA_NZBID"], "42");
    assert_eq!(context.env["NZBNA_LASTID"], "42");
    assert_eq!(context.env["NZBNA_EVENT"], "NZB_DOWNLOADED");
    for key in ["NZBNA_DELETESTATUS", "NZBNA_MARKSTATUS", "NZBNA_URLSTATUS"] {
        assert_eq!(context.env[key], "NONE");
    }
}

#[tokio::test]
async fn disabling_execution_stops_an_event_waiting_for_capacity() {
    let (db, _data) = configured();
    let mut settings = db.post_processing_settings().unwrap();
    settings.concurrency = 1;
    db.save_post_processing_settings(&settings).unwrap();
    let (_cancel, mut never) = watch::channel(false);
    let permit = script_slot(&db, &mut never).await.unwrap().unwrap();
    let mut context = event(7, QueueEvent::NzbAdded);
    let run = run_event(&db, &mut context, "waiting-disabled", None, None);
    tokio::pin!(run);
    tokio::select! {
        biased;
        _ = &mut run => panic!("event must wait for the occupied slot"),
        _ = std::future::ready(()) => {},
    }
    assert!(
        db.script_runtime
            .cancellations
            .lock()
            .unwrap()
            .contains_key("waiting-disabled")
    );
    settings.execution_enabled = false;
    db.save_post_processing_settings(&settings).unwrap();
    drop(permit);
    assert!(run.await.unwrap().is_empty());
    assert!(db.script_runtime.cancellations.lock().unwrap().is_empty());
    assert_eq!(db.script_runtime.slots.running(), 0);
}

fn history(db: &Database, job_id: u64) {
    history_at(db, job_id, None);
}

fn history_at(db: &Database, job_id: u64, output_dir: Option<String>) {
    db.insert_job_history(&crate::JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id,
        job_hash: None,
        name: "script-history".into(),
        status: crate::jobs::model::HistoryStatus::Cancelled,
        failure_cause: None,
        error_message: None,
        total_bytes: 0,
        downloaded_bytes: 0,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir,
        nzb_path: None,
        created_at: 1,
        completed_at: 1,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    })
    .unwrap();
}

#[tokio::test]
async fn history_delete_wakes_an_existing_durable_event_waiter() {
    let (db, _data) = configured();
    history(&db, 17);
    let run_id = db
        .enqueue_script_event(&event(17, QueueEvent::NzbDeleted), 1)
        .unwrap()
        .unwrap();
    // A recovered started row has no process registration in this instance.
    let (claimed, _, registration) = db.claim_script_event().unwrap().unwrap();
    assert_eq!(claimed, run_id);
    drop(registration);
    let waiting = wait_for_event(&db, &run_id);
    tokio::pin!(waiting);
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("unfinished durable event must block"),
        () = std::future::ready(()) => {},
    }
    assert!(db.delete_job_history(17).unwrap());
    waiting.await.unwrap();
}

#[tokio::test]
async fn deleted_event_row_does_not_release_an_admitted_or_running_script() {
    let (db, _data) = configured();
    history(&db, 18);
    let run_id = db
        .enqueue_script_event(&event(18, QueueEvent::NzbDeleted), 1)
        .unwrap()
        .unwrap();
    let (_, _, claim) = db.claim_script_event().unwrap().unwrap();
    assert!(db.delete_job_history(18).unwrap());
    let waiting = wait_for_job_events(&db, 18);
    tokio::pin!(waiting);
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("claimed run must block even before process registration"),
        () = std::future::ready(()) => {},
    }
    let (cancel, _) = watch::channel(false);
    db.script_runtime
        .cancellations
        .lock()
        .unwrap()
        .insert(run_id.clone(), (Some(18), cancel));
    let running = RunRegistration {
        runtime: db.script_runtime.clone(),
        run_id,
        forwarding: None,
    };
    drop(claim);
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("running process must survive durable row deletion"),
        () = std::future::ready(()) => {},
    }
    drop(running);
    waiting.await.unwrap();
}

#[tokio::test]
async fn history_delete_cancels_a_claim_before_run_registration() {
    let (db, _data) = configured();
    history(&db, 19);
    let run_id = db
        .enqueue_script_event(&event(19, QueueEvent::NzbDeleted), 1)
        .unwrap()
        .unwrap();
    let (_, mut context, claim) = db.claim_script_event().unwrap().unwrap();
    assert!(db.script_runtime.cancellations.lock().unwrap().is_empty());
    assert!(db.delete_job_history(19).unwrap());
    db.cancel_event_scripts(19);
    assert!(*claim.cancellation.borrow());
    let results = run_event(
        &db,
        &mut context,
        &run_id,
        Some(claim.cancellation.clone()),
        None,
    )
    .await
    .unwrap();
    assert!(results.is_empty());
    assert!(db.script_runtime.cancellations.lock().unwrap().is_empty());
    drop(claim);
    assert!(db.script_runtime.claimed.lock().unwrap().is_empty());
    wait_for_job_events(&db, 19).await.unwrap();
}

#[test]
fn running_file_event_allows_one_trailing_notification_without_consuming_duplicate_sequences() {
    let (db, _data) = configured();
    let context = event(25, QueueEvent::FileDownloaded);
    let first = db.enqueue_script_event(&context, 1).unwrap().unwrap();
    let (_, _, claim) = db.claim_script_event().unwrap().unwrap();
    let trailing = db.enqueue_script_event(&context, 2).unwrap().unwrap();
    assert_ne!(first, trailing);
    assert!(db.enqueue_script_event(&context, 3).unwrap().is_none());
    let next = db
        .enqueue_script_event(&event(26, QueueEvent::NzbAdded), 4)
        .unwrap()
        .unwrap();
    let seq = |id: &str| {
        id.strip_prefix("script-event-")
            .unwrap()
            .parse::<u64>()
            .unwrap()
    };
    assert_eq!(seq(&next), seq(&trailing) + 1);
    drop(claim);
}

#[test]
fn downloaded_supersedes_all_pending_events_but_not_started_events() {
    let (db, _data) = configured();
    let started = db
        .enqueue_script_event(&event(27, QueueEvent::NzbAdded), 1)
        .unwrap()
        .unwrap();
    let (_, _, claim) = db.claim_script_event().unwrap().unwrap();
    let pending = [
        QueueEvent::FileDownloaded,
        QueueEvent::NzbMarked,
        QueueEvent::NzbDeleted,
    ]
    .map(|kind| {
        db.enqueue_script_event(&event(27, kind), 2)
            .unwrap()
            .unwrap()
    });
    db.enqueue_script_event(&event(27, QueueEvent::NzbDownloaded), 3)
        .unwrap()
        .unwrap();
    assert!(!db.script_event_finished(&started).unwrap());
    for run in pending {
        assert!(db.script_event_finished(&run).unwrap());
    }
    drop(claim);
}

#[tokio::test]
async fn malformed_payload_is_quarantined_without_poisoning_another_job() {
    let (db, _data) = configured();
    let bad = db
        .enqueue_script_event(&event(28, QueueEvent::NzbDownloaded), 1)
        .unwrap()
        .unwrap();
    let good = db
        .enqueue_script_event(&event(29, QueueEvent::NzbAdded), 2)
        .unwrap()
        .unwrap();
    let datastore = db.datastore();
    let malformed = bad.clone();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "UPDATE script_event_queue SET payload = {} WHERE run_id = {}",
            &[SqlArg::Text("{}".into()), SqlArg::Text(malformed)],
        )
        .await?;
        Ok(())
    })
    .unwrap();
    drain_queue(db.clone()).await.unwrap();
    assert!(
        wait_for_event(&db, &bad)
            .await
            .unwrap_err()
            .to_string()
            .contains("payload is invalid")
    );
    wait_for_event(&db, &good).await.unwrap();
    assert_eq!(db.queue_script_count().unwrap(), 0);
}

#[test]
fn a_held_script_instance_admission_hint_is_not_worked_out_again() {
    let (db, _data) = configured();
    for instance in db.script_instances().unwrap() {
        db.delete_script_instance(&instance.id).unwrap();
    }
    refresh_admission_hint(&db).unwrap();
    assert!(!db.queue_scripts_possible());

    // Hold a hint the saved instances contradict: a refresh that read them
    // would replace it.
    db.script_runtime.admission_hint.lock().unwrap().1 = Some(AdmissionHint::Possible);
    assert!(!refresh_admission_hint(&db).unwrap());
    assert!(db.queue_scripts_possible());

    // Dropping the hint, as every save does, makes the next refresh look.
    db.invalidate_queue_script_admission();
    refresh_admission_hint(&db).unwrap();
    assert!(!db.queue_scripts_possible());
}

#[test]
fn no_script_event_is_queued_where_scripts_are_not_offered() {
    use crate::post_processing::offer::ScriptOffer;
    let open = |offer| configured_on(Database::open_in_memory_offering_scripts(offer).unwrap());
    let (offered, _data) = open(ScriptOffer::Offered);
    let (db, _data) = open(ScriptOffer::NotOfferedOnPlatform);
    // Not even before the settings are first looked at.
    assert!(offered.queue_scripts_possible());
    assert!(!db.queue_scripts_possible());
    for (index, kind) in QueueEvent::ALL.into_iter().enumerate() {
        let at = i64::try_from(index).unwrap();
        let context = event(40, kind);
        assert!(
            offered
                .enqueue_script_event(&context, at)
                .unwrap()
                .is_some()
        );
        assert!(!has_subscriber(&db, &context).unwrap());
        assert!(db.enqueue_script_event(&context, at).unwrap().is_none());
    }
    assert!(offered.queue_script_count().unwrap() > 0);
    assert_eq!(db.queue_script_count().unwrap(), 0);
    // What was set up is kept as it was.
    assert_eq!(db.script_instances().unwrap().len(), QueueEvent::ALL.len());
    assert!(db.post_processing_settings().unwrap().execution_enabled);
}

#[test]
fn script_instance_reads_only_the_named_instance() {
    let (db, _data) = configured();
    let all = db.script_instances().unwrap();
    assert!(all.len() > 1);
    for expected in &all {
        let found = db.script_instance(&expected.id).unwrap().unwrap();
        assert_eq!(found.id, expected.id);
        assert_eq!(found.trigger, expected.trigger);
        assert_eq!(found.inputs.len(), expected.inputs.len());
        assert_eq!(found.categories, expected.categories);
    }
    assert!(db.script_instance("no-such-instance").unwrap().is_none());
}

#[test]
fn the_subscriber_hint_follows_the_settings_and_the_saved_instances() {
    let (db, data) = configured();
    db.save_post_processing_settings(&PostProcessingSettings::default())
        .unwrap();
    refresh_admission_hint(&db).unwrap();
    assert!(!db.queue_scripts_possible());
    db.save_post_processing_settings(&PostProcessingSettings {
        execution_enabled: true,
        ..Default::default()
    })
    .unwrap();
    assert!(db.queue_scripts_possible());

    for instance in db.script_instances().unwrap() {
        db.delete_script_instance(&instance.id).unwrap();
    }
    refresh_admission_hint(&db).unwrap();
    assert!(!db.queue_scripts_possible());
    // An instance on another trigger has nothing to do with the queue.
    db.create_script_instance(ScriptInstanceDraft::new(
        ScriptName::new("queue.sh").unwrap(),
        InstanceTrigger::PostProcessing,
    ))
    .unwrap();
    refresh_admission_hint(&db).unwrap();
    assert!(!db.queue_scripts_possible());
    // Nor does one that is turned off.
    db.create_script_instance(queue_instance(QueueEvent::NzbAdded).disabled())
        .unwrap();
    refresh_admission_hint(&db).unwrap();
    assert!(!db.queue_scripts_possible());

    db.create_script_instance(queue_instance(QueueEvent::NzbAdded).category("tv"))
        .unwrap();
    // Saving an instance drops the hint, so the next event looks again.
    assert!(db.queue_scripts_possible());
    refresh_admission_hint(&db).unwrap();
    assert!(db.queue_scripts_possible());

    // The hint only says an event might have something to run. Whether this
    // one does is down to its trigger and its category.
    let mut context = event(30, QueueEvent::NzbAdded);
    assert!(!has_subscriber(&db, &context).unwrap());
    context.category = Some("TV".into());
    assert!(has_subscriber(&db, &context).unwrap());
    context.event = ScriptEventLabel::Queue(QueueEvent::NzbDeleted);
    assert!(!has_subscriber(&db, &context).unwrap());

    // A new scripts directory turns every instance off until the operator has
    // looked it over.
    db.replace_post_processing_script_directory(&data.path().join("replacement"))
        .unwrap();
    assert!(db.queue_scripts_possible());
    context.event = ScriptEventLabel::Queue(QueueEvent::NzbAdded);
    assert!(!has_subscriber(&db, &context).unwrap());
    assert!(!db.queue_scripts_possible());
}

#[test]
fn an_instance_runs_on_its_trigger_whatever_its_script_says_about_itself() {
    let (db, _data) = configured();
    let path = db
        .post_processing_script_directory()
        .unwrap()
        .join("queue.sh");
    let context = event(31, QueueEvent::NzbAdded);
    assert!(has_subscriber(&db, &context).unwrap());
    // A header is a starting point for a new instance and nothing more.
    std::fs::write(
        &path,
        "#!/bin/sh\n### NZBGET POST-PROCESSING SCRIPT ###\nexit 0\n",
    )
    .unwrap();
    assert!(has_subscriber(&db, &context).unwrap());
    std::fs::write(&path, "#!/bin/sh\nexit 0\n").unwrap();
    assert!(has_subscriber(&db, &context).unwrap());
}

#[tokio::test]
async fn an_instance_whose_script_is_gone_is_reported_and_holds_nothing_up() {
    let (db, _data) = configured();
    std::fs::remove_file(
        db.post_processing_script_directory()
            .unwrap()
            .join("queue.sh"),
    )
    .unwrap();
    let saved = db
        .script_instances()
        .unwrap()
        .into_iter()
        .find(|instance| instance.trigger == InstanceTrigger::Queue(QueueEvent::NzbAdded))
        .unwrap();
    let mut context = event(37, QueueEvent::NzbAdded);
    context.job_id = None;
    let results = run_event(&db, &mut context, "gone", None, None)
        .await
        .unwrap();

    assert_eq!(results.len(), 1);
    let result = &results[0];
    assert_eq!(result.status, ScriptStatus::Warning);
    assert_eq!(result.exit_code, None);
    assert_eq!(result.instance_id.as_deref(), Some(saved.id.as_str()));
    assert_eq!(result.instance_name.as_deref(), Some("queue.sh"));
    assert_eq!(result.event, ScriptEventLabel::Queue(QueueEvent::NzbAdded));
    assert!(result.error_message.is_some());
    assert!(!result.background);
    assert_eq!(db.script_runtime.slots.running(), 0);
}

#[test]
fn script_log_batches_mark_truncation_and_remain_utf8_bounded() {
    let mut logs = String::new();
    append_log(&mut logs, &"é".repeat(5000));
    assert!(logs.len() <= 8192);
    assert!(logs.ends_with("[script log batch truncated]\n"));
    let retained = logs.clone();
    append_log(&mut logs, "more output");
    assert_eq!(logs, retained);
}

#[test]
fn jobless_parameter_stream_rejects_aggregate_growth_without_changing_facts() {
    let (db, _data) = configured();
    let mut context = event(32, QueueEvent::NzbAdded);
    context.job_id = None;
    context.facts.parameters = (0..4096)
        .map(|index| (format!("parameter{index}"), "value".into()))
        .collect();
    let before = context.facts.parameters.clone();
    assert!(
        apply_directive(
            &db,
            &mut context,
            Directive::Parameter {
                name: "extra".into(),
                value: "value".into()
            }
        )
        .is_err()
    );
    assert_eq!(context.facts.parameters, before);
}

#[tokio::test]
async fn admission_preserves_event_order_and_coalesces_pending_files() {
    let (db, _data) = configured();
    history(&db, 33);
    db.script_runtime.admissions.lock().unwrap().running = true;
    db.script_runtime
        .worker_active
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let first = db.admit_queue_script_event(event(33, QueueEvent::FileDownloaded), false);
    let duplicate = db.admit_queue_script_event(event(33, QueueEvent::FileDownloaded), false);
    let marked = db.admit_queue_script_event(event(33, QueueEvent::NzbMarked), false);
    let (downloaded, generic) =
        db.admit_queue_script_events(event(33, QueueEvent::NzbDownloaded), true);
    // NZB_DOWNLOADED brings JOB_DOWNLOADED right after it.
    assert_eq!(
        db.script_runtime.admissions.lock().unwrap().pending.len(),
        4
    );
    assert!(duplicate.await.unwrap().unwrap().is_none());
    drain_admissions(db.clone()).await;
    let first = first.await.unwrap().unwrap().unwrap();
    let marked = marked.await.unwrap().unwrap().unwrap();
    let downloaded = downloaded.await.unwrap().unwrap().unwrap();
    let generic = generic.unwrap().await.unwrap().unwrap().unwrap();
    assert!(db.script_event_finished(&first).unwrap());
    assert!(db.script_event_finished(&marked).unwrap());
    // JOB_DOWNLOADED, declared later, runs first; neither dropped the other.
    let (claimed, context, _) = db.claim_script_event().unwrap().unwrap();
    assert_eq!(claimed, generic);
    assert_eq!(context.env["NZBNA_EVENT"], "JOB_DOWNLOADED");
    db.finish_script_event(&generic).unwrap();
    assert_eq!(db.claim_script_event().unwrap().unwrap().0, downloaded);
}

// An NZB job's download ends once: a second NZB_DOWNLOADED raised for it,
// after the first ran, runs nothing, adds no row and answers with the
// first's runs. An end its owner numbers past the first is a new one.
#[tokio::test]
async fn a_second_download_end_of_an_nzb_job_is_refused() {
    let (db, _data) = configured();
    history(&db, 35);
    db.script_runtime
        .worker_active
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let rows = || {
        let datastore = db.datastore();
        db.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT run_id, event, state, occurrence FROM script_event_queue WHERE job_id = 35 ORDER BY seq",
                &[],
            )
            .await?
            .into_iter()
            .map(|row| {
                Ok((
                    row.text("run_id")?,
                    row.text("event")?,
                    row.text("state")?,
                    row.i64("occurrence")?,
                ))
            })
            .collect::<Result<Vec<_>, StateError>>()
        })
        .unwrap()
    };
    let (downloaded, generic) =
        db.admit_queue_script_events(event(35, QueueEvent::NzbDownloaded), false);
    let first = [
        downloaded.await.unwrap().unwrap().unwrap(),
        generic.unwrap().await.unwrap().unwrap().unwrap(),
    ];
    for _ in 0..2 {
        let (claimed, _, _) = db.claim_script_event().unwrap().unwrap();
        db.finish_script_event(&claimed).unwrap();
    }
    let before = rows();
    assert_eq!(before.len(), 2);
    assert!(before.iter().all(|row| row.2 == "done" && row.3 == 0));

    let (downloaded, generic) =
        db.admit_queue_script_events(event(35, QueueEvent::NzbDownloaded), false);
    let again = [
        downloaded.await.unwrap().unwrap().unwrap(),
        generic.unwrap().await.unwrap().unwrap().unwrap(),
    ];
    assert_eq!(again, first);
    assert_eq!(rows(), before);
    assert!(db.claim_script_event().unwrap().is_none());

    let (downloaded, generic) = db.admit_download_end(event(35, QueueEvent::NzbDownloaded), 1);
    let next = [
        downloaded.await.unwrap().unwrap().unwrap(),
        generic.unwrap().await.unwrap().unwrap().unwrap(),
    ];
    assert!(next.iter().all(|run| !first.contains(run)));
    assert_eq!(rows().len(), 4);
}

#[tokio::test]
async fn deletion_waits_pending_admission_and_removed_history_cannot_enqueue_afterward() {
    let (db, _data) = configured();
    history(&db, 34);
    db.script_runtime.admissions.lock().unwrap().running = true;
    let admission = db.admit_queue_script_event(event(34, QueueEvent::NzbDeleted), false);
    let waiting = wait_for_job_events_stopped(&db, 34);
    tokio::pin!(waiting);
    tokio::select! {
        biased;
        result = &mut waiting => panic!("pending admission was not awaited: {result:?}"),
        () = std::future::ready(()) => {},
    }
    assert!(db.delete_job_history(34).unwrap());
    drain_admissions(db.clone()).await;
    assert!(admission.await.unwrap().unwrap().is_none());
    waiting.await.unwrap();
    assert_eq!(db.queue_script_count().unwrap(), 0);
}

#[tokio::test]
async fn failed_terminal_write_retries_before_claiming_more_and_retains_only_its_run_error() {
    let (db, _data) = configured();
    // One script at a time, so the second download's event waits for the
    // first one's and is never claimed once that one has failed.
    let mut settings = db.post_processing_settings().unwrap();
    settings.concurrency = 1;
    db.save_post_processing_settings(&settings).unwrap();
    let first = db
        .enqueue_script_event(&event(35, QueueEvent::NzbAdded), 1)
        .unwrap()
        .unwrap();
    let other = db
        .enqueue_script_event(&event(36, QueueEvent::NzbAdded), 2)
        .unwrap()
        .unwrap();
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(datastore.write_exec(), "CREATE TRIGGER fail_script_finish BEFORE UPDATE OF state ON script_event_queue WHEN NEW.state = 'done' BEGIN SELECT RAISE(ABORT, 'test finish failure'); END", &[]).await?;
        Ok(())
    }).unwrap();
    assert!(drain_queue(db.clone()).await.is_err());
    assert_eq!(db.script_runtime.failed_runs.lock().unwrap().len(), 1);
    assert!(
        db.script_event_error(&first)
            .unwrap()
            .unwrap()
            .contains("test finish failure")
    );
    assert!(db.script_event_error(&other).unwrap().is_none());
    assert!(!db.script_event_finished(&other).unwrap());
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::execute(
            datastore.write_exec(),
            "DROP TRIGGER fail_script_finish",
            &[],
        )
        .await?;
        Ok(())
    })
    .unwrap();
    drain_queue(db.clone()).await.unwrap();
    assert!(db.script_runtime.failed_runs.lock().unwrap().is_empty());
    assert!(wait_for_event(&db, &first).await.is_err());
    wait_for_event(&db, &other).await.unwrap();
}

#[test]
fn a_download_with_an_event_under_way_is_passed_over_and_others_are_claimed() {
    let (db, _data) = configured();
    let first = db
        .enqueue_script_event(&event(40, QueueEvent::NzbAdded), 1)
        .unwrap()
        .unwrap();
    let second = db
        .enqueue_script_event(&event(40, QueueEvent::NzbMarked), 2)
        .unwrap()
        .unwrap();
    let other = db
        .enqueue_script_event(&event(41, QueueEvent::NzbAdded), 3)
        .unwrap()
        .unwrap();
    let (claimed, _, first_claim) = db.claim_script_event().unwrap().unwrap();
    assert_eq!(claimed, first);
    // The first download's next event waits; another download's does not.
    let (claimed, _, other_claim) = db.claim_script_event().unwrap().unwrap();
    assert_eq!(claimed, other);
    assert!(db.claim_script_event().unwrap().is_none());
    db.finish_script_event(&first).unwrap();
    drop(first_claim);
    let (claimed, _, _second_claim) = db.claim_script_event().unwrap().unwrap();
    assert_eq!(claimed, second);
    drop(other_claim);
}

#[tokio::test]
async fn every_script_shares_one_pool_whose_size_applies_to_the_next_waiter() {
    let (db, _data) = configured();
    let mut settings = db.post_processing_settings().unwrap();
    settings.concurrency = 1;
    db.save_post_processing_settings(&settings).unwrap();
    let (_cancel, mut never) = watch::channel(false);
    let held = script_slot(&db, &mut never).await.unwrap().unwrap();

    // A queue event and a job's waited script both wait for the one slot.
    let mut context = event(42, QueueEvent::NzbAdded);
    context.job_id = None;
    let queued = run_event(&db, &mut context, "pool-shared", None, None);
    tokio::pin!(queued);
    tokio::select! {
        biased;
        _ = &mut queued => panic!("an event script must wait for the occupied slot"),
        () = std::future::ready(()) => {},
    }
    let (_second_cancel, mut second_never) = watch::channel(false);
    let waiting = script_slot(&db, &mut second_never);
    tokio::pin!(waiting);
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("a second script must wait for the occupied slot"),
        () = std::future::ready(()) => {},
    }
    assert_eq!(db.script_runtime.slots.running(), 1);

    // Raising the setting lets the first in line through without a restart;
    // the one behind it still waits.
    settings.concurrency = 2;
    db.save_post_processing_settings(&settings).unwrap();
    let results = queued.await.unwrap();
    assert_eq!(results.len(), 1);
    tokio::select! {
        biased;
        _ = &mut waiting => {},
        () = std::future::ready(()) => panic!("the event's slot was given back"),
    }
    drop(held);
    assert_eq!(db.script_runtime.slots.running(), 0);
}

// A queue script is told the job's tags as it starts, comma separated, not
// the tags the job had when its event was queued. A job with no tag is told
// an empty list; a jobless event is told nothing.
#[cfg(unix)]
#[tokio::test]
async fn a_queue_script_is_told_the_jobs_tags_as_it_starts() {
    let (db, data) = configured();
    let out = data.path().join("told");
    let supervisor = db.tag_reporting_queue_script_for_test(&out);
    let job = |job_id| {
        EventContext::from_job(
            &JobExecutionContext {
                job_id,
                name: format!("job-{job_id}"),
                nzb_filename: format!("job-{job_id}.nzb"),
                category: None,
                group: None,
                source_url: None,
                working_directory: data.path().to_path_buf(),
                final_directory: data.path().to_path_buf(),
                pipeline_outcome: super::super::model::PipelineOutcome::Succeeded,
                par_status: 0,
                unpack_status: 0,
                compatibility: Default::default(),
            },
            QueueEvent::NzbAdded,
        )
    };
    db.tag_new_job(crate::jobs::JobId(41), ["tv", "hd"])
        .unwrap();
    for (job_id, now) in [(41, 1), (42, 2)] {
        db.enqueue_script_event(&job(job_id), now).unwrap().unwrap();
    }
    // Put on after the event was queued, before its script starts.
    db.tag_new_job(crate::jobs::JobId(41), ["late"]).unwrap();
    for _ in 0..2 {
        let (run_id, mut context, claim) = db.claim_script_event().unwrap().unwrap();
        let results = run_event(
            &db,
            &mut context,
            &run_id,
            Some(claim.cancellation.clone()),
            Some(supervisor.clone()),
        )
        .await
        .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].status,
            ScriptStatus::Succeeded,
            "{:?}",
            results[0]
        );
    }
    let told = |name: &str| std::fs::read_to_string(out.join(name)).unwrap();
    assert_eq!(told("41"), "hd,late,tv");
    assert_eq!(told("42"), "");

    let mut quota = event(43, QueueEvent::QuotaStopped);
    quota.job_id = None;
    quota.cwd = data.path().to_path_buf();
    let results = run_event(&db, &mut quota, "quota", None, Some(supervisor))
        .await
        .unwrap();
    assert_eq!(
        results[0].status,
        ScriptStatus::Succeeded,
        "{:?}",
        results[0]
    );
    assert_eq!(told("none"), "unset");
}

// ROUTE_DOWN belongs to no job, and the queue worker runs it.
#[cfg(unix)]
#[tokio::test]
async fn the_queue_runs_a_route_down_that_belongs_to_no_job() {
    let (db, data) = configured();
    let out = data.path().join("told");
    let supervisor = db.tag_reporting_queue_script_for_test(&out);
    let dirs = super::super::quota_events::QuotaEventDirs {
        data: data.path().to_path_buf(),
        ..Default::default()
    };
    let down = crate::proxies::RouteEvent {
        change: crate::proxies::RouteChange::Down,
        egress_id: 2,
        kind: crate::proxies::RouteKind::WireGuard,
        name: "Home VPN".into(),
        reason: Some(crate::proxies::LegDown::InterfaceDown),
    };
    let context = super::super::route_events::route_event(&down, &dirs);
    db.enqueue_script_event(&context, 1).unwrap().unwrap();
    let ran = db
        .run_next_queue_event_for_test(&supervisor)
        .await
        .expect("an event is queued");
    assert_eq!(ran.job_id, None);
    assert_eq!(ran.env["NZBNA_EVENT"], "ROUTE_DOWN");
    assert_eq!(ran.env[super::super::model::vars::ROUTE_NAME], "Home VPN");
    assert_eq!(std::fs::read_to_string(out.join("none")).unwrap(), "unset");
}

// ROUTE_UP reaches a queue script with the route's egress, kind and name,
// and no reason at all.
#[cfg(unix)]
#[tokio::test]
async fn a_queue_script_gets_route_up_with_its_route() {
    use std::os::unix::fs::PermissionsExt;
    let (db, data) = configured();
    let out = data.path().join("told");
    let supervisor = db.tag_reporting_queue_script_for_test(&out);
    let script = db
        .post_processing_script_directory()
        .unwrap()
        .join("queue.sh");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\n### NZBGET QUEUE SCRIPT ###\nprintf '%s|%s|%s|%s|%s' \"$NZBNA_EVENT\" \"$WEAVER_EGRESS_ID\" \"$WEAVER_ROUTE_KIND\" \"$WEAVER_ROUTE_NAME\" \"${{WEAVER_ROUTE_REASON-absent}}\" > '{}'/route\n",
            out.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    let dirs = super::super::quota_events::QuotaEventDirs {
        data: data.path().to_path_buf(),
        ..Default::default()
    };
    let up = crate::proxies::RouteEvent {
        change: crate::proxies::RouteChange::Up,
        egress_id: 2,
        kind: crate::proxies::RouteKind::Pool,
        name: "Exits".into(),
        reason: None,
    };
    let context = super::super::route_events::route_event(&up, &dirs);
    db.enqueue_script_event(&context, 1).unwrap().unwrap();
    let ran = db
        .run_next_queue_event_for_test(&supervisor)
        .await
        .expect("an event is queued");
    assert_eq!(ran.job_id, None);
    assert_eq!(
        std::fs::read_to_string(out.join("route")).unwrap(),
        "ROUTE_UP|2|pool|Exits|absent"
    );
}

// The queue worker skips the events of a job that is in no queue, except
// the ones raised as or after a job leaves: NZB_DELETED, TORRENT_DELETED,
// JOB_DELETED, NZB_MARKED, TORRENT_MARKED, SEEDING_STOPPED and
// SEEDING_FINISHED.
#[cfg(unix)]
#[tokio::test]
async fn the_queue_runs_only_leaving_events_of_a_job_in_no_queue() {
    let (db, data) = configured();
    let out = data.path().join("told");
    let supervisor = db.tag_reporting_queue_script_for_test(&out);
    let cases = [
        (50, QueueEvent::NzbAdded, false),
        (51, QueueEvent::NzbDownloaded, false),
        (52, QueueEvent::SeedingFinished, true),
        (53, QueueEvent::NzbDeleted, true),
        (54, QueueEvent::NzbMarked, true),
        (55, QueueEvent::SeedingStopped, true),
        (56, QueueEvent::TorrentAdded, false),
        (57, QueueEvent::TorrentDownloaded, false),
        (58, QueueEvent::TorrentDeleted, true),
        (59, QueueEvent::TorrentMarked, true),
        (60, QueueEvent::JobAdded, false),
        (61, QueueEvent::JobDownloaded, false),
        (62, QueueEvent::JobDeleted, true),
    ];
    for (job_id, kind, _) in cases {
        let mut context = event(job_id, kind);
        context.cwd = data.path().to_path_buf();
        context.env.insert("NZBNA_NZBID".into(), job_id.to_string());
        db.enqueue_script_event(&context, 1).unwrap().unwrap();
    }
    for _ in cases {
        db.run_next_queue_event_for_test(&supervisor)
            .await
            .expect("an event is queued");
    }
    assert!(
        db.run_next_queue_event_for_test(&supervisor)
            .await
            .is_none()
    );
    for (job_id, kind, runs) in cases {
        assert_eq!(
            out.join(job_id.to_string()).exists(),
            runs,
            "{kind:?} of a job in no queue"
        );
    }
}

// A download's end drops its job's queued events but not the other names
// of that end: JOB_DOWNLOADED queued after NZB_DOWNLOADED, or after
// TORRENT_DOWNLOADED, leaves it queued.
#[test]
fn a_downloads_end_keeps_its_other_names_queued() {
    let (db, _data) = configured();
    for (job_id, own) in [
        (70, QueueEvent::NzbDownloaded),
        (71, QueueEvent::TorrentDownloaded),
    ] {
        let file = db
            .enqueue_script_event(&event(job_id, QueueEvent::FileDownloaded), 1)
            .unwrap()
            .unwrap();
        let own = db
            .enqueue_script_event(&event(job_id, own), 2)
            .unwrap()
            .unwrap();
        assert!(db.script_event_finished(&file).unwrap());
        let generic = db
            .enqueue_script_event(&event(job_id, QueueEvent::JobDownloaded), 3)
            .unwrap()
            .unwrap();
        assert!(!db.script_event_finished(&own).unwrap());
        assert!(!db.script_event_finished(&generic).unwrap());
    }
}

// A torrent's history row marked raises TORRENT_MARKED, an NZB job's
// NZB_MARKED, and neither raises the other.
#[tokio::test]
async fn a_mark_raises_the_marked_event_of_its_jobs_kind() {
    let (db, _data) = configured();
    for (job_id, protocol) in [
        (80, crate::jobs::Protocol::Nzb),
        (81, crate::jobs::Protocol::Torrent),
    ] {
        db.insert_job_history(&crate::JobHistoryRow {
            output_share: None,
            failure: None,
            job_id,
            job_hash: None,
            name: format!("marked-{job_id}"),
            status: crate::jobs::model::HistoryStatus::Complete,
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
            created_at: 1,
            completed_at: 2,
            metadata: Default::default(),
            server_attribution: None,
            protocol,
            archived_at: None,
        })
        .unwrap();
        crate::post_processing::hooks::mark_history(
            &db,
            crate::JobId(job_id),
            crate::history::NzbgetMarkStatus::Success,
        )
        .unwrap();
    }
    let jobs = |event| {
        db.queued_script_events(event)
            .iter()
            .map(|context| context.job_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(jobs(QueueEvent::NzbMarked), [Some(80)]);
    assert_eq!(jobs(QueueEvent::TorrentMarked), [Some(81)]);
    let marked = db.queued_script_events(QueueEvent::TorrentMarked);
    assert_eq!(marked[0].env["NZBNA_EVENT"], "TORRENT_MARKED");
    assert_eq!(marked[0].env["NZBNA_MARKSTATUS"], "SUCCESS");
}

// The batched live-script read answers what the job-by-job checks answer:
// a pending or admitted admission, a claimed or cancelling run, and a
// queued row each make a job live; a job with none of them is not.
// Cancelling a list of jobs at once signals exactly the runs that
// cancelling each job alone does, in every registry, and no other job's.
#[test]
fn cancelling_a_list_of_jobs_signals_what_each_job_alone_does() {
    // One run of each job in each registry, plus a run of no job; what each
    // run was told.
    fn seeded(db: &Database) -> Vec<watch::Receiver<bool>> {
        let mut told = Vec::new();
        for (n, job) in [Some(70), Some(71), Some(72), None].into_iter().enumerate() {
            let runtime = &db.script_runtime;
            for registry in [&runtime.claimed, &runtime.cancellations] {
                let (sender, receiver) = watch::channel(false);
                registry
                    .lock()
                    .unwrap()
                    .insert(format!("run-{n}-{}", told.len()), (job, sender));
                told.push(receiver);
            }
            let (sender, receiver) = watch::channel(false);
            runtime
                .background
                .runs
                .lock()
                .unwrap()
                .insert(n as u64, (job, sender));
            told.push(receiver);
        }
        told
    }
    let read =
        |told: &[watch::Receiver<bool>]| told.iter().map(|rx| *rx.borrow()).collect::<Vec<_>>();
    let asked = [70u64, 72];

    let (alone, _alone_data) = configured();
    let alone_told = seeded(&alone);
    for job in asked {
        alone.cancel_event_scripts(job);
    }
    let (batched, _batched_data) = configured();
    let batched_told = seeded(&batched);
    batched.cancel_event_scripts_of(&asked.into_iter().collect());

    assert_eq!(read(&batched_told), read(&alone_told));
    // Jobs 70 and 72 in all three registries; job 71 and the jobless run
    // are left alone.
    let expected: Vec<bool> = [true, false, true, false]
        .into_iter()
        .flat_map(|told| [told; 3])
        .collect();
    assert_eq!(read(&batched_told), expected);
}

#[tokio::test]
async fn jobs_with_live_script_events_match_the_job_by_job_checks() {
    let (db, _data) = configured();
    for job in [50, 51] {
        history(&db, job);
    }
    db.script_runtime.admissions.lock().unwrap().running = true;
    let pending = db.admit_queue_script_event(event(50, QueueEvent::NzbAdded), false);
    db.script_runtime.admissions.lock().unwrap().active_job = Some(52);
    let (claim, _claim_rx) = watch::channel(false);
    db.script_runtime
        .claimed
        .lock()
        .unwrap()
        .insert("claimed-run".into(), (Some(53), claim));
    let _held = hold_test_event_run(&db, 54, "cancelling-run");
    db.enqueue_script_event(&event(55, QueueEvent::NzbAdded), 1)
        .unwrap()
        .unwrap();

    let asked: Vec<u64> = (48..=57).collect();
    let live = db.jobs_with_live_script_events(&asked).unwrap();
    let datastore = db.datastore();
    let queued: std::collections::HashSet<u64> = db
        .run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT DISTINCT job_id FROM script_event_queue WHERE state IN ('queued', 'started')",
                &[],
            )
            .await?;
            rows.iter()
                .map(|row| row.i64("job_id").map(|id| id as u64))
                .collect()
        })
        .unwrap();
    let one_by_one: std::collections::HashSet<u64> = asked
        .iter()
        .copied()
        .filter(|id| {
            db.has_pending_script_admission(*id)
                || db.active_script_run_for_job(*id).is_some()
                || queued.contains(id)
        })
        .collect();
    assert_eq!(live, one_by_one);
    assert_eq!(live, [50, 52, 53, 54, 55].into_iter().collect());

    db.script_runtime.admissions.lock().unwrap().active_job = None;
    drain_admissions(db.clone()).await;
    let _ = pending.await;
}

// Where an event's folders are is kept while it is queued, and an event
// queued without it is about folders on this machine.
#[test]
fn a_queued_event_keeps_where_its_folders_are() {
    use super::super::model::DirectoryKind;

    let (db, _data) = configured();
    for (job_id, kind) in [(51, DirectoryKind::Local), (52, DirectoryKind::Share)] {
        let mut queued = event(job_id, QueueEvent::NzbAdded);
        queued.facts.directory_kind = kind;
        db.enqueue_script_event(&queued, 1).unwrap().unwrap();
        let (_, claimed, _claim) = db.claim_script_event().unwrap().unwrap();
        assert_eq!(claimed.job_id, Some(job_id));
        assert_eq!(claimed.facts.directory_kind, kind);

        let mut stored = weaver_json::to_value(&queued).unwrap();
        let facts = stored.get_mut("facts").unwrap().as_object_mut().unwrap();
        assert!(facts.remove("directory_kind").is_some());
        let before: EventContext = weaver_json::from_value(stored).unwrap();
        assert_eq!(before.facts.directory_kind, DirectoryKind::Local);
    }
}

// A marked download's script is told of the folder it was delivered to, and
// of whether that is on a share.
#[test]
fn a_marked_download_says_where_its_output_is() {
    use super::super::model::DirectoryKind;
    use crate::history::nzbget_state::NzbgetMarkStatus;

    let (db, data) = configured();
    // No worker takes the events: each stays as it was queued.
    db.script_runtime
        .worker_active
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let here = data.path().to_str().unwrap();
    for (job_id, output, kind) in [
        (61, here, DirectoryKind::Local),
        (62, "/smb/nas/media/complete/job", DirectoryKind::Share),
    ] {
        history_at(&db, job_id, Some(output.into()));
        super::super::hooks::mark_history(&db, crate::JobId(job_id), NzbgetMarkStatus::Good)
            .unwrap();
        let marked = db
            .queued_script_events(QueueEvent::NzbMarked)
            .into_iter()
            .find(|context| context.job_id == Some(job_id))
            .unwrap();
        assert_eq!(marked.env["NZBNA_DIRECTORY"], output);
        assert_eq!(marked.facts.directory_kind, kind);
    }
}
