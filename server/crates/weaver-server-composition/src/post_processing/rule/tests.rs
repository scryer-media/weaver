// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::*;
use crate::jobs::ids::JobId;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::record::ActiveJob;
use crate::persistence::Database;
use crate::post_processing::effects::PostProcessingEffectsQueries;
use crate::post_processing::events::{
    About, EventContext, PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries,
    run_event,
};
use crate::post_processing::instances::{
    InstanceTrigger, PostProcessingInstancesQueries, ScriptInstanceDraft,
};
use crate::post_processing::model::{
    PipelineOutcome, PostProcessingSettings, QueueEvent, ScriptEventLabel, ScriptKind, ScriptName,
    ScriptStatus,
};
use crate::post_processing::output::{PostProcessingOutputQueries, ScriptRunFilter};
use crate::post_processing::runner::{CompatibilityFacts, JobExecutionContext};
use crate::post_processing::settings::PostProcessingSettingsQueries;
use crate::settings::{Config, SharedConfig};
use crate::tags::TagsQueries;

// The database, its data directory, and the supervisor a run is given. Of the
// data directory a confined script may write `harness` alone.
fn setup() -> (Database, tempfile::TempDir, PathBuf) {
    let db = Database::open_in_memory().unwrap();
    let data = tempfile::tempdir().unwrap();
    db.initialize_post_processing_script_directory(data.path(), None)
        .unwrap();
    db.save_post_processing_settings(&PostProcessingSettings {
        execution_enabled: true,
        ..Default::default()
    })
    .unwrap();
    let supervisor = db.tag_reporting_queue_script_for_test(&data.path().join("harness"));
    (db, data, supervisor)
}

fn script(db: &Database, name: &str, body: &str) -> ScriptName {
    let root = db.post_processing_script_directory().unwrap();
    fs::write(root.join(name), body).unwrap();
    fs::set_permissions(root.join(name), fs::Permissions::from_mode(0o755)).unwrap();
    ScriptName::new(name).unwrap()
}

fn on(trigger: InstanceTrigger, script: &ScriptName) -> ScriptInstanceDraft {
    ScriptInstanceDraft::new(script.clone(), trigger)
}

fn select(db: &Database, drafts: Vec<ScriptInstanceDraft>) {
    for instance in db.script_instances().unwrap() {
        assert!(db.delete_script_instance(&instance.id).unwrap());
    }
    for draft in drafts {
        db.create_script_instance(draft).unwrap();
    }
}

fn job(db: &Database, directory: &Path) -> JobExecutionContext {
    db.create_active_job(&ActiveJob {
        job_id: JobId(42),
        nzb_hash: [42; 32],
        nzb_path: directory.join("source.nzb"),
        nzb_zstd: Vec::new(),
        output_dir: weaver_server_disk::store::Location::local(directory),
        created_at: 1,
        category: None,
        metadata: vec![("seed".into(), "input".into())],
        status: crate::jobs::model::ActiveStatus::Downloading,
        download_state: crate::jobs::model::DownloadState::Downloading,
        post_state: crate::jobs::model::PostState::Idle,
        run_state: crate::jobs::model::RunState::Active,
        paused_resume_status: None,
        paused_resume_download_state: None,
        paused_resume_post_state: None,
        password_override: Some("private-password".into()),
        supplied_password_candidates: Vec::new(),
    })
    .unwrap();
    JobExecutionContext {
        job_id: 42,
        name: "sample".into(),
        nzb_filename: "sample.nzb".into(),
        category: None,
        group: None,
        source_url: None,
        working_directory: directory.into(),
        final_directory: directory.into(),
        pipeline_outcome: PipelineOutcome::Succeeded,
        par_status: 0,
        unpack_status: 0,
        compatibility: CompatibilityFacts {
            data_dir: Some(directory.into()),
            complete_dir: Some(directory.into()),
            password: Some("private-password".into()),
            ..Default::default()
        },
    }
}

fn jobless(directory: &Path, event: ScriptEventLabel, env: &[(&str, String)]) -> EventContext {
    EventContext {
        about: About::Other,
        job_id: None,
        event,
        category: None,
        cwd: directory.into(),
        env: env
            .iter()
            .map(|(key, value)| ((*key).into(), value.clone()))
            .collect(),
        facts: Default::default(),
        instances: None,
        scratch: None,
    }
}

fn config(data: &Path) -> SharedConfig {
    Arc::new(tokio::sync::RwLock::new(Config {
        upload_cap: None,
        seeding: None,
        torrent: Default::default(),
        posting: Default::default(),
        data_dir: data.to_string_lossy().into_owned(),
        intermediate_dir: None,
        complete_dir: None,
        servers: vec![],
        categories: vec![],
        retry: None,
        bandwidth: Default::default(),
        cleanup_after_extract: None,
        delete_failed_job_files: None,
        history_retention_days: None,
        propagation_delay_secs: None,
        max_concurrent_nzbs: None,
        watch_folder: Default::default(),
        duplicate_policy: Default::default(),
        direct_store: None,
        delivery_naming: None,
        hardware_profile: None,
        metrics: Default::default(),
        config_path: None,
    }))
}

fn rule_run(instance_id: &str) -> RuleRun {
    RuleRun {
        rule_id: 9,
        rule_name: "Tidy up".into(),
        instance_id: instance_id.into(),
    }
}

// Appends its variables' names and values to `told` and leaves a line in
// `ran` for each time it runs, both in `harness`.
fn telling(db: &Database, data: &Path, name: &str) -> ScriptName {
    script(
        db,
        name,
        &format!(
            "#!/bin/sh\nenv | grep -E '^(WEAVER|NZBNA)_' > '{0}/told'\necho {name} >> '{0}/ran'\nprintf 'from the script\\n[NZB] NZBPR_seed=changed\\n[NZB] MARK=BAD\\n[NZB] DIRECTORY=/elsewhere\\n'\nexit 0\n",
            data.join("harness").display()
        ),
    )
}

#[tokio::test]
async fn a_rule_runs_the_instance_it_names_once_for_its_job() {
    let (db, data, supervisor) = setup();
    let context = job(&db, data.path());
    db.set_job_tags(&[JobId(42)], ["linux", "iso"]).unwrap();
    let named = telling(&db, data.path(), "named.sh");
    let queue = telling(&db, data.path(), "queue.sh");
    let other = telling(&db, data.path(), "other.sh");
    select(
        &db,
        QueueEvent::ALL
            .into_iter()
            .map(|event| on(InstanceTrigger::Queue(event), &queue))
            .chain([on(InstanceTrigger::Rule, &other)])
            .collect(),
    );
    // One nothing would wait for is waited for here.
    let instance = db
        .create_script_instance(on(InstanceTrigger::Rule, &named).fire_and_forget())
        .unwrap();

    let result = run_rule_instance(
        &db,
        &config(data.path()),
        EventContext::for_rule(&context),
        rule_run(&instance.id),
        None,
        Some(supervisor.clone()),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(result.status, ScriptStatus::Succeeded);
    assert_eq!(result.event, ScriptEventLabel::Rule);
    assert_eq!(result.instance_id.as_deref(), Some(instance.id.as_str()));
    assert!(!result.background);
    assert_eq!(
        fs::read_to_string(data.path().join("harness/ran")).unwrap(),
        "named.sh\n"
    );

    let told = fs::read_to_string(data.path().join("harness/told")).unwrap();
    let told: BTreeMap<&str, &str> = told
        .lines()
        .filter_map(|line| line.split_once('='))
        .collect();
    for (name, value) in [
        ("WEAVER_TRIGGER", "rule"),
        ("WEAVER_RULE_ID", "9"),
        ("WEAVER_RULE_NAME", "Tidy up"),
        ("WEAVER_JOB_ID", "42"),
        ("WEAVER_JOB_NAME", "sample"),
        ("WEAVER_INSTANCE_ID", instance.id.as_str()),
        ("NZBNA_NZBID", "42"),
        ("NZBNA_NZBNAME", "sample"),
        ("NZBNA_TAGS", "iso,linux"),
    ] {
        assert_eq!(told.get(name), Some(&value), "{name}");
    }
    // The name an upload's tags have.
    assert_eq!(told.get("WEAVER_TAGS"), None);
    // All a queue event's script is told but which event it was, and the
    // rule beside it.
    let of_event = EventContext::from_job(&context, QueueEvent::NzbDownloaded);
    for name in of_event.env.keys() {
        assert_eq!(
            told.contains_key(name.as_str()),
            name != "NZBNA_EVENT",
            "{name}"
        );
    }
    assert_eq!(
        told.keys()
            .filter(|name| name.starts_with("NZBNA_"))
            .count(),
        // The tags are added and the event left out.
        of_event.env.len()
    );

    // The script's lines are kept as its output, and its commands change
    // nothing of the job.
    let runs = db
        .script_runs(
            ScriptRunFilter {
                kind: Some(ScriptKind::Rule),
                ..Default::default()
            },
            None,
            10,
        )
        .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].job_id, Some(42));
    assert!(
        db.script_output(&runs[0].id)
            .unwrap()
            .unwrap()
            .contains("from the script")
    );
    let effects = db.job_script_effects(42).unwrap();
    assert!(!effects.marked_bad);
    let mut after = context.clone();
    effects.apply_to_context(&mut after);
    assert_eq!(after.final_directory, context.final_directory);
    assert_eq!(
        after.compatibility.parameters,
        context.compatibility.parameters
    );
}

#[tokio::test]
async fn a_rule_is_refused_an_instance_it_may_not_run() {
    let (db, data, supervisor) = setup();
    let context = job(&db, data.path());
    let script = telling(&db, data.path(), "named.sh");
    let queue = db
        .create_script_instance(on(
            InstanceTrigger::Queue(QueueEvent::NzbDownloaded),
            &script,
        ))
        .unwrap();
    let mut off = on(InstanceTrigger::Rule, &script);
    off.enabled = false;
    let off = db.create_script_instance(off).unwrap();
    for (id, refusal) in [
        ("nope", RuleRunRefusal::NoSuchInstance),
        (queue.id.as_str(), RuleRunRefusal::NotARuleInstance),
        (off.id.as_str(), RuleRunRefusal::Disabled),
    ] {
        let refused = run_rule_instance(
            &db,
            &config(data.path()),
            EventContext::for_rule(&context),
            rule_run(id),
            None,
            Some(supervisor.clone()),
        )
        .await
        .unwrap();
        assert_eq!(refused.unwrap_err(), refusal);
    }
    assert!(!data.path().join("harness/ran").exists());
}

#[tokio::test]
async fn a_rules_run_that_never_starts_says_why() {
    let (db, data, supervisor) = setup();
    let context = job(&db, data.path());
    let script = telling(&db, data.path(), "named.sh");
    let instance = db
        .create_script_instance(on(InstanceTrigger::Rule, &script))
        .unwrap();
    let run = |cancellation| {
        let supervisor = supervisor.clone();
        let (db, config) = (db.clone(), config(data.path()));
        let (job, run) = (EventContext::for_rule(&context), rule_run(&instance.id));
        async move {
            run_rule_instance(
                &db,
                &config,
                job,
                run,
                cancellation,
                Some(supervisor.clone()),
            )
            .await
            .unwrap()
            .unwrap()
        }
    };
    let (_cancel, cancelled) = tokio::sync::watch::channel(true);
    assert_eq!(run(Some(cancelled)).await.status, ScriptStatus::Cancelled);

    db.save_post_processing_settings(&PostProcessingSettings {
        execution_enabled: false,
        ..db.post_processing_settings().unwrap()
    })
    .unwrap();
    let off = run(None).await;
    assert_eq!(off.status, ScriptStatus::Warning);
    assert!(off.error_message.is_some());
    assert!(!data.path().join("harness/ran").exists());
}

#[tokio::test]
async fn no_event_runs_a_rules_instance() {
    let (db, data, supervisor) = setup();
    let context = job(&db, data.path());
    let script = telling(&db, data.path(), "named.sh");
    select(&db, vec![on(InstanceTrigger::Rule, &script)]);
    for event in QueueEvent::ALL {
        let mut raised = EventContext::from_job(&context, event);
        let ran = run_event(&db, &mut raised, "queue", None, Some(supervisor.clone()))
            .await
            .unwrap();
        assert!(ran.is_empty(), "{event:?}");
    }
    for event in [
        ScriptEventLabel::PostProcessing,
        ScriptEventLabel::Scan,
        ScriptEventLabel::Scheduler(1),
        ScriptEventLabel::Feed(1),
        ScriptEventLabel::Rule,
    ] {
        let mut raised = jobless(data.path(), event.clone(), &[]);
        let ran = run_event(&db, &mut raised, "jobless", None, Some(supervisor.clone()))
            .await
            .unwrap();
        assert!(ran.is_empty(), "{event}");
    }
    assert!(!data.path().join("harness/ran").exists());
}
