// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A server whose platform has no scripts starts none, however they are
// turned on and wired up. Each path runs the real executor and supervisor,
// and is run where scripts are offered too, to show the script would start.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::RwLock;
use weaver_server_core::persistence::Database;
use weaver_server_core::post_processing::events::{About, EventContext, EventRun, launch_event};
use weaver_server_core::post_processing::executor::PostProcessingExecutor;
use weaver_server_core::post_processing::instances::{
    InstanceSchedule, InstanceTrigger, PostProcessingInstancesQueries, ScriptInstance,
    ScriptInstanceDraft,
};
use weaver_server_core::post_processing::model::{
    PipelineOutcome, PostProcessingSettings, PostProcessingSummary, QueueEvent, ScriptEventLabel,
    ScriptName,
};
use weaver_server_core::post_processing::offer::{ExecutionRefusal, ScriptOffer};
use weaver_server_core::post_processing::output::{PostProcessingOutputQueries, ScriptRunFilter};
use weaver_server_core::post_processing::runner::JobExecutionContext;
use weaver_server_core::post_processing::scheduler::{Scheduled, run_scheduled_script};
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::post_processing::test_run::{
    PostProcessingTestRunQueries, ScriptTestError, start_script_test,
};
use weaver_server_core::settings::SharedConfig;

struct Fixture {
    db: Database,
    config: SharedConfig,
    data: tempfile::TempDir,
    // What the script leaves behind, where a confined one may write.
    mark: PathBuf,
}

fn fixture(offer: ScriptOffer) -> Fixture {
    let db = Database::open_in_memory_offering_scripts(offer).unwrap();
    let data = tempfile::tempdir().unwrap();
    let scripts = db
        .initialize_post_processing_script_directory(data.path(), None)
        .unwrap();
    // The script leaves a file behind, so a start is seen whatever became of
    // its record.
    let script = scripts.join("mark.sh");
    let mark = scripts.join("started");
    fs::write(
        &script,
        format!("#!/bin/sh\n: > '{}'\nexit 0\n", mark.display()),
    )
    .unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    db.save_post_processing_settings(&PostProcessingSettings {
        execution_enabled: true,
        ..Default::default()
    })
    .unwrap();
    use weaver_server_core::settings::service::SettingsServiceQueries as _;
    let mut config = db.load_config().unwrap();
    config.data_dir = data.path().to_string_lossy().into_owned();
    Fixture {
        db,
        config: Arc::new(RwLock::new(config)),
        data,
        mark,
    }
}

fn supervisor() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_weaver"))
}

impl Fixture {
    fn instance(&self, trigger: InstanceTrigger) -> ScriptInstance {
        let mut draft = ScriptInstanceDraft::new(ScriptName::new("mark.sh").unwrap(), trigger);
        if trigger == InstanceTrigger::Schedule {
            draft.schedule = InstanceSchedule {
                days: Vec::new(),
                times: vec!["01:30".into()],
                run_at_startup: false,
            };
        }
        self.db.create_script_instance(draft).unwrap()
    }

    fn started(&self) -> bool {
        self.mark.exists()
    }

    fn assert_nothing_started(&self) {
        assert!(!self.started());
        assert!(
            self.db
                .script_runs(ScriptRunFilter::default(), None, 10)
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
async fn a_post_processing_run_starts_only_where_scripts_are_offered() {
    for offer in [ScriptOffer::Offered, ScriptOffer::NotOfferedOnPlatform] {
        let fixture = fixture(offer);
        let instance = fixture.instance(InstanceTrigger::PostProcessing);
        let executor = PostProcessingExecutor::new(
            fixture.db.clone(),
            fixture.db.post_processing_script_directory().unwrap(),
        )
        .with_supervisor_executable(supervisor());
        let working = fixture.data.path().join("work");
        fs::create_dir(&working).unwrap();
        let context = JobExecutionContext {
            job_id: 7,
            name: "job".into(),
            nzb_filename: "job.nzb".into(),
            category: None,
            group: None,
            source_url: None,
            working_directory: working.clone(),
            final_directory: working,
            pipeline_outcome: PipelineOutcome::Succeeded,
            par_status: 0,
            unpack_status: 0,
            compatibility: Default::default(),
        };
        let admitted = executor.admit_job_scripts(None).unwrap().is_some();
        let enabled = executor.execution_enabled().unwrap();
        let report = executor
            .execute_job(7, vec![instance], context, None, None)
            .await
            .unwrap();
        match offer {
            ScriptOffer::Offered => {
                assert!(admitted && enabled);
                assert_eq!(report.refused, None);
                assert_eq!(report.results.len(), 1);
                assert!(fixture.started());
            }
            ScriptOffer::NotOfferedOnPlatform => {
                assert!(!admitted && !enabled);
                assert_eq!(report.refused, Some(ExecutionRefusal::NotOfferedOnPlatform));
                assert_eq!(report.summary, PostProcessingSummary::NotRun);
                assert!(report.results.is_empty());
                fixture.assert_nothing_started();
            }
        }
    }
}

#[tokio::test]
async fn an_event_runs_its_scripts_only_where_scripts_are_offered() {
    for offer in [ScriptOffer::Offered, ScriptOffer::NotOfferedOnPlatform] {
        let fixture = fixture(offer);
        fixture.instance(InstanceTrigger::Queue(QueueEvent::NzbAdded));
        let mut context = EventContext {
            about: About::Other,
            job_id: Some(7),
            event: ScriptEventLabel::Queue(QueueEvent::NzbAdded),
            category: None,
            cwd: fixture.data.path().to_path_buf(),
            env: BTreeMap::new(),
            facts: Default::default(),
            instances: None,
            scratch: None,
        };
        let run = launch_event(
            &fixture.db,
            &mut context,
            "queue:7",
            None,
            Some(supervisor()),
        )
        .await
        .unwrap();
        match offer {
            ScriptOffer::Offered => {
                assert!(matches!(run, EventRun::Ran(results) if results.len() == 1));
                assert!(fixture.started());
            }
            ScriptOffer::NotOfferedOnPlatform => {
                assert_eq!(
                    run,
                    EventRun::Refused(ExecutionRefusal::NotOfferedOnPlatform)
                );
                fixture.assert_nothing_started();
            }
        }
    }
}

#[tokio::test]
async fn a_due_schedule_is_refused_where_scripts_are_not_offered() {
    let fixture = fixture(ScriptOffer::NotOfferedOnPlatform);
    let instance = fixture.instance(InstanceTrigger::Schedule);
    assert_eq!(
        run_scheduled_script(&fixture.db, &fixture.config, &instance.id)
            .await
            .unwrap(),
        Scheduled::Refused(ExecutionRefusal::NotOfferedOnPlatform)
    );
    fixture.assert_nothing_started();
}

#[tokio::test]
async fn a_test_run_starts_only_where_scripts_are_offered() {
    for offer in [ScriptOffer::Offered, ScriptOffer::NotOfferedOnPlatform] {
        let fixture = fixture(offer);
        let instance = fixture.instance(InstanceTrigger::PostProcessing);
        let test = start_script_test(
            &fixture.db,
            &fixture.config,
            instance.id,
            Some(supervisor()),
        )
        .await;
        match offer {
            ScriptOffer::Offered => {
                let id = test.unwrap().id;
                fixture
                    .db
                    .script_test_when(&id, |run| run.outcome.is_some())
                    .await
                    .expect("the test run is kept");
                assert!(fixture.started());
            }
            ScriptOffer::NotOfferedOnPlatform => {
                assert!(matches!(
                    test,
                    Err(ScriptTestError::Refused(
                        ExecutionRefusal::NotOfferedOnPlatform
                    ))
                ));
                fixture.assert_nothing_started();
            }
        }
    }
}
