// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A script job a rule runs: started for one job, by its id, and by nothing
// else.

use std::path::PathBuf;

use tokio::sync::watch;
use weaver_server_db::persistence::StateError;
use weaver_server_settings::settings::model::SharedConfig;

use super::confinement::Confinement;
use super::database::PostprocDatabase;
use super::events::{EventContext, run_event};
use super::executor::{execution_refusal, strict_security_enabled};
use super::instances::{InstanceTrigger, PostProcessingInstancesQueries, ScriptInstance};
use super::model::{ScriptAdapter, ScriptEventLabel, ScriptResult, ScriptStatus, vars};
use super::settings::PostProcessingSettingsQueries;

// The rule, and the script job it names.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct RuleRun {
    pub rule_id: u32,
    pub rule_name: String,
    pub instance_id: String,
}

// Why the script job a rule names was not run.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RuleRunRefusal {
    NoSuchInstance,
    // It runs on another trigger.
    NotARuleInstance,
    Disabled,
}

// Run the script job `run` names for `job` and return how it ended. `job` is
// what `EventContext::for_rule` makes of a queue job, or the torrent
// service's `rule_script_context` of a torrent, or
// `EventContext::for_upload_rule` of an upload job. The run waits for a place
// among the scripts that are waited for, and lasts no longer than the
// instance may.
pub async fn run_rule_instance<D: PostprocDatabase>(
    db: &D,
    config: &SharedConfig,
    mut job: EventContext,
    run: RuleRun,
    cancellation: Option<watch::Receiver<bool>>,
    supervisor_executable: Option<PathBuf>,
) -> Result<Result<ScriptResult, RuleRunRefusal>, StateError> {
    let RuleRun {
        rule_id,
        rule_name,
        instance_id,
    } = run;
    let reader = db.clone();
    let found = tokio::task::spawn_blocking(move || reader.script_instance(&instance_id))
        .await
        .map_err(|error| StateError::Database(error.to_string()))??;
    let Some(mut instance) = found else {
        return Ok(Err(RuleRunRefusal::NoSuchInstance));
    };
    if instance.trigger != InstanceTrigger::Rule {
        return Ok(Err(RuleRunRefusal::NotARuleInstance));
    }
    if !instance.enabled {
        return Ok(Err(RuleRunRefusal::Disabled));
    }
    // The caller waits for the result, whatever the instance was saved with.
    instance.blocking = true;

    {
        let config = config.read().await;
        job.facts.data_dir = Some(PathBuf::from(&config.data_dir));
        job.facts.intermediate_dir = Some(PathBuf::from(config.intermediate_dir()));
        job.facts.complete_dir = Some(PathBuf::from(config.complete_dir()));
    }
    job.event = ScriptEventLabel::Rule;
    job.env.remove("NZBNA_EVENT");
    job.env.insert(vars::RULE_ID.into(), rule_id.to_string());
    job.env.insert(vars::RULE_NAME.into(), rule_name);
    job.instances = Some(vec![instance.clone()]);

    let mut id = [0_u8; 16];
    getrandom::fill(&mut id).map_err(|error| StateError::Database(error.to_string()))?;
    let run_id = format!("rule-{}", hex::encode(id));
    let ran = run_event(db, &mut job, &run_id, cancellation, supervisor_executable)
        .await?
        .pop();
    match ran {
        Some(result) => Ok(Ok(result)),
        None => {
            // Scripts are turned off, or the run was cancelled before its
            // turn came.
            let refused =
                execution_refusal(&db.post_processing_settings()?, strict_security_enabled());
            Ok(Ok(not_started(instance, refused)))
        }
    }
}

// The result of an instance whose script never started: a warning that says
// why scripts do not run now, or else a cancelled run.
fn not_started(instance: ScriptInstance, refused: Option<&'static str>) -> ScriptResult {
    ScriptResult {
        script: instance.script,
        instance_id: Some(instance.id),
        instance_name: Some(instance.name),
        event: ScriptEventLabel::Rule,
        output_id: None,
        background: false,
        adapter: ScriptAdapter::Sabnzbd,
        status: match refused {
            Some(_) => ScriptStatus::Warning,
            None => ScriptStatus::Cancelled,
        },
        exit_code: None,
        duration_ms: 0,
        output_tail: String::new(),
        output_truncated: false,
        error_message: refused.map(str::to_string),
        finished_at_epoch_ms: chrono::Utc::now().timestamp_millis(),
        confinement: Confinement::NotRecorded,
    }
}
