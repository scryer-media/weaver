// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The scripts rules run: checked and answered for at once, then run apart
// from the pass that asked for them.

use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::watch;
use weaver_server_composition::post_processing::events::EventContext;
use weaver_server_composition::post_processing::instances::{
    InstanceTrigger, PostProcessingInstancesQueries,
};
use weaver_server_composition::post_processing::rule::{RuleRun, run_rule_instance};
use weaver_server_composition::{Database, StateError};
use weaver_server_pipeline::SharedPipelineState;
use weaver_server_posting::PostingError;
use weaver_server_rules_store::{
    ActionResult, JobId as RuleJobId, RuleId, RulesStore, RulesStoreError,
};
use weaver_server_settings::settings::model::SharedConfig;
use weaver_server_torrents::torrents::service::TorrentService;

use crate::places::{Places, Taken};
use crate::{RuleScripts, Uploads, queue_id};

/// Runs the operator's scripts for rules, a few at a time.
///
/// A run is answered for when it is accepted, not when its script ends, so
/// `Applied` in a rule's action log says that the run was started. How the
/// script ended is in the record of script runs, as for any other trigger.
#[derive(Clone)]
pub struct Scripts(Arc<Inner>);

struct Inner {
    state: SharedPipelineState,
    // None while torrents are off.
    torrents: Option<TorrentService>,
    // None where the server keeps no upload jobs.
    uploads: Option<Uploads>,
    db: Database,
    rules: RulesStore<Database>,
    config: SharedConfig,
    // What runs a script; none for the server's own binary.
    supervisor: Option<PathBuf>,
    places: Places,
}

impl Scripts {
    pub fn new(
        state: SharedPipelineState,
        torrents: Option<TorrentService>,
        uploads: Option<Uploads>,
        db: Database,
        config: SharedConfig,
    ) -> Self {
        Self::with_supervisor(state, torrents, uploads, db, config, None)
    }

    pub(crate) fn with_supervisor(
        state: SharedPipelineState,
        torrents: Option<TorrentService>,
        uploads: Option<Uploads>,
        db: Database,
        config: SharedConfig,
        supervisor: Option<PathBuf>,
    ) -> Self {
        Self(Arc::new(Inner {
            state,
            torrents,
            uploads,
            rules: RulesStore::new(db.clone()),
            db,
            config,
            supervisor,
            places: Places::default(),
        }))
    }

    /// Cancels the scripts that run, drops the runs that wait, and returns
    /// once all have ended. No run is accepted after it.
    pub async fn stop(&self) {
        self.0.places.stop().await;
    }
}

impl Inner {
    // None when there is no such job.
    async fn context(&self, job: RuleJobId) -> Result<Option<EventContext>, PostingError> {
        let id = queue_id(job);
        if let Some(job) = self.state.script_job(id) {
            return Ok(Some(EventContext::for_rule(&job)));
        }
        if let Some(torrents) = &self.torrents
            && let Some(context) = torrents.rule_script_context(id).await
        {
            return Ok(Some(context));
        }
        let Some(uploads) = &self.uploads else {
            return Ok(None);
        };
        let upload = uploads.posting.job(id.0).await?;
        Ok(upload.as_ref().map(EventContext::for_upload_rule))
    }

    // Whether a rule may run the instance now.
    async fn may_run(&self, instance_id: Arc<str>) -> Result<bool, StateError> {
        let db = self.db.clone();
        let found = blocking(move || db.script_instance(&instance_id)).await?;
        Ok(found
            .is_some_and(|instance| instance.enabled && instance.trigger == InstanceTrigger::Rule))
    }

    // None when the rule was deleted meanwhile.
    async fn rule_name(&self, rule: RuleId) -> Result<Option<String>, StateError> {
        let rules = self.rules.clone();
        blocking(move || match rules.rule(rule) {
            Ok(row) => Ok(Some(row.name)),
            Err(RulesStoreError::NotFound) => Ok(None),
            Err(RulesStoreError::State(error)) => Err(error),
            Err(error) => Err(StateError::Database(
                weaver_server_composition::persistence::StoreFault::Rules(error.into()),
            )),
        })
        .await
    }

    async fn run(
        &self,
        job: EventContext,
        rule: RuleId,
        instance_id: Arc<str>,
        stopped: watch::Receiver<bool>,
    ) {
        let name = match self.rule_name(rule).await {
            Ok(Some(name)) => name,
            Ok(None) => {
                tracing::info!(
                    rule = rule.0,
                    instance = &*instance_id,
                    "a script was not run: its rule was deleted before its turn"
                );
                return;
            }
            Err(error) => {
                tracing::warn!(rule = rule.0, instance = &*instance_id, %error, "a rule's script could not be run");
                return;
            }
        };
        let run = RuleRun {
            rule_id: rule.0,
            rule_name: name,
            instance_id: instance_id.as_ref().to_owned(),
        };
        let supervisor = self.supervisor.clone();
        let ran =
            run_rule_instance(&self.db, &self.config, job, run, Some(stopped), supervisor).await;
        match ran {
            // The script's own record says how it ended.
            Ok(Ok(_)) => {}
            Ok(Err(refusal)) => tracing::warn!(
                rule = rule.0,
                instance = &*instance_id,
                ?refusal,
                "a rule's script was refused when its turn came"
            ),
            Err(error) => {
                tracing::warn!(rule = rule.0, instance = &*instance_id, %error, "a rule's script could not be run");
            }
        }
    }
}

async fn blocking<T: Send + 'static>(
    call: impl FnOnce() -> Result<T, StateError> + Send + 'static,
) -> Result<T, StateError> {
    tokio::task::spawn_blocking(call)
        .await
        .map_err(StateError::TaskEnded)?
}

impl RuleScripts for Scripts {
    async fn run(&self, job: RuleJobId, rule: RuleId, instance_id: Arc<str>) -> ActionResult {
        let context = match self.0.context(job).await {
            Ok(Some(context)) => context,
            Ok(None) => return ActionResult::JobGone,
            Err(error) => {
                tracing::warn!(rule = rule.0, job = job.0, %error, "the job of a rule's script could not be looked up");
                return ActionResult::Failed;
            }
        };
        match self.0.may_run(Arc::clone(&instance_id)).await {
            Ok(true) => {}
            Ok(false) => return ActionResult::NotApplicable,
            Err(error) => {
                tracing::warn!(rule = rule.0, instance = &*instance_id, %error, "a rule's script could not be looked up");
                return ActionResult::Failed;
            }
        }
        let inner = Arc::clone(&self.0);
        let taken = self.0.places.take(move |stopped| async move {
            inner.run(context, rule, instance_id, stopped).await
        });
        match taken {
            Taken::Accepted => ActionResult::Applied,
            Taken::Full | Taken::Stopped => ActionResult::Failed,
        }
    }
}
