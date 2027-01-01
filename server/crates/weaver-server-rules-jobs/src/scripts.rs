// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The scripts rules run: checked and answered for at once, then run apart
// from the pass that asked for them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::watch;
use weaver_server_composition::post_processing::events::EventContext;
use weaver_server_composition::post_processing::instances::PostProcessingInstancesQueries;
use weaver_server_composition::post_processing::rule::{RuleRun, run_rule_instance};
use weaver_server_composition::{Database, StateError};
use weaver_server_jobs::jobs::JobId;
use weaver_server_pipeline::SharedPipelineState;
use weaver_server_rules_store::{ActionResult, RuleId, RulesStore, RulesStoreError};
use weaver_server_settings::settings::model::SharedConfig;
use weaver_server_torrents::torrents::service::TorrentService;

use crate::places::{Places, Taken};
use crate::{RuleScripts, ScriptRun, Uploads, queue_id};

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

// The jobs of some runs, as their scripts are told of them.
#[derive(Default)]
struct Jobs {
    found: BTreeMap<JobId, EventContext>,
    // Whether there are any could not be read.
    unread: BTreeSet<JobId>,
}

impl Inner {
    // The jobs of `runs`, those that are no download in one read.
    async fn jobs(&self, runs: &[ScriptRun]) -> Jobs {
        let mut jobs = Jobs::default();
        let mut rest = BTreeSet::new();
        for id in runs.iter().map(|run| queue_id(run.job)) {
            if jobs.found.contains_key(&id) {
                continue;
            }
            match self.state.script_job(id) {
                Some(job) => {
                    jobs.found.insert(id, EventContext::for_rule(&job));
                }
                None => {
                    rest.insert(id);
                }
            }
        }
        if let Some(torrents) = &self.torrents
            && !rest.is_empty()
        {
            let asked: Vec<JobId> = rest.iter().copied().collect();
            for (id, context) in torrents.rule_script_contexts(&asked).await {
                rest.remove(&id);
                jobs.found.insert(id, context);
            }
        }
        if let Some(uploads) = &self.uploads
            && !rest.is_empty()
        {
            match uploads
                .posting
                .jobs_of(rest.iter().map(|id| id.0).collect())
                .await
            {
                Ok(rows) => jobs.found.extend(
                    rows.iter()
                        .map(|row| (JobId(row.id), EventContext::for_upload_rule(row))),
                ),
                Err(error) => {
                    tracing::warn!(%error, "the jobs of rules' scripts could not be looked up");
                    jobs.unread = rest;
                }
            }
        }
        jobs
    }

    // The instances of `runs` a rule may run now, in one read.
    async fn instances(&self, runs: &[ScriptRun]) -> Result<BTreeSet<String>, StateError> {
        let asked: BTreeSet<&str> = runs.iter().map(|run| &*run.instance_id).collect();
        let asked: Vec<String> = asked.into_iter().map(str::to_owned).collect();
        let db = self.db.clone();
        blocking(move || db.rule_script_instances(&asked)).await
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
    async fn run(&self, runs: Vec<ScriptRun>) -> Vec<ActionResult> {
        let jobs = self.0.jobs(&runs).await;
        let instances = match self.0.instances(&runs).await {
            Ok(instances) => Some(instances),
            Err(error) => {
                tracing::warn!(%error, "the scripts of rules could not be looked up");
                None
            }
        };
        runs.into_iter()
            .map(|run| {
                let id = queue_id(run.job);
                let Some(context) = jobs.found.get(&id).cloned() else {
                    return if jobs.unread.contains(&id) {
                        ActionResult::Failed
                    } else {
                        ActionResult::JobGone
                    };
                };
                match &instances {
                    Some(instances) if instances.contains(&*run.instance_id) => {}
                    Some(_) => return ActionResult::NotApplicable,
                    None => return ActionResult::Failed,
                }
                let inner = Arc::clone(&self.0);
                let taken = self.0.places.take(move |stopped| async move {
                    inner.run(context, run.rule, run.instance_id, stopped).await
                });
                match taken {
                    Taken::Accepted => ActionResult::Applied,
                    Taken::Full | Taken::Stopped => ActionResult::Failed,
                }
            })
            .collect()
    }
}
