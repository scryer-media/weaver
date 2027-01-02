// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The scripts rules run: checked and answered for at once, then run apart
// from the pass that asked for them.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::{oneshot, watch};
use weaver_server_composition::post_processing::events::EventContext;
use weaver_server_composition::post_processing::instances::PostProcessingInstancesQueries;
use weaver_server_composition::post_processing::rule::{RuleRun, run_rule_instance};
use weaver_server_composition::{Database, StateError};
use weaver_server_jobs::jobs::JobId;
use weaver_server_pipeline::SharedPipelineState;
use weaver_server_rules_store::{
    ActionResult, Candidate, JobId as RuleJobId, RuleId, RulesStore, RulesStoreError, ScriptRun,
};
use weaver_server_settings::settings::model::SharedConfig;
use weaver_server_torrents::torrents::service::TorrentService;

use crate::places::{MAX_TAKEN, Places, Taken};
use crate::{RuleScripts, Uploads, queue_id};

/// Runs the operator's scripts for rules, a few at a time.
///
/// A run is answered for when it is accepted, not when its script ends, so
/// `Applied` in a rule's action log says that the run was started. How the
/// script ended is in the record of script runs, as for any other trigger.
///
/// An accepted run is stored before it is answered for, and until its script
/// begins, so one still waiting when the server ends is made by the next one.
/// The matches it comes of are recorded as acted on in the same write, so no
/// rule asks for it again.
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
    // The runs taken on whose scripts have not begun.
    waiting: Mutex<BTreeSet<ScriptRun>>,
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
            waiting: Mutex::default(),
        }))
    }

    /// Takes on the runs an earlier server accepted and did not begin, in the
    /// order it accepted them. Those whose job or script is gone are dropped.
    /// Called once the jobs a restart found are in the queue, and before any
    /// other run is asked for.
    pub async fn recover(&self) {
        let rules = self.0.rules.clone();
        let held = blocking(move || rules.script_runs(MAX_TAKEN).map_err(fault)).await;
        let runs = match held {
            Ok(runs) => runs,
            Err(error) => {
                tracing::error!(%error, "the scripts rules had waiting could not be read");
                return;
            }
        };
        if runs.is_empty() {
            return;
        }
        let admissions = self.0.admit(&runs).await;
        let mut dropped = Vec::new();
        for (run, admission) in runs.into_iter().zip(admissions) {
            match admission {
                // Stored already. Its task is gone only if the scripts were
                // stopped meanwhile, and then the run stays stored.
                Admission::Taken(begin) => {
                    let _ = begin.send(());
                }
                Admission::Waiting => {}
                Admission::JobGone | Admission::NotPermitted => {
                    tracing::info!(
                        rule = run.rule.0,
                        job = run.job.0,
                        instance = &*run.instance_id,
                        "a script was not run: its job or the script was gone after a restart"
                    );
                    dropped.push(run);
                }
                Admission::Failed => tracing::warn!(
                    rule = run.rule.0,
                    job = run.job.0,
                    instance = &*run.instance_id,
                    "a rule's script waits for the next start"
                ),
            }
        }
        if let Err(error) = self.0.forget(dropped).await {
            tracing::warn!(%error, "the scripts rules no longer have waiting could not be removed");
        }
    }

    /// Cancels the scripts that run, leaves the runs that wait to the next
    /// start, and returns once all have ended. No run is accepted after it.
    pub async fn stop(&self) {
        self.0.places.stop().await;
    }
}

// Whether a run was taken on.
enum Admission {
    // It begins once told to, and is given up when this is dropped instead.
    Taken(oneshot::Sender<()>),
    // The same run, asked for by an earlier call, waits already and will do
    // for both. One call never holds a run twice: of a turn's rules, one
    // decides on a script for a job.
    Waiting,
    JobGone,
    NotPermitted,
    // What it needs could not be read, as many wait as may, or the scripts are
    // stopped.
    Failed,
}

// A run among those waiting, until this is dropped.
struct Wait {
    inner: Arc<Inner>,
    run: ScriptRun,
}

impl Drop for Wait {
    fn drop(&mut self) {
        self.inner.waiting().remove(&self.run);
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

    fn waiting(&self) -> MutexGuard<'_, BTreeSet<ScriptRun>> {
        self.waiting.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Whether each of `runs` is taken on.
    async fn admit(self: &Arc<Self>, runs: &[ScriptRun]) -> Vec<Admission> {
        let jobs = self.jobs(runs).await;
        let instances = match self.instances(runs).await {
            Ok(instances) => Some(instances),
            Err(error) => {
                tracing::warn!(%error, "the scripts of rules could not be looked up");
                None
            }
        };
        runs.iter()
            .map(|run| {
                let id = queue_id(run.job);
                let Some(context) = jobs.found.get(&id) else {
                    return if jobs.unread.contains(&id) {
                        Admission::Failed
                    } else {
                        Admission::JobGone
                    };
                };
                match &instances {
                    Some(instances) if instances.contains(&*run.instance_id) => {}
                    Some(_) => return Admission::NotPermitted,
                    None => return Admission::Failed,
                }
                self.take(run.clone(), context.clone())
            })
            .collect()
    }

    fn take(self: &Arc<Self>, run: ScriptRun, context: EventContext) -> Admission {
        if !self.waiting().insert(run.clone()) {
            return Admission::Waiting;
        }
        let wait = Wait {
            inner: Arc::clone(self),
            run,
        };
        let (begin, begun) = oneshot::channel();
        let taken = self.places.take(move |stopped| async move {
            // It is dropped when the run could not be stored.
            if begun.await.is_ok() {
                let inner = Arc::clone(&wait.inner);
                inner.turn(wait, context, stopped).await;
            }
        });
        match taken {
            Taken::Accepted => Admission::Taken(begin),
            Taken::Full | Taken::Stopped => Admission::Failed,
        }
    }

    // Stores `runs` and the matches `acted` in one write, those of a rule that
    // is gone or was changed left out. The rules whose runs are stored.
    async fn keep(
        &self,
        runs: Vec<ScriptRun>,
        acted: Vec<Candidate>,
    ) -> Result<BTreeSet<RuleId>, StateError> {
        let rules = self.rules.clone();
        blocking(move || rules.take_script_runs(&runs, &acted).map_err(fault)).await
    }

    async fn forget(&self, runs: Vec<ScriptRun>) -> Result<(), StateError> {
        let rules = self.rules.clone();
        blocking(move || rules.remove_script_runs(&runs).map_err(fault)).await
    }

    // None when the rule was deleted meanwhile.
    async fn rule_name(&self, rule: RuleId) -> Result<Option<String>, StateError> {
        let rules = self.rules.clone();
        blocking(move || match rules.rule(rule) {
            Ok(row) => Ok(Some(row.name)),
            Err(RulesStoreError::NotFound) => Ok(None),
            Err(error) => Err(fault(error)),
        })
        .await
    }

    // Runs the script of a run whose turn came. The run is stored until then
    // and no longer, so a script that began is not begun again by a restart.
    async fn turn(&self, wait: Wait, job: EventContext, stopped: watch::Receiver<bool>) {
        if *stopped.borrow() {
            return;
        }
        let ScriptRun {
            rule, instance_id, ..
        } = wait.run.clone();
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
        if let Err(error) = self.forget(vec![wait.run.clone()]).await {
            tracing::warn!(rule = rule.0, instance = &*instance_id, %error, "a rule's script waits for the next start");
            return;
        }
        drop(wait);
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

fn fault(error: RulesStoreError) -> StateError {
    match error {
        RulesStoreError::State(error) => error,
        error => StateError::Database(weaver_server_composition::persistence::StoreFault::Rules(
            error.into(),
        )),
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
    async fn run(&self, runs: Vec<ScriptRun>, mut acted: Vec<Candidate>) -> Vec<ActionResult> {
        let admissions = self.0.admit(&runs).await;
        let taken: Vec<ScriptRun> = runs
            .iter()
            .zip(&admissions)
            .filter(|(_, admission)| matches!(admission, Admission::Taken(_)))
            .map(|(run, _)| run.clone())
            .collect();
        // A run that waits already does for these matches too.
        let held: BTreeSet<RuleJobId> = runs
            .iter()
            .zip(&admissions)
            .filter(|(_, admission)| matches!(admission, Admission::Taken(_) | Admission::Waiting))
            .map(|(run, _)| run.job)
            .collect();
        acted.retain(|row| held.contains(&row.job_id));
        let stored = if held.is_empty() {
            Ok(BTreeSet::new())
        } else {
            self.0.keep(taken, acted).await
        };
        if let Err(error) = &stored {
            tracing::warn!(%error, "the scripts of rules could not be stored");
        }
        runs.iter()
            .zip(admissions)
            .map(|(run, admission)| match admission {
                Admission::Taken(begin) => match &stored {
                    Ok(rules) if rules.contains(&run.rule) => {
                        // Its task is gone only if the scripts were stopped
                        // meanwhile, and then the run stays stored.
                        let _ = begin.send(());
                        ActionResult::Applied
                    }
                    Ok(_) => ActionResult::NotApplicable,
                    Err(_) => ActionResult::Failed,
                },
                Admission::Waiting => ActionResult::Applied,
                Admission::JobGone => ActionResult::JobGone,
                Admission::NotPermitted => ActionResult::NotApplicable,
                Admission::Failed => ActionResult::Failed,
            })
            .collect()
    }
}
