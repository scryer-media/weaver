// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::post_processing::database::PostprocDatabase;
// Bounded, sequential execution of a job's post-processing instances.
//
// A job runs its scripts one after another, and each script takes a slot
// from the one pool every script weaver runs shares. The pool's queue is
// first come, first served, and a job between two of its scripts holds no
// slot another run could use.

use crate::post_processing::admission_persistence::JobsPersistenceInternalQueries;
use crate::post_processing::callbacks::PostProcessingCallbacksQueries;
use crate::post_processing::effects::{DirectiveRefused, PostProcessingEffectsQueries};
use crate::post_processing::events::PostProcessingEventsCancelEventScriptsQueries;
use crate::post_processing::instances::PostProcessingInstancesInternalQueries;
use crate::post_processing::instances::PostProcessingInstancesQueries;
use crate::post_processing::settings::PostProcessingSettingsInternalQueries;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::{Duration, Instant};
use weaver_server_history::history::event_kind::EventKind;
use weaver_server_history::history::timeline::HistoryTimelineQueries;

use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

use super::instances::ScriptInstance;
use super::listing::{self, ListingError};
use super::model::{
    PostProcessingResume, PostProcessingSummary, ScriptAdapter, ScriptEventLabel, ScriptResult,
    ScriptStatus, StartedScript, merge_post_processing_summary,
};
use super::offer::{ExecutionRefusal, ScriptOffer, launch_refusal};
use super::run_metrics::{self, RunKind};
use super::runner::{
    ExecutionDisposition, InterpreterConfig, JobExecutionContext, NzbgetScriptStatus, RunIdentity,
    ScriptExecutionRequest, execute_script_observed,
};
use weaver_server_db::persistence::StateError;

type CancellationRegistry = Arc<Mutex<HashMap<u64, watch::Sender<bool>>>>;

// Process-local post-processing counters.
//
// The run/attempt tables that used to answer the `/metrics` scrape are gone,
// so the same series are served from the executor itself — the same shape as
// the duplicate-admission counters elsewhere in this crate. Gauges are exact;
// counters reset with the process, which is what a Prometheus counter contract
// already expects.
mod counters {
    use super::AtomicU64;

    pub(super) static QUEUE_DEPTH: AtomicU64 = AtomicU64::new(0);
    pub(super) static ACTIVE: AtomicU64 = AtomicU64::new(0);
    pub(super) static SUCCEEDED: AtomicU64 = AtomicU64::new(0);
    pub(super) static FAILED: AtomicU64 = AtomicU64::new(0);
    pub(super) static SKIPPED: AtomicU64 = AtomicU64::new(0);
    pub(super) static TIMED_OUT: AtomicU64 = AtomicU64::new(0);
    pub(super) static CANCELLED: AtomicU64 = AtomicU64::new(0);
    pub(super) static INTERRUPTED: AtomicU64 = AtomicU64::new(0);
    pub(super) static TRUNCATED: AtomicU64 = AtomicU64::new(0);
}

#[derive(Debug, Clone, Default, Eq, PartialEq)]
pub struct PostProcessingMetricsSnapshot {
    pub queue_depth: u64,
    pub active_attempts: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub skipped: u64,
    pub timed_out: u64,
    pub cancelled: u64,
    pub interrupted: u64,
    pub truncated: u64,
}

pub fn metrics_snapshot() -> PostProcessingMetricsSnapshot {
    let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
    PostProcessingMetricsSnapshot {
        queue_depth: load(&counters::QUEUE_DEPTH),
        active_attempts: load(&counters::ACTIVE),
        succeeded: load(&counters::SUCCEEDED),
        failed: load(&counters::FAILED),
        skipped: load(&counters::SKIPPED),
        timed_out: load(&counters::TIMED_OUT),
        cancelled: load(&counters::CANCELLED),
        interrupted: load(&counters::INTERRUPTED),
        truncated: load(&counters::TRUNCATED),
    }
}

// Both a waited run and a background run end here; the per-script duration
// and run count are recorded with the rest.
fn record_script_metrics(result: &ScriptResult, started: bool) {
    super::run_metrics::record_finished(result, started);
    let counter = match result.status {
        ScriptStatus::Succeeded => &counters::SUCCEEDED,
        ScriptStatus::Skipped => &counters::SKIPPED,
        ScriptStatus::Warning | ScriptStatus::Failed => &counters::FAILED,
        ScriptStatus::TimedOut => &counters::TIMED_OUT,
        ScriptStatus::Cancelled => &counters::CANCELLED,
        ScriptStatus::Interrupted => &counters::INTERRUPTED,
    };
    counter.fetch_add(1, Ordering::Relaxed);
    if result.output_truncated {
        counters::TRUNCATED.fetch_add(1, Ordering::Relaxed);
    }
}

// Guard that keeps a gauge honest across every early return.
struct GaugeGuard(&'static AtomicU64);

impl GaugeGuard {
    fn enter(gauge: &'static AtomicU64) -> Self {
        gauge.fetch_add(1, Ordering::Relaxed);
        Self(gauge)
    }
}

impl Drop for GaugeGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PostProcessingExecutorError {
    #[error("post-processing persistence failed: {0}")]
    State(#[from] StateError),
    #[error("post-processing executor was shut down")]
    Shutdown,
}

// Why a rerun was not taken on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RerunRefused {
    #[error("weaver is stopping, so post-processing cannot be run again")]
    Stopping,
}

// The reruns under way, and the one signal that ends them all.
struct Reruns {
    tasks: Mutex<JoinSet<()>>,
    stop: watch::Sender<bool>,
}

impl Reruns {
    // Held over the decision to take a rerun on, so none is taken on once
    // the stop has gathered them.
    fn tasks(&self) -> MutexGuard<'_, JoinSet<()>> {
        self.tasks.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn rerun_ended(ended: Result<(), tokio::task::JoinError>) {
    if let Err(error) = ended {
        tracing::error!(%error, "a post-processing rerun did not finish");
    }
}

// What the job's post-processing produced.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct JobPostProcessingReport {
    pub summary: PostProcessingSummary,
    pub results: Vec<ScriptResult>,
    // Why the pass started nothing, when scripts may not run.
    pub refused: Option<ExecutionRefusal>,
}

// The scripts root and the instances captured when a job enters
// post-processing. An instance's inputs are read when its turn comes.
#[derive(Clone)]
pub struct PostProcessingJobAdmission {
    scripts_directory: PathBuf,
    scripts: Vec<ScriptInstance>,
}

impl PostProcessingJobAdmission {
    pub fn has_enabled_entries(&self) -> bool {
        self.scripts.iter().any(|instance| instance.enabled)
    }
}

#[derive(Clone)]
pub struct PostProcessingExecutor<D: PostprocDatabase> {
    db: D,
    scripts_directory: Arc<RwLock<PathBuf>>,
    // Admission gate for the NZBGet facade's `pausepost`/`resumepost`, which is
    // the only reason a pause survives: it gates admission, never a running
    // script, exactly as the RPC has always behaved.
    paused: watch::Sender<bool>,
    cancellations: CancellationRegistry,
    reruns: Arc<Reruns>,
    // Test hook: integration tests point this at the built `weaver` binary,
    // because a test harness cannot serve as its own process supervisor.
    #[doc(hidden)]
    supervisor_executable: Option<PathBuf>,
}

// What became of one entry of a job's list.
enum Attempt {
    // The script ran. Its result and output are already kept.
    Ran(ScriptResult),
    // The script is not a post-processing script.

    // The script could not be started.
    NotStarted(ScriptResult),
}

struct CancellationRegistration {
    job_id: u64,
    registry: CancellationRegistry,
    forwarder: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for CancellationRegistration {
    fn drop(&mut self) {
        self.registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.job_id);
        if let Some(forwarder) = self.forwarder.take() {
            forwarder.abort();
        }
    }
}

impl<D: PostprocDatabase> PostProcessingExecutor<D> {
    // How many scripts run at once is the concurrency setting, read each
    // time a script waits for its slot, so a change applies to the next run.
    pub fn new(db: D, scripts_directory: PathBuf) -> Self {
        let (paused, _) = watch::channel(false);
        Self {
            db,
            scripts_directory: Arc::new(RwLock::new(scripts_directory)),
            paused,
            cancellations: Arc::new(Mutex::new(HashMap::new())),
            reruns: Arc::new(Reruns {
                tasks: Mutex::default(),
                stop: watch::channel(false).0,
            }),
            supervisor_executable: None,
        }
    }

    #[doc(hidden)]
    pub fn with_supervisor_executable(mut self, executable: PathBuf) -> Self {
        self.supervisor_executable = Some(executable);
        self
    }

    pub fn pause(&self) {
        self.paused.send_replace(true);
    }

    pub fn resume(&self) {
        self.paused.send_replace(false);
    }

    pub fn is_paused(&self) -> bool {
        *self.paused.borrow()
    }

    // Future post-processing jobs use `directory`; jobs that already entered
    // execution retain their admission-time snapshot.
    pub fn set_script_directory(&self, directory: PathBuf) {
        *self
            .scripts_directory
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = directory;
    }

    // Snapshot the configured root for a post-processing admission.
    pub fn script_directory(&self) -> PathBuf {
        self.scripts_directory
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    // Signal every in-flight script for `job_id` to stop, the ones nothing
    // waits for included. Returns whether a pass was there to stop.
    pub fn has_cancellable_job(&self, job_id: u64) -> bool {
        self.cancellations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(&job_id)
    }

    pub fn cancel_job(&self, job_id: u64) -> bool {
        self.db.cancel_background_scripts(job_id);
        let sender = self
            .cancellations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&job_id)
            .cloned();
        match sender {
            Some(sender) => {
                sender.send_replace(true);
                true
            }
            None => false,
        }
    }

    // Run a finished job's scripts again, owned by this executor, and do not
    // wait for them. The reruns that have ended are let go of here, so no
    // more are held than were ever under way at once.
    pub fn start_rerun(
        &self,
        job_id: u64,
        admission: PostProcessingJobAdmission,
        context: JobExecutionContext,
    ) -> Result<(), RerunRefused> {
        let mut tasks = self.reruns.tasks();
        while let Some(ended) = tasks.try_join_next() {
            rerun_ended(ended);
        }
        if *self.reruns.stop.borrow() {
            return Err(RerunRefused::Stopping);
        }
        let stop = self.reruns.stop.subscribe();
        let executor = self.clone();
        tasks.spawn(async move {
            if let Err(error) = executor
                .execute_admitted_job(job_id, admission, context, Some(stop.clone()), None)
                .await
            {
                tracing::error!(job_id, %error, "post-processing rerun failed");
            }
            // As cancelling the job does: the ones nothing waits for too.
            if *stop.borrow() {
                executor.db.cancel_background_scripts(job_id);
            }
        });
        Ok(())
    }

    // Cancel every rerun and wait until all have ended; none is taken on
    // after it. Dropped before then, it aborts the ones left. The passes of
    // jobs in the queue are the pipeline's: cancelled, one would end its job
    // as failed, where one cut off is resumed at the next start.
    pub async fn stop(&self) {
        let mut tasks = {
            let mut tasks = self.reruns.tasks();
            self.reruns.stop.send_replace(true);
            std::mem::take(&mut *tasks)
        };
        while let Some(ended) = tasks.join_next().await {
            rerun_ended(ended);
        }
    }

    // One statement marking jobs that were mid-post-processing when weaver stopped.
    pub fn recover_interrupted(&self) -> Result<u64, StateError> {
        let interrupted = self.db.recover_interrupted_post_processing()?;
        counters::INTERRUPTED.fetch_add(interrupted, Ordering::Relaxed);
        run_metrics::record_job_summaries(PostProcessingSummary::Interrupted, interrupted);
        Ok(interrupted)
    }

    // The instances a job in `category` should run, without executing
    // anything.
    pub fn resolve_job_scripts(
        &self,
        category: Option<&str>,
    ) -> Result<Vec<ScriptInstance>, StateError> {
        self.db
            .script_instances_for(&ScriptEventLabel::PostProcessing, category)
    }

    // Capture the root and the instances for a newly admitted job.
    pub fn admit_job_scripts(
        &self,
        category: Option<&str>,
    ) -> Result<Option<PostProcessingJobAdmission>, StateError> {
        Self::admit_job_scripts_from(&self.db, category)
    }

    // The same admission, read from `db` alone, so it can be taken off the
    // pipeline thread.
    pub fn admit_job_scripts_from<B: PostprocDatabase>(
        db: &B,
        category: Option<&str>,
    ) -> Result<Option<PostProcessingJobAdmission>, StateError> {
        let (settings, script_directory) = db.post_processing_script_admission()?;
        if !may_run(db, &settings) {
            return Ok(None);
        }
        Ok(Some(PostProcessingJobAdmission {
            scripts_directory: script_directory,
            scripts: db.script_instances_for(&ScriptEventLabel::PostProcessing, category)?,
        }))
    }

    pub fn execution_enabled(&self) -> Result<bool, StateError> {
        Ok(may_run(&self.db, &self.db.post_processing_settings()?))
    }

    // Run `scripts` for one job, sequentially, each on its own slot from the
    // shared script pool.
    pub async fn execute_job(
        &self,
        job_id: u64,
        scripts: Vec<ScriptInstance>,
        context: JobExecutionContext,
        cancellation: Option<watch::Receiver<bool>>,
        started: Option<oneshot::Sender<()>>,
    ) -> Result<JobPostProcessingReport, PostProcessingExecutorError> {
        self.execute_job_at_script_directory(
            self.script_directory(),
            job_id,
            scripts,
            context,
            cancellation,
            started,
        )
        .await
    }

    // Execute one already-admitted job from its immutable scripts-root snapshot.
    pub async fn execute_job_at_script_directory(
        &self,
        scripts_directory: PathBuf,
        job_id: u64,
        scripts: Vec<ScriptInstance>,
        context: JobExecutionContext,
        cancellation: Option<watch::Receiver<bool>>,
        started: Option<oneshot::Sender<()>>,
    ) -> Result<JobPostProcessingReport, PostProcessingExecutorError> {
        self.execute_admitted_job(
            job_id,
            PostProcessingJobAdmission {
                scripts_directory,
                scripts,
            },
            context,
            cancellation,
            started,
        )
        .await
    }

    // Execute one already-admitted job from its immutable configuration snapshot.
    pub async fn execute_admitted_job(
        &self,
        job_id: u64,
        admission: PostProcessingJobAdmission,
        context: JobExecutionContext,
        cancellation: Option<watch::Receiver<bool>>,
        started: Option<oneshot::Sender<()>>,
    ) -> Result<JobPostProcessingReport, PostProcessingExecutorError> {
        self.run_job(job_id, admission, context, cancellation, started, None)
            .await
            .inspect(|report| run_metrics::record_job_summary(report.summary))
    }

    // Finish a pass weaver stopped in the middle of. The entries that had
    // started never run again: one that finished keeps its result, and a
    // waited one that had not is reported as interrupted, because what it
    // did before it was cut off is unknown. The rest of the list runs in its
    // usual order, and the job ends with every result together.
    pub async fn resume_admitted_job(
        &self,
        job_id: u64,
        admission: PostProcessingJobAdmission,
        context: JobExecutionContext,
        cancellation: Option<watch::Receiver<bool>>,
        started: Option<oneshot::Sender<()>>,
        resume: PostProcessingResume,
    ) -> Result<JobPostProcessingReport, PostProcessingExecutorError> {
        self.run_job(
            job_id,
            admission,
            context,
            cancellation,
            started,
            Some(resume),
        )
        .await
        .inspect(|report| run_metrics::record_job_summary(report.summary))
    }

    async fn run_job(
        &self,
        job_id: u64,
        admission: PostProcessingJobAdmission,
        mut context: JobExecutionContext,
        cancellation: Option<watch::Receiver<bool>>,
        started: Option<oneshot::Sender<()>>,
        resume: Option<PostProcessingResume>,
    ) -> Result<JobPostProcessingReport, PostProcessingExecutorError> {
        let resumed = resume.is_some();
        let resume = resume.unwrap_or_default();
        let carried = resume.carried_results();
        if resumed {
            run_metrics::record_interrupted_recovered();
            // Only the rows this restart made: an interrupted row carried over
            // from an earlier restart was counted when it was made.
            for result in carried.iter().filter(|result| {
                result.status == ScriptStatus::Interrupted
                    && !resume
                        .results
                        .iter()
                        .any(|kept| kept.instance_id == result.instance_id)
            }) {
                run_metrics::record_interrupted(result);
            }
        }
        let carried_summary = carried
            .iter()
            .fold(PostProcessingSummary::NotRun, |summary, result| {
                merge_post_processing_summary(summary, result.status.summary())
            });
        // How a resumed pass ends when nothing more runs: with what it carried
        // over, recorded on the job as a finished pass is.
        let ended_early = |summary: PostProcessingSummary| -> Result<JobPostProcessingReport, PostProcessingExecutorError> {
            if carried.is_empty() {
                return Ok(JobPostProcessingReport {
                    summary,
                    results: vec![],
                    refused: None,
                });
            }
            let summary = merge_post_processing_summary(carried_summary, summary);
            self.db
                .save_job_post_processing_results(job_id, summary, &carried)?;
            Ok(JobPostProcessingReport {
                summary,
                results: carried.clone(),
                refused: None,
            })
        };

        let settings = self.db.post_processing_settings()?;
        if let Some(refusal) = launch_refusal(&self.db, &settings) {
            tracing::info!(job_id, reason = %refusal, "post-processing did not run");
            run_metrics::record_refusal(RunKind::PostProcessing);
            match refusal {
                // A setting stopped it, which the job's timeline says.
                ExecutionRefusal::StrictSecurity | ExecutionRefusal::Disabled => {
                    self.record_job_event(
                        job_id,
                        EventKind::PostProcessingScript,
                        &refusal.to_string(),
                    );
                }
                ExecutionRefusal::NotOfferedOnPlatform => {}
            }
            return Ok(JobPostProcessingReport {
                refused: Some(refusal),
                ..ended_early(PostProcessingSummary::NotRun)?
            });
        }
        let entries = admission
            .scripts
            .iter()
            .filter(|instance| instance.enabled)
            .filter(|instance| !resume.started.iter().any(|entry| entry.id == instance.id))
            .cloned()
            .collect::<Vec<_>>();
        if entries.is_empty() {
            return ended_early(PostProcessingSummary::NotRun);
        }

        let (cancel_tx, mut cancel_rx) = watch::channel(false);
        self.cancellations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(job_id, cancel_tx.clone());
        let forwarder = cancellation.map(|mut external| {
            tokio::spawn(async move {
                loop {
                    if *external.borrow() {
                        cancel_tx.send_replace(true);
                        break;
                    }
                    if external.changed().await.is_err() {
                        break;
                    }
                }
            })
        });
        let _registration = CancellationRegistration {
            job_id,
            registry: Arc::clone(&self.cancellations),
            forwarder,
        };

        {
            let _queued = GaugeGuard::enter(&counters::QUEUE_DEPTH);
            let mut pause_rx = self.paused.subscribe();
            while *pause_rx.borrow() {
                tokio::select! {
                    changed = pause_rx.changed() => {
                        changed.map_err(|_| PostProcessingExecutorError::Shutdown)?;
                    }
                    _ = cancel_rx.changed() => {
                        return ended_early(PostProcessingSummary::Cancelled);
                    }
                }
            }
        }
        // The job counts as started once its first waited-for script has a
        // turn. A list with nothing to wait for takes no turn at all: it only
        // starts its scripts and moves on.
        let mut first_turn = if entries.iter().any(|entry| entry.blocking) {
            let Some(turn) = self.script_turn(&mut cancel_rx).await? else {
                return ended_early(PostProcessingSummary::Cancelled);
            };
            Some(turn)
        } else {
            None
        };
        if *cancel_rx.borrow() {
            return ended_early(PostProcessingSummary::Cancelled);
        }
        // Durable marker before the first script: if weaver dies now, the
        // startup scan finds the job, and the restart runs what had not
        // started.
        let resume = PostProcessingResume {
            started: resume.started,
            results: carried.clone(),
        };
        self.db.mark_job_post_processing_resumed(job_id, &resume)?;
        let started_log = StartedLog::new(job_id, resume.started);
        if let Some(started) = started {
            let _ = started.send(());
        }

        let interpreters = self.db.script_runtime().interpreters(&settings);
        let termination_grace = Duration::from_secs(settings.termination_grace_seconds.max(1));

        let run_started = Instant::now();
        tracing::info!(
            job_id,
            script_count = entries.len(),
            "starting post-processing for job"
        );

        let mut summary =
            merge_post_processing_summary(PostProcessingSummary::Succeeded, carried_summary);
        let mut results = Vec::with_capacity(carried.len() + entries.len());
        for result in &carried {
            context.compatibility.previous_script_status =
                previous_script_status(context.compatibility.previous_script_status, result);
        }
        results.extend(carried);
        for entry in &entries {
            if *cancel_rx.borrow() {
                summary = merge_post_processing_summary(summary, PostProcessingSummary::Cancelled);
                break;
            }
            if !entry.blocking {
                self.start_background(
                    &admission,
                    entry,
                    &context,
                    &interpreters,
                    termination_grace,
                    started_log.clone(),
                );
                continue;
            }
            // The turn is the script's, not the job's: it is given back when
            // the script ends, and the next one waits for its own.
            let turn = match first_turn.take() {
                Some(turn) => turn,
                None => match self.script_turn(&mut cancel_rx).await? {
                    Some(turn) => turn,
                    None => {
                        summary = merge_post_processing_summary(
                            summary,
                            PostProcessingSummary::Cancelled,
                        );
                        break;
                    }
                },
            };
            // Written before the script starts, so a restart never runs it
            // a second time.
            started_log.record(&self.db, entry, true)?;
            let attempt = {
                let _turn = turn;
                let _active = GaugeGuard::enter(&counters::ACTIVE);
                let _running = run_metrics::RunningGuard::enter(RunKind::PostProcessing);
                self.attempt(
                    &admission,
                    entry,
                    &mut context,
                    &interpreters,
                    termination_grace,
                    Some(cancel_rx.clone()),
                    false,
                )
                .await
            };
            let (result, started) = match attempt {
                Attempt::Ran(result) => (result, true),
                // Kept in the list of the job's runs beside the ones that
                // ran, under the same limits.
                Attempt::NotStarted(result) => (self.keep_unstarted(job_id, result).await, false),
            };
            record_script_metrics(&result, started);
            context.compatibility.previous_script_status =
                previous_script_status(context.compatibility.previous_script_status, &result);
            self.publish_script_events(job_id, &result);
            summary = merge_post_processing_summary(summary, result.status.summary());
            let cancelled = result.status == ScriptStatus::Cancelled;
            results.push(result);
            // A result written now survives a restart; one lost here only
            // leaves the script reported as interrupted, never run again.
            if let Err(error) = self.db.save_job_post_processing_progress(job_id, &results) {
                tracing::warn!(job_id, %error, "could not record a finished script before the pass ended");
            }
            if cancelled {
                break;
            }
        }

        if results.is_empty() {
            summary = PostProcessingSummary::NotRun;
        }
        self.db
            .save_job_post_processing_results(job_id, summary, &results)?;
        if resumed {
            tracing::info!(
                job_id,
                "resumed post-processing ran the scripts that had not started"
            );
        }
        tracing::info!(
            job_id,
            summary = summary.as_str(),
            duration_ms = run_started.elapsed().as_millis() as u64,
            "post-processing for job finished"
        );
        Ok(JobPostProcessingReport {
            summary,
            results,
            refused: None,
        })
    }

    // A slot in the shared script pool, or `None` when the job was
    // cancelled while it waited for one.
    async fn script_turn(
        &self,
        cancel_rx: &mut watch::Receiver<bool>,
    ) -> Result<Option<super::events::ScriptSlot>, PostProcessingExecutorError> {
        let _queued = GaugeGuard::enter(&counters::QUEUE_DEPTH);
        let _waiting = run_metrics::WaitingGuard::enter(RunKind::PostProcessing);
        Ok(super::events::script_slot(&self.db, cancel_rx).await?)
    }

    // Start an entry nothing waits for. It runs against the job as it stands
    // when its turn comes, and what it returns has no part in how the job's
    // post-processing ends.
    fn start_background(
        &self,
        admission: &PostProcessingJobAdmission,
        entry: &ScriptInstance,
        context: &JobExecutionContext,
        interpreters: &InterpreterConfig,
        termination_grace: Duration,
        started_log: StartedLog,
    ) {
        let registration = super::events::BackgroundRun::register(&self.db, Some(context.job_id));
        let executor = self.clone();
        let admission = admission.clone();
        let entry = entry.clone();
        let mut context = context.clone();
        let interpreters = interpreters.clone();
        tokio::spawn(async move {
            let Some((_turn, cancellation)) =
                run_metrics::waiting(RunKind::Background, registration.turn()).await
            else {
                return;
            };
            let job_id = context.job_id;
            if let Err(error) = started_log.record(&executor.db, &entry, false) {
                tracing::warn!(job_id, %error, "could not record that a background script started");
            }
            let attempt = {
                let _active = GaugeGuard::enter(&counters::ACTIVE);
                let _running = run_metrics::RunningGuard::enter(RunKind::Background);
                executor
                    .attempt(
                        &admission,
                        &entry,
                        &mut context,
                        &interpreters,
                        termination_grace,
                        Some(cancellation),
                        true,
                    )
                    .await
            };
            let (result, started) = match attempt {
                Attempt::Ran(result) => (result, true),
                // The pass is over by the time this is known, so the list of
                // the job's runs is the only place left to say so.
                Attempt::NotStarted(result) => {
                    (executor.keep_unstarted(job_id, result).await, false)
                }
            };
            record_script_metrics(&result, started);
            executor.publish_script_events(job_id, &result);
        });
    }

    async fn keep_unstarted(&self, job_id: u64, result: ScriptResult) -> ScriptResult {
        let limits = match self.db.post_processing_settings() {
            Ok(settings) => settings.event_scripts,
            Err(error) => {
                tracing::warn!(job_id, %error, "could not record a script that did not start");
                return result;
            }
        };
        match super::output::retain_result(self.db.clone(), Some(job_id), result.clone(), limits)
            .await
        {
            Ok(result) => result,
            Err(error) => {
                tracing::warn!(job_id, %error, "could not record a script that did not start");
                result
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn attempt(
        &self,
        admission: &PostProcessingJobAdmission,
        entry: &ScriptInstance,
        context: &mut JobExecutionContext,
        interpreters: &InterpreterConfig,
        termination_grace: Duration,
        cancellation: Option<watch::Receiver<bool>>,
        background: bool,
    ) -> Attempt {
        let started = Instant::now();
        let not_started = |mut result: ScriptResult| {
            result.background = background;
            Attempt::NotStarted(result)
        };
        let script = match listing::resolve_script(&admission.scripts_directory, &entry.script) {
            Ok(script) => script,
            Err(error) => {
                return not_started(unavailable_result(entry, started, &error));
            }
        };
        let adapter = script.manifest.adapter();
        // What the instance holds is what the script is given: nothing is
        // checked against the script's own declarations.
        let options = match self.db.script_instance_run_inputs(&entry.id) {
            Ok(Some(options)) => options,
            Ok(None) => {
                return not_started(failed_result(
                    entry,
                    adapter,
                    started,
                    "the script job no longer exists".to_string(),
                ));
            }
            Err(error) => {
                return not_started(failed_result(entry, adapter, started, error.to_string()));
            }
        };
        let mut identity = match RunIdentity::of(entry) {
            Ok(identity) => identity,
            Err(error) => {
                return not_started(failed_result(entry, adapter, started, error.to_string()));
            }
        };
        let settings = match self.db.post_processing_settings() {
            Ok(settings) => settings,
            Err(error) => {
                return not_started(failed_result(entry, adapter, started, error.to_string()));
            }
        };
        if let Err(error) = self
            .db
            .refresh_script_job_inputs(context.job_id, &mut context.compatibility)
        {
            return not_started(failed_result(entry, adapter, started, error.to_string()));
        }
        if let Err(error) = self
            .db
            .job_script_effects(context.job_id)
            .map(|effects| effects.apply_to_context(context))
        {
            return not_started(failed_result(entry, adapter, started, error.to_string()));
        }
        let db = self.db.clone();
        let (settings, confinement) = match tokio::task::spawn_blocking(move || {
            db.confinement_policy(&settings)
                .map(|policy| (settings, policy))
        })
        .await
        .unwrap_or_else(|error| Err(StateError::TaskEnded(error)))
        {
            Ok(read) => read,
            Err(error) => {
                return not_started(failed_result(entry, adapter, started, error.to_string()));
            }
        };
        let timeout = entry.time_limit(&settings);
        // The run is live, and its token good, until this is dropped when the
        // attempt is over.
        let mut requests = self.db.open_script_run(
            &mut identity,
            Some(context.job_id),
            &ScriptEventLabel::PostProcessing,
            Some(timeout),
            false,
        );
        let request = ScriptExecutionRequest {
            manifest: script.manifest,
            root: script.root,
            options,
            context: context.clone(),
            identity,
            timeout: Some(timeout),
            termination_grace,
            interpreters: interpreters.clone(),
            confinement,
            supervisor_executable: self.supervisor_executable.clone(),
        };
        let (sender, receiver) = tokio::sync::mpsc::channel(64);
        let (execution, ()) = tokio::join!(
            execute_script_observed(request, cancellation, Some(sender)),
            self.consume_script_events(context, receiver, &mut requests),
        );
        match execution {
            Ok(mut result) => {
                requests.settle(&mut result);
                drop(requests);
                let record = ScriptResult {
                    script: entry.script.clone(),
                    instance_id: Some(entry.id.clone()),
                    instance_name: Some(entry.name.clone()),
                    event: Default::default(),
                    output_id: None,
                    background,
                    adapter,
                    status: match result.disposition {
                        ExecutionDisposition::Succeeded => ScriptStatus::Succeeded,
                        ExecutionDisposition::Skipped => ScriptStatus::Skipped,
                        ExecutionDisposition::Failed => ScriptStatus::Failed,
                        ExecutionDisposition::TimedOut => ScriptStatus::TimedOut,
                        ExecutionDisposition::Cancelled => ScriptStatus::Cancelled,
                    },
                    exit_code: result.exit_code,
                    duration_ms: started.elapsed().as_millis() as u64,
                    output_tail: super::output::excerpt(&result.output),
                    output_truncated: result.output_truncated,
                    error_message: result.error_message,
                    finished_at_epoch_ms: now_epoch_ms(),
                    confinement: result.confinement,
                };
                Attempt::Ran(
                    match super::output::retain_output(
                        self.db.clone(),
                        Some(context.job_id),
                        record.clone(),
                        result.output,
                        result.output_bytes,
                        settings.event_scripts,
                    )
                    .await
                    {
                        Ok(record) => record,
                        Err(error) => {
                            tracing::warn!(job_id = context.job_id, %error, "could not retain script output");
                            record
                        }
                    },
                )
            }
            Err(error) => not_started(ScriptResult {
                confinement: error.confinement(),
                ..failed_result(entry, adapter, started, error.to_string())
            }),
        }
    }

    fn publish_script_events(&self, job_id: u64, result: &ScriptResult) {
        let mut message = format!(
            "{} {}",
            result.script.as_str(),
            result.status.as_str().to_ascii_uppercase()
        );
        if let Some(code) = result.exit_code {
            message.push_str(&format!(" (exit {code})"));
        }
        message.push_str(&format!(" in {}ms", result.duration_ms));
        if let Some(error) = result.error_message.as_deref() {
            message.push_str(&format!(": {error}"));
        }
        self.record_job_event(job_id, EventKind::PostProcessingScript, &message);
    }

    // Take what the script prints and what it asks for through the API until
    // it has ended. Both are applied here, one at a time.
    async fn consume_script_events(
        &self,
        context: &mut JobExecutionContext,
        mut receiver: tokio::sync::mpsc::Receiver<super::directives::ScriptOutputEvent>,
        requests: &mut super::callbacks::RunRequests,
    ) {
        use super::callbacks::{RequestRefused, RunAction, RunRequest};
        use super::directives::{ScriptLogLevel, ScriptOutputEvent};
        let mut buffer = String::new();
        let mut severity = ScriptLogLevel::Debug;
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interval.tick().await;
        loop {
            tokio::select! {
                event = receiver.recv() => match event {
                    Some(ScriptOutputEvent::Directive(directive)) => {
                        if let Err(error) = self.apply_to_job(context, directive).await {
                            severity = severity.max(ScriptLogLevel::Warning);
                            super::events::append_log(&mut buffer, &format!("Invalid command: {error}"));
                        }
                    }
                    Some(ScriptOutputEvent::Log { level, text }) => {
                        severity = severity.max(level);
                        super::events::append_log(&mut buffer, &format!("{level:?}: {text}"));
                    }
                    None => break,
                },
                request = requests.next() => {
                    let RunRequest { action, reply } = request;
                    let outcome = match action {
                        RunAction::Command(directive) => self.apply_to_job(context, directive).await.map_err(RequestRefused::from),
                        RunAction::Log { level, text } => requests.log(&text).map(|text| {
                            severity = severity.max(level);
                            super::events::append_log(&mut buffer, &format!("{level:?}: {text}"));
                        }),
                        RunAction::Fail(reason) => requests.fail(&reason),
                    };
                    // The script may have stopped waiting for the answer.
                    let _ = reply.send(outcome);
                }
                _ = interval.tick(), if !buffer.is_empty() => {
                    super::events::record_log_batch(&self.db, context.job_id, std::mem::take(&mut buffer), severity).await;
                    severity = ScriptLogLevel::Debug;
                }
            }
        }
        // The script has ended: what is left goes now, not at the next tick.
        if !buffer.is_empty() {
            super::events::record_log_batch(&self.db, context.job_id, buffer, severity).await;
        }
    }

    // Apply one command to the download. The context is left as it was when
    // the command is refused.
    async fn apply_to_job(
        &self,
        context: &mut JobExecutionContext,
        directive: super::directives::Directive,
    ) -> Result<(), DirectiveRefused> {
        let db = self.db.clone();
        let mut next_context = context.clone();
        *context = tokio::task::spawn_blocking(move || {
            super::effects::apply_job_directive(&db, &mut next_context, directive)?;
            Ok::<_, DirectiveRefused>(next_context)
        })
        .await??;
        Ok(())
    }

    fn record_job_event(&self, job_id: u64, kind: EventKind, message: &str) {
        if let Err(error) = self
            .db
            .insert_job_event(job_id, now_epoch_ms(), kind, message, None)
        {
            tracing::warn!(job_id, error = %error, "could not append a post-processing job event");
        }
    }
}

// Why execution is refused, or `None` when it may proceed.
// How the next script sees the ones before it, in NZBGet's terms: a failure
// anywhere stays a failure, and a script that never ran or exited 95 (NONE)
// changes nothing.
pub fn previous_script_status(
    previous: NzbgetScriptStatus,
    result: &ScriptResult,
) -> NzbgetScriptStatus {
    match result.status {
        ScriptStatus::Skipped => previous,
        ScriptStatus::Succeeded => {
            if previous == NzbgetScriptStatus::Failure {
                NzbgetScriptStatus::Failure
            } else {
                NzbgetScriptStatus::Success
            }
        }
        ScriptStatus::Warning
        | ScriptStatus::Failed
        | ScriptStatus::TimedOut
        | ScriptStatus::Cancelled
        | ScriptStatus::Interrupted => NzbgetScriptStatus::Failure,
    }
}

// The entries of one job's pass that have started, kept on the job row.
// Waited and background entries add to it from different tasks, so each
// write holds the lock and stores the whole list.
#[derive(Clone)]
struct StartedLog {
    job_id: u64,
    started: Arc<Mutex<Vec<StartedScript>>>,
}

impl StartedLog {
    fn new(job_id: u64, started: Vec<StartedScript>) -> Self {
        Self {
            job_id,
            started: Arc::new(Mutex::new(started)),
        }
    }

    fn record<D: PostprocDatabase>(
        &self,
        db: &D,
        entry: &ScriptInstance,
        waited: bool,
    ) -> Result<(), StateError> {
        let mut started = self
            .started
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        started.push(StartedScript {
            id: entry.id.clone(),
            name: entry.name.clone(),
            script: entry.script.clone(),
            waited,
        });
        db.record_job_scripts_started(self.job_id, &started)
    }
}

// Whether a job's scripts are worth admitting: scripts are offered and turned
// on. Strict security is left to the run, which says so on the job.
fn may_run<D: PostprocDatabase>(db: &D, settings: &super::model::PostProcessingSettings) -> bool {
    match db.script_runtime().offer() {
        ScriptOffer::Offered => settings.execution_enabled,
        ScriptOffer::NotOfferedOnPlatform => false,
    }
}

pub fn strict_security_enabled() -> bool {
    weaver_server_base::security::parse_bool_env(
        weaver_server_base::security::ENV_STRICT_SECURITY,
        false,
    )
    .unwrap_or(false)
}

fn unavailable_result(
    entry: &ScriptInstance,
    started: Instant,
    error: &ListingError,
) -> ScriptResult {
    // A renamed or edited script must not fail the job: the operator sees a
    // warning and an event, which is what both oracles do with a missing script.
    ScriptResult {
        script: entry.script.clone(),
        instance_id: Some(entry.id.clone()),
        instance_name: Some(entry.name.clone()),
        event: Default::default(),
        adapter: ScriptAdapter::Sabnzbd,
        output_id: None,
        background: false,
        status: ScriptStatus::Warning,
        exit_code: None,
        duration_ms: started.elapsed().as_millis() as u64,
        output_tail: String::new(),
        output_truncated: false,
        error_message: Some(error.to_string()),
        finished_at_epoch_ms: now_epoch_ms(),
        confinement: Default::default(),
    }
}

fn failed_result(
    entry: &ScriptInstance,
    adapter: ScriptAdapter,
    started: Instant,
    message: String,
) -> ScriptResult {
    ScriptResult {
        script: entry.script.clone(),
        instance_id: Some(entry.id.clone()),
        instance_name: Some(entry.name.clone()),
        event: Default::default(),
        adapter,
        status: ScriptStatus::Failed,
        output_id: None,
        background: false,
        exit_code: None,
        duration_ms: started.elapsed().as_millis() as u64,
        output_tail: String::new(),
        output_truncated: false,
        error_message: Some(message),
        finished_at_epoch_ms: now_epoch_ms(),
        confinement: Default::default(),
    }
}

fn now_epoch_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}
