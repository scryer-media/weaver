// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::jobs::job_failure::JobFailure;
use crate::pipeline::graph::root::phase::RootPhase;
use crate::post_processing::effects::PostProcessingEffectsQueries;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::events::{EventContext, wait_for_event, wait_for_job_events};
use crate::post_processing::facts::{DeletionReason, JobFacts};
use crate::post_processing::handlers::RaisedEvent;
use crate::post_processing::instances::PostProcessingInstancesInternalQueries;
use crate::post_processing::instances::PostProcessingInstancesQueries;
use crate::post_processing::model::{DirectoryKind, PipelineOutcome, QueueEvent, ScriptEventLabel};
use crate::post_processing::runner::{CompatibilityFacts, JobExecutionContext};
use weaver_server_db::persistence::store_fault::WorkerFault;
use weaver_server_disk::store::Location;

// Each arrival script event raised, counted for the tests.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static ADDED_SCRIPT_RAISES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

// `at` as a script is told it: its path on this machine, or the text a
// share's location is written as.
pub(crate) fn told_path(at: &Location) -> PathBuf {
    at.local_path()
        .map_or_else(|| PathBuf::from(at.to_string()), Path::to_path_buf)
}

// What a script is told of a queue job, whoever holds the job.
struct ScriptJob<'a> {
    job_id: JobId,
    name: &'a str,
    category: Option<&'a str>,
    metadata: &'a [(String, String)],
    password: Option<&'a str>,
    total_bytes: u64,
    downloaded_bytes: u64,
    working_dir: &'a Location,
}

impl ScriptJob<'_> {
    // The server's own folders are left out, for the caller to put in.
    fn context(self) -> JobExecutionContext {
        JobExecutionContext {
            job_id: self.job_id.0,
            name: self.name.to_owned(),
            nzb_filename: format!("{}.nzb", self.name),
            category: self.category.map(str::to_owned),
            group: None,
            source_url: crate::post_processing::scan::source_url(self.metadata),
            working_directory: told_path(self.working_dir),
            final_directory: told_path(self.working_dir),
            pipeline_outcome: PipelineOutcome::Succeeded,
            par_status: 0,
            unpack_status: 0,
            compatibility: CompatibilityFacts {
                parameters: self.metadata.to_vec(),
                password: self.password.map(str::to_owned),
                total_bytes: self.total_bytes,
                downloaded_bytes: self.downloaded_bytes,
                directory_kind: DirectoryKind::of(self.working_dir),
                ..Default::default()
            },
        }
    }
}

impl SharedPipelineState {
    /// What a script is told of the queue's own job `job_id`, as its row
    /// states it now; the server's folders are left out. None when the queue
    /// has no such job. It never waits on the pipeline.
    pub fn script_job(&self, job_id: JobId) -> Option<JobExecutionContext> {
        self.read_queue(|queue| {
            let view = queue.row(job_id)?.view(&queue.globals);
            let job = view.job();
            let working_dir = Location::from_text(job.output_dir.as_deref()?);
            Some(
                ScriptJob {
                    job_id,
                    name: &job.name,
                    category: job.category.as_deref(),
                    metadata: &job.metadata,
                    password: job.password.as_deref(),
                    total_bytes: job.total_bytes,
                    downloaded_bytes: job.downloaded_bytes,
                    working_dir: &working_dir,
                }
                .context(),
            )
        })
    }
}

fn job_facts(job_id: JobId, spec: &crate::JobSpec, downloaded: u64) -> JobFacts {
    JobFacts {
        job_id: job_id.0,
        name: spec.name.clone(),
        category: spec.category.clone(),
        protocol: crate::jobs::Protocol::Nzb,
        size: spec.total_bytes,
        downloaded,
        tags: Vec::new(),
    }
}

impl Pipeline {
    pub(crate) fn queue_script_context(
        &self,
        job_id: JobId,
        event: QueueEvent,
    ) -> Option<EventContext> {
        let state = self.jobs.get(&job_id)?;
        Some(self.script_context_of(
            job_id,
            &state.spec,
            &state.working_dir,
            state.downloaded_bytes,
            event,
        ))
    }

    fn script_context_of(
        &self,
        job_id: JobId,
        spec: &crate::JobSpec,
        working_dir: &Location,
        downloaded_bytes: u64,
        event: QueueEvent,
    ) -> EventContext {
        let mut job = ScriptJob {
            job_id,
            name: &spec.name,
            category: spec.category.as_deref(),
            metadata: &spec.metadata,
            password: spec.password.as_deref(),
            total_bytes: spec.total_bytes,
            downloaded_bytes,
            working_dir,
        }
        .context();
        job.compatibility.intermediate_dir = Some(told_path(&self.intermediate_dir));
        job.compatibility.complete_dir = Some(told_path(&self.complete_dir));
        job.compatibility.data_dir = Some(self.script_data_dir.clone());
        EventContext::from_job(&job, event)
    }

    // `event` as the job raises it now, with what it says of the job.
    pub(crate) fn raised_event(&self, job_id: JobId, event: QueueEvent) -> Option<RaisedEvent> {
        let context = self.queue_script_context(job_id, event)?;
        let state = self.jobs.get(&job_id)?;
        let job = job_facts(job_id, &state.spec, state.downloaded_bytes);
        Some(RaisedEvent::of_job(context, job, None))
    }

    // `deleted` is why, for a deletion.
    pub(crate) fn raise_queue_script_event(
        &self,
        job_id: JobId,
        event: QueueEvent,
        deleted: Option<DeletionReason>,
    ) {
        if !self.jobs.contains_key(&job_id) || !self.db.queue_events_possible() {
            return;
        }
        if event == QueueEvent::FileDownloaded
            && self.jobs.get(&job_id).is_none_or(|state| {
                !matches!(
                    state.status,
                    JobStatus::Queued
                        | JobStatus::Downloading
                        | JobStatus::Checking
                        | JobStatus::Paused
                )
            })
        {
            return;
        }
        let Some(mut raised) = self.raised_event(job_id, event) else {
            return;
        };
        if let Some(reason) = deleted {
            raised = raised.deleted(reason);
        }
        drop(self.db.admit_queue_script_event(raised, false));
    }

    // Raise the event for a job's arrival, and keep the job from downloading
    // while a script job that blocks on it runs.
    //
    // The category lookup uses the dispatch cache. Only a blocking script
    // holds the job; a cold cache is resolved off the actor before releasing
    // a provisional hold. A script that could not run decides nothing.
    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(crate) fn raise_added_script_event(&mut self, job_id: JobId) {
        if !self.jobs.contains_key(&job_id) || !self.db.queue_events_possible() {
            return;
        }
        let Some(raised) = self.raised_event(job_id, QueueEvent::NzbAdded) else {
            return;
        };
        self.raise_added(job_id, raised);
    }

    // The arrival event for an add, raised as the add is taken in, whether
    // the job is installed or waits outside the queue window.
    pub(crate) fn raise_added_script_event_for_add(
        &mut self,
        job_id: JobId,
        add: &crate::pipeline::queue::PreparedAdd,
    ) {
        if !self.db.queue_events_possible() {
            return;
        }
        let context =
            self.script_context_of(job_id, &add.spec, &add.working_dir, 0, QueueEvent::NzbAdded);
        let job = job_facts(job_id, &add.spec, 0);
        self.raise_added(job_id, RaisedEvent::of_job(context, job, None));
    }

    // NZB_ADDED and JOB_ADDED each hold the job while a script of theirs
    // that blocks runs.
    fn raise_added(&mut self, job_id: JobId, raised: RaisedEvent) {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        ADDED_SCRIPT_RAISES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let events = [
            raised.context.event.clone(),
            ScriptEventLabel::Queue(QueueEvent::JobAdded),
        ];
        let category = raised.context.category.clone();
        let cached_blocks = events
            .iter()
            .map(|event| {
                self.db
                    .cached_script_instances_for(event, category.as_deref())
                    .map(|instances| instances.iter().any(|instance| instance.blocking))
            })
            .try_fold(false, |blocks, event| Some(blocks || event?));
        let (own, generic) = self.db.admit_queue_script_events(raised, false);
        if cached_blocks == Some(false) || !self.db.queue_scripts_possible() {
            return;
        }
        self.added_script_holds.insert(job_id);
        let db = self.db.clone();
        let sender = self.terminal_post_processing_done_tx.clone();
        tokio::spawn(async move {
            let result = async {
                let blocks = if let Some(blocks) = cached_blocks {
                    blocks
                } else {
                    let lookup = db.clone();
                    tokio::task::spawn_blocking(move || {
                        events.iter().try_fold(false, |blocks, event| {
                            Ok::<_, crate::StateError>(
                                blocks
                                    || lookup
                                        .script_instances_for(event, category.as_deref())?
                                        .iter()
                                        .any(|instance| instance.blocking),
                            )
                        })
                    })
                    .await
                    .map_err(crate::StateError::TaskEnded)??
                };
                for admission in std::iter::once(own).chain(generic) {
                    if let Some(run_id) = admission.await.map_err(|error| {
                        crate::StateError::from(WorkerFault::ScriptAdmissionLost(error))
                    })?? && blocks
                    {
                        wait_for_event(&db, &run_id).await?;
                    }
                }
                Ok(())
            }
            .await;
            let _ = sender
                .send(TerminalPostProcessingEvent::AddedScriptsDone(
                    job_id, result,
                ))
                .await;
        });
    }

    // Whether a job is being kept from downloading by the scripts that run on
    // its arrival.
    pub(crate) fn held_for_added_scripts(&self, job_id: JobId) -> bool {
        self.added_script_holds.contains(&job_id)
    }

    pub(crate) fn handle_added_scripts_done(
        &mut self,
        job_id: JobId,
        result: Result<(), crate::StateError>,
    ) {
        if !self.added_script_holds.remove(&job_id) {
            return;
        }
        if let Err(error) = result {
            tracing::warn!(job_id = job_id.0, %error, "scripts for a new job could not run; starting the download");
        }
        // What the scripts asked for has to be in force before the first
        // article is fetched.
        self.apply_queue_script_effects(job_id);
        self.report_job(job_id);
    }

    // Returns true while the completion pass must yield to its queue scripts.
    //
    // The barrier is raised once nothing more is coming off the wire, or once
    // every data file is complete. The second clause matters: the streamed
    // decode of a job's last article runs the completion pass from inside the
    // booking of that article's own download result, so the result still
    // counts as pending download work while the pass, with every file
    // complete, goes on to finalize the job. Deferring on pending work there
    // would let the final move run with the barrier never raised.
    pub(crate) fn queue_script_completion_gate(
        &mut self,
        job_id: JobId,
        data_files_complete: bool,
    ) -> bool {
        if !data_files_complete && self.job_has_pending_download_pipeline_work(job_id) {
            return false;
        }
        if self.queue_script_waiters.contains(&job_id) {
            return true;
        }
        if self.queue_scripts_completed.contains(&job_id) {
            return false;
        }
        // The pass yields until the event is stored, and past that only for
        // scripts.
        if self.jobs.contains_key(&job_id)
            && !self.db.queue_events_possible()
            && !self.db.queue_barrier_possible(job_id.0)
        {
            return false;
        }
        let Some(raised) = self.raised_event(job_id, QueueEvent::NzbDownloaded) else {
            return false;
        };
        let (own, generic) = self.db.admit_queue_script_events(raised, true);
        self.queue_script_waiters.insert(job_id);
        let db = self.db.clone();
        let sender = self.terminal_post_processing_done_tx.clone();
        tokio::spawn(async move {
            let result = async {
                let lost = |error: tokio::sync::oneshot::error::RecvError| {
                    crate::StateError::from(WorkerFault::ScriptAdmissionLost(error))
                };
                let run_id = own.await.map_err(lost)??;
                let generic_run = match generic {
                    Some(generic) => generic.await.map_err(lost)??,
                    None => None,
                };
                if run_id.is_some() || generic_run.is_some() {
                    sender
                        .send(TerminalPostProcessingEvent::QueueAdmitted(job_id))
                        .await
                        .map_err(|_| crate::StateError::from(WorkerFault::PipelineGone))?;
                }
                Self::wait_for_download_queue_scripts(&db, job_id, run_id.as_deref()).await
            }
            .await;
            let _ = sender
                .send(TerminalPostProcessingEvent::QueueDone(job_id, result))
                .await;
        });
        true
    }

    pub(crate) async fn wait_for_download_queue_scripts(
        db: &crate::Database,
        job_id: JobId,
        downloaded_run: Option<&str>,
    ) -> Result<(), crate::StateError> {
        if let Some(run_id) = downloaded_run {
            wait_for_event(db, run_id).await?;
        }
        // Admission has already applied NZB_DOWNLOADED supersession. Even
        // without that subscriber, JOB_DOWNLOADED and FILE_DOWNLOADED runs
        // still own their captured working directory until they finish.
        // Drain them before move.
        wait_for_job_events(db, job_id.0).await
    }

    // A job whose download is complete and that holds the queue-script
    // barrier. Until the scripts finish it is not downloading: it cannot be
    // paused, a semantic cancel is not safe, and it reports as waiting.
    pub(crate) fn awaiting_queue_script_barrier(&self, job_id: JobId) -> bool {
        self.queue_script_waiters.contains(&job_id)
    }

    pub(crate) fn handle_queue_scripts_admitted(&mut self, job_id: JobId) {
        if self.queue_script_waiters.contains(&job_id)
            && self
                .jobs
                .get(&job_id)
                .is_some_and(|job| queue_barrier_status(&job.status))
        {
            self.transition_postprocessing_status(
                job_id,
                JobStatus::AwaitingQueueScripts,
                crate::pipeline::RuntimeRow::Written,
            );
            self.persist_active_runtime(job_id);
            self.report_job(job_id);
        }
    }

    pub(crate) async fn handle_queue_scripts_done(
        &mut self,
        job_id: JobId,
        result: Result<(), crate::StateError>,
    ) {
        let was_waiting = self.queue_script_waiters.remove(&job_id);
        if !was_waiting
            || !self
                .jobs
                .get(&job_id)
                .is_some_and(|job| queue_barrier_status(&job.status))
        {
            return;
        }
        // The scripts' own outcomes are recorded with their runs. A failure to
        // run them at all (a lost admission, an unreadable setting) is not the
        // job's fault, so the job carries on.
        if let Err(error) = result {
            tracing::warn!(job_id = job_id.0, %error, "queue scripts could not run; continuing the job");
        }
        self.queue_scripts_completed
            .retain(|id| self.jobs.contains_key(id));
        self.queue_scripts_completed.insert(job_id);
        if self.apply_queue_script_effects(job_id) {
            return;
        }
        if self
            .jobs
            .get(&job_id)
            .is_some_and(|job| job.status == JobStatus::AwaitingQueueScripts)
        {
            self.transition_postprocessing_status(
                job_id,
                JobStatus::Downloading,
                crate::pipeline::RuntimeRow::Kept,
            );
        }
        self.check_job_completion(job_id).await;
    }

    pub(crate) fn apply_queue_script_effects(&mut self, job_id: JobId) -> bool {
        if !self.jobs.contains_key(&job_id) {
            return false;
        }
        match self.db.job_script_effects(job_id.0) {
            Ok(effects) => {
                if let Some(state) = self.jobs.get_mut(&job_id) {
                    if !effects.parameters.is_empty() {
                        weaver_server_base::ingest::metadata::edit_shared(
                            &mut state.spec.metadata,
                            |list| effects.merge_parameters(list),
                        );
                    }
                    if let Some(directory) = &effects.directory {
                        state.working_dir = Location::local(directory);
                    }
                }
                if effects.marked_bad
                    && !self.inflight_terminal_post_processing.contains(&job_id)
                    && self
                        .jobs
                        .get(&job_id)
                        .is_some_and(|state| !matches!(state.status, JobStatus::Failed { .. }))
                {
                    // No NZB_DELETED event: a job a script marked bad runs no
                    // further queue scripts except NZB_MARKED.
                    self.fail_job(job_id, JobFailure::ScriptMarkedBad);
                    return true;
                }
            }
            Err(error) => {
                self.fail_job(
                    job_id,
                    JobFailure::store_unavailable(format_args!(
                        "queue script directives could not be restored: {error}"
                    )),
                );
                return true;
            }
        }
        false
    }
}

// The statuses a job holding the queue-script barrier can be in: the ones
// the completion gate raises it from, which are every status the root phase
// may replace (a job with recovery sets is verifying, repairing or
// extracting by then), and the wait itself. Anything else means the job
// moved on, and a late event must not act on it.
fn queue_barrier_status(status: &JobStatus) -> bool {
    *status == JobStatus::AwaitingQueueScripts || RootPhase::may_replace(status)
}
