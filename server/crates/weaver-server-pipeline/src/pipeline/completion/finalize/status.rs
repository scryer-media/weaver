// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::jobs::hold::JobFault;
use crate::jobs::model::PostState;
use crate::jobs::model::RunState;
use crate::jobs::persistence::JobsPersistenceQueries;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_jobs::jobs::error::ConflictCause;

// Runtime row writes queued, for tests that pin how many a path makes. Each
// test runs in its own process, so a count is the test's own.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static RUNTIME_WRITES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

// What the writer answers the next moving-row writes with in place of
// running them, first in first out, and how many moving rows it wrote.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static MOVING_ROW_REFUSED: std::sync::Mutex<
    std::collections::VecDeque<crate::StateError>,
> = std::sync::Mutex::new(std::collections::VecDeque::new());
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static MOVING_ROWS_WRITTEN: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

use crate::jobs::model::ActiveStatus;
pub(crate) use weaver_server_composition::jobs::control::ActiveRuntimeValues;

// Whether a status change also writes the job's active row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeRow {
    Written,
    // The row keeps what it holds.
    Kept,
}

impl Pipeline {
    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(crate) fn status_enter_failpoint_for_transition(
        old_post_state: PostState,
        old_run_state: RunState,
        new_post_state: PostState,
        new_run_state: RunState,
    ) -> Option<&'static str> {
        if old_run_state != new_run_state && matches!(new_run_state, RunState::Paused) {
            return Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_PAUSED);
        }
        if old_post_state == new_post_state {
            return None;
        }
        match new_post_state {
            PostState::Verifying => Some(Self::par2_verification_started_failpoint_name()),
            PostState::Repairing => Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_REPAIRING),
            PostState::QueuedRepair => {
                Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_QUEUED_REPAIR)
            }
            PostState::QueuedExtract => {
                Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_QUEUED_EXTRACT)
            }
            PostState::AwaitingQueueScripts
            | PostState::Idle
            | PostState::Extracting
            | PostState::WaitingForVolumes
            | PostState::AwaitingRepair
            | PostState::Finalizing
            | PostState::QueuedPostProcessing
            | PostState::PostProcessing
            | PostState::Sending
            | PostState::Completed
            | PostState::Failed => None,
        }
    }

    pub(crate) fn par2_verification_started_failpoint_name() -> &'static str {
        weaver_server_base::e2e_failpoint::STATUS_ENTER_VERIFYING
    }

    pub(crate) fn persist_active_runtime(&self, job_id: JobId) {
        let _ = self.persist_active_runtime_at(job_id, None);
    }

    // [`Self::persist_active_runtime`] that also records `output_dir` as the
    // job's output location in the same ordered write. A moving job's row
    // names the destination it moves into, so a restart finds the delivery
    // there. The receiver answers once the write has committed.
    pub(crate) fn persist_active_runtime_at(
        &self,
        job_id: JobId,
        output_dir: Option<weaver_server_disk::store::Location>,
    ) -> Option<tokio::sync::oneshot::Receiver<Result<(), crate::persistence::error::WriteFailed>>>
    {
        let values = self.active_runtime_values(job_id)?;
        self.persist_runtime_values(job_id, values, output_dir)
    }

    // A paused job's resume that waits for its download slot: its row is
    // stored as the resume leaves it, so a restart before the slot comes
    // restores it resumed. The job stays paused here until the slot comes.
    pub(crate) fn persist_waiting_resume(&self, job_id: JobId) {
        let Some(mut values) = self.active_runtime_values(job_id) else {
            return;
        };
        let Some(state) = self.jobs.get(&job_id) else {
            return;
        };
        if !matches!(state.run_state, RunState::Paused) {
            return;
        }
        let resume_status = state
            .paused_resume_status
            .clone()
            .unwrap_or(JobStatus::Downloading);
        let (default_download_state, default_post_state, _) =
            crate::jobs::model::runtime_lanes_from_status_snapshot(&resume_status);
        let download_state = state
            .paused_resume_download_state
            .unwrap_or(default_download_state);
        let post_state = state.paused_resume_post_state.unwrap_or(default_post_state);
        let resume_status = crate::jobs::model::derive_legacy_job_status(
            download_state,
            post_state,
            RunState::Active,
            None,
        );
        if matches!(
            resume_status,
            JobStatus::Complete
                | JobStatus::Partial
                | JobStatus::Failed { .. }
                | JobStatus::Moving
                | JobStatus::Paused
        ) {
            return;
        }
        values.status = resume_status.active();
        values.download_state = Some(download_state);
        values.post_state = Some(post_state);
        values.run_state = Some(RunState::Active);
        values.paused_resume_status = None;
        values.paused_resume_download_state = None;
        values.paused_resume_post_state = None;
        let _ = self.persist_runtime_values(job_id, values, None);
    }

    fn persist_runtime_values(
        &self,
        job_id: JobId,
        values: ActiveRuntimeValues,
        output_dir: Option<weaver_server_disk::store::Location>,
    ) -> Option<tokio::sync::oneshot::Receiver<Result<(), crate::persistence::error::WriteFailed>>>
    {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        RUNTIME_WRITES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let output_dir = output_dir
            .or_else(|| match values.status {
                ActiveStatus::Moving => self.reserved_complete_destinations.get(&job_id).cloned(),
                // A restart sends from the folder the scripts left it in.
                ActiveStatus::Sending => self
                    .jobs
                    .get(&job_id)
                    .map(|state| state.working_dir.clone()),
                ActiveStatus::AwaitingQueueScripts
                | ActiveStatus::Queued
                | ActiveStatus::Downloading
                | ActiveStatus::Checking
                | ActiveStatus::Verifying
                | ActiveStatus::QueuedRepair
                | ActiveStatus::Repairing
                | ActiveStatus::QueuedExtract
                | ActiveStatus::Extracting
                | ActiveStatus::QueuedPostProcessing
                | ActiveStatus::PostProcessing
                | ActiveStatus::Complete
                | ActiveStatus::Partial
                | ActiveStatus::Failed
                | ActiveStatus::Paused
                | ActiveStatus::FetchingMetadata
                | ActiveStatus::CheckingFiles
                | ActiveStatus::Seeding
                | ActiveStatus::Stalled
                | ActiveStatus::Cancelled => None,
            })
            .map(|dir| dir.to_string());
        // The moving row keeps what the delivery ruled, in the same
        // statement: a restart from here on has no graph to ask.
        #[cfg_attr(
            dylint_lib = "direct_json",
            allow(direct_json, reason = "a negative zero is kept")
        )]
        let post_processing_outcome = (values.status == ActiveStatus::Moving)
            .then(|| {
                self.fresh_post_processing_facts(
                    job_id,
                    crate::post_processing::model::PipelineOutcome::Succeeded,
                )
            })
            .and_then(|facts| serde_json::to_string(&facts).ok());
        let ActiveRuntimeValues {
            status,
            download_state,
            post_state,
            run_state,
            failure,
            queued_repair_at_epoch_ms,
            queued_extract_at_epoch_ms,
            paused_resume_status,
            paused_resume_download_state,
            paused_resume_post_state,
        } = values;

        // Route through the ordered writer queue rather than a detached
        // fire-and-forget task: two rapid runtime transitions for the same job
        // (last-write-wins columns: run_state / paused_resume_* / status) must
        // land in enqueue order, or a restored job could resume stale state.
        match self.db.try_queue_job_write_committed(
            job_id,
            WriteLabel::SetActiveJobRuntime,
            move |db| {
                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                if status == ActiveStatus::Moving
                    && let Some(refused) = MOVING_ROW_REFUSED.lock().unwrap().pop_front()
                {
                    return Err(refused);
                }
                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                if status == ActiveStatus::Moving {
                    MOVING_ROWS_WRITTEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                db.set_active_job_runtime_at(
                    job_id,
                    output_dir.as_deref(),
                    post_processing_outcome.as_deref(),
                    status,
                    download_state,
                    post_state,
                    run_state,
                    failure.as_ref(),
                    queued_repair_at_epoch_ms,
                    queued_extract_at_epoch_ms,
                    paused_resume_status,
                    paused_resume_download_state,
                    paused_resume_post_state,
                )
            },
        ) {
            Ok(committed) => Some(committed),
            Err(error) => {
                tracing::error!(
                    error = %error,
                    "failed to queue active job runtime write"
                );
                None
            }
        }
    }

    // What [`Self::persist_active_runtime`] writes for the job.
    pub(crate) fn active_runtime_values(&self, job_id: JobId) -> Option<ActiveRuntimeValues> {
        let state = self.jobs.get(&job_id)?;
        let resume_lanes = state
            .paused_resume_status
            .as_ref()
            .map(crate::jobs::model::runtime_lanes_from_status_snapshot);
        Some(ActiveRuntimeValues {
            status: state.status.active(),
            download_state: Some(state.download_state),
            post_state: Some(state.post_state),
            run_state: Some(state.run_state),
            failure: match &state.status {
                JobStatus::Failed { error } => Some(error.clone()),
                _ => state.failure_error.as_ref().map(JobFault::failure),
            },
            queued_repair_at_epoch_ms: state.queued_repair_at_epoch_ms,
            queued_extract_at_epoch_ms: state.queued_extract_at_epoch_ms,
            paused_resume_status: state.paused_resume_status.as_ref().map(JobStatus::active),
            paused_resume_download_state: state
                .paused_resume_download_state
                .or_else(|| resume_lanes.map(|(download_state, _, _)| download_state)),
            paused_resume_post_state: state
                .paused_resume_post_state
                .or_else(|| resume_lanes.map(|(_, post_state, _)| post_state)),
        })
    }

    pub(crate) fn schedule_job_completion_check(&mut self, job_id: JobId) {
        let Some(state) = self.jobs.get(&job_id) else {
            return;
        };
        if matches!(
            state.status,
            JobStatus::Paused
                | JobStatus::Checking
                | JobStatus::Moving
                | JobStatus::Sending
                | JobStatus::Complete
                | JobStatus::Partial
                | JobStatus::Failed { .. }
        ) {
            return;
        }
        // A job held for a full disk has nothing to judge: it goes on from
        // its checkpoint once there is room.
        if self.held_for_full_disk(job_id) {
            return;
        }
        if !self.pending_completion_checks.contains(&job_id) {
            self.pending_completion_checks.push_back(job_id);
        }
    }

    pub fn remove_pending_completion_check(&mut self, job_id: JobId) {
        self.pending_completion_checks
            .retain(|queued| *queued != job_id);
    }

    fn transition_runtime_snapshot(
        &mut self,
        job_id: JobId,
        new_status: JobStatus,
        new_download_state: crate::jobs::model::DownloadState,
        new_post_state: PostState,
        new_run_state: RunState,
        row: RuntimeRow,
    ) -> Option<tokio::sync::oneshot::Receiver<Result<(), crate::persistence::error::WriteFailed>>>
    {
        // A moving row is the one durable mark that the delivery has begun:
        // a restart must resume the move into the recorded destination, never
        // fetch the job again.
        fn should_persist_runtime_to_db(
            old_run_state: RunState,
            new_status: &JobStatus,
            new_run_state: RunState,
        ) -> bool {
            matches!(
                new_status,
                JobStatus::Complete
                    | JobStatus::Partial
                    | JobStatus::Failed { .. }
                    | JobStatus::Paused
                    | JobStatus::Moving
                    | JobStatus::Sending
            ) || matches!(
                (old_run_state, new_run_state),
                (RunState::Paused, RunState::Active)
            )
        }

        let failpoint_name = {
            let state = self.jobs.get(&job_id)?;
            if state.run_state != new_run_state && matches!(new_run_state, RunState::Paused) {
                Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_PAUSED)
            } else if state.post_state == new_post_state {
                None
            } else {
                match new_post_state {
                    PostState::Verifying => Some(Self::par2_verification_started_failpoint_name()),
                    PostState::Repairing => {
                        Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_REPAIRING)
                    }
                    PostState::QueuedRepair => {
                        Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_QUEUED_REPAIR)
                    }
                    PostState::QueuedExtract => {
                        Some(weaver_server_base::e2e_failpoint::STATUS_ENTER_QUEUED_EXTRACT)
                    }
                    PostState::AwaitingQueueScripts
                    | PostState::Idle
                    | PostState::Extracting
                    | PostState::WaitingForVolumes
                    | PostState::AwaitingRepair
                    | PostState::Finalizing
                    | PostState::QueuedPostProcessing
                    | PostState::PostProcessing
                    | PostState::Sending
                    | PostState::Completed
                    | PostState::Failed => None,
                }
            }
        };
        let status = new_status.persisted_status();
        let (transitioned, persisted_snapshot_changed, persist_runtime_to_db, moved, old_run_state) = {
            let state = self.jobs.get_mut(&job_id)?;
            let old_status = state.status.clone();
            let old_download_state = state.download_state;
            let old_post_state = state.post_state;
            let old_run_state = state.run_state;
            // The words the row stores.
            let old_failure_error = state.failure_error.as_ref().map(ToString::to_string);
            let queued_repair_at = state.queued_repair_at_epoch_ms;
            let queued_extract_at = state.queued_extract_at_epoch_ms;
            let old_paused_resume_status = state.paused_resume_status.clone();
            let old_paused_resume_download_state = state.paused_resume_download_state;
            let old_paused_resume_post_state = state.paused_resume_post_state;
            let transitioned = old_status != new_status
                || old_download_state != new_download_state
                || old_post_state != new_post_state
                || old_run_state != new_run_state;
            let now = crate::jobs::model::epoch_ms_now();
            if let JobStatus::Failed { error } = &new_status {
                state.failure_error = Some(JobFault::Failed(error.clone()));
            } else if !matches!(new_status, JobStatus::Failed { .. }) {
                state.failure_error = None;
            }
            state.queued_repair_at_epoch_ms = if matches!(new_post_state, PostState::QueuedRepair) {
                queued_repair_at.or(Some(now))
            } else if matches!(new_run_state, RunState::Paused)
                && matches!(
                    state.paused_resume_post_state,
                    Some(PostState::QueuedRepair)
                )
            {
                queued_repair_at
            } else {
                None
            };
            state.queued_extract_at_epoch_ms = if matches!(new_post_state, PostState::QueuedExtract)
            {
                queued_extract_at.or(Some(now))
            } else if matches!(new_run_state, RunState::Paused)
                && matches!(
                    state.paused_resume_post_state,
                    Some(PostState::QueuedExtract)
                )
            {
                queued_extract_at
            } else {
                None
            };
            if !matches!(new_run_state, RunState::Paused) {
                state.paused_resume_status = None;
                state.paused_resume_download_state = None;
                state.paused_resume_post_state = None;
            }
            state.status = new_status;
            state.download_state = new_download_state;
            state.post_state = new_post_state;
            state.run_state = new_run_state;
            let persisted_snapshot_changed = transitioned
                || state.failure_error.as_ref().map(ToString::to_string) != old_failure_error
                || state.queued_repair_at_epoch_ms != queued_repair_at
                || state.queued_extract_at_epoch_ms != queued_extract_at
                || state.paused_resume_status != old_paused_resume_status
                || state.paused_resume_download_state != old_paused_resume_download_state
                || state.paused_resume_post_state != old_paused_resume_post_state;
            let persist_runtime_to_db =
                should_persist_runtime_to_db(old_run_state, &state.status, state.run_state);
            (
                transitioned,
                persisted_snapshot_changed,
                persist_runtime_to_db,
                (old_post_state, new_post_state),
                old_run_state,
            )
        };

        let paused = matches!(new_run_state, RunState::Paused);
        if paused != matches!(old_run_state, RunState::Paused) {
            self.hold_extraction_clock(job_id);
        }

        self.metrics.post_state_moved(moved.0, moved.1);
        let mut committed = None;
        if row == RuntimeRow::Written {
            let changed_label = if persisted_snapshot_changed {
                "changed"
            } else {
                "unchanged"
            };
            weaver_server_base::runtime::perf_probe::record_owned(
                format!("pipeline.persist_active_runtime.requested.{changed_label}.{status}"),
                std::time::Duration::from_nanos(1),
            );
            if persist_runtime_to_db {
                committed = self.persist_active_runtime_at(job_id, None);
            } else {
                weaver_server_base::runtime::perf_probe::record_owned(
                    format!("pipeline.persist_active_runtime.skipped.transient.{status}"),
                    std::time::Duration::ZERO,
                );
            }
        }
        if let (true, Some(name)) = (transitioned, failpoint_name) {
            weaver_server_base::e2e_failpoint::maybe_delay(name);
            weaver_server_base::e2e_failpoint::maybe_trip(name);
        }
        committed
    }

    pub(crate) async fn reconcile_job_progress(&mut self, job_id: JobId) {
        self.schedule_job_completion_check(job_id);
    }

    pub(crate) fn transition_completed_runtime(&mut self, job_id: JobId) {
        let status = self.ruled_status(job_id);
        // A partial job keeps the verdict that words what it lacks, for its
        // report to say while it stays in the queue.
        if status == JobStatus::Partial {
            let verdict = self.delivered_verdict(job_id);
            if let Some(state) = self.jobs.get_mut(&job_id) {
                state.delivered = verdict;
            }
        }
        self.transition_postprocessing_status(job_id, status, RuntimeRow::Written);
    }

    // The job rules on what it delivered: a final move that delivered part
    // of it, else its graph while it has one, else what the graph ruled
    // before a restart.
    pub(crate) fn ruled_status(&self, job_id: JobId) -> JobStatus {
        if self
            .jobs
            .get(&job_id)
            .and_then(|state| state.delivered.as_ref())
            .is_some_and(|verdict| verdict.ruled_by_the_move())
        {
            return JobStatus::Partial;
        }
        self.graph_terminal_status(job_id)
            .unwrap_or_else(|| match self.delivered_verdict(job_id) {
                Some(verdict) if verdict.partial => JobStatus::Partial,
                _ => JobStatus::Complete,
            })
    }

    pub fn pause_job_runtime(&mut self, job_id: JobId) -> Result<(), crate::SchedulerError> {
        let (previous_status, previous_download_state, previous_post_state, previous_run_state) =
            match self.jobs.get(&job_id) {
                Some(state) => (
                    state.status.clone(),
                    state.download_state,
                    state.post_state,
                    state.run_state,
                ),
                None => return Err(crate::SchedulerError::JobNotFound(job_id)),
            };
        if matches!(previous_run_state, RunState::Paused) {
            return Ok(());
        }
        if self.awaiting_queue_script_barrier(job_id) {
            return Err(crate::SchedulerError::Conflict(
                ConflictCause::AwaitingQueueScripts,
            ));
        }
        let pauseable_download_lane = matches!(
            previous_download_state,
            crate::jobs::model::DownloadState::Queued
                | crate::jobs::model::DownloadState::Downloading
        );
        let extracting_with_download_work = matches!(previous_post_state, PostState::Extracting)
            && self.job_has_pending_download_pipeline_work(job_id);
        let sending = previous_status == JobStatus::Sending;
        if !(pauseable_download_lane || extracting_with_download_work || sending) {
            return Err(crate::SchedulerError::Conflict(
                ConflictCause::PausePastDownload(previous_status),
            ));
        }

        let resume_status = crate::jobs::model::derive_legacy_job_status(
            previous_download_state,
            previous_post_state,
            RunState::Active,
            None,
        );
        if let Some(state) = self.jobs.get_mut(&job_id) {
            state.paused_resume_status = Some(resume_status);
            state.paused_resume_download_state = Some(previous_download_state);
            state.paused_resume_post_state = Some(previous_post_state);
        }
        self.remove_pending_completion_check(job_id);
        self.transition_postprocessing_status(job_id, JobStatus::Paused, RuntimeRow::Written);
        if sending {
            self.pause_share_send(job_id);
            return Ok(());
        }
        self.download_restart_durable_lead_retry_after
            .remove(&job_id);
        self.full_disk_paused(job_id);
        self.park_job_articles(job_id);
        Ok(())
    }

    pub fn resume_job_runtime(&mut self, job_id: JobId) -> Result<(), crate::SchedulerError> {
        if self.blocked_restores.contains_key(&job_id) {
            return Err(crate::SchedulerError::Conflict(
                ConflictCause::PlacementUnrecovered,
            ));
        }
        // A job held for a full disk is judged by its disk as any start is:
        // a resume lets it go when a reading leaves room for it, whether or
        // not the disk showed more than at the failure. One that is paused
        // is judged by the wake at the end, once it is active again.
        if self.held_for_full_disk(job_id) {
            self.full_disk_resumed(job_id);
            let paused = self
                .jobs
                .get(&job_id)
                .is_some_and(|state| matches!(state.run_state, RunState::Paused));
            if !paused {
                self.wake_full_disk();
            }
        }
        let (resume_status, resume_download_state, resume_post_state) =
            match self.jobs.get_mut(&job_id) {
                Some(state) => {
                    if !matches!(state.run_state, RunState::Paused) {
                        return Ok(());
                    }
                    let resume_status = state
                        .paused_resume_status
                        .take()
                        .unwrap_or(JobStatus::Downloading);
                    let (default_download_state, default_post_state, _) =
                        crate::jobs::model::runtime_lanes_from_status_snapshot(&resume_status);
                    let resume_download_state = state
                        .paused_resume_download_state
                        .take()
                        .unwrap_or(default_download_state);
                    let resume_post_state = state
                        .paused_resume_post_state
                        .take()
                        .unwrap_or(default_post_state);
                    let resume_status = crate::jobs::model::derive_legacy_job_status(
                        resume_download_state,
                        resume_post_state,
                        RunState::Active,
                        None,
                    );
                    (resume_status, resume_download_state, resume_post_state)
                }
                None => return Err(crate::SchedulerError::JobNotFound(job_id)),
            };

        if matches!(
            resume_status,
            JobStatus::Complete
                | JobStatus::Partial
                | JobStatus::Failed { .. }
                | JobStatus::Moving
                | JobStatus::Paused
        ) {
            return Ok(());
        }
        if let Some(graph) = self
            .graph_jobs
            .get(&job_id)
            .or_else(|| self.retiring_graph_jobs.get(&job_id))
        {
            graph.pending().control().resume();
        }
        self.transition_runtime_snapshot(
            job_id,
            resume_status.clone(),
            resume_download_state,
            resume_post_state,
            RunState::Active,
            RuntimeRow::Written,
        );
        if resume_status == JobStatus::Sending {
            self.resume_share_send(job_id);
            return Ok(());
        }
        self.resume_graph_work(job_id);
        if matches!(
            resume_download_state,
            crate::jobs::model::DownloadState::Downloading
        ) {
            self.schedule_job_completion_check(job_id);
        }
        self.wake_full_disk();
        Ok(())
    }

    pub fn transition_postprocessing_status(
        &mut self,
        job_id: JobId,
        new_status: JobStatus,
        row: RuntimeRow,
    ) -> Option<tokio::sync::oneshot::Receiver<Result<(), crate::persistence::error::WriteFailed>>>
    {
        let (new_download_state, new_post_state, new_run_state) =
            crate::jobs::model::runtime_lanes_from_status_snapshot(&new_status);
        self.transition_runtime_snapshot(
            job_id,
            new_status,
            new_download_state,
            new_post_state,
            new_run_state,
            row,
        )
    }
}

impl Pipeline {
    // A graph job kept while its extraction is stopped spends none of its
    // extraction deadline: while the job is paused, or every download is,
    // by hand, by schedule or for a speed test.
    pub(crate) fn hold_extraction_clock(&mut self, job_id: JobId) {
        let paused = self.shared_state.is_paused()
            || self
                .jobs
                .get(&job_id)
                .is_some_and(|state| matches!(state.run_state, RunState::Paused));
        if let Some(graph) = match self.graph_jobs.get_mut(&job_id) {
            Some(graph) => Some(graph),
            None => self.retiring_graph_jobs.get_mut(&job_id),
        } {
            graph.hold_clock(paused);
        }
    }

    // Every download paused or resumed: each graph job's clock follows,
    // those of the jobs outside the pipeline too.
    pub(crate) fn hold_extraction_clocks(&mut self) {
        let jobs: Vec<JobId> = self
            .graph_jobs
            .keys()
            .chain(self.retiring_graph_jobs.keys())
            .copied()
            .collect();
        for job_id in jobs {
            self.hold_extraction_clock(job_id);
        }
        self.graph_outside
            .hold_clocks(self.shared_state.is_paused());
    }
}
