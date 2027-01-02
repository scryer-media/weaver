// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::jobs::job_failure::{JobFailure, JobFailureCode};
use crate::pipeline::completion::finalize::StagedReturn;
use weaver_server_base::events::model::StagedLeft;
use weaver_server_disk::store::Location;

#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) type FailedReleaseHook =
    Box<dyn FnOnce(&Location, Option<&super::graph::job::GraphJob>) + Send>;

// Runs with a failed job's working directory, and its graph if it has one,
// as the release of that directory starts.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub static BEFORE_FAILED_RELEASE: std::sync::Mutex<Option<FailedReleaseHook>> =
    std::sync::Mutex::new(None);

pub struct PendingGraphFailure {
    pub(super) failure: JobFailure,
    pub(super) extraction_rejected: bool,
}

// The one terminal continuation for a graph whose workers still own files.
// An accepted cancellation replaces a pending failure after its archive commits.
pub enum PendingGraphTerminal {
    Failed(PendingGraphFailure),
    Cancelled {
        cleanup: Box<super::orchestrator::CancelledJobCleanup>,
        keep_files: bool,
    },
}

impl Pipeline {
    pub(crate) fn critical_health_milli(total: u64, par2_bytes: u64) -> u32 {
        if par2_bytes == 0 {
            850
        } else if par2_bytes * 2 > total {
            0
        } else {
            let denom = total.saturating_sub(par2_bytes);
            total
                .saturating_sub(par2_bytes * 2)
                .saturating_mul(1000)
                .checked_div(denom)
                .unwrap_or(0) as u32
        }
    }

    // Reject untrusted delivery content or an incomplete security check
    // without exposing the working tree to terminal scripts or publication.
    pub(super) fn fail_delivery_security_check(&mut self, job_id: JobId, failure: JobFailure) {
        // Security refusal uses the same ownership barrier and suppresses
        // terminal scripts, as an extraction budget refusal does.
        self.fail_job_with_rejection(job_id, failure, true);
    }

    // Mark a job as failed and purge its queued segments.
    pub fn fail_job(&mut self, job_id: JobId, failure: JobFailure) {
        self.fail_job_with_rejection(job_id, failure, false);
    }

    // Mark a job as failed because its post failed it: articles were lost
    // past what its recovery could rebuild, or nothing arrived whole. Queue
    // scripts hear the job deleted for health before it fails as any job
    // does. A failure an extraction made is not a deletion and goes through
    // `fail_job` or `fail_job_on_extraction_error` instead.
    pub(super) fn fail_job_on_health(&mut self, job_id: JobId, failure: JobFailure) {
        if self.job_failure_started(job_id) {
            return;
        }
        self.raise_queue_script_event(
            job_id,
            crate::post_processing::model::QueueEvent::NzbDeleted,
            Some(crate::post_processing::facts::DeletionReason::Health),
        );
        // Only here, where the job fails for want of articles: when a server
        // refusing the login left articles of it unasked for, the reason
        // names it. The cause is not touched: the job lacks the articles,
        // whether the servers asked said they are not there or the last
        // server that might have them refuses the login, so it stays a
        // missing-article failure and the job's next duplicate is tried.
        // Every other way a job fails keeps its own reason.
        let failure = match self.login_refusal(job_id) {
            Some(refused) => failure.adding(refused),
            None => failure,
        };
        self.fail_job(job_id, failure);
    }

    // Mark a job as failed on an extraction error, routed on its class.
    pub(super) fn fail_job_on_extraction_error(&mut self, job_id: JobId, error: ExtractionError) {
        let failure = error.job_failure();
        let extraction_rejected = error.rejection().is_some();
        self.fail_job_with_rejection(job_id, failure, extraction_rejected);
    }

    // A job that failed for want of articles failed for what its last lost
    // article was lost to: the servers, or what the articles carry.
    fn lost_articles_failure(&self, job_id: JobId, failure: JobFailure) -> JobFailure {
        use crate::jobs::SemanticTerminalCause as Cause;
        if failure.code() != JobFailureCode::MissingArticles {
            return failure;
        }
        match self.semantic_terminal_causes.get(&job_id) {
            Some(Cause::ServerAuthQuotaOrOutage) => JobFailure::servers_unavailable(failure),
            Some(Cause::DecodeOrCorruptData) => JobFailure::corrupt_articles(failure),
            Some(
                Cause::Success
                | Cause::MissingArticlesOrLowHealth
                | Cause::RepairFailure
                | Cause::ArchiveOrUnpackFailure
                | Cause::PasswordFailure
                | Cause::DiskOrPermissionFailure
                | Cause::Shutdown
                | Cause::UserCancelled
                | Cause::UnknownFailure,
            )
            | None => failure,
        }
    }

    fn fail_job_with_rejection(
        &mut self,
        job_id: JobId,
        failure: JobFailure,
        extraction_rejected: bool,
    ) {
        if self.job_failure_started(job_id) {
            return;
        }
        let failure = self.lost_articles_failure(job_id, failure);
        tracing::error!(job_id = job_id.0, reason = %failure, cause = failure.code().as_str(), "job failed");
        let failure_stage = self
            .jobs
            .get(&job_id)
            .map(|state| match state.status {
                JobStatus::Verifying => crate::post_processing::model::PipelineFailureStage::Verify,
                JobStatus::QueuedRepair | JobStatus::Repairing => {
                    crate::post_processing::model::PipelineFailureStage::Repair
                }
                JobStatus::QueuedExtract | JobStatus::Extracting => {
                    crate::post_processing::model::PipelineFailureStage::Extract
                }
                JobStatus::Moving | JobStatus::Sending => {
                    crate::post_processing::model::PipelineFailureStage::Move
                }
                JobStatus::AwaitingQueueScripts
                | JobStatus::Queued
                | JobStatus::Downloading
                | JobStatus::Checking
                | JobStatus::QueuedPostProcessing
                | JobStatus::PostProcessing
                | JobStatus::Complete
                | JobStatus::Partial
                | JobStatus::Failed { .. }
                | JobStatus::Paused
                | JobStatus::FetchingMetadata
                | JobStatus::CheckingFiles
                | JobStatus::Seeding
                | JobStatus::Stalled => {
                    crate::post_processing::model::PipelineFailureStage::Download
                }
            })
            .unwrap_or(crate::post_processing::model::PipelineFailureStage::Download);
        // The first failure wins: a later fail_job for the same job comes
        // from cleanup, not from the stage that broke.
        self.pipeline_failure_stages
            .entry(job_id)
            .or_insert(failure_stage);
        self.give_up_failed_graph_checkpoints(job_id);
        // A graph with something out is stopped and kept until it is over.
        // Whether it still holds anything is known only as it stops: a
        // volume's thread may return its last operation first, and the
        // graph then stays for the release below, as one that held nothing
        // does. A graph kept unstopped drops the rest of its give-up, as a
        // stopped one does: the job goes, and no wake reads more back.
        if self
            .graph_jobs
            .get(&job_id)
            .is_some_and(|graph| graph.holds_retirement())
            && let Some(graph) = self.stop_graph_job(job_id)
        {
            self.graph_jobs.insert(job_id, graph);
        } else if let Some(graph) = self.graph_jobs.get_mut(&job_id) {
            graph.end_give_up();
        }
        // A job whose graph is kept, for its mail or for a volume's writer,
        // whether stopped now or earlier, fails when that retirement ends:
        // the end of the retirement is the only thing that carries it out.
        if self.retiring_graph_jobs.contains_key(&job_id) {
            self.transition_postprocessing_status(
                job_id,
                JobStatus::Failed {
                    error: failure.clone(),
                },
                crate::pipeline::RuntimeRow::Kept,
            );
            if let Some(state) = self.jobs.get_mut(&job_id)
                && let Some(active) = state.articles.active_mut()
            {
                active.download_queue = DownloadQueue::new();
                active.recovery_queue = DownloadQueue::new();
            }
            self.pending_graph_terminals.insert(
                job_id,
                PendingGraphTerminal::Failed(PendingGraphFailure {
                    failure,
                    extraction_rejected,
                }),
            );
            return;
        }
        self.continue_job_failure(
            job_id,
            PendingGraphFailure {
                failure,
                extraction_rejected,
            },
        );
    }

    pub(in crate::pipeline) fn job_failure_started(&self, job_id: JobId) -> bool {
        self.pending_graph_terminals.contains_key(&job_id)
            || self.releasing_failed_jobs.contains(&job_id)
            || (self.inflight_terminal_post_processing.contains(&job_id)
                && self.pipeline_failure_stages.contains_key(&job_id))
            || self
                .jobs
                .get(&job_id)
                .is_none_or(|state| matches!(state.status, JobStatus::Failed { .. }))
    }

    pub(in crate::pipeline) fn continue_job_failure(
        &mut self,
        job_id: JobId,
        pending: PendingGraphFailure,
    ) {
        let PendingGraphFailure {
            failure,
            extraction_rejected,
        } = pending;
        let failure_stage = self.pipeline_failure_stages[&job_id];
        // Scripts run on failure too, so the job's own failure survives them:
        // the primary failure is carried through and re-applied afterwards.
        let scripts_may_run = self
            .terminal_post_processing_executor
            .execution_enabled()
            .unwrap_or_else(|settings_error| {
                tracing::warn!(
                    job_id = job_id.0,
                    error = %settings_error,
                    "could not load post-processing settings; preserving legacy failure finalization"
                );
                false
            });
        let should_defer = !extraction_rejected
            && scripts_may_run
            && self.jobs.contains_key(&job_id)
            && !self.inflight_terminal_post_processing.contains(&job_id);
        let release = self.prepare_failed_job_runtime(job_id, &failure, should_defer);

        if should_defer {
            self.start_terminal_post_processing_with_outcome(
                job_id,
                crate::post_processing::model::PipelineOutcome::Failed {
                    stage: failure_stage,
                    failure: failure.clone(),
                },
                Some(failure),
            );
            return;
        }

        self.finish_failed_job(job_id, failure, release);
    }

    pub(crate) fn finalize_failed_job_after_terminal_post_processing(
        &mut self,
        job_id: JobId,
        failure: JobFailure,
    ) {
        let release = self.prepare_failed_job_runtime(job_id, &failure, false);
        self.finish_failed_job(job_id, failure, release);
    }

    // Returns the working directory to release, unless the staging is kept
    // for the scripts that run on the failure first.
    fn prepare_failed_job_runtime(
        &mut self,
        job_id: JobId,
        failure: &JobFailure,
        preserve_staging: bool,
    ) -> Option<(Location, Option<Location>)> {
        let (staging_dir, working_dir, released) = if let Some(state) = self.jobs.get_mut(&job_id) {
            let released = state.post_state;
            state.queued_repair_at_epoch_ms = None;
            state.queued_extract_at_epoch_ms = None;
            state.paused_resume_status = None;
            state.paused_resume_download_state = None;
            state.paused_resume_post_state = None;
            state.set_failure(failure.clone());
            // Clear per-job queues to free memory.
            if let Some(active) = state.articles.active_mut() {
                active.download_queue = DownloadQueue::new();
                active.recovery_queue = DownloadQueue::new();
            }
            let (staging_dir, working_dir) = if preserve_staging {
                (None, None)
            } else {
                (state.staging_dir.take(), Some(state.working_dir.clone()))
            };
            (staging_dir, working_dir, Some(released))
        } else {
            (None, None, None)
        };
        if let Some(released) = released {
            self.metrics
                .post_state_moved(released, crate::jobs::model::PostState::Failed);
        }
        self.active_download_passes.remove(&job_id);
        self.jobs_finalizing_download.remove(&job_id);
        self.active_download_connections_by_job.remove(&job_id);
        self.active_completion_critical_connections_by_job
            .remove(&job_id);
        self.active_decodes_by_job.remove(&job_id);
        self.active_decodes_by_file
            .retain(|file_id, _| file_id.job_id != job_id);
        self.active_decode_bytes
            .retain(|segment_id, _| segment_id.file_id.job_id != job_id);
        self.pending_retries_by_job.remove(&job_id);
        self.pending_retries_by_segment
            .retain(|segment_id, _| segment_id.file_id.job_id != job_id);
        self.rate_limit_reservations
            .retain(|segment_id, _| segment_id.file_id.job_id != job_id);
        self.remove_pending_completion_check(job_id);
        self.clear_job_phase_progress_runtime(job_id);
        self.clear_job_retention_excludes(job_id);
        self.clear_job_write_backlog(job_id);
        // What the staging directory holds the job delivered: it goes back
        // to the working directory as that is released.
        working_dir.map(|dir| (dir, staging_dir))
    }

    // What the job leaves in its working directory is what it delivered:
    // the directory is released off the actor before the history records
    // it, so the record never lists the graph's internals.
    fn finish_failed_job(
        &mut self,
        job_id: JobId,
        failure: JobFailure,
        release: Option<(Location, Option<Location>)>,
    ) {
        let Some((working_dir, staging)) = release else {
            self.record_failed_job(job_id, failure);
            return;
        };
        // Nothing of the job is out on a thread by now, and its decodes are
        // refused, so the graph is the last holder of its files: it lets go
        // of every one before any is removed. A file unlinked while open
        // stays behind on an NFS or FUSE share, and the directory never
        // empties. A handle the graph lets go of is dropped by its volume's
        // writer, so nothing is removed before the writer has returned the
        // job's last operation.
        let returned = self.graph_jobs.get_mut(&job_id).and_then(|graph| {
            graph.release_handles();
            graph.disk().map(|disk| disk.barrier().returned_later())
        });
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        {
            let hook = BEFORE_FAILED_RELEASE.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(&working_dir, self.graph_jobs.get(&job_id));
            }
        }
        let root = self.intermediate_dir.clone();
        let done = self.failed_release_tx.clone();
        self.releasing_failed_jobs.insert(job_id);
        tokio::spawn(async move {
            if let Some(returned) = returned {
                returned.await;
            }
            let dir = working_dir.clone();
            let staged = staging.clone();
            let released = tokio::task::spawn_blocking(move || {
                crate::pipeline::completion::finalize::release_failed_delivery(
                    &root,
                    &dir,
                    staging.as_ref(),
                    job_id,
                )
            })
            .await;
            let (returned, freed) = match released {
                Ok(released) => (released.returned, released.freed),
                // The worker failed: what it had moved by then is unknown.
                Err(error) => (Err(std::io::Error::other(error)), Ok(())),
            };
            let left = match returned {
                Ok(StagedReturn::Whole) => None,
                Ok(StagedReturn::Left { entries }) => Some(StagedLeft::NamesTaken { entries }),
                Err(error) => {
                    tracing::warn!(
                        job_id = job_id.0,
                        dir = %working_dir,
                        %error,
                        "a failed job's staged delivery did not go back to its working directory"
                    );
                    staged.is_some().then_some(StagedLeft::MoveFailed)
                }
            };
            if let (Some(left), Some(staged)) = (left, staged) {
                tracing::warn!(
                    job_id = job_id.0,
                    dir = %staged,
                    ?left,
                    "a failed job's staging directory stays with what is left in it"
                );
            }
            if let Err(error) = freed {
                tracing::warn!(
                    job_id = job_id.0,
                    dir = %working_dir,
                    %error,
                    "failed to release a failed job's working directory"
                );
            }
            // A closed channel means the pipeline is gone.
            let _ = done
                .send(super::FailedJobReleased {
                    job_id,
                    failure,
                    left,
                })
                .await;
        });
    }

    pub fn handle_failed_job_released(&mut self, released: super::FailedJobReleased) {
        self.releasing_failed_jobs.remove(&released.job_id);
        if let Some(left) = released.left {
            self.emit_job_event(PipelineEvent::StagedDeliveryLeft {
                job_id: released.job_id,
                left,
            });
        }
        self.record_failed_job(released.job_id, released.failure);
    }

    fn record_failed_job(&mut self, job_id: JobId, failure: JobFailure) {
        self.record_job_history(job_id, Some(PipelineEvent::JobFailed { job_id, failure }));
        self.job_order.retain(|id| *id != job_id);
        self.report_job(job_id);
    }
}
