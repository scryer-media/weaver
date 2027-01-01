// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::StateError;
use crate::jobs::handle::CancellationOrigin;
use crate::jobs::job_failure::{JobFailure, JobFailureCode};
use crate::post_processing::effects::PostProcessingEffectsInternalQueries;
use crate::post_processing::effects::PostProcessingEffectsQueries;
use crate::post_processing::events::PostProcessingEventsCancelEventScriptsQueries;
use weaver_server_disk::store::{Cause, Disk, Location};

impl Pipeline {
    pub(crate) fn activate_nntp(
        &mut self,
        new_client: NntpClient,
        total_connections: usize,
        generation: u64,
    ) -> NntpRuntimeActivation {
        let new_client = Arc::new(new_client);
        let old_client = std::mem::replace(&mut self.nntp, new_client);
        self.shared_state.set_nntp_client(Arc::clone(&self.nntp));
        // Only now is the new pool the one in use: a server whose login
        // identity or configured role it changes is asked again at once,
        // by this pool and not by the one it replaces.
        self.nntp.pool().activated();
        // Server indices and retention windows may have changed. The
        // servers each article was tried on are carried into the new
        // layout by server identity (stable id, host, port and account),
        // through one map built here: a server that left, or whose
        // identity changed, drops out and is untried; a reordered or
        // re-prioritised one keeps its tried bit under its new index.
        // Queued work and the articles lanes hold are carried now, before
        // any lease is restored; anything stamped with the old generation
        // (delayed retries, stale results, decodes, probe batches) is
        // carried through the same layouts when it comes back.
        let remap = self.pool_layouts.activate(
            (self.pool_generation, old_client.pool().server_identities()),
            generation,
            self.nntp.pool().server_identities(),
        );
        self.pool_generation = generation;
        // Re-point the per-server metric counters at the new pool
        // layout. This is the only place the counter vector is
        // rebuilt, so the completion path can index it without a
        // lock; counters are keyed by stable server id, so lifetime
        // totals carry across the rebuild.
        self.server_counters = Self::activate_server_counters(&self.metrics, &self.nntp);
        // Depth explorers are keyed by pool position, so they are
        // rebuilt against the new layout. A server that survived
        // the rebuild keeps what it had measured, matched by
        // stable id rather than by position.
        self.seed_download_lane_explorers();
        for active in self
            .jobs
            .values_mut()
            .filter_map(|state| state.articles.active_mut())
        {
            active.download_queue.remap_servers(&remap);
            active.recovery_queue.remap_servers(&remap);
        }
        self.remap_lane_holdings(&remap);
        let recovery_requeues = self.wake_all_infrastructure_retries();
        self.reset_owned_download_lanes();
        self.drop_held_download_refills();
        self.clear_retention_exclude_cache();
        self.metrics
            .nntp_generation_recovery_requeues
            .fetch_add(recovery_requeues as u64, Ordering::Relaxed);
        self.owned_download_lane_pool
            .resize(total_connections.max(1));
        self.tuner.set_connection_limit(total_connections);
        self.size_volume_buffers();
        // Dispatch on the new pool only once the old one has let
        // go of its sockets. The provider counts both generations
        // against one allowance, so dialling into the overlap is
        // refused as "too many connections" and would hold the
        // new pool off for the whole window on a healthy server.
        // Old-generation lanes drain on their own: their refills
        // are answered with the generation error and they park.
        self.nntp_handoff_draining = true;
        let drained_tx = self.nntp_handoff_drained_tx.clone();
        let generation = self.pool_generation;
        tokio::spawn(async move {
            old_client.shutdown().await;
            let _ = drained_tx.send(generation).await;
        });
        let activation = NntpRuntimeActivation {
            generation: self.pool_generation,
            configured_connections: total_connections,
        };
        self.shared_state.set_nntp_runtime_activation(activation);
        info!(
            runtime_generation = activation.generation,
            configured_connections = activation.configured_connections,
            recovery_requeues,
            max_downloads = self.tuner.params().max_concurrent_downloads,
            "NNTP runtime generation activated"
        );
        activation
    }

    pub async fn rename_working_dir_when_quiet(&mut self, job_id: JobId, name: &str) -> bool {
        let Some(state) = self.jobs.get(&job_id) else {
            return false;
        };
        // A job with a graph, live or retiring, keeps its working folder: the
        // graph holds its paths from the build, and the folder's name never
        // reaches the user. The new name still names the complete folder.
        if self.graph_jobs.contains_key(&job_id) || self.retiring_graph_jobs.contains_key(&job_id) {
            return true;
        }
        if self
            .articles_in_flight_by_job
            .get(&job_id)
            .is_some_and(|n| *n > 0)
            || self
                .active_decodes_by_job
                .get(&job_id)
                .is_some_and(|n| *n > 0)
            || self.inflight_terminal_post_processing.contains(&job_id)
            || self.added_script_holds.contains(&job_id)
            || self.inflight_moves.contains(&job_id)
        {
            return false;
        }
        let old_dir = state.working_dir.clone();
        if old_dir.parent().as_ref() != Some(&self.intermediate_dir) {
            return true;
        }
        if old_dir.file_name()
            == Some(std::ffi::OsStr::new(
                &crate::jobs::working_dir::sanitize_dirname(name),
            ))
        {
            return true;
        }
        let new_dir =
            crate::jobs::working_dir::compute_working_dir(&self.intermediate_dir, job_id, name);
        if new_dir == old_dir {
            return true;
        }
        let root = self.intermediate_dir.clone();
        let source = old_dir.clone();
        let result = self
            .db_blocking(move |db| {
                crate::jobs::working_dir::rename_job_working_dir(
                    db, &root, &source, &new_dir, job_id,
                )
            })
            .await;
        let new_dir = match result {
            Ok(path) => path,
            Err(error) => {
                tracing::warn!(job_id = job_id.0, %error, "working directory rename remains pending");
                self.pending_renames
                    .entry(job_id)
                    .or_default()
                    .failed(tokio::time::Instant::now());
                return false;
            }
        };
        if let Some(state) = self.jobs.get_mut(&job_id) {
            state.working_dir = new_dir;
        }
        true
    }

    pub(crate) async fn cleanup_cancelled_job_directories(
        db: &crate::Database,
        job_id: JobId,
        working_dir: &Location,
        staging_dir: Option<&Location>,
    ) -> Result<bool, crate::StateError> {
        // Deletion scripts still need this cwd after archival. A cancelled
        // queue run must also leave its process group before files disappear.
        crate::post_processing::events::wait_for_job_events_stopped(db, job_id.0).await?;
        // Whether every folder is gone.
        let mut removed = true;
        if let Err(error) = Disk::local().remove_dir_all(working_dir.clone()).await
            && error.cause() != Cause::NotFound
        {
            removed = false;
            tracing::warn!(dir = %working_dir, %error, "failed to clean up cancelled job directory");
        }
        if let Some(staging) = staging_dir
            && let Err(error) = Disk::local().remove_dir_all(staging.clone()).await
            && error.cause() != Cause::NotFound
        {
            removed = false;
            tracing::warn!(dir = %staging, %error, "failed to clean up cancelled job staging directory");
        }
        Ok(removed)
    }

    // The pool replaced by generation `generation` has drained its sockets,
    // so the new pool may dial without competing for the provider allowance.
    //
    // A drain that finishes after a further rebuild is stale: only the newest
    // generation's own drain re-opens dispatch, which keeps the overlap rule
    // intact across back-to-back settings saves.
    pub(crate) fn handle_nntp_handoff_drained(&mut self, generation: u64) {
        if generation != self.pool_generation {
            debug!(
                drained_generation = generation,
                runtime_generation = self.pool_generation,
                "ignoring a stale NNTP generation drain"
            );
            return;
        }
        if !self.nntp_handoff_draining {
            return;
        }
        self.nntp_handoff_draining = false;
        info!(
            runtime_generation = generation,
            "previous NNTP generation drained; dispatching on the new pool"
        );
        self.dispatch_downloads();
    }
}

// Why a job cancelled from `origin` ended.
fn cancel_cause(origin: CancellationOrigin) -> JobFailureCode {
    match origin {
        CancellationOrigin::User | CancellationOrigin::UserKeepingFiles => {
            JobFailureCode::OperatorCancelled
        }
        CancellationOrigin::UserDuplicate => JobFailureCode::RemovedAsDuplicate,
        CancellationOrigin::SemanticBad | CancellationOrigin::SemanticSuperseded => {
            JobFailureCode::Cancelled
        }
    }
}

// What its history row says: an operator's cancel is named as one.
fn cancel_message(origin: CancellationOrigin) -> Option<String> {
    origin
        .is_user()
        .then(|| JobFailure::OperatorCancelled.to_string())
}

// What a cancelled job's directory cleanup waits for and removes, carried
// from the turn that takes the cancel to the turn that handles its archive.
pub struct CancelledJobCleanup {
    job_id: JobId,
    post_processing_done: Option<tokio::sync::watch::Receiver<bool>>,
    working_dir: Location,
    staging_dir: Option<Location>,
    // Takes what a send put on a share back off it.
    share_send: Option<super::super::share_send::SendUndo>,
    // The destination folder a final move held for a full disk had claimed
    // for this job and part filled.
    destination: Option<Location>,
    // Whether a script named that folder is not known yet: the cleanup
    // reads it before it removes the folder, and leaves a named one.
    destination_unruled: bool,
}

// Why a cancelled job's history row was not written.
#[derive(Debug, thiserror::Error)]
enum CancelNotArchived {
    #[error("{0}")]
    Refused(StateError),
    #[error("the history writer closed before answering")]
    WriterClosed,
}

// A cancel batch's archive outcome, carried back to the actor once the
// archive write has answered.
pub struct CancelJobsDone {
    cleanups: Vec<CancelledJobCleanup>,
    // The ids whose archive failed and why; an error means the writer closed
    // before answering.
    archived: Result<BTreeMap<JobId, StateError>, oneshot::error::RecvError>,
    keep_files: bool,
}

impl Pipeline {
    // Take accepted cancellation intents as one archive batch. Every job
    // keeps its runtime until its own archive commits; the done event that
    // follows retires the committed ones and hands the rest back.
    pub(super) fn start_cancel_jobs(
        &mut self,
        job_ids: BTreeSet<JobId>,
        origin: crate::jobs::handle::CancellationOrigin,
    ) {
        let mut archives = Vec::new();
        let mut cleanups = Vec::new();
        for job_id in job_ids {
            match self.begin_cancel_job(job_id, origin) {
                Ok((row, cleanup)) => {
                    self.cancel_graph_checkpoint_retries(job_id);
                    archives.push((job_id, row));
                    cleanups.push(cleanup);
                }
                Err(error) => {
                    tracing::error!(job_id = job_id.0, %error, "failed to start accepted cancellation");
                }
            }
        }
        if archives.is_empty() {
            return;
        }
        let ids: Vec<JobId> = cleanups.iter().map(|cleanup| cleanup.job_id).collect();
        let committed = match self.db.try_queue_archive_jobs(archives) {
            Ok(committed) => committed,
            Err(error) => {
                // Nothing was archived: every job stays live and recoverable,
                // and a further cancel needs a new intent.
                tracing::error!(error = %error, "failed to queue cancelled job archives");
                self.release_cancel_intents(&ids, false);
                return;
            }
        };
        // Taken: the rows are being archived, and these intents are acted on.
        self.shared_state.queue.write(|inner| {
            for &id in ids.iter() {
                if let Some(mut row) = inner.job_mut(id) {
                    row.report.retiring = true;
                    row.report.seen_intent_seq = row.intents.seq;
                }
            }
            crate::pipeline::queue::Change::changed(())
        });
        let keep_files = matches!(
            origin,
            crate::jobs::handle::CancellationOrigin::UserKeepingFiles
        );
        let completed = self.terminal_post_processing_done_tx.clone();
        tokio::spawn(async move {
            let archived = committed.await;
            let _ = completed
                .send(TerminalPostProcessingEvent::CancelJobsDone(
                    CancelJobsDone {
                        cleanups,
                        archived,
                        keep_files,
                    },
                ))
                .await;
        });
    }

    // The archive has answered. Each id it committed leaves memory and the
    // Queue with one `JobCancelled`; an id whose archive failed, or every id
    // when the writer closed first, is live again.
    pub fn handle_cancel_jobs_done(&mut self, done: CancelJobsDone) {
        let CancelJobsDone {
            cleanups,
            mut archived,
            keep_files,
        } = done;
        let mut failed = Vec::new();
        let mut cancelled = Vec::new();
        for cleanup in cleanups {
            let job_id = cleanup.job_id;
            let failure = match &mut archived {
                Ok(errors) => errors.remove(&job_id).map(CancelNotArchived::Refused),
                Err(_) => Some(CancelNotArchived::WriterClosed),
            };
            if let Some(error) = failure {
                tracing::error!(job_id = job_id.0, %error, "failed to durably archive cancelled job");
                failed.push(job_id);
                continue;
            }
            self.retire_graph_job(job_id);
            if self.retiring_graph_jobs.contains_key(&job_id) {
                // Archival commits the cancellation, but workers still own
                // their files. Keep the queue row retiring until their ACKs.
                self.pending_graph_terminals.insert(
                    job_id,
                    super::super::health::PendingGraphTerminal::Cancelled {
                        cleanup: Box::new(cleanup),
                        keep_files,
                    },
                );
            } else {
                self.pending_graph_terminals.remove(&job_id);
                cancelled.push(cleanup);
            }
        }
        self.release_cancel_intents(&failed, archived.is_ok());
        for cleanup in cancelled {
            self.finish_cancelled_job(cleanup, keep_files);
        }
    }

    pub(in crate::pipeline) fn finish_cancelled_job(
        &mut self,
        mut cleanup: CancelledJobCleanup,
        keep_files: bool,
    ) {
        let job_id = cleanup.job_id;
        // A job held for a full disk in its final move leaves the folder
        // that move claimed for it, with what it had delivered there. A
        // folder a script named is not the job's own, and stays.
        // A job let go whose move had yet to start again leaves it too.
        let let_go = self
            .full_disk_moves
            .iter()
            .position(|(id, _)| *id == job_id)
            .map(|at| self.full_disk_moves.swap_remove(at).1);
        if let Some(crate::pipeline::full_disk::Stage::Moving(dest, _)) =
            self.drop_full_disk_hold(job_id).or(let_go)
        {
            self.reserved_complete_destinations.remove(&job_id);
            // Nothing is read from the database on this thread: what the
            // scripts named is asked of memory, and where memory was never
            // filled the cleanup reads it, off this thread, before it
            // removes the folder.
            match self.db.job_script_effects_in_hand(job_id.0) {
                Some(effects) if effects.final_directory.is_some() => {}
                Some(_) => cleanup.destination = Some(dest),
                None => {
                    cleanup.destination = Some(dest);
                    cleanup.destination_unruled = true;
                }
            }
        }
        if let Some(state) = self.purge_cancelled_job_runtime(job_id) {
            cleanup.working_dir = state.working_dir;
            cleanup.staging_dir = state.staging_dir;
        }
        // Same boundary as a job that completed or failed: the cancelled
        // jobs' article pages are free and unwanted, so hand them back rather
        // than holding a job-sized working set until the purge clock runs out.
        weaver_server_base::runtime::thread_release::release_job_completion_memory();
        let queue = self.shared_state.queue.clone();
        let delete_history = queue.write(|inner| {
            let delete_history = inner
                .jobs
                .iter()
                .any(|row| row.id == job_id && row.intents.delete_history_after_cancel);
            // A move of the job's working folder still out holds the job
            // too, kept files or not: until it is heard, its folder may come
            // or go under a restart's feet. Its guard lets it go.
            use crate::pipeline::queue::CleanupHolder;
            if !keep_files {
                inner.pending_cleanup.hold(job_id, CleanupHolder::Folders);
            }
            if self
                .moving_jobs
                .get(&job_id)
                .is_some_and(|(_, watch)| watch.cancel())
            {
                inner.pending_cleanup.hold(job_id, CleanupHolder::Move);
            }
            inner.remove_job(job_id);
            let _ = self.event_tx.send(PipelineEvent::JobCancelled { job_id });
            crate::pipeline::queue::Change::changed(delete_history)
        });
        if delete_history {
            let history = queue.clone();
            tokio::spawn(async move {
                let result = history
                    .delete_history(
                        BTreeSet::from([job_id]),
                        false,
                        weaver_server_history::history::async_ops::DuplicateIdentityOnDelete::Forget,
                    )
                    .await
                    .and_then(|mut outcome| outcome.refused.remove(&job_id).map_or(Ok(()), Err));
                if let Err(error) = result {
                    tracing::error!(job_id = job_id.0, %error, "failed to finish requested history deletion after cancellation");
                }
            });
        }
        // A cancel that keeps the files schedules nothing.
        if !keep_files {
            let cleanup_db = self.db.clone();
            let queue = queue.clone();
            tokio::spawn(async move {
                // A move of the job's folder that is still out ends first:
                // the folder has one remover at a time.
                let mut cleanup = cleanup;
                queue.wait_for_moves(job_id).await;
                // What a send put on the share is told by the local files,
                // so that is settled before they go.
                let remains = match cleanup.share_send.take() {
                    Some(send) => send.settle().await,
                    None => None,
                };
                let removed = Self::cleanup_cancelled_job(cleanup_db, &queue, cleanup).await;
                queue.write(|inner| {
                    inner
                        .pending_cleanup
                        .done(job_id, crate::pipeline::queue::CleanupHolder::Folders);
                    crate::pipeline::queue::Change::changed(())
                });
                // Said once per cancelled job, whether its folders went or
                // one stayed, so a wait on the job's cleanup always ends.
                if removed {
                    info!(job_id = job_id.0, "cancelled job folders released");
                } else {
                    tracing::warn!(job_id = job_id.0, "cancelled job folders retained");
                }
                if let Some(remains) = remains {
                    remains.remove().await;
                }
            });
        }
    }

    // A cancel whose archive did not commit hands the job back: the row is
    // visible again in the same write that withdraws the cancel, and a
    // further cancel needs a new intent. Whatever the job finished while it
    // waited is judged now.
    fn release_cancel_intents(&mut self, ids: &[JobId], checkpoint_order_drained: bool) {
        if ids.is_empty() {
            return;
        }
        self.shared_state.queue.write(|inner| {
            for &id in ids {
                if let Some(mut row) = inner.job_mut(id) {
                    row.intents.cancelled = None;
                    row.intents.delete_history_after_cancel = false;
                    row.report.retiring = false;
                }
            }
            crate::pipeline::queue::Change::changed(())
        });
        for &job_id in ids {
            self.restore_after_failed_cancellation(job_id, checkpoint_order_drained);
            self.report_job(job_id);
        }
    }

    // The archive did not commit, so future work belongs to a live job again.
    // Tokens already handed to workers stay cancelled.
    fn restore_after_failed_cancellation(&mut self, job_id: JobId, checkpoint_order_drained: bool) {
        if !self.retiring_graph_jobs.contains_key(&job_id)
            && let Some(super::super::health::PendingGraphTerminal::Failed(failure)) =
                self.pending_graph_terminals.remove(&job_id)
        {
            self.continue_job_failure(job_id, failure);
            return;
        }
        if checkpoint_order_drained {
            self.recover_cancelled_graph_checkpoint(job_id);
        }
        self.restore_share_send(job_id);
        self.schedule_job_completion_check(job_id);
    }

    // Send cancellation signals and prepare history for an accepted intent.
    // Runtime ownership stays here until the job's archive has committed.
    fn begin_cancel_job(
        &mut self,
        job_id: JobId,
        origin: crate::jobs::handle::CancellationOrigin,
    ) -> Result<(crate::JobHistoryRow, CancelledJobCleanup), crate::SchedulerError> {
        // Refusal was decided atomically when the API recorded this intent.
        // A later phase transition must not revoke an accepted cancellation.
        if !self.jobs.contains_key(&job_id) {
            return self.begin_cancel_unread_job(job_id, origin);
        }
        if let Some(update) = self.shared_state.queue.read(|inner| {
            inner
                .jobs
                .iter()
                .find(|row| row.id == job_id)
                .and_then(|row| row.intents.update.clone())
        }) {
            update.apply_to_spec(&mut self.jobs.get_mut(&job_id).expect("live cancellation").spec);
        }
        self.db.cancel_event_scripts(job_id.0);
        if origin.is_user() {
            self.raise_queue_script_event(
                job_id,
                crate::post_processing::model::QueueEvent::NzbDeleted,
                Some(
                    if origin == crate::jobs::handle::CancellationOrigin::UserDuplicate {
                        crate::post_processing::facts::DeletionReason::Duplicate
                    } else {
                        crate::post_processing::facts::DeletionReason::Manual
                    },
                ),
            );
        }
        // Normal job cancellation must also interrupt terminal
        // post-processing. The pipeline-level signal covers a run
        // waiting for admission; the executor-level signal covers a
        // script that is already running.
        let post_processing_done = self
            .terminal_post_processing_cancellations
            .get(&job_id)
            .map(tokio::sync::watch::Sender::subscribe);
        let pipeline_cancelled = self
            .terminal_post_processing_cancellations
            .get(&job_id)
            .is_some_and(|sender| sender.send(true).is_ok());
        let executor_cancelled = self.terminal_post_processing_executor.cancel_job(job_id.0);
        if pipeline_cancelled || executor_cancelled {
            tracing::debug!(
                job_id = job_id.0,
                "requested cancellation of active post-processing"
            );
        }
        // Ahead of the archive, which copies them from the active row: a job
        // write that the batch's archive, queued after it, waits out.
        self.persist_download_summary_before_archive(job_id);
        self.persist_support_facts_before_archive(job_id);
        let share_send = self.remove_share_send(job_id);
        let state = self
            .jobs
            .get(&job_id)
            .expect("contains_key checked immediately above");
        let now = timestamp_secs() as i64;
        let elapsed_secs = state.created_at.elapsed().as_secs() as i64;
        let created_at = now - elapsed_secs;
        let total = state.spec.total_bytes;
        let (optional_recovery_bytes, optional_recovery_downloaded_bytes) =
            self.optional_recovery_bytes(state);
        let health = health_milli(total, state.failed_bytes);
        let row = crate::JobHistoryRow {
            output_share: None,
            failure: None,
            protocol: crate::jobs::Protocol::Nzb,
            job_id: job_id.0,
            job_hash: Some(state.job_hash.to_vec()),
            name: state.spec.name.clone(),
            status: crate::jobs::model::HistoryStatus::Cancelled,
            // The row names who ended it, when an operator did.
            failure_cause: Some(cancel_cause(origin).into()),
            error_message: cancel_message(origin),
            total_bytes: total,
            downloaded_bytes: Self::effective_downloaded_bytes(state),
            optional_recovery_bytes,
            optional_recovery_downloaded_bytes,
            failed_bytes: state.failed_bytes,
            health,
            category: state.spec.category.clone(),
            output_dir: Some(state.working_dir.to_string()),
            nzb_path: None,
            created_at,
            completed_at: now,
            metadata: std::sync::Arc::clone(&state.spec.metadata),
            // A cancelled job keeps whatever it managed to pull
            // before the cancel: the servers did the work, and the
            // row is the only place left to say so.
            server_attribution: state.server_attribution.to_storage_json(),
            archived_at: None,
        };
        Ok((
            row,
            CancelledJobCleanup {
                job_id,
                post_processing_done,
                working_dir: state.working_dir.clone(),
                staging_dir: state.staging_dir.clone(),
                share_send,
                destination: None,
                destination_unruled: false,
            },
        ))
    }

    // The cancel of a job out of the window whose stored state could not be
    // read back: it never ran here, so its queue row holds all its history
    // row needs, and the cancel reads nothing of its NZB. Its row leaves
    // with the archive, and the slot it held is released as for any row
    // that left.
    fn begin_cancel_unread_job(
        &mut self,
        job_id: JobId,
        origin: crate::jobs::handle::CancellationOrigin,
    ) -> Result<(crate::JobHistoryRow, CancelledJobCleanup), crate::SchedulerError> {
        if !self.window_unreadable.contains(&job_id) {
            return Err(crate::SchedulerError::JobNotFound(job_id));
        }
        let info = self
            .shared_state
            .queue
            .read(|inner| inner.job(job_id).map(|row| row.info(&inner.globals)))
            .ok_or(crate::SchedulerError::JobNotFound(job_id))?;
        let working_dir = info
            .output_dir
            .clone()
            .map(|dir| Location::from_text(&dir))
            .ok_or(crate::SchedulerError::JobNotFound(job_id))?;
        self.db.cancel_event_scripts(job_id.0);
        let row = crate::JobHistoryRow {
            output_share: None,
            failure: None,
            job_id: job_id.0,
            job_hash: info.job_hash.map(|hash| hash.to_vec()),
            name: info.name,
            status: crate::jobs::model::HistoryStatus::Cancelled,
            failure_cause: Some(cancel_cause(origin).into()),
            error_message: cancel_message(origin),
            total_bytes: info.total_bytes,
            downloaded_bytes: info.downloaded_bytes,
            optional_recovery_bytes: info.optional_recovery_bytes,
            optional_recovery_downloaded_bytes: info.optional_recovery_downloaded_bytes,
            failed_bytes: info.failed_bytes,
            health: info.health,
            category: info.category,
            output_dir: info.output_dir,
            nzb_path: None,
            created_at: (info.created_at_epoch_ms / 1000.0) as i64,
            completed_at: timestamp_secs() as i64,
            metadata: info.metadata,
            server_attribution: None,
            protocol: info.protocol,
            archived_at: None,
        };
        Ok((
            row,
            CancelledJobCleanup {
                job_id,
                post_processing_done: None,
                working_dir,
                staging_dir: None,
                share_send: None,
                destination: None,
                destination_unruled: false,
            },
        ))
    }

    // Drops a cancelled job's runtime state once its archive has committed.
    fn purge_cancelled_job_runtime(&mut self, job_id: JobId) -> Option<JobState> {
        self.release_job_articles(job_id);
        let state = self.jobs.remove(&job_id)?;
        self.post_probes.forget(job_id);
        self.pipeline_failure_stages.remove(&job_id);
        self.metrics.post_state_left(state.post_state);
        self.retire_stalled_download_lanes(job_id);
        self.job_order.retain(|id| *id != job_id);
        self.remove_pending_completion_check(job_id);
        self.update_queue_metrics();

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
        self.download_wait_by_job.remove(&job_id);
        self.share_sends.forget(job_id);
        self.segment_terminal_states
            .retain(|segment_id, _| segment_id.file_id.job_id != job_id);
        self.given_up.remove(&job_id);
        // A restore keeps the job id: neither the cause nor the refusing
        // servers of this run may reach the next.
        self.semantic_terminal_causes.remove(&job_id);
        self.login_refusals.remove(&job_id);
        self.rate_limit_reservations
            .retain(|segment_id, _| segment_id.file_id.job_id != job_id);
        self.job_last_download_activity.remove(&job_id);
        self.clear_job_write_backlog(job_id);
        self.clear_job_progress_floor_runtime(job_id);
        self.clear_job_phase_progress_runtime(job_id);
        self.discard_stage_timers(job_id);
        self.clear_job_retention_excludes(job_id);

        // Low-frequency: one observation per cancellation. The
        // elapsed span comes from the `Instant` the job state
        // already carries, so no extra wall-clock source is
        // introduced.
        self.metrics.job_lifecycle.note_finished(
            weaver_server_base::operations::instrumentation::JobResultKind::Cancelled,
            state.spec.category.as_deref().unwrap_or(""),
            Some(state.created_at.elapsed()),
        );
        Some(state)
    }

    async fn cleanup_cancelled_job(
        db: crate::Database,
        queue: &crate::pipeline::queue::Queue,
        cleanup: CancelledJobCleanup,
    ) -> bool {
        let job_id = cleanup.job_id;
        // Let a cancelled post-processing script leave its
        // process group before its working directory is
        // removed. The sender is dropped by the terminal
        // completion handler once that run has ended.
        if let Some(mut post_processing_done) = cleanup.post_processing_done {
            while post_processing_done.changed().await.is_ok() {}
        }
        let mut removed = match Self::cleanup_cancelled_job_directories(
            &db,
            job_id,
            &cleanup.working_dir,
            cleanup.staging_dir.as_ref(),
        )
        .await
        {
            Ok(removed) => removed,
            Err(error) => {
                tracing::warn!(job_id = job_id.0, %error, "retaining cancelled job directory while queue scripts are unresolved");
                return false;
            }
        };
        // A staging folder a disowned read made, which the job never named.
        queue.remove_job_staging(job_id).await;
        let own = !cleanup.destination_unruled || {
            let db = db.clone();
            tokio::task::spawn_blocking(move || db.job_script_effects(job_id.0))
                .await
                .is_ok_and(|effects| effects.is_ok_and(|effects| effects.final_directory.is_none()))
        };
        if let Some(destination) = cleanup.destination.filter(|_| own)
            && let Err(error) = Disk::local().remove_dir_all(destination.clone()).await
            && error.cause() != Cause::NotFound
        {
            removed = false;
            tracing::warn!(dir = %destination, %error, "failed to clean up the part-filled destination of a cancelled job");
        }
        removed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weaver_server_db::persistence::store_fault::ConflictFault;

    #[test]
    fn a_cancel_left_unarchived_says_why() {
        assert_eq!(
            CancelNotArchived::Refused(StateError::from(ConflictFault::JobId)).to_string(),
            StateError::from(ConflictFault::JobId).to_string()
        );
        assert_eq!(
            CancelNotArchived::WriterClosed.to_string(),
            "the history writer closed before answering"
        );
    }
}
