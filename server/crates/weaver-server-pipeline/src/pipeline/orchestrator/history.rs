// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::jobs::job_failure::JobFailure;
use crate::pipeline::graph::status::claims::usable_output;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::facts::{DeliveredFiles, JobFinishedFacts};
use crate::post_processing::handlers::RaisedEvent;
use crate::post_processing::model::QueueEvent;
use weaver_server_history::history::cross_seed_sources::SourceFile;
use weaver_server_postproc::post_processing::job_repository::LeftFiles;

impl Pipeline {
    pub fn purge_terminal_job_runtime(&mut self, job_id: JobId) {
        self.queue_scripts_completed.remove(&job_id);
        self.added_script_holds.remove(&job_id);
        self.release_job_articles(job_id);
        self.jobs.remove(&job_id);
        self.post_probes.forget(job_id);
        self.pipeline_failure_stages.remove(&job_id);
        weaver_server_base::runtime::job_debug_ring::forget(job_id.0);
        self.retire_stalled_download_lanes(job_id);
        self.job_order.retain(|id| *id != job_id);
        self.remove_pending_completion_check(job_id);
        self.download_wait_by_job.remove(&job_id);
        self.clear_terminal_segment_failures(job_id);
        self.terminal_reconciliations.remove(&job_id);
        self.login_refusals.remove(&job_id);
        self.inflight_moves.remove(&job_id);
        self.deferred_moves.remove(&job_id);
        self.moves_awaiting_disk.remove(&job_id);
        self.share_sends.forget(job_id);
        self.reserved_complete_destinations.remove(&job_id);
        self.delivery_renames.remove(&job_id);
        self.undelivered.remove(&job_id);
        self.active_download_passes.remove(&job_id);
        self.jobs_finalizing_download.remove(&job_id);
        self.active_download_connections_by_job.remove(&job_id);
        self.active_completion_critical_connections_by_job
            .remove(&job_id);
        self.job_last_download_activity.remove(&job_id);
        self.clear_job_write_backlog(job_id);
        self.clear_job_progress_floor_runtime(job_id);
        self.clear_job_phase_progress_runtime(job_id);
        self.discard_stage_timers(job_id);
        self.clear_job_retention_excludes(job_id);
        self.rate_limit_reservations
            .retain(|seg_id, _| seg_id.file_id.job_id != job_id);
        self.update_queue_metrics();
    }

    // Archive the job's history row and publish `terminal_event` once that
    // archive has committed. Terminal events are routed through here so every
    // caller keeps the same guarantee: a subscriber that observes the event can
    // immediately read the row back from the history facade.
    pub fn record_job_history(&mut self, job_id: JobId, terminal_event: Option<PipelineEvent>) {
        if !self.jobs.get(&job_id).is_some_and(|state| {
            matches!(
                state.status,
                JobStatus::Complete | JobStatus::Partial | JobStatus::Failed { .. }
            )
        }) {
            return;
        }
        // Freeze acceptance before taking the terminal fields. An intent
        // recorded before this lock belongs to this run's terminal result.
        // A row already retiring is a cancel whose archive is in flight; its
        // done event decides the job.
        let cancelled = self.shared_state.queue.write(|inner| {
            let Some(mut row) = inner.job_mut(job_id) else {
                return crate::pipeline::queue::Change::unchanged(None);
            };
            if row.report.retiring {
                return crate::pipeline::queue::Change::unchanged(Some(None));
            }
            if let Some(origin) = row.intents.cancelled {
                return crate::pipeline::queue::Change::unchanged(Some(Some(origin)));
            }
            row.report.retiring = true;
            crate::pipeline::queue::Change::changed(None)
        });
        match cancelled {
            Some(Some(origin)) => {
                self.start_cancel_jobs(BTreeSet::from([job_id]), origin);
                return;
            }
            Some(None) => return,
            None => {}
        }
        self.apply_pending_job_update(job_id);
        // While the settings are being written, what they said before stands.
        if let Ok(config) = self.config.try_read() {
            self.lists_cross_seed_sources = config.torrent.cross_seeds_usenet_jobs();
        }
        // Taken before the long immutable borrow below, and before the runtime
        // that produced them is purged. A completed job carries the claim
        // census's verdict; a failed one falls through to its own counters,
        // where the raw numbers are the explanation.
        let settled = self
            .jobs
            .get(&job_id)
            .map(|state| state.spec.total_bytes)
            .map(|total_bytes| self.terminal_record_figures(job_id, total_bytes));

        let state = match self.jobs.get(&job_id) {
            Some(s) => s,
            None => {
                return;
            }
        };

        // A graph job's short delivery names the stage that left it short,
        // and a repair that could not rebuild a member says why.
        let graph_shortfall = matches!(state.status, JobStatus::Partial)
            .then(|| self.delivered_verdict(job_id))
            .flatten()
            .map(|verdict| (verdict.shortfall_stage, verdict.shortfall));
        let shortfall = graph_shortfall
            .as_ref()
            .map(|(stage, _)| *stage)
            .or_else(|| state.status.shortfall_stage());
        // A job that has not finished is not written to history.
        let Some(history_status) = state.status.history_status() else {
            return;
        };
        let ended_for = match &state.status {
            JobStatus::Partial => graph_shortfall.and_then(|(_, shortfall)| shortfall),
            JobStatus::Failed { error } => Some(error.clone()),
            _ => None,
        };
        let failure_cause = ended_for.as_ref().map(JobFailure::code);
        let completed = matches!(state.status, JobStatus::Complete | JobStatus::Partial);
        // What a delivered graph job left in its output that is not whole,
        // under the names the final move gave it: every other file there is
        // a completed file. `None` when no delivery says.
        let incomplete_files: Option<std::sync::Arc<[String]>> = if completed {
            self.graph_delivery(job_id).map(|delivery| {
                incomplete_output_files(
                    &delivery,
                    self.delivery_renames
                        .get(&job_id)
                        .map_or(&[][..], Vec::as_slice),
                )
                .into()
            })
        } else {
            None
        };

        // Low-frequency: one observation per job reaching a terminal status.
        // `created_at` is an `Instant` the job state already carries, so the
        // duration costs one clock read at the end of a whole job — no
        // `SystemTime::now()` and nothing on an article path.
        self.metrics.job_lifecycle.note_finished(
            if completed {
                weaver_server_base::operations::instrumentation::JobResultKind::Complete
            } else {
                weaver_server_base::operations::instrumentation::JobResultKind::Failed
            },
            state.spec.category.as_deref().unwrap_or(""),
            Some(state.created_at.elapsed()),
        );
        if state.repaired {
            self.metrics.job_lifecycle.note_job_repaired();
        }

        // The job's article buffers are all free by now; the allocator is only
        // still holding their pages because it was told to recycle them within
        // a job. Nothing will ask for them again, so give them back here
        // instead of leaving a job-sized working set resident.
        weaver_server_base::runtime::thread_release::release_job_completion_memory();

        let now = timestamp_secs() as i64;
        let elapsed_secs = state.created_at.elapsed().as_secs() as i64;
        let created_at = now - elapsed_secs;
        let total = state.spec.total_bytes;
        let (optional_recovery_bytes, optional_recovery_downloaded_bytes) =
            self.optional_recovery_bytes(state);
        let (failed_bytes, health, terminal_discards) = settled.unwrap_or_else(|| {
            (
                state.failed_bytes,
                health_milli(total, state.failed_bytes),
                Vec::new(),
            )
        });

        // A failed job's files stay here, whatever part of them was sent.
        let output_share = completed
            .then(|| self.share_sends.output_of(job_id))
            .flatten();
        // A cross-seed is made only of files on a disk here.
        let sources = self.lists_cross_seed_sources.then(|| {
            (completed && output_share.is_none())
                .then(|| self.graph_delivery(job_id))
                .flatten()
                .map(|delivery| {
                    let renames = self
                        .delivery_renames
                        .get(&job_id)
                        .map_or(&[][..], Vec::as_slice);
                    cross_seed_sources(&delivery, renames, self.undelivered.get(&job_id))
                })
                .unwrap_or_default()
        });
        let failure = matches!(state.status, JobStatus::Failed { .. })
            .then(|| self.share_sends.failure_of(job_id))
            .flatten();
        let row = crate::JobHistoryRow {
            output_share: output_share.clone(),
            failure: failure.clone(),
            protocol: crate::jobs::Protocol::Nzb,
            job_id: job_id.0,
            job_hash: Some(state.job_hash.to_vec()),
            name: state.spec.name.clone(),
            status: history_status,
            failure_cause: failure_cause.map(Into::into),
            error_message: ended_for.map(|failure| failure.to_string()),
            total_bytes: total,
            downloaded_bytes: Self::effective_downloaded_bytes(state),
            optional_recovery_bytes,
            optional_recovery_downloaded_bytes,
            failed_bytes,
            health,
            category: state.spec.category.clone(),
            output_dir: Some(state.working_dir.to_string()),
            nzb_path: None,
            created_at,
            completed_at: now,
            metadata: std::sync::Arc::clone(&state.spec.metadata),
            server_attribution: state.server_attribution.to_storage_json(),
            archived_at: None,
        };

        let (optional_recovery_bytes, optional_recovery_downloaded_bytes) =
            self.optional_recovery_bytes(state);
        let (download_state, post_state, run_state) =
            crate::jobs::model::runtime_lanes_from_status_snapshot(&state.status);
        let finished = JobInfo {
            send_wait: None,
            output_share,
            failure,
            protocol: crate::jobs::Protocol::Nzb,
            job_id,
            job_hash: Some(state.job_hash),
            name: state.spec.name.clone(),
            // A failure's error, or what a partial delivery lacks, as its
            // history row says it.
            failure_cause,
            error: row.error_message.clone(),
            download_wait_reason: None,
            download_retry_at_epoch_ms: None,
            status: state.status.clone(),
            download_state,
            finalizing_download: false,
            fetching_repair_data: false,
            post_state,
            run_state,
            progress: state
                .assembly_progress()
                .max(crate::jobs::handle::ended_progress(
                    total,
                    Self::effective_downloaded_bytes(state),
                    optional_recovery_bytes,
                    optional_recovery_downloaded_bytes,
                ))
                .clamp(0.0, 1.0),
            total_bytes: total,
            downloaded_bytes: Self::effective_downloaded_bytes(state),
            optional_recovery_bytes,
            optional_recovery_downloaded_bytes,
            phase_progress: Vec::new(),
            failed_bytes,
            health,
            critical_health: self.critical_health(state),
            feed_stop: self.post_probes.dead.get(&job_id).cloned(),
            terminal_discards,
            total_files: state.total_file_count() as u32,
            completed_files: self.completed_file_count(state),
            remaining_par_files: 0,
            file_remaining_bytes: Vec::new(),
            file_parked_bytes: Vec::new(),
            remaining_bytes: 0,
            wanted_bytes: 0,
            password: state.spec.password.clone(),
            category: state.spec.category.clone(),
            metadata: state.spec.metadata.clone(),
            output_dir: Some(state.working_dir.to_string()),
            server_attribution: state.server_attribution.contributions().to_vec(),
            disk_need_bytes: None,
            disk_free_bytes: None,
            created_at_epoch_ms: state.created_at_epoch_ms,
        };

        let whole = completed && shortfall.is_none();
        let articles = if whole {
            None
        } else {
            self.semantic_terminal_causes.remove(&job_id)
        };
        let failure_stage = self.pipeline_failure_stages.remove(&job_id).or(shortfall);

        self.persist_download_summary_before_archive(job_id);
        self.persist_support_facts_before_archive(job_id);
        let archive_started = Instant::now();
        // The job's end, raised once its row is written: what it says is
        // gone from here by then.
        let raised = self
            .db
            .queue_events_possible()
            .then(|| self.raised_event(job_id, QueueEvent::JobFinished))
            .flatten()
            .map(|raised| {
                raised.finished(
                    JobFinishedFacts {
                        status: history_status,
                        stage: failure_stage,
                        message: row.error_message.clone(),
                        duration: u64::try_from(elapsed_secs).unwrap_or_default(),
                        output_folder: row.output_dir.clone(),
                        file_count: None,
                    },
                    completed
                        .then(|| self.graph_delivery(job_id))
                        .flatten()
                        .map(|delivery| {
                            let renames = self
                                .delivery_renames
                                .get(&job_id)
                                .map_or(&[][..], Vec::as_slice);
                            whole_output_files(&delivery, renames, self.undelivered.get(&job_id))
                        }),
                )
            });
        let archived = match self.db.try_queue_delivered_archive(
            job_id,
            row,
            articles,
            LeftFiles {
                incomplete: incomplete_files,
                sources: sources.map(Into::into),
            },
        ) {
            Ok(archived) => archived,
            Err(e) => {
                tracing::error!(job_id = job_id.0, error = %e, "failed to queue job history archival");
                self.shared_state.queue.write(|inner| {
                    if let Some(mut row) = inner.job_mut(job_id) {
                        row.report.retiring = false;
                    }
                    crate::pipeline::queue::Change::changed(())
                });
                return;
            }
        };
        debug!(
            job_id = job_id.0,
            elapsed_ms = archive_started.elapsed().as_millis(),
            "queued job history archival"
        );
        // A job listed as finished must be one history can already remove.
        // Until the archive commits, the row is retiring and says the job is
        // being finished, with its final figures and folder; the status it
        // ended with is kept beside it for the pipeline alone. The write that
        // removes the row and lists the job in history publishes the finished
        // status, and the event is sent from inside that write, so a
        // subscriber reacting to it finds the job finished in history and
        // gone from the queue.
        self.shared_state.queue.write(|inner| {
            let index = inner.job_position(job_id).unwrap_or_else(|| {
                inner.push_job(crate::pipeline::queue::JobRow::new(finished.clone()));
                inner.jobs.len() - 1
            });
            let mut row = inner.row_mut_at(index);
            let finishing = JobStatus::PostProcessing;
            let (download_state, post_state, run_state) =
                crate::jobs::model::runtime_lanes_from_status_snapshot(&finishing);
            row.report.job = JobInfo {
                status: finishing,
                download_state,
                post_state,
                run_state,
                error: None,
                ..finished.clone()
            };
            row.report.finished_status = Some(finished.status.clone());
            row.report.retiring = true;
            crate::pipeline::queue::Change::changed(())
        });
        self.purge_terminal_job_runtime(job_id);
        self.publish_terminal_event_after_archive(
            job_id,
            Some(finished),
            archived,
            raised,
            terminal_event,
        );
    }

    // Hold the terminal event until the history archive has committed, so the
    // row is queryable the moment the event is observed. A lost acknowledgement
    // retains the queue row for recovery and never publishes a false completion.
    fn publish_terminal_event_after_archive(
        &self,
        job_id: JobId,
        finished: Option<JobInfo>,
        archived: oneshot::Receiver<()>,
        raised: Option<RaisedEvent>,
        terminal_event: Option<PipelineEvent>,
    ) {
        let event_tx = self.event_tx.clone();
        let queue = self.shared_state.queue.clone();
        let db = self.db.clone();
        let keeper = terminal_event
            .as_ref()
            .and_then(|_| self.db.job_event_rows_keeper());
        // An archive the database has no room for is kept by the writer and
        // answers here once room is made; the writer tells the pipeline of
        // it, not this task.
        tokio::spawn(async move {
            if archived.await.is_err() {
                tracing::error!(job_id = job_id.0, "history archive completion was lost");
                return;
            }
            if let Some(raised) = raised {
                drop(db.admit_queue_script_event(raised, false));
            }
            // The job's event list is final once its terminal event is
            // heard: the subscriber that keeps the rows commits every row
            // sent before this event, and this event's own, first. Only this
            // task waits; with no subscriber, or one gone, the event goes.
            if let (Some(event), Some(keeper)) = (&terminal_event, keeper)
                && let Some(written) = keeper.settle(event.clone()).await
            {
                let _ = written.await;
            }
            queue.write(|inner| {
                inner.remove_job(job_id);
                if let Some(job) = finished {
                    queue.add_history(inner, job);
                }
                if let Some(event) = terminal_event {
                    let _ = event_tx.send(event);
                }
                crate::pipeline::queue::Change::changed(())
            });
        });
    }
}

// The name a delivered file has in the output folder, as `renames` left it.
fn final_names(renames: &[crate::ingest::FileRename]) -> impl Fn(&str) -> String + '_ {
    let normalize = |name: &str| name.replace('\\', "/");
    let renamed: HashMap<String, &str> = renames
        .iter()
        .map(|rename| (normalize(&rename.from), rename.to.as_str()))
        .collect();
    // A name renamed more than once follows each rename, at most as many
    // steps as there are renames.
    move |name| {
        let mut name = normalize(name);
        for _ in 0..renames.len() {
            match renamed.get(&name) {
                Some(to) if normalize(to) != name => name = normalize(to),
                _ => break,
            }
        }
        name
    }
}

// The files a delivery left whole in its output, under the names `renames`
// gave them. `undelivered` are those a failed move did not put there.
fn whole_output_files(
    delivery: &crate::pipeline::graph::status::Delivery,
    renames: &[crate::ingest::FileRename],
    undelivered: Option<&HashSet<String>>,
) -> DeliveredFiles {
    let final_name = final_names(renames);
    DeliveredFiles::of(
        delivery
            .files
            .iter()
            .filter(|file| {
                file.whole && undelivered.is_none_or(|missing| !missing.contains(&file.name))
            })
            .map(|file| final_name(&file.name)),
    )
}

// The files a delivery left in its output that a cross-seed may be made of,
// under the names `renames` gave them: whole ones someone can use, each of a
// known length. `undelivered` are those a failed move did not put there.
fn cross_seed_sources(
    delivery: &crate::pipeline::graph::status::Delivery,
    renames: &[crate::ingest::FileRename],
    undelivered: Option<&HashSet<String>>,
) -> Vec<SourceFile> {
    let final_name = final_names(renames);
    delivery
        .files
        .iter()
        .filter(|file| {
            file.whole
                && usable_output(&file.name)
                && undelivered.is_none_or(|missing| !missing.contains(&file.name))
        })
        .filter_map(|file| {
            Some(SourceFile {
                path: final_name(&file.name),
                length: file.length?,
            })
        })
        .collect()
}

// The files a delivery left in its output that are not whole, relative to the
// output folder, under the names `renames` gave them, in order: damaged,
// unrepaired, unchecked and withheld files, and any other file it delivered
// as it stands. Files it never wrote (unnamed, removed) are not listed.
pub(crate) fn incomplete_output_files(
    delivery: &crate::pipeline::graph::status::Delivery,
    renames: &[crate::ingest::FileRename],
) -> Vec<String> {
    let final_name = final_names(renames);
    let mut names: Vec<String> = delivery
        .damaged
        .iter()
        .chain(&delivery.unrepaired)
        .chain(&delivery.unchecked)
        .chain(delivery.withheld.iter().map(|(name, _)| name))
        .chain(
            delivery
                .files
                .iter()
                .filter(|file| !file.whole)
                .map(|file| &file.name),
        )
        .map(|name| final_name(name))
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

#[cfg(test)]
mod incomplete_output_files_tests {
    use super::{incomplete_output_files, whole_output_files};
    use crate::ingest::FileRename;
    use crate::pipeline::graph::status::Delivery;
    use crate::pipeline::graph::status::claims::Delivered;
    use crate::post_processing::facts::DeliveredFiles;

    fn delivered(name: &str, whole: bool) -> Delivered {
        Delivered {
            name: name.to_string(),
            from: name.to_string(),
            depth: 0,
            whole,
            length: Some(7),
            crc32: None,
        }
    }

    #[test]
    fn lists_every_file_left_not_whole_under_its_final_name() {
        let delivery = Delivery {
            whole: vec!["Show.S01E01.mkv".into(), "Show.S01E03.mkv".into()],
            damaged: vec!["Show.S01E02.mkv".into()],
            unrepaired: vec!["sub\\Show.S01E04.mkv".into()],
            unchecked: vec!["extra.bin".into()],
            unnamed: vec!["never-arrived.bin".into()],
            removed: vec!["sample.exe".into()],
            files: vec![
                delivered("Show.S01E01.mkv", true),
                delivered("Show.S01E02.mkv", false),
                delivered("sub\\Show.S01E04.mkv", false),
                delivered("extra.bin", false),
                delivered("Show.S01E03.mkv", true),
            ],
            ..Delivery::default()
        };
        let renames = [FileRename {
            from: "Show.S01E02.mkv".into(),
            to: "Renamed.S01E02.mkv".into(),
            full_name: String::new(),
        }];
        assert_eq!(
            incomplete_output_files(&delivery, &renames),
            vec![
                "Renamed.S01E02.mkv".to_string(),
                "extra.bin".to_string(),
                "sub/Show.S01E04.mkv".to_string(),
            ]
        );
    }

    #[test]
    fn a_whole_delivery_lists_nothing() {
        let delivery = Delivery {
            whole: vec!["Movie.mkv".into()],
            files: vec![delivered("Movie.mkv", true)],
            ..Delivery::default()
        };
        assert!(incomplete_output_files(&delivery, &[]).is_empty());
    }

    #[test]
    fn whole_files_are_named_as_the_renames_left_them() {
        let delivery = Delivery {
            files: vec![
                delivered("sub\\first.bin", true),
                delivered("second.bin", false),
                delivered("third.bin", true),
            ],
            ..Delivery::default()
        };
        let renames = [FileRename {
            from: "third.bin".into(),
            to: "renamed.bin".into(),
            full_name: String::new(),
        }];
        assert_eq!(
            whole_output_files(&delivery, &renames, None),
            DeliveredFiles::of(["sub/first.bin".to_string(), "renamed.bin".to_string()])
        );
        // A file a failed move left behind is not in the output.
        assert_eq!(
            whole_output_files(
                &delivery,
                &renames,
                Some(&std::collections::HashSet::from(["sub\\first.bin".into()]))
            ),
            DeliveredFiles::of(["renamed.bin".to_string()])
        );
    }
}
