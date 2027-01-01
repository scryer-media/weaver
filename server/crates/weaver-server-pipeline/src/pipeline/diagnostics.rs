// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A read-only snapshot of pipeline state that no other surface exposes.
//
// Everything here is copied out of the pipeline actor while it is blocked on
// the reply channel, so the rules are the same as for any other command
// handler: read fields, allocate bounded amounts, and never touch disk or the
// network. Nothing in this module may mutate pipeline state — a diagnostics
// read that changes what it is measuring is worse than no diagnostics at all.
//
// The snapshot exists because the fields that explain a stalled queue — the
// pressure latches, the deferred refill backlog, the per-job queue lengths —
// live inside the actor and are reachable nowhere else. The counters that are
// already published as metrics are folded in too, so one artefact answers the
// whole question rather than needing to be read alongside a scrape.

use serde::{Deserialize, Serialize};

use super::Pipeline;
use crate::jobs::JobStatus;
use crate::jobs::stored_word::{StoredWord, closed_word};
use crate::jobs::wait_reason::WaitCode;
use crate::pipeline::nzb_admission::SlotCode;
use weaver_server_base::closed_words::closed_words;
use weaver_server_base::operations::storage::StorageKind;
use weaver_server_base::runtime::tuning::TunedParameters;

// Everything the diagnostics package records about the running pipeline.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineDiagnostics {
    pub captured_at_epoch_ms: f64,
    pub tuner: TunerDiagnostics,
    pub pressure: PressureDiagnostics,
    pub global_paused: bool,
    pub scheduled_pause: bool,
    // Absent from older packets, which read as zeroes.
    #[serde(default)]
    pub slots: SlotDiagnostics,
    pub articles_in_flight: usize,
    pub active_download_connections: usize,
    pub active_completion_critical_connections: usize,
    pub active_recovery: usize,
    pub hot_dispatch_job: Option<u64>,
    pub nntp_handoff_draining: bool,
    pub pool_generation: u64,
    pub jobs: Vec<JobPipelineDiagnostics>,
    pub pool: Vec<PoolServerDiagnostics>,
    pub lanes: LaneDiagnostics,
    pub memory: MemoryDiagnostics,
    // Absent from older packets, which read as no volume.
    #[serde(default)]
    pub volumes: Vec<VolumeDiagnostics>,
}

closed_words! {
    // How the next article's server group was picked.
    ProviderSelection {
        // Another selection held the policy.
        Contended => "selection_contended",
        NoneEligible => "no_eligible_provider",
        // Servers that lack the article are left out.
        ArticleFallback => "article_fallback",
        HighestPriority => "highest_available_priority",
    }
}

closed_words! {
    // How the restart checkpoint treats the next primary article.
    CheckpointStanding {
        NoQueuedPrimary => "no_queued_primary",
        NotEnforced => "not_enforced",
        RecoveryExempt => "recovery_exempt",
        WithinLimit => "within_limit",
        ProgressArticle => "progress_article",
        WaitingForPipeline => "waiting_for_pipeline",
    }
}

closed_word!(ProviderSelection);
closed_word!(CheckpointStanding);

// The download slots as the admission walk holds them.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SlotDiagnostics {
    pub held: usize,
    // Slot writes queued to the database that have not answered: taking a
    // slot, and letting one go.
    pub take_writes_out: usize,
    pub release_writes_out: usize,
    // No job starts while a restart's restores are still coming in.
    pub restores_waiting: bool,
    // Jobs whose install read is out.
    pub installing: usize,
}

// Tuner-owned concurrency parameters and the connection ceiling they respect.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TunerDiagnostics {
    #[serde(flatten)]
    pub params: TunedParameters,
    // Sum of the configured connections across every active server, as the
    // last NNTP activation reported it.
    pub configured_connections: Option<usize>,
    // Size of the owned download lane pool.
    pub owned_lane_workers: usize,
}

// Byte-pressure limits and the latches they drive.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PressureDiagnostics {
    pub write_buf_max_pending: usize,
    pub decode_backlog_budget_bytes: usize,
    pub write_backlog_budget_bytes: usize,
    pub download_decode_hard_pressure_latched: bool,
    pub download_write_hard_pressure_latched: bool,
    // How long downloads have been blocked by hard pressure, if they are.
    pub hard_stall_seconds: Option<f64>,
    pub write_buffered_bytes: usize,
    pub write_buffered_segments: usize,
    pub decode_pending: usize,
    pub decode_pending_bytes: u64,
    pub decode_active_bytes: u64,
    pub write_pending_bytes: u64,
    pub decode_pressure_soft_limit_bytes: u64,
    pub decode_pressure_hard_limit_bytes: u64,
    pub write_pressure_soft_limit_bytes: u64,
    pub write_pressure_hard_limit_bytes: u64,
    pub uu_spooled_bytes: usize,
    pub uu_spooled_segments: usize,
    pub uu_parked_segments: usize,
}

// Per-job queue depths and in-flight work.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobPipelineDiagnostics {
    pub job_id: u64,
    #[serde(default)]
    pub next_article_eligible_priority: Option<u32>,
    #[serde(default)]
    pub next_article_eligible_backfill: Option<bool>,
    #[serde(default)]
    pub reserved_article_demand: usize,
    #[serde(default)]
    pub provider_selection_reason: Option<StoredWord<ProviderSelection>>,
    pub status: JobStatus,
    pub download_queue_len: usize,
    pub recovery_queue_len: usize,
    pub articles_in_flight: usize,
    pub active_download_connections: usize,
    pub active_decodes: usize,
    pub pending_retries: usize,
    pub pending_released_results: usize,
    pub pending_released_result_bytes: u64,
    pub in_download_pass: bool,
    pub finalizing_download: bool,
    pub download_wait_reason: Option<StoredWord<WaitCode>>,
    pub download_wait_pending: Option<usize>,
    // Where the job stands with its download slot. Absent from older
    // packets.
    #[serde(default)]
    pub slot: Option<StoredWord<SlotCode>>,
    // For a job kept from starting for the disk: what it needs there, and
    // what the disk leaves, or the most it ever holds.
    #[serde(default)]
    pub slot_disk_need_bytes: Option<u64>,
    #[serde(default)]
    pub slot_disk_room_bytes: Option<u64>,
    // Optional so older diagnostic packets deserialize as unknown, not zero.
    #[serde(default)]
    pub accepted_download_bytes: Option<u64>,
    #[serde(default)]
    pub durable_download_floor_bytes: Option<u64>,
    // Current undurable estimate plus the next queued primary article, if any.
    #[serde(default)]
    pub projected_undurable_download_bytes: Option<u64>,
    #[serde(default)]
    pub checkpoint_lead_limit_bytes: Option<u64>,
    // Admission for the next primary article; no queue or retry state is changed.
    #[serde(default)]
    pub checkpoint_admission: Option<StoredWord<CheckpointStanding>>,
    // Central infrastructure queue only; ordinary article retries are separate.
    #[serde(default)]
    pub infrastructure_retries_timed: Option<usize>,
    #[serde(default)]
    pub infrastructure_retries_indefinite: Option<usize>,
    #[serde(default)]
    pub infrastructure_retry_next_deadline_epoch_ms: Option<f64>,
    // The segment with the longest run of established-transport failures, and
    // the run's length: the article to suspect when a server never recovers.
    #[serde(default)]
    pub worst_transport_failure_segment: Option<String>,
    #[serde(default)]
    pub worst_transport_failure_streak: Option<u32>,
}

// Connection leases held against one configured server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PoolServerDiagnostics {
    pub server_index: usize,
    pub address: String,
    pub configured_connections: usize,
    pub available_permits: usize,
    pub leased_connections: usize,
    pub over_limit: bool,
    pub physical_slots: usize,
    pub physical_limit: usize,
    pub dialing_sockets: usize,
    pub owned_idle_sockets: usize,
    pub closing_sockets: usize,
    pub provider_refusals: u64,
    pub local_admission_denials: u64,
    pub recovery_epoch: u64,
    pub recovery_probe_id: Option<u64>,
    pub recovery_next_attempt_ms: Option<u64>,
    pub recovery_quarantined: bool,
}

// Where this process's memory is, in the terms the pipeline can account for.
//
// The resident set is the whole process; the rest are the pieces of it the
// download side owns, so a bundle shows both the total and how much of it is
// explained.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryDiagnostics {
    // Working set on Windows, resident set elsewhere. `None` on a platform
    // that cannot answer cheaply.
    pub process_resident_bytes: Option<u64>,
    // Raw article bytes dispatched to lanes and not yet answered.
    pub lane_inflight_bytes: u64,
    pub jobs_eligible: usize,
    pub jobs_hot: usize,
}

// One volume the download side writes to, as the disk owner holds it: no
// disk is looked at for a packet.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolumeDiagnostics {
    // The mount path or drive root.
    pub label: String,
    pub storage_kind: StoredWord<StorageKind>,
    pub device: Option<u64>,
    // Bytes per second inside write calls over the last window; zero until
    // measured.
    pub write_rate_bytes_per_second: u64,
    // Bytes waiting in memory for the volume's writer.
    pub buffered_bytes: u64,
    // Bytes counted against the volume's hard limit now (leased, being
    // decoded, waiting for the writer), the most ever counted, and the
    // limit; zero for a volume not sized.
    #[serde(default)]
    pub counted_bytes: u64,
    #[serde(default)]
    pub peak_counted_bytes: u64,
    #[serde(default)]
    pub buffer_limit_bytes: u64,
    pub written_bytes_total: u64,
    // Time spent inside write calls.
    pub write_seconds_total: f64,
    // Write calls made, and how many of them did not start where the
    // previous write to the same file ended.
    pub write_calls_total: u64,
    pub write_seeks_total: u64,
}

impl From<weaver_server_base::operations::instrumentation::VolumeSnapshot> for VolumeDiagnostics {
    fn from(volume: weaver_server_base::operations::instrumentation::VolumeSnapshot) -> Self {
        Self {
            label: volume.label,
            storage_kind: volume.kind.into(),
            device: volume.device,
            write_rate_bytes_per_second: volume.write_rate,
            buffered_bytes: volume.buffered_bytes,
            counted_bytes: volume.counted_bytes,
            peak_counted_bytes: volume.peak_bytes,
            buffer_limit_bytes: volume.buffer_limit_bytes,
            written_bytes_total: volume.written_bytes,
            write_seconds_total: volume.write_nanos as f64 / 1e9,
            write_calls_total: volume.write_calls,
            write_seeks_total: volume.write_seeks,
        }
    }
}

// Download lane occupancy, taken from the published lane counters.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LaneDiagnostics {
    pub active: usize,
    pub sequential: usize,
    pub pipeline_depth2: usize,
    pub pipeline_depth4: usize,
    pub pipeline_depth8: usize,
    pub idle: usize,
    pub awaiting_work: usize,
    pub binding_server: usize,
    pub acquired: usize,
    pub issuing: usize,
    pub draining: usize,
    pub yield_after_batch: usize,
    pub parking: usize,
    pub recovering: usize,
}

// What the queue's shared rows say about the pipeline's work, read without
// the pipeline answering: one pass over the rows under the queue's lock, the
// same read the metrics scrape makes for its job counts.
#[derive(Debug, Clone, PartialEq)]
pub struct QueueStateCounts {
    // Queued jobs in each status, in `JOB_STATUS_KEYS` order.
    pub jobs_by_status: crate::operations::metrics_store::JobStatusCounts,
    pub jobs: usize,
    pub max_concurrent_nzbs: usize,
    // How many queued jobs the pipeline keeps installed for that slot limit.
    pub queue_window: usize,
    pub global_paused: bool,
    pub scheduled_pause: bool,
}

impl QueueStateCounts {
    pub(crate) fn read(inner: &crate::pipeline::queue::QueueInner) -> Self {
        let max_concurrent_nzbs = inner
            .globals
            .max_concurrent_nzbs
            .unwrap_or(crate::settings::model::DEFAULT_MAX_CONCURRENT_NZBS)
            .get() as usize;
        Self {
            jobs_by_status: crate::operations::metrics_store::JobStatusCounts::from_statuses(
                inner.jobs.iter().map(|row| &row.report.job.status),
            ),
            jobs: inner.jobs.len(),
            max_concurrent_nzbs,
            queue_window: super::queue_window::window_size(max_concurrent_nzbs),
            global_paused: inner
                .globals
                .holds
                .stops(crate::jobs::HoldOwner::All, false),
            scheduled_pause: inner
                .globals
                .holds
                .reason(crate::jobs::HoldOwner::All, false)
                == Some(crate::jobs::HoldOrigin::Scheduled),
        }
    }
}

impl Pipeline {
    // Copy the read-only diagnostics snapshot out of the actor.
    //
    // Diagnostics reads must not advance the independent rate windows.
    pub(crate) fn diagnostics_snapshot(&self) -> PipelineDiagnostics {
        let metrics = self.metrics.raw_snapshot();
        let now = std::time::Instant::now();
        let retry_now = tokio::time::Instant::now();
        let captured_at_epoch_ms = crate::jobs::epoch_ms_now();
        // One pass over retries, with allocation bounded by jobs rather than
        // articles. The large queues in a stall must not expand the packet.
        let mut retries = std::collections::HashMap::new();
        for (deadline, retry) in self.infrastructure_retries.iter_with_deadlines() {
            let summary = retries
                .entry(retry.work.segment_id.file_id.job_id)
                .or_insert((0usize, 0usize, None::<tokio::time::Instant>));
            if let Some(deadline) = deadline {
                summary.0 += 1;
                summary.2 = Some(summary.2.map_or(deadline, |next| next.min(deadline)));
            } else {
                summary.1 += 1;
            }
        }

        let mut transport_streaks = std::collections::HashMap::new();
        for (segment_id, streak) in &self.transport_failure_streaks {
            let worst = transport_streaks
                .entry(segment_id.file_id.job_id)
                .or_insert((*segment_id, streak.failures));
            if streak.failures > worst.1 {
                *worst = (*segment_id, streak.failures);
            }
        }

        let provider_policy = Some(self.nntp.pool().provider_policy());
        let slots: std::collections::HashMap<_, _> = self
            .slot_standings(self.jobs.keys().copied())
            .into_iter()
            .collect();
        let mut jobs: Vec<JobPipelineDiagnostics> = self
            .jobs
            .iter()
            .map(|(job_id, state)| {
                let wait = self.download_wait_by_job.get(job_id);
                let checkpoint = self.checkpoint_admission(*job_id);
                let next = state
                    .articles
                    .download_queue()
                    .and_then(|queue| queue.peek_first_matching(|work| !work.is_recovery));
                let (timed, indefinite, deadline) =
                    retries.get(job_id).copied().unwrap_or_default();
                let group = next.and_then(|work| {
                    provider_policy.as_ref()?.eligible_group(
                        work.exclude_servers,
                        self.compute_job_retention_excludes(*job_id),
                        Self::bandwidth_reservation_estimate(work.byte_estimate),
                    )
                });
                JobPipelineDiagnostics {
                    job_id: job_id.0,
                    next_article_eligible_priority: group.map(|group| group.priority),
                    next_article_eligible_backfill: group.map(|group| group.backfill),
                    reserved_article_demand: self
                        .download_lane_owners
                        .values()
                        .flat_map(|lane| lane.outstanding.keys())
                        .filter(|segment| segment.file_id.job_id == *job_id)
                        .count(),
                    provider_selection_reason: next.map(|work| {
                        if provider_policy.is_none() {
                            ProviderSelection::Contended
                        } else if group.is_none() {
                            ProviderSelection::NoneEligible
                        } else if !work.exclude_servers.is_empty() {
                            ProviderSelection::ArticleFallback
                        } else {
                            ProviderSelection::HighestPriority
                        }
                        .into()
                    }),
                    status: state.status.clone(),
                    download_queue_len: state.articles.queued_download_len(),
                    recovery_queue_len: state.articles.queued_recovery_len(),
                    articles_in_flight: self
                        .articles_in_flight_by_job
                        .get(job_id)
                        .copied()
                        .unwrap_or(0),
                    active_download_connections: self
                        .active_download_connections_by_job
                        .get(job_id)
                        .copied()
                        .unwrap_or(0),
                    active_decodes: self.active_decodes_by_job.get(job_id).copied().unwrap_or(0),
                    pending_retries: self
                        .pending_retries_by_job
                        .get(job_id)
                        .copied()
                        .unwrap_or(0),
                    pending_released_results: self
                        .pending_released_download_results_by_job
                        .get(job_id)
                        .copied()
                        .unwrap_or(0),
                    pending_released_result_bytes: self
                        .pending_released_download_result_bytes_by_job
                        .get(job_id)
                        .copied()
                        .unwrap_or(0),
                    in_download_pass: self.active_download_passes.contains(job_id),
                    finalizing_download: self.jobs_finalizing_download.contains(job_id),
                    download_wait_reason: wait.map(|wait| wait.reason.into()),
                    download_wait_pending: wait.map(|wait| wait.pending_count),
                    slot: slots.get(job_id).map(|slot| slot.code().into()),
                    slot_disk_need_bytes: slots.get(job_id).and_then(|slot| slot.disk_figures().0),
                    slot_disk_room_bytes: slots.get(job_id).and_then(|slot| slot.disk_figures().1),
                    accepted_download_bytes: Some(state.downloaded_bytes),
                    durable_download_floor_bytes: Some(
                        self.durable_download_floor_bytes_for_job(*job_id),
                    ),
                    projected_undurable_download_bytes: Some(
                        self.estimated_undurable_download_bytes_for_job(*job_id)
                            .saturating_add(next.map_or(0, |work| work.byte_estimate as u64)),
                    ),
                    checkpoint_lead_limit_bytes: Some(Self::restart_durable_lead_limit_bytes()),
                    checkpoint_admission: Some(
                        next.map_or(CheckpointStanding::NoQueuedPrimary, |work| {
                            checkpoint.decision(&work, &[]).into()
                        })
                        .into(),
                    ),
                    worst_transport_failure_segment: transport_streaks
                        .get(job_id)
                        .map(|(segment_id, _)| segment_id.to_string()),
                    worst_transport_failure_streak: transport_streaks
                        .get(job_id)
                        .map(|(_, failures)| *failures),
                    infrastructure_retries_timed: Some(timed),
                    infrastructure_retries_indefinite: Some(indefinite),
                    infrastructure_retry_next_deadline_epoch_ms: deadline.map(|deadline| {
                        if deadline >= retry_now {
                            captured_at_epoch_ms
                                + deadline.duration_since(retry_now).as_secs_f64() * 1000.0
                        } else {
                            captured_at_epoch_ms
                                - retry_now.duration_since(deadline).as_secs_f64() * 1000.0
                        }
                    }),
                }
            })
            .collect();
        jobs.sort_by_key(|job| job.job_id);

        let pool = self.shared_state.nntp_pool().map_or_default(|pool| {
            (0..pool.server_count())
                .map(|index| {
                    let (available_permits, configured_connections) = pool.server_load(index);
                    let sockets = pool.socket_budget_snapshot(index);
                    let recovery = pool.recovery_snapshot(index);
                    PoolServerDiagnostics {
                        server_index: index,
                        address: pool.server_address(weaver_nntp::ServerId(index)),
                        configured_connections,
                        available_permits,
                        leased_connections: configured_connections
                            .saturating_sub(available_permits),
                        over_limit: pool.is_over_limit(weaver_nntp::ServerId(index)),
                        physical_slots: sockets.physical,
                        physical_limit: sockets.limit,
                        dialing_sockets: sockets.dialing,
                        owned_idle_sockets: sockets.owned_idle,
                        closing_sockets: sockets.closing,
                        provider_refusals: sockets.provider_refusals,
                        local_admission_denials: sockets.local_denials,
                        recovery_epoch: recovery.epoch,
                        recovery_probe_id: recovery.probe_id,
                        recovery_next_attempt_ms: recovery
                            .remaining
                            .map(|remaining| remaining.as_millis().try_into().unwrap_or(u64::MAX)),
                        recovery_quarantined: recovery.quarantined,
                    }
                })
                .collect()
        });

        PipelineDiagnostics {
            captured_at_epoch_ms,
            tuner: TunerDiagnostics {
                params: self.tuner.params().clone(),
                configured_connections: self
                    .shared_state
                    .nntp_runtime_activation()
                    .map(|activation| activation.configured_connections),
                owned_lane_workers: self.owned_download_lane_pool.worker_count(),
            },
            pressure: PressureDiagnostics {
                write_buf_max_pending: self.write_buf_max_pending,
                decode_backlog_budget_bytes: self.decode_backlog_budget_bytes,
                write_backlog_budget_bytes: self.write_backlog_budget_bytes,
                download_decode_hard_pressure_latched: self.download_decode_hard_pressure_latched,
                download_write_hard_pressure_latched: self.download_write_hard_pressure_latched,
                hard_stall_seconds: self
                    .download_pressure_hard_stall_started_at
                    .map(|started| now.saturating_duration_since(started).as_secs_f64()),
                write_buffered_bytes: self.write_buffered_bytes,
                write_buffered_segments: self.write_buffered_segments,
                decode_pending: metrics.decode_pending,
                decode_pending_bytes: metrics.decode_pending_bytes,
                decode_active_bytes: metrics.decode_active_bytes,
                write_pending_bytes: metrics.write_pending_bytes,
                decode_pressure_soft_limit_bytes: metrics.decode_pressure_soft_limit_bytes,
                decode_pressure_hard_limit_bytes: metrics.decode_pressure_hard_limit_bytes,
                write_pressure_soft_limit_bytes: metrics.write_pressure_soft_limit_bytes,
                write_pressure_hard_limit_bytes: metrics.write_pressure_hard_limit_bytes,
                uu_spooled_bytes: self.uu_spooled_bytes,
                uu_spooled_segments: self.uu_spooled_segments,
                uu_parked_segments: self.uu_parked_segments,
            },
            global_paused: self.shared_state.is_paused(),
            scheduled_pause: self.global_pause() == Some(crate::jobs::HoldOrigin::Scheduled),
            slots: SlotDiagnostics {
                held: self.nzb_admitted.len(),
                take_writes_out: self.nzb_admitting.len(),
                release_writes_out: self.nzb_releasing.len(),
                restores_waiting: self.restores_waiting,
                installing: self.installing.len(),
            },
            articles_in_flight: self.articles_in_flight,
            active_download_connections: self.active_download_connections,
            active_completion_critical_connections: self.active_completion_critical_connections,
            active_recovery: self.active_recovery,
            hot_dispatch_job: self.current_hot_job().map(|job_id| job_id.0),
            nntp_handoff_draining: self.nntp_handoff_draining,
            pool_generation: self.pool_generation,
            jobs,
            pool,
            lanes: LaneDiagnostics {
                active: metrics.download_lanes_active,
                sequential: metrics.download_lanes_sequential_active,
                pipeline_depth2: metrics.download_lanes_depth2_active,
                pipeline_depth4: metrics.download_lanes_depth4_active,
                pipeline_depth8: metrics.download_lanes_depth8_active,
                idle: metrics.download_lanes_idle_active,
                awaiting_work: metrics.download_lanes_awaiting_work_active,
                binding_server: metrics.download_lanes_binding_server_active,
                acquired: metrics.download_lanes_acquired_active,
                issuing: metrics.download_lanes_issuing_active,
                draining: metrics.download_lanes_draining_active,
                yield_after_batch: metrics.download_lanes_yield_after_batch_active,
                parking: metrics.download_lanes_parking_active,
                recovering: metrics.download_lanes_recovering_active,
            },
            memory: MemoryDiagnostics {
                process_resident_bytes:
                    weaver_server_base::runtime::process_metrics::resident_memory_bytes(),
                lane_inflight_bytes: metrics.download_lane_inflight_bytes,
                jobs_eligible: metrics.download_jobs_eligible,
                jobs_hot: metrics.download_jobs_hot,
            },
            volumes: self
                .storage_capacity
                .volume_snapshots()
                .into_iter()
                .map(VolumeDiagnostics::from)
                .collect(),
        }
    }
}
