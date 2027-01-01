// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::pipeline::diagnostics::CheckpointStanding;

impl DownloadPipelineBacklog {
    pub(in crate::pipeline::download::worker) fn has_durable_catch_up_work(self) -> bool {
        self.articles_in_flight != 0
            || self.active_decodes != 0
            || self.released_results != 0
            || self.pending_decodes != 0
    }
}

// A single actor-state view shared by work selection and queue availability.
// Parked retries and cached sockets cannot advance the durable byte floor.
#[derive(Clone, Copy)]
pub struct CheckpointAdmission {
    pub enforced: bool,
    pub(in crate::pipeline) undurable_bytes: u64,
    limit: u64,
    can_advance: bool,
    progress_article_in_flight: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CheckpointDecision {
    NotEnforced,
    RecoveryExempt,
    WithinLimit,
    ProgressArticle,
    WaitingForPipeline,
}

impl From<CheckpointDecision> for CheckpointStanding {
    fn from(decision: CheckpointDecision) -> Self {
        match decision {
            CheckpointDecision::NotEnforced => Self::NotEnforced,
            CheckpointDecision::RecoveryExempt => Self::RecoveryExempt,
            CheckpointDecision::WithinLimit => Self::WithinLimit,
            CheckpointDecision::ProgressArticle => Self::ProgressArticle,
            CheckpointDecision::WaitingForPipeline => Self::WaitingForPipeline,
        }
    }
}

impl CheckpointDecision {
    pub fn allows(self) -> bool {
        self != Self::WaitingForPipeline
    }
}

// What a lease being built weighs against the restart checkpoint: the
// payload bytes it carries (recovery is exempt), and whether it holds
// anything at all.
#[derive(Clone, Copy, Default)]
pub(in crate::pipeline) struct CheckpointLease {
    payload_bytes: u64,
    articles: usize,
}

impl CheckpointLease {
    pub(in crate::pipeline) fn of(leased: &[DownloadWork]) -> Self {
        let mut lease = Self::default();
        for work in leased {
            lease.add(work);
        }
        lease
    }

    pub(in crate::pipeline) fn add(&mut self, work: &DownloadWork) {
        if !work.is_recovery {
            self.payload_bytes = self.payload_bytes.saturating_add(work.byte_estimate as u64);
        }
        self.articles += 1;
    }

    fn is_empty(self) -> bool {
        self.articles == 0
    }
}

impl CheckpointAdmission {
    // Whether the checkpoint refuses no article at all.
    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(in crate::pipeline) fn admits_every_article(self) -> bool {
        !self.enforced || self.limit == 0
    }

    // Whether the checkpoint refuses every payload article of the job, of
    // any size, until its durable floor moves: an article sent to close the
    // gap is still out, or the lead is already past the limit while the
    // pipeline holds work that will advance the floor. Answered for the
    // whole job at once, so a held job's queue need not be read to learn it.
    pub(in crate::pipeline) fn holds_every_payload_article(self) -> bool {
        self.enforced
            && self.limit != 0
            && (self.progress_article_in_flight
                || (self.can_advance && self.undurable_bytes > self.limit))
    }

    pub fn decision(self, work: &QueuedWork<'_>, leased: &[DownloadWork]) -> CheckpointDecision {
        self.decision_with_lease(work, CheckpointLease::of(leased))
    }

    // [`Self::decision`] against a lease already summed.
    pub(in crate::pipeline) fn decision_with_lease(
        self,
        work: &QueuedWork<'_>,
        leased: CheckpointLease,
    ) -> CheckpointDecision {
        if !self.enforced || self.limit == 0 {
            return CheckpointDecision::NotEnforced;
        }
        if work.is_recovery {
            return CheckpointDecision::RecoveryExempt;
        }
        if self.holds_every_payload_article() {
            return CheckpointDecision::WaitingForPipeline;
        }
        let projected = self
            .undurable_bytes
            .saturating_add(leased.payload_bytes)
            .saturating_add(work.byte_estimate as u64);
        if projected <= self.limit {
            CheckpointDecision::WithinLimit
        } else if !self.can_advance && leased.is_empty() {
            // One article may close the gap that prevents checkpointing. Once
            // leased, the batch itself reserves this allowance; activation and
            // result/decode accounting carry it until the actor handles it.
            CheckpointDecision::ProgressArticle
        } else {
            CheckpointDecision::WaitingForPipeline
        }
    }
}

impl DownloadPressure {
    pub(in crate::pipeline::download::worker) fn is_hard(self) -> bool {
        self.state == DownloadPressureState::Hard
    }
}

impl Pipeline {
    // Whether ahead-of-cursor UU parking is at one of its aggregate limits.
    //
    // This is the predicate the memory park consults, so it
    // only ever caps on evidence: the byte cap, the segment cap, or a
    // free-space reading (fresh or held from the last good probe) that shows
    // the reserve gone. A filesystem that has never produced a reading does
    // not cap here; it only refuses to *spill* (see
    // [`Self::admit_uu_spill`]), because memory parking never touches it and
    // a probe outage must not stall every UU job's dispatch.
    pub(in crate::pipeline) fn uu_spool_admission_capped(
        &mut self,
        additional_spooled_bytes: usize,
    ) -> bool {
        let available = self.uu_spool_capacity().best_available_bytes();
        self.uu_spool_limits_reached(additional_spooled_bytes, available)
    }

    fn uu_spool_limits_reached(
        &self,
        additional_spooled_bytes: usize,
        available: Option<u64>,
    ) -> bool {
        let byte_limit_reached = self
            .uu_spooled_bytes
            .saturating_add(additional_spooled_bytes)
            > self.uu_spool_max_bytes;
        let segment_limit_reached = self.uu_parked_segments >= self.uu_spool_max_segments;
        let required_free = self
            .uu_spool_min_free_bytes
            .saturating_add(additional_spooled_bytes as u64);
        let free_space_too_low = available.is_some_and(|available| available < required_free);

        byte_limit_reached || segment_limit_reached || free_space_too_low
    }

    // After a refused spill, fetch only known UU cursors until parking can
    // retain the refused bytes. Memory parking remains available to arrivals
    // already in flight, and yEnc retains its ordinary dispatch path.
    pub(in crate::pipeline) fn uu_spool_dispatch_capped(&mut self) -> bool {
        let available = self.uu_spool_capacity().best_available_bytes();
        if let Some(bytes) = self.uu_spool_blocked_spill_bytes {
            let fits_memory =
                self.write_buffered_bytes.saturating_add(bytes) < self.write_backlog_budget_bytes;
            let fits_spool = available.is_some() && !self.uu_spool_limits_reached(bytes, available);
            if fits_memory || fits_spool {
                self.uu_spool_blocked_spill_bytes = None;
            }
        }
        self.uu_spool_limits_reached(0, available) || self.uu_spool_blocked_spill_bytes.is_some()
    }

    // Admit `spilled_bytes` of UU spool to disk, debiting the cached
    // free-space reading so a burst of spills inside one probe interval
    // cannot each see the same headroom.
    //
    // Unlike the memory park, a spill needs a reading to be judged: without
    // one the bytes are refused and the part is requeued, which keeps the
    // spool from writing blind into a filesystem it cannot measure.
    pub(in crate::pipeline) fn admit_uu_spill(&mut self, spilled_bytes: usize) -> bool {
        let admitted = self.admit_spool_bytes(spilled_bytes);
        if !admitted {
            self.uu_spool_blocked_spill_bytes = Some(
                self.uu_spool_blocked_spill_bytes
                    .unwrap_or(0)
                    .max(spilled_bytes),
            );
        }
        admitted
    }

    // Admit `spilled_bytes` of spool against its limits and the measured free
    // space, debiting the reading when they fit. A refusal changes nothing.
    pub(in crate::pipeline) fn admit_spool_bytes(&mut self, spilled_bytes: usize) -> bool {
        let available = self.uu_spool_capacity().best_available_bytes();
        let admitted =
            available.is_some() && !self.uu_spool_limits_reached(spilled_bytes, available);
        if admitted {
            self.uu_spool_debits.debit(spilled_bytes as u64);
        }
        admitted
    }

    // The spool filesystem's reading less the spills admitted against it.
    // Reads the sampler's cache; never touches the filesystem.
    pub(in crate::pipeline) fn uu_spool_capacity(&mut self) -> crate::operations::Capacity {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        if let Some(available) = self.uu_spool_available_bytes_for_test {
            use crate::operations::{Capacity, CapacityReading};
            return match available {
                Some(available_bytes) => Capacity::Known(CapacityReading {
                    available_bytes,
                    total_bytes: u64::MAX,
                    sampled_at: Instant::now(),
                    stale: false,
                }),
                None => Capacity::Unknown,
            };
        }

        self.uu_spool_debits.apply(self.uu_spool_capacity.current())
    }

    pub(in crate::pipeline::download::worker) fn uu_work_closes_cursor(
        cursors: &HashMap<NzbFileId, u32>,
        work: &QueuedWork<'_>,
    ) -> bool {
        // Only identified UU files have a sequential cursor. yEnc and files
        // whose encoding is not yet known retain ordinary dispatch; if an
        // unknown article proves to be UU, decode enforces park admission.
        cursors
            .get(&work.segment_id.file_id)
            .is_none_or(|next| *next == work.segment_id.segment_number)
    }

    pub(in crate::pipeline) fn download_pressure_limits(&self) -> (u64, u64, u64, u64) {
        let decode_hard = (self.decode_backlog_budget_bytes as u64).max(1);
        let decode_soft = (decode_hard.saturating_mul(DOWNLOAD_PRESSURE_SOFT_PERCENT) / 100)
            .max(1)
            .min(decode_hard);
        let write_hard = (self.write_backlog_budget_bytes as u64).max(1);
        let write_soft = (write_hard.saturating_mul(DOWNLOAD_PRESSURE_SOFT_PERCENT) / 100)
            .max(1)
            .min(write_hard);
        (decode_soft, decode_hard, write_soft, write_hard)
    }

    pub(in crate::pipeline::download::worker) fn pressure_reason(
        decode_pressure: bool,
        write_pressure: bool,
    ) -> DownloadPressureReason {
        match (decode_pressure, write_pressure) {
            (true, true) => DownloadPressureReason::DecodeAndWrite,
            (true, false) => DownloadPressureReason::Decode,
            (false, true) => DownloadPressureReason::Write,
            (false, false) => DownloadPressureReason::None,
        }
    }

    pub(in crate::pipeline::download::worker) fn elapsed_ms(started_at: Instant) -> u64 {
        started_at.elapsed().as_millis().min(u128::from(u64::MAX)) as u64
    }

    pub(in crate::pipeline) fn durable_download_floor_bytes_for_job(&self, job_id: JobId) -> u64 {
        let Some(state) = self.jobs.get(&job_id) else {
            return 0;
        };
        // The job's files are written by its graph, whose checkpoint is its
        // barrier: the floor is what the last one settles.
        self.graph_checkpointed_bytes(job_id)
            .unwrap_or(0)
            .max(state.restored_download_floor_bytes)
    }

    // Run the barrier that moves the job's durable floor: its checkpoint.
    pub(in crate::pipeline) fn advance_durable_download_floor(&mut self, job_id: JobId) {
        self.checkpoint_graph_job(job_id);
    }

    pub(in crate::pipeline) fn estimated_undurable_download_bytes_for_job(
        &self,
        job_id: JobId,
    ) -> u64 {
        let Some(state) = self.jobs.get(&job_id) else {
            return 0;
        };
        let durable_floor = self.durable_download_floor_bytes_for_job(job_id);
        // What is in hand is counted as the floor is: each article once, in
        // its decoded bytes. The job's downloaded bytes count every copy
        // decoded, a damaged one and the copy that replaced it alike, so
        // against the floor they would hold copies no checkpoint can ever
        // settle as not durable for good.
        let in_hand = self
            .graph_jobs
            .get(&job_id)
            .map_or(state.downloaded_bytes, |graph| graph.in_hand_bytes());
        let accepted_bytes = in_hand.saturating_sub(durable_floor);
        let speculative_active_items = self
            .articles_in_flight_by_job
            .get(&job_id)
            .copied()
            .unwrap_or(0)
            .saturating_add(
                self.active_decodes_by_job
                    .get(&job_id)
                    .copied()
                    .unwrap_or(0),
            );
        let released_result_bytes = self
            .pending_released_download_result_bytes_by_job
            .get(&job_id)
            .copied()
            .unwrap_or(0);
        accepted_bytes
            .saturating_add((speculative_active_items as u64).saturating_mul(1024 * 1024))
            .saturating_add(released_result_bytes)
    }

    pub(in crate::pipeline::download::worker) fn download_pipeline_backlog_for_job(
        &self,
        job_id: JobId,
    ) -> DownloadPipelineBacklog {
        // Only tests queue undecoded bodies.
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        let pending_decodes = self
            .pending_decode
            .iter()
            .filter(|work| work.segment_id.file_id.job_id == job_id)
            .count();
        #[cfg(not(any(test, feature = "pipeline-test-fixtures")))]
        let pending_decodes = 0;
        DownloadPipelineBacklog {
            articles_in_flight: self
                .articles_in_flight_by_job
                .get(&job_id)
                .copied()
                .unwrap_or(0),
            active_connections: self
                .active_download_connections_by_job
                .get(&job_id)
                .copied()
                .unwrap_or(0),
            active_decodes: self
                .active_decodes_by_job
                .get(&job_id)
                .copied()
                .unwrap_or(0),
            delayed_retries: self
                .pending_retries_by_job
                .get(&job_id)
                .copied()
                .unwrap_or(0),
            released_results: self
                .pending_released_download_results_by_job
                .get(&job_id)
                .copied()
                .unwrap_or(0),
            released_result_bytes: self
                .pending_released_download_result_bytes_by_job
                .get(&job_id)
                .copied()
                .unwrap_or(0),
            pending_decodes,
        }
    }

    pub(in crate::pipeline::download::worker) fn should_enforce_restart_durable_lead(
        &self,
        job_id: JobId,
    ) -> bool {
        self.jobs
            .get(&job_id)
            .is_some_and(|state| state.restored_download_floor_bytes != 0)
    }

    pub fn checkpoint_admission(&self, job_id: JobId) -> CheckpointAdmission {
        let enforced = self.should_enforce_restart_durable_lead(job_id);
        CheckpointAdmission {
            enforced,
            // Ordinary jobs do not use this guard. Keep their per-article
            // admission path free of file and downstream-backlog scans.
            undurable_bytes: if enforced {
                self.estimated_undurable_download_bytes_for_job(job_id)
            } else {
                0
            },
            limit: Self::restart_durable_lead_limit_bytes(),
            can_advance: enforced
                && self
                    .download_pipeline_backlog_for_job(job_id)
                    .has_durable_catch_up_work(),
            progress_article_in_flight: self.checkpoint_progress_articles.contains_key(&job_id),
        }
    }

    pub(super) fn checkpoint_progress_article_for_lease(
        &self,
        lease: &DownloadBatchLease,
    ) -> Option<SegmentId> {
        let first = lease.works.first()?;
        (self
            .checkpoint_admission(lease.job_id)
            .decision(&first.view(), &[])
            == CheckpointDecision::ProgressArticle)
            .then_some(first.segment_id)
    }

    pub(in crate::pipeline) fn finish_checkpoint_progress_article(
        &mut self,
        lane_id: u64,
        segment_id: SegmentId,
    ) {
        let job_id = segment_id.file_id.job_id;
        if self.checkpoint_progress_articles.get(&job_id) == Some(&(lane_id, segment_id)) {
            self.checkpoint_progress_articles.remove(&job_id);
        }
    }

    pub(in crate::pipeline::download) fn note_checkpoint_dispatch_block(&mut self, job_id: JobId) {
        // Preserve the existing wake deadline across repeated availability
        // checks; continually extending it can itself starve a retry wake.
        if self
            .download_restart_durable_lead_retry_after
            .get(&job_id)
            .is_some_and(|ready| *ready > Instant::now())
        {
            return;
        }
        self.metrics
            .download_restart_durable_lead_blocked_total
            .fetch_add(1, Ordering::Relaxed);
        self.download_restart_durable_lead_retry_after.insert(
            job_id,
            Instant::now() + DOWNLOAD_RESTART_DURABLE_LEAD_RETRY_DELAY,
        );
    }

    // Every configured connection is available to downloads, always.
    //
    // Nothing is held back here any more. Two subtractions used to live in
    // this function and both reserved capacity for work that was not asking
    // for it: a bandwidth-derived recovery reserve, whose recovery blocks stay
    // parked until a checkpoint promotes them, and one connection per job
    // running a health probe, which is a handful of STAT round trips that ride
    // the lanes rather than opening a connection of their own. Between them
    // they idled connections for the whole of a job's main download.
    pub(in crate::pipeline::download::worker) fn effective_download_connection_capacity(
        &self,
        configured_max: usize,
    ) -> usize {
        configured_max
    }

    pub(in crate::pipeline::download::worker) fn soft_pressure_dispatch_delay(
        &self,
        pressure: DownloadPressure,
    ) -> Option<Duration> {
        if pressure.state != DownloadPressureState::Soft {
            return None;
        }

        let (decode_soft, decode_hard, write_soft, write_hard) = self.download_pressure_limits();
        let decode_delay =
            Self::soft_pressure_delay_for(pressure.decode_backlog_bytes, decode_soft, decode_hard);
        let write_delay =
            Self::soft_pressure_delay_for(pressure.write_buffered_bytes, write_soft, write_hard);
        decode_delay.max(write_delay)
    }

    pub(in crate::pipeline::download::worker) fn soft_pressure_delay_for(
        bytes: u64,
        soft: u64,
        hard: u64,
    ) -> Option<Duration> {
        if bytes < soft || hard <= soft {
            return None;
        }

        let numerator = bytes.saturating_sub(soft).min(hard - soft);
        let denominator = hard - soft;
        let max_ms = SOFT_PRESSURE_DISPATCH_MAX_DELAY.as_millis() as u64;
        let delay_ms = numerator.saturating_mul(max_ms) / denominator;
        Some(SOFT_PRESSURE_DISPATCH_MIN_DELAY.max(Duration::from_millis(delay_ms.max(1))))
    }

    pub(in crate::pipeline::download::worker) fn update_download_pressure_stall_metrics(
        &mut self,
        state: DownloadPressureState,
    ) {
        if state == DownloadPressureState::Hard {
            let started_at = match self.download_pressure_hard_stall_started_at {
                Some(started_at) => started_at,
                None => {
                    let started_at = Instant::now();
                    self.download_pressure_hard_stall_started_at = Some(started_at);
                    self.metrics
                        .download_pressure_stalls_total
                        .fetch_add(1, Ordering::Relaxed);
                    started_at
                }
            };
            self.metrics
                .download_pressure_current_stall_ms
                .store(Self::elapsed_ms(started_at), Ordering::Relaxed);
            return;
        }

        if let Some(started_at) = self.download_pressure_hard_stall_started_at.take() {
            let elapsed_ms = Self::elapsed_ms(started_at);
            self.metrics
                .download_pressure_stall_duration_ms
                .fetch_add(elapsed_ms, Ordering::Relaxed);
        }
        self.metrics
            .download_pressure_current_stall_ms
            .store(0, Ordering::Relaxed);
    }

    pub fn restart_durable_lead_limit_bytes() -> u64 {
        download_restart_checkpoint_bytes()
            .saturating_mul(DOWNLOAD_RESTART_MAX_DURABLE_LEAD_MULTIPLIER)
    }

    pub(crate) fn primary_download_within_restart_durable_lead(
        &self,
        job_id: JobId,
        work: &DownloadWork,
    ) -> bool {
        self.checkpoint_admission(job_id)
            .decision(&work.view(), &[])
            .allows()
    }

    pub fn refresh_download_pressure(&mut self) -> DownloadPressure {
        let (decode_soft, decode_hard, write_soft, write_hard) = self.download_pressure_limits();
        let released_result_bytes = self
            .pending_released_download_result_bytes_by_job
            .values()
            .copied()
            .fold(0, u64::saturating_add);
        let decode_bytes = self
            .metrics
            .decode_pending_bytes
            .load(Ordering::Relaxed)
            .saturating_add(self.metrics.decode_active_bytes.load(Ordering::Relaxed))
            .saturating_add(released_result_bytes);
        // Shared memory pressure counts resident bytes. UU spill files have
        // their own admission limits and must not pace unrelated yEnc work.
        let write_bytes = self.metrics.write_buffered_bytes.load(Ordering::Relaxed);
        let uu_spool_admission_capped =
            !self.uu_files.is_empty() && self.uu_spool_dispatch_capped();

        if decode_bytes >= decode_hard {
            self.download_decode_hard_pressure_latched = true;
        } else if decode_bytes < decode_soft {
            self.download_decode_hard_pressure_latched = false;
        }
        if write_bytes >= write_hard {
            self.download_write_hard_pressure_latched = true;
        } else if write_bytes < write_soft {
            self.download_write_hard_pressure_latched = false;
        }

        let decode_hard_pressure = self.download_decode_hard_pressure_latched;
        let write_hard_pressure = self.download_write_hard_pressure_latched;
        let decode_soft_pressure = decode_bytes >= decode_soft;
        let write_soft_pressure = write_bytes >= write_soft;

        let (state, reason) = if decode_hard_pressure || write_hard_pressure {
            (
                DownloadPressureState::Hard,
                Self::pressure_reason(decode_hard_pressure, write_hard_pressure),
            )
        } else if decode_soft_pressure || write_soft_pressure {
            (
                DownloadPressureState::Soft,
                Self::pressure_reason(decode_soft_pressure, write_soft_pressure),
            )
        } else {
            (DownloadPressureState::Clear, DownloadPressureReason::None)
        };

        self.metrics
            .decode_pressure_soft_limit_bytes
            .store(decode_soft, Ordering::Relaxed);
        self.metrics
            .decode_pressure_hard_limit_bytes
            .store(decode_hard, Ordering::Relaxed);
        self.metrics
            .write_pressure_soft_limit_bytes
            .store(write_soft, Ordering::Relaxed);
        self.metrics
            .write_pressure_hard_limit_bytes
            .store(write_hard, Ordering::Relaxed);
        self.metrics
            .download_pressure_state
            .store(state.as_code(), Ordering::Relaxed);
        self.metrics
            .download_pressure_reason
            .store(reason.as_code(), Ordering::Relaxed);
        self.update_download_pressure_stall_metrics(state);

        DownloadPressure {
            state,
            reason,
            decode_backlog_bytes: decode_bytes,
            write_buffered_bytes: write_bytes,
            uu_spool_admission_capped,
            decode_hard_limit_bytes: decode_hard,
            write_hard_limit_bytes: write_hard,
        }
    }
}
