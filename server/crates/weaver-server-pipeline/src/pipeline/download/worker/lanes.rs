// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::servers::persistence::ServersPersistenceQueries;

// How often one server's pipeline depth explorer may say what each proof
// pass did: on a busy server the passes come often.
const PIPELINE_DEPTH_LOG_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

impl Pipeline {
    pub(in crate::pipeline) fn bandwidth_reservation_estimate(decoded_bytes: u32) -> u64 {
        let decoded = decoded_bytes as u64;
        decoded.saturating_add(decoded / 16).saturating_add(1024)
    }

    pub(in crate::pipeline::download::worker) fn reserve_rate_limit_for_dispatch(
        &mut self,
        segment_id: SegmentId,
        estimate_bytes: u64,
    ) {
        self.rate_limiter.consume(estimate_bytes);
        self.rate_limit_reservations
            .insert(segment_id, estimate_bytes);
    }

    // The gauge that counts lanes running at this depth. Depths off the rung
    // ladder round down to the rung they behave like.
    fn lane_depth_gauge(&self, mode: DownloadLaneMode) -> &std::sync::atomic::AtomicUsize {
        match mode.depth() {
            0 | 1 => &self.metrics.download_lanes_sequential_active,
            2 | 3 => &self.metrics.download_lanes_depth2_active,
            4..=7 => &self.metrics.download_lanes_depth4_active,
            _ => &self.metrics.download_lanes_depth8_active,
        }
    }

    // Decrement a lane gauge without letting it wrap.
    //
    // The gauges are balanced by construction — every lane carries the mode it
    // was booked under and reports that mode back at each transition and at
    // park — but a gauge is a diagnostic, and a diagnostic that reads
    // `18446744073709551615` because one path lost a transition is worse than
    // one that reads zero.
    fn release_lane_gauge(gauge: &std::sync::atomic::AtomicUsize) {
        let _ = gauge.try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
            Some(count.saturating_sub(1))
        });
    }

    pub(in crate::pipeline) fn note_download_lane_started(&mut self, mode: DownloadLaneMode) {
        debug!(mode = ?mode, "download lane started");
        self.metrics
            .download_lanes_active
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .download_lanes_issuing_active
            .fetch_add(1, Ordering::Relaxed);
        self.lane_depth_gauge(mode).fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::pipeline) fn note_download_lane_released(
        &mut self,
        mode: DownloadLaneMode,
        reason: LaneParkReason,
    ) {
        Self::release_lane_gauge(&self.metrics.download_lanes_active);
        Self::release_lane_gauge(&self.metrics.download_lanes_issuing_active);
        Self::release_lane_gauge(self.lane_depth_gauge(mode));
        match reason {
            LaneParkReason::NoWork => self
                .metrics
                .download_lane_parks_no_work_total
                .fetch_add(1, Ordering::Relaxed),
            LaneParkReason::Pressure => self
                .metrics
                .download_lane_parks_pressure_total
                .fetch_add(1, Ordering::Relaxed),
            LaneParkReason::ProbeYield => self
                .metrics
                .download_lane_parks_probe_yield_total
                .fetch_add(1, Ordering::Relaxed),
            LaneParkReason::Capacity | LaneParkReason::ServerQuota => 0,
            LaneParkReason::Error => self
                .metrics
                .download_lane_parks_error_total
                .fetch_add(1, Ordering::Relaxed),
        };
    }

    // A wire outcome retired this segment: no server has it, or the budget
    // for asking ran out.
    pub(in crate::pipeline) fn book_failed_segment(&mut self, seg_id: SegmentId) -> bool {
        self.book_terminal_segment(seg_id, SegmentTerminalState::Missing)
    }

    // Move a segment into its one terminal state.
    //
    // # Why this is a transition and not an increment
    //
    // `failed_bytes` used to be an accumulator that several paths added to:
    // the terminal booking here, and a health probe that overwrote it with a
    // sampled *projection* over the whole payload. A job could therefore book
    // a projection first and then add real terminal failures on top of it, and
    // job 10220 did exactly that — 1.99 GB of failed bytes against a 1.21 GB
    // job, an impossibility that nothing in the arithmetic could refuse.
    //
    // So the ledger is no longer written to. It is *derived*: a segment enters
    // exactly one terminal state on the pending→terminal edge fired here, and
    // `failed_bytes` is the sum of the declared sizes of the segments holding
    // one, but for an article the feed abandoned: nothing says it is gone, so
    // its bytes are kept apart. The size is the NZB's declaration, never a
    // served size, because a segment that fails has no served size worth the
    // name — and because health has to mean the same thing whatever a hostile
    // server sends.
    //
    // Every path that retires a segment comes through here, including the ones
    // with no wire outcome at all (see the foreign-layout breaker). Returns
    // whether this call is the edge.
    pub fn book_terminal_segment(
        &mut self,
        seg_id: SegmentId,
        terminal_state: SegmentTerminalState,
    ) -> bool {
        if self.try_handle_adoption_sample_failed(seg_id) {
            return false;
        }
        let job_id = seg_id.file_id.job_id;
        if self.segment_already_delivered(seg_id) {
            // Delivery is a terminal state too, and it is held in the assembly
            // bitmap. A late failure result for an ordinal that already landed
            // — a losing racer, a stale retry — must not book bytes the job has
            // on disk.
            return false;
        }
        let declared_bytes = self.health_counted_segment_bytes(seg_id);
        // The state a segment holds is the first one it reached, and a later
        // path must not overwrite it: a retry that exhausts after the article
        // was already ruled missing does not change what happened to it.
        match self.segment_terminal_states.entry(seg_id) {
            std::collections::hash_map::Entry::Occupied(_) => return false,
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(terminal_state);
            }
        }
        let jobs = &self.jobs;
        let given_up = self.given_up.entry(job_id).or_insert_with(|| {
            jobs.get(&job_id)
                .map_or_else(crate::pipeline::post_health::GivenUp::default, |state| {
                    crate::pipeline::post_health::GivenUp::new(&state.spec)
                })
        });
        let failed_before = given_up.failed_bytes();
        given_up.give_up(seg_id, Some(terminal_state), declared_bytes);
        let failed_now = given_up.failed_bytes() - failed_before;
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        crate::pipeline::post_health::note_booked(seg_id, terminal_state);
        self.note_gap_support_fact(seg_id, terminal_state);
        if let Some(state) = self.jobs.get_mut(&job_id) {
            state.failed_bytes = state.failed_bytes.saturating_add(failed_now);
        }
        let uu_released = self.skip_failed_uu_segment(seg_id);
        // This ordinal will not be asked for again, which is the last thing
        // assembly was waiting to know about any damaged bytes it kept: once
        // no cleaner copy can displace them, they end where the part behind
        // them begins. The run stays parked and is released through the
        // ordinary commit path, which cannot run from here.
        //
        // With nothing to measure from, held articles that could only be
        // placed after this one have lost their anchor for good. The run is
        // taken out of the park before any of it is booked, so each booking
        // below finds nothing further to release.
        if uu_released {
            self.pending_unanchored_release.push(seg_id);
        } else {
            self.settle_unanchored_behind(seg_id);
        }
        // The job's root marks the article's range damaged, and its objects
        // rule on the loss.
        self.graph_article_lost(seg_id);
        self.note_adoption_check_segment_failed(seg_id);
        true
    }

    // Whether the assembly already holds this segment's bytes.
    fn segment_already_delivered(&self, seg_id: SegmentId) -> bool {
        self.jobs
            .get(&seg_id.file_id.job_id)
            .and_then(|state| state.articles.assembly()?.file(seg_id.file_id))
            .is_some_and(|file| file.has_segment(seg_id.segment_number))
    }

    // An ordinal no further copy of is coming either still tells the
    // articles held behind it where they start, and they are released through
    // the ordinary commit path once the caller can run it, or it does not and
    // they are given up.
    pub(in crate::pipeline) fn settle_unanchored_behind(&mut self, seg_id: SegmentId) {
        if self.settled_segment_anchors_successor(seg_id) {
            self.pending_unanchored_release.push(seg_id);
        } else {
            for dependent in self.take_unanchored_dependents(seg_id) {
                self.give_up_unanchored(dependent);
            }
        }
    }

    // Whether an ordinal that has just reached a terminal state still tells
    // the part behind it where to start, and something is waiting to be told.
    fn settled_segment_anchors_successor(&self, seg_id: SegmentId) -> bool {
        let Some(successor) = seg_id.segment_number.checked_add(1) else {
            return false;
        };
        if !self
            .unanchored_parked
            .get(&seg_id.file_id)
            .is_some_and(|parked| parked.contains_key(&successor))
        {
            return false;
        }
        self.jobs
            .get(&seg_id.file_id.job_id)
            .and_then(|state| state.articles.assembly()?.file(seg_id.file_id))
            .is_some_and(|file| file.anchor_end_after(seg_id.segment_number, true).is_some())
    }

    // The job's failed bytes as the terminal states alone define them.
    //
    // The running figure on `JobState` is maintained by the single edge in
    // [`Self::book_terminal_segment`], so the two agree by construction; this
    // is what settlement re-derives against rather than trusting the running
    // figure it is about to persist forever.
    pub(in crate::pipeline) fn derived_failed_bytes(&self, job_id: JobId) -> u64 {
        self.given_up
            .get(&job_id)
            .map_or(0, crate::pipeline::post_health::GivenUp::failed_bytes)
    }

    // The failed bytes to write into the terminal record, pinned to what the
    // job could possibly have lost.
    //
    // `failed_bytes <= total_bytes` is not a style preference: job 10220 was
    // archived with 1.99 GB failed against 1.21 GB total, and every consumer
    // downstream — the health percentage, the API's granular failure fields,
    // the automation reading them — silently produced nonsense from it. The
    // derived ledger cannot exceed the total by construction, so a breach here
    // means an invariant broke upstream: say so, and refuse to persist the
    // impossible number either way.
    pub(in crate::pipeline) fn settled_failed_bytes(&self, job_id: JobId, total_bytes: u64) -> u64 {
        let failed_bytes = self
            .jobs
            .get(&job_id)
            .map_or(0, |state| state.failed_bytes)
            .max(self.derived_failed_bytes(job_id));
        debug_assert!(
            failed_bytes <= total_bytes,
            "job {} settled with failed_bytes {failed_bytes} above total_bytes {total_bytes}",
            job_id.0
        );
        if failed_bytes > total_bytes {
            warn!(
                job_id = job_id.0,
                failed_bytes,
                total_bytes,
                "failed bytes exceeded the job size at settlement; clamping the terminal record"
            );
            return total_bytes;
        }
        failed_bytes
    }

    // Unwedge a uuencode file whose cursor is waiting on a part that will
    // never arrive.
    //
    // Sequential assembly has no way past a permanently missing part on its
    // own: every later part's offset is defined by that part's decoded length,
    // which is now unknowable. The choice is to wedge the file forever or to
    // close the gap, and closing it is what both reference downloaders do.
    //
    // The consequence is stated plainly: every part after the hole is written
    // one hole-width early, so the file's bytes past that point are
    // **misaligned**, not merely incomplete. The file is marked damaged and
    // PAR2 is the authority on whether it can be recovered. Without PAR2 the
    // file is simply wrong, which is still better than a job that never
    // finishes — and the damage flag is what tells the truth about it.
    //
    // Returns whether a part parked ahead now sits at the cursor: booking
    // cannot write it, so the caller has it released at the next seam that
    // can.
    pub(in crate::pipeline) fn skip_failed_uu_segment(&mut self, seg_id: SegmentId) -> bool {
        let Some(uu) = self.uu_files.get(&seg_id.file_id) else {
            return false;
        };
        if seg_id.segment_number != uu.next_index.get() {
            // Only the ordinal the cursor is actually waiting on can wedge it.
            // A later failure is passed when the cursor reaches it.
            return false;
        }
        self.pass_given_up_uu(seg_id.file_id);
        self.uu_files
            .get(&seg_id.file_id)
            .is_some_and(|uu| uu.parked.contains_key(&uu.next_index.get()))
    }

    // Drop the job's terminal states, and the ledger derived from them.
    //
    // The two move together on purpose. Clearing the states alone would leave
    // the job carrying bytes nothing accounts for, and the next booking of the
    // same segment — a restarted job re-fetches every one of them — would add
    // those bytes a second time.
    pub(crate) fn clear_terminal_segment_failures(&mut self, job_id: JobId) {
        self.clear_gap_support_facts(job_id);
        self.segment_terminal_states
            .retain(|segment_id, _| segment_id.file_id.job_id != job_id);
        self.given_up.remove(&job_id);
        if let Some(state) = self.jobs.get_mut(&job_id) {
            state.failed_bytes = 0;
        }
        self.files_counted_missing
            .retain(|file_id| file_id.job_id != job_id);
        // A job that ends whole keeps the cause an article recorded; a run
        // under the same id later must not read it back.
        self.semantic_terminal_causes.remove(&job_id);
        self.login_refusals.remove(&job_id);
    }

    pub(in crate::pipeline) fn health_counted_segment_bytes(&self, segment_id: SegmentId) -> u64 {
        self.jobs
            .get(&segment_id.file_id.job_id)
            .and_then(|state| {
                let file_spec = state
                    .spec
                    .files
                    .get(segment_id.file_id.file_index as usize)?;
                file_spec.role.counts_toward_health().then(|| {
                    file_spec
                        .segment(segment_id.segment_number)
                        .map_or(0, |segment| segment.bytes as u64)
                })
            })
            .unwrap_or(0)
    }

    pub(in crate::pipeline::download::worker) fn refill_mode_pressure(
        pressure: DownloadPressure,
    ) -> DownloadPressure {
        if pressure.state == DownloadPressureState::Soft {
            DownloadPressure {
                state: DownloadPressureState::Clear,
                ..pressure
            }
        } else {
            pressure
        }
    }

    pub fn activation_items(lease: &DownloadBatchLease) -> Vec<(SegmentId, NzbFileId, u64)> {
        lease
            .works
            .iter()
            .map(|work| {
                (
                    work.segment_id,
                    work.segment_id.file_id,
                    work.byte_estimate as u64,
                )
            })
            .collect()
    }

    pub(in crate::pipeline::download::worker) fn rollback_download_batch_lease(
        &mut self,
        lease: DownloadBatchLease,
    ) {
        for work in lease.works {
            self.release_lane_work(&work);
            self.enqueue_download_work(work);
        }
        self.update_queue_metrics();
    }

    // Whether a batch that ended unclean is evidence about its server.
    //
    // A batch weaver itself cut short — shutdown, a job cancel, a pause —
    // ended because the lanes were being stopped, and its torn connections say
    // nothing about the depth the server sustains. Only a batch that failed
    // while the job was still meant to be downloading lowers depth, pins the
    // server, or is reported as a failed fetch.
    pub(in crate::pipeline) fn unclean_batch_is_server_fault(&self, job_id: JobId) -> bool {
        self.shared_state.queue.read(|inner| {
            let globals = &inner.globals;
            let stopping = globals.shutting_down || globals.downloads_held();
            let job_stopped = inner.job(job_id).is_none_or(|row| {
                row.intents.cancelled.is_some() || row.intents.paused == Some(true)
            });
            !stopping && !job_stopped
        })
    }

    pub(in crate::pipeline::download::worker) fn record_download_lane_observation(
        &mut self,
        result: &DownloadResult,
    ) {
        let Some(observation) = result.lane_observation.as_ref() else {
            return;
        };
        let Some(server_idx) = observation.server_idx else {
            return;
        };

        let now = Instant::now();
        let pressure_clear = observation.pressure_clear;
        // Asked only of an unclean batch, which is rare: the answer reads the
        // control plane.
        let unclean_server_fault = observation.batch_complete
            && !observation.batch_clean
            && self.unclean_batch_is_server_fault(result.job_id);
        // Every configured server is seeded when the pool is activated, so
        // this is only the fallback for a server that answered before the
        // seeding ran or that the pool grew underneath it. Seeding needs the
        // persisted rung and the connection test's latency; both are cold-path
        // lookups, so they only run for a server the lanes have not seen yet.
        let seed = if self.download_lane_runtime.servers.contains_key(&server_idx) {
            None
        } else {
            Some((
                self.persisted_pipelining_depth(server_idx),
                self.probe_latency(server_idx),
            ))
        };
        if seed.is_some()
            && let Some(stable_id) = self
                .nntp
                .pool()
                .stable_server_id(weaver_nntp::pool::ServerId(server_idx))
        {
            self.download_lane_runtime
                .stable_ids
                .insert(server_idx, stable_id.0);
        }
        let explorer = self
            .download_lane_runtime
            .servers
            .entry(server_idx)
            .or_insert_with(|| {
                let (proven_depth, probe_latency) = seed.unwrap_or_default();
                ServerPipelineExplorer::seeded(proven_depth, probe_latency, None)
            });
        explorer.note_supports_pipelining(observation.supports_pipelining);
        if let Some(latency) = observation.latency_sample {
            explorer.note_latency_sample(latency, observation.cold);
        }
        if let Some(transfer) = observation.transfer {
            explorer.note_transfer(transfer);
        }

        let mut change = None;
        if result.data.is_ok() {
            change = explorer.note_response(
                now,
                observation.mode.depth(),
                observation.payload_bytes,
                observation.policy_elapsed,
                pressure_clear,
                observation.cold,
                observation.fed,
            );
        }

        if observation.mode != DownloadLaneMode::Sequential && observation.batch_complete {
            let depth = observation.mode.depth();
            if observation.batch_clean {
                // The server answered with a later request on the wire, so
                // the batch really ran pipelined.
                change = explorer
                    .note_clean_batch(now, depth, observation.answered_pipelined, result.lane_id)
                    .or(change);
                self.metrics
                    .download_pipeline_trial_success_total
                    .fetch_add(1, Ordering::Relaxed);
            } else if unclean_server_fault {
                change = explorer
                    .note_unclean_batch_at(
                        now,
                        depth,
                        // The server had taken pipelined requests on this
                        // connection before it failed. A connection that
                        // died before answering anything (an idle close, a
                        // restart, an outage) is no strike.
                        observation.answered_pipelined,
                        result.lane_id,
                    )
                    .or(change);
                self.metrics
                    .download_pipeline_trial_failure_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            if observation.unresolved_count > 0 {
                self.metrics
                    .download_pipeline_replay_items_total
                    .fetch_add(observation.unresolved_count, Ordering::Relaxed);
            }
        }

        let Some(change) = change else {
            return;
        };
        let target = explorer.target_rung();
        // See `RungChange::settles_the_rung`: a step up is never written
        // through, and every other outcome is.
        let persist_depth = if change.settles_the_rung() {
            explorer.take_persist_request()
        } else {
            None
        };
        match change {
            RungChange::Stepped { from, to } => {
                self.metrics
                    .download_pipeline_proof_pass_total
                    .fetch_add(1, Ordering::Relaxed);
                weaver_log_throttle::info_throttled!(
                    every = PIPELINE_DEPTH_LOG_INTERVAL,
                    per = (server_idx, "stepped"),
                    server = server_idx,
                    from,
                    to,
                    target,
                    "download pipeline depth stepped"
                );
            }
            RungChange::Kept { depth } => {
                self.metrics
                    .download_pipeline_proof_pass_total
                    .fetch_add(1, Ordering::Relaxed);
                weaver_log_throttle::info_throttled!(
                    every = PIPELINE_DEPTH_LOG_INTERVAL,
                    per = (server_idx, "kept"),
                    server = server_idx,
                    depth,
                    "download pipeline depth kept"
                );
            }
            RungChange::Reverted { from, to } => {
                weaver_log_throttle::info_throttled!(
                    every = PIPELINE_DEPTH_LOG_INTERVAL,
                    per = (server_idx, "reverted"),
                    server = server_idx,
                    from,
                    to,
                    "download pipeline depth reverted; server held"
                );
            }
            RungChange::Dropped { from, to } => {
                self.metrics
                    .download_pipeline_cooldown_total
                    .fetch_add(1, Ordering::Relaxed);
                weaver_log_throttle::info_throttled!(
                    every = PIPELINE_DEPTH_LOG_INTERVAL,
                    per = (server_idx, "dropped"),
                    server = server_idx,
                    from,
                    to,
                    "download pipeline batch was unclean; depth dropped"
                );
            }
            RungChange::PinnedSequential { hold } => {
                self.metrics
                    .download_pipeline_cooldown_total
                    .fetch_add(1, Ordering::Relaxed);
                warn!(
                    server = server_idx,
                    hold_mins = hold.as_secs() / 60,
                    "unclean pipelined batch inside the hold; server pinned to sequential BODY \
                     fetches until a trial at depth 2"
                );
            }
            RungChange::PinLifted { depth } => {
                self.metrics
                    .download_pipeline_proof_pass_total
                    .fetch_add(1, Ordering::Relaxed);
                info!(
                    server = server_idx,
                    depth, "download pipeline trial was clean; sequential pin lifted"
                );
            }
        }
        if let Some(depth) = persist_depth {
            self.persist_pipelining_depth(server_idx, depth);
        }
    }

    // Write a proven rung back to the servers table so the next start does not
    // have to rediscover it.
    fn persist_pipelining_depth(&self, server_idx: usize, depth: u8) {
        let Some(stable_id) = self
            .nntp
            .pool()
            .stable_server_id(weaver_nntp::pool::ServerId(server_idx))
        else {
            return;
        };
        self.db_fire_and_forget(move |db| {
            if let Err(error) = db.update_server_pipelining_depth(stable_id.0, Some(depth)) {
                warn!(error = %error, server = stable_id.0, depth, "failed to persist proven pipelining depth");
            }
        });
    }

    // Hand the control plane what the lanes have learned about each server's
    // BODY transport. Called on the tuning tick, never per response.
    pub(in crate::pipeline) fn publish_download_transport_health(&self) {
        let mut health: Vec<crate::ServerTransportHealth> = self
            .download_lane_runtime
            .servers
            .iter()
            .map(|(server_idx, explorer)| crate::ServerTransportHealth {
                server_idx: *server_idx,
                latency_ms: explorer
                    .latency()
                    .map(|latency| latency.as_secs_f64() * 1000.0),
                transfer_ms: explorer
                    .transfer()
                    .map(|transfer| transfer.as_secs_f64() * 1000.0),
                latency_band: explorer.latency_band().map(|band| band.label().to_string()),
                pipeline_depth: u32::from(explorer.current_depth()),
                pinned_sequential: explorer.pin_held(),
            })
            .collect();
        health.sort_unstable_by_key(|entry| entry.server_idx);
        self.shared_state.set_download_transport_health(health);
    }

    // Give every configured server a depth explorer before any lane runs.
    //
    // Without this the explorer map is empty until the first BODY response
    // comes back, and an empty map means [`Self::choose_download_lane_mode`]
    // has nothing to take a maximum over and
    // [`Self::actual_download_lane_mode`] finds no entry for the server — so
    // every lane on a freshly started pool is dispatched sequential, gives
    // back a whole round trip per article, and only climbs out of it a rung
    // and a window at a time. A server whose PIPELINING capability is
    // unknown or known-absent is seeded too, and stays sequential: it is
    // there so the per-server lookup finds a definite answer rather than a
    // missing one.
    //
    // Called once when the pipeline is built and again whenever a new pool
    // generation is activated, since server indices are positions in the
    // pool and a rebuild reshuffles them. What a still-present server had
    // already measured is carried across by stable id so a settings change
    // does not cost the link model.
    pub(in crate::pipeline) fn seed_download_lane_explorers(&mut self) {
        // The identities recorded when the previous explorers were built, not
        // the ones the pool would report now: by the time this runs, `nntp`
        // already holds the new generation and every old position has been
        // renumbered underneath it.
        let previous_stable_ids = std::mem::take(&mut self.download_lane_runtime.stable_ids);
        let previous_identities = std::mem::replace(
            &mut self.download_lane_runtime.identities,
            self.nntp.pool().server_identities(),
        );
        let carried: HashMap<u32, (usize, ServerPipelineExplorer)> = self
            .download_lane_runtime
            .servers
            .drain()
            .filter_map(|(server_idx, explorer)| {
                Some((
                    *previous_stable_ids.get(&server_idx)?,
                    (server_idx, explorer),
                ))
            })
            .collect();
        #[expect(clippy::type_complexity, reason = "one-shot seeding tuple")]
        let seeds: Vec<(
            usize,
            Option<u32>,
            bool,
            Option<u8>,
            Option<Duration>,
            Option<Duration>,
        )> = self
            .nntp
            .pool()
            .server_configs()
            .iter()
            .enumerate()
            .map(|(server_idx, config)| {
                let supports_pipelining = matches!(
                    config.pipelining,
                    weaver_nntp::PipeliningCapability::Known(true)
                );
                let stable_id = self
                    .nntp
                    .pool()
                    .stable_server_id(weaver_nntp::pool::ServerId(server_idx))
                    .map(|stable_id| stable_id.0);
                let prior = stable_id
                    .and_then(|stable_id| carried.get(&stable_id))
                    .map(|(_, explorer)| explorer);
                let latency = prior
                    .and_then(|explorer| explorer.latency())
                    .or_else(|| self.probe_latency(server_idx));
                let transfer = prior.and_then(|explorer| {
                    explorer
                        .modelled_article_transfer()
                        .or_else(|| explorer.transfer())
                });
                (
                    server_idx,
                    stable_id,
                    supports_pipelining,
                    config.pipelining_depth,
                    latency,
                    transfer,
                )
            })
            .collect();
        for (server_idx, stable_id, supports_pipelining, proven_depth, latency, transfer) in seeds {
            let mut explorer = ServerPipelineExplorer::seeded(proven_depth, latency, transfer);
            explorer.note_supports_pipelining(supports_pipelining);
            // The verdict was earned by one host, port and login. A server
            // edited to another keeps its measurements and starts unpinned.
            if let Some((was_at, prior)) = stable_id.and_then(|stable_id| carried.get(&stable_id))
                && previous_identities.get(*was_at)
                    == self.download_lane_runtime.identities.get(server_idx)
            {
                explorer.carry_pipelining_verdict(prior);
            }
            self.download_lane_runtime
                .servers
                .insert(server_idx, explorer);
            if let Some(stable_id) = stable_id {
                self.download_lane_runtime
                    .stable_ids
                    .insert(server_idx, stable_id);
            }
        }
    }

    // The rung a previous run proved for this server, as loaded into the
    // pool's server configuration.
    fn persisted_pipelining_depth(&self, server_idx: usize) -> Option<u8> {
        self.nntp
            .pool()
            .server_configs()
            .get(server_idx)
            .and_then(|config| config.pipelining_depth)
    }

    // First-byte latency the most recent connection test measured for this
    // server, if one ran since the process started.
    fn probe_latency(&self, server_idx: usize) -> Option<Duration> {
        let stable_id = self
            .nntp
            .pool()
            .stable_server_id(weaver_nntp::pool::ServerId(server_idx))?;
        self.shared_state.server_probe_latency(stable_id.0)
    }

    pub(in crate::pipeline::download::worker) fn reconcile_rate_limit_for_download(
        &mut self,
        segment_id: SegmentId,
        actual_bytes: Option<u64>,
    ) {
        let Some(estimated_bytes) = self.rate_limit_reservations.remove(&segment_id) else {
            return;
        };
        match actual_bytes {
            Some(actual_bytes) => self.rate_limiter.reconcile(estimated_bytes, actual_bytes),
            None => self.rate_limiter.refund(estimated_bytes),
        }
    }

    pub(in crate::pipeline) fn note_download_lane_mode_changed(
        &mut self,
        previous: DownloadLaneMode,
        next: DownloadLaneMode,
    ) {
        if previous == next {
            return;
        }

        Self::release_lane_gauge(self.lane_depth_gauge(previous));
        self.lane_depth_gauge(next).fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::pipeline) fn reset_owned_download_lanes(&mut self) {
        let stopped = self.owned_download_lane_pool.reset();
        for lease in stopped.leases {
            self.restore_stopped_owned_lane_lease(lease);
        }
        // A probe batch no worker started was never asked: it waits for a
        // seat again, on the lanes the reset leaves.
        if !stopped.probes.is_empty() {
            self.post_probes.wait_again(stopped.probes);
            self.download_dispatch_wake = true;
        }
    }

    // Hand a lease the lane pool will not run back to the scheduler.
    //
    // The pool stops on a runtime reset and on shutdown, neither of which is
    // an answer about the articles, so nothing here is reported as a download
    // failure: the works return to the queue and the lane parks on the error
    // reason so the dispatcher stops counting it as live.
    pub(in crate::pipeline) fn restore_stopped_owned_lane_lease(
        &mut self,
        lease: DownloadBatchLease,
    ) {
        for mut work in lease.works {
            if !self.accept_returned_lane_work(lease.lane_id, &mut work) {
                continue;
            }
            self.restore_owned_lane_unrequested_work(lease.lane_id, work);
        }
        self.handle_download_lane_parked(DownloadLaneParked {
            lane_id: lease.lane_id,
            job_id: lease.job_id,
            mode: lease.lane_mode,
            completion_critical: lease.completion_critical,
            reason: LaneParkReason::Error,
            release_connection_slot: true,
        });
    }

    pub(crate) fn handle_owned_download_lane_event(
        &mut self,
        event: OwnedDownloadLaneEvent,
        pending: &mut VecDeque<DownloadResult>,
    ) {
        self.ingest_owned_download_lane_event(event, pending);
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        self.audit_lane_holdings();
    }

    fn ingest_owned_download_lane_event(
        &mut self,
        event: OwnedDownloadLaneEvent,
        pending: &mut VecDeque<DownloadResult>,
    ) {
        let _cpu_scope =
            weaver_server_base::runtime::perf_probe::cpu_scope("download.owned_lane.event");
        match event {
            OwnedDownloadLaneEvent::LeaseObsolete { lease } => {
                self.restore_stopped_owned_lane_lease(lease);
            }
            OwnedDownloadLaneEvent::AcquireFailed { lease, error } => {
                // Heard, whatever comes of it: a press this report left waits
                // on a pass after it (see `JobCounters::drained_through`).
                if let Some(counters) = lease.works.iter().find_map(|work| work.counters.as_ref()) {
                    counters
                        .lane_refusals_heard
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                if !self.download_lane_is_live(lease.lane_id) {
                    return;
                }
                // Capacity admission and health-mutex contention are both
                // "ask again shortly": the work goes back to the scheduler,
                // since neither is a verdict about the servers at all.
                self.note_owned_lane_acquire_failure(&lease, &error);
                // A full network route is "ask again" too, but nothing tells
                // the scheduler when it frees: its work takes the paced
                // requeue below (no retry spent, nothing failed) rather than
                // coming straight back to redial the full route.
                let route_full = error.is_route_capacity();
                if error.should_requeue_owned_work() && !route_full {
                    let DownloadBatchLease {
                        lane_id,
                        job_id,
                        lane_mode,
                        completion_critical,
                        works,
                        ..
                    } = lease;
                    debug!(
                        job_id = job_id.0,
                        works = works.len(),
                        error = %error,
                        "owned blocking lane unavailable now; returning work to scheduler"
                    );
                    weaver_server_base::runtime::perf_probe::record_value(
                        "download.owned_lane.acquire_failed_capacity_requeue",
                        1,
                    );
                    for mut work in works {
                        if self.accept_returned_lane_work(lane_id, &mut work) {
                            self.restore_owned_lane_unrequested_work(lane_id, work);
                        }
                    }
                    self.handle_download_lane_parked(DownloadLaneParked {
                        lane_id,
                        job_id,
                        mode: lane_mode,
                        completion_critical,
                        reason: LaneParkReason::Capacity,
                        release_connection_slot: true,
                    });
                    return;
                }
                // There is nothing left to demote to: the owned lanes are the
                // download engine. A refusal that is not "ask again shortly"
                // is the answer these articles get, so each one takes the
                // failure and the normal result path decides whether to retry
                // it elsewhere.
                if route_full {
                    debug!(
                        job_id = lease.job_id.0,
                        works = lease.works.len(),
                        error = %error,
                        "owned blocking lane not opened: the server's network route is full; requeueing the leased articles after the lane-unavailable delay"
                    );
                    weaver_server_base::runtime::perf_probe::record_value(
                        "download.owned_lane.acquire_failed_route_capacity_requeue",
                        1,
                    );
                } else {
                    debug!(
                        job_id = lease.job_id.0,
                        works = lease.works.len(),
                        error = %error,
                        "owned blocking lane unavailable; failing the leased articles"
                    );
                    weaver_server_base::runtime::perf_probe::record_value(
                        "download.owned_lane.acquire_failed_lease_failed",
                        1,
                    );
                }
                // A refusal one server gave is that server's answer for the
                // articles, so the result names it the way a fetch would.
                let source_server_idx = error.server().map(|server| server.0);
                let failure = DownloadFailure::from_lane_acquire_failure(refusal_of(error));
                let policy_blocked = failure.kind == DownloadFailureKind::ServerQuota;
                let DownloadBatchLease {
                    lane_id,
                    job_id,
                    runtime_generation,
                    lane_mode,
                    completion_critical,
                    works,
                    ..
                } = lease;
                for (work_index, work) in works.into_iter().enumerate() {
                    // Only the first article met the server; the rest of the
                    // lease was never asked for, and a quota refusal must not
                    // be charged to all of them.
                    let work_failure =
                        super::spawn::lane_acquire_failure_for_work(&failure, work_index);
                    let policy_outcome = matches!(
                        work_failure.kind,
                        DownloadFailureKind::ServerQuota
                            | DownloadFailureKind::Unrequested
                            | DownloadFailureKind::RouteCapacity
                    );
                    let result = DownloadResult {
                        lane_id,
                        job_id,
                        segment_id: work.segment_id,
                        runtime_generation,
                        data: Err(DownloadError::Fetch(work_failure)),
                        attempts: Vec::new(),
                        lane_observation: Some(DownloadLaneObservation {
                            server_idx: None,
                            mode: lane_mode,
                            supports_pipelining: false,
                            latency_sample: None,
                            cold: false,
                            transfer: None,
                            payload_bytes: 0,
                            policy_elapsed: Duration::ZERO,
                            pressure_clear: false,
                            fed: false,
                            batch_complete: true,
                            batch_clean: policy_outcome,
                            unresolved_count: u64::from(!policy_outcome),
                            connection_discarded: false,
                            answered_pipelined: false,
                        }),
                        source_server_idx,
                        origin: DownloadResultOrigin::from_work(
                            work.is_recovery,
                            work.completion_critical,
                        ),
                        retry_count: work.retry_count,
                        exclude_servers: work.exclude_servers,
                        release_connection_slot: false,
                        place: work.place,
                    };
                    if !self.release_download_result(&result) {
                        continue;
                    }
                    self.note_released_download_result_pending(
                        result.job_id,
                        Self::released_download_result_lead_bytes(&result),
                    );
                    pending.push_back(result);
                }
                self.handle_download_lane_parked(DownloadLaneParked {
                    lane_id,
                    job_id,
                    mode: lane_mode,
                    completion_critical,
                    reason: if policy_blocked {
                        LaneParkReason::ServerQuota
                    } else if route_full {
                        LaneParkReason::Capacity
                    } else {
                        LaneParkReason::Error
                    },
                    release_connection_slot: true,
                });
            }
            OwnedDownloadLaneEvent::BatchComplete {
                lane_id,
                results,
                unrequested_works,
                stats,
                ack,
            } => {
                // Ack on receipt: the lane only needs delivery confirmation for
                // backpressure, not completion of per-result ingest. Holding
                // the ack through ingest serialized every lane behind this
                // loop at batch boundaries and stalled all downloads at once.
                if let Some(ack) = ack {
                    let _ = ack.send(());
                }
                weaver_server_base::runtime::perf_probe::record_value(
                    "download.owned_lane.batch.results",
                    results.len() as u64,
                );
                weaver_server_base::runtime::perf_probe::record_value(
                    "download.owned_lane.batch.unrequested_requeued",
                    unrequested_works.len() as u64,
                );
                weaver_server_base::runtime::perf_probe::record_value(
                    "download.owned_lane.socket.reads",
                    stats.socket_reads,
                );
                weaver_server_base::runtime::perf_probe::record_value(
                    "download.owned_lane.socket.writes",
                    stats.socket_writes,
                );
                weaver_server_base::runtime::perf_probe::record_value(
                    "download.owned_lane.tls.recv_calls",
                    stats.tls_recv_calls,
                );
                weaver_server_base::runtime::perf_probe::record_value(
                    "download.owned_lane.tls.send_calls",
                    stats.tls_send_calls,
                );
                weaver_server_base::runtime::perf_probe::record_value(
                    "download.owned_lane.body_responses",
                    stats.body_responses,
                );
                weaver_server_base::runtime::perf_probe::record_value(
                    "download.owned_lane.decoded_articles",
                    stats.decoded_articles,
                );
                for result in results {
                    if !self.release_download_result(&result) {
                        continue;
                    }
                    self.note_released_download_result_pending(
                        result.job_id,
                        Self::released_download_result_lead_bytes(&result),
                    );
                    pending.push_back(result);
                }
                for mut work in unrequested_works {
                    if !self.accept_returned_lane_work(lane_id, &mut work) {
                        continue;
                    }
                    self.restore_owned_lane_unrequested_work(lane_id, work);
                }
            }
        }
    }

    // Counts one owned-lane acquire failure by kind, and warns about it at
    // most once a minute per job.
    //
    // Both arms of the caller, requeue and failing the lease, keep the download
    // running, so nothing above debug said that a lane had failed to open. A
    // job whose owned lanes all fail this way still finishes, on a fraction of
    // the connections it was given, with no line in the log to explain it.
    fn note_owned_lane_acquire_failure(
        &mut self,
        lease: &DownloadBatchLease,
        error: &weaver_nntp::client::BlockingBodyLaneAcquireError,
    ) {
        // A `&'static str` per kind rather than a formatted name: this is on
        // the failure path of every dispatch pass while a server is refusing.
        use weaver_nntp::client::BlockingBodyLaneAcquireError as Refused;
        let metric = match error {
            Refused::ProviderCapacity(_) => "download.owned_lane.acquire_failed.provider_capacity",
            Refused::RouteCapacity(_) => "download.owned_lane.acquire_failed.route_capacity",
            Refused::LocalCapacity => "download.owned_lane.acquire_failed.local_capacity",
            Refused::ServerRecovering => "download.owned_lane.acquire_failed.server_recovering",
            Refused::CredentialsRefused { .. } => {
                "download.owned_lane.acquire_failed.credentials_refused"
            }
            Refused::NoEligibleServer => "download.owned_lane.acquire_failed.no_eligible_server",
            Refused::SelectionContended => "download.owned_lane.acquire_failed.selection_contended",
            Refused::GroupsNotCarried { .. } | Refused::Other(_) => {
                "download.owned_lane.acquire_failed.other"
            }
        };
        weaver_server_base::runtime::perf_probe::record_value(metric, 1);
        self.last_owned_lane_acquire_failure_at = Some(Instant::now());

        let Some(suppressed_since_last) = self
            .owned_lane_acquire_failure_log_throttle
            .admit(lease.job_id, OWNED_LANE_ACQUIRE_FAILURE_LOG_INTERVAL)
        else {
            return;
        };
        let servers: Vec<usize> = lease
            .server_modes
            .iter()
            .map(|(server_idx, _)| *server_idx)
            .collect();
        // What the candidates' recovery gates say, so a refusal that is the
        // gate's and not the pool's reads as one: a quarantined server with
        // every permit free otherwise looks like a leak.
        let server_count = self.nntp.pool().server_count();
        let recovery: Vec<String> = servers
            .iter()
            .filter(|server_idx| **server_idx < server_count)
            .map(|server_idx| {
                let snapshot = self.nntp.pool().recovery_snapshot(*server_idx);
                format!("{server_idx}:{snapshot:?}")
            })
            .collect();
        // Losing a selection race to another lane is ordinary and retries at
        // once. Only a window that swallowed more of them is worth a warning.
        if matches!(error, Refused::SelectionContended) && suppressed_since_last == 0 {
            debug!(
                job_id = lease.job_id.0,
                kind = error.kind(),
                error = %error,
                requeued_works = lease.works.len(),
                requeue = error.should_requeue_owned_work() && !error.is_route_capacity(),
                suppressed_since_last,
                candidate_servers = ?servers,
                candidate_recovery = ?recovery,
                excluded_servers = ?lease.dial_exclude_servers,
                "owned blocking download lane could not be acquired"
            );
            return;
        }
        warn!(
            job_id = lease.job_id.0,
            kind = error.kind(),
            error = %error,
            requeued_works = lease.works.len(),
            requeue = error.should_requeue_owned_work() && !error.is_route_capacity(),
            suppressed_since_last,
            candidate_servers = ?servers,
            candidate_recovery = ?recovery,
            excluded_servers = ?lease.dial_exclude_servers,
            "owned blocking download lane could not be acquired"
        );
        self.dump_job_debug_ring(
            lease.job_id,
            "owned blocking download lane could not be acquired",
        );
    }

    // Put an article a lane has given back, unrequested, into its queue. The
    // lane's record has already let go of it (see
    // [`Self::accept_lane_work`]), which is what lowered the in-flight gauges.
    pub(in crate::pipeline::download::worker) fn restore_owned_lane_unrequested_work(
        &mut self,
        lane_id: u64,
        work: DownloadWork,
    ) {
        self.finish_checkpoint_progress_article(lane_id, work.segment_id);
        self.reconcile_rate_limit_for_download(work.segment_id, None);
        let job_id = work.segment_id.file_id.job_id;
        if self
            .jobs
            .get(&job_id)
            .is_some_and(|state| !is_terminal_status(&state.status))
        {
            self.note_download_activity(job_id);
        }

        self.enqueue_download_work(work);
        self.update_queue_metrics();
        self.publish_active_stage_metrics();
    }

    // Whether a lane park has left the run loop owing a dispatch pass, and
    // clears the debt. Consumed by the run loop and by `dispatch_downloads`
    // itself, so a pass that has already run cannot be asked for twice.
    pub(crate) fn take_download_dispatch_wake(&mut self) -> bool {
        std::mem::take(&mut self.download_dispatch_wake)
    }

    pub(crate) fn handle_download_lane_parked(&mut self, mut parked: DownloadLaneParked) {
        if !self.download_lane_is_live(parked.lane_id) {
            return;
        }
        // A lane that yielded to a post has done so: its socket goes idle
        // now and the post's recall takes it.
        if !self.download_lanes_yielding_to_posts.is_empty() {
            self.download_lanes_yielding_to_posts
                .remove(&parked.lane_id);
        }
        if let Some(owner) = self.download_lane_owners.get_mut(&parked.lane_id) {
            // The owner is the booked truth: a refill may have moved the lane
            // to another job or class after the worker last looked.
            parked.job_id = owner.job_id;
            parked.mode = owner.mode;
            parked.completion_critical = owner.completion_critical;
            parked.release_connection_slot = std::mem::take(&mut owner.connection);
            if owner.outstanding.is_empty() {
                self.download_lane_owners.remove(&parked.lane_id);
            }
        }
        debug!(
            job_id = parked.job_id.0,
            mode = ?parked.mode,
            reason = ?parked.reason,
            completion_critical = parked.completion_critical,
            released_connection = parked.release_connection_slot,
            "download lane parked"
        );
        if parked.release_connection_slot {
            // The connection is back in the pool now, not at the next turn of
            // the run loop.
            self.download_dispatch_wake = true;
            self.note_download_lane_released(parked.mode, parked.reason);
            self.active_download_connections = self.active_download_connections.saturating_sub(1);
            if let Some(in_flight) = self
                .active_download_connections_by_job
                .get_mut(&parked.job_id)
            {
                *in_flight = in_flight.saturating_sub(1);
                if *in_flight == 0 {
                    self.active_download_connections_by_job
                        .remove(&parked.job_id);
                }
            }
            if parked.completion_critical {
                self.active_completion_critical_connections = self
                    .active_completion_critical_connections
                    .saturating_sub(1);
                if let Some(in_flight) = self
                    .active_completion_critical_connections_by_job
                    .get_mut(&parked.job_id)
                {
                    *in_flight = in_flight.saturating_sub(1);
                    if *in_flight == 0 {
                        self.active_completion_critical_connections_by_job
                            .remove(&parked.job_id);
                    }
                }
            }
        }
        self.publish_active_stage_metrics();
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        self.audit_lane_holdings();
    }
}

// What the server or its connection answered a lane that did not open.
// Capacity, selection and an empty candidate list are the lane's own.
fn refusal_of(
    error: weaver_nntp::client::BlockingBodyLaneAcquireError,
) -> Option<weaver_nntp::NntpError> {
    use weaver_nntp::client::BlockingBodyLaneAcquireError as Refused;

    match error {
        Refused::ProviderCapacity(error)
        | Refused::RouteCapacity(error)
        | Refused::Other(error)
        | Refused::CredentialsRefused { error, .. }
        | Refused::GroupsNotCarried { error, .. } => Some(error),
        Refused::LocalCapacity
        | Refused::ServerRecovering
        | Refused::NoEligibleServer
        | Refused::SelectionContended => None,
    }
}
