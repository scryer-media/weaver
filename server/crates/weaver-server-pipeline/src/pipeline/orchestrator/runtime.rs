// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::jobs::persistence::JobsPersistenceQueries;
use crate::jobs::queries::JobsInternalQueries;
use crate::post_processing::effects::PostProcessingEffectsInternalQueries;
use crate::post_processing::events::PostProcessingEventsCancelEventScriptsQueries;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::instances::PostProcessingInstancesInternalQueries;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_base::operations::instrumentation::PipelinePhase;
use weaver_server_base::runtime::backlog_sizing::{at_most, backlog_memory_ceiling_bytes};
use weaver_server_base::runtime::hardware_profile::AndroidMemory;
use weaver_server_base::runtime::shutdown_steps::{
    bounded_shutdown_step, waited_shutdown_step, waited_shutdown_write,
};
use weaver_server_disk::store::{Disk, Location};

const UU_SPOOL_MIN_BYTES: usize = 64 * 1024 * 1024;
const UU_SPOOL_MAX_BYTES: u64 = 4 << 30;
const UU_SPOOL_WRITE_BACKLOG_MULTIPLIER: usize = 8;
const UU_SPOOL_MIN_SEGMENTS: usize = 1_024;
const UU_SPOOL_MAX_SEGMENTS: usize = 16_384;
const UU_SPOOL_SEGMENT_MULTIPLIER: usize = 64;
const UU_SPOOL_MIN_FREE_BYTES: u64 = 512 * 1024 * 1024;

pub(super) fn compute_uu_spool_max_bytes(write_backlog_budget_bytes: usize) -> usize {
    at_most(
        write_backlog_budget_bytes.saturating_mul(UU_SPOOL_WRITE_BACKLOG_MULTIPLIER),
        UU_SPOOL_MAX_BYTES,
    )
    .max(UU_SPOOL_MIN_BYTES)
}

fn compute_uu_spool_max_segments(write_buf_max_pending: usize) -> usize {
    write_buf_max_pending
        .saturating_mul(UU_SPOOL_SEGMENT_MULTIPLIER)
        .clamp(UU_SPOOL_MIN_SEGMENTS, UU_SPOOL_MAX_SEGMENTS)
}

// Counts the decode results the actor heard while a restart's restores
// still waited, so a test can pin that a restore does not hold them back.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static DECODES_HEARD_RESTORING: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

// Counts the actor's periodic ticks, so a test can pin that parked drivers
// take none.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) static PERIODIC_TICKS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[inline]
fn count_periodic_tick() {
    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
    PERIODIC_TICKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

impl Pipeline {
    const METRICS_SNAPSHOT_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);
    // The metrics tick while nothing is moving: often enough for the speed
    // gauges to decay and for a time-lifted dispatch gate to be noticed,
    // rare enough that an idle pipeline costs next to nothing.
    pub(crate) const IDLE_SNAPSHOT_INTERVAL: std::time::Duration =
        std::time::Duration::from_secs(1);
    const STATE_RECONCILE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);
    const SHUTDOWN_DRAIN_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
    const DOWNLOAD_COMPLETION_DRAIN_LIMIT: usize = 128;
    // Delayed retries re-entered per busy turn: the retry channel's capacity.
    const RETRY_DRAIN_LIMIT: usize = 256;
    // Released results processed per orchestrator turn before the turn's
    // dispatch pass, barrier poll and chase reap run again. One result per
    // turn made every lane batch of 64 articles cost 64 full dispatch passes
    // that, with the lanes refilling themselves, almost never had a
    // connection to fill. Sixteen bounds the added dispatch latency to the
    // time it takes to ingest sixteen results while dividing the pass count
    // by the same factor.
    const DOWNLOAD_RESULTS_PER_TURN: usize = 16;

    // Create a new pipeline.
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        event_tx: broadcast::Sender<PipelineEvent>,
        nntp: NntpClient,
        backlog_base_bytes: usize,
        profile: SystemProfile,
        data_dir: PathBuf,
        intermediate_dir: Location,
        complete_dir: Location,
        total_connections: usize,
        write_buf_max_pending: usize,
        mut initial_history: Vec<JobInfo>,
        initial_holds: crate::jobs::HoldSet,
        shared_state: SharedPipelineState,
        db: crate::Database,
        config: crate::settings::SharedConfig,
        startup_disk_work: crate::runtime::StartupDiskGate,
        volume_writers: Arc<crate::operations::VolumeWriters>,
        volume_buffers: Arc<crate::operations::VolumeBuffers>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let metrics = Arc::clone(shared_state.metrics());
        initial_history.truncate(crate::jobs::FINISHED_JOBS_RUNTIME_CAP);
        let write_backlog_budget_bytes =
            compute_write_backlog_budget_bytes(&profile, backlog_base_bytes);
        let decode_backlog_budget_bytes = compute_decode_backlog_budget_bytes(
            &profile,
            backlog_base_bytes,
            write_backlog_budget_bytes,
        );
        let (
            hardware_profile,
            webrtc,
            profile_tuning,
            hold_settings,
            propagation_delay,
            configured_bandwidth,
        ) = {
            let cfg = config.read().await;
            // An install that never chose one — every upgraded install — runs
            // the profile this machine is recommended. A saved choice the
            // machine can no longer honour falls back the same way.
            let hardware_profile =
                crate::runtime::HardwareProfile::resolve(cfg.hardware_profile, &profile);
            // WebRTC's memory is counted while the saved setting is on.
            let webrtc = cfg.torrent.webrtc;
            let tuning =
                super::hardware_profile::tune(&shared_state, hardware_profile, &profile, webrtc);
            // The resident holds default is sized once, under the profile in
            // force at startup, and every hold setting is resolved once and
            // held for the life of the pipeline.
            let resident_default_cap = tuning.direct_store_resident_default_cap_bytes;
            let dir = intermediate_dir.clone();
            let host = tokio::task::spawn_blocking(move || {
                crate::pipeline::graph::limits::HostFacts::probe(&dir, resident_default_cap)
            })
            .await?;
            (
                hardware_profile,
                webrtc,
                tuning,
                crate::pipeline::graph::limits::HoldSettings::resolve(&cfg, host),
                Duration::from_secs(u64::from(cfg.propagation_delay_secs())),
                cfg.bandwidth,
            )
        };
        let nzb_limit = config.read().await.max_concurrent_nzbs();
        shared_state.queue.write(|inner| {
            inner.globals.max_concurrent_nzbs = std::num::NonZeroU32::new(nzb_limit);
            queue::Change::changed(())
        });
        let admission_db = db.clone();
        let nzb_admitted =
            tokio::task::spawn_blocking(move || admission_db.load_nzb_admissions()).await??;
        let admission_db = db.clone();
        let nzb_pause_releases =
            tokio::task::spawn_blocking(move || admission_db.load_nzb_pause_releases()).await??;
        let positions_db = db.clone();
        let queue_positions =
            tokio::task::spawn_blocking(move || positions_db.load_active_job_queue_positions())
                .await??;
        let download_stall_recovery = download::download_stall_recovery_from_env_value(
            std::env::var(download::DOWNLOAD_STALL_RECOVERY_ENV).ok(),
        );
        info!(
            download_stall_recovery,
            env = download::DOWNLOAD_STALL_RECOVERY_ENV,
            "download dispatch stall recovery {} (on by default; {}=0, false or off disables it)",
            if download_stall_recovery {
                "enabled"
            } else {
                "disabled"
            },
            download::DOWNLOAD_STALL_RECOVERY_ENV,
        );
        let (volume_figure_bytes, volume_memory_ceiling_bytes) =
            volume_buffer_figure(hardware_profile, &profile, total_connections);
        // The figure every volume's limits are sized on from here; no
        // volume has a job yet, so none is sized now.
        volume_buffers.set_figure(volume_figure_bytes, volume_memory_ceiling_bytes);
        let tuner = RuntimeTuner::with_profile_tuning(profile, total_connections, profile_tuning);
        crate::proxies::set_usenet_receive_bytes(profile_tuning.wireguard_usenet_receive_bytes);
        shared_state.set_sevenz_decode_memory_bytes(profile_tuning.sevenz_decode_memory_bytes);
        shared_state.set_hardware_profile_in_force(crate::HardwareProfileInForce {
            active: hardware_profile,
            scheduled: None,
            webrtc,
        });
        info!(
            hardware_profile = hardware_profile.as_str(),
            webrtc,
            max_downloads = tuner.params().max_concurrent_downloads,
            decode_threads = tuner.params().decode_thread_count,
            extract_threads = tuner.params().extract_thread_count,
            sevenz_decode_memory_mb = profile_tuning.sevenz_decode_memory_bytes / (1024 * 1024),
            repair_memory_mb = profile_tuning.repair_memory_bytes / (1024 * 1024),
            memory_planned_mb = profile_tuning.memory_plan.planned_bytes() / (1024 * 1024),
            memory_plan_limit_mb = profile_tuning.memory_plan.limit_bytes() / (1024 * 1024),
            decode_backlog_budget_mb = decode_backlog_budget_bytes / (1024 * 1024),
            write_backlog_budget_mb = write_backlog_budget_bytes / (1024 * 1024),
            total_connections,
            "pipeline tuner initialized"
        );
        info!(
            holds_scratch_ceiling_bytes = hold_settings.scratch_ceiling_bytes,
            holds_resident_limit_bytes = hold_settings.resident_limit_bytes,
            holds_scratch_total_bytes = hold_settings.scratch_total_bytes,
            holds_disk_reserve_bytes = hold_settings.disk_reserve_bytes,
            "graph engine hold limits resolved"
        );

        Disk::local()
            .create_dir_all(Location::local(&data_dir))
            .await
            .map_err(std::io::Error::from)?;
        // No job lends a decode window yet: any in the data folder is a past
        // process's.
        weaver_server_disk::scratch::sweep_spare(&data_dir);
        // A download folder on a drive that is gone must not stop Weaver from
        // starting, or it could never be pointed at another one.
        for dir in [&intermediate_dir, &complete_dir] {
            if let Err(error) = Disk::local().create_dir_all(dir.clone()).await {
                warn!(path = %dir, error = %error, "download folder unavailable");
            }
        }
        let storage_capacity = Arc::new(crate::operations::StorageCapacity::start(
            Location::local(&data_dir),
            intermediate_dir.clone(),
            complete_dir.clone(),
            startup_disk_work,
        ));
        shared_state.set_storage_capacity(&storage_capacity);
        let (volume_room_tx, volume_rooms) = mpsc::unbounded_channel();
        let graph_runs = crate::pipeline::graph::engine::RunMail::default();
        volume_writers.ring(storage_capacity.volume_rate_signal());
        let volume_writers = Arc::new(crate::pipeline::graph::disk::PipelineWriters::new(
            volume_writers,
            graph_runs.written(),
            volume_room_tx.clone(),
        ));
        // Each volume's first write rate comes from a probe queued on its
        // writer; the figures an earlier run kept are read here, off the
        // runtime. A pipeline under test probes nothing, whether the test
        // is built into this crate or drives it through the test fixtures,
        // nor does one run with `WEAVER_VOLUME_WRITE_PROBE=off`.
        let volume_probes = Arc::new(
            if cfg!(any(test, feature = "pipeline-test-fixtures"))
                || weaver_server_disk::operations::disk::volume_write_probe_disabled()
            {
                crate::pipeline::graph::disk::VolumeProbes::none()
            } else {
                let data_dir = data_dir.clone();
                let store = tokio::task::spawn_blocking(move || {
                    weaver_server_disk::operations::disk::ProbeStore::open(&data_dir)
                })
                .await?;
                crate::pipeline::graph::disk::VolumeProbes::stored(store)
            },
        );
        let dir = complete_dir.clone();
        let extraction_memory = profile_tuning.extraction_memory_bytes;
        let extraction_limits = Arc::new(
            tokio::task::spawn_blocking(move || {
                ExtractionLimits::from_env_with_profile_ceiling(&dir, extraction_memory)
            })
            .await??,
        );
        let process_memory_budget =
            Arc::new(ProcessMemoryBudget::new(extraction_limits.max_memory_bytes));

        let (download_done_tx, download_done_rx) = mpsc::channel(256);
        let (download_refill_tx, download_refill_rx) = mpsc::channel(256);
        let (download_lane_parked_tx, download_lane_parked_rx) = mpsc::channel(256);
        let (owned_download_lane_event_tx, owned_download_lane_event_rx) = mpsc::channel(128);
        let (decode_done_tx, decode_done_rx) = mpsc::channel(256);
        let (retry_tx, retry_rx) = mpsc::channel(256);
        let (nntp_handoff_drained_tx, nntp_handoff_drained_rx) = mpsc::channel(4);
        let (move_done_tx, move_done_rx) = mpsc::channel(32);
        let share_sends =
            share_send::ShareSends::new(Arc::new(share_send::RoutedShares(shared_state.clone())));
        let (failed_release_tx, failed_release_rx) = mpsc::channel(32);
        let (job_activated_tx, job_activated_rx) = mpsc::channel(32);
        let (adopted_tx, adopted_rx) = mpsc::channel(16);
        let (db_reply_tx, db_reply_rx) = mpsc::unbounded_channel();
        // The one listener for the history archives the writer keeps for
        // want of room: each is told to the loop as a database reply.
        db.hear_archive_news({
            let replies = db_reply_tx.clone();
            move |news| {
                let _ = replies.send(crate::pipeline::db_reply::DbReply::Archive(news));
            }
        });
        let (terminal_post_processing_done_tx, terminal_post_processing_done_rx) =
            mpsc::channel(32);
        let script_effects_rx = db.subscribe_script_effects();
        {
            let db = db.clone();
            tokio::task::spawn_blocking(move || {
                db.warm_script_effects()?;
                db.warm_script_dispatch_jobs()
            })
            .await??;
        }
        let scripts_directory = db
            .initialize_post_processing_script_directory(
                &std::path::PathBuf::from(&data_dir),
                None,
            )
            .unwrap_or_else(|error| {
                warn!(error = %error, "failed to initialize post-processing scripts directory; using default");
                std::path::PathBuf::from(&data_dir).join("scripts")
            });
        let terminal_post_processing_executor =
            crate::post_processing::executor::PostProcessingExecutor::new(
                db.clone(),
                scripts_directory,
            );
        if let Err(error) = terminal_post_processing_executor.recover_interrupted() {
            warn!(error = %error, "failed to mark interrupted post-processing jobs");
        }
        if let Err(error) = db.recover_script_events() {
            warn!(%error, "failed to mark interrupted queue scripts");
        }
        if let Err(error) = crate::post_processing::events::refresh_admission_hint(&db) {
            warn!(%error, "failed to initialize queue script admission hint");
        }
        crate::post_processing::events::wake_queue(db.clone());
        let nntp = Arc::new(nntp);
        shared_state.set_nntp_client(Arc::clone(&nntp));
        shared_state.set_nntp_runtime_activation(NntpRuntimeActivation {
            generation: 0,
            configured_connections: total_connections,
        });
        let server_counters = Self::activate_server_counters(&metrics, &nntp);
        let owned_download_lane_pool =
            download::owned_lane::OwnedDownloadLanePool::new(total_connections.max(1));
        shared_state.restore_holds(initial_holds.clone());
        let graph_hardware = crate::pipeline::graph::hardware::Hardware::of(&tuner).until(
            crate::pipeline::graph::hardware::Shutdown::of(shared_state.shutdown_started()),
        );

        let graph_holds = Arc::new(weaver_graph::holds::HoldsAccountant::new(
            hold_settings.budgets(),
        ));
        shared_state.set_graph_holds(&graph_holds);
        let graph_decode = Arc::new(crate::pipeline::graph::engine::DecodePool::for_run(
            &graph_hardware.grant().run,
        ));
        let mut pipeline = Self {
            _control_runtime: crate::pipeline::queue::RuntimeGuard(shared_state.queue.clone()),
            event_tx,
            nntp,
            tuner,
            configured_hardware_profile: hardware_profile,
            scheduled_hardware_profile: None,
            webrtc,
            metrics,
            jobs: HashMap::new(),
            graph_jobs: Default::default(),
            retiring_graph_jobs: HashMap::new(),
            moving_jobs: HashMap::new(),
            graph_status: Default::default(),
            graph_holds,
            graph_decode,
            graph_runs,
            graph_outside: Default::default(),
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            graph_mail_stamps: None,
            post_probes: Default::default(),
            nzb_admitted,
            nzb_seen: HashSet::new(),
            nzb_retired_busy: HashSet::new(),
            pending_renames: HashMap::new(),
            nzb_pause_releases,
            resumes_stored: HashSet::new(),
            nzb_reprocess_pending: HashSet::new(),
            nzb_admitting: HashSet::new(),
            nzb_releasing: HashSet::new(),
            installing: HashSet::new(),
            queue_walk_mark: None,
            queue_walk_due: false,
            restores_waiting: false,
            restore_pass: None,
            window_parked: HashMap::new(),
            window_parked_articles: 0,
            window_stored: HashMap::new(),
            window_due: HashSet::new(),
            window_unreadable: HashSet::new(),
            dispatch_hold_watch: Vec::new(),
            queue_positions: Some(queue_positions),
            queue_positions_lost: Arc::default(),
            semantic_terminal_causes: HashMap::new(),
            login_refusals: HashMap::new(),
            pipeline_failure_stages: HashMap::new(),
            job_order: Vec::new(),
            stored_queue_order: Vec::new(),
            articles_in_flight: 0,
            active_download_connections: 0,
            active_completion_critical_connections: 0,
            active_recovery: 0,
            download_lane_runtime: DownloadLaneRuntimeState::default(),
            held_download_refills: Vec::new(),
            download_dispatch_wake: false,
            disk_waiting: std::collections::BTreeSet::new(),
            disk_tickets_seen: [0; 2],
            disk_rings_seen: 0,
            disk_idle: std::collections::BTreeSet::new(),
            admission_disk: Default::default(),
            disk_unadmitted: std::collections::BTreeMap::new(),
            start_promises: HashMap::new(),
            full_disk: std::collections::BTreeMap::new(),
            full_disk_moves: Vec::new(),
            archive_wait: None,
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            full_disk_sweeps: Vec::new(),
            nntp_handoff_draining: false,
            active_download_passes: HashSet::new(),
            jobs_finalizing_download: HashSet::new(),
            pending_released_download_results_by_job: HashMap::new(),
            pending_released_download_result_bytes_by_job: HashMap::new(),
            articles_in_flight_by_job: HashMap::new(),
            active_download_connections_by_job: HashMap::new(),
            active_completion_critical_connections_by_job: HashMap::new(),
            articles_in_flight_by_file: HashMap::new(),
            active_decodes_by_job: Default::default(),
            active_decodes_by_file: HashMap::new(),
            active_decode_bytes: HashMap::new(),
            job_last_download_activity: HashMap::new(),
            pending_retries_by_job: HashMap::new(),
            pending_retries_by_segment: HashMap::new(),
            transport_failure_streaks: HashMap::new(),
            download_wait_by_job: HashMap::new(),
            segment_terminal_states: HashMap::new(),
            given_up: HashMap::new(),
            terminal_reconciliations: HashMap::new(),
            files_counted_missing: HashSet::new(),
            server_quota_parked: HashSet::new(),
            egress_quota_parked: HashMap::new(),
            uu_spool_capacity: storage_capacity
                .reader(crate::operations::StorageRoot::Intermediate),
            uu_spool_debits: crate::operations::CapacityDebits::default(),
            uu_spool_blocked_spill_bytes: None,
            intermediate_dir,
            complete_dir,
            nzb_dir: data_dir.join(".weaver-nzbs"),
            uu_spool_max_bytes: compute_uu_spool_max_bytes(write_backlog_budget_bytes),
            uu_spool_max_segments: compute_uu_spool_max_segments(write_buf_max_pending),
            uu_park_max_segments: compute_uu_spool_max_segments(write_buf_max_pending),
            unanchored_park_max_parts: compute_uu_spool_max_segments(write_buf_max_pending),
            uu_spool_min_free_bytes: UU_SPOOL_MIN_FREE_BYTES,
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            uu_spool_available_bytes_for_test: None,
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            probe_waits_on_for_test: None,
            dirty_server_attribution: HashSet::new(),
            dirty_support_facts: HashSet::new(),
            reports_due: HashSet::new(),
            server_attribution_checkpoint_at: Instant::now(),
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            par2_ignore_extensions_override: None,
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            pending_decode: VecDeque::new(),
            pending_completion_checks: VecDeque::new(),
            blocked_restores: HashMap::new(),
            crash_marks: Default::default(),
            moves_to_resume: Vec::new(),
            sends_to_resume: Vec::new(),
            share_sends,
            download_done_tx,
            download_done_rx,
            download_refill_tx,
            download_refill_rx,
            download_lane_parked_tx,
            download_lane_parked_rx,
            owned_download_lane_event_tx,
            owned_download_lane_event_rx,
            owned_download_lane_pool,
            decode_done_tx,
            decode_done_rx,
            retry_tx,
            retry_rx,
            infrastructure_retries: infrastructure_retry::InfrastructureRetryQueue::default(),
            pool_generation: 0,
            pool_layouts: Default::default(),
            server_counters,
            job_stage_started_at: HashMap::new(),
            nntp_handoff_drained_tx,
            nntp_handoff_drained_rx,
            job_activated_tx,
            job_activated_rx,
            adopted_tx,
            adopted_rx,
            adoption_pending: HashMap::new(),
            adopted_readers: HashMap::new(),
            adopted_files: HashMap::new(),
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            adoption_test_hook: None,
            db_reply_tx,
            db_reply_rx,
            move_done_tx,
            move_done_rx,
            failed_release_tx,
            failed_release_rx,
            terminal_post_processing_done_tx,
            terminal_post_processing_done_rx,
            script_effects_rx,
            terminal_post_processing_executor,
            inflight_terminal_post_processing: HashSet::new(),
            queue_script_waiters: HashSet::new(),
            queue_scripts_completed: HashSet::new(),
            added_script_holds: HashSet::new(),
            script_data_dir: data_dir.clone(),
            terminal_post_processing_cancellations: HashMap::new(),
            applied_holds: initial_holds,
            applied_random_read_iops: None,
            applied_sequential_write_mbps: None,
            lists_cross_seed_sources: false,
            applied_storage_classification: None,
            backlog_base_bytes,
            rate_limit_reservations: HashMap::new(),
            configured_bandwidth,
            scheduled_bandwidth: None,
            scheduled_split: None,
            rate_limiter: TokenBucket::new(None),
            split_sampled: None,
            split_tick: Default::default(),
            split_applied: Default::default(),
            split_held: Default::default(),
            write_buf_max_pending,
            decode_backlog_budget_bytes,
            write_backlog_budget_bytes,
            download_decode_hard_pressure_latched: false,
            download_write_hard_pressure_latched: false,
            download_pressure_hard_stall_started_at: None,
            download_pressure_soft_dispatch_after: None,
            download_dispatch_retry: true,
            metrics_rates_moving: false,
            post_download_phases: 0,
            reconcile_clean: false,
            reconcile_signatures: HashMap::new(),
            download_restart_durable_lead_retry_after: HashMap::new(),
            checkpoint_progress_articles: HashMap::new(),
            released_remaining: HashMap::new(),
            download_lane_owners: HashMap::new(),
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            audit_lane_holdings: false,
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            move_gates: Default::default(),
            propagation_ready_at: HashMap::new(),
            propagation_delay,
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            propagation_delay_forced: None,
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            unservable_booking_depth: (0, 0),
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            spent_message_ids: None,
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            dispatch_hold_items_examined: Default::default(),
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            login_refusal_sets_examined: Default::default(),
            last_download_dispatch_stall_log_at: None,
            download_dispatch_liveness_since: None,
            download_dispatch_explained_at: None,
            download_dispatch_stall: None,
            download_stall_recovery,
            download_pass_fill_servers: None,
            download_pass_posting_filled: weaver_nntp::ServerSet::EMPTY,
            download_lanes_yielding_to_posts: HashMap::new(),
            download_pass_provider_policy: None,
            download_retry_storm_window: None,
            download_retry_storm: None,
            owned_lane_acquire_failure_log_throttle: Default::default(),
            dispatch_ineligible_log_throttle: Default::default(),
            disk_unadmitted_log_throttle: Default::default(),
            dispatch_slot_wait_log_throttle: Default::default(),
            last_owned_lane_acquire_failure_at: None,
            download_lanes_under_cap_since: None,
            download_lanes_under_cap_reported: false,
            write_buffered_bytes: 0,
            write_buffered_segments: 0,
            uu_spooled_bytes: 0,
            uu_spooled_segments: 0,
            uu_parked_segments: 0,
            uu_files: Default::default(),
            uu_park_requeues: HashMap::new(),
            unanchored_parked: UnanchoredPark::default(),
            unanchored_requeues: HashMap::new(),
            pending_unanchored_release: Vec::new(),
            storage_capacity,
            volume_writers,
            volume_rooms,
            volume_budget_held: std::sync::atomic::AtomicBool::new(false),
            disk_vote: crate::pipeline::disk_vote::DiskVote::new(Instant::now()),
            disk_limits: Arc::default(),
            disk_tells: HashMap::new(),
            disk_tell: volume_room_tx,
            shutdown_settle: weaver_server_disk::operations::disk::writer::SettleBound::wall(
                Self::SHUTDOWN_DRAIN_IDLE_TIMEOUT,
            ),
            volume_probes,
            volume_buffers,
            volume_arrived_by_job: HashMap::new(),
            volume_reserved_by_job: HashMap::new(),
            parked_download_results: Default::default(),
            parked_results_room: false,
            window_ledgers: Default::default(),
            extraction_limits,
            process_memory_budget,
            job_article_memory: HashMap::new(),
            next_activation: 0,
            next_up: Default::default(),
            parking_jobs: HashSet::new(),
            spilling_jobs: HashSet::new(),
            repeated_articles: HashMap::new(),
            decode_retries: HashMap::new(),
            phase_progress: HashMap::new(),
            job_retention_exclude_cache: std::sync::Mutex::default(),
            no_eligible_server_warn_throttle: Default::default(),
            body_lane_capacity_log_throttle: Default::default(),
            body_fetch_failure_log_throttle: Default::default(),
            article_warning_log_throttle: Default::default(),
            inflight_moves: HashSet::new(),
            releasing_failed_jobs: HashSet::new(),
            pending_graph_terminals: HashMap::new(),
            deferred_moves: HashSet::new(),
            moves_awaiting_disk: HashMap::new(),
            reserved_complete_destinations: HashMap::new(),
            delivery_renames: HashMap::new(),
            undelivered: HashMap::new(),
            shared_state,
            db,
            fire_and_forget_tasks: Arc::new(std::sync::Mutex::new(tokio::task::JoinSet::new())),
            config,
            graph_hardware,
        };
        let _ = pipeline
            .shared_state
            .queue
            .resources
            .set(pipeline.admission_resources());
        pipeline.shared_state.queue.write(|inner| {
            inner.retain_jobs(|row| !is_terminal_status(&row.report.job.status));
            pipeline
                .shared_state
                .queue
                .set_history(inner, initial_history);
            inner.globals.bandwidth = pipeline.configured_bandwidth;
            inner.globals.scheduled_bandwidth = pipeline.scheduled_bandwidth;
            inner.globals.scheduled_split = pipeline.scheduled_split;
            inner.globals.propagation_delay = pipeline.propagation_delay;
            inner.globals.hardware_profile = Some(pipeline.configured_hardware_profile);
            inner.globals.scheduled_hardware_profile = pipeline.scheduled_hardware_profile;
            inner.globals.webrtc = pipeline.webrtc;
            crate::pipeline::queue::Change::changed(())
        });
        // The saved limits hold the first dispatch: a schedule replayed later
        // applies over them.
        pipeline.apply_global_rate();
        pipeline.publish_download_block();
        pipeline.refresh_download_pressure();
        // The very first lease a lane takes must already know the depth its
        // server can run at; discovering it from the first response means the
        // whole opening of every download is sequential.
        pipeline.seed_download_lane_explorers();
        Ok(pipeline)
    }

    #[track_caller]
    pub(crate) fn db_blocking<F, R>(&self, f: F) -> impl std::future::Future<Output = R> + use<F, R>
    where
        F: FnOnce(&crate::Database) -> R + Send + 'static,
        R: Send + 'static,
    {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        actor_db::count(std::panic::Location::caller());
        let db = self.db.clone();
        async move {
            let started = Instant::now();
            let result = tokio::task::spawn_blocking(move || {
                let task_started = Instant::now();
                let result = f(&db);
                weaver_server_base::runtime::perf_probe::record(
                    "pipeline.db_blocking.task",
                    task_started.elapsed(),
                );
                result
            })
            .await
            .expect("db task panicked");
            weaver_server_base::runtime::perf_probe::record(
                "pipeline.db_blocking.await",
                started.elapsed(),
            );
            result
        }
    }

    pub(crate) fn db_fire_and_forget<F>(&self, f: F)
    where
        F: FnOnce(&crate::Database) + Send + 'static,
    {
        let db = self.db.clone();
        let started = Instant::now();
        {
            let mut tasks = self
                .fire_and_forget_tasks
                .lock()
                .expect("fire-and-forget task set poisoned");
            // Opportunistically reap finished handles so the set does not grow
            // unbounded across a long-running pipeline; only spawn/drain here,
            // never await while holding the lock.
            while tasks.try_join_next().is_some() {}
            tasks.spawn_blocking(move || {
                let task_started = Instant::now();
                f(&db);
                weaver_server_base::runtime::perf_probe::record(
                    "pipeline.db_fire_and_forget.task",
                    task_started.elapsed(),
                );
            });
        }
        weaver_server_base::runtime::perf_probe::record(
            "pipeline.db_fire_and_forget.submit",
            started.elapsed(),
        );
    }

    // Join all outstanding [`Self::db_fire_and_forget`] writes so shutdown
    // does not drop in-flight persistence: waited for to the last one, with
    // one warning when they are slow. Called from `drain` after the explicit
    // awaited flushes. The JoinSet is moved out from under the lock first so
    // no lock is held across the await.
    async fn join_fire_and_forget_tasks(&self) {
        let mut tasks = {
            let mut guard = self
                .fire_and_forget_tasks
                .lock()
                .expect("fire-and-forget task set poisoned");
            std::mem::take(&mut *guard)
        };
        if tasks.is_empty() {
            return;
        }
        waited_shutdown_write("fire-and-forget database writes", async {
            while tasks.join_next().await.is_some() {}
        })
        .await;
    }

    pub fn nntp_pool(&self) -> Arc<weaver_nntp::pool::NntpPool> {
        self.nntp.pool().clone()
    }

    // The background free-space samplers for the data, intermediate and
    // complete roots, for readers outside the pipeline (metrics, the NZBGet
    // status). Reading them never touches the filesystem.
    pub fn storage_capacity(&self) -> Arc<crate::operations::StorageCapacity> {
        Arc::clone(&self.storage_capacity)
    }

    // Point the per-server metric counters at the servers of `nntp`.
    //
    // Called only when an NNTP runtime generation is activated (startup and
    // every `RebuildNntp`), never on an article path. The registry re-uses the
    // counters of any stable server id it has already seen, so a server that
    // survives a config reload keeps its lifetime totals even though its
    // runtime index may have moved.
    pub(in crate::pipeline) fn activate_server_counters(
        metrics: &PipelineMetrics,
        nntp: &NntpClient,
    ) -> Vec<Arc<weaver_server_base::operations::instrumentation::ServerCounters>> {
        let pool = nntp.pool();
        let stable_ids = (0..pool.server_count())
            .map(|index| {
                pool.stable_server_id(weaver_nntp::pool::ServerId(index))
                    .map(|stable| stable.0)
                    // A pool entry with no durable identity can only come from a
                    // synthetic config; index it by position so its counters are
                    // still addressable rather than dropping the server.
                    .unwrap_or(index as u32)
            })
            .collect::<Vec<_>>();
        metrics.server_metrics.activate(&stable_ids)
    }

    pub fn post_processing_executor(
        &self,
    ) -> crate::post_processing::executor::PostProcessingExecutor {
        self.terminal_post_processing_executor.clone()
    }

    // The job's files the download has brought whole, every article in
    // hand: the graph's count for a graph job, the assembly's otherwise. The
    // one count the live report and the history row both read.
    pub(crate) fn completed_file_count(&self, state: &JobState) -> u32 {
        self.graph_jobs.get(&state.job_id).map_or_else(
            || state.complete_file_count(),
            super::super::graph::job::GraphJob::whole_file_count,
        ) as u32
    }

    // The recovery volumes' size and what of them came: for a graph job,
    // the files its graph holds as recovery (`recovery_volume`: the binding
    // first, the posted name until a file binds) and their articles in
    // hand; the assembly's by name otherwise. A job of recovery files alone
    // has none optional. The one figure the live report and the history row
    // both read, in one pass over the posted files.
    pub(crate) fn optional_recovery_bytes(&self, state: &JobState) -> (u64, u64) {
        let Some(graph) = self.graph_jobs.get(&state.job_id) else {
            return state.optional_recovery_bytes();
        };
        let (payload, total, arrived) = (0u32..).zip(&state.spec.files).fold(
            (false, 0u64, 0u64),
            |(payload, total, arrived), (index, file)| {
                let recovery = crate::pipeline::graph::status::recovery_volume(
                    graph,
                    file,
                    weaver_graph::MemberId(index),
                );
                let payload = payload || (!recovery && file.role.counts_toward_health());
                if recovery {
                    (
                        payload,
                        total.saturating_add(graph.posted_bytes(index)),
                        arrived.saturating_add(graph.arrived_bytes(index)),
                    )
                } else {
                    (payload, total, arrived)
                }
            },
        );
        if !payload {
            return (0, 0);
        }
        (total, arrived.min(total))
    }

    // The job's bytes still to come and the bytes it is out to bring, both
    // as the post declares them: what its graph root waits on, the recovery
    // it parked left out. A paused job holds no root and says what its root
    // last said; a job that never ran says what a run starts out to bring.
    pub(crate) fn remaining_figures(&self, state: &JobState) -> (u64, u64) {
        if let Some(graph) = self.graph_jobs.get(&state.job_id) {
            return Self::graph_remaining(graph, &state.spec);
        }
        if let Some(figures) = self.released_remaining.get(&state.job_id) {
            return *figures;
        }
        state.unstarted_remaining()
    }

    // What the root says, less each file named as recovery that the root
    // has not yet decided on: from the start until its first article is
    // read, it counts as held back, as it did before the job ran, so the
    // figures do not rise by the recovery and fall again a moment later.
    pub(crate) fn graph_remaining(
        graph: &crate::pipeline::graph::job::GraphJob,
        spec: &crate::jobs::model::JobSpec,
    ) -> (u64, u64) {
        let (held_remaining, held_wanted) = (0u32..)
            .zip(&spec.files)
            .filter(|(_, file)| file.role.is_recovery())
            .filter_map(|(index, _)| graph.undecided_recovery(index))
            .fold((0u64, 0u64), |(remaining, wanted), (left, posted)| {
                (remaining + left, wanted + posted)
            });
        let wanted = graph.wanted_bytes().saturating_sub(held_wanted);
        let remaining: u64 = graph
            .remaining_bytes()
            .iter()
            .sum::<u64>()
            .saturating_sub(held_remaining);
        (remaining.min(wanted), wanted)
    }

    pub(crate) fn effective_downloaded_bytes(state: &JobState) -> u64 {
        state
            .downloaded_bytes
            .max(state.restored_download_floor_bytes)
            .min(state.spec.total_bytes)
    }

    pub(crate) fn effective_progress(state: &JobState) -> f64 {
        let byte_progress = if state.spec.total_bytes == 0 {
            0.0
        } else {
            Self::effective_downloaded_bytes(state) as f64 / state.spec.total_bytes as f64
        };
        state.assembly_progress().max(byte_progress).clamp(0.0, 1.0)
    }

    pub(crate) fn clear_job_progress_floor_runtime(&mut self, job_id: JobId) {
        self.dirty_server_attribution.remove(&job_id);
        self.dirty_support_facts.remove(&job_id);
        self.reports_due.remove(&job_id);
        self.blocked_restores.remove(&job_id);
        self.download_restart_durable_lead_retry_after
            .remove(&job_id);
        self.checkpoint_progress_articles.remove(&job_id);
        self.released_remaining.remove(&job_id);
        self.propagation_ready_at.remove(&job_id);
        self.drop_full_disk_hold(job_id);
    }

    pub(crate) fn note_download_activity(&mut self, job_id: JobId) {
        self.job_last_download_activity
            .insert(job_id, Instant::now());
    }

    pub(crate) fn emit_download_finished_if_active(&mut self, job_id: JobId) {
        // A job held for a full disk fetches again what it lost: its
        // download is not finished while it waits.
        if self.held_for_full_disk(job_id) {
            return;
        }
        if self.active_download_passes.remove(&job_id) {
            self.phase_end(job_id, JobPhase::Downloading);
            let finalization_pending = self.job_has_pending_download_pipeline_work(job_id);
            if finalization_pending {
                self.jobs_finalizing_download.insert(job_id);
            } else {
                self.jobs_finalizing_download.remove(&job_id);
                self.release_finished_posted(job_id);
            }
            self.emit_job_event(PipelineEvent::DownloadFinished {
                job_id,
                finalization_pending,
            });
        }
    }

    pub(crate) fn emit_download_pipeline_drained_if_pending(&mut self, job_id: JobId) {
        if self.held_for_full_disk(job_id) {
            return;
        }
        if self.jobs_finalizing_download.remove(&job_id) {
            self.release_finished_posted(job_id);
            self.emit_job_event(PipelineEvent::DownloadPipelineDrained { job_id });
        }
    }

    // A download that finished, with every article it fetched written, has
    // landed all it will of what its start promised: the rest, the bytes a
    // post declared and never sent, goes back. A fetch after it, such as
    // recovery a repair asks for, books its bytes as they land.
    fn release_finished_posted(&mut self, job_id: JobId) {
        if let Some(graph) = self.graph_jobs.get_mut(&job_id) {
            graph.release_posted();
        }
    }

    fn release_stalled_download_runtime(&mut self, job_id: JobId) -> usize {
        self.retire_stalled_download_lanes(job_id)
    }

    // The periodic safety net for a completion check that no event
    // scheduled.
    //
    // Only a job that could be waiting on such a check is a candidate: one
    // queued or downloading whose queue has drained, one with parked runs
    // still to release, one with container sets in flight, or one in a phase
    // past the download. A queued or downloading candidate that looks
    // exactly as it did when this last checked it is skipped, and when
    // nothing at all has happened since the last pass the pass is skipped,
    // so an idle pipeline pays nothing here however many jobs it holds.
    pub(crate) async fn reconcile_candidate_jobs(&mut self) {
        if self.reconcile_clean && !self.pipeline_is_live() {
            return;
        }
        self.reconcile_clean = true;
        let unanchored: HashSet<JobId> = self
            .pending_unanchored_release
            .iter()
            .map(|segment_id| segment_id.file_id.job_id)
            .collect();
        let mut due = Vec::new();
        let mut candidates = HashSet::new();
        for (job_id, state) in &self.jobs {
            let fetching = matches!(state.status, JobStatus::Queued | JobStatus::Downloading);
            if !fetching {
                if !matches!(state.status, JobStatus::Paused) && !is_terminal_status(&state.status)
                {
                    due.push(*job_id);
                }
                continue;
            }
            let candidate =
                !state.articles.has_queued_download_work() || unanchored.contains(job_id);
            if !candidate {
                continue;
            }
            candidates.insert(*job_id);
            let signature = (
                state.downloaded_bytes,
                state.downloaded_wire_bytes,
                state.failed_bytes,
                state.articles.queued_download_len(),
                state.articles.queued_recovery_len(),
            );
            if self.reconcile_signatures.get(job_id) != Some(&signature) {
                self.reconcile_signatures.insert(*job_id, signature);
                due.push(*job_id);
            }
        }
        self.reconcile_signatures
            .retain(|job_id, _| candidates.contains(job_id));
        for (index, job_id) in due.into_iter().enumerate() {
            self.reconcile_job_progress(job_id).await;
            if index % 16 == 15 {
                tokio::task::yield_now().await;
            }
        }
    }

    pub(crate) fn auto_pause_stalled_downloads(&mut self) {
        let mut active = HashSet::new();
        for owner in self.download_lane_owners.values_mut() {
            owner.body_activity.retain(|(job, generation, bytes)| {
                let Some(bytes) = bytes.upgrade() else {
                    return false;
                };
                if *generation == self.pool_generation && bytes.swap(0, Ordering::Relaxed) != 0 {
                    active.insert(*job);
                }
                true
            });
        }
        for job in active {
            self.note_download_activity(job);
        }
        let stalled_jobs: Vec<_> = self
            .jobs
            .iter()
            .filter_map(|(job_id, state)| {
                if !matches!(state.status, JobStatus::Downloading) {
                    return None;
                }

                let in_flight = self
                    .articles_in_flight_by_job
                    .get(job_id)
                    .copied()
                    .unwrap_or(0);
                if in_flight == 0 {
                    return None;
                }

                let elapsed = self.job_last_download_activity.get(job_id)?.elapsed();
                (elapsed >= STALLED_DOWNLOAD_IDLE_THRESHOLD).then_some((
                    *job_id,
                    in_flight,
                    elapsed,
                    state.articles.queued_download_len(),
                ))
            })
            .collect();

        for (job_id, in_flight, elapsed, queued_segments) in stalled_jobs {
            warn!(
                job_id = job_id.0,
                in_flight,
                queued_segments,
                idle_secs = elapsed.as_secs(),
                "auto-pausing stalled download job"
            );

            match self.pause_job_runtime(job_id) {
                Ok(()) => {
                    let released = self.release_stalled_download_runtime(job_id);
                    self.emit_download_finished_if_active(job_id);
                    self.emit_job_event(PipelineEvent::JobPaused { job_id });
                    info!(
                        job_id = job_id.0,
                        released_downloads = released,
                        "stalled download job paused"
                    );
                }
                Err(error) => {
                    warn!(
                        job_id = job_id.0,
                        error = %error,
                        "failed to auto-pause stalled download job"
                    );
                }
            }
        }
    }

    // Whether anything is moving: transfers, decodes, writes, phases past
    // the download, checks or container-set work in flight, or rate gauges
    // that have not yet settled to zero. Every term is a length or a flag,
    // so asking costs the same however many jobs and history rows exist.
    pub(crate) fn pipeline_is_live(&self) -> bool {
        // Only tests queue undecoded bodies.
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        if !self.pending_decode.is_empty() {
            return true;
        }
        self.articles_in_flight > 0
            || !self.active_download_connections_by_job.is_empty()
            || !self.active_decodes_by_job.is_empty()
            || !self.held_download_refills.is_empty()
            || !self.rate_limit_reservations.is_empty()
            || !self.pending_completion_checks.is_empty()
            || !self.pending_released_download_results_by_job.is_empty()
            || !self.pending_unanchored_release.is_empty()
            || self.write_buffered_bytes > 0
            || !self.dirty_server_attribution.is_empty()
            || self.metrics_rates_moving
            || self.post_download_phases > 0
    }

    // Whether any periodic driver has something to move: the snapshot and
    // tuning ticks, the stall and reconcile checks, and the counters ticker.
    // Anything live moves on its own. A walk left due, such as a slot write
    // that failed, is retried by the next tick. A job holding a slot can be
    // handed work the moment a gate lifts with time, unless a hold over the
    // whole queue stops every download. A speed test holding the queue
    // books its bytes outside the pipeline, so it is work too: the counters
    // ticker publishes them. With none of these, every tick would find what
    // the last one found, so the drivers stay parked until a turn changes
    // this answer: an intent, a resume, or a slot taken.
    pub(crate) fn has_work_to_drive(&self) -> bool {
        self.pipeline_is_live()
            || self.queue_walk_due
            || self.shared_state.queue.read(|inner| {
                inner.globals.holds.held_by(
                    crate::jobs::HoldOrigin::SpeedTest,
                    crate::jobs::HoldOwner::All,
                ) || (!self.nzb_admitted.is_empty() && !inner.globals.holds_downloads())
            })
    }

    // Whether the pipeline has settled with nothing it can do, so the memory
    // its work left behind can go back: no work to drive, or jobs holding
    // slots that no server is set up to serve; and no read ahead or install
    // still out, so a start-up's window and ring have filled. This does not
    // change what drives the ticks: jobs holding slots still do.
    pub(in crate::pipeline) fn memory_settled(&self, driving: bool) -> bool {
        let stranded = || {
            self.nntp.pool().server_count() == 0
                && !self.pipeline_is_live()
                && !self.queue_walk_due
                && !self.shared_state.queue.read(|inner| {
                    inner.globals.holds.held_by(
                        crate::jobs::HoldOrigin::SpeedTest,
                        crate::jobs::HoldOwner::All,
                    )
                })
        };
        (!driving || stranded())
            && !self.next_up.reading()
            && !self.restores_waiting
            && self.installing.is_empty()
    }

    // Whether to give memory back this turn: once, as the pipeline settles.
    // Not again while it stays settled, whatever wakes it, and never while
    // work moves.
    pub(in crate::pipeline) fn memory_release_due(was_settled: bool, settled: bool) -> bool {
        settled && !was_settled
    }

    // Give back the memory a pipeline with no work is holding for work that
    // has stopped: every page the allocator is keeping freed.
    pub(in crate::pipeline) fn release_idle_memory(&self) {
        weaver_server_base::runtime::thread_release::release_idle_process_memory();
    }

    // Leave the gauges the parked drivers would publish saying what the
    // pipeline holds now, since no tick will refresh them.
    fn settle_parked_gauges(&mut self) {
        self.refresh_periodic_snapshot();
        // No tick counts the vote again, and nothing dispatches to be held.
        self.clear_disk_vote();
        self.refresh_download_pressure();
        self.publish_download_transport_health();
    }

    pub(crate) fn metrics_snapshot_period(live: bool) -> std::time::Duration {
        if live {
            Self::METRICS_SNAPSHOT_INTERVAL
        } else {
            Self::IDLE_SNAPSHOT_INTERVAL
        }
    }

    fn metrics_snapshot_timer(live: bool) -> tokio::time::Interval {
        let period = Self::metrics_snapshot_period(live);
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        interval
    }

    pub(in crate::pipeline) async fn handle_terminal_post_processing_event(
        &mut self,
        event: TerminalPostProcessingEvent,
    ) {
        match event {
            TerminalPostProcessingEvent::ScriptsAdmitted(admitted) => {
                self.handle_terminal_scripts_admitted(admitted);
            }
            TerminalPostProcessingEvent::QueueAdmitted(job_id) => {
                self.handle_queue_scripts_admitted(job_id);
            }
            TerminalPostProcessingEvent::QueueDone(job_id, result) => {
                self.handle_queue_scripts_done(job_id, result).await;
            }
            TerminalPostProcessingEvent::AddedScriptsDone(job_id, result) => {
                self.handle_added_scripts_done(job_id, result);
            }
            TerminalPostProcessingEvent::Started(job_id) => {
                self.handle_terminal_post_processing_started(job_id);
            }
            TerminalPostProcessingEvent::Done(done) => {
                self.handle_terminal_post_processing_done(done);
            }
            TerminalPostProcessingEvent::CancelJobsDone(done) => {
                self.handle_cancel_jobs_done(done);
            }
        }
    }

    pub async fn run(&mut self) {
        // The torrent client was seated since construction put the limits in
        // force: usenet gives it its side of the split before it moves a byte.
        self.apply_global_rate();
        let mut metrics_live = true;
        let mut metrics_snapshot_interval = Self::metrics_snapshot_timer(metrics_live);
        // Whether the periodic drivers ran through the previous turn.
        let mut driving = true;
        // Whether the last turn left the pipeline settled: see
        // `memory_settled`.
        let mut memory_settled = false;
        // Whether the previous turn did anything that dispatch must follow.
        let mut dispatch_due = true;
        let mut tune_interval = tokio::time::interval(std::time::Duration::from_secs(5));
        tune_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut stalled_download_interval = tokio::time::interval(STALLED_DOWNLOAD_CHECK_INTERVAL);
        stalled_download_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut state_reconcile_interval = tokio::time::interval(Self::STATE_RECONCILE_INTERVAL);
        state_reconcile_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut pending_download_results = VecDeque::new();
        let queue = self.shared_state.queue.clone();
        let turn_metrics = self.metrics.clone();

        info!("pipeline started");

        let startup_jobs: Vec<_> = self.jobs.keys().copied().collect();
        for job_id in startup_jobs {
            self.reconcile_job_progress(job_id).await;
        }

        // One watch for the pool's life, so a server's recovery that changes
        // at any point after a dispatch pass, even while the loop is busy with
        // another arm, wakes the next wait.
        let mut server_health = self.nntp.pool().server_health_changes();
        // Subscribe before sampling so a route edit between construction
        // and the first turn is also reflected in the memory plan.
        let mut route_reloads = self
            .shared_state
            .proxy_runtime()
            .map(|r| r.network.reloads());
        self.refresh_i2p_memory();
        // Likewise for the sockets holding each server's permits, heard only
        // while the last pass found a server filled by posting: a posting
        // lane letting its permit go is then what the waiting work needs.
        let mut permit_returns = self.nntp.pool().permit_returns();
        'turn: loop {
            let mut turn_timer = weaver_server_base::operations::instrumentation::TurnTimer::new(
                &turn_metrics.pipeline_histograms.turn_duration,
                &turn_metrics.pipeline_turn,
            );
            // A replaced pool brings its own servers; watch those, and give
            // their waiting work a pass.
            if !server_health.follows(self.nntp.pool()) {
                server_health = self.nntp.pool().server_health_changes();
                self.download_dispatch_wake = true;
            }
            if !permit_returns.follows(self.nntp.pool()) {
                permit_returns = self.nntp.pool().permit_returns();
                self.download_dispatch_wake = true;
            }
            if queue.read(|inner| inner.globals.shutting_down) {
                turn_timer.phase(PipelinePhase::Shutdown);
                // Readmission can wait for cancellation cleanup, whose terminal
                // completion event releases the last script cancellation sender.
                // Keep servicing those events while accepted admissions settle.
                loop {
                    tokio::select! {
                        _ = queue.finish_admissions() => break,
                        Some(event) = self.terminal_post_processing_done_rx.recv() => {
                            self.handle_terminal_post_processing_event(event).await;
                        }
                        Some(said) = self.graph_runs.recv() => self.graph_run_said(said),
                    }
                }
                self.run_queue_intents().await;
                // A recorded cancel is settled before exit: its archive decides
                // the job, and that answer returns on the done channel.
                // No cancel is taken once shutdown starts, so the ones to wait
                // for are found once and then looked up.
                let settling: Vec<JobId> = queue.read(|inner| {
                    inner
                        .jobs
                        .iter()
                        .filter(|row| row.intents.cancelled.is_some() && row.report.retiring)
                        .map(|row| row.id)
                        .collect()
                });
                while queue.read(|inner| {
                    settling.iter().any(|id| {
                        inner.job(*id).is_some_and(|row| {
                            row.intents.cancelled.is_some() && row.report.retiring
                        })
                    })
                }) {
                    tokio::select! {
                        Some(event) = self.terminal_post_processing_done_rx.recv() => {
                            self.handle_terminal_post_processing_event(event).await;
                        }
                        Some(said) = self.graph_runs.recv() => self.graph_run_said(said),
                    }
                }
                break;
            }
            self.run_queue_intents().await;
            self.resume_full_disk_moves().await;
            turn_timer.phase(PipelinePhase::ReadyResults);
            // Whether this turn was woken by, or found, anything other than a
            // periodic tick. Only such a turn can have changed what the job
            // snapshot shows or what dispatch would hand out.
            let mut turn_active = false;
            self.drain_ready_download_results(&mut pending_download_results);
            self.drain_ready_lane_control_messages();
            turn_active |= self.hear_graph_runs();
            if self.hear_volume_rooms() {
                turn_active = true;
                self.parked_results_room = true;
                self.refresh_parked_disk_limits();
            }
            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            self.pump_decode_queue();

            // An ordinal can be retired from outside the result handlers — a
            // server removed, work no lane may seat — and a part parked behind
            // its damaged bytes must be written before completion is weighed,
            // or the job would be judged with that part neither placed nor
            // given up.
            if !self.pending_unanchored_release.is_empty() {
                turn_active = true;
                self.release_settled_unanchored_runs().await;
                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                self.pump_decode_queue();
            }

            turn_timer.phase(PipelinePhase::CompletionChecks);
            let pending_completion_checks = self.pending_completion_checks.len();
            turn_active |= pending_completion_checks > 0;
            for _ in 0..pending_completion_checks {
                let Some(job_id) = self.pending_completion_checks.pop_front() else {
                    break;
                };
                self.check_job_completion(job_id).await;
                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                self.pump_decode_queue();
            }

            turn_timer.phase(PipelinePhase::ParkAndSpill);
            self.consume_due_checkpoint_rechecks();
            self.park_drained_jobs();
            self.spill_parked_parts().await;
            turn_timer.phase(PipelinePhase::Dispatch);
            // A pass over the eligible jobs follows only something that could
            // change its answer: activity, a wake, live transfers, or a gate
            // that lifts with time. An idle turn would find what the last one
            // found.
            if dispatch_due
                || turn_active
                || self.download_dispatch_wake
                || self.download_dispatch_retry
                || self.pipeline_is_live()
            {
                self.dispatch_downloads();
            }

            let rate_delay = self.rate_limiter.time_until_ready();
            let rate_sleep = tokio::time::sleep(rate_delay);
            let durable_lead_retry_delay = self.next_restart_durable_lead_retry_delay();
            let durable_lead_retry_sleep = tokio::time::sleep(
                durable_lead_retry_delay.unwrap_or_else(|| std::time::Duration::from_secs(3600)),
            );
            // A deferred job wakes the loop exactly when its post is old
            // enough, rather than being rediscovered by polling.
            let propagation_delay = self.next_propagation_delay();
            let propagation_sleep = tokio::time::sleep(
                propagation_delay.unwrap_or_else(|| std::time::Duration::from_secs(3600)),
            );
            let infrastructure_retry_deadline = self.infrastructure_retries.next_deadline();
            let infrastructure_retry_sleep =
                tokio::time::sleep_until(infrastructure_retry_deadline.unwrap_or_else(|| {
                    tokio::time::Instant::now() + std::time::Duration::from_secs(3600)
                }));
            // A failed folder rename is tried again at this instant.
            let rename_retry_at = self.next_rename_retry_at();
            let rename_retry_sleep =
                tokio::time::sleep_until(rename_retry_at.unwrap_or_else(|| {
                    tokio::time::Instant::now() + std::time::Duration::from_secs(3600)
                }));
            // A job waiting for its share tries it again at this instant.
            let share_retry_at = self.share_sends.next_retry_at();
            let share_retry_sleep = tokio::time::sleep_until(share_retry_at.unwrap_or_else(|| {
                tokio::time::Instant::now() + std::time::Duration::from_secs(3600)
            }));
            // A held server admits work again on its own at this instant.
            let connection_hold_deadline = self.nntp.pool().next_connection_hold_deadline();
            let connection_hold_sleep =
                tokio::time::sleep_until(connection_hold_deadline.map_or_else(
                    || tokio::time::Instant::now() + std::time::Duration::from_secs(3600),
                    tokio::time::Instant::from_std,
                ));
            // A fill server's run of login refusals becomes the verdict at
            // this instant, with no connection outcome to announce it. One
            // already due, the hour having come up in a busy turn or a
            // login having been refused past it, is told here, so no turn
            // that skips the wait below skips it.
            let mut login_verdict_at = self.nntp.pool().next_login_refusal_verdict();
            if login_verdict_at.is_some_and(|at| at <= std::time::Instant::now()) {
                self.tell_login_refusal_verdicts();
                login_verdict_at = self.nntp.pool().next_login_refusal_verdict();
            }
            let login_verdict_sleep = tokio::time::sleep_until(login_verdict_at.map_or_else(
                || tokio::time::Instant::now() + std::time::Duration::from_secs(3600),
                tokio::time::Instant::from_std,
            ));

            self.drain_ready_lane_control_messages();
            if self.take_download_dispatch_wake() {
                self.dispatch_downloads();
            }

            turn_timer.phase(PipelinePhase::DownloadResults);
            let processed_results = self
                .process_download_result_turn(
                    &mut pending_download_results,
                    &mut metrics_snapshot_interval,
                )
                .await;
            // A turn busy with results does not wait below: under a steady
            // stream of them the wait would never come, and whatever is heard
            // only there, a finished move among it, would never be heard. It
            // runs the same select once over instead, without waiting.
            let busy = processed_results > 0;
            turn_active |= busy;
            if busy {
                // A reading, room given back or a waiter left idle is heard
                // as the wait would: the wait's disk arm hears only a ring
                // that comes while it waits.
                self.hear_disk_on_busy_turn();
                // The retries heard there too, a channel's worth, since a
                // link that keeps answering would keep them waiting for as
                // long as it does.
                self.drain_ready_retries();
            }
            {
                // Set by the periodic arms that found nothing to do; every
                // other arm is an event.
                let mut idle_tick = false;
                // The periodic arms below wait only while there is something
                // for them to move; otherwise the loop sleeps until an event.
                let drive = self.has_work_to_drive();
                // While a restart's restores wait, the wait does not block:
                // whatever is ready is heard first, else the next batch goes.
                // A batch out is waited on as any answer is.
                let restoring = self.restores_waiting;
                let next_batch = !busy && restoring && self.installing.is_empty();
                // A job that waits for room on a disk wakes on a reading of
                // a disk someone waits on, never on a timer of its own.
                let disk_readings = self.storage_capacity.readings();
                // A job outside the pipeline that begins to wait while the
                // loop listens for nothing rings it, so it listens.
                let outside = Arc::clone(&self.graph_outside);
                if !busy {
                    self.reconcile_disk_waits();
                }
                let disk_waiting = self.waits_for_disk_room();
                // The arms this turn heard, one bit each: a busy turn's pass
                // hears each at most once, so it ends however many are ready.
                let mut heard: u64 = 0;
                // A busy turn's pass found nothing more ready.
                let mut passed = false;
                macro_rules! open {
                    ($bit:literal) => {
                        heard & (1u64 << $bit) == 0
                    };
                }
                macro_rules! hear {
                    ($bit:literal) => {
                        heard |= 1u64 << $bit
                    };
                }
                // Taken by reference, so a busy turn's pass can look again.
                tokio::pin!(
                    rate_sleep,
                    durable_lead_retry_sleep,
                    propagation_sleep,
                    infrastructure_retry_sleep,
                    connection_hold_sleep,
                    login_verdict_sleep,
                    rename_retry_sleep,
                    share_retry_sleep
                );
                if !busy {
                    turn_timer.pause();
                }
                macro_rules! turn_select {
                    ($($biased:tt)?) => {
                        tokio::select! {
                            $($biased;)?
                            _ = queue.intent_changed(), if open!(0) => {
                                hear!(0);
                                turn_timer.resume(PipelinePhase::IntentChanged);
                            }
                            result = async {
                                route_reloads.as_mut().expect("watch present").changed().await
                            }, if open!(33) && route_reloads.is_some() => {
                                hear!(33);
                                turn_timer.resume(PipelinePhase::IntentChanged);
                                if result.is_ok() {
                                    self.refresh_i2p_memory();
                                    self.retry_all_share_sends();
                                } else {
                                    route_reloads = None;
                                }
                            }
                            // A busy turn took the results ready at its start.
                            Some(result) = self.download_done_rx.recv(), if !busy => {
                                turn_timer.resume(PipelinePhase::DownloadDone);
                                if !self.release_download_result(&result) { continue 'turn; }
                                self.note_released_download_result_pending(
                                    result.job_id,
                                    Self::released_download_result_lead_bytes(&result),
                                );
                                pending_download_results.push_back(result);
                            }
                            Some(request) = self.download_refill_rx.recv(), if open!(2) => {
                                hear!(2);
                                turn_timer.resume(PipelinePhase::LaneRefill);
                                self.drain_ready_download_results(&mut pending_download_results);
                                self.handle_download_lane_refill_request(request);
                            }
                            Some(parked) = self.download_lane_parked_rx.recv(), if open!(3) => {
                                hear!(3);
                                turn_timer.resume(PipelinePhase::LaneParked);
                                self.handle_download_lane_parked(parked);
                            }
                            Some(event) = self.owned_download_lane_event_rx.recv(), if open!(4) => {
                                hear!(4);
                                turn_timer.resume(PipelinePhase::LaneEvent);
                                self.handle_owned_download_lane_event(
                                    event,
                                    &mut pending_download_results,
                                );
                            }
                            Some(said) = self.graph_runs.recv(), if open!(5) => {
                                hear!(5);
                                turn_timer.resume(PipelinePhase::GraphRun);
                                self.graph_run_said(said);
                                if !drive {
                                    self.refresh_parked_disk_limits();
                                }
                                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                                if let Some(stamps) = &self.graph_mail_stamps {
                                    let _ = stamps.send(
                                        turn_metrics.pipeline_turn.read(std::time::Instant::now()),
                                    );
                                }
                            }
                            Some(()) = self.volume_rooms.recv(), if open!(6) => {
                                hear!(6);
                                turn_timer.resume(PipelinePhase::GraphRun);
                                self.hear_disk_room();
                                self.parked_results_room = true;
                            }
                            Some(mail) = self.post_probes.recv(), if open!(7) => {
                                hear!(7);
                                turn_timer.resume(PipelinePhase::PostProbe);
                                self.post_probe_mail(mail);
                            }
                            _ = disk_readings.notified(), if open!(8) && disk_waiting => {
                                hear!(8);
                                turn_timer.resume(PipelinePhase::GraphRun);
                                self.disk_reading();
                            }
                            _ = outside.disk_wait_began(), if open!(9) && !disk_waiting => {
                                hear!(9);
                                turn_timer.resume(PipelinePhase::GraphRun);
                            }
                            Some(result) = self.decode_done_rx.recv(), if open!(10) => {
                                hear!(10);
                                turn_timer.resume(PipelinePhase::DecodeDone);
                                #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                                if restoring {
                                    DECODES_HEARD_RESTORING.fetch_add(1, Ordering::Relaxed);
                                }
                                weaver_server_base::runtime::perf_probe::record(
                                    "download.decode.done_rx.received",
                                    std::time::Duration::from_nanos(1),
                                );
                                self.handle_decode_done(result).await;
                            }
                            Some(generation) = self.nntp_handoff_drained_rx.recv(), if open!(11) => {
                                hear!(11);
                                turn_timer.resume(PipelinePhase::NntpHandoffDrained);
                                self.handle_nntp_handoff_drained(generation);
                            }
                            Some(done) = self.job_activated_rx.recv(), if open!(12) => {
                                hear!(12);
                                turn_timer.resume(PipelinePhase::JobActivated);
                                self.handle_job_activated(done);
                            }
                            Some(msg) = self.adopted_rx.recv(), if open!(31) => {
                                hear!(31);
                                turn_timer.resume(PipelinePhase::DecodeDone);
                                self.handle_adopted_message(msg);
                            }
                            Some(reply) = self.db_reply_rx.recv(), if open!(13) => {
                                hear!(13);
                                turn_timer.resume(PipelinePhase::DbReply);
                                self.handle_db_reply(reply).await;
                            }
                            Some(done) = self.move_done_rx.recv(), if open!(14) => {
                                hear!(14);
                                turn_timer.resume(PipelinePhase::MoveDone);
                                let reported_job = done.job_id;
                                self.handle_move_to_complete_done(done).await;
                                self.report_job(reported_job);
                            }
                            Some(released) = self.failed_release_rx.recv(), if open!(15) => {
                                hear!(15);
                                turn_timer.resume(PipelinePhase::FailedRelease);
                                self.handle_failed_job_released(released);
                            }
                            Ok(()) = self.script_effects_rx.changed(), if open!(16) => {
                                hear!(16);
                                turn_timer.resume(PipelinePhase::ScriptEffects);
                                for job_id in self.db.take_script_effects() {
                                    let job_id = JobId(job_id);
                                    // A job out of the queue window is called
                                    // in, and its install applies them.
                                    if self.window_parked(job_id) {
                                        self.window_due.insert(job_id);
                                        self.queue_walk_due = true;
                                        continue;
                                    }
                                    self.apply_queue_script_effects(job_id);
                                    self.report_job(job_id);
                                }
                            }
                            Some(event) = self.terminal_post_processing_done_rx.recv(), if open!(17) => {
                                hear!(17);
                                turn_timer.resume(PipelinePhase::TerminalPostProcessing);
                                self.handle_terminal_post_processing_event(event).await;
                            }
                            Some(retry) = self.retry_rx.recv(), if open!(18) => {
                                hear!(18);
                                turn_timer.resume(PipelinePhase::Retry);
                                let reported_job = retry.work.segment_id.file_id.job_id;
                                self.receive_retry_work(retry);
                                self.report_job_soon(reported_job);
                            }
                            _ = metrics_snapshot_interval.tick(), if open!(19) && drive => {
                                hear!(19);
                                turn_timer.resume(PipelinePhase::MetricsTick);
                                idle_tick = true;
                                count_periodic_tick();
                                self.refresh_periodic_snapshot();
                                // Which volumes held dispatch for their write
                                // buffer; a flag read while none has.
                                self.tally_disk_vote(Instant::now());
                                // Lanes whose refill found nothing wait here for the
                                // next wake; the tick is what ends the wait when no
                                // wake comes.
                                self.service_held_download_refills();
                            }
                            _ = &mut rate_sleep, if open!(20) && !rate_delay.is_zero() => {
                                hear!(20);
                                turn_timer.resume(PipelinePhase::RateLimit);
                            }
                            _ = &mut durable_lead_retry_sleep, if open!(21) && durable_lead_retry_delay.is_some() => {
                                hear!(21);
                                turn_timer.resume(PipelinePhase::DurableLeadRetry);
                                self.consume_due_checkpoint_rechecks();
                            }
                            _ = &mut propagation_sleep, if open!(22) && propagation_delay.is_some() => {
                                hear!(22);
                                turn_timer.resume(PipelinePhase::Propagation);
                            }
                            _ = &mut infrastructure_retry_sleep, if open!(23) && infrastructure_retry_deadline.is_some() => {
                                hear!(23);
                                turn_timer.resume(PipelinePhase::InfrastructureRetry);
                                self.requeue_due_infrastructure_retries();
                            }
                            () = server_health.changed(), if open!(24) => {
                                hear!(24);
                                turn_timer.resume(PipelinePhase::ServerHealth);
                                self.download_dispatch_wake = true;
                            }
                            // A server the last pass found filled by posting
                            // had a socket open, idle or close, or a post
                            // start or end its wait: its permit may be back.
                            // Heard only with nothing in flight: lanes at
                            // work bring their own passes.
                            () = permit_returns.changed(self.download_pass_posting_filled),
                                if open!(32)
                                    && !self.download_pass_posting_filled.is_empty()
                                    && self.articles_in_flight == 0
                                    && self.active_download_connections == 0 => {
                                hear!(32);
                                turn_timer.resume(PipelinePhase::ServerHealth);
                                self.download_dispatch_wake = true;
                            }
                            _ = &mut connection_hold_sleep, if open!(25) && connection_hold_deadline.is_some() => {
                                hear!(25);
                                turn_timer.resume(PipelinePhase::ConnectionHold);
                                self.download_dispatch_wake = true;
                            }
                            // The hour of a refused login is up: the work
                            // that waited for the server is weighed again.
                            _ = &mut login_verdict_sleep, if open!(26) && login_verdict_at.is_some() => {
                                hear!(26);
                                turn_timer.resume(PipelinePhase::ConnectionHold);
                                self.tell_login_refusal_verdicts();
                            }
                            // The next turn's queue pass retries the rename.
                            _ = &mut rename_retry_sleep, if open!(27) && rename_retry_at.is_some() => {
                                hear!(27);
                                turn_timer.resume(PipelinePhase::RenameRetry);
                            }
                            Some(event) = self.share_sends.events_rx.recv(), if open!(34) => {
                                hear!(34);
                                turn_timer.resume(PipelinePhase::MoveDone);
                                self.handle_share_send_event(event);
                            }
                            _ = &mut share_retry_sleep, if open!(35) && share_retry_at.is_some() => {
                                hear!(35);
                                turn_timer.resume(PipelinePhase::Retry);
                                self.retry_due_share_sends();
                            }
                            _ = tune_interval.tick(), if open!(28) && drive => {
                                hear!(28);
                                turn_timer.resume(PipelinePhase::TuneTick);
                                idle_tick = true;
                                count_periodic_tick();
                                self.refresh_download_pressure();
                                self.publish_download_transport_health();
                                // A volume whose measured rate moved has every
                                // volume's limits sized again, and limits
                                // sized as a volume gained its first job or
                                // lost its last are heard here. With neither
                                // nothing is written.
                                if self.volume_buffers.follow_rates() {
                                    self.volume_room_taken();
                                }

                                if tracing::enabled!(tracing::Level::DEBUG) {
                                let live = self.pipeline_is_live();
                                let snapshot = self.metrics.raw_snapshot();
                                let articles_not_found = snapshot.articles_not_found;
                                // Folded over every job, so only while something
                                // is moving; an idle pipeline's health is unchanged.
                                let min_health: Option<u32> = live.then(|| self.jobs.values()
                                    .filter(|s| !matches!(s.status, JobStatus::Failed { .. } | JobStatus::Complete | JobStatus::Partial))
                                    .filter(|s| s.spec.total_bytes > 0)
                                    .map(|s| (s.spec.total_bytes.saturating_sub(s.failed_bytes) * 1000 / s.spec.total_bytes) as u32)
                                    .min()).flatten();
                                debug!(
                                    active = self.articles_in_flight,
                                    queue = snapshot.download_queue_depth,
                                    speed_mbps = format!("{:.1}", snapshot.current_download_speed as f64 / (1024.0 * 1024.0)),
                                    downloaded_mb = snapshot.bytes_downloaded / (1024 * 1024),
                                    segments = snapshot.segments_downloaded,
                                    decode_pending = snapshot.decode_pending,
                                    decode_pending_mb = snapshot.decode_pending_bytes / (1024 * 1024),
                                    decode_active_mb = snapshot.decode_active_bytes / (1024 * 1024),
                                    write_backlog_mb = snapshot.write_buffered_bytes / (1024 * 1024),
                                    write_backlog_segments = snapshot.write_buffered_segments,
                                    pressure_state = snapshot.download_pressure_state.as_str(),
                                    pressure_reason = snapshot.download_pressure_reason.as_str(),
                                    direct_write_evictions = snapshot.direct_write_evictions,
                                    articles_not_found,
                                    not_found_answers = snapshot.download_failures_article_not_found,
                                    health = min_health.map_or_default(|h| format!("{:.1}%", h as f64 / 10.0)),
                                    "pipeline tick"
                                );
                                }
                            }
                            _ = stalled_download_interval.tick(), if open!(29) && drive => {
                                hear!(29);
                                turn_timer.resume(PipelinePhase::StallCheck);
                                count_periodic_tick();
                                // A stall needs a transfer in flight; with none the
                                // walk over every job would find nothing.
                                idle_tick = self.articles_in_flight_by_job.is_empty();
                                if !idle_tick {
                                    self.auto_pause_stalled_downloads();
                                }
                            }
                            _ = state_reconcile_interval.tick(), if open!(30) && drive => {
                                hear!(30);
                                turn_timer.resume(PipelinePhase::StateReconcile);
                                idle_tick = true;
                                count_periodic_tick();
                                self.reconcile_candidate_jobs().await;
                            }
                            () = std::future::ready(()), if next_batch => {
                                turn_timer.resume(PipelinePhase::RestoreBatch);
                                idle_tick = true;
                            }
                            // Last, under the bias: nothing more is ready.
                            () = std::future::ready(()), if busy => {
                                passed = true;
                            }
                        }
                    };
                }
                // An idle turn waits once for whatever comes. A busy turn
                // takes, in order, every arm ready now, each at most once,
                // and goes on when none is.
                loop {
                    if busy || next_batch {
                        turn_select!(biased)
                    } else {
                        turn_select!()
                    }
                    if !busy || passed {
                        break;
                    }
                }
                turn_active |= !idle_tick;
            }

            #[cfg(any(test, feature = "pipeline-test-fixtures"))]
            self.pump_decode_queue();
            turn_timer.end_of_turn(self.jobs.len());
            let live = self.pipeline_is_live();
            if turn_active {
                self.reconcile_clean = false;
            }
            dispatch_due = turn_active;
            let now_driving = self.has_work_to_drive();
            self.shared_state.queue.set_driving(now_driving);
            if !now_driving {
                if driving {
                    // The reconcile tick's safety net runs once as the work
                    // stops, rather than on a tick nobody will take.
                    self.reconcile_candidate_jobs().await;
                }
                if driving || turn_active || !self.reports_due.is_empty() {
                    self.settle_parked_gauges();
                }
            }
            let settled = self.memory_settled(now_driving);
            if Self::memory_release_due(memory_settled, settled) {
                self.release_idle_memory();
            }
            memory_settled = settled;
            driving = now_driving;
            if live != metrics_live {
                metrics_live = live;
                metrics_snapshot_interval = Self::metrics_snapshot_timer(live);
            }
        }

        self.hand_on_taken_results_at_stop(pending_download_results)
            .await;
        self.drain().await;
        info!("pipeline stopped");
    }

    // The results a turn took and had not handed on when the loop saw the
    // stop. Each is out of the in-flight count, so the drain does not wait
    // for it: unless it is put down here, its bytes are in no checkpoint and
    // fetched again after the restart. They are handed on in the order
    // taken, before the drain settles the volumes and takes the last
    // checkpoint. At the stop nothing parks, and a wait for a volume ends
    // with the stop's span, as the drain's own hand-on does.
    pub(in crate::pipeline) async fn hand_on_taken_results_at_stop(
        &mut self,
        mut taken: VecDeque<DownloadResult>,
    ) {
        if taken.is_empty() {
            return;
        }
        self.volume_writers.end_waits_at(
            Arc::clone(&self.shutdown_settle.clock),
            self.shutdown_settle.end(),
        );
        while let Some(result) = taken.pop_front() {
            self.process_released_download_done_with(result, false, false)
                .await;
        }
    }

    pub(crate) async fn process_download_result_turn(
        &mut self,
        pending: &mut VecDeque<DownloadResult>,
        metrics_interval: &mut tokio::time::Interval,
    ) -> usize {
        let mut processed = 0;
        // Each job a result landed for is reported once the turn is done: at
        // once if its stage moved, else on the snapshot tick.
        let mut reported = BTreeSet::new();
        while processed < Self::DOWNLOAD_RESULTS_PER_TURN {
            // Parked fronts their volume has room for go first once a volume
            // may have some, the previous result's step among what may have
            // given it.
            self.unpark_download_results();
            let handed = if let Some(result) = self.take_retried_download_result() {
                let job_id = result.job_id;
                (job_id, self.process_retried_download_done(result).await)
            } else if let Some(result) = pending.pop_front() {
                let job_id = result.job_id;
                (job_id, self.process_released_download_done(result).await)
            } else {
                break;
            };
            let (job_id, handed) = handed;
            // One parked again waits for its wake and is not counted.
            if !handed {
                continue;
            }
            reported.insert(job_id);
            processed += 1;
            // Return freed connections during ingestion rather than waiting
            // until the entire result batch has been processed.
            self.drain_ready_lane_control_messages();
            if self.take_download_dispatch_wake() {
                self.dispatch_downloads();
            }
        }
        for job_id in reported {
            self.report_job_soon(job_id);
        }
        if processed != 0 {
            // A backlog can keep every actor operation immediately ready.
            // Let the timer driver and transport tasks run between batches.
            tokio::task::yield_now().await;
        }
        // Busy turns skip the blocking select. Poll the same interval here
        // without waiting so sustained results cannot starve UI refreshes.
        let due = std::future::poll_fn(|cx| {
            std::task::Poll::Ready(metrics_interval.poll_tick(cx).is_ready())
        })
        .await;
        if due {
            self.refresh_periodic_snapshot();
        }
        processed
    }

    pub(in crate::pipeline) fn refresh_periodic_snapshot(&mut self) {
        self.checkpoint_server_attribution_if_due();
        self.report_due_jobs();
        // Queue edits can change eligibility while the data plane is idle.
        // The existing active/idle tick cadence bounds these small walks.
        self.publish_download_footprint_metrics();
        self.metrics_rates_moving = self.shared_state.metrics_snapshot().current_download_speed > 0;
        // The bandwidth tick: the usenet/torrent shares follow what each
        // side moved at since the split last measured.
        self.measure_split();
        self.apply_global_rate();
    }

    // Publish the download side's memory footprint.
    //
    // Both readings are walks — the dispatch reservations for the bytes, the
    // job order for the ranking — so they are taken on the snapshot tick and
    // never on an article path. The reservation map is the authoritative
    // record of articles handed to a lane and not yet reconciled, which is
    // exactly the raw bytes the lanes are holding.
    fn publish_download_footprint_metrics(&self) {
        self.metrics.download_lane_inflight_bytes.store(
            self.rate_limit_reservations.values().sum::<u64>(),
            std::sync::atomic::Ordering::Relaxed,
        );
        let eligible = self.download_scheduler_eligible_jobs().len();
        self.metrics
            .download_jobs_eligible
            .store(eligible, std::sync::atomic::Ordering::Relaxed);
        self.metrics.download_jobs_hot.store(
            usize::from(eligible > 0),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    pub(crate) fn consume_due_checkpoint_rechecks(&mut self) {
        let now = Instant::now();
        let due: Vec<JobId> = self
            .download_restart_durable_lead_retry_after
            .iter()
            .filter(|(_, ready_at)| **ready_at <= now)
            .map(|(job_id, _)| *job_id)
            .collect();
        for job_id in due {
            self.advance_durable_download_floor(job_id);
        }
        self.download_restart_durable_lead_retry_after
            .retain(|_, ready_at| *ready_at > now);
    }

    pub(crate) fn next_restart_durable_lead_retry_delay(&self) -> Option<std::time::Duration> {
        let now = Instant::now();
        self.download_restart_durable_lead_retry_after
            .values()
            .copied()
            .min()
            .map(|ready_at| ready_at.saturating_duration_since(now))
    }

    fn update_parked_infrastructure_metric(&self) {
        self.metrics
            .parked_infrastructure_work
            .store(self.infrastructure_retries.len(), Ordering::Relaxed);
    }

    pub(in crate::pipeline) fn schedule_infrastructure_retry(
        &mut self,
        delay: Option<std::time::Duration>,
        retry: RetryWork,
    ) {
        self.infrastructure_retries.schedule(delay, retry);
        self.update_parked_infrastructure_metric();
    }

    pub(in crate::pipeline) fn cancel_infrastructure_retries_for_job(&mut self, job_id: JobId) {
        self.infrastructure_retries
            .cancel_where(|retry| retry.work.segment_id.file_id.job_id == job_id);
        self.update_parked_infrastructure_metric();
    }

    pub(in crate::pipeline) fn wake_all_infrastructure_retries(&mut self) -> usize {
        let ready = self.infrastructure_retries.wake_all();
        self.update_parked_infrastructure_metric();
        self.requeue_infrastructure_retry_batch(ready)
    }

    pub(in crate::pipeline) fn wake_infrastructure_retries_for_jobs(
        &mut self,
        jobs: &std::collections::HashSet<JobId>,
    ) -> usize {
        let ready = self
            .infrastructure_retries
            .wake_where(|retry| jobs.contains(&retry.work.segment_id.file_id.job_id));
        self.update_parked_infrastructure_metric();
        self.requeue_infrastructure_retry_batch(ready)
    }

    fn requeue_due_infrastructure_retries(&mut self) -> usize {
        let ready = self
            .infrastructure_retries
            .take_due(tokio::time::Instant::now());
        self.update_parked_infrastructure_metric();
        self.requeue_infrastructure_retry_batch(ready)
    }

    fn requeue_infrastructure_retry_batch(&mut self, ready: Vec<RetryWork>) -> usize {
        let count = ready.len();
        let mut jobs = HashSet::new();
        for retry in ready {
            jobs.insert(retry.work.segment_id.file_id.job_id);
            self.receive_retry_work(retry);
        }
        for job_id in jobs {
            self.report_job_soon(job_id);
        }
        count
    }

    // The results ready now, taken into a list of their own as a turn's
    // start takes them (`drain_ready_download_results`).
    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(in crate::pipeline) fn take_ready_download_results_for_test(
        &mut self,
    ) -> VecDeque<DownloadResult> {
        let mut pending = VecDeque::new();
        self.drain_ready_download_results(&mut pending);
        pending
    }

    fn drain_ready_download_results(&mut self, pending: &mut VecDeque<DownloadResult>) {
        while pending.len() < Self::DOWNLOAD_COMPLETION_DRAIN_LIMIT {
            if let Ok(event) = self.owned_download_lane_event_rx.try_recv() {
                self.handle_owned_download_lane_event(event, pending);
                self.drain_ready_lane_control_messages();
                continue;
            }
            let Ok(result) = self.download_done_rx.try_recv() else {
                break;
            };
            if !self.release_download_result(&result) {
                continue;
            }
            self.note_released_download_result_pending(
                result.job_id,
                Self::released_download_result_lead_bytes(&result),
            );
            pending.push_back(result);
            self.drain_ready_lane_control_messages();
        }
    }

    // Re-enters the delayed retries whose wait is over, at most one channel's
    // worth a turn so a burst never holds the turn up.
    fn drain_ready_retries(&mut self) {
        let mut jobs = HashSet::new();
        for _ in 0..Self::RETRY_DRAIN_LIMIT {
            let Ok(retry) = self.retry_rx.try_recv() else {
                break;
            };
            jobs.insert(retry.work.segment_id.file_id.job_id);
            self.receive_retry_work(retry);
        }
        for job_id in jobs {
            self.report_job_soon(job_id);
        }
    }

    fn drain_ready_lane_control_messages(&mut self) {
        loop {
            match self.download_lane_parked_rx.try_recv() {
                Ok(parked) => self.handle_download_lane_parked(parked),
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => break,
            }
        }

        loop {
            match self.download_refill_rx.try_recv() {
                Ok(request) => self.handle_download_lane_refill_request(request),
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => break,
            }
        }
    }

    // Re-enter a delayed retry into the download queue, dropping stale server
    // exclusions if the NNTP pool was rebuilt between scheduling and re-entry.
    //
    // `exclude_servers` holds pool indices computed under the generation the
    // retry was scheduled in. A `RebuildNntp` bumps `pool_generation` and can
    // reshape the pool (shrink/grow/reorder), so those indices may now point at
    // a different server — excluding the wrong one, or even falsely satisfying
    // the fill-servers-exhausted gate and spilling onto backfill. When the
    // generation no longer matches we discard the exclusions and let the retry
    // fall back to a clean attempt; retention excludes are recomputed fresh
    // from the new pool at order time, so nothing durable is lost.
    pub(in crate::pipeline) fn receive_retry_work(&mut self, retry: crate::pipeline::RetryWork) {
        let crate::pipeline::RetryWork {
            scheduled_pool_generation,
            infrastructure_retry,
            hold: _,
            mut work,
        } = retry;
        let egress_parked = self.egress_quota_parked.remove(&work.segment_id).is_some();
        if self.server_quota_parked.remove(&work.segment_id) || egress_parked {
            self.refresh_server_quota_block_presentation();
        }
        if scheduled_pool_generation != self.pool_generation
            && (!work.exclude_servers.is_empty() || work.avoid_server.is_some())
        {
            // Scheduled under an older pool: carry the tried servers and the
            // hint over by server identity, never read them unmapped.
            work.exclude_servers = self
                .pool_layouts
                .set(scheduled_pool_generation, work.exclude_servers);
            work.avoid_server = work
                .avoid_server
                .and_then(|server| self.pool_layouts.index(scheduled_pool_generation, server));
            debug!(
                segment = %work.segment_id,
                scheduled_generation = scheduled_pool_generation,
                current_generation = self.pool_generation,
                "carried server exclusions on retry across an NNTP pool rebuild"
            );
        }
        if infrastructure_retry {
            self.note_infrastructure_retry_requeued(work.segment_id.file_id.job_id);
        }
        self.requeue_retry_work(work);
    }

    // Re-enters a retry that `note_retry_scheduled` booked, draining its
    // pending-retry counters before the work goes back on the queue.
    pub(crate) fn requeue_retry_work(&mut self, work: DownloadWork) {
        self.note_retry_requeued(work.segment_id);
        self.enqueue_download_work(work);
    }

    // Queues download work that no scheduled retry stands behind.
    //
    // Leaves the pending-retry counters alone: those count retries still in
    // flight, and the pass-end gates read the job-wide one. Draining it here
    // for fresh work would cancel some other segment's real pending retry and
    // let the download pass end before that retry fires.
    pub fn enqueue_download_work(&mut self, work: DownloadWork) {
        // Work every server is excluded from can never be seated by a lane:
        // the queue would hold it, and the job with it, indefinitely. Every
        // producer of a re-queue passes through here, so this is where the
        // article is retired instead.
        if let Some(work) = self.enqueue_servable_download_work(work) {
            let job_id = work.segment_id.file_id.job_id;
            self.book_unservable_work(&work);
            self.update_queue_metrics();
            self.maybe_finish_download_pass(job_id);
        }
    }

    // [`Self::enqueue_download_work`], except that work no server may serve
    // is handed back instead of booked.
    #[inline]
    pub(crate) fn enqueue_servable_download_work(
        &mut self,
        work: DownloadWork,
    ) -> Option<DownloadWork> {
        let job_id = work.segment_id.file_id.job_id;
        let segment_id = work.segment_id;
        if self
            .jobs
            .get(&job_id)
            .is_none_or(|state| is_terminal_status(&state.status))
        {
            debug!(
                job_id = job_id.0,
                segment = %segment_id,
                "dropping download work for a job that is gone or terminal"
            );
            return None;
        }
        // A lane or delayed retry may return work after the feed's verdict.
        // It must not put an abandoned file back into dispatch.
        if self
            .post_probes
            .verdicts
            .get(&job_id)
            .is_some_and(|verdict| verdict.abandons_file(segment_id.file_id.file_index))
        {
            if self.book_terminal_segment(segment_id, SegmentTerminalState::Abandoned)
                && let Some(verdict) = self.post_probes.verdicts.get_mut(&job_id)
            {
                verdict.abandon_article(segment_id.file_id.file_index, segment_id.segment_number);
            }
            self.update_queue_metrics();
            self.maybe_finish_download_pass(job_id);
            return None;
        }
        if self.no_server_can_serve(job_id, work.exclude_servers) {
            return Some(work);
        }
        // The job's root classes the work.
        let mut work = work;
        self.graph_requeued(&mut work);
        let parks = self.requeue_parks(&work);
        if let Some(active) = self
            .jobs
            .get_mut(&job_id)
            .and_then(|state| state.articles.active_mut())
        {
            if parks {
                active.recovery_queue.push(work);
            } else {
                active.download_queue.push(work);
            }
        }
        None
    }

    // Wait, off the runtime, for every volume's writer to put down what it
    // holds, until the stop's settle clock reads `end`. Each volume that
    // still holds writes then is warned of and left.
    async fn settle_volumes_until(&self, end: std::time::Instant, lost: &'static str) {
        let writers = Arc::clone(&self.volume_writers);
        let clock = Arc::clone(&self.shutdown_settle.clock);
        match tokio::task::spawn_blocking(move || writers.settle_until(&*clock, end)).await {
            Ok(left) => {
                for volume in left {
                    warn!(
                        volume = %volume.label,
                        operations = volume.operations,
                        bytes = volume.bytes,
                        "a volume's writer stood still at shutdown; what it held is left unwritten"
                    );
                }
            }
            Err(_) => warn!("{lost}"),
        }
    }

    pub(crate) async fn drain(&mut self) {
        self.db.stop_checkpoint_retries();
        // A failed job whose working directory is still being released
        // records its history before the pipeline is down.
        self.hear_failed_job_releases().await;
        // From here on the loop stands still for no volume without an end:
        // a wait of its own for a volume that does not move is given up
        // when the stop's span is over, and the job it was made for is
        // left at its last checkpoint. The work still out has one span to
        // come in.
        self.volume_writers.end_waits_at(
            Arc::clone(&self.shutdown_settle.clock),
            self.shutdown_settle.end(),
        );
        // Results parked for a volume's room are handed on within that span.
        self.hand_on_parked_results_at_stop().await;
        // Unblock lanes waiting on deferred refills so they can finish their
        // batches and exit; dropping the senders answers them with an error.
        self.drain_inflight_download_and_decode_work().await;
        // Every volume's writer puts down what it holds before the last
        // checkpoint is taken, so that checkpoint records all of it. Every
        // wait for a volume from here to the end of the stop shares one
        // span, begun here: the settles, each of which has what the one
        // before left of it, and the loop's own waits while it takes back
        // what the runs came to. A volume that still holds writes when the
        // span is over is left behind: what it holds is in no checkpoint,
        // so it is fetched again.
        let settle_end = self.shutdown_settle.end();
        self.volume_writers
            .end_waits_at(Arc::clone(&self.shutdown_settle.clock), settle_end);
        // A graph job's run or repair still out on a thread speaks through
        // the run mail; heard here, so nothing of a job is out when the
        // pipeline is down and the checkpoint holds what it came to.
        //
        // A repair or a replay out on its thread writes the job's files, and
        // the checkpoint this drain takes must follow what it wrote, so with
        // one out the drain is waited for to its end; each stops at its next
        // read once shutdown has begun, so the wait is short. With only runs
        // out the wait is for threads that write nothing the checkpoint
        // depends on, so it is bounded. A job with a run still out when the
        // bound ends is left as a kill would leave it: `checkpoint_graph_holds`
        // passes it over and it keeps the checkpoint it last wrote.
        if self.graph_drain_waits_for_loans() {
            waited_shutdown_step("graph repairs", self.drain_graph_runs()).await;
        } else {
            bounded_shutdown_step("graph runs", self.drain_graph_runs()).await;
        }
        // A graph failure may start its release when the last worker ends.
        self.hear_failed_job_releases().await;
        self.settle_volumes_until(
            settle_end,
            "the volume writers could not be drained at shutdown",
        )
        .await;
        self.hear_volume_rooms();
        self.hear_graph_runs();
        // A repair the stop ended while its job's volume still held writes
        // is taken back now that the volume had its time. What taking it
        // back queued is put down within the same span, so the checkpoint
        // records it as it does any other job's.
        if self.take_back_stopped_repairs() {
            self.drain_graph_runs().await;
            self.settle_volumes_until(
                settle_end,
                "the volume writers could not be drained after a stopped repair was taken back",
            )
            .await;
            self.hear_volume_rooms();
            self.hear_graph_runs();
        }
        self.checkpoint_graph_holds();
        // What the page-out put on scratch went through the writers too,
        // and the checkpoint that records it waits for those writes: they
        // are put down as the rest was, and the checkpoints they bear out
        // are queued as the jobs hear it.
        self.settle_volumes_until(
            settle_end,
            "the volume writers could not be drained after the last checkpoint",
        )
        .await;
        self.hear_volume_rooms();
        self.hear_graph_runs();

        if self.articles_in_flight > 0 || self.has_queued_or_active_decode() {
            warn!(
                articles_in_flight = self.articles_in_flight,
                active_decodes = self.active_decodes_by_job.total(),
                "shutdown drain ended with in-flight pipeline work"
            );
        } else {
            info!("shutdown drain completed active download/decode work");
        }

        if self.articles_in_flight > 0 {
            info!(
                active = self.articles_in_flight,
                "draining in-flight downloads"
            );
        }
        self.flush_server_attribution();
        self.flush_support_facts();
        // The database writes of the drain are waited for to their end: the
        // process must not exit or start again while one of them runs. A slow
        // one is warned about once, by name.
        if let Err(error) = waited_shutdown_write(
            "bandwidth usage flush",
            self.shared_state.queue.clone().flush_bandwidth(),
        )
        .await
        {
            warn!(error = %error, "failed to flush pending bandwidth usage during drain")
        }

        // Join any detached fire-and-forget writes still in flight (runtime
        // writes such as a proven pipelining depth) so shutdown does not drop
        // them.
        self.join_fire_and_forget_tasks().await;
        self.retry_kept_archives_at_drain();
        if let Err(error) =
            waited_shutdown_write("ordered database writes", self.db.flush_write_queue()).await
        {
            warn!(%error, "failed to flush ordered database writes during drain")
        }
        self.warn_of_kept_archives();
    }

    // The release of a failed job's working directory is file work on
    // another thread; the job's Failed outcome and history row are written
    // here once it reports, because the history lists what the release left
    // in the folder. The wait is not abandoned: a bound would leave the job
    // an active row whose folder may already be gone, and the next start
    // would restore it and download it again. A slow release is warned
    // about once.
    async fn hear_failed_job_releases(&mut self) {
        waited_shutdown_step("failed job folder release", async {
            while !self.releasing_failed_jobs.is_empty() {
                let Some(released) = self.failed_release_rx.recv().await else {
                    break;
                };
                self.handle_failed_job_released(released);
            }
        })
        .await;
    }

    // A decode running, or an undecoded body queued for one. Only tests
    // queue undecoded bodies.
    fn has_queued_or_active_decode(&self) -> bool {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        if !self.pending_decode.is_empty() {
            return true;
        }
        !self.active_decodes_by_job.is_empty()
    }

    fn has_decode_drain_work(&self) -> bool {
        self.has_queued_or_active_decode()
            || self.metrics.decode_pending.load(Ordering::Relaxed) > 0
    }

    fn has_download_or_decode_drain_work(&self) -> bool {
        self.articles_in_flight > 0 || self.has_decode_drain_work()
    }

    async fn drain_inflight_download_and_decode_work(&mut self) {
        #[cfg(any(test, feature = "pipeline-test-fixtures"))]
        self.pump_decode_queue();

        while self.has_download_or_decode_drain_work() {
            let event = tokio::time::timeout(Self::SHUTDOWN_DRAIN_IDLE_TIMEOUT, async {
                tokio::select! {
                    result = self.download_done_rx.recv(), if self.articles_in_flight > 0 => {
                        result.map(ShutdownDrainEvent::Download)
                    }
                    result = self.owned_download_lane_event_rx.recv(), if self.articles_in_flight > 0 => {
                        result.map(ShutdownDrainEvent::OwnedDownload)
                    }
                    result = self.decode_done_rx.recv(), if self.has_decode_drain_work() => {
                        result.map(ShutdownDrainEvent::Decode)
                    }
                }
            })
            .await;

            match event {
                Ok(Some(ShutdownDrainEvent::Download(result))) => {
                    self.handle_download_done(result).await;
                    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                    self.pump_decode_queue();
                }
                Ok(Some(ShutdownDrainEvent::OwnedDownload(event))) => {
                    let mut pending = VecDeque::new();
                    self.handle_owned_download_lane_event(event, &mut pending);
                    while let Some(result) = pending.pop_front() {
                        let reported_job = result.job_id;
                        // At the stop nothing parks: the writes are bounded
                        // by its span.
                        self.process_released_download_done_with(result, false, false)
                            .await;
                        self.report_job(reported_job);
                    }
                    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                    self.pump_decode_queue();
                }
                Ok(Some(ShutdownDrainEvent::Decode(result))) => {
                    self.handle_decode_done(result).await;
                    #[cfg(any(test, feature = "pipeline-test-fixtures"))]
                    self.pump_decode_queue();
                }
                Ok(None) => {
                    warn!("shutdown drain channel closed before in-flight work completed");
                    break;
                }
                Err(_) => {
                    warn!(
                        articles_in_flight = self.articles_in_flight,
                        active_decodes = self.active_decodes_by_job.total(),
                        decode_pending = self.metrics.decode_pending.load(Ordering::Relaxed),
                        idle_timeout_secs = Self::SHUTDOWN_DRAIN_IDLE_TIMEOUT.as_secs(),
                        "timed out waiting for in-flight download/decode work during shutdown"
                    );
                    break;
                }
            }
        }
    }

    // Every graph job pages what it holds in RAM to scratch and is
    // checkpointed, before the database write queue is flushed: a restart
    // then reads those holds back instead of fetching them again. A job whose
    // page-out failed keeps the checkpoint it last wrote, which describes
    // only bytes that were written.
    fn checkpoint_graph_holds(&mut self) {
        let jobs: Vec<JobId> = self.graph_jobs.keys().copied().collect();
        for job_id in jobs {
            // A job with an operation still out on a volume whose writer
            // stood still through the drain, or with a repair the stop
            // ended before the volume let go, is left as its last checkpoint
            // has it: reading its files here would wait on that writer,
            // and no checkpoint taken now could be borne out.
            // A repair that came back stopped after the writers had their
            // time is not waited for again: its job is left the same way.
            let left = self.graph_jobs.get_mut(&job_id).is_some_and(|graph| {
                graph.leave_stopped_repair();
                graph.pending().given_up() || graph.disk().is_some_and(|disk| !disk.quiet())
            });
            if left {
                warn!(
                    job_id = job_id.0,
                    "a volume's writer still holds the job's files at shutdown; its holds are not paged out"
                );
                continue;
            }
            // The steps no checkpoint has read yet are taken before the
            // page-out, so a failed one leaves the checkpoint of every step.
            self.take_stepped_graph_checkpoint(job_id);
            let Some(graph) = self.graph_jobs.get_mut(&job_id) else {
                continue;
            };
            if graph.awaits_mail() {
                // Its run or repair outlasted the bound on the drain and
                // still works on the job's files: nothing new is written
                // about it.
                warn!(
                    job_id = job_id.0,
                    "graph job still has work out at shutdown; keeping its last checkpoint"
                );
                self.flush_graph_checkpoint(job_id);
                continue;
            }
            if let Err(error) = graph.page_out_holds() {
                warn!(job_id = job_id.0, %error, "could not page graph holds out at shutdown");
                self.flush_graph_checkpoint(job_id);
                continue;
            }
            self.checkpoint_graph_job(job_id);
            self.flush_graph_checkpoint(job_id);
        }
    }

    // Whether a graph job, live or retiring, has a repair, a replay or a
    // verification out on its thread, which the shutdown drain waits for.
    pub(in crate::pipeline) fn graph_drain_waits_for_loans(&self) -> bool {
        self.graph_jobs
            .values()
            .chain(self.retiring_graph_jobs.values())
            .any(|job| job.loan_out())
    }

    // Every run is heard out and stopped where it stands: a run waits for
    // bytes, or for a member's owner, that nothing will bring once the
    // pipeline is down, and what it read is on its shelf for the restored
    // job. A repair out on its thread is heard to its end, and whatever its
    // ruling starts is stopped in turn.
    async fn drain_graph_runs(&mut self) {
        // A run or a repair that stands still for a volume's writer on its
        // own thread goes on and ends as stopped, reading back nothing: its
        // last mail is not waited for behind a volume that does not move.
        // What the volume holds has the stop's span to be put down, after
        // this. The runs are stopped first, so one that goes on says no
        // more.
        //
        // The wait ends only because nothing new goes out: a repair the
        // stop ended lends the set's next as it is taken back, and that one
        // is stopped in turn, round and round. So the drain raises the
        // shutdown that refuses every loan itself, whoever began it.
        self.shared_state
            .shutdown_started()
            .store(true, std::sync::atomic::Ordering::Release);
        let limit = self.graph_slot_limit();
        for job in self.graph_jobs.values_mut() {
            job.stop_runs(limit);
        }
        self.volume_writers.stop_waits();
        loop {
            self.hear_graph_runs();
            let limit = self.graph_slot_limit();
            for job in self.graph_jobs.values_mut() {
                job.stop_runs(limit);
            }
            if !self
                .graph_jobs
                .values()
                .chain(self.retiring_graph_jobs.values())
                .any(|job| job.awaits_mail())
            {
                return;
            }
            match self.graph_runs.recv().await {
                Some(said) => self.graph_run_said(said),
                None => {
                    warn!("shutdown drain channel closed before in-flight work completed");
                    return;
                }
            }
        }
    }
}

enum ShutdownDrainEvent {
    Download(DownloadResult),
    OwnedDownload(OwnedDownloadLaneEvent),
    Decode(DecodeDone),
}

// The decoded bytes that may be parked in memory outside the volume
// writers, sized from the memory tier's base size
// (`BacklogSizing::base_bytes`) and the machine's memory. What waits on a
// volume has that volume's own limits (`volume_buffer_figure`).
pub(crate) fn compute_write_backlog_budget_bytes(
    profile: &SystemProfile,
    backlog_base_bytes: usize,
) -> usize {
    write_backlog_budget_bytes_on(profile, backlog_base_bytes, AndroidMemory::of(profile))
}

fn write_backlog_budget_bytes_on(
    profile: &SystemProfile,
    backlog_base_bytes: usize,
    android: Option<AndroidMemory>,
) -> usize {
    if let Some(android) = android {
        return at_most(usize::MAX, android.share_bytes);
    }
    weaver_server_base::runtime::backlog_sizing::write_backlog_bytes(
        &profile.disk.storage_class,
        backlog_memory_ceiling_bytes(profile),
        backlog_base_bytes,
    )
}

// The bytes that may wait to be decoded, sized from the memory tier's base
// size, the machine's memory and the write backlog limit.
pub(crate) fn compute_decode_backlog_budget_bytes(
    profile: &SystemProfile,
    backlog_base_bytes: usize,
    write_backlog_budget_bytes: usize,
) -> usize {
    decode_backlog_budget_bytes_on(
        profile,
        backlog_base_bytes,
        write_backlog_budget_bytes,
        AndroidMemory::of(profile),
    )
}

fn decode_backlog_budget_bytes_on(
    profile: &SystemProfile,
    backlog_base_bytes: usize,
    write_backlog_budget_bytes: usize,
    android: Option<AndroidMemory>,
) -> usize {
    if let Some(android) = android {
        return at_most(usize::MAX, android.share_bytes);
    }
    weaver_server_base::runtime::backlog_sizing::decode_backlog_bytes(
        backlog_memory_ceiling_bytes(profile),
        backlog_base_bytes,
        write_backlog_budget_bytes,
    )
}

// The figure every volume's buffer limits are sized on, and the memory that
// caps it: from the hardware profile in force, the machine's memory and what
// the configured connections hold in flight.
pub fn volume_buffer_figure(
    hardware_profile: crate::runtime::HardwareProfile,
    profile: &SystemProfile,
    connections: usize,
) -> (u64, u64) {
    volume_buffer_figure_on(
        hardware_profile,
        profile,
        connections,
        AndroidMemory::of(profile),
    )
}

fn volume_buffer_figure_on(
    hardware_profile: crate::runtime::HardwareProfile,
    profile: &SystemProfile,
    connections: usize,
    android: Option<AndroidMemory>,
) -> (u64, u64) {
    if let Some(android) = android {
        return android.volume_buffer_figure();
    }
    let memory_ceiling_bytes = backlog_memory_ceiling_bytes(profile) as u64;
    let figure_bytes = download::volume_pace::total_buffer_budget_bytes(
        hardware_profile,
        memory_ceiling_bytes,
        connections,
        download::volume_pace::TYPICAL_ARTICLE_BYTES,
    );
    (figure_bytes, memory_ceiling_bytes)
}

pub(crate) fn timestamp_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub(crate) fn is_terminal_status(status: &JobStatus) -> bool {
    status.finished()
}

// Counts the database calls the actor awaits, by call site, so a test can
// pin which turns make none.
#[cfg(any(test, feature = "pipeline-test-fixtures"))]
pub(crate) mod actor_db {
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    static CALLS: Mutex<BTreeMap<(&'static str, u32), u64>> = Mutex::new(BTreeMap::new());

    pub(crate) fn count(caller: &'static std::panic::Location<'static>) {
        *CALLS
            .lock()
            .expect("actor db counter poisoned")
            .entry((caller.file(), caller.line()))
            .or_default() += 1;
    }

    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(crate) fn total() -> u64 {
        CALLS
            .lock()
            .expect("actor db counter poisoned")
            .values()
            .sum()
    }
}

#[cfg(test)]
mod uu_spool_tests {
    use super::*;

    // The UU spool limit is the write backlog eight times over, between
    // 64 MiB and 4 GiB, and never wraps where 4 GiB is not addressable.
    #[test]
    fn the_uu_spool_limit_is_bounded_on_every_width() {
        const MIB: usize = 1024 * 1024;
        assert_eq!(compute_uu_spool_max_bytes(MIB), 64 * MIB);
        assert_eq!(compute_uu_spool_max_bytes(48 * MIB), 384 * MIB);
        #[cfg(target_pointer_width = "64")]
        assert_eq!(compute_uu_spool_max_bytes(1024 * MIB), 4 << 30);
        #[cfg(target_pointer_width = "32")]
        assert_eq!(compute_uu_spool_max_bytes(1024 * MIB), usize::MAX);
    }
}

#[cfg(test)]
mod android_limit_tests {
    use super::*;
    use crate::runtime::HardwareProfile;
    use crate::runtime::system_profile::{
        CpuProfile, DiskProfile, FilesystemType, MemoryProfile, StorageKind,
    };

    // On Android the write backlog, the decode backlog and the volume
    // buffers all take the platform's share, on every storage class; off it
    // none of them reads the row.
    #[test]
    fn the_backlogs_and_volume_buffers_take_the_android_share() {
        const MIB: u64 = 1024 * 1024;
        for (memory_mib, share_mib) in [(1024, 24), (2048, 32), (4096, 64), (8192, 128)] {
            for storage_class in [
                StorageKind::Solid,
                StorageKind::Rotational,
                StorageKind::Network,
                StorageKind::Unknown,
            ] {
                let machine = SystemProfile {
                    cpu: CpuProfile {
                        physical_cores: 4,
                        logical_cores: 4,
                        simd: Default::default(),
                        cgroup_limit: None,
                    },
                    memory: MemoryProfile {
                        total_bytes: memory_mib * MIB,
                        available_bytes: memory_mib * MIB / 2,
                        cgroup_limit: None,
                        guessed: false,
                    },
                    disk: DiskProfile {
                        storage_class,
                        filesystem: FilesystemType::Ext4,
                        sequential_write_mbps: 0.0,
                        random_read_iops: 0.0,
                        same_filesystem: true,
                    },
                };
                let base = 144 * MIB as usize;
                let share = share_mib * MIB;
                let android = AndroidMemory::on(&machine, true);
                let write = write_backlog_budget_bytes_on(&machine, base, android);
                assert_eq!(write as u64, share);
                assert_eq!(
                    decode_backlog_budget_bytes_on(&machine, base, write, android) as u64,
                    share
                );
                let efficient = HardwareProfile::Efficient;
                assert_eq!(
                    volume_buffer_figure_on(efficient, &machine, 20, android),
                    (share, share * 8)
                );

                assert_eq!(AndroidMemory::on(&machine, false), None);
                let ceiling = backlog_memory_ceiling_bytes(&machine);
                assert_eq!(
                    write_backlog_budget_bytes_on(&machine, base, None),
                    weaver_server_base::runtime::backlog_sizing::write_backlog_bytes(
                        &machine.disk.storage_class,
                        ceiling,
                        base
                    )
                );
                assert_eq!(
                    volume_buffer_figure_on(efficient, &machine, 20, None).1,
                    ceiling as u64
                );
            }
        }
    }
}
