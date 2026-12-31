// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The metric catalogue: every family `/metrics` can emit, as data.
//
// Nothing outside this file may invent a metric name. Because the encoder
// only accepts a [`MetricFamily`], adding a series means adding an entry here,
// which in turn means it gets a HELP, a TYPE and a declared label set.

use super::encode::{MetricFamily, MetricKind};

macro_rules! metric_families {
    ($(
        $ident:ident = ($name:literal, $kind:ident, [$($label:literal),* $(,)?], $help:literal
            $(, deprecated_by = $replacement:literal)? $(,)?);
    )*) => {
        $(
            pub(crate) static $ident: MetricFamily = MetricFamily {
                name: $name,
                kind: MetricKind::$kind,
                labels: &[$($label),*],
                help: $help,
                deprecated_by: metric_families!(@deprecated $($replacement)?),
            };
        )*

        // The catalogue exists for the exposition and documentation tests;
        // production rendering reaches for the individual statics.
        #[allow(dead_code)]
        static CATALOG: &[&MetricFamily] = &[$(&$ident),*];

        // Every family the exporter is capable of emitting.
        #[allow(dead_code)]
        pub(crate) fn metric_catalog() -> &'static [&'static MetricFamily] {
            CATALOG
        }
    };
    (@deprecated) => { None };
    (@deprecated $replacement:literal) => { Some($replacement) };
}

metric_families! {
    LOG_DROPPED_EVENTS = ("weaver_log_dropped_events_total", Counter, ["sink"],
        "Whole log events dropped because of size, queue pressure, or shutdown.");
    LOG_WRITE_ERRORS = ("weaver_log_write_errors_total", Counter, ["sink"],
        "Log events whose sink write failed.");
    // ---- process / build ------------------------------------------------
    BUILD_INFO = ("weaver_build_info", Gauge,
        ["version", "commit", "target_arch", "target_os", "decoder_tier", "database_backend",
         "tls_backend"],
        "Static build information; always 1.");
    START_TIME_SECONDS = ("weaver_start_time_seconds", Gauge, [],
        "Unix timestamp at which this process started.");

    // ---- global gate ----------------------------------------------------
    PIPELINE_PAUSED = ("weaver_pipeline_paused", Gauge, [],
        "Whether the entire pipeline is globally paused.");
    DOWNLOAD_GATE = ("weaver_pipeline_download_gate", Gauge, ["reason"],
        "Current global download gate; exactly one reason is 1.");
    SCHEDULED_SPEED_LIMIT = ("weaver_pipeline_scheduled_speed_limit_bytes_per_second", Gauge, [],
        "Speed limit imposed by the active schedule; zero means no scheduled limit.");

    // ---- egress download quotas ------------------------------------------
    EGRESS_QUOTA_ENABLED = ("weaver_egress_download_quota_enabled", Gauge, ["egress_id"],
        "Whether an egress has a download quota.");
    EGRESS_QUOTA_LIMIT_BYTES = ("weaver_egress_download_quota_limit_bytes", Gauge, ["egress_id"],
        "Configured egress download quota for the current window; 0 when no quota is configured, so clamp the denominator before dividing by it.");
    EGRESS_QUOTA_USED_BYTES = ("weaver_egress_download_quota_used_bytes", Gauge, ["egress_id"],
        "Bytes charged in the current egress quota window.");
    EGRESS_QUOTA_RESERVED_BYTES = ("weaver_egress_download_quota_reserved_bytes", Gauge,
        ["egress_id"], "Bytes reserved for in-flight downloads against the egress quota.");
    EGRESS_QUOTA_REMAINING_BYTES = ("weaver_egress_download_quota_remaining_bytes", Gauge,
        ["egress_id"], "Remaining admissible bytes in the current egress quota window.");
    EGRESS_QUOTA_BLOCKED = ("weaver_egress_download_quota_blocked", Gauge, ["egress_id"],
        "Whether the egress currently turns downloads away because of its quota.");
    DOWNLOAD_BLOCK_WINDOW_END_SECONDS = ("weaver_download_quota_block_window_end_seconds", Gauge, [],
        "When the quota holding downloads resets, as a unix timestamp; 0 while no quota holds them.");

    // ---- queue mix ------------------------------------------------------
    PIPELINE_JOBS = ("weaver_pipeline_jobs", Gauge, ["status"],
        "Number of known jobs by status.");

    // ---- duplicate admission --------------------------------------------
    DUPLICATE_ADMISSION = ("weaver_duplicate_admission_decisions_total", Counter,
        ["origin", "status"],
        "Duplicate admission decisions by intake origin and public status.");
    SEMANTIC_DUPLICATE_LIFECYCLE = ("weaver_semantic_duplicate_lifecycle_total", Counter, ["event"],
        "Semantic duplicate arbitration lifecycle events.");

    // ---- throughput totals ----------------------------------------------
    BYTES_DOWNLOADED = ("weaver_pipeline_bytes_downloaded_total", Counter, [],
        "Total bytes downloaded by the pipeline.");
    BYTES_DECODED = ("weaver_pipeline_bytes_decoded_total", Counter, [],
        "Total bytes decoded by the pipeline.");
    BYTES_COMMITTED = ("weaver_pipeline_bytes_committed_total", Counter, [],
        "Total decoded bytes the pipeline accepted and handed to the volume writers. Counted at hand-off, before the bytes reach disk: the written-bytes counter of each volume counts what was written.");
    SEGMENTS_DOWNLOADED = ("weaver_pipeline_segments_downloaded_total", Counter, [],
        "Total segments downloaded.");
    SEGMENTS_DECODED = ("weaver_pipeline_segments_decoded_total", Counter, [],
        "Total segments decoded.");
    SEGMENTS_COMMITTED = ("weaver_pipeline_segments_committed_total", Counter, [],
        "Total segments committed.");
    SEGMENTS_RETRIED = ("weaver_pipeline_segments_retried_total", Counter, [],
        "Total segments retried.");
    SEGMENTS_FAILED_PERMANENT = ("weaver_pipeline_segments_failed_permanent_total", Counter, [],
        "Articles that downloaded but never decoded into place and were left to repair; articles no server had are in weaver_pipeline_articles_not_found_total.");
    PARKED_INFRASTRUCTURE_WORK = ("weaver_pipeline_parked_infrastructure_work", Gauge, [],
        "Segments parked while NNTP infrastructure is unavailable.");
    GENERATION_RECOVERY_REQUEUES = ("weaver_nntp_generation_recovery_requeues_total", Counter, [],
        "Segments requeued after stale NNTP generation failures.");
    DOWNLOAD_DISPATCH_STALL_RECOVERIES = ("weaver_pipeline_download_dispatch_stall_recoveries_total", Counter, ["action"],
        "Download dispatch stalls recovered, by escalation (kick, release).");

    // ---- failures --------------------------------------------------------
    DOWNLOAD_FAILURES = ("weaver_pipeline_download_failures_total", Counter, ["kind"],
        "Failed article download attempts by kind, one per server asked; an article another server then delivers still counts here.");
    ARTICLES_NOT_FOUND = ("weaver_pipeline_articles_not_found_total", Counter, [],
        "Articles booked missing: every server and every message id was tried and none had it. Per-server refusals are download_failures_total{kind=\"article_not_found\"}.");
    DECODE_ERRORS = ("weaver_pipeline_decode_errors_total", Counter, [],
        "Total decode errors.");
    CRC_ERRORS = ("weaver_pipeline_crc_errors_total", Counter, [],
        "Total CRC errors.");

    // ---- queues and buffers ---------------------------------------------
    DOWNLOAD_QUEUE_DEPTH = ("weaver_pipeline_download_queue_depth", Gauge, [],
        "Articles still to fetch across every queued job, recovery articles and jobs outside the queue window included; not connections or jobs.");
    ARTICLES_IN_FLIGHT = ("weaver_pipeline_articles_in_flight", Gauge, [],
        "Articles the download lanes hold right now: sent or about to be sent to a server and not yet answered. Roughly busy connections times pipeline depth. Not the number of jobs or files downloading.");
    ACTIVE_DECODES = ("weaver_pipeline_active_decodes", Gauge, [],
        "Active decode tasks.");
    DECODE_PENDING = ("weaver_pipeline_decode_pending", Gauge, [],
        "Decode pending queue depth.");
    DECODE_PENDING_BYTES = ("weaver_pipeline_decode_pending_bytes", Gauge, [],
        "Raw article bytes queued for decode.");
    DECODE_ACTIVE_BYTES = ("weaver_pipeline_decode_active_bytes", Gauge, [],
        "Raw article bytes currently being decoded.");
    COMMIT_PENDING = ("weaver_pipeline_commit_pending", Gauge, [],
        "Commit pending queue depth.");
    RECOVERY_QUEUE_DEPTH = ("weaver_pipeline_recovery_queue_depth", Gauge, [],
        "Recovery articles still to fetch across the jobs in the queue window; part of weaver_pipeline_download_queue_depth.");
    WRITE_BUFFERED_BYTES = ("weaver_pipeline_write_buffered_bytes", Gauge, [],
        "Buffered write bytes.");
    WRITE_BUFFERED_SEGMENTS = ("weaver_pipeline_write_buffered_segments", Gauge, [],
        "Buffered write segments.");
    WRITE_PENDING_BYTES = ("weaver_pipeline_write_pending_bytes", Gauge, [],
        "Total pending write bytes, including UU spool files.");
    UU_SPOOLED_BYTES = ("weaver_pipeline_uu_spooled_bytes", Gauge, [],
        "Disk-backed UU bytes waiting for their missing prefix.");
    UU_SPOOLED_SEGMENTS = ("weaver_pipeline_uu_spooled_segments", Gauge, [],
        "Disk-backed UU segments waiting for their missing prefix.");
    DECODE_SOFT_LIMIT = ("weaver_pipeline_decode_pressure_soft_limit_bytes", Gauge, [],
        "Decode soft pressure limit in bytes.");
    DECODE_HARD_LIMIT = ("weaver_pipeline_decode_pressure_hard_limit_bytes", Gauge, [],
        "Decode hard pressure limit in bytes.");
    WRITE_SOFT_LIMIT = ("weaver_pipeline_write_pressure_soft_limit_bytes", Gauge, [],
        "Write soft pressure limit in bytes.");
    WRITE_HARD_LIMIT = ("weaver_pipeline_write_pressure_hard_limit_bytes", Gauge, [],
        "Write hard pressure limit in bytes.");
    PRESSURE_STATE = ("weaver_pipeline_download_pressure_state", Gauge, ["state"],
        "Download backpressure state; exactly one state is 1.");
    PRESSURE_REASON = ("weaver_pipeline_download_pressure_reason", Gauge, ["reason"],
        "Download backpressure reason; exactly one reason is 1.");

    // ---- download lanes --------------------------------------------------
    LANES_ACTIVE_BY_MODE = ("weaver_pipeline_download_lanes_active", Gauge, ["mode"],
        "Active article download lanes by pipelining mode.");
    LANE_STATES_ACTIVE = ("weaver_pipeline_download_lane_states_active", Gauge, ["state"],
        "Active article download lanes by scheduler state.");
    LANES_ACTIVE_TOTAL = ("weaver_pipeline_download_lanes_active_total", Gauge, [],
        "Total active article download lanes.",
        deprecated_by = "weaver_pipeline_download_lanes");
    LANES = ("weaver_pipeline_download_lanes", Gauge, [],
        "Total active article download lanes.");
    LANE_INFLIGHT_BYTES = ("weaver_pipeline_download_lane_inflight_bytes", Gauge, [],
        "Raw article bytes handed to download lanes and not yet answered, summed across lanes.");
    DOWNLOAD_JOBS_ELIGIBLE = ("weaver_pipeline_download_jobs_eligible", Gauge, [],
        "Jobs competing for articles: the hot job plus every job queued behind it with fetchable work.");
    DOWNLOAD_JOBS_HOT = ("weaver_pipeline_download_jobs_hot", Gauge, [],
        "One while a job is being downloaded, zero while none is.");
    LANE_PARKS = ("weaver_pipeline_download_lane_parks_total", Counter, ["reason"],
        "Article download lane parks by reason.");
    LANE_LEASE_ITEMS = ("weaver_pipeline_download_lane_lease_items_total", Counter, [],
        "Article work items leased to download lanes.");
    LANE_REFILLS = ("weaver_pipeline_download_lane_refills_total", Counter, ["result"],
        "Lane refill scheduler decisions.");
    LANE_ROOM_WAITS = ("weaver_pipeline_download_lane_room_waits_total", Counter, ["event"],
        "Lane refills held for their volume's room, at its resume line or at its budget (held), and answered once it had room (woken).");
    SCHEDULER_HANDOUTS = ("weaver_pipeline_download_scheduler_handouts_total", Counter, ["kind"],
        "Article handouts cut by the per-server scheduler, by kind.");
    SCHEDULER_IDLE_WITH_SERVABLE = ("weaver_pipeline_download_scheduler_idle_with_servable_total", Counter, [],
        "Scheduler answered idle while a job still had a servable article on that server; always zero when the scheduler is correct.");
    SCHEDULER_SCAN_ITEMS_SKIPPED = ("weaver_pipeline_download_scheduler_scan_items_skipped_total", Counter, [],
        "Queued articles a scheduler queue scan looked at and passed over.");
    SCHEDULER_SCAN_NO_MATCH = ("weaver_pipeline_download_scheduler_scan_no_match_total", Counter, [],
        "Scheduler queue scans that found no article the asking server may fetch.");
    SCHEDULER_HOT_BLOCKED = ("weaver_pipeline_download_scheduler_hot_blocked_total", Counter, ["clause"],
        "Times the hot job had nothing for the asking server, once per clause that refused it.");

    // ---- BODY pipelining proof -------------------------------------------
    BODY_PROOF_EVENTS = ("weaver_pipeline_body_proof_events_total", Counter, ["event"],
        "BODY pipelining proof events.");
    BODY_REPLAY_ITEMS = ("weaver_pipeline_body_replay_items_total", Counter, [],
        "BODY items returned unresolved after a lane reset or failure.");

    // ---- observed limiter and stalls --------------------------------------
    OBSERVED_LIMITER = ("weaver_pipeline_download_observed_limiter", Gauge, ["limiter"],
        "Observed downloader limiter derived from pressure, queue, and server permits; exactly one limiter is 1.");
    PRESSURE_STALLS = ("weaver_pipeline_download_pressure_stalls_total", Counter, [],
        "Hard pressure stalls started.");
    RESTART_DURABLE_LEAD_BLOCKED = ("weaver_pipeline_download_restart_durable_lead_blocked_total",
        Counter, [], "Restart durable lead dispatch blocks.");
    PRESSURE_STALL_DURATION = ("weaver_pipeline_download_pressure_stall_duration_seconds", Counter,
        [], "Cumulative completed hard pressure stall duration.",
        deprecated_by = "weaver_pipeline_download_pressure_stall_seconds_total");
    PRESSURE_STALL_SECONDS = ("weaver_pipeline_download_pressure_stall_seconds_total", Counter, [],
        "Cumulative completed hard pressure stall duration.");
    PRESSURE_CURRENT_STALL = ("weaver_pipeline_download_pressure_current_stall_seconds", Gauge, [],
        "Duration of the hard pressure stall in progress; zero when not stalled.");
    DIRECT_WRITE_EVICTIONS = ("weaver_pipeline_direct_write_evictions_total", Counter, [],
        "Direct write evictions.");
    DEOBFUSCATED_MEMBERS = ("weaver_deobfuscated_members_renamed_total", Counter, [],
        "Delivered files renamed out of an obfuscated in-archive member name.");

    // ---- post-download workers --------------------------------------------
    VERIFY_ACTIVE = ("weaver_pipeline_verify_active", Gauge, [], "Active verification workers.");
    REPAIR_ACTIVE = ("weaver_pipeline_repair_active", Gauge, [], "Active repair workers.");
    EXTRACT_ACTIVE = ("weaver_pipeline_extract_active", Gauge, [], "Active extraction workers.");

    // ---- rates -------------------------------------------------------------
    CURRENT_DOWNLOAD_SPEED = ("weaver_pipeline_current_download_speed_bytes_per_second", Gauge, [],
        "Current download speed, as a recent-window rate (EMA).");
    ARTICLES_PER_SECOND = ("weaver_pipeline_articles_per_second", Gauge, [],
        "Article completion throughput, as a recent-window rate (EMA).");
    DECODE_RATE_MIB = ("weaver_pipeline_decode_rate_mebibytes_per_second", Gauge, [],
        "Decode throughput in MiB/s, as a recent-window rate (EMA).",
        deprecated_by = "weaver_pipeline_decode_rate_bytes_per_second");
    DECODE_RATE_BYTES = ("weaver_pipeline_decode_rate_bytes_per_second", Gauge, [],
        "Decode throughput, as a recent-window rate (EMA).");

    // ---- per-job -----------------------------------------------------------
    JOB_INFO = ("weaver_job_info", Gauge, ["job_id", "job_name", "category", "has_password"],
        "Descriptive labels for a job; always 1. Join on job_id to label the value series.");
    JOB_STATUS = ("weaver_job_status", Gauge, ["job_id", "status"],
        "The job's current status; always 1. Only the active status is emitted, so a job contributes one series rather than one per possible status.");
    JOB_PROGRESS_RATIO = ("weaver_job_progress_ratio", Gauge, ["job_id"],
        "Fractional job progress from 0 to 1.");
    JOB_TOTAL_BYTES = ("weaver_job_total_bytes", Gauge, ["job_id"],
        "Expected total bytes for the job: while it downloads, the post's declared bytes less the recovery held back until a loss asks for it.");
    JOB_DOWNLOADED_BYTES = ("weaver_job_downloaded_bytes", Gauge, ["job_id"],
        "Downloaded bytes for the job: while it downloads, the declared bytes of the total no longer still to come.");
    JOB_OPTIONAL_RECOVERY_BYTES = ("weaver_job_optional_recovery_bytes", Gauge, ["job_id"],
        "Optional recovery bytes available for the job.");
    JOB_OPTIONAL_RECOVERY_DOWNLOADED_BYTES = ("weaver_job_optional_recovery_downloaded_bytes",
        Gauge, ["job_id"], "Optional recovery bytes downloaded for the job.");
    JOB_FAILED_BYTES = ("weaver_job_failed_bytes", Gauge, ["job_id"],
        "Permanently failed bytes for the job.");
    JOB_HEALTH_PER_MILLE = ("weaver_job_health_per_mille", Gauge, ["job_id"],
        "Job health in per-mille.");
    JOB_CREATED_AT_SECONDS = ("weaver_job_created_at_seconds", Gauge, ["job_id"],
        "Unix creation timestamp for the job.");
    JOB_LANE_HELD_ARTICLES = ("weaver_job_download_lane_held_articles", Gauge, ["job_id"],
        "Articles of the job held by download lanes: taken from the pipeline and not yet requested, or on the wire. An article leaves the count when its result, or the article unfetched, is sent back to the pipeline. No series while no lane holds one.");

    // ---- per-server health --------------------------------------------------
    SERVER_INFO = ("weaver_server_info", Gauge,
        ["server_id", "server", "host", "port", "tls", "priority", "backfill"],
        "Static per-server configuration; always 1.");
    SERVER_STATE = ("weaver_server_state", Gauge, ["server_id", "server", "state"],
        "Server health state as a state-set; exactly one state per server is 1.");
    SERVER_STATE_REASON = ("weaver_server_state_reason", Gauge, ["server_id", "server", "reason"],
        "Why the server is cooling down or disabled; 'none' while healthy or degraded.");
    SERVER_STATE_UNTIL_SECONDS = ("weaver_server_state_until_seconds", Gauge,
        ["server_id", "server"],
        "Unix timestamp at which the current cooldown or disable expires; zero when neither applies.");
    SERVER_DISABLED_TOTAL = ("weaver_server_disabled_total", Counter, ["server_id", "server"],
        "Times this server has been disabled since process start.");
    SERVER_SUCCESS_TOTAL = ("weaver_server_success_total", Counter, ["server_id", "server"],
        "Total successful operations per server.");
    SERVER_FAILURE_TOTAL = ("weaver_server_failure_total", Counter, ["server_id", "server"],
        "Total failed operations per server.");
    SERVER_CONSECUTIVE_FAILURES = ("weaver_server_consecutive_failures", Gauge,
        ["server_id", "server"], "Current run of consecutive failures per server.");
    SERVER_LATENCY_MS = ("weaver_server_latency_ms", Gauge, ["server_id", "server"],
        "EWMA latency in milliseconds per server.",
        deprecated_by = "weaver_server_latency_seconds");
    SERVER_LATENCY_SECONDS = ("weaver_server_latency_seconds", Gauge, ["server_id", "server"],
        "EWMA request latency per server.");
    SERVER_CONNECTIONS_AVAILABLE = ("weaver_server_connections_available", Gauge,
        ["server_id", "server"], "Available connection permits per server.");
    SERVER_CONNECTIONS_ACTIVE = ("weaver_server_connections_active", Gauge,
        ["server_id", "server"], "Connections currently checked out per server.");
    SERVER_CONNECTIONS_MAX = ("weaver_server_connections_max", Gauge, ["server_id", "server"],
        "Maximum connections per server.");
    SERVER_CONNECTIONS_CONFIGURED = ("weaver_server_connections_configured", Gauge,
        ["server_id", "server"], "Operator-configured maximum connections per server.");
    SERVER_SOCKETS = ("weaver_server_sockets", Gauge,
        ["server_id", "server", "phase"], "Physical socket occupancy, including idle and closing transports.");
    SERVER_LOCAL_ADMISSION_DENIALS = ("weaver_server_local_admission_denials_total", Counter,
        ["server_id", "server"], "Physical socket acquisitions denied locally.");
    SERVER_PROVIDER_REFUSALS = ("weaver_server_provider_refusals_total", Counter,
        ["server_id", "server"], "Actual connection-capacity refusals received from the provider.");
    SERVER_RECOVERY_EPOCH = ("weaver_server_recovery_epoch", Gauge,
        ["server_id", "server"], "Current transport recovery epoch.");
    SERVER_RECOVERY_PROBE = ("weaver_server_recovery_probe", Gauge,
        ["server_id", "server"], "Whether a demanded transport recovery probe is owned.");
    SERVER_RECOVERY_WAIT_SECONDS = ("weaver_server_recovery_wait_seconds", Gauge,
        ["server_id", "server"], "Remaining delay before a fresh demanded recovery attempt.");
    SERVER_CAPACITY_PENALTY_MS = ("weaver_server_capacity_penalty_until_epoch_ms", Gauge,
        ["server_id", "server"],
        "Provider over-limit holdoff deadline in unix epoch milliseconds.",
        deprecated_by = "weaver_server_capacity_penalty_until_seconds");
    SERVER_CAPACITY_PENALTY_SECONDS = ("weaver_server_capacity_penalty_until_seconds", Gauge,
        ["server_id", "server"], "Provider over-limit holdoff deadline as a unix timestamp.");
    SERVER_ADDRESS_INFO = ("weaver_server_address_info", Gauge,
        ["server_id", "server", "address"],
        "Resolved server addresses; 1 for the address new connections are pinned to, 0 for the rest.");
    SERVER_ADDRESS_CONNECT_SECONDS = ("weaver_server_address_connect_seconds", Gauge,
        ["server_id", "server", "address"], "Smoothed TCP connect time per resolved server address.");
    SERVER_ADDRESS_RACES = ("weaver_server_address_races_total", Counter,
        ["server_id", "server", "outcome"], "Address races run to pick the address new connections dial, by outcome.");
    SERVER_ADDRESS_REPINS = ("weaver_server_address_repins_total", Counter,
        ["server_id", "server", "reason"], "Changes of the pinned server address, by what decided them: the reason a race ran, or measured delivery.");
    SERVER_PREMATURE_DEATHS = ("weaver_server_premature_deaths", Gauge, ["server_id", "server"],
        "Recent connections that died before reaching 60s of age.");
    NNTP_RUNTIME_GENERATION = ("weaver_nntp_runtime_generation", Gauge, [],
        "Active NNTP runtime generation.");

    // ---- per-server transfer policy ------------------------------------------
    SERVER_DOWNLOAD_LIFETIME_BYTES = ("weaver_server_download_lifetime_bytes", Counter,
        ["server_id", "server"], "Raw NNTP BODY bytes received per durable server.",
        deprecated_by = "weaver_server_download_bytes_total");
    SERVER_DOWNLOAD_BYTES = ("weaver_server_download_bytes_total", Counter,
        ["server_id", "server"], "Raw NNTP BODY bytes received per durable server.");
    SERVER_DOWNLOAD_RATE_LIMIT = ("weaver_server_download_rate_limit_bytes_per_second", Gauge,
        ["server_id", "server"],
        "Configured aggregate per-server BODY rate limit; zero is unlimited.");
    SERVER_DOWNLOAD_THROTTLE_SECONDS = ("weaver_server_download_throttle_seconds_total", Counter,
        ["server_id", "server"], "Time spent waiting on a per-server download rate limit.");
    SERVER_QUOTA_ENABLED = ("weaver_server_download_quota_enabled", Gauge, ["server_id", "server"],
        "Whether a per-server BODY quota is enabled.");
    SERVER_QUOTA_LIMIT_BYTES = ("weaver_server_download_quota_limit_bytes", Gauge,
        ["server_id", "server"],
        "Configured per-server BODY quota for the current window; 0 when no quota is configured, so clamp the denominator before dividing by it.");
    SERVER_QUOTA_USED_BYTES = ("weaver_server_download_quota_used_bytes", Gauge,
        ["server_id", "server"], "BODY bytes charged in the current server quota window.");
    SERVER_QUOTA_RESERVED_BYTES = ("weaver_server_download_quota_reserved_bytes", Gauge,
        ["server_id", "server"], "Estimated BODY bytes reserved by in-flight work.");
    SERVER_QUOTA_REMAINING_BYTES = ("weaver_server_download_quota_remaining_bytes", Gauge,
        ["server_id", "server"],
        "Remaining admissible BODY bytes in the current server quota window.");
    SERVER_QUOTA_BLOCKED = ("weaver_server_download_quota_blocked", Gauge, ["server_id", "server"],
        "Whether the server currently rejects new BODY requests because of its quota.");

    // ---- extraction ------------------------------------------------------------
    EXTRACTION_REJECTIONS = ("weaver_extraction_rejections_total", Counter, ["reason"],
        "Archive entries refused by extraction guardrails, by reason.");

    // ---- post-processing --------------------------------------------------------
    PP_QUEUE_DEPTH = ("weaver_post_processing_queue_depth", Gauge, [],
        "Jobs waiting for a turn to run a post-processing script.");
    PP_ACTIVE_ATTEMPTS = ("weaver_post_processing_active_attempts", Gauge, [],
        "Post-processing scripts currently running.");
    PP_ATTEMPT_DURATION = ("weaver_post_processing_attempt_duration_seconds", Histogram,
        ["script", "kind", "waited", "status"],
        "Wall-clock duration of finished script runs, by script, run kind, whether the job waited on the run, and status. Every run kind records here.");
    PP_ATTEMPT_RESULTS = ("weaver_post_processing_attempt_results", Counter, ["result"],
        "Completed post-processing script executions by outcome.",
        deprecated_by = "weaver_post_processing_attempts_total");
    PP_ATTEMPTS = ("weaver_post_processing_attempts_total", Counter, ["result"],
        "Completed post-processing script executions by outcome.");
    PP_OUTPUT_TRUNCATIONS_LEGACY = ("weaver_post_processing_output_truncations", Counter, [],
        "Post-processing script executions whose captured output was truncated.",
        deprecated_by = "weaver_post_processing_output_truncations_total");
    PP_OUTPUT_TRUNCATIONS = ("weaver_post_processing_output_truncations_total", Counter, [],
        "Post-processing script executions whose captured output was truncated.");
    PP_RUNS_STARTED = ("weaver_post_processing_runs_started_total", Counter, ["kind"],
        "Script runs that took a slot, by run kind.");
    PP_RUNS_RUNNING = ("weaver_post_processing_runs_running", Gauge, ["kind"],
        "Script runs holding a slot now, by run kind.");
    PP_WAITING_FOR_SLOT = ("weaver_post_processing_waiting_for_slot", Gauge, ["kind"],
        "Script runs waiting for a slot now, by run kind.");
    PP_SLOT_WAITS = ("weaver_post_processing_slot_waits_total", Counter, ["kind"],
        "Script runs that entered a slot wait, by run kind.");
    PP_CONCURRENCY_LIMIT = ("weaver_post_processing_concurrency_limit", Gauge, [],
        "Configured number of script runs that may hold a slot at once.");
    PP_SLOTS_IN_USE = ("weaver_post_processing_slots_in_use", Gauge, [],
        "Script runs holding a slot in the shared pool, as the pool counts them.");
    PP_SLOTS_WAITING = ("weaver_post_processing_slots_waiting", Gauge, [],
        "Script runs queued for a slot in the shared pool, as the pool counts them.");
    PP_QUEUE_EVENT_BACKLOG = ("weaver_post_processing_queue_event_backlog", Gauge, [],
        "Queue events recorded for scripts and not yet started.");
    PP_REFUSALS = ("weaver_post_processing_refusals_total", Counter, ["kind"],
        "Script events refused before any script ran, by run kind.");
    PP_JOB_SUMMARIES = ("weaver_post_processing_job_summaries_total", Counter, ["summary"],
        "Jobs whose post-processing pass finished, by the pass's summary.");
    PP_INTERRUPTED_RECOVERED = ("weaver_post_processing_interrupted_recovered_total", Counter, [],
        "Jobs whose post-processing pass was cut off by a restart and resumed.");
    PP_RETAINED_RUNS = ("weaver_post_processing_retained_runs_total", Counter, ["action"],
        "Script run records by what retention did with them: kept, discarded on arrival, or pruned.");
    PP_SCRIPT_RUNS = ("weaver_post_processing_script_runs_total", Counter,
        ["script", "kind", "adapter", "waited", "status"],
        "Finished script runs by script, run kind, adapter, whether the job waited on the run, and status.");
    PP_SCRIPT_NONZERO_EXITS = ("weaver_post_processing_script_nonzero_exits_total", Counter, ["script"],
        "Script runs that exited with a non-zero code.");
    PP_SCRIPT_LAST_EXIT_CODE = ("weaver_post_processing_script_last_exit_code", Gauge, ["script"],
        "Exit code of the script's most recent run that exited; absent until one has.");
    PP_SCRIPT_LAST_DURATION = ("weaver_post_processing_script_last_duration_seconds", Gauge, ["script"],
        "Duration of the script's most recent finished run.");
    PP_SCRIPT_LAST_RUN_TIMESTAMP = ("weaver_post_processing_script_last_run_timestamp_seconds", Gauge,
        ["script"], "When the script's most recent run finished, as a unix timestamp.");
    PP_SCRIPT_LAST_RUN_STATUS = ("weaver_post_processing_script_last_run_status", Gauge,
        ["script", "status"], "Status of the script's most recent run; exactly one status is 1.");
    PP_SCRIPT_OUTPUT_BYTES = ("weaver_post_processing_script_output_bytes_total", Counter, ["script"],
        "Output bytes the script's runs produced before compression.");
    PP_SCRIPT_OUTPUT_STORED_BYTES = ("weaver_post_processing_script_output_stored_bytes_total", Counter,
        ["script"], "Compressed output bytes kept for the script's runs.");
    PP_SCRIPT_OUTPUT_TRUNCATIONS = ("weaver_post_processing_script_output_truncations_total", Counter,
        ["script"], "Script runs whose captured output was truncated.");
    PP_SCRIPT_PRUNED_RUNS = ("weaver_post_processing_script_pruned_runs_total", Counter, ["script"],
        "Script run records retention removed to make room for newer runs.");

    // ---- schedules ----------------------------------------------------------------
    SCHEDULE_EVALUATIONS = ("weaver_schedule_evaluations_total", Counter, [],
        "Schedule evaluator ticks.");
    SCHEDULE_ACTIONS = ("weaver_schedule_actions_total", Counter, ["action", "class", "track", "outcome"],
        "Schedule actions applied, by action kind, the class of job a class action holds (empty for any other), the state track it drives, and outcome.");
    SCHEDULE_ONE_SHOT_FIRES = ("weaver_schedule_one_shot_fires_total", Counter, ["action"],
        "One-shot schedule rules that came due.");
    SCHEDULE_REPLAYS = ("weaver_schedule_replays_total", Counter, ["reason"],
        "Schedule actions applied as a replay rather than at their time, by reason.");
    SCHEDULE_CLOCK_JUMPS = ("weaver_schedule_clock_jumps_total", Counter, ["evaluator"],
        "Wall-clock jumps the schedule evaluators detected.");
    SCHEDULE_ADMISSION_HOLD = ("weaver_schedule_admission_hold", Gauge, ["reason"],
        "Why the schedule holds download admission; exactly one reason is 1, and none means no hold.");
    SCHEDULE_RULES = ("weaver_schedule_rules", Gauge, ["action"],
        "Configured schedule rules by action kind.");
    SCHEDULE_RULES_ENABLED = ("weaver_schedule_rules_enabled", Gauge, ["action"],
        "Enabled schedule rules by action kind.");
    SCHEDULE_RULE_ENABLED = ("weaver_schedule_rule_enabled", Gauge, ["rule_id", "action"],
        "Whether each configured schedule rule is enabled.");
    SCHEDULE_RULE_FIRES = ("weaver_schedule_rule_fires_total", Counter, ["rule_id", "outcome"],
        "Actions each configured schedule rule applied, by outcome.");
    SCHEDULE_RULE_LAST_FIRE = ("weaver_schedule_rule_last_fire_timestamp_seconds", Gauge, ["rule_id"],
        "When each schedule rule last applied its action, as a unix timestamp; 0 until it has.");
    SCHEDULE_RULE_LAST_OUTCOME = ("weaver_schedule_rule_last_outcome", Gauge, ["rule_id", "outcome"],
        "Outcome of each schedule rule's last action; all zero until it has fired.");

    // ---- networking -----------------------------------------------------------------
    NETWORK_LEG_STATE = ("weaver_network_leg_state", Gauge,
        ["consumer", "position", "egress_id", "state"],
        "Health of each route leg; exactly one state is 1.");
    NETWORK_LEG_STATE_SINCE = ("weaver_network_leg_state_since_timestamp_seconds", Gauge,
        ["consumer", "position", "egress_id"],
        "When a scrape first saw the leg's current state, as a unix timestamp.");
    NETWORK_LEG_LIVE = ("weaver_network_leg_live", Gauge, ["consumer", "position", "egress_id"],
        "Whether the leg's consumer has a live dialer; 0 for a configured but dormant route.");
    NETWORK_LEG_TARGET = ("weaver_network_leg_target_connections", Gauge,
        ["consumer", "position", "egress_id"], "Connections the leg is weighted to carry.");
    NETWORK_LEG_OPEN = ("weaver_network_leg_open_connections", Gauge,
        ["consumer", "position", "egress_id"], "Connections open on the leg.");
    NETWORK_LEG_OPENING = ("weaver_network_leg_opening_connections", Gauge,
        ["consumer", "position", "egress_id"], "Connections being set up on the leg.");
    NETWORK_LEG_THROUGHPUT = ("weaver_network_leg_throughput_bytes_per_second", Gauge,
        ["consumer", "position", "egress_id"],
        "Bytes per second the leg carried over its last few seconds.");
    NETWORK_LEG_RUNG = ("weaver_network_leg_rung", Gauge, ["consumer", "position", "egress_id"],
        "Ladder rung the leg's last connection used, counted from 0; absent on a leg without one.");
    NETWORK_RUNG_STATE = ("weaver_network_rung_state", Gauge,
        ["consumer", "position", "rung", "state"],
        "State of each ladder rung; exactly one state is 1.");
    NETWORK_EGRESS_HEALTH = ("weaver_network_egress_health", Gauge, ["egress_id", "health"],
        "Health of each configured egress; exactly one health is 1.");
    NETWORK_EGRESS_HEALTH_SINCE = ("weaver_network_egress_health_since_timestamp_seconds", Gauge,
        ["egress_id"], "When a scrape first saw the egress's current health, as a unix timestamp.");
    NETWORK_EGRESS_ENABLED = ("weaver_network_egress_enabled", Gauge, ["egress_id"],
        "Whether each configured egress is enabled.");
    NETWORK_EGRESS_DIALS = ("weaver_network_egress_dials_total", Counter, ["egress_id", "result"],
        "Route leg connection attempts by egress and result; ignored results are no evidence about the path.");
    NETWORK_EGRESS_COOLDOWNS = ("weaver_network_egress_cooldowns_total", Counter, ["egress_id"],
        "Times a route leg on the egress entered a cooldown.");
    EGRESS_DOWNLOAD_BYTES = ("weaver_egress_download_bytes_total", Counter, ["egress_id"],
        "Bytes received over each egress, whatever carried them.");
    EGRESS_UPLOAD_BYTES = ("weaver_egress_upload_bytes_total", Counter, ["egress_id"],
        "Bytes sent over each egress, whatever carried them.");
    EGRESS_DOWNLOAD_RATE_LIMIT = ("weaver_egress_download_rate_limit_bytes_per_second", Gauge,
        ["egress_id"], "Configured download rate limit of each egress; 0 means unlimited.");
    EGRESS_DOWNLOAD_THROTTLE_SECONDS = ("weaver_egress_download_throttle_seconds_total", Counter,
        ["egress_id"], "Time spent waiting on an egress download rate limit.");
    NETWORK_POOL_MEMBERS = ("weaver_network_pool_members", Gauge, ["pool_id", "egress_id", "stage"],
        "Members of each proxy pool stage by stage: total, warmed or blocked.");
    NETWORK_POOL_CONNECTIONS = ("weaver_network_pool_connections", Gauge,
        ["pool_id", "egress_id", "state"], "Connections across a proxy pool's members, open or opening.");
    NETWORK_POOL_RACES = ("weaver_network_pool_races_total", Counter, ["pool_id", "egress_id", "result"],
        "Proxy pool connection races, won or failed.");
    NETWORK_POOL_MEMBER_HANDSHAKE = ("weaver_network_pool_member_session_handshake_seconds", Gauge,
        ["pool_id", "egress_id", "member_id"],
        "Duration of each pool member's last session handshake; absent until it has one.");
    NETWORK_PROXIES = ("weaver_network_proxies", Gauge, ["kind", "enabled"],
        "Configured proxy profiles by kind and whether they are enabled.");
    NETWORK_DNS_RESOLUTIONS = ("weaver_network_dns_resolutions_total", Counter, ["resolver", "result"],
        "Host name lookups Weaver made, by resolver and result; answers taken from the cache are not counted.");
    NETWORK_DNS_CACHE = ("weaver_network_dns_cache_total", Counter, ["resolver", "outcome"],
        "Host names resolved, by resolver and whether a held answer served them, they joined a lookup already asking, or they asked.");
    NETWORK_DNS_ANSWERS = ("weaver_network_dns_answers_total", Counter, ["wire"],
        "Answers from listed DNS servers, by the wire the answering server was asked over.");
    NETWORK_DNS_TRUST = ("weaver_network_dns_trust_total", Counter, ["outcome"],
        "Lookups at listed DNS servers, by how their answer was judged: taken as sent, validated here, unsigned, or bogus. A lookup that still answered also adds one bogus for each address family (A or AAAA) whose answer failed the check.");
    NETWORK_DNSSEC_QUERIES = ("weaver_network_dnssec_queries_total", Counter, [],
        "DNS queries sent to check DNSSEC signatures.");
    NETWORK_RUNG_COOLDOWNS = ("weaver_network_rung_cooldowns_total", Counter, ["rung"],
        "Times a ladder rung entered a cooldown, by rung position.");
    NETWORK_RUNG_FALLBACKS = ("weaver_network_rung_fallbacks_total", Counter, ["rung"],
        "Connections a ladder made on a rung past the first, by the rung that connected.");
    NETWORK_LEG_REVOCATIONS = ("weaver_network_leg_revocations_total", Counter, [],
        "Route stages revoked, closing the connections that ran over them.");
    NETWORK_SOCKET_GIVE_BACKS = ("weaver_network_socket_give_backs_total", Counter, [],
        "Times a WireGuard tunnel asked a class holding more than its share of the tunnel's socket memory to give some back while another class waited.");
    NETWORK_SOCKET_GIVE_BACK_BYTES = ("weaver_network_socket_give_back_bytes_total", Counter, [],
        "Socket memory WireGuard tunnels asked classes over their share to give back, in bytes.");
    NETWORK_SOCKET_PEERS_DROPPED = ("weaver_network_socket_peers_dropped_total", Counter, [],
        "Torrent peers closed to give a WireGuard tunnel's socket memory back.");
    NETWORK_SOCKET_IDLE_RETIRED = ("weaver_network_socket_idle_retired_total", Counter, [],
        "Idle usenet connections closed early to give a WireGuard tunnel's socket memory back.");
    NETWORK_TUNNEL_SOCKET_BYTES = ("weaver_network_tunnel_socket_bytes", Gauge,
        ["egress_id", "proxy_id", "via"],
        "Socket memory a WireGuard tunnel holds now, its own overhead included, by egress, WireGuard proxy and the proxies beneath it.");
    NETWORK_TUNNEL_SOCKET_LIMIT_BYTES = ("weaver_network_tunnel_socket_limit_bytes", Gauge,
        ["egress_id", "proxy_id", "via"],
        "Socket memory a WireGuard tunnel may hold, by egress, WireGuard proxy and the proxies beneath it.");

    // ---- torrents ----------------------------------------------------------------
    // Each torrent's series carry its category (empty when it has none) and the
    // route its session runs on, or would (empty before it has one). Every
    // per-torrent and per-tracker series is absent once the torrent is gone.
    TORRENT_STATE = ("weaver_torrent_state", Gauge, ["job_id", "category", "route", "state"],
        "State of each torrent; exactly one state is 1.");
    TORRENT_HAVE_BYTES = ("weaver_torrent_have_bytes", Gauge, ["job_id", "category", "route"],
        "Bytes of the torrent's files in hand.");
    TORRENT_TOTAL_BYTES = ("weaver_torrent_total_bytes", Gauge, ["job_id", "category", "route"],
        "Bytes of every file in the torrent; 0 while a magnet has no metadata.");
    TORRENT_WANTED_BYTES = ("weaver_torrent_wanted_bytes", Gauge, ["job_id", "category", "route"],
        "Bytes of the files the torrent fetches; files set to skip are not counted.");
    TORRENT_PIECES = ("weaver_torrent_pieces", Gauge, ["job_id", "category", "route"],
        "Pieces in the torrent; absent while a magnet has no metadata.");
    TORRENT_PIECES_HAVE = ("weaver_torrent_pieces_have", Gauge, ["job_id", "category", "route"],
        "Pieces the torrent holds and has checked; absent while a magnet has no metadata.");
    TORRENT_DOWNLOADED_BYTES = ("weaver_torrent_downloaded_bytes_total", Counter,
        ["job_id", "category", "route"], "Payload bytes the torrent received from peers over its life.");
    TORRENT_UPLOADED_BYTES = ("weaver_torrent_uploaded_bytes_total", Counter,
        ["job_id", "category", "route"], "Payload bytes the torrent sent to peers over its life.");
    TORRENT_WASTED_BYTES = ("weaver_torrent_wasted_bytes_total", Counter,
        ["job_id", "category", "route", "reason"],
        "Bytes the torrent received and threw away since this process took it up, by reason: pieces that failed their hash check, or blocks already in hand.");
    TORRENT_ACTIVE_SECONDS = ("weaver_torrent_active_seconds_total", Counter,
        ["job_id", "category", "route"], "Time the torrent has run, downloading or seeding, over its life.");
    TORRENT_SEEDING_SECONDS = ("weaver_torrent_seeding_seconds_total", Counter,
        ["job_id", "category", "route"], "Time the torrent has run complete, seeding, over its life.");
    TORRENT_CONSECUTIVE_SEEDING_SECONDS = ("weaver_torrent_consecutive_seeding_seconds", Gauge,
        ["job_id", "category", "route"], "Time the torrent has seeded since it last stopped seeding.");
    TORRENT_DOWNLOAD_RATE = ("weaver_torrent_download_bytes_per_second", Gauge,
        ["job_id", "category", "route"], "Payload bytes per second the torrent receives.");
    TORRENT_UPLOAD_RATE = ("weaver_torrent_upload_bytes_per_second", Gauge,
        ["job_id", "category", "route"], "Payload bytes per second the torrent sends.");
    TORRENT_RATIO = ("weaver_torrent_ratio", Gauge, ["job_id", "category", "route"],
        "Bytes uploaded over bytes downloaded, or over the torrent's size while it downloaded under a hundredth of it; the ratio seeding goals are measured by.");
    TORRENT_PEERS = ("weaver_torrent_peers", Gauge, ["job_id", "category", "route", "state"],
        "Peers of the torrent, connected or connecting.");
    TORRENT_PEER_SEEDERS = ("weaver_torrent_peer_seeders", Gauge, ["job_id", "category", "route"],
        "Connected peers that hold the whole torrent.");
    TORRENT_ROUTE_LEG = ("weaver_torrent_route_leg", Gauge,
        ["job_id", "category", "route", "consumer", "position"],
        "The route leg the torrent's session runs on; always 1, absent while it runs on none. Join on consumer and position to the weaver_network_leg series.");
    TORRENT_METADATA_FETCH_PHASE = ("weaver_torrent_metadata_fetch_phase", Gauge,
        ["job_id", "category", "route", "phase"],
        "Phase of a magnet's metadata fetch; exactly one phase is 1, absent while no fetch runs.");
    TORRENT_SEEDING_GOAL = ("weaver_torrent_seeding_goal", Gauge,
        ["job_id", "category", "route", "goal"],
        "Each goal the seeding policy in force sets, a ratio or seconds; absent for a goal it does not set.");
    TORRENT_SEEDING_GOAL_REMAINING = ("weaver_torrent_seeding_goal_remaining", Gauge,
        ["job_id", "category", "route", "goal"],
        "What is left of each seeding goal, in the goal's unit; 0 once it is reached.");
    TORRENT_SEEDING_GOALS_MET = ("weaver_torrent_seeding_goals_met", Gauge,
        ["job_id", "category", "route"],
        "Whether the seeding policy in force counts the torrent's goals met, any or all as it says; 0 while it sets none.");
    TORRENT_TRACKER_STATUS = ("weaver_torrent_tracker_status", Gauge,
        ["job_id", "category", "route", "tracker", "status"],
        "Status of announcing to each tracker host of a torrent; exactly one status is 1. A host listed twice is the first listing.");
    TORRENT_TRACKER_LAST_ANNOUNCE = ("weaver_torrent_tracker_last_announce_timestamp_seconds", Gauge,
        ["job_id", "category", "route", "tracker"],
        "When the torrent last announced to the tracker, as a unix timestamp; absent until it has.");
    TORRENT_TRACKER_NEXT_ANNOUNCE = ("weaver_torrent_tracker_next_announce_timestamp_seconds", Gauge,
        ["job_id", "category", "route", "tracker"],
        "When the torrent next announces to the tracker, as a unix timestamp; absent while none is planned.");
    TORRENT_TRACKER_INTERVAL = ("weaver_torrent_tracker_announce_interval_seconds", Gauge,
        ["job_id", "category", "route", "tracker"],
        "Announce interval the tracker's last accepted answer asked for; absent until one is accepted.");
    TORRENT_TRACKER_SWARM_PEERS = ("weaver_torrent_tracker_swarm_peers", Gauge,
        ["job_id", "category", "route", "tracker", "role"],
        "Seeders and leechers in the swarm as the tracker's last answer counted them; absent when it gave no count.");
    TORRENT_TRACKER_SWARM_COMPLETED = ("weaver_torrent_tracker_swarm_completed", Gauge,
        ["job_id", "category", "route", "tracker"],
        "Completed downloads of the torrent as the tracker's last answer counted them; absent when it gave no count.");
    TORRENT_TRACKER_FAILURES = ("weaver_torrent_tracker_consecutive_failures", Gauge,
        ["job_id", "category", "route", "tracker"],
        "Announces to the tracker that failed in a row since it last answered.");
    TORRENTS = ("weaver_torrents", Gauge, ["route", "state"],
        "Torrents by the route they run on and their state, every torrent counted once whatever metrics.per_job_series says. The route is empty for a torrent that has none yet.");
    TORRENT_SESSION_OPEN = ("weaver_torrent_session_open", Gauge, ["route"],
        "Whether the torrent session of each route that has one runs; 0 while the route is held.");
    TORRENT_SESSION_LISTENING = ("weaver_torrent_session_listening", Gauge, ["route"],
        "Whether the session has a listener bound for incoming peers.");
    TORRENT_SESSION_LISTEN_PORT = ("weaver_torrent_session_listen_port", Gauge, ["route"],
        "Port the session listens for peers on; absent while it has no listener.");
    TORRENT_SESSION_EXTERNAL_ADDRESSES = ("weaver_torrent_session_external_addresses", Gauge,
        ["route"], "Addresses, one per family, the session has settled on as its own as the internet sees it.");
    TORRENT_SESSION_UPTIME = ("weaver_torrent_session_uptime_seconds", Gauge, ["route"],
        "Time the session has been open.");
    TORRENT_SESSION_RECEIVED_BYTES = ("weaver_torrent_session_received_bytes_total", Counter,
        ["route", "kind"],
        "Bytes the session received from peers since it opened, by kind: piece payload or protocol.");
    TORRENT_SESSION_SENT_BYTES = ("weaver_torrent_session_sent_bytes_total", Counter,
        ["route", "kind"],
        "Bytes the session sent to peers since it opened, by kind: piece payload or protocol.");
    TORRENT_SESSION_BLOCKED = ("weaver_torrent_session_blocked_connections_total", Counter,
        ["route", "direction"],
        "Peer connections the session's address filter refused since it opened, by direction.");
    TORRENT_UTP_DELAY_ABOVE = ("weaver_torrent_utp_delay_samples_above_target_total", Counter,
        ["route"], "uTP delay samples at or above the congestion target since the session opened.");
    TORRENT_UTP_DELAY_BELOW = ("weaver_torrent_utp_delay_samples_below_target_total", Counter,
        ["route"], "uTP delay samples below the congestion target since the session opened.");
    TORRENT_UTP_PACKETS_LOST = ("weaver_torrent_utp_packets_lost_total", Counter,
        ["route"], "Non-probe uTP loss indications passed to congestion handling before loss gating.");
    TORRENT_UTP_TIMEOUTS = ("weaver_torrent_utp_timeouts_total", Counter,
        ["route"], "uTP retransmission timeout decisions for outstanding packets, including MTU probes.");
    TORRENT_UTP_INVALID_PACKETS = ("weaver_torrent_utp_invalid_packets_total", Counter,
        ["route"], "uTP packets rejected by parsing or validation since the session opened.");
    TORRENT_UTP_REDUNDANT_PACKETS = ("weaver_torrent_utp_redundant_packets_total", Counter,
        ["route"], "Already acknowledged uTP data packets received since the session opened.");
    TORRENT_UTP_IMMEDIATE_ACKS = ("weaver_torrent_utp_immediate_acks_total", Counter,
        ["route"], "uTP ACKs sent when a read of the UDP socket drained, since the session opened.");
    TORRENT_UTP_DELAYED_ACKS = ("weaver_torrent_utp_delayed_acks_total", Counter,
        ["route"], "uTP ACKs sent by the delayed-ACK timer since the session opened.");
    TORRENT_UTP_WINDOW_UPDATE_ACKS = ("weaver_torrent_utp_window_update_acks_total", Counter,
        ["route"], "uTP ACKs sent because the reader freed receive window, since the session opened.");
    TORRENT_UTP_ACK_PACKETS_SENT = ("weaver_torrent_utp_ack_packets_sent_total", Counter,
        ["route"], "uTP ACK packets sent on their own, not carried by data, since the session opened.");
    TORRENT_UTP_DATA_PACKETS_RECEIVED = ("weaver_torrent_utp_data_packets_received_total", Counter,
        ["route"], "uTP data packets received in window since the session opened.");
    TORRENT_UTP_DATA_PACKETS_SENT = ("weaver_torrent_utp_data_packets_sent_total", Counter,
        ["route"], "uTP data packets sent, resends included, since the session opened.");
    TORRENT_UTP_CONTROL_PACKETS_SENT = ("weaver_torrent_utp_control_packets_sent_total", Counter,
        ["route"], "uTP control packets (ACK, SYN-ACK, FIN, reset) sent since the session opened.");
    TORRENT_UTP_SEND_WINDOW_EXHAUSTED = ("weaver_torrent_utp_send_window_exhausted_total", Counter,
        ["route"], "Times a uTP stream had data to send but no window left, since the session opened.");
    TORRENT_UTP_DATA_RETRANSMISSIONS = ("weaver_torrent_utp_data_retransmissions_total", Counter,
        ["route"], "uTP data packets sent again since the session opened.");
    TORRENT_UTP_DUPLICATE_ACKS = ("weaver_torrent_utp_duplicate_acks_received_total", Counter,
        ["route"], "Duplicate uTP ACKs received since the session opened.");
    TORRENT_UTP_OUT_OF_ORDER_PACKETS = ("weaver_torrent_utp_out_of_order_packets_total", Counter,
        ["route"], "uTP data packets received ahead of a hole since the session opened.");
    TORRENT_UTP_STREAMS_GIVEN_UP = ("weaver_torrent_utp_streams_given_up_total", Counter,
        ["route"], "uTP streams ended because their packets went unanswered (resends or timeouts used up, or FIN never acknowledged), since the session opened.");
    TORRENT_UTP_RECEIVE_DRAINS = ("weaver_torrent_utp_receive_drains_total", Counter,
        ["route"], "Reads of the uTP socket that ended with it empty after taking packets for a stream, since the session opened.");
    TORRENT_UTP_STREAMS_MARKED = ("weaver_torrent_utp_streams_marked_total", Counter,
        ["route"], "uTP streams marked to send the ACK they owe at the end of a socket read, one mark for each stream that took packets in the read, since the session opened.");
    TORRENT_UTP_DRAIN_MARKS_WITH_PACKETS_QUEUED = ("weaver_torrent_utp_drain_marks_with_packets_queued_total", Counter,
        ["route"], "Times a uTP stream owed an ACK at the end of a read while more of its packets were already queued, since the session opened.");
    TORRENT_UTP_ACKS_WITH_SACK = ("weaver_torrent_utp_acks_with_sack_total", Counter,
        ["route"], "uTP ACK packets sent that carried a selective ACK, since the session opened.");
    TORRENT_UTP_DATA_PACKETS_WITH_SACK = ("weaver_torrent_utp_data_packets_with_sack_total", Counter,
        ["route"], "uTP data packets sent that carried a selective ACK, since the session opened.");
    TORRENT_UTP_SACK_BYTES_SENT = ("weaver_torrent_utp_sack_bytes_sent_total", Counter,
        ["route"], "Bytes of selective ACK bitmask sent on uTP ACK and data packets, since the session opened.");
    TORRENT_UTP_SACKS_RECEIVED = ("weaver_torrent_utp_sacks_received_total", Counter,
        ["route"], "uTP packets received that carried a selective ACK, since the session opened.");
    TORRENT_UTP_SACK_BITS_RECEIVED = ("weaver_torrent_utp_sack_bits_received_total", Counter,
        ["route"], "Packets named as held by the selective ACKs received, summed over those ACKs, since the session opened.");
    TORRENT_UTP_DUPLICATE_ACKS_SENT = ("weaver_torrent_utp_duplicate_acks_sent_total", Counter,
        ["route"], "uTP ACKs repeated for packets taken past a hole, one for each such packet beyond the first, while the selective ACK named too few for the sender to resend on it alone, since the session opened.");
    TORRENT_UTP_RECEIVE_CUTS = ("weaver_torrent_utp_receive_cuts_total", Counter,
        ["route"], "Reads of the uTP socket that stopped at the batch limit with datagrams still waiting, since the session opened.");
    TORRENT_UTP_SEND_RUNS = ("weaver_torrent_utp_send_runs_total", Counter,
        ["route"], "System calls that sent more than one queued uTP datagram at once, since the session opened.");
    TORRENT_UTP_SEND_RUN_DATAGRAMS = ("weaver_torrent_utp_send_run_datagrams_total", Counter,
        ["route"], "uTP datagrams sent by the calls that take more than one, since the session opened.");
    TORRENT_UTP_SEND_RUN_ERRORS = ("weaver_torrent_utp_send_run_errors_total", Counter,
        ["route"], "Calls for more than one uTP datagram that failed as a whole, after which the datagrams went one at a time, since the session opened.");
    TORRENT_UTP_RECEIVE_CALLS = ("weaver_torrent_utp_receive_calls_total", Counter,
        ["route"], "Total uTP socket receive calls that returned datagrams for uTP; a call that returned only DHT messages is not counted");
    TORRENT_UTP_RECEIVE_CALL_DATAGRAMS = ("weaver_torrent_utp_receive_call_datagrams_total", Counter,
        ["route"], "Total datagrams uTP socket receive calls returned for uTP; DHT messages on a shared socket are not counted");
    TORRENT_UTP_SEND_BATCHES = ("weaver_torrent_utp_send_batches_total", Counter,
        ["route"], "Total uTP system calls that sent two or more datagrams for several addresses");
    TORRENT_UTP_SEND_BATCH_DATAGRAMS = ("weaver_torrent_utp_send_batch_datagrams_total", Counter,
        ["route"], "Total uTP datagrams sent by system calls that sent two or more for several addresses");
    TORRENT_UTP_DATAGRAMS_TOO_LONG = ("weaver_torrent_utp_datagrams_too_long_total", Counter,
        ["route"], "Total datagrams a uTP socket dropped as longer than its receive buffers");
    TORRENT_UTP_SEND_BATCH_ERRORS = ("weaver_torrent_utp_send_batch_errors_total", Counter,
        ["route"], "Total uTP sends for several addresses in one system call that failed");
    TORRENT_UTP_MAX_CWND = ("weaver_torrent_utp_max_congestion_window_bytes", Gauge,
        ["route"], "Largest uTP congestion window any stream of the session reached, in bytes.");
    TORRENT_DISK_CALLS = ("weaver_torrent_disk_calls_total", Counter, ["route", "operation"],
        "Disk calls of the session's torrents since it opened, by operation: a piece written whole, a batch of received blocks written, an upload read for a TCP or a uTP peer, a downloaded piece hashed from memory or read back from its files, a seed-mode check, an initial check.");
    TORRENT_DISK_BYTES = ("weaver_torrent_disk_bytes_total", Counter, ["route", "operation"],
        "Bytes the session's disk calls moved since it opened, by operation.");
    TORRENT_DISK_SECONDS = ("weaver_torrent_disk_seconds_total", Counter, ["route", "operation"],
        "Time spent inside the session's disk calls since it opened, summed over the calls, by operation: the one place a torrent's disk time is counted.");
    TORRENT_DISK_IN_FLIGHT = ("weaver_torrent_disk_calls_in_flight", Gauge, ["route", "operation"],
        "Disk calls of the session running now, by operation.");
    TORRENT_DISK_IN_FLIGHT_MAX = ("weaver_torrent_disk_calls_in_flight_max", Gauge, ["route", "operation"],
        "Most disk calls of one operation the session ran at once since it opened.");
    TORRENT_DISK_UPLOAD_READ_BLOCKS = ("weaver_torrent_disk_upload_read_blocks_total", Counter, ["route", "transport"],
        "Blocks the session's upload reads read since it opened, by the peer's transport; divide by the upload read calls for blocks per read.");
    TORRENT_DISK_PERMIT_ACQUISITIONS = ("weaver_torrent_disk_permit_acquisitions_total", Counter, ["route"],
        "Blocking permits and volume read turns the session's disk work took since it opened.");
    TORRENT_DISK_PERMIT_WAITS = ("weaver_torrent_disk_permit_waits_total", Counter, ["route"],
        "Blocking permits and volume read turns that were not free when asked for, since the session opened.");
    TORRENT_DISK_PERMIT_WAIT_SECONDS = ("weaver_torrent_disk_permit_wait_seconds_total", Counter, ["route"],
        "Time the session's disk work waited for a blocking permit or a volume read turn since it opened, summed.");
    TORRENT_DISK_PERMITS_IN_USE = ("weaver_torrent_disk_permits_in_use", Gauge, ["route"],
        "Blocking permits of the session held now.");
    TORRENT_DISK_PERMITS = ("weaver_torrent_disk_permits", Gauge, ["route"],
        "Blocking permits the session has.");
    TORRENT_DISK_READ_JOBS_QUEUED = ("weaver_torrent_disk_read_jobs_queued", Gauge, ["route"],
        "Upload reads holding a volume read turn and waiting for a blocking thread of the session now.");
    TORRENT_DISK_PIECE_CHECK_WAITS = ("weaver_torrent_disk_piece_check_waits_total", Counter, ["route"],
        "Times a peer connection waited for the session's hashing thread to check a piece it completed, since the session opened. A piece held in memory until it is checked is not waited for: it is handed to the hashing thread and counted among the pieces waiting.");
    TORRENT_DISK_PIECE_CHECK_WAIT_SECONDS = ("weaver_torrent_disk_piece_check_wait_seconds_total", Counter, ["route"],
        "Time peer connections waited for the session's hashing thread to check a piece they completed, since the session opened, summed.");
    TORRENT_DISK_HASH_JOBS_QUEUED = ("weaver_torrent_disk_hash_jobs_queued", Gauge, ["route"],
        "Piece checks waiting for the session's hashing thread now. A session has one hashing thread, which checks the pieces of every torrent of it.");
    TORRENT_DISK_HASH_BUSY_SECONDS = ("weaver_torrent_disk_hash_busy_seconds_total", Counter, ["route"],
        "Time the session's hashing thread spent on piece checks since the session opened. A session has one hashing thread: the rate is the share of it in use, and at 1 the thread is the bound on what the session downloads.");
    TORRENT_DISK_PIECES_WAITING = ("weaver_torrent_disk_pieces_waiting", Gauge, ["route"],
        "Whole pieces held in memory that wait for their check or their write now.");
    TORRENT_DISK_PIECE_BYTES_WAITING = ("weaver_torrent_disk_piece_bytes_waiting", Gauge, ["route"],
        "Bytes of the whole pieces held in memory that wait for their check or their write now, in whole blocks. A connection stops reading its socket with the piece that leaves this past 48 MiB, unless no other piece waits, and reads again once its own are written or this falls to 32 MiB.");
    TORRENT_PEER_SOCKET_CALLS = ("weaver_torrent_peer_socket_calls_total", Counter, ["route", "transport", "direction"],
        "Reads of peer sockets that returned bytes (in) and buffers written to them whole (out), since the session opened, by transport. A connection is counted once it is open: the handshakes that open it, the encryption's and BitTorrent's, either way, and the reads behind the last message it took, are not counted.");
    TORRENT_PEER_REQUEST_WRITES = ("weaver_torrent_peer_request_writes_total", Counter, ["route", "transport"],
        "Buffers written to peer sockets that carried a request for a block, since the session opened, by transport.");
    TORRENT_PEER_REQUESTS_SENT = ("weaver_torrent_peer_requests_sent_total", Counter, ["route", "transport"],
        "Requests for a block written to peer sockets, since the session opened, by transport: over the request writes, how many leave in one write.");
    TORRENT_PEER_READ_BUFFER_GROWTHS = ("weaver_torrent_peer_read_buffer_growths_total", Counter, ["route"],
        "Times a peer connection's read buffer was made larger, since the session opened.");
    TORRENT_PEER_BATCH_BUFFERS = ("weaver_torrent_peer_batch_buffers", Gauge, ["route"],
        "Peer connections holding a 512 KiB buffer for runs of uploaded blocks: one is let go when no run was sent for a keep-alive interval.");
    TORRENT_PEER_RECEIVE_BUFFERS = ("weaver_torrent_peer_receive_buffers", Gauge, ["route"],
        "16 KiB block buffers peer connections hold now for blocks they received and have not yet queued for the disk. A connection takes them for one read of its socket and gives back those the read did not fill, so one waiting on its socket holds at most the block it is part way through.");
    TORRENT_DISK_FILE_CALLS = ("weaver_torrent_disk_file_calls_total", Counter, ["direction"],
        "Positional reads and writes of torrents' files since the process started: a write is one file's span of a verified piece. Their bytes and time are in the disk calls by operation.");
    TORRENT_DISK_FILE_SEEKS = ("weaver_torrent_disk_file_seeks_total", Counter, ["direction"],
        "Reads and writes of torrents' files that did not start where the last one of the same file ended, since the process started.");
    TORRENT_DISK_FILE_OPENS = ("weaver_torrent_disk_file_opens_total", Counter, [],
        "Files of torrents opened because no handle to them was open, since the process started.");
    TORRENT_DISK_FILE_HANDLES_CLOSED = ("weaver_torrent_disk_file_handles_closed_total", Counter, ["reason"],
        "Handles to torrents' files the handle pool closed since the process started: to make room for another, or after going unused.");
    TORRENT_SESSION_PEERS = ("weaver_torrent_session_peers", Gauge, ["route", "state"],
        "Peers of every torrent on the session, by state.");
    TORRENT_SESSION_CONNECT_ATTEMPTS = ("weaver_torrent_session_connect_attempts_total", Counter,
        ["route", "transport", "family"],
        "Outgoing peer connections the session attempted since it opened, by transport and address family.");
    TORRENT_SESSION_CONNECT_RESULTS = ("weaver_torrent_session_connect_results_total", Counter,
        ["route", "transport", "family", "result"],
        "Outgoing peer connections that ended their attempt since the session opened, by transport, address family and result.");
    TORRENT_DHT_NODES = ("weaver_torrent_dht_nodes", Gauge, ["route", "family"],
        "Nodes in the session's DHT routing tables, by address family; absent while it runs no DHT.");
    TORRENT_DHT_OUTSTANDING = ("weaver_torrent_dht_outstanding_requests", Gauge, ["route"],
        "DHT requests the session sent that wait for an answer; absent while it runs no DHT.");
    TORRENT_LIFECYCLE = ("weaver_torrent_lifecycle_events_total", Counter, ["event"],
        "Torrents added, completed, removed or failed since this process started. Every event is emitted, so the series pre-exist at zero.");
    TORRENT_METADATA_FETCHES = ("weaver_torrent_metadata_fetches_total", Counter, ["outcome"],
        "Magnet metadata fetches that ended since this process started, by outcome. Every outcome is emitted, so the series pre-exist at zero.");
    TORRENT_PEER_MESSAGES = ("weaver_torrent_peer_messages_total", Counter,
        ["route", "direction", "type"],
        "Peer wire messages that crossed the session's connections since it opened, by direction and message type. A message we send is counted once its write is done. Every type is emitted, so the series pre-exist at zero.");
    TORRENT_PEER_HANDSHAKES = ("weaver_torrent_peer_handshakes_total", Counter,
        ["route", "transport", "direction", "encryption"],
        "Peer connections that completed their handshake since the session opened, by transport, direction (in is a connection the peer opened) and encryption: plaintext, header_only (encrypted handshake, plain stream) or rc4.");
    TORRENT_PEER_DISCONNECTS = ("weaver_torrent_peer_disconnects_total", Counter,
        ["route", "phase", "reason"],
        "Peer connections that ended since the session opened, by how far they had come (connecting is before the handshake completed) and why. closed is every close of our own, whatever decided it.");
    TORRENT_PEER_BYTES = ("weaver_torrent_peer_bytes_total", Counter,
        ["route", "transport", "direction", "kind"],
        "Bytes that crossed the session's peer connections since the session opened, by transport, direction and kind: payload is block data, protocol everything else, the bytes of the handshakes included. A connection's bytes are counted once its handshake is done, so those of a connection that never completes it are not here.");
    TORRENT_PEER_REQUEST_EVENTS = ("weaver_torrent_peer_request_events_total", Counter,
        ["route", "event"],
        "Block requests that were not simply served, since the session opened: ours timed_out (the peer is snubbed), asked_already (not sent again) or room_wait (the piece of a block that arrived had no room: the connection gave back its started pieces and stopped reading until room came back); the peer's invalid, while_choked or queue_full (dropped).");
    TORRENT_PEER_BLOCKS_RECEIVED = ("weaver_torrent_peer_blocks_received_total", Counter,
        ["route", "request"],
        "Blocks peers sent since the session opened, by the request they answer: requested, cancelled (it came after we cancelled) or unrequested.");
    TORRENT_PIECE_CHECKS = ("weaver_torrent_piece_checks_total", Counter, ["route", "result"],
        "Downloaded pieces hash-checked since the session opened, by result: passed, failed, inconsistent (the torrent's own hashes disagree), unknown (no hash yet) or storage_refused (passed, and the storage would not take it).");
    TORRENT_PIECE_PICKS = ("weaver_torrent_piece_picks_total", Counter, ["route", "result"],
        "Times a connection asked for its next piece since the session opened, by what it got: reserved, stolen (from a slower peer), end_game (a block asked of another peer too), nothing or no_room (the storage is full).");
    TORRENT_SESSION_WASTED = ("weaver_torrent_session_wasted_bytes_total", Counter,
        ["route", "reason"],
        "Bytes the session received and did not use since it opened, by reason: hash_failed (the whole failed piece), redundant (a block already had or that came twice) or cut_short (the part of a block that arrived before its connection closed). The reasons do not overlap.");
    TORRENT_SESSION_PEERS_NAMED = ("weaver_torrent_session_peers_named_total", Counter,
        ["route", "source"],
        "Times a source named a peer address to a running torrent since the session opened, by source; an address named again counts again. A magnet's metadata fetch is not counted.");
    TORRENT_SESSION_CONNECTED_PEERS = ("weaver_torrent_session_connected_peers", Gauge,
        ["route", "transport"],
        "Peers of every torrent on the session with a live connection, by transport.");
    TORRENT_SESSION_CONNECTED_SEEDERS = ("weaver_torrent_session_connected_seeders", Gauge,
        ["route"], "Connected peers of the session that have every piece of their torrent.");
    TORRENT_SESSION_PIECE_STEALS = ("weaver_torrent_session_piece_steals_total", Counter,
        ["route"], "Pieces taken from a slower peer and given to a faster one, since the session opened.");
    TORRENT_SESSION_PEERS_DROPPED_UNTRACKED = ("weaver_torrent_session_peers_dropped_untracked_total", Counter,
        ["route"], "Peers that left a torrent's list since the session opened because no tracker or the operator named them, while the torrent takes its peers from its trackers alone: a private torrent once a tracker answers.");
    TORRENT_SESSION_PEX_ENCRYPTED_SKIPPED = ("weaver_torrent_session_pex_encrypted_peers_skipped_total", Counter,
        ["route"], "Peers new to a torrent that a peer exchange message flagged as reached encrypted, not taken because the torrent's connections are plain only, since the session opened.");
    TORRENT_SESSION_OUTGOING_ENCRYPTION = ("weaver_torrent_session_outgoing_encryption_total", Counter,
        ["route", "outcome"],
        "Outgoing peer handshakes since the session opened, by how each ended: plaintext (sent plain), or sent encrypted and settled on rc4, on header_only, failed, or cancelled (dropped before it ended, as when its torrent is paused or removed). No outcome holds another, so the outcomes sum to the handshakes started but for those under way.");
    TORRENT_UTP_SYN_FLOOD_DROPPED = ("weaver_torrent_utp_syn_flood_dropped_total", Counter,
        ["route"], "Incoming uTP connection requests dropped because too many were waiting, since the session opened.");
    TORRENT_UTP_SYN_RESETS = ("weaver_torrent_utp_syn_resets_total", Counter,
        ["route"], "Incoming uTP connection requests answered with a reset, since the session opened.");
    TORRENT_UTP_SYNS_RECEIVED = ("weaver_torrent_utp_syns_received_total", Counter,
        ["route"], "Incoming uTP connection requests that named no open stream, since the session opened; a repeat of one counts again.");
    TORRENT_UTP_SYNS_REPEATED = ("weaver_torrent_utp_syns_repeated_total", Counter,
        ["route"], "Incoming uTP connection requests dropped as a repeat of one already taken or waiting, or as clashing with a stream or connect to the same address, since the session opened.");
    TORRENT_UTP_SYNS_QUEUED = ("weaver_torrent_utp_syns_queued_total", Counter,
        ["route"], "Incoming uTP connection requests that had to wait because the session was not ready to take one, since the session opened.");
    TORRENT_UTP_STREAMS_ACCEPTED = ("weaver_torrent_utp_streams_accepted_total", Counter,
        ["route"], "Incoming uTP streams handed to the session, since the session opened. Each then shows in weaver_torrent_incoming_connections_total under how its handshake ended.");
    TORRENT_UTP_UNMATCHED_PACKETS = ("weaver_torrent_utp_unmatched_packets_total", Counter,
        ["route"], "uTP packets, other than connection requests and resets, that named no stream and answered no connect, since the session opened.");
    TORRENT_UTP_UNKNOWN_STREAM_RESETS = ("weaver_torrent_utp_unknown_stream_resets_total", Counter,
        ["route"], "Resets sent for uTP packets that named no stream, since the session opened.");
    TORRENT_UTP_REMOTE_CLOSE_REASONS = ("weaver_torrent_utp_remote_close_reasons_total", Counter,
        ["route", "reason"], "uTP streams the peer closed saying why, since the session opened, by the reason it gave: each stream once. The reasons are libtorrent's; its protocol errors show as protocol_error and any other value as other. A peer that closes without a reason is not counted.");
    TORRENT_UTP_RESETS_RATE_LIMITED = ("weaver_torrent_utp_resets_rate_limited_total", Counter,
        ["route"], "uTP resets left unsent because the reset budget was spent, since the session opened.");
    TORRENT_UTP_INACTIVITY_TIMEOUTS = ("weaver_torrent_utp_inactivity_timeouts_total", Counter,
        ["route"], "uTP streams ended because the remote went silent, since the session opened.");
    TORRENT_UTP_SYNACK_RETRANSMISSIONS = ("weaver_torrent_utp_synack_retransmissions_total", Counter,
        ["route"], "Answers to an incoming uTP connection request sent again because the remote did not go on, since the session opened. Many of these against few accepted handshakes means our answers do not reach the peers.");
    TORRENT_UTP_SEND_ERRORS = ("weaver_torrent_utp_send_errors_total", Counter,
        ["route"], "uTP datagram sends that failed, since the session opened.");
    TORRENT_UTP_STREAMS_OPEN = ("weaver_torrent_utp_streams_open", Gauge,
        ["route"], "uTP streams open now, incoming and outgoing.");
    TORRENT_PEER_LIVE_ENDS = ("weaver_torrent_peer_live_ends_total", Counter,
        ["route", "direction", "peer", "reason"],
        "Connections that ended after their handshake, since the session opened, by who opened them (in: the peer), what the peer held as far as it said (seed, partial, or nothing: no piece or it never said) and why they ended. A seed session that mostly meets seeds shows here as peer=seed.");
    TORRENT_PEER_LIVE_SECONDS = ("weaver_torrent_peer_live_seconds_total", Counter,
        ["route", "direction", "peer"],
        "Time the connections of weaver_torrent_peer_live_ends_total were live in all; divided by their count it gives how long such a connection lasts.");
    TORRENT_PEER_UPLOAD_ENDS = ("weaver_torrent_peer_upload_ends_total", Counter,
        ["route", "took", "ended_by"],
        "Connections that ended after their handshake, since the session opened, by what the peer took from us on that connection (not_interested, interested_unserved, or the blocks sent: 1 to 2, 3 to 16, 17 to 256, more) and which side ended it: us, peer, or fault (a timeout or an error).");
    TORRENT_PEER_UPLOAD_BUSY_SECONDS = ("weaver_torrent_peer_upload_busy_seconds_total", Counter,
        ["route"],
        "Time peers' send buffers held blocks of ours, from the first handed to a connection's writer to the last written, summed over connections, since the session opened. Payload bytes sent divided by this is the upload rate while there was something to send.");
    TORRENT_TRACKER_ANNOUNCES = ("weaver_torrent_session_tracker_announces_total", Counter,
        ["route", "kind", "event", "result"],
        "Announces to a tracker that ended since the session opened, by how the tracker is spoken to, the event carried and how it ended: ok, timeout, refused (the tracker's own failure), bad_reply (an answer that does not parse), skipped (no address of a family the session connects over, nothing sent) or error (anything else). An announce over both address families counts once. Every combination is emitted, so the series pre-exist at zero.");
    TORRENT_TRACKER_ANNOUNCE_SECONDS = ("weaver_torrent_session_tracker_announce_seconds_total", Counter,
        ["route", "kind"],
        "Time the announces that ended took in all, since the session opened; divided by the announces it gives their mean. The wait for a turn among HTTP announces is not in it.");
    TORRENT_TRACKER_PEERS = ("weaver_torrent_session_tracker_peers_total", Counter,
        ["route", "kind"], "Peers the accepted announces named, since the session opened, known already or not.");
    TORRENT_WEBRTC_EVENTS = ("weaver_torrent_webrtc_events_total", Counter,
        ["route", "event"], "WebRTC counts that belong to no other WebRTC family, since the session opened: offers and answers sent, received, expired, answered or unmatched; setups started; driver starts and start failures; route losses; resends; peer address changes; send errors; blocked stream writes; setup timeouts after a valid pair and before nomination, in any stage; peer ids recorded as failed; and the admission and live endings of BitTorrent peers on WebRTC channels.");
    TORRENT_WEBRTC_CONNECTION_ENDS = ("weaver_torrent_webrtc_connection_ends_total", Counter,
        ["route", "reason"], "WebRTC setups and channels that ended, since the session opened, by reason. Each setup or channel ends once.");
    TORRENT_WEBRTC_SETUP_TIMEOUTS = ("weaver_torrent_webrtc_setup_timeouts_total", Counter,
        ["route", "stage"], "WebRTC setups that timed out, since the session opened, by the stage they had reached: no_candidate, ice, dtls or opening. They sum to the setup_timeout connection ends.");
    TORRENT_WEBRTC_ICE_TIMEOUTS = ("weaver_torrent_webrtc_ice_timeouts_total", Counter,
        ["route", "progress"], "WebRTC setups that timed out in the ice stage, since the session opened, by what ICE had received: silent (nothing), no_binding, error_only, request_only, or valid_pair (more than those). They sum to the ice setup timeouts.");
    TORRENT_WEBRTC_SCTP_ENDS = ("weaver_torrent_webrtc_sctp_ends_total", Counter,
        ["route", "cause", "phase"], "WebRTC setups and channels that ended on SCTP, since the session opened, by cause and by how far the channel got: before_open, before_bt_check (open, BitTorrent handshake not yet checked) or after_bt_check. They sum to the sctp connection ends.");
    TORRENT_WEBRTC_PACKET_DROPS = ("weaver_torrent_webrtc_packet_drops_total", Counter,
        ["route", "cause"], "WebRTC packets dropped, since the session opened, by cause.");
    TORRENT_WEBRTC_SETUP_REFUSALS = ("weaver_torrent_webrtc_setup_refusals_total", Counter,
        ["route", "reason"], "WebRTC setups not started, since the session opened, by what refused them: the torrent's, the process's or the accept queue's limit, a peer already engaged, or a peer whose recent setups failed.");
    TORRENT_WEBRTC_CHANNELS_OPENED = ("weaver_torrent_webrtc_channels_opened_total", Counter,
        ["route", "role"], "WebRTC data channels opened, since the session opened, by whether this side offered or answered.");
    TORRENT_WEBRTC_STUN_EVENTS = ("weaver_torrent_webrtc_stun_events_total", Counter,
        ["route", "event"], "STUN activity of the route's WebRTC sockets, since the session opened: server lookups that failed, probes sent and failed to send, bindings and invalid mappings learned, changes of the STUN server in use, and STUN requests, replies and revocations admitted or denied.");
    TORRENT_TRACKER_WEBSOCKET_EVENTS = ("weaver_torrent_tracker_websocket_events_total", Counter,
        ["route", "event"], "WebSocket tracker activity of the session, since it opened: connect attempts, upgrades, pings, how sockets ended, offers skipped by reason, answers dropped on a full queue, invalid descriptions, and messages that could not be read or assigned to a torrent.");
    TORRENT_WEBRTC_CONNECTIONS = ("weaver_torrent_webrtc_connections", Gauge,
        ["route", "state"], "Current WebRTC connections by state.");
    TORRENT_WEBRTC_CANDIDATES = ("weaver_torrent_webrtc_candidates", Gauge,
        ["route", "source"], "Current WebRTC address candidates by discovery source.");
    TORRENT_WEBRTC_RESOURCES = ("weaver_torrent_webrtc_resources", Gauge,
        ["route", "resource"], "WebRTC hashes, offers, queued links, tracker tasks, UDP sockets and peer ids remembered as failed, currently held by the route.");
    TORRENT_WEBRTC_DATAGRAMS = ("weaver_torrent_webrtc_datagrams_total", Counter,
        ["route", "direction"], "Valid-sized datagrams reaching WebRTC ingress or accepted for send by the routed socket.");
    TORRENT_WEBRTC_UDP_BYTES = ("weaver_torrent_webrtc_udp_bytes_total", Counter,
        ["route", "direction"], "WebRTC UDP payload bytes at ingress or accepted for send, including handshakes and retransmissions.");
    TORRENT_WEBRTC_STREAM_BYTES = ("weaver_torrent_webrtc_stream_bytes_total", Counter,
        ["route", "direction"], "Bytes read from or written to WebRTC data channels, including BitTorrent framing.");
    TORRENT_WEBRTC_SETUP_DURATION = ("weaver_torrent_webrtc_setup_duration_seconds", Histogram,
        ["route", "role"], "Time from the start of a WebRTC setup to its open data channel, since the session opened, by local role. Only setups that opened are observed.");
    TORRENT_WEBRTC_BUDGET_BYTES = ("weaver_torrent_webrtc_budget_bytes", Gauge,
        ["pool"], "Bytes currently reserved from each process-wide WebRTC pool.");
    TORRENT_WEBRTC_BUDGET_LIMIT_BYTES = ("weaver_torrent_webrtc_budget_limit_bytes", Gauge,
        ["pool"], "Byte limit of each process-wide WebRTC pool after hardware profile limits.");
    TORRENT_WEBRTC_BUDGET_SLOTS = ("weaver_torrent_webrtc_budget_slots", Gauge,
        ["pool"], "Slots currently reserved from each process-wide WebRTC pool.");
    TORRENT_WEBRTC_BUDGET_LIMIT_SLOTS = ("weaver_torrent_webrtc_budget_limit_slots", Gauge,
        ["pool"], "Maximum slots available in each process-wide WebRTC pool.");
    TORRENT_WEBRTC_BUDGET_DENIALS = ("weaver_torrent_webrtc_budget_denials_total", Counter,
        ["pool"], "Unsuccessful WebRTC reservations or growth attempts, including required headroom, across all routes.");
    TORRENT_DHT_QUERIES_SENT = ("weaver_torrent_dht_queries_sent_total", Counter,
        ["route", "type"], "DHT queries the session's node sent since it started, by what they ask. Absent while the session runs no DHT.");
    TORRENT_DHT_QUERY_RESULTS = ("weaver_torrent_dht_query_results_total", Counter,
        ["route", "type", "result"],
        "DHT queries the node sent that ended, by what they ask and how they ended: reply, error (the node's own error reply) or timeout. A query withdrawn before either is not counted, so sent less results is not the number waiting.");
    TORRENT_DHT_QUERIES_RECEIVED = ("weaver_torrent_dht_queries_received_total", Counter,
        ["route", "type"], "DHT queries from other nodes the session's node answered since it started, by what they ask.");
    TORRENT_DHT_IGNORED = ("weaver_torrent_dht_datagrams_ignored_total", Counter,
        ["route", "reason"],
        "Datagrams that reached the DHT node and were not acted on, by reason: malformed, filtered (the IP filter blocks the source), source_limit (the source sends too many), unmatched (a reply to no waiting query; one whose transaction id is not ours in shape is malformed) or no_budget (a query that came while the node's send budget was spent).");
    TORRENT_DHT_PEERS_FOUND = ("weaver_torrent_dht_peers_found_total", Counter,
        ["route"], "Peers the replies to the node's searches named since it started, repeats included.");
    TORRENT_I2P_DHT_NODES = ("weaver_torrent_i2p_dht_nodes", Gauge, ["route"],
        "Nodes in the routing table of the I2P DHT node on the route's I2P leg, zero while no node runs; absent while the leg carries no DHT.");
    TORRENT_I2P_DHT_QUERIES_SENT = ("weaver_torrent_i2p_dht_queries_sent_total", Counter,
        ["route", "type"], "I2P DHT queries the running node sent since it started, by what they ask. Absent while the route's I2P leg carries no DHT.");
    TORRENT_I2P_DHT_QUERIES_ANSWERED = ("weaver_torrent_i2p_dht_queries_answered_total", Counter,
        ["route", "type"], "I2P DHT queries the node sent that were answered since it started, by what they ask.");
    TORRENT_I2P_DHT_QUERIES_RECEIVED = ("weaver_torrent_i2p_dht_queries_received_total", Counter,
        ["route", "type"], "I2P DHT queries other nodes asked the node since it started, by what they ask.");
    TORRENT_I2P_DHT_DROPPED = ("weaver_torrent_i2p_dht_dropped_total", Counter,
        ["route", "reason"],
        "Datagrams the I2P DHT node did not act on, replies it did not send and kept nodes it did not take or keep, by reason: limited (the sender sends too many), unreadable, raw_query (a query other than an announce that came raw), repliable_reply (a reply that came repliable), unbound (a sender id its destination may not hold), unmatched (a reply to no waiting query), wrong_node, unknown_token, backlog (more datagrams waited than the node reads behind), quota (the reply budget was spent), random (the system's random source failed), taken (every draw gave an id in use), saved_unbound (a kept node whose id its destination may not hold), saved_unreadable (a kept row that did not decode), load_failed (the kept nodes did not load) or save_failed (a save of the kept nodes did not complete).");
    TORRENT_I2P_DHT_LOOKUPS = ("weaver_torrent_i2p_dht_lookups_total", Counter, ["route"],
        "Torrent lookups the I2P DHT node began since it started.");
    TORRENT_I2P_DHT_PEERS_FOUND = ("weaver_torrent_i2p_dht_peers_found_total", Counter, ["route"],
        "Peers the I2P DHT node's lookups found since it started.");
    TORRENT_I2P_DHT_BIND_FAILURES = ("weaver_torrent_i2p_dht_bind_failures_total", Counter,
        ["route", "reason"],
        "Times the route's I2P leg bound no ports for a DHT node, so none started, by reason: no_session, port_taken, busy, unsupported, router or route. The next lookup tries again.");
    TORRENT_INCOMING_CONNECTIONS = ("weaver_torrent_incoming_connections_total", Counter,
        ["route", "transport", "result"],
        "Connections peers opened to the session since it opened, by transport and how each ended its way in: accepted, or the reason it was turned away (session_limit, filtered, family, banned, privileged_port, tls, encryption, handshake, unknown_torrent, ourselves, not_allowed, not_live, already_connected, torrent_limit, not_wanted, error). One still in its handshake is not counted yet.");
    TORRENT_INCOMING_ENCRYPTION_FAILURES = ("weaver_torrent_incoming_encryption_failures_total", Counter,
        ["route", "transport", "cause"],
        "The connections counted in weaver_torrent_incoming_connections_total as encryption, by cause: unknown_torrent (the encrypted handshake named a torrent the session does not have), closed (the peer closed before the handshake was whole), io (the socket erred), timeout, no_sync (nothing in the padding window marked where the handshake goes on), plaintext_refused (a plaintext connection where encryption is required), no_common_method, malformed (a bad key, verification constant or length) or torrent_mismatch (the BitTorrent handshake greeted another torrent than the encryption handshake named).");
    TORRENT_INCOMING_ALREADY_CONNECTED = ("weaver_torrent_incoming_already_connected_total", Counter,
        ["route", "transport", "held", "ports", "from"],
        "The connections counted in weaver_torrent_incoming_connections_total as already_connected, by the connection we had with the peer (dialling: one we were still making; ours: one we made; theirs: one it made), our listen port against the peer's (ours_lower, ours_higher, equal) and whether the connection came from that peer's very address, port included (same) or another port at it (other). Where two ends connect to each other at once, libtorrent keeps the connection made by the end with the lower port; from=same is turned away whatever the ports.");
    TORRENT_UNCHOKE_SLOTS_HELD = ("weaver_torrent_session_unchoke_slots_held", Gauge,
        ["route"], "Upload slots the session's unchoked peers hold now, across every torrent.");
    TORRENT_SEND_BUFFER_SOCKETS = ("weaver_torrent_tcp_send_buffer_sockets_total", Counter,
        ["route", "result"],
        "TCP peer connections of the session whose socket asked the host for the send buffer the settings name since it opened, by what came of it: granted, capped (the host holds sockets to less) or failed (the socket kept its own). None is counted while the setting is 0, nor for a connection inside a tunnel.");
    TORRENT_SEND_BUFFER_ASKED = ("weaver_torrent_tcp_send_buffer_asked_bytes", Gauge, ["route"],
        "The send buffer the newest socket counted in weaver_torrent_tcp_send_buffer_sockets_total asked for.");
    TORRENT_SEND_BUFFER_GRANTED = ("weaver_torrent_tcp_send_buffer_granted_bytes", Gauge,
        ["route", "bound"],
        "The least (smallest) and the most (largest) send buffer the sockets counted in weaver_torrent_tcp_send_buffer_sockets_total got since the session opened, in the bytes asked for: on Linux, half of what the host reads back.");
    TORRENT_SEND_SECONDS = ("weaver_torrent_tcp_send_seconds_total", Counter,
        ["route", "state"],
        "Time the session's TCP peer sockets had bytes unsent or unacknowledged (busy), and how much of it they waited for room in their own send buffer (send_buffer) or for the peer to take more (receive_window), as the kernel counts it. Each socket is read when a write finds its buffer full, once a second at most, and when it closes. Linux only, and only for a connection straight to its peer.");
    TORRENT_WEB_SEED_REQUESTS = ("weaver_torrent_web_seed_requests_total", Counter,
        ["route", "result"],
        "HTTP requests the session sent to web seeds since it opened, by how each ended: ok (200 or 206), redirect (followed by a request of its own), unavailable (503), rejected (any other status), timeout or failed (not sent, or no answer read).");
    TORRENT_WEB_SEED_BYTES = ("weaver_torrent_web_seed_received_bytes_total", Counter,
        ["route"], "Body bytes web seeds sent the session since it opened. The same bytes are also in the session's received payload bytes once they are whole blocks.");
    TORRENT_WEB_SEED_WAITS = ("weaver_torrent_web_seed_retry_waits_total", Counter,
        ["route"], "Times a web seed was left to wait before being asked again since the session opened: its name did not resolve, it lacked a file, or it said it was unavailable.");
    TORRENT_WEB_SEED_FAILED = ("weaver_torrent_web_seed_connections_failed_total", Counter,
        ["route"], "Web seed connections that ended in failure since the session opened.");
    TORRENT_PORT_MAPPING_REPORTS = ("weaver_torrent_port_mapping_reports_total", Counter,
        ["route", "mapper", "result"],
        "Reports the session's port mappers made since it opened, by mapper (natpmp, upnp, pcp_ipv6) and what each said: mapped, failed or removed. A mapping kept alive is reported again at each renewal.");
    TORRENT_HOLEPUNCH_EVENTS = ("weaver_torrent_holepunch_events_total", Counter,
        ["route", "event"],
        "Holepunch steps since the session opened: asked (we asked a peer for an introduction), introduced and refused (a peer asked us for one), connect and connect_ignored (a peer told us to connect to another), failed (the peer we asked could not), unoffered (a message from a peer that did not offer the extension).");
    TORRENT_LSD_SENT = ("weaver_torrent_lsd_announces_sent_total", Counter,
        ["route"], "Announces the session sent to the local network since it started, one per torrent each time. Absent while the session runs no local discovery.");
    TORRENT_LSD_RECEIVED = ("weaver_torrent_lsd_announces_received_total", Counter,
        ["route"], "Announces of other hosts on the local network the session read since it started.");
    TORRENT_LSD_PEERS_FOUND = ("weaver_torrent_lsd_peers_found_total", Counter,
        ["route"], "Peers the local network's announces named for a torrent the session announces there, repeats included.");
    TORRENT_RATE_LIMIT_WAITS = ("weaver_torrent_rate_limit_waits_total", Counter,
        ["route", "direction"],
        "Requests of peers for bytes to send or receive that were granted only after a wait on a rate limit, the session's or their torrent's, since the session opened. A request granted at once is not counted.");
    TORRENT_RATE_LIMIT_WAIT_SECONDS = ("weaver_torrent_rate_limit_wait_seconds_total", Counter,
        ["route", "direction"], "Time those requests waited in all.");
    TORRENT_CHECK_READ_CALLS = ("weaver_torrent_check_read_calls_total", Counter, [],
        "Read calls the piece checks made to storage since this process started: the check of a torrent's files, the start-up check of pieces whose every block was written but not yet checked, and the check of a seed-mode piece, the first time a peer asks for it or when the API asks for it of a running or a paused torrent. Counted for the whole process, not per session.");
    TORRENT_CHECK_READ_BYTES = ("weaver_torrent_check_read_bytes_total", Counter, [],
        "Bytes those read calls read.");
    TORRENT_CHECK_READ_SECONDS = ("weaver_torrent_check_read_seconds_total", Counter, [],
        "Time spent inside those read calls.");
    TORRENT_CHECK_READ_SEEKS = ("weaver_torrent_check_read_seeks_total", Counter, [],
        "Check read calls that did not start where the read before them on the same file ended. The check of one seed-mode piece counts each read as one unless it starts its file.");
    TORRENT_CHECK_PIECES_HASHED = ("weaver_torrent_check_pieces_hashed_total", Counter, [],
        "Pieces the checks hashed since this process started.");
    TORRENT_CHECK_HASH_SECONDS = ("weaver_torrent_check_hash_seconds_total", Counter, [],
        "Time spent hashing those pieces.");
    TORRENT_SEED_CHECKS_STARTED = ("weaver_torrent_seed_mode_checks_started_total", Counter, [],
        "Seed-mode pieces whose check was started since this process started.");
    TORRENT_SEED_CHECKS_JOINED = ("weaver_torrent_seed_mode_checks_joined_total", Counter, [],
        "Askers of a seed-mode piece that waited on a check already running and took its verdict.");

    // ---- speed tests -------------------------------------------------------
    SPEED_TEST_RUNS = ("weaver_speed_test_runs_total", Counter, ["kind", "status"],
        "Speed tests that finished, by kind and final status. Every combination is emitted, so the series pre-exist at zero.");
    SPEED_TEST_LAST_BPS = ("weaver_speed_test_last_bps", Gauge, ["consumer", "kind"],
        "Average bytes per second of the last completed speed test, by consumer and kind; absent until one completes.");
    TUNNEL_STREAMS = ("weaver_tunnel_streams_total", Counter, ["kind", "result"],
        "Streams opened through a proxy hop, by proxy kind and result.");
    TUNNEL_SESSION_PREPARES = ("weaver_tunnel_session_prepares_total", Counter, ["kind", "result"],
        "Session preparations on session-based proxy hops, by proxy kind and result.");
    TUNNEL_SESSION_RETIREMENTS = ("weaver_tunnel_session_retirements_total", Counter, ["kind"],
        "Idle proxy sessions retired, by proxy kind.");

    // ---- browsing I2P sites ------------------------------------------------
    I2P_BROWSING_CONNECTIONS = ("weaver_i2p_browsing_connections", Gauge, [],
        "Browser connections open on the I2P browsing proxy.");
    I2P_BROWSING_ACCEPTED = ("weaver_i2p_browsing_connections_total", Counter, [],
        "Browser connections the I2P browsing proxy took.");
    I2P_BROWSING_REQUESTS = ("weaver_i2p_browsing_requests_total", Counter, ["kind"],
        "Requests the I2P browsing proxy had a stream to a site for, by kind.");
    I2P_BROWSING_STREAMS = ("weaver_i2p_browsing_streams_total", Counter, ["use"],
        "Streams to sites the I2P browsing proxy opened, those it used again for another request, and those of them given up as silent.");
    I2P_BROWSING_ANSWERS = ("weaver_i2p_browsing_answers_total", Counter, ["use"],
        "Answers of sites that began, by whether the stream was opened for the request or used again.");
    I2P_BROWSING_ANSWER_WAIT = ("weaver_i2p_browsing_answer_wait_milliseconds_total", Counter, ["use"],
        "Milliseconds from asking a site to the start of its answer, summed; for an opened stream this includes opening it.");
    I2P_BROWSING_REFUSALS = ("weaver_i2p_browsing_refusals_total", Counter, ["reason"],
        "Requests and connections the I2P browsing proxy answered itself, by reason.");
    I2P_BROWSING_BYTES = ("weaver_i2p_browsing_bytes_total", Counter, ["direction"],
        "Body and tunnel bytes the I2P browsing proxy carried to and from sites.");

    // ---- built-in I2P router (counters reset on router restart) -----------------
    I2P_STATE = ("weaver_i2p_router_state", Gauge, ["state"],
        "Current built-in I2P router state (1 for the current state, 0 otherwise).");
    I2P_BLOCKED_REASON = ("weaver_i2p_router_blocked_reason", Gauge, ["reason"],
        "Reason the built-in I2P router is blocked (all zero when unblocked).");
    I2P_KNOWN_ROUTERS = ("weaver_i2p_router_known_routers", Gauge, [],
        "Routers known to the built-in I2P router.");
    I2P_CURRENT_ROUTERS = ("weaver_i2p_router_current_routers", Gauge, [],
        "Known routers whose records are within the network's age limit.");
    I2P_LINKS = ("weaver_i2p_router_links", Gauge, ["transport"],
        "Established I2P links by transport.");
    I2P_LINK_LIMIT = ("weaver_i2p_router_link_limit", Gauge, ["transport"],
        "Effective I2P link limit by transport.");
    I2P_ADDRESS_LIMIT = ("weaver_i2p_router_address_limit", Gauge, [],
        "Maximum simultaneous local I2P addresses on this router.");
    I2P_WORKERS = ("weaver_i2p_router_workers", Gauge, [],
        "Worker threads shared by I2P verification and cryptography.");
    I2P_SENT_BYTES = ("weaver_i2p_router_sent_bytes_total", Counter, [],
        "Bytes sent on I2P transports.");
    I2P_ACCEPTED_BYTES = ("weaver_i2p_router_accepted_bytes_total", Counter, [],
        "Bytes accepted on I2P transports.");
    I2P_DISCARDED_BYTES = ("weaver_i2p_router_discarded_bytes_total", Counter, [],
        "Bytes discarded on I2P transports.");
    I2P_UDP_RESENDS = ("weaver_i2p_router_udp_resends_total", Counter, ["kind"],
        "UDP retransmissions prepared for I2P output, by handshake or data packet.");
    I2P_UDP_RESEND_BYTES = ("weaver_i2p_router_udp_resend_bytes_total", Counter, ["kind"],
        "UDP retransmission bytes prepared for I2P output, by handshake or data packet.");
    I2P_STREAM_RESEND_BYTES = ("weaver_i2p_router_stream_resend_bytes_total", Counter, [],
        "I2P streaming Data bytes prepared for retransmission before address wrapping.");
    I2P_FRAMING_BYTES = ("weaver_i2p_router_framing_bytes_total", Counter, ["transport"],
        "I2P data frame envelope bytes prepared, excluding handshakes and inner block framing.");
    I2P_DROPPED_MESSAGES = ("weaver_i2p_router_dropped_messages_total", Counter, ["reason"],
        "I2P messages dropped by the router, by reason.");
    I2P_FRAGMENT_EXPIRIES_BY_FIRST = ("weaver_i2p_router_fragment_expiries_by_first_total", Counter, ["first"],
        "Partial I2P messages that expired, by the I2NP type of their first fragment.");
    I2P_FRAGMENT_EXPIRIES_BY_TUNNEL = ("weaver_i2p_router_fragment_expiries_by_tunnel_total", Counter, ["tunnel"],
        "Partial I2P messages that expired, by inbound tunnel index.");
    I2P_SSU2_FRAGMENT_DISCARDS = ("weaver_i2p_router_ssu2_fragment_discards_total", Counter, ["reason"],
        "SSU2 messages dropped before all their fragments arrived, and fragments dropped before they were acknowledged, by reason.");
    I2P_DIALS_STARTED = ("weaver_i2p_router_dials_started_total", Counter, ["router", "transport", "attempt"],
        "I2P router dials started, by transport and first or fallback attempt.");
    I2P_DIALS = ("weaver_i2p_router_dials_total", Counter, ["router", "transport", "attempt", "result"],
        "Finished I2P router dials by transport, first or fallback attempt, and result: linked, or the reason the dial failed.");
    I2P_DIAL_DURATION = ("weaver_i2p_router_dial_duration_seconds", Histogram, ["router", "transport", "result"],
        "Time from starting an I2P router dial to a link or a failure, by transport and whether it linked.");
    I2P_LINKS_ENDED = ("weaver_i2p_router_links_ended_total", Counter, ["router", "transport", "reason"],
        "Established I2P router links that ended, by transport and reason.");
    I2P_NETDB_LOOKUPS_SENT = ("weaver_i2p_router_netdb_lookups_sent_total", Counter, ["router", "kind"],
        "I2P router record lookups sent to floodfills, by kind.");
    I2P_NETDB_LOOKUPS = ("weaver_i2p_router_netdb_lookups_total", Counter, ["router", "kind", "result"],
        "I2P router record lookups that ended, by kind and result.");
    I2P_NETDB_LOOKUP_DURATION = ("weaver_i2p_router_netdb_lookup_duration_seconds", Histogram, ["router", "kind"],
        "Time from sending an I2P router record lookup to its answer or timeout, by kind.");
    I2P_NETDB_RECORDS = ("weaver_i2p_router_netdb_records_total", Counter, ["router", "source", "result"],
        "I2P router records offered to the directory, by where they came from and whether they were added, unchanged or refused.");
    I2P_BUILDS = ("weaver_i2p_router_builds_total", Counter, ["router", "direction", "pool", "near", "result"],
        "I2P tunnel builds that ended, by direction, pool, how the nearest hop was reached, and result: built, unanswered, or the refusal class of the first hop that refused.");
    I2P_BUILD_DURATION = ("weaver_i2p_router_build_duration_seconds", Histogram, ["router", "direction", "pool"],
        "Time from sending an I2P tunnel build to its reply or to giving up, by direction and pool.");
    I2P_RESEED_SOURCE_FAILURES = ("weaver_i2p_router_reseed_source_failures_total", Counter, ["router", "reason"],
        "I2P reseed sources that failed in a pass, by reason.");
    I2P_RESEED_PASSES = ("weaver_i2p_router_reseed_passes_total", Counter, ["router", "outcome"],
        "I2P reseed passes that ended, by outcome.");
    I2P_RESEED_IMPORTED = ("weaver_i2p_router_reseed_imported_total", Counter, ["router"],
        "I2P router records added or changed by reseed passes.");
    I2P_GARLIC_OPENED = ("weaver_i2p_router_garlic_sessions_opened_total", Counter, ["router", "by"],
        "I2P garlic sessions opened, by whether this router or the remote destination began the handshake.");
    I2P_GARLIC_ESTABLISH_DURATION = ("weaver_i2p_router_garlic_session_establish_duration_seconds", Histogram, ["router", "by"],
        "Time from a garlic session's first handshake message to its establishment, by which side began it.");
    I2P_GARLIC_EVENTS = ("weaver_i2p_router_garlic_session_events_total", Counter, ["router", "event"],
        "I2P garlic session restarts after silence, early restarts of stalled sessions by cause, exhausted tag windows, terminations, displacements, key steps deferred for memory, and expiries by phase.");
    I2P_LEASE_SET_PUBLICATIONS = ("weaver_i2p_router_lease_set_publications_total", Counter, ["router", "trigger"],
        "I2P lease set stores sent to floodfills, by what caused them.");
    I2P_LEASE_SET_CONFIRM_DURATION = ("weaver_i2p_router_lease_set_confirm_duration_seconds", Histogram, ["router"],
        "Time from sending an I2P lease set store to its acknowledgement.");
    I2P_LEASE_SET_VERIFY_DURATION = ("weaver_i2p_router_lease_set_verify_duration_seconds", Histogram, ["router"],
        "Time from sending an I2P lease set store to a floodfill not sent it returning the record.");
    I2P_PEER_LEASE_SETS = ("weaver_i2p_router_peer_lease_sets_updated_total", Counter, ["router", "source"],
        "Remote destinations' lease sets taken in, by whether they came in garlic or from a lookup.");
    I2P_LEASE_LOOKUPS_ENDED = ("weaver_i2p_router_lease_set_lookups_ended_total", Counter, ["router", "result"],
        "Lookups of remote destinations' lease sets that ended, by result: found, the cause of a miss, no tunnels to send it, or answered from the cache of recent misses without asking.");
    I2P_LEASE_LOOKUP_DURATION = ("weaver_i2p_router_lease_set_lookup_duration_seconds", Histogram, ["router", "result"],
        "Time from requesting a remote destination's lease set to the lookup's end, by whether it was found; cached misses are not timed.");
    I2P_LEASE_LOOKUP_FLOODFILLS = ("weaver_i2p_router_lease_set_lookup_floodfills", Histogram, ["router"],
        "Floodfills asked per lease set lookup that ended, cached misses excluded.");
    I2P_LEASE_LOOKUP_REFERRALS = ("weaver_i2p_router_lease_set_lookup_referrals_followed_total", Counter, ["router"],
        "Floodfills a lease set lookup asked because another floodfill named them.");
    I2P_LEASE_LOOKUP_DEMOTIONS = ("weaver_i2p_router_lease_set_lookup_demotions_total", Counter, ["router"],
        "Lease set lookup queries that lapsed unanswered, each ranking its floodfill after the others for 75 seconds.");
    I2P_LEASE_LOOKUP_LATE_ANSWERS = ("weaver_i2p_router_lease_set_lookup_late_answers_total", Counter, ["router"],
        "Answers to lease set lookup queries that came after the query lapsed and were used.");
    I2P_TUNNEL_TESTS = ("weaver_i2p_router_tunnel_tests_total", Counter, ["router", "result"],
        "I2P tunnel tests that passed, or that went unanswered once, by the direction of the tunnel tested.");
    I2P_TUNNELS_REMOVED = ("weaver_i2p_router_tunnels_removed_total", Counter, ["router", "direction", "reason", "draining"],
        "I2P tunnels taken out of use before their end, by direction, reason, and whether they stay to drain.");
    I2P_TUNNELS_EXPIRED = ("weaver_i2p_router_tunnels_expired_total", Counter, ["router", "direction"],
        "Built I2P tunnels that reached the end of their lifetime, by direction.");
    I2P_DRAINING_BYTES = ("weaver_i2p_router_draining_tunnel_bytes_total", Counter, ["router"],
        "Bytes that arrived on inbound I2P tunnels kept only to drain.");
    I2P_MEMORY_EXHAUSTED = ("weaver_i2p_router_memory_class_exhausted_total", Counter, ["router", "class"],
        "Times an I2P memory class began refusing charges after an interval without refusals.");
    I2P_STREAM_OPEN_FAILURES = ("weaver_i2p_router_stream_open_failures_total", Counter, ["router", "cause"],
        "I2P streams this router opened that ended before an answer, by cause.");
    I2P_STREAM_DIALS = ("weaver_i2p_router_stream_dials_total", Counter, ["router", "end"],
        "I2P stream dials this router's addresses took, by how they ended.");
    I2P_STREAM_RESET_CAUSES = ("weaver_i2p_router_stream_resets_sent_by_cause_total", Counter, ["router", "cause"],
        "I2P stream resets this router sent, by cause.");
    I2P_STREAMS_CLOSED = ("weaver_i2p_router_streams_closed_total", Counter, ["router", "end"],
        "Answered I2P streams that ended, by how they ended.");
    I2P_STREAM_BYTES = ("weaver_i2p_router_stream_bytes", Histogram, ["router"],
        "Data bytes an answered I2P stream moved both ways before it ended.");
    I2P_STREAM_ROUND_TRIP = ("weaver_i2p_router_stream_round_trip_seconds", Histogram, ["router"],
        "Smoothed round trip of an answered I2P stream when it ended, for streams that measured one.");
    I2P_STREAM_LOSSES = ("weaver_i2p_router_stream_losses_total", Counter, ["router", "rule"],
        "Acknowledgements or timers that found I2P stream packets lost, by the rule that found them.");
    I2P_STREAM_LOST_PACKETS = ("weaver_i2p_router_stream_lost_packets_total", Counter, ["router", "rule"],
        "I2P stream packets found lost, by the rule that found them.");
    I2P_STREAM_PATH_MOVES = ("weaver_i2p_router_stream_path_moves_total", Counter, ["router", "half", "cause"],
        "I2P streams that left their tunnel or the peer's lease, by which changed and why.");
    I2P_STREAM_ACK_MOVES = ("weaver_i2p_router_stream_ack_moves_total", Counter, ["router", "cause"],
        "Times a peer's resend of what an I2P stream had acknowledged moved the stream's acknowledgements to the next tunnel and lease, by which resend.");
    I2P_STREAM_SIGNALS = ("weaver_i2p_router_stream_signals_total", Counter, ["router", "signal"],
        "I2P stream chokes sent and received, retransmission timeouts, tail probes, paths that went silent or came back, and packets returned unsent because their path was withdrawn.");
    I2P_STREAM_HELD_SECONDS = ("weaver_i2p_router_stream_held_seconds_total", Counter, ["router", "limit"],
        "Time I2P streams spent with their next send held, by what held it, counted when the limit changes or the stream closes.");
    I2P_STREAM_PATHS = ("weaver_i2p_router_stream_paths_total", Counter, ["router", "change"],
        "I2P streams that took a tunnel and a lease with none before, or lost their path and found no other.");
    I2P_EVENT_RING_SKIPPED = ("weaver_i2p_router_event_ring_skipped_total", Counter, ["router"],
        "I2P router events left out of the diagnostics ring while a bundle was reading it.");
    I2P_FLOODFILLS = ("weaver_i2p_router_floodfills", Gauge, ["window"],
        "Known I2P floodfills: all of them, or those published within the age the network treats as current.");
    I2P_SELECTION_CUTOFF = ("weaver_i2p_router_selection_cutoff_seconds", Gauge, ["list"],
        "The oldest publication time, in Unix seconds, that I2P hop selection or floodfill lookups draw from; zero before it is set.");
    I2P_MAINTENANCE_WAKEUPS = ("weaver_i2p_router_maintenance_wakeups_total", Counter, [],
        "Wakeups for due I2P router maintenance.");
    I2P_RELAYED_TUNNELS = ("weaver_i2p_router_relayed_tunnels", Gauge, [],
        "Active I2P tunnels relayed for other routers.");
    I2P_RELAY_REQUESTS = ("weaver_i2p_router_relay_requests_total", Counter, ["result"],
        "I2P relay requests by admission result.");
    I2P_RELAY_DROPS = ("weaver_i2p_router_relay_drops_total", Counter, [],
        "Drops while relaying I2P traffic.");
    I2P_RELAY_RECEIVED_BYTES = ("weaver_i2p_router_relay_received_bytes_total", Counter, [],
        "Logical I2P transit bytes received before link framing.");
    I2P_RELAY_SENT_BYTES = ("weaver_i2p_router_relay_sent_bytes_total", Counter, [],
        "Logical I2P transit bytes sent before link framing.");
    I2P_MESSAGE_QUEUED_BYTES = ("weaver_i2p_router_message_queued_bytes_total", Counter, ["purpose"],
        "Logical I2P message bytes queued by purpose, excluding transport overhead.");
    I2P_MESSAGE_RECEIVED_BYTES = ("weaver_i2p_router_message_received_bytes_total", Counter, ["purpose"],
        "Logical I2P message bytes received by purpose, excluding transport overhead.");
    I2P_MESSAGE_DISCARDED_BYTES = ("weaver_i2p_router_message_discarded_bytes_total", Counter, ["purpose"],
        "Logical I2P message bytes discarded by purpose, excluding transport overhead.");
    I2P_UNCLASSIFIED_DISCARDS = ("weaver_i2p_router_unclassified_discards_total", Counter, ["reason"],
        "Inbound I2P messages no other purpose claimed that were discarded, by reason.");
    I2P_UNCLASSIFIED_DISCARD_BYTES = ("weaver_i2p_router_unclassified_discard_bytes_total", Counter, ["reason"],
        "Logical bytes of the unclassified I2P discards, by reason.");
    I2P_PATH_SELECTION_MISSES = ("weaver_i2p_router_path_selection_misses_total", Counter, [],
        "I2P path selections without enough eligible hops.");
    I2P_TUNNEL_BUILD_ATTEMPTS = ("weaver_i2p_router_tunnel_build_attempts_total", Counter, [],
        "I2P tunnel builds attempted.");
    I2P_TUNNEL_BUILDS = ("weaver_i2p_router_tunnel_builds_total", Counter, ["result"],
        "I2P tunnel builds by outcome.");
    I2P_BUILD_REFUSALS = ("weaver_i2p_router_build_refusals_total", Counter, ["class"],
        "Hops that refused an I2P tunnel build, by refusal class.");
    I2P_HOP_LEAVES = ("weaver_i2p_router_hop_leaves_total", Counter, [],
        "Refusals that put an I2P hop on leave or lengthened its leave.");
    I2P_HOPS_ON_LEAVE = ("weaver_i2p_router_hops_on_leave", Gauge, [],
        "I2P hops left out of path selection after refusing a build.");
    I2P_LEASE_SET_LOOKUPS = ("weaver_i2p_router_lease_set_lookups_total", Counter, ["result"],
        "I2P lease set floodfill queries sent and how they ended, and lookups given up.");
    I2P_LEASE_SET_PUBLISHES = ("weaver_i2p_router_lease_set_publishes_total", Counter, ["result"],
        "I2P lease set publication rounds sent, confirmed and unconfirmed, and later lookups that verified the record or failed to.");
    I2P_LEASE_SET_VERIFY_FAILURES = ("weaver_i2p_router_lease_set_verify_failures_total", Counter, ["cause"],
        "I2P lease set verification lookups that failed, by cause: not found, no floodfill answered, or a different record.");
    I2P_STREAMS_OPENED = ("weaver_i2p_router_streams_opened_total", Counter, [],
        "I2P streams this router opened whose first SYN was sent.");
    I2P_STREAM_OPENS_ANSWERED = ("weaver_i2p_router_stream_opens_answered_total", Counter, [],
        "I2P streams this router opened that the peer answered.");
    I2P_STREAM_INCOMING = ("weaver_i2p_router_stream_incoming_total", Counter, ["result"],
        "I2P streams opened by peers, queued for the listener or refused with a reset.");
    I2P_STREAM_SYN_RESENDS = ("weaver_i2p_router_stream_syn_resends_total", Counter, [],
        "Repeats of an I2P stream SYN before the peer answered.");
    I2P_STREAM_FIRST_ANSWER = ("weaver_i2p_router_stream_first_answer_seconds", Histogram, [],
        "Time from an I2P stream's first SYN to the peer's answer.");
    I2P_STREAM_OPEN_TIMEOUTS = ("weaver_i2p_router_stream_open_timeouts_total", Counter, [],
        "I2P streams this router opened whose SYN ran out of repeats.");
    I2P_STREAM_RESETS = ("weaver_i2p_router_stream_resets_total", Counter, ["direction"],
        "I2P stream resets sent and received.");
    I2P_STREAM_CLOSES_AT_ZERO = ("weaver_i2p_router_stream_closes_at_zero_total", Counter, [],
        "I2P streams this router opened that the peer answered with a CLOSE numbered 0.");
    I2P_STREAM_DIALS_ABANDONED = ("weaver_i2p_router_stream_dials_abandoned_total", Counter, ["after_syn"],
        "I2P stream opens given up before an answer, before or after the SYN was sent.");
    I2P_STREAM_ACK_REQUESTS = ("weaver_i2p_router_stream_ack_requests_total", Counter, [],
        "I2P stream data packets that asked the peer to acknowledge at once.");
    I2P_STREAM_TIMEOUTS_UNDONE = ("weaver_i2p_router_stream_timeouts_undone_total", Counter, [],
        "I2P stream retransmission timeouts the next acknowledgement showed to be early.");
    I2P_STREAM_STANDALONE_ACKS = ("weaver_i2p_router_stream_standalone_acks_total", Counter, [],
        "I2P stream packets sent that carried only an acknowledgement.");
    I2P_CONSECUTIVE_BUILD_FAILURES = ("weaver_i2p_router_consecutive_build_failures", Gauge, [],
        "I2P tunnel build timeouts and rejections since the last success.");
    I2P_PENDING_BUILDS = ("weaver_i2p_router_pending_builds", Gauge, [],
        "Pending I2P tunnel builds.");
    I2P_TUNNELS = ("weaver_i2p_router_tunnels", Gauge, ["direction"],
        "Local I2P tunnels by direction.");
    I2P_BOOTSTRAP_ATTEMPTS = ("weaver_i2p_router_bootstrap_attempts_total", Counter, ["result"],
        "Completed I2P bootstrap attempts by outcome.");
    I2P_BOOTSTRAP_SOURCE_FAILURES = ("weaver_i2p_router_bootstrap_source_failures_total", Counter, [],
        "Individual source failures across I2P bootstrap attempts.");
    I2P_ROUTERS_IMPORTED = ("weaver_i2p_router_routers_imported_total", Counter, [],
        "Router records imported through I2P bootstrap.");
    I2P_ROUTERS_SKIPPED = ("weaver_i2p_router_routers_skipped_total", Counter, ["reason"],
        "Router records an I2P bootstrap skipped, by reason.");
    I2P_SINGLE_SOURCE_IMPORTS = ("weaver_i2p_router_single_source_imports_total", Counter, [],
        "Successful I2P bootstrap imports from a single source.");
    I2P_MEMORY_BYTES = ("weaver_i2p_router_memory_bytes", Gauge, ["class"],
        "I2P memory budget currently in use by class, in bytes.");
    I2P_MEMORY_LIMIT_BYTES = ("weaver_i2p_router_memory_limit_bytes", Gauge, ["class"],
        "I2P memory budget limit by class, in bytes.");
    I2P_MEMORY_HIGH_WATER_BYTES = ("weaver_i2p_router_memory_high_water_bytes", Gauge, ["class"],
        "Peak I2P memory budget usage by class, in bytes.");
    I2P_MEMORY_REFUSALS = ("weaver_i2p_router_memory_refusals_total", Counter, ["class"],
        "I2P memory reservations refused by budget class.");

    // ---- per-server article outcomes ---------------------------------------------
    SERVER_ARTICLE_ATTEMPTS = ("weaver_server_article_attempts_total", Counter,
        ["server_id", "server", "outcome", "recovery"],
        "Article fetch attempts per server by outcome, split by whether the attempt came from the recovery (PAR2 top-up) queue. Every combination is emitted, so the series pre-exist at zero.");
    SERVER_ARTICLE_LATENCY = ("weaver_server_article_latency_seconds", Histogram,
        ["server_id", "server"], "How long each article request took on its connection, per server, timed by the download lane itself: for a lone request from sending the command to the end of the answer, for a pipelined one from the lane turning to that answer to its end. A not-found answer is timed the same way. Time the pipeline spent before handing the article out is not in it.");

    // ---- job lifecycle --------------------------------------------------------------
    JOBS_SUBMITTED = ("weaver_jobs_submitted_total", Counter, ["origin", "category"],
        "Jobs accepted into the queue, by intake origin and category. Category is empty when the job has none.");
    JOBS_FINISHED = ("weaver_jobs_finished_total", Counter, ["result", "category"],
        "Jobs that reached a terminal state, by result and category.");
    JOB_DURATION = ("weaver_job_duration_seconds", Histogram, ["result"],
        "End-to-end wall-clock time from job submission to its terminal state.");
    JOB_STAGE_DURATION = ("weaver_job_stage_duration_seconds", Histogram, ["stage"],
        "Wall-clock time each job spent in a pipeline stage.");
    VERIFICATIONS = ("weaver_verifications_total", Counter, ["result"],
        "PAR2 verification outcomes.");
    REPAIRS = ("weaver_repairs_total", Counter, ["result"], "PAR2 repair outcomes.");
    REPAIR_SLICES_REPAIRED = ("weaver_repair_slices_repaired_total", Counter, [],
        "PAR2 slices reconstructed by repair.");
    EXTRACTIONS = ("weaver_extractions_total", Counter, ["result"], "Archive extraction outcomes.");
    FILES_MISSING = ("weaver_files_missing_total", Counter, [],
        "Files that could not be completed because segments were unavailable.");
    MISSING_SEGMENTS = ("weaver_missing_segments_total", Counter, [],
        "Segments that were unavailable across every configured server.");
    BYTES_BY_CATEGORY = ("weaver_bytes_downloaded_by_category_total", Counter, ["category"],
        "Decoded bytes attributed to each category. Category is empty when the job has none.");

    // ---- pipeline stage histograms ----------------------------------------------------
    TURN_DURATION = ("weaver_pipeline_turn_duration_seconds", Histogram, [],
        "Pipeline turn duration, including awaited work and excluding the idle event wait.");
    DECODE_TASK_DURATION = ("weaver_pipeline_decode_task_duration_seconds", Histogram, [],
        "Time spent decoding one article. Conditional: emitted only once the decode path has recorded a measurement.");
    EXTRACT_MEMBER_DURATION = ("weaver_pipeline_extract_member_duration_seconds", Histogram, [],
        "Time spent extracting one archive member. Conditional: emitted only once the extraction path has recorded a measurement.");

    // ---- database runtime ---------------------------------------------------------------
    DB_RUNTIME_INFO = ("weaver_db_runtime_info", Gauge, ["engine"],
        "Database engine in use; always 1.");
    DB_RUNTIME_CONCURRENCY = ("weaver_db_runtime_concurrency", Gauge, [],
        "Configured database executor concurrency; always 1 for the serialized sqlite worker.");
    DB_RUNTIME_IN_FLIGHT = ("weaver_db_runtime_in_flight", Gauge, [],
        "Database operations submitted and not yet answered.");
    DB_RUNTIME_BLOCKED_SUBMISSIONS = ("weaver_db_runtime_blocked_submissions_total", Counter, [],
        "Database submissions that had to wait on a full executor queue.");
    DB_OP_DURATION = ("weaver_db_op_duration_seconds", Histogram, ["engine"],
        "Database operation latency, measured around the executor round-trip.");
    // SQLite file databases only; every value is from the WAL checkpoint task.
    DB_WAL_CHECKPOINT_PASSES = ("weaver_db_wal_checkpoint_passes_total", Counter, [],
        "WAL checkpoint passes run by the checkpoint task.");
    DB_WAL_CHECKPOINT_PASSES_INCOMPLETE = ("weaver_db_wal_checkpoint_passes_incomplete_total", Counter, [],
        "WAL checkpoint passes that left frames in the WAL because a read still needed them.");
    DB_WAL_CHECKPOINT_BUSY = ("weaver_db_wal_checkpoint_busy_total", Counter, [],
        "WAL checkpoint passes SQLite reported as busy.");
    DB_WAL_RESTARTS = ("weaver_db_wal_restarts_total", Counter, [],
        "Times a write restarted the WAL from its beginning after every frame had been copied.");
    DB_WAL_CHECKPOINT_DURATION = ("weaver_db_wal_checkpoint_duration_seconds", Histogram, [],
        "Duration of one WAL checkpoint pass.");
    DB_WAL_LOG_FRAMES = ("weaver_db_wal_log_frames", Gauge, [],
        "Frames in the WAL as the latest checkpoint pass saw it.");
    DB_WAL_CHECKPOINTED_FRAMES = ("weaver_db_wal_checkpointed_frames", Gauge, [],
        "Frames of the WAL copied into the database file as of the latest checkpoint pass.");
    DB_WAL_CHECKPOINT_COPIED_FRAMES = ("weaver_db_wal_checkpoint_copied_frames", Gauge, [],
        "Frames the latest checkpoint pass copied into the database file.");
    DB_WAL_BYTES = ("weaver_db_wal_bytes", Gauge, [],
        "Size of the WAL file after the latest checkpoint pass; it shrinks only when journal_size_limit trims it.");
    DB_STATEMENT_DURATION = ("weaver_db_statement_duration_seconds", Histogram, [],
        "Run time of each SQL statement on a pool connection, reads and writes, as SQLite times it: millisecond resolution from the wall clock, so a statement under a millisecond counts as 0 or 0.001, a clock step can misplace one, and a streamed read includes the time its rows were consumed.");

    // ---- process ---------------------------------------------------------------------------
    // Standard process collector names, deliberately unprefixed so the usual
    // dashboards and recording rules work unchanged. Every one is conditional:
    // platforms differ in what they can answer cheaply, and a value that cannot
    // be read is omitted rather than reported as zero.
    PROCESS_CPU_SECONDS = ("process_cpu_seconds_total", Counter, [],
        "Total user and system CPU time spent by this process.");
    PROCESS_RESIDENT_MEMORY = ("process_resident_memory_bytes", Gauge, [],
        "Resident set size of this process.");
    PROCESS_VIRTUAL_MEMORY = ("process_virtual_memory_bytes", Gauge, [],
        "Virtual memory size of this process.");
    PROCESS_OPEN_FDS = ("process_open_fds", Gauge, [],
        "File descriptors currently open by this process.");
    PROCESS_MAX_FDS = ("process_max_fds", Gauge, [],
        "Maximum file descriptors this process may open.");
    PROCESS_THREADS = ("process_threads", Gauge, [], "Threads in this process.");
    PROCESS_START_TIME_SECONDS = ("process_start_time_seconds", Gauge, [],
        "Unix start time of this process. Falls back to when the metrics exporter was built if the platform cannot report it.");

    // ---- filesystem capacity -------------------------------------------------------------------
    DISK_TOTAL_BYTES = ("weaver_disk_total_bytes", Gauge, ["role", "path"],
        "Total capacity of the filesystem backing a configured directory role.");
    DISK_AVAILABLE_BYTES = ("weaver_disk_available_bytes", Gauge, ["role", "path"],
        "Space available to this process on the filesystem backing a configured directory role.");

    // ---- volume writes -------------------------------------------------------------------------
    // One series per volume the download side writes to, labelled by its
    // mount path or drive root. Each is an atomic read at scrape time.
    VOLUME_WRITTEN_BYTES = ("weaver_volume_written_bytes_total", Counter, ["volume"],
        "Bytes written to a volume by its writer.");
    VOLUME_WRITE_SECONDS = ("weaver_volume_write_seconds_total", Counter, ["volume"],
        "Time a volume's writer has spent inside write calls.");
    VOLUME_WRITE_CALLS = ("weaver_volume_write_calls_total", Counter, ["volume"],
        "Write calls a volume's writer has made.");
    VOLUME_WRITE_SEEKS = ("weaver_volume_write_seeks_total", Counter, ["volume"],
        "Write calls to a volume that did not start where the previous write to the same file ended.");
    VOLUME_WRITE_RATE = ("weaver_volume_write_rate_bytes_per_second", Gauge, ["volume"],
        "What a volume takes: the figure of a start-up probe, or its bytes over wall time across the most recent 30 seconds of sampled spans in which its writer never ran out of work. Conditional: emitted only once the volume has been measured.");
    VOLUME_WRITE_THROUGHPUT = ("weaver_volume_write_throughput_bytes_per_second", Gauge, ["volume"],
        "Bytes per second of wall time written to a volume over the last window, whether or not the volume was the limit. Conditional: emitted only while the volume is being written to.");
    VOLUME_BUFFERED_BYTES = ("weaver_volume_buffered_bytes", Gauge, ["volume"],
        "Bytes waiting in memory for a volume's writer.");
    VOLUME_ARRIVED_BYTES = ("weaver_volume_arrived_bytes", Gauge, ["volume"],
        "Bytes that arrived for the jobs writing to a volume and are not handed to its writer yet: being decoded.");
    VOLUME_COUNTED_BYTES = ("weaver_volume_counted_bytes", Gauge, ["volume"],
        "Bytes counted against a volume's buffer limit: articles leased to connections for the jobs writing to it and not arrived, at the size the post gives them, what arrived and is being decoded, and what waits for its writer. Never above `weaver_volume_buffer_limit_bytes`, but for one article granted alone to a volume that counted nothing.");
    VOLUME_CARRIED_BYTES = ("weaver_volume_carried_bytes", Gauge, ["volume"],
        "Of `weaver_volume_counted_bytes`, the bytes counted for jobs' output held in memory to be written to a volume: held bytes, which only more of that output frees. A volume whose whole count is held bytes still takes one article or one step's results at a time, so it passes its buffer limit by held bytes only.");
    VOLUME_COUNTED_PEAK_BYTES = ("weaver_volume_counted_peak_bytes", Gauge, ["volume"],
        "The most bytes `weaver_volume_counted_bytes` has been since start.");
    // The usenet pipeline's held bytes in RAM against the hold limit, read
    // under the holds accountant's lock at scrape time. Conditional: emitted
    // only once the pipeline has started.
    HOLDS_RESIDENT_BYTES = ("weaver_holds_resident_bytes", Gauge, [],
        "Bytes of jobs' output held in RAM now, across every job. Conditional: emitted only once the pipeline has started.");
    HOLDS_RESIDENT_LIMIT_BYTES = ("weaver_holds_resident_limit_bytes", Gauge, [],
        "The RAM hold limit: the most bytes `weaver_holds_resident_bytes` takes before held bytes go to scratch, but for bytes no scratch file may take yet (`weaver_holds_resident_past_limit_bytes_total`). Conditional: emitted only once the pipeline has started.");
    HOLDS_RESIDENT_PEAK_BYTES = ("weaver_holds_resident_peak_bytes", Gauge, [],
        "The most bytes `weaver_holds_resident_bytes` has been since start. Conditional: emitted only once the pipeline has started.");
    HOLDS_RESIDENT_PAST_LIMIT_BYTES = ("weaver_holds_resident_past_limit_bytes_total", Counter, [],
        "Bytes kept in RAM past `weaver_holds_resident_limit_bytes` because no scratch file could take them yet. Conditional: emitted only once the pipeline has started.");
    VOLUME_BUFFER_LIMIT_BYTES = ("weaver_volume_buffer_limit_bytes", Gauge, ["volume"],
        "The most bytes a volume may count (`weaver_volume_counted_bytes`): nothing is leased or queued for it past this many. Conditional: emitted only once the volume has been given its limits.");
    VOLUME_BUFFER_SOFT_LIMIT_BYTES = ("weaver_volume_buffer_soft_limit_bytes", Gauge, ["volume"],
        "Seven tenths of `weaver_volume_buffer_limit_bytes`: a reported figure; fetching does not change at it. Conditional: emitted only once the volume has been given its limits.");
    VOLUME_WRITER_BATCHES = ("weaver_volume_writer_batches_total", Counter, ["volume"],
        "Batches of queued operations a volume's writer has run.");
    VOLUME_WRITER_OPERATIONS = ("weaver_volume_writer_operations_total", Counter, ["volume"],
        "Operations a volume's writer has run: writes, closes, renames, removes and the rest.");
    VOLUME_WRITER_FAILED_OPERATIONS = ("weaver_volume_writer_failed_operations_total", Counter, ["volume"],
        "Operations a volume's writer ran that came back with an error.");
    VOLUME_WRITER_ABANDONED_OPERATIONS = ("weaver_volume_writer_abandoned_operations_total", Counter, ["volume"],
        "Operations queued for a volume's writer and never run: their job gave its files up, or an earlier operation of the same job failed.");
    VOLUME_LOOP_WAITS = ("weaver_volume_loop_waits_total", Counter, ["volume", "kind", "site"],
        "Times the pipeline loop itself stood still until a volume's writer had caught up, by what it waited for: `read` (a file's bytes after its writes), `settle` (a file's operations to return, for its length or its delivery) or `budget` (the volume's limit, while the loop produced a repair's or a replay's output); and by `site`, the caller path that made the wait (for example `leaf_write` for an arriving article, `leaf_release` for held bytes released into their leaf, `object_release` for a replay, `tail` for a repair's delivery). Waits of other threads, and of a shutdown, are not counted. Conditional: a kind and site appear once the loop has waited there.");
    VOLUME_LOOP_WAIT_SECONDS = ("weaver_volume_loop_wait_seconds_total", Counter, ["volume", "kind", "site"],
        "Time the pipeline loop itself has stood still waiting for a volume's writer, by what it waited for and where the wait was made from (see `weaver_volume_loop_waits_total`). Waits of other threads, and of a shutdown, are not counted. Conditional: a kind and site appear once the loop has waited there.");
    VOLUME_LOOP_READS = ("weaver_volume_loop_reads_total", Counter, ["volume"],
        "Reads the pipeline loop made itself of a file a volume's writer writes, once the file's writes before them had returned.");
    VOLUME_LOOP_READ_SECONDS = ("weaver_volume_loop_read_seconds_total", Counter, ["volume"],
        "Time the pipeline loop spent in its own reads of a volume writer's files (see `weaver_volume_loop_reads_total`), the opening of the file included; the wait before each is in `weaver_volume_loop_wait_seconds_total`.");
    VOLUME_ASIDE_WAITS = ("weaver_volume_aside_waits_total", Counter, ["volume"],
        "Times a thread other than the pipeline loop (a check, a repair, a replay) stood until a volume's writer had returned the operations of the file it was to read.");
    VOLUME_ASIDE_WAIT_SECONDS = ("weaver_volume_aside_wait_seconds_total", Counter, ["volume"],
        "Time threads other than the pipeline loop stood waiting for a volume's writer (see `weaver_volume_aside_waits_total`).");
    VOLUME_WRITER_OPENS = ("weaver_volume_writer_opens_total", Counter, ["volume"],
        "Files a volume's writer opened, failed opens included.");
    VOLUME_WRITER_OPEN_SECONDS = ("weaver_volume_writer_open_seconds_total", Counter, ["volume"],
        "Time a volume's writer spent opening files (see `weaver_volume_writer_opens_total`): the making of the file, its sparse mark and, where files are sized when made, its length.");
    VOLUME_WRITER_OPEN_CREATES = ("weaver_volume_writer_open_creates_total", Counter, ["volume"],
        "Opens of a volume's writer whose create step was timed: the open or making of the file, with the folders made for it.");
    VOLUME_WRITER_OPEN_CREATE_SECONDS = ("weaver_volume_writer_open_create_seconds_total", Counter, ["volume"],
        "Time a volume's writer spent in the create step of its opens (see `weaver_volume_writer_open_creates_total`).");
    VOLUME_WRITER_OPEN_SPARSE_MARKS = ("weaver_volume_writer_open_sparse_marks_total", Counter, ["volume"],
        "Opens of a volume's writer that marked the file sparse.");
    VOLUME_WRITER_OPEN_SPARSE_MARK_SECONDS = ("weaver_volume_writer_open_sparse_mark_seconds_total", Counter, ["volume"],
        "Time a volume's writer spent marking opened files sparse (see `weaver_volume_writer_open_sparse_marks_total`).");
    VOLUME_WRITER_OPEN_LENGTH_SETS = ("weaver_volume_writer_open_length_sets_total", Counter, ["volume"],
        "Opens of a volume's writer that looked at the file to size it at creation, sized or not.");
    VOLUME_WRITER_OPEN_LENGTH_SET_SECONDS = ("weaver_volume_writer_open_length_set_seconds_total", Counter, ["volume"],
        "Time a volume's writer spent sizing files at creation, the look at the file before it included (see `weaver_volume_writer_open_length_sets_total`).");
    VOLUME_WRITER_LENGTH_SETS = ("weaver_volume_writer_length_sets_total", Counter, ["volume"],
        "Lengths a volume's writer set on files, at a close or a truncate.");
    VOLUME_WRITER_LENGTH_SET_SECONDS = ("weaver_volume_writer_length_set_seconds_total", Counter, ["volume"],
        "Time a volume's writer spent setting the lengths of files (see `weaver_volume_writer_length_sets_total`).");
    VOLUME_WRITER_LENGTH_SETS_SKIPPED = ("weaver_volume_writer_length_sets_skipped_total", Counter, ["volume"],
        "Closes a volume's writer found already at their final length, which set no length.");
    VOLUME_WRITER_CLOSES = ("weaver_volume_writer_closes_total", Counter, ["volume"],
        "File handles a volume's writer dropped.");
    VOLUME_WRITER_CLOSE_SECONDS = ("weaver_volume_writer_close_seconds_total", Counter, ["volume"],
        "Time a volume's writer spent dropping file handles (see `weaver_volume_writer_closes_total`).");
    VOLUME_WRITER_WRITE_OUTS = ("weaver_volume_writer_write_outs_total", Counter, ["volume"],
        "Write-outs a volume's writer started on a network share (Linux only), one after every 32 MiB written to a file.");
    VOLUME_WRITER_WRITE_OUT_SECONDS = ("weaver_volume_writer_write_out_seconds_total", Counter, ["volume"],
        "Time a volume's writer spent in write-outs, each of which waits for the write-out the one before started (see `weaver_volume_writer_write_outs_total`).");
    VOLUME_WRITER_THREADS = ("weaver_volume_writer_threads_total", Counter, ["volume"],
        "Writer threads started for a volume, one after another: a volume's thread ends when nothing writes to it and starts again at the next write.");
    VOLUME_WRITER_WOKEN = ("weaver_volume_writer_woken_total", Counter, ["volume"],
        "Times a volume's writer woke to new operations after it had run out of them and waited.");

    // ---- PAR3 recovery -----------------------------------------------------------------------------
    // Every series here is fed from `MetricsSnapshot::par3`, which is a plain
    // fixed-size struct copy taken on the pipeline's own snapshot tick. The
    // phase and reason label values are the stringified enum codes; the codes
    // themselves are the exported gauge contract and are never renumbered.
    PAR3_ADMISSION_REFUSED = ("weaver_par3_admission_refused_total", Counter, ["reason"],
        "PAR3 memory reservations refused, by the budget that refused them.");
    PAR3_WAITING_FOR_MEMORY = ("weaver_par3_waiting_for_memory", Gauge, [],
        "PAR3 jobs currently parked waiting for a peer work unit to release memory.");
    PAR3_WAITING_FOR_MEMORY_SECONDS = ("weaver_par3_waiting_for_memory_seconds_total", Counter, [],
        "Cumulative time PAR3 jobs spent parked waiting for memory.");
    PAR3_SPILLS = ("weaver_par3_spills_to_disk_total", Counter, [],
        "PAR3 sources reconstructed on disk after an in-memory image was refused.");
    PAR3_RESERVED_BYTES = ("weaver_par3_reserved_bytes", Gauge, [],
        "Bytes reserved against the PAR3 engine memory budget as of the last work-unit handback.");
    PAR3_RESERVED_PEAK_BYTES = ("weaver_par3_reserved_peak_bytes", Gauge, [],
        "Peak bytes ever reserved against the PAR3 engine memory budget.");
    PAR3_RETAINED_BYTES = ("weaver_par3_retained_bytes", Gauge, [],
        "Bytes reserved against weaver's own PAR3 host-state and retained-payload budgets.");
    PAR3_STRIPE_BYTES = ("weaver_par3_effective_stripe_bytes", Gauge, [],
        "Repair stripe size requested of the engine for the most recent PAR3 work unit.");

    PAR3_LEDGER_BYTES = ("weaver_par3_ledger_bytes", Gauge, ["category"],
        "Bytes the PAR3 engine has reserved in each of its own memory categories, as of the last work-unit handback.");
    PAR3_LEDGER_PEAK_BYTES = ("weaver_par3_ledger_peak_bytes", Gauge, ["category"],
        "Highest bytes the PAR3 engine ever held in each of its own memory categories.");
    PAR3_ENGINE_ADMITTED_STRIPE_BYTES = ("weaver_par3_engine_admitted_stripe_bytes", Gauge, [],
        "Codec stripe size the PAR3 engine actually admitted for its most recent pass.");
    PAR3_ENGINE_ADMITTED_STRIPE_BUFFERS = ("weaver_par3_engine_admitted_stripe_buffers", Gauge, [],
        "Stripe-sized buffers the PAR3 engine's most recent admission covered.");
    PAR3_ENGINE_ADMITTED_OUTPUT_TILE = ("weaver_par3_engine_admitted_output_tile_rows", Gauge, [],
        "Lost rows the PAR3 engine solved per tile in its most recent Cauchy pass.");
    PAR3_ENGINE_ADMITTED_VERIFY_BATCH = ("weaver_par3_engine_admitted_verify_batch_files", Gauge, [],
        "Files in the PAR3 engine's most recently admitted verification batch.");
    PAR3_ENGINE_ADMITTED_WORKERS = ("weaver_par3_engine_admitted_workers", Gauge, [],
        "Worker threads the PAR3 engine's most recently admitted pool holds; one means it ran on the calling thread.");
    PAR3_ENGINE_ADMITTED_WINDOW_BYTES = ("weaver_par3_engine_admitted_window_bytes", Gauge, [],
        "Bytes in the PAR3 engine's most recently admitted sequential read window.");
    PAR3_ENGINE_REFUSALS = ("weaver_par3_engine_refusals_total", Counter, ["cause"],
        "Admissions the PAR3 engine refused, by the cause it gave.");
    PAR3_ENGINE_NARROWED = ("weaver_par3_engine_narrowed_total", Counter, ["width"],
        "Stages the PAR3 engine ran narrower than configured, by the width that had to give. These are not stalls.");
    PAR3_ENGINE_REREAD_BYTES = ("weaver_par3_engine_reread_bytes_total", Counter, [],
        "Source bytes the PAR3 engine read again because one pass could not hold the block.");
    PAR3_ENGINE_RECONSTRUCTED_BYTES = ("weaver_par3_engine_reconstructed_bytes_total", Counter, [],
        "Bytes the PAR3 codec reconstructed and scattered into staged output.");
    PAR3_ENGINE_CACHE_ENTRIES = ("weaver_par3_engine_cache_entries", Gauge, [],
        "Entries the PAR3 engine's admission and deduplication caches currently retain.");
    PAR3_ENGINE_CACHE_BYTES = ("weaver_par3_engine_cache_bytes", Gauge, [],
        "Bytes the PAR3 engine's admission and deduplication cache entries are charged.");
    PAR3_ENGINE_CODEC_TRANSFORM_CALLS = ("weaver_par3_engine_codec_transform_calls_total", Counter, [],
        "Additive-transform invocations the PAR3 codec made, including the ones a pruning plan split.");
    PAR3_ENGINE_CODEC_BUTTERFLIES = ("weaver_par3_engine_codec_butterflies_total", Counter, [],
        "Butterflies the PAR3 codec executed across those transform calls.");
    PAR3_ENGINE_CODEC_BUTTERFLIES_SKIPPED = ("weaver_par3_engine_codec_butterflies_skipped_total", Counter, [],
        "Butterflies a PAR3 transform plan established were not needed; add these to the executed ones for what the same decode would have cost unpruned.");
    PAR3_ENGINE_CODEC_MULTIPLY_ACCUMULATES = ("weaver_par3_engine_codec_multiply_accumulates_total", Counter, [],
        "Symbol-wide multiply-accumulates those butterflies performed: one per butterfly per symbol in the rows it joined.");
    PAR3_ENGINE_CODEC_FACTORS_COMPUTED = ("weaver_par3_engine_codec_factors_computed_total", Counter, [],
        "Cauchy code-matrix elements the PAR3 codec computed.");
    PAR3_ENGINE_CODEC_FACTORS_REUSED = ("weaver_par3_engine_codec_factors_reused_total", Counter, [],
        "Cauchy code-matrix elements the PAR3 codec answered from an admitted table instead of recomputing.");

    PAR3_PENDING_WORK = ("weaver_par3_pending_work_depth", Gauge, [],
        "PAR3 work units queued and not yet dispatched.");
    PAR3_PENDING_BYTES = ("weaver_par3_pending_work_bytes", Gauge, [],
        "Host bytes leased by queued PAR3 work units.");
    PAR3_DISPATCH_REFUSED = ("weaver_par3_dispatch_refused_total", Counter, ["reason"],
        "Dispatch attempts that left queued PAR3 work waiting, by what was unavailable.");
    PAR3_DISPATCH_WAIT_SECONDS = ("weaver_par3_dispatch_wait_seconds_total", Counter, [],
        "Cumulative time PAR3 work units spent queued before a worker took them.");
    PAR3_WORKERS_ADMITTED = ("weaver_par3_workers_admitted", Gauge, [],
        "CPU workers currently allotted across the PAR3 work slots.");
    PAR3_IN_FLIGHT = ("weaver_par3_in_flight", Gauge, [],
        "PAR3 work units currently owned by a blocking worker.");

    PAR3_RECOVERY_WINDOWS = ("weaver_par3_recovery_windows_admitted_total", Counter, [],
        "PAR3 recovery acquisition windows admitted.");
    PAR3_RECOVERY_ARTICLES = ("weaver_par3_recovery_articles_total", Counter, ["outcome"],
        "Recovery articles a PAR3 window requested, and how they ended.");
    PAR3_RECOVERY_NEEDED_BYTES = ("weaver_par3_recovery_needed_bytes", Gauge, [],
        "Recovery bytes the deficient cohorts of the current assessments are short by.");
    PAR3_COHORTS_WITH_DEFICIT = ("weaver_par3_cohorts_with_deficit", Gauge, [],
        "Cohorts across the current assessments that still need recovery blocks.");
    PAR3_WAITS = ("weaver_par3_waits_total", Counter, ["reason"],
        "PAR3 acquisition passes that could not proceed, by what they were waiting on.");

    PAR3_SOURCE_READ_BYTES = ("weaver_par3_source_read_bytes_total", Counter, [],
        "Bytes the PAR3 engine read from published sources.");
    PAR3_SOURCE_READS = ("weaver_par3_source_reads_total", Counter, [],
        "Read calls the PAR3 engine made against published sources.");
    PAR3_REASSESSMENTS = ("weaver_par3_reassessments_total", Counter, [],
        "PAR3 assessment work units dispatched.");
    PAR3_REASSESSMENTS_ZERO_READ = ("weaver_par3_reassessments_zero_read_total", Counter, [],
        "PAR3 assessments that completed without reading a single source byte.");
    PAR3_REVERIFY_GENERATION_CHANGED = ("weaver_par3_reverify_generation_changed_total", Counter, [],
        "PAR3 work units whose job was written to before they handed back.");
    PAR3_VERIFY_SERIAL_FALLBACK = ("weaver_par3_verify_serial_fallback_total", Counter, [],
        "PAR3 work units re-run alone after a shared-CPU attempt hit native pressure.");
    PAR3_READER_CACHE = ("weaver_par3_reader_cache_total", Counter, ["event"],
        "Encrypted virtual reader cache hits and evictions.");

    PAR3_DONOR_SEARCHES = ("weaver_par3_donor_searches_total", Counter, [],
        "Bounded PAR3 donor searches dispatched.");
    PAR3_DONOR_SEARCH_EXHAUSTED = ("weaver_par3_donor_search_exhausted_total", Counter, [],
        "PAR3 donor searches that exhausted their candidate list.");
    PAR3_DONOR_READ_BYTES = ("weaver_par3_donor_read_bytes_total", Counter, [],
        "Bytes read while searching for PAR3 donor blocks.");
    PAR3_DONOR_TIME_CAP = ("weaver_par3_donor_time_cap_hits_total", Counter, [],
        "PAR3 extents whose donor search stopped on its own per-extent time cap.");

    PAR3_STAGE_CALLS = ("weaver_par3_stage_calls_total", Counter, ["stage"],
        "PAR3 engine stage invocations, folded in once per work-unit handback.");
    PAR3_STAGE_SECONDS = ("weaver_par3_stage_seconds_total", Counter, ["stage"],
        "Time the PAR3 engine spent in each stage, folded in once per work-unit handback.");
    PAR3_FILE_SYNC_CALLS = ("weaver_par3_file_sync_calls_total", Counter, [],
        "Output file sync calls the PAR3 engine made.");
    PAR3_FILE_SYNC_SECONDS = ("weaver_par3_file_sync_seconds_total", Counter, [],
        "Time the PAR3 engine spent syncing output files.");

    PAR3_REPAIRS_STARTED = ("weaver_par3_repairs_started_total", Counter, [],
        "PAR3 repair work units dispatched.");
    PAR3_OUTCOMES = ("weaver_par3_outcomes_total", Counter, ["class"],
        "Typed PAR3 verdicts reached, by class. Waits and informational classes are counted here too, so this is not a failure count.");
    PAR3_REPAIR_COHORTS = ("weaver_par3_repair_cohorts_processed_total", Counter, [],
        "Cohorts a PAR3 repair actually processed.");
    PAR3_REPAIR_BYTES = ("weaver_par3_repair_bytes_reconstructed_total", Counter, [],
        "Protected bytes the PAR3 engine reconstructed, taken from its own Repair stage total at handback.");
    PAR3_REPAIR_CANCELLED = ("weaver_par3_repair_cancelled_total", Counter, [],
        "PAR3 repairs that were cancelled or interrupted.");
    PAR3_READBACK_WINDOWS = ("weaver_par3_readback_windows_total", Counter, [],
        "PAR3 readback work units dispatched after installation.");
    PAR3_READBACK_BYTES = ("weaver_par3_readback_bytes_total", Counter, [],
        "Bytes read back from installed PAR3 output.");
    PAR3_READBACK_MISMATCH = ("weaver_par3_readback_mismatch_total", Counter, [],
        "PAR3 readbacks whose placement was refused after installation.");

    PAR3_PACKETS = ("weaver_par3_packets_total", Counter, ["outcome"],
        "PAR3 packets the carrier scanner authenticated or rejected.");
    PAR3_CARRIER_RANGES_UNAVAILABLE = ("weaver_par3_carrier_ranges_unavailable_total", Counter, [],
        "Holes the PAR3 carrier scanner had to seek past.");
    PAR3_CARRIER_DAMAGED_BYTES = ("weaver_par3_carrier_damaged_bytes_total", Counter, [],
        "Readable PAR3 carrier bytes that produced no authenticated packet.");

    PAR3_SLOT_PHASE = ("weaver_par3_slot_phase", Gauge, ["slot", "phase"],
        "Current phase of each PAR3 work slot; exactly one phase is 1 per slot.");
    PAR3_SLOT_JOB = ("weaver_par3_slot_job_id", Gauge, ["slot"],
        "Job id owning each PAR3 work slot; zero when the slot is free.");
    PAR3_SLOT_PHASE_SECONDS = ("weaver_par3_slot_phase_seconds", Gauge, ["slot"],
        "Time each PAR3 work slot has been in its current phase.");
    PAR3_SLOT_STALL_SECONDS = ("weaver_par3_slot_current_stall_seconds", Gauge, ["slot"],
        "Age of the stall in progress on each PAR3 work slot; zero when it is not stalled.");
    PAR3_STALLS = ("weaver_par3_stalls_total", Counter, [],
        "PAR3 work slot stalls started.");
    PAR3_STALL_SECONDS = ("weaver_par3_stall_seconds_total", Counter, [],
        "Cumulative time PAR3 work slots spent stalled, credited when each stall clears.");
    PAR3_CURRENT_STALL_SECONDS = ("weaver_par3_current_stall_seconds", Gauge, [],
        "Oldest PAR3 stall in progress across the work slots; zero when nothing is stalled.");
    PAR3_STALL_THRESHOLD_SECONDS = ("weaver_par3_stall_threshold_seconds", Gauge, [],
        "Age at which a PAR3 work slot with no progress is declared stalled.");

    // ---- HTTP surface ----------------------------------------------------------------------------
    HTTP_REQUESTS = ("weaver_http_requests_total", Counter, ["route", "method", "status"],
        "HTTP requests served, by route template, method and status code. Routes are templates rather than raw paths, and status codes outside a known allow-list collapse to their class boundary; scrapes of /metrics itself are not counted.");
    HTTP_REQUEST_DURATION = ("weaver_http_request_duration_seconds", Histogram, ["route"],
        "HTTP request latency by route template, measured around the handler and every layer wrapped about it.");
}
