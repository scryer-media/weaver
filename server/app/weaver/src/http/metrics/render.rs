// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Turns a runtime snapshot into Prometheus exposition text.
//
// Every label set that mirrors an enum is derived from that enum's `ALL`
// constant, and every label set that mirrors a group of snapshot fields comes
// from an exhaustive `match`. Both exist so that adding a variant or a counter
// upstream is a compile error here rather than a silently missing series.

use std::collections::{BTreeMap, HashMap};

use weaver_server_core::bandwidth::schedule_metrics::{ActionOutcome, ScheduleMetricsSnapshot};
use weaver_server_core::jobs::control::ScheduleHoldReason;
use weaver_server_core::jobs::duplicate::{
    DuplicateAdmissionMetric, SemanticDuplicateLifecycleMetric,
};
use weaver_server_core::jobs::handle::{DownloadBlockKind, DownloadBlockState};
use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::operations::instrumentation::{
    DbRuntimeMetricsSnapshot, DiskSpaceSnapshot, HistogramSnapshot, HoldsMetricsSnapshot,
    HttpMetricsSnapshot, JobLifecycleMetricsSnapshot, LOOP_WAIT_KINDS, LOOP_WAIT_SITES,
    PipelineHistogramsSnapshot, ProcessMetricsSnapshot, ServerMetricsSnapshot, VolumeSnapshot,
};
use weaver_server_core::operations::metrics::ExtractionRejectionClass;
use weaver_server_core::operations::metrics_store::{JOB_STATUS_KEYS, JobStatusCounts};
use weaver_server_core::persistence::WalCheckpointMetricsSnapshot;
use weaver_server_core::post_processing::executor::PostProcessingMetricsSnapshot;
use weaver_server_core::post_processing::run_metrics::{
    RunStatus, ScriptMetrics, ScriptRunMetricsSnapshot,
};
use weaver_server_core::proxies::Consumer;
use weaver_server_core::proxies::network_metrics::i2p::{
    Snapshot as I2pSnapshot,
    events::{Events as I2pEvents, Role as I2pRole},
};
use weaver_server_core::proxies::network_metrics::tunnel::{
    BrowsingMetricsSnapshot, DnsMetricsSnapshot, TunnelMetricsSnapshot,
};
use weaver_server_core::proxies::network_metrics::{
    EgressHealthLabel, EgressMetrics, LegMetrics, LegStateLabel, NetworkMetricsSnapshot,
    PoolMetrics, RungStateLabel, TunnelBytesMetrics, proxy_kind_label,
};
use weaver_server_core::settings::PerJobSeries;
use weaver_server_core::torrents::metrics::{
    FETCH_PHASES, SessionSeries, TORRENT_STATES, TRACKER_STATUSES, TorrentMetrics, TorrentSeries,
    TrackerSeries, fetch_phase_str, tracker_status_str,
};
use weaver_server_core::{
    DownloadPressureReason, DownloadPressureState, JobInfo, JobStatus, MetricsSnapshot,
    PAR3_STALL_THRESHOLD_MS, Par3AdmissionReason, Par3EngineNarrowing, Par3EngineRefusal,
    Par3MetricsSnapshot, Par3OutcomeClass, Par3Phase, Par3Stage, SchedulerBlockClause,
    par3_memory_category_names,
};

use super::catalog as f;
use super::encode::{Encoder, MetricFamily};
use super::{
    BuildInfo, ServerHealthInfo, ServerStateKind, ServerStateReason, job_is_exported,
    torrent_is_exported,
};

const BYTES_PER_MEBIBYTE: f64 = 1_048_576.0;

// Stable label values for the PAR3 work slots, indexed by array position.
const SLOT_LABELS: [&str; weaver_server_core::PAR3_SLOTS] = ["0", "1"];

// Limiter labels for `weaver_pipeline_download_observed_limiter`, sorted so
// the exposition order is stable.
pub(crate) const OBSERVED_LIMITERS: [&str; 8] = [
    "active",
    "decode_lagging",
    "dispatch_limited",
    "gated",
    "idle",
    "infrastructure_unavailable",
    "network_limited",
    "pressure_limited",
];

#[derive(Clone, Copy)]
pub(crate) struct PrometheusRenderInput<'a> {
    pub(crate) snapshot: &'a MetricsSnapshot,
    // The jobs exported a series of their own.
    pub(crate) jobs: &'a [JobInfo],
    // The articles download lanes hold for each job that has any there.
    pub(crate) lane_held_articles: &'a [(JobId, u64)],
    // Every job the runtime holds, counted by status.
    pub(crate) job_counts: &'a JobStatusCounts,
    pub(crate) pipeline_paused: bool,
    pub(crate) download_block: &'a DownloadBlockState,
    pub(crate) server_health: &'a [ServerHealthInfo],
    pub(crate) runtime_generation: u64,
    pub(crate) server_transfers: &'a [weaver_nntp::transfer::ServerTransferSnapshot],
    pub(crate) egress_transfers: &'a [weaver_nntp::transfer::ServerTransferSnapshot],
    pub(crate) duplicate_admission: &'a [DuplicateAdmissionMetric],
    pub(crate) semantic_duplicate_lifecycle: &'a [SemanticDuplicateLifecycleMetric],
    pub(crate) extraction_rejections: &'a [(ExtractionRejectionClass, u64)],
    pub(crate) post_processing: Option<&'a PostProcessingMetricsSnapshot>,
    pub(crate) script_runs: Option<&'a ScriptRunMetricsSnapshot>,
    pub(crate) schedules: Option<&'a ScheduleMetricsSnapshot>,
    pub(crate) network: Option<&'a NetworkMetricsSnapshot>,
    pub(crate) i2p: Option<&'a I2pSnapshot>,
    /// Each running router generation's event record, by role.
    pub(crate) i2p_events: &'a [(I2pRole, std::sync::Arc<I2pEvents>)],
    pub(crate) tunnel: Option<&'a TunnelMetricsSnapshot>,
    pub(crate) dns: Option<&'a DnsMetricsSnapshot>,
    pub(crate) i2p_browsing: Option<&'a BrowsingMetricsSnapshot>,
    pub(crate) speed_tests: Option<&'a weaver_server_core::speed_test::SpeedTestMetricsSnapshot>,
    // The torrents as their service last published them. Absent when the
    // server runs no torrent service.
    pub(crate) torrents: Option<&'a TorrentMetrics>,
    pub(crate) build: BuildInfo,
    pub(crate) start_time_seconds: f64,
    pub(crate) per_job_series: PerJobSeries,
    // Per-server article outcomes and latency. Keyed by durable server id, so
    // it is joined to `server_health` for the `server` label rather than by
    // position.
    pub(crate) server_metrics: &'a [ServerMetricsSnapshot],
    pub(crate) job_lifecycle: Option<&'a JobLifecycleMetricsSnapshot>,
    pub(crate) pipeline_histograms: Option<&'a PipelineHistogramsSnapshot>,
    pub(crate) db_runtime: Option<&'a DbRuntimeMetricsSnapshot>,
    // `None` for every engine but a SQLite file database.
    pub(crate) wal_checkpoint: Option<&'a WalCheckpointMetricsSnapshot>,
    pub(crate) process: Option<&'a ProcessMetricsSnapshot>,
    pub(crate) disk_space: &'a [DiskSpaceSnapshot],
    // One row per volume the download side writes to.
    pub(crate) volumes: &'a [VolumeSnapshot],
    // The usenet pipeline's held bytes in RAM; absent until it has started.
    pub(crate) holds: Option<&'a HoldsMetricsSnapshot>,
    pub(crate) http_metrics: Option<&'a HttpMetricsSnapshot>,
}

impl<'a> PrometheusRenderInput<'a> {
    // Start from the two inputs that have no meaningful empty value; every
    // other source is optional and defaults to "nothing to report".
    pub(crate) fn new(
        snapshot: &'a MetricsSnapshot,
        download_block: &'a DownloadBlockState,
    ) -> Self {
        Self {
            snapshot,
            jobs: &[],
            lane_held_articles: &[],
            job_counts: &JobStatusCounts::EMPTY,
            pipeline_paused: false,
            download_block,
            server_health: &[],
            runtime_generation: 0,
            server_transfers: &[],
            egress_transfers: &[],
            duplicate_admission: &[],
            semantic_duplicate_lifecycle: &[],
            extraction_rejections: &[],
            post_processing: None,
            script_runs: None,
            schedules: None,
            network: None,
            i2p: None,
            i2p_events: &[],
            tunnel: None,
            dns: None,
            i2p_browsing: None,
            speed_tests: None,
            torrents: None,
            build: BuildInfo {
                version: env!("CARGO_PKG_VERSION"),
                commit: option_env!("WEAVER_GIT_COMMIT").unwrap_or("unknown"),
                target_arch: std::env::consts::ARCH,
                target_os: std::env::consts::OS,
                decoder_tier: "unknown",
                database_backend: "unknown",
                tls_backend: "unknown",
            },
            start_time_seconds: 0.0,
            per_job_series: PerJobSeries::Active,
            server_metrics: &[],
            job_lifecycle: None,
            pipeline_histograms: None,
            db_runtime: None,
            wal_checkpoint: None,
            process: None,
            disk_space: &[],
            volumes: &[],
            holds: None,
            http_metrics: None,
        }
    }
}

// Test-only entry point kept at its original shape so behavioural tests do
// not have to restate every optional input.
#[cfg(test)]
pub(crate) fn render_prometheus_metrics(
    snapshot: &MetricsSnapshot,
    jobs: &[JobInfo],
    pipeline_paused: bool,
    download_block: &DownloadBlockState,
    server_health: &[ServerHealthInfo],
    runtime_generation: u64,
) -> String {
    let job_counts = JobStatusCounts::from_statuses(jobs.iter().map(|job| &job.status));
    let mut input = PrometheusRenderInput::new(snapshot, download_block);
    input.jobs = jobs;
    input.job_counts = &job_counts;
    input.pipeline_paused = pipeline_paused;
    input.server_health = server_health;
    input.runtime_generation = runtime_generation;
    input.build = BuildInfo::default();
    render_prometheus_metrics_input(&input)
}

pub(crate) fn render_prometheus_metrics_input(input: &PrometheusRenderInput<'_>) -> String {
    let PrometheusRenderInput {
        snapshot,
        jobs,
        lane_held_articles,
        job_counts,
        pipeline_paused,
        download_block,
        server_health,
        runtime_generation,
        server_transfers,
        egress_transfers,
        duplicate_admission,
        semantic_duplicate_lifecycle,
        extraction_rejections,
        post_processing,
        script_runs,
        schedules,
        network,
        i2p,
        i2p_events,
        tunnel,
        dns,
        i2p_browsing,
        speed_tests,
        torrents,
        build,
        start_time_seconds,
        per_job_series,
        server_metrics,
        job_lifecycle,
        pipeline_histograms,
        db_runtime,
        wal_checkpoint,
        process,
        disk_space,
        volumes,
        holds,
        http_metrics,
    } = *input;

    let mut out = Encoder::new();

    out.sample(
        &f::BUILD_INFO,
        &[
            ("version", build.version),
            ("commit", build.commit),
            ("target_arch", build.target_arch),
            ("target_os", build.target_os),
            ("decoder_tier", build.decoder_tier),
            ("database_backend", build.database_backend),
            ("tls_backend", build.tls_backend),
        ],
        1,
    );
    out.sample_f64(&f::START_TIME_SECONDS, &[], start_time_seconds);

    render_gate(&mut out, pipeline_paused, download_block);
    render_pipeline_totals(&mut out, snapshot);
    render_queues(&mut out, snapshot);
    render_lanes(&mut out, snapshot);

    for admission in duplicate_admission {
        out.sample(
            &f::DUPLICATE_ADMISSION,
            &[
                ("origin", admission.origin.as_str()),
                ("status", admission.status.as_str()),
            ],
            admission.count,
        );
    }
    for lifecycle in semantic_duplicate_lifecycle {
        out.sample(
            &f::SEMANTIC_DUPLICATE_LIFECYCLE,
            &[("event", lifecycle.event.as_str())],
            lifecycle.count,
        );
    }

    for status in JOB_STATUS_KEYS {
        out.sample(
            &f::PIPELINE_JOBS,
            &[("status", status)],
            job_counts.count(status),
        );
    }

    let observed_limiter =
        observed_download_limiter(snapshot, pipeline_paused, download_block, server_health);
    for limiter in OBSERVED_LIMITERS {
        out.sample(
            &f::OBSERVED_LIMITER,
            &[("limiter", limiter)],
            u8::from(observed_limiter == limiter),
        );
    }

    render_stalls_and_workers(&mut out, snapshot);
    render_par3(&mut out, &snapshot.par3);
    render_rates(&mut out, snapshot);
    render_jobs(&mut out, jobs, per_job_series);
    for (job_id, held) in lane_held_articles {
        let job_id = job_id.0.to_string();
        out.sample(
            &f::JOB_LANE_HELD_ARTICLES,
            &[("job_id", job_id.as_str())],
            *held,
        );
    }
    render_servers(&mut out, server_health, runtime_generation);
    render_server_transfers(&mut out, server_transfers, server_health);
    render_egress_quotas(&mut out, egress_transfers);
    render_egress_transfers(&mut out, egress_transfers);
    render_server_articles(&mut out, server_metrics, server_health);

    if let Some(lifecycle) = job_lifecycle {
        render_job_lifecycle(&mut out, lifecycle);
    }
    if let Some(histograms) = pipeline_histograms {
        render_pipeline_histograms(&mut out, histograms);
    }
    if let Some(db) = db_runtime {
        render_db_runtime(&mut out, db);
    }
    if let Some(wal) = wal_checkpoint {
        render_wal_checkpoint(&mut out, wal);
    }
    if let Some(process) = process {
        render_process(&mut out, process, start_time_seconds);
    }
    render_disk_space(&mut out, disk_space);
    render_volumes(&mut out, volumes);
    render_volume_throughput(&mut out, volumes);
    if let Some(holds) = holds {
        render_holds(&mut out, holds);
    }
    if let Some(http) = http_metrics {
        render_http(&mut out, http);
    }

    for &(reason, count) in extraction_rejections {
        out.sample(
            &f::EXTRACTION_REJECTIONS,
            &[("reason", reason.as_str())],
            count,
        );
    }
    if let Some(metrics) = post_processing {
        render_post_processing(&mut out, metrics);
    }
    if let Some(metrics) = script_runs {
        render_script_runs(&mut out, metrics);
    }
    if let Some(metrics) = schedules {
        render_schedules(&mut out, metrics);
    }
    if let Some(metrics) = network {
        render_network(&mut out, metrics, server_health);
    }
    if let Some(snapshot) = i2p {
        super::i2p::render(&mut out, snapshot);
        super::i2p_events::render_events(&mut out, i2p_events);
    }
    if let Some(metrics) = tunnel {
        render_tunnel(&mut out, metrics);
    }
    if let Some(metrics) = dns {
        render_dns(&mut out, metrics);
    }
    if let Some(metrics) = i2p_browsing {
        render_i2p_browsing(&mut out, metrics);
    }
    if let Some(metrics) = speed_tests {
        render_speed_tests(&mut out, metrics);
    }
    if let Some(metrics) = torrents {
        render_torrents(&mut out, metrics, per_job_series);
    }

    let logs = weaver_server_core::runtime::log_delivery::counter_snapshot();
    for (sink, (dropped, _)) in &logs {
        out.sample(&f::LOG_DROPPED_EVENTS, &[("sink", *sink)], *dropped);
    }
    for (sink, (_, errors)) in &logs {
        out.sample(&f::LOG_WRITE_ERRORS, &[("sink", *sink)], *errors);
    }
    out.finish()
}

// Render a collected histogram through the encoder.
//
// The snapshot's `counts` are per-bucket; [`Encoder::histogram`] owns the
// conversion to Prometheus' cumulative `le` series, so every call site stays a
// one-liner and none of them can get the accumulation wrong.
fn render_histogram(
    out: &mut Encoder,
    family: &'static MetricFamily,
    labels: &[(&str, &str)],
    snapshot: &HistogramSnapshot,
) {
    out.histogram(
        family,
        labels,
        snapshot.bounds,
        &snapshot.counts,
        snapshot.sum,
        snapshot.count,
    );
}

fn render_gate(out: &mut Encoder, pipeline_paused: bool, download_block: &DownloadBlockState) {
    out.sample(&f::PIPELINE_PAUSED, &[], u8::from(pipeline_paused));

    for kind in DownloadBlockKind::ALL {
        out.sample(
            &f::DOWNLOAD_GATE,
            &[("reason", kind.as_str())],
            u8::from(kind == download_block.kind),
        );
    }
    if let Some(limit) = download_block.scheduled_speed_limit {
        out.sample(&f::SCHEDULED_SPEED_LIMIT, &[], limit);
    }

    out.sample(
        &f::DOWNLOAD_BLOCK_WINDOW_END_SECONDS,
        &[],
        download_block
            .window_ends_at_epoch_ms
            .map(|value| (value / 1000.0) as u64)
            .unwrap_or(0),
    );
}

fn render_pipeline_totals(out: &mut Encoder, snapshot: &MetricsSnapshot) {
    out.sample(&f::BYTES_DOWNLOADED, &[], snapshot.bytes_downloaded);
    out.sample(&f::BYTES_DECODED, &[], snapshot.bytes_decoded);
    out.sample(&f::BYTES_COMMITTED, &[], snapshot.bytes_committed);
    out.sample(&f::SEGMENTS_DOWNLOADED, &[], snapshot.segments_downloaded);
    out.sample(&f::SEGMENTS_DECODED, &[], snapshot.segments_decoded);
    out.sample(&f::SEGMENTS_COMMITTED, &[], snapshot.segments_committed);
    out.sample(&f::SEGMENTS_RETRIED, &[], snapshot.segments_retried);
    out.sample(
        &f::SEGMENTS_FAILED_PERMANENT,
        &[],
        snapshot.segments_failed_permanent,
    );
    out.sample(
        &f::PARKED_INFRASTRUCTURE_WORK,
        &[],
        snapshot.parked_infrastructure_work as u64,
    );
    out.sample(
        &f::GENERATION_RECOVERY_REQUEUES,
        &[],
        snapshot.nntp_generation_recovery_requeues,
    );
    out.sample(
        &f::DOWNLOAD_DISPATCH_STALL_RECOVERIES,
        &[("action", "kick")],
        snapshot.download_dispatch_stall_kicks,
    );
    out.sample(
        &f::DOWNLOAD_DISPATCH_STALL_RECOVERIES,
        &[("action", "release")],
        snapshot.download_dispatch_stall_releases,
    );

    for (kind, value) in [
        (
            "article_not_found",
            snapshot.download_failures_article_not_found,
        ),
        (
            "capacity_unavailable",
            snapshot.download_failures_capacity_unavailable,
        ),
        ("transient", snapshot.download_failures_transient),
        ("auth", snapshot.download_failures_auth),
        ("permanent", snapshot.download_failures_permanent),
    ] {
        out.sample(&f::DOWNLOAD_FAILURES, &[("kind", kind)], value);
    }

    out.sample(&f::ARTICLES_NOT_FOUND, &[], snapshot.articles_not_found);
    out.sample(&f::DECODE_ERRORS, &[], snapshot.decode_errors);
    out.sample(&f::CRC_ERRORS, &[], snapshot.crc_errors);
}

fn render_queues(out: &mut Encoder, snapshot: &MetricsSnapshot) {
    out.sample(
        &f::DOWNLOAD_QUEUE_DEPTH,
        &[],
        snapshot.download_queue_depth as u64,
    );
    out.sample(
        &f::ARTICLES_IN_FLIGHT,
        &[],
        snapshot.articles_in_flight as u64,
    );
    out.sample(&f::ACTIVE_DECODES, &[], snapshot.active_decodes as u64);
    out.sample(&f::DECODE_PENDING, &[], snapshot.decode_pending as u64);
    out.sample(&f::DECODE_PENDING_BYTES, &[], snapshot.decode_pending_bytes);
    out.sample(&f::DECODE_ACTIVE_BYTES, &[], snapshot.decode_active_bytes);
    out.sample(&f::COMMIT_PENDING, &[], snapshot.commit_pending as u64);
    out.sample(
        &f::RECOVERY_QUEUE_DEPTH,
        &[],
        snapshot.recovery_queue_depth as u64,
    );
    out.sample(&f::WRITE_BUFFERED_BYTES, &[], snapshot.write_buffered_bytes);
    out.sample(
        &f::WRITE_BUFFERED_SEGMENTS,
        &[],
        snapshot.write_buffered_segments as u64,
    );
    out.sample(&f::WRITE_PENDING_BYTES, &[], snapshot.write_pending_bytes);
    out.sample(&f::UU_SPOOLED_BYTES, &[], snapshot.uu_spooled_bytes);
    out.sample(
        &f::UU_SPOOLED_SEGMENTS,
        &[],
        snapshot.uu_spooled_segments as u64,
    );
    out.sample(
        &f::DECODE_SOFT_LIMIT,
        &[],
        snapshot.decode_pressure_soft_limit_bytes,
    );
    out.sample(
        &f::DECODE_HARD_LIMIT,
        &[],
        snapshot.decode_pressure_hard_limit_bytes,
    );
    out.sample(
        &f::WRITE_SOFT_LIMIT,
        &[],
        snapshot.write_pressure_soft_limit_bytes,
    );
    out.sample(
        &f::WRITE_HARD_LIMIT,
        &[],
        snapshot.write_pressure_hard_limit_bytes,
    );

    for state in DownloadPressureState::ALL {
        out.sample(
            &f::PRESSURE_STATE,
            &[("state", state.as_str())],
            u8::from(snapshot.download_pressure_state == state),
        );
    }
    for reason in DownloadPressureReason::ALL {
        out.sample(
            &f::PRESSURE_REASON,
            &[("reason", reason.as_str())],
            u8::from(snapshot.download_pressure_reason == reason),
        );
    }
}

// PAR3 recovery telemetry.
//
// Every label set comes from an enum's `ALL`, so a new phase, stage, refusal
// reason or outcome class is a compile error here rather than a series that
// quietly stops being exported. Millisecond fields are divided once, at the
// edge; nothing upstream stores a float.
fn render_par3(out: &mut Encoder, par3: &Par3MetricsSnapshot) {
    const MILLIS_PER_SECOND: f64 = 1000.0;
    let seconds = |millis: u64| millis as f64 / MILLIS_PER_SECOND;

    for reason in Par3AdmissionReason::ALL {
        out.sample(
            &f::PAR3_ADMISSION_REFUSED,
            &[("reason", reason.as_str())],
            par3.admission_refused[reason.index()],
        );
    }
    out.sample(
        &f::PAR3_WAITING_FOR_MEMORY,
        &[],
        par3.waiting_for_memory_active as u64,
    );
    out.sample_f64(
        &f::PAR3_WAITING_FOR_MEMORY_SECONDS,
        &[],
        seconds(par3.waiting_for_memory_ms_total),
    );
    out.sample(&f::PAR3_SPILLS, &[], par3.spills_to_disk_total);
    out.sample(&f::PAR3_RESERVED_BYTES, &[], par3.reserved_bytes);
    out.sample(&f::PAR3_RESERVED_PEAK_BYTES, &[], par3.reserved_peak_bytes);
    out.sample(&f::PAR3_RETAINED_BYTES, &[], par3.retained_bytes);
    out.sample(&f::PAR3_STRIPE_BYTES, &[], par3.effective_stripe_bytes);

    // The category label values are the engine's own stable names, taken in
    // ledger order, so the two arrays and the names cannot drift apart.
    // Each family's samples are emitted together, because the exposition
    // format requires one contiguous group per family.
    for (family, values) in [
        (&f::PAR3_LEDGER_BYTES, &par3.ledger_bytes),
        (&f::PAR3_LEDGER_PEAK_BYTES, &par3.ledger_peak_bytes),
    ] {
        for (index, category) in par3_memory_category_names().into_iter().enumerate() {
            out.sample(family, &[("category", category)], values[index]);
        }
    }
    for (family, value) in [
        (
            &f::PAR3_ENGINE_ADMITTED_STRIPE_BYTES,
            par3.engine_admitted_stripe_bytes,
        ),
        (
            &f::PAR3_ENGINE_ADMITTED_STRIPE_BUFFERS,
            par3.engine_admitted_stripe_buffers,
        ),
        (
            &f::PAR3_ENGINE_ADMITTED_OUTPUT_TILE,
            par3.engine_admitted_output_tile,
        ),
        (
            &f::PAR3_ENGINE_ADMITTED_VERIFY_BATCH,
            par3.engine_admitted_verify_batch,
        ),
        (
            &f::PAR3_ENGINE_ADMITTED_WORKERS,
            par3.engine_admitted_workers,
        ),
        (
            &f::PAR3_ENGINE_ADMITTED_WINDOW_BYTES,
            par3.engine_admitted_window_bytes,
        ),
    ] {
        out.sample(family, &[], value);
    }
    for cause in Par3EngineRefusal::ALL {
        out.sample(
            &f::PAR3_ENGINE_REFUSALS,
            &[("cause", cause.as_str())],
            par3.engine_refusals[cause.index()],
        );
    }
    for width in Par3EngineNarrowing::ALL {
        out.sample(
            &f::PAR3_ENGINE_NARROWED,
            &[("width", width.as_str())],
            par3.engine_narrowed[width.index()],
        );
    }
    out.sample(
        &f::PAR3_ENGINE_REREAD_BYTES,
        &[],
        par3.engine_reread_bytes_total,
    );
    out.sample(
        &f::PAR3_ENGINE_RECONSTRUCTED_BYTES,
        &[],
        par3.engine_reconstructed_bytes_total,
    );
    out.sample(
        &f::PAR3_ENGINE_CACHE_ENTRIES,
        &[],
        par3.engine_cache_entries,
    );
    out.sample(&f::PAR3_ENGINE_CACHE_BYTES, &[], par3.engine_cache_bytes);
    for (family, value) in [
        (
            &f::PAR3_ENGINE_CODEC_TRANSFORM_CALLS,
            par3.engine_codec_transform_calls_total,
        ),
        (
            &f::PAR3_ENGINE_CODEC_BUTTERFLIES,
            par3.engine_codec_butterflies_total,
        ),
        (
            &f::PAR3_ENGINE_CODEC_BUTTERFLIES_SKIPPED,
            par3.engine_codec_butterflies_skipped_total,
        ),
        (
            &f::PAR3_ENGINE_CODEC_MULTIPLY_ACCUMULATES,
            par3.engine_codec_multiply_accumulates_total,
        ),
        (
            &f::PAR3_ENGINE_CODEC_FACTORS_COMPUTED,
            par3.engine_codec_factors_computed_total,
        ),
        (
            &f::PAR3_ENGINE_CODEC_FACTORS_REUSED,
            par3.engine_codec_factors_reused_total,
        ),
    ] {
        out.sample(family, &[], value);
    }

    out.sample(&f::PAR3_PENDING_WORK, &[], par3.pending_work_depth as u64);
    out.sample(&f::PAR3_PENDING_BYTES, &[], par3.pending_work_bytes);
    for (reason, value) in [
        ("slots", par3.dispatch_refused_slots_total),
        ("cpu", par3.dispatch_refused_cpu_total),
    ] {
        out.sample(&f::PAR3_DISPATCH_REFUSED, &[("reason", reason)], value);
    }
    out.sample_f64(
        &f::PAR3_DISPATCH_WAIT_SECONDS,
        &[],
        seconds(par3.dispatch_wait_ms_total),
    );
    out.sample(&f::PAR3_WORKERS_ADMITTED, &[], par3.workers_admitted as u64);
    out.sample(&f::PAR3_IN_FLIGHT, &[], par3.in_flight as u64);

    out.sample(
        &f::PAR3_RECOVERY_WINDOWS,
        &[],
        par3.recovery_windows_admitted_total,
    );
    for (outcome, value) in [
        ("requested", par3.recovery_articles_requested_total),
        ("received", par3.recovery_articles_received_total),
        ("failed", par3.recovery_articles_failed_total),
    ] {
        out.sample(&f::PAR3_RECOVERY_ARTICLES, &[("outcome", outcome)], value);
    }
    out.sample(
        &f::PAR3_RECOVERY_NEEDED_BYTES,
        &[],
        par3.recovery_needed_bytes,
    );
    out.sample(
        &f::PAR3_COHORTS_WITH_DEFICIT,
        &[],
        par3.cohorts_with_deficit as u64,
    );
    for (reason, value) in [
        ("metadata_incomplete", par3.metadata_incomplete_waits_total),
        ("need_data", par3.need_data_waits_total),
    ] {
        out.sample(&f::PAR3_WAITS, &[("reason", reason)], value);
    }

    out.sample(
        &f::PAR3_SOURCE_READ_BYTES,
        &[],
        par3.source_read_bytes_total,
    );
    out.sample(&f::PAR3_SOURCE_READS, &[], par3.source_reads_total);
    out.sample(&f::PAR3_REASSESSMENTS, &[], par3.reassessments_total);
    out.sample(
        &f::PAR3_REASSESSMENTS_ZERO_READ,
        &[],
        par3.reassessments_zero_read_total,
    );
    out.sample(
        &f::PAR3_REVERIFY_GENERATION_CHANGED,
        &[],
        par3.reverify_generation_changed_total,
    );
    out.sample(
        &f::PAR3_VERIFY_SERIAL_FALLBACK,
        &[],
        par3.verify_serial_fallback_total,
    );
    for (event, value) in [
        ("hit", par3.encrypted_reader_cache_hits_total),
        ("eviction", par3.encrypted_reader_cache_evictions_total),
    ] {
        out.sample(&f::PAR3_READER_CACHE, &[("event", event)], value);
    }

    out.sample(&f::PAR3_DONOR_SEARCHES, &[], par3.donor_searches_total);
    out.sample(
        &f::PAR3_DONOR_SEARCH_EXHAUSTED,
        &[],
        par3.donor_search_exhausted_total,
    );
    out.sample(&f::PAR3_DONOR_READ_BYTES, &[], par3.donor_read_bytes_total);
    out.sample(&f::PAR3_DONOR_TIME_CAP, &[], par3.donor_time_cap_hits_total);

    for stage in Par3Stage::ALL {
        out.sample(
            &f::PAR3_STAGE_CALLS,
            &[("stage", stage.as_str())],
            par3.stage_calls[stage.index()],
        );
    }
    for stage in Par3Stage::ALL {
        out.sample_f64(
            &f::PAR3_STAGE_SECONDS,
            &[("stage", stage.as_str())],
            seconds(par3.stage_ms[stage.index()]),
        );
    }
    out.sample(&f::PAR3_FILE_SYNC_CALLS, &[], par3.file_sync_calls_total);
    out.sample_f64(
        &f::PAR3_FILE_SYNC_SECONDS,
        &[],
        seconds(par3.file_sync_ms_total),
    );

    out.sample(&f::PAR3_REPAIRS_STARTED, &[], par3.repairs_started_total);
    for class in Par3OutcomeClass::ALL {
        out.sample(
            &f::PAR3_OUTCOMES,
            &[("class", class.as_str())],
            par3.outcomes[class.index()],
        );
    }
    out.sample(
        &f::PAR3_REPAIR_COHORTS,
        &[],
        par3.repair_cohorts_processed_total,
    );
    out.sample(
        &f::PAR3_REPAIR_BYTES,
        &[],
        par3.repair_bytes_reconstructed_total,
    );
    out.sample(&f::PAR3_REPAIR_CANCELLED, &[], par3.repair_cancelled_total);
    out.sample(&f::PAR3_READBACK_WINDOWS, &[], par3.readback_windows_total);
    out.sample(&f::PAR3_READBACK_BYTES, &[], par3.readback_bytes_total);
    out.sample(
        &f::PAR3_READBACK_MISMATCH,
        &[],
        par3.readback_mismatch_total,
    );

    for (outcome, value) in [
        ("authenticated", par3.packets_authenticated_total),
        ("rejected", par3.packets_rejected_total),
    ] {
        out.sample(&f::PAR3_PACKETS, &[("outcome", outcome)], value);
    }
    out.sample(
        &f::PAR3_CARRIER_RANGES_UNAVAILABLE,
        &[],
        par3.carrier_ranges_unavailable_total,
    );
    out.sample(
        &f::PAR3_CARRIER_DAMAGED_BYTES,
        &[],
        par3.carrier_damaged_bytes_total,
    );

    // The slot label is the array position, which is stable for the life of the
    // process; the job id says who currently owns that position. Each family
    // gets its own pass over the slots, because the exposition format wants a
    // family's samples together rather than a slot's.
    let slot_label = |index: usize| SLOT_LABELS[index.min(SLOT_LABELS.len() - 1)];
    for (index, slot) in par3.slots.iter().enumerate() {
        for phase in Par3Phase::ALL {
            out.sample(
                &f::PAR3_SLOT_PHASE,
                &[("slot", slot_label(index)), ("phase", phase.as_str())],
                u8::from(slot.phase == phase),
            );
        }
    }
    for (index, slot) in par3.slots.iter().enumerate() {
        out.sample(
            &f::PAR3_SLOT_JOB,
            &[("slot", slot_label(index))],
            slot.job_id,
        );
    }
    for (index, slot) in par3.slots.iter().enumerate() {
        out.sample_f64(
            &f::PAR3_SLOT_PHASE_SECONDS,
            &[("slot", slot_label(index))],
            seconds(slot.phase_age_ms),
        );
    }
    for (index, slot) in par3.slots.iter().enumerate() {
        out.sample_f64(
            &f::PAR3_SLOT_STALL_SECONDS,
            &[("slot", slot_label(index))],
            seconds(slot.current_stall_ms),
        );
    }
    out.sample(&f::PAR3_STALLS, &[], par3.stalls_total);
    out.sample_f64(&f::PAR3_STALL_SECONDS, &[], seconds(par3.stall_duration_ms));
    out.sample_f64(
        &f::PAR3_CURRENT_STALL_SECONDS,
        &[],
        seconds(par3.current_stall_ms),
    );
    out.sample_f64(
        &f::PAR3_STALL_THRESHOLD_SECONDS,
        &[],
        seconds(PAR3_STALL_THRESHOLD_MS),
    );
}

fn render_lanes(out: &mut Encoder, snapshot: &MetricsSnapshot) {
    for (mode, value) in [
        ("sequential", snapshot.download_lanes_sequential_active),
        ("pipeline_depth2", snapshot.download_lanes_depth2_active),
        ("pipeline_depth4", snapshot.download_lanes_depth4_active),
        ("pipeline_depth8", snapshot.download_lanes_depth8_active),
    ] {
        out.sample(&f::LANES_ACTIVE_BY_MODE, &[("mode", mode)], value);
    }
    for (state, value) in [
        ("idle", snapshot.download_lanes_idle_active),
        (
            "awaiting_work",
            snapshot.download_lanes_awaiting_work_active,
        ),
        (
            "binding_server",
            snapshot.download_lanes_binding_server_active,
        ),
        ("acquired", snapshot.download_lanes_acquired_active),
        ("issuing", snapshot.download_lanes_issuing_active),
        ("draining", snapshot.download_lanes_draining_active),
        (
            "yield_after_batch",
            snapshot.download_lanes_yield_after_batch_active,
        ),
        ("parking", snapshot.download_lanes_parking_active),
        ("recovering", snapshot.download_lanes_recovering_active),
    ] {
        out.sample(&f::LANE_STATES_ACTIVE, &[("state", state)], value);
    }
    out.sample(&f::LANES_ACTIVE_TOTAL, &[], snapshot.download_lanes_active);
    out.sample(&f::LANES, &[], snapshot.download_lanes_active);
    out.sample(
        &f::LANE_INFLIGHT_BYTES,
        &[],
        snapshot.download_lane_inflight_bytes,
    );
    out.sample(
        &f::DOWNLOAD_JOBS_ELIGIBLE,
        &[],
        snapshot.download_jobs_eligible,
    );
    out.sample(&f::DOWNLOAD_JOBS_HOT, &[], snapshot.download_jobs_hot);

    for (reason, value) in [
        ("no_work", snapshot.download_lane_parks_no_work_total),
        ("pressure", snapshot.download_lane_parks_pressure_total),
        (
            "probe_yield",
            snapshot.download_lane_parks_probe_yield_total,
        ),
        ("error", snapshot.download_lane_parks_error_total),
    ] {
        out.sample(&f::LANE_PARKS, &[("reason", reason)], value);
    }

    out.sample(
        &f::LANE_LEASE_ITEMS,
        &[],
        snapshot.download_lane_lease_items_total,
    );
    for (result, value) in [
        ("granted", snapshot.download_lane_refill_granted_total),
        ("parked", snapshot.download_lane_refill_parked_total),
        ("deferred", snapshot.download_lane_refill_deferred_total),
        ("saturated", snapshot.download_lane_refill_saturated_total),
    ] {
        out.sample(&f::LANE_REFILLS, &[("result", result)], value);
    }
    for (event, value) in [
        ("held", snapshot.download_lane_room_held_total),
        ("woken", snapshot.download_lane_room_woken_total),
    ] {
        out.sample(&f::LANE_ROOM_WAITS, &[("event", event)], value);
    }
    for (kind, value) in [
        ("hot", snapshot.download_scheduler_handouts_total_hot),
        ("spill", snapshot.download_scheduler_handouts_total_spill),
        ("probe", snapshot.download_scheduler_handouts_total_probe),
    ] {
        out.sample(&f::SCHEDULER_HANDOUTS, &[("kind", kind)], value);
    }
    out.sample(
        &f::SCHEDULER_IDLE_WITH_SERVABLE,
        &[],
        snapshot.download_scheduler_idle_with_servable_total,
    );
    out.sample(
        &f::SCHEDULER_SCAN_ITEMS_SKIPPED,
        &[],
        snapshot.download_scheduler_scan_items_skipped_total,
    );
    out.sample(
        &f::SCHEDULER_SCAN_NO_MATCH,
        &[],
        snapshot.download_scheduler_scan_no_match_total,
    );
    for clause in SchedulerBlockClause::ALL {
        out.sample(
            &f::SCHEDULER_HOT_BLOCKED,
            &[("clause", clause.as_str())],
            snapshot.download_scheduler_hot_blocked_total[clause.index()],
        );
    }

    for (event, value) in [
        (
            "trial_success",
            snapshot.download_pipeline_trial_success_total,
        ),
        (
            "trial_failure",
            snapshot.download_pipeline_trial_failure_total,
        ),
        ("proof_pass", snapshot.download_pipeline_proof_pass_total),
        ("cooldown", snapshot.download_pipeline_cooldown_total),
    ] {
        out.sample(&f::BODY_PROOF_EVENTS, &[("event", event)], value);
    }
    out.sample(
        &f::BODY_REPLAY_ITEMS,
        &[],
        snapshot.download_pipeline_replay_items_total,
    );
}

fn render_stalls_and_workers(out: &mut Encoder, snapshot: &MetricsSnapshot) {
    out.sample(
        &f::PRESSURE_STALLS,
        &[],
        snapshot.download_pressure_stalls_total,
    );
    out.sample(
        &f::RESTART_DURABLE_LEAD_BLOCKED,
        &[],
        snapshot.download_restart_durable_lead_blocked_total,
    );
    let stall_seconds = snapshot.download_pressure_stall_duration_ms as f64 / 1000.0;
    out.sample_f64(&f::PRESSURE_STALL_DURATION, &[], stall_seconds);
    out.sample_f64(&f::PRESSURE_STALL_SECONDS, &[], stall_seconds);
    out.sample_f64(
        &f::PRESSURE_CURRENT_STALL,
        &[],
        snapshot.download_pressure_current_stall_ms as f64 / 1000.0,
    );
    out.sample(
        &f::DIRECT_WRITE_EVICTIONS,
        &[],
        snapshot.direct_write_evictions,
    );

    out.sample(
        &f::DEOBFUSCATED_MEMBERS,
        &[],
        snapshot.deobfuscated_members_renamed,
    );

    out.sample(&f::VERIFY_ACTIVE, &[], snapshot.verify_active);
    out.sample(&f::REPAIR_ACTIVE, &[], snapshot.repair_active);
    out.sample(&f::EXTRACT_ACTIVE, &[], snapshot.extract_active);
}

fn render_rates(out: &mut Encoder, snapshot: &MetricsSnapshot) {
    out.sample(
        &f::CURRENT_DOWNLOAD_SPEED,
        &[],
        snapshot.current_download_speed,
    );
    out.sample_f64(&f::ARTICLES_PER_SECOND, &[], snapshot.articles_per_sec);
    out.sample_f64(&f::DECODE_RATE_MIB, &[], snapshot.decode_rate_mbps);
    out.sample_f64(
        &f::DECODE_RATE_BYTES,
        &[],
        snapshot.decode_rate_mbps * BYTES_PER_MEBIBYTE,
    );
}

fn render_jobs(out: &mut Encoder, jobs: &[JobInfo], mode: PerJobSeries) {
    for job in jobs {
        if !job_is_exported(&job.status, mode) {
            continue;
        }
        let job_id = job.job_id.0.to_string();
        let id: &[(&str, &str)] = &[("job_id", job_id.as_str())];

        out.sample(
            &f::JOB_INFO,
            &[
                ("job_id", job_id.as_str()),
                ("job_name", job.name.as_str()),
                ("category", job.category.as_deref().unwrap_or("")),
                (
                    "has_password",
                    if job.password.is_some() {
                        "true"
                    } else {
                        "false"
                    },
                ),
            ],
            1,
        );
        // Only the active status, not a zero for each of the other thirteen:
        // a job's status series would otherwise be 14x the job count, and the
        // aggregate mix is already on `weaver_pipeline_jobs`.
        out.sample(
            &f::JOB_STATUS,
            &[
                ("job_id", job_id.as_str()),
                ("status", job_status_label(&job.status)),
            ],
            1,
        );
        // The byte gauges on the ratio's base while the download runs: what
        // it is out to bring, and what of that is done, so downloaded over
        // total is the ratio.
        let (total, downloaded) = if job.wanted_bytes > 0 {
            (
                job.wanted_bytes,
                job.wanted_bytes - job.remaining_bytes.min(job.wanted_bytes),
            )
        } else {
            (job.total_bytes, job.downloaded_bytes)
        };
        out.sample_f64(&f::JOB_PROGRESS_RATIO, id, job.progress);
        out.sample(&f::JOB_TOTAL_BYTES, id, total);
        out.sample(&f::JOB_DOWNLOADED_BYTES, id, downloaded);
        out.sample(
            &f::JOB_OPTIONAL_RECOVERY_BYTES,
            id,
            job.optional_recovery_bytes,
        );
        out.sample(
            &f::JOB_OPTIONAL_RECOVERY_DOWNLOADED_BYTES,
            id,
            job.optional_recovery_downloaded_bytes,
        );
        out.sample(&f::JOB_FAILED_BYTES, id, job.failed_bytes);
        out.sample(&f::JOB_HEALTH_PER_MILLE, id, job.health);
        out.sample_f64(
            &f::JOB_CREATED_AT_SECONDS,
            id,
            job.created_at_epoch_ms / 1000.0,
        );
    }
}

fn render_servers(out: &mut Encoder, server_health: &[ServerHealthInfo], runtime_generation: u64) {
    for srv in server_health {
        let port = srv.port.to_string();
        let priority = srv.priority.to_string();
        let id: &[(&str, &str)] = &[
            ("server_id", srv.server_id.as_str()),
            ("server", srv.label.as_str()),
        ];

        out.sample(
            &f::SERVER_INFO,
            &[
                ("server_id", srv.server_id.as_str()),
                ("server", srv.label.as_str()),
                ("host", srv.host.as_str()),
                ("port", port.as_str()),
                ("tls", bool_label(srv.tls)),
                ("priority", priority.as_str()),
                ("backfill", bool_label(srv.backfill)),
            ],
            1,
        );
        for state in ServerStateKind::ALL {
            out.sample(
                &f::SERVER_STATE,
                &[
                    ("server_id", srv.server_id.as_str()),
                    ("server", srv.label.as_str()),
                    ("state", state.as_str()),
                ],
                u8::from(srv.state == state),
            );
        }
        for reason in ServerStateReason::ALL {
            out.sample(
                &f::SERVER_STATE_REASON,
                &[
                    ("server_id", srv.server_id.as_str()),
                    ("server", srv.label.as_str()),
                    ("reason", reason.as_str()),
                ],
                u8::from(srv.state_reason == reason),
            );
        }
        out.sample_f64(
            &f::SERVER_STATE_UNTIL_SECONDS,
            id,
            srv.state_until_epoch_seconds,
        );
        out.sample(&f::SERVER_DISABLED_TOTAL, id, srv.disable_count);
        out.sample(&f::SERVER_SUCCESS_TOTAL, id, srv.success_count);
        out.sample(&f::SERVER_FAILURE_TOTAL, id, srv.failure_count);
        out.sample(
            &f::SERVER_CONSECUTIVE_FAILURES,
            id,
            srv.consecutive_failures,
        );
        out.sample_f64(&f::SERVER_LATENCY_MS, id, srv.latency_ms);
        out.sample_f64(&f::SERVER_LATENCY_SECONDS, id, srv.latency_ms / 1000.0);
        out.sample(
            &f::SERVER_CONNECTIONS_AVAILABLE,
            id,
            srv.connections_available,
        );
        out.sample(&f::SERVER_CONNECTIONS_ACTIVE, id, srv.connections_active);
        for (phase, count) in [
            ("physical", srv.sockets.physical),
            ("dialing", srv.sockets.dialing),
            ("owned_idle", srv.sockets.owned_idle),
            ("closing", srv.sockets.closing),
        ] {
            out.sample(
                &f::SERVER_SOCKETS,
                &[
                    ("server_id", srv.server_id.as_str()),
                    ("server", srv.label.as_str()),
                    ("phase", phase),
                ],
                count,
            );
        }
        out.sample(
            &f::SERVER_LOCAL_ADMISSION_DENIALS,
            id,
            srv.sockets.local_denials,
        );
        out.sample(
            &f::SERVER_PROVIDER_REFUSALS,
            id,
            srv.sockets.provider_refusals,
        );
        out.sample(&f::SERVER_RECOVERY_EPOCH, id, srv.recovery.epoch);
        out.sample(
            &f::SERVER_RECOVERY_PROBE,
            id,
            u8::from(srv.recovery.probe_id.is_some()),
        );
        out.sample_f64(
            &f::SERVER_RECOVERY_WAIT_SECONDS,
            id,
            srv.recovery.remaining.unwrap_or_default().as_secs_f64(),
        );
        out.sample(&f::SERVER_CONNECTIONS_MAX, id, srv.connections_max);
        out.sample(
            &f::SERVER_CONNECTIONS_CONFIGURED,
            id,
            srv.connections_configured,
        );
        out.sample(
            &f::SERVER_CAPACITY_PENALTY_MS,
            id,
            srv.capacity_penalty_until_epoch_ms,
        );
        out.sample_f64(
            &f::SERVER_CAPACITY_PENALTY_SECONDS,
            id,
            srv.capacity_penalty_until_epoch_ms as f64 / 1000.0,
        );
        out.sample(&f::SERVER_PREMATURE_DEATHS, id, srv.premature_deaths);
        render_server_address_plan(out, srv);
    }

    out.sample(&f::NNTP_RUNTIME_GENERATION, &[], runtime_generation);
}

fn render_server_address_plan(out: &mut Encoder, srv: &ServerHealthInfo) {
    let plan = &srv.address_plan;
    for address in &plan.addresses {
        let address_label = address.address.ip().to_string();
        let labels = [
            ("server_id", srv.server_id.as_str()),
            ("server", srv.label.as_str()),
            ("address", address_label.as_str()),
        ];
        out.sample(
            &f::SERVER_ADDRESS_INFO,
            &labels,
            u8::from(plan.pinned == Some(address.address)),
        );
        if let Some(connect_time) = address.connect_time {
            out.sample_f64(
                &f::SERVER_ADDRESS_CONNECT_SECONDS,
                &labels,
                connect_time.as_secs_f64(),
            );
        }
    }
    for (outcome, count) in [("won", plan.races_won), ("failed", plan.races_failed)] {
        out.sample(
            &f::SERVER_ADDRESS_RACES,
            &[
                ("server_id", srv.server_id.as_str()),
                ("server", srv.label.as_str()),
                ("outcome", outcome),
            ],
            count,
        );
    }
    for (reason, count) in &plan.repins {
        out.sample(
            &f::SERVER_ADDRESS_REPINS,
            &[
                ("server_id", srv.server_id.as_str()),
                ("server", srv.label.as_str()),
                ("reason", reason.as_str()),
            ],
            *count,
        );
    }
}

fn render_server_transfers(
    out: &mut Encoder,
    server_transfers: &[weaver_nntp::transfer::ServerTransferSnapshot],
    server_health: &[ServerHealthInfo],
) {
    // `server_id` is the durable key the transfer registry uses; `server` is
    // the host:port label the health metrics have always carried. Emitting both
    // lets a dashboard join the two families without a translation table.
    let labels_by_id: HashMap<&str, &str> = server_health
        .iter()
        .map(|srv| (srv.server_id.as_str(), srv.label.as_str()))
        .collect();

    for transfer in server_transfers {
        let server_id = transfer.stable_server_id.0.to_string();
        // A server the pool does not run has no `server` label to give and
        // nothing moving to report: its series are left out, not sent with
        // an empty label.
        let Some(&label) = labels_by_id.get(server_id.as_str()) else {
            continue;
        };
        let id: &[(&str, &str)] = &[("server_id", server_id.as_str()), ("server", label)];

        out.sample(
            &f::SERVER_DOWNLOAD_LIFETIME_BYTES,
            id,
            transfer.lifetime_body_bytes,
        );
        out.sample(&f::SERVER_DOWNLOAD_BYTES, id, transfer.lifetime_body_bytes);
        out.sample(
            &f::SERVER_DOWNLOAD_RATE_LIMIT,
            id,
            transfer.rate_bytes_per_sec,
        );
        out.sample_f64(
            &f::SERVER_DOWNLOAD_THROTTLE_SECONDS,
            id,
            transfer.throttle_wait.as_secs_f64(),
        );
        out.sample(
            &f::SERVER_QUOTA_ENABLED,
            id,
            u64::from(transfer.quota_enabled),
        );
        out.sample(
            &f::SERVER_QUOTA_LIMIT_BYTES,
            id,
            if transfer.quota_enabled {
                transfer.quota_limit_bytes
            } else {
                0
            },
        );
        out.sample(&f::SERVER_QUOTA_USED_BYTES, id, transfer.quota_used_bytes);
        out.sample(
            &f::SERVER_QUOTA_RESERVED_BYTES,
            id,
            transfer.quota_reserved_bytes,
        );
        out.sample(
            &f::SERVER_QUOTA_REMAINING_BYTES,
            id,
            if transfer.quota_enabled {
                transfer.quota_remaining_bytes
            } else {
                0
            },
        );
        out.sample(
            &f::SERVER_QUOTA_BLOCKED,
            id,
            u64::from(transfer.quota_blocked),
        );
    }
}

// Each egress's download quota, keyed by egress id.
fn render_egress_quotas(
    out: &mut Encoder,
    egress_transfers: &[weaver_nntp::transfer::ServerTransferSnapshot],
) {
    for transfer in egress_transfers {
        let egress_id = transfer.stable_server_id.0.to_string();
        let id: &[(&str, &str)] = &[("egress_id", egress_id.as_str())];
        out.sample(
            &f::EGRESS_QUOTA_ENABLED,
            id,
            u64::from(transfer.quota_enabled),
        );
        out.sample(
            &f::EGRESS_QUOTA_LIMIT_BYTES,
            id,
            if transfer.quota_enabled {
                transfer.quota_limit_bytes
            } else {
                0
            },
        );
        out.sample(&f::EGRESS_QUOTA_USED_BYTES, id, transfer.quota_used_bytes);
        out.sample(
            &f::EGRESS_QUOTA_RESERVED_BYTES,
            id,
            transfer.quota_reserved_bytes,
        );
        out.sample(
            &f::EGRESS_QUOTA_REMAINING_BYTES,
            id,
            if transfer.quota_enabled {
                transfer.quota_remaining_bytes
            } else {
                0
            },
        );
        out.sample(
            &f::EGRESS_QUOTA_BLOCKED,
            id,
            u64::from(transfer.quota_blocked),
        );
    }
}

// Per-server article outcomes and latency.
//
// The collector keys by durable `stable_server_id`; the `server` host:port
// label is looked up from the health list so the two per-server families join
// without a translation table, exactly as the transfer metrics do.
fn render_server_articles(
    out: &mut Encoder,
    server_metrics: &[ServerMetricsSnapshot],
    server_health: &[ServerHealthInfo],
) {
    let labels_by_id: HashMap<&str, &str> = server_health
        .iter()
        .map(|srv| (srv.server_id.as_str(), srv.label.as_str()))
        .collect();

    for server in server_metrics {
        let server_id = server.stable_server_id.to_string();
        // As for transfers: only the servers the pool runs.
        let Some(&label) = labels_by_id.get(server_id.as_str()) else {
            continue;
        };
        let id: &[(&str, &str)] = &[("server_id", server_id.as_str()), ("server", label)];

        for attempt in &server.attempts {
            out.sample(
                &f::SERVER_ARTICLE_ATTEMPTS,
                &[
                    ("server_id", server_id.as_str()),
                    ("server", label),
                    ("outcome", attempt.outcome.as_str()),
                    ("recovery", bool_label(attempt.recovery)),
                ],
                attempt.count,
            );
        }
        render_histogram(out, &f::SERVER_ARTICLE_LATENCY, id, &server.article_latency);
    }
}

fn render_job_lifecycle(out: &mut Encoder, lifecycle: &JobLifecycleMetricsSnapshot) {
    for submission in &lifecycle.submitted {
        out.sample(
            &f::JOBS_SUBMITTED,
            &[
                ("origin", submission.origin.as_str()),
                ("category", submission.category.as_str()),
            ],
            submission.count,
        );
    }
    for finish in &lifecycle.finished {
        out.sample(
            &f::JOBS_FINISHED,
            &[
                ("result", finish.result.as_str()),
                ("category", finish.category.as_str()),
            ],
            finish.count,
        );
    }
    for (result, histogram) in &lifecycle.job_duration {
        render_histogram(
            out,
            &f::JOB_DURATION,
            &[("result", result.as_str())],
            histogram,
        );
    }
    for (stage, histogram) in &lifecycle.stage_duration {
        render_histogram(
            out,
            &f::JOB_STAGE_DURATION,
            &[("stage", stage.as_str())],
            histogram,
        );
    }
    for &(result, count) in &lifecycle.verifications {
        out.sample(&f::VERIFICATIONS, &[("result", result.as_str())], count);
    }
    for &(result, count) in &lifecycle.repairs {
        out.sample(&f::REPAIRS, &[("result", result.as_str())], count);
    }
    out.sample(
        &f::REPAIR_SLICES_REPAIRED,
        &[],
        lifecycle.repair_slices_repaired_total,
    );
    for &(result, count) in &lifecycle.extractions {
        out.sample(&f::EXTRACTIONS, &[("result", result.as_str())], count);
    }
    out.sample(&f::FILES_MISSING, &[], lifecycle.files_missing_total);
    out.sample(&f::MISSING_SEGMENTS, &[], lifecycle.missing_segments_total);
    for (category, bytes) in &lifecycle.bytes_by_category {
        out.sample(
            &f::BYTES_BY_CATEGORY,
            &[("category", category.as_str())],
            *bytes,
        );
    }
}

fn render_pipeline_histograms(out: &mut Encoder, histograms: &PipelineHistogramsSnapshot) {
    render_histogram(out, &f::TURN_DURATION, &[], &histograms.turn_duration);
    // These two stay absent until their stage has actually been timed: an
    // all-zero histogram would read as "measured, nothing happened" rather than
    // "not measured".
    if let Some(histogram) = &histograms.decode_task_duration {
        render_histogram(out, &f::DECODE_TASK_DURATION, &[], histogram);
    }
    if let Some(histogram) = &histograms.extract_member_duration {
        render_histogram(out, &f::EXTRACT_MEMBER_DURATION, &[], histogram);
    }
}

fn render_db_runtime(out: &mut Encoder, db: &DbRuntimeMetricsSnapshot) {
    out.sample(&f::DB_RUNTIME_INFO, &[("engine", db.engine.as_str())], 1);
    out.sample(&f::DB_RUNTIME_CONCURRENCY, &[], db.concurrency);
    out.sample(&f::DB_RUNTIME_IN_FLIGHT, &[], db.in_flight);
    out.sample(
        &f::DB_RUNTIME_BLOCKED_SUBMISSIONS,
        &[],
        db.blocked_submissions_total,
    );
    render_histogram(
        out,
        &f::DB_OP_DURATION,
        &[("engine", db.engine.as_str())],
        &db.op_duration,
    );
}

fn render_wal_checkpoint(out: &mut Encoder, wal: &WalCheckpointMetricsSnapshot) {
    out.sample(&f::DB_WAL_CHECKPOINT_PASSES, &[], wal.passes);
    out.sample(
        &f::DB_WAL_CHECKPOINT_PASSES_INCOMPLETE,
        &[],
        wal.passes_left_behind,
    );
    out.sample(&f::DB_WAL_CHECKPOINT_BUSY, &[], wal.busy_passes);
    out.sample(&f::DB_WAL_RESTARTS, &[], wal.restarts);
    render_histogram(out, &f::DB_WAL_CHECKPOINT_DURATION, &[], &wal.duration);
    out.sample(&f::DB_WAL_LOG_FRAMES, &[], wal.log_frames);
    out.sample(&f::DB_WAL_CHECKPOINTED_FRAMES, &[], wal.checkpointed_frames);
    out.sample(&f::DB_WAL_CHECKPOINT_COPIED_FRAMES, &[], wal.copied_frames);
    out.sample(&f::DB_WAL_BYTES, &[], wal.wal_bytes);
    render_histogram(out, &f::DB_STATEMENT_DURATION, &[], &wal.statement_duration);
}

// Standard `process_*` collector series.
//
// Every field is optional and an absent one is omitted rather than zeroed:
// "this platform cannot report RSS" and "this process uses no memory" must not
// look the same on a dashboard.
fn render_process(out: &mut Encoder, process: &ProcessMetricsSnapshot, exporter_start: f64) {
    if let Some(cpu_seconds) = process.cpu_seconds_total {
        out.sample_f64(&f::PROCESS_CPU_SECONDS, &[], cpu_seconds);
    }
    if let Some(bytes) = process.resident_memory_bytes {
        out.sample(&f::PROCESS_RESIDENT_MEMORY, &[], bytes);
    }
    if let Some(bytes) = process.virtual_memory_bytes {
        out.sample(&f::PROCESS_VIRTUAL_MEMORY, &[], bytes);
    }
    if let Some(open_fds) = process.open_fds {
        out.sample(&f::PROCESS_OPEN_FDS, &[], open_fds);
    }
    if let Some(max_fds) = process.max_fds {
        out.sample(&f::PROCESS_MAX_FDS, &[], max_fds);
    }
    if let Some(threads) = process.threads {
        out.sample(&f::PROCESS_THREADS, &[], threads);
    }
    // The platform's own answer is the true process start; the exporter's
    // construction time is a close upper bound and better than no series.
    out.sample_f64(
        &f::PROCESS_START_TIME_SECONDS,
        &[],
        process.start_time_seconds.unwrap_or(exporter_start),
    );
}

fn render_disk_space(out: &mut Encoder, disk_space: &[DiskSpaceSnapshot]) {
    for disk in disk_space {
        let labels: &[(&str, &str)] = &[("role", disk.role.as_str()), ("path", disk.path.as_str())];
        out.sample(&f::DISK_TOTAL_BYTES, labels, disk.total_bytes);
        out.sample(&f::DISK_AVAILABLE_BYTES, labels, disk.available_bytes);
    }
}

fn render_holds(out: &mut Encoder, holds: &HoldsMetricsSnapshot) {
    out.sample(&f::HOLDS_RESIDENT_BYTES, &[], holds.resident_bytes);
    out.sample(
        &f::HOLDS_RESIDENT_LIMIT_BYTES,
        &[],
        holds.resident_limit_bytes,
    );
    out.sample(
        &f::HOLDS_RESIDENT_PEAK_BYTES,
        &[],
        holds.resident_peak_bytes,
    );
    out.sample(
        &f::HOLDS_RESIDENT_PAST_LIMIT_BYTES,
        &[],
        holds.resident_past_limit_bytes,
    );
}

fn render_volumes(out: &mut Encoder, volumes: &[VolumeSnapshot]) {
    for volume in volumes {
        let labels: &[(&str, &str)] = &[("volume", volume.label.as_str())];
        out.sample(&f::VOLUME_WRITTEN_BYTES, labels, volume.written_bytes);
        out.sample_f64(
            &f::VOLUME_WRITE_SECONDS,
            labels,
            volume.write_nanos as f64 / 1e9,
        );
        out.sample(&f::VOLUME_WRITE_CALLS, labels, volume.write_calls);
        out.sample(&f::VOLUME_WRITE_SEEKS, labels, volume.write_seeks);
        // Zero is "not measured", which is told by the series being absent.
        if volume.write_rate > 0 {
            out.sample(&f::VOLUME_WRITE_RATE, labels, volume.write_rate);
        }
        out.sample(&f::VOLUME_BUFFERED_BYTES, labels, volume.buffered_bytes);
        out.sample(&f::VOLUME_ARRIVED_BYTES, labels, volume.arrived_bytes);
        out.sample(&f::VOLUME_COUNTED_BYTES, labels, volume.counted_bytes);
        out.sample(&f::VOLUME_CARRIED_BYTES, labels, volume.carried_bytes);
        out.sample(&f::VOLUME_COUNTED_PEAK_BYTES, labels, volume.peak_bytes);
        // Zero is "not sized yet", which is told by the series being absent.
        if volume.buffer_limit_bytes > 0 {
            out.sample(
                &f::VOLUME_BUFFER_LIMIT_BYTES,
                labels,
                volume.buffer_limit_bytes,
            );
            out.sample(
                &f::VOLUME_BUFFER_SOFT_LIMIT_BYTES,
                labels,
                volume.buffer_soft_bytes,
            );
        }
        let writer = &volume.writer;
        out.sample(&f::VOLUME_WRITER_BATCHES, labels, writer.batches);
        out.sample(&f::VOLUME_WRITER_OPERATIONS, labels, writer.operations);
        out.sample(
            &f::VOLUME_WRITER_FAILED_OPERATIONS,
            labels,
            writer.failed_operations,
        );
        out.sample(
            &f::VOLUME_WRITER_ABANDONED_OPERATIONS,
            labels,
            writer.abandoned_operations,
        );
        // One series per kind and site the loop has waited at: a site it
        // never waited at has none.
        for (at, kind) in LOOP_WAIT_KINDS.iter().enumerate() {
            for (from, site) in LOOP_WAIT_SITES.iter().enumerate() {
                let waits = writer.loop_waits_by_site[at][from];
                if waits == 0 {
                    continue;
                }
                let labels: &[(&str, &str)] = &[
                    ("volume", volume.label.as_str()),
                    ("kind", kind),
                    ("site", site),
                ];
                out.sample(&f::VOLUME_LOOP_WAITS, labels, waits);
                out.sample_f64(
                    &f::VOLUME_LOOP_WAIT_SECONDS,
                    labels,
                    writer.loop_wait_nanos_by_site[at][from] as f64 / 1e9,
                );
            }
        }
        out.sample(&f::VOLUME_LOOP_READS, labels, writer.loop_reads);
        out.sample_f64(
            &f::VOLUME_LOOP_READ_SECONDS,
            labels,
            writer.loop_read_nanos as f64 / 1e9,
        );
        out.sample(&f::VOLUME_ASIDE_WAITS, labels, writer.aside_waits);
        out.sample_f64(
            &f::VOLUME_ASIDE_WAIT_SECONDS,
            labels,
            writer.aside_wait_nanos as f64 / 1e9,
        );
        out.sample(&f::VOLUME_WRITER_OPENS, labels, writer.opens);
        out.sample_f64(
            &f::VOLUME_WRITER_OPEN_SECONDS,
            labels,
            writer.open_nanos as f64 / 1e9,
        );
        for (count, seconds, opens, nanos) in [
            (
                &f::VOLUME_WRITER_OPEN_CREATES,
                &f::VOLUME_WRITER_OPEN_CREATE_SECONDS,
                writer.open_creates,
                writer.open_create_nanos,
            ),
            (
                &f::VOLUME_WRITER_OPEN_SPARSE_MARKS,
                &f::VOLUME_WRITER_OPEN_SPARSE_MARK_SECONDS,
                writer.open_marks,
                writer.open_mark_nanos,
            ),
            (
                &f::VOLUME_WRITER_OPEN_LENGTH_SETS,
                &f::VOLUME_WRITER_OPEN_LENGTH_SET_SECONDS,
                writer.open_sizes,
                writer.open_size_nanos,
            ),
        ] {
            out.sample(count, labels, opens);
            out.sample_f64(seconds, labels, nanos as f64 / 1e9);
        }
        out.sample(&f::VOLUME_WRITER_LENGTH_SETS, labels, writer.length_sets);
        out.sample_f64(
            &f::VOLUME_WRITER_LENGTH_SET_SECONDS,
            labels,
            writer.length_set_nanos as f64 / 1e9,
        );
        out.sample(
            &f::VOLUME_WRITER_LENGTH_SETS_SKIPPED,
            labels,
            writer.length_sets_skipped,
        );
        out.sample(&f::VOLUME_WRITER_CLOSES, labels, writer.closes);
        out.sample_f64(
            &f::VOLUME_WRITER_CLOSE_SECONDS,
            labels,
            writer.close_nanos as f64 / 1e9,
        );
        out.sample(&f::VOLUME_WRITER_WRITE_OUTS, labels, writer.write_outs);
        out.sample_f64(
            &f::VOLUME_WRITER_WRITE_OUT_SECONDS,
            labels,
            writer.write_out_nanos as f64 / 1e9,
        );
        out.sample(&f::VOLUME_WRITER_THREADS, labels, writer.threads);
        out.sample(&f::VOLUME_WRITER_WOKEN, labels, writer.woken);
    }
}

// What is being written to each volume now. A volume nothing is written to
// has no figure, which is told by the series being absent.
fn render_volume_throughput(out: &mut Encoder, volumes: &[VolumeSnapshot]) {
    for volume in volumes {
        if volume.throughput > 0 {
            let labels: &[(&str, &str)] = &[("volume", volume.label.as_str())];
            out.sample(&f::VOLUME_WRITE_THROUGHPUT, labels, volume.throughput);
        }
    }
}

fn render_http(out: &mut Encoder, http: &HttpMetricsSnapshot) {
    for request in &http.requests {
        let status = request.status.to_string();
        out.sample(
            &f::HTTP_REQUESTS,
            &[
                ("route", request.route),
                ("method", request.method),
                ("status", status.as_str()),
            ],
            request.count,
        );
    }
    for (route, histogram) in &http.duration {
        render_histogram(
            out,
            &f::HTTP_REQUEST_DURATION,
            &[("route", route)],
            histogram,
        );
    }
}

pub(crate) fn render_post_processing(out: &mut Encoder, metrics: &PostProcessingMetricsSnapshot) {
    out.sample(&f::PP_QUEUE_DEPTH, &[], metrics.queue_depth);
    out.sample(&f::PP_ACTIVE_ATTEMPTS, &[], metrics.active_attempts);
    let results = [
        ("succeeded", metrics.succeeded),
        ("failed", metrics.failed),
        ("skipped", metrics.skipped),
        ("timed_out", metrics.timed_out),
        ("cancelled", metrics.cancelled),
        ("interrupted", metrics.interrupted),
    ];
    for family in [&f::PP_ATTEMPT_RESULTS, &f::PP_ATTEMPTS] {
        for (result, count) in results {
            out.sample(family, &[("result", result)], count);
        }
    }
    out.sample(&f::PP_OUTPUT_TRUNCATIONS_LEGACY, &[], metrics.truncated);
    out.sample(&f::PP_OUTPUT_TRUNCATIONS, &[], metrics.truncated);
}

const fn bool_label(value: bool) -> &'static str {
    if value { "true" } else { "false" }
}

fn observed_download_limiter(
    snapshot: &MetricsSnapshot,
    pipeline_paused: bool,
    download_block: &DownloadBlockState,
    server_health: &[ServerHealthInfo],
) -> &'static str {
    if pipeline_paused || !matches!(download_block.kind, DownloadBlockKind::None) {
        return "gated";
    }
    let required_queue_depth = snapshot
        .download_queue_depth
        .saturating_sub(snapshot.recovery_queue_depth);
    // Parked infrastructure retries are work: they are not in the download
    // queue, because the orchestrator holds them until a server comes back.
    // Without that third term a job whose every segment is parked reports
    // `idle` — "nothing to do" — when the truth is "nowhere to fetch from",
    // which is the exact state the next check exists to name.
    if required_queue_depth == 0
        && snapshot.articles_in_flight == 0
        && snapshot.parked_infrastructure_work == 0
    {
        return "idle";
    }
    // Nothing is on the wire and articles are parked on an NNTP infrastructure
    // retry — no server reachable, DNS gone, the whole pool cooling down.
    // Asked before the pressure and queue questions below because those
    // describe a downloader that is running: answering `pressure_limited` or
    // `dispatch_limited` here would point the operator at the decode/write
    // path or at Weaver's own scheduler, when the problem is upstream of both.
    // It cannot mask an ordinary busy pipeline, which has active downloads.
    if snapshot.parked_infrastructure_work > 0 && snapshot.articles_in_flight == 0 {
        return "infrastructure_unavailable";
    }
    if snapshot.download_pressure_state != DownloadPressureState::Clear {
        return "pressure_limited";
    }
    let decode_backlog_bytes = snapshot
        .decode_pending_bytes
        .saturating_add(snapshot.decode_active_bytes);
    let decode_lagging_backlog =
        decode_backlog_bytes >= (snapshot.decode_pressure_soft_limit_bytes / 2).max(1);
    if decode_lagging_backlog {
        return "decode_lagging";
    }
    if snapshot.decode_pending_bytes > 0 && snapshot.current_download_speed > 0 {
        let decode_bytes_per_second = snapshot.decode_rate_mbps.max(0.0) * BYTES_PER_MEBIBYTE;
        if (snapshot.current_download_speed as f64) > decode_bytes_per_second * 1.2 {
            return "decode_lagging";
        }
    }

    let total_connections = server_health
        .iter()
        .map(|server| server.connections_max)
        .sum::<usize>();
    let available_connections = server_health
        .iter()
        .map(|server| server.connections_available)
        .sum::<usize>();
    if required_queue_depth > 0
        && snapshot.articles_in_flight > 0
        && total_connections > 0
        && available_connections == 0
    {
        return "network_limited";
    }
    if snapshot.articles_in_flight > 0 {
        return "active";
    }
    "dispatch_limited"
}

pub(crate) fn job_status_label(status: &JobStatus) -> &'static str {
    match status {
        JobStatus::AwaitingQueueScripts => "awaiting_queue_scripts",
        JobStatus::Queued => "queued",
        JobStatus::Downloading => "downloading",
        JobStatus::Checking => "checking",
        JobStatus::Verifying => "verifying",
        JobStatus::QueuedRepair => "queued_repair",
        JobStatus::Repairing => "repairing",
        JobStatus::QueuedExtract => "queued_extract",
        JobStatus::Extracting => "extracting",
        // One label for the files' way to where they end, here or on a share.
        JobStatus::Moving | JobStatus::Sending => "moving",
        JobStatus::QueuedPostProcessing => "queued_post_processing",
        JobStatus::PostProcessing => "post_processing",
        JobStatus::Complete => "complete",
        JobStatus::Partial => "partial",
        JobStatus::Failed { .. } => "failed",
        JobStatus::Paused => "paused",
        JobStatus::FetchingMetadata => "fetching_metadata",
        JobStatus::CheckingFiles => "checking_files",
        JobStatus::Seeding => "seeding",
        JobStatus::Stalled => "stalled",
    }
}

// Script runs: slot occupancy, queue backlog, job summaries, retention and
// the per-script families. Every family is rendered whole before the next.
pub(crate) fn render_script_runs(out: &mut Encoder, metrics: &ScriptRunMetricsSnapshot) {
    for &(kind, count) in &metrics.started {
        out.sample(&f::PP_RUNS_STARTED, &[("kind", kind.as_str())], count);
    }
    for &(kind, count) in &metrics.running {
        out.sample(&f::PP_RUNS_RUNNING, &[("kind", kind.as_str())], count);
    }
    for &(kind, count) in &metrics.waiting {
        out.sample(&f::PP_WAITING_FOR_SLOT, &[("kind", kind.as_str())], count);
    }
    for &(kind, count) in &metrics.slot_waits {
        out.sample(&f::PP_SLOT_WAITS, &[("kind", kind.as_str())], count);
    }
    if let Some(limit) = metrics.concurrency_limit {
        out.sample(&f::PP_CONCURRENCY_LIMIT, &[], limit);
    }
    if let Some(running) = metrics.slots_in_use {
        out.sample(&f::PP_SLOTS_IN_USE, &[], running);
    }
    if let Some(waiting) = metrics.slots_waiting {
        out.sample(&f::PP_SLOTS_WAITING, &[], waiting);
    }
    if let Some(backlog) = metrics.queue_event_backlog {
        out.sample(&f::PP_QUEUE_EVENT_BACKLOG, &[], backlog);
    }
    for &(kind, count) in &metrics.refusals {
        out.sample(&f::PP_REFUSALS, &[("kind", kind.as_str())], count);
    }
    for &(summary, count) in &metrics.job_summaries {
        out.sample(
            &f::PP_JOB_SUMMARIES,
            &[("summary", summary.as_str())],
            count,
        );
    }
    out.sample(
        &f::PP_INTERRUPTED_RECOVERED,
        &[],
        metrics.interrupted_recovered,
    );
    for &(action, count) in &metrics.retained {
        out.sample(&f::PP_RETAINED_RUNS, &[("action", action.as_str())], count);
    }

    let scripts = &metrics.scripts;
    for script in scripts {
        for run in &script.runs {
            out.sample(
                &f::PP_SCRIPT_RUNS,
                &[
                    ("script", &script.script),
                    ("kind", run.kind.as_str()),
                    ("adapter", run.adapter.as_str()),
                    ("waited", bool_label(run.waited)),
                    ("status", run.status.as_str()),
                ],
                run.runs,
            );
        }
    }
    for script in scripts {
        for run in &script.durations {
            render_histogram(
                out,
                &f::PP_ATTEMPT_DURATION,
                &[
                    ("script", &script.script),
                    ("kind", run.kind.as_str()),
                    ("waited", bool_label(run.waited)),
                    ("status", run.status.as_str()),
                ],
                &run.duration,
            );
        }
    }
    for script in scripts {
        out.sample(
            &f::PP_SCRIPT_NONZERO_EXITS,
            &[("script", &script.script)],
            script.nonzero_exits,
        );
    }
    for script in scripts {
        if let Some(code) = script.last_exit_code {
            out.sample(
                &f::PP_SCRIPT_LAST_EXIT_CODE,
                &[("script", &script.script)],
                code,
            );
        }
    }
    for script in scripts {
        if let Some(ms) = script.last_duration_ms {
            out.sample_f64(
                &f::PP_SCRIPT_LAST_DURATION,
                &[("script", &script.script)],
                ms as f64 / 1_000.0,
            );
        }
    }
    for script in scripts {
        if let Some(ms) = script.last_finished_epoch_ms {
            out.sample_f64(
                &f::PP_SCRIPT_LAST_RUN_TIMESTAMP,
                &[("script", &script.script)],
                ms as f64 / 1_000.0,
            );
        }
    }
    for script in scripts {
        if let Some(last) = script.last_status {
            for status in RunStatus::ALL {
                out.sample(
                    &f::PP_SCRIPT_LAST_RUN_STATUS,
                    &[("script", &script.script), ("status", status.as_str())],
                    u8::from(status == last),
                );
            }
        }
    }
    for (family, value) in [
        (
            &f::PP_SCRIPT_OUTPUT_BYTES,
            (|s: &ScriptMetrics| s.output_bytes) as fn(&ScriptMetrics) -> u64,
        ),
        (&f::PP_SCRIPT_OUTPUT_STORED_BYTES, |s| s.stored_bytes),
        (&f::PP_SCRIPT_OUTPUT_TRUNCATIONS, |s| s.truncations),
        (&f::PP_SCRIPT_PRUNED_RUNS, |s| s.pruned),
    ] {
        for script in scripts {
            out.sample(family, &[("script", &script.script)], value(script));
        }
    }
}

pub(crate) fn render_schedules(out: &mut Encoder, metrics: &ScheduleMetricsSnapshot) {
    out.sample(&f::SCHEDULE_EVALUATIONS, &[], metrics.evaluations);
    for &(action, class, track, outcome, count) in &metrics.actions {
        out.sample(
            &f::SCHEDULE_ACTIONS,
            &[
                ("action", action.as_str()),
                ("class", class.map_or("", |class| class.protocol().as_str())),
                ("track", track.as_str()),
                ("outcome", outcome.as_str()),
            ],
            count,
        );
    }
    for &(action, count) in &metrics.one_shot_fires {
        out.sample(
            &f::SCHEDULE_ONE_SHOT_FIRES,
            &[("action", action.as_str())],
            count,
        );
    }
    for &(reason, count) in &metrics.replays {
        out.sample(&f::SCHEDULE_REPLAYS, &[("reason", reason.as_str())], count);
    }
    for &(evaluator, count) in &metrics.clock_jumps {
        out.sample(
            &f::SCHEDULE_CLOCK_JUMPS,
            &[("evaluator", evaluator.as_str())],
            count,
        );
    }
    for reason in std::iter::once(None).chain(ScheduleHoldReason::ALL.map(Some)) {
        out.sample(
            &f::SCHEDULE_ADMISSION_HOLD,
            &[("reason", reason.map_or("none", ScheduleHoldReason::as_str))],
            u8::from(metrics.hold == reason),
        );
    }
    for &(action, total, _) in &metrics.rules_by_action {
        out.sample(&f::SCHEDULE_RULES, &[("action", action.as_str())], total);
    }
    for &(action, _, enabled) in &metrics.rules_by_action {
        out.sample(
            &f::SCHEDULE_RULES_ENABLED,
            &[("action", action.as_str())],
            enabled,
        );
    }
    for rule in &metrics.rules {
        out.sample(
            &f::SCHEDULE_RULE_ENABLED,
            &[("rule_id", &rule.id), ("action", rule.action.as_str())],
            u8::from(rule.enabled),
        );
    }
    for rule in &metrics.rules {
        for &(outcome, count) in &rule.fires {
            out.sample(
                &f::SCHEDULE_RULE_FIRES,
                &[("rule_id", &rule.id), ("outcome", outcome.as_str())],
                count,
            );
        }
    }
    for rule in &metrics.rules {
        out.sample_f64(
            &f::SCHEDULE_RULE_LAST_FIRE,
            &[("rule_id", &rule.id)],
            rule.last_fire_epoch_ms
                .map_or(0.0, |ms| ms as f64 / 1_000.0),
        );
    }
    for rule in &metrics.rules {
        for outcome in ActionOutcome::ALL {
            out.sample(
                &f::SCHEDULE_RULE_LAST_OUTCOME,
                &[("rule_id", &rule.id), ("outcome", outcome.as_str())],
                u8::from(rule.last_outcome == Some(outcome)),
            );
        }
    }
}

// One per-leg gauge's value, or `None` to leave the leg's series out.
type LegValue = fn(&LegMetrics) -> Option<f64>;

// A leg of a server the pool does not run is left out: no connection is made
// on it, so its state (`up` until something says otherwise) says nothing.
pub(crate) fn render_network(
    out: &mut Encoder,
    metrics: &NetworkMetricsSnapshot,
    server_health: &[ServerHealthInfo],
) {
    let running: std::collections::HashSet<&str> = server_health
        .iter()
        .map(|srv| srv.server_id.as_str())
        .collect();
    let legs: Vec<(String, String, String, &LegMetrics)> = metrics
        .legs
        .iter()
        .filter(|leg| match leg.consumer {
            Consumer::Server(id) | Consumer::Post(id) => running.contains(id.to_string().as_str()),
            Consumer::Rss(_)
            | Consumer::Outbound
            | Consumer::SignIn
            | Consumer::CrossSeedSearch
            | Consumer::I2pBrowsing
            | Consumer::Torrent(_)
            | Consumer::Share(_)
            | Consumer::ShareDiscovery => true,
        })
        .map(|leg| {
            (
                leg.consumer.key(),
                leg.position.to_string(),
                leg.egress_id.to_string(),
                leg,
            )
        })
        .collect();
    for (consumer, position, egress, leg) in &legs {
        for state in LegStateLabel::ALL {
            out.sample(
                &f::NETWORK_LEG_STATE,
                &[
                    ("consumer", consumer),
                    ("position", position),
                    ("egress_id", egress),
                    ("state", state.as_str()),
                ],
                u8::from(leg.state == state),
            );
        }
    }
    let leg_families: [(&'static MetricFamily, LegValue); 7] = [
        (&f::NETWORK_LEG_STATE_SINCE, |l| {
            Some(l.state_since_epoch_ms as f64 / 1_000.0)
        }),
        (&f::NETWORK_LEG_LIVE, |l| Some(f64::from(u8::from(l.live)))),
        (&f::NETWORK_LEG_TARGET, |l| Some(l.target as f64)),
        (&f::NETWORK_LEG_OPEN, |l| Some(l.open as f64)),
        (&f::NETWORK_LEG_OPENING, |l| Some(l.opening as f64)),
        (&f::NETWORK_LEG_THROUGHPUT, |l| {
            Some(l.bytes_per_second as f64)
        }),
        (&f::NETWORK_LEG_RUNG, |l| l.rung.map(|r| r as f64)),
    ];
    for (family, value) in leg_families {
        for (consumer, position, egress, leg) in &legs {
            if let Some(value) = value(leg) {
                out.sample_f64(
                    family,
                    &[
                        ("consumer", consumer),
                        ("position", position),
                        ("egress_id", egress),
                    ],
                    value,
                );
            }
        }
    }
    for (consumer, position, _, leg) in &legs {
        for (rung, rung_state) in leg.rungs.iter().enumerate() {
            let rung = rung.to_string();
            for state in RungStateLabel::ALL {
                out.sample(
                    &f::NETWORK_RUNG_STATE,
                    &[
                        ("consumer", consumer),
                        ("position", position),
                        ("rung", &rung),
                        ("state", state.as_str()),
                    ],
                    u8::from(*rung_state == state),
                );
            }
        }
    }

    let egresses: Vec<(String, &EgressMetrics)> = metrics
        .egresses
        .iter()
        .map(|egress| (egress.egress_id.to_string(), egress))
        .collect();
    for (id, egress) in &egresses {
        for health in EgressHealthLabel::ALL {
            out.sample(
                &f::NETWORK_EGRESS_HEALTH,
                &[("egress_id", id), ("health", health.as_str())],
                u8::from(egress.health == health),
            );
        }
    }
    for (id, egress) in &egresses {
        out.sample_f64(
            &f::NETWORK_EGRESS_HEALTH_SINCE,
            &[("egress_id", id)],
            egress.health_since_epoch_ms as f64 / 1_000.0,
        );
    }
    for (id, egress) in &egresses {
        out.sample(
            &f::NETWORK_EGRESS_ENABLED,
            &[("egress_id", id)],
            u8::from(egress.enabled),
        );
    }
    for (id, egress) in &egresses {
        for (result, count) in egress.dials {
            out.sample(
                &f::NETWORK_EGRESS_DIALS,
                &[("egress_id", id), ("result", result.as_str())],
                count,
            );
        }
    }
    for (id, egress) in &egresses {
        out.sample(
            &f::NETWORK_EGRESS_COOLDOWNS,
            &[("egress_id", id)],
            egress.cooldowns,
        );
    }
    for (id, egress) in &egresses {
        out.sample(
            &f::EGRESS_UPLOAD_BYTES,
            &[("egress_id", id)],
            egress.upload_bytes,
        );
    }

    let pools: Vec<(String, String, &PoolMetrics)> = metrics
        .pools
        .iter()
        .map(|pool| (pool.pool_id.to_string(), pool.egress_id.to_string(), pool))
        .collect();
    for (pool_id, egress, pool) in &pools {
        let members = &pool.members;
        for (stage, count) in [
            ("total", members.len()),
            ("warmed", members.iter().filter(|m| m.warmed).count()),
            ("blocked", members.iter().filter(|m| m.blocked).count()),
        ] {
            out.sample(
                &f::NETWORK_POOL_MEMBERS,
                &[
                    ("pool_id", pool_id),
                    ("egress_id", egress),
                    ("stage", stage),
                ],
                count,
            );
        }
    }
    for (pool_id, egress, pool) in &pools {
        for (state, count) in [
            ("open", pool.members.iter().map(|m| m.open).sum::<u64>()),
            ("opening", pool.members.iter().map(|m| m.opening).sum()),
        ] {
            out.sample(
                &f::NETWORK_POOL_CONNECTIONS,
                &[
                    ("pool_id", pool_id),
                    ("egress_id", egress),
                    ("state", state),
                ],
                count,
            );
        }
    }
    for (pool_id, egress, pool) in &pools {
        for (result, count) in [("won", pool.races_won), ("failed", pool.races_failed)] {
            out.sample(
                &f::NETWORK_POOL_RACES,
                &[
                    ("pool_id", pool_id),
                    ("egress_id", egress),
                    ("result", result),
                ],
                count,
            );
        }
    }
    for (pool_id, egress, pool) in &pools {
        for member in &pool.members {
            if let Some(seconds) = member.session_handshake_seconds {
                let member_id = member.member_id.to_string();
                out.sample_f64(
                    &f::NETWORK_POOL_MEMBER_HANDSHAKE,
                    &[
                        ("pool_id", pool_id),
                        ("egress_id", egress),
                        ("member_id", &member_id),
                    ],
                    seconds,
                );
            }
        }
    }
    for &(kind, enabled, count) in &metrics.proxies {
        out.sample(
            &f::NETWORK_PROXIES,
            &[
                ("kind", proxy_kind_label(kind)),
                ("enabled", bool_label(enabled)),
            ],
            count,
        );
    }
    // Each tunnel by its egress, its WireGuard proxy, and the proxies beneath
    // it in hop order, empty for one straight on the egress.
    let tunnels: Vec<(String, String, String, &TunnelBytesMetrics)> = metrics
        .tunnels
        .iter()
        .map(|tunnel| {
            let via: Vec<String> = tunnel.via.iter().map(u32::to_string).collect();
            (
                tunnel.egress_id.to_string(),
                tunnel.proxy_id.to_string(),
                via.join(","),
                tunnel,
            )
        })
        .collect();
    for (family, value) in [
        (
            &f::NETWORK_TUNNEL_SOCKET_BYTES,
            (|t: &TunnelBytesMetrics| t.reserved_bytes) as fn(&TunnelBytesMetrics) -> u64,
        ),
        (&f::NETWORK_TUNNEL_SOCKET_LIMIT_BYTES, |t| t.limit_bytes),
    ] {
        for (egress, proxy, via, tunnel) in &tunnels {
            out.sample(
                family,
                &[("egress_id", egress), ("proxy_id", proxy), ("via", via)],
                value(tunnel),
            );
        }
    }
}

// The egress rate limiter's counters, from the same registry the egress
// quota families read.
fn render_egress_transfers(
    out: &mut Encoder,
    egress_transfers: &[weaver_nntp::transfer::ServerTransferSnapshot],
) {
    let ids: Vec<String> = egress_transfers
        .iter()
        .map(|t| t.stable_server_id.0.to_string())
        .collect();
    for (id, transfer) in ids.iter().zip(egress_transfers) {
        out.sample(
            &f::EGRESS_DOWNLOAD_BYTES,
            &[("egress_id", id)],
            transfer.lifetime_body_bytes,
        );
    }
    for (id, transfer) in ids.iter().zip(egress_transfers) {
        out.sample(
            &f::EGRESS_DOWNLOAD_RATE_LIMIT,
            &[("egress_id", id)],
            transfer.rate_bytes_per_sec,
        );
    }
    for (id, transfer) in ids.iter().zip(egress_transfers) {
        out.sample_f64(
            &f::EGRESS_DOWNLOAD_THROTTLE_SECONDS,
            &[("egress_id", id)],
            transfer.throttle_wait.as_secs_f64(),
        );
    }
}

pub(crate) fn render_tunnel(out: &mut Encoder, metrics: &TunnelMetricsSnapshot) {
    for &(kind, result, count) in &metrics.streams {
        out.sample(
            &f::TUNNEL_STREAMS,
            &[("kind", kind.as_str()), ("result", result.as_str())],
            count,
        );
    }
    for &(kind, ok, failed) in &metrics.session_prepares {
        for (result, count) in [("success", ok), ("failed", failed)] {
            out.sample(
                &f::TUNNEL_SESSION_PREPARES,
                &[("kind", kind.as_str()), ("result", result)],
                count,
            );
        }
    }
    for &(kind, count) in &metrics.session_retirements {
        out.sample(
            &f::TUNNEL_SESSION_RETIREMENTS,
            &[("kind", kind.as_str())],
            count,
        );
    }
    for &(resolver, ok, failed) in &metrics.resolutions {
        for (result, count) in [("success", ok), ("failed", failed)] {
            out.sample(
                &f::NETWORK_DNS_RESOLUTIONS,
                &[("resolver", resolver.as_str()), ("result", result)],
                count,
            );
        }
    }
    for &(resolver, outcome, count) in &metrics.cache {
        out.sample(
            &f::NETWORK_DNS_CACHE,
            &[
                ("resolver", resolver.as_str()),
                ("outcome", outcome.as_str()),
            ],
            count,
        );
    }
    for (rung, count) in metrics.rung_cooldowns.iter().enumerate() {
        let rung = rung.to_string();
        out.sample(&f::NETWORK_RUNG_COOLDOWNS, &[("rung", &rung)], *count);
    }
    for (rung, count) in metrics.rung_fallbacks.iter().enumerate() {
        let rung = rung.to_string();
        out.sample(&f::NETWORK_RUNG_FALLBACKS, &[("rung", &rung)], *count);
    }
    out.sample(&f::NETWORK_LEG_REVOCATIONS, &[], metrics.revocations);
    out.sample(
        &f::NETWORK_SOCKET_GIVE_BACKS,
        &[],
        metrics.socket_give_backs,
    );
    out.sample(
        &f::NETWORK_SOCKET_GIVE_BACK_BYTES,
        &[],
        metrics.socket_give_back_bytes,
    );
    out.sample(
        &f::NETWORK_SOCKET_PEERS_DROPPED,
        &[],
        metrics.socket_peers_dropped,
    );
    out.sample(
        &f::NETWORK_SOCKET_IDLE_RETIRED,
        &[],
        metrics.socket_idle_retired,
    );
}

// Listed DNS servers. Both label sets come from the engine's wire and trust
// enums, so every series is present from the first scrape.
pub(crate) fn render_dns(out: &mut Encoder, metrics: &DnsMetricsSnapshot) {
    for &(wire, count) in &metrics.wires {
        out.sample(&f::NETWORK_DNS_ANSWERS, &[("wire", wire.as_str())], count);
    }
    for &(outcome, count) in &metrics.trust {
        out.sample(
            &f::NETWORK_DNS_TRUST,
            &[("outcome", outcome.as_str())],
            count,
        );
    }
    out.sample(&f::NETWORK_DNSSEC_QUERIES, &[], metrics.dnssec_queries);
}

// The proxy browsers reach I2P sites through. Each label set comes from the
// engine's enum, so every series is present from the first scrape.
pub(crate) fn render_i2p_browsing(out: &mut Encoder, metrics: &BrowsingMetricsSnapshot) {
    out.sample(&f::I2P_BROWSING_CONNECTIONS, &[], metrics.open);
    out.sample(&f::I2P_BROWSING_ACCEPTED, &[], metrics.accepted);
    for &(request, count) in &metrics.requests {
        out.sample(
            &f::I2P_BROWSING_REQUESTS,
            &[("kind", request.as_str())],
            count,
        );
    }
    for &(stream, count) in &metrics.streams {
        out.sample(&f::I2P_BROWSING_STREAMS, &[("use", stream.as_str())], count);
    }
    for &(answer, count, waited) in &metrics.answers {
        let labels = [("use", answer.as_str())];
        out.sample(&f::I2P_BROWSING_ANSWERS, &labels, count);
        out.sample(&f::I2P_BROWSING_ANSWER_WAIT, &labels, waited);
    }
    for &(refusal, count) in &metrics.refusals {
        out.sample(
            &f::I2P_BROWSING_REFUSALS,
            &[("reason", refusal.as_str())],
            count,
        );
    }
    for &(way, count) in &metrics.bytes {
        out.sample(
            &f::I2P_BROWSING_BYTES,
            &[("direction", way.as_str())],
            count,
        );
    }
}

// Speed tests. The run counter's label set comes from the kind and status
// enums, so a new variant cannot drop a series without a compile error.
pub(crate) fn render_speed_tests(
    out: &mut Encoder,
    metrics: &weaver_server_core::speed_test::SpeedTestMetricsSnapshot,
) {
    use weaver_server_core::speed_test::{SpeedTestKindLabel, SpeedTestStatus};
    for kind in SpeedTestKindLabel::ALL {
        for status in SpeedTestStatus::FINISHED {
            let Some(index) = status.finished_index() else {
                continue;
            };
            out.sample(
                &f::SPEED_TEST_RUNS,
                &[("kind", kind.as_str()), ("status", status.as_str())],
                metrics.runs[kind.index()][index],
            );
        }
    }
    for ((consumer, kind), bps) in &metrics.last_bps {
        out.sample_f64(
            &f::SPEED_TEST_LAST_BPS,
            &[("consumer", consumer.as_str()), ("kind", kind.as_str())],
            *bps,
        );
    }
}

// The torrent families: each torrent, each of its trackers, each route's
// session, then the event counters. Every family is written whole before the
// next, so a family's samples stay together whatever the number of torrents.
// Each torrent's own series, and its trackers', go as `mode` says, as a
// job's do; the count of torrents by state, the session and the event series
// always go.
pub(crate) fn render_torrents(out: &mut Encoder, metrics: &TorrentMetrics, mode: PerJobSeries) {
    let published = &metrics.published;
    // One pass over the published torrents: each is counted under its route
    // and state, and only those `mode` exports are kept for series of their
    // own. A route with a session and no torrent counts zeros.
    let mut counted: BTreeMap<&str, [u64; TORRENT_STATES.len()]> = published
        .sessions
        .iter()
        .map(|session| (session.route.as_str(), [0; TORRENT_STATES.len()]))
        .collect();
    let mut torrents: Vec<(String, &TorrentSeries)> = Vec::new();
    for torrent in &published.torrents {
        let states = counted.entry(torrent.route.as_str()).or_default();
        if let Some(at) = TORRENT_STATES
            .iter()
            .position(|state| *state == torrent.state)
        {
            states[at] += 1;
        }
        if torrent_is_exported(torrent.state, mode) {
            torrents.push((torrent.job_id.0.to_string(), torrent));
        }
    }

    // One sample per torrent, labelled by it and `extra`.
    fn each<'a, T>(
        out: &mut Encoder,
        family: &'static MetricFamily,
        torrents: &'a [(String, &'a TorrentSeries)],
        mut sample: impl FnMut(&'a TorrentSeries) -> Vec<(Vec<(&'static str, String)>, T)>,
        write: impl Fn(&mut Encoder, &'static MetricFamily, &[(&str, &str)], T),
    ) {
        for (job_id, torrent) in torrents {
            for (extra, value) in sample(torrent) {
                let mut labels: Vec<(&str, &str)> = vec![
                    ("job_id", job_id.as_str()),
                    ("category", torrent.category.as_str()),
                    ("route", torrent.route.as_str()),
                ];
                labels.extend(extra.iter().map(|(key, value)| (*key, value.as_str())));
                write(out, family, &labels, value);
            }
        }
    }
    let int = |out: &mut Encoder, family, labels: &[(&str, &str)], value: u64| {
        out.sample(family, labels, value)
    };
    let float = |out: &mut Encoder, family, labels: &[(&str, &str)], value: f64| {
        out.sample_f64(family, labels, value)
    };
    let one = |value: u64| vec![(Vec::new(), value)];

    each(
        out,
        &f::TORRENT_STATE,
        &torrents,
        |torrent| {
            TORRENT_STATES
                .iter()
                .map(|state| {
                    (
                        vec![("state", state.as_str().to_owned())],
                        u64::from(*state == torrent.state),
                    )
                })
                .collect()
        },
        int,
    );
    each(
        out,
        &f::TORRENT_HAVE_BYTES,
        &torrents,
        |t| one(t.have_bytes),
        int,
    );
    each(
        out,
        &f::TORRENT_TOTAL_BYTES,
        &torrents,
        |t| one(t.total_bytes),
        int,
    );
    each(
        out,
        &f::TORRENT_WANTED_BYTES,
        &torrents,
        |t| one(t.wanted_bytes),
        int,
    );
    each(
        out,
        &f::TORRENT_PIECES,
        &torrents,
        |t| {
            t.pieces
                .iter()
                .map(|pieces| (Vec::new(), u64::from(pieces.count)))
                .collect()
        },
        int,
    );
    each(
        out,
        &f::TORRENT_PIECES_HAVE,
        &torrents,
        |t| {
            t.pieces
                .iter()
                .map(|pieces| (Vec::new(), u64::from(pieces.have)))
                .collect()
        },
        int,
    );
    each(
        out,
        &f::TORRENT_DOWNLOADED_BYTES,
        &torrents,
        |t| one(t.downloaded_bytes),
        int,
    );
    each(
        out,
        &f::TORRENT_UPLOADED_BYTES,
        &torrents,
        |t| one(t.uploaded_bytes),
        int,
    );
    each(
        out,
        &f::TORRENT_WASTED_BYTES,
        &torrents,
        |t| {
            vec![
                (
                    vec![("reason", "hash_failed".to_owned())],
                    t.hash_failed_bytes,
                ),
                (vec![("reason", "redundant".to_owned())], t.redundant_bytes),
            ]
        },
        int,
    );
    each(
        out,
        &f::TORRENT_ACTIVE_SECONDS,
        &torrents,
        |t| one(t.active_seconds),
        int,
    );
    each(
        out,
        &f::TORRENT_SEEDING_SECONDS,
        &torrents,
        |t| one(t.seeding_seconds),
        int,
    );
    each(
        out,
        &f::TORRENT_CONSECUTIVE_SEEDING_SECONDS,
        &torrents,
        |t| one(t.consecutive_seeding_seconds),
        int,
    );
    each(
        out,
        &f::TORRENT_DOWNLOAD_RATE,
        &torrents,
        |t| one(t.download_bps),
        int,
    );
    each(
        out,
        &f::TORRENT_UPLOAD_RATE,
        &torrents,
        |t| one(t.upload_bps),
        int,
    );
    each(
        out,
        &f::TORRENT_RATIO,
        &torrents,
        |t| vec![(Vec::new(), t.ratio)],
        float,
    );
    each(
        out,
        &f::TORRENT_PEERS,
        &torrents,
        |t| {
            vec![
                (
                    vec![("state", "established".to_owned())],
                    u64::from(t.peers_established),
                ),
                (
                    vec![("state", "connecting".to_owned())],
                    u64::from(t.peers_connecting),
                ),
            ]
        },
        int,
    );
    each(
        out,
        &f::TORRENT_PEER_SEEDERS,
        &torrents,
        |t| one(u64::from(t.peer_seeders)),
        int,
    );
    each(
        out,
        &f::TORRENT_ROUTE_LEG,
        &torrents,
        |t| {
            t.leg
                .iter()
                .map(|(consumer, position)| {
                    (
                        vec![
                            ("consumer", consumer.key()),
                            ("position", position.to_string()),
                        ],
                        1,
                    )
                })
                .collect()
        },
        int,
    );
    each(
        out,
        &f::TORRENT_METADATA_FETCH_PHASE,
        &torrents,
        |t| {
            t.fetch
                .iter()
                .flat_map(|current| {
                    FETCH_PHASES.iter().map(move |phase| {
                        (
                            vec![("phase", fetch_phase_str(*phase).to_owned())],
                            u64::from(phase == current),
                        )
                    })
                })
                .collect()
        },
        int,
    );
    each(
        out,
        &f::TORRENT_SEEDING_GOAL,
        &torrents,
        |t| {
            t.seeding
                .goals
                .iter()
                .map(|(goal, target, _)| (vec![("goal", goal.as_str().to_owned())], *target))
                .collect()
        },
        float,
    );
    each(
        out,
        &f::TORRENT_SEEDING_GOAL_REMAINING,
        &torrents,
        |t| {
            t.seeding
                .goals
                .iter()
                .map(|(goal, _, left)| (vec![("goal", goal.as_str().to_owned())], *left))
                .collect()
        },
        float,
    );
    each(
        out,
        &f::TORRENT_SEEDING_GOALS_MET,
        &torrents,
        |t| one(u64::from(t.seeding.met)),
        int,
    );

    // Per tracker: one sample per tracker host of each torrent.
    fn per_tracker(
        torrent: &TorrentSeries,
        pick: impl Fn(&TrackerSeries) -> Vec<(Vec<(&'static str, String)>, f64)>,
    ) -> Vec<(Vec<(&'static str, String)>, f64)> {
        torrent
            .trackers
            .iter()
            .flat_map(|tracker| {
                pick(tracker).into_iter().map(|(mut extra, value)| {
                    extra.insert(0, ("tracker", tracker.host.clone()));
                    (extra, value)
                })
            })
            .collect()
    }
    let seconds = |ms: Option<i64>| ms.map(|ms| ms as f64 / 1000.0);
    each(
        out,
        &f::TORRENT_TRACKER_STATUS,
        &torrents,
        |t| {
            per_tracker(t, |tracker| {
                TRACKER_STATUSES
                    .iter()
                    .map(|status| {
                        (
                            vec![("status", tracker_status_str(*status).to_owned())],
                            f64::from(u8::from(*status == tracker.status)),
                        )
                    })
                    .collect()
            })
        },
        float,
    );
    each(
        out,
        &f::TORRENT_TRACKER_LAST_ANNOUNCE,
        &torrents,
        |t| {
            per_tracker(t, |tracker| {
                seconds(tracker.last_announce_ms)
                    .map(|at| (Vec::new(), at))
                    .into_iter()
                    .collect()
            })
        },
        float,
    );
    each(
        out,
        &f::TORRENT_TRACKER_NEXT_ANNOUNCE,
        &torrents,
        |t| {
            per_tracker(t, |tracker| {
                seconds(tracker.next_announce_ms)
                    .map(|at| (Vec::new(), at))
                    .into_iter()
                    .collect()
            })
        },
        float,
    );
    each(
        out,
        &f::TORRENT_TRACKER_INTERVAL,
        &torrents,
        |t| {
            per_tracker(t, |tracker| {
                tracker
                    .interval_seconds
                    .map(|interval| (Vec::new(), interval as f64))
                    .into_iter()
                    .collect()
            })
        },
        float,
    );
    each(
        out,
        &f::TORRENT_TRACKER_SWARM_PEERS,
        &torrents,
        |t| {
            per_tracker(t, |tracker| {
                [("seeders", tracker.seeders), ("leechers", tracker.leechers)]
                    .into_iter()
                    .filter_map(|(role, count)| {
                        count.map(|count| (vec![("role", role.to_owned())], f64::from(count)))
                    })
                    .collect()
            })
        },
        float,
    );
    each(
        out,
        &f::TORRENT_TRACKER_SWARM_COMPLETED,
        &torrents,
        |t| {
            per_tracker(t, |tracker| {
                tracker
                    .completed
                    .map(|count| (Vec::new(), f64::from(count)))
                    .into_iter()
                    .collect()
            })
        },
        float,
    );
    each(
        out,
        &f::TORRENT_TRACKER_FAILURES,
        &torrents,
        |t| per_tracker(t, |tracker| vec![(Vec::new(), f64::from(tracker.fails))]),
        float,
    );

    for (route, states) in &counted {
        for (state, count) in TORRENT_STATES.iter().zip(states) {
            out.sample(
                &f::TORRENTS,
                &[("route", *route), ("state", state.as_str())],
                *count,
            );
        }
    }

    render_torrent_sessions(out, &published.sessions);

    for (event, count) in &metrics.events {
        out.sample(&f::TORRENT_LIFECYCLE, &[("event", event.as_str())], *count);
    }
    for (outcome, count) in &metrics.fetches {
        out.sample(
            &f::TORRENT_METADATA_FETCHES,
            &[("outcome", outcome.as_str())],
            *count,
        );
    }
    super::torrent_services::render_checks(out, &metrics.check);
}

// A session's disk calls, blocking permits and peer sockets: every sample
// is one counter the session keeps, read without a lock.
fn render_torrent_disk(out: &mut Encoder, routes: &[SessionSeries]) {
    use weaver_server_core::torrents::metrics::{DiskOp, DiskOpSnapshot, Transport};
    let sessions = || routes.iter().filter(|session| session.open);
    let seconds = |nanos: u64| nanos as f64 / 1e9;
    // The operations the server's storage runs: it holds a piece in memory
    // until it is checked, so no block is written alone and no downloaded
    // piece is read back to be hashed.
    let ops = || {
        DiskOp::ALL
            .into_iter()
            .filter(|op| !matches!(op, DiskOp::BlockWrite | DiskOp::HashFiles))
    };
    for (family, value) in [
        (
            &f::TORRENT_DISK_CALLS,
            (|op: &DiskOpSnapshot| op.calls) as fn(&DiskOpSnapshot) -> u64,
        ),
        (&f::TORRENT_DISK_BYTES, |op: &DiskOpSnapshot| op.bytes),
    ] {
        for session in sessions() {
            for op in ops() {
                out.sample(
                    family,
                    &[
                        ("route", session.route.as_str()),
                        ("operation", op.as_str()),
                    ],
                    value(&session.disk.ops[op.index()]),
                );
            }
        }
    }
    for session in sessions() {
        for op in ops() {
            out.sample_f64(
                &f::TORRENT_DISK_SECONDS,
                &[
                    ("route", session.route.as_str()),
                    ("operation", op.as_str()),
                ],
                seconds(session.disk.ops[op.index()].nanos),
            );
        }
    }
    for (family, value) in [
        (
            &f::TORRENT_DISK_IN_FLIGHT,
            (|op: &DiskOpSnapshot| op.in_flight) as fn(&DiskOpSnapshot) -> u64,
        ),
        (&f::TORRENT_DISK_IN_FLIGHT_MAX, |op: &DiskOpSnapshot| {
            op.most_in_flight
        }),
    ] {
        for session in sessions() {
            for op in ops() {
                out.sample(
                    family,
                    &[
                        ("route", session.route.as_str()),
                        ("operation", op.as_str()),
                    ],
                    value(&session.disk.ops[op.index()]),
                );
            }
        }
    }
    for session in sessions() {
        for &transport in Transport::ALL {
            out.sample(
                &f::TORRENT_DISK_UPLOAD_READ_BLOCKS,
                &[
                    ("route", session.route.as_str()),
                    ("transport", transport.as_str()),
                ],
                session.disk.upload_read_blocks[transport as usize],
            );
        }
    }
    for (family, value) in [
        (
            &f::TORRENT_DISK_PERMIT_ACQUISITIONS,
            (|s: &SessionSeries| s.disk.permit_acquisitions) as fn(&SessionSeries) -> u64,
        ),
        (&f::TORRENT_DISK_PERMIT_WAITS, |s: &SessionSeries| {
            s.disk.permit_waits
        }),
    ] {
        for session in sessions() {
            out.sample(family, &[("route", session.route.as_str())], value(session));
        }
    }
    for session in sessions() {
        out.sample_f64(
            &f::TORRENT_DISK_PERMIT_WAIT_SECONDS,
            &[("route", session.route.as_str())],
            seconds(session.disk.permit_wait_nanos),
        );
    }
    for (family, value) in [
        (
            &f::TORRENT_DISK_PERMITS_IN_USE,
            (|s: &SessionSeries| s.disk.permits_in_use) as fn(&SessionSeries) -> u64,
        ),
        (&f::TORRENT_DISK_PERMITS, |s: &SessionSeries| s.disk.permits),
    ] {
        for session in sessions() {
            out.sample(family, &[("route", session.route.as_str())], value(session));
        }
    }
    for session in sessions() {
        out.sample(
            &f::TORRENT_DISK_READ_JOBS_QUEUED,
            &[("route", session.route.as_str())],
            session.disk.read_jobs_queued,
        );
    }
    for session in sessions() {
        out.sample(
            &f::TORRENT_DISK_PIECE_CHECK_WAITS,
            &[("route", session.route.as_str())],
            session.disk.check_waits,
        );
    }
    for session in sessions() {
        out.sample_f64(
            &f::TORRENT_DISK_PIECE_CHECK_WAIT_SECONDS,
            &[("route", session.route.as_str())],
            seconds(session.disk.check_wait_nanos),
        );
    }
    for session in sessions() {
        out.sample(
            &f::TORRENT_DISK_HASH_JOBS_QUEUED,
            &[("route", session.route.as_str())],
            session.disk.hash_jobs_queued,
        );
    }
    for session in sessions() {
        out.sample_f64(
            &f::TORRENT_DISK_HASH_BUSY_SECONDS,
            &[("route", session.route.as_str())],
            seconds(session.disk.hash_busy_nanos),
        );
    }
    for (family, value) in [
        (
            &f::TORRENT_DISK_PIECES_WAITING,
            (|s: &SessionSeries| s.disk.check_pieces_waiting) as fn(&SessionSeries) -> u64,
        ),
        (&f::TORRENT_DISK_PIECE_BYTES_WAITING, |s: &SessionSeries| {
            s.disk.check_bytes_waiting
        }),
    ] {
        for session in sessions() {
            out.sample(family, &[("route", session.route.as_str())], value(session));
        }
    }
    for session in sessions() {
        for &transport in Transport::ALL {
            let socket = &session.disk.sockets[transport as usize];
            for (direction, calls) in [("in", socket.receive_calls), ("out", socket.send_calls)] {
                out.sample(
                    &f::TORRENT_PEER_SOCKET_CALLS,
                    &[
                        ("route", session.route.as_str()),
                        ("transport", transport.as_str()),
                        ("direction", direction),
                    ],
                    calls,
                );
            }
        }
    }
    for session in sessions() {
        for &transport in Transport::ALL {
            out.sample(
                &f::TORRENT_PEER_REQUEST_WRITES,
                &[
                    ("route", session.route.as_str()),
                    ("transport", transport.as_str()),
                ],
                session.disk.sockets[transport as usize].request_sends,
            );
        }
    }
    for session in sessions() {
        for &transport in Transport::ALL {
            out.sample(
                &f::TORRENT_PEER_REQUESTS_SENT,
                &[
                    ("route", session.route.as_str()),
                    ("transport", transport.as_str()),
                ],
                session.disk.sockets[transport as usize].requests_sent,
            );
        }
    }
    for session in sessions() {
        out.sample(
            &f::TORRENT_PEER_READ_BUFFER_GROWTHS,
            &[("route", session.route.as_str())],
            session.disk.read_buffer_growths,
        );
    }
    for session in sessions() {
        out.sample(
            &f::TORRENT_PEER_BATCH_BUFFERS,
            &[("route", session.route.as_str())],
            session.disk.batch_buffers,
        );
    }
    for session in sessions() {
        out.sample(
            &f::TORRENT_PEER_RECEIVE_BUFFERS,
            &[("route", session.route.as_str())],
            session.disk.receive_buffers,
        );
    }
    // The files and their handles are shared by every route.
    let files = weaver_server_core::torrents::metrics::file_stats();
    let directions = [("read", files.reads), ("write", files.writes)];
    for (direction, calls) in directions {
        out.sample(
            &f::TORRENT_DISK_FILE_CALLS,
            &[("direction", direction)],
            calls.calls,
        );
    }
    for (direction, calls) in directions {
        out.sample(
            &f::TORRENT_DISK_FILE_SEEKS,
            &[("direction", direction)],
            calls.seeks,
        );
    }
    out.sample(&f::TORRENT_DISK_FILE_OPENS, &[], files.opens);
    for (reason, closed) in [("room", files.closed_for_room), ("idle", files.closed_idle)] {
        out.sample(
            &f::TORRENT_DISK_FILE_HANDLES_CLOSED,
            &[("reason", reason)],
            closed,
        );
    }
}

// Each route's session, one family at a time: for every route whether its
// session runs, and the figures of those that run. A held route says only
// that it holds none.
fn render_torrent_sessions(out: &mut Encoder, routes: &[SessionSeries]) {
    for session in routes {
        out.sample(
            &f::TORRENT_SESSION_OPEN,
            &[("route", session.route.as_str())],
            u8::from(session.open),
        );
    }
    let sessions = || routes.iter().filter(|session| session.open);
    for session in sessions() {
        out.sample(
            &f::TORRENT_SESSION_LISTENING,
            &[("route", session.route.as_str())],
            u8::from(session.listen_port.is_some()),
        );
    }
    for session in sessions() {
        if let Some(port) = session.listen_port {
            out.sample(
                &f::TORRENT_SESSION_LISTEN_PORT,
                &[("route", session.route.as_str())],
                port,
            );
        }
    }
    for session in sessions() {
        out.sample(
            &f::TORRENT_SESSION_EXTERNAL_ADDRESSES,
            &[("route", session.route.as_str())],
            session.external_addresses,
        );
    }
    for session in sessions() {
        out.sample(
            &f::TORRENT_SESSION_UPTIME,
            &[("route", session.route.as_str())],
            session.uptime_seconds,
        );
    }
    for (family, payload, protocol) in [
        (
            &f::TORRENT_SESSION_RECEIVED_BYTES,
            (|s: &SessionSeries| s.received_payload_bytes) as fn(&SessionSeries) -> u64,
            (|s: &SessionSeries| s.received_protocol_bytes) as fn(&SessionSeries) -> u64,
        ),
        (
            &f::TORRENT_SESSION_SENT_BYTES,
            |s: &SessionSeries| s.sent_payload_bytes,
            |s: &SessionSeries| s.sent_protocol_bytes,
        ),
    ] {
        for session in sessions() {
            let route = session.route.as_str();
            out.sample(
                family,
                &[("route", route), ("kind", "payload")],
                payload(session),
            );
            out.sample(
                family,
                &[("route", route), ("kind", "protocol")],
                protocol(session),
            );
        }
    }
    for session in sessions() {
        let route = session.route.as_str();
        out.sample(
            &f::TORRENT_SESSION_BLOCKED,
            &[("route", route), ("direction", "incoming")],
            session.blocked_incoming,
        );
        out.sample(
            &f::TORRENT_SESSION_BLOCKED,
            &[("route", route), ("direction", "outgoing")],
            session.blocked_outgoing,
        );
    }
    for (family, counter) in [
        (
            &f::TORRENT_UTP_DELAY_ABOVE,
            (|s: &SessionSeries| s.utp.delay_samples_above_target) as fn(&SessionSeries) -> u64,
        ),
        (&f::TORRENT_UTP_DELAY_BELOW, |s: &SessionSeries| {
            s.utp.delay_samples_below_target
        }),
        (&f::TORRENT_UTP_PACKETS_LOST, |s: &SessionSeries| {
            s.utp.packets_lost
        }),
        (&f::TORRENT_UTP_TIMEOUTS, |s: &SessionSeries| s.utp.timeouts),
        (&f::TORRENT_UTP_INVALID_PACKETS, |s: &SessionSeries| {
            s.utp.invalid_packets
        }),
        (&f::TORRENT_UTP_REDUNDANT_PACKETS, |s: &SessionSeries| {
            s.utp.redundant_packets
        }),
        (&f::TORRENT_UTP_IMMEDIATE_ACKS, |s: &SessionSeries| {
            s.utp.immediate_acks
        }),
        (&f::TORRENT_UTP_DELAYED_ACKS, |s: &SessionSeries| {
            s.utp.delayed_acks
        }),
        (&f::TORRENT_UTP_WINDOW_UPDATE_ACKS, |s: &SessionSeries| {
            s.utp.window_update_acks
        }),
        (&f::TORRENT_UTP_ACK_PACKETS_SENT, |s: &SessionSeries| {
            s.utp.ack_packets_sent
        }),
        (
            &f::TORRENT_UTP_DATA_PACKETS_RECEIVED,
            |s: &SessionSeries| s.utp.data_packets_received,
        ),
        (&f::TORRENT_UTP_DATA_PACKETS_SENT, |s: &SessionSeries| {
            s.utp.data_packets_sent
        }),
        (&f::TORRENT_UTP_CONTROL_PACKETS_SENT, |s: &SessionSeries| {
            s.utp.sent_control_packets
        }),
        (
            &f::TORRENT_UTP_SEND_WINDOW_EXHAUSTED,
            |s: &SessionSeries| s.utp.send_window_exhausted,
        ),
        (&f::TORRENT_UTP_DATA_RETRANSMISSIONS, |s: &SessionSeries| {
            s.utp.data_retransmissions
        }),
        (&f::TORRENT_UTP_DUPLICATE_ACKS, |s: &SessionSeries| {
            s.utp.duplicate_acks_received
        }),
        (&f::TORRENT_UTP_OUT_OF_ORDER_PACKETS, |s: &SessionSeries| {
            s.utp.out_of_order_packets
        }),
        (&f::TORRENT_UTP_STREAMS_GIVEN_UP, |s: &SessionSeries| {
            s.utp.streams_given_up
        }),
        (&f::TORRENT_UTP_RECEIVE_DRAINS, |s: &SessionSeries| {
            s.utp.receive_drains
        }),
        (&f::TORRENT_UTP_STREAMS_MARKED, |s: &SessionSeries| {
            s.utp.streams_marked
        }),
        (
            &f::TORRENT_UTP_DRAIN_MARKS_WITH_PACKETS_QUEUED,
            |s: &SessionSeries| s.utp.drain_marks_with_packets_queued,
        ),
        (&f::TORRENT_UTP_ACKS_WITH_SACK, |s: &SessionSeries| {
            s.utp.acks_with_sack
        }),
        (
            &f::TORRENT_UTP_DATA_PACKETS_WITH_SACK,
            |s: &SessionSeries| s.utp.data_packets_with_sack,
        ),
        (&f::TORRENT_UTP_SACK_BYTES_SENT, |s: &SessionSeries| {
            s.utp.sack_bytes_sent
        }),
        (&f::TORRENT_UTP_SACKS_RECEIVED, |s: &SessionSeries| {
            s.utp.sacks_received
        }),
        (&f::TORRENT_UTP_SACK_BITS_RECEIVED, |s: &SessionSeries| {
            s.utp.sack_bits_received
        }),
        (&f::TORRENT_UTP_DUPLICATE_ACKS_SENT, |s: &SessionSeries| {
            s.utp.duplicate_acks_sent
        }),
        (&f::TORRENT_UTP_RECEIVE_CUTS, |s: &SessionSeries| {
            s.utp.receive_cuts
        }),
        (&f::TORRENT_UTP_SEND_RUNS, |s: &SessionSeries| {
            s.utp.send_runs
        }),
        (&f::TORRENT_UTP_SEND_RUN_DATAGRAMS, |s: &SessionSeries| {
            s.utp.send_run_datagrams
        }),
        (&f::TORRENT_UTP_SEND_RUN_ERRORS, |s: &SessionSeries| {
            s.utp.send_run_errors
        }),
        (&f::TORRENT_UTP_RECEIVE_CALLS, |s: &SessionSeries| {
            s.utp.receive_calls
        }),
        (
            &f::TORRENT_UTP_RECEIVE_CALL_DATAGRAMS,
            |s: &SessionSeries| s.utp.receive_call_datagrams,
        ),
        (&f::TORRENT_UTP_SEND_BATCHES, |s: &SessionSeries| {
            s.utp.send_batches
        }),
        (&f::TORRENT_UTP_SEND_BATCH_DATAGRAMS, |s: &SessionSeries| {
            s.utp.send_batch_datagrams
        }),
        (&f::TORRENT_UTP_DATAGRAMS_TOO_LONG, |s: &SessionSeries| {
            s.utp.datagrams_too_long
        }),
        (&f::TORRENT_UTP_SEND_BATCH_ERRORS, |s: &SessionSeries| {
            s.utp.send_batch_errors
        }),
        (&f::TORRENT_UTP_MAX_CWND, |s: &SessionSeries| {
            s.utp.max_congestion_window_bytes
        }),
    ] {
        for session in sessions() {
            out.sample(
                family,
                &[("route", session.route.as_str())],
                counter(session),
            );
        }
    }
    render_torrent_disk(out, routes);
    for session in sessions() {
        for (state, count) in &session.peers {
            out.sample(
                &f::TORRENT_SESSION_PEERS,
                &[("route", session.route.as_str()), ("state", state)],
                *count,
            );
        }
    }
    for session in sessions() {
        for (transport, family, [attempts, ..]) in &session.connects {
            out.sample(
                &f::TORRENT_SESSION_CONNECT_ATTEMPTS,
                &[
                    ("route", session.route.as_str()),
                    ("transport", transport),
                    ("family", family),
                ],
                *attempts,
            );
        }
    }
    for session in sessions() {
        for (transport, family, [_, successes, refused, timeouts, errors, unreachable]) in
            &session.connects
        {
            for (result, count) in [
                ("succeeded", successes),
                ("refused", refused),
                ("timed_out", timeouts),
                ("unreachable", unreachable),
                ("failed", errors),
            ] {
                out.sample(
                    &f::TORRENT_SESSION_CONNECT_RESULTS,
                    &[
                        ("route", session.route.as_str()),
                        ("transport", transport),
                        ("family", family),
                        ("result", result),
                    ],
                    *count,
                );
            }
        }
    }
    for session in sessions() {
        if let Some((v4, v6, _)) = session.dht {
            let route = session.route.as_str();
            out.sample(
                &f::TORRENT_DHT_NODES,
                &[("route", route), ("family", "v4")],
                v4,
            );
            out.sample(
                &f::TORRENT_DHT_NODES,
                &[("route", route), ("family", "v6")],
                v6,
            );
        }
    }
    for session in sessions() {
        if let Some((_, _, outstanding)) = session.dht {
            out.sample(
                &f::TORRENT_DHT_OUTSTANDING,
                &[("route", session.route.as_str())],
                outstanding,
            );
        }
    }
    super::torrent_swarm::render(out, routes);
    super::torrent_services::render(out, routes);
}
