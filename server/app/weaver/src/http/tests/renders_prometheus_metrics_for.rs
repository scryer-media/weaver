// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// `tests` tests, part of a mechanical split of the original file.

use super::*;

#[test]
fn renders_prometheus_metrics_for_pipeline_and_jobs() {
    let snapshot = populated_metrics_snapshot();
    let jobs = vec![sample_job(42, "Silver Horizon", JobStatus::Downloading)];

    let rendered =
        metrics::render_prometheus_metrics(&snapshot, &jobs, true, &manual_pause_block(), &[], 0);

    assert_valid_prometheus_exposition(&rendered);

    let mut post_processing = String::new();
    {
        let mut encoder = metrics::Encoder::new();
        metrics::render_post_processing(&mut encoder, &sample_post_processing_metrics());
        post_processing.push_str(&encoder.finish());
    }
    assert_valid_prometheus_exposition(&post_processing);
    assert_eq!(
        interleaved_family(&post_processing),
        None,
        "{post_processing}"
    );
    // The run-duration histogram is per script and renders with the script
    // run families.
    assert!(!post_processing.contains("weaver_post_processing_attempt_duration_seconds"));
    for expected in [
        "weaver_post_processing_queue_depth 1",
        "weaver_post_processing_active_attempts 2",
        "weaver_post_processing_attempt_results{result=\"succeeded\"} 5",
        "weaver_post_processing_attempts_total{result=\"succeeded\"} 5",
        "weaver_post_processing_attempts_total{result=\"interrupted\"} 10",
        "weaver_post_processing_output_truncations 11",
        "weaver_post_processing_output_truncations_total 11",
    ] {
        assert!(
            post_processing.contains(expected),
            "post-processing exposition is missing {expected:?}:\n{post_processing}"
        );
    }

    assert!(rendered.contains("weaver_pipeline_paused 1"));
    assert!(rendered.contains("weaver_pipeline_current_download_speed_bytes_per_second 19"));
    assert!(rendered.contains("weaver_pipeline_articles_in_flight 6"));
    assert!(rendered.contains("weaver_pipeline_decode_pending_bytes 4096"));
    assert!(rendered.contains("weaver_pipeline_download_pressure_state{state=\"soft\"} 1"));
    assert!(rendered.contains("weaver_pipeline_download_pressure_reason{reason=\"decode\"} 1"));
    assert!(rendered.contains("weaver_pipeline_download_observed_limiter{limiter=\"gated\"} 1"));
    assert!(rendered.contains("weaver_pipeline_download_pressure_stalls_total 24"));
    assert!(rendered.contains("weaver_pipeline_download_pressure_stall_duration_seconds 1.5"));
    assert!(rendered.contains("weaver_pipeline_download_lanes_active{mode=\"sequential\"} 1"));
    assert!(rendered.contains("weaver_pipeline_download_lanes_active{mode=\"pipeline_depth2\"} 2"));
    assert!(rendered.contains("weaver_pipeline_download_lane_states_active{state=\"issuing\"} 3"));
    assert!(
        rendered.contains("weaver_pipeline_download_lane_states_active{state=\"awaiting_work\"} 0")
    );
    assert!(rendered.contains("weaver_pipeline_download_lanes_active_total 3"));
    // The memory-footprint series: the lanes' share of the resident set and
    // the dispatch ranking behind it.
    assert!(rendered.contains("weaver_pipeline_download_lane_inflight_bytes 6291456"));
    assert!(rendered.contains("weaver_pipeline_download_jobs_eligible 4"));
    assert!(rendered.contains("weaver_pipeline_download_jobs_hot 1"));
    assert!(rendered.contains("weaver_pipeline_download_lane_parks_total{reason=\"no_work\"} 35"));
    assert!(rendered.contains("weaver_pipeline_download_lane_parks_total{reason=\"pressure\"} 36"));
    assert!(
        rendered.contains("weaver_pipeline_download_lane_parks_total{reason=\"probe_yield\"} 37")
    );
    assert!(rendered.contains("weaver_pipeline_download_lane_parks_total{reason=\"error\"} 42"));
    assert!(rendered.contains("weaver_pipeline_download_lane_lease_items_total 43"));
    assert!(
        rendered.contains("weaver_pipeline_download_lane_refills_total{result=\"granted\"} 44")
    );
    assert!(rendered.contains("weaver_pipeline_download_lane_refills_total{result=\"parked\"} 45"));
    assert!(
        rendered.contains("weaver_pipeline_download_scheduler_handouts_total{kind=\"hot\"} 202")
    );
    assert!(
        rendered.contains("weaver_pipeline_download_scheduler_handouts_total{kind=\"spill\"} 203")
    );
    assert!(
        rendered.contains("weaver_pipeline_download_scheduler_handouts_total{kind=\"probe\"} 204")
    );
    assert!(rendered.contains("weaver_pipeline_download_scheduler_idle_with_servable_total 201"));
    assert!(rendered.contains("weaver_pipeline_download_scheduler_scan_items_skipped_total 205"));
    assert!(rendered.contains("weaver_pipeline_download_scheduler_scan_no_match_total 206"));
    assert!(rendered.contains(
        "weaver_pipeline_download_scheduler_hot_blocked_total{clause=\"server_exclusion\"} 207"
    ));
    assert!(
        rendered.contains("weaver_pipeline_body_proof_events_total{event=\"trial_success\"} 46")
    );
    assert!(rendered.contains("weaver_pipeline_body_proof_events_total{event=\"cooldown\"} 49"));
    assert!(rendered.contains("weaver_pipeline_body_replay_items_total 50"));
    assert!(
        rendered.contains("weaver_pipeline_download_failures_total{kind=\"article_not_found\"} 24")
    );
    assert!(
        rendered
            .contains("weaver_pipeline_download_failures_total{kind=\"capacity_unavailable\"} 25")
    );
    assert!(rendered.contains("weaver_pipeline_download_failures_total{kind=\"transient\"} 26"));
    assert!(rendered.contains("weaver_pipeline_download_failures_total{kind=\"auth\"} 27"));
    assert!(rendered.contains("weaver_pipeline_download_failures_total{kind=\"permanent\"} 28"));
    assert!(rendered.contains("weaver_pipeline_parked_infrastructure_work 29"));
    assert!(rendered.contains("weaver_nntp_generation_recovery_requeues_total 30"));
    assert!(
        rendered.contains(
            "weaver_pipeline_download_dispatch_stall_recoveries_total{action=\"kick\"} 2"
        )
    );
    assert!(rendered.contains(
        "weaver_pipeline_download_dispatch_stall_recoveries_total{action=\"release\"} 1"
    ));
    // The descriptive labels live on the info metric; the value series carry
    // job_id alone so a rename or a status change does not churn their identity.
    assert!(rendered.contains(
        "weaver_job_info{job_id=\"42\",job_name=\"Silver Horizon\",category=\"tv\",has_password=\"true\"} 1"
    ));
    // Only the active status is emitted, so a job costs one status series
    // rather than one per possible status.
    assert!(rendered.contains("weaver_job_status{job_id=\"42\",status=\"downloading\"} 1"));
    assert!(!rendered.contains("weaver_job_status{job_id=\"42\",status=\"complete\""));
    assert!(rendered.contains("weaver_job_progress_ratio{job_id=\"42\"} 0.5"));
    assert!(rendered.contains("weaver_job_downloaded_bytes{job_id=\"42\"} 50"));
    assert!(rendered.contains("weaver_pipeline_jobs{status=\"downloading\"} 1"));
    assert!(rendered.contains("weaver_pipeline_jobs{status=\"post_processing\"} 0"));

    // Fixed units and dual-emitted renames.
    assert!(rendered.contains("weaver_pipeline_download_pressure_stall_seconds_total 1.5"));
    // The old loop-side write timings are gone: each volume's own rows say
    // what its disk took.
    assert!(!rendered.contains("weaver_pipeline_disk_write_latency"));
    assert!(!rendered.contains("weaver_pipeline_disk_write_duration"));
    assert!(rendered.contains("weaver_pipeline_download_lanes 3"));
    assert!(rendered.contains("weaver_pipeline_decode_rate_mebibytes_per_second 23.5"));
    assert!(rendered.contains("weaver_pipeline_decode_rate_bytes_per_second 24641536"));
    assert!(rendered.contains("weaver_pipeline_scheduled_speed_limit_bytes_per_second 4096"));

    // Deprecated families announce their replacement in HELP.
    assert!(rendered.contains("(deprecated: use weaver_pipeline_decode_rate_bytes_per_second)"));

    assert!(rendered.contains("weaver_build_info{version=\"test-version\",commit="));
    // The two runtime-resolved choices that decide how fast this build can go
    // are only visible through these labels, so pin both rather than the
    // family name alone.
    assert!(
        rendered.contains(
            "decoder_tier=\"scalar\",database_backend=\"sqlite\",tls_backend=\"rustls\"} 1"
        ),
        "weaver_build_info lost its runtime-choice labels: {}",
        rendered
            .lines()
            .find(|line| line.starts_with("weaver_build_info"))
            .unwrap_or_default()
    );
    assert!(rendered.contains("weaver_start_time_seconds "));

    let quota_rendered = metrics::render_prometheus_metrics(
        &snapshot,
        &jobs,
        false,
        &DownloadBlockState {
            kind: DownloadBlockKind::ServerQuota,
            ..DownloadBlockState::default()
        },
        &[],
        0,
    );
    assert_valid_prometheus_exposition(&quota_rendered);
    assert!(quota_rendered.contains("weaver_pipeline_download_gate{reason=\"server_quota\"} 1"));
    assert!(quota_rendered.contains("weaver_pipeline_download_gate{reason=\"none\"} 0"));
    assert!(quota_rendered.contains("weaver_pipeline_download_gate{reason=\"manual_pause\"} 0"));
    assert!(quota_rendered.contains("weaver_pipeline_download_gate{reason=\"egress_quota\"} 0"));

    // The gate that shipped without a label: a schedule-imposed pause used to
    // render as no gate at all.
    let scheduled = metrics::render_prometheus_metrics(
        &snapshot,
        &jobs,
        false,
        &DownloadBlockState {
            kind: DownloadBlockKind::Scheduled,
            ..DownloadBlockState::default()
        },
        &[],
        0,
    );
    assert!(scheduled.contains("weaver_pipeline_download_gate{reason=\"scheduled\"} 1"));
    assert!(scheduled.contains("weaver_pipeline_download_gate{reason=\"none\"} 0"));

    // A speed test's hold is its own reason, not the operator's pause.
    let speed_test = metrics::render_prometheus_metrics(
        &snapshot,
        &jobs,
        false,
        &DownloadBlockState {
            kind: DownloadBlockKind::SpeedTest,
            ..DownloadBlockState::default()
        },
        &[],
        0,
    );
    assert_valid_prometheus_exposition(&speed_test);
    assert!(speed_test.contains("weaver_pipeline_download_gate{reason=\"speed_test\"} 1"));
    assert!(speed_test.contains("weaver_pipeline_download_gate{reason=\"manual_pause\"} 0"));
    assert!(quota_rendered.contains("weaver_pipeline_download_gate{reason=\"speed_test\"} 0"));
}

#[test]
fn renders_prometheus_download_observed_limiter_states() {
    let mut snapshot = MetricsSnapshot {
        bytes_downloaded: 0,
        bytes_decoded: 0,
        bytes_committed: 0,
        download_queue_depth: 10,
        articles_in_flight: 20,
        active_decodes: 0,
        decode_pending: 0,
        decode_pending_bytes: 0,
        decode_active_bytes: 0,
        commit_pending: 0,
        write_buffered_bytes: 0,
        write_buffered_segments: 0,
        write_pending_bytes: 0,
        uu_spooled_bytes: 0,
        uu_spooled_segments: 0,
        direct_write_evictions: 0,
        deobfuscated_members_renamed: 0,
        decode_pressure_soft_limit_bytes: 100,
        decode_pressure_hard_limit_bytes: 200,
        write_pressure_soft_limit_bytes: 100,
        write_pressure_hard_limit_bytes: 200,
        download_pressure_state: weaver_server_core::DownloadPressureState::Clear,
        download_pressure_reason: weaver_server_core::DownloadPressureReason::None,
        download_pressure_stalls_total: 0,
        download_pressure_stall_duration_ms: 0,
        download_pressure_current_stall_ms: 0,
        download_restart_durable_lead_blocked_total: 0,
        download_scheduler_idle_with_servable_total: 0,
        download_scheduler_handouts_total_hot: 0,
        download_scheduler_handouts_total_spill: 0,
        download_scheduler_handouts_total_probe: 0,
        download_scheduler_scan_items_skipped_total: 0,
        download_scheduler_scan_no_match_total: 0,
        download_scheduler_hot_blocked_total: [0; weaver_server_core::SchedulerBlockClause::COUNT],
        download_lane_inflight_bytes: 0,
        download_jobs_eligible: 0,
        download_jobs_hot: 0,
        download_lanes_active: 0,
        download_lanes_sequential_active: 0,
        download_lanes_depth2_active: 0,
        download_lanes_depth4_active: 0,
        download_lanes_depth8_active: 0,
        download_lanes_idle_active: 0,
        download_lanes_awaiting_work_active: 0,
        download_lanes_binding_server_active: 0,
        download_lanes_acquired_active: 0,
        download_lanes_issuing_active: 0,
        download_lanes_draining_active: 0,
        download_lanes_yield_after_batch_active: 0,
        download_lanes_parking_active: 0,
        download_lanes_recovering_active: 0,
        download_lane_parks_no_work_total: 0,
        download_lane_parks_pressure_total: 0,
        download_lane_parks_probe_yield_total: 0,
        download_lane_parks_error_total: 0,
        download_lane_lease_items_total: 0,
        download_lane_refill_granted_total: 0,
        download_lane_refill_parked_total: 0,
        download_lane_refill_deferred_total: 0,
        download_lane_refill_saturated_total: 0,
        download_lane_room_held_total: 0,
        download_lane_room_woken_total: 0,
        download_pipeline_trial_success_total: 0,
        download_pipeline_trial_failure_total: 0,
        download_pipeline_proof_pass_total: 0,
        download_pipeline_cooldown_total: 0,
        download_pipeline_replay_items_total: 0,
        segments_downloaded: 0,
        segments_decoded: 0,
        segments_committed: 0,
        articles_not_found: 0,
        decode_errors: 0,
        verify_active: 0,
        repair_active: 0,
        extract_active: 0,
        segments_retried: 0,
        segments_failed_permanent: 0,
        parked_infrastructure_work: 0,
        nntp_generation_recovery_requeues: 0,
        download_dispatch_stall_kicks: 0,
        download_dispatch_stall_releases: 0,
        download_failures_article_not_found: 0,
        download_failures_capacity_unavailable: 0,
        download_failures_transient: 0,
        download_failures_auth: 0,
        download_failures_permanent: 0,
        current_download_speed: 0,
        crc_errors: 0,
        recovery_queue_depth: 0,
        articles_per_sec: 0.0,
        decode_rate_mbps: 0.0,
        par3: Par3MetricsSnapshot::default(),
    };
    let unblocked = DownloadBlockState {
        kind: DownloadBlockKind::None,
        egress_id: None,
        egress_name: None,
        used_bytes: 0,
        limit_bytes: 0,
        remaining_bytes: 0,
        window_starts_at_epoch_ms: None,
        window_ends_at_epoch_ms: None,
        timezone: DownloadBlockState::default().timezone,
        scheduled_speed_limit: None,
        speed_limit_in_force: None,
        speed_limit_by_schedule: false,
        schedule_hold_reason: None,
        disk_volumes: Vec::new(),
    };
    let server_health = vec![sample_server_health()];

    let rendered =
        metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &server_health, 2);
    assert_valid_prometheus_exposition(&rendered);
    assert!(
        rendered
            .contains("weaver_pipeline_download_observed_limiter{limiter=\"network_limited\"} 1")
    );
    // Every per-server series now carries both identities.
    assert!(rendered.contains(
        "weaver_server_connections_configured{server_id=\"7\",server=\"news.example:563\"} 80"
    ));
    assert!(
        rendered.contains(
            "weaver_server_connections_max{server_id=\"7\",server=\"news.example:563\"} 80"
        )
    );
    assert!(rendered.contains(
        "weaver_server_info{server_id=\"7\",server=\"news.example:563\",host=\"news.example\",port=\"563\",tls=\"true\",priority=\"1\",backfill=\"false\"} 1"
    ));
    // The address plan: which address is pinned, how fast each connects,
    // and how often the plan raced and moved.
    for series in [
        "weaver_server_address_info{server_id=\"7\",server=\"news.example:563\",address=\"192.0.2.1\"} 0",
        "weaver_server_address_info{server_id=\"7\",server=\"news.example:563\",address=\"192.0.2.2\"} 1",
        "weaver_server_address_connect_seconds{server_id=\"7\",server=\"news.example:563\",address=\"192.0.2.2\"} 0.02",
        "weaver_server_address_races_total{server_id=\"7\",server=\"news.example:563\",outcome=\"won\"} 2",
        "weaver_server_address_races_total{server_id=\"7\",server=\"news.example:563\",outcome=\"failed\"} 1",
        "weaver_server_address_repins_total{server_id=\"7\",server=\"news.example:563\",reason=\"interval\"} 1",
    ] {
        assert!(rendered.contains(series), "missing {series}");
    }
    assert!(rendered.contains("weaver_nntp_runtime_generation 2"));

    snapshot.decode_pending_bytes = 128 * 1024 * 1024;
    snapshot.current_download_speed = 30 * 1024 * 1024;
    snapshot.decode_rate_mbps = 5.0;
    let rendered =
        metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &server_health, 2);
    assert!(
        rendered
            .contains("weaver_pipeline_download_observed_limiter{limiter=\"decode_lagging\"} 1")
    );
    assert!(
        rendered
            .contains("weaver_pipeline_download_observed_limiter{limiter=\"network_limited\"} 0")
    );

    snapshot.decode_pending_bytes = 64 * 1024 * 1024;
    snapshot.decode_active_bytes = 8 * 1024 * 1024;
    snapshot.current_download_speed = 4 * 1024 * 1024;
    snapshot.decode_rate_mbps = 5.0;
    let rendered =
        metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &server_health, 2);
    assert!(
        rendered
            .contains("weaver_pipeline_download_observed_limiter{limiter=\"decode_lagging\"} 1")
    );

    snapshot.decode_pending_bytes = 0;
    snapshot.decode_active_bytes = 0;
    snapshot.current_download_speed = 0;
    snapshot.decode_rate_mbps = 0.0;
    snapshot.download_pressure_state = weaver_server_core::DownloadPressureState::Soft;
    snapshot.download_pressure_reason = weaver_server_core::DownloadPressureReason::Write;
    let rendered = metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &[], 0);
    assert!(
        rendered
            .contains("weaver_pipeline_download_observed_limiter{limiter=\"pressure_limited\"} 1")
    );

    // Work queued, nothing on the wire, every remaining article parked on an
    // NNTP infrastructure retry. Before this value the same shape rendered as
    // `pressure_limited` or `dispatch_limited` — both of which describe a
    // downloader that is running, and both of which send the operator to the
    // wrong subsystem.
    snapshot.decode_pending_bytes = 0;
    snapshot.decode_active_bytes = 0;
    snapshot.current_download_speed = 0;
    snapshot.decode_rate_mbps = 0.0;
    snapshot.download_queue_depth = 10;
    snapshot.recovery_queue_depth = 0;
    snapshot.articles_in_flight = 0;
    snapshot.parked_infrastructure_work = 10;
    snapshot.download_pressure_state = weaver_server_core::DownloadPressureState::Soft;
    snapshot.download_pressure_reason = weaver_server_core::DownloadPressureReason::Write;
    let rendered = metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &[], 0);
    assert_valid_prometheus_exposition(&rendered);
    assert!(rendered.contains(
        "weaver_pipeline_download_observed_limiter{limiter=\"infrastructure_unavailable\"} 1"
    ));
    assert!(
        rendered
            .contains("weaver_pipeline_download_observed_limiter{limiter=\"pressure_limited\"} 0")
    );
    assert!(
        rendered
            .contains("weaver_pipeline_download_observed_limiter{limiter=\"dispatch_limited\"} 0")
    );

    // The shape a live outage actually has: the parked segments are held by the
    // orchestrator rather than sitting in the download queue, so the queue
    // reads empty. This used to render as `idle` — "nothing to do" — for a job
    // that could not reach a single server.
    snapshot.download_queue_depth = 0;
    snapshot.download_pressure_state = weaver_server_core::DownloadPressureState::Clear;
    snapshot.download_pressure_reason = weaver_server_core::DownloadPressureReason::None;
    let rendered = metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &[], 0);
    assert!(rendered.contains(
        "weaver_pipeline_download_observed_limiter{limiter=\"infrastructure_unavailable\"} 1"
    ));
    assert!(rendered.contains("weaver_pipeline_download_observed_limiter{limiter=\"idle\"} 0"));

    // Parked work alongside live downloads is an ordinary busy pipeline, not an
    // outage: the new value must not mask it.
    snapshot.download_queue_depth = 10;
    snapshot.articles_in_flight = 4;
    snapshot.download_pressure_state = weaver_server_core::DownloadPressureState::Clear;
    snapshot.download_pressure_reason = weaver_server_core::DownloadPressureReason::None;
    let rendered = metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &[], 0);
    assert!(rendered.contains(
        "weaver_pipeline_download_observed_limiter{limiter=\"infrastructure_unavailable\"} 0"
    ));
    assert!(rendered.contains("weaver_pipeline_download_observed_limiter{limiter=\"active\"} 1"));

    // A gate still wins: it is the reason, and the parked work is its effect.
    let gated = metrics::render_prometheus_metrics(&snapshot, &[], true, &unblocked, &[], 0);
    assert!(gated.contains("weaver_pipeline_download_observed_limiter{limiter=\"gated\"} 1"));
    assert!(gated.contains(
        "weaver_pipeline_download_observed_limiter{limiter=\"infrastructure_unavailable\"} 0"
    ));

    snapshot.parked_infrastructure_work = 0;
    snapshot.download_pressure_state = weaver_server_core::DownloadPressureState::Clear;
    snapshot.download_pressure_reason = weaver_server_core::DownloadPressureReason::None;
    snapshot.download_queue_depth = 0;
    snapshot.articles_in_flight = 0;
    let rendered = metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &[], 0);
    assert!(rendered.contains("weaver_pipeline_download_observed_limiter{limiter=\"idle\"} 1"));

    snapshot.download_queue_depth = 242;
    snapshot.recovery_queue_depth = 242;
    let rendered = metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &[], 0);
    assert!(rendered.contains("weaver_pipeline_download_observed_limiter{limiter=\"idle\"} 1"));
    assert!(
        rendered
            .contains("weaver_pipeline_download_observed_limiter{limiter=\"dispatch_limited\"} 0")
    );

    snapshot.download_queue_depth = 0;
    snapshot.recovery_queue_depth = 0;
    snapshot.download_pressure_state = weaver_server_core::DownloadPressureState::Soft;
    snapshot.download_pressure_reason = weaver_server_core::DownloadPressureReason::Write;
    let rendered = metrics::render_prometheus_metrics(&snapshot, &[], false, &unblocked, &[], 0);
    assert!(rendered.contains("weaver_pipeline_download_observed_limiter{limiter=\"idle\"} 1"));
}

#[test]
fn escapes_prometheus_label_values() {
    assert_eq!(
        metrics::escape_prometheus_label_value("a\"b\\c\nd"),
        "a\\\"b\\\\c\\nd"
    );
}

// The regression that motivated the descriptor rewrite: label sets were
// restated by hand next to the enum they mirrored, so `Scheduled`,
// `queued_post_processing` and `post_processing` were all collected by the
// runtime and then dropped on the floor at scrape time.
#[test]
fn rendered_label_sets_cover_every_enum_variant() {
    let snapshot = populated_metrics_snapshot();
    let jobs = vec![sample_job(42, "Silver Horizon", JobStatus::Downloading)];
    let server_health = vec![sample_server_health()];
    let rendered = metrics::render_prometheus_metrics(
        &snapshot,
        &jobs,
        false,
        &manual_pause_block(),
        &server_health,
        1,
    );
    assert_valid_prometheus_exposition(&rendered);

    let gate_reasons: Vec<&str> = DownloadBlockKind::ALL
        .iter()
        .map(|kind| kind.as_str())
        .collect();
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_gate",
        "reason",
        &gate_reasons,
    );
    assert!(gate_reasons.contains(&"scheduled"));

    let pressure_states: Vec<&str> = weaver_server_core::DownloadPressureState::ALL
        .iter()
        .map(|state| state.as_str())
        .collect();
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_pressure_state",
        "state",
        &pressure_states,
    );

    let pressure_reasons: Vec<&str> = weaver_server_core::DownloadPressureReason::ALL
        .iter()
        .map(|reason| reason.as_str())
        .collect();
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_pressure_reason",
        "reason",
        &pressure_reasons,
    );

    assert_label_set(
        &rendered,
        "weaver_pipeline_jobs",
        "status",
        &weaver_server_core::operations::metrics_store::JOB_STATUS_KEYS,
    );
    // The aggregate gauge covers every status; the per-job state-set carries
    // only the statuses actually held by a job in this render.
    assert_label_set(&rendered, "weaver_job_status", "status", &["downloading"]);

    assert_label_set(
        &rendered,
        "weaver_pipeline_download_observed_limiter",
        "limiter",
        &metrics::OBSERVED_LIMITERS,
    );

    let server_states: Vec<&str> = metrics::ServerStateKind::ALL
        .iter()
        .map(|state| state.as_str())
        .collect();
    assert_label_set(&rendered, "weaver_server_state", "state", &server_states);
    let server_reasons: Vec<&str> = metrics::ServerStateReason::ALL
        .iter()
        .map(|reason| reason.as_str())
        .collect();
    assert_label_set(
        &rendered,
        "weaver_server_state_reason",
        "reason",
        &server_reasons,
    );
}

// Label sets backed by a group of snapshot counters rather than an enum. The
// exporter derives these from exhaustive `match`/tuple lists; this pins the
// three that had drifted.
#[test]
fn rendered_label_sets_cover_every_snapshot_counter() {
    let snapshot = populated_metrics_snapshot();
    let rendered = metrics::render_prometheus_metrics(
        &snapshot,
        &[],
        false,
        &DownloadBlockState::default(),
        &[],
        0,
    );

    assert_label_set(
        &rendered,
        "weaver_pipeline_download_lane_parks_total",
        "reason",
        &["no_work", "pressure", "probe_yield", "error"],
    );
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_lane_refills_total",
        "result",
        &["granted", "parked", "deferred", "saturated"],
    );
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_lane_room_waits_total",
        "event",
        &["held", "woken"],
    );
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_scheduler_handouts_total",
        "kind",
        &["hot", "spill", "probe"],
    );
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_scheduler_hot_blocked_total",
        "clause",
        &[
            "propagation",
            "retention",
            "server_exclusion",
            "backfill",
            "recovery_metadata_bootstrap",
            "provider_priority",
            "uu_cursor",
            "checkpoint",
            "activation",
            "write_buffer",
        ],
    );
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_failures_total",
        "kind",
        &[
            "article_not_found",
            "capacity_unavailable",
            "transient",
            "auth",
            "permanent",
        ],
    );
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_lanes_active",
        "mode",
        &[
            "sequential",
            "pipeline_depth2",
            "pipeline_depth4",
            "pipeline_depth8",
        ],
    );
    assert_label_set(
        &rendered,
        "weaver_pipeline_download_lane_states_active",
        "state",
        &[
            "idle",
            "awaiting_work",
            "binding_server",
            "acquired",
            "issuing",
            "draining",
            "yield_after_batch",
            "parking",
            "recovering",
        ],
    );
}

// Every `JobStatus` variant must land on a label the aggregate gauge also
// emits, or a job silently stops being counted anywhere.
#[test]
fn job_status_labels_cover_every_variant() {
    let statuses = [
        JobStatus::AwaitingQueueScripts,
        JobStatus::Queued,
        JobStatus::Downloading,
        JobStatus::Checking,
        JobStatus::Verifying,
        JobStatus::QueuedRepair,
        JobStatus::Repairing,
        JobStatus::QueuedExtract,
        JobStatus::Extracting,
        JobStatus::Moving,
        JobStatus::QueuedPostProcessing,
        JobStatus::PostProcessing,
        JobStatus::Complete,
        JobStatus::Failed {
            error: weaver_server_core::jobs::job_failure::JobFailure::unclassified("boom"),
        },
        JobStatus::Paused,
    ];
    let keys = weaver_server_core::operations::metrics_store::JOB_STATUS_KEYS;
    assert_eq!(statuses.len(), keys.len());

    let mut produced: Vec<&str> = statuses
        .iter()
        .map(|status| metrics::job_status_label(status))
        .collect();
    produced.sort_unstable();
    let mut expected: Vec<&str> = keys.to_vec();
    expected.sort_unstable();
    assert_eq!(produced, expected);
}

// A job has a series for the articles its lanes hold only while they hold
// one, so a scrape carries at most as many as there are lanes.
#[test]
fn lane_held_articles_render_only_for_jobs_on_a_lane() {
    let snapshot = populated_metrics_snapshot();
    let block = DownloadBlockState::default();
    let jobs = vec![
        sample_job(1, "Silver Horizon", JobStatus::Downloading),
        sample_job(2, "Amber Tide", JobStatus::Verifying),
    ];
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.jobs = &jobs;
    input.lane_held_articles = &[(JobId(1), 5)];
    let rendered = metrics::render_prometheus_metrics_input(&input);
    assert_valid_prometheus_exposition(&rendered);
    assert!(
        rendered
            .lines()
            .any(|line| line == r#"weaver_job_download_lane_held_articles{job_id="1"} 5"#),
        "{rendered}"
    );
    assert_eq!(
        rendered_label_values(
            &rendered,
            "weaver_job_download_lane_held_articles",
            "job_id"
        ),
        vec!["1".to_string()]
    );
}

#[test]
fn per_job_series_knob_controls_job_cardinality() {
    let snapshot = populated_metrics_snapshot();
    let block = DownloadBlockState::default();
    let jobs = vec![
        sample_job(1, "Silver Horizon", JobStatus::Downloading),
        sample_job(2, "Amber Tide", JobStatus::Complete),
        sample_job(
            3,
            "Cobalt Drift",
            JobStatus::Failed {
                error: weaver_server_core::jobs::job_failure::JobFailure::unclassified("boom"),
            },
        ),
    ];

    let job_counts = metrics::JobStatusCounts::from_statuses(jobs.iter().map(|job| &job.status));
    let render_with = |mode| {
        let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
        input.jobs = &jobs;
        input.job_counts = &job_counts;
        input.per_job_series = mode;
        metrics::render_prometheus_metrics_input(&input)
    };

    let active = render_with(weaver_server_core::settings::PerJobSeries::Active);
    assert_valid_prometheus_exposition(&active);
    assert_eq!(
        rendered_label_values(&active, "weaver_job_info", "job_id"),
        vec!["1".to_string()],
        "active mode must drop finished jobs"
    );

    let all = render_with(weaver_server_core::settings::PerJobSeries::All);
    assert_valid_prometheus_exposition(&all);
    assert_eq!(
        rendered_label_values(&all, "weaver_job_info", "job_id"),
        vec!["1".to_string(), "2".to_string(), "3".to_string()]
    );

    let off = render_with(weaver_server_core::settings::PerJobSeries::Off);
    assert_valid_prometheus_exposition(&off);
    assert!(!off.contains("weaver_job_info"));
    assert!(!off.contains("weaver_job_downloaded_bytes"));
    // The aggregate queue mix survives every setting.
    assert!(off.contains("weaver_pipeline_jobs{status=\"downloading\"} 1"));
    assert!(off.contains("weaver_pipeline_jobs{status=\"complete\"} 1"));
    assert!(off.contains("weaver_pipeline_jobs{status=\"failed\"} 1"));
}

#[test]
fn server_state_renders_as_a_state_set_with_reasons() {
    let snapshot = populated_metrics_snapshot();
    let block = DownloadBlockState::default();
    let mut disabled = sample_server_health();
    disabled.state = metrics::ServerStateKind::Disabled;
    disabled.state_reason = metrics::ServerStateReason::AuthFailure;
    disabled.state_until_epoch_seconds = 1_700_000_100.0;
    disabled.disable_count = 4;
    disabled.latency_ms = 250.0;
    disabled.connections_active = 3;

    let rendered =
        metrics::render_prometheus_metrics(&snapshot, &[], false, &block, &[disabled], 0);
    assert_valid_prometheus_exposition(&rendered);

    assert!(rendered.contains(
        "weaver_server_state{server_id=\"7\",server=\"news.example:563\",state=\"disabled\"} 1"
    ));
    assert!(rendered.contains(
        "weaver_server_state{server_id=\"7\",server=\"news.example:563\",state=\"healthy\"} 0"
    ));
    assert!(rendered.contains(
        "weaver_server_state_reason{server_id=\"7\",server=\"news.example:563\",reason=\"auth_failure\"} 1"
    ));
    assert!(rendered.contains(
        "weaver_server_state_until_seconds{server_id=\"7\",server=\"news.example:563\"} 1700000100"
    ));
    assert!(
        rendered.contains(
            "weaver_server_disabled_total{server_id=\"7\",server=\"news.example:563\"} 4"
        )
    );
    assert!(rendered.contains(
        "weaver_server_latency_seconds{server_id=\"7\",server=\"news.example:563\"} 0.25"
    ));
    assert!(rendered.contains(
        "weaver_server_connections_active{server_id=\"7\",server=\"news.example:563\"} 3"
    ));
}

// The collection API's snapshots must reach the exposition intact: the right
// labels, and — for the six histogram families — cumulative `le` buckets with
// a matching `_sum`/`_count`.
#[test]
fn renders_collected_instrumentation_snapshots() {
    let rendered = fully_populated_render();
    assert_valid_prometheus_exposition(&rendered);

    for (kind, count) in [("http", 7), ("tunnel", 5)] {
        let line = format!("weaver_i2p_browsing_requests_total{{kind=\"{kind}\"}} {count}");
        assert!(rendered.contains(&line), "{line}");
    }
    for (used, count, waited) in [("opened", 8, 9000), ("reused", 4, 1200)] {
        for line in [
            format!("weaver_i2p_browsing_answers_total{{use=\"{used}\"}} {count}"),
            format!(
                "weaver_i2p_browsing_answer_wait_milliseconds_total{{use=\"{used}\"}} {waited}"
            ),
        ] {
            assert!(rendered.contains(&line), "{line}");
        }
    }
    for (used, count) in [("opened", 8), ("reused", 4), ("silent", 2)] {
        let line = format!("weaver_i2p_browsing_streams_total{{use=\"{used}\"}} {count}");
        assert!(rendered.contains(&line), "{line}");
    }

    // Per-server attempts: 6 outcomes x recovery true/false, all present.
    assert_label_set(
        &rendered,
        "weaver_server_article_attempts_total",
        "outcome",
        &instr::ServerAttemptOutcomeKind::ALL
            .iter()
            .map(|outcome| outcome.as_str())
            .collect::<Vec<_>>(),
    );
    assert_label_set(
        &rendered,
        "weaver_server_article_attempts_total",
        "recovery",
        &["true", "false"],
    );
    assert_eq!(
        rendered_label_values(&rendered, "weaver_server_article_attempts_total", "server"),
        vec!["news.example:563".to_string()],
        "attempts must join to the health list for their host:port label"
    );
    assert!(rendered.contains(
        "weaver_server_article_attempts_total{server_id=\"7\",server=\"news.example:563\",outcome=\"not_found\",recovery=\"false\"} 11"
    ));
    assert!(rendered.contains(
        "weaver_server_article_attempts_total{server_id=\"7\",server=\"news.example:563\",outcome=\"success\",recovery=\"true\"} 1"
    ));

    // Histogram shape, checked once in full on the per-server latency family.
    for expected in [
        "weaver_server_article_latency_seconds_bucket{server_id=\"7\",server=\"news.example:563\",le=\"0.1\"} 2",
        "weaver_server_article_latency_seconds_bucket{server_id=\"7\",server=\"news.example:563\",le=\"1\"} 5",
        "weaver_server_article_latency_seconds_bucket{server_id=\"7\",server=\"news.example:563\",le=\"+Inf\"} 6",
        "weaver_server_article_latency_seconds_sum{server_id=\"7\",server=\"news.example:563\"} 4.5",
        "weaver_server_article_latency_seconds_count{server_id=\"7\",server=\"news.example:563\"} 6",
    ] {
        assert!(rendered.contains(expected), "missing {expected:?}");
    }

    // Every histogram family declares TYPE histogram and lands its +Inf bucket.
    for family in [
        "weaver_server_article_latency_seconds",
        "weaver_job_duration_seconds",
        "weaver_job_stage_duration_seconds",
        "weaver_pipeline_turn_duration_seconds",
        "weaver_pipeline_decode_task_duration_seconds",
        "weaver_pipeline_extract_member_duration_seconds",
        "weaver_db_op_duration_seconds",
        "weaver_db_wal_checkpoint_duration_seconds",
        "weaver_db_statement_duration_seconds",
        "weaver_http_request_duration_seconds",
    ] {
        assert!(
            rendered.contains(&format!("# TYPE {family} histogram\n")),
            "{family} is not declared a histogram"
        );
        assert!(
            rendered.contains(&format!("{family}_bucket")),
            "{family} emitted no buckets"
        );
    }

    // Job lifecycle.
    assert!(rendered.contains("weaver_jobs_submitted_total{origin=\"api\",category=\"tv\"} 5"));
    assert!(rendered.contains("weaver_jobs_finished_total{result=\"complete\",category=\"tv\"} 4"));
    assert_label_set(
        &rendered,
        "weaver_job_duration_seconds_bucket",
        "result",
        &instr::JobResultKind::ALL
            .iter()
            .map(|result| result.as_str())
            .collect::<Vec<_>>(),
    );
    assert_label_set(
        &rendered,
        "weaver_job_stage_duration_seconds_bucket",
        "stage",
        &instr::JobStageKind::ALL
            .iter()
            .map(|stage| stage.as_str())
            .collect::<Vec<_>>(),
    );
    assert_label_set(
        &rendered,
        "weaver_verifications_total",
        "result",
        &instr::VerificationOutcomeKind::ALL
            .iter()
            .map(|outcome| outcome.as_str())
            .collect::<Vec<_>>(),
    );
    assert_label_set(
        &rendered,
        "weaver_repairs_total",
        "result",
        &instr::StageOutcomeKind::ALL
            .iter()
            .map(|outcome| outcome.as_str())
            .collect::<Vec<_>>(),
    );
    assert!(rendered.contains("weaver_repair_slices_repaired_total 17"));
    assert!(rendered.contains("weaver_files_missing_total 6"));
    assert!(rendered.contains("weaver_missing_segments_total 61"));
    // An uncategorised job renders as the empty category rather than vanishing.
    assert!(rendered.contains("weaver_bytes_downloaded_by_category_total{category=\"tv\"} 4096"));
    assert!(rendered.contains("weaver_bytes_downloaded_by_category_total{category=\"\"} 512"));

    // Database runtime.
    assert!(rendered.contains("weaver_db_runtime_info{engine=\"sqlite\"} 1"));
    assert!(rendered.contains("weaver_db_runtime_concurrency 1"));
    assert!(rendered.contains("weaver_db_runtime_in_flight 2"));
    assert!(rendered.contains("weaver_db_runtime_blocked_submissions_total 9"));
    assert!(rendered.contains("weaver_db_op_duration_seconds_count{engine=\"sqlite\"} 6"));
    assert!(rendered.contains("weaver_db_wal_checkpoint_passes_total 31"));
    assert!(rendered.contains("weaver_db_wal_checkpoint_passes_incomplete_total 12"));
    assert!(rendered.contains("weaver_db_wal_checkpoint_busy_total 3"));
    assert!(rendered.contains("weaver_db_wal_restarts_total 17"));
    assert!(rendered.contains("weaver_db_wal_checkpoint_duration_seconds_count 6"));
    assert!(rendered.contains("weaver_db_wal_log_frames 785"));
    assert!(rendered.contains("weaver_db_wal_checkpointed_frames 19"));
    assert!(rendered.contains("weaver_db_wal_checkpoint_copied_frames 0"));
    assert!(rendered.contains("weaver_db_wal_bytes 3218032"));
    assert!(rendered.contains("weaver_db_statement_duration_seconds_count 6"));

    // Process collector names are deliberately unprefixed.
    assert!(rendered.contains("process_cpu_seconds_total 12.5"));
    assert!(rendered.contains("process_resident_memory_bytes 67108864"));
    assert!(rendered.contains("process_virtual_memory_bytes 536870912"));
    assert!(rendered.contains("process_open_fds 48"));
    assert!(rendered.contains("process_max_fds 1024"));
    assert!(rendered.contains("process_threads 16"));
    assert!(rendered.contains("process_start_time_seconds 1600000000"));
    // The exporter's own start time is a separate, still-supported series.
    assert!(rendered.contains("weaver_start_time_seconds 1700000000"));

    // Disk.
    assert!(rendered.contains(
        "weaver_disk_total_bytes{role=\"complete\",path=\"/var/lib/weaver/complete\"} 2000000"
    ));
    assert!(rendered.contains(
        "weaver_disk_available_bytes{role=\"complete\",path=\"/var/lib/weaver/complete\"} 50000"
    ));

    // Volumes: a measured one carries its rate, an unmeasured one does not.
    assert!(rendered.contains("weaver_volume_written_bytes_total{volume=\"/mnt/nas\"} 8000000"));
    assert!(rendered.contains("weaver_volume_write_seconds_total{volume=\"/mnt/nas\"} 2.5"));
    assert!(
        rendered.contains("weaver_volume_write_rate_bytes_per_second{volume=\"/mnt/nas\"} 3200000")
    );
    assert!(rendered.contains("weaver_volume_buffered_bytes{volume=\"/mnt/nas\"} 65536"));
    assert!(rendered.contains("weaver_volume_arrived_bytes{volume=\"/mnt/nas\"} 4096"));
    assert!(rendered.contains("weaver_volume_counted_bytes{volume=\"/mnt/nas\"} 69632"));
    assert!(rendered.contains("weaver_volume_carried_bytes{volume=\"/mnt/nas\"} 32768"));
    assert!(rendered.contains("weaver_volume_counted_peak_bytes{volume=\"/mnt/nas\"} 900000"));
    // Held bytes in RAM against the hold limit, process-wide.
    assert!(rendered.contains("\nweaver_holds_resident_bytes 3000\n"));
    assert!(rendered.contains("\nweaver_holds_resident_limit_bytes 4096\n"));
    assert!(rendered.contains("\nweaver_holds_resident_peak_bytes 4500\n"));
    assert!(rendered.contains("\nweaver_holds_resident_past_limit_bytes_total 404\n"));
    // A sized volume carries its limits; one not sized yet carries neither.
    assert!(rendered.contains("weaver_volume_buffer_limit_bytes{volume=\"/mnt/nas\"} 1000000"));
    assert!(rendered.contains("weaver_volume_buffer_soft_limit_bytes{volume=\"/mnt/nas\"} 700000"));
    assert!(!rendered.contains("weaver_volume_buffer_limit_bytes{volume=\"/mnt/scratch\"}"));
    assert!(!rendered.contains("weaver_volume_buffer_soft_limit_bytes{volume=\"/mnt/scratch\"}"));
    assert!(rendered.contains("weaver_volume_write_calls_total{volume=\"/mnt/nas\"} 120"));
    assert!(rendered.contains("weaver_volume_write_seeks_total{volume=\"/mnt/nas\"} 9"));
    assert!(rendered.contains("weaver_volume_write_seeks_total{volume=\"/mnt/scratch\"} 0"));
    for (row, value) in [
        ("weaver_volume_writer_batches_total", "40"),
        ("weaver_volume_writer_operations_total", "130"),
        ("weaver_volume_writer_failed_operations_total", "2"),
        ("weaver_volume_writer_abandoned_operations_total", "5"),
        ("weaver_volume_writer_threads_total", "1"),
        ("weaver_volume_writer_woken_total", "4"),
        ("weaver_volume_loop_reads_total", "6"),
        ("weaver_volume_loop_read_seconds_total", "0.75"),
        ("weaver_volume_aside_waits_total", "4"),
        ("weaver_volume_aside_wait_seconds_total", "2"),
        ("weaver_volume_writer_opens_total", "11"),
        ("weaver_volume_writer_open_seconds_total", "0.5"),
        ("weaver_volume_writer_open_creates_total", "11"),
        ("weaver_volume_writer_open_create_seconds_total", "0.25"),
        ("weaver_volume_writer_open_sparse_marks_total", "10"),
        (
            "weaver_volume_writer_open_sparse_mark_seconds_total",
            "0.125",
        ),
        ("weaver_volume_writer_open_length_sets_total", "4"),
        (
            "weaver_volume_writer_open_length_set_seconds_total",
            "0.075",
        ),
        ("weaver_volume_writer_length_sets_total", "3"),
        ("weaver_volume_writer_length_set_seconds_total", "1.25"),
        ("weaver_volume_writer_length_sets_skipped_total", "8"),
        ("weaver_volume_writer_closes_total", "10"),
        ("weaver_volume_writer_close_seconds_total", "0.25"),
        ("weaver_volume_writer_write_outs_total", "7"),
        ("weaver_volume_writer_write_out_seconds_total", "1.75"),
    ] {
        let line = format!("{row}{{volume=\"/mnt/nas\"}} {value}");
        assert!(rendered.contains(&line), "{line}");
    }
    // The loop's waits on a volume, by what it waited for and where the
    // wait was made from: two settles from two sites are counted apart.
    for (kind, site, waits, seconds) in [
        ("read", "leaf_write", "1", "0.25"),
        ("settle", "leaf_release", "1", "0.5"),
        ("settle", "tail", "1", "0.75"),
    ] {
        let labels = format!("volume=\"/mnt/nas\",kind=\"{kind}\",site=\"{site}\"");
        let line = format!("weaver_volume_loop_waits_total{{{labels}}} {waits}");
        assert!(rendered.contains(&line), "{line}");
        let line = format!("weaver_volume_loop_wait_seconds_total{{{labels}}} {seconds}");
        assert!(rendered.contains(&line), "{line}");
    }
    // A kind or site the loop never waited at has no series.
    assert!(
        !rendered.contains("weaver_volume_loop_waits_total{volume=\"/mnt/nas\",kind=\"budget\"")
    );
    assert!(!rendered.contains("weaver_volume_loop_waits_total{volume=\"/mnt/scratch\""));
    assert!(rendered.contains("weaver_volume_written_bytes_total{volume=\"/mnt/scratch\"} 0"));
    assert!(
        !rendered.contains("weaver_volume_write_rate_bytes_per_second{volume=\"/mnt/scratch\"}")
    );
    // What is being written now sits beside what the volume takes, and is
    // absent for a volume nothing is written to.
    assert!(
        rendered.contains(
            "weaver_volume_write_throughput_bytes_per_second{volume=\"/mnt/nas\"} 1100000"
        )
    );
    assert!(
        !rendered
            .contains("weaver_volume_write_throughput_bytes_per_second{volume=\"/mnt/scratch\"}")
    );

    // HTTP.
    assert!(rendered.contains(
        "weaver_http_requests_total{route=\"/graphql\",method=\"POST\",status=\"200\"} 42"
    ));
    assert!(rendered.contains(
        "weaver_http_requests_total{route=\"/api/login\",method=\"POST\",status=\"401\"} 3"
    ));
    assert!(rendered.contains("weaver_http_request_duration_seconds_count{route=\"/graphql\"} 6"));
}

// Collection surfaces that have not measured anything must be absent, not
// zero: "this stage was never timed" and "this stage always took no time" are
// different facts and must not render identically.
#[test]
fn absent_instrumentation_omits_its_families() {
    let snapshot = populated_metrics_snapshot();
    let block = DownloadBlockState::default();

    // Nothing supplied at all.
    let bare = metrics::render_prometheus_metrics_input(&metrics::PrometheusRenderInput::new(
        &snapshot, &block,
    ));
    assert_valid_prometheus_exposition(&bare);
    for family in [
        "weaver_server_article_attempts_total",
        "weaver_server_article_latency_seconds",
        "weaver_jobs_submitted_total",
        "weaver_job_duration_seconds",
        "weaver_pipeline_turn_duration_seconds",
        "weaver_db_runtime_info",
        "weaver_db_wal_checkpoint_passes_total",
        "weaver_db_wal_bytes",
        "weaver_db_statement_duration_seconds",
        "process_cpu_seconds_total",
        "process_start_time_seconds",
        "weaver_disk_total_bytes",
        "weaver_volume_written_bytes_total",
        "weaver_http_requests_total",
    ] {
        assert!(!bare.contains(family), "{family} should be absent");
    }

    // Pipeline histograms present, but the two optional stages unmeasured.
    let pipeline = instr::PipelineHistogramsSnapshot {
        turn_duration: sample_histogram(),
        decode_task_duration: None,
        extract_member_duration: None,
    };
    // Likewise a process sample where the platform answered nothing.
    let process = instr::ProcessMetricsSnapshot::default();
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.pipeline_histograms = Some(&pipeline);
    input.process = Some(&process);
    input.start_time_seconds = 1_700_000_000.0;
    let partial = metrics::render_prometheus_metrics_input(&input);
    assert_valid_prometheus_exposition(&partial);

    assert!(partial.contains("weaver_pipeline_turn_duration_seconds_bucket"));
    assert!(!partial.contains("weaver_pipeline_decode_task_duration_seconds"));
    assert!(!partial.contains("weaver_pipeline_extract_member_duration_seconds"));

    for family in [
        "process_cpu_seconds_total",
        "process_resident_memory_bytes",
        "process_virtual_memory_bytes",
        "process_open_fds",
        "process_max_fds",
        "process_threads",
    ] {
        assert!(!partial.contains(family), "{family} should be absent");
    }
    // Start time is the one process series with a usable fallback.
    assert!(partial.contains("process_start_time_seconds 1700000000"));
}

// Each torrent's series follow the per-job knob: `Active` gives them to a
// torrent at work and to no seeding or stopped one, `All` to every torrent,
// `Off` to none. The trackers' series go with their torrent's. What carries
// no job is the same under every setting, and the count by state is of
// every torrent.
#[test]
fn per_job_series_knob_controls_torrent_cardinality() {
    use weaver_server_core::settings::PerJobSeries;
    use weaver_server_core::torrents::TorrentState;

    let mut torrents = sample_torrent_metrics();
    let published = std::sync::Arc::make_mut(&mut torrents.published);
    assert_eq!(published.torrents[0].state, TorrentState::Seeding);
    assert!(!published.torrents[0].trackers.is_empty());
    let mut stopped = published.torrents[0].clone();
    stopped.job_id = JobId(9);
    stopped.state = TorrentState::Stopped;
    published.torrents.push(stopped);
    let mut downloading = published.torrents[0].clone();
    downloading.job_id = JobId(10);
    downloading.state = TorrentState::Downloading;
    published.torrents.push(downloading);
    let count = published.torrents.len() as u64;
    let render_with = |mode| {
        let mut encoder = metrics::Encoder::new();
        metrics::render_torrents(&mut encoder, &torrents, mode);
        encoder.finish()
    };
    let jobs = |rendered: &str, family: &str| rendered_label_values(rendered, family, "job_id");

    // 7 seeds, 8 fetches its metadata and has no tracker yet, 9 is stopped,
    // 10 downloads.
    let active = render_with(PerJobSeries::Active);
    assert_valid_prometheus_exposition(&active);
    assert_eq!(jobs(&active, "weaver_torrent_state"), ["8", "10"]);
    assert_eq!(
        jobs(&active, "weaver_torrent_uploaded_bytes_total"),
        ["8", "10"]
    );
    assert_eq!(jobs(&active, "weaver_torrent_tracker_status"), ["10"]);
    assert!(
        !active.contains(r#"job_id="7""#),
        "a seeding torrent has no series"
    );
    assert!(
        !active.contains(r#"job_id="9""#),
        "a stopped torrent has no series"
    );

    let all = render_with(PerJobSeries::All);
    assert_valid_prometheus_exposition(&all);
    assert_eq!(jobs(&all, "weaver_torrent_state"), ["7", "8", "9", "10"]);
    assert_eq!(
        jobs(&all, "weaver_torrent_tracker_status"),
        ["7", "9", "10"]
    );

    let off = render_with(PerJobSeries::Off);
    assert_valid_prometheus_exposition(&off);
    assert!(!off.contains("job_id="));

    // The route's totals, the count by state and the event counters: the
    // same lines under every setting.
    let jobless = |rendered: &str| -> Vec<String> {
        rendered
            .lines()
            .filter(|line| !line.starts_with('#') && !line.contains("job_id="))
            .map(str::to_owned)
            .collect()
    };
    assert!(
        jobless(&off)
            .iter()
            .any(|line| line.starts_with("weaver_torrent_session_"))
    );
    assert_eq!(jobless(&active), jobless(&off));
    assert_eq!(jobless(&all), jobless(&off));

    for rendered in [&active, &all, &off] {
        let by_state: Vec<u64> = rendered
            .lines()
            .filter(|line| line.starts_with("weaver_torrents{"))
            .map(|line| line.rsplit(' ').next().unwrap().parse().unwrap())
            .collect();
        assert_eq!(by_state.iter().sum::<u64>(), count);
        // Every state of every route, the held route's zeros included.
        assert_eq!(
            by_state.len(),
            published_routes(&torrents)
                * weaver_server_core::torrents::metrics::TORRENT_STATES.len()
        );
    }
    for (state, expected) in [
        ("seeding", 1),
        ("fetching_metadata", 1),
        ("stopped", 1),
        ("downloading", 1),
        ("paused", 0),
    ] {
        let line =
            format!(r#"weaver_torrents{{route="00aa11bb22cc33dd",state="{state}"}} {expected}"#);
        assert!(off.lines().any(|rendered| rendered == line), "{line}");
    }
}

fn published_routes(torrents: &weaver_server_core::torrents::metrics::TorrentMetrics) -> usize {
    torrents.published.sessions.len()
}

// Under `Active` a torrent has series of its own in exactly the states in
// which it works on its own data.
#[test]
fn active_gives_series_only_to_torrents_at_work() {
    use weaver_server_core::settings::PerJobSeries;
    use weaver_server_core::torrents::TorrentState;
    use weaver_server_core::torrents::metrics::TORRENT_STATES;

    let mut torrents = sample_torrent_metrics();
    let published = std::sync::Arc::make_mut(&mut torrents.published);
    let seed = published.torrents[0].clone();
    published.torrents = TORRENT_STATES
        .iter()
        .enumerate()
        .map(|(at, state)| {
            let mut torrent = seed.clone();
            torrent.job_id = JobId(100 + at as u64);
            torrent.state = *state;
            torrent
        })
        .collect();
    let mut encoder = metrics::Encoder::new();
    metrics::render_torrents(&mut encoder, &torrents, PerJobSeries::Active);
    let rendered = encoder.finish();

    let at_work = [
        TorrentState::FetchingMetadata,
        TorrentState::CheckingFiles,
        TorrentState::Downloading,
        TorrentState::Stalled,
        TorrentState::Moving,
    ];
    let expected: Vec<String> = TORRENT_STATES
        .iter()
        .enumerate()
        .filter(|(_, state)| at_work.contains(state))
        .map(|(at, _)| (100 + at).to_string())
        .collect();
    for family in ["weaver_torrent_state", "weaver_torrent_tracker_status"] {
        assert_eq!(
            rendered_label_values(&rendered, family, "job_id"),
            expected,
            "{family}"
        );
    }
}

#[test]
fn shared_webrtc_budgets_are_counted_once_across_open_routes() {
    let mut torrents = sample_torrent_metrics();
    let published = std::sync::Arc::make_mut(&mut torrents.published);
    let mut second = published.sessions[0].clone();
    second.route = "1234567890abcdef".into();
    published.sessions.push(second);
    let mut encoder = metrics::Encoder::new();
    metrics::render_torrents(
        &mut encoder,
        &torrents,
        weaver_server_core::settings::PerJobSeries::All,
    );
    let rendered = encoder.finish();
    assert_valid_prometheus_exposition(&rendered);
    for sample in [
        r#"weaver_torrent_webrtc_budget_bytes{pool="receive"} 16384"#,
        r#"weaver_torrent_webrtc_budget_slots{pool="offer"} 3"#,
        r#"weaver_torrent_webrtc_budget_limit_slots{pool="offer"} 16384"#,
        r#"weaver_torrent_webrtc_budget_denials_total{pool="receive"} 2"#,
    ] {
        assert_eq!(
            rendered.lines().filter(|line| *line == sample).count(),
            1,
            "{sample}"
        );
    }
    assert!(!rendered.contains(r#"budget_bytes{pool="offer"}"#));
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("weaver_torrent_webrtc_setup_duration_seconds_count{"))
            .count(),
        4
    );
}

#[test]
fn renders_prometheus_metrics_for_torrents_trackers_and_sessions() {
    let torrents = sample_torrent_metrics();
    let rendered = {
        let mut encoder = metrics::Encoder::new();
        metrics::render_torrents(
            &mut encoder,
            &torrents,
            weaver_server_core::settings::PerJobSeries::All,
        );
        encoder.finish()
    };
    assert_valid_prometheus_exposition(&rendered);
    assert_eq!(interleaved_family(&rendered), None, "{rendered}");

    const SEEDING: &str = r#"job_id="7",category="linux",route="00aa11bb22cc33dd""#;
    const MAGNET: &str = r#"job_id="8",category="",route="00aa11bb22cc33dd""#;
    const TRACKER: &str =
        r#"job_id="7",category="linux",route="00aa11bb22cc33dd",tracker="tracker.example""#;
    const BACKUP: &str =
        r#"job_id="7",category="linux",route="00aa11bb22cc33dd",tracker="backup.example""#;
    const ROUTE: &str = r#"route="00aa11bb22cc33dd""#;
    const HELD: &str = r#"route="ff00ee11dd22cc33""#;
    let expected = [
        format!(r#"weaver_torrent_state{{{SEEDING},state="seeding"}} 1"#),
        format!(r#"weaver_torrent_state{{{SEEDING},state="downloading"}} 0"#),
        format!(r#"weaver_torrent_state{{{MAGNET},state="fetching_metadata"}} 1"#),
        format!("weaver_torrent_have_bytes{{{SEEDING}}} 4096"),
        format!("weaver_torrent_total_bytes{{{SEEDING}}} 8192"),
        format!("weaver_torrent_wanted_bytes{{{SEEDING}}} 4096"),
        format!("weaver_torrent_pieces{{{SEEDING}}} 8"),
        format!("weaver_torrent_pieces_have{{{SEEDING}}} 4"),
        format!("weaver_torrent_downloaded_bytes_total{{{SEEDING}}} 5000"),
        format!("weaver_torrent_uploaded_bytes_total{{{SEEDING}}} 12500"),
        format!(r#"weaver_torrent_wasted_bytes_total{{{SEEDING},reason="hash_failed"}} 1024"#),
        format!(r#"weaver_torrent_wasted_bytes_total{{{SEEDING},reason="redundant"}} 16"#),
        format!("weaver_torrent_active_seconds_total{{{SEEDING}}} 900"),
        format!("weaver_torrent_active_seconds_total{{{MAGNET}}} 12"),
        format!("weaver_torrent_seeding_seconds_total{{{SEEDING}}} 600"),
        format!("weaver_torrent_consecutive_seeding_seconds{{{SEEDING}}} 300"),
        format!("weaver_torrent_download_bytes_per_second{{{SEEDING}}} 0"),
        format!("weaver_torrent_upload_bytes_per_second{{{SEEDING}}} 2048"),
        format!("weaver_torrent_ratio{{{SEEDING}}} 2.5"),
        format!(r#"weaver_torrent_peers{{{SEEDING},state="established"}} 6"#),
        format!(r#"weaver_torrent_peers{{{SEEDING},state="connecting"}} 2"#),
        format!(r#"weaver_torrent_peers{{{MAGNET},state="connecting"}} 3"#),
        format!("weaver_torrent_peer_seeders{{{SEEDING}}} 1"),
        format!(
            r#"weaver_torrent_route_leg{{{SEEDING},consumer="torrent:category:3",position="1"}} 1"#
        ),
        format!(r#"weaver_torrent_metadata_fetch_phase{{{MAGNET},phase="discovery"}} 1"#),
        format!(r#"weaver_torrent_metadata_fetch_phase{{{MAGNET},phase="trackers"}} 0"#),
        format!(r#"weaver_torrent_seeding_goal{{{SEEDING},goal="ratio"}} 3"#),
        format!(r#"weaver_torrent_seeding_goal{{{SEEDING},goal="seed_seconds"}} 3600"#),
        format!(r#"weaver_torrent_seeding_goal_remaining{{{SEEDING},goal="ratio"}} 0.5"#),
        format!(r#"weaver_torrent_seeding_goal_remaining{{{SEEDING},goal="seed_seconds"}} 3000"#),
        format!("weaver_torrent_seeding_goals_met{{{SEEDING}}} 0"),
        format!("weaver_torrent_seeding_goals_met{{{MAGNET}}} 0"),
        format!(r#"weaver_torrent_tracker_status{{{TRACKER},status="working"}} 1"#),
        format!(r#"weaver_torrent_tracker_status{{{BACKUP},status="unreachable"}} 1"#),
        format!(r#"weaver_torrent_tracker_status{{{BACKUP},status="working"}} 0"#),
        format!("weaver_torrent_tracker_last_announce_timestamp_seconds{{{TRACKER}}} 1700000000"),
        format!("weaver_torrent_tracker_next_announce_timestamp_seconds{{{TRACKER}}} 1700001800.5"),
        format!("weaver_torrent_tracker_announce_interval_seconds{{{TRACKER}}} 1800"),
        format!(r#"weaver_torrent_tracker_swarm_peers{{{TRACKER},role="seeders"}} 40"#),
        format!(r#"weaver_torrent_tracker_swarm_peers{{{TRACKER},role="leechers"}} 3"#),
        format!("weaver_torrent_tracker_swarm_completed{{{TRACKER}}} 912"),
        format!("weaver_torrent_tracker_consecutive_failures{{{TRACKER}}} 0"),
        format!("weaver_torrent_tracker_consecutive_failures{{{BACKUP}}} 4"),
        format!("weaver_torrent_session_open{{{ROUTE}}} 1"),
        format!("weaver_torrent_session_open{{{HELD}}} 0"),
        format!("weaver_torrent_session_listening{{{ROUTE}}} 1"),
        format!("weaver_torrent_session_listen_port{{{ROUTE}}} 6881"),
        format!("weaver_torrent_session_external_addresses{{{ROUTE}}} 1"),
        format!("weaver_torrent_session_uptime_seconds{{{ROUTE}}} 1200"),
        format!("weaver_torrent_utp_delay_samples_above_target_total{{{ROUTE}}} 11"),
        format!("weaver_torrent_utp_delay_samples_below_target_total{{{ROUTE}}} 12"),
        format!("weaver_torrent_utp_packets_lost_total{{{ROUTE}}} 13"),
        format!("weaver_torrent_utp_timeouts_total{{{ROUTE}}} 14"),
        format!("weaver_torrent_utp_invalid_packets_total{{{ROUTE}}} 15"),
        format!("weaver_torrent_utp_redundant_packets_total{{{ROUTE}}} 16"),
        format!("weaver_torrent_utp_immediate_acks_total{{{ROUTE}}} 17"),
        format!("weaver_torrent_utp_delayed_acks_total{{{ROUTE}}} 18"),
        format!("weaver_torrent_utp_window_update_acks_total{{{ROUTE}}} 19"),
        format!("weaver_torrent_utp_ack_packets_sent_total{{{ROUTE}}} 20"),
        format!("weaver_torrent_utp_data_packets_received_total{{{ROUTE}}} 21"),
        format!("weaver_torrent_utp_data_packets_sent_total{{{ROUTE}}} 28"),
        format!("weaver_torrent_utp_control_packets_sent_total{{{ROUTE}}} 22"),
        format!("weaver_torrent_utp_send_window_exhausted_total{{{ROUTE}}} 23"),
        format!("weaver_torrent_utp_data_retransmissions_total{{{ROUTE}}} 24"),
        format!("weaver_torrent_utp_duplicate_acks_received_total{{{ROUTE}}} 25"),
        format!("weaver_torrent_utp_out_of_order_packets_total{{{ROUTE}}} 26"),
        format!("weaver_torrent_utp_streams_given_up_total{{{ROUTE}}} 29"),
        format!("weaver_torrent_utp_receive_drains_total{{{ROUTE}}} 30"),
        format!("weaver_torrent_utp_streams_marked_total{{{ROUTE}}} 31"),
        format!("weaver_torrent_utp_drain_marks_with_packets_queued_total{{{ROUTE}}} 32"),
        format!("weaver_torrent_utp_acks_with_sack_total{{{ROUTE}}} 33"),
        format!("weaver_torrent_utp_data_packets_with_sack_total{{{ROUTE}}} 34"),
        format!("weaver_torrent_utp_sack_bytes_sent_total{{{ROUTE}}} 35"),
        format!("weaver_torrent_utp_sacks_received_total{{{ROUTE}}} 36"),
        format!("weaver_torrent_utp_sack_bits_received_total{{{ROUTE}}} 37"),
        format!("weaver_torrent_utp_duplicate_acks_sent_total{{{ROUTE}}} 38"),
        format!("weaver_torrent_utp_receive_cuts_total{{{ROUTE}}} 39"),
        format!("weaver_torrent_utp_send_runs_total{{{ROUTE}}} 40"),
        format!("weaver_torrent_utp_send_run_datagrams_total{{{ROUTE}}} 41"),
        format!("weaver_torrent_utp_send_run_errors_total{{{ROUTE}}} 42"),
        format!("weaver_torrent_utp_receive_calls_total{{{ROUTE}}} 43"),
        format!("weaver_torrent_utp_receive_call_datagrams_total{{{ROUTE}}} 44"),
        format!("weaver_torrent_utp_send_batches_total{{{ROUTE}}} 45"),
        format!("weaver_torrent_utp_send_batch_datagrams_total{{{ROUTE}}} 46"),
        format!("weaver_torrent_utp_datagrams_too_long_total{{{ROUTE}}} 47"),
        format!("weaver_torrent_utp_send_batch_errors_total{{{ROUTE}}} 48"),
        format!("weaver_torrent_utp_max_congestion_window_bytes{{{ROUTE}}} 27"),
        format!(r#"weaver_torrent_disk_calls_total{{{ROUTE},operation="piece_write"}} 39"#),
        format!(r#"weaver_torrent_disk_calls_total{{{ROUTE},operation="upload_read_utp"}} 0"#),
        format!(r#"weaver_torrent_disk_bytes_total{{{ROUTE},operation="piece_write"}} 4096000"#),
        format!(r#"weaver_torrent_disk_seconds_total{{{ROUTE},operation="piece_write"}} 1.5"#),
        format!(r#"weaver_torrent_disk_calls_in_flight{{{ROUTE},operation="piece_write"}} 1"#),
        format!(r#"weaver_torrent_disk_calls_in_flight_max{{{ROUTE},operation="piece_write"}} 3"#),
        format!(r#"weaver_torrent_disk_upload_read_blocks_total{{{ROUTE},transport="tcp"}} 64"#),
        format!(r#"weaver_torrent_disk_upload_read_blocks_total{{{ROUTE},transport="utp"}} 32"#),
        format!("weaver_torrent_disk_permit_acquisitions_total{{{ROUTE}}} 50"),
        format!("weaver_torrent_disk_permit_waits_total{{{ROUTE}}} 7"),
        format!("weaver_torrent_disk_permit_wait_seconds_total{{{ROUTE}}} 0.25"),
        format!("weaver_torrent_disk_permits_in_use{{{ROUTE}}} 3"),
        format!("weaver_torrent_disk_permits{{{ROUTE}}} 8"),
        format!("weaver_torrent_disk_read_jobs_queued{{{ROUTE}}} 2"),
        format!("weaver_torrent_disk_piece_check_waits_total{{{ROUTE}}} 40"),
        format!("weaver_torrent_disk_piece_check_wait_seconds_total{{{ROUTE}}} 2"),
        format!("weaver_torrent_disk_hash_jobs_queued{{{ROUTE}}} 1"),
        format!("weaver_torrent_disk_hash_busy_seconds_total{{{ROUTE}}} 3.5"),
        format!("weaver_torrent_disk_pieces_waiting{{{ROUTE}}} 5"),
        format!("weaver_torrent_disk_piece_bytes_waiting{{{ROUTE}}} 5242880"),
        format!(
            r#"weaver_torrent_peer_socket_calls_total{{{ROUTE},transport="tcp",direction="in"}} 100"#
        ),
        format!(
            r#"weaver_torrent_peer_socket_calls_total{{{ROUTE},transport="tcp",direction="out"}} 60"#
        ),
        format!(r#"weaver_torrent_peer_request_writes_total{{{ROUTE},transport="tcp"}} 12"#),
        format!(r#"weaver_torrent_peer_requests_sent_total{{{ROUTE},transport="tcp"}} 96"#),
        format!("weaver_torrent_peer_read_buffer_growths_total{{{ROUTE}}} 6"),
        format!("weaver_torrent_peer_batch_buffers{{{ROUTE}}} 2"),
        format!("weaver_torrent_peer_receive_buffers{{{ROUTE}}} 3"),
        format!(r#"weaver_torrent_session_received_bytes_total{{{ROUTE},kind="payload"}} 5000"#),
        format!(r#"weaver_torrent_session_received_bytes_total{{{ROUTE},kind="protocol"}} 700"#),
        format!(r#"weaver_torrent_session_sent_bytes_total{{{ROUTE},kind="payload"}} 12500"#),
        format!(r#"weaver_torrent_session_sent_bytes_total{{{ROUTE},kind="protocol"}} 900"#),
        format!(
            r#"weaver_torrent_session_blocked_connections_total{{{ROUTE},direction="incoming"}} 2"#
        ),
        format!(
            r#"weaver_torrent_session_blocked_connections_total{{{ROUTE},direction="outgoing"}} 5"#
        ),
        format!(r#"weaver_torrent_session_peers{{{ROUTE},state="established"}} 6"#),
        format!(r#"weaver_torrent_session_peers{{{ROUTE},state="queued"}} 9"#),
        format!(r#"weaver_torrent_session_peers{{{ROUTE},state="not_needed"}} 1"#),
        format!(
            r#"weaver_torrent_session_connect_attempts_total{{{ROUTE},transport="tcp",family="v4"}} 30"#
        ),
        format!(
            r#"weaver_torrent_session_connect_results_total{{{ROUTE},transport="tcp",family="v4",result="succeeded"}} 20"#
        ),
        format!(
            r#"weaver_torrent_session_connect_results_total{{{ROUTE},transport="tcp",family="v4",result="refused"}} 3"#
        ),
        format!(
            r#"weaver_torrent_session_connect_results_total{{{ROUTE},transport="tcp",family="v4",result="timed_out"}} 4"#
        ),
        format!(
            r#"weaver_torrent_session_connect_results_total{{{ROUTE},transport="tcp",family="v4",result="unreachable"}} 1"#
        ),
        format!(
            r#"weaver_torrent_session_connect_results_total{{{ROUTE},transport="tcp",family="v4",result="failed"}} 2"#
        ),
        format!(
            r#"weaver_torrent_session_connect_results_total{{{ROUTE},transport="utp",family="v4",result="failed"}} 5"#
        ),
        format!(r#"weaver_torrent_webrtc_events_total{{{ROUTE},event="offers_sent"}} 4"#),
        format!(r#"weaver_torrent_webrtc_connections{{{ROUTE},state="open"}} 2"#),
        format!(r#"weaver_torrent_webrtc_candidates{{{ROUTE},source="stun"}} 1"#),
        format!(r#"weaver_torrent_webrtc_resources{{{ROUTE},resource="offers_pending"}} 3"#),
        format!(r#"weaver_torrent_webrtc_datagrams_total{{{ROUTE},direction="received"}} 7"#),
        format!(r#"weaver_torrent_webrtc_udp_bytes_total{{{ROUTE},direction="sent"}} 1234"#),
        format!(r#"weaver_torrent_webrtc_stream_bytes_total{{{ROUTE},direction="sent"}} 987"#),
        format!(
            r#"weaver_torrent_webrtc_setup_duration_seconds_bucket{{{ROUTE},role="offerer",le="0.1"}} 0"#
        ),
        format!(
            r#"weaver_torrent_webrtc_setup_duration_seconds_bucket{{{ROUTE},role="offerer",le="0.25"}} 2"#
        ),
        format!(
            r#"weaver_torrent_webrtc_setup_duration_seconds_bucket{{{ROUTE},role="offerer",le="1"}} 2"#
        ),
        format!(
            r#"weaver_torrent_webrtc_setup_duration_seconds_bucket{{{ROUTE},role="offerer",le="2.5"}} 3"#
        ),
        format!(
            r#"weaver_torrent_webrtc_setup_duration_seconds_bucket{{{ROUTE},role="offerer",le="30"}} 3"#
        ),
        format!(
            r#"weaver_torrent_webrtc_setup_duration_seconds_bucket{{{ROUTE},role="offerer",le="+Inf"}} 3"#
        ),
        format!(
            r#"weaver_torrent_webrtc_setup_duration_seconds_sum{{{ROUTE},role="offerer"}} 1.5"#
        ),
        format!(
            r#"weaver_torrent_webrtc_setup_duration_seconds_count{{{ROUTE},role="offerer"}} 3"#
        ),
        format!(
            r#"weaver_torrent_webrtc_setup_duration_seconds_count{{{ROUTE},role="answerer"}} 0"#
        ),
        format!(r#"weaver_torrent_webrtc_connection_ends_total{{{ROUTE},reason="sctp"}} 5"#),
        format!(r#"weaver_torrent_webrtc_setup_timeouts_total{{{ROUTE},stage="ice"}} 3"#),
        format!(r#"weaver_torrent_webrtc_ice_timeouts_total{{{ROUTE},progress="silent"}} 3"#),
        format!(
            r#"weaver_torrent_webrtc_sctp_ends_total{{{ROUTE},cause="peer_abort",phase="before_open"}} 5"#
        ),
        format!(r#"weaver_torrent_webrtc_packet_drops_total{{{ROUTE},cause="protocol"}} 6"#),
        format!(
            r#"weaver_torrent_webrtc_setup_refusals_total{{{ROUTE},reason="torrent_limit"}} 8"#
        ),
        format!(r#"weaver_torrent_webrtc_channels_opened_total{{{ROUTE},role="offerer"}} 3"#),
        format!(r#"weaver_torrent_webrtc_stun_events_total{{{ROUTE},event="bindings"}} 9"#),
        format!(r#"weaver_torrent_tracker_websocket_events_total{{{ROUTE},event="upgrades"}} 11"#),
        r#"weaver_torrent_webrtc_budget_bytes{pool="receive"} 16384"#.into(),
        r#"weaver_torrent_webrtc_budget_limit_bytes{pool="receive"} 65536"#.into(),
        r#"weaver_torrent_webrtc_budget_denials_total{pool="receive"} 2"#.into(),
        format!(r#"weaver_torrent_dht_nodes{{{ROUTE},family="v4"}} 150"#),
        format!(r#"weaver_torrent_dht_nodes{{{ROUTE},family="v6"}} 20"#),
        format!("weaver_torrent_dht_outstanding_requests{{{ROUTE}}} 6"),
        format!(r#"weaver_torrent_peer_messages_total{{{ROUTE},direction="in",type="have"}} 410"#),
        format!(
            r#"weaver_torrent_peer_messages_total{{{ROUTE},direction="in",type="piece"}} 4100"#
        ),
        format!(
            r#"weaver_torrent_peer_messages_total{{{ROUTE},direction="out",type="request"}} 4200"#
        ),
        format!(r#"weaver_torrent_peer_messages_total{{{ROUTE},direction="out",type="pex"}} 7"#),
        format!(
            r#"weaver_torrent_peer_messages_total{{{ROUTE},direction="out",type="keep_alive"}} 0"#
        ),
        format!(
            r#"weaver_torrent_peer_handshakes_total{{{ROUTE},transport="utp",direction="in",encryption="rc4"}} 51"#
        ),
        format!(
            r#"weaver_torrent_peer_handshakes_total{{{ROUTE},transport="tcp",direction="out",encryption="plaintext"}} 0"#
        ),
        format!(
            r#"weaver_torrent_peer_disconnects_total{{{ROUTE},phase="live",reason="peer_closed"}} 52"#
        ),
        format!(
            r#"weaver_torrent_peer_disconnects_total{{{ROUTE},phase="connecting",reason="timeout"}} 53"#
        ),
        format!(
            r#"weaver_torrent_peer_bytes_total{{{ROUTE},transport="tcp",direction="in",kind="payload"}} 5400"#
        ),
        format!(
            r#"weaver_torrent_peer_bytes_total{{{ROUTE},transport="utp",direction="out",kind="protocol"}} 55"#
        ),
        format!(r#"weaver_torrent_peer_request_events_total{{{ROUTE},event="timed_out"}} 56"#),
        format!(r#"weaver_torrent_peer_request_events_total{{{ROUTE},event="invalid"}} 0"#),
        format!(r#"weaver_torrent_peer_blocks_received_total{{{ROUTE},request="unrequested"}} 57"#),
        format!(r#"weaver_torrent_piece_checks_total{{{ROUTE},result="failed"}} 58"#),
        format!(r#"weaver_torrent_piece_checks_total{{{ROUTE},result="passed"}} 0"#),
        format!(r#"weaver_torrent_piece_picks_total{{{ROUTE},result="end_game"}} 59"#),
        format!(r#"weaver_torrent_session_wasted_bytes_total{{{ROUTE},reason="cut_short"}} 60"#),
        format!(r#"weaver_torrent_session_peers_named_total{{{ROUTE},source="dht"}} 61"#),
        format!(r#"weaver_torrent_session_connected_peers{{{ROUTE},transport="tcp"}} 4"#),
        format!(r#"weaver_torrent_session_connected_peers{{{ROUTE},transport="utp"}} 2"#),
        format!(r#"weaver_torrent_session_connected_peers{{{ROUTE},transport="rtc"}} 1"#),
        format!("weaver_torrent_session_connected_seeders{{{ROUTE}}} 3"),
        format!("weaver_torrent_session_piece_steals_total{{{ROUTE}}} 8"),
        format!("weaver_torrent_session_peers_dropped_untracked_total{{{ROUTE}}} 9"),
        format!("weaver_torrent_session_pex_encrypted_peers_skipped_total{{{ROUTE}}} 62"),
        format!(
            r#"weaver_torrent_session_outgoing_encryption_total{{{ROUTE},outcome="plaintext"}} 50"#
        ),
        format!(r#"weaver_torrent_session_outgoing_encryption_total{{{ROUTE},outcome="rc4"}} 30"#),
        format!(
            r#"weaver_torrent_session_outgoing_encryption_total{{{ROUTE},outcome="header_only"}} 6"#
        ),
        format!(
            r#"weaver_torrent_session_outgoing_encryption_total{{{ROUTE},outcome="failed"}} 4"#
        ),
        format!(
            r#"weaver_torrent_session_outgoing_encryption_total{{{ROUTE},outcome="cancelled"}} 3"#
        ),
        format!("weaver_torrent_utp_syn_flood_dropped_total{{{ROUTE}}} 33"),
        format!("weaver_torrent_utp_syn_resets_total{{{ROUTE}}} 34"),
        format!("weaver_torrent_utp_syns_received_total{{{ROUTE}}} 101"),
        format!("weaver_torrent_utp_syns_repeated_total{{{ROUTE}}} 102"),
        format!("weaver_torrent_utp_syns_queued_total{{{ROUTE}}} 103"),
        format!("weaver_torrent_utp_streams_accepted_total{{{ROUTE}}} 104"),
        format!("weaver_torrent_utp_unmatched_packets_total{{{ROUTE}}} 105"),
        format!("weaver_torrent_utp_unknown_stream_resets_total{{{ROUTE}}} 106"),
        format!(r#"weaver_torrent_utp_remote_close_reasons_total{{{ROUTE},reason="none"}} 0"#),
        format!(r#"weaver_torrent_utp_remote_close_reasons_total{{{ROUTE},reason="timeout"}} 112"#),
        format!(
            r#"weaver_torrent_utp_remote_close_reasons_total{{{ROUTE},reason="too_many_connections"}} 113"#
        ),
        format!(
            r#"weaver_torrent_utp_remote_close_reasons_total{{{ROUTE},reason="protocol_error"}} 114"#
        ),
        format!(r#"weaver_torrent_utp_remote_close_reasons_total{{{ROUTE},reason="other"}} 115"#),
        format!("weaver_torrent_utp_resets_rate_limited_total{{{ROUTE}}} 107"),
        format!("weaver_torrent_utp_inactivity_timeouts_total{{{ROUTE}}} 108"),
        format!("weaver_torrent_utp_synack_retransmissions_total{{{ROUTE}}} 109"),
        format!("weaver_torrent_utp_send_errors_total{{{ROUTE}}} 110"),
        format!("weaver_torrent_utp_streams_open{{{ROUTE}}} 111"),
        format!(
            r#"weaver_torrent_peer_live_ends_total{{{ROUTE},direction="in",peer="seed",reason="peer_closed"}} 120"#
        ),
        format!(
            r#"weaver_torrent_peer_live_seconds_total{{{ROUTE},direction="in",peer="seed"}} 121.5"#
        ),
        format!(
            r#"weaver_torrent_peer_upload_ends_total{{{ROUTE},took="blocks_1_2",ended_by="peer"}} 122"#
        ),
        format!("weaver_torrent_peer_upload_busy_seconds_total{{{ROUTE}}} 123.25"),
        format!(
            r#"weaver_torrent_session_tracker_announces_total{{{ROUTE},kind="http",event="started",result="ok"}} 70"#
        ),
        format!(
            r#"weaver_torrent_session_tracker_announces_total{{{ROUTE},kind="udp",event="periodic",result="timeout"}} 71"#
        ),
        format!(
            r#"weaver_torrent_session_tracker_announce_seconds_total{{{ROUTE},kind="http"}} 2.5"#
        ),
        format!(
            r#"weaver_torrent_session_tracker_announce_seconds_total{{{ROUTE},kind="udp"}} 30"#
        ),
        format!(r#"weaver_torrent_session_tracker_peers_total{{{ROUTE},kind="udp"}} 73"#),
        format!(r#"weaver_torrent_dht_queries_sent_total{{{ROUTE},type="get_peers"}} 80"#),
        format!(
            r#"weaver_torrent_dht_query_results_total{{{ROUTE},type="get_peers",result="timeout"}} 81"#
        ),
        format!(r#"weaver_torrent_dht_queries_received_total{{{ROUTE},type="find_node"}} 82"#),
        format!(
            r#"weaver_torrent_dht_datagrams_ignored_total{{{ROUTE},reason="source_limit"}} 83"#
        ),
        format!("weaver_torrent_dht_peers_found_total{{{ROUTE}}} 84"),
        format!("weaver_torrent_i2p_dht_nodes{{{ROUTE}}} 12"),
        format!(r#"weaver_torrent_i2p_dht_queries_sent_total{{{ROUTE},type="get_peers"}} 15"#),
        format!(r#"weaver_torrent_i2p_dht_queries_answered_total{{{ROUTE},type="ping"}} 16"#),
        format!(
            r#"weaver_torrent_i2p_dht_queries_received_total{{{ROUTE},type="announce_peer"}} 17"#
        ),
        format!(r#"weaver_torrent_i2p_dht_dropped_total{{{ROUTE},reason="raw_query"}} 18"#),
        format!(r#"weaver_torrent_i2p_dht_dropped_total{{{ROUTE},reason="taken"}} 0"#),
        format!("weaver_torrent_i2p_dht_lookups_total{{{ROUTE}}} 13"),
        format!("weaver_torrent_i2p_dht_peers_found_total{{{ROUTE}}} 14"),
        format!(r#"weaver_torrent_i2p_dht_bind_failures_total{{{ROUTE},reason="port_taken"}} 19"#),
        format!(
            r#"weaver_torrent_incoming_connections_total{{{ROUTE},transport="tcp",result="accepted"}} 85"#
        ),
        format!(
            r#"weaver_torrent_incoming_connections_total{{{ROUTE},transport="utp",result="session_limit"}} 86"#
        ),
        format!(
            r#"weaver_torrent_incoming_encryption_failures_total{{{ROUTE},transport="tcp",cause="unknown_torrent"}} 88"#
        ),
        format!(
            r#"weaver_torrent_incoming_encryption_failures_total{{{ROUTE},transport="utp",cause="torrent_mismatch"}} 0"#
        ),
        format!(
            r#"weaver_torrent_incoming_already_connected_total{{{ROUTE},transport="utp",held="dialling",ports="ours_higher",from="same"}} 87"#
        ),
        format!(
            r#"weaver_torrent_incoming_already_connected_total{{{ROUTE},transport="tcp",held="theirs",ports="equal",from="other"}} 0"#
        ),
        format!("weaver_torrent_session_unchoke_slots_held{{{ROUTE}}} 87"),
        format!(r#"weaver_torrent_tcp_send_buffer_sockets_total{{{ROUTE},result="granted"}} 110"#),
        format!(r#"weaver_torrent_tcp_send_buffer_sockets_total{{{ROUTE},result="capped"}} 111"#),
        format!(r#"weaver_torrent_tcp_send_buffer_sockets_total{{{ROUTE},result="failed"}} 112"#),
        format!("weaver_torrent_tcp_send_buffer_asked_bytes{{{ROUTE}}} 16777216"),
        format!(
            r#"weaver_torrent_tcp_send_buffer_granted_bytes{{{ROUTE},bound="smallest"}} 4194304"#
        ),
        format!(
            r#"weaver_torrent_tcp_send_buffer_granted_bytes{{{ROUTE},bound="largest"}} 16777216"#
        ),
        format!(r#"weaver_torrent_tcp_send_seconds_total{{{ROUTE},state="busy"}} 2.5"#),
        format!(r#"weaver_torrent_tcp_send_seconds_total{{{ROUTE},state="send_buffer"}} 1.5"#),
        format!(r#"weaver_torrent_tcp_send_seconds_total{{{ROUTE},state="receive_window"}} 0.5"#),
        format!(r#"weaver_torrent_web_seed_requests_total{{{ROUTE},result="ok"}} 88"#),
        format!(r#"weaver_torrent_web_seed_requests_total{{{ROUTE},result="rejected"}} 89"#),
        format!("weaver_torrent_web_seed_received_bytes_total{{{ROUTE}}} 90"),
        format!("weaver_torrent_web_seed_retry_waits_total{{{ROUTE}}} 91"),
        format!("weaver_torrent_web_seed_connections_failed_total{{{ROUTE}}} 92"),
        format!(
            r#"weaver_torrent_port_mapping_reports_total{{{ROUTE},mapper="upnp",result="mapped"}} 93"#
        ),
        format!(r#"weaver_torrent_holepunch_events_total{{{ROUTE},event="introduced"}} 94"#),
        format!("weaver_torrent_lsd_announces_sent_total{{{ROUTE}}} 95"),
        format!("weaver_torrent_lsd_announces_received_total{{{ROUTE}}} 96"),
        format!("weaver_torrent_lsd_peers_found_total{{{ROUTE}}} 97"),
        format!(r#"weaver_torrent_rate_limit_waits_total{{{ROUTE},direction="down"}} 98"#),
        format!(r#"weaver_torrent_rate_limit_waits_total{{{ROUTE},direction="up"}} 99"#),
        format!(r#"weaver_torrent_rate_limit_wait_seconds_total{{{ROUTE},direction="down"}} 1.5"#),
        r#"weaver_torrent_lifecycle_events_total{event="added"} 5"#.to_owned(),
        r#"weaver_torrent_lifecycle_events_total{event="completed"} 3"#.to_owned(),
        r#"weaver_torrent_lifecycle_events_total{event="removed"} 1"#.to_owned(),
        r#"weaver_torrent_lifecycle_events_total{event="failed"} 0"#.to_owned(),
        r#"weaver_torrent_metadata_fetches_total{outcome="resolved"} 2"#.to_owned(),
        r#"weaver_torrent_metadata_fetches_total{outcome="failed"} 1"#.to_owned(),
        r#"weaver_torrent_metadata_fetches_total{outcome="no_session"} 0"#.to_owned(),
        r#"weaver_torrent_metadata_fetches_total{outcome="cancelled"} 1"#.to_owned(),
        "weaver_torrent_check_read_calls_total 100".to_owned(),
        "weaver_torrent_check_read_bytes_total 101".to_owned(),
        "weaver_torrent_check_read_seconds_total 2.25".to_owned(),
        "weaver_torrent_check_read_seeks_total 102".to_owned(),
        "weaver_torrent_check_pieces_hashed_total 103".to_owned(),
        "weaver_torrent_check_hash_seconds_total 0.5".to_owned(),
        "weaver_torrent_seed_mode_checks_started_total 104".to_owned(),
        "weaver_torrent_seed_mode_checks_joined_total 105".to_owned(),
    ];
    let lines: std::collections::HashSet<&str> = rendered.lines().collect();
    for line in &expected {
        assert!(
            lines.contains(line.as_str()),
            "torrent exposition is missing {line:?}:\n{rendered}"
        );
    }

    // What a torrent or route does not hold is absent, never zero: a magnet
    // has no pieces, no leg and no goals; a held route has no listener and
    // no DHT; a tracker that never answered has no answer's figures.
    for absent in [
        format!("weaver_torrent_pieces{{{MAGNET}}}"),
        format!("weaver_torrent_route_leg{{{MAGNET}"),
        format!("weaver_torrent_seeding_goal{{{MAGNET}"),
        format!(r#"weaver_torrent_metadata_fetch_phase{{{SEEDING}"#),
        format!("weaver_torrent_session_listen_port{{{HELD}}}"),
        format!("weaver_torrent_utp_packets_lost_total{{{HELD}}}"),
        format!("weaver_torrent_dht_nodes{{{HELD}"),
        format!("weaver_torrent_dht_outstanding_requests{{{HELD}}}"),
        format!("weaver_torrent_i2p_dht_nodes{{{HELD}"),
        format!("weaver_torrent_i2p_dht_queries_sent_total{{{HELD}"),
        format!("weaver_torrent_peer_messages_total{{{HELD}"),
        format!("weaver_torrent_peer_disconnects_total{{{HELD}"),
        format!("weaver_torrent_session_connected_seeders{{{HELD}}}"),
        format!("weaver_torrent_tracker_last_announce_timestamp_seconds{{{BACKUP}}}"),
        format!("weaver_torrent_tracker_announce_interval_seconds{{{BACKUP}}}"),
        format!("weaver_torrent_tracker_swarm_peers{{{BACKUP}"),
        format!("weaver_torrent_tracker_swarm_completed{{{BACKUP}}}"),
    ] {
        assert!(
            !rendered.contains(absent.as_str()),
            "torrent exposition carries {absent:?}:\n{rendered}"
        );
    }

    // A held route says it holds no session and counts its torrents, here
    // none, and nothing else.
    let (held_torrents, held): (Vec<&str>, Vec<&str>) = rendered
        .lines()
        .filter(|line| line.contains(HELD))
        .partition(|line| line.starts_with("weaver_torrents{"));
    assert_eq!(held_torrents.len(), 12, "{rendered}");
    assert!(held_torrents.iter().all(|line| line.ends_with(" 0")));
    assert_eq!(
        held,
        [format!("weaver_torrent_session_open{{{HELD}}} 0")],
        "{rendered}"
    );

    // One 0/1 sample per value of each state family, exactly one of them 1.
    for (family, labels, values) in [
        ("weaver_torrent_state", SEEDING, 12),
        ("weaver_torrent_state", MAGNET, 12),
        ("weaver_torrent_metadata_fetch_phase", MAGNET, 3),
        ("weaver_torrent_tracker_status", TRACKER, 7),
        ("weaver_torrent_tracker_status", BACKUP, 7),
    ] {
        let prefix = format!("{family}{{{labels},");
        let samples: Vec<&str> = rendered
            .lines()
            .filter(|line| line.starts_with(prefix.as_str()))
            .collect();
        assert_eq!(samples.len(), values, "{family} {labels}:\n{rendered}");
        assert_eq!(
            samples.iter().filter(|line| line.ends_with(" 1")).count(),
            1,
            "{family} {labels}:\n{rendered}"
        );
    }

    // No torrent service, no torrent families.
    let snapshot = populated_metrics_snapshot();
    let block = manual_pause_block();
    let without = metrics::render_prometheus_metrics_input(&metrics::PrometheusRenderInput::new(
        &snapshot, &block,
    ));
    assert!(!without.contains("weaver_torrent_"), "{without}");
}

// The catalogue and the renderer must describe the same set of families in
// both directions: a family in the catalogue that nothing emits is dead
// documentation, and a family emitted without a catalogue entry has escaped
// the descriptor discipline entirely.
#[test]
fn metric_catalog_matches_rendered_families() {
    let rendered = fully_populated_render();
    assert_valid_prometheus_exposition(&rendered);

    let catalogued: std::collections::BTreeSet<String> = metrics::catalog::metric_catalog()
        .iter()
        .map(|family| family.name.to_string())
        .collect();
    let emitted = rendered_family_names(&rendered);

    let missing: Vec<&String> = catalogued.difference(&emitted).collect();
    assert!(
        missing.is_empty(),
        "catalogued but never emitted: {missing:?}"
    );
    let uncatalogued: Vec<&String> = emitted.difference(&catalogued).collect();
    assert!(
        uncatalogued.is_empty(),
        "emitted without a catalogue entry: {uncatalogued:?}"
    );
}

// Print the catalogue as the markdown table the published metric reference
// carries.
//
// Ignored by default because it produces output rather than checking
// anything; run it with
// `cargo test -p weaver regenerate_docs_metrics_table -- --ignored --nocapture`
// and paste the result over that table when families change.
#[test]
#[ignore = "documentation generator; produces output instead of assertions"]
fn regenerate_docs_metrics_table() {
    println!("| Metric | Type | Labels | Description |");
    println!("| --- | --- | --- | --- |");
    for family in metrics::catalog::metric_catalog() {
        let labels = if family.labels.is_empty() {
            "—".to_string()
        } else {
            family
                .labels
                .iter()
                .map(|label| format!("`{label}`"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let help = match family.deprecated_by {
            Some(replacement) => {
                format!("{} **Deprecated — use `{replacement}`.**", family.help)
            }
            None => family.help.to_string(),
        };
        println!(
            "| `{}` | {} | {} | {} |",
            family.name,
            family.kind.as_str(),
            labels,
            help
        );
    }
}

#[test]
fn metric_catalog_uses_exporter_namespaces() {
    // The exporter emits in two namespaces: its own `weaver_` families, and the
    // standard unprefixed `process_` collector series.
    const METRIC_PREFIXES: [&str; 2] = ["weaver_", "process_"];

    let catalogued: std::collections::BTreeSet<String> = metrics::catalog::metric_catalog()
        .iter()
        .map(|family| family.name.to_string())
        .collect();
    let unexpected_namespace: Vec<&String> = catalogued
        .iter()
        .filter(|name| {
            !METRIC_PREFIXES
                .iter()
                .any(|prefix| name.starts_with(prefix))
        })
        .collect();
    assert!(
        unexpected_namespace.is_empty(),
        "catalogue uses a namespace this test cannot recognise: {unexpected_namespace:?}"
    );
}

// The first family in `rendered` whose lines are not one contiguous group,
// or `None` when every family is emitted once, start to finish.
//
// A family owns its `# HELP`, its `# TYPE` and every sample that follows,
// and the exposition format requires all of them together. Nothing else here
// checks that: the duplicate-HELP gate catches a second descriptor, but a
// renderer that emits one descriptor and then alternates two families'
// samples passes every naming, typing and duplication rule while producing
// text a scraper is entitled to reject.
fn interleaved_family(rendered: &str) -> Option<String> {
    // Only summaries and histograms own suffixed series, and only once their
    // base family has declared a TYPE, so a sample is attributed by stripping
    // a suffix that resolves to a declared family and never otherwise.
    let mut declared: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut closed: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut current: Option<&str> = None;

    for line in rendered.lines() {
        let family = if let Some(rest) = line.strip_prefix("# HELP ") {
            rest.split_once(' ').map_or(rest, |(name, _)| name)
        } else if let Some(rest) = line.strip_prefix("# TYPE ") {
            let name = rest.split_once(' ').map_or(rest, |(name, _)| name);
            declared.insert(name);
            name
        } else if line.starts_with('#') {
            continue;
        } else {
            let name = line
                .split_once(['{', ' '])
                .map_or(line, |(name, _)| name)
                .trim();
            ["_bucket", "_sum", "_count"]
                .into_iter()
                .find_map(|suffix| {
                    name.strip_suffix(suffix)
                        .and_then(|base| declared.get(base).copied())
                })
                .unwrap_or(name)
        };
        if current == Some(family) {
            continue;
        }
        if closed.contains(family) {
            return Some(family.to_string());
        }
        if let Some(previous) = current {
            closed.insert(previous);
        }
        current = Some(family);
    }
    None
}

// Every family the exporter renders arrives as one uninterrupted group.
#[test]
fn rendered_families_are_emitted_as_contiguous_groups() {
    // The detector itself has to be able to see the fault, or its silence
    // about the real exposition means nothing. This is the shape a loop that
    // renders two families one category at a time produces.
    const INTERLEAVED: &str = "\
# HELP weaver_example_bytes Current bytes.
# TYPE weaver_example_bytes gauge
weaver_example_bytes{slot=\"a\"} 1
# HELP weaver_example_peak_bytes Peak bytes.
# TYPE weaver_example_peak_bytes gauge
weaver_example_peak_bytes{slot=\"a\"} 1
weaver_example_bytes{slot=\"b\"} 2
weaver_example_peak_bytes{slot=\"b\"} 2
";
    assert_eq!(
        interleaved_family(INTERLEAVED).as_deref(),
        Some("weaver_example_bytes"),
        "the detector cannot see an interleaved family"
    );

    let snapshot = populated_metrics_snapshot();
    let jobs = vec![sample_job(42, "Silver Horizon", JobStatus::Downloading)];
    let rendered =
        metrics::render_prometheus_metrics(&snapshot, &jobs, true, &manual_pause_block(), &[], 0);
    assert_eq!(
        interleaved_family(&rendered),
        None,
        "a family's lines are split by another family's:\n{rendered}"
    );
}

// The encoder's histogram helper is the surface the pipeline's bucketed
// latency snapshots will render through, so pin its cumulative-`le` output
// before anything depends on it.
#[test]
fn encoder_renders_cumulative_histogram_buckets() {
    static SAMPLE_HISTOGRAM: metrics::encode::MetricFamily = metrics::encode::MetricFamily {
        name: "weaver_example_latency_seconds",
        kind: metrics::encode::MetricKind::Histogram,
        labels: &["lane"],
        help: "Example histogram used to pin the encoder's bucket arithmetic.",
        deprecated_by: None,
    };

    let mut encoder = metrics::Encoder::new();
    encoder.histogram(
        &SAMPLE_HISTOGRAM,
        &[("lane", "body")],
        &[0.1, 1.0],
        &[2, 3, 1],
        4.5,
        6,
    );
    let rendered = encoder.finish();
    assert_valid_prometheus_exposition(&rendered);

    // Per-bucket counts 2/3/1 become cumulative 2/5/6.
    assert!(
        rendered.contains("weaver_example_latency_seconds_bucket{lane=\"body\",le=\"0.1\"} 2"),
        "{rendered}"
    );
    assert!(rendered.contains("weaver_example_latency_seconds_bucket{lane=\"body\",le=\"1\"} 5"));
    assert!(
        rendered.contains("weaver_example_latency_seconds_bucket{lane=\"body\",le=\"+Inf\"} 6")
    );
    assert!(rendered.contains("weaver_example_latency_seconds_sum{lane=\"body\"} 4.5"));
    assert!(rendered.contains("weaver_example_latency_seconds_count{lane=\"body\"} 6"));
}

#[tokio::test]
async fn request_decompression_accepts_all_supported_encodings() {
    let app = Router::new()
        .route("/", post(|body: Bytes| async move { body }))
        .layer(
            RequestDecompressionLayer::new()
                .gzip(true)
                .deflate(true)
                .br(true)
                .zstd(true),
        );
    let payload = br#"{"query":"query { __typename }"}"#;

    for encoding in ["gzip", "deflate", "br", "zstd"] {
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header(header::CONTENT_ENCODING, encoding)
                    .body(Body::from(compress_request_body(encoding, payload)))
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK, "encoding {encoding}");
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        assert_eq!(&body[..], payload, "encoding {encoding}");
    }
}

#[tokio::test]
async fn response_compression_supports_deflate() {
    let payload = "deflate-me-please ".repeat(256);
    let app = Router::new()
        .route(
            "/",
            post(move || {
                let payload = payload.clone();
                async move { payload }
            }),
        )
        .layer(
            CompressionLayer::new()
                .gzip(true)
                .deflate(true)
                .br(true)
                .zstd(true),
        );

    let response = app
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/")
                .header(header::ACCEPT_ENCODING, "deflate")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_ENCODING)
            .and_then(|value| value.to_str().ok()),
        Some("deflate")
    );
}

// The process's resident set, the total the pipeline's memory series are
// part of.
#[test]
fn renders_the_process_resident_set() {
    let snapshot = populated_metrics_snapshot();
    let process = weaver_server_core::operations::instrumentation::ProcessMetricsSnapshot {
        resident_memory_bytes: Some(542 * 1024 * 1024),
        ..Default::default()
    };

    let block = manual_pause_block();
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.build = Default::default();
    input.process = Some(&process);
    let rendered = metrics::render_prometheus_metrics_input(&input);

    assert_valid_prometheus_exposition(&rendered);
    assert!(
        rendered.contains("process_resident_memory_bytes 568328192"),
        "exposition is missing the resident set:\n{rendered}"
    );
}

// Renders one area's snapshot, with the exposition checks every render must
// pass.
fn render_area(input: &metrics::PrometheusRenderInput<'_>) -> String {
    let rendered = metrics::render_prometheus_metrics_input(input);
    assert_valid_prometheus_exposition(&rendered);
    assert_eq!(interleaved_family(&rendered), None, "{rendered}");
    rendered
}

#[test]
fn script_runs_render_per_script_state_sets_and_histograms() {
    let script_runs = sample_script_runs();
    let (snapshot, block) = (populated_metrics_snapshot(), DownloadBlockState::default());
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.script_runs = Some(&script_runs);
    let rendered = render_area(&input);

    use weaver_server_core::post_processing::run_metrics::{RunKind, RunStatus, SUMMARIES};
    let statuses: Vec<&str> = RunStatus::ALL.iter().map(|s| s.as_str()).collect();
    let kinds: Vec<&str> = RunKind::ALL.iter().map(|k| k.as_str()).collect();
    let summaries: Vec<&str> = SUMMARIES.iter().map(|s| s.as_str()).collect();
    assert_label_set(
        &rendered,
        "weaver_post_processing_script_runs_total",
        "status",
        &statuses,
    );
    assert_label_set(
        &rendered,
        "weaver_post_processing_script_runs_total",
        "kind",
        &kinds,
    );
    assert_label_set(
        &rendered,
        "weaver_post_processing_script_runs_total",
        "adapter",
        &["sabnzbd", "nzbget"],
    );
    assert_label_set(
        &rendered,
        "weaver_post_processing_script_last_run_status",
        "status",
        &statuses,
    );
    assert_label_set(
        &rendered,
        "weaver_post_processing_runs_running",
        "kind",
        &kinds,
    );
    assert_label_set(
        &rendered,
        "weaver_post_processing_job_summaries_total",
        "summary",
        &summaries,
    );

    assert!(rendered.contains(
        "weaver_post_processing_script_last_run_status{script=\"Notify\",status=\"failed\"} 1"
    ));
    assert!(rendered.contains(
        "weaver_post_processing_script_last_run_status{script=\"Notify\",status=\"succeeded\"} 0"
    ));
    assert!(rendered.contains("weaver_post_processing_script_last_exit_code{script=\"Notify\"} 2"));
    assert!(
        rendered.contains(
            "weaver_post_processing_script_last_duration_seconds{script=\"Notify\"} 1.25"
        )
    );
    assert!(rendered.contains(
        "weaver_post_processing_script_last_run_timestamp_seconds{script=\"Notify\"} 1700000000.5"
    ));
    assert!(rendered.contains(
        "weaver_post_processing_attempt_duration_seconds_bucket{script=\"Notify\",kind=\"queue\",waited=\"true\",status=\"failed\",le=\"1\"} 2"
    ));
    assert!(rendered.contains(
        "weaver_post_processing_attempt_duration_seconds_count{script=\"Notify\",kind=\"queue\",waited=\"true\",status=\"failed\"} 2"
    ));
    assert!(rendered.contains("weaver_post_processing_concurrency_limit 32"));
    assert!(rendered.contains("weaver_post_processing_queue_event_backlog 4"));
    assert!(rendered.contains("weaver_post_processing_slots_in_use 3"));
    assert!(rendered.contains("weaver_post_processing_slots_waiting 5"));
    assert!(
        rendered.contains("weaver_post_processing_script_pruned_runs_total{script=\"Notify\"} 6")
    );
}

#[test]
fn schedules_render_rule_state_sets_and_the_admission_hold() {
    let schedules = sample_schedules();
    let (snapshot, block) = (populated_metrics_snapshot(), DownloadBlockState::default());
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.schedules = Some(&schedules);
    let rendered = render_area(&input);

    use weaver_server_core::bandwidth::schedule_metrics::ActionKind;
    use weaver_server_core::jobs::control::ScheduleHoldReason;
    let holds: Vec<&str> = std::iter::once("none")
        .chain(ScheduleHoldReason::ALL.iter().map(|r| r.as_str()))
        .collect();
    let actions: Vec<&str> = ActionKind::ALL.iter().map(|a| a.as_str()).collect();
    assert_label_set(
        &rendered,
        "weaver_schedule_admission_hold",
        "reason",
        &holds,
    );
    assert_label_set(&rendered, "weaver_schedule_rules", "action", &actions);
    assert_label_set(
        &rendered,
        "weaver_schedule_actions_total",
        "action",
        &actions,
    );
    assert_label_set(
        &rendered,
        "weaver_schedule_rule_last_outcome",
        "outcome",
        &["applied", "failed", "skipped"],
    );

    assert!(rendered.contains("weaver_schedule_admission_hold{reason=\"action_failed\"} 1"));
    assert!(rendered.contains("weaver_schedule_admission_hold{reason=\"none\"} 0"));
    assert!(rendered.contains(
        "weaver_schedule_rule_last_outcome{rule_id=\"night-limit\",outcome=\"applied\"} 1"
    ));
    assert!(rendered.contains(
        "weaver_schedule_rule_last_outcome{rule_id=\"night-limit\",outcome=\"failed\"} 0"
    ));
    assert!(rendered.contains(
        "weaver_schedule_rule_last_fire_timestamp_seconds{rule_id=\"night-limit\"} 1700000060"
    ));
    assert!(rendered.contains("weaver_schedule_evaluations_total 120"));
}

#[test]
fn networking_renders_leg_egress_pool_and_tunnel_families() {
    let network = sample_network();
    let tunnel = sample_tunnel();
    let dns = sample_dns();
    let (snapshot, block) = (populated_metrics_snapshot(), DownloadBlockState::default());
    let server_health = vec![sample_server_health()];
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.network = Some(&network);
    input.tunnel = Some(&tunnel);
    input.dns = Some(&dns);
    input.server_health = &server_health;
    let rendered = render_area(&input);

    assert_label_set(
        &rendered,
        "weaver_network_leg_state",
        "state",
        &["up", "down", "probing", "blocked"],
    );
    assert_label_set(
        &rendered,
        "weaver_network_rung_state",
        "state",
        &["standby", "failing", "cooldown"],
    );
    assert_label_set(
        &rendered,
        "weaver_network_egress_health",
        "health",
        &["up", "down", "unknown"],
    );
    assert_label_set(
        &rendered,
        "weaver_network_egress_dials_total",
        "result",
        &["success", "failed", "blocked", "ignored"],
    );
    assert_label_set(
        &rendered,
        "weaver_tunnel_session_prepares_total",
        "kind",
        &["http3_connect", "ssh", "wireguard", "i2p"],
    );
    assert_label_set(
        &rendered,
        "weaver_tunnel_session_retirements_total",
        "kind",
        &["http3_connect", "ssh", "wireguard", "i2p"],
    );
    assert_label_set(
        &rendered,
        "weaver_tunnel_streams_total",
        "kind",
        &[
            "http_connect",
            "http3_connect",
            "socks5",
            "ssh",
            "wireguard",
            "i2p",
        ],
    );
    assert_label_set(
        &rendered,
        "weaver_network_dns_resolutions_total",
        "resolver",
        &["host", "routed", "wireguard"],
    );
    assert_label_set(
        &rendered,
        "weaver_network_dns_cache_total",
        "outcome",
        &["hit", "joined", "miss"],
    );
    assert_label_set(
        &rendered,
        "weaver_network_dns_answers_total",
        "wire",
        &["https", "plain", "tls"],
    );
    assert_label_set(
        &rendered,
        "weaver_network_dns_trust_total",
        "outcome",
        &["as_sent", "bogus", "unsigned", "validated"],
    );
    assert!(rendered.contains("weaver_network_dns_answers_total{wire=\"tls\"} 5"));
    assert!(rendered.contains("weaver_network_dns_trust_total{outcome=\"as_sent\"} 9"));
    assert!(rendered.contains("weaver_network_dns_trust_total{outcome=\"validated\"} 6"));
    assert!(rendered.contains("weaver_network_dns_trust_total{outcome=\"unsigned\"} 8"));
    assert!(rendered.contains("weaver_network_dns_trust_total{outcome=\"bogus\"} 1"));
    assert!(rendered.contains("# TYPE weaver_network_dnssec_queries_total counter"));
    assert!(rendered.contains("weaver_network_dnssec_queries_total 11\n"));

    assert!(rendered.contains(
        "weaver_network_leg_state{consumer=\"server:7\",position=\"0\",egress_id=\"2\",state=\"probing\"} 1"
    ));
    assert!(rendered.contains(
        "weaver_network_leg_state{consumer=\"server:7\",position=\"1\",egress_id=\"0\",state=\"down\"} 1"
    ));
    assert!(rendered.contains(
        "weaver_network_leg_rung{consumer=\"server:7\",position=\"0\",egress_id=\"2\"} 1"
    ));
    // A leg that has never connected through a rung has no rung series.
    assert!(!rendered.contains("weaver_network_leg_rung{consumer=\"server:7\",position=\"1\""));
    assert!(rendered.contains(
        "weaver_network_leg_throughput_bytes_per_second{consumer=\"server:7\",position=\"0\",egress_id=\"2\"} 5000000"
    ));
    assert!(rendered.contains(
        "weaver_network_pool_members{pool_id=\"4\",egress_id=\"2\",stage=\"blocked\"} 1"
    ));
    assert!(rendered.contains(
        "weaver_network_pool_member_session_handshake_seconds{pool_id=\"4\",egress_id=\"2\",member_id=\"11\"} 0.25"
    ));
    assert!(!rendered.contains("member_id=\"12\""));
    assert!(rendered.contains("weaver_network_proxies{kind=\"wireguard\",enabled=\"true\"} 1"));
    assert!(rendered.contains("weaver_network_leg_revocations_total 3"));
    assert!(rendered.contains("weaver_network_socket_give_backs_total 2"));
    assert!(rendered.contains("weaver_network_socket_give_back_bytes_total 4096"));
    assert!(rendered.contains("weaver_network_socket_peers_dropped_total 5"));
    assert!(rendered.contains("weaver_network_socket_idle_retired_total 6"));
    assert!(rendered.contains(
        "weaver_network_tunnel_socket_bytes{egress_id=\"2\",proxy_id=\"11\",via=\"\"} 125829120"
    ));
    assert!(rendered.contains(
        "weaver_network_tunnel_socket_bytes{egress_id=\"2\",proxy_id=\"13\",via=\"11,12\"} 41943040"
    ));
    assert!(rendered.contains(
        "weaver_network_tunnel_socket_limit_bytes{egress_id=\"2\",proxy_id=\"13\",via=\"11,12\"} 541065216"
    ));
    assert!(rendered.contains("weaver_egress_upload_bytes_total{egress_id=\"2\"} 4096"));
}

// Samples written one server at a time come out exactly as if they had been
// written one family at a time: the same lines, each family one group, the
// families in first-seen order.
#[test]
fn the_encoder_groups_each_familys_lines_whatever_the_write_order() {
    use metrics::encode::{Encoder, MetricFamily, MetricKind};
    static FIRST: MetricFamily = MetricFamily {
        name: "weaver_example_first",
        kind: MetricKind::Gauge,
        labels: &["server_id"],
        help: "First.",
        deprecated_by: None,
    };
    static SECOND: MetricFamily = MetricFamily {
        name: "weaver_example_second",
        kind: MetricKind::Counter,
        labels: &["server_id"],
        help: "Second.",
        deprecated_by: None,
    };
    let servers = ["1", "2", "3"];

    let mut by_server = Encoder::new();
    for server in servers {
        by_server.sample(&FIRST, &[("server_id", server)], 1);
        by_server.sample(&SECOND, &[("server_id", server)], 2);
    }
    let mut by_family = Encoder::new();
    for server in servers {
        by_family.sample(&FIRST, &[("server_id", server)], 1);
    }
    for server in servers {
        by_family.sample(&SECOND, &[("server_id", server)], 2);
    }

    let rendered = by_server.finish();
    assert_eq!(rendered, by_family.finish());
    assert_eq!(interleaved_family(&rendered), None, "{rendered}");
    assert_eq!(rendered.matches("# HELP weaver_example_first ").count(), 1);
}

// Every per-server family stays one group when the pool runs more than one
// server: health, address plan, transfers, article outcomes and network legs.
#[test]
fn per_server_families_stay_whole_across_servers() {
    let mut network = sample_network();
    let mut second_leg = network.legs[0].clone();
    second_leg.consumer = weaver_server_core::proxies::Consumer::Server(8);
    network.legs.push(second_leg);
    let mut second_health = sample_server_health();
    second_health.server_id = "8".into();
    second_health.label = "news2.example:563".into();
    let server_health = vec![sample_server_health(), second_health];
    let mut second_transfer = sample_transfer_snapshot();
    second_transfer.stable_server_id = weaver_nntp::transfer::StableServerId(8);
    let transfers = vec![sample_transfer_snapshot(), second_transfer];
    let mut second_articles = sample_server_metrics();
    second_articles.stable_server_id = 8;
    let articles = vec![sample_server_metrics(), second_articles];
    let jobs = vec![
        sample_job(42, "Silver Horizon", JobStatus::Downloading),
        sample_job(43, "Copper Valley", JobStatus::Queued),
    ];
    let (snapshot, block) = (populated_metrics_snapshot(), DownloadBlockState::default());
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.network = Some(&network);
    input.server_health = &server_health;
    input.server_transfers = &transfers;
    input.egress_transfers = &transfers;
    input.server_metrics = &articles;
    input.jobs = &jobs;
    input.per_job_series = weaver_server_core::settings::PerJobSeries::All;
    let rendered = render_area(&input);

    for server in ["7", "8"] {
        for family in [
            "weaver_server_info",
            "weaver_server_address_info",
            "weaver_server_address_connect_seconds",
            "weaver_server_download_bytes_total",
            "weaver_server_article_attempts_total",
        ] {
            assert!(
                rendered.contains(&format!("{family}{{server_id=\"{server}\"")),
                "{family} for {server}"
            );
        }
        assert!(rendered.contains(&format!("consumer=\"server:{server}\"")));
    }
}

// A server the pool does not run (in the transfer registry, the article
// counters or a network leg, but not in the health list) sends no series: no
// empty `server` label, no leg reported up for a server nothing connects to.
#[test]
fn a_server_the_pool_does_not_run_sends_no_series() {
    let mut network = sample_network();
    let mut idle_leg = network.legs[0].clone();
    idle_leg.consumer = weaver_server_core::proxies::Consumer::Server(9);
    network.legs.push(idle_leg);
    let mut idle_transfer = sample_transfer_snapshot();
    idle_transfer.stable_server_id = weaver_nntp::transfer::StableServerId(9);
    let transfers = vec![sample_transfer_snapshot(), idle_transfer];
    let mut idle_articles = sample_server_metrics();
    idle_articles.stable_server_id = 9;
    let articles = vec![sample_server_metrics(), idle_articles];
    let (snapshot, block) = (populated_metrics_snapshot(), DownloadBlockState::default());
    let server_health = vec![sample_server_health()];
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.network = Some(&network);
    input.server_health = &server_health;
    input.server_transfers = &transfers;
    input.server_metrics = &articles;
    let rendered = render_area(&input);

    assert!(!rendered.contains("server=\"\""), "{rendered}");
    assert!(!rendered.contains("server_id=\"9\""));
    assert!(!rendered.contains("consumer=\"server:9\""));
    assert!(rendered.contains("server_id=\"7\",server=\"news.example:563\""));
    assert!(rendered.contains("consumer=\"server:7\""));
}

#[test]
fn speed_tests_render_every_kind_and_status_and_the_last_rate() {
    let speed_tests = sample_speed_tests();
    let (snapshot, block) = (populated_metrics_snapshot(), DownloadBlockState::default());
    let mut input = metrics::PrometheusRenderInput::new(&snapshot, &block);
    input.speed_tests = Some(&speed_tests);
    let rendered = render_area(&input);

    use weaver_server_core::speed_test::{SpeedTestKindLabel, SpeedTestStatus};
    let kinds: Vec<&str> = SpeedTestKindLabel::ALL.iter().map(|k| k.as_str()).collect();
    let statuses: Vec<&str> = SpeedTestStatus::FINISHED
        .iter()
        .map(|s| s.as_str())
        .collect();
    assert_label_set(&rendered, "weaver_speed_test_runs_total", "kind", &kinds);
    assert_label_set(
        &rendered,
        "weaver_speed_test_runs_total",
        "status",
        &statuses,
    );
    assert!(
        rendered.contains("weaver_speed_test_runs_total{kind=\"usenet\",status=\"completed\"} 3")
    );
    assert!(
        rendered
            .contains("weaver_speed_test_runs_total{kind=\"bandwidth\",status=\"cancelled\"} 1")
    );
    assert!(
        rendered.contains("weaver_speed_test_runs_total{kind=\"bandwidth\",status=\"failed\"} 0")
    );
    assert!(
        rendered.contains(
            "weaver_speed_test_last_bps{consumer=\"server:4\",kind=\"usenet\"} 125000000"
        )
    );
}
