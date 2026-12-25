// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_db::persistence::WriteLabel;

use crate::{DownloadState, JobId, PostState, RunState};
use weaver_server_base::operations::metrics::Par3MetricsSnapshot;

fn upsert_raw_point_for_test(db: &Database, point: RawMetricsHistoryPoint) {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            let point = point.clone();
            Box::pin(async move { upsert_raw_point_tx(tx, point).await })
        })
        .await
    })
    .unwrap();
}

fn upsert_rollup_point_for_test(
    db: &Database,
    tier: MetricsHistoryTier,
    point: RollupMetricsHistoryPoint,
) {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            let point = point.clone();
            Box::pin(async move { upsert_rollup_point_tx(tx, tier, point).await })
        })
        .await
    })
    .unwrap();
}

fn refresh_rollup_1h_bucket_for_test(db: &Database, recorded_at_epoch_sec: i64) {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            Box::pin(async move { refresh_rollup_1h_bucket_tx(tx, recorded_at_epoch_sec).await })
        })
        .await
    })
    .unwrap();
}

fn prune_metrics_history_for_test(db: &Database, tier: MetricsHistoryTier, now_epoch_sec: i64) {
    let datastore = db.datastore();
    db.run_sql_blocking(async move {
        SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
            Box::pin(async move { prune_metrics_history_tx(tx, tier, now_epoch_sec).await })
        })
        .await
    })
    .unwrap();
}

fn sample_snapshot(
    bytes_downloaded: u64,
    bytes_decoded: u64,
    bytes_committed: u64,
    current_download_speed: u64,
    queue_depth: usize,
    articles_per_sec: f64,
    decode_rate_mbps: f64,
) -> MetricsSnapshot {
    MetricsSnapshot {
        bytes_downloaded,
        bytes_decoded,
        bytes_committed,
        download_queue_depth: queue_depth,
        articles_in_flight: 0,
        active_decodes: 0,
        decode_pending: queue_depth / 2,
        decode_pending_bytes: 0,
        decode_active_bytes: 0,
        commit_pending: queue_depth / 3,
        write_pending_bytes: current_download_speed * 2,
        write_buffered_bytes: current_download_speed * 2,
        write_buffered_segments: queue_depth + 1,
        uu_spooled_bytes: 0,
        uu_spooled_segments: 0,
        direct_write_evictions: 0,
        deobfuscated_members_renamed: 0,
        decode_pressure_soft_limit_bytes: 0,
        decode_pressure_hard_limit_bytes: 0,
        write_pressure_soft_limit_bytes: 0,
        write_pressure_hard_limit_bytes: 0,
        download_pressure_state: crate::DownloadPressureState::Clear,
        download_pressure_reason: crate::DownloadPressureReason::None,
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
        download_scheduler_hot_blocked_total: [0; crate::SchedulerBlockClause::COUNT],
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
        segments_downloaded: bytes_downloaded / 100,
        segments_decoded: bytes_decoded / 100,
        segments_committed: bytes_committed / 100,
        articles_not_found: 0,
        decode_errors: 0,
        verify_active: 1,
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
        current_download_speed,
        crc_errors: 0,
        recovery_queue_depth: 0,
        articles_per_sec,
        decode_rate_mbps,
        par3: Par3MetricsSnapshot::default(),
    }
}

#[test]
fn raw_metrics_history_point_deserializes_legacy_metric_array_lengths() {
    #[derive(serde::Serialize)]
    struct LegacyRawMetricsHistoryPoint {
        timestamp_epoch_sec: i64,
        counter_values: [f64; 11],
        gauge_values: [f64; 13],
        job_status_values: [f64; 12],
    }

    let legacy = LegacyRawMetricsHistoryPoint {
        timestamp_epoch_sec: 123,
        counter_values: [1.0; 11],
        gauge_values: [2.0; 13],
        job_status_values: [3.0; 12],
    };

    let encoded = rmp_serde::to_vec(&legacy).unwrap();
    let decoded: RawMetricsHistoryPoint = rmp_serde::from_slice(&encoded).unwrap();

    assert_eq!(decoded.timestamp_epoch_sec, 123);
    assert_eq!(decoded.counter_values[10], 1.0);
    assert_eq!(decoded.counter_values[11], 0.0);
    assert_eq!(decoded.gauge_values[12], 2.0);
    assert_eq!(decoded.gauge_values[13], 0.0);
    assert_eq!(decoded.job_status_values[11], 3.0);
}

#[test]
fn uu_spool_gauges_append_after_legacy_history_slots() {
    assert_eq!(
        &GAUGE_METRIC_KEYS[..24],
        [
            "weaver_pipeline_current_download_speed_bytes_per_second",
            "weaver_pipeline_download_queue_depth",
            "weaver_pipeline_articles_in_flight",
            "weaver_pipeline_active_decodes",
            "weaver_pipeline_decode_pending",
            "weaver_pipeline_decode_pending_bytes",
            "weaver_pipeline_decode_active_bytes",
            "weaver_pipeline_commit_pending",
            "weaver_pipeline_recovery_queue_depth",
            "weaver_pipeline_verify_active",
            "weaver_pipeline_repair_active",
            "weaver_pipeline_extract_active",
            "weaver_pipeline_write_buffered_bytes",
            "weaver_pipeline_write_buffered_segments",
            "weaver_pipeline_decode_pressure_soft_limit_bytes",
            "weaver_pipeline_decode_pressure_hard_limit_bytes",
            "weaver_pipeline_write_pressure_soft_limit_bytes",
            "weaver_pipeline_write_pressure_hard_limit_bytes",
            "weaver_pipeline_download_pressure_state",
            "weaver_pipeline_download_pressure_reason",
            "weaver_pipeline_download_pressure_current_stall_seconds",
            RETIRED_METRIC_KEY,
            "weaver_pipeline_articles_per_second",
            "weaver_pipeline_decode_rate_mebibytes_per_second",
        ]
    );
    assert_eq!(
        &GAUGE_METRIC_KEYS[24..],
        [
            "weaver_pipeline_write_pending_bytes",
            "weaver_pipeline_uu_spooled_bytes",
            "weaver_pipeline_uu_spooled_segments",
        ]
    );
}

#[test]
fn rollup_metrics_history_point_deserializes_legacy_metric_array_lengths() {
    #[derive(serde::Serialize)]
    struct LegacyRollupMetricsHistoryPoint {
        timestamp_epoch_sec: i64,
        counter_values: [CounterRollupValue; 11],
        gauge_values: [GaugeRollupValue; 13],
        job_status_values: [GaugeRollupValue; 12],
    }

    let counter = CounterRollupValue {
        end: 1.0,
        avg_rate: 2.0,
        peak_rate: 3.0,
        avg_rate_weight_sec: 4.0,
    };
    let gauge = GaugeRollupValue {
        avg: 5.0,
        peak: 6.0,
        sample_count: 7,
    };
    let legacy = LegacyRollupMetricsHistoryPoint {
        timestamp_epoch_sec: 456,
        counter_values: [counter; 11],
        gauge_values: [gauge; 13],
        job_status_values: [gauge; 12],
    };

    let encoded = rmp_serde::to_vec(&legacy).unwrap();
    let decoded: RollupMetricsHistoryPoint = rmp_serde::from_slice(&encoded).unwrap();

    assert_eq!(decoded.timestamp_epoch_sec, 456);
    assert_eq!(decoded.counter_values[10], counter);
    assert_eq!(decoded.counter_values[11], CounterRollupValue::default());
    assert_eq!(decoded.gauge_values[12], gauge);
    assert_eq!(decoded.gauge_values[13], GaugeRollupValue::default());
    assert_eq!(decoded.job_status_values[11], gauge);
}

fn job_info(job_id: u64, status: JobStatus) -> JobInfo {
    JobInfo {
        send_wait: None,
        output_share: None,
        failure: None,
        protocol: crate::jobs::Protocol::Nzb,
        job_id: JobId(job_id),
        job_hash: None,
        name: format!("job-{job_id}"),
        status,
        download_state: DownloadState::Queued,
        finalizing_download: false,
        fetching_repair_data: false,
        post_state: PostState::Idle,
        run_state: RunState::Active,
        progress: 0.0,
        total_bytes: 0,
        downloaded_bytes: 0,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        phase_progress: Vec::new(),
        failed_bytes: 0,
        health: 1000,
        critical_health: None,
        feed_stop: None,
        terminal_discards: Vec::new(),
        total_files: 0,
        completed_files: 0,
        remaining_par_files: 0,
        file_remaining_bytes: Vec::new(),
        file_parked_bytes: Vec::new(),
        remaining_bytes: 0,
        wanted_bytes: 0,
        password: None,
        category: None,
        metadata: Default::default(),
        output_dir: None,
        failure_cause: None,
        error: None,
        download_wait_reason: None,
        download_retry_at_epoch_ms: None,
        server_attribution: Vec::new(),
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 0.0,
    }
}

#[test]
fn record_metrics_history_sample_round_trips_raw_points() {
    let db = Database::open_in_memory().unwrap();
    db.record_metrics_history_sample(
        100,
        &sample_snapshot(1_000, 700, 500, 120, 4, 5.0, 2.5),
        &[
            job_info(1, JobStatus::Queued),
            job_info(2, JobStatus::Downloading),
        ],
    )
    .unwrap();
    db.record_metrics_history_sample(
        110,
        &sample_snapshot(1_300, 900, 650, 180, 3, 6.0, 3.0),
        &[
            job_info(1, JobStatus::Downloading),
            job_info(2, JobStatus::Paused),
        ],
    )
    .unwrap();

    let rows = db
        .list_metrics_history_chunks(MetricsHistoryTier::Raw10s)
        .unwrap();
    assert_eq!(rows.len(), 1);
    let chunk: RawMetricsHistoryChunk = deserialize_chunk(&rows[0].body_zstd).unwrap();
    assert_eq!(chunk.points.len(), 2);
    assert_eq!(chunk.points[0].timestamp_epoch_sec, 100);
    assert_eq!(chunk.points[1].timestamp_epoch_sec, 110);

    let result = db
        .read_metrics_history(MetricsHistoryTier::Raw10s, 0, 200)
        .unwrap();
    assert_eq!(result.resolution_sec, RAW_METRICS_RESOLUTION_SECS);
    let MetricsHistoryQueryData::Raw(points) = result.data else {
        panic!("expected raw metrics history points");
    };
    assert_eq!(points.len(), 2);
    assert_eq!(points[0].counter_values[0], 1_000.0);
    assert_eq!(points[1].gauge_values[0], 180.0);
    assert_eq!(points[0].job_status_values[0], 1.0);
    assert_eq!(points[1].job_status_values[2], 1.0);
}

#[test]
fn record_metrics_history_sample_builds_avg_and_peak_rollups() {
    let db = Database::open_in_memory().unwrap();
    db.record_metrics_history_sample(
        10,
        &sample_snapshot(0, 0, 0, 100, 3, 4.0, 1.5),
        &[
            job_info(1, JobStatus::Queued),
            job_info(2, JobStatus::Queued),
        ],
    )
    .unwrap();
    db.record_metrics_history_sample(
        20,
        &sample_snapshot(1_000, 800, 600, 220, 6, 8.0, 3.0),
        &[
            job_info(1, JobStatus::Queued),
            job_info(2, JobStatus::Queued),
            job_info(3, JobStatus::Queued),
            job_info(4, JobStatus::Queued),
        ],
    )
    .unwrap();
    db.record_metrics_history_sample(
        30,
        &sample_snapshot(1_900, 1_500, 1_200, 160, 2, 6.0, 2.0),
        &[job_info(1, JobStatus::Queued)],
    )
    .unwrap();

    let result = db
        .read_metrics_history(MetricsHistoryTier::Rollup5m, 0, 300)
        .unwrap();
    let MetricsHistoryQueryData::Rollup(points) = result.data else {
        panic!("expected rollup metrics history points");
    };
    assert_eq!(points.len(), 1);
    let point = &points[0];
    assert_eq!(point.timestamp_epoch_sec, 300);
    assert_eq!(point.counter_values[0].end, 1_900.0);
    assert!((point.counter_values[0].avg_rate - 95.0).abs() < 0.001);
    assert!((point.counter_values[0].peak_rate - 100.0).abs() < 0.001);
    assert!((point.gauge_values[0].avg - 160.0).abs() < 0.001);
    assert_eq!(point.gauge_values[0].peak, 220.0);
    assert!((point.job_status_values[0].avg - (7.0 / 3.0)).abs() < 0.001);
    assert_eq!(point.job_status_values[0].peak, 4.0);

    let hourly = db
        .read_metrics_history(MetricsHistoryTier::Rollup1h, 0, 3_600)
        .unwrap();
    let MetricsHistoryQueryData::Rollup(hourly_points) = hourly.data else {
        panic!("expected hourly rollup metrics history points");
    };
    assert_eq!(hourly_points.len(), 1);
    assert_eq!(hourly_points[0].timestamp_epoch_sec, 3_600);
    assert!((hourly_points[0].counter_values[0].avg_rate - 95.0).abs() < 0.001);
    assert_eq!(hourly_points[0].gauge_values[0].peak, 220.0);
}

#[test]
fn hourly_rollups_weight_sparse_buckets_by_coverage() {
    let db = Database::open_in_memory().unwrap();
    let mut sparse_bucket = RollupMetricsHistoryPoint {
        timestamp_epoch_sec: 300,
        counter_values: [CounterRollupValue::default(); NUM_COUNTER_METRICS],
        gauge_values: [GaugeRollupValue::default(); NUM_GAUGE_METRICS],
        job_status_values: [GaugeRollupValue::default(); NUM_JOB_STATUS_METRICS],
    };
    sparse_bucket.counter_values[0] = CounterRollupValue {
        end: 100.0,
        avg_rate: 100.0,
        peak_rate: 100.0,
        avg_rate_weight_sec: 10.0,
    };
    sparse_bucket.gauge_values[0] = GaugeRollupValue {
        avg: 50.0,
        peak: 50.0,
        sample_count: 1,
    };
    sparse_bucket.job_status_values[0] = GaugeRollupValue {
        avg: 4.0,
        peak: 4.0,
        sample_count: 1,
    };
    upsert_rollup_point_for_test(&db, MetricsHistoryTier::Rollup5m, sparse_bucket);

    let mut dense_bucket = RollupMetricsHistoryPoint {
        timestamp_epoch_sec: 600,
        counter_values: [CounterRollupValue::default(); NUM_COUNTER_METRICS],
        gauge_values: [GaugeRollupValue::default(); NUM_GAUGE_METRICS],
        job_status_values: [GaugeRollupValue::default(); NUM_JOB_STATUS_METRICS],
    };
    dense_bucket.counter_values[0] = CounterRollupValue {
        end: 390.0,
        avg_rate: 10.0,
        peak_rate: 20.0,
        avg_rate_weight_sec: 290.0,
    };
    dense_bucket.gauge_values[0] = GaugeRollupValue {
        avg: 10.0,
        peak: 12.0,
        sample_count: 29,
    };
    dense_bucket.job_status_values[0] = GaugeRollupValue {
        avg: 1.0,
        peak: 2.0,
        sample_count: 29,
    };
    upsert_rollup_point_for_test(&db, MetricsHistoryTier::Rollup5m, dense_bucket);

    refresh_rollup_1h_bucket_for_test(&db, 600);

    let MetricsHistoryQueryData::Rollup(hourly_points) = db
        .read_metrics_history(MetricsHistoryTier::Rollup1h, 0, 3_600)
        .unwrap()
        .data
    else {
        panic!("expected hourly rollup points");
    };
    assert_eq!(hourly_points.len(), 1);
    assert!((hourly_points[0].counter_values[0].avg_rate - 13.0).abs() < 0.001);
    assert_eq!(hourly_points[0].counter_values[0].peak_rate, 100.0);
    assert!((hourly_points[0].gauge_values[0].avg - 11.333_333_333).abs() < 0.001);
    assert_eq!(hourly_points[0].gauge_values[0].peak, 50.0);
    assert!((hourly_points[0].job_status_values[0].avg - 1.1).abs() < 0.001);
    assert_eq!(hourly_points[0].job_status_values[0].peak, 4.0);
}

#[test]
fn prune_metrics_history_discards_expired_points_per_tier() {
    let db = Database::open_in_memory().unwrap();
    let now = 10 * 24 * 60 * 60;

    upsert_raw_point_for_test(
        &db,
        RawMetricsHistoryPoint::from_snapshot(
            now - RAW_METRICS_RETENTION_SECS - RAW_METRICS_RESOLUTION_SECS,
            &sample_snapshot(100, 50, 25, 10, 1, 1.0, 0.5),
            &JobStatusCounts::default(),
        ),
    );
    upsert_raw_point_for_test(
        &db,
        RawMetricsHistoryPoint::from_snapshot(
            now,
            &sample_snapshot(200, 100, 50, 20, 1, 1.0, 0.5),
            &JobStatusCounts::default(),
        ),
    );
    prune_metrics_history_for_test(&db, MetricsHistoryTier::Raw10s, now);

    let MetricsHistoryQueryData::Raw(raw_points) = db
        .read_metrics_history(MetricsHistoryTier::Raw10s, 0, now)
        .unwrap()
        .data
    else {
        panic!("expected raw points");
    };
    assert_eq!(raw_points.len(), 1);
    assert_eq!(raw_points[0].timestamp_epoch_sec, now);

    upsert_rollup_point_for_test(
        &db,
        MetricsHistoryTier::Rollup5m,
        RollupMetricsHistoryPoint {
            timestamp_epoch_sec: now - ROLLUP_5M_RETENTION_SECS - ROLLUP_5M_RESOLUTION_SECS,
            counter_values: [CounterRollupValue::default(); NUM_COUNTER_METRICS],
            gauge_values: [GaugeRollupValue::default(); NUM_GAUGE_METRICS],
            job_status_values: [GaugeRollupValue::default(); NUM_JOB_STATUS_METRICS],
        },
    );
    upsert_rollup_point_for_test(
        &db,
        MetricsHistoryTier::Rollup5m,
        RollupMetricsHistoryPoint {
            timestamp_epoch_sec: now,
            counter_values: [CounterRollupValue::default(); NUM_COUNTER_METRICS],
            gauge_values: [GaugeRollupValue::default(); NUM_GAUGE_METRICS],
            job_status_values: [GaugeRollupValue::default(); NUM_JOB_STATUS_METRICS],
        },
    );
    prune_metrics_history_for_test(&db, MetricsHistoryTier::Rollup5m, now);

    let MetricsHistoryQueryData::Rollup(five_minute_points) = db
        .read_metrics_history(MetricsHistoryTier::Rollup5m, 0, now)
        .unwrap()
        .data
    else {
        panic!("expected 5m rollup points");
    };
    assert_eq!(five_minute_points.len(), 1);
    assert_eq!(five_minute_points[0].timestamp_epoch_sec, now);

    upsert_rollup_point_for_test(
        &db,
        MetricsHistoryTier::Rollup1h,
        RollupMetricsHistoryPoint {
            timestamp_epoch_sec: now - ROLLUP_1H_RETENTION_SECS - ROLLUP_1H_RESOLUTION_SECS,
            counter_values: [CounterRollupValue::default(); NUM_COUNTER_METRICS],
            gauge_values: [GaugeRollupValue::default(); NUM_GAUGE_METRICS],
            job_status_values: [GaugeRollupValue::default(); NUM_JOB_STATUS_METRICS],
        },
    );
    upsert_rollup_point_for_test(
        &db,
        MetricsHistoryTier::Rollup1h,
        RollupMetricsHistoryPoint {
            timestamp_epoch_sec: now,
            counter_values: [CounterRollupValue::default(); NUM_COUNTER_METRICS],
            gauge_values: [GaugeRollupValue::default(); NUM_GAUGE_METRICS],
            job_status_values: [GaugeRollupValue::default(); NUM_JOB_STATUS_METRICS],
        },
    );
    prune_metrics_history_for_test(&db, MetricsHistoryTier::Rollup1h, now);

    let MetricsHistoryQueryData::Rollup(hourly_points) = db
        .read_metrics_history(MetricsHistoryTier::Rollup1h, 0, now)
        .unwrap()
        .data
    else {
        panic!("expected hourly rollup points");
    };
    assert_eq!(hourly_points.len(), 1);
    assert_eq!(hourly_points[0].timestamp_epoch_sec, now);
}

#[test]
fn metrics_history_cadence_writes_rollups_and_prunes_only_when_due() {
    let mut cadence = MetricsHistoryCadence::default();
    let mut rollup_5m = Vec::new();
    let mut rollup_1h = Vec::new();
    let (mut prune_raw, mut prune_5m, mut prune_1h) = (0, 0, 0);
    // Two hours of samples at the sampler's 10 s period.
    for ts in (10..=7_200).step_by(10) {
        let plan = cadence.plan(ts);
        rollup_5m.extend(plan.rollup_5m_bucket);
        rollup_1h.extend(plan.rollup_1h_bucket);
        prune_raw += usize::from(plan.prune_raw);
        prune_5m += usize::from(plan.prune_5m);
        prune_1h += usize::from(plan.prune_1h);
        cadence.commit(ts, &plan);
    }

    // The first sample closes the bucket before it; after that each bucket
    // is aggregated exactly once, by the first sample past its end.
    let expected_5m: Vec<i64> = (0..=6_900).step_by(300).collect();
    assert_eq!(rollup_5m, expected_5m);
    assert_eq!(rollup_1h, vec![0, 3_600]);
    assert_eq!(prune_raw, 24);
    assert_eq!(prune_5m, 2);
    assert_eq!(prune_1h, 1);
}

#[test]
fn metrics_history_cadence_replans_work_from_a_failed_write() {
    let mut cadence = MetricsHistoryCadence::default();
    let first = cadence.plan(290);
    cadence.commit(290, &first);
    let closing = cadence.plan(300);
    assert_eq!(closing.rollup_5m_bucket, None);
    cadence.commit(300, &closing);

    // The sample that moves past the 5-minute bucket fails to write and is
    // not committed, so the next sample still carries the bucket.
    let failed = cadence.plan(310);
    assert_eq!(failed.rollup_5m_bucket, Some(300));
    let retried = cadence.plan(320);
    assert_eq!(retried.rollup_5m_bucket, Some(300));
}

#[test]
fn metrics_history_points_written_by_cadence_build_closed_rollups() {
    let db = Database::open_in_memory().unwrap();
    let mut cadence = MetricsHistoryCadence::default();
    let counts = JobStatusCounts::from_jobs(&[job_info(1, JobStatus::Queued)]);
    for ts in (10..=610).step_by(10) {
        let plan = cadence.plan(ts);
        db.record_metrics_history_point(
            ts,
            &sample_snapshot(ts as u64 * 10, 0, 0, 100, 1, 1.0, 0.5),
            &counts,
            plan,
        )
        .unwrap();
        cadence.commit(ts, &plan);
    }

    let MetricsHistoryQueryData::Rollup(points) = db
        .read_metrics_history(MetricsHistoryTier::Rollup5m, 0, 900)
        .unwrap()
        .data
    else {
        panic!("expected rollup metrics history points");
    };
    let ends: Vec<i64> = points
        .iter()
        .map(|point| point.timestamp_epoch_sec)
        .collect();
    assert_eq!(ends, vec![300, 600]);
    for point in &points {
        assert!((point.gauge_values[0].avg - 100.0).abs() < 0.001);
        assert_eq!(point.gauge_values[0].sample_count, 30);
        assert!((point.job_status_values[0].avg - 1.0).abs() < 0.001);
    }
}
