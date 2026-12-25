// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.

use weaver_server_core::operations::metrics_store::OperationsMetricsStoreQueries;
use weaver_server_core::settings::queries::SettingsQueries;

use crate::common::{TestHarness, assert_no_errors, response_data};
use weaver_server_core::{
    DownloadState, JobId, JobInfo, JobStatus, MetricsSnapshot, PostState, RunState,
};

fn now_epoch_sec() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

fn history_snapshot(speed: u64, bytes_downloaded: u64) -> MetricsSnapshot {
    MetricsSnapshot {
        bytes_downloaded,
        bytes_decoded: bytes_downloaded / 2,
        bytes_committed: bytes_downloaded / 3,
        download_queue_depth: 1,
        articles_in_flight: 0,
        active_decodes: 0,
        decode_pending: 0,
        decode_pending_bytes: 0,
        decode_active_bytes: 0,
        commit_pending: 0,
        write_buffered_bytes: speed * 2,
        write_buffered_segments: 1,
        write_pending_bytes: speed * 2,
        uu_spooled_bytes: 0,
        uu_spooled_segments: 0,
        direct_write_evictions: 0,
        deobfuscated_members_renamed: 0,
        decode_pressure_soft_limit_bytes: 0,
        decode_pressure_hard_limit_bytes: 0,
        write_pressure_soft_limit_bytes: 0,
        write_pressure_hard_limit_bytes: 0,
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
        segments_downloaded: bytes_downloaded / 100,
        segments_decoded: bytes_downloaded / 200,
        segments_committed: bytes_downloaded / 300,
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
        current_download_speed: speed,
        crc_errors: 0,
        recovery_queue_depth: 0,
        articles_per_sec: 3.0,
        decode_rate_mbps: 1.5,
        par3: Default::default(),
    }
}

fn history_job(job_id: u64, status: JobStatus) -> JobInfo {
    JobInfo {
        send_wait: None,
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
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
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 0.0,
        server_attribution: Vec::new(),
    }
}

#[tokio::test]
async fn version_returns_nonempty_string() {
    let h = TestHarness::new().await;
    let resp = h.execute("{ version }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let version = data["version"].as_str().unwrap();
    assert!(!version.is_empty());
}

#[tokio::test]
async fn metrics_returns_default_counters() {
    let h = TestHarness::new().await;
    let resp = h
        .execute("{ metrics { bytesDownloaded currentDownloadSpeed } }")
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let metrics = &data["metrics"];
    assert!(metrics["bytesDownloaded"].is_number());
}

#[tokio::test]
async fn is_paused_false_by_default() {
    let h = TestHarness::new().await;
    let resp = h.execute("{ isPaused }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert!(!data["isPaused"].as_bool().unwrap());
}

#[tokio::test]
async fn is_paused_true_after_pause_all() {
    let h = TestHarness::new().await;
    let resp = h.execute("mutation { pauseAll }").await;
    assert_no_errors(&resp);

    let resp = h.execute("{ isPaused }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert!(data["isPaused"].as_bool().unwrap());
}

#[tokio::test(start_paused = true)]
async fn timed_pause_all_resumes_after_the_duration() {
    let h = TestHarness::new().await;
    let before = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let resp = h
        .execute("mutation { pauseAll(resumeAfterSecs: 1800) }")
        .await;
    assert_no_errors(&resp);
    assert!(h.handle.is_globally_paused());

    let resume_at = h.scheduled_resume.resume_at().await;
    assert!(resume_at >= before + 1800);
    assert_eq!(
        h.db.get_setting("nzbget.scheduled_resume_at").unwrap(),
        Some(resume_at.to_string())
    );
    let resp = h.execute("{ globalQueueState { resumeAtEpochMs } }").await;
    assert_no_errors(&resp);
    assert_eq!(
        response_data(&resp)["globalQueueState"]["resumeAtEpochMs"].as_u64(),
        Some(resume_at * 1000)
    );

    // The timer sleeps on the paused clock from whenever its task first runs,
    // so the clock steps a second at a time until the queue is out of the
    // pause rather than jumping once past a deadline it may not have set yet.
    while h.handle.is_globally_paused() {
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
    }
    assert_eq!(h.scheduled_resume.resume_at().await, 0);
    let resp = h.execute("{ globalQueueState { resumeAtEpochMs } }").await;
    assert_no_errors(&resp);
    assert!(response_data(&resp)["globalQueueState"]["resumeAtEpochMs"].is_null());
}

#[tokio::test]
async fn timed_pause_all_rejects_out_of_range_durations() {
    let h = TestHarness::new().await;
    for secs in [0, 2_592_001] {
        let resp = h
            .execute(&format!("mutation {{ pauseAll(resumeAfterSecs: {secs}) }}"))
            .await;
        assert!(!resp.errors.is_empty(), "{secs} accepted");
    }
    assert!(!h.handle.is_globally_paused());
}

#[tokio::test(start_paused = true)]
async fn graphql_global_pause_surfaces_cancel_scheduled_resume() {
    let h = TestHarness::new().await;
    let mutations = [
        ("mutation { pauseAll }", true),
        ("mutation { resumeAll }", false),
        ("mutation { pauseQueue { success } }", true),
        ("mutation { resumeQueue { success } }", false),
    ];

    for (mutation, expected_paused) in mutations {
        h.scheduled_resume.pause_all().await.unwrap();
        let deadline = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 60;
        h.scheduled_resume.schedule_resume(deadline).await.unwrap();
        tokio::task::yield_now().await;

        let resp = h.execute(mutation).await;
        assert_no_errors(&resp);
        assert_eq!(h.scheduled_resume.resume_at().await, 0);
        assert_eq!(
            h.db.get_setting("nzbget.scheduled_resume_at").unwrap(),
            None
        );

        tokio::time::advance(std::time::Duration::from_secs(61)).await;
        tokio::task::yield_now().await;
        assert_eq!(h.handle.is_globally_paused(), expected_paused);
    }
}

#[tokio::test]
async fn is_paused_false_after_resume_all() {
    let h = TestHarness::new().await;
    h.execute("mutation { pauseAll }").await;
    h.execute("mutation { resumeAll }").await;

    let resp = h.execute("{ isPaused }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert!(!data["isPaused"].as_bool().unwrap());
}

#[tokio::test]
async fn download_block_idle_by_default() {
    let h = TestHarness::new().await;
    let resp = h.execute("{ downloadBlock { kind } }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let kind = data["downloadBlock"]["kind"].as_str().unwrap();
    assert_eq!(kind, "NONE");
}

#[tokio::test]
async fn download_block_names_no_slow_volume_by_default() {
    let h = TestHarness::new().await;
    let id = h.submit_test_nzb("Idle.Disk").await;
    let resp = h
        .execute(
            "{ globalQueueState { downloadBlock { diskVolumes { label } } } \
               queuePage(input: { pageIndex: 0, pageSize: 50 }) { items { id diskWrite { volume } } } \
               queueItems { id diskWrite { volume } } \
               queueItem(id: ID) { id diskWrite { volume } } }"
                .replace("ID", &id.to_string())
                .as_str(),
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert_eq!(
        data["globalQueueState"]["downloadBlock"]["diskVolumes"],
        serde_json::json!([])
    );
    let row = serde_json::json!({ "id": id, "diskWrite": null });
    assert_eq!(data["queuePage"]["items"], serde_json::json!([row]));
    assert_eq!(data["queueItems"], serde_json::json!([row]));
    assert_eq!(data["queueItem"], row);
}

// Figures a screen shows exactly: 28 MiB/s and 240 MiB waiting.
const RATE: u64 = 28 << 20;
const WAITING: u64 = 240 << 20;

#[tokio::test]
async fn a_slow_volume_shows_its_figures_and_names_its_jobs() {
    let h = TestHarness::new().await;
    let held = h.submit_test_nzb("Held.By.Disk").await;
    let free = h.submit_test_nzb("Elsewhere").await;
    h.shared_state
        .mark_disk_for_test("/mnt/nas", RATE, WAITING, true, &[JobId(held)], &[]);

    let resp = h
        .execute(
            "{ downloadBlock { kind diskVolumes { label slow writeRateBytesPerSec waitingBytes } } \
               globalQueueState { downloadBlock { diskVolumes { label } } } \
               queuePage(input: { pageIndex: 0, pageSize: 50 }) { items { id \
                 diskWrite { volume slow draining } } } \
               queueItem(id: HELD) { diskWrite { volume } } }"
                .replace("HELD", &held.to_string())
                .as_str(),
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    // A slow disk is no hold of its own: the block's kind is unchanged.
    assert_eq!(data["downloadBlock"]["kind"], "NONE");
    assert_eq!(
        data["downloadBlock"]["diskVolumes"],
        serde_json::json!([{
            "label": "/mnt/nas",
            "slow": true,
            "writeRateBytesPerSec": RATE,
            "waitingBytes": WAITING,
        }])
    );
    assert_eq!(
        data["globalQueueState"]["downloadBlock"]["diskVolumes"],
        serde_json::json!([{ "label": "/mnt/nas" }])
    );
    let mut items = data["queuePage"]["items"].as_array().unwrap().clone();
    items.sort_by_key(|item| item["id"].as_u64());
    assert_eq!(
        items,
        vec![
            serde_json::json!({ "id": held, "diskWrite": {
                "volume": "/mnt/nas",
                "slow": true,
                "draining": false,
            } }),
            serde_json::json!({ "id": free, "diskWrite": null }),
        ]
    );
    // One row alone reads the disk state for itself.
    assert_eq!(
        data["queueItem"]["diskWrite"],
        serde_json::json!({ "volume": "/mnt/nas" })
    );
}

// A job with nothing left to fetch and bytes still waiting is named on its
// disk, though the disk is not slow; the disk is listed with its figures,
// not slow.
#[tokio::test]
async fn a_draining_job_shows_its_volume_while_not_slow() {
    let h = TestHarness::new().await;
    let draining = h.submit_test_nzb("Writing.Out").await;
    h.shared_state
        .mark_disk_for_test("/mnt/usb", RATE, WAITING, false, &[], &[JobId(draining)]);

    let resp = h
        .execute(
            "{ downloadBlock { diskVolumes { label slow waitingBytes } } \
               queuePage(input: { pageIndex: 0, pageSize: 50 }) { items { id \
                 diskWrite { volume slow draining } } } }",
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert_eq!(
        data["downloadBlock"]["diskVolumes"],
        serde_json::json!([{ "label": "/mnt/usb", "slow": false, "waitingBytes": WAITING }])
    );
    assert_eq!(
        data["queuePage"]["items"],
        serde_json::json!([{ "id": draining, "diskWrite": {
            "volume": "/mnt/usb",
            "slow": false,
            "draining": true,
        } }])
    );
}

#[tokio::test]
async fn download_block_queryable_after_pause() {
    let h = TestHarness::new().await;
    h.execute("mutation { pauseAll }").await;

    let resp = h
        .execute("{ downloadBlock { kind egressId egressName } }")
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    // The mock scheduler's pauseAll only updates the paused flag, not the download block.
    // This test verifies the query is valid and returns correct types.
    assert!(data["downloadBlock"]["kind"].is_string());
    assert!(data["downloadBlock"]["egressId"].is_null());
    assert!(data["downloadBlock"]["egressName"].is_null());
}

#[tokio::test]
async fn metrics_has_expected_fields() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            "{ metrics { bytesDownloaded bytesDecoded bytesCommitted downloadQueueDepth segmentsDownloaded currentDownloadSpeed downloadLanesActive downloadLanesDepth2Active downloadLanesIssuingActive downloadLanesAwaitingWorkActive downloadLaneParksNoWorkTotal downloadPipelineProofPassTotal downloadPipelineReplayItemsTotal } }",
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let m = &data["metrics"];
    assert!(m["bytesDownloaded"].is_number());
    assert!(m["bytesDecoded"].is_number());
    assert!(m["downloadQueueDepth"].is_number());
    assert!(m["currentDownloadSpeed"].is_number());
    assert!(m["downloadLanesActive"].is_number());
    assert!(m["downloadLanesDepth2Active"].is_number());
    assert!(m["downloadLanesIssuingActive"].is_number());
    assert!(m["downloadLanesAwaitingWorkActive"].is_number());
    assert!(m["downloadLaneParksNoWorkTotal"].is_number());
    assert!(m["downloadPipelineProofPassTotal"].is_number());
    assert!(m["downloadPipelineReplayItemsTotal"].is_number());
}

#[tokio::test]
async fn metrics_history_returns_labeled_series() {
    let h = TestHarness::new().await;
    let now = now_epoch_sec();
    h.db.record_metrics_history_sample(
        now - 20,
        &history_snapshot(128, 1_000),
        &[
            history_job(1, JobStatus::Queued),
            history_job(2, JobStatus::Queued),
        ],
    )
    .unwrap();
    h.db.record_metrics_history_sample(
        now - 10,
        &history_snapshot(256, 1_600),
        &[
            history_job(1, JobStatus::Queued),
            history_job(2, JobStatus::Queued),
            history_job(3, JobStatus::Queued),
            history_job(4, JobStatus::Downloading),
        ],
    )
    .unwrap();

    let resp = h
        .execute(
            r#"{
                metricsHistory(
                    range: ONE_HOUR
                ) {
                    timestamps
                    resolutionSec
                    series {
                        metric
                        variant
                        labels {
                            key
                            value
                        }
                        values
                    }
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let result = &data["metricsHistory"];
    assert_eq!(result["timestamps"].as_array().unwrap().len(), 2);
    assert_eq!(result["resolutionSec"].as_i64().unwrap(), 10);
    let series = result["series"].as_array().unwrap();
    assert!(series.len() > 3);
    let queued = series
        .iter()
        .find(|entry| {
            entry["metric"].as_str() == Some("weaver_pipeline_jobs")
                && entry["variant"].as_str() == Some("ACTUAL")
                && entry["labels"][0]["value"].as_str() == Some("queued")
        })
        .unwrap();
    assert_eq!(queued["values"][0].as_f64().unwrap(), 2.0);
    assert_eq!(queued["values"][1].as_f64().unwrap(), 3.0);
    let downloading = series
        .iter()
        .find(|entry| {
            entry["metric"].as_str() == Some("weaver_pipeline_jobs")
                && entry["variant"].as_str() == Some("ACTUAL")
                && entry["labels"][0]["value"].as_str() == Some("downloading")
        })
        .unwrap();
    assert_eq!(downloading["values"][0].as_f64().unwrap(), 0.0);
    assert_eq!(downloading["values"][1].as_f64().unwrap(), 1.0);
    let speed = series
        .iter()
        .find(|entry| {
            entry["metric"].as_str()
                == Some("weaver_pipeline_current_download_speed_bytes_per_second")
                && entry["variant"].as_str() == Some("ACTUAL")
        })
        .unwrap();
    assert_eq!(speed["values"][0].as_f64().unwrap(), 128.0);
    assert_eq!(speed["values"][1].as_f64().unwrap(), 256.0);
}

#[tokio::test]
async fn metrics_history_uses_rollup_variants_for_24_hours() {
    let h = TestHarness::new().await;
    let now = now_epoch_sec();
    let closed_bucket_end = (now / 300) * 300;
    h.db.record_metrics_history_sample(
        closed_bucket_end - 240,
        &history_snapshot(64, 500),
        &[history_job(1, JobStatus::Queued)],
    )
    .unwrap();
    h.db.record_metrics_history_sample(
        closed_bucket_end - 60,
        &history_snapshot(128, 1_500),
        &[
            history_job(1, JobStatus::Queued),
            history_job(2, JobStatus::Downloading),
        ],
    )
    .unwrap();

    let resp = h
        .execute(
            r#"{
                metricsHistory(
                    range: TWENTY_FOUR_HOURS
                ) {
                    timestamps
                    resolutionSec
                    series {
                        metric
                        variant
                        values
                    }
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let result = &data["metricsHistory"];
    assert_eq!(result["resolutionSec"].as_i64().unwrap(), 300);
    assert_eq!(result["timestamps"].as_array().unwrap().len(), 1);
    let avg_series = result["series"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| {
            entry["metric"].as_str()
                == Some("weaver_pipeline_current_download_speed_bytes_per_second")
                && entry["variant"].as_str() == Some("AVG")
        })
        .unwrap();
    let peak_series = result["series"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| {
            entry["metric"].as_str()
                == Some("weaver_pipeline_current_download_speed_bytes_per_second")
                && entry["variant"].as_str() == Some("PEAK")
        })
        .unwrap();
    assert_eq!(avg_series["values"][0].as_f64().unwrap(), 96.0);
    assert_eq!(peak_series["values"][0].as_f64().unwrap(), 128.0);
}
