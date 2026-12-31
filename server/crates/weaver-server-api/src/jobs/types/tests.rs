// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use weaver_server_core::JobStatus;
use weaver_server_core::jobs::feed_verdict::FeedStop;
use weaver_server_core::jobs::ids::JobId;

fn base_job(status: JobStatus) -> weaver_server_core::JobInfo {
    let (download_state, post_state, run_state, error) = match &status {
        JobStatus::AwaitingQueueScripts => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::AwaitingQueueScripts,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Queued => (
            weaver_server_core::DownloadState::Queued,
            weaver_server_core::PostState::Idle,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Downloading => (
            weaver_server_core::DownloadState::Downloading,
            weaver_server_core::PostState::Idle,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::FetchingMetadata | JobStatus::Stalled => (
            weaver_server_core::DownloadState::Downloading,
            weaver_server_core::PostState::Idle,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::CheckingFiles => (
            weaver_server_core::DownloadState::Checking,
            weaver_server_core::PostState::Idle,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Seeding => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::Completed,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Checking => (
            weaver_server_core::DownloadState::Checking,
            weaver_server_core::PostState::Idle,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Verifying => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::Verifying,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::QueuedRepair => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::QueuedRepair,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Repairing => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::Repairing,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::QueuedExtract => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::QueuedExtract,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Extracting => (
            weaver_server_core::DownloadState::Downloading,
            weaver_server_core::PostState::Extracting,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Moving => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::Finalizing,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Sending => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::Sending,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::QueuedPostProcessing => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::QueuedPostProcessing,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::PostProcessing => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::PostProcessing,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Complete | JobStatus::Partial => (
            weaver_server_core::DownloadState::Complete,
            weaver_server_core::PostState::Completed,
            weaver_server_core::RunState::Active,
            None,
        ),
        JobStatus::Failed { error } => (
            weaver_server_core::DownloadState::Failed,
            weaver_server_core::PostState::Failed,
            weaver_server_core::RunState::Active,
            Some(error.to_string()),
        ),
        JobStatus::Paused => (
            weaver_server_core::DownloadState::Downloading,
            weaver_server_core::PostState::Idle,
            weaver_server_core::RunState::Paused,
            None,
        ),
    };
    weaver_server_core::JobInfo {
        send_wait: None,
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: JobId(42),
        job_hash: None,
        name: "Facade.Test.Release".to_string(),
        status,
        download_state,
        finalizing_download: false,
        fetching_repair_data: false,
        post_state,
        run_state,
        progress: 0.5,
        total_bytes: 1_000,
        downloaded_bytes: 500,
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
        category: Some("movies".to_string()),
        metadata: vec![
            ("source".to_string(), "api".to_string()),
            (
                CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
                "req-42".to_string(),
            ),
        ]
        .into(),
        output_dir: Some("/tmp/out".to_string()),
        failure_cause: None,
        error,
        download_wait_reason: None,
        download_retry_at_epoch_ms: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 1_700_000_000_000.0,
        server_attribution: Vec::new(),
    }
}

#[test]
fn propagation_hold_projects_into_the_queue_item_with_a_deadline() {
    let mut info = base_job(JobStatus::Downloading);
    info.download_state = weaver_server_core::DownloadState::Queued;
    info.download_wait_reason =
        Some(weaver_server_core::jobs::wait_reason::WaitCode::Propagation.into());
    info.download_retry_at_epoch_ms = Some(1_800_000_000_000.0);
    let item = queue_item_from_job(&info);
    assert_eq!(item.state, QueueItemState::Queued);
    assert_eq!(
        item.download_wait_reason,
        info.download_wait_reason.as_ref().map(ToString::to_string)
    );
    assert_eq!(
        item.download_retry_at_epoch_ms,
        info.download_retry_at_epoch_ms
    );
}

// A job waiting for a download slot is queued, whatever its download lane
// says and for the download counters too.
#[test]
fn a_job_waiting_for_a_download_slot_is_queued() {
    for lane in [
        weaver_server_core::DownloadState::Queued,
        weaver_server_core::DownloadState::Downloading,
    ] {
        let mut info = base_job(JobStatus::Downloading);
        info.download_state = lane;
        info.download_wait_reason = None;
        assert_eq!(
            queue_item_state_from_job_info_for_download_accounting(&info),
            QueueItemState::Downloading
        );
        info.download_wait_reason =
            Some(weaver_server_core::jobs::wait_reason::WaitCode::NzbSlot.into());
        assert_eq!(queue_item_from_job(&info).state, QueueItemState::Queued);
        assert_eq!(
            queue_item_state_from_job_info_for_download_accounting(&info),
            QueueItemState::Queued
        );
    }
}

#[test]
fn queue_item_collapses_internal_waiting_states() {
    let repair = queue_item_from_job(&base_job(JobStatus::QueuedRepair));
    assert_eq!(repair.state, QueueItemState::Queued);
    assert_eq!(repair.wait_reason, Some(QueueWaitReason::RepairCapacity));

    let extract = queue_item_from_job(&base_job(JobStatus::QueuedExtract));
    assert_eq!(extract.state, QueueItemState::Queued);
    assert_eq!(
        extract.wait_reason,
        Some(QueueWaitReason::ExtractionCapacity)
    );
}

// A job that waits for room on a disk says so in any phase, ahead of the
// capacity its phase queues it for.
#[test]
fn a_job_waiting_for_disk_space_says_so_in_any_phase() {
    for status in [JobStatus::Downloading, JobStatus::QueuedExtract] {
        let mut info = base_job(status);
        info.download_wait_reason =
            Some(weaver_server_core::jobs::wait_reason::WaitCode::DiskSpace.into());
        let item = queue_item_from_job(&info);
        assert_eq!(item.wait_reason, Some(QueueWaitReason::DiskSpace));
        assert_eq!(
            item.download_wait_reason,
            info.download_wait_reason.as_ref().map(ToString::to_string)
        );
    }
}

#[test]
fn a_partial_job_reads_as_failed() {
    let item = queue_item_from_job(&base_job(JobStatus::Partial));
    assert_eq!(item.state, QueueItemState::Failed);
    assert_eq!(
        JobStatusGql::from(&JobStatus::Partial),
        JobStatusGql::Failed
    );
}

#[test]
fn queue_item_maps_moving_to_finalizing() {
    let item = queue_item_from_job(&base_job(JobStatus::Moving));
    assert_eq!(item.state, QueueItemState::Finalizing);
    assert_eq!(item.client_request_id.as_deref(), Some("req-42"));
    assert_eq!(item.attributes.len(), 1);
    assert_eq!(item.attributes[0].key, "source");
}

#[test]
fn internal_metadata_is_not_projected_to_readers() {
    let mut info = base_job(JobStatus::Queued);
    weaver_server_core::ingest::metadata::edit_shared(&mut info.metadata, |list| {
        list.extend([
            (
                "weaver.submission.source_url".into(),
                "https://example.invalid/nzb?token=private".into(),
            ),
            (
                "weaver.post_processing.script_override".into(),
                "disabled.sh".into(),
            ),
        ])
    });
    let detail = Job::from(&info);
    assert_eq!(detail.metadata.len(), 1);
    assert_eq!(detail.metadata[0].key, "source");
    let item = queue_item_from_job(&info);
    assert_eq!(item.attributes.len(), 1);
    assert_eq!(item.attributes[0].key, "source");
}

#[test]
fn submission_rejects_internal_attribute_keys() {
    for key in [
        "weaver.post_processing.script_override",
        "WEAVER.submission.add_to_top",
        CLIENT_REQUEST_ID_ATTRIBUTE_KEY,
    ] {
        assert!(
            submit_metadata(
                Some(vec![AttributeInput {
                    key: key.into(),
                    value: "disabled.sh".into(),
                }]),
                None,
            )
            .is_err()
        );
    }
}

#[test]
fn submission_attributes_are_bounded_whole() {
    use weaver_server_core::history::attributes::{
        AttributeLimit, MAX_ATTRIBUTE_BYTES, MAX_ATTRIBUTE_KEY_BYTES, MAX_ATTRIBUTES,
    };
    let pairs = |count: usize, key_len: usize, value_len: usize| {
        Some(
            (0..count)
                .map(|at| AttributeInput {
                    key: format!("{at:0key_len$}"),
                    value: "v".repeat(value_len),
                })
                .collect::<Vec<_>>(),
        )
    };
    let refused = |attributes| match submit_metadata(attributes, Some("request".into())) {
        Err(SubmitMetadataError::Limit(limit)) => Some(limit),
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => None,
    };
    // At each bound the list is taken whole, with the request id after it.
    let at_bounds = submit_metadata(pairs(MAX_ATTRIBUTES, 8, 0), Some("request".into())).unwrap();
    assert_eq!(at_bounds.len(), MAX_ATTRIBUTES + 1);
    assert_eq!(refused(pairs(1, MAX_ATTRIBUTE_KEY_BYTES, 0)), None);
    assert_eq!(refused(pairs(1, 8, MAX_ATTRIBUTE_BYTES - 8)), None);
    // One past any bound refuses the whole list, naming the bound.
    assert_eq!(
        refused(pairs(MAX_ATTRIBUTES + 1, 8, 0)),
        Some(AttributeLimit::Count)
    );
    assert_eq!(
        refused(pairs(1, MAX_ATTRIBUTE_KEY_BYTES + 1, 0)),
        Some(AttributeLimit::KeyBytes)
    );
    assert_eq!(
        refused(pairs(1, 8, MAX_ATTRIBUTE_BYTES - 7)),
        Some(AttributeLimit::TotalBytes)
    );
    // Scryer's own submission is far inside every bound.
    assert_eq!(
        refused(Some(
            [
                ("*scryer_title_id", "0190a9b2-4c4e-7a3c-9d0e-5f6a7b8c9d0e"),
                ("*scryer_facet", "series"),
                ("*scryer_import_purpose", "standard"),
                (
                    "*scryer_download_id",
                    "0190a9b2-4c4e-7a3c-9d0e-5f6a7b8c9d0f"
                ),
                ("*scryer_imdb_id", "tt0000001"),
            ]
            .into_iter()
            .map(|(key, value)| AttributeInput {
                key: key.into(),
                value: value.into(),
            })
            .collect()
        )),
        None
    );
    // The refusal carries the bound as `reason` beside `INVALID_INPUT`.
    let error = submit_metadata_refusal(SubmitMetadataError::Limit(AttributeLimit::Count));
    let extensions = error.extensions();
    assert_eq!(
        extensions.get("code"),
        Some(&graphql_turbo::Value::from("INVALID_INPUT"))
    );
    assert_eq!(
        extensions.get("reason"),
        Some(&graphql_turbo::Value::from("ATTRIBUTE_COUNT"))
    );
}

#[test]
fn queue_item_maps_checking_to_verifying() {
    let item = queue_item_from_job(&base_job(JobStatus::Checking));
    assert_eq!(item.state, QueueItemState::Verifying);
    assert_eq!(item.download_state, QueueDownloadState::Checking);
    assert_eq!(item.post_state, QueuePostState::Idle);
}

#[test]
fn queue_item_keeps_active_download_primary_over_extracting() {
    let item = queue_item_from_job(&base_job(JobStatus::Extracting));
    assert_eq!(item.state, QueueItemState::Downloading);
    assert_eq!(item.download_state, QueueDownloadState::Downloading);
    assert_eq!(item.post_state, QueuePostState::Extracting);
}

#[test]
fn queue_item_uses_extracting_after_download_work_finishes() {
    let mut job = base_job(JobStatus::Extracting);
    job.download_state = weaver_server_core::DownloadState::Complete;

    let item = queue_item_from_job(&job);

    assert_eq!(item.state, QueueItemState::Extracting);
    assert_eq!(item.download_state, QueueDownloadState::Complete);
    assert_eq!(item.post_state, QueuePostState::Extracting);
}

#[test]
fn queue_item_uses_post_lane_over_stale_lifecycle_status() {
    let mut job = base_job(JobStatus::Extracting);
    job.download_state = weaver_server_core::DownloadState::Complete;
    job.post_state = weaver_server_core::PostState::Verifying;

    let item = queue_item_from_job(&job);

    assert_eq!(item.state, QueueItemState::Verifying);
    assert_eq!(item.download_state, QueueDownloadState::Complete);
    assert_eq!(item.post_state, QueuePostState::Verifying);
}

#[test]
fn queue_item_keeps_active_download_primary_over_verifying() {
    let mut job = base_job(JobStatus::Verifying);
    job.download_state = weaver_server_core::DownloadState::Downloading;

    let item = queue_item_from_job(&job);

    assert_eq!(item.state, QueueItemState::Downloading);
    assert_eq!(item.download_state, QueueDownloadState::Downloading);
    assert_eq!(item.post_state, QueuePostState::Verifying);
}

#[test]
fn queue_item_shows_finalizing_download_after_the_download_lane_finishes() {
    let mut job = base_job(JobStatus::Downloading);
    job.download_state = weaver_server_core::DownloadState::Complete;
    job.finalizing_download = true;

    let item = queue_item_from_job(&job);

    assert_eq!(item.state, QueueItemState::FinalizingDownload);
    assert_eq!(item.download_state, QueueDownloadState::Complete);
    assert_eq!(item.post_state, QueuePostState::Idle);
}

#[test]
fn queue_item_shows_completion_critical_repair_fetch_ahead_of_generic_finalizing() {
    let mut job = base_job(JobStatus::Downloading);
    job.download_state = weaver_server_core::DownloadState::Complete;
    job.finalizing_download = true;
    job.fetching_repair_data = true;

    let item = queue_item_from_job(&job);

    assert_eq!(item.state, QueueItemState::FetchingRepairData);
    assert_eq!(item.download_state, QueueDownloadState::Complete);
    assert_eq!(item.post_state, QueuePostState::Idle);
}

#[test]
fn queue_item_names_the_repair_fetch_while_its_recovery_articles_download() {
    // The payload is in and the lanes now carry recovery articles: the
    // pipeline reports that as `fetching_repair_data`, and it outranks the
    // download lane's own label.
    for download_state in [
        weaver_server_core::DownloadState::Downloading,
        weaver_server_core::DownloadState::Queued,
    ] {
        let mut job = base_job(JobStatus::Downloading);
        job.download_state = download_state;
        job.fetching_repair_data = true;

        let item = queue_item_from_job(&job);

        assert_eq!(item.state, QueueItemState::FetchingRepairData);
        assert_eq!(item.post_state, QueuePostState::Idle);
    }
}

#[test]
fn synthetic_download_flags_never_override_terminal_or_post_processing_states() {
    for (status, expected) in [
        (JobStatus::Paused, QueueItemState::Paused),
        (
            JobStatus::Failed {
                error: weaver_server_core::jobs::job_failure::JobFailure::unclassified("failed"),
            },
            QueueItemState::Failed,
        ),
        (JobStatus::Complete, QueueItemState::Completed),
        (JobStatus::Verifying, QueueItemState::Verifying),
        (JobStatus::Repairing, QueueItemState::Repairing),
        (JobStatus::Extracting, QueueItemState::Extracting),
        (JobStatus::Moving, QueueItemState::Finalizing),
        (JobStatus::Sending, QueueItemState::Finalizing),
        (JobStatus::PostProcessing, QueueItemState::PostProcessing),
    ] {
        let mut job = base_job(status);
        job.download_state = weaver_server_core::DownloadState::Complete;
        job.finalizing_download = true;
        job.fetching_repair_data = true;

        assert_eq!(queue_item_from_job(&job).state, expected);
    }
}

#[test]
fn queue_item_keeps_active_download_primary_over_every_lifecycle_overlay() {
    for status in [
        JobStatus::Queued,
        JobStatus::Downloading,
        JobStatus::Checking,
        JobStatus::Verifying,
        JobStatus::QueuedRepair,
        JobStatus::Repairing,
        JobStatus::QueuedExtract,
        JobStatus::Extracting,
        JobStatus::QueuedPostProcessing,
        JobStatus::Complete,
    ] {
        let mut job = base_job(status);
        job.download_state = weaver_server_core::DownloadState::Downloading;

        assert_eq!(queue_item_from_job(&job).state, QueueItemState::Downloading);
    }
}

#[test]
fn queue_item_keeps_the_delivery_tail_primary_over_a_stale_download_projection() {
    // The move is gated on the terminal delivery census, so a live
    // download-activity signal at that point is scheduler residue. The row
    // must name the work it is actually doing, matching its progress bar.
    for (status, expected) in [
        (JobStatus::Moving, QueueItemState::Finalizing),
        (JobStatus::Sending, QueueItemState::Finalizing),
        (JobStatus::PostProcessing, QueueItemState::PostProcessing),
    ] {
        let mut job = base_job(status);
        job.download_state = weaver_server_core::DownloadState::Downloading;

        assert_eq!(queue_item_from_job(&job).state, expected);
        // Compatibility counters keep reading the download lane as active.
        assert_eq!(
            queue_item_state_from_job_info_for_download_accounting(&job),
            QueueItemState::Downloading
        );
    }
}

#[test]
fn download_accounting_keeps_the_active_download_lane_primary() {
    let mut job = base_job(JobStatus::Extracting);
    job.finalizing_download = true;
    job.fetching_repair_data = true;

    assert_eq!(
        queue_item_state_from_job_info_for_download_accounting(&job),
        QueueItemState::Downloading
    );
}

#[test]
fn download_accounting_uses_control_and_terminal_lanes_over_stale_lifecycle_status() {
    let mut paused = base_job(JobStatus::Downloading);
    paused.run_state = weaver_server_core::RunState::Paused;
    assert_eq!(
        queue_item_state_from_job_info_for_download_accounting(&paused),
        QueueItemState::Paused
    );

    // The global pause holds a started download: the lifecycle status stays
    // Downloading while no lane holds the job, and the counters read it
    // Paused, not as a laneless active download.
    let mut held = base_job(JobStatus::Downloading);
    held.run_state = weaver_server_core::RunState::Paused;
    held.download_state = weaver_server_core::DownloadState::Queued;
    assert_eq!(
        queue_item_state_from_job_info_for_download_accounting(&held),
        QueueItemState::Paused
    );

    let mut failed = base_job(JobStatus::Downloading);
    failed.post_state = weaver_server_core::PostState::Failed;
    assert_eq!(
        queue_item_state_from_job_info_for_download_accounting(&failed),
        QueueItemState::Failed
    );

    let mut completed = base_job(JobStatus::Downloading);
    completed.download_state = weaver_server_core::DownloadState::Complete;
    completed.post_state = weaver_server_core::PostState::Completed;
    assert_eq!(
        queue_item_state_from_job_info_for_download_accounting(&completed),
        QueueItemState::Completed
    );
}

#[test]
fn inactive_download_projection_is_queued_in_queue_state_and_summary() {
    let mut inactive = base_job(JobStatus::Downloading);
    inactive.download_state = weaver_server_core::DownloadState::Queued;
    let active = base_job(JobStatus::Downloading);
    let items = vec![queue_item_from_job(&inactive), queue_item_from_job(&active)];

    assert_eq!(items[0].state, QueueItemState::Queued);
    assert_eq!(items[1].state, QueueItemState::Downloading);

    let metrics = weaver_server_core::PipelineMetrics::new().snapshot();
    let summary = queue_summary(&items, &metrics);
    assert_eq!(summary.queued_items, 1);
    assert_eq!(summary.active_items, 1);
}

#[test]
fn job_status_gql_maps_checking_to_verifying() {
    assert_eq!(
        JobStatusGql::from(&JobStatus::Checking),
        JobStatusGql::Verifying
    );
}

#[test]
fn queue_item_surfaces_unhealthy_attention() {
    let stops = [
        FeedStop::Health {
            health: 700,
            critical: 850,
            sampled: None,
        },
        FeedStop::FirstArticles {
            missing: 10,
            total: 12,
        },
    ];
    for stop in stops {
        for state in [
            weaver_server_core::DownloadState::Downloading,
            weaver_server_core::DownloadState::Queued,
        ] {
            let mut job = base_job(JobStatus::Downloading);
            job.download_state = state;
            job.failed_bytes = 1234;
            job.health = 700;
            job.feed_stop = Some(stop.clone());
            let item = queue_item_from_job(&job);
            let attention = item.attention.expect("attention should exist");
            assert_eq!(attention.code, AttentionCode::UnhealthyArticles);
            assert_eq!(
                attention.message,
                "1234 bytes are currently missing or unhealthy for this item"
            );
            assert_eq!(attention.lost_bytes, Some(1234));
        }
    }
}

// What recovery may still cover asks nothing of the operator, waiting or
// downloading: the item's failed bytes and health already say it.
#[test]
fn a_loss_recovery_can_cover_raises_no_attention() {
    for state in [
        weaver_server_core::DownloadState::Downloading,
        weaver_server_core::DownloadState::Queued,
    ] {
        let mut job = base_job(JobStatus::Downloading);
        job.download_state = state;
        job.failed_bytes = 100;
        for (health, critical) in [(900, None), (900, Some(850)), (850, Some(850))] {
            job.health = health;
            job.critical_health = critical;
            let item = queue_item_from_job(&job);
            assert_eq!(item.attention, None, "{health} {critical:?}");
            assert_eq!(item.failed_bytes, 100);
        }
    }
}

// A loss past what recovery covers asks for attention though the feed never
// gave the post up.
#[test]
fn a_loss_past_recovery_raises_attention_with_no_stop() {
    let mut job = base_job(JobStatus::Downloading);
    job.failed_bytes = 151;
    job.health = 849;
    job.critical_health = Some(850);
    let attention = queue_item_from_job(&job).attention.expect("attention");
    assert_eq!(attention.code, AttentionCode::UnhealthyArticles);
    assert_eq!(attention.lost_bytes, Some(151));
}

// The code is typed inside the server and answers with the released word.
#[tokio::test]
async fn attention_answers_its_released_codes() {
    struct Query(QueueAttention);
    #[graphql_turbo::Object]
    impl Query {
        async fn attention(&self) -> &QueueAttention {
            &self.0
        }
    }
    for (code, word) in [
        (AttentionCode::JobFailed, "JOB_FAILED"),
        (AttentionCode::Attention, "ATTENTION"),
        (AttentionCode::Cancelled, "CANCELLED"),
        (AttentionCode::WaitingForVolumes, "WAITING_FOR_VOLUMES"),
        (AttentionCode::AwaitingRepair, "AWAITING_REPAIR"),
        (AttentionCode::UnhealthyArticles, "UNHEALTHY_ARTICLES"),
    ] {
        let schema = graphql_turbo::Schema::new(
            Query(QueueAttention {
                code,
                message: "words".to_string(),
                lost_bytes: None,
            }),
            graphql_turbo::EmptyMutation,
            graphql_turbo::EmptySubscription,
        )
        .unwrap();
        let answer = schema
            .execute("{ attention { code message lostBytes } }")
            .await
            .into_result()
            .unwrap();
        assert_eq!(
            serde_json::to_value(&answer.data).unwrap(),
            serde_json::json!({
                "attention": { "code": word, "message": "words", "lostBytes": null }
            })
        );
        assert_eq!(serde_json::to_value(code).unwrap(), word);
    }
}

#[test]
fn queue_item_builds_for_a_name_that_is_not_media() {
    let mut job = base_job(JobStatus::Downloading);
    job.name = "ubuntu-24.04.2-live-server-amd64".to_string();
    job.category = None;

    let item = queue_item_from_job(&job);

    assert_eq!(item.display_title, "ubuntu-24 04 2-live-server-amd64");
}

#[test]
fn queue_item_exposes_waiting_post_state_attention() {
    let mut job = base_job(JobStatus::Downloading);
    job.post_state = weaver_server_core::PostState::WaitingForVolumes;
    let item = queue_item_from_job(&job);
    assert_eq!(item.state, QueueItemState::Downloading);
    assert_eq!(item.post_state, QueuePostState::WaitingForVolumes);
    let attention = item.attention.expect("attention should exist");
    assert_eq!(attention.code, AttentionCode::WaitingForVolumes);
}

#[test]
fn persisted_queue_event_replays_pre_lane_payloads() {
    let payload = r#"{
        "occurred_at_ms": 1700000000000,
        "kind": "ItemProgress",
        "item_id": 42,
        "item": {
            "id": 42,
            "name": "Facade.Test.Release",
            "display_title": "Facade Test Release",
            "original_title": "Facade.Test.Release",
            "parsed_release": { "normalized_title": "" },
            "state": "Downloading",
            "wait_reason": null,
            "error": null,
            "progress_percent": 12.5,
            "total_bytes": 1000,
            "downloaded_bytes": 125,
            "optional_recovery_bytes": 0,
            "optional_recovery_downloaded_bytes": 0,
            "failed_bytes": 0,
            "health": 1000,
            "has_password": false,
            "category": null,
            "attributes": [],
            "client_request_id": null,
            "output_dir": null,
            "created_at": "2023-11-14T22:13:20Z",
            "attention": null
        },
        "state": "Downloading",
        "previous_state": null,
        "attention": null,
        "global_state": null
    }"#;

    // A payload written before 0.17 carries a `parsed_release` object; it is
    // ignored.
    let event: PersistedQueueEvent =
        weaver_json::from_str(payload).expect("old event payload should decode");
    let item = event.item.expect("item should decode");
    assert_eq!(item.download_state, QueueDownloadState::Downloading);
    assert_eq!(item.post_state, QueuePostState::Idle);
}

#[test]
fn queue_filter_supports_exact_attribute_matches() {
    let mut job = base_job(JobStatus::Downloading);
    weaver_server_core::ingest::metadata::edit_shared(&mut job.metadata, |list| {
        list.push(("*scryer_title_id".to_string(), "title-42".to_string()))
    });
    let item = queue_item_from_job(&job);

    let matches = QueueFilterInput {
        attribute_equals: Some(AttributeInput {
            key: "*scryer_title_id".to_string(),
            value: "title-42".to_string(),
        }),
        ..QueueFilterInput::default()
    };
    assert!(matches_queue_filter(&item, Some(&matches)));

    let misses = QueueFilterInput {
        attribute_equals: Some(AttributeInput {
            key: "*scryer_title_id".to_string(),
            value: "title-99".to_string(),
        }),
        ..QueueFilterInput::default()
    };
    assert!(!matches_queue_filter(&item, Some(&misses)));
}

// A torrent's phases reach the queue as themselves, the same states the
// history outcome names, while a pause still reads as paused.
#[test]
fn torrent_phases_project_one_to_one() {
    for (status, expected) in [
        (
            JobStatus::FetchingMetadata,
            QueueItemState::FetchingMetadata,
        ),
        (JobStatus::CheckingFiles, QueueItemState::CheckingFiles),
        (JobStatus::Seeding, QueueItemState::Seeding),
        (JobStatus::Stalled, QueueItemState::Stalled),
    ] {
        let job = base_job(status.clone());
        assert_eq!(queue_item_from_job(&job).state, expected);
        assert_eq!(QueueItemState::from(&status), expected);
        let mut paused = base_job(status);
        paused.run_state = weaver_server_core::RunState::Paused;
        assert_eq!(queue_item_from_job(&paused).state, QueueItemState::Paused);
    }
}

#[test]
fn queue_item_held_by_the_global_pause_is_paused_and_counted() {
    // The queue reports a job the global pause holds with a paused run lane.
    let mut held = base_job(JobStatus::Downloading);
    held.download_state = weaver_server_core::DownloadState::Queued;
    held.run_state = weaver_server_core::RunState::Paused;
    let items = vec![queue_item_from_job(&held)];

    assert_eq!(items[0].state, QueueItemState::Paused);
    let metrics = weaver_server_core::PipelineMetrics::new().snapshot();
    assert_eq!(queue_summary(&items, &metrics).paused_items, 1);
}

#[test]
fn queue_item_waiting_for_lanes_is_queued_with_the_dispatcher_wait_reason() {
    let mut waiting = base_job(JobStatus::Downloading);
    waiting.download_state = weaver_server_core::DownloadState::Queued;
    waiting.download_wait_reason =
        Some(weaver_server_core::jobs::wait_reason::WaitCode::Checkpoint.into());

    let item = queue_item_from_job(&waiting);
    assert_eq!(item.state, QueueItemState::Queued);
    assert_eq!(item.download_wait_reason.as_deref(), Some("checkpoint"));
    // A started download has still started for the compatibility counters.
    assert_eq!(
        queue_item_state_from_job_info_for_download_accounting(&waiting),
        QueueItemState::Downloading
    );
    waiting.download_wait_reason =
        Some(weaver_server_core::jobs::wait_reason::WaitCode::Propagation.into());
    assert_eq!(
        queue_item_state_from_job_info_for_download_accounting(&waiting),
        QueueItemState::Queued
    );
}

#[tokio::test]
async fn queue_pause_then_resume_return_the_state_the_queue_holds() {
    let job = base_job(JobStatus::Downloading);
    let (event_tx, _event_rx) = tokio::sync::broadcast::channel(4);
    let state = weaver_server_core::SharedPipelineState::new(
        weaver_server_core::PipelineMetrics::new(),
        vec![job.clone()],
    );
    let handle = weaver_server_core::SchedulerHandle::new(event_tx, state.clone());

    // The mutation reads the job right after writing the intent, before the
    // pipeline has applied it.
    handle.pause_job(job.job_id).await.unwrap();
    let paused = queue_item_from_job(&handle.get_job(job.job_id).unwrap());
    assert_eq!(paused.state, QueueItemState::Paused);

    // The pipeline applied the pause and reported it.
    state.publish_jobs(vec![base_job(JobStatus::Paused)]);
    handle.resume_job(job.job_id).await.unwrap();
    let resumed = queue_item_from_job(&handle.get_job(job.job_id).unwrap());
    assert!(
        matches!(
            resumed.state,
            QueueItemState::Queued | QueueItemState::Downloading
        ),
        "{:?}",
        resumed.state
    );
}

#[test]
fn a_queue_item_says_why_its_send_failed() {
    use weaver_server_core::jobs::share_send::{ShareSendFailure, ShareSendFailureCode};

    let mut job = base_job(JobStatus::Failed {
        error: weaver_server_core::jobs::job_failure::JobFailure::share_send_failed(
            "could not send",
        ),
    });
    assert_eq!(queue_item_from_job(&job).failure, None);
    let mut codes = std::collections::HashSet::new();
    for code in ShareSendFailureCode::ALL {
        job.failure = Some(ShareSendFailure {
            code: *code,
            file: Some("a/b.mkv".to_string()),
        });
        let failure = queue_item_from_job(&job).failure.expect("it failed");
        assert_eq!(failure.file.as_deref(), Some("a/b.mkv"));
        codes.insert(failure.code);
        // A listing copies the queue's row, and says the same.
        let queue = weaver_server_core::pipeline::queue::Queue::new(vec![job.clone()]);
        let listed = queue.read(|inner| {
            let row = inner.jobs.first().unwrap();
            queue_item_from_job(&row.view(&inner.globals).list_info())
        });
        assert_eq!(listed.failure, Some(failure));
    }
    assert_eq!(codes.len(), ShareSendFailureCode::ALL.len());
}

#[test]
fn a_sending_job_is_finalizing_and_says_what_its_share_keeps_it_waiting_for() {
    use weaver_server_core::jobs::share_send::{OutputShare, SendWait};

    let mut job = base_job(JobStatus::Sending);
    let item = queue_item_from_job(&job);
    assert_eq!(item.state, QueueItemState::Finalizing);
    assert_eq!(item.post_state, QueuePostState::Finalizing);
    assert_eq!(item.delivery_stage, Some(QueueDeliveryStage::Sending));
    assert_eq!(item.wait_reason, None);
    assert_eq!(item.output_share, None);
    assert_eq!(Job::from(&job).status, JobStatusGql::Sending);

    job.output_share = Some(OutputShare {
        share_id: 3,
        host: "nas.home".to_string(),
        port: Some(445),
        share: "media".to_string(),
        path: "tv/Sample".to_string(),
    });
    for (wait, reason) in [
        (
            SendWait::ShareUnreachable,
            QueueWaitReason::ShareUnreachable,
        ),
        (SendWait::RouteDown, QueueWaitReason::ShareUnreachable),
        (SendWait::ShareFull, QueueWaitReason::ShareFull),
        (SendWait::QuotaFull, QueueWaitReason::ShareFull),
        (SendWait::ShareBusy, QueueWaitReason::ShareBusy),
    ] {
        job.send_wait = Some(wait);
        let item = queue_item_from_job(&job);
        assert_eq!(item.state, QueueItemState::Finalizing);
        assert_eq!(item.delivery_stage, Some(QueueDeliveryStage::Sending));
        assert_eq!(item.wait_reason, Some(reason));
        assert_eq!(item.output_share.as_ref().unwrap().path, "tv/Sample");
        assert_eq!(item.download_wait_reason, None);
        // A listing copies the queue's row, and says the same.
        let queue = weaver_server_core::pipeline::queue::Queue::new(vec![job.clone()]);
        let listed = queue.read(|inner| {
            let row = inner.jobs.first().unwrap();
            queue_item_from_job(&row.view(&inner.globals).list_info())
        });
        assert_eq!(listed.state, item.state);
        assert_eq!(listed.delivery_stage, item.delivery_stage);
        assert_eq!(listed.wait_reason, item.wait_reason);
        assert_eq!(listed.output_share, item.output_share);
    }
}

// A move to the complete folder is the other half of `FINALIZING`, and no
// other state has a delivery stage, one that ended or a paused send included.
#[test]
fn only_a_job_being_delivered_has_a_delivery_stage() {
    let moving = queue_item_from_job(&base_job(JobStatus::Moving));
    assert_eq!(moving.state, QueueItemState::Finalizing);
    assert_eq!(moving.delivery_stage, Some(QueueDeliveryStage::Moving));
    for status in [
        JobStatus::Queued,
        JobStatus::Downloading,
        JobStatus::Extracting,
        JobStatus::PostProcessing,
        JobStatus::Complete,
        JobStatus::Paused,
        JobStatus::Seeding,
    ] {
        let item = queue_item_from_job(&base_job(status));
        assert_eq!(item.delivery_stage, None, "{:?}", item.state);
    }
    let mut paused = base_job(JobStatus::Sending);
    paused.run_state = weaver_server_core::RunState::Paused;
    let item = queue_item_from_job(&paused);
    assert_eq!(item.state, QueueItemState::Paused);
    assert_eq!(item.delivery_stage, None);
}

#[test]
fn an_output_files_cursor_is_the_text_it_was_before() {
    let after = weaver_server_core::history::output_files::ListingKey {
        name: "a \"b\" \u{e9}\n".to_string(),
        rel_path: "one/two\\three".to_string(),
        raw: vec![0, 255, 7],
    };
    let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let text = serde_json::to_string(&(
        9usize,
        &after.name,
        &after.rel_path,
        engine.encode(&after.raw),
    ))
    .unwrap();
    assert_eq!(
        encode_output_files_cursor(&OutputFilesCursor {
            offset: 9,
            after: Some(after),
        }),
        engine.encode(format!("fil:{text}"))
    );
}
