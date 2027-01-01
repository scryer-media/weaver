// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_core::jobs::ids::JobId;
use weaver_server_core::{JobInfo, JobStatus};

use super::*;

fn history(created_at: i64, completed_at: i64) -> JobHistoryRow {
    JobHistoryRow {
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: 42,
        job_hash: None,
        name: "job".into(),
        status: weaver_server_core::jobs::model::HistoryStatus::Complete,
        failure_cause: None,
        error_message: None,
        total_bytes: 0,
        downloaded_bytes: 0,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        failed_bytes: 0,
        health: 1000,
        category: None,
        output_dir: None,
        nzb_path: None,
        created_at,
        completed_at,
        metadata: Default::default(),
        server_attribution: None,
        archived_at: None,
    }
}

fn job(status: JobStatus) -> JobInfo {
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
    JobInfo {
        send_wait: None,
        output_share: None,
        failure: None,
        protocol: weaver_server_core::Protocol::Nzb,
        job_id: JobId(42),
        job_hash: None,
        name: "job".into(),
        status,
        download_state,
        finalizing_download: false,
        fetching_repair_data: false,
        post_state,
        run_state,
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
        error,
        download_wait_reason: None,
        download_retry_at_epoch_ms: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 1_000.0,
        server_attribution: Vec::new(),
    }
}

fn event(
    kind: EventKind,
    timestamp: i64,
    file_id: Option<String>,
    message: &str,
) -> StoredJobEvent {
    StoredJobEvent {
        job_id: 42,
        timestamp,
        kind: kind.into(),
        message: message.to_string(),
        file_id,
    }
}

#[test]
fn builds_overlapping_member_timeline() {
    let member = weaver_server_api_types::history::types::encode_timeline_member_subject(
        "set",
        "episode01.mkv",
        None,
    );
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        None,
        &[
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::ExtractionMemberStarted,
                2_500,
                member.clone(),
                "",
            ),
            event(
                EventKind::ExtractionMemberAppendStarted,
                2_800,
                member.clone(),
                "",
            ),
            event(
                EventKind::ExtractionMemberAppendFinished,
                3_000,
                member.clone(),
                "",
            ),
            event(EventKind::DownloadFinished, 3_200, None, ""),
            event(EventKind::ExtractionMemberFinished, 3_300, member, ""),
            event(EventKind::MoveToCompleteStarted, 3_400, None, ""),
            event(EventKind::MoveToCompleteFinished, 3_500, None, ""),
            event(EventKind::JobCompleted, 3_600, None, ""),
        ],
    );

    assert_eq!(timeline.lanes.len(), 4);
    assert_eq!(timeline.extraction_groups.len(), 1);
    assert_eq!(timeline.extraction_groups[0].members.len(), 1);
    assert_eq!(timeline.extraction_groups[0].members[0].spans.len(), 2);
}

#[test]
fn marks_failed_member_as_awaiting_repair_when_job_survives() {
    let member = weaver_server_api_types::history::types::encode_timeline_member_subject(
        "set",
        "episode02.mkv",
        None,
    );
    let timeline = build_job_timeline(
        &job(JobStatus::Repairing),
        None,
        &[
            event(
                EventKind::ExtractionMemberStarted,
                2_000,
                member.clone(),
                "",
            ),
            event(
                EventKind::ExtractionMemberFailed,
                2_500,
                member,
                "crc failed",
            ),
            event(EventKind::RepairStarted, 3_000, None, ""),
        ],
    );

    assert_eq!(
        timeline.extraction_groups[0].members[0].state,
        ExtractionMemberState::AwaitingRepair
    );
}

#[test]
fn preserves_pre_restart_history_and_marks_recovery_gap() {
    let member = weaver_server_api_types::history::types::encode_timeline_member_subject(
        "set",
        "episode03.mkv",
        None,
    );
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(9, 12)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::ExtractionMemberStarted,
                2_500,
                member.clone(),
                "",
            ),
            event(EventKind::JobCreated, 8_000, None, ""),
            event(EventKind::DownloadStarted, 8_000, None, ""),
            event(EventKind::JobFailed, 8_500, None, "restart"),
            event(EventKind::JobResumed, 9_000, None, "resumed"),
            event(
                EventKind::ExtractionMemberStarted,
                9_200,
                member.clone(),
                "",
            ),
            event(EventKind::ExtractionMemberFinished, 9_600, member, ""),
            event(EventKind::JobCompleted, 12_000, None, "completed"),
        ],
    );

    assert_eq!(timeline.started_at, 1_000.0);
    assert_eq!(timeline.lanes.len(), 4);
    assert_eq!(timeline.lanes[0].stage, TimelineStage::PendingDownload);
    assert_eq!(timeline.lanes[0].spans.len(), 1);
    assert_eq!(timeline.lanes[0].spans[0].started_at, 1_000.0);
    assert_eq!(timeline.lanes[0].spans[0].ended_at, Some(2_000.0));
    assert_eq!(
        timeline.lanes[0].spans[0].state,
        TimelineSpanState::Complete
    );
    assert_eq!(timeline.lanes[1].stage, TimelineStage::Downloading);
    assert_eq!(timeline.lanes[1].spans.len(), 2);
    assert_eq!(timeline.lanes[1].spans[0].started_at, 2_000.0);
    assert_eq!(timeline.lanes[1].spans[0].ended_at, Some(8_000.0));
    assert_eq!(
        timeline.lanes[1].spans[0].state,
        TimelineSpanState::Complete
    );
    assert_eq!(timeline.lanes[1].spans[1].started_at, 8_000.0);
    assert_eq!(timeline.lanes[1].spans[1].ended_at, Some(8_500.0));
    assert_eq!(timeline.lanes[1].spans[1].state, TimelineSpanState::Failed);
    assert_eq!(timeline.lanes[2].stage, TimelineStage::Extracting);
    assert_eq!(timeline.lanes[2].spans.len(), 2);
    assert_eq!(timeline.lanes[2].spans[0].started_at, 2_500.0);
    assert_eq!(timeline.lanes[2].spans[0].ended_at, Some(8_000.0));
    assert_eq!(timeline.lanes[2].spans[1].started_at, 9_200.0);
    assert_eq!(timeline.lanes[2].spans[1].ended_at, Some(9_600.0));
    assert_eq!(timeline.lanes[3].stage, TimelineStage::Interrupted);
    assert_eq!(timeline.lanes[3].spans.len(), 1);
    assert_eq!(timeline.lanes[3].spans[0].started_at, 8_500.0);
    assert_eq!(timeline.lanes[3].spans[0].ended_at, Some(9_000.0));
    assert_eq!(
        timeline.lanes[3].spans[0].label.as_deref(),
        Some("Recovery gap")
    );
    assert_eq!(timeline.extraction_groups.len(), 1);
    assert_eq!(timeline.extraction_groups[0].members.len(), 1);
    assert_eq!(
        timeline.extraction_groups[0].members[0].state,
        ExtractionMemberState::Complete
    );
    assert_eq!(timeline.extraction_groups[0].members[0].spans.len(), 2);
    assert_eq!(
        timeline.extraction_groups[0].members[0].spans[0].started_at,
        2_500.0
    );
    assert_eq!(
        timeline.extraction_groups[0].members[0].spans[1].started_at,
        9_200.0
    );
}

#[test]
fn reused_job_id_timeline_starts_at_current_attempt() {
    let failed_member = weaver_server_api_types::history::types::encode_timeline_member_subject(
        "set",
        "episode01.mkv",
        None,
    );
    let current_member = weaver_server_api_types::history::types::encode_timeline_member_subject(
        "set",
        "episode02.mkv",
        None,
    );
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(10, 13)),
        &[
            event(EventKind::JobCreated, 1_000, None, "old attempt"),
            event(EventKind::DownloadStarted, 1_500, None, ""),
            event(
                EventKind::ExtractionMemberStarted,
                2_000,
                failed_member.clone(),
                "",
            ),
            event(
                EventKind::ExtractionMemberFailed,
                2_500,
                failed_member,
                "crc failed",
            ),
            event(EventKind::JobFailed, 3_000, None, "old failure"),
            event(EventKind::JobCreated, 10_000, None, "current attempt"),
            event(EventKind::DownloadStarted, 10_500, None, ""),
            event(
                EventKind::ExtractionMemberStarted,
                11_000,
                current_member.clone(),
                "",
            ),
            event(
                EventKind::ExtractionMemberFinished,
                12_000,
                current_member,
                "",
            ),
            event(EventKind::DownloadFinished, 12_500, None, ""),
            event(EventKind::JobCompleted, 13_000, None, "done"),
        ],
    );

    assert_eq!(timeline.started_at, 10_000.0);
    assert!(
        timeline
            .lanes
            .iter()
            .all(|lane| lane.stage != TimelineStage::Interrupted)
    );
    assert_eq!(timeline.extraction_groups.len(), 1);
    let members = &timeline.extraction_groups[0].members;
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].member, "episode02.mkv");
    assert_eq!(members[0].state, ExtractionMemberState::Complete);
    assert!(
        members[0]
            .spans
            .iter()
            .all(|span| span.state != TimelineSpanState::Failed)
    );
}

#[test]
fn tracks_pause_only_when_downloading() {
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 10)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::JobPaused, 1_500, None, "paused while queued"),
            event(EventKind::JobResumed, 2_000, None, "resumed while queued"),
            event(EventKind::DownloadStarted, 3_000, None, ""),
            event(
                EventKind::JobPaused,
                4_000,
                None,
                "paused while downloading",
            ),
            event(EventKind::JobResumed, 6_000, None, "resumed"),
            event(EventKind::DownloadStarted, 6_500, None, ""),
            event(EventKind::JobCompleted, 10_000, None, "done"),
        ],
    );

    let paused_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Paused)
        .expect("paused lane");
    assert_eq!(paused_lane.spans.len(), 1);
    assert_eq!(paused_lane.spans[0].started_at, 4_000.0);
    assert_eq!(paused_lane.spans[0].ended_at, Some(6_000.0));
    assert_eq!(paused_lane.spans[0].label.as_deref(), Some("Paused"));
    assert_eq!(
        timeline
            .lanes
            .iter()
            .find(|lane| lane.stage == TimelineStage::PendingDownload)
            .map(|lane| lane.spans.len()),
        Some(1)
    );
}

#[test]
fn tracks_pause_when_pause_follows_download_finish_at_same_timestamp() {
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 12)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(EventKind::DownloadFinished, 5_000, None, ""),
            event(EventKind::JobPaused, 5_000, None, "paused"),
            event(EventKind::JobResumed, 9_000, None, "resumed"),
            event(EventKind::DownloadStarted, 9_000, None, ""),
            event(EventKind::JobCompleted, 12_000, None, "done"),
        ],
    );

    let paused_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Paused)
        .expect("paused lane");
    assert_eq!(paused_lane.spans.len(), 1);
    assert_eq!(paused_lane.spans[0].started_at, 5_000.0);
    assert_eq!(paused_lane.spans[0].ended_at, Some(9_000.0));
    assert_eq!(paused_lane.spans[0].label.as_deref(), Some("Paused"));
}

#[test]
fn keeps_pause_lane_open_for_currently_paused_job() {
    let timeline = build_job_timeline(
        &job(JobStatus::Paused),
        None,
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(EventKind::DownloadFinished, 4_000, None, ""),
            event(EventKind::JobPaused, 4_000, None, "paused"),
        ],
    );

    let paused_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Paused)
        .expect("paused lane");
    assert_eq!(paused_lane.spans.len(), 1);
    assert_eq!(paused_lane.spans[0].started_at, 4_000.0);
    assert_eq!(paused_lane.spans[0].ended_at, None);
    assert_eq!(paused_lane.spans[0].state, TimelineSpanState::Running);
}

#[test]
fn pause_does_not_split_extraction_spans() {
    let member = weaver_server_api_types::history::types::encode_timeline_member_subject(
        "set",
        "episode04.mkv",
        None,
    );
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 8)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::ExtractionMemberStarted,
                3_000,
                member.clone(),
                "",
            ),
            event(EventKind::JobPaused, 4_000, None, "paused"),
            event(EventKind::JobResumed, 6_000, None, "resumed"),
            event(EventKind::ExtractionMemberFinished, 7_000, member, ""),
            event(EventKind::JobCompleted, 8_000, None, "done"),
        ],
    );

    let paused_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Paused)
        .expect("paused lane");
    assert_eq!(paused_lane.spans.len(), 1);
    assert_eq!(paused_lane.spans[0].started_at, 4_000.0);
    assert_eq!(paused_lane.spans[0].ended_at, Some(6_000.0));

    assert_eq!(timeline.extraction_groups.len(), 1);
    assert_eq!(timeline.extraction_groups[0].members.len(), 1);
    assert_eq!(timeline.extraction_groups[0].members[0].spans.len(), 1);
    assert_eq!(
        timeline.extraction_groups[0].members[0].spans[0].started_at,
        3_000.0
    );
    assert_eq!(
        timeline.extraction_groups[0].members[0].spans[0].ended_at,
        Some(7_000.0)
    );
}

#[test]
fn download_resumes_after_pause_without_explicit_second_start() {
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 10)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(EventKind::JobPaused, 4_000, None, "paused"),
            event(EventKind::JobResumed, 6_000, None, "resumed"),
            event(EventKind::JobCompleted, 10_000, None, "done"),
        ],
    );

    let download_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Downloading)
        .expect("download lane");
    assert_eq!(download_lane.spans.len(), 2);
    assert_eq!(download_lane.spans[0].started_at, 2_000.0);
    assert_eq!(download_lane.spans[0].ended_at, Some(4_000.0));
    assert_eq!(download_lane.spans[1].started_at, 6_000.0);
    assert_eq!(download_lane.spans[1].ended_at, Some(10_000.0));
}

#[test]
fn propagation_wait_is_pending_until_the_actual_download_start() {
    let mut held = job(JobStatus::Downloading);
    held.download_state = weaver_server_core::DownloadState::Queued;
    held.download_wait_reason =
        Some(weaver_server_core::jobs::wait_reason::WaitCode::Propagation.into());
    held.download_retry_at_epoch_ms = Some(301_000.0);
    let created = event(EventKind::JobCreated, 1_000, None, "");
    let waiting = build_job_timeline(&held, None, std::slice::from_ref(&created));
    assert_eq!(waiting.outcome, JobStatusGql::Queued);
    assert_eq!(waiting.lanes.len(), 1);
    assert_eq!(waiting.lanes[0].stage, TimelineStage::PendingDownload);
    assert_eq!(waiting.lanes[0].spans[0].started_at, 1_000.0);
    assert_eq!(waiting.lanes[0].spans[0].ended_at, None);

    held.status = JobStatus::Paused;
    held.run_state = weaver_server_core::RunState::Paused;
    assert_eq!(
        build_job_timeline(&held, None, std::slice::from_ref(&created)).outcome,
        JobStatusGql::Paused
    );

    let running = build_job_timeline(
        &job(JobStatus::Downloading),
        None,
        &[
            created,
            event(EventKind::DownloadStarted, 301_000, None, ""),
        ],
    );
    assert_eq!(running.outcome, JobStatusGql::Downloading);
    let pending = running
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::PendingDownload)
        .unwrap();
    assert_eq!(pending.spans[0].ended_at, Some(301_000.0));
    let downloading = running
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Downloading)
        .unwrap();
    assert_eq!(downloading.spans[0].started_at, 301_000.0);
}

#[test]
fn synthesizes_running_download_lane_for_active_job_without_persisted_start_event() {
    let timeline = build_job_timeline(
        &job(JobStatus::Downloading),
        None,
        &[event(EventKind::JobCreated, 1_000, None, "")],
    );

    let download_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Downloading)
        .expect("download lane");
    assert_eq!(download_lane.spans.len(), 1);
    assert_eq!(download_lane.spans[0].started_at, 1_000.0);
    assert_eq!(download_lane.spans[0].ended_at, None);
    assert_eq!(download_lane.spans[0].state, TimelineSpanState::Running);
}

#[test]
fn tracks_waiting_for_volume_as_distinct_member_span() {
    let member = weaver_server_api_types::history::types::encode_timeline_member_subject(
        "set",
        "episode05.mkv",
        None,
    );
    let waiting_subject = weaver_server_api_types::history::types::encode_timeline_member_subject(
        "set",
        "episode05.mkv",
        Some(7),
    );
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 9)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::ExtractionMemberStarted,
                3_000,
                member.clone(),
                "",
            ),
            event(
                EventKind::ExtractionMemberWaitingStarted,
                3_500,
                waiting_subject.clone(),
                "waiting",
            ),
            event(
                EventKind::ExtractionMemberWaitingFinished,
                5_000,
                waiting_subject,
                "resumed",
            ),
            event(
                EventKind::ExtractionMemberAppendStarted,
                5_500,
                member.clone(),
                "",
            ),
            event(
                EventKind::ExtractionMemberAppendFinished,
                5_800,
                member.clone(),
                "",
            ),
            event(EventKind::ExtractionMemberFinished, 5_800, member, ""),
            event(EventKind::JobCompleted, 9_000, None, ""),
        ],
    );

    let member_timeline = &timeline.extraction_groups[0].members[0];
    assert_eq!(member_timeline.spans.len(), 4);
    assert_eq!(
        member_timeline.spans[1].kind,
        ExtractionMemberSpanKind::WaitingForVolume
    );
    assert_eq!(member_timeline.spans[1].started_at, 3_500.0);
    assert_eq!(member_timeline.spans[1].ended_at, Some(5_000.0));
    assert_eq!(member_timeline.spans[1].label.as_deref(), Some("Volume 7"));
    assert_eq!(
        member_timeline.spans[2].kind,
        ExtractionMemberSpanKind::Extracting
    );
    assert_eq!(member_timeline.spans[2].started_at, 5_000.0);
}

#[test]
fn builds_finalizing_download_lane_from_drain_event() {
    let timeline = build_job_timeline(
        &job(JobStatus::Verifying),
        Some(&history(1, 8)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::DownloadFinished,
                5_000,
                Some(
                    weaver_server_api_types::history::types::DOWNLOAD_FINALIZATION_MARKER
                        .to_string(),
                ),
                "",
            ),
            event(EventKind::DownloadPipelineDrained, 7_000, None, ""),
            event(EventKind::JobVerificationStarted, 7_050, None, ""),
        ],
    );

    let download_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Downloading)
        .expect("download lane");
    assert_eq!(download_lane.spans.len(), 1);
    assert_eq!(download_lane.spans[0].started_at, 2_000.0);
    assert_eq!(download_lane.spans[0].ended_at, Some(5_000.0));

    let finalizing_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::FinalizingDownload)
        .expect("finalizing download lane");
    assert_eq!(finalizing_lane.spans.len(), 1);
    assert_eq!(finalizing_lane.spans[0].started_at, 5_000.0);
    assert_eq!(finalizing_lane.spans[0].ended_at, Some(7_000.0));
    assert_eq!(finalizing_lane.spans[0].state, TimelineSpanState::Complete);

    let verifying_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Verifying)
        .expect("verifying lane");
    assert_eq!(verifying_lane.spans[0].started_at, 7_050.0);
}

#[test]
fn finalizing_download_lane_closes_on_terminal_boundary_without_drain_event() {
    let timeline = build_job_timeline(
        &job(JobStatus::Failed {
            error: weaver_server_core::jobs::job_failure::JobFailure::disk_error(
                "disk write failed",
            ),
        }),
        Some(&history(1, 8)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::DownloadFinished,
                5_000,
                Some(
                    weaver_server_api_types::history::types::DOWNLOAD_FINALIZATION_MARKER
                        .to_string(),
                ),
                "",
            ),
            event(EventKind::JobFailed, 6_500, None, "disk write failed"),
        ],
    );

    let finalizing_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::FinalizingDownload)
        .expect("finalizing download lane");
    assert_eq!(finalizing_lane.spans.len(), 1);
    assert_eq!(finalizing_lane.spans[0].started_at, 5_000.0);
    assert_eq!(finalizing_lane.spans[0].ended_at, Some(6_500.0));
    assert_eq!(finalizing_lane.spans[0].state, TimelineSpanState::Failed);
}

#[test]
fn finalizing_download_lane_closes_when_download_restarts_before_drain() {
    let timeline = build_job_timeline(
        &job(JobStatus::Verifying),
        Some(&history(1, 11)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::DownloadFinished,
                5_000,
                Some(
                    weaver_server_api_types::history::types::DOWNLOAD_FINALIZATION_MARKER
                        .to_string(),
                ),
                "",
            ),
            event(EventKind::DownloadStarted, 6_000, None, ""),
            event(
                EventKind::DownloadFinished,
                9_000,
                Some(
                    weaver_server_api_types::history::types::DOWNLOAD_FINALIZATION_MARKER
                        .to_string(),
                ),
                "",
            ),
            event(EventKind::DownloadPipelineDrained, 10_000, None, ""),
            event(EventKind::JobVerificationStarted, 10_100, None, ""),
        ],
    );

    let finalizing_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::FinalizingDownload)
        .expect("finalizing download lane");
    assert_eq!(finalizing_lane.spans.len(), 2);
    assert_eq!(finalizing_lane.spans[0].started_at, 5_000.0);
    assert_eq!(finalizing_lane.spans[0].ended_at, Some(6_000.0));
    assert_eq!(finalizing_lane.spans[1].started_at, 9_000.0);
    assert_eq!(finalizing_lane.spans[1].ended_at, Some(10_000.0));

    let download_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Downloading)
        .expect("download lane");
    assert_eq!(download_lane.spans.len(), 2);
    assert_eq!(download_lane.spans[1].started_at, 6_000.0);
    assert_eq!(download_lane.spans[1].ended_at, Some(9_000.0));
}

#[test]
fn cancelled_job_uses_cancellation_time_as_timeline_end_without_history_row() {
    let timeline = build_job_timeline(
        &job(JobStatus::Failed {
            error: weaver_server_core::jobs::job_failure::JobFailure::Cancelled,
        }),
        None,
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(EventKind::DownloadFinished, 3_000, None, ""),
            event(EventKind::JobPaused, 4_000, None, "paused"),
            event(EventKind::JobCancelled, 5_000, None, "cancelled"),
        ],
    );

    assert_eq!(timeline.ended_at, Some(5_000.0));
    assert_eq!(timeline.outcome, JobStatusGql::Failed);
}

#[test]
fn pause_during_finalizing_download_creates_pause_lane() {
    let timeline = build_job_timeline(
        &job(JobStatus::Verifying),
        Some(&history(1, 9)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::DownloadFinished,
                5_000,
                Some(
                    weaver_server_api_types::history::types::DOWNLOAD_FINALIZATION_MARKER
                        .to_string(),
                ),
                "",
            ),
            event(EventKind::JobPaused, 6_000, None, "paused"),
            event(EventKind::JobResumed, 7_000, None, "resumed"),
            event(EventKind::DownloadPipelineDrained, 8_000, None, ""),
            event(EventKind::JobVerificationStarted, 8_100, None, ""),
        ],
    );

    let finalizing_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::FinalizingDownload)
        .expect("finalizing download lane");
    assert_eq!(finalizing_lane.spans.len(), 2);
    assert_eq!(finalizing_lane.spans[0].started_at, 5_000.0);
    assert_eq!(finalizing_lane.spans[0].ended_at, Some(6_000.0));
    assert_eq!(finalizing_lane.spans[1].started_at, 7_000.0);
    assert_eq!(finalizing_lane.spans[1].ended_at, Some(8_000.0));

    let paused_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Paused)
        .expect("paused lane");
    assert_eq!(paused_lane.spans.len(), 1);
    assert_eq!(paused_lane.spans[0].started_at, 6_000.0);
    assert_eq!(paused_lane.spans[0].ended_at, Some(7_000.0));
}

#[test]
fn finalizing_download_lane_closes_on_next_stage_boundary_without_drain_event() {
    let timeline = build_job_timeline(
        &job(JobStatus::Verifying),
        Some(&history(1, 8)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::DownloadFinished,
                5_000,
                Some(
                    weaver_server_api_types::history::types::DOWNLOAD_FINALIZATION_MARKER
                        .to_string(),
                ),
                "",
            ),
            event(EventKind::JobVerificationStarted, 6_500, None, ""),
        ],
    );

    let finalizing_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::FinalizingDownload)
        .expect("finalizing download lane");
    assert_eq!(finalizing_lane.spans.len(), 1);
    assert_eq!(finalizing_lane.spans[0].started_at, 5_000.0);
    assert_eq!(finalizing_lane.spans[0].ended_at, Some(6_500.0));
    assert_eq!(finalizing_lane.spans[0].state, TimelineSpanState::Complete);
}

#[test]
fn legacy_download_finished_event_does_not_backfill_finalizing_lane() {
    let timeline = build_job_timeline(
        &job(JobStatus::Verifying),
        Some(&history(1, 8)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(EventKind::DownloadFinished, 5_000, None, ""),
            event(EventKind::JobVerificationStarted, 6_000, None, ""),
        ],
    );

    assert!(
        timeline
            .lanes
            .iter()
            .all(|lane| lane.stage != TimelineStage::FinalizingDownload)
    );
}

#[test]
fn verifying_lane_stays_open_until_repair_starts() {
    let timeline = build_job_timeline(
        &job(JobStatus::Repairing),
        None,
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::JobVerificationStarted, 2_000, None, ""),
            event(EventKind::JobVerificationComplete, 3_000, None, ""),
            event(EventKind::RepairStarted, 4_000, None, ""),
            event(EventKind::RepairComplete, 5_000, None, ""),
        ],
    );

    let verifying_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Verifying)
        .expect("verifying lane");
    assert_eq!(verifying_lane.spans.len(), 1);
    assert_eq!(verifying_lane.spans[0].started_at, 2_000.0);
    assert_eq!(verifying_lane.spans[0].ended_at, Some(4_000.0));
    assert_eq!(verifying_lane.spans[0].state, TimelineSpanState::Complete);
}

#[test]
fn verifying_lane_splits_when_targeted_recovery_download_restarts() {
    let timeline = build_job_timeline(
        &job(JobStatus::Extracting),
        None,
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::JobVerificationStarted, 2_000, None, ""),
            event(EventKind::JobVerificationComplete, 3_000, None, ""),
            event(EventKind::DownloadStarted, 4_000, None, ""),
            event(EventKind::DownloadFinished, 5_000, None, ""),
            event(EventKind::JobVerificationStarted, 6_000, None, ""),
            event(EventKind::JobVerificationComplete, 7_000, None, ""),
            event(EventKind::ExtractionReady, 8_000, None, ""),
        ],
    );

    let verifying_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Verifying)
        .expect("verifying lane");
    assert_eq!(verifying_lane.spans.len(), 2);
    assert_eq!(verifying_lane.spans[0].started_at, 2_000.0);
    assert_eq!(verifying_lane.spans[0].ended_at, Some(4_000.0));
    assert_eq!(verifying_lane.spans[1].started_at, 6_000.0);
    assert_eq!(verifying_lane.spans[1].ended_at, Some(8_000.0));

    let download_lane = timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Downloading)
        .expect("download lane");
    assert_eq!(download_lane.spans.len(), 1);
    assert_eq!(download_lane.spans[0].started_at, 4_000.0);
    assert_eq!(download_lane.spans[0].ended_at, Some(5_000.0));
}

fn extracting_lane(timeline: &JobTimeline) -> &JobTimelineLane {
    timeline
        .lanes
        .iter()
        .find(|lane| lane.stage == TimelineStage::Extracting)
        .expect("extracting lane")
}

#[test]
fn extracting_lane_covers_extraction_that_reports_no_members() {
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 10)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(EventKind::DownloadFinished, 5_000, None, ""),
            event(EventKind::DownloadPipelineDrained, 5_000, None, ""),
            event(EventKind::ExtractionReady, 5_010, None, ""),
            event(EventKind::ExtractionComplete, 9_000, None, ""),
            event(EventKind::MoveToCompleteStarted, 9_005, None, ""),
            event(EventKind::MoveToCompleteFinished, 9_008, None, ""),
            event(EventKind::JobCompleted, 9_010, None, ""),
        ],
    );

    assert!(timeline.extraction_groups.is_empty());
    let lane = extracting_lane(&timeline);
    assert_eq!(lane.spans.len(), 1);
    assert_eq!(lane.spans[0].started_at, 5_010.0);
    assert_eq!(lane.spans[0].ended_at, Some(9_000.0));
    assert_eq!(lane.spans[0].state, TimelineSpanState::Complete);
}

#[test]
fn extracting_lane_runs_while_the_job_is_extracting_without_members() {
    let timeline = build_job_timeline(
        &job(JobStatus::Extracting),
        None,
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(EventKind::DownloadFinished, 5_000, None, ""),
            event(EventKind::ExtractionReady, 5_010, None, ""),
        ],
    );

    let lane = extracting_lane(&timeline);
    assert_eq!(lane.spans.len(), 1);
    assert_eq!(lane.spans[0].started_at, 5_010.0);
    assert_eq!(lane.spans[0].state, TimelineSpanState::Running);
}

#[test]
fn extracting_lane_ends_at_the_final_move_without_a_completion_event() {
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 10)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::ExtractionReady, 5_000, None, ""),
            event(EventKind::MoveToCompleteStarted, 7_000, None, ""),
            event(EventKind::MoveToCompleteFinished, 7_500, None, ""),
            event(EventKind::JobCompleted, 8_000, None, ""),
        ],
    );

    let lane = extracting_lane(&timeline);
    assert_eq!(lane.spans.len(), 1);
    assert_eq!(lane.spans[0].ended_at, Some(7_000.0));
}

#[test]
fn extracting_lane_joins_member_activity_and_the_extracting_status() {
    let member = weaver_server_api_types::history::types::encode_timeline_member_subject(
        "set",
        "episode05.mkv",
        None,
    );
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 10)),
        &[
            event(EventKind::JobCreated, 1_000, None, ""),
            event(EventKind::DownloadStarted, 2_000, None, ""),
            event(
                EventKind::ExtractionMemberStarted,
                3_000,
                member.clone(),
                "",
            ),
            event(EventKind::ExtractionMemberFinished, 4_000, member, ""),
            event(EventKind::DownloadFinished, 5_000, None, ""),
            event(EventKind::ExtractionReady, 6_000, None, ""),
            event(EventKind::ExtractionFailed, 8_000, None, "crc failed"),
            event(EventKind::JobCompleted, 9_000, None, ""),
        ],
    );

    let lane = extracting_lane(&timeline);
    assert_eq!(lane.spans.len(), 2);
    assert_eq!(lane.spans[0].started_at, 3_000.0);
    assert_eq!(lane.spans[0].ended_at, Some(4_000.0));
    assert_eq!(lane.spans[1].started_at, 6_000.0);
    assert_eq!(lane.spans[1].ended_at, Some(8_000.0));
    assert_eq!(lane.spans[1].state, TimelineSpanState::Failed);
}

// A large archive job: its download, verify and repair spans and its first
// members all happen before the newest 2,000 events, and script output is
// interleaved throughout. The timeline built from the timeline kinds alone
// equals the one built from the whole log, and a newest-2,000 window does not.
#[test]
fn timeline_from_its_kinds_equals_the_full_log_timeline() {
    let mut log = Vec::new();
    let mut at = 1_000;
    let mut push = |kind: EventKind, file_id: Option<String>, log: &mut Vec<StoredJobEvent>| {
        at += 10;
        log.push(event(kind, at, file_id, kind.as_str()));
    };
    push(EventKind::JobCreated, None, &mut log);
    push(EventKind::DownloadStarted, None, &mut log);
    push(EventKind::JobPaused, None, &mut log);
    push(EventKind::ScriptOutput, None, &mut log);
    push(EventKind::JobResumed, None, &mut log);
    push(
        EventKind::DownloadFinished,
        Some(weaver_server_api_types::history::types::DOWNLOAD_FINALIZATION_MARKER.to_string()),
        &mut log,
    );
    push(EventKind::DownloadPipelineDrained, None, &mut log);
    push(EventKind::JobVerificationStarted, None, &mut log);
    push(EventKind::JobVerificationComplete, None, &mut log);
    push(EventKind::RepairStarted, None, &mut log);
    push(EventKind::RepairFailed, None, &mut log);
    push(EventKind::RepairComplete, None, &mut log);
    push(EventKind::ExtractionReady, None, &mut log);
    for index in 0..800 {
        let member = weaver_server_api_types::history::types::encode_timeline_member_subject(
            "set",
            &format!("member{index:04}.bin"),
            None,
        );
        let waiting = weaver_server_api_types::history::types::encode_timeline_member_subject(
            "set",
            &format!("member{index:04}.bin"),
            Some(index % 7),
        );
        push(EventKind::ExtractionMemberStarted, member.clone(), &mut log);
        push(EventKind::ScriptDetail, None, &mut log);
        push(
            EventKind::ExtractionMemberWaitingStarted,
            waiting.clone(),
            &mut log,
        );
        push(
            EventKind::ExtractionMemberWaitingFinished,
            waiting,
            &mut log,
        );
        push(EventKind::PostProcessingScript, None, &mut log);
        if index % 50 == 49 {
            push(EventKind::ExtractionMemberFailed, member, &mut log);
        } else {
            push(EventKind::ExtractionMemberFinished, member, &mut log);
        }
    }
    push(EventKind::ExtractionComplete, None, &mut log);
    push(EventKind::MoveToCompleteStarted, None, &mut log);
    push(EventKind::MoveToCompleteFinished, None, &mut log);
    push(EventKind::JobCompleted, None, &mut log);
    assert!(log.len() > 2 * 2000);

    let job = job(JobStatus::Complete);
    let history = history(1, at / 1000 + 1);
    let full = build_job_timeline(&job, Some(&history), &log);
    let kinds: Vec<StoredJobEvent> = log
        .iter()
        .filter(|event| {
            event
                .kind
                .known()
                .is_some_and(|kind| TIMELINE_EVENT_KINDS.contains(&kind))
        })
        .cloned()
        .collect();
    assert!(kinds.len() < log.len());
    let from_kinds = build_job_timeline(&job, Some(&history), &kinds);
    assert_eq!(
        serde_json::to_value(&from_kinds).unwrap(),
        serde_json::to_value(&full).unwrap()
    );

    let window = &log[log.len() - 2000..];
    let from_window = build_job_timeline(&job, Some(&history), window);
    assert_ne!(
        serde_json::to_value(&from_window).unwrap(),
        serde_json::to_value(&full).unwrap()
    );
    assert_eq!(full.extraction_groups[0].members.len(), 800);
}
