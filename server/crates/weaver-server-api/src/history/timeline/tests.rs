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
            Some(error.clone()),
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
        error,
        download_wait_reason: None,
        download_retry_at_epoch_ms: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        created_at_epoch_ms: 1_000.0,
        server_attribution: Vec::new(),
    }
}

fn event(kind: &str, timestamp: i64, file_id: Option<String>, message: &str) -> StoredJobEvent {
    StoredJobEvent {
        job_id: 42,
        timestamp,
        kind: kind.to_string(),
        message: message.to_string(),
        file_id,
    }
}

#[test]
fn builds_overlapping_member_timeline() {
    let member =
        crate::history::types::encode_timeline_member_subject("set", "episode01.mkv", None);
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        None,
        &[
            event("DownloadStarted", 2_000, None, ""),
            event("ExtractionMemberStarted", 2_500, member.clone(), ""),
            event("ExtractionMemberAppendStarted", 2_800, member.clone(), ""),
            event("ExtractionMemberAppendFinished", 3_000, member.clone(), ""),
            event("DownloadFinished", 3_200, None, ""),
            event("ExtractionMemberFinished", 3_300, member, ""),
            event("MoveToCompleteStarted", 3_400, None, ""),
            event("MoveToCompleteFinished", 3_500, None, ""),
            event("JobCompleted", 3_600, None, ""),
        ],
    );

    assert_eq!(timeline.lanes.len(), 4);
    assert_eq!(timeline.extraction_groups.len(), 1);
    assert_eq!(timeline.extraction_groups[0].members.len(), 1);
    assert_eq!(timeline.extraction_groups[0].members[0].spans.len(), 2);
}

#[test]
fn marks_failed_member_as_awaiting_repair_when_job_survives() {
    let member =
        crate::history::types::encode_timeline_member_subject("set", "episode02.mkv", None);
    let timeline = build_job_timeline(
        &job(JobStatus::Repairing),
        None,
        &[
            event("ExtractionMemberStarted", 2_000, member.clone(), ""),
            event("ExtractionMemberFailed", 2_500, member, "crc failed"),
            event("RepairStarted", 3_000, None, ""),
        ],
    );

    assert_eq!(
        timeline.extraction_groups[0].members[0].state,
        ExtractionMemberState::AwaitingRepair
    );
}

#[test]
fn preserves_pre_restart_history_and_marks_recovery_gap() {
    let member =
        crate::history::types::encode_timeline_member_subject("set", "episode03.mkv", None);
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(9, 12)),
        &[
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("ExtractionMemberStarted", 2_500, member.clone(), ""),
            event("JobCreated", 8_000, None, ""),
            event("DownloadStarted", 8_000, None, ""),
            event("JobFailed", 8_500, None, "restart"),
            event("JobResumed", 9_000, None, "resumed"),
            event("ExtractionMemberStarted", 9_200, member.clone(), ""),
            event("ExtractionMemberFinished", 9_600, member, ""),
            event("JobCompleted", 12_000, None, "completed"),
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
    let failed_member =
        crate::history::types::encode_timeline_member_subject("set", "episode01.mkv", None);
    let current_member =
        crate::history::types::encode_timeline_member_subject("set", "episode02.mkv", None);
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(10, 13)),
        &[
            event("JobCreated", 1_000, None, "old attempt"),
            event("DownloadStarted", 1_500, None, ""),
            event("ExtractionMemberStarted", 2_000, failed_member.clone(), ""),
            event("ExtractionMemberFailed", 2_500, failed_member, "crc failed"),
            event("JobFailed", 3_000, None, "old failure"),
            event("JobCreated", 10_000, None, "current attempt"),
            event("DownloadStarted", 10_500, None, ""),
            event(
                "ExtractionMemberStarted",
                11_000,
                current_member.clone(),
                "",
            ),
            event("ExtractionMemberFinished", 12_000, current_member, ""),
            event("DownloadFinished", 12_500, None, ""),
            event("JobCompleted", 13_000, None, "done"),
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
            event("JobCreated", 1_000, None, ""),
            event("JobPaused", 1_500, None, "paused while queued"),
            event("JobResumed", 2_000, None, "resumed while queued"),
            event("DownloadStarted", 3_000, None, ""),
            event("JobPaused", 4_000, None, "paused while downloading"),
            event("JobResumed", 6_000, None, "resumed"),
            event("DownloadStarted", 6_500, None, ""),
            event("JobCompleted", 10_000, None, "done"),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("DownloadFinished", 5_000, None, ""),
            event("JobPaused", 5_000, None, "paused"),
            event("JobResumed", 9_000, None, "resumed"),
            event("DownloadStarted", 9_000, None, ""),
            event("JobCompleted", 12_000, None, "done"),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("DownloadFinished", 4_000, None, ""),
            event("JobPaused", 4_000, None, "paused"),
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
    let member =
        crate::history::types::encode_timeline_member_subject("set", "episode04.mkv", None);
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 8)),
        &[
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("ExtractionMemberStarted", 3_000, member.clone(), ""),
            event("JobPaused", 4_000, None, "paused"),
            event("JobResumed", 6_000, None, "resumed"),
            event("ExtractionMemberFinished", 7_000, member, ""),
            event("JobCompleted", 8_000, None, "done"),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("JobPaused", 4_000, None, "paused"),
            event("JobResumed", 6_000, None, "resumed"),
            event("JobCompleted", 10_000, None, "done"),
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
    let created = event("JobCreated", 1_000, None, "");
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
        &[created, event("DownloadStarted", 301_000, None, "")],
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
        &[event("JobCreated", 1_000, None, "")],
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
    let member =
        crate::history::types::encode_timeline_member_subject("set", "episode05.mkv", None);
    let waiting_subject =
        crate::history::types::encode_timeline_member_subject("set", "episode05.mkv", Some(7));
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 9)),
        &[
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("ExtractionMemberStarted", 3_000, member.clone(), ""),
            event(
                "ExtractionMemberWaitingStarted",
                3_500,
                waiting_subject.clone(),
                "waiting",
            ),
            event(
                "ExtractionMemberWaitingFinished",
                5_000,
                waiting_subject,
                "resumed",
            ),
            event("ExtractionMemberAppendStarted", 5_500, member.clone(), ""),
            event("ExtractionMemberAppendFinished", 5_800, member.clone(), ""),
            event("ExtractionMemberFinished", 5_800, member, ""),
            event("JobCompleted", 9_000, None, ""),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event(
                "DownloadFinished",
                5_000,
                Some(crate::history::types::DOWNLOAD_FINALIZATION_MARKER.to_string()),
                "",
            ),
            event("DownloadPipelineDrained", 7_000, None, ""),
            event("JobVerificationStarted", 7_050, None, ""),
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
            error: "disk write failed".into(),
        }),
        Some(&history(1, 8)),
        &[
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event(
                "DownloadFinished",
                5_000,
                Some(crate::history::types::DOWNLOAD_FINALIZATION_MARKER.to_string()),
                "",
            ),
            event("JobFailed", 6_500, None, "disk write failed"),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event(
                "DownloadFinished",
                5_000,
                Some(crate::history::types::DOWNLOAD_FINALIZATION_MARKER.to_string()),
                "",
            ),
            event("DownloadStarted", 6_000, None, ""),
            event(
                "DownloadFinished",
                9_000,
                Some(crate::history::types::DOWNLOAD_FINALIZATION_MARKER.to_string()),
                "",
            ),
            event("DownloadPipelineDrained", 10_000, None, ""),
            event("JobVerificationStarted", 10_100, None, ""),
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
            error: "cancelled".into(),
        }),
        None,
        &[
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("DownloadFinished", 3_000, None, ""),
            event("JobPaused", 4_000, None, "paused"),
            event("JobCancelled", 5_000, None, "cancelled"),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event(
                "DownloadFinished",
                5_000,
                Some(crate::history::types::DOWNLOAD_FINALIZATION_MARKER.to_string()),
                "",
            ),
            event("JobPaused", 6_000, None, "paused"),
            event("JobResumed", 7_000, None, "resumed"),
            event("DownloadPipelineDrained", 8_000, None, ""),
            event("JobVerificationStarted", 8_100, None, ""),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event(
                "DownloadFinished",
                5_000,
                Some(crate::history::types::DOWNLOAD_FINALIZATION_MARKER.to_string()),
                "",
            ),
            event("JobVerificationStarted", 6_500, None, ""),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("DownloadFinished", 5_000, None, ""),
            event("JobVerificationStarted", 6_000, None, ""),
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
            event("JobCreated", 1_000, None, ""),
            event("JobVerificationStarted", 2_000, None, ""),
            event("JobVerificationComplete", 3_000, None, ""),
            event("RepairStarted", 4_000, None, ""),
            event("RepairComplete", 5_000, None, ""),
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
            event("JobCreated", 1_000, None, ""),
            event("JobVerificationStarted", 2_000, None, ""),
            event("JobVerificationComplete", 3_000, None, ""),
            event("DownloadStarted", 4_000, None, ""),
            event("DownloadFinished", 5_000, None, ""),
            event("JobVerificationStarted", 6_000, None, ""),
            event("JobVerificationComplete", 7_000, None, ""),
            event("ExtractionReady", 8_000, None, ""),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("DownloadFinished", 5_000, None, ""),
            event("DownloadPipelineDrained", 5_000, None, ""),
            event("ExtractionReady", 5_010, None, ""),
            event("ExtractionComplete", 9_000, None, ""),
            event("MoveToCompleteStarted", 9_005, None, ""),
            event("MoveToCompleteFinished", 9_008, None, ""),
            event("JobCompleted", 9_010, None, ""),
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
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("DownloadFinished", 5_000, None, ""),
            event("ExtractionReady", 5_010, None, ""),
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
            event("JobCreated", 1_000, None, ""),
            event("ExtractionReady", 5_000, None, ""),
            event("MoveToCompleteStarted", 7_000, None, ""),
            event("MoveToCompleteFinished", 7_500, None, ""),
            event("JobCompleted", 8_000, None, ""),
        ],
    );

    let lane = extracting_lane(&timeline);
    assert_eq!(lane.spans.len(), 1);
    assert_eq!(lane.spans[0].ended_at, Some(7_000.0));
}

#[test]
fn extracting_lane_joins_member_activity_and_the_extracting_status() {
    let member =
        crate::history::types::encode_timeline_member_subject("set", "episode05.mkv", None);
    let timeline = build_job_timeline(
        &job(JobStatus::Complete),
        Some(&history(1, 10)),
        &[
            event("JobCreated", 1_000, None, ""),
            event("DownloadStarted", 2_000, None, ""),
            event("ExtractionMemberStarted", 3_000, member.clone(), ""),
            event("ExtractionMemberFinished", 4_000, member, ""),
            event("DownloadFinished", 5_000, None, ""),
            event("ExtractionReady", 6_000, None, ""),
            event("ExtractionFailed", 8_000, None, "crc failed"),
            event("JobCompleted", 9_000, None, ""),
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
    let mut push = |kind: &str, file_id: Option<String>, log: &mut Vec<StoredJobEvent>| {
        at += 10;
        log.push(event(kind, at, file_id, kind));
    };
    push("JobCreated", None, &mut log);
    push("DownloadStarted", None, &mut log);
    push("JobPaused", None, &mut log);
    push("ScriptOutput", None, &mut log);
    push("JobResumed", None, &mut log);
    push(
        "DownloadFinished",
        Some(crate::history::types::DOWNLOAD_FINALIZATION_MARKER.to_string()),
        &mut log,
    );
    push("DownloadPipelineDrained", None, &mut log);
    push("JobVerificationStarted", None, &mut log);
    push("JobVerificationComplete", None, &mut log);
    push("RepairStarted", None, &mut log);
    push("RepairFailed", None, &mut log);
    push("RepairComplete", None, &mut log);
    push("ExtractionReady", None, &mut log);
    for index in 0..800 {
        let member = crate::history::types::encode_timeline_member_subject(
            "set",
            &format!("member{index:04}.bin"),
            None,
        );
        let waiting = crate::history::types::encode_timeline_member_subject(
            "set",
            &format!("member{index:04}.bin"),
            Some(index % 7),
        );
        push("ExtractionMemberStarted", member.clone(), &mut log);
        push("ScriptDetail", None, &mut log);
        push("ExtractionMemberWaitingStarted", waiting.clone(), &mut log);
        push("ExtractionMemberWaitingFinished", waiting, &mut log);
        push("PostProcessingScript", None, &mut log);
        if index % 50 == 49 {
            push("ExtractionMemberFailed", member, &mut log);
        } else {
            push("ExtractionMemberFinished", member, &mut log);
        }
    }
    push("ExtractionComplete", None, &mut log);
    push("MoveToCompleteStarted", None, &mut log);
    push("MoveToCompleteFinished", None, &mut log);
    push("JobCompleted", None, &mut log);
    assert!(log.len() > 2 * 2000);

    let job = job(JobStatus::Complete);
    let history = history(1, at / 1000 + 1);
    let full = build_job_timeline(&job, Some(&history), &log);
    let kinds: Vec<StoredJobEvent> = log
        .iter()
        .filter(|event| TIMELINE_EVENT_KINDS.contains(&event.kind.as_str()))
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

// Every kind a timeline arm names is read for the timeline.
#[test]
fn timeline_kinds_name_real_event_kinds() {
    for kind in TIMELINE_EVENT_KINDS {
        assert!(kind.parse::<EventKind>().is_ok(), "{kind}");
    }
}
