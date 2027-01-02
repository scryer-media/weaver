// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeMap;

use weaver_server_core::JobInfo;
use weaver_server_core::history::event_kind::EventKind;
use weaver_server_core::{JobEvent as StoredJobEvent, JobHistoryRow};

use weaver_server_api_types::history::types::{
    ExtractionMemberSpanKind, ExtractionMemberState, ExtractionMemberTimeline,
    ExtractionMemberTimelineSpan, ExtractionTimelineGroup, JobTimeline, JobTimelineLane,
    JobTimelineSpan, TimelineSpanState, TimelineStage, decode_timeline_member_subject,
    marks_download_finalization,
};
use weaver_server_api_types::jobs::types::JobStatusGql;

#[derive(Default)]
struct MemberAccumulator {
    spans: Vec<ExtractionMemberTimelineSpan>,
    open_extract_idx: Option<usize>,
    open_wait_idx: Option<usize>,
    open_append_idx: Option<usize>,
    last_error: Option<String>,
    completed: bool,
    interrupted: bool,
}

// Every event kind `build_job_timeline` acts on. The timeline is built from
// these alone, so a job's article, segment, file, progress and script events,
// which outnumber them by far, are never read for it. Leaving the others out
// changes nothing: the only arm that sees them, in `collect_pause_spans`,
// clears a pause boundary that a later pause could match only if its
// timestamp went backwards. A new arm on another kind adds that kind here.
pub(crate) const TIMELINE_EVENT_KINDS: &[EventKind] = &[
    EventKind::JobCreated,
    EventKind::JobPaused,
    EventKind::JobResumed,
    EventKind::JobCancelled,
    EventKind::JobCompleted,
    EventKind::JobFailed,
    EventKind::DownloadStarted,
    EventKind::DownloadFinished,
    EventKind::DownloadPipelineDrained,
    EventKind::JobVerificationStarted,
    EventKind::RepairStarted,
    EventKind::RepairComplete,
    EventKind::ExtractionReady,
    EventKind::ExtractionMemberStarted,
    EventKind::ExtractionMemberWaitingStarted,
    EventKind::ExtractionMemberWaitingFinished,
    EventKind::ExtractionMemberAppendStarted,
    EventKind::ExtractionMemberAppendFinished,
    EventKind::ExtractionMemberFinished,
    EventKind::ExtractionMemberFailed,
    EventKind::ExtractionComplete,
    EventKind::ExtractionFailed,
    EventKind::MoveToCompleteStarted,
    EventKind::MoveToCompleteFinished,
    EventKind::MoveToCompleteFailed,
];

pub(crate) fn build_job_timeline(
    job: &JobInfo,
    history: Option<&JobHistoryRow>,
    events: &[StoredJobEvent],
) -> JobTimeline {
    let current_attempt_started_at = history
        .map(|row| row.created_at as f64 * 1000.0)
        .unwrap_or(job.created_at_epoch_ms);
    let events = events_for_current_attempt(events, current_attempt_started_at);
    let started_at = events
        .first()
        .map(|event| (event.timestamp as f64).min(current_attempt_started_at))
        .unwrap_or(current_attempt_started_at);

    let outcome = if job.download_wait_reason
        == Some(weaver_server_core::jobs::wait_reason::WaitCode::Propagation.into())
        && matches!(
            job.status,
            weaver_server_core::JobStatus::Queued | weaver_server_core::JobStatus::Downloading
        ) {
        JobStatusGql::Queued
    } else {
        JobStatusGql::from(&job.status)
    };
    let now = epoch_ms_now();
    let terminal_event_at = events
        .iter()
        .rev()
        .find_map(|event| match event.kind.known()? {
            EventKind::JobCompleted | EventKind::JobFailed | EventKind::JobCancelled => {
                Some(event.timestamp as f64)
            }
            EventKind::JobCreated
            | EventKind::JobPaused
            | EventKind::JobResumed
            | EventKind::DownloadStarted
            | EventKind::DownloadFinished
            | EventKind::DownloadPipelineDrained
            | EventKind::ServerAttempt
            | EventKind::ArticleDownloaded
            | EventKind::ArticleNotFound
            | EventKind::SegmentDecoded
            | EventKind::SegmentCommitted
            | EventKind::FileComplete
            | EventKind::FileMissing
            | EventKind::VerificationStarted
            | EventKind::VerificationComplete
            | EventKind::JobVerificationStarted
            | EventKind::JobVerificationComplete
            | EventKind::RepairStarted
            | EventKind::RepairComplete
            | EventKind::RepairFailed
            | EventKind::ExtractionReady
            | EventKind::ExtractionMemberStarted
            | EventKind::ExtractionMemberWaitingStarted
            | EventKind::ExtractionMemberWaitingFinished
            | EventKind::ExtractionMemberAppendStarted
            | EventKind::ExtractionMemberAppendFinished
            | EventKind::ExtractionMemberFinished
            | EventKind::ExtractionMemberFailed
            | EventKind::ExtractionProgress
            | EventKind::ExtractionComplete
            | EventKind::ExtractionFailed
            | EventKind::ArchiveDemoted
            | EventKind::RecoverySetUnused
            | EventKind::SfvMismatch
            | EventKind::StagedDeliveryLeft
            | EventKind::MoveToCompleteStarted
            | EventKind::MoveToCompleteFinished
            | EventKind::MoveToCompleteFailed
            | EventKind::SegmentRetryScheduled
            | EventKind::SegmentFailedPermanent
            | EventKind::GlobalPaused
            | EventKind::GlobalResumed
            | EventKind::PhaseProgressUpdated
            | EventKind::PostProcessingScript
            | EventKind::ScriptError
            | EventKind::ScriptWarning
            | EventKind::ScriptOutput
            | EventKind::ScriptDetail
            | EventKind::ScriptDebug => None,
        });
    let ended_at = terminal_event_at.or_else(|| {
        history.and_then(|row| {
            matches!(outcome, JobStatusGql::Complete | JobStatusGql::Failed)
                .then_some(row.completed_at as f64 * 1000.0)
        })
    });

    let download_spans =
        synthesize_active_download_span(collect_download_spans(events), job, started_at, outcome);
    let finalizing_download_spans = collect_finalizing_download_spans(events);
    let pause_spans = collect_pause_spans(events);
    let verify_spans = collect_verify_spans(events);
    let repair_spans = collect_job_spans(
        events,
        EventKind::RepairStarted,
        EventKind::RepairComplete,
        stage_boundary_state,
    );
    let final_move_spans = collect_job_spans(
        events,
        EventKind::MoveToCompleteStarted,
        EventKind::MoveToCompleteFinished,
        stage_boundary_state,
    );
    let interruption_spans = collect_interruption_spans(events);

    let first_download_started = download_spans.first().map(|span| span.started_at);
    let pending_spans = match first_download_started {
        Some(first) if first > started_at => vec![JobTimelineSpan {
            started_at,
            ended_at: Some(first),
            state: TimelineSpanState::Complete,
            label: None,
        }],
        None if matches!(outcome, JobStatusGql::Queued | JobStatusGql::Paused) => {
            vec![JobTimelineSpan {
                started_at,
                ended_at: None,
                state: TimelineSpanState::Running,
                label: None,
            }]
        }
        _ => Vec::new(),
    };

    let (extraction_groups, member_extracting_spans) =
        build_extraction_groups(events, outcome, ended_at, now);
    let extracting_spans = merge_extracting_spans(
        member_extracting_spans,
        close_open_job_spans(
            collect_job_spans(
                events,
                EventKind::ExtractionReady,
                EventKind::ExtractionComplete,
                extraction_stage_boundary_state,
            ),
            ended_at,
            outcome,
            now,
        ),
        now,
    );

    let mut lanes = Vec::new();
    push_lane(&mut lanes, TimelineStage::PendingDownload, pending_spans);
    push_lane(
        &mut lanes,
        TimelineStage::Downloading,
        close_open_job_spans(download_spans, ended_at, outcome, now),
    );
    push_lane(
        &mut lanes,
        TimelineStage::FinalizingDownload,
        close_open_job_spans(finalizing_download_spans, ended_at, outcome, now),
    );
    push_lane(
        &mut lanes,
        TimelineStage::Paused,
        close_open_job_spans(pause_spans, ended_at, outcome, now),
    );
    push_lane(
        &mut lanes,
        TimelineStage::Verifying,
        close_open_job_spans(verify_spans, ended_at, outcome, now),
    );
    push_lane(
        &mut lanes,
        TimelineStage::Repairing,
        close_open_job_spans(repair_spans, ended_at, outcome, now),
    );
    push_lane(&mut lanes, TimelineStage::Extracting, extracting_spans);
    push_lane(&mut lanes, TimelineStage::Interrupted, interruption_spans);
    push_lane(
        &mut lanes,
        TimelineStage::FinalMove,
        close_open_job_spans(final_move_spans, ended_at, outcome, now),
    );

    JobTimeline {
        started_at,
        ended_at,
        outcome,
        lanes,
        extraction_groups,
    }
}

fn events_for_current_attempt(
    events: &[StoredJobEvent],
    current_attempt_started_at: f64,
) -> &[StoredJobEvent] {
    let mut start_index = None;
    let mut terminal_seen = false;

    for (index, event) in events.iter().enumerate() {
        let Some(kind) = event.kind.known() else {
            continue;
        };

        match kind {
            EventKind::JobCreated => {
                if event.timestamp as f64 >= current_attempt_started_at || terminal_seen {
                    start_index = Some(index);
                }
                terminal_seen = false;
            }
            EventKind::JobResumed => {
                terminal_seen = false;
            }
            EventKind::JobFailed | EventKind::JobCancelled | EventKind::JobCompleted => {
                terminal_seen = true;
            }
            EventKind::JobPaused
            | EventKind::DownloadStarted
            | EventKind::DownloadFinished
            | EventKind::DownloadPipelineDrained
            | EventKind::ServerAttempt
            | EventKind::ArticleDownloaded
            | EventKind::ArticleNotFound
            | EventKind::SegmentDecoded
            | EventKind::SegmentCommitted
            | EventKind::FileComplete
            | EventKind::FileMissing
            | EventKind::VerificationStarted
            | EventKind::VerificationComplete
            | EventKind::JobVerificationStarted
            | EventKind::JobVerificationComplete
            | EventKind::RepairStarted
            | EventKind::RepairComplete
            | EventKind::RepairFailed
            | EventKind::ExtractionReady
            | EventKind::ExtractionMemberStarted
            | EventKind::ExtractionMemberWaitingStarted
            | EventKind::ExtractionMemberWaitingFinished
            | EventKind::ExtractionMemberAppendStarted
            | EventKind::ExtractionMemberAppendFinished
            | EventKind::ExtractionMemberFinished
            | EventKind::ExtractionMemberFailed
            | EventKind::ExtractionProgress
            | EventKind::ExtractionComplete
            | EventKind::ExtractionFailed
            | EventKind::ArchiveDemoted
            | EventKind::RecoverySetUnused
            | EventKind::SfvMismatch
            | EventKind::StagedDeliveryLeft
            | EventKind::MoveToCompleteStarted
            | EventKind::MoveToCompleteFinished
            | EventKind::MoveToCompleteFailed
            | EventKind::SegmentRetryScheduled
            | EventKind::SegmentFailedPermanent
            | EventKind::GlobalPaused
            | EventKind::GlobalResumed
            | EventKind::PhaseProgressUpdated
            | EventKind::PostProcessingScript
            | EventKind::ScriptError
            | EventKind::ScriptWarning
            | EventKind::ScriptOutput
            | EventKind::ScriptDetail
            | EventKind::ScriptDebug => {}
        }
    }

    start_index.map(|index| &events[index..]).unwrap_or(events)
}

fn collect_job_spans(
    events: &[StoredJobEvent],
    start_kind: EventKind,
    end_kind: EventKind,
    boundary_state: impl Fn(EventKind) -> Option<TimelineSpanState>,
) -> Vec<JobTimelineSpan> {
    let mut spans = Vec::new();
    let mut open: Option<usize> = None;

    for event in events {
        let Some(kind) = event.kind.known() else {
            continue;
        };
        if kind == start_kind {
            if open.is_none() {
                spans.push(JobTimelineSpan {
                    started_at: event.timestamp as f64,
                    ended_at: None,
                    state: TimelineSpanState::Running,
                    label: None,
                });
                open = Some(spans.len() - 1);
            }
        } else if kind == end_kind {
            close_open_job_span(
                &mut spans,
                &mut open,
                event.timestamp as f64,
                TimelineSpanState::Complete,
            );
        } else if let Some(boundary_state) = boundary_state(kind) {
            close_open_job_span(
                &mut spans,
                &mut open,
                event.timestamp as f64,
                boundary_state,
            );
        }
    }

    spans
}

fn collect_verify_spans(events: &[StoredJobEvent]) -> Vec<JobTimelineSpan> {
    let mut spans = Vec::new();
    let mut open: Option<usize> = None;

    for event in events {
        let Some(kind) = event.kind.known() else {
            continue;
        };
        let at = event.timestamp as f64;

        match kind {
            EventKind::JobVerificationStarted if open.is_none() => {
                spans.push(JobTimelineSpan {
                    started_at: at,
                    ended_at: None,
                    state: TimelineSpanState::Running,
                    label: None,
                });
                open = Some(spans.len() - 1);
            }
            EventKind::DownloadStarted
            | EventKind::RepairStarted
            | EventKind::ExtractionReady
            | EventKind::MoveToCompleteStarted
            | EventKind::JobCreated
            | EventKind::JobCompleted => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
            }
            EventKind::JobFailed | EventKind::JobCancelled => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Failed);
            }
            EventKind::JobPaused
            | EventKind::JobResumed
            | EventKind::DownloadFinished
            | EventKind::DownloadPipelineDrained
            | EventKind::ServerAttempt
            | EventKind::ArticleDownloaded
            | EventKind::ArticleNotFound
            | EventKind::SegmentDecoded
            | EventKind::SegmentCommitted
            | EventKind::FileComplete
            | EventKind::FileMissing
            | EventKind::VerificationStarted
            | EventKind::VerificationComplete
            | EventKind::JobVerificationStarted
            | EventKind::JobVerificationComplete
            | EventKind::RepairComplete
            | EventKind::RepairFailed
            | EventKind::ExtractionMemberStarted
            | EventKind::ExtractionMemberWaitingStarted
            | EventKind::ExtractionMemberWaitingFinished
            | EventKind::ExtractionMemberAppendStarted
            | EventKind::ExtractionMemberAppendFinished
            | EventKind::ExtractionMemberFinished
            | EventKind::ExtractionMemberFailed
            | EventKind::ExtractionProgress
            | EventKind::ExtractionComplete
            | EventKind::ExtractionFailed
            | EventKind::ArchiveDemoted
            | EventKind::RecoverySetUnused
            | EventKind::SfvMismatch
            | EventKind::StagedDeliveryLeft
            | EventKind::MoveToCompleteFinished
            | EventKind::MoveToCompleteFailed
            | EventKind::SegmentRetryScheduled
            | EventKind::SegmentFailedPermanent
            | EventKind::GlobalPaused
            | EventKind::GlobalResumed
            | EventKind::PhaseProgressUpdated
            | EventKind::PostProcessingScript
            | EventKind::ScriptError
            | EventKind::ScriptWarning
            | EventKind::ScriptOutput
            | EventKind::ScriptDetail
            | EventKind::ScriptDebug => {}
        }
    }

    spans
}

fn collect_download_spans(events: &[StoredJobEvent]) -> Vec<JobTimelineSpan> {
    let mut spans = Vec::new();
    let mut open: Option<usize> = None;
    let mut reopen_after_pause = false;

    for event in events {
        let Some(kind) = event.kind.known() else {
            continue;
        };
        let at = event.timestamp as f64;

        match kind {
            EventKind::DownloadStarted => {
                if open.is_none() {
                    spans.push(JobTimelineSpan {
                        started_at: at,
                        ended_at: None,
                        state: TimelineSpanState::Running,
                        label: None,
                    });
                    open = Some(spans.len() - 1);
                }
                reopen_after_pause = false;
            }
            EventKind::DownloadFinished => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
                reopen_after_pause = false;
            }
            EventKind::JobPaused if open.is_some() => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
                reopen_after_pause = true;
            }
            EventKind::JobPaused => {}
            EventKind::JobResumed => {
                if reopen_after_pause && open.is_none() {
                    spans.push(JobTimelineSpan {
                        started_at: at,
                        ended_at: None,
                        state: TimelineSpanState::Running,
                        label: None,
                    });
                    open = Some(spans.len() - 1);
                }
                reopen_after_pause = false;
            }
            EventKind::JobCreated | EventKind::JobCompleted => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
                reopen_after_pause = false;
            }
            EventKind::JobFailed | EventKind::JobCancelled => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Failed);
                reopen_after_pause = false;
            }
            EventKind::DownloadPipelineDrained
            | EventKind::ServerAttempt
            | EventKind::ArticleDownloaded
            | EventKind::ArticleNotFound
            | EventKind::SegmentDecoded
            | EventKind::SegmentCommitted
            | EventKind::FileComplete
            | EventKind::FileMissing
            | EventKind::VerificationStarted
            | EventKind::VerificationComplete
            | EventKind::JobVerificationStarted
            | EventKind::JobVerificationComplete
            | EventKind::RepairStarted
            | EventKind::RepairComplete
            | EventKind::RepairFailed
            | EventKind::ExtractionReady
            | EventKind::ExtractionMemberStarted
            | EventKind::ExtractionMemberWaitingStarted
            | EventKind::ExtractionMemberWaitingFinished
            | EventKind::ExtractionMemberAppendStarted
            | EventKind::ExtractionMemberAppendFinished
            | EventKind::ExtractionMemberFinished
            | EventKind::ExtractionMemberFailed
            | EventKind::ExtractionProgress
            | EventKind::ExtractionComplete
            | EventKind::ExtractionFailed
            | EventKind::ArchiveDemoted
            | EventKind::RecoverySetUnused
            | EventKind::SfvMismatch
            | EventKind::StagedDeliveryLeft
            | EventKind::MoveToCompleteStarted
            | EventKind::MoveToCompleteFinished
            | EventKind::MoveToCompleteFailed
            | EventKind::SegmentRetryScheduled
            | EventKind::SegmentFailedPermanent
            | EventKind::GlobalPaused
            | EventKind::GlobalResumed
            | EventKind::PhaseProgressUpdated
            | EventKind::PostProcessingScript
            | EventKind::ScriptError
            | EventKind::ScriptWarning
            | EventKind::ScriptOutput
            | EventKind::ScriptDetail
            | EventKind::ScriptDebug => {}
        }
    }

    spans
}

fn collect_finalizing_download_spans(events: &[StoredJobEvent]) -> Vec<JobTimelineSpan> {
    let mut spans = Vec::new();
    let mut open: Option<usize> = None;
    let mut finalization_pending = false;

    for event in events {
        let Some(kind) = event.kind.known() else {
            continue;
        };
        let at = event.timestamp as f64;

        match kind {
            EventKind::DownloadFinished
                if marks_download_finalization(event.file_id.as_deref()) =>
            {
                finalization_pending = true;
                if open.is_none() {
                    spans.push(JobTimelineSpan {
                        started_at: at,
                        ended_at: None,
                        state: TimelineSpanState::Running,
                        label: None,
                    });
                    open = Some(spans.len() - 1);
                }
            }
            EventKind::DownloadStarted => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
                finalization_pending = false;
            }
            EventKind::DownloadPipelineDrained => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
                finalization_pending = false;
            }
            EventKind::JobPaused => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
            }
            EventKind::JobResumed if finalization_pending && open.is_none() => {
                spans.push(JobTimelineSpan {
                    started_at: at,
                    ended_at: None,
                    state: TimelineSpanState::Running,
                    label: None,
                });
                open = Some(spans.len() - 1);
            }
            EventKind::JobResumed => {}
            EventKind::JobVerificationStarted
            | EventKind::RepairStarted
            | EventKind::ExtractionReady
            | EventKind::MoveToCompleteStarted => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
                finalization_pending = false;
            }
            EventKind::JobCreated | EventKind::JobCompleted => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
                finalization_pending = false;
            }
            EventKind::JobFailed | EventKind::JobCancelled => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Failed);
                finalization_pending = false;
            }
            EventKind::DownloadFinished
            | EventKind::ServerAttempt
            | EventKind::ArticleDownloaded
            | EventKind::ArticleNotFound
            | EventKind::SegmentDecoded
            | EventKind::SegmentCommitted
            | EventKind::FileComplete
            | EventKind::FileMissing
            | EventKind::VerificationStarted
            | EventKind::VerificationComplete
            | EventKind::JobVerificationComplete
            | EventKind::RepairComplete
            | EventKind::RepairFailed
            | EventKind::ExtractionMemberStarted
            | EventKind::ExtractionMemberWaitingStarted
            | EventKind::ExtractionMemberWaitingFinished
            | EventKind::ExtractionMemberAppendStarted
            | EventKind::ExtractionMemberAppendFinished
            | EventKind::ExtractionMemberFinished
            | EventKind::ExtractionMemberFailed
            | EventKind::ExtractionProgress
            | EventKind::ExtractionComplete
            | EventKind::ExtractionFailed
            | EventKind::ArchiveDemoted
            | EventKind::RecoverySetUnused
            | EventKind::SfvMismatch
            | EventKind::StagedDeliveryLeft
            | EventKind::MoveToCompleteFinished
            | EventKind::MoveToCompleteFailed
            | EventKind::SegmentRetryScheduled
            | EventKind::SegmentFailedPermanent
            | EventKind::GlobalPaused
            | EventKind::GlobalResumed
            | EventKind::PhaseProgressUpdated
            | EventKind::PostProcessingScript
            | EventKind::ScriptError
            | EventKind::ScriptWarning
            | EventKind::ScriptOutput
            | EventKind::ScriptDetail
            | EventKind::ScriptDebug => {}
        }
    }

    spans
}

fn collect_pause_spans(events: &[StoredJobEvent]) -> Vec<JobTimelineSpan> {
    let mut spans = Vec::new();
    let mut open: Option<usize> = None;
    let mut download_active = false;
    let mut finalization_active = false;
    let mut pause_boundary_at: Option<f64> = None;

    for event in events {
        let Some(kind) = event.kind.known() else {
            continue;
        };
        let at = event.timestamp as f64;

        match kind {
            EventKind::DownloadStarted => {
                download_active = true;
                finalization_active = false;
                pause_boundary_at = None;
            }
            EventKind::DownloadFinished
                if marks_download_finalization(event.file_id.as_deref()) =>
            {
                download_active = false;
                finalization_active = true;
                pause_boundary_at = Some(at);
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
            }
            EventKind::DownloadFinished
            | EventKind::JobFailed
            | EventKind::JobCancelled
            | EventKind::JobCompleted
            | EventKind::JobCreated => {
                if kind == EventKind::DownloadFinished && download_active {
                    pause_boundary_at = Some(at);
                } else {
                    pause_boundary_at = None;
                }
                download_active = false;
                finalization_active = false;
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
            }
            EventKind::DownloadPipelineDrained
            | EventKind::JobVerificationStarted
            | EventKind::RepairStarted
            | EventKind::ExtractionReady
            | EventKind::MoveToCompleteStarted => {
                finalization_active = false;
                pause_boundary_at = None;
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
            }
            EventKind::JobPaused => {
                if open.is_none()
                    && (download_active || finalization_active || pause_boundary_at == Some(at))
                {
                    spans.push(JobTimelineSpan {
                        started_at: at,
                        ended_at: None,
                        state: TimelineSpanState::Running,
                        label: Some("Paused".to_string()),
                    });
                    open = Some(spans.len() - 1);
                }
                download_active = false;
                pause_boundary_at = None;
            }
            EventKind::JobResumed => {
                close_open_job_span(&mut spans, &mut open, at, TimelineSpanState::Complete);
                pause_boundary_at = None;
            }
            EventKind::ServerAttempt
            | EventKind::ArticleDownloaded
            | EventKind::ArticleNotFound
            | EventKind::SegmentDecoded
            | EventKind::SegmentCommitted
            | EventKind::FileComplete
            | EventKind::FileMissing
            | EventKind::VerificationStarted
            | EventKind::VerificationComplete
            | EventKind::JobVerificationComplete
            | EventKind::RepairComplete
            | EventKind::RepairFailed
            | EventKind::ExtractionMemberStarted
            | EventKind::ExtractionMemberWaitingStarted
            | EventKind::ExtractionMemberWaitingFinished
            | EventKind::ExtractionMemberAppendStarted
            | EventKind::ExtractionMemberAppendFinished
            | EventKind::ExtractionMemberFinished
            | EventKind::ExtractionMemberFailed
            | EventKind::ExtractionProgress
            | EventKind::ExtractionComplete
            | EventKind::ExtractionFailed
            | EventKind::ArchiveDemoted
            | EventKind::RecoverySetUnused
            | EventKind::SfvMismatch
            | EventKind::StagedDeliveryLeft
            | EventKind::MoveToCompleteFinished
            | EventKind::MoveToCompleteFailed
            | EventKind::SegmentRetryScheduled
            | EventKind::SegmentFailedPermanent
            | EventKind::GlobalPaused
            | EventKind::GlobalResumed
            | EventKind::PhaseProgressUpdated
            | EventKind::PostProcessingScript
            | EventKind::ScriptError
            | EventKind::ScriptWarning
            | EventKind::ScriptOutput
            | EventKind::ScriptDetail
            | EventKind::ScriptDebug => {
                if pause_boundary_at.is_some() && pause_boundary_at != Some(at) {
                    pause_boundary_at = None;
                }
            }
        }
    }

    spans
}

fn close_open_job_span(
    spans: &mut [JobTimelineSpan],
    open: &mut Option<usize>,
    ended_at: f64,
    state: TimelineSpanState,
) {
    if let Some(index) = open.take() {
        spans[index].ended_at = Some(ended_at);
        spans[index].state = state;
    }
}

fn stage_boundary_state(kind: EventKind) -> Option<TimelineSpanState> {
    match kind {
        EventKind::JobCreated | EventKind::JobCompleted => Some(TimelineSpanState::Complete),
        EventKind::JobFailed | EventKind::JobCancelled | EventKind::MoveToCompleteFailed => {
            Some(TimelineSpanState::Failed)
        }
        EventKind::JobPaused
        | EventKind::JobResumed
        | EventKind::DownloadStarted
        | EventKind::DownloadFinished
        | EventKind::DownloadPipelineDrained
        | EventKind::ServerAttempt
        | EventKind::ArticleDownloaded
        | EventKind::ArticleNotFound
        | EventKind::SegmentDecoded
        | EventKind::SegmentCommitted
        | EventKind::FileComplete
        | EventKind::FileMissing
        | EventKind::VerificationStarted
        | EventKind::VerificationComplete
        | EventKind::JobVerificationStarted
        | EventKind::JobVerificationComplete
        | EventKind::RepairStarted
        | EventKind::RepairComplete
        | EventKind::RepairFailed
        | EventKind::ExtractionReady
        | EventKind::ExtractionMemberStarted
        | EventKind::ExtractionMemberWaitingStarted
        | EventKind::ExtractionMemberWaitingFinished
        | EventKind::ExtractionMemberAppendStarted
        | EventKind::ExtractionMemberAppendFinished
        | EventKind::ExtractionMemberFinished
        | EventKind::ExtractionMemberFailed
        | EventKind::ExtractionProgress
        | EventKind::ExtractionComplete
        | EventKind::ExtractionFailed
        | EventKind::ArchiveDemoted
        | EventKind::RecoverySetUnused
        | EventKind::SfvMismatch
        | EventKind::StagedDeliveryLeft
        | EventKind::MoveToCompleteStarted
        | EventKind::MoveToCompleteFinished
        | EventKind::SegmentRetryScheduled
        | EventKind::SegmentFailedPermanent
        | EventKind::GlobalPaused
        | EventKind::GlobalResumed
        | EventKind::PhaseProgressUpdated
        | EventKind::PostProcessingScript
        | EventKind::ScriptError
        | EventKind::ScriptWarning
        | EventKind::ScriptOutput
        | EventKind::ScriptDetail
        | EventKind::ScriptDebug => None,
    }
}

fn collect_interruption_spans(events: &[StoredJobEvent]) -> Vec<JobTimelineSpan> {
    let mut spans = Vec::new();
    let mut pending_gap: Option<(f64, TimelineSpanState, &'static str)> = None;

    for event in events {
        let Some(kind) = event.kind.known() else {
            continue;
        };
        let at = event.timestamp as f64;

        match kind {
            EventKind::JobFailed | EventKind::JobCancelled => {
                pending_gap = Some((at, TimelineSpanState::Failed, "Recovery gap"));
            }
            EventKind::JobResumed | EventKind::JobCreated => {
                if let Some((start, state, label)) = pending_gap.take()
                    && at > start
                {
                    spans.push(JobTimelineSpan {
                        started_at: start,
                        ended_at: Some(at),
                        state,
                        label: Some(label.to_string()),
                    });
                }
            }
            EventKind::JobPaused
            | EventKind::JobCompleted
            | EventKind::DownloadStarted
            | EventKind::DownloadFinished
            | EventKind::DownloadPipelineDrained
            | EventKind::ServerAttempt
            | EventKind::ArticleDownloaded
            | EventKind::ArticleNotFound
            | EventKind::SegmentDecoded
            | EventKind::SegmentCommitted
            | EventKind::FileComplete
            | EventKind::FileMissing
            | EventKind::VerificationStarted
            | EventKind::VerificationComplete
            | EventKind::JobVerificationStarted
            | EventKind::JobVerificationComplete
            | EventKind::RepairStarted
            | EventKind::RepairComplete
            | EventKind::RepairFailed
            | EventKind::ExtractionReady
            | EventKind::ExtractionMemberStarted
            | EventKind::ExtractionMemberWaitingStarted
            | EventKind::ExtractionMemberWaitingFinished
            | EventKind::ExtractionMemberAppendStarted
            | EventKind::ExtractionMemberAppendFinished
            | EventKind::ExtractionMemberFinished
            | EventKind::ExtractionMemberFailed
            | EventKind::ExtractionProgress
            | EventKind::ExtractionComplete
            | EventKind::ExtractionFailed
            | EventKind::ArchiveDemoted
            | EventKind::RecoverySetUnused
            | EventKind::SfvMismatch
            | EventKind::StagedDeliveryLeft
            | EventKind::MoveToCompleteStarted
            | EventKind::MoveToCompleteFinished
            | EventKind::MoveToCompleteFailed
            | EventKind::SegmentRetryScheduled
            | EventKind::SegmentFailedPermanent
            | EventKind::GlobalPaused
            | EventKind::GlobalResumed
            | EventKind::PhaseProgressUpdated
            | EventKind::PostProcessingScript
            | EventKind::ScriptError
            | EventKind::ScriptWarning
            | EventKind::ScriptOutput
            | EventKind::ScriptDetail
            | EventKind::ScriptDebug => {}
        }
    }

    spans
}

fn close_open_job_spans(
    mut spans: Vec<JobTimelineSpan>,
    ended_at: Option<f64>,
    outcome: JobStatusGql,
    now: f64,
) -> Vec<JobTimelineSpan> {
    for span in &mut spans {
        if span.ended_at.is_none() {
            match outcome {
                JobStatusGql::Failed => {
                    span.ended_at = Some(ended_at.unwrap_or(now));
                    span.state = TimelineSpanState::Failed;
                }
                JobStatusGql::Complete => {
                    span.ended_at = ended_at.or(Some(now));
                    span.state = TimelineSpanState::Complete;
                }
                JobStatusGql::AwaitingQueueScripts
                | JobStatusGql::Queued
                | JobStatusGql::Downloading
                | JobStatusGql::Checking
                | JobStatusGql::Verifying
                | JobStatusGql::QueuedRepair
                | JobStatusGql::Repairing
                | JobStatusGql::QueuedExtract
                | JobStatusGql::Extracting
                | JobStatusGql::Moving
                | JobStatusGql::Sending
                | JobStatusGql::QueuedPostProcessing
                | JobStatusGql::PostProcessing
                | JobStatusGql::Paused
                | JobStatusGql::FetchingMetadata
                | JobStatusGql::CheckingFiles
                | JobStatusGql::Seeding
                | JobStatusGql::Stalled => {
                    span.state = TimelineSpanState::Running;
                }
            }
        }
    }
    spans
}

fn synthesize_active_download_span(
    mut spans: Vec<JobTimelineSpan>,
    job: &JobInfo,
    started_at: f64,
    outcome: JobStatusGql,
) -> Vec<JobTimelineSpan> {
    if spans.iter().any(|span| span.ended_at.is_none()) {
        return spans;
    }

    if spans.is_empty()
        && matches!(outcome, JobStatusGql::Downloading)
        && matches!(job.run_state, weaver_server_core::RunState::Active)
    {
        spans.push(JobTimelineSpan {
            started_at,
            ended_at: None,
            state: TimelineSpanState::Running,
            label: None,
        });
    }

    spans
}

fn build_extraction_groups(
    events: &[StoredJobEvent],
    outcome: JobStatusGql,
    ended_at: Option<f64>,
    now: f64,
) -> (Vec<ExtractionTimelineGroup>, Vec<JobTimelineSpan>) {
    let mut groups: BTreeMap<String, BTreeMap<String, MemberAccumulator>> = BTreeMap::new();

    for event in events {
        let Some(kind) = event.kind.known() else {
            continue;
        };
        let at = event.timestamp as f64;
        if let Some(state) = extraction_boundary_state(kind) {
            close_open_extraction_groups(&mut groups, at, state);
            continue;
        }
        let Some(subject) = decode_timeline_member_subject(event.file_id.as_deref()) else {
            continue;
        };

        let members = groups.entry(subject.set_name.clone()).or_default();
        let member = members.entry(subject.member.clone()).or_default();

        match kind {
            EventKind::ExtractionMemberStarted => {
                member.spans.push(ExtractionMemberTimelineSpan {
                    kind: ExtractionMemberSpanKind::Extracting,
                    started_at: at,
                    ended_at: None,
                    state: TimelineSpanState::Running,
                    label: None,
                });
                member.open_extract_idx = Some(member.spans.len() - 1);
                member.completed = false;
                member.last_error = None;
            }
            EventKind::ExtractionMemberWaitingStarted => {
                close_open_member_extract_span(member, at, TimelineSpanState::Complete);
                member.spans.push(ExtractionMemberTimelineSpan {
                    kind: ExtractionMemberSpanKind::WaitingForVolume,
                    started_at: at,
                    ended_at: None,
                    state: TimelineSpanState::Running,
                    label: subject.volume_index.map(|index| format!("Volume {index}")),
                });
                member.open_wait_idx = Some(member.spans.len() - 1);
            }
            EventKind::ExtractionMemberWaitingFinished => {
                if let Some(index) = member.open_wait_idx.take() {
                    member.spans[index].ended_at = Some(at);
                    member.spans[index].state = TimelineSpanState::Complete;
                }
                member.spans.push(ExtractionMemberTimelineSpan {
                    kind: ExtractionMemberSpanKind::Extracting,
                    started_at: at,
                    ended_at: None,
                    state: TimelineSpanState::Running,
                    label: None,
                });
                member.open_extract_idx = Some(member.spans.len() - 1);
            }
            EventKind::ExtractionMemberAppendStarted => {
                close_open_member_extract_span(member, at, TimelineSpanState::Complete);
                if let Some(index) = member.open_wait_idx.take() {
                    member.spans[index].ended_at = Some(at);
                    member.spans[index].state = TimelineSpanState::Complete;
                }
                member.spans.push(ExtractionMemberTimelineSpan {
                    kind: ExtractionMemberSpanKind::Appending,
                    started_at: at,
                    ended_at: None,
                    state: TimelineSpanState::Running,
                    label: None,
                });
                member.open_append_idx = Some(member.spans.len() - 1);
            }
            EventKind::ExtractionMemberAppendFinished => {
                if let Some(index) = member.open_append_idx.take() {
                    member.spans[index].ended_at = Some(at);
                    member.spans[index].state = TimelineSpanState::Complete;
                }
            }
            EventKind::ExtractionMemberFinished => {
                if let Some(index) = member.open_wait_idx.take() {
                    member.spans[index].ended_at = Some(at);
                    member.spans[index].state = TimelineSpanState::Complete;
                }
                if let Some(index) = member.open_append_idx.take() {
                    member.spans[index].ended_at = Some(at);
                    member.spans[index].state = TimelineSpanState::Complete;
                }
                if let Some(index) = member.open_extract_idx.take() {
                    member.spans[index].ended_at = Some(at);
                    member.spans[index].state = TimelineSpanState::Complete;
                }
                member.completed = true;
                member.interrupted = false;
                member.last_error = None;
            }
            EventKind::ExtractionMemberFailed => {
                if let Some(index) = member.open_wait_idx.take() {
                    member.spans[index].ended_at = Some(at);
                    member.spans[index].state = TimelineSpanState::Failed;
                }
                if let Some(index) = member.open_append_idx.take() {
                    member.spans[index].ended_at = Some(at);
                    member.spans[index].state = TimelineSpanState::Failed;
                }
                if let Some(index) = member.open_extract_idx.take() {
                    member.spans[index].ended_at = Some(at);
                    member.spans[index].state = TimelineSpanState::Failed;
                }
                member.completed = false;
                member.interrupted = false;
                member.last_error = Some(event.message.clone());
            }
            EventKind::JobCreated
            | EventKind::JobPaused
            | EventKind::JobResumed
            | EventKind::JobCancelled
            | EventKind::JobCompleted
            | EventKind::JobFailed
            | EventKind::DownloadStarted
            | EventKind::DownloadFinished
            | EventKind::DownloadPipelineDrained
            | EventKind::ServerAttempt
            | EventKind::ArticleDownloaded
            | EventKind::ArticleNotFound
            | EventKind::SegmentDecoded
            | EventKind::SegmentCommitted
            | EventKind::FileComplete
            | EventKind::FileMissing
            | EventKind::VerificationStarted
            | EventKind::VerificationComplete
            | EventKind::JobVerificationStarted
            | EventKind::JobVerificationComplete
            | EventKind::RepairStarted
            | EventKind::RepairComplete
            | EventKind::RepairFailed
            | EventKind::ExtractionReady
            | EventKind::ExtractionProgress
            | EventKind::ExtractionComplete
            | EventKind::ExtractionFailed
            | EventKind::ArchiveDemoted
            | EventKind::RecoverySetUnused
            | EventKind::SfvMismatch
            | EventKind::StagedDeliveryLeft
            | EventKind::MoveToCompleteStarted
            | EventKind::MoveToCompleteFinished
            | EventKind::MoveToCompleteFailed
            | EventKind::SegmentRetryScheduled
            | EventKind::SegmentFailedPermanent
            | EventKind::GlobalPaused
            | EventKind::GlobalResumed
            | EventKind::PhaseProgressUpdated
            | EventKind::PostProcessingScript
            | EventKind::ScriptError
            | EventKind::ScriptWarning
            | EventKind::ScriptOutput
            | EventKind::ScriptDetail
            | EventKind::ScriptDebug => {}
        }
    }

    let mut extraction_groups = Vec::new();
    let mut aggregate_ranges = Vec::new();

    for (set_name, members) in groups {
        let mut member_rows = Vec::new();
        for (member_name, mut member) in members {
            for span in &mut member.spans {
                if span.ended_at.is_none() {
                    match outcome {
                        JobStatusGql::Failed => {
                            span.ended_at = Some(ended_at.unwrap_or(now));
                            span.state = TimelineSpanState::Failed;
                        }
                        JobStatusGql::Complete => {
                            span.ended_at = ended_at.or(Some(now));
                            span.state = TimelineSpanState::Complete;
                        }
                        JobStatusGql::AwaitingQueueScripts
                        | JobStatusGql::Queued
                        | JobStatusGql::Downloading
                        | JobStatusGql::Checking
                        | JobStatusGql::Verifying
                        | JobStatusGql::QueuedRepair
                        | JobStatusGql::Repairing
                        | JobStatusGql::QueuedExtract
                        | JobStatusGql::Extracting
                        | JobStatusGql::Moving
                        | JobStatusGql::Sending
                        | JobStatusGql::QueuedPostProcessing
                        | JobStatusGql::PostProcessing
                        | JobStatusGql::Paused
                        | JobStatusGql::FetchingMetadata
                        | JobStatusGql::CheckingFiles
                        | JobStatusGql::Seeding
                        | JobStatusGql::Stalled => {
                            span.state = TimelineSpanState::Running;
                        }
                    }
                }
                let range_end = span.ended_at.unwrap_or(now);
                aggregate_ranges.push((span.started_at, range_end, span.state));
            }

            let state = if member.completed {
                ExtractionMemberState::Complete
            } else if member.open_extract_idx.is_some()
                || member.open_wait_idx.is_some()
                || member.open_append_idx.is_some()
            {
                ExtractionMemberState::Running
            } else if member.last_error.is_some() && outcome == JobStatusGql::Failed {
                ExtractionMemberState::Failed
            } else if member.last_error.is_some() {
                ExtractionMemberState::AwaitingRepair
            } else if member.interrupted {
                ExtractionMemberState::Interrupted
            } else {
                ExtractionMemberState::Running
            };

            member_rows.push(ExtractionMemberTimeline {
                member: member_name,
                state,
                error: member.last_error,
                spans: member.spans,
            });
        }

        extraction_groups.push(ExtractionTimelineGroup {
            set_name,
            members: member_rows,
        });
    }

    let extracting_spans = merge_ranges(aggregate_ranges);
    (extraction_groups, extracting_spans)
}

// The job's own Extracting status is extraction even when no member reports
// it — an unpack that ran alongside the download and is only finishing now
// has nothing to announce per member — so the lane is the union of member
// activity and the time the job spent in that status.
fn merge_extracting_spans(
    member_spans: Vec<JobTimelineSpan>,
    stage_spans: Vec<JobTimelineSpan>,
    now: f64,
) -> Vec<JobTimelineSpan> {
    merge_ranges(
        member_spans
            .into_iter()
            .chain(stage_spans)
            .map(|span| (span.started_at, span.ended_at.unwrap_or(now), span.state))
            .collect(),
    )
}

fn extraction_stage_boundary_state(kind: EventKind) -> Option<TimelineSpanState> {
    match kind {
        EventKind::ExtractionFailed | EventKind::JobFailed | EventKind::JobCancelled => {
            Some(TimelineSpanState::Failed)
        }
        EventKind::DownloadStarted
        | EventKind::RepairStarted
        | EventKind::MoveToCompleteStarted
        | EventKind::JobCreated
        | EventKind::JobCompleted => Some(TimelineSpanState::Complete),
        EventKind::JobPaused
        | EventKind::JobResumed
        | EventKind::DownloadFinished
        | EventKind::DownloadPipelineDrained
        | EventKind::ServerAttempt
        | EventKind::ArticleDownloaded
        | EventKind::ArticleNotFound
        | EventKind::SegmentDecoded
        | EventKind::SegmentCommitted
        | EventKind::FileComplete
        | EventKind::FileMissing
        | EventKind::VerificationStarted
        | EventKind::VerificationComplete
        | EventKind::JobVerificationStarted
        | EventKind::JobVerificationComplete
        | EventKind::RepairComplete
        | EventKind::RepairFailed
        | EventKind::ExtractionReady
        | EventKind::ExtractionMemberStarted
        | EventKind::ExtractionMemberWaitingStarted
        | EventKind::ExtractionMemberWaitingFinished
        | EventKind::ExtractionMemberAppendStarted
        | EventKind::ExtractionMemberAppendFinished
        | EventKind::ExtractionMemberFinished
        | EventKind::ExtractionMemberFailed
        | EventKind::ExtractionProgress
        | EventKind::ExtractionComplete
        | EventKind::ArchiveDemoted
        | EventKind::RecoverySetUnused
        | EventKind::SfvMismatch
        | EventKind::StagedDeliveryLeft
        | EventKind::MoveToCompleteFinished
        | EventKind::MoveToCompleteFailed
        | EventKind::SegmentRetryScheduled
        | EventKind::SegmentFailedPermanent
        | EventKind::GlobalPaused
        | EventKind::GlobalResumed
        | EventKind::PhaseProgressUpdated
        | EventKind::PostProcessingScript
        | EventKind::ScriptError
        | EventKind::ScriptWarning
        | EventKind::ScriptOutput
        | EventKind::ScriptDetail
        | EventKind::ScriptDebug => None,
    }
}

fn extraction_boundary_state(kind: EventKind) -> Option<TimelineSpanState> {
    match kind {
        EventKind::JobCreated | EventKind::JobCompleted => Some(TimelineSpanState::Complete),
        EventKind::JobFailed => Some(TimelineSpanState::Failed),
        EventKind::JobPaused
        | EventKind::JobResumed
        | EventKind::JobCancelled
        | EventKind::DownloadStarted
        | EventKind::DownloadFinished
        | EventKind::DownloadPipelineDrained
        | EventKind::ServerAttempt
        | EventKind::ArticleDownloaded
        | EventKind::ArticleNotFound
        | EventKind::SegmentDecoded
        | EventKind::SegmentCommitted
        | EventKind::FileComplete
        | EventKind::FileMissing
        | EventKind::VerificationStarted
        | EventKind::VerificationComplete
        | EventKind::JobVerificationStarted
        | EventKind::JobVerificationComplete
        | EventKind::RepairStarted
        | EventKind::RepairComplete
        | EventKind::RepairFailed
        | EventKind::ExtractionReady
        | EventKind::ExtractionMemberStarted
        | EventKind::ExtractionMemberWaitingStarted
        | EventKind::ExtractionMemberWaitingFinished
        | EventKind::ExtractionMemberAppendStarted
        | EventKind::ExtractionMemberAppendFinished
        | EventKind::ExtractionMemberFinished
        | EventKind::ExtractionMemberFailed
        | EventKind::ExtractionProgress
        | EventKind::ExtractionComplete
        | EventKind::ExtractionFailed
        | EventKind::ArchiveDemoted
        | EventKind::RecoverySetUnused
        | EventKind::SfvMismatch
        | EventKind::StagedDeliveryLeft
        | EventKind::MoveToCompleteStarted
        | EventKind::MoveToCompleteFinished
        | EventKind::MoveToCompleteFailed
        | EventKind::SegmentRetryScheduled
        | EventKind::SegmentFailedPermanent
        | EventKind::GlobalPaused
        | EventKind::GlobalResumed
        | EventKind::PhaseProgressUpdated
        | EventKind::PostProcessingScript
        | EventKind::ScriptError
        | EventKind::ScriptWarning
        | EventKind::ScriptOutput
        | EventKind::ScriptDetail
        | EventKind::ScriptDebug => None,
    }
}

fn close_open_extraction_groups(
    groups: &mut BTreeMap<String, BTreeMap<String, MemberAccumulator>>,
    at: f64,
    state: TimelineSpanState,
) {
    for members in groups.values_mut() {
        for member in members.values_mut() {
            if close_open_member_spans(member, at, state) {
                member.interrupted = true;
            }
        }
    }
}

fn close_open_member_spans(
    member: &mut MemberAccumulator,
    at: f64,
    state: TimelineSpanState,
) -> bool {
    let mut closed = false;
    if let Some(index) = member.open_wait_idx.take() {
        member.spans[index].ended_at = Some(at);
        member.spans[index].state = state;
        closed = true;
    }
    if let Some(index) = member.open_append_idx.take() {
        member.spans[index].ended_at = Some(at);
        member.spans[index].state = state;
        closed = true;
    }
    if let Some(index) = member.open_extract_idx.take() {
        member.spans[index].ended_at = Some(at);
        member.spans[index].state = state;
        closed = true;
    }
    closed
}

fn close_open_member_extract_span(
    member: &mut MemberAccumulator,
    at: f64,
    state: TimelineSpanState,
) {
    if let Some(index) = member.open_extract_idx.take() {
        member.spans[index].ended_at = Some(at);
        member.spans[index].state = state;
    }
}

fn merge_ranges(mut ranges: Vec<(f64, f64, TimelineSpanState)>) -> Vec<JobTimelineSpan> {
    if ranges.is_empty() {
        return Vec::new();
    }
    ranges.sort_by(|left, right| left.0.total_cmp(&right.0));

    let mut merged = Vec::new();
    let mut current_start = ranges[0].0;
    let mut current_end = ranges[0].1;
    let mut current_state = ranges[0].2;

    for (start, end, state) in ranges.into_iter().skip(1) {
        if start <= current_end {
            current_end = current_end.max(end);
            if matches!(state, TimelineSpanState::Failed) {
                current_state = TimelineSpanState::Failed;
            } else if matches!(state, TimelineSpanState::Running)
                && !matches!(current_state, TimelineSpanState::Failed)
            {
                current_state = TimelineSpanState::Running;
            }
            continue;
        }

        merged.push(JobTimelineSpan {
            started_at: current_start,
            ended_at: Some(current_end),
            state: current_state,
            label: None,
        });
        current_start = start;
        current_end = end;
        current_state = state;
    }

    merged.push(JobTimelineSpan {
        started_at: current_start,
        ended_at: Some(current_end),
        state: current_state,
        label: None,
    });
    merged
}

fn push_lane(lanes: &mut Vec<JobTimelineLane>, stage: TimelineStage, spans: Vec<JobTimelineSpan>) {
    if spans.is_empty() {
        return;
    }
    lanes.push(JobTimelineLane { stage, spans });
}

fn epoch_ms_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as f64
}

#[cfg(test)]
mod tests;
