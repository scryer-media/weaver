// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::types::JobStatusGql;
use chrono::{DateTime, Utc};
use graphql_turbo::{Enum, InputObject, SimpleObject};
use serde::{Deserialize, Serialize};
use weaver_server_core::history::timeline::JOB_EVENT_DOWNLOAD_FINALIZATION_MARKER;
use weaver_server_core::{
    AsyncOperationState, AsyncOperationTargetState,
    HistoryDeleteOperationSummary as CoreHistoryDeleteOperationSummary,
    HistoryDeleteRowState as CoreHistoryDeleteRowState,
};

/// A file Weaver named other than its full name, because the full name was
/// too long for a filesystem, used characters one refuses, or clashed with
/// another file in the job.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct FullFileName {
    /// The name Weaver gave the file last, inside `outputDir`. A file the job
    /// deleted after extracting it keeps the name it had then.
    pub name: String,
    /// The file's full name: the name it was posted with, or the one PAR2 or
    /// the release lookup gave it.
    pub full_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum AcceptHistoryDeleteMode {
    Ids,
    AllHistory,
}

#[derive(Debug, Clone, InputObject)]
pub struct AcceptHistoryDeleteInput {
    pub mode: AcceptHistoryDeleteMode,
    #[graphql(default)]
    pub ids: Vec<u64>,
    pub delete_files: bool,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct HistoryDeleteAcceptance {
    pub operation_id: u64,
    pub accepted_ids: Vec<u64>,
    pub total_targets: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
pub enum HistoryDeleteRowStateKind {
    Queued,
    Running,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
pub enum HistoryDeleteOperationState {
    Queued,
    Running,
    Completed,
    CompletedWithErrors,
}

/// What a history operation does with its entries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
pub enum HistoryOperationAction {
    /// Deletes the entry, with or without its files.
    Delete,
    /// Archives the entry: removes its files and keeps the entry.
    Archive,
}

/// The history operation an entry is waiting on, or the last one that
/// failed for it. An archive that succeeded shows here no more; the
/// entry's `archivedAt` says so instead.
#[derive(Debug, Clone, PartialEq, Eq, SimpleObject, Serialize, Deserialize)]
pub struct HistoryDeleteRowState {
    pub operation_id: u64,
    pub state: HistoryDeleteRowStateKind,
    pub locked: bool,
    pub action: HistoryOperationAction,
    pub delete_files: bool,
    pub error_message: Option<String>,
    /// How a failed archive ended; null for a delete, and while the
    /// archive waits or runs.
    pub archive_outcome: Option<ArchiveHistoryOutcome>,
}

#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
pub struct HistoryDeleteOperation {
    pub id: u64,
    pub state: HistoryDeleteOperationState,
    pub delete_files: bool,
    pub total_targets: u32,
    pub queued_targets: u32,
    pub running_targets: u32,
    pub completed_targets: u32,
    pub failed_targets: u32,
    pub requested_at: DateTime<Utc>,
}

/// What archiving one history entry did. The entry stays either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
pub enum ArchiveHistoryOutcome {
    /// Archived: the folders Weaver manages were removed.
    Archived,
    /// Archived with nothing on disk to remove, or already archived.
    AlreadyGone,
    /// A folder of the job is not one Weaver manages and was left as it is.
    NotManaged,
    /// The job is in the queue or another history operation holds it.
    Busy,
    /// There is no history entry with this id.
    NotFound,
    /// Archiving stopped on an error. Nothing is stamped and a retry is safe.
    Failed,
}

impl From<weaver_server_core::ArchiveHistoryOutcome> for ArchiveHistoryOutcome {
    fn from(outcome: weaver_server_core::ArchiveHistoryOutcome) -> Self {
        use weaver_server_core::ArchiveHistoryOutcome as Core;
        match outcome {
            Core::Archived => Self::Archived,
            Core::AlreadyGone => Self::AlreadyGone,
            Core::NotManaged => Self::NotManaged,
            Core::Busy => Self::Busy,
            Core::NotFound => Self::NotFound,
            Core::Failed => Self::Failed,
        }
    }
}

/// What an archive request answered for one id, before any disk work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum ArchiveHistoryAcceptOutcome {
    /// Queued: the entry is archived in the background.
    Accepted,
    /// There is no history entry and no job with this id.
    NotFound,
    /// Another history operation holds the entry, or the job is in the
    /// queue again.
    Busy,
    /// The job is in the queue and has not finished.
    NotFinished,
    /// The entry is already archived.
    AlreadyArchived,
}

impl From<weaver_server_core::ArchiveHistoryAcceptOutcome> for ArchiveHistoryAcceptOutcome {
    fn from(outcome: weaver_server_core::ArchiveHistoryAcceptOutcome) -> Self {
        use weaver_server_core::ArchiveHistoryAcceptOutcome as Core;
        match outcome {
            Core::Accepted => Self::Accepted,
            Core::NotFound => Self::NotFound,
            Core::Busy => Self::Busy,
            Core::NotFinished => Self::NotFinished,
            Core::AlreadyArchived => Self::AlreadyArchived,
        }
    }
}

/// One id's answer to an archive request.
#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
pub struct ArchiveHistoryAcceptResult {
    pub id: u64,
    pub outcome: ArchiveHistoryAcceptOutcome,
}

/// The answer to an archive request. The accepted ids are archived in the
/// background; each entry then shows `archivedAt` once its files are gone,
/// or a failed `deleteOperation` with `action: ARCHIVE`.
#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
pub struct ArchiveHistoryAcceptance {
    /// The operation holding the accepted ids; null when none was accepted.
    pub operation_id: Option<u64>,
    pub accepted_ids: Vec<u64>,
    pub total_targets: u32,
    /// One result per distinct id, in the order given.
    pub results: Vec<ArchiveHistoryAcceptResult>,
}

impl ArchiveHistoryAcceptance {
    pub fn from_core(acceptance: weaver_server_core::ArchiveHistoryAcceptance) -> Self {
        let results = acceptance
            .results
            .into_iter()
            .map(|(id, outcome)| ArchiveHistoryAcceptResult {
                id,
                outcome: outcome.into(),
            })
            .collect::<Vec<_>>();
        let accepted_ids = results
            .iter()
            .filter(|result| result.outcome == ArchiveHistoryAcceptOutcome::Accepted)
            .map(|result| result.id)
            .collect::<Vec<_>>();
        Self {
            operation_id: acceptance.operation_id,
            total_targets: accepted_ids.len() as u32,
            accepted_ids,
            results,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum HistoryStatusFilter {
    All,
    Success,
    Failure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum HistorySortField {
    CompletedAt,
    Name,
    State,
    Health,
    Size,
    Category,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum HistorySortDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, InputObject)]
pub struct HistoryPageInput {
    pub page_index: u32,
    pub page_size: u32,
    pub search: Option<String>,
    pub status: Option<HistoryStatusFilter>,
    /// Keep only rows whose category is one of these; absent or empty keeps
    /// every row.
    ///
    /// The list unions rather than intersects, so a caller offering categories
    /// as facets widens the result with each one. The empty string selects rows
    /// with no category at all, which is how "uncategorised" is asked for
    /// without a second field.
    pub categories: Option<Vec<String>>,
    /// Keep only rows whose job carries this tag; the empty string keeps rows
    /// whose job carries none.
    pub tag: Option<String>,
    /// Keep only rows of jobs of this class; absent keeps both.
    pub protocol: Option<crate::jobs::types::ProtocolGql>,
    pub sort_field: Option<HistorySortField>,
    pub sort_direction: Option<HistorySortDirection>,
    /// Keep only rows that finished at or after this epoch second.
    pub completed_since_epoch_sec: Option<i64>,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct HistoryPageCounts {
    pub all: u32,
    pub success: u32,
    pub failure: u32,
}

/// How many history rows carry one category.
#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
pub struct HistoryCategoryCount {
    /// The category, or the empty string for rows with none — the same spelling
    /// `HistoryPageInput.categories` takes back.
    pub category: String,
    pub count: u32,
}

/// How many history rows one class of job holds.
#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
pub struct HistoryProtocolCount {
    pub protocol: crate::jobs::types::ProtocolGql,
    pub count: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct HistoryCommandResult {
    pub success: bool,
    pub removed_ids: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, SimpleObject)]
pub struct JobEvent {
    pub kind: EventKindGql,
    pub job_id: u64,
    pub file_id: Option<String>,
    pub message: String,
    pub timestamp: f64,
    /// Pass as `jobEvents(before:)` to read the events older than this one.
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimelineMemberSubject {
    pub set_name: String,
    pub member: String,
    #[serde(default)]
    pub volume_index: Option<usize>,
}

pub fn encode_timeline_member_subject(
    set_name: &str,
    member: &str,
    volume_index: Option<usize>,
) -> Option<String> {
    weaver_json::to_string(&TimelineMemberSubject {
        set_name: set_name.to_string(),
        member: member.to_string(),
        volume_index,
    })
    .ok()
}

pub fn decode_timeline_member_subject(value: Option<&str>) -> Option<TimelineMemberSubject> {
    weaver_json::from_str(value?).ok()
}

pub const DOWNLOAD_FINALIZATION_MARKER: &str = JOB_EVENT_DOWNLOAD_FINALIZATION_MARKER;

pub use weaver_server_core::history::timeline::marks_download_finalization;

// The kinds of event, as the schema names them. Only the schema's own objects
// hold it: the store and the facades use the one it is made from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
#[graphql(
    name = "EventKind",
    remote = "weaver_server_core::history::event_kind::EventKind"
)]
pub enum EventKindGql {
    JobCreated,
    JobPaused,
    JobResumed,
    JobCancelled,
    JobCompleted,
    JobFailed,
    DownloadStarted,
    DownloadFinished,
    DownloadPipelineDrained,
    ServerAttempt,
    ArticleDownloaded,
    ArticleNotFound,
    SegmentDecoded,
    SegmentCommitted,
    FileComplete,
    FileMissing,
    VerificationStarted,
    VerificationComplete,
    JobVerificationStarted,
    JobVerificationComplete,
    RepairStarted,
    RepairComplete,
    RepairFailed,
    ExtractionReady,
    ExtractionMemberStarted,
    ExtractionMemberWaitingStarted,
    ExtractionMemberWaitingFinished,
    ExtractionMemberAppendStarted,
    ExtractionMemberAppendFinished,
    ExtractionMemberFinished,
    ExtractionMemberFailed,
    ExtractionProgress,
    ExtractionComplete,
    ExtractionFailed,
    // An archive given up on as an archive for one of its members.
    ArchiveDemoted,
    // A recovery set the job ended with that bound no file.
    RecoverySetUnused,
    // A file whose CRC32 disagrees with a checksum listing's.
    SfvMismatch,
    // A failed job's delivery that stays in its staging directory.
    StagedDeliveryLeft,
    MoveToCompleteStarted,
    MoveToCompleteFinished,
    // A final move that failed with part of the delivery in its folder.
    MoveToCompleteFailed,
    SegmentRetryScheduled,
    SegmentFailedPermanent,
    GlobalPaused,
    GlobalResumed,
    PhaseProgressUpdated,
    // One post-processing script run on the job, and what a script printed
    // at each severity.
    PostProcessingScript,
    ScriptError,
    ScriptWarning,
    ScriptOutput,
    ScriptDetail,
    ScriptDebug,
}

// A stored job event as the API reports it. A kind the API does not name is
// left out with a warning rather than reported as some other kind.
pub(crate) fn job_event_from_core(event: weaver_server_core::JobEvent) -> Option<JobEvent> {
    let Some(kind) = event.kind.known() else {
        tracing::warn!(
            job_id = event.job_id,
            kind = %event.kind.as_str(),
            "job event of a kind the API does not name left out"
        );
        return None;
    };
    Some(JobEvent {
        kind: kind.into(),
        job_id: event.job_id,
        file_id: event.file_id,
        message: event.message,
        timestamp: event.timestamp as f64,
        cursor: None,
    })
}

// A stored event, with the cursor that pages back from it.
pub fn job_event_from_record(
    record: weaver_server_core::history::timeline::JobEventRecord,
) -> Option<JobEvent> {
    let id = record.id;
    let mut event = job_event_from_core(record.event)?;
    event.cursor = Some(crate::jobs::types::encode_event_cursor(id as i64));
    Some(event)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
pub enum TimelineStage {
    PendingDownload,
    Downloading,
    FinalizingDownload,
    Paused,
    Verifying,
    Repairing,
    Extracting,
    Interrupted,
    FinalMove,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
pub enum TimelineSpanState {
    Running,
    Complete,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
pub enum ExtractionMemberState {
    Running,
    Interrupted,
    Complete,
    AwaitingRepair,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
pub enum ExtractionMemberSpanKind {
    Extracting,
    WaitingForVolume,
    Appending,
}

#[derive(Debug, Clone, Serialize, Deserialize, SimpleObject)]
pub struct JobTimelineSpan {
    pub started_at: f64,
    pub ended_at: Option<f64>,
    pub state: TimelineSpanState,
    pub label: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, SimpleObject)]
pub struct JobTimelineLane {
    pub stage: TimelineStage,
    pub spans: Vec<JobTimelineSpan>,
}

#[derive(Debug, Clone, Serialize, Deserialize, SimpleObject)]
pub struct ExtractionMemberTimelineSpan {
    pub kind: ExtractionMemberSpanKind,
    pub started_at: f64,
    pub ended_at: Option<f64>,
    pub state: TimelineSpanState,
    pub label: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, SimpleObject)]
pub struct ExtractionMemberTimeline {
    pub member: String,
    pub state: ExtractionMemberState,
    pub error: Option<String>,
    pub spans: Vec<ExtractionMemberTimelineSpan>,
}

#[derive(Debug, Clone, Serialize, Deserialize, SimpleObject)]
pub struct ExtractionTimelineGroup {
    pub set_name: String,
    pub members: Vec<ExtractionMemberTimeline>,
}

#[derive(Debug, Clone, Serialize, Deserialize, SimpleObject)]
pub struct JobTimeline {
    pub started_at: f64,
    pub ended_at: Option<f64>,
    pub outcome: JobStatusGql,
    pub lanes: Vec<JobTimelineLane>,
    pub extraction_groups: Vec<ExtractionTimelineGroup>,
}

// The fields of a history item answered from the job's attributes. A list
// read loads a page's attributes only when its items select one of them.
weaver_server_api_core::selected_field::selected_fields! {
    HistoryAttributeField of "HistoryItem" {
        DisplayTitle => "displayTitle",
        OriginalTitle => "originalTitle",
        HasPassword => "hasPassword",
        Attributes => "attributes",
        ClientRequestId => "clientRequestId",
        FullFileNames => "fullFileNames",
        FailedForMemory => "failedForMemory",
    }
}

// What a history item is read for beside its row and attributes.
weaver_server_api_core::selected_field::selected_fields! {
    HistoryItemField of "HistoryItem" {
        DeleteOperation => "deleteOperation",
        DuplicateSummary => "duplicateSummary",
    }
}

pub fn history_delete_row_state_from_core(row: CoreHistoryDeleteRowState) -> HistoryDeleteRowState {
    HistoryDeleteRowState {
        operation_id: row.operation_id,
        state: match row.state {
            AsyncOperationTargetState::Queued => HistoryDeleteRowStateKind::Queued,
            AsyncOperationTargetState::Running => HistoryDeleteRowStateKind::Running,
            AsyncOperationTargetState::Failed => HistoryDeleteRowStateKind::Failed,
            AsyncOperationTargetState::Completed => {
                unreachable!("completed delete rows should not be exposed on history items")
            }
        },
        locked: row.locked,
        action: match row.action {
            weaver_server_core::HistoryOperationAction::Delete => HistoryOperationAction::Delete,
            weaver_server_core::HistoryOperationAction::Archive => HistoryOperationAction::Archive,
        },
        delete_files: row.delete_files,
        error_message: row.error_message,
        archive_outcome: row.archive_outcome.map(Into::into),
    }
}

pub fn history_delete_operation_from_core(
    summary: CoreHistoryDeleteOperationSummary,
) -> HistoryDeleteOperation {
    HistoryDeleteOperation {
        id: summary.id,
        state: history_delete_operation_state_from_core(summary.state),
        delete_files: summary.delete_files,
        total_targets: summary.total_targets,
        queued_targets: summary.queued_targets,
        running_targets: summary.running_targets,
        completed_targets: summary.completed_targets,
        failed_targets: summary.failed_targets,
        requested_at: DateTime::from_timestamp_millis(summary.requested_at_epoch_ms)
            .unwrap_or_else(Utc::now),
    }
}

pub fn history_delete_operation_state_from_core(
    state: AsyncOperationState,
) -> HistoryDeleteOperationState {
    match state {
        AsyncOperationState::Queued => HistoryDeleteOperationState::Queued,
        AsyncOperationState::Running => HistoryDeleteOperationState::Running,
        AsyncOperationState::Completed => HistoryDeleteOperationState::Completed,
        AsyncOperationState::CompletedWithErrors => {
            HistoryDeleteOperationState::CompletedWithErrors
        }
    }
}

#[cfg(test)]
mod tests;
