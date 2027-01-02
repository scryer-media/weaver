// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::SimpleObject;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use weaver_server_api_core::refusal_code::RefusalWord;
use weaver_server_api_core::release_display::release_display_info;
use weaver_server_api_types::system::types::{DownloadBlock, Metrics};
use weaver_server_core::history::attributes::set_apart;
use weaver_server_core::jobs::wait_reason::{WaitCode, WaitReason};
use weaver_server_core::operations::metrics::MetricsSnapshot;

use weaver_server_api_types::jobs::types::{
    AttentionCode, Attribute, DuplicateDecisionInfo, GlobalQueueState, Job, JobOutcome,
    JobOutputSource, PreparedQueueFilter, ProtocolGql, QueueAttention, QueueCategoryCount,
    QueueDeliveryStage, QueueDiskWrite, QueueDownloadState, QueueDownloadWait, QueueEtaBytes,
    QueueEventKind, QueueFilterInput, QueueItem, QueueItemState, QueuePhaseProgress,
    QueuePostState, QueueProtocolCount, QueueStateCount, QueueSummary, QueueWaitReason,
    SemanticDuplicateAdmissionInfo, SubmissionStatus, encode_event_cursor,
    matches_attribute_filter_prepared, matches_item_filter_prepared, ms_to_datetime,
    queue_item_state_from_job_info, split_attributes,
};

/// Give each row of a list its disk write from one read of the disk state,
/// shared by every row. Nothing is read for an empty list.
pub(crate) fn attach_disk_writes(
    state: &weaver_server_core::SharedPipelineState,
    items: &mut [QueueItem],
) {
    if items.is_empty() {
        return;
    }
    let limits = state.disk_limits();
    for item in items {
        item.disk_write = Some(QueueDiskWrite::of(&limits, item.id));
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct QueueSnapshot {
    pub items: Vec<QueueItem>,
    pub summary: QueueSummary,
    pub metrics: Metrics,
    pub global_state: GlobalQueueState,
    pub latest_cursor: String,
    #[serde(with = "weaver_server_core::date_text::stored")]
    pub generated_at: Timestamp,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct QueuePage {
    pub items: Vec<QueueItem>,
    pub total_count: u32,
    pub summary: QueueSummary,
    pub categories: Vec<String>,
    pub category_counts: Vec<QueueCategoryCount>,
    /// Jobs per protocol, counted under every filter but the protocol one.
    pub protocol_counts: Vec<QueueProtocolCount>,
    pub state_counts: Vec<QueueStateCount>,
    /// Bytes still to fetch across queued and downloading jobs.
    pub remaining_bytes: u64,
    /// Size and fetched bytes of the jobs a time-left estimate counts.
    pub eta_total_bytes: u64,
    pub eta_downloaded_bytes: u64,
    /// One entry per page row a time-left estimate counts.
    pub eta_through: Vec<QueueEtaBytes>,
    pub latest_cursor: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct QueueEvent {
    pub cursor: String,
    #[serde(with = "weaver_server_core::date_text::stored")]
    pub occurred_at: Timestamp,
    pub kind: QueueEventKind,
    pub item_id: Option<u64>,
    pub item: Option<QueueItem>,
    pub state: Option<QueueItemState>,
    pub previous_state: Option<QueueItemState>,
    pub attention: Option<QueueAttention>,
    pub global_state: Option<GlobalQueueState>,
}

#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct SubmissionResult {
    pub accepted: bool,
    pub status: SubmissionStatus,
    pub job_id: Option<u64>,
    pub client_request_id: Option<String>,
    pub item: Option<QueueItem>,
    pub duplicate_decision: Option<DuplicateDecisionInfo>,
    pub semantic_duplicate: Option<SemanticDuplicateAdmissionInfo>,
    pub error_code: Option<RefusalWord>,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct QueueCommandResult {
    pub success: bool,
    pub message: Option<String>,
    pub item: Option<QueueItem>,
    pub global_state: Option<GlobalQueueState>,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct StagedNzbSubmissionResult {
    pub staged_upload_id: String,
    pub accepted: bool,
    pub retained: bool,
    pub status: Option<SubmissionStatus>,
    pub item: Option<QueueItem>,
    pub semantic_duplicate: Option<SemanticDuplicateAdmissionInfo>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct SubmitStagedNzbsResult {
    pub accepted_count: u32,
    pub client_request_id: Option<String>,
    pub results: Vec<StagedNzbSubmissionResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PersistedQueueEvent {
    pub occurred_at_ms: i64,
    pub kind: QueueEventKind,
    pub item_id: Option<u64>,
    pub item: Option<QueueItem>,
    pub state: Option<QueueItemState>,
    pub previous_state: Option<QueueItemState>,
    pub attention: Option<QueueAttention>,
    pub global_state: Option<GlobalQueueState>,
}

/// One page of a job's output files, and the totals of all of them.
#[derive(Debug, Clone, SimpleObject)]
#[graphql(complex)]
pub struct JobOutputResult {
    /// The job's folder; for a job sent to an SMB share, its folder there.
    pub output_dir: String,
    /// The bytes of every file, not only of this page.
    pub total_bytes: u64,
    /// How many files there are in all.
    pub total_count: u64,
    /// True when the entry was archived and this is the record kept of its
    /// files.
    pub archived: bool,
    /// True when the files are the ones the job sent to an SMB share; an
    /// archive leaves them there.
    pub on_share: bool,
    /// The `after` that asks for the next page; null on the last page.
    pub next_cursor: Option<String>,
    #[graphql(skip)]
    pub(crate) source: JobOutputSource,
}

pub fn queue_item_from_job(info: &weaver_server_core::JobInfo) -> QueueItem {
    let (client_request_id, attributes) = split_attributes(&info.metadata);
    let state = queue_item_state_from_job_info(info);
    let display = release_display_info(&info.name, &info.metadata);
    queue_item_from_display(
        info,
        client_request_id,
        attributes,
        state,
        display.original_title,
        display.display_title,
    )
}

fn queue_item_from_display(
    info: &weaver_server_core::JobInfo,
    client_request_id: Option<String>,
    attributes: Vec<Attribute>,
    state: QueueItemState,
    original_title: String,
    display_title: String,
) -> QueueItem {
    QueueItem {
        id: info.job_id.0,
        protocol: info.protocol.into(),
        job_hash: info.job_hash.as_ref().map(hex::encode),
        name: info.name.clone(),
        display_title,
        original_title,
        state,
        outcome: JobOutcome::of(&info.status),
        download_state: QueueDownloadState::from(info.download_state),
        post_state: QueuePostState::from(info.post_state),
        delivery_stage: QueueDeliveryStage::of(info, state),
        wait_reason: wait_reason_for(info),
        download_wait_reason: info.download_wait_reason.as_ref().map(ToString::to_string),
        download_wait: info.download_wait_reason.as_ref().map(Into::into),
        download_wait_servers: info
            .download_wait_reason
            .as_ref()
            .map(QueueDownloadWait::refusing_servers)
            .unwrap_or_default(),
        download_wait_detail: info
            .download_wait_reason
            .as_ref()
            .and_then(QueueDownloadWait::detail),
        download_retry_at_epoch_ms: info.download_retry_at_epoch_ms,
        disk_need_bytes: info.disk_need_bytes,
        disk_free_bytes: info.disk_free_bytes,
        error: info.error.clone(),
        progress_percent: normalize_progress_percent(info.progress),
        total_bytes: info.total_bytes,
        downloaded_bytes: info.downloaded_bytes,
        optional_recovery_bytes: info.optional_recovery_bytes,
        optional_recovery_downloaded_bytes: info.optional_recovery_downloaded_bytes,
        remaining_bytes: info.remaining_bytes,
        wanted_bytes: info.wanted_bytes,
        phase_progress: info
            .phase_progress
            .iter()
            .copied()
            .map(QueuePhaseProgress::from)
            .collect(),
        failed_bytes: info.failed_bytes,
        health: info.health,
        file_count: info.total_files,
        remaining_file_count: info.total_files.saturating_sub(info.completed_files),
        remaining_par_count: info.remaining_par_files,
        has_password: info.password.is_some() || info.metadata.iter().any(|(key, _)| {
            key == weaver_server_core::history::attributes::VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY
        }),
        category: info.category.clone(),
        automatic_cross_seed: set_apart(&info.metadata),
        attributes,
        rss_link: weaver_server_core::history::attributes::rss_link_pairs(&info.metadata),
        client_request_id,
        output_dir: info.output_dir.clone(),
        output_share: info.output_share.as_ref().map(Into::into),
        failure: info.failure.as_ref().map(Into::into),
        created_at: ms_to_datetime(info.created_at_epoch_ms as i64),
        attention: attention_for_live_job(info, state),
        duplicate_summary: None,
        disk_write: None,
        torrent_rows: Default::default(),
    }
}

pub fn queue_item_from_submission(
    submitted: &weaver_server_core::ingest::SubmittedJob,
) -> QueueItem {
    let (client_request_id, attributes) = split_attributes(&submitted.summary.metadata);
    let display = release_display_info(&submitted.summary.name, &submitted.summary.metadata);
    QueueItem {
        id: submitted.job_id.0,
        protocol: ProtocolGql::Nzb,
        job_hash: Some(hex::encode(submitted.job_hash)),
        name: submitted.summary.name.clone(),
        display_title: display.display_title,
        original_title: display.original_title,
        state: if submitted.paused {
            QueueItemState::Paused
        } else {
            QueueItemState::Queued
        },
        outcome: None,
        download_state: QueueDownloadState::Queued,
        post_state: QueuePostState::Idle,
        delivery_stage: None,
        wait_reason: None,
        download_wait_reason: None,
        download_wait: None,
        download_wait_servers: Vec::new(),
        download_wait_detail: None,
        download_retry_at_epoch_ms: None,
        disk_need_bytes: None,
        disk_free_bytes: None,
        error: None,
        progress_percent: 0.0,
        total_bytes: submitted.summary.total_bytes,
        downloaded_bytes: 0,
        optional_recovery_bytes: 0,
        optional_recovery_downloaded_bytes: 0,
        remaining_bytes: submitted.summary.wanted_bytes,
        wanted_bytes: submitted.summary.wanted_bytes,
        phase_progress: Vec::new(),
        failed_bytes: 0,
        health: 1000,
        file_count: submitted.summary.file_count,
        remaining_file_count: submitted.summary.file_count,
        remaining_par_count: submitted.summary.remaining_par_count,
        has_password: submitted.summary.password.is_some(),
        category: submitted.summary.category.clone(),
        automatic_cross_seed: false,
        attributes,
        rss_link: weaver_server_core::history::attributes::rss_link_pairs(
            &submitted.summary.metadata,
        ),
        client_request_id,
        output_dir: None,
        output_share: None,
        failure: None,
        created_at: ms_to_datetime(submitted.created_at_epoch_ms as i64),
        attention: None,
        duplicate_summary: None,
        disk_write: None,
        torrent_rows: Default::default(),
    }
}

pub fn matches_queue_filter(item: &QueueItem, filter: Option<&QueueFilterInput>) -> bool {
    let prepared = PreparedQueueFilter::new(filter);
    matches_queue_filter_prepared(item, prepared.as_ref())
}

pub(crate) fn matches_queue_filter_prepared(
    item: &QueueItem,
    filter: Option<&PreparedQueueFilter>,
) -> bool {
    matches_item_filter_prepared(
        item.id,
        item.state,
        item.category.as_ref(),
        &item.attributes,
        filter,
    )
}

pub fn matches_queue_event_filter(event: &QueueEvent, filter: Option<&QueueFilterInput>) -> bool {
    let prepared = PreparedQueueFilter::new(filter);
    matches_queue_event_filter_prepared(event, prepared.as_ref())
}

pub(crate) fn matches_queue_event_filter_prepared(
    event: &QueueEvent,
    filter: Option<&PreparedQueueFilter>,
) -> bool {
    let Some(filter) = filter else {
        return true;
    };

    if let Some(item_ids) = &filter.item_ids {
        let Some(item_id) = event.item_id else {
            return false;
        };
        if !item_ids.contains(&item_id) {
            return false;
        }
    }

    if let Some(states) = &filter.states {
        let Some(state) = event
            .state
            .or_else(|| event.item.as_ref().map(|item| item.state))
        else {
            return false;
        };
        if !states.contains(&state) {
            return false;
        }
    }

    if let Some(category) = &filter.category {
        let Some(item) = &event.item else {
            return false;
        };
        if item.category.as_ref() != Some(category) {
            return false;
        }
    }

    if filter.has_attribute_key.is_some() || filter.attribute_equals.is_some() {
        let Some(item) = &event.item else {
            return false;
        };
        if !matches_attribute_filter_prepared(&item.attributes, filter) {
            return false;
        }
    }

    true
}

pub fn queue_summary(items: &[QueueItem], metrics: &MetricsSnapshot) -> QueueSummary {
    let mut summary = QueueSummary {
        total_items: items.len() as u32,
        queued_items: 0,
        active_items: 0,
        paused_items: 0,
        failed_items: 0,
        total_bytes: items.iter().map(|item| item.total_bytes).sum(),
        downloaded_bytes: items.iter().map(|item| item.downloaded_bytes).sum(),
        current_download_speed: metrics.current_download_speed,
        verifying_items: 0,
        repairing_items: 0,
        extracting_items: 0,
    };

    for item in items {
        summary.count_state(item.state);
    }

    summary
}

pub fn queue_event_from_record(id: i64, record: PersistedQueueEvent) -> QueueEvent {
    QueueEvent {
        cursor: encode_event_cursor(id),
        occurred_at: ms_to_datetime(record.occurred_at_ms),
        kind: record.kind,
        item_id: record.item_id,
        item: record.item,
        state: record.state,
        previous_state: record.previous_state,
        attention: record.attention,
        global_state: record.global_state,
    }
}

fn normalize_progress_percent(progress_ratio: f64) -> f64 {
    (progress_ratio * 100.0).clamp(0.0, 100.0)
}

// What the job waits for: the share it is sent to, else room on a disk, which
// holds it in any phase, else the capacity its post-processing state queues
// it for.
fn wait_reason_for(info: &weaver_server_core::JobInfo) -> Option<QueueWaitReason> {
    if let Some(wait) = info.send_wait {
        return Some(wait.into());
    }
    match info
        .download_wait_reason
        .as_ref()
        .and_then(WaitReason::code)
    {
        Some(WaitCode::DiskSpace) => return Some(QueueWaitReason::DiskSpace),
        Some(WaitCode::DiskTooSmall) => return Some(QueueWaitReason::DiskTooSmall),
        None
        | Some(
            WaitCode::Restoring
            | WaitCode::Propagation
            | WaitCode::NzbSlot
            | WaitCode::BytePressure
            | WaitCode::NoServer
            | WaitCode::Checkpoint
            | WaitCode::ConnectionsPosting
            | WaitCode::ConnectionCapacity
            | WaitCode::ServerQuota
            | WaitCode::NoEligibleServer
            | WaitCode::RouteFull
            | WaitCode::LaneReplaced
            | WaitCode::Connecting
            | WaitCode::Transport
            | WaitCode::LoginBlocked
            | WaitCode::DiskFull
            | WaitCode::GoalMet
            | WaitCode::Held(_)
            | WaitCode::FetchTrackers
            | WaitCode::FetchDiscovery
            | WaitCode::FetchWaiting
            | WaitCode::ListersUnknown
            | WaitCode::CopyFailed
            | WaitCode::LinkedFiles
            | WaitCode::ListedFiles
            | WaitCode::FolderChanged,
        ) => {}
    }
    match info.post_state {
        weaver_server_core::PostState::QueuedRepair => Some(QueueWaitReason::RepairCapacity),
        weaver_server_core::PostState::QueuedExtract => Some(QueueWaitReason::ExtractionCapacity),
        weaver_server_core::PostState::QueuedPostProcessing => {
            Some(QueueWaitReason::PostProcessingCapacity)
        }
        weaver_server_core::PostState::AwaitingQueueScripts
        | weaver_server_core::PostState::Idle
        | weaver_server_core::PostState::Repairing
        | weaver_server_core::PostState::Extracting
        | weaver_server_core::PostState::WaitingForVolumes
        | weaver_server_core::PostState::AwaitingRepair
        | weaver_server_core::PostState::Verifying
        | weaver_server_core::PostState::Finalizing
        | weaver_server_core::PostState::PostProcessing
        | weaver_server_core::PostState::Sending
        | weaver_server_core::PostState::Completed
        | weaver_server_core::PostState::Failed => None,
    }
}

fn attention_for_live_job(
    info: &weaver_server_core::JobInfo,
    state: QueueItemState,
) -> Option<QueueAttention> {
    if let Some(error) = &info.error {
        return Some(QueueAttention {
            code: match state {
                QueueItemState::Failed => AttentionCode::JobFailed,
                QueueItemState::AwaitingQueueScripts
                | QueueItemState::Queued
                | QueueItemState::Downloading
                | QueueItemState::FetchingRepairData
                | QueueItemState::FinalizingDownload
                | QueueItemState::Checking
                | QueueItemState::Verifying
                | QueueItemState::Repairing
                | QueueItemState::Extracting
                | QueueItemState::Finalizing
                | QueueItemState::PostProcessing
                | QueueItemState::Completed
                | QueueItemState::Paused
                | QueueItemState::FetchingMetadata
                | QueueItemState::CheckingFiles
                | QueueItemState::Seeding
                | QueueItemState::Stalled => AttentionCode::Attention,
            },
            message: error.clone(),
            lost_bytes: None,
        });
    }

    match info.post_state {
        weaver_server_core::PostState::WaitingForVolumes => {
            return Some(QueueAttention {
                code: AttentionCode::WaitingForVolumes,
                message: "Waiting for additional archive volumes before extraction can continue"
                    .to_string(),
                lost_bytes: None,
            });
        }
        weaver_server_core::PostState::AwaitingRepair => {
            return Some(QueueAttention {
                code: AttentionCode::AwaitingRepair,
                message: "Waiting for verification or repair before extraction can resume"
                    .to_string(),
                lost_bytes: None,
            });
        }
        weaver_server_core::PostState::AwaitingQueueScripts
        | weaver_server_core::PostState::Idle
        | weaver_server_core::PostState::QueuedRepair
        | weaver_server_core::PostState::Repairing
        | weaver_server_core::PostState::QueuedExtract
        | weaver_server_core::PostState::Extracting
        | weaver_server_core::PostState::Verifying
        | weaver_server_core::PostState::Finalizing
        | weaver_server_core::PostState::QueuedPostProcessing
        | weaver_server_core::PostState::PostProcessing
        | weaver_server_core::PostState::Sending
        | weaver_server_core::PostState::Completed
        | weaver_server_core::PostState::Failed => {}
    }

    // A loss recovery may still cover is no reason to act: only one past it,
    // or one the feed gave the post up over, is.
    let past_recovery = info
        .critical_health
        .is_some_and(|critical| info.health < critical);
    if (past_recovery || info.feed_stop.is_some()) && state != QueueItemState::Completed {
        return Some(QueueAttention {
            code: AttentionCode::UnhealthyArticles,
            message: format!(
                "{} bytes are currently missing or unhealthy for this item",
                info.failed_bytes
            ),
            lost_bytes: Some(info.failed_bytes),
        });
    }

    None
}

#[derive(Debug, Clone, SimpleObject)]
pub struct JobsSnapshot {
    pub jobs: Vec<Job>,
    pub metrics: Metrics,
    pub is_paused: bool,
    pub download_block: DownloadBlock,
}

#[cfg(test)]
mod tests;
