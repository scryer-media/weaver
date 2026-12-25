// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{BTreeMap, BTreeSet, HashSet};
use weaver_server_core::jobs::duplicate_persistence::JobsDuplicatePersistenceAdmitDuplicateSubmissionQueries;

use async_graphql::{Enum, InputObject, SimpleObject, Upload};
use base64::Engine;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use weaver_server_core::history::attributes::set_apart;
use weaver_server_core::jobs::duplicate::DuplicateJobSnapshot;
use weaver_server_core::jobs::handle::{DownloadBlockState, HoldOrigin, HoldOwner, HoldSet};
use weaver_server_core::jobs::{
    DuplicateAction, DuplicateDecision, DuplicateJobLifecycle, DuplicateJobSummary, DuplicateMatch,
    DuplicateMode, FingerprintKind, JobId, SemanticAdmission, SemanticCandidateSnapshot,
    SemanticCandidateState, SemanticPromotionState, SemanticTerminalCause,
};
use weaver_server_core::operations::metrics::MetricsSnapshot;
use weaver_server_core::{is_public_history_attribute_key, split_history_metadata};

use super::release_display::release_display_info;
use crate::refusal_code::{RefusalCode, RefusalWord};
use crate::system::types::{DownloadBlock, Metrics};
use weaver_server_core::jobs::wait_reason::{WaitCode, WaitReason};

pub use weaver_server_core::CLIENT_REQUEST_ID_ATTRIBUTE_KEY;

// The core loader deliberately caps a single database request at 256
// identities. API result sets are not universally capped, so callers must
// merge bounded batches before projecting duplicate data onto items.
pub(crate) const DUPLICATE_SUMMARY_BATCH_SIZE: usize = 256;

pub(crate) fn load_duplicate_summaries_chunked(
    db: &weaver_server_core::Database,
    job_ids: impl IntoIterator<Item = JobId>,
) -> Result<BTreeMap<JobId, DuplicateJobSummary>, weaver_server_core::StateError> {
    let job_ids = job_ids
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut summaries = BTreeMap::new();
    for batch in job_ids.chunks(DUPLICATE_SUMMARY_BATCH_SIZE) {
        summaries.extend(db.duplicate_summaries(batch)?);
    }
    Ok(summaries)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct Attribute {
    pub key: String,
    pub value: String,
}

/// Put in a request's data to leave every job's RSS link and id out of
/// its answer whatever the caller's scope: a diagnostics bundle is read by
/// people other than the admin who made it.
pub struct HideRssLinks;

// A job's RSS link and id as this request's caller is shown them: opened
// for an admin, nothing for anyone else. `link` is the job's stored pairs
// (`rss_link_pairs`); the core owner decides.
pub(crate) fn rss_link_for_caller(
    ctx: &async_graphql::Context<'_>,
    link: &[(String, String)],
) -> Vec<(String, String)> {
    if link.is_empty() || ctx.data_opt::<HideRssLinks>().is_some() {
        return Vec::new();
    }
    match (
        ctx.data_opt::<weaver_server_core::Database>(),
        ctx.data_opt::<weaver_server_core::auth::CallerScope>(),
    ) {
        (Some(db), Some(scope)) => db.rss_link_attributes(link, *scope),
        _ => Vec::new(),
    }
}

// A job's public attributes, then its RSS link and id as this request's
// caller is shown them.
pub(crate) fn attributes_for_caller(
    ctx: &async_graphql::Context<'_>,
    attributes: &[Attribute],
    link: &[(String, String)],
) -> Vec<Attribute> {
    let mut shown = attributes.to_vec();
    shown.extend(
        rss_link_for_caller(ctx, link)
            .into_iter()
            .map(|(key, value)| Attribute { key, value }),
    );
    shown
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, InputObject)]
pub struct AttributeInput {
    pub key: String,
    pub value: String,
}

/// Public queue states collapse the internal `Checking` phase into
/// `Verifying` so clients see one post-download verification step before
/// extraction begins.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, Enum)]
pub enum QueueItemState {
    AwaitingQueueScripts,
    Queued,
    Downloading,
    FetchingRepairData,
    FinalizingDownload,
    Checking,
    Verifying,
    Repairing,
    Extracting,
    Finalizing,
    PostProcessing,
    Completed,
    Failed,
    Paused,
    FetchingMetadata,
    CheckingFiles,
    Seeding,
    Stalled,
}

impl From<&weaver_server_core::JobStatus> for QueueItemState {
    fn from(value: &weaver_server_core::JobStatus) -> Self {
        match value {
            weaver_server_core::JobStatus::AwaitingQueueScripts => Self::AwaitingQueueScripts,
            weaver_server_core::JobStatus::Queued
            | weaver_server_core::JobStatus::QueuedRepair
            | weaver_server_core::JobStatus::QueuedExtract
            | weaver_server_core::JobStatus::QueuedPostProcessing => Self::Queued,
            weaver_server_core::JobStatus::Downloading => Self::Downloading,
            weaver_server_core::JobStatus::Checking => Self::Verifying,
            weaver_server_core::JobStatus::Verifying => Self::Verifying,
            weaver_server_core::JobStatus::Repairing => Self::Repairing,
            weaver_server_core::JobStatus::Extracting => Self::Extracting,
            weaver_server_core::JobStatus::Moving | weaver_server_core::JobStatus::Sending => {
                Self::Finalizing
            }
            weaver_server_core::JobStatus::PostProcessing => Self::PostProcessing,
            weaver_server_core::JobStatus::Complete => Self::Completed,
            // Clients see a partial delivery as failed until they model it.
            weaver_server_core::JobStatus::Partial
            | weaver_server_core::JobStatus::Failed { .. } => Self::Failed,
            weaver_server_core::JobStatus::Paused => Self::Paused,
            weaver_server_core::JobStatus::FetchingMetadata => Self::FetchingMetadata,
            weaver_server_core::JobStatus::CheckingFiles => Self::CheckingFiles,
            weaver_server_core::JobStatus::Seeding => Self::Seeding,
            weaver_server_core::JobStatus::Stalled => Self::Stalled,
        }
    }
}

/// How a finished job ended. `state` and `status` show a job that delivered
/// in part as failed, for the clients that do not model it; a client that
/// does selects `outcome`, where it is `PARTIAL`. Null while the job has not
/// ended.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum JobOutcome {
    Complete,
    Partial,
    Failed,
}

impl JobOutcome {
    pub fn of(status: &weaver_server_core::JobStatus) -> Option<Self> {
        match status {
            weaver_server_core::JobStatus::Complete => Some(Self::Complete),
            weaver_server_core::JobStatus::Partial => Some(Self::Partial),
            weaver_server_core::JobStatus::Failed { .. } => Some(Self::Failed),
            _ => None,
        }
    }

    // The outcome of a history row that records `status`, read as its `state`
    // is but for a partial delivery.
    pub(crate) fn of_history(status: weaver_server_core::jobs::model::HistoryStatus) -> Self {
        use weaver_server_core::jobs::model::HistoryStatus;
        match status {
            HistoryStatus::Complete => Self::Complete,
            HistoryStatus::Partial => Self::Partial,
            HistoryStatus::Failed | HistoryStatus::Cancelled => Self::Failed,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum QueueDownloadState {
    Queued,
    Downloading,
    Checking,
    Complete,
    Failed,
}

impl From<weaver_server_core::DownloadState> for QueueDownloadState {
    fn from(value: weaver_server_core::DownloadState) -> Self {
        match value {
            weaver_server_core::DownloadState::Queued => Self::Queued,
            weaver_server_core::DownloadState::Downloading => Self::Downloading,
            weaver_server_core::DownloadState::Checking => Self::Checking,
            weaver_server_core::DownloadState::Complete => Self::Complete,
            weaver_server_core::DownloadState::Failed => Self::Failed,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum QueuePostState {
    AwaitingQueueScripts,
    Idle,
    QueuedRepair,
    Repairing,
    QueuedExtract,
    Extracting,
    WaitingForVolumes,
    AwaitingRepair,
    Verifying,
    Finalizing,
    QueuedPostProcessing,
    PostProcessing,
    Completed,
    Failed,
}

impl From<weaver_server_core::PostState> for QueuePostState {
    fn from(value: weaver_server_core::PostState) -> Self {
        match value {
            weaver_server_core::PostState::AwaitingQueueScripts => Self::AwaitingQueueScripts,
            weaver_server_core::PostState::Idle => Self::Idle,
            weaver_server_core::PostState::QueuedRepair => Self::QueuedRepair,
            weaver_server_core::PostState::Repairing => Self::Repairing,
            weaver_server_core::PostState::QueuedExtract => Self::QueuedExtract,
            weaver_server_core::PostState::Extracting => Self::Extracting,
            weaver_server_core::PostState::WaitingForVolumes => Self::WaitingForVolumes,
            weaver_server_core::PostState::AwaitingRepair => Self::AwaitingRepair,
            weaver_server_core::PostState::Verifying => Self::Verifying,
            weaver_server_core::PostState::Finalizing | weaver_server_core::PostState::Sending => {
                Self::Finalizing
            }
            weaver_server_core::PostState::QueuedPostProcessing => Self::QueuedPostProcessing,
            weaver_server_core::PostState::PostProcessing => Self::PostProcessing,
            weaver_server_core::PostState::Completed => Self::Completed,
            weaver_server_core::PostState::Failed => Self::Failed,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum QueueWaitReason {
    RepairCapacity,
    ExtractionCapacity,
    PostProcessingCapacity,
    // The job waits for room on a disk, in whatever phase it is in.
    DiskSpace,
    // The job has more to fetch than its disk holds above the reserve even
    // empty: it never starts there, and never fails for it.
    DiskTooSmall,
    // The SMB share the job is being sent to does not answer, or its route
    // is down.
    ShareUnreachable,
    // The share, or the account's quota on it, has no room for the job.
    ShareFull,
    // Something else on the server holds a file the send needs.
    ShareBusy,
}

impl From<weaver_server_core::jobs::share_send::SendWait> for QueueWaitReason {
    fn from(wait: weaver_server_core::jobs::share_send::SendWait) -> Self {
        use weaver_server_core::jobs::share_send::SendWait;
        match wait {
            SendWait::ShareUnreachable | SendWait::RouteDown => Self::ShareUnreachable,
            SendWait::ShareFull | SendWait::QuotaFull => Self::ShareFull,
            SendWait::ShareBusy => Self::ShareBusy,
        }
    }
}

/// Which part of its delivery a finished job is in.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum QueueDeliveryStage {
    /// Its files are moved to the complete folder.
    Moving,
    /// Its files are sent to an SMB share, or wait for the share.
    Sending,
}

impl QueueDeliveryStage {
    // The stage of a row that reads as `state`: only `FINALIZING` is a
    // delivery, and a send alone is told apart from it.
    fn of(info: &weaver_server_core::JobInfo, state: QueueItemState) -> Option<Self> {
        if state != QueueItemState::Finalizing {
            return None;
        }
        let sending = info.post_state == weaver_server_core::PostState::Sending
            || info.status == weaver_server_core::JobStatus::Sending;
        Some(if sending { Self::Sending } else { Self::Moving })
    }
}

/// Where on an SMB share a job's files were sent.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
#[graphql(name = "OutputShare")]
pub struct OutputShareGql {
    pub share_id: u32,
    pub host: String,
    /// The name of the share on the server.
    pub share: String,
    /// The job's folder on the share, "/"-separated.
    pub path: String,
    /// The server's port. Null for a job that was sent before Weaver kept it.
    #[serde(default)]
    pub port: Option<u16>,
}

impl From<&weaver_server_core::jobs::share_send::OutputShare> for OutputShareGql {
    fn from(output: &weaver_server_core::jobs::share_send::OutputShare) -> Self {
        Self {
            share_id: output.share_id,
            host: output.host.clone(),
            share: output.share.clone(),
            path: output.path.clone(),
            port: output.port,
        }
    }
}

// Why an item asks for attention.
crate::wire_word::wire_words! {
    AttentionCode {
        JobFailed => "JOB_FAILED",
        Attention => "ATTENTION",
        WaitingForVolumes => "WAITING_FOR_VOLUMES",
        AwaitingRepair => "AWAITING_REPAIR",
        UnhealthyArticles => "UNHEALTHY_ARTICLES",
        Cancelled => "CANCELLED",
    }
}

/// Why a job's files could not be sent to its SMB share.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, Enum)]
#[graphql(name = "ShareSendFailureCode")]
pub enum ShareSendFailureCodeGql {
    /// The user name or password was refused, or none is saved.
    SignInRefused,
    /// The server accepted the account, or does not say, and refused the session.
    SessionRefused,
    AccessDenied,
    /// Encryption is required and the server does not offer it.
    EncryptionUnavailable,
    /// The server requires encryption, which a session without an account cannot
    /// have.
    EncryptionRequired,
    /// The server has no share of that name.
    ShareNotFound,
    /// The share was deleted, or the job's category no longer names it.
    ShareGone,
    /// The share cannot hold the name.
    NameInvalid,
    /// A reply failed its integrity check.
    Tampered,
    /// The file on the share differs from the job's.
    VerifyFailed,
    /// A file of the job could not be read on this machine.
    LocalRead,
    /// The server answered with a status that has no meaning here.
    UnexpectedStatus,
    /// The server sent a reply that cannot be read.
    MalformedReply,
    /// A folder or file is missing on the share.
    MissingOnShare,
    /// Another file on the share has the name.
    AlreadyExists,
    /// A file on the share is where a folder goes.
    NotADirectory,
    /// A folder on the share is where a file goes.
    IsADirectory,
    /// A folder on the share is not empty.
    DirectoryNotEmpty,
    /// The server does not support hard links.
    LinksUnsupported,
    /// The server does not support copying on the server.
    CopyUnsupported,
    /// The two paths are on different volumes.
    DifferentShare,
    /// The file is over the size the server takes.
    TooLarge,
    /// The upload cannot be resumed.
    ResumeRefused,
    /// The saved checkpoint cannot be read.
    CheckpointUnreadable,
    /// A link on the share is where a file goes.
    IsALink,
    /// The server wrote less than it was sent.
    ShortWrite,
    /// The server does not support flushing a file.
    FlushUnsupported,
    /// The share does not support sparse files.
    SparseUnsupported,
    /// The server does not support reserving room for a file.
    ReserveUnsupported,
}

impl From<weaver_server_core::jobs::share_send::ShareSendFailureCode> for ShareSendFailureCodeGql {
    fn from(code: weaver_server_core::jobs::share_send::ShareSendFailureCode) -> Self {
        use weaver_server_core::jobs::share_send::ShareSendFailureCode as Code;
        match code {
            Code::SignInRefused => Self::SignInRefused,
            Code::SessionRefused => Self::SessionRefused,
            Code::AccessDenied => Self::AccessDenied,
            Code::EncryptionUnavailable => Self::EncryptionUnavailable,
            Code::EncryptionRequired => Self::EncryptionRequired,
            Code::ShareNotFound => Self::ShareNotFound,
            Code::ShareGone => Self::ShareGone,
            Code::NameInvalid => Self::NameInvalid,
            Code::Tampered => Self::Tampered,
            Code::VerifyFailed => Self::VerifyFailed,
            Code::LocalRead => Self::LocalRead,
            Code::UnexpectedStatus => Self::UnexpectedStatus,
            Code::MalformedReply => Self::MalformedReply,
            Code::MissingOnShare => Self::MissingOnShare,
            Code::AlreadyExists => Self::AlreadyExists,
            Code::NotADirectory => Self::NotADirectory,
            Code::IsADirectory => Self::IsADirectory,
            Code::DirectoryNotEmpty => Self::DirectoryNotEmpty,
            Code::LinksUnsupported => Self::LinksUnsupported,
            Code::CopyUnsupported => Self::CopyUnsupported,
            Code::DifferentShare => Self::DifferentShare,
            Code::TooLarge => Self::TooLarge,
            Code::ResumeRefused => Self::ResumeRefused,
            Code::CheckpointUnreadable => Self::CheckpointUnreadable,
            Code::IsALink => Self::IsALink,
            Code::ShortWrite => Self::ShortWrite,
            Code::FlushUnsupported => Self::FlushUnsupported,
            Code::SparseUnsupported => Self::SparseUnsupported,
            Code::ReserveUnsupported => Self::ReserveUnsupported,
        }
    }
}

/// Why a job's send to its SMB share failed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
#[graphql(name = "ShareSendFailure")]
pub struct ShareSendFailureGql {
    pub code: ShareSendFailureCodeGql,
    /// The file or folder it was about; null for a cause that is about none.
    /// Relative to the share for an answer of the server's, and to the job's
    /// folder for NAME_INVALID, VERIFY_FAILED and LOCAL_READ.
    pub file: Option<String>,
}

impl From<&weaver_server_core::jobs::share_send::ShareSendFailure> for ShareSendFailureGql {
    fn from(failure: &weaver_server_core::jobs::share_send::ShareSendFailure) -> Self {
        Self {
            code: failure.code.into(),
            file: failure.file.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct QueueAttention {
    pub code: AttentionCode,
    pub message: String,
    /// The bytes lost, for `UNHEALTHY_ARTICLES`; null for any other code.
    #[serde(default)]
    pub lost_bytes: Option<u64>,
}

/// Kind of manual queue move. Offset carries its distance in the mutation's
/// `offset` argument.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum QueueMoveKind {
    Top,
    Bottom,
    Offset,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, Enum)]
pub enum QueuePhase {
    Downloading,
    Repairing,
    Extracting,
    Moving,
    Sending,
}

impl From<weaver_server_core::JobPhase> for QueuePhase {
    fn from(value: weaver_server_core::JobPhase) -> Self {
        match value {
            weaver_server_core::JobPhase::Downloading => Self::Downloading,
            weaver_server_core::JobPhase::Repairing => Self::Repairing,
            weaver_server_core::JobPhase::Extracting => Self::Extracting,
            weaver_server_core::JobPhase::Moving => Self::Moving,
            weaver_server_core::JobPhase::Sending => Self::Sending,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct QueuePhaseProgress {
    pub phase: QueuePhase,
    pub completed_bytes: f64,
    pub total_bytes: f64,
    pub progress_percent: f64,
    pub rate_bps: Option<f64>,
    pub estimated_remaining_ms: Option<f64>,
    pub started_at_epoch_ms: f64,
    pub updated_at_epoch_ms: f64,
}

impl From<weaver_server_core::JobPhaseProgress> for QueuePhaseProgress {
    fn from(value: weaver_server_core::JobPhaseProgress) -> Self {
        Self {
            phase: QueuePhase::from(value.phase),
            completed_bytes: value.completed_bytes as f64,
            total_bytes: value.total_bytes as f64,
            progress_percent: value.progress_percent,
            rate_bps: value.rate_bps.map(|rate| rate as f64),
            estimated_remaining_ms: value.estimated_remaining_ms.map(|value| value as f64),
            started_at_epoch_ms: value.started_at_epoch_ms,
            updated_at_epoch_ms: value.updated_at_epoch_ms,
        }
    }
}

// How a job's content is fetched.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, Enum)]
#[graphql(name = "Protocol")]
pub enum ProtocolGql {
    #[default]
    Nzb,
    Torrent,
}

impl From<weaver_server_core::Protocol> for ProtocolGql {
    fn from(value: weaver_server_core::Protocol) -> Self {
        match value {
            weaver_server_core::Protocol::Nzb => Self::Nzb,
            weaver_server_core::Protocol::Torrent => Self::Torrent,
        }
    }
}

impl From<ProtocolGql> for weaver_server_core::Protocol {
    fn from(value: ProtocolGql) -> Self {
        match value {
            ProtocolGql::Nzb => Self::Nzb,
            ProtocolGql::Torrent => Self::Torrent,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
#[graphql(complex)]
pub struct QueueItem {
    pub id: u64,
    #[serde(default)]
    pub protocol: ProtocolGql,
    pub job_hash: Option<String>,
    pub name: String,
    pub display_title: String,
    pub original_title: String,
    pub state: QueueItemState,
    /// How the job ended, a partial delivery as its own value; null while
    /// it has not ended.
    #[serde(default)]
    pub outcome: Option<JobOutcome>,
    #[serde(default = "default_queue_download_state")]
    pub download_state: QueueDownloadState,
    #[serde(default = "default_queue_post_state")]
    pub post_state: QueuePostState,
    /// Whether a `FINALIZING` job is moved to the complete folder or sent to
    /// an SMB share, `SENDING` too while the share keeps it waiting
    /// (`waitReason`); null in every other state.
    #[serde(default)]
    pub delivery_stage: Option<QueueDeliveryStage>,
    pub wait_reason: Option<QueueWaitReason>,
    pub download_wait_reason: Option<String>,
    pub download_retry_at_epoch_ms: Option<f64>,
    /// While the job waits to start for its disk (`DISK_SPACE` or
    /// `DISK_TOO_SMALL`): the bytes it still has to fetch.
    #[serde(default)]
    pub disk_need_bytes: Option<u64>,
    /// With `DISK_SPACE`, the room its disk leaves for them, null without
    /// a fresh reading; with `DISK_TOO_SMALL`, the most the disk ever holds
    /// above its reserve.
    #[serde(default)]
    pub disk_free_bytes: Option<u64>,
    pub error: Option<String>,
    pub progress_percent: f64,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub optional_recovery_bytes: u64,
    pub optional_recovery_downloaded_bytes: u64,
    /// Declared bytes still to come: every article neither in hand nor lost,
    /// less the recovery held back until a loss asks for it. Reaches 0 when
    /// the download has brought everything it wants.
    #[serde(default)]
    pub remaining_bytes: u64,
    /// Declared bytes the download is out to bring: the post less the
    /// recovery still held back. `progressPercent` is this less
    /// `remainingBytes`, over this.
    #[serde(default)]
    pub wanted_bytes: u64,
    #[serde(default)]
    pub phase_progress: Vec<QueuePhaseProgress>,
    pub failed_bytes: u64,
    pub health: u32,
    /// Total files in the NZB (all roles); 0 when unknown (legacy snapshots).
    #[serde(default)]
    pub file_count: u32,
    /// Files not yet fully downloaded.
    #[serde(default)]
    pub remaining_file_count: u32,
    /// PAR2 recovery volumes not yet fetched.
    #[serde(default)]
    pub remaining_par_count: u32,
    pub has_password: bool,
    /// The category it is stored in, which filters and counts go by.
    /// GraphQL answers it as `storedCategory`, and `category` as another
    /// download client is told it.
    #[graphql(skip)]
    pub category: Option<String>,
    /// Whether Weaver made it on its own from the files of another torrent.
    #[serde(default)]
    pub automatic_cross_seed: bool,
    /// The job's public attributes. GraphQL answers them through the
    /// `attributes` resolver, which adds the RSS link for an admin.
    #[graphql(skip)]
    pub attributes: Vec<Attribute>,
    /// The job's RSS link and id as stored, for `rss_link_for_caller`
    /// alone: never answered or serialised as they are.
    #[graphql(skip)]
    #[serde(skip)]
    pub rss_link: Vec<(String, String)>,
    pub client_request_id: Option<String>,
    pub output_dir: Option<String>,
    /// Where on an SMB share the job's files are being sent; null until the
    /// send has made its folder there.
    #[serde(default)]
    pub output_share: Option<OutputShareGql>,
    /// Why the job's files could not be sent to its SMB share; null while
    /// they have not failed to be.
    #[serde(default)]
    pub failure: Option<ShareSendFailureGql>,
    pub created_at: DateTime<Utc>,
    pub attention: Option<QueueAttention>,
    /// Compact durable duplicate state loaded with queue lists. It omits source
    /// NZB material and credentials, which remain unavailable to GraphQL.
    #[serde(default)]
    pub duplicate_summary: Option<DuplicateSummaryInfo>,
    /// The job's write to disk as a list read it, from the one read of the
    /// disk state the list made for all its rows; None when no list did,
    /// and `disk_write` then reads it for this row alone.
    #[graphql(skip)]
    #[serde(skip)]
    pub disk_write: Option<Option<QueueDiskWrite>>,
    /// The published torrent rows the list this item came in shares, read
    /// once for the list when a row's `torrent` is asked for; none when no
    /// list shared them, and `torrent` then reads this row's alone.
    #[graphql(skip)]
    #[serde(skip)]
    pub torrent_rows: crate::torrents::QueueTorrentRows,
}

/// A job's write to its destination disk, while the disk is slow or the
/// job has nothing left to fetch and bytes still waiting in memory to be
/// written. The disk's figures are on `downloadBlock.diskVolumes`, under the
/// same label, so a figure change moves no queue row.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct QueueDiskWrite {
    /// The disk, by the label `downloadBlock.diskVolumes` gives it.
    pub volume: String,
    /// Whether the disk cannot keep up: downloads keep waiting on it.
    pub slow: bool,
    /// Whether the job has nothing left to fetch and bytes still waiting in
    /// memory for the disk.
    pub draining: bool,
}

impl QueueDiskWrite {
    fn of(
        limits: &weaver_server_core::pipeline::disk_vote::DiskLimits,
        job_id: u64,
    ) -> Option<Self> {
        limits.job(JobId(job_id)).map(|write| Self {
            volume: write.volume,
            slow: write.slow,
            draining: write.draining,
        })
    }
}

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

/// The category a job is reported in to an app that watches one, for one
/// stored in `category`: apart from it when Weaver made it on its own from
/// another torrent's files.
pub(crate) fn reported_category(category: Option<&str>, automatic: bool) -> Option<String> {
    use weaver_server_core::torrents::model::{CrossSeed, reported_category};
    let placed = automatic.then_some(&CrossSeed::SET_APART);
    reported_category(category.map(Into::into), placed).map(Into::into)
}

#[async_graphql::ComplexObject]
impl QueueItem {
    /// The job's torrent as the torrent list's rows show it; null for an
    /// NZB job, for a torrent whose row is not yet published, and while the
    /// torrent client is not running. Its
    /// files, trackers, peer connections and unpacked files are read on
    /// `torrent(id)`, and asking for them here is refused.
    async fn torrent(
        &self,
        ctx: &async_graphql::Context<'_>,
    ) -> async_graphql::Result<Option<crate::torrents::types::TorrentGql>> {
        if self.protocol != ProtocolGql::Torrent {
            return Ok(None);
        }
        crate::torrents::queue_torrent(ctx, &self.torrent_rows, self.id)
    }
    /// The job's attributes. An RSS job's item link and id are among them
    /// for an admin only.
    async fn attributes(&self, ctx: &async_graphql::Context<'_>) -> Vec<Attribute> {
        attributes_for_caller(ctx, &self.attributes, &self.rss_link)
    }

    /// The category it is reported in to an app that watches one: the one
    /// it is stored in, and for an automatic cross-seed that one with
    /// `.cross-seed` after it, or `cross-seed` alone when it is in none. One
    /// stored in a category that is or ends so already is reported in that.
    async fn category(&self) -> Option<String> {
        reported_category(self.category.as_deref(), self.automatic_cross_seed)
    }

    /// The category it is stored in, which filters, counts and changes of
    /// category go by.
    async fn stored_category(&self) -> Option<&str> {
        self.category.as_deref()
    }

    /// The job's tags, in tag order.
    async fn tags(&self, ctx: &async_graphql::Context<'_>) -> async_graphql::Result<Vec<String>> {
        crate::tags::tags_of(ctx, self.id).await
    }

    /// The job's write to its destination disk while the disk is slow,
    /// or while the job has nothing left to fetch and bytes still waiting
    /// to be written; null otherwise. A list reads the disk state once for
    /// all its rows.
    async fn disk_write(
        &self,
        ctx: &async_graphql::Context<'_>,
    ) -> async_graphql::Result<Option<QueueDiskWrite>> {
        if let Some(attached) = &self.disk_write {
            return Ok(attached.clone());
        }
        let state = ctx.data::<weaver_server_core::SharedPipelineState>()?;
        Ok(QueueDiskWrite::of(&state.disk_limits(), self.id))
    }
}

fn default_queue_download_state() -> QueueDownloadState {
    QueueDownloadState::Downloading
}

fn default_queue_post_state() -> QueuePostState {
    QueuePostState::Idle
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct QueueSummary {
    pub total_items: u32,
    pub queued_items: u32,
    pub active_items: u32,
    pub paused_items: u32,
    pub failed_items: u32,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub current_download_speed: u64,
    pub verifying_items: u32,
    pub repairing_items: u32,
    pub extracting_items: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
#[graphql(complex)]
pub struct GlobalQueueState {
    pub is_paused: bool,
    /// The classes of job the operator's or the schedule's pause of the
    /// whole class holds.
    #[serde(default)]
    pub paused_classes: Vec<ProtocolGql>,
    pub speed_limit_bytes_per_sec: Option<u64>,
    pub download_block: DownloadBlock,
}

#[async_graphql::ComplexObject]
impl GlobalQueueState {
    /// When a timed pause resumes downloads on its own, in epoch milliseconds.
    /// Null when no resume is scheduled.
    async fn resume_at_epoch_ms(&self, ctx: &async_graphql::Context<'_>) -> Option<u64> {
        let coordinator = ctx.data_opt::<crate::ScheduledResumeCoordinator>()?;
        match coordinator.resume_at().await {
            0 => None,
            secs => Some(secs.saturating_mul(1000)),
        }
    }

    /// The paused classes whose pause lifts by itself, and when.
    async fn class_resumes(&self, ctx: &async_graphql::Context<'_>) -> Vec<ClassResume> {
        let Some(coordinator) = ctx.data_opt::<crate::ScheduledResumeCoordinator>() else {
            return Vec::new();
        };
        let mut resumes = Vec::new();
        for class in weaver_server_core::jobs::HeldClass::all() {
            let secs = coordinator.class_resume_at(class).await;
            if secs > 0 {
                resumes.push(ClassResume {
                    class: class.protocol().into(),
                    resume_at_epoch_ms: secs.saturating_mul(1000),
                });
            }
        }
        resumes
    }
}

/// A class pause that lifts by itself.
#[derive(Debug, Clone, PartialEq, SimpleObject)]
pub struct ClassResume {
    pub class: ProtocolGql,
    /// When the pause lifts, in epoch milliseconds.
    pub resume_at_epoch_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct QueueSnapshot {
    pub items: Vec<QueueItem>,
    pub summary: QueueSummary,
    pub metrics: Metrics,
    pub global_state: GlobalQueueState,
    pub latest_cursor: String,
    pub generated_at: DateTime<Utc>,
}

/// A priority that names no level.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid priority '{0}'; expected HIGH, NORMAL, or LOW")]
pub struct UnknownPriority(pub String);

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum QueuePriority {
    Low,
    Normal,
    High,
}

impl QueuePriority {
    pub(crate) fn from_metadata(metadata: &[(String, String)]) -> Self {
        metadata
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(PRIORITY_ATTRIBUTE_KEY))
            .and_then(|(_, value)| Self::parse(value).ok())
            .unwrap_or(Self::Normal)
    }

    /// The word a job's priority attribute holds.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::High => "HIGH",
            Self::Normal => "NORMAL",
            Self::Low => "LOW",
        }
    }

    /// The level a caller names, in any case.
    pub fn parse(value: &str) -> std::result::Result<Self, UnknownPriority> {
        let value = value.trim();
        [Self::High, Self::Normal, Self::Low]
            .into_iter()
            .find(|level| value.eq_ignore_ascii_case(level.as_str()))
            .ok_or_else(|| UnknownPriority(value.to_owned()))
    }

    pub(crate) const fn rank(self) -> u8 {
        match self {
            Self::Low => 1,
            Self::Normal => 2,
            Self::High => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum QueueSortField {
    Name,
    State,
    Priority,
    Category,
    Progress,
    Size,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum QueueSortDirection {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, InputObject)]
pub struct QueuePageInput {
    pub page_index: u32,
    pub page_size: u32,
    pub search: Option<String>,
    /// Torrents or Usenet jobs only; omit for both.
    pub protocol: Option<ProtocolGql>,
    pub states: Option<Vec<QueueItemState>>,
    pub priorities: Option<Vec<QueuePriority>>,
    /// The empty string names jobs with no category.
    pub categories: Option<Vec<String>>,
    /// Jobs carrying this tag; the empty string names jobs with none.
    pub tag: Option<String>,
    /// Omit both fields to retain the scheduler's hot-download order.
    pub sort_field: Option<QueueSortField>,
    pub sort_direction: Option<QueueSortDirection>,
}

/// Which queued jobs a batch acts on: every job matching all the given
/// fields. A selection with no filter names the whole queue only when it says
/// so with `all: true`; otherwise it is refused.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, InputObject)]
pub struct QueueSelectionInput {
    pub search: Option<String>,
    /// Torrents or Usenet jobs only; omit for both.
    pub protocol: Option<ProtocolGql>,
    pub states: Option<Vec<QueueItemState>>,
    pub priorities: Option<Vec<QueuePriority>>,
    /// The empty string names jobs with no category.
    pub categories: Option<Vec<String>>,
    /// Jobs carrying this tag; the empty string names jobs with none.
    pub tag: Option<String>,
    /// The whole queue, stated outright. Required when no filter is given.
    pub all: Option<bool>,
}

/// The jobs a batch acts on: `ids` (at most 1,000 distinct) or a `selection`
/// that names every queued job it matches. Give exactly one. A selection
/// carries `expectedMatched`, the count the caller saw; when the queue now
/// matches a different count the whole batch is refused with `CONFLICT`,
/// whose `matched` extension carries the current count to confirm again.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, InputObject)]
pub struct QueueBatchTarget {
    pub ids: Option<Vec<u64>>,
    pub selection: Option<QueueSelectionInput>,
    pub expected_matched: Option<u32>,
}

/// One job a batch did not change, and why: `NOT_FOUND` for an id the queue
/// does not hold, `CONFLICT` for a job that refuses the change now,
/// `INVALID_INPUT` for a change past a job's attribute bounds, `INTERNAL`
/// otherwise.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct QueueBatchRefusal {
    pub id: u64,
    pub code: String,
    pub message: String,
    /// The bound an `INVALID_INPUT` refusal names, as the error extension
    /// `reason` names it: `ATTRIBUTE_COUNT`, `ATTRIBUTE_KEY_BYTES` or
    /// `ATTRIBUTE_BYTES`. Null for any other refusal.
    pub reason: Option<String>,
}

/// What a batch did: how many jobs it named, how many took the change, and
/// each one that did not.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct QueueBatchResult {
    pub matched: u32,
    pub applied: u32,
    pub refused: Vec<QueueBatchRefusal>,
}

/// Jobs matching the search, priorities and protocol, counted by category
/// before the category and state filters apply. The empty string is no
/// category.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct QueueCategoryCount {
    pub category: String,
    pub count: u32,
}

/// Jobs matching the search, priorities and categories, counted by protocol
/// before the protocol and state filters apply.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct QueueProtocolCount {
    pub protocol: ProtocolGql,
    pub count: u32,
}

/// Jobs matching the search, priorities and categories, counted by state
/// before the state filter applies.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct QueueStateCount {
    pub state: QueueItemState,
    pub count: u32,
}

/// Bytes still to fetch for one page row and every waiting or downloading
/// job ahead of it in queue order, whatever the page's sort.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct QueueEtaBytes {
    pub id: u64,
    pub bytes_through: u64,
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

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum QueueEventKind {
    ItemCreated,
    ItemStateChanged,
    ItemProgress,
    ItemAttention,
    ItemCompleted,
    ItemRemoved,
    /// The global state changed, or many items changed at once: their
    /// per-item progress and state changes are not sent one by one, so
    /// re-read the queue. Arrivals, completions and failures are still sent.
    GlobalStateChanged,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, SimpleObject)]
pub struct QueueEvent {
    pub cursor: String,
    pub occurred_at: DateTime<Utc>,
    pub kind: QueueEventKind,
    pub item_id: Option<u64>,
    pub item: Option<QueueItem>,
    pub state: Option<QueueItemState>,
    pub previous_state: Option<QueueItemState>,
    pub attention: Option<QueueAttention>,
    pub global_state: Option<GlobalQueueState>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum DuplicateActionGql {
    Accept,
    Warn,
    Pause,
    Block,
}

impl From<DuplicateAction> for DuplicateActionGql {
    fn from(value: DuplicateAction) -> Self {
        match value {
            DuplicateAction::Accept => Self::Accept,
            DuplicateAction::Warn => Self::Warn,
            DuplicateAction::Pause => Self::Pause,
            DuplicateAction::Block => Self::Block,
        }
    }
}

impl From<DuplicateActionGql> for DuplicateAction {
    fn from(value: DuplicateActionGql) -> Self {
        match value {
            DuplicateActionGql::Accept => Self::Accept,
            DuplicateActionGql::Warn => Self::Warn,
            DuplicateActionGql::Pause => Self::Pause,
            DuplicateActionGql::Block => Self::Block,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum DuplicateFingerprintKindGql {
    StrictArticleLayout,
    ArticleLayout,
    ArticleSet,
    NormalizedName,
}

impl From<FingerprintKind> for DuplicateFingerprintKindGql {
    fn from(value: FingerprintKind) -> Self {
        match value {
            FingerprintKind::StrictArticleLayout => Self::StrictArticleLayout,
            FingerprintKind::ArticleLayout => Self::ArticleLayout,
            FingerprintKind::ArticleSet => Self::ArticleSet,
            FingerprintKind::NormalizedName => Self::NormalizedName,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum DuplicateLifecycleGql {
    Reserved,
    Active,
    Parked,
    Succeeded,
    Failed,
    Cancelled,
}

impl From<DuplicateJobLifecycle> for DuplicateLifecycleGql {
    fn from(value: DuplicateJobLifecycle) -> Self {
        match value {
            DuplicateJobLifecycle::Reserved => Self::Reserved,
            DuplicateJobLifecycle::Active => Self::Active,
            DuplicateJobLifecycle::Parked => Self::Parked,
            DuplicateJobLifecycle::Succeeded => Self::Succeeded,
            DuplicateJobLifecycle::Failed => Self::Failed,
            DuplicateJobLifecycle::Cancelled => Self::Cancelled,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
pub enum SubmissionStatus {
    Accepted,
    Warned,
    Paused,
    Parked,
    Blocked,
    IdempotentReplay,
    IdempotencyConflict,
    ForceAccepted,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
#[graphql(name = "DuplicateMode")]
pub enum DuplicateModeGql {
    Enforce,
    Score,
    All,
    Force,
}

impl From<DuplicateModeGql> for DuplicateMode {
    fn from(value: DuplicateModeGql) -> Self {
        match value {
            DuplicateModeGql::Enforce => Self::Enforce,
            DuplicateModeGql::Score => Self::Score,
            DuplicateModeGql::All => Self::All,
            DuplicateModeGql::Force => Self::Force,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
#[graphql(name = "SemanticCandidateState")]
pub enum SemanticCandidateStateGql {
    Active,
    Parked,
    Nonblocking,
    Suppressed,
}

impl From<SemanticCandidateState> for SemanticCandidateStateGql {
    fn from(value: SemanticCandidateState) -> Self {
        match value {
            SemanticCandidateState::Active => Self::Active,
            SemanticCandidateState::Parked => Self::Parked,
            SemanticCandidateState::Nonblocking => Self::Nonblocking,
            SemanticCandidateState::Suppressed => Self::Suppressed,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
#[graphql(name = "SemanticPromotionState")]
pub enum SemanticPromotionStateGql {
    None,
    Pending,
    Claimed,
}

impl From<SemanticPromotionState> for SemanticPromotionStateGql {
    fn from(value: SemanticPromotionState) -> Self {
        match value {
            SemanticPromotionState::None => Self::None,
            SemanticPromotionState::Pending => Self::Pending,
            SemanticPromotionState::Claimed => Self::Claimed,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Enum)]
#[graphql(name = "SemanticTerminalCause")]
pub enum SemanticTerminalCauseGql {
    Success,
    MissingArticlesOrLowHealth,
    DecodeOrCorruptData,
    RepairFailure,
    ArchiveOrUnpackFailure,
    PasswordFailure,
    DiskOrPermissionFailure,
    ServerAuthQuotaOrOutage,
    Shutdown,
    UserCancelled,
    UnknownFailure,
}

impl From<SemanticTerminalCause> for SemanticTerminalCauseGql {
    fn from(value: SemanticTerminalCause) -> Self {
        match value {
            SemanticTerminalCause::Success => Self::Success,
            SemanticTerminalCause::MissingArticlesOrLowHealth => Self::MissingArticlesOrLowHealth,
            SemanticTerminalCause::DecodeOrCorruptData => Self::DecodeOrCorruptData,
            SemanticTerminalCause::RepairFailure => Self::RepairFailure,
            SemanticTerminalCause::ArchiveOrUnpackFailure => Self::ArchiveOrUnpackFailure,
            SemanticTerminalCause::PasswordFailure => Self::PasswordFailure,
            SemanticTerminalCause::DiskOrPermissionFailure => Self::DiskOrPermissionFailure,
            SemanticTerminalCause::ServerAuthQuotaOrOutage => Self::ServerAuthQuotaOrOutage,
            SemanticTerminalCause::Shutdown => Self::Shutdown,
            SemanticTerminalCause::UserCancelled => Self::UserCancelled,
            SemanticTerminalCause::UnknownFailure => Self::UnknownFailure,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct SemanticDuplicateAdmissionInfo {
    pub group_id: i64,
    pub normalized_key: String,
    pub score: i64,
    pub state: SemanticCandidateStateGql,
    pub superseded_job_id: Option<u64>,
}

impl From<&SemanticAdmission> for SemanticDuplicateAdmissionInfo {
    fn from(value: &SemanticAdmission) -> Self {
        Self {
            group_id: value.group_id,
            normalized_key: value.normalized_key.clone(),
            score: value.score,
            state: value.state.into(),
            superseded_job_id: value.superseded_job_id.map(|job_id| job_id.0),
        }
    }
}

/// Durable duplicate identity state for queue, history, and job-detail
/// consumers. Source NZB bytes and credentials are deliberately omitted.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct DuplicateIdentitySnapshotInfo {
    pub job_id: u64,
    pub lifecycle: DuplicateLifecycleGql,
    pub normalized_name: String,
    pub semantic: Option<SemanticCandidateSnapshotInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct SemanticCandidateSnapshotInfo {
    pub group_id: i64,
    pub normalized_key: String,
    pub score: i64,
    pub state: SemanticCandidateStateGql,
    pub terminal_cause: Option<SemanticTerminalCauseGql>,
    pub promotion_state: SemanticPromotionStateGql,
}

impl DuplicateIdentitySnapshotInfo {
    pub fn from_parts(
        snapshot: &DuplicateJobSnapshot,
        semantic: Option<&SemanticCandidateSnapshot>,
    ) -> Self {
        Self {
            job_id: snapshot.job_id.0,
            lifecycle: snapshot.lifecycle.into(),
            normalized_name: snapshot.normalized_name.clone(),
            semantic: semantic.map(|candidate| SemanticCandidateSnapshotInfo {
                group_id: candidate.group_id,
                normalized_key: candidate.normalized_key.clone(),
                score: candidate.score,
                state: candidate.state.into(),
                terminal_cause: candidate.terminal_cause.map(Into::into),
                promotion_state: candidate.promotion_state.into(),
            }),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct DuplicateMatchInfo {
    pub job_id: u64,
    pub fingerprint_kind: DuplicateFingerprintKindGql,
    pub lifecycle: DuplicateLifecycleGql,
}

impl From<&DuplicateMatch> for DuplicateMatchInfo {
    fn from(value: &DuplicateMatch) -> Self {
        Self {
            job_id: value.job_id.0,
            fingerprint_kind: value.fingerprint.kind.into(),
            lifecycle: value.lifecycle.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct DuplicateDecisionInfo {
    pub action: DuplicateActionGql,
    pub force_bypassed: bool,
    pub matches: Vec<DuplicateMatchInfo>,
}

/// A compact duplicate projection for queue and history lists. Full durable
/// identity and semantic details remain available from `duplicateSnapshot`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, SimpleObject)]
pub struct DuplicateSummaryInfo {
    pub lifecycle: DuplicateLifecycleGql,
    pub action: DuplicateActionGql,
    pub primary_reason: Option<DuplicateFingerprintKindGql>,
    pub semantic: Option<SemanticCandidateSnapshotInfo>,
}

impl DuplicateSummaryInfo {
    pub fn from_summary(summary: &DuplicateJobSummary) -> Self {
        Self::from_parts(
            &summary.snapshot,
            summary.admission_action,
            summary.admission_reason,
            summary.semantic.as_ref(),
        )
    }

    pub fn from_parts(
        snapshot: &DuplicateJobSnapshot,
        action: DuplicateAction,
        primary_reason: Option<FingerprintKind>,
        semantic: Option<&SemanticCandidateSnapshot>,
    ) -> Self {
        Self {
            lifecycle: snapshot.lifecycle.into(),
            action: action.into(),
            primary_reason: primary_reason.map(Into::into),
            semantic: semantic.map(|candidate| SemanticCandidateSnapshotInfo {
                group_id: candidate.group_id,
                normalized_key: candidate.normalized_key.clone(),
                score: candidate.score,
                state: candidate.state.into(),
                terminal_cause: candidate.terminal_cause.map(Into::into),
                promotion_state: candidate.promotion_state.into(),
            }),
        }
    }
}

impl From<&DuplicateDecision> for DuplicateDecisionInfo {
    fn from(value: &DuplicateDecision) -> Self {
        Self {
            action: value.action.into(),
            force_bypassed: value.force_bypassed,
            matches: value.matches.iter().map(DuplicateMatchInfo::from).collect(),
        }
    }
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

#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
pub struct SemanticPromotionResult {
    pub accepted: bool,
    pub job_id: Option<u64>,
    pub message: Option<String>,
}

/// One job's result from a batched cancel.
#[derive(Debug, Clone, PartialEq, Eq, SimpleObject)]
pub struct CancelJobResult {
    pub id: u64,
    pub cancelled: bool,
    /// `NOT_FOUND`, `CONFLICT` or `INTERNAL` when the job was not cancelled.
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, InputObject, Default)]
pub struct QueueFilterInput {
    pub item_ids: Option<Vec<u64>>,
    pub states: Option<Vec<QueueItemState>>,
    pub category: Option<String>,
    pub has_attribute_key: Option<String>,
    pub attribute_equals: Option<AttributeInput>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct PreparedQueueFilter {
    pub(crate) item_ids: Option<HashSet<u64>>,
    pub(crate) states: Option<HashSet<QueueItemState>>,
    pub(crate) category: Option<String>,
    pub(crate) has_attribute_key: Option<String>,
    pub(crate) attribute_equals: Option<AttributeInput>,
}

impl PreparedQueueFilter {
    pub(crate) fn new(filter: Option<&QueueFilterInput>) -> Option<Self> {
        filter.map(Self::from)
    }
}

impl From<&QueueFilterInput> for PreparedQueueFilter {
    fn from(filter: &QueueFilterInput) -> Self {
        Self {
            item_ids: filter
                .item_ids
                .as_ref()
                .map(|item_ids| item_ids.iter().copied().collect()),
            states: filter
                .states
                .as_ref()
                .map(|states| states.iter().copied().collect()),
            category: filter.category.clone(),
            has_attribute_key: filter.has_attribute_key.clone(),
            attribute_equals: filter.attribute_equals.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, InputObject, Default)]
pub struct SubmitNzbInput {
    pub url: Option<String>,
    pub nzb_base64: Option<String>,
    pub nzb_upload: Option<Upload>,
    pub filename: Option<String>,
    pub password: Option<String>,
    // Further archive passwords the caller hands over beside `password`, in
    // the order to try them.
    pub password_candidates: Option<Vec<String>>,
    pub category: Option<String>,
    pub attributes: Option<Vec<AttributeInput>>,
    pub client_request_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub force: Option<bool>,
    pub dupe_key: Option<String>,
    pub dupe_score: Option<i64>,
    pub dupe_mode: Option<DuplicateModeGql>,
    /// The tags the job is added with.
    #[graphql(default)]
    pub tags: Vec<String>,
    /// Optional directory holding already-downloaded files to verify and adopt
    /// before fetching remaining files from NNTP.
    pub existing_dir: Option<String>,
}

#[derive(Debug, InputObject)]
pub struct StageNzbUploadInput {
    pub nzb_upload: Upload,
    pub filename: Option<String>,
}

/// What a submission became, read from its bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum)]
pub enum SubmissionKind {
    Nzb,
    Torrent,
}

/// One thing to add: text that is an NZB or torrent URL, a magnet link or
/// an infohash, or an uploaded NZB, torrent or magnet file.
#[derive(Debug, InputObject)]
pub struct SubmitInput {
    pub text: Option<String>,
    pub upload: Option<Upload>,
    pub category: Option<String>,
    #[graphql(default)]
    pub paused: bool,
    pub password: Option<String>,
    /// Whether a torrent's archives are extracted; absent inherits. An NZB
    /// ignores it.
    pub unpack: Option<bool>,
    /// The tags the job is added with.
    #[graphql(default)]
    pub tags: Vec<String>,
    /// Optional directory holding already-downloaded files to verify and adopt
    /// before fetching remaining files from NNTP.
    pub existing_dir: Option<String>,
}

#[derive(Debug, Clone, SimpleObject)]
pub struct StagedNzbUploadResult {
    pub kind: SubmissionKind,
    pub accepted: bool,
    pub staged_upload_id: Option<String>,
    pub filename: Option<String>,
    pub display_name: Option<String>,
    pub total_files: Option<u32>,
    pub total_bytes: Option<u64>,
    pub error: Option<String>,
    /// For a zip, tar or 7z upload, each NZB it holds, staged on its own.
    /// The archive itself is not staged and has no id. Empty for any other
    /// upload.
    pub members: Vec<StagedNzbUploadResult>,
}

#[derive(Debug, Clone, PartialEq, Eq, InputObject, Default)]
pub struct SubmitStagedNzbsInput {
    pub staged_upload_ids: Vec<String>,
    pub password: Option<String>,
    pub category: Option<String>,
    pub attributes: Option<Vec<AttributeInput>>,
    pub client_request_id: Option<String>,
    pub idempotency_key: Option<String>,
    pub force: Option<bool>,
    pub dupe_key: Option<String>,
    pub dupe_score: Option<i64>,
    pub dupe_mode: Option<DuplicateModeGql>,
    #[graphql(default)]
    pub paused: bool,
    /// The tags each job is added with.
    #[graphql(default)]
    pub tags: Vec<String>,
    /// Optional directory holding already-downloaded files to verify and adopt
    /// before fetching remaining files from NNTP.
    pub existing_dir: Option<String>,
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

/// How many of a job's articles one server served.
///
/// `serverId` is the configured server's own id. `serverHost` is resolved from
/// the current configuration at read time rather than stored per job, so a
/// server that has since been deleted keeps its counts and reports a null host;
/// clients render those by id.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, SimpleObject)]
pub struct JobServerContribution {
    pub server_id: u32,
    pub server_host: Option<String>,
    pub articles: u32,
    pub wire_bytes: u64,
}

impl JobServerContribution {
    pub fn from_core(
        value: weaver_server_core::jobs::server_attribution::JobServerContribution,
        hosts: &std::collections::HashMap<u32, String>,
    ) -> Self {
        Self {
            server_id: value.server_id,
            server_host: hosts.get(&value.server_id).cloned(),
            articles: value.articles,
            wire_bytes: value.wire_bytes,
        }
    }
}

#[derive(Debug, Clone, SimpleObject)]
pub struct JobOutputFile {
    pub name: String,
    pub path: String,
    pub size_bytes: u64,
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

/// One file a finished job delivered whole.
#[derive(Debug, Clone, SimpleObject)]
pub struct CompletedFile {
    /// The file name.
    pub name: String,
    /// The path relative to `outputDir`, `/`-separated.
    pub relative_path: String,
    /// The full path.
    pub path: String,
    pub size_bytes: u64,
}

/// One page of the files a finished job delivered whole.
#[derive(Debug, Clone, SimpleObject)]
pub struct CompletedFilesPage {
    /// The job's output folder; for a job sent to an SMB share, its folder
    /// there.
    pub output_dir: String,
    /// How the job ended.
    pub outcome: JobOutcome,
    /// This page of the files, in path order.
    pub files: Vec<CompletedFile>,
    /// The `after` that asks for the next page; null on the last page.
    pub next_cursor: Option<String>,
}

/// Where a job's output files are read from: loaded only when `files` is
/// selected.
#[derive(Debug, Clone)]
pub(crate) enum JobOutputSource {
    /// Read from disk with the totals; this page is already in hand.
    Disk(Vec<JobOutputFile>),
    /// What the job put on its share, read from `offset` on.
    Sent {
        job_id: u64,
        offset: u64,
        limit: usize,
    },
    /// The record an archive kept, read from `offset` on.
    Archived {
        job_id: u64,
        offset: u64,
        limit: usize,
    },
}

#[derive(Debug, Clone, SimpleObject)]
pub struct MetadataEntry {
    pub key: String,
    pub value: String,
}

#[derive(Debug, InputObject)]
pub struct MetadataInput {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, SimpleObject)]
#[graphql(complex)]
pub struct Job {
    pub id: u64,
    pub name: String,
    pub display_title: String,
    pub original_title: String,
    pub status: JobStatusGql,
    /// How the job ended, a partial delivery as its own value; null while
    /// it has not ended.
    pub outcome: Option<JobOutcome>,
    pub error: Option<String>,
    pub progress: f64,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub optional_recovery_bytes: u64,
    pub optional_recovery_downloaded_bytes: u64,
    pub failed_bytes: u64,
    pub health: u32,
    pub has_password: bool,
    /// The category it is stored in, which filters and counts go by.
    /// GraphQL answers it as `storedCategory`, and `category` as another
    /// download client is told it.
    #[graphql(skip)]
    pub category: Option<String>,
    /// Whether Weaver made it on its own from the files of another torrent.
    pub automatic_cross_seed: bool,
    /// The job's public metadata. GraphQL answers it through the
    /// `metadata` resolver, which adds the RSS link for an admin.
    #[graphql(skip)]
    pub metadata: Vec<MetadataEntry>,
    /// The job's RSS link and id as stored, for `rss_link_for_caller`
    /// alone.
    #[graphql(skip)]
    pub rss_link: Vec<(String, String)>,
    pub output_dir: Option<String>,
    /// Where on an SMB share the job's files were sent; null when they stay
    /// on this machine.
    pub output_share: Option<OutputShareGql>,
    pub created_at: Option<f64>,
}

#[async_graphql::ComplexObject]
impl Job {
    /// The category it is reported in to an app that watches one: the one
    /// it is stored in, and for an automatic cross-seed that one with
    /// `.cross-seed` after it, or `cross-seed` alone when it is in none. One
    /// stored in a category that is or ends so already is reported in that.
    async fn category(&self) -> Option<String> {
        reported_category(self.category.as_deref(), self.automatic_cross_seed)
    }

    /// The category it is stored in, which filters, counts and changes of
    /// category go by.
    async fn stored_category(&self) -> Option<&str> {
        self.category.as_deref()
    }

    /// The job's metadata. An RSS job's item link and id are in it for an
    /// admin only.
    async fn metadata(&self, ctx: &async_graphql::Context<'_>) -> Vec<MetadataEntry> {
        let mut shown = self.metadata.clone();
        shown.extend(
            rss_link_for_caller(ctx, &self.rss_link)
                .into_iter()
                .map(|(key, value)| MetadataEntry { key, value }),
        );
        shown
    }

    /// The job's tags, in tag order.
    async fn tags(&self, ctx: &async_graphql::Context<'_>) -> async_graphql::Result<Vec<String>> {
        crate::tags::tags_of(ctx, self.id).await
    }
}

impl From<&weaver_server_core::JobInfo> for Job {
    fn from(info: &weaver_server_core::JobInfo) -> Self {
        let display = release_display_info(&info.name, &info.metadata);

        Self {
            id: info.job_id.0,
            name: info.name.clone(),
            display_title: display.display_title,
            original_title: display.original_title,
            status: JobStatusGql::from(&info.status),
            outcome: JobOutcome::of(&info.status),
            error: info.error.clone(),
            progress: info.progress,
            total_bytes: info.total_bytes,
            downloaded_bytes: info.downloaded_bytes,
            optional_recovery_bytes: info.optional_recovery_bytes,
            optional_recovery_downloaded_bytes: info.optional_recovery_downloaded_bytes,
            failed_bytes: info.failed_bytes,
            health: info.health,
            has_password: info.password.is_some() || info.metadata.iter().any(|(key, _)| key == weaver_server_core::history::attributes::VALIDATED_ARCHIVE_PASSWORD_ATTRIBUTE_KEY),
            category: info.category.clone(),
            automatic_cross_seed: set_apart(&info.metadata),
            metadata: info
                .metadata
                .iter()
                .filter(|(key, _)| is_public_history_attribute_key(key))
                .map(|(k, v)| MetadataEntry {
                    key: k.clone(),
                    value: v.clone(),
                })
                .collect(),
            rss_link: weaver_server_core::history::attributes::rss_link_pairs(&info.metadata),
            output_dir: info.output_dir.clone(),
            output_share: info.output_share.as_ref().map(Into::into),
            created_at: Some(info.created_at_epoch_ms),
        }
    }
}

/// GraphQL job statuses collapse the internal `Checking` phase into
/// `Verifying` so clients see one post-download verification step before
/// extraction begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Enum, Serialize, Deserialize)]
pub enum JobStatusGql {
    AwaitingQueueScripts,
    Queued,
    Downloading,
    Checking,
    Verifying,
    QueuedRepair,
    Repairing,
    QueuedExtract,
    Extracting,
    Moving,
    Sending,
    QueuedPostProcessing,
    PostProcessing,
    Complete,
    Failed,
    Paused,
    FetchingMetadata,
    CheckingFiles,
    Seeding,
    Stalled,
}

impl From<&weaver_server_core::JobStatus> for JobStatusGql {
    fn from(status: &weaver_server_core::JobStatus) -> Self {
        match status {
            weaver_server_core::JobStatus::AwaitingQueueScripts => Self::AwaitingQueueScripts,
            weaver_server_core::JobStatus::Queued => Self::Queued,
            weaver_server_core::JobStatus::Downloading => Self::Downloading,
            weaver_server_core::JobStatus::Checking => Self::Verifying,
            weaver_server_core::JobStatus::Verifying => Self::Verifying,
            weaver_server_core::JobStatus::QueuedRepair => Self::QueuedRepair,
            weaver_server_core::JobStatus::Repairing => Self::Repairing,
            weaver_server_core::JobStatus::QueuedExtract => Self::QueuedExtract,
            weaver_server_core::JobStatus::Extracting => Self::Extracting,
            weaver_server_core::JobStatus::Moving => Self::Moving,
            weaver_server_core::JobStatus::Sending => Self::Sending,
            weaver_server_core::JobStatus::QueuedPostProcessing => Self::QueuedPostProcessing,
            weaver_server_core::JobStatus::PostProcessing => Self::PostProcessing,
            weaver_server_core::JobStatus::Complete => Self::Complete,
            weaver_server_core::JobStatus::Partial
            | weaver_server_core::JobStatus::Failed { .. } => Self::Failed,
            weaver_server_core::JobStatus::Paused => Self::Paused,
            weaver_server_core::JobStatus::FetchingMetadata => Self::FetchingMetadata,
            weaver_server_core::JobStatus::CheckingFiles => Self::CheckingFiles,
            weaver_server_core::JobStatus::Seeding => Self::Seeding,
            weaver_server_core::JobStatus::Stalled => Self::Stalled,
        }
    }
}

pub fn decode_event_cursor(cursor: Option<&str>) -> Result<Option<i64>, String> {
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| "cursor is not valid base64".to_string())?;
    let decoded =
        String::from_utf8(decoded).map_err(|_| "cursor is not valid UTF-8".to_string())?;
    let Some(id) = decoded.strip_prefix("evt:") else {
        return Err("cursor has an invalid prefix".to_string());
    };
    id.parse::<i64>()
        .map(Some)
        .map_err(|_| "cursor does not contain a valid event id".to_string())
}

pub fn encode_event_cursor(id: i64) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!("evt:{id}"))
}

pub fn decode_offset_cursor(cursor: Option<&str>) -> Result<usize, String> {
    let Some(cursor) = cursor else {
        return Ok(0);
    };
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| "cursor is not valid base64".to_string())?;
    let decoded =
        String::from_utf8(decoded).map_err(|_| "cursor is not valid UTF-8".to_string())?;
    let Some(offset) = decoded.strip_prefix("off:") else {
        return Err("cursor has an invalid prefix".to_string());
    };
    offset
        .parse::<usize>()
        .map_err(|_| "cursor does not contain a valid offset".to_string())
}

pub fn encode_offset_cursor(offset: usize) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!("off:{offset}"))
}

/// Where the next page of a job's output files starts: its position, which
/// an archived entry's record pages by, and the last file listed, which a
/// folder on disk pages by so a deep page keeps only its own files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OutputFilesCursor {
    pub offset: usize,
    pub after: Option<weaver_server_core::history::output_files::ListingKey>,
}

pub fn decode_output_files_cursor(cursor: Option<&str>) -> Result<OutputFilesCursor, String> {
    let Some(cursor) = cursor else {
        return Ok(OutputFilesCursor::default());
    };
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| "cursor is not valid base64".to_string())?;
    let decoded =
        String::from_utf8(decoded).map_err(|_| "cursor is not valid UTF-8".to_string())?;
    if decoded.starts_with("off:") {
        return Ok(OutputFilesCursor {
            offset: decode_offset_cursor(Some(cursor))?,
            after: None,
        });
    }
    let Some(body) = decoded.strip_prefix("fil:") else {
        return Err("cursor has an invalid prefix".to_string());
    };
    let (offset, name, rel_path, raw): (usize, String, String, String) =
        weaver_json::from_str(body).map_err(|_| "cursor does not name a file".to_string())?;
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw)
        .map_err(|_| "cursor does not name a file".to_string())?;
    Ok(OutputFilesCursor {
        offset,
        after: Some(weaver_server_core::history::output_files::ListingKey {
            name,
            rel_path,
            raw,
        }),
    })
}

pub fn encode_output_files_cursor(cursor: &OutputFilesCursor) -> String {
    let body = match &cursor.after {
        Some(after) => format!(
            "fil:{}",
            serde_json::to_string(&(
                cursor.offset,
                &after.name,
                &after.rel_path,
                base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&after.raw),
            ))
            .expect("a tuple of a number and three strings serializes")
        ),
        None => format!("off:{}", cursor.offset),
    };
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(body)
}

pub use weaver_server_core::jobs::model::PRIORITY_ATTRIBUTE_KEY;

// Why a submission's attributes were refused: a key a caller may not set, a
// priority that names no level, or the list past one of the attribute bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubmitMetadataError {
    ReservedKey,
    Priority(UnknownPriority),
    Limit(weaver_server_core::history::attributes::AttributeLimit),
}

impl std::fmt::Display for SubmitMetadataError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReservedKey => f.write_str("reserved attribute key"),
            Self::Priority(unknown) => write!(f, "{unknown}"),
            Self::Limit(limit) => write!(f, "{limit}"),
        }
    }
}

impl SubmitMetadataError {
    // `INVALID_INPUT`; a bound also says which in `reason`.
    pub fn into_graphql(self) -> async_graphql::Error {
        match self {
            Self::ReservedKey | Self::Priority(_) => {
                crate::auth::graphql_error(RefusalCode::InvalidInput, self.to_string())
            }
            Self::Limit(limit) => attribute_limit_error(limit),
        }
    }
}

// A list of attributes past a bound: `INVALID_INPUT`, with the bound in
// `reason`.
pub fn attribute_limit_error(
    limit: weaver_server_core::history::attributes::AttributeLimit,
) -> async_graphql::Error {
    use async_graphql::ErrorExtensions;
    crate::auth::graphql_error(RefusalCode::InvalidInput, limit.to_string())
        .extend_with(|_, extensions| extensions.set("reason", limit.reason().as_str()))
}

pub fn submit_metadata(
    attributes: Option<Vec<AttributeInput>>,
    client_request_id: Option<String>,
) -> std::result::Result<Vec<(String, String)>, SubmitMetadataError> {
    let mut metadata: Vec<(String, String)> = Vec::new();
    for entry in attributes.unwrap_or_default() {
        if !is_public_history_attribute_key(&entry.key) {
            return Err(SubmitMetadataError::ReservedKey);
        }
        if entry.key.eq_ignore_ascii_case(PRIORITY_ATTRIBUTE_KEY) {
            metadata.retain(|(key, _)| !key.eq_ignore_ascii_case(PRIORITY_ATTRIBUTE_KEY));
            metadata.push((
                PRIORITY_ATTRIBUTE_KEY.to_string(),
                QueuePriority::parse(&entry.value)
                    .map_err(SubmitMetadataError::Priority)?
                    .as_str()
                    .to_string(),
            ));
        } else {
            metadata.push((entry.key, entry.value));
        }
    }
    weaver_server_core::history::attributes::check_attribute_bounds(
        metadata
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )
    .map_err(SubmitMetadataError::Limit)?;
    if let Some(client_request_id) = client_request_id.filter(|value| !value.trim().is_empty()) {
        metadata.push((
            CLIENT_REQUEST_ID_ATTRIBUTE_KEY.to_string(),
            client_request_id.trim().to_string(),
        ));
    }
    Ok(metadata)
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

impl QueueSummary {
    /// An empty summary carrying the live download speed.
    pub fn empty(metrics: &MetricsSnapshot) -> Self {
        Self {
            total_items: 0,
            queued_items: 0,
            active_items: 0,
            paused_items: 0,
            failed_items: 0,
            total_bytes: 0,
            downloaded_bytes: 0,
            current_download_speed: metrics.current_download_speed,
            verifying_items: 0,
            repairing_items: 0,
            extracting_items: 0,
        }
    }

    /// Counts one job in `state`.
    pub(crate) fn count_state(&mut self, state: QueueItemState) {
        match state {
            QueueItemState::AwaitingQueueScripts => self.active_items += 1,
            QueueItemState::Queued => self.queued_items += 1,
            QueueItemState::Paused => self.paused_items += 1,
            QueueItemState::Failed => self.failed_items += 1,
            QueueItemState::Verifying
            | QueueItemState::Checking
            | QueueItemState::CheckingFiles => {
                self.active_items += 1;
                self.verifying_items += 1;
            }
            QueueItemState::Repairing => {
                self.active_items += 1;
                self.repairing_items += 1;
            }
            QueueItemState::Extracting => {
                self.active_items += 1;
                self.extracting_items += 1;
            }
            QueueItemState::Downloading
            | QueueItemState::FetchingRepairData
            | QueueItemState::FinalizingDownload
            | QueueItemState::Finalizing
            | QueueItemState::PostProcessing
            | QueueItemState::FetchingMetadata
            | QueueItemState::Stalled => self.active_items += 1,
            QueueItemState::Completed | QueueItemState::Seeding => {}
        }
    }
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

pub fn global_queue_state(
    holds: &HoldSet,
    download_block: &DownloadBlockState,
    speed_limit_bytes_per_sec: Option<u64>,
) -> GlobalQueueState {
    GlobalQueueState {
        is_paused: holds.stops(HoldOwner::All, false),
        paused_classes: weaver_server_core::jobs::HeldClass::all()
            .filter(|class| {
                [HoldOrigin::Manual, HoldOrigin::Scheduled]
                    .into_iter()
                    .any(|origin| holds.held_by(origin, HoldOwner::Class(*class)))
            })
            .map(|class| class.protocol().into())
            .collect(),
        speed_limit_bytes_per_sec,
        download_block: DownloadBlock::from(download_block),
    }
}

pub fn metrics_from_snapshot(snapshot: &MetricsSnapshot) -> Metrics {
    Metrics::from(snapshot)
}

// Whether a queue row's view passes `filter`, judged on the same facts its
// queue item would be: the row is not copied, and its attributes are read only
// when the filter names one.
pub(crate) fn matches_view_filter_prepared(
    view: &weaver_server_core::pipeline::queue::paging::JobView<'_>,
    filter: Option<&PreparedQueueFilter>,
) -> bool {
    let Some(prepared) = filter else {
        return true;
    };
    let job = view.job();
    let attributes = if prepared.has_attribute_key.is_some() || prepared.attribute_equals.is_some()
    {
        split_attributes(&job.metadata).1
    } else {
        Vec::new()
    };
    matches_item_filter_prepared(
        job.job_id.0,
        queue_item_state(QueueStateFacts::of_view(view)),
        job.category.as_ref(),
        &attributes,
        filter,
    )
}

// Whether a queued row copied out as `info`, a torrent's, passes `filter`,
// as its queue item would.
pub(crate) fn matches_info_filter_prepared(
    info: &weaver_server_core::JobInfo,
    filter: Option<&PreparedQueueFilter>,
) -> bool {
    let Some(prepared) = filter else {
        return true;
    };
    let attributes = if prepared.has_attribute_key.is_some() || prepared.attribute_equals.is_some()
    {
        split_attributes(&info.metadata).1
    } else {
        Vec::new()
    };
    matches_item_filter_prepared(
        info.job_id.0,
        queue_item_state(QueueStateFacts::of_job(info)),
        info.category.as_ref(),
        &attributes,
        filter,
    )
}

fn matches_item_filter_prepared(
    id: u64,
    state: QueueItemState,
    item_category: Option<&String>,
    attributes: &[Attribute],
    filter: Option<&PreparedQueueFilter>,
) -> bool {
    let Some(filter) = filter else {
        return true;
    };
    if let Some(item_ids) = &filter.item_ids
        && !item_ids.contains(&id)
    {
        return false;
    }
    if let Some(states) = &filter.states
        && !states.contains(&state)
    {
        return false;
    }
    if let Some(category) = &filter.category
        && item_category != Some(category)
    {
        return false;
    }
    matches_attribute_filter_prepared(attributes, filter)
}

pub(crate) fn matches_attribute_filter_prepared(
    attributes: &[Attribute],
    filter: &PreparedQueueFilter,
) -> bool {
    if let Some(attribute_key) = &filter.has_attribute_key
        && !attributes.iter().any(|entry| entry.key == *attribute_key)
    {
        return false;
    }

    if let Some(attribute) = &filter.attribute_equals
        && !attributes
            .iter()
            .any(|entry| entry.key == attribute.key && entry.value == attribute.value)
    {
        return false;
    }

    true
}

fn split_attributes(metadata: &[(String, String)]) -> (Option<String>, Vec<Attribute>) {
    let (client_request_id, attributes) = split_history_metadata(metadata);
    (
        client_request_id,
        attributes
            .into_iter()
            .map(|(key, value)| Attribute { key, value })
            .collect(),
    )
}

fn normalize_progress_percent(progress_ratio: f64) -> f64 {
    (progress_ratio * 100.0).clamp(0.0, 100.0)
}

pub(crate) fn ms_to_datetime(ms: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_millis(ms).unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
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
            | WaitCode::ListedFiles,
        ) => {}
    }
    match info.post_state {
        weaver_server_core::PostState::QueuedRepair => Some(QueueWaitReason::RepairCapacity),
        weaver_server_core::PostState::QueuedExtract => Some(QueueWaitReason::ExtractionCapacity),
        weaver_server_core::PostState::QueuedPostProcessing => {
            Some(QueueWaitReason::PostProcessingCapacity)
        }
        _ => None,
    }
}

// The fields the queue state is read from, borrowed from a job or a queue
// row's view, so classifying a row copies nothing.
#[derive(Clone, Copy)]
pub struct QueueStateFacts<'a> {
    pub status: &'a weaver_server_core::JobStatus,
    pub run_state: weaver_server_core::RunState,
    pub download_state: weaver_server_core::DownloadState,
    pub post_state: weaver_server_core::PostState,
    // The wait when it is a fixed cause.
    pub download_wait: Option<WaitCode>,
    pub fetching_repair_data: bool,
    pub finalizing_download: bool,
}

impl<'a> QueueStateFacts<'a> {
    pub fn of_job(info: &'a weaver_server_core::JobInfo) -> Self {
        Self {
            status: &info.status,
            run_state: info.run_state,
            download_state: info.download_state,
            post_state: info.post_state,
            download_wait: info
                .download_wait_reason
                .as_ref()
                .and_then(WaitReason::code),
            fetching_repair_data: info.fetching_repair_data,
            finalizing_download: info.finalizing_download,
        }
    }

    pub fn of_view(view: &'a weaver_server_core::pipeline::queue::paging::JobView<'_>) -> Self {
        let job = view.job();
        Self {
            status: view.status(),
            run_state: view.run_state(),
            download_state: view.download_state(),
            post_state: job.post_state,
            download_wait: view.download_wait_reason().and_then(WaitReason::code),
            fetching_repair_data: job.fetching_repair_data,
            finalizing_download: job.finalizing_download,
        }
    }
}

// Resolve the user-facing queue state from the authoritative runtime lanes.
// Active download work is always primary; post-processing and completion-tail
// overlays become primary only after that lane finishes.
pub fn queue_item_state_from_job_info(info: &weaver_server_core::JobInfo) -> QueueItemState {
    queue_item_state(QueueStateFacts::of_job(info))
}

pub fn queue_item_state(facts: QueueStateFacts<'_>) -> QueueItemState {
    resolve_queue_item_state(facts, true)
}

fn terminal_queue_item_state(info: QueueStateFacts<'_>) -> Option<QueueItemState> {
    if matches!(info.run_state, weaver_server_core::RunState::Paused) {
        return Some(QueueItemState::Paused);
    }

    if matches!(
        info.download_state,
        weaver_server_core::DownloadState::Failed
    ) || matches!(info.post_state, weaver_server_core::PostState::Failed)
    {
        return Some(QueueItemState::Failed);
    }

    // A torrent's phases are named by its status alone: the lanes fold them.
    if let state @ (QueueItemState::FetchingMetadata
    | QueueItemState::CheckingFiles
    | QueueItemState::Seeding
    | QueueItemState::Stalled) = QueueItemState::from(info.status)
    {
        return Some(state);
    }

    if matches!(
        info.download_state,
        weaver_server_core::DownloadState::Complete
    ) && matches!(info.post_state, weaver_server_core::PostState::Completed)
    {
        // The lanes say the job delivered; its status says whether whole,
        // and clients read a partial delivery as failed.
        return Some(match QueueItemState::from(info.status) {
            QueueItemState::Failed => QueueItemState::Failed,
            _ => QueueItemState::Completed,
        });
    }

    None
}

fn resolve_queue_item_state(
    info: QueueStateFacts<'_>,
    include_finalization_states: bool,
) -> QueueItemState {
    if let Some(state) = terminal_queue_item_state(info) {
        return state;
    }

    if info.download_wait == Some(WaitCode::NzbSlot)
        && info.run_state != weaver_server_core::RunState::Paused
    {
        return QueueItemState::Queued;
    }

    // The delivery tail runs strictly after the download lane settles: the
    // final move is gated on the terminal delivery census, and post-processing
    // follows it. The pipeline still force-projects `download_state =
    // Downloading` whenever any download-side signal is live for the job, and
    // that signal can outlive the gate (a hot dispatch slot still naming the
    // last job in the queue, say) — scheduler residue, not work. Without this
    // arm the row reads DOWNLOADING for the whole move while its progress bar
    // reads "Moving". Download accounting keeps the overlap projection.
    if include_finalization_states {
        match info.post_state {
            weaver_server_core::PostState::Finalizing | weaver_server_core::PostState::Sending => {
                return QueueItemState::Finalizing;
            }
            weaver_server_core::PostState::PostProcessing => {
                return QueueItemState::PostProcessing;
            }
            _ => {}
        }
    }

    // The pipeline sets `fetching_repair_data` only once the payload is in,
    // so recovery articles still on the wire are the work the row names.
    if include_finalization_states
        && info.fetching_repair_data
        && matches!(
            info.post_state,
            weaver_server_core::PostState::Idle
                | weaver_server_core::PostState::WaitingForVolumes
                | weaver_server_core::PostState::AwaitingRepair
        )
    {
        return QueueItemState::FetchingRepairData;
    }

    match info.download_state {
        weaver_server_core::DownloadState::Downloading => return QueueItemState::Downloading,
        weaver_server_core::DownloadState::Checking => return QueueItemState::Verifying,
        weaver_server_core::DownloadState::Queued => return QueueItemState::Queued,
        weaver_server_core::DownloadState::Failed => return QueueItemState::Failed,
        weaver_server_core::DownloadState::Complete => {}
    }

    if include_finalization_states
        && info.finalizing_download
        && matches!(
            info.post_state,
            weaver_server_core::PostState::Idle
                | weaver_server_core::PostState::WaitingForVolumes
                | weaver_server_core::PostState::AwaitingRepair
        )
    {
        return if info.fetching_repair_data {
            QueueItemState::FetchingRepairData
        } else {
            QueueItemState::FinalizingDownload
        };
    }

    match info.post_state {
        weaver_server_core::PostState::AwaitingQueueScripts => QueueItemState::AwaitingQueueScripts,
        weaver_server_core::PostState::Verifying
        | weaver_server_core::PostState::AwaitingRepair => QueueItemState::Verifying,
        weaver_server_core::PostState::Repairing => QueueItemState::Repairing,
        weaver_server_core::PostState::Extracting => QueueItemState::Extracting,
        weaver_server_core::PostState::Finalizing | weaver_server_core::PostState::Sending => {
            QueueItemState::Finalizing
        }
        weaver_server_core::PostState::PostProcessing => QueueItemState::PostProcessing,
        weaver_server_core::PostState::Completed => QueueItemState::Completed,
        weaver_server_core::PostState::Failed => QueueItemState::Failed,
        weaver_server_core::PostState::QueuedRepair
        | weaver_server_core::PostState::QueuedExtract
        | weaver_server_core::PostState::QueuedPostProcessing => QueueItemState::Queued,
        weaver_server_core::PostState::Idle | weaver_server_core::PostState::WaitingForVolumes => {
            QueueItemState::from(info.status)
        }
    }
}

// Resolve the queue state for compatibility counters that must treat a live
// download lane as active, even while post-processing overlaps it.
pub fn queue_item_state_from_job_info_for_download_accounting(
    info: &weaver_server_core::JobInfo,
) -> QueueItemState {
    queue_item_state_for_download_accounting(QueueStateFacts::of_job(info))
}

pub fn queue_item_state_for_download_accounting(info: QueueStateFacts<'_>) -> QueueItemState {
    // The control and terminal lanes rule here as everywhere: a started
    // download the global pause holds is Paused, not active.
    if let Some(state) = terminal_queue_item_state(info) {
        return state;
    }
    if info.download_wait == Some(WaitCode::NzbSlot)
        && info.run_state != weaver_server_core::RunState::Paused
    {
        return QueueItemState::Queued;
    }
    // A started download that holds no lane right now has still started for
    // the counters, unless propagation holds it.
    if *info.status == weaver_server_core::JobStatus::Downloading
        && info.download_state == weaver_server_core::DownloadState::Queued
        && info.download_wait != Some(WaitCode::Propagation)
    {
        return QueueItemState::Downloading;
    }
    resolve_queue_item_state(info, false)
}

fn attention_for_live_job(
    info: &weaver_server_core::JobInfo,
    state: QueueItemState,
) -> Option<QueueAttention> {
    if let Some(error) = &info.error {
        return Some(QueueAttention {
            code: match state {
                QueueItemState::Failed => AttentionCode::JobFailed,
                _ => AttentionCode::Attention,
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
        _ => {}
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

#[cfg(test)]
mod tests;
