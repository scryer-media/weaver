// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use tokio::task::JoinError;
use weaver_server_base::jobs::ids::JobId;

// Errors that can occur within the scheduler.
#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    #[error("job {0} not found")]
    JobNotFound(JobId),

    #[error("job {0} already exists")]
    JobExists(JobId),

    #[error("{0}")]
    Conflict(ConflictCause),

    #[error("semantic candidate was superseded before materialization")]
    SemanticSuperseded,

    #[error("{0}")]
    InvalidInput(InputFault),

    /// A job's entry and its files stay: which of its files a torrent has
    /// too is not known.
    #[error("{0}")]
    FilesUnsettled(FilesUnsettled),

    #[error("assembly error: {0}")]
    Assembly(#[from] crate::jobs::assembly::AssemblyError),

    #[error("state error: {0}")]
    State(#[from] crate::StateError),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("channel closed")]
    ChannelClosed,

    #[error("{0}")]
    Internal(InternalFault),
}

/// What another crate's own error type says, where that crate is built on
/// this one and its type cannot be named here.
pub type Outer = Box<dyn std::error::Error + Send + Sync>;

/// What a job or its history entry is in the middle of, or holds, that a
/// change cannot go with.
#[derive(Debug, thiserror::Error)]
pub enum ConflictCause {
    #[error("job is being archived")]
    Archiving,
    #[error("job is not complete or failed")]
    NotEnded,
    #[error("job is still in the queue")]
    StillQueued,
    #[error("the job is still in the queue")]
    EntryStillQueued,
    #[error("cannot delete active job — cancel it first")]
    DeleteWhileActive,
    #[error("a history operation is still running")]
    HistoryOperation,
    #[error("history deletion is still running")]
    HistoryDeletion,
    #[error("cancel is not supported while the final move is running")]
    CancelWhileMoving,
    #[error("semantic cancellation is only allowed while queued or downloading")]
    SemanticCancelPastDownload,
    #[error("pause is not supported while the final move is running")]
    PauseWhileMoving,
    #[error("pause is only supported in queued or downloading states (current: {0:?})")]
    PausePastDownload(crate::jobs::model::JobStatus),
    #[error("the download is complete and waiting for queue scripts")]
    AwaitingQueueScripts,
    #[error("placement recovery must succeed before resume")]
    PlacementUnrecovered,
    /// The fault its restore stopped on, if it still has one.
    #[error("{}", .0.as_ref().map(ToString::to_string).unwrap_or_default())]
    RestoreBlocked(Option<Outer>),
    #[error("job {} has no queued or active post-processing attempt", .0.0)]
    NoPostProcessing(JobId),
    #[error("restart directory belongs to another job")]
    RestartDirForeign,
    #[error("restart directory ownership changed")]
    RestartDirChanged,
    #[error("restart output directory has no valid ownership marker of the job")]
    RestartOutputUnmarked,
    #[error("a torrent has files in the restart output directory")]
    RestartOutputShared,
    /// The staging directory is not one Weaver removes.
    #[error("{0}")]
    StagingRefused(std::io::Error),
    #[error("{0}")]
    Torrent(Outer),
}

/// What of a request, or of what is stored for it, cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum InputFault {
    #[error("persisted NZB is missing")]
    NzbMissing,
    #[error("invalid persisted NZB: {0}")]
    NzbInvalid(Outer),
    #[error("{0}")]
    ArticleCache(Outer),
    #[error("{0}")]
    Category(Outer),
    #[error("reserved parameter name")]
    ReservedParameter,
    #[error("{0}")]
    Torrent(Outer),
}

/// What of Weaver's own failed.
#[derive(Debug, thiserror::Error)]
pub enum InternalFault {
    #[error("{0}")]
    TaskEnded(JoinError),
    #[error("semantic materialization check worker panicked: {0}")]
    MaterializationCheck(JoinError),
    #[error("semantic promotion check worker panicked: {0}")]
    PromotionCheck(JoinError),
    #[error("working directory claim worker panicked: {0}")]
    DirectoryClaim(JoinError),
    #[error("create active job persistence worker panicked: {0}")]
    JobPersistence(JoinError),
    #[error("admission worker failed: {0}")]
    Admission(JoinError),
    #[error("history delete worker failed: {0}")]
    HistoryDelete(JoinError),
    #[error("history archive worker failed: {0}")]
    HistoryArchive(JoinError),
    #[error("failed to join output folder lookup task: {0}")]
    OutputFolderLookup(JoinError),
    #[error("failed to join working directory lookup task: {0}")]
    WorkingDirLookup(JoinError),
    #[error("failed to join history files lookup task: {0}")]
    HistoryFilesLookup(JoinError),
    #[error("failed to join shared files lookup task: {0}")]
    SharedFilesLookup(JoinError),
    #[error("failed to join history lookup task: {0}")]
    HistoryLookup(JoinError),
    #[error("failed to join history delete task: {0}")]
    HistoryDeleteTask(JoinError),
    #[error("failed to delete history bundles: {0}")]
    HistoryBundles(crate::StateError),
    #[error("could not read what live torrents hold: {0}; nothing listed was removed")]
    LiveTorrentsUnread(Outer),
    /// The journal of a working directory's rename.
    #[error("{0}")]
    RenameJournal(weaver_json::JsonError),
    #[error("I/O error: {0}")]
    WorkingDirRename(WorkingDirRenameFault),
    #[error("server transfer policy registry unavailable")]
    TransferPolicyMissing,
    #[error("proxy runtime unavailable")]
    ProxyRuntimeMissing,
    #[error("server transfer policy reconfiguration task failed: {0}")]
    TransferPolicyTask(JoinError),
    #[error("failed to reconfigure server transfer policies: {0}")]
    TransferPolicy(crate::StateError),
    #[error("{0}")]
    NntpRuntime(Outer),
    #[error("invalid NNTP runtime client supplied for activation")]
    NntpClientForeign,
    #[error("{0}")]
    Torrent(Outer),
}

/// Why a job's working directory is not renamed, or its rename not finished,
/// with nothing wrong on the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum WorkingDirRenameFault {
    /// What is to be renamed is not this job's, or would leave its root.
    #[error("rename directory belongs to another job or root")]
    ForeignDirectory,
    /// The journal names directories other than the job's.
    #[error("rename journal does not belong to this working directory")]
    ForeignJournal,
    /// The directory the journal moves is another job's.
    #[error("rename source belongs to another job")]
    ForeignSource,
    /// What is at the new name does not carry this job's marker.
    #[error("rename destination has a foreign ownership marker")]
    ForeignDestination,
    /// The journal is text, and a name in it is not.
    #[error("path contains invalid UTF-8 characters")]
    NotUnicode,
}

/// Why it is not known which of a job's files a torrent has too.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FilesUnsettled {
    /// The stored torrents' paths are still being indexed: known once that
    /// ends.
    #[error(
        "the entry stays: which of its files another torrent has too is not known until the stored torrents are indexed"
    )]
    Indexing,
    /// The question could not be answered; asking again may.
    #[error(
        "the entry stays: which of its files another torrent has too could not be read; delete it again"
    )]
    Unread,
}
