// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a job's delivery was refused, did not start, or stopped. Each cause
// words itself once, as the job's failure reason and the log read it.

use std::io;
use std::path::PathBuf;

use tokio::task::JoinError;

use crate::StateError;
use crate::jobs::job_failure::JobFailure;
use crate::persistence::error::WriteFailed;
use crate::pipeline::graph::job::StorageInUse;
use weaver_server_base::jobs::ids::JobId;

// The directories a delivery is taken from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryRoot {
    Working,
    Staging,
}

impl std::fmt::Display for DeliveryRoot {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Working => "working",
            Self::Staging => "staging",
        })
    }
}

// What the scan before a move found it may not publish, or could not read.
#[derive(Debug, thiserror::Error)]
pub enum DeliverySourceFault {
    #[error("no delivery source exists at {}", .0.display())]
    NoSource(PathBuf),
    #[error("could not inspect delivery root {}: {source}", path.display())]
    RootUnread { path: PathBuf, source: io::Error },
    #[error("unsafe delivery root {}", .0.display())]
    UnsafeRoot(PathBuf),
    #[error("could not inspect delivery entry {}: {source}", path.display())]
    EntryUnread { path: PathBuf, source: io::Error },
    #[error("could not inspect delivery directory {}: {source}", path.display())]
    DirectoryUnread { path: PathBuf, source: io::Error },
    #[error("unsafe delivery link or reparse point at {root}/{}", path.display())]
    Link { root: DeliveryRoot, path: PathBuf },
    #[error("unsupported delivery entry at {root}/{}", path.display())]
    Unsupported { root: DeliveryRoot, path: PathBuf },
    // The policy fails a job for a file of this name: its path in the
    // delivery, `/`-separated.
    #[error("{}", crate::post_processing::model::unwanted_extension_reason(.0))]
    UnwantedExtension(String),
    #[error("could not remove {root}/{}, which has an unwanted extension: {source}", path.display())]
    FileNotRemoved {
        root: DeliveryRoot,
        path: PathBuf,
        source: io::Error,
    },
    #[error("could not remove {root}/{}, which the unwanted files left empty: {source}", path.display())]
    FolderNotRemoved {
        root: DeliveryRoot,
        path: PathBuf,
        source: io::Error,
    },
}

impl DeliverySourceFault {
    fn failure(&self) -> JobFailure {
        match self {
            Self::NoSource(_) => JobFailure::move_failed(self),
            Self::RootUnread { source, .. }
            | Self::EntryUnread { source, .. }
            | Self::DirectoryUnread { source, .. }
            | Self::FileNotRemoved { source, .. }
            | Self::FolderNotRemoved { source, .. } => JobFailure::of_move_io(source, self),
            Self::UnsafeRoot(_) | Self::Link { .. } | Self::Unsupported { .. } => {
                JobFailure::unsafe_delivery(self)
            }
            Self::UnwantedExtension(_) => JobFailure::unwanted_content(self),
        }
    }
}

// Why a delivery may not be published: what it holds, or where it goes, is
// not safe.
#[derive(Debug, thiserror::Error)]
pub enum UnsafeDelivery {
    #[error("{0}")]
    ScriptDirectory(crate::post_processing::effects::ScriptDirectoryFault),
    #[error("script final directory changed after reservation")]
    ScriptDirectoryChanged,
    #[error(transparent)]
    Source(#[from] DeliverySourceFault),
    #[error("claimed complete destination changed before publication: {}", .0.display())]
    DestinationChanged(PathBuf),
    #[error("claimed complete directory was populated before publication: {}", .0.display())]
    DestinationFilled(PathBuf),
}

impl UnsafeDelivery {
    pub fn failure(&self) -> JobFailure {
        match self {
            Self::Source(source) => source.failure(),
            Self::ScriptDirectory(_)
            | Self::ScriptDirectoryChanged
            | Self::DestinationChanged(_)
            | Self::DestinationFilled(_) => JobFailure::unsafe_delivery(self),
        }
    }
}

// Why one entry of a delivery did not reach the destination.
#[derive(Debug)]
pub enum EntryFault {
    // Neither the rename nor the copy that stands in for it worked.
    Refused { rename: io::Error, copy: io::Error },
    TaskEnded(JoinError),
}

// One entry of a delivery that did not move, by its name in the source.
#[derive(Debug)]
pub struct UnmovedEntry {
    pub name: String,
    pub fault: EntryFault,
}

impl std::fmt::Display for UnmovedEntry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = &self.name;
        match &self.fault {
            EntryFault::Refused { rename, copy } => write!(
                formatter,
                "{name}: rename failed: {rename}; fallback failed: {copy}"
            ),
            EntryFault::TaskEnded(error) => write!(formatter, "{name}: move task failed: {error}"),
        }
    }
}

// The entries of a delivery that did not move: how many, and the first.
#[derive(Debug)]
pub struct EntriesUnmoved {
    pub count: usize,
    pub first: UnmovedEntry,
}

impl std::fmt::Display for EntriesUnmoved {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "failed to move {} entr{} to complete directory: {}",
            self.count,
            if self.count == 1 { "y" } else { "ies" },
            self.first
        )
    }
}

// The database did not take the row that says the move began.
#[derive(Debug, thiserror::Error)]
#[error("could not record the move before starting it: {0}")]
pub struct MoveNotRecorded(pub WriteFailed);

// Why a move that may be published could not be made.
#[derive(Debug, thiserror::Error)]
pub enum MoveFault {
    #[error("script final directory {} does not exist", .0.display())]
    ScriptDirectoryMissing(PathBuf),
    #[error("script destination validation worker failed: {0}")]
    ScriptCheckEnded(JoinError),
    #[error(transparent)]
    NotRecorded(MoveNotRecorded),
    #[error("could not load unacceptable extension policy: {0}")]
    PolicyReadEnded(JoinError),
    #[error("could not load unacceptable extension policy: {0}")]
    PolicyUnread(StateError),
    #[error("delivery security scan worker failed: {0}")]
    ScanEnded(JoinError),
    #[error("could not inspect claimed complete directory {}: {source}", path.display())]
    DestinationUnread { path: PathBuf, source: io::Error },
    #[error("{0}")]
    Entries(EntriesUnmoved),
    #[error("could not set ownership and modes of {}: {source}", path.display())]
    OwnershipNotSet { path: PathBuf, source: io::Error },
    #[error("ownership and mode worker failed for {}: {error}", path.display())]
    OwnershipEnded { path: PathBuf, error: JoinError },
}

impl MoveFault {
    pub fn failure(&self) -> JobFailure {
        match self {
            Self::ScriptDirectoryMissing(_) => JobFailure::move_failed(self),
            Self::DestinationUnread { source, .. } | Self::OwnershipNotSet { source, .. } => {
                JobFailure::of_move_io(source, self)
            }
            Self::Entries(unmoved) => match &unmoved.first.fault {
                EntryFault::Refused { copy, .. } => JobFailure::of_move_io(copy, self),
                EntryFault::TaskEnded(_) => JobFailure::internal(self),
            },
            Self::NotRecorded(_) | Self::PolicyUnread(_) => JobFailure::store_unavailable(self),
            Self::ScriptCheckEnded(_)
            | Self::PolicyReadEnded(_)
            | Self::ScanEnded(_)
            | Self::OwnershipEnded { .. } => JobFailure::internal(self),
        }
    }
}

// What a move found no room for.
#[derive(Debug, thiserror::Error)]
pub enum MoveNoRoom {
    // Booked before anything was written.
    #[error("the disk of {} has no room above its reserve for the {bytes} bytes the move copies", dest.display())]
    Reserve { dest: PathBuf, bytes: u64 },
    #[error("{0}")]
    Entries(EntriesUnmoved),
}

// Why no directory could be claimed for a delivery.
#[derive(Debug, thiserror::Error)]
pub enum ClaimFault {
    #[error("{0}")]
    Category(weaver_server_settings::categories::CompletionParentError),
    #[error("failed to reserve a complete directory under {}: {source}", parent.display())]
    NotReserved { parent: PathBuf, source: io::Error },
}

impl ClaimFault {
    pub fn failure(&self) -> JobFailure {
        match self {
            Self::Category(_) => JobFailure::move_failed(self),
            Self::NotReserved { source, .. } => JobFailure::of_move_io(source, self),
        }
    }
}

// Payload files nothing delivered and nothing accounts for.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "{} payload file(s) were never delivered and no verification, repair or discard accounts for them ({declared_bytes} declared bytes): {}",
    names.len(),
    names.join(", ")
)]
pub struct Undelivered {
    pub names: Vec<String>,
    pub declared_bytes: u64,
}

// Why a final move did not start.
#[derive(Debug, thiserror::Error)]
pub enum MoveNotStarted {
    #[error(transparent)]
    Undelivered(#[from] Undelivered),
    #[error(transparent)]
    StorageInUse(#[from] StorageInUse),
    #[error("job {} not found for final move", job_id.0)]
    JobGone { job_id: JobId },
    // What the job's scripts asked for could not be read.
    #[error(transparent)]
    ScriptEffectsUnread(StateError),
    #[error("script job disappeared before final move")]
    ScriptJobGone,
    #[error("script final directory is reserved by another job")]
    ScriptDirectoryTaken,
    #[error(transparent)]
    NotClaimed(ClaimFault),
}

impl MoveNotStarted {
    pub fn failure(&self) -> JobFailure {
        match self {
            Self::Undelivered(_) => JobFailure::missing_articles(self),
            Self::StorageInUse(_) | Self::JobGone { .. } | Self::ScriptJobGone => {
                JobFailure::internal(self)
            }
            Self::ScriptEffectsUnread(_) => JobFailure::store_unavailable(self),
            Self::ScriptDirectoryTaken => JobFailure::move_failed(self),
            Self::NotClaimed(fault) => fault.failure(),
        }
    }
}

// Why a move that had begun could not go on after a restart or a wait.
#[derive(Debug, thiserror::Error)]
pub enum MoveNotResumed {
    #[error("could not find what is left to move after a restart: {0}")]
    SourceUnread(io::Error),
    #[error("neither the working directory nor the destination {} survived the restart", .0.display())]
    BothGone(PathBuf),
    #[error("the destination {} of an interrupted move is gone", .0.display())]
    DestinationGone(PathBuf),
    #[error("could not make the destination {} again: {source}", path.display())]
    DestinationNotRemade { path: PathBuf, source: io::Error },
}

impl MoveNotResumed {
    pub fn failure(&self) -> JobFailure {
        match self {
            Self::SourceUnread(source) | Self::DestinationNotRemade { source, .. } => {
                JobFailure::of_move_io(source, self)
            }
            Self::BothGone(_) | Self::DestinationGone(_) => JobFailure::move_failed(self),
        }
    }
}
