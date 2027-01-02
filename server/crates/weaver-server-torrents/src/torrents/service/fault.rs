// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why work on a torrent did not go through, by cause. The words are made
//! where they are shown.

use super::cause::{AddInvalid, EngineFault, NoNetworkCause, RestoreHeld, Sealed};
use super::cross_seed::CrossSeedFailure;
use super::intake::AddError;
use super::restore::{GiveError, RestoreFault, UnmadeFault};
use super::trackers::UNKNOWN_TRACKERS;
use super::{ActionError, NEEDS_DHT};
use crate::StateError;
use crate::jobs::job_failure::{JobFailure, JobFailureCode};
use crate::persistence::error::TorrentRowStoreFault;
use crate::pipeline::graph::leaf::LeafError;
use crate::torrents::admission::Refusal;
use crate::torrents::intake::StoreFault;
use crate::torrents::relocate::MoveError;
use crate::torrents::sessions::RouteDetail;
use crate::torrents::status::{Fault, TorrentDetail};
use crate::torrents::tee::Unrestored;
use tokio::sync::oneshot::error::RecvError;
use tokio::task::JoinError;
pub use weaver_server_torrent_store::torrents::fault::Shared;
use weaver_torrent::{AddEnded, AddFault, RunFault};

// What of Weaver's own failed an action, an add or the load.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum StateFault {
    #[error("{0}")]
    Store(Shared<StateError>),
    // A task did not finish.
    #[error("{0}")]
    Task(Shared<JoinError>),
    // A queued write went without an answer.
    #[error("{0}")]
    Unanswered(RecvError),
    // Whether a tracker change was stored is not known.
    #[error("database error: {}", UNKNOWN_TRACKERS)]
    TrackersUnknown,
    #[error("{0}")]
    CrossSeed(CrossSeedFailure),
    #[error("the read of the stored torrents ended: {0}")]
    LoadEnded(Shared<JoinError>),
    #[cfg(any(test, feature = "test-support"))]
    #[error("a test failed the read of this page")]
    PageRefused,
    #[error("the move did not finish: {0}")]
    MoveEnded(Shared<JoinError>),
    #[error("the recheck did not begin: {0}")]
    RecheckEnded(Shared<JoinError>),
    #[error("the rename did not finish: {0}")]
    RenameEnded(Shared<JoinError>),
    #[error("the removal did not finish: {0}")]
    RemovalEnded(Shared<JoinError>),
    #[error("the torrent's directory has no name")]
    DirUnnamed,
    // Where its files are could not be read, for what it holds.
    #[error("database error: {0}")]
    HeldUnread(Box<ActionError>),
    #[error("the torrent was not moved: what it holds there could not be recorded ({0})")]
    MoveUnheld(Box<StateFault>),
    #[error("the torrent was not renamed: what it holds there could not be recorded ({0})")]
    RenameUnheld(Box<StateFault>),
    #[error("the torrent was not moved: its pieces could not be set to check again ({0})")]
    PiecesKept(Shared<RunFault>),
    #[error("{0}")]
    Recheck(Shared<RunFault>),
    // Its store did not forget its pieces, with no session to ask.
    #[error("{0:#}")]
    StoreRecheck(Shared<anyhow::Error>),
    #[error("the torrent's move failed, and it stays where it was: {0}")]
    MoveFailed(Shared<MoveError>),
    #[error("the torrent was not removed: its removal could not be recorded ({0})")]
    RemovalUnmarked(Shared<StateError>),
    #[error("the torrent's names for its new folder could not be read: {0}")]
    NamesEnded(Shared<JoinError>),
    // Its metainfo did not read, for the names a folder would keep.
    #[error("the torrent's names for its new folder could not be read: {0}")]
    NamesUnread(Box<AddError>),
    // Bytes did not copy out of its side store.
    #[error("{0}")]
    Relevel(Shared<std::io::Error>),
    #[error("could not make the torrent's download folder: {0}")]
    DownloadFolder(Shared<std::io::Error>),
    #[error("could not make the torrent's directory: {0}")]
    Directory(Shared<std::io::Error>),
}

impl From<StateError> for StateFault {
    fn from(error: StateError) -> Self {
        Self::Store(error.into())
    }
}

impl From<JoinError> for StateFault {
    fn from(error: JoinError) -> Self {
        Self::Task(error.into())
    }
}

impl From<RecvError> for StateFault {
    fn from(error: RecvError) -> Self {
        Self::Unanswered(error)
    }
}

// Why a torrent cannot go on and leaves as a failed job.
#[derive(Debug, thiserror::Error)]
pub enum FailCause {
    // Its store did not take a piece.
    #[error("{0}")]
    Write(StoreFault),
    #[error("{0}")]
    Metainfo(GiveError),
    // Another add of it, by its other hash, goes on.
    #[error("{}", AddEnded::Duplicate)]
    AddedTwice,
    #[error("{}", NEEDS_DHT)]
    NeedsDht,
    #[error("the session did not return the metainfo")]
    NoMetainfo,
    #[error("the session did not take the torrent")]
    NotTaken,
    #[error("{0}")]
    Session(AddFault),
    // Its metainfo was refused.
    #[error("{0}")]
    Refused(AddError),
    #[error("{0}")]
    Unmade(UnmadeFault),
    #[cfg(any(test, feature = "test-support"))]
    #[error("{0}")]
    Test(&'static str),
}

#[cfg(any(test, feature = "test-support"))]
impl From<&'static str> for FailCause {
    fn from(why: &'static str) -> Self {
        Self::Test(why)
    }
}

// The code of each cause a torrent fails for, or is held stopped for. One
// `match` for each type a cause holds, so a new cause is given its code here
// and nowhere else.

impl FailCause {
    // The failure the torrent's job ends with, in the cause's own words.
    pub fn job_failure(&self) -> JobFailure {
        JobFailure::of(self.code(), self)
    }

    pub fn code(&self) -> JobFailureCode {
        match self {
            Self::Write(fault) => of_chain(fault.error()).unwrap_or(JobFailureCode::DiskError),
            Self::Metainfo(error) => of_give(error),
            Self::AddedTwice => JobFailureCode::TorrentConflict,
            Self::NeedsDht | Self::NoMetainfo => JobFailureCode::TorrentMetadataMissing,
            Self::NotTaken => JobFailureCode::TorrentSessionFailed,
            Self::Session(fault) => of_session_add(fault),
            Self::Refused(error) => of_add(error),
            Self::Unmade(fault) => of_unmade(fault),
            #[cfg(any(test, feature = "test-support"))]
            Self::Test(_) => JobFailureCode::TorrentFailed,
        }
    }
}

impl TorrentDetail {
    // The code of what a torrent says went wrong with it.
    pub fn code(&self) -> JobFailureCode {
        match self {
            Self::Fault(Fault::Engine(fault)) => match fault {
                EngineFault::Session(weaver_torrent::TorrentFault::Stopped(error)) => {
                    of_session(error.as_ref())
                }
                EngineFault::Run(fault) => of_run(fault.as_ref()),
                EngineFault::Session(weaver_torrent::TorrentFault::NoState)
                | EngineFault::Unsaid => JobFailureCode::TorrentSessionFailed,
                EngineFault::RestoreHeld(held) => of_held(held),
            },
            Self::Fault(Fault::RestoreHeld(held)) => of_held(held),
            Self::Fault(Fault::MoveFailed(_)) => JobFailureCode::MoveFailed,
            Self::CopyFailed => JobFailureCode::DiskError,
            Self::CopyFailedWith(error) => JobFailureCode::of_io(error.as_ref()),
            Self::Route(detail) => match detail {
                RouteDetail::Down(_)
                | RouteDetail::Leg(_)
                | RouteDetail::Blocklist(_)
                | RouteDetail::Hop(_) => JobFailureCode::TorrentNoRoute,
                RouteDetail::StateDirectory(error) => JobFailureCode::of_io(error),
                RouteDetail::StoredPorts(_) | RouteDetail::Session(_) => {
                    JobFailureCode::TorrentSessionFailed
                }
            },
            // Another torrent has the files too: nothing of its own failed.
            Self::Linked(_) | Self::ListedByAnother { .. } => JobFailureCode::TorrentFailed,
        }
    }
}

// The code of the first i/o error behind `error`, if there is one.
fn of_chain(error: &anyhow::Error) -> Option<JobFailureCode> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<std::io::Error>())
        .map(JobFailureCode::of_io)
}

// The engine's error is its own; an i/o error in it is the disk's.
fn of_session(error: &anyhow::Error) -> JobFailureCode {
    of_chain(error).unwrap_or(JobFailureCode::TorrentSessionFailed)
}

// Why its session did not add a torrent. What the engine knows of its own is
// the session's failure; an i/o error behind it is the disk's.
fn of_session_add(fault: &AddFault) -> JobFailureCode {
    match fault {
        AddFault::Ended(AddEnded::Duplicate) => JobFailureCode::TorrentConflict,
        AddFault::Start(fault) => of_run(fault),
        AddFault::Magnet(error)
        | AddFault::Download(error)
        | AddFault::Metainfo(error)
        | AddFault::Metadata(error)
        | AddFault::Hook(error)
        | AddFault::Checkpoint(error)
        | AddFault::PiecePriorities(error)
        | AddFault::SslCertificate(error)
        | AddFault::SslIdentity(error)
        | AddFault::Persistence(error)
        | AddFault::Storage(error) => of_session(error),
        AddFault::Ended(AddEnded::Taken)
        | AddFault::UnsupportedUrl(_)
        | AddFault::DownloadStatus { .. }
        | AddFault::DownloadTooLarge { .. }
        | AddFault::NameLeavesFolder
        | AddFault::NoFolderName
        | AddFault::NoPeerSource
        | AddFault::PeersEnded
        | AddFault::FilesNamedTwice
        | AddFault::FileRegex(_)
        | AddFault::NoFileMatches
        | AddFault::FileOutOfRange(_)
        | AddFault::LevelsAndFiles
        | AddFault::LevelCount { .. }
        | AddFault::FolderNamedTwice
        | AddFault::SessionClosed(_) => JobFailureCode::TorrentSessionFailed,
    }
}

// Why its session did not change its run, as `of_session_add` tells it.
fn of_run(fault: &RunFault) -> JobFailureCode {
    match fault {
        RunFault::Storage(error)
        | RunFault::NotForgotten(error)
        | RunFault::NotEnded(error)
        | RunFault::Check(error) => of_session(error),
        RunFault::AlreadyLive
        | RunFault::AlreadyPaused
        | RunFault::InError
        | RunFault::NoState
        | RunFault::SessionStopping
        | RunFault::SessionGone
        | RunFault::SessionGoneForCheck
        | RunFault::CheckNotStopped
        | RunFault::NoMetadata => JobFailureCode::TorrentSessionFailed,
    }
}

fn of_give(error: &GiveError) -> JobFailureCode {
    match error {
        GiveError::Levels(error) => of_state(error),
        GiveError::MakerStopped(_) | GiveError::StorePanicked => JobFailureCode::Internal,
        GiveError::Store(fault) => of_unmade(fault),
    }
}

fn of_unmade(fault: &UnmadeFault) -> JobFailureCode {
    match fault {
        UnmadeFault::Files(error) | UnmadeFault::SideStore(error) => JobFailureCode::of_io(error),
        UnmadeFault::Held(fault) => of_restore(fault),
        UnmadeFault::Panicked => JobFailureCode::Internal,
    }
}

fn of_restore(fault: &RestoreFault) -> JobFailureCode {
    match fault {
        RestoreFault::Store(error) | RestoreFault::Rows(error) => of_state(error),
        RestoreFault::Listers(error) | RestoreFault::Folder(error) => JobFailureCode::of_io(error),
        RestoreFault::Rebuild(unrestored) => match unrestored {
            Unrestored::Rows(_) => JobFailureCode::StoreUnavailable,
            Unrestored::Job(_) => JobFailureCode::Internal,
            Unrestored::Storage(LeafError::Io { source, .. }) => JobFailureCode::of_io(source),
        },
    }
}

fn of_held(held: &RestoreHeld) -> JobFailureCode {
    match held {
        RestoreHeld::Waits(fault) => of_restore(fault.as_ref()),
        RestoreHeld::Sealed(Sealed::Unopened(..)) => JobFailureCode::SecretUnreadable,
        RestoreHeld::Sealed(Sealed::UnknownTrackers) => JobFailureCode::TorrentTrackerFailed,
        RestoreHeld::Crashed(_) => JobFailureCode::Internal,
    }
}

fn of_add(error: &AddError) -> JobFailureCode {
    match error {
        AddError::Invalid(invalid) => match invalid {
            AddInvalid::NotATorrent
            | AddInvalid::Metainfo(_)
            | AddInvalid::Unread(_)
            | AddInvalid::MagnetTooLong
            | AddInvalid::NotAMagnet(_) => JobFailureCode::TorrentInvalid,
            AddInvalid::SaveFolder(_)
            | AddInvalid::IncompleteFolder(_)
            | AddInvalid::Place(_)
            | AddInvalid::NoCategory(_) => JobFailureCode::TorrentFolderUnusable,
            #[cfg(any(test, feature = "test-support"))]
            AddInvalid::Test(_) => JobFailureCode::TorrentFailed,
        },
        AddError::Refused(refusal) => match refusal {
            Refusal::Executable(_) => JobFailureCode::UnwantedContent,
            Refusal::Unnamed => JobFailureCode::TorrentInvalid,
            Refusal::Removing(_) | Refusal::FilesLeaving(_) => JobFailureCode::TorrentConflict,
        },
        AddError::Duplicate(_) | AddError::EndedFor(_) => JobFailureCode::TorrentConflict,
        AddError::NoNetwork(cause) => match cause {
            NoNetworkCause::NeedsDht => JobFailureCode::TorrentMetadataMissing,
            #[cfg(any(test, feature = "test-support"))]
            NoNetworkCause::Test(_) => JobFailureCode::TorrentFailed,
        },
        AddError::Off => JobFailureCode::TorrentSessionFailed,
        AddError::State(fault) => of_fault(fault),
        AddError::Forbidden(_) => JobFailureCode::TorrentFolderUnusable,
    }
}

fn of_fault(fault: &StateFault) -> JobFailureCode {
    match fault {
        StateFault::Store(error) | StateFault::RemovalUnmarked(error) => of_state(error.as_ref()),
        StateFault::Task(_)
        | StateFault::Unanswered(_)
        | StateFault::LoadEnded(_)
        | StateFault::MoveEnded(_)
        | StateFault::RecheckEnded(_)
        | StateFault::RenameEnded(_)
        | StateFault::RemovalEnded(_)
        | StateFault::NamesEnded(_)
        | StateFault::DirUnnamed => JobFailureCode::Internal,
        StateFault::TrackersUnknown => JobFailureCode::TorrentTrackerFailed,
        StateFault::CrossSeed(failure) => match failure {
            CrossSeedFailure::Store => JobFailureCode::StoreUnavailable,
            CrossSeedFailure::Stopped => JobFailureCode::Internal,
            CrossSeedFailure::Folder => JobFailureCode::TorrentFolderUnusable,
            CrossSeedFailure::Trackers => JobFailureCode::TorrentTrackerFailed,
        },
        #[cfg(any(test, feature = "test-support"))]
        StateFault::PageRefused => JobFailureCode::StoreUnavailable,
        StateFault::HeldUnread(error) => match error.as_ref() {
            ActionError::State(fault) => of_fault(fault),
            ActionError::NotFound(_)
            | ActionError::UnmetGoal(_)
            | ActionError::Invalid(_)
            | ActionError::Forbidden(_)
            | ActionError::Rename(_)
            | ActionError::Conflict(_)
            | ActionError::Moving
            | ActionError::Unanswered(_)
            | ActionError::Stopping => JobFailureCode::StoreUnavailable,
        },
        StateFault::NamesUnread(error) => of_add(error),
        StateFault::MoveUnheld(fault) | StateFault::RenameUnheld(fault) => of_fault(fault),
        StateFault::PiecesKept(fault) | StateFault::Recheck(fault) => of_run(fault.as_ref()),
        StateFault::StoreRecheck(error) => of_session(error.as_ref()),
        StateFault::MoveFailed(_) => JobFailureCode::MoveFailed,
        StateFault::Relevel(error)
        | StateFault::DownloadFolder(error)
        | StateFault::Directory(error) => JobFailureCode::of_io(error.as_ref()),
    }
}

fn of_state(error: &StateError) -> JobFailureCode {
    match error {
        StateError::Io(error) => JobFailureCode::of_io(error),
        StateError::OutOfSpace(_) => JobFailureCode::DiskFull,
        StateError::TaskEnded(_) => JobFailureCode::Internal,
        StateError::TorrentRow(
            TorrentRowStoreFault::TrackerUnread { .. } | TorrentRowStoreFault::WebSeedUnread(_),
        ) => JobFailureCode::SecretUnreadable,
        StateError::TorrentRow(
            TorrentRowStoreFault::NotValid { .. }
            | TorrentRowStoreFault::JobId(_)
            | TorrentRowStoreFault::PastRange(_)
            | TorrentRowStoreFault::PolicyUnwritable(_)
            | TorrentRowStoreFault::TooManyPendingWebSeeds { .. }
            | TorrentRowStoreFault::WebSeedTooLong { .. }
            | TorrentRowStoreFault::CrossSeedUnplaced
            | TorrentRowStoreFault::NoInfohash
            | TorrentRowStoreFault::NoRowForMove
            | TorrentRowStoreFault::PathDigest
            | TorrentRowStoreFault::FileOutOfRange(_)
            | TorrentRowStoreFault::TooManyPeers { .. }
            | TorrentRowStoreFault::MetainfoTooLarge { .. }
            | TorrentRowStoreFault::NoKey
            | TorrentRowStoreFault::KeyInMemory,
        )
        | StateError::Database(_)
        | StateError::Conflict(_)
        | StateError::Refused(_)
        | StateError::I2p(_)
        | StateError::Network(_)
        | StateError::Torrent(_)
        | StateError::ApiKey(_)
        | StateError::Server(_)
        | StateError::Schedule(_)
        | StateError::Confirmation(_)
        | StateError::Routing(_)
        | StateError::Vpn(_)
        | StateError::Share(_)
        | StateError::Setting(_)
        | StateError::Seal(_)
        | StateError::FeedVerdict(_)
        | StateError::Script(_)
        | StateError::NoRandomBytes(_) => JobFailureCode::StoreUnavailable,
    }
}
