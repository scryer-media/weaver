// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Why work on a torrent did not go through, by cause. The words are made
//! where they are shown.

use super::cross_seed::CrossSeedFailure;
use super::intake::AddError;
use super::restore::{GiveError, UnmadeFault};
use super::{ActionError, NEEDS_DHT};
use crate::StateError;
use crate::torrents::intake::StoreFault;
use crate::torrents::relocate::MoveError;
use std::fmt;
use std::sync::Arc;
use tokio::sync::oneshot::error::RecvError;
use tokio::task::JoinError;

// An error held by each answer it is given to. Its words are the error's
// own, under `Debug` too, so a dump of an answer says no more than the
// answer does. Equal to itself alone.
pub struct Shared<E>(Arc<E>);

impl<E> From<E> for Shared<E> {
    fn from(error: E) -> Self {
        Self(Arc::new(error))
    }
}

impl<E> Clone for Shared<E> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<E> PartialEq for Shared<E> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl<E: fmt::Display> fmt::Display for Shared<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl<E: fmt::Display> fmt::Debug for Shared<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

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
    #[error("{0}")]
    CrossSeed(CrossSeedFailure),
    #[error("the read of the stored torrents ended: {0}")]
    LoadEnded(Shared<JoinError>),
    #[cfg(any(test, feature = "test-support"))]
    #[error("a test failed the read of this page")]
    PageRefused,
    #[error("the move did not finish: {0}")]
    MoveEnded(Shared<JoinError>),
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
    #[error("the torrent was not moved: its pieces could not be set to check again ({0:#})")]
    PiecesKept(Shared<anyhow::Error>),
    #[error("{0:#}")]
    Recheck(Shared<anyhow::Error>),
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
    #[error("{}", weaver_torrent::AddEnded::Duplicate)]
    AddedTwice,
    #[error("{}", NEEDS_DHT)]
    NeedsDht,
    #[error("the session did not return the metainfo")]
    NoMetainfo,
    #[error("the session did not take the torrent")]
    NotTaken,
    #[error("{0:#}")]
    Session(Shared<anyhow::Error>),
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
