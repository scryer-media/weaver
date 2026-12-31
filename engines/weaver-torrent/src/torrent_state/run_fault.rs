// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::Arc;

/// Why a torrent's run did not change as asked: started, paused, or its
/// pieces forgotten and checked again.
///
/// A cause that holds an error keeps it whole, with what was being done
/// when it came ([`Self::cause`]); its words are that error's, down its
/// chain.
#[derive(Debug, Clone, thiserror::Error)]
pub enum RunFault {
    #[error("torrent is already live")]
    AlreadyLive,
    #[error("torrent is already paused")]
    AlreadyPaused,
    /// An error stopped it: it has no run to pause.
    #[error("can't pause torrent in error state")]
    InError,
    /// It was read between two states: a bug.
    #[error("bug: torrent is in empty state")]
    NoState,
    /// The session has begun to stop, and starts no run.
    #[error("the session is stopping")]
    SessionStopping,
    /// The session is gone, for a start.
    #[error("session is dead, cannot start torrent")]
    SessionGone,
    /// The session is gone, for a check.
    #[error("session is dead, cannot check the torrent again")]
    SessionGoneForCheck,
    /// The session stopped before the check under way did: nothing is
    /// forgotten.
    #[error("the session stopped while the torrent's check was being stopped")]
    CheckNotStopped,
    #[error("the torrent has no metadata to check")]
    NoMetadata,
    /// The storage did not open the torrent's files again.
    #[error("{0:#}")]
    Storage(Arc<anyhow::Error>),
    /// The storage did not forget its pieces.
    #[error("{0:#}")]
    NotForgotten(Arc<anyhow::Error>),
    /// The run did not end whole: a bug, or its storage was not given up.
    #[error("{0:#}")]
    NotEnded(Arc<anyhow::Error>),
    /// The check of the torrent's files failed.
    #[error("{0:?}")]
    Check(Arc<anyhow::Error>),
}

impl RunFault {
    /// The storage's or the check's own error, where one is behind it.
    pub fn cause(&self) -> Option<&anyhow::Error> {
        match self {
            Self::Storage(error)
            | Self::NotForgotten(error)
            | Self::NotEnded(error)
            | Self::Check(error) => Some(error),
            Self::AlreadyLive
            | Self::AlreadyPaused
            | Self::InError
            | Self::NoState
            | Self::SessionStopping
            | Self::SessionGone
            | Self::SessionGoneForCheck
            | Self::CheckNotStopped
            | Self::NoMetadata => None,
        }
    }

    // What a torrent stopped by it says it stopped on: the error itself
    // where there is one.
    pub(super) fn stopped_on(self) -> Arc<anyhow::Error> {
        match self {
            Self::Storage(error)
            | Self::NotForgotten(error)
            | Self::NotEnded(error)
            | Self::Check(error) => error,
            Self::AlreadyLive
            | Self::AlreadyPaused
            | Self::InError
            | Self::NoState
            | Self::SessionStopping
            | Self::SessionGone
            | Self::SessionGoneForCheck
            | Self::CheckNotStopped
            | Self::NoMetadata => Arc::new(self.into()),
        }
    }
}
