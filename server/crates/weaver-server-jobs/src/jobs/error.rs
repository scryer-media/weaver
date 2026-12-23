// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_base::jobs::ids::JobId;

// Errors that can occur within the scheduler.
#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    #[error("job {0} not found")]
    JobNotFound(JobId),

    #[error("job {0} already exists")]
    JobExists(JobId),

    #[error("{0}")]
    Conflict(String),

    #[error("semantic candidate was superseded before materialization")]
    SemanticSuperseded,

    #[error("{0}")]
    InvalidInput(String),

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
    Internal(String),

    #[error("{0}")]
    Other(String),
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
