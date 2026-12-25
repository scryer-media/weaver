// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a job could not be read back to be put in place, a variant per cause.
// The words are made here, where the queue shows them or the log prints them.

use crate::ingest::PersistedNzbError;
use crate::pipeline::graph::restore::GraphRestoreError;
use crate::{SchedulerError, StateError};
use weaver_server_torrent_store::torrents::fault::Shared;

// Why a job's stored NZB was not read back.
#[derive(Debug, thiserror::Error)]
pub enum StoredNzbUnread {
    #[error("stored NZB could not be loaded: {0}")]
    Load(StateError),
    #[error("the job has no stored row")]
    NoRow,
    #[error("the job has no stored NZB")]
    NoNzb,
    #[error("stored NZB could not be parsed: {0}")]
    Parse(PersistedNzbError),
}

// Why what an install reads of a job's rows was not read. One failed read
// answers for each job of its batch.
#[derive(Debug, Clone, thiserror::Error)]
pub enum RowsUnread {
    #[error("its rows were not read")]
    Missing,
    #[error("{0}")]
    Read(Shared<StateError>),
}

// Why the files of a job with no stored outline were not read.
#[derive(Debug, thiserror::Error)]
pub enum UnreadOutline {
    // Its stored NZB is missing or does not parse: the job fails.
    #[error("Cannot recover persisted NZB: {0}")]
    Nzb(PersistedNzbError),
    // The database read failed: the job is blocked, as any read blocks it.
    #[error("{0}")]
    Read(StateError),
    // As a read that failed.
    #[error("the job has no stored row")]
    NoRow,
}

// Why a job is not put in place as it was.
#[derive(Debug, thiserror::Error)]
pub enum NotRestored {
    #[error("{0}")]
    Outline(UnreadOutline),
    #[error("{}", restore_blocked(.0))]
    Restore(Box<RestoreFault>),
}

impl From<RestoreFault> for NotRestored {
    fn from(fault: RestoreFault) -> Self {
        Self::Restore(Box::new(fault))
    }
}

// What of a job's restore could not go through.
#[derive(Debug, thiserror::Error)]
pub enum RestoreFault {
    // At a restart, which reads the job's file rows with its batch.
    #[error("its file state could not be read: {0}")]
    FileState(RowsUnread),
    #[error("{0}")]
    Rows(RowsUnread),
    // A rename of its working directory that was cut short.
    #[error("{0}")]
    WorkingDir(SchedulerError),
    #[error("{0}")]
    StoredNzb(StoredNzbUnread),
    #[error("stored NZB no longer matches the job's files")]
    FilesChanged,
    #[error("{0}")]
    Graph(GraphRestoreError),
    // How far its send to a share had come.
    #[error("{0}")]
    ShareSend(StateError),
}

// What a job's queue entry says while a restore that could not go through
// holds it paused.
pub(crate) fn restore_blocked(error: impl std::fmt::Display) -> String {
    format!("Checkpoint could not be restored: {error}")
}

// Why a job entering the queue window was not read. One failed read of the
// outlines answers for each job of its batch.
#[derive(Debug, Clone, thiserror::Error)]
pub enum ParkedUnread {
    // What the job wrote before could not be waited for.
    #[error("{0}")]
    Queue(Shared<StateError>),
    #[error("database writer queue closed")]
    WriterClosed,
    #[error("{0}")]
    Read(Shared<StateError>),
    #[error("{0}")]
    Nzb(Shared<PersistedNzbError>),
}
