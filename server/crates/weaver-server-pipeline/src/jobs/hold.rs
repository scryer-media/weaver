// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a job's queue entry says went wrong with it, a variant per cause: why
// it is held paused with its files kept, or that it failed. The words are
// made here, where the queue shows them and the job's row stores them.

use std::sync::Arc;

use crate::SchedulerError;
use crate::jobs::job_failure::JobFailure;
use crate::jobs::unread::{NotRestored, RowsUnread, restore_blocked};
use crate::pipeline::graph::engine::CheckpointFault;
use crate::pipeline::graph::limits::PolicyUnread;
use weaver_server_base::runtime::panic_trap::Crash;
use weaver_server_torrent_store::torrents::fault::Shared;

#[derive(Debug, Clone, thiserror::Error)]
pub enum JobFault {
    // The job failed: the reason its status carries.
    #[error("{0}")]
    Failed(JobFailure),
    // Its work crashed the daemon, as its crash marker keeps it.
    #[error("{0}")]
    Crashed(Crash),
    // What its restore needed was not read.
    #[error("{0}")]
    NotRestored(Arc<NotRestored>),
    // The rows kept beside its own were not read.
    #[error("state error: database error: {0}")]
    RowsUnread(RowsUnread),
    // It was read, and could not be put in place.
    #[error("{}", restore_blocked(.0))]
    NotInstalled(Shared<SchedulerError>),
    // The database did not take its checkpoint.
    #[error(
        "Checkpoint could not be persisted: {0}. Resolve the storage error and resume to retry; files are retained."
    )]
    CheckpointUnwritten(CheckpointFault),
    // The policy its names are judged by was not read.
    #[error("{0}. Resolve the database error and resume to retry; files are retained.")]
    PolicyUnread(PolicyUnread),
}

impl JobFault {
    // The fault as the job's row keeps it.
    pub(crate) fn failure(&self) -> JobFailure {
        match self {
            Self::Failed(failure) => failure.clone(),
            Self::Crashed(_) | Self::NotRestored(_) | Self::NotInstalled(_) => {
                JobFailure::internal(self)
            }
            Self::RowsUnread(_) | Self::CheckpointUnwritten(_) | Self::PolicyUnread(_) => {
                JobFailure::store_unavailable(self)
            }
        }
    }
}
