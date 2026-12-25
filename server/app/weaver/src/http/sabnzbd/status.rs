// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Which of SABnzbd's two lists a job is in, and under which status.

use weaver_server_api::{QueueItemState, QueueStateFacts, queue_item_state};
use weaver_server_core::jobs::job_failure::JobFailureCode;
use weaver_server_core::jobs::model::HistoryStatus;
use weaver_server_core::jobs::wait_reason::WaitCode;
use weaver_server_core::pipeline::queue::paging::JobView;
use weaver_server_core::{JobInfo, JobStatus, RunState};

// A status of the queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Waiting {
    Grabbing,
    Queued,
    Paused,
    Checking,
    Downloading,
    Fetching,
    Propagating,
}

impl Waiting {
    const ALL: [Self; 7] = [
        Self::Grabbing,
        Self::Queued,
        Self::Paused,
        Self::Checking,
        Self::Downloading,
        Self::Fetching,
        Self::Propagating,
    ];

    pub(super) fn word(self) -> &'static str {
        match self {
            Self::Grabbing => "Grabbing",
            Self::Queued => "Queued",
            Self::Paused => "Paused",
            Self::Checking => "Checking",
            Self::Downloading => "Downloading",
            Self::Fetching => "Fetching",
            Self::Propagating => "Propagating",
        }
    }

    pub(super) fn of_word(word: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|status| status.word() == word)
    }

    // Whether the job's bytes count toward what the queue has left.
    pub(super) fn counts(self) -> bool {
        match self {
            Self::Paused | Self::Checking => false,
            Self::Grabbing
            | Self::Queued
            | Self::Downloading
            | Self::Fetching
            | Self::Propagating => true,
        }
    }

    // Whether the job's bytes are on their way, so it has a time left.
    pub(super) fn moves(self) -> bool {
        match self {
            Self::Queued | Self::Downloading | Self::Fetching => true,
            Self::Grabbing | Self::Paused | Self::Checking | Self::Propagating => false,
        }
    }
}

// A status of the history: a stage of the work after the download, or an end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Past {
    Queued,
    Verifying,
    Repairing,
    Extracting,
    Moving,
    Running,
    Completed,
    Failed,
}

impl Past {
    const ALL: [Self; 8] = [
        Self::Queued,
        Self::Verifying,
        Self::Repairing,
        Self::Extracting,
        Self::Moving,
        Self::Running,
        Self::Completed,
        Self::Failed,
    ];

    pub(super) fn word(self) -> &'static str {
        match self {
            Self::Queued => "Queued",
            Self::Verifying => "Verifying",
            Self::Repairing => "Repairing",
            Self::Extracting => "Extracting",
            Self::Moving => "Moving",
            Self::Running => "Running",
            Self::Completed => "Completed",
            Self::Failed => "Failed",
        }
    }

    pub(super) fn of_word(word: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|status| status.word() == word)
    }

    // The status of a kept row. SABnzbd forgets a job deleted from its
    // queue, so a cancelled one has none; a job delivered in part is a
    // failed one, as the NZBGet facade has it.
    pub(super) fn of_ended(status: HistoryStatus) -> Option<Self> {
        match status {
            HistoryStatus::Complete => Some(Self::Completed),
            HistoryStatus::Partial | HistoryStatus::Failed => Some(Self::Failed),
            HistoryStatus::Cancelled => None,
        }
    }

    // The kept statuses listed under this one.
    pub(super) fn kept(self) -> &'static [HistoryStatus] {
        match self {
            Self::Completed => &[HistoryStatus::Complete],
            Self::Failed => &[HistoryStatus::Partial, HistoryStatus::Failed],
            Self::Queued
            | Self::Verifying
            | Self::Repairing
            | Self::Extracting
            | Self::Moving
            | Self::Running => &[],
        }
    }
}

// Where a job of the queue is listed. A job leaves SABnzbd's queue for its
// history when the work after its download starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Place {
    Queue(Waiting),
    Working(Past),
    Ended(Past),
}

pub(super) fn place_of_view(view: &JobView<'_>) -> Place {
    place(QueueStateFacts::of_view(view))
}

pub(super) fn place_of_job(job: &JobInfo) -> Place {
    place(QueueStateFacts::of_job(job))
}

fn place(facts: QueueStateFacts<'_>) -> Place {
    let status = facts.status;
    let propagating = facts.download_wait == Some(WaitCode::Propagation);
    let paused = facts.run_state == RunState::Paused;
    let state = queue_item_state(facts);
    match state {
        QueueItemState::Completed => return Place::Ended(Past::Completed),
        QueueItemState::Failed => return Place::Ended(Past::Failed),
        QueueItemState::AwaitingQueueScripts
        | QueueItemState::Queued
        | QueueItemState::Downloading
        | QueueItemState::FetchingRepairData
        | QueueItemState::FinalizingDownload
        | QueueItemState::FetchingMetadata
        | QueueItemState::Stalled
        | QueueItemState::Checking
        | QueueItemState::Verifying
        | QueueItemState::CheckingFiles
        | QueueItemState::Repairing
        | QueueItemState::Extracting
        | QueueItemState::Finalizing
        | QueueItemState::PostProcessing
        | QueueItemState::Paused
        | QueueItemState::Seeding => {}
    }
    let waiting = match status {
        JobStatus::Paused => Waiting::Paused,
        JobStatus::AwaitingQueueScripts | JobStatus::Queued => Waiting::Queued,
        JobStatus::Downloading | JobStatus::Stalled => Waiting::Downloading,
        JobStatus::Checking | JobStatus::CheckingFiles => Waiting::Checking,
        JobStatus::FetchingMetadata => Waiting::Grabbing,
        JobStatus::Verifying => return Place::Working(Past::Verifying),
        JobStatus::Repairing => return Place::Working(Past::Repairing),
        JobStatus::Extracting => return Place::Working(Past::Extracting),
        JobStatus::Moving | JobStatus::Sending => return Place::Working(Past::Moving),
        JobStatus::PostProcessing => return Place::Working(Past::Running),
        JobStatus::QueuedRepair | JobStatus::QueuedExtract | JobStatus::QueuedPostProcessing => {
            return Place::Working(Past::Queued);
        }
        JobStatus::Complete | JobStatus::Seeding => return Place::Ended(Past::Completed),
        JobStatus::Partial | JobStatus::Failed { .. } => return Place::Ended(Past::Failed),
    };
    Place::Queue(if paused {
        Waiting::Paused
    } else if propagating {
        Waiting::Propagating
    } else if state == QueueItemState::FetchingRepairData {
        Waiting::Fetching
    } else {
        waiting
    })
}

// What a failed job says of itself. SABnzbd's clients read its own words for
// a password and a full disk, so those two causes are said in them; any other
// is said in the job's words, or in SABnzbd's when it has none.
pub(super) fn fail_message(cause: JobFailureCode, said: Option<&str>) -> String {
    let unsaid = match cause {
        JobFailureCode::PasswordRequired => {
            return "Unpacking failed, archive requires a password".to_string();
        }
        JobFailureCode::DiskFull => {
            return "Unpacking failed, write error or disk is full?".to_string();
        }
        JobFailureCode::RepairFailed => "Repair failed, not enough repair blocks",
        JobFailureCode::ArchiveUnreadable
        | JobFailureCode::FilesDamaged
        | JobFailureCode::ExtractionLimit
        | JobFailureCode::ExtractionDeadline
        | JobFailureCode::MemoryLimit
        | JobFailureCode::UnwantedContent
        | JobFailureCode::DiskError
        | JobFailureCode::Internal => "Unpacking failed",
        JobFailureCode::MoveFailed
        | JobFailureCode::NameRefused
        | JobFailureCode::UnsafeDelivery
        | JobFailureCode::ShareSendFailed => "Moving failed",
        JobFailureCode::RemovedAsDuplicate => "Duplicate NZB",
        JobFailureCode::OperatorCancelled
        | JobFailureCode::Cancelled
        | JobFailureCode::ScriptMarkedBad
        | JobFailureCode::ScriptsFailed
        | JobFailureCode::Shutdown
        | JobFailureCode::MissingArticles
        | JobFailureCode::ServersUnavailable
        | JobFailureCode::CorruptArticles
        | JobFailureCode::OutOfMemory
        | JobFailureCode::NzbUnreadable
        | JobFailureCode::StoreUnavailable
        | JobFailureCode::TorrentFailed
        | JobFailureCode::TorrentMetadataMissing
        | JobFailureCode::TorrentInvalid
        | JobFailureCode::TorrentConflict
        | JobFailureCode::TorrentFolderUnusable
        | JobFailureCode::TorrentTrackerFailed
        | JobFailureCode::TorrentNoRoute
        | JobFailureCode::TorrentSessionFailed
        | JobFailureCode::SecretUnreadable
        | JobFailureCode::Unrecorded
        | JobFailureCode::Unclassified => "Aborted, cannot be completed",
    };
    said.map(str::trim)
        .filter(|said| !said.is_empty())
        .unwrap_or(unsaid)
        .to_string()
}
