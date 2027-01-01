// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where a graph job as a whole stands. It is what the job reports as its
// status, and it is stored with the job so a restart shows the same phase
// before anything has been re-derived.

use serde::{Deserialize, Serialize};
use weaver_server_base::closed_words::closed_words;

use super::model::JobStatus;
use super::stored_word::ClosedWord;

closed_words! {
    #[derive(Serialize, Deserialize)]
    RootPhase {
        Downloading => "downloading",
        Verifying => "verifying",
        Repairing => "repairing",
        Extracting => "extracting",
        Done => "done",
    }
}

impl RootPhase {
    // The job status the phase shows as. Done has none: from there the job
    // is finalised, and finalisation owns the status.
    pub fn job_status(self) -> Option<JobStatus> {
        match self {
            Self::Downloading => Some(JobStatus::Downloading),
            Self::Verifying => Some(JobStatus::Verifying),
            Self::Repairing => Some(JobStatus::Repairing),
            Self::Extracting => Some(JobStatus::Extracting),
            Self::Done => None,
        }
    }

    // Whether the phase may replace this status. The root speaks for the
    // job only while the job is in progress.
    pub fn may_replace(status: &JobStatus) -> bool {
        status.in_progress()
    }
}

impl ClosedWord for RootPhase {
    fn word(self) -> &'static str {
        self.as_str()
    }

    fn of_word(word: &str) -> Option<Self> {
        Self::parse(word)
    }
}
