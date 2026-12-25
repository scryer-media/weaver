// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_jobs::jobs::job_failure::{JobFailure, JobFailureCode, StoredFailureCause};
use weaver_server_jobs::jobs::model::HistoryStatus;
use weaver_server_jobs::jobs::share_send::{OutputShare, ShareSendFailure};

// Serialized only to keep a torrent's row a removal could not write for want
// of room on the torrent itself, which a start then writes.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct JobHistoryRow {
    pub job_id: u64,
    pub job_hash: Option<Vec<u8>>,
    pub name: String,
    pub status: HistoryStatus,
    pub error_message: Option<String>,
    // Why the job failed, came short of what it was to deliver, or was
    // cancelled. `None` for a job that did none of these. `error_message`
    // says it to the operator.
    #[serde(default)]
    pub failure_cause: Option<StoredFailureCause>,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    pub optional_recovery_bytes: u64,
    pub optional_recovery_downloaded_bytes: u64,
    pub failed_bytes: u64,
    pub health: u32,
    pub category: Option<String>,
    pub output_dir: Option<String>,
    pub nzb_path: Option<String>,
    pub created_at: i64,
    pub completed_at: i64,
    // The job's attributes in its list's order, from the history row's
    // attribute rows. Shared, so the cache hands a row out without copying
    // its pairs. Empty when the read that made the row did not ask for them.
    pub metadata: std::sync::Arc<[(String, String)]>,
    // Compact per-server article and byte counts for this job, as written by
    // [`crate::jobs::server_attribution::JobServerAttribution::to_storage_json`].
    //
    // `None` for a job that attributed nothing, and for every job finished
    // before this was recorded.
    pub server_attribution: Option<String>,
    pub protocol: weaver_server_jobs::jobs::model::Protocol,
    // When the operator archived this entry (removed the job's files and kept
    // the entry), in epoch seconds. `None` while it is not archived. A job
    // that finishes again writes its row with `None`.
    pub archived_at: Option<i64>,
    // Where on an SMB share the job's files are, for a job that was sent to
    // one. `None` for a job whose files stayed on this machine.
    #[serde(default)]
    pub output_share: Option<OutputShare>,
    // Why the job's send to its share failed. `None` for a job that failed
    // for anything else, and for one that failed before this was kept: those
    // have their `error_message` alone.
    #[serde(default)]
    pub failure: Option<ShareSendFailure>,
}

impl JobHistoryRow {
    // The cause to decide on.
    pub fn failure_code(&self) -> Option<JobFailureCode> {
        self.failure_cause.as_ref().map(StoredFailureCause::code)
    }

    // The failure the row keeps, `None` when it keeps neither a cause nor a
    // message.
    pub fn kept_failure(&self) -> Option<JobFailure> {
        (self.failure_cause.is_some() || self.error_message.is_some()).then(|| {
            JobFailure::from_stored(self.failure_cause.as_ref(), self.error_message.as_deref())
        })
    }
}

#[derive(Debug, Clone)]
pub struct IntegrationEventRow {
    pub id: i64,
    pub timestamp: i64,
    pub kind: String,
    pub item_id: Option<u64>,
    pub payload_json: String,
}
