// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A job as any root reports it, for the queue and for history. Only what
// every root knows is here: the queue's other figures are the ones an
// article root keeps, and a job whose root keeps none of them reads as whole,
// with nothing lost and nothing waiting.

use super::record::JobHistoryRow;
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::control::JobInfo;
use weaver_server_jobs::jobs::job_failure::JobFailure;
use weaver_server_jobs::jobs::model::{JobStatus, Protocol, runtime_lanes_from_status_snapshot};
use weaver_server_jobs::jobs::phase_progress::JobPhaseProgress;

// The health of a job that lost nothing.
const WHOLE: u32 = 1000;

#[derive(Debug, Clone, PartialEq)]
pub struct JobReport {
    pub job_id: JobId,
    pub protocol: Protocol,
    pub name: String,
    pub status: JobStatus,
    pub progress: f64,
    pub total_bytes: u64,
    pub downloaded_bytes: u64,
    // The bytes the job wants, and what of them is still to come; a part
    // left out on purpose counts in neither.
    pub wanted_bytes: u64,
    pub remaining_bytes: u64,
    pub phase_progress: Vec<JobPhaseProgress>,
    pub category: Option<String>,
    pub output_dir: Option<String>,
    // Why the job waits, while it does.
    pub wait_reason: Option<weaver_server_jobs::jobs::wait_reason::WaitReason>,
    pub created_at_ms: i64,
    pub metadata: std::sync::Arc<[(String, String)]>,
    // Why a partial job is short of whole.
    pub shortfall: Option<JobFailure>,
    // While its start waits for room: what it needs on its disk, and what
    // the disk leaves, or the most it ever holds.
    pub disk_need_bytes: Option<u64>,
    pub disk_free_bytes: Option<u64>,
}

impl JobReport {
    fn failure(&self) -> Option<&JobFailure> {
        match &self.status {
            JobStatus::Failed { error } => Some(error),
            JobStatus::Partial => self.shortfall.as_ref(),
            JobStatus::AwaitingQueueScripts
            | JobStatus::Queued
            | JobStatus::Downloading
            | JobStatus::Checking
            | JobStatus::Verifying
            | JobStatus::QueuedRepair
            | JobStatus::Repairing
            | JobStatus::QueuedExtract
            | JobStatus::Extracting
            | JobStatus::Moving
            | JobStatus::QueuedPostProcessing
            | JobStatus::PostProcessing
            | JobStatus::Sending
            | JobStatus::Complete
            | JobStatus::Paused
            | JobStatus::FetchingMetadata
            | JobStatus::CheckingFiles
            | JobStatus::Seeding
            | JobStatus::Stalled => None,
        }
    }

    // The job as the queue lists it.
    pub fn job_info(self) -> JobInfo {
        let (download_state, post_state, run_state) =
            runtime_lanes_from_status_snapshot(&self.status);
        JobInfo {
            send_wait: None,
            output_share: None,
            failure: None,
            job_id: self.job_id,
            protocol: self.protocol,
            job_hash: None,
            error: self.failure().map(ToString::to_string),
            failure_cause: self.failure().map(JobFailure::code),
            name: self.name,
            status: self.status,
            download_state,
            finalizing_download: false,
            fetching_repair_data: false,
            post_state,
            run_state,
            progress: self.progress,
            total_bytes: self.total_bytes,
            downloaded_bytes: self.downloaded_bytes,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            phase_progress: self.phase_progress,
            failed_bytes: 0,
            health: WHOLE,
            critical_health: None,
            feed_stop: None,
            terminal_discards: Vec::new(),
            total_files: 0,
            completed_files: 0,
            remaining_par_files: 0,
            password: None,
            category: self.category,
            metadata: self.metadata,
            output_dir: self.output_dir,
            server_attribution: Vec::new(),
            file_remaining_bytes: Vec::new(),
            file_parked_bytes: Vec::new(),
            remaining_bytes: self.remaining_bytes,
            wanted_bytes: self.wanted_bytes,
            download_wait_reason: self.wait_reason,
            download_retry_at_epoch_ms: None,
            disk_need_bytes: self.disk_need_bytes,
            disk_free_bytes: self.disk_free_bytes,
            created_at_epoch_ms: self.created_at_ms as f64,
        }
    }

    // The job as history keeps it, as it ended.
    pub fn history_row(
        &self,
        status: weaver_server_jobs::jobs::model::HistoryStatus,
        job_hash: Option<Vec<u8>>,
        completed_at_ms: i64,
    ) -> JobHistoryRow {
        JobHistoryRow {
            output_share: None,
            failure: None,
            job_id: self.job_id.0,
            job_hash,
            name: self.name.clone(),
            status,
            error_message: self.failure().map(ToString::to_string),
            failure_cause: self.failure().map(|failure| failure.code().into()),
            total_bytes: self.total_bytes,
            downloaded_bytes: self.downloaded_bytes,
            optional_recovery_bytes: 0,
            optional_recovery_downloaded_bytes: 0,
            failed_bytes: 0,
            health: WHOLE,
            category: self.category.clone(),
            output_dir: self.output_dir.clone(),
            nzb_path: None,
            created_at: self.created_at_ms / 1000,
            completed_at: completed_at_ms / 1000,
            metadata: std::sync::Arc::clone(&self.metadata),
            server_attribution: None,
            protocol: self.protocol,
            archived_at: None,
        }
    }
}
