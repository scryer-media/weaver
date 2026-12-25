// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::model::{ActiveStatus, DownloadState, PostState, RunState};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use crate::jobs::assembly::DetectedArchiveIdentity;
use weaver_server_base::jobs::ids::{JobId, NzbFileId};

#[derive(Debug, Clone)]
pub struct ActiveJob {
    pub job_id: JobId,
    pub nzb_hash: [u8; 32],
    pub nzb_path: PathBuf,
    pub nzb_zstd: Vec<u8>,
    pub output_dir: PathBuf,
    pub created_at: u64,
    pub category: Option<String>,
    pub metadata: Vec<(String, String)>,
    pub status: ActiveStatus,
    pub download_state: DownloadState,
    pub post_state: PostState,
    pub run_state: RunState,
    pub paused_resume_status: Option<ActiveStatus>,
    pub paused_resume_download_state: Option<DownloadState>,
    pub paused_resume_post_state: Option<PostState>,
    // Effective unpack password for restore. Database writes encrypt this
    // value; `None` keeps the NZB password and an empty string explicitly clears it.
    pub password_override: Option<String>,
    // Archive passwords handed over with the job (`Integration`) and read from
    // its NZB fetch (`DnzbHeader`), in order. Database writes encrypt them as
    // one value; they are not in the NZB bytes, so a restart reads them from here.
    pub supplied_password_candidates: Vec<crate::jobs::ArchivePasswordCandidate>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileIdentitySource {
    Declared,
    Probe,
    Par2,
    Par3,
    // A durable move intent: current_filename is the old path and canonical_filename the target.
    Par3Pending,
    Nested,
}

impl FileIdentitySource {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Declared => "declared",
            Self::Probe => "probe",
            Self::Par2 => "par2",
            Self::Par3 => "par3",
            Self::Par3Pending => "par3_pending",
            Self::Nested => "nested",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "declared" => Some(Self::Declared),
            "probe" => Some(Self::Probe),
            "par2" => Some(Self::Par2),
            "par3" => Some(Self::Par3),
            "par3_pending" => Some(Self::Par3Pending),
            "nested" => Some(Self::Nested),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveFileIdentity {
    pub file_index: u32,
    pub source_filename: String,
    pub current_filename: String,
    pub canonical_filename: Option<String>,
    pub classification: Option<DetectedArchiveIdentity>,
    pub classification_source: FileIdentitySource,
}

#[derive(Debug)]
pub struct RecoveredJob {
    pub job_id: JobId,
    pub nzb_hash: [u8; 32],
    pub nzb_path: PathBuf,
    pub output_dir: PathBuf,
    pub detected_archives: HashMap<u32, DetectedArchiveIdentity>,
    pub file_identities: HashMap<u32, ActiveFileIdentity>,
    pub complete_files: HashSet<NzbFileId>,
    pub status: String,
    pub download_state: Option<String>,
    pub post_state: Option<String>,
    pub run_state: Option<String>,
    pub error: Option<String>,
    pub created_at: u64,
    pub queued_repair_at_epoch_ms: Option<f64>,
    pub queued_extract_at_epoch_ms: Option<f64>,
    pub paused_resume_status: Option<String>,
    pub paused_resume_download_state: Option<String>,
    pub paused_resume_post_state: Option<String>,
    pub category: Option<String>,
    pub metadata: Vec<(String, String)>,
    // Manual queue-order position; `None` falls back to job-id order.
    pub queue_position: Option<i64>,
    // Unpack password override: `None` = keep the NZB-derived password,
    // `Some("")` = explicitly no password, otherwise the override itself.
    pub password_override: Option<String>,
}
