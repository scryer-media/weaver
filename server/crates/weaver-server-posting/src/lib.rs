// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Usenet posting: upload jobs, a class of its own beside downloads and
// torrents. The service keeps the jobs in their own tables and runs one at a time over
// the live news servers; nothing of it enters the download queue.

mod activity;
mod clock;
mod files;
mod lanes;
mod retention;
mod runner;
mod service;
mod sizing;
mod sources;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod torrent_store_tests;

pub use activity::{
    MAX_CHANGES_KEPT, UPLOADS_UNAVAILABLE, UploadActivity, UploadChange, UploadChanges,
    UploadCounts,
};
pub use clock::{Parking, PostingClock, TimeSource};
pub use files::{FAILED_NZB_SUFFIX, delete_file, failed_nzb_path, nzb_path, write_atomic};
pub use retention::PRUNE_BATCH;
pub use service::{
    CreateRequest, FolderSource, GENERATED_PASSWORD_CHARS, LiveProgress, MAX_PASSWORD_CHARS,
    NntpSource, PasswordRefusal, PlanFault, PlanPreview, PostingAction, PostingEnv, PostingError,
    PostingFolders, PostingRefusalCode, PostingService, PostingSettingsFault, RunMemory,
    buffer_bytes_for, new_archive_password,
};
pub use sizing::PlanSize;
// What `PostingError` carries when the system has no random bytes to give.
pub use getrandom::Error as RandomnessError;
// The most files, empty files and empty folders one job may hold.
pub use weaver_posting::MAX_JOB_FILES;
// Why a running job's lanes wait, as its live progress carries it.
pub use weaver_posting::{PostHold, PostHoldCode};
// The entries a job posts under a name other than their own, and why.
pub use weaver_posting::{RenameReason, Renames};
// The operating system's own files and folders a job leaves out.
pub use weaver_posting::{LeftOut, MAX_LISTED_LEFT_OUT};
// How often an article whose sends are lost is sent, fixed at process start.
pub use weaver_posting::send_limits;
pub use weaver_server_posting_store as store;
