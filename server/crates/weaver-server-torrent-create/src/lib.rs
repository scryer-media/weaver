// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Torrent upload jobs: upload jobs of their own kind that make a .torrent
// from a file or folder and seed it where it lies. They share the upload
// tables with usenet posts, and run one at a time, only while torrents are
// on.

mod files;
mod service;
mod snapshot;

#[cfg(test)]
mod tests;

pub use files::torrent_path;
pub use service::{
    MadeUnreadable, TorrentCreateEnv, TorrentCreateError, TorrentCreateService, TorrentPreview,
    TorrentRequest, TrackerCopyOutcome,
};
pub use service::{hash_threads, read_made_torrent};
pub use weaver_torrent::create::{CreateError, DEFAULT_FORMAT, TorrentFormat};

// The error codes a torrent job settles with or a request is refused with,
// beside the engine's own (`CreateError::code`), which a job carries under
// the `TORRENT_` prefix.
pub mod codes {
    // Torrents are off: nothing is made, resumed or added.
    pub const TORRENTS_DISABLED: &str = "TORRENTS_DISABLED";
    // The .torrent was made, but its seeding could not be added.
    pub const TORRENT_SEED_FAILED: &str = "TORRENT_SEED_FAILED";
    // The made .torrent could not be written.
    pub const TORRENT_WRITE_FAILED: &str = "TORRENT_WRITE_FAILED";
    // A request's options are out of bounds or malformed.
    pub const TORRENT_OPTIONS_INVALID: &str = "TORRENT_OPTIONS_INVALID";
    // The source lists more files than a job's saved state holds.
    pub const TORRENT_SOURCE_TOO_LARGE: &str = "TORRENT_SOURCE_TOO_LARGE";
    // No torrent job has that id.
    pub const TORRENT_JOB_NOT_FOUND: &str = "TORRENT_JOB_NOT_FOUND";
    // The job's status does not allow the action.
    pub const TORRENT_JOB_STATE: &str = "TORRENT_JOB_STATE";
    // A tracker's copy that is not a torrent, or is too large.
    pub const TORRENT_COPY_INVALID: &str = "TORRENT_COPY_INVALID";
    // The torrent client refused a tracker's copy.
    pub const TORRENT_COPY_NOT_ADDED: &str = "TORRENT_COPY_NOT_ADDED";
    // A tracker's copy that does not describe the same data as the torrent
    // the job made: nothing is added.
    pub const TORRENT_COPY_DIFFERENT: &str = "TORRENT_COPY_DIFFERENT";
    // The job's saved listing of its source could not be read back.
    pub const TORRENT_STATE_UNREADABLE: &str = "TORRENT_STATE_UNREADABLE";
    // The source does not exist or cannot be read.
    pub const TORRENT_SOURCE_UNREADABLE: &str = "TORRENT_SOURCE_UNREADABLE";
    // The made .torrent is gone or changed on disk.
    pub const TORRENT_FILE_UNREADABLE: &str = "TORRENT_FILE_UNREADABLE";

    // The code a job that failed with `error`, or a request refused with
    // it, carries: the engine's code under the `TORRENT_` prefix.
    pub fn of(error: &weaver_torrent::create::CreateError) -> &'static str {
        match error.code() {
            "SOURCE_UNREADABLE" => TORRENT_SOURCE_UNREADABLE,
            "SOURCE_NOT_A_FILE" => "TORRENT_SOURCE_NOT_A_FILE",
            "NAME_NOT_UTF8" => "TORRENT_NAME_NOT_UTF8",
            "LINK_OUTSIDE_SOURCE" => "TORRENT_LINK_OUTSIDE_SOURCE",
            "LINK_LOOP" => "TORRENT_LINK_LOOP",
            "NO_FILES" => "TORRENT_NO_FILES",
            "ALL_FILES_FILTERED" => "TORRENT_ALL_FILES_FILTERED",
            "ZERO_SIZE" => "TORRENT_ZERO_SIZE",
            "INVALID_PIECE_SIZE" => "TORRENT_INVALID_PIECE_SIZE",
            "NAME_CLASH" => "TORRENT_NAME_CLASH",
            "TOO_MANY_PIECES" => "TORRENT_TOO_MANY_PIECES",
            "TORRENT_TOO_LARGE" => "TORRENT_TOO_LARGE",
            "SOURCE_CHANGED" => "TORRENT_SOURCE_CHANGED",
            "STOPPED" => "TORRENT_STOPPED",
            "UNLOADABLE" => "TORRENT_UNLOADABLE",
            _ => "TORRENT_HASHING_FAILED",
        }
    }
}
