// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The error codes an upload job's row holds and a request for one is refused
// with: a post's, and a torrent job's. The torrent engine's own causes are
// carried under the `TORRENT_` prefix. A released code is API: never renamed,
// reused or repurposed.

use weaver_server_jobs::jobs::model::{self as codes, Protocol};

// The code every upload refused by a server that has none carries.
pub const UPLOADS_UNAVAILABLE: &str = "UPLOADS_UNAVAILABLE";

macro_rules! upload_codes {
    ($type:ident: $($(#[$meta:meta])* $name:ident => $code:expr,)+) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $type {
            $($(#[$meta])* $name,)+
        }

        impl $type {
            pub const ALL: &'static [Self] = &[$(Self::$name,)+];

            // As a job's row holds it and a refusal sends it.
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$name => $code,)+
                }
            }

            // The code a job's row holds. `None` for one this version does
            // not know.
            pub fn from_stored(stored: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|code| code.as_str() == stored)
            }
        }

        impl From<$type> for &'static str {
            fn from(code: $type) -> Self {
                code.as_str()
            }
        }
    };
}

upload_codes! { PostingCode:
    Disabled => codes::POSTING_DISABLED,
    SettingsInvalid => codes::POSTING_SETTINGS_INVALID,
    PlanInvalid => codes::POSTING_PLAN_INVALID,
    NoServer => codes::POSTING_NO_SERVER,
    ServerRefused => codes::POSTING_SERVER_REFUSED,
    NotPermitted => codes::POSTING_NOT_PERMITTED,
    InputChanged => codes::POSTING_INPUT_CHANGED,
    InputUnreadable => codes::POSTING_INPUT_UNREADABLE,
    StagingFailed => codes::POSTING_STAGING_FAILED,
    RecoveryFailed => codes::POSTING_RECOVERY_FAILED,
    ArchiveFailed => codes::POSTING_ARCHIVE_FAILED,
    ArchiveChanged => codes::POSTING_ARCHIVE_CHANGED,
    PostFailed => codes::POSTING_POST_FAILED,
    StateUnreadable => codes::POSTING_STATE_UNREADABLE,
    NzbFailed => codes::POSTING_NZB_FAILED,
    SaveFailed => codes::POSTING_SAVE_FAILED,
    PasswordInvalid => codes::POSTING_PASSWORD_INVALID,
    PasswordNeedsKey => codes::POSTING_PASSWORD_NEEDS_KEY,
    PasswordMissing => codes::POSTING_PASSWORD_MISSING,
    JobNotFound => codes::POSTING_JOB_NOT_FOUND,
    JobState => codes::POSTING_JOB_STATE,
    ProfileNotFound => codes::POSTING_PROFILE_NOT_FOUND,
    TooManyProfiles => codes::POSTING_TOO_MANY_PROFILES,
    ServersInvalid => codes::POSTING_SERVERS_INVALID,
}

upload_codes! { TorrentCode:
    // Torrents are off: nothing is made, resumed or added.
    TorrentsDisabled => Protocol::Torrent.names().disabled_code.as_str(),
    // The server has no uploads.
    UploadsUnavailable => UPLOADS_UNAVAILABLE,
    // The .torrent was made, but its seeding could not be added.
    SeedFailed => "TORRENT_SEED_FAILED",
    // The made .torrent could not be written.
    WriteFailed => "TORRENT_WRITE_FAILED",
    // A request's options are out of bounds or malformed.
    OptionsInvalid => "TORRENT_OPTIONS_INVALID",
    // The source lists more files than a job's saved state holds.
    SourceTooLarge => "TORRENT_SOURCE_TOO_LARGE",
    // No torrent job has that id.
    JobNotFound => "TORRENT_JOB_NOT_FOUND",
    // The job's status does not allow the action.
    JobState => "TORRENT_JOB_STATE",
    // A tracker's copy that is not a torrent, or is too large.
    CopyInvalid => "TORRENT_COPY_INVALID",
    // The torrent client refused a tracker's copy.
    CopyNotAdded => "TORRENT_COPY_NOT_ADDED",
    // A tracker's copy that does not describe the same data as the torrent
    // the job made: nothing is added.
    CopyDifferent => "TORRENT_COPY_DIFFERENT",
    // The job's saved listing of its source could not be read back.
    StateUnreadable => "TORRENT_STATE_UNREADABLE",
    // The made .torrent is gone or changed on disk.
    FileUnreadable => "TORRENT_FILE_UNREADABLE",

    // The engine's.
    //
    // The source does not exist or cannot be read.
    SourceUnreadable => "TORRENT_SOURCE_UNREADABLE",
    SourceNotAFile => "TORRENT_SOURCE_NOT_A_FILE",
    NameNotUtf8 => "TORRENT_NAME_NOT_UTF8",
    LinkOutsideSource => "TORRENT_LINK_OUTSIDE_SOURCE",
    LinkLoop => "TORRENT_LINK_LOOP",
    NoFiles => "TORRENT_NO_FILES",
    AllFilesFiltered => "TORRENT_ALL_FILES_FILTERED",
    ZeroSize => "TORRENT_ZERO_SIZE",
    InvalidPieceSize => "TORRENT_INVALID_PIECE_SIZE",
    NameClash => "TORRENT_NAME_CLASH",
    TooManyPieces => "TORRENT_TOO_MANY_PIECES",
    TooLarge => "TORRENT_TOO_LARGE",
    SourceChanged => "TORRENT_SOURCE_CHANGED",
    Stopped => "TORRENT_STOPPED",
    HashingFailed => "TORRENT_HASHING_FAILED",
    Unloadable => "TORRENT_UNLOADABLE",
}

// The code an upload job's row holds, of either kind of job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadErrorCode {
    Posting(PostingCode),
    Torrent(TorrentCode),
    // One this version does not know, as its row holds it.
    Unknown(String),
}

impl UploadErrorCode {
    pub fn from_stored(stored: String) -> Self {
        if let Some(code) = PostingCode::from_stored(&stored) {
            Self::Posting(code)
        } else if let Some(code) = TorrentCode::from_stored(&stored) {
            Self::Torrent(code)
        } else {
            Self::Unknown(stored)
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Posting(code) => code.as_str(),
            Self::Torrent(code) => code.as_str(),
            Self::Unknown(stored) => stored,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Every code reads back as itself from the row that holds it, and one
    // from another version keeps its text.
    #[test]
    fn each_code_reads_back_from_its_row() {
        for code in PostingCode::ALL.iter().copied() {
            let read = UploadErrorCode::from_stored(code.as_str().to_owned());
            assert_eq!(read, UploadErrorCode::Posting(code));
            assert_eq!(read.as_str(), code.as_str());
        }
        for code in TorrentCode::ALL.iter().copied() {
            let read = UploadErrorCode::from_stored(code.as_str().to_owned());
            assert_eq!(read, UploadErrorCode::Torrent(code));
            assert_eq!(read.as_str(), code.as_str());
        }
        let later = UploadErrorCode::from_stored("POSTING_LATER".to_owned());
        assert_eq!(later, UploadErrorCode::Unknown("POSTING_LATER".to_owned()));
        assert_eq!(later.as_str(), "POSTING_LATER");
    }
}
