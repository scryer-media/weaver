// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The error codes an upload job's row holds and a request for one is refused
// with: a post's, and a torrent job's. The torrent engine's own causes are
// carried under the `TORRENT_` prefix. A released code is API: never renamed,
// reused or repurposed.

use weaver_server_jobs::jobs::model::Protocol;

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

// A posting job refused, held or failed. A caller decides on the code, never
// on the words beside it.
upload_codes! { PostingCode:
    // The `posting.enabled` setting is off. Posting is not a download class,
    // so it has no `ClassNames` of its own.
    Disabled => "POSTING_DISABLED",
    // A setting is outside what can be posted with.
    SettingsInvalid => "POSTING_SETTINGS_INVALID",
    // The job's inputs cannot be planned: none, unreadable, not plain names,
    // too many, or nothing with bytes.
    PlanInvalid => "POSTING_PLAN_INVALID",
    // A job held: no server may be posted to.
    NoServer => "POSTING_NO_SERVER",
    // A job held: every server it may post to refused the account or its
    // login (481, 482, 452, or a 480 or 502 at login). The text names the
    // last refusal.
    ServerRefused => "POSTING_SERVER_REFUSED",
    // A job held: every server it may post to does not allow posting (440,
    // 500, or 483 to POST). The text names the last refusal.
    NotPermitted => "POSTING_NOT_PERMITTED",
    // An input changed between the plan and the post; the text names it.
    InputChanged => "POSTING_INPUT_CHANGED",
    // An input could not be read during the post.
    InputUnreadable => "POSTING_INPUT_UNREADABLE",
    // The staging folder or a file in it could not be written.
    StagingFailed => "POSTING_STAGING_FAILED",
    // The recovery set could not be made.
    RecoveryFailed => "POSTING_RECOVERY_FAILED",
    // A 7z job's archive could not be made.
    ArchiveFailed => "POSTING_ARCHIVE_FAILED",
    // A 7z job's rebuilt archive differs from the one its posted articles came
    // from, so it cannot be posted on.
    ArchiveChanged => "POSTING_ARCHIVE_CHANGED",
    // The servers did not take the job's articles. The job's failure reason
    // says why (`REJECTED`, `SERVER_ERRORS_EXHAUSTED`, `LOST_SENDS_EXHAUSTED`,
    // `CHECK_NEVER_FOUND`, ...),
    // and a part that was not delivered keeps its last try.
    PostFailed => "POSTING_POST_FAILED",
    // The job's saved state could not be read back.
    StateUnreadable => "POSTING_STATE_UNREADABLE",
    // The NZB could not be written.
    NzbFailed => "POSTING_NZB_FAILED",
    // The job's state could not be saved during its run; the job is paused.
    SaveFailed => "POSTING_SAVE_FAILED",
    // A 7z job's archive password cannot be used. The error's reason says why:
    // `EMPTY`, `TOO_LONG`, `CONTROL_CHARACTER`, or `NEEDS_7Z` for a job that
    // posts its files as they are.
    PasswordInvalid => "POSTING_PASSWORD_INVALID",
    // An archive password is not stored while the instance's encryption key is
    // held in memory only.
    PasswordNeedsKey => "POSTING_PASSWORD_NEEDS_KEY",
    // A job's archive is encrypted and its password is gone.
    PasswordMissing => "POSTING_PASSWORD_MISSING",
    // No posting job has that id.
    JobNotFound => "POSTING_JOB_NOT_FOUND",
    // The job is not in a state the request applies to.
    JobState => "POSTING_JOB_STATE",
    // No posting profile has that name.
    ProfileNotFound => "POSTING_PROFILE_NOT_FOUND",
    // The most posting profiles there may be exist already.
    TooManyProfiles => "POSTING_TOO_MANY_PROFILES",
    // A job's or profile's chosen servers cannot be used: a server listed
    // twice, a server that does not exist, or too many. The error's reason
    // says which, and names the server.
    ServersInvalid => "POSTING_SERVERS_INVALID",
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

impl From<PostingCode> for UploadErrorCode {
    fn from(code: PostingCode) -> Self {
        Self::Posting(code)
    }
}

impl From<TorrentCode> for UploadErrorCode {
    fn from(code: TorrentCode) -> Self {
        Self::Torrent(code)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The posting codes, as released.
    #[test]
    fn the_posting_codes_are_as_released() {
        let codes: Vec<&str> = PostingCode::ALL.iter().map(|code| code.as_str()).collect();
        assert_eq!(
            codes,
            [
                "POSTING_DISABLED",
                "POSTING_SETTINGS_INVALID",
                "POSTING_PLAN_INVALID",
                "POSTING_NO_SERVER",
                "POSTING_SERVER_REFUSED",
                "POSTING_NOT_PERMITTED",
                "POSTING_INPUT_CHANGED",
                "POSTING_INPUT_UNREADABLE",
                "POSTING_STAGING_FAILED",
                "POSTING_RECOVERY_FAILED",
                "POSTING_ARCHIVE_FAILED",
                "POSTING_ARCHIVE_CHANGED",
                "POSTING_POST_FAILED",
                "POSTING_STATE_UNREADABLE",
                "POSTING_NZB_FAILED",
                "POSTING_SAVE_FAILED",
                "POSTING_PASSWORD_INVALID",
                "POSTING_PASSWORD_NEEDS_KEY",
                "POSTING_PASSWORD_MISSING",
                "POSTING_JOB_NOT_FOUND",
                "POSTING_JOB_STATE",
                "POSTING_PROFILE_NOT_FOUND",
                "POSTING_TOO_MANY_PROFILES",
                "POSTING_SERVERS_INVALID",
            ]
        );
    }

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
