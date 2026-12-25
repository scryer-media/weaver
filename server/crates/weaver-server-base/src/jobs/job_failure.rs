// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a job failed, or came short of what it was to deliver.
//
// `JobFailure` is the one cause every part of Weaver decides on. What the
// operator reads is its `Display`. A client Weaver poses as reads its own
// words, which its facade makes from the cause.

use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

// Marks the message of a job that needs an archive password. Released: clients
// of the API look for it.
pub const PASSWORD_REQUIRED_MARKER: &str = "WEAVER_PASSWORD_REQUIRED";

// What a job says that failed and kept no message.
const UNRECORDED: &str = "unknown error";

// What a failure says of itself, for the operator. The variant that holds it
// is the cause: nothing compares or searches this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureDetail(Arc<str>);

impl FailureDetail {
    pub fn new(said: impl fmt::Display) -> Self {
        Self(said.to_string().into())
    }
}

impl fmt::Display for FailureDetail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

// Declares the causes with the code each is stored as, so every list of them
// is this one. `fixed` ones have one wording; `told` ones say what the
// producer found.
macro_rules! job_failures {
    (
        fixed { $($(#[$fixed_note:meta])* $fixed:ident = $fixed_code:literal => $words:expr,)+ }
        told { $($(#[$told_note:meta])* $told:ident / $make:ident = $told_code:literal,)+ }
    ) => {
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub enum JobFailure {
            $($(#[$fixed_note])* $fixed,)+
            $($(#[$told_note])* $told(FailureDetail),)+
        }

        // The cause of a `JobFailure` without its words, as it is stored.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub enum JobFailureCode {
            $($fixed,)+
            $($told,)+
        }

        impl JobFailureCode {
            pub const ALL: &'static [Self] = &[$(Self::$fixed,)+ $(Self::$told,)+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$fixed => $fixed_code,)+
                    $(Self::$told => $told_code,)+
                }
            }
        }

        impl JobFailure {
            $(
                pub fn $make(said: impl fmt::Display) -> Self {
                    Self::$told(FailureDetail::new(said))
                }
            )+

            pub const fn code(&self) -> JobFailureCode {
                match self {
                    $(Self::$fixed => JobFailureCode::$fixed,)+
                    $(Self::$told(_) => JobFailureCode::$told,)+
                }
            }

            // The failure of `code` that said `said`.
            pub fn of(code: JobFailureCode, said: impl fmt::Display) -> Self {
                match code {
                    $(JobFailureCode::$fixed => Self::$fixed,)+
                    $(JobFailureCode::$told => Self::$make(said),)+
                }
            }
        }

        impl fmt::Display for JobFailure {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                match self {
                    $(Self::$fixed => f.write_str($words),)+
                    $(Self::$told(said) => said.fmt(f),)+
                }
            }
        }
    };
}

job_failures! {
    fixed {
        /// The operator cancelled the job.
        OperatorCancelled = "operator_cancelled" => "cancelled by operator",
        /// Cancelled, and not kept by whom.
        Cancelled = "cancelled" => "cancelled",
        /// A queue script marked the job bad.
        ScriptMarkedBad = "script_marked_bad" => "FAILURE/BAD: marked bad by script",
        /// The job failed and nothing kept why.
        Unrecorded = "unrecorded" => UNRECORDED,
    }
    told {
        /// Removed as a duplicate of another download.
        RemovedAsDuplicate / removed_as_duplicate = "removed_as_duplicate",
        /// Weaver was stopping.
        Shutdown / shutdown = "shutdown",
        /// The servers do not have articles the job cannot do without.
        MissingArticles / missing_articles = "missing_articles",
        /// Servers that may have the articles refused or did not answer.
        ServersUnavailable / servers_unavailable = "servers_unavailable",
        /// The articles came, and what they carry is damaged.
        CorruptArticles / corrupt_articles = "corrupt_articles",
        /// The recovery data could not rebuild what was damaged.
        RepairFailed / repair_failed = "repair_failed",
        /// An archive needs a password, and none of the job's opens it.
        PasswordRequired / password_required = "password_required",
        /// An archive cannot be read, or not everything in it came out.
        ArchiveUnreadable / archive_unreadable = "archive_unreadable",
        /// Everything that could come came, and no file of it is whole.
        FilesDamaged / files_damaged = "files_damaged",
        /// An archive unpacks to more than its job may.
        ExtractionLimit / extraction_limit = "extraction_limit",
        /// An archive took longer to unpack than its job may.
        ExtractionDeadline / extraction_deadline = "extraction_deadline",
        /// An archive needs more memory than it may have.
        MemoryLimit / memory_limit = "memory_limit",
        /// This machine had no memory to give.
        OutOfMemory / out_of_memory = "out_of_memory",
        /// The job holds a file the operator does not want.
        UnwantedContent / unwanted_content = "unwanted_content",
        /// The disk is full, or the account's share of it is.
        DiskFull / disk_full = "disk_full",
        /// A file could not be read, written, made or removed.
        DiskError / disk_error = "disk_error",
        /// The finished files could not be moved to their folder.
        MoveFailed / move_failed = "move_failed",
        /// The folder the finished files go to does not take the name of one.
        NameRefused / name_refused = "name_refused",
        /// What the job would deliver is not safe to.
        UnsafeDelivery / unsafe_delivery = "unsafe_delivery",
        /// The files could not be sent to their share.
        ShareSendFailed / share_send_failed = "share_send_failed",
        /// The NZB describes files that cannot be.
        NzbUnreadable / nzb_unreadable = "nzb_unreadable",
        /// The post-processing scripts failed.
        ScriptsFailed / scripts_failed = "scripts_failed",
        /// What Weaver stored for the job could not be read or written.
        StoreUnavailable / store_unavailable = "store_unavailable",
        /// Weaver's own work for the job broke off or contradicts itself.
        Internal / internal = "internal",
        /// The torrent ended on an error.
        TorrentFailed / torrent_failed = "torrent_failed",
        /// What the torrent is made of never came: no peer or tracker gave a
        /// magnet its metadata.
        TorrentMetadataMissing / torrent_metadata_missing = "torrent_metadata_missing",
        /// What was given is no torrent Weaver takes.
        TorrentInvalid / torrent_invalid = "torrent_invalid",
        /// Another torrent is this one, or has its files.
        TorrentConflict / torrent_conflict = "torrent_conflict",
        /// The torrent has no folder its files may go to.
        TorrentFolderUnusable / torrent_folder_unusable = "torrent_folder_unusable",
        /// The torrent's trackers cannot be relied on.
        TorrentTrackerFailed / torrent_tracker_failed = "torrent_tracker_failed",
        /// The torrent's route is down.
        TorrentNoRoute / torrent_no_route = "torrent_no_route",
        /// The session of the torrent's route did not take or run it.
        TorrentSessionFailed / torrent_session_failed = "torrent_session_failed",
        /// A secret stored for the job does not open with this instance's key.
        SecretUnreadable / secret_unreadable = "secret_unreadable",
        /// Kept as failed for a cause this version does not name.
        Unclassified / unclassified = "unclassified",
    }
}

impl JobFailureCode {
    // `None` for a code this version does not know.
    pub fn parse(word: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|code| code.as_str() == word)
    }

    // The cause of a file operation that ended in `error`, by its kind.
    pub fn of_io(error: &std::io::Error) -> Self {
        io_cause(error).unwrap_or(Self::DiskError)
    }

    // Whether the job was ended on purpose, and did not fail.
    pub const fn is_cancel(self) -> bool {
        match self {
            Self::OperatorCancelled | Self::Cancelled | Self::RemovedAsDuplicate => true,
            Self::ScriptMarkedBad
            | Self::Unrecorded
            | Self::Shutdown
            | Self::MissingArticles
            | Self::ServersUnavailable
            | Self::CorruptArticles
            | Self::RepairFailed
            | Self::PasswordRequired
            | Self::ArchiveUnreadable
            | Self::FilesDamaged
            | Self::ExtractionLimit
            | Self::ExtractionDeadline
            | Self::MemoryLimit
            | Self::OutOfMemory
            | Self::UnwantedContent
            | Self::DiskFull
            | Self::DiskError
            | Self::MoveFailed
            | Self::NameRefused
            | Self::UnsafeDelivery
            | Self::ShareSendFailed
            | Self::NzbUnreadable
            | Self::ScriptsFailed
            | Self::StoreUnavailable
            | Self::Internal
            | Self::TorrentFailed
            | Self::TorrentMetadataMissing
            | Self::TorrentInvalid
            | Self::TorrentConflict
            | Self::TorrentFolderUnusable
            | Self::TorrentTrackerFailed
            | Self::TorrentNoRoute
            | Self::TorrentSessionFailed
            | Self::SecretUnreadable
            | Self::Unclassified => false,
        }
    }

    // Whether a job that ended in part for this may have files of its
    // delivery left where the final move found them.
    pub const fn leaves_undelivered(self) -> bool {
        match self {
            Self::OutOfMemory
            | Self::DiskFull
            | Self::DiskError
            | Self::MoveFailed
            | Self::NameRefused
            | Self::StoreUnavailable
            | Self::Internal => true,
            Self::OperatorCancelled
            | Self::Cancelled
            | Self::RemovedAsDuplicate
            | Self::ScriptMarkedBad
            | Self::Unrecorded
            | Self::Shutdown
            | Self::MissingArticles
            | Self::ServersUnavailable
            | Self::CorruptArticles
            | Self::RepairFailed
            | Self::PasswordRequired
            | Self::ArchiveUnreadable
            | Self::FilesDamaged
            | Self::ExtractionLimit
            | Self::ExtractionDeadline
            | Self::MemoryLimit
            | Self::UnwantedContent
            | Self::UnsafeDelivery
            | Self::ShareSendFailed
            | Self::NzbUnreadable
            | Self::ScriptsFailed
            | Self::TorrentFailed
            | Self::TorrentMetadataMissing
            | Self::TorrentInvalid
            | Self::TorrentConflict
            | Self::TorrentFolderUnusable
            | Self::TorrentTrackerFailed
            | Self::TorrentNoRoute
            | Self::TorrentSessionFailed
            | Self::SecretUnreadable
            | Self::Unclassified => false,
        }
    }
}

impl JobFailure {
    // The cause of a file operation that ended in `error`, by its kind.
    pub fn of_io(error: &std::io::Error, said: impl fmt::Display) -> Self {
        Self::of(JobFailureCode::of_io(error), said)
    }

    // As `of_io`, of the step that moves the finished files to their folder:
    // a full disk is one wherever it is met, and any other is a failed move.
    pub fn of_move_io(error: &std::io::Error, said: impl fmt::Display) -> Self {
        Self::of(io_cause(error).unwrap_or(JobFailureCode::MoveFailed), said)
    }

    // `said` of a job that needs a password, marked as clients look for it.
    pub fn password_needed(said: impl fmt::Display) -> Self {
        Self::password_required(format_args!("{PASSWORD_REQUIRED_MARKER}: {said}"))
    }

    // The same failure, saying `more` after its own words.
    pub fn adding(self, more: impl fmt::Display) -> Self {
        Self::of(self.code(), format_args!("{self}; {more}"))
    }

    // The failure a row keeps as `cause` and `message`.
    pub fn from_stored(cause: Option<&StoredFailureCause>, message: Option<&str>) -> Self {
        match (cause, message) {
            (Some(StoredFailureCause::Known(code)), message) => {
                Self::of(*code, message.unwrap_or(UNRECORDED))
            }
            (Some(StoredFailureCause::Unknown(_)) | None, Some(message)) => {
                Self::unclassified(message)
            }
            (Some(StoredFailureCause::Unknown(_)) | None, None) => Self::Unrecorded,
        }
    }
}

// The cause a file operation's error names wherever it is met.
fn io_cause(error: &std::io::Error) -> Option<JobFailureCode> {
    match error.kind() {
        std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded => {
            Some(JobFailureCode::DiskFull)
        }
        std::io::ErrorKind::OutOfMemory => Some(JobFailureCode::OutOfMemory),
        _ => None,
    }
}

impl std::error::Error for JobFailure {}

// A cause as a row stores it. A code this version does not know, one a later
// version wrote, is kept, so a copy of the row writes it back.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "String", into = "String")]
pub enum StoredFailureCause {
    Known(JobFailureCode),
    Unknown(String),
}

impl StoredFailureCause {
    pub fn of_stored(word: String) -> Self {
        match JobFailureCode::parse(&word) {
            Some(code) => Self::Known(code),
            None => Self::Unknown(word),
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Known(code) => code.as_str(),
            Self::Unknown(word) => word,
        }
    }

    // The cause to decide on.
    pub const fn code(&self) -> JobFailureCode {
        match self {
            Self::Known(code) => *code,
            Self::Unknown(_) => JobFailureCode::Unclassified,
        }
    }
}

impl From<JobFailureCode> for StoredFailureCause {
    fn from(code: JobFailureCode) -> Self {
        Self::Known(code)
    }
}

impl From<String> for StoredFailureCause {
    fn from(word: String) -> Self {
        Self::of_stored(word)
    }
}

impl From<StoredFailureCause> for String {
    fn from(cause: StoredFailureCause) -> Self {
        cause.as_str().to_string()
    }
}

// A failure within a stored record: its code and its message.
#[derive(Serialize, Deserialize)]
struct FailureRecord {
    code: StoredFailureCause,
    message: String,
}

impl Serialize for JobFailure {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        FailureRecord {
            code: self.code().into(),
            message: self.to_string(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for JobFailure {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let record = FailureRecord::deserialize(deserializer)?;
        Ok(Self::from_stored(Some(&record.code), Some(&record.message)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_code_reads_back_from_its_stored_word() {
        let words: std::collections::BTreeSet<&str> = JobFailureCode::ALL
            .iter()
            .map(|code| code.as_str())
            .collect();
        assert_eq!(words.len(), JobFailureCode::ALL.len());
        for code in JobFailureCode::ALL {
            assert_eq!(
                StoredFailureCause::of_stored(code.as_str().to_string()),
                StoredFailureCause::Known(*code)
            );
        }
    }

    // A later version's code is kept as it is, decides as an unclassified
    // failure, and leaves the message alone.
    #[test]
    fn a_code_this_version_does_not_know_is_kept() {
        let stored = StoredFailureCause::of_stored("from_a_later_version".to_string());
        assert_eq!(
            stored,
            StoredFailureCause::Unknown("from_a_later_version".to_string())
        );
        assert_eq!(stored.as_str(), "from_a_later_version");
        assert_eq!(stored.code(), JobFailureCode::Unclassified);
        assert_eq!(
            JobFailure::from_stored(Some(&stored), Some("said then")),
            JobFailure::unclassified("said then")
        );
        assert_eq!(
            JobFailure::from_stored(Some(&stored), None),
            JobFailure::Unrecorded
        );
        assert_eq!(
            JobFailure::from_stored(None, Some("said then")),
            JobFailure::unclassified("said then")
        );
    }

    // The fixed wordings are released, and every other cause says exactly
    // what its producer said.
    #[test]
    fn every_failure_says_its_words() {
        for code in JobFailureCode::ALL {
            let failure = JobFailure::of(*code, "3 files short: a.7z");
            assert_eq!(failure.code(), *code);
            let expected = match code {
                JobFailureCode::OperatorCancelled => "cancelled by operator",
                JobFailureCode::Cancelled => "cancelled",
                JobFailureCode::ScriptMarkedBad => "FAILURE/BAD: marked bad by script",
                JobFailureCode::Unrecorded => "unknown error",
                JobFailureCode::RemovedAsDuplicate
                | JobFailureCode::Shutdown
                | JobFailureCode::MissingArticles
                | JobFailureCode::ServersUnavailable
                | JobFailureCode::CorruptArticles
                | JobFailureCode::RepairFailed
                | JobFailureCode::PasswordRequired
                | JobFailureCode::ArchiveUnreadable
                | JobFailureCode::FilesDamaged
                | JobFailureCode::ExtractionLimit
                | JobFailureCode::ExtractionDeadline
                | JobFailureCode::MemoryLimit
                | JobFailureCode::OutOfMemory
                | JobFailureCode::UnwantedContent
                | JobFailureCode::DiskFull
                | JobFailureCode::DiskError
                | JobFailureCode::MoveFailed
                | JobFailureCode::NameRefused
                | JobFailureCode::UnsafeDelivery
                | JobFailureCode::ShareSendFailed
                | JobFailureCode::NzbUnreadable
                | JobFailureCode::ScriptsFailed
                | JobFailureCode::StoreUnavailable
                | JobFailureCode::Internal
                | JobFailureCode::TorrentFailed
                | JobFailureCode::TorrentMetadataMissing
                | JobFailureCode::TorrentInvalid
                | JobFailureCode::TorrentConflict
                | JobFailureCode::TorrentFolderUnusable
                | JobFailureCode::TorrentTrackerFailed
                | JobFailureCode::TorrentNoRoute
                | JobFailureCode::TorrentSessionFailed
                | JobFailureCode::SecretUnreadable
                | JobFailureCode::Unclassified => "3 files short: a.7z",
            };
            assert_eq!(failure.to_string(), expected);
            let stored = weaver_json::to_string(&failure).unwrap();
            assert_eq!(
                weaver_json::from_str::<JobFailure>(&stored).unwrap(),
                failure
            );
        }
        assert_eq!(
            JobFailure::password_needed("nothing opened a.rar").to_string(),
            "WEAVER_PASSWORD_REQUIRED: nothing opened a.rar"
        );
    }

    // The words of an error never decide: its kind does.
    #[test]
    fn a_file_error_is_classified_by_its_kind() {
        use std::io::{Error, ErrorKind};
        for (error, met, moving) in [
            (
                Error::from(ErrorKind::StorageFull),
                JobFailureCode::DiskFull,
                JobFailureCode::DiskFull,
            ),
            (
                Error::from(ErrorKind::QuotaExceeded),
                JobFailureCode::DiskFull,
                JobFailureCode::DiskFull,
            ),
            (
                Error::from(ErrorKind::OutOfMemory),
                JobFailureCode::OutOfMemory,
                JobFailureCode::OutOfMemory,
            ),
            (
                Error::from(ErrorKind::PermissionDenied),
                JobFailureCode::DiskError,
                JobFailureCode::MoveFailed,
            ),
            (
                Error::other("no space left: par2 password"),
                JobFailureCode::DiskError,
                JobFailureCode::MoveFailed,
            ),
        ] {
            assert_eq!(JobFailure::of_io(&error, &error).code(), met);
            assert_eq!(JobFailure::of_move_io(&error, &error).code(), moving);
        }
    }
}
