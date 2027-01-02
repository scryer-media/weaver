// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why a backup was not made, read or restored. Every cause is a variant; its
// words are made here and nowhere else. The faults are kept by `Arc` because
// an archive reader hands one on both through its stream and beside it.

use std::sync::Arc;

use weaver_server_disk::store::{DiskError, LocationRefused};

use crate::StateError;
use crate::persistence::encryption::{KeyFault, MasterKeyFault, RestoreKeyFault};
use crate::settings::faults::ConfigFault;
use crate::settings::folders::FolderRefused;

use super::stored::BackupTrigger;

// A fault of what a backup stands on, kept as it was given.
#[derive(Debug, Clone, thiserror::Error)]
pub enum BackupSource {
    #[error("{0}")]
    Store(Arc<StateError>),
    #[error("{0}")]
    Sql(Arc<sqlx::Error>),
    #[error("{0}")]
    Disk(Arc<DiskError>),
    #[error("{0}")]
    Files(Arc<std::io::Error>),
    #[error("{0}")]
    Json(Arc<weaver_json::JsonError>),
    #[error("{0}")]
    Task(Arc<tokio::task::JoinError>),
    #[error("failed to persist temporary file: {0}")]
    NotPersisted(Arc<std::io::Error>),
    #[error("{0}")]
    Random(getrandom::Error),
    // The derived key, or the nonce read beside it, is not the cipher's size.
    #[error("{0}")]
    KeyLength(sha2::digest::InvalidLength),
    #[error("{0}")]
    NonceLength(std::array::TryFromSliceError),
}

impl From<tempfile::PersistError> for BackupSource {
    fn from(error: tempfile::PersistError) -> Self {
        Self::NotPersisted(Arc::new(error.error))
    }
}

impl From<getrandom::Error> for BackupSource {
    fn from(error: getrandom::Error) -> Self {
        Self::Random(error)
    }
}

impl From<sha2::digest::InvalidLength> for BackupSource {
    fn from(error: sha2::digest::InvalidLength) -> Self {
        Self::KeyLength(error)
    }
}

impl From<std::array::TryFromSliceError> for BackupSource {
    fn from(error: std::array::TryFromSliceError) -> Self {
        Self::NonceLength(error)
    }
}

macro_rules! source_from {
    ($($variant:ident: $error:ty),* $(,)?) => {$(
        impl From<$error> for BackupSource {
            fn from(error: $error) -> Self {
                Self::$variant(Arc::new(error))
            }
        }
    )*};
}

source_from! {
    Store: StateError,
    Sql: sqlx::Error,
    Disk: DiskError,
    Files: std::io::Error,
    Json: weaver_json::JsonError,
    Task: tokio::task::JoinError,
}

// A folder a restore is told to work in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreFolder {
    Data,
    Intermediate,
    Complete,
    Category,
}

impl std::fmt::Display for RestoreFolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Data => "data_dir",
            Self::Intermediate => "intermediate_dir",
            Self::Complete => "complete_dir",
            Self::Category => "category remap destination",
        })
    }
}

// What a backup, its settings or a restore's options were refused for.
#[derive(Debug, Clone, thiserror::Error)]
pub enum BackupFault {
    #[error("a restore is already pending; restart Weaver before staging another")]
    RestorePending,
    #[error("a restore staging reservation already exists; restart Weaver before retrying")]
    StagingReserved,
    #[error("an automatic backup key is required before enabling automatic backups")]
    AutomaticKeyRequired,
    #[error("an encryption master key is required to create a backup")]
    NoMasterKeyToBackUp,
    #[error("an encryption master key is required")]
    NoMasterKey,
    #[error("automatic backup key cannot be cleared while automatic backups are enabled")]
    AutomaticKeyInUse,
    #[error("automatic backup key needs at least 8 non-whitespace characters")]
    AutomaticKeyTooShort,
    #[error("backup archive contains a duplicate or filesystem-colliding path")]
    PathCollides,
    #[error("backup archive contains a duplicate or case-colliding path")]
    PathCaseCollides,
    #[error("backup archive contains an unsafe path")]
    PathUnsafe,
    #[error("backup archive contains an invalid GNU long-name record")]
    LongNameInvalid,
    #[error("backup archive contains an unsafe or duplicate path")]
    PathUnsafeOrDuplicate,
    #[error("backup archive contains an unsupported entry: non-regular file type")]
    EntryNotAFile,
    #[error("backup archive contains duplicate backup.db")]
    DatabaseTwice,
    #[error("backup archive contains too much long-name metadata")]
    LongNamesTooLarge,
    #[error("backup archive ends with an unresolved GNU long-name record")]
    LongNameUnresolved,
    #[error("backup archive is missing manifest.json as its first entry")]
    ArchiveManifestNotFirst,
    #[error("backup archive contains a non-utf8 entry")]
    EntryNameNotUtf8,
    #[error("backup archive is missing manifest.json")]
    ArchiveManifestMissing,
    #[error("backup archive is missing backup.db")]
    DatabaseMissing,
    #[error("backup archive is too large")]
    ArchiveTooLarge,
    #[error("backup bundle must be a regular file")]
    BundleNotAFile,
    #[error("backup chunk index overflow")]
    ChunkIndexOverflow,
    #[error("backup contains data after its zstd frame")]
    DataAfterFrame,
    #[error("backup contains plaintext after its zstd frame")]
    PlaintextAfterFrame,
    #[error("backup contains undeclared data after its tar archive")]
    DataAfterArchive,
    #[error("backup does not use the logical bundle envelope")]
    NotABundle,
    #[error("backup encryption metadata is invalid")]
    EnvelopeInvalid,
    #[error("backup is missing manifest.json as its first entry")]
    ManifestNotFirst,
    #[error("backup is missing manifest.json")]
    ManifestMissing,
    #[error("backup path must be a directory")]
    StorageNotADirectory,
    #[error("backup path must be absolute")]
    StorageNotAbsolute,
    #[error("backup path is not valid UTF-8")]
    PathNotUtf8,
    #[error("backup paths are too large")]
    PathsTooLarge,
    #[error("backup rewrite worker thread panicked")]
    RewritePanicked,
    #[error("backup service is shutting down")]
    ShuttingDown,
    #[error("cannot reset automatic backup settings while restore recovery is pending")]
    RestoreRecoveryPending,
    #[error("category remap name must not be empty")]
    RemapNameEmpty,
    #[error("choose either setting or clearing the automatic backup key")]
    AutomaticKeySetAndCleared,
    #[error("could not resolve the next local backup time")]
    NoNextRun,
    #[error("daily time must use HH:MM format")]
    DailyTimeInvalid,
    #[error("database restore marker belongs to another restore")]
    MarkerOfAnotherRestore,
    #[error("database restore marker does not match the pending restore")]
    MarkerMismatch,
    #[error("encrypted backup chunk length is truncated")]
    ChunkLengthTruncated,
    #[error("encrypted backup has data after its authenticated terminator")]
    DataAfterTerminator,
    #[error("encrypted backup is missing its authenticated terminator")]
    TerminatorMissing,
    #[error("encrypted backup payload length is invalid")]
    PayloadLengthInvalid,
    #[error("encrypted backup payload is truncated")]
    PayloadTruncated,
    #[error("instance-secrets.json exceeds 1 MiB")]
    SecretsTooLarge,
    #[error("invalid backup filename")]
    FilenameInvalid,
    #[error("legacy backup unexpectedly declares managed packages")]
    LegacyDeclaresPackages,
    #[error("logical backup settings table is missing key/value columns")]
    SettingsColumnsMissing,
    #[error("logical backup has no settings table")]
    SettingsTableMissing,
    #[error("logical bundle declares an unsupported table")]
    TableUnsupported,
    #[error("logical bundle manifest is incomplete")]
    ManifestIncomplete,
    #[error("logical bundle has no instance-secrets checksum")]
    SecretsChecksumMissing,
    #[error("logical restore has no manifest")]
    RestoreWithoutManifest,
    #[error("manifest.json must be the first archive entry and at most 1 MiB")]
    ArchiveManifestMisplaced,
    #[error("manifest.json must be the first entry and at most 1 MiB")]
    ManifestMisplaced,
    #[error("prepared restore contains a link or unsupported entry")]
    PreparedEntryUnsupported,
    #[error("prepared restore database disappeared before it was installed")]
    PreparedDatabaseGoneBeforeInstall,
    #[error("prepared restore database disappeared before promotion")]
    PreparedDatabaseGoneBeforePromotion,
    #[error("ready backup not found")]
    BackupNotFound,
    #[error("restore directory escaped its existing ancestor")]
    RestoreFolderEscaped,
    #[error("restore directory has no existing ancestor")]
    RestoreFolderUnrooted,
    #[error("restored database has no active encryption master key")]
    RestoredWithoutMasterKey,
    #[error("SQLite backup has no path")]
    SqliteWithoutPath,
    #[error("staged instance secrets failed checksum validation")]
    StagedSecretsAltered,
    #[error("staged legacy backup database failed checksum validation")]
    StagedLegacyDatabaseAltered,
    #[error("staged legacy restore has no database checksum")]
    StagedLegacyWithoutChecksum,
    #[error("staged restore promotion journal belongs to another restore")]
    JournalOfAnotherRestore,
    #[error("staged restore ready marker does not match its metadata")]
    ReadyMarkerMismatch,
    #[error("{}", match .0 {
        BackupTrigger::Manual => "a manual backup is already running",
        BackupTrigger::Auto => "an automatic backup is already running",
    })]
    Running(BackupTrigger),
    #[error("backup archive contains more than {0} entries")]
    TooManyEntries(usize),
    #[error("backup archive contains more than {0} files")]
    TooManyFiles(usize),
    #[error("backup archive contains more than {0} raw entries")]
    TooManyRawEntries(usize),
    #[error("backup archive contains undeclared entry {0}")]
    EntryUndeclared(String),
    #[error("backup archive contains unexpected entry {0}")]
    EntryUnexpected(String),
    #[error("backup archive expands beyond {0} bytes")]
    ExpandsBeyond(u64),
    #[error("backup.db exceeds {0} bytes")]
    DatabaseTooLarge(u64),
    #[error("encrypted backup exceeds {0} bytes")]
    EncryptedTooLarge(u64),
    #[error("unsupported encrypted backup version {0}")]
    EnvelopeVersion(u8),
    #[error("backup data does not match its encryption master key: {0}")]
    DataNotOfItsKey(Arc<StateError>),
    #[error("restored database does not match its encryption master key: {0}")]
    RestoredNotOfItsKey(Arc<StateError>),
    #[error("backup has no {0} table")]
    TableMissing(String),
    #[error("rewriting backup table {0} changed its source columns")]
    RewriteChangedColumns(String),
    #[error("manifest has no checksum for {0}")]
    ChecksumMissing(String),
    #[error("{0} failed checksum validation")]
    PartAltered(String),
    #[error("category id {0} not found in backup")]
    CategoryUnknown(u32),
    #[error("category {0} is remapped more than once")]
    RemappedTwice(String),
    #[error("category remaps do not match required source categories: {}", .0.join(", "))]
    RemapsUnused(Vec<String>),
    #[error("source path {0} has conflicting restore destinations")]
    PathRemapsConflict(String),
    #[error("{0} must be an absolute path")]
    FolderNotAbsolute(RestoreFolder),
    #[error("{0} contains an unsafe path component")]
    FolderUnsafe(RestoreFolder),
    #[error("{folder}: {why}")]
    FolderLocation {
        folder: RestoreFolder,
        why: LocationRefused,
    },
    #[error("{0}")]
    Folder(Arc<FolderRefused>),
    #[error("{}", joined(.0))]
    Config(Arc<[ConfigFault]>),
    #[error("{0}")]
    MasterKey(KeyFault),
    #[error("{0}")]
    MasterKeyUnavailable(Arc<MasterKeyFault>),
    #[error("{0}")]
    Unusable(BackupSource),
}

fn joined(faults: &[ConfigFault]) -> String {
    let said: Vec<String> = faults.iter().map(ToString::to_string).collect();
    said.join("; ")
}

// What a backup or restore stopped on that its archive is not to blame for.
#[derive(Debug, Clone, thiserror::Error)]
pub enum BackupIoFault {
    #[error("{0}")]
    Source(BackupSource),
    #[error("backup timed out")]
    TimedOut,
    #[error("backup cancelled during shutdown")]
    CancelledAtShutdown,
    #[cfg(test)]
    #[error("injected restore interruption after {0:?}")]
    InjectedInterruption(super::pending::PromotionPhase),
    #[cfg(test)]
    #[error("injected restore database import failure")]
    InjectedImportFailure,
}

// Why this instance cannot take a backup's encryption key.
#[derive(Debug, Clone, thiserror::Error)]
pub enum RestoreKeyRefused {
    #[error("legacy restore requires the active instance encryption key")]
    NoActiveKey,
    #[error("the active target key changed after the legacy restore was staged")]
    ActiveKeyChanged,
    #[error("promoted encryption key does not match the staged bundle")]
    NotPromoted,
    #[error("{0}")]
    MasterKey(Arc<MasterKeyFault>),
    #[error("{0}")]
    Keystore(Arc<RestoreKeyFault>),
    #[error("{0}")]
    Database(Arc<StateError>),
}

// What an operator is told of a backup that can be restored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreWarning {
    // The extension packages an older Weaver's bundle carries.
    PackagesNotRestored(usize),
    CarriesAutomaticSchedule,
    CarriesBackupPath,
    LegacyFormat,
}

impl std::fmt::Display for RestoreWarning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PackagesNotRestored(count) => write!(
                f,
                "This backup carries {count} post-processing extension package(s) from an older \
                 Weaver. They were not restored — post-processing scripts are now plain files in \
                 the scripts directory, so copy any you still want into it."
            ),
            Self::CarriesAutomaticSchedule => f.write_str(
                "Restore carries the source automatic-backup schedule and encrypted automatic-backup key.",
            ),
            Self::CarriesBackupPath => f.write_str(
                "Restore carries the source custom backup path; review it on this host before the next backup.",
            ),
            Self::LegacyFormat => f.write_str(
                "legacy v1 backup contains no source master key or executable extension packages",
            ),
        }
    }
}

// The wire carries the words.
impl serde::Serialize for RestoreWarning {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

// Why a restore cannot start now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreBlocked {
    Busy,
    Staged,
    NotPristine,
}

impl std::fmt::Display for RestoreBlocked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Busy => "backup or restore already in progress",
            Self::Staged => "a validated restore is staged; restart Weaver to apply it",
            Self::NotPristine => "restore requires an instance with no active jobs or job history",
        })
    }
}

// The wire carries the words.
impl serde::Serialize for RestoreBlocked {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

// What the archive writer stopped on, inside the `io::Error` its stream
// carries.
#[derive(Debug, thiserror::Error)]
pub(super) enum ArchiveFault {
    #[error("backup cancelled")]
    Cancelled,
    #[error("failed to encrypt backup chunk")]
    ChunkNotEncrypted,
    #[error("encrypted backup chunk is too large")]
    ChunkTooLarge,
    #[error("{0} is not a regular file")]
    NotARegularFile(String),
    #[error("{0} exceeds 1 MiB")]
    HeaderTooLarge(String),
    #[error("backup table files do not match the manifest")]
    TablesDiffer,
    #[error("encrypted backup exceeds {0} bytes")]
    EncryptedTooLarge(u64),
    #[error("{0}")]
    KeyDerivation(argon2::Error),
}

impl ArchiveFault {
    pub(super) fn other(self) -> std::io::Error {
        std::io::Error::other(self)
    }

    pub(super) fn invalid(self) -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::InvalidData, self)
    }
}

impl BackupFault {
    pub(super) fn invalid(self) -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::InvalidData, self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // These sentences are API error text, so they are pinned as released.
    #[test]
    fn a_fault_with_values_says_what_it_said() {
        use BackupFault as B;
        let conflict = || Arc::new(StateError::from(crate::persistence::ConflictFault::JobId));
        let rows = [
            (
                B::Running(BackupTrigger::Manual),
                "a manual backup is already running",
            ),
            (
                B::Running(BackupTrigger::Auto),
                "an automatic backup is already running",
            ),
            (
                B::TooManyEntries(3),
                "backup archive contains more than 3 entries",
            ),
            (
                B::TooManyFiles(3),
                "backup archive contains more than 3 files",
            ),
            (
                B::TooManyRawEntries(3),
                "backup archive contains more than 3 raw entries",
            ),
            (
                B::EntryUndeclared("a".into()),
                "backup archive contains undeclared entry a",
            ),
            (
                B::EntryUnexpected("a".into()),
                "backup archive contains unexpected entry a",
            ),
            (B::ExpandsBeyond(9), "backup archive expands beyond 9 bytes"),
            (B::DatabaseTooLarge(9), "backup.db exceeds 9 bytes"),
            (B::EncryptedTooLarge(9), "encrypted backup exceeds 9 bytes"),
            (
                B::EnvelopeVersion(4),
                "unsupported encrypted backup version 4",
            ),
            (
                B::DataNotOfItsKey(conflict()),
                "backup data does not match its encryption master key: \
                 state conflict: invalid job id",
            ),
            (
                B::RestoredNotOfItsKey(conflict()),
                "restored database does not match its encryption master key: \
                 state conflict: invalid job id",
            ),
            (B::TableMissing("jobs".into()), "backup has no jobs table"),
            (
                B::RewriteChangedColumns("jobs".into()),
                "rewriting backup table jobs changed its source columns",
            ),
            (
                B::ChecksumMissing("a".into()),
                "manifest has no checksum for a",
            ),
            (B::PartAltered("a".into()), "a failed checksum validation"),
            (B::CategoryUnknown(5), "category id 5 not found in backup"),
            (
                B::RemappedTwice("tv".into()),
                "category tv is remapped more than once",
            ),
            (
                B::RemapsUnused(vec!["a".into(), "b".into()]),
                "category remaps do not match required source categories: a, b",
            ),
            (
                B::PathRemapsConflict("/a".into()),
                "source path /a has conflicting restore destinations",
            ),
            (
                B::FolderNotAbsolute(RestoreFolder::Data),
                "data_dir must be an absolute path",
            ),
            (
                B::FolderUnsafe(RestoreFolder::Category),
                "category remap destination contains an unsafe path component",
            ),
        ];
        for (fault, words) in rows {
            assert_eq!(fault.to_string(), words);
        }
    }

    #[test]
    fn a_restores_notes_reach_the_wire_as_their_words() {
        for blocked in [
            RestoreBlocked::Busy,
            RestoreBlocked::Staged,
            RestoreBlocked::NotPristine,
        ] {
            assert_eq!(
                serde_json::to_value(blocked).unwrap(),
                serde_json::Value::String(blocked.to_string())
            );
        }
        assert_eq!(
            serde_json::to_value(RestoreWarning::LegacyFormat).unwrap(),
            "legacy v1 backup contains no source master key or executable extension packages"
        );
    }
}
