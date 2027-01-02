// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Why the store failed, by cause. A driver's error is read once, where it
// enters (`SqlFault`); from there on nothing looks at its words.

use super::database_target::DATABASE_URL_ENV;
use super::error::{ServerChoiceFault, StateError};
use weaver_server_base::closed_words::closed_words;
use weaver_server_base::date_text::DateTextFault;

// An error of a library this crate does not name, kept as the cause's source.
pub type Source = Box<dyn std::error::Error + Send + Sync>;

// What a database driver's error means to whoever decides on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlCause {
    // SQLite's file or a table of it is locked for now; nothing was applied.
    Busy,
    // Postgres rolled the transaction back for another: a serialization
    // failure or a deadlock.
    RolledBack,
    // The connection to the server was lost, or none came free.
    ConnectionLost,
    // A unique constraint or index refused the write.
    Unique,
    // A foreign key refused the write.
    ForeignKey,
    // Another constraint refused the write.
    Constraint,
    // The database's disk had no room.
    NoRoom,
    // The disk under the database failed.
    Io,
    // A row or a value of it is not what the statement asked for.
    Decode,
    // Nothing above: the driver's own words say what.
    Other,
}

// SQLite's codes for a file or table that is locked for now: SQLITE_BUSY and
// its RECOVERY, SNAPSHOT and TIMEOUT forms, SQLITE_LOCKED and its SHAREDCACHE
// form. These are the only codes safe to spin on.
const SQLITE_BUSY: [u32; 6] = [5, 261, 517, 773, 6, 262];
// SQLITE_CONSTRAINT's PRIMARYKEY, UNIQUE and ROWID forms.
const SQLITE_UNIQUE: [u32; 3] = [1555, 2067, 2579];
const SQLITE_FOREIGN_KEY: u32 = 787;
const SQLITE_CONSTRAINT: u32 = 19;
// SQLite's result code for a write the disk had no room for; an extended
// code keeps it in its low byte.
const SQLITE_FULL: u32 = 13;
// SQLite's I/O error code, and the extended codes of it a disk with no
// room, or a quota, gives a write. SQLite says SQLITE_FULL only for a write
// the system refused as a full disk; a write a quota refused is an I/O
// error on the write. A sync can be where a network or delayed-allocation
// filesystem first says it has no room, and the shared-memory file is
// grown by a write that a full disk refuses. A truncate takes no room and
// is left an error. These codes also carry I/O errors that are not want of
// room: such a write is held with the others, which loses nothing a
// failure would have kept.
const SQLITE_IOERR: u32 = 10;
const SQLITE_IOERR_WRITE: u32 = SQLITE_IOERR | (3 << 8);
const SQLITE_IOERR_FSYNC: u32 = SQLITE_IOERR | (4 << 8);
const SQLITE_IOERR_SHMSIZE: u32 = SQLITE_IOERR | (19 << 8);

impl SqlCause {
    fn of(error: &sqlx::Error) -> Self {
        match error {
            sqlx::Error::Database(database) => match database.code() {
                // An SQLSTATE is five characters; SQLite's result codes are
                // numbers of four digits at most.
                Some(code) if code.len() == 5 => Self::of_sqlstate(&code),
                Some(code) => code.parse().map_or(Self::Other, Self::of_sqlite),
                None => Self::Other,
            },
            sqlx::Error::Io(error) if weaver_server_disk::operations::is_out_of_space(error) => {
                Self::NoRoom
            }
            // A dropped backend gives no SQLSTATE. A pool with no connection
            // to give sent no statement.
            sqlx::Error::Io(_)
            | sqlx::Error::Tls(_)
            | sqlx::Error::Protocol(_)
            | sqlx::Error::PoolTimedOut => Self::ConnectionLost,
            sqlx::Error::RowNotFound
            | sqlx::Error::TypeNotFound { .. }
            | sqlx::Error::ColumnIndexOutOfBounds { .. }
            | sqlx::Error::ColumnNotFound(_)
            | sqlx::Error::ColumnDecode { .. }
            | sqlx::Error::Decode(_) => Self::Decode,
            // sqlx's enum is open.
            _ => Self::Other,
        }
    }

    fn of_sqlite(code: u32) -> Self {
        match code {
            code if SQLITE_BUSY.contains(&code) => Self::Busy,
            code if SQLITE_UNIQUE.contains(&code) => Self::Unique,
            SQLITE_FOREIGN_KEY => Self::ForeignKey,
            code if code & 0xff == SQLITE_CONSTRAINT => Self::Constraint,
            code if code & 0xff == SQLITE_FULL => Self::NoRoom,
            SQLITE_IOERR_WRITE | SQLITE_IOERR_FSYNC | SQLITE_IOERR_SHMSIZE => Self::NoRoom,
            code if code & 0xff == SQLITE_IOERR => Self::Io,
            _ => Self::Other,
        }
    }

    fn of_sqlstate(code: &str) -> Self {
        match code {
            "40001" | "40P01" => Self::RolledBack,
            "23505" => Self::Unique,
            "23503" => Self::ForeignKey,
            "53100" => Self::NoRoom,
            "58030" => Self::Io,
            // The server ended the session: an administrator, a crash, a
            // dropped database, or one of its session timeouts.
            "57P01" | "57P02" | "57P04" | "57P05" | "25P03" | "25P04" => Self::ConnectionLost,
            code if code.starts_with("08") => Self::ConnectionLost,
            code if code.starts_with("23") => Self::Constraint,
            code if code.starts_with("22") => Self::Decode,
            _ => Self::Other,
        }
    }
}

// What the words of a driver's error start with. The Postgres path names the
// SQLSTATE, or that there was none because the connection failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SqlLead {
    None,
    Postgres,
}

// A database driver's error, with what it means.
#[derive(Debug)]
pub struct SqlFault {
    cause: SqlCause,
    lead: SqlLead,
    error: sqlx::Error,
}

impl SqlFault {
    pub fn cause(&self) -> SqlCause {
        self.cause
    }

    pub(crate) fn postgres(error: sqlx::Error) -> Self {
        Self {
            lead: SqlLead::Postgres,
            ..Self::from(error)
        }
    }
}

impl From<sqlx::Error> for SqlFault {
    fn from(error: sqlx::Error) -> Self {
        Self {
            cause: SqlCause::of(&error),
            lead: SqlLead::None,
            error,
        }
    }
}

impl std::fmt::Display for SqlFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (self.lead, &self.error) {
            (SqlLead::Postgres, sqlx::Error::Database(database)) => {
                if let Some(code) = database.code() {
                    write!(f, "sqlstate={code}; ")?;
                }
            }
            (
                SqlLead::Postgres,
                sqlx::Error::Io(_)
                | sqlx::Error::Tls(_)
                | sqlx::Error::Protocol(_)
                | sqlx::Error::PoolTimedOut,
            ) => f.write_str("connection_error; ")?,
            (SqlLead::Postgres | SqlLead::None, _) => {}
        }
        self.error.fmt(f)
    }
}

impl std::error::Error for SqlFault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

// The write the database's disk had no room for.
#[derive(Debug, thiserror::Error)]
pub enum NoRoom {
    #[error("{0}")]
    Sql(Box<SqlFault>),
    // Told by no driver: a test's full disk, in SQLite's words.
    #[error("database or disk is full")]
    Full,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreFault {
    #[error("{0}")]
    Sql(Box<SqlFault>),
    // The connection was lost at COMMIT, so the write may have landed.
    #[error(
        "commit_outcome_unknown; transaction `{operation}` lost its connection at COMMIT, so it may or may not have committed: {error}"
    )]
    CommitUnknown {
        operation: String,
        error: Box<StateError>,
    },
    // A busy database stayed busy past the writer's deadline.
    #[error(
        "serialized sqlite writer: retry deadline exceeded for operation `{operation}` after {attempts} attempts over {}ms: {error}",
        .waited.as_millis()
    )]
    RetriesExhausted {
        operation: String,
        attempts: usize,
        waited: std::time::Duration,
        error: Box<StateError>,
    },
    #[error("{0}")]
    Io(#[from] std::io::Error),
    #[error("{0}")]
    Json(#[from] weaver_json::JsonError),
    // A stored value `from_stored` could not read, in the words it keeps.
    #[error("{0}")]
    StoredJson(#[from] serde_json::Error),
    #[error("{0}")]
    Number(#[from] std::num::ParseIntError),
    #[error("{0}")]
    Range(#[from] std::num::TryFromIntError),
    #[error("{0}")]
    Time(#[from] DateTextFault),
    #[error("{0}")]
    Base64(#[from] base64::DecodeError),
    // A blocking task that ran part of a call ended without an answer.
    #[error("{task}: {error}")]
    TaskEnded {
        task: StoreTask,
        error: tokio::task::JoinError,
    },
    #[error("{0}")]
    Worker(#[from] WorkerFault),
    #[error("{0}")]
    Open(#[from] OpenFault),
    #[error("{0}")]
    Row(#[from] RowFault),
    #[error("{0}")]
    Migration(Box<MigrationFault>),
    #[error("{0}")]
    Backup(Box<BackupStoreFault>),
    #[error("{0}")]
    Duplicate(#[from] DuplicateStoreFault),
    #[error("{0}")]
    Job(#[from] JobStoreFault),
    #[error("{0}")]
    History(#[from] HistoryStoreFault),
    #[error("{0}")]
    Access(#[from] AccessStoreFault),
    #[error("{0}")]
    Category(#[from] CategoryStoreFault),
    #[error("{0}")]
    TrackerRule(#[from] TrackerRuleStoreFault),
    #[error("{0}")]
    Posting(#[from] PostingStoreFault),
    #[error("{0}")]
    ServerChoice(#[from] ServerChoiceFault),
    #[error("a stored webhook has no known {0}")]
    Webhook(WebhookColumn),
    // The system's random source gave nothing for an id the write needs.
    #[error("{0}")]
    NoRandomBytes(getrandom::Error),
    // The last five are causes their own crates name.
    #[error("{0}")]
    SigningKey(Source),
    #[error("{0}")]
    Scripts(Source),
    #[error("{0}")]
    Rules(Source),
    // A job's outline could not be packed.
    #[error("{0}")]
    Outline(Source),
    // A chunk of metrics history could not be packed or unpacked.
    #[error("{0}")]
    Samples(Source),
    #[error("{0}")]
    Disk(#[from] weaver_server_disk::store::DiskError),
    #[error("failed to persist temporary file: {0}")]
    NotPersisted(std::io::Error),
    // The routes did not take proxies that were saved.
    #[error("{0}")]
    Routes(Source),
    #[error("invalid RSS rule action: {0}")]
    UnknownRssAction(String),
    #[error("unknown part of an RSS feed links a secret: {0}")]
    UnknownRssSecretSlot(String),
    #[error("setting {0} was not stored")]
    SettingNotStored(String),
    #[error("bad usage day {day:?}: {error}")]
    UsageDay { day: String, error: DateTextFault },
    #[error("appearance writer unavailable")]
    AppearanceWriterGone,
    // A test's fault, standing where the store would fail.
    #[error("{words}")]
    Injected {
        cause: SqlCause,
        words: &'static str,
    },
}

impl StoreFault {
    pub const fn injected(words: &'static str) -> Self {
        Self::Injected {
            cause: SqlCause::Other,
            words,
        }
    }

    // What the driver's error under this fault means, where one is.
    pub fn sql_cause(&self) -> Option<SqlCause> {
        match self {
            Self::Sql(fault) => Some(fault.cause()),
            Self::Injected { cause, .. } => Some(*cause),
            Self::CommitUnknown { error, .. } | Self::RetriesExhausted { error, .. } => {
                error.sql_cause()
            }
            Self::Io(_)
            | Self::Json(_)
            | Self::StoredJson(_)
            | Self::Number(_)
            | Self::Range(_)
            | Self::Time(_)
            | Self::Base64(_)
            | Self::TaskEnded { .. }
            | Self::Worker(_)
            | Self::Open(_)
            | Self::Row(_)
            | Self::Migration(_)
            | Self::Backup(_)
            | Self::Duplicate(_)
            | Self::Job(_)
            | Self::History(_)
            | Self::Access(_)
            | Self::Category(_)
            | Self::TrackerRule(_)
            | Self::Posting(_)
            | Self::ServerChoice(_)
            | Self::Webhook(_)
            | Self::NoRandomBytes(_)
            | Self::SigningKey(_)
            | Self::Outline(_)
            | Self::Samples(_)
            | Self::Disk(_)
            | Self::NotPersisted(_)
            | Self::Routes(_)
            | Self::Scripts(_)
            | Self::Rules(_)
            | Self::UnknownRssAction(_)
            | Self::UnknownRssSecretSlot(_)
            | Self::SettingNotStored(_)
            | Self::UsageDay { .. }
            | Self::AppearanceWriterGone => None,
        }
    }
}

impl From<sqlx::Error> for StoreFault {
    fn from(error: sqlx::Error) -> Self {
        Self::Sql(Box::new(error.into()))
    }
}

impl From<getrandom::Error> for StoreFault {
    fn from(error: getrandom::Error) -> Self {
        Self::NoRandomBytes(error)
    }
}

impl From<MigrationFault> for StoreFault {
    fn from(fault: MigrationFault) -> Self {
        Self::Migration(Box::new(fault))
    }
}

impl From<BackupStoreFault> for StoreFault {
    fn from(fault: BackupStoreFault) -> Self {
        Self::Backup(Box::new(fault))
    }
}

impl From<StoreFault> for StateError {
    fn from(fault: StoreFault) -> Self {
        Self::Database(fault)
    }
}

macro_rules! state_error_from {
    ($($fault:ident,)+) => {
        $(
            impl From<$fault> for StateError {
                fn from(fault: $fault) -> Self {
                    Self::Database(fault.into())
                }
            }
        )+
    };
}

state_error_from! {
    WorkerFault,
    OpenFault,
    RowFault,
    MigrationFault,
    BackupStoreFault,
    DuplicateStoreFault,
    JobStoreFault,
    HistoryStoreFault,
    AccessStoreFault,
    CategoryStoreFault,
    TrackerRuleStoreFault,
    PostingStoreFault,
    ServerChoiceFault,
}

impl StateError {
    // What the database driver's error under this one means, where the store
    // failed on one.
    pub fn sql_cause(&self) -> Option<SqlCause> {
        match self {
            Self::Database(fault) => fault.sql_cause(),
            Self::OutOfSpace(_) => Some(SqlCause::NoRoom),
            Self::Io(_)
            | Self::TaskEnded(_)
            | Self::Conflict(_)
            | Self::Refused(_)
            | Self::I2p(_)
            | Self::Network(_)
            | Self::Torrent(_)
            | Self::TorrentRow(_)
            | Self::ApiKey(_)
            | Self::Server(_)
            | Self::Schedule(_)
            | Self::Confirmation(_)
            | Self::Routing(_)
            | Self::Vpn(_)
            | Self::Share(_)
            | Self::Setting(_)
            | Self::Seal(_)
            | Self::FeedVerdict(_)
            | Self::Script(_)
            | Self::NoRandomBytes(_) => None,
        }
    }
}

// The blocking task that ended, by what it was doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreTask {
    CheckpointWrite,
    OutlineCompression,
    SubmissionPreparation,
    ScriptAdmission,
    ScriptSettingsRead,
    Fingerprint,
    DuplicateAdmission,
    Tags,
    PromotionCompletion,
    PromotionRecovery,
    BackfillState,
    BackfillSource,
    BackfillParser,
    BackfillCommit,
    CategoryMade,
    CategoriesRemoved,
}

impl std::fmt::Display for StoreTask {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::CheckpointWrite => "checkpoint writer failed",
            Self::OutlineCompression => "outline compression failed",
            Self::SubmissionPreparation => "staged submission preparation worker panicked",
            Self::ScriptAdmission => "queue script admission task failed",
            Self::ScriptSettingsRead => "the script settings read did not finish",
            Self::Fingerprint => "fingerprint worker panicked",
            Self::DuplicateAdmission => "duplicate admission worker panicked",
            Self::Tags => "tag worker panicked",
            Self::PromotionCompletion => "promotion completion worker panicked",
            Self::PromotionRecovery => "promotion recovery worker panicked",
            Self::BackfillState => "duplicate backfill state worker panicked",
            Self::BackfillSource => "duplicate backfill source worker panicked",
            Self::BackfillParser => "duplicate backfill parser worker panicked",
            Self::BackfillCommit => "duplicate backfill commit worker panicked",
            Self::CategoryMade => "making a category ended early",
            Self::CategoriesRemoved => "removing categories ended early",
        })
    }
}

impl StateError {
    // The end of a blocking task that gave no answer.
    pub fn task_ended(task: StoreTask, error: tokio::task::JoinError) -> Self {
        Self::Database(StoreFault::TaskEnded { task, error })
    }
}

// Why a thread or queue the store runs on gave no answer.
#[derive(Debug, thiserror::Error)]
pub enum WorkerFault {
    #[error("database runtime worker stopped")]
    Stopped,
    #[error("database runtime worker panicked")]
    Panicked,
    #[error("database read worker stopped")]
    ReadStopped,
    #[error("database read worker panicked")]
    ReadPanicked,
    #[error("database writer queue closed")]
    WriterQueueClosed,
    #[error("database writer flush failed")]
    FlushFailed,
    #[error("schema migration worker thread panicked")]
    MigrationPanicked,
    #[error("encryption key lock poisoned")]
    KeyLockPoisoned,
    #[error("checkpoint execution stopped: {0}")]
    CheckpointStopped(tokio::sync::AcquireError),
    #[error("checkpoint cancelled before durability acknowledgment")]
    CheckpointCancelled,
    #[error("the checkpoint's write ended in a panic")]
    CheckpointPanicked,
    #[error("checkpoint failure reporting closed")]
    CheckpointReportsClosed,
    #[error("unresolved graph checkpoint writes: {0}")]
    CheckpointsUnresolved(UnresolvedCheckpoints),
    #[error("queue script admission lost: {0}")]
    ScriptAdmissionLost(tokio::sync::oneshot::error::RecvError),
    // The pipeline's queue for what a settled script did has closed.
    #[error("channel closed")]
    PipelineGone,
}

// The jobs whose graph checkpoint still stands refused, each with why.
#[derive(Debug)]
pub struct UnresolvedCheckpoints(
    pub  Vec<(
        weaver_server_base::jobs::ids::JobId,
        std::sync::Arc<StateError>,
    )>,
);

impl std::fmt::Display for UnresolvedCheckpoints {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, (job, error)) in self.0.iter().enumerate() {
            if index > 0 {
                f.write_str("; ")?;
            }
            write!(f, "job {}: {error}", job.0)?;
        }
        Ok(())
    }
}

// Why a database is not opened, or not the one a call is for.
#[derive(Debug, thiserror::Error)]
pub enum OpenFault {
    #[error("invalid SQLite URL: {0}")]
    SqliteUrl(sqlx::Error),
    #[error("invalid PostgreSQL database URL: {0}")]
    PostgresUrl(sqlx::Error),
    #[error("failed to read {DATABASE_URL_ENV}: {0}")]
    UrlUnreadable(std::env::VarError),
    #[error(
        "unsupported {DATABASE_URL_ENV} scheme; expected postgres://, postgresql://, or sqlite:"
    )]
    UrlScheme,
    #[error("cannot open SQLite database {label}: {error}")]
    Sqlite { label: String, error: sqlx::Error },
    #[error("cannot open PostgreSQL database: {0}")]
    Postgres(sqlx::Error),
    #[error("cannot start the WAL checkpoint task: {0}")]
    CheckpointTask(std::io::Error),
    #[error("cannot open the WAL checkpoint connection: {0}")]
    CheckpointConnection(CheckpointConnectionFault),
    #[error("operation `{0}` requires sqlite datastore")]
    OperationNeedsSqlite(super::write_label::WriteLabel),
    #[error("run_sql_blocking_local requires sqlite datastore")]
    LocalCallNeedsSqlite,
    #[error("sqlite maintenance requires a sqlite datastore")]
    MaintenanceNeedsSqlite,
    #[error("postgres maintenance requires a postgres datastore")]
    MaintenanceNeedsPostgres,
    #[error("failed to parse TOML: {0}")]
    LegacyConfig(Source),
}

// Why the WAL checkpoint task has no connection.
#[derive(Debug, thiserror::Error)]
pub enum CheckpointConnectionFault {
    #[error("{0}")]
    Runtime(std::io::Error),
    #[error("{0}")]
    Connect(sqlx::Error),
    #[error("the WAL checkpoint task stopped before it opened")]
    Stopped,
}

closed_words! {
    // The pragmas a maintenance snapshot reads its page counts from.
    PagePragma {
        PageSize => "page_size",
        PageCount => "page_count",
        FreelistCount => "freelist_count",
    }
}

closed_words! {
    // How a WAL checkpoint treats the writers.
    CheckpointMode {
        Passive => "PASSIVE",
        Truncate => "TRUNCATE",
    }
}

// Why a statement's row or value does not serve its reader.
#[derive(Debug, thiserror::Error)]
pub enum RowFault {
    #[error("sql placeholder mismatch: expected {expected} bind(s), received {received}")]
    Placeholders { expected: usize, received: usize },
    #[error("failed decode {column} as optional text: {text}; {number}")]
    NeitherTextNorNumber {
        column: String,
        text: Box<sqlx::Error>,
        number: Box<sqlx::Error>,
    },
    #[error("value out of range for i32 column {column}: {value}")]
    PastI32 { column: String, value: i64 },
    #[error("PRAGMA {0} returned no rows")]
    PragmaEmpty(PagePragma),
    #[error("wal_checkpoint({0}) returned no rows")]
    CheckpointEmpty(CheckpointMode),
    #[error("missing synchronous")]
    NoSynchronous,
}

// Why the database's schema is not brought to this build's, by cause.
#[derive(Debug, thiserror::Error)]
pub enum MigrationFault {
    #[error("database migration check failed; pending migrations: {}", .0.join(", "))]
    Pending(Vec<String>),
    #[error("database migration check failed; pending PostgreSQL migrations: {}", .0.join(", "))]
    PostgresPending(Vec<String>),
    #[error("replay_catalog_into_fresh_db requires an empty database")]
    ReplayNotEmpty,
    #[error("replay_catalog_into_fresh_db requires an empty PostgreSQL database")]
    PostgresReplayNotEmpty,
    #[error("missing PostgreSQL baseline at or below {0:04}")]
    NoBaselineBelow(i64),
    #[error("missing PostgreSQL baseline through {0:04}")]
    NoBaselineThrough(i64),
    #[error("PostgreSQL migration {0} was not applied successfully")]
    PostgresFailedBefore(String),
    #[error("checksum mismatch for PostgreSQL migrations: {}", .0.join(", "))]
    PostgresChecksums(Vec<String>),
    #[error(
        "PostgreSQL migrations newer than supported ({supported}): {}. Please update Weaver.",
        .found.join(", ")
    )]
    PostgresNewer { supported: i64, found: Vec<String> },
    #[error(
        "PostgreSQL database contains application schema or data but has no applied migration ledger"
    )]
    PostgresNoLedger,
    #[error("failed to apply PostgreSQL migration {version:04}: {error}")]
    PostgresNotApplied { version: i64, error: sqlx::Error },
    #[error("PostgreSQL migration hook '{0}' is not implemented")]
    PostgresHookMissing(String),
    #[error("pg_trgm is not in pg_extension after CREATE EXTENSION")]
    NoTrigramExtension,
    #[error("failed to decompress migration catalog: {0}")]
    CatalogCompressed(std::io::Error),
    #[error("failed to decompress migration payload: {0}")]
    PayloadCompressed(std::io::Error),
    #[error("embedded migration payload checksum mismatch")]
    PayloadChecksum,
    // A piece of the catalog or payload this build carries does not read.
    #[error("{0}")]
    Embedded(Source),
    #[error("unknown migration hook id '{0}'")]
    UnknownHook(String),
    #[error(
        "database has failed migration version {0} recorded in _sqlx_migrations; manual recovery required before startup can continue"
    )]
    FailedBefore(i64),
    #[error("database has unknown migration version {0}")]
    UnknownVersion(i64),
    #[error(
        "database migration {version} description mismatch: ledger `{ledger}`, embedded `{embedded}`"
    )]
    Description {
        version: i64,
        ledger: String,
        embedded: String,
    },
    #[error(
        "database migration {version} checksum algorithm mismatch: ledger `{ledger}`, embedded `{embedded}`"
    )]
    ChecksumAlgorithm {
        version: i64,
        ledger: String,
        embedded: &'static str,
    },
    #[error("database migration {0} checksum mismatch")]
    Checksum(i64),
    #[error("adopt_legacy_schema_to_21 can only run during upgrade")]
    AdoptOnFresh,
    #[error("legacy schema adoption requires an existing schema_version row, found {0:?}")]
    AdoptNoVersion(Option<i64>),
    #[error("unsupported legacy schema version {found} (expected <= {newest})")]
    AdoptNewer { found: i64, newest: i64 },
    #[error("schema_version table is empty")]
    NoSchemaVersion,
    #[error(
        "the scripts directory {} could not be read ({error}); make it readable and start again",
        .directory.display()
    )]
    ScriptsUnreadable {
        directory: std::path::PathBuf,
        error: weaver_server_disk::store::DiskError,
    },
}

// Which way a table's columns were being carried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyDirection {
    Backup,
    Restore,
}

impl std::fmt::Display for CopyDirection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Backup => "backup",
            Self::Restore => "restore",
        })
    }
}

// Why the database's rows are not written to a backup, or not restored from
// one, by cause.
#[derive(Debug, thiserror::Error)]
pub enum BackupStoreFault {
    #[error("unsupported PostgreSQL {direction} column type {kind} for {table}.{column}")]
    ColumnType {
        direction: CopyDirection,
        kind: String,
        table: String,
        column: String,
    },
    #[error("restore target is missing table {0}")]
    TargetTableMissing(String),
    #[error("source database is missing {0}")]
    SourceTableMissing(String),
    #[error("category {0} has no resolved restore destination")]
    CategoryUnplaced(String),
    #[error("a restored proxy cannot be read: {0}")]
    ProxyUnreadable(weaver_json::JsonError),
    #[error(
        "backup table set does not match restore catalog: missing [{}], unexpected [{}]",
        .missing.join(", "), .unexpected.join(", ")
    )]
    TableSet {
        missing: Vec<String>,
        unexpected: Vec<String>,
    },
    #[error("backup table {table} contains unsupported source columns: {}", .columns.join(", "))]
    UnsupportedColumns { table: String, columns: Vec<String> },
    #[error("backup table {table} is missing required target columns: {}", .columns.join(", "))]
    MissingColumns { table: String, columns: Vec<String> },
    #[error("failed to import backup row {table}:{line}: {error}")]
    RowNotImported {
        table: String,
        line: usize,
        error: sqlx::Error,
    },
    #[error("failed to import the stored NZB of backup row {table}:{line}: {error}")]
    NzbNotImported {
        table: String,
        line: usize,
        error: sqlx::Error,
    },
    #[error("backup row {table} has no {column}")]
    NoOwner { table: String, column: &'static str },
    #[error("backup row exceeds {0} bytes")]
    RowTooLarge(usize),
    #[error("backup row {file}:{line} is not an object")]
    RowNotObject { file: String, line: usize },
    #[error("backup blob is missing base64 bytes")]
    BlobMissing,
    #[error("restored table {table} row count mismatch: expected {expected}, got {found}")]
    RowCount {
        table: String,
        expected: u64,
        found: u64,
    },
    #[error("backup table {0} has invalid part metadata")]
    PartMetadata(String),
    #[error("restored database has {0} foreign-key violations")]
    ForeignKeys(i64),
    #[error("backup table {0} row is not an object")]
    TableRowNotObject(String),
    #[error("backup table {0} row columns do not match its manifest")]
    RowColumns(String),
    #[error("backup table {0} failed checksum or row-count validation")]
    Checksum(String),
    #[error("backup table has no parent directory")]
    NoParent,
    #[error("appended backup row for {0} does not match its source columns")]
    AppendedColumns(String),
    #[error("backup table row count overflow")]
    RowCountOverflow,
    #[error("legacy backup contains encrypted values but the target has no encryption key")]
    LegacyNoKey,
    #[error("SQLite backup has no path")]
    NoPath,
    #[error("backup catalog classifies a table more than once")]
    CatalogTwice,
    #[error(
        "backup catalog mismatch: unclassified [{}], nonexistent [{}]",
        .unclassified.join(", "), .nonexistent.join(", ")
    )]
    CatalogMismatch {
        unclassified: Vec<String>,
        nonexistent: Vec<String>,
    },
    #[error("legacy table name cannot be represented safely in a backup")]
    LegacyTableName,
    #[error("backup export cancelled")]
    Cancelled,
    #[error("backup catalog dependencies contain a cycle")]
    CatalogCycle,
    #[error("restored networking configuration is missing the System egress")]
    NoSystemEgress,
}

// Why a job's duplicate identity, or the group it is in, cannot be read or
// written, by cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DuplicateStoreFault {
    #[error("semantic duplicate group disappeared")]
    GroupGone,
    #[error("semantic duplicate group disappeared during materialization")]
    GroupGoneMaterializing,
    #[error("semantic duplicate group disappeared during promotion")]
    GroupGonePromoting,
    #[error("idempotency claim disappeared")]
    ClaimGone,
    #[error("SCORE duplicate admission requires durable source material")]
    NoSource,
    #[error("invalid duplicate lifecycle")]
    Lifecycle,
    #[error("semantic candidate source NZB is missing")]
    CandidateNzbMissing,
    #[error("invalid semantic candidate state")]
    CandidateState,
    #[error("invalid promotion state")]
    PromotionState,
    #[error("invalid duplicate admission action")]
    AdmissionAction,
    #[error("invalid duplicate admission reason")]
    AdmissionReason,
    #[error("invalid duplicate fingerprint kind")]
    FingerprintKind,
    #[error("invalid duplicate fingerprint digest")]
    FingerprintDigest,
}

// Why a job's stored rows cannot be read or written, by cause.
#[derive(Debug, thiserror::Error)]
pub enum JobStoreFault {
    #[error("job id is too large")]
    IdTooLarge,
    #[error("job id is out of range")]
    IdRange,
    #[error("adopted file index {0} is out of range")]
    AdoptedFile(i64),
    #[error("invalid archive passwords: {0}")]
    ArchivePasswords(serde_json::Error),
    #[error("the archive passwords could not be written: {0}")]
    ArchivePasswordsUnwritable(weaver_json::JsonError),
    #[error("unknown archive password source {0}")]
    ArchivePasswordSource(String),
    #[error("encryption key is required to store archive passwords")]
    NoKeyToSeal,
    #[error("encryption key is required to restore archive passwords")]
    NoKeyToOpen,
    #[error("invalid MD5 length: {0}")]
    Md5Length(usize),
    #[error("a send's share id is outside the supported range")]
    SendShareId,
    #[error("cannot admit missing active NZB {0}")]
    NzbMissing(u64),
}

// Why history's stored rows, or the operations on them, cannot be read or
// written, by cause.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HistoryStoreFault {
    #[error("history share id is outside the supported range")]
    ShareId,
    #[error("history share port is outside the supported range")]
    SharePort,
    #[error("unknown job protocol: {0}")]
    Protocol(String),
    #[error("invalid async operation state `{0}`")]
    OperationState(String),
    #[error("invalid async operation target state `{0}`")]
    OperationTargetState(String),
    #[error("invalid history operation kind `{0}`")]
    OperationKind(String),
    #[error("failed to insert async operation")]
    OperationNotInserted,
    #[error("restart history row disappeared")]
    RestartRowGone,
}

// Why a stored way in cannot be read or written, by cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AccessStoreFault {
    #[error("unknown stored OAuth scope")]
    OAuthScope,
    #[error("a new OAuth grant returned no id")]
    NoGrantId,
    #[error("a new paired device returned no id")]
    NoDeviceId,
    #[error("a browser session names no known sign-in")]
    SessionSignIn,
    #[error("browser session is no longer active")]
    SessionEnded,
}

// Why a category's row cannot be read, by cause.
#[derive(Debug, thiserror::Error)]
pub enum CategoryStoreFault {
    #[error("category share id is outside the supported range")]
    ShareId,
    #[error("category share destination names only a share or only a folder")]
    ShareHalfNamed,
    #[error("category seeding policy is not valid: {0}")]
    Seeding(weaver_json::JsonError),
    #[error("category upload cap {0} is not valid")]
    UploadCap(String),
    #[error("category content layout {0} is not valid")]
    ContentLayout(String),
}

// A stored column of a tracker rule that holds a transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PreferColumn {
    Downloading,
    Seeding,
}

impl PreferColumn {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Downloading => "prefer_downloading",
            Self::Seeding => "prefer_seeding",
        }
    }
}

impl std::fmt::Display for PreferColumn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

// Why a tracker rule's row cannot be read or written, by cause.
#[derive(Debug, thiserror::Error)]
pub enum TrackerRuleStoreFault {
    #[error("tracker rule {column} {stored} is not known")]
    Prefer {
        column: PreferColumn,
        stored: String,
    },
    #[error("tracker rule seeding policy is not valid: {0}")]
    Seeding(weaver_json::JsonError),
    #[error("tracker rule binding is not valid: {0}")]
    Binding(weaver_json::JsonError),
    #[error("tracker rule id {0} is not valid")]
    Id(i64),
    #[error("invalid tracker rule id")]
    ListedId,
    #[error("no tracker rule id is left")]
    IdsExhausted,
    #[error("tracker rule client {0} is not known")]
    Client(String),
    #[error("tracker rule encryption {0} is not known")]
    Encryption(String),
    #[error("tracker rule upload cap {0} is not valid")]
    UploadCap(String),
    #[error("a tracker rule's archive passwords are not valid")]
    ArchivePasswordsUnreadable,
    // The bound the list broke is the settings crate's.
    #[error("a tracker rule's archive passwords {0}")]
    ArchivePasswords(Source),
}

// Why a posting job's rows cannot be read or written, by cause.
#[derive(Debug, thiserror::Error)]
pub enum PostingStoreFault {
    // `what` names the column; `value` is what it holds, or why it does not
    // open.
    #[error("stored posting {what} is not valid: {value}")]
    NotValid { what: String, value: String },
    // An opened list does not decode.
    #[error("stored posting {what} is not valid: {error}")]
    List {
        what: &'static str,
        error: weaver_json::JsonError,
    },
    #[error(
        "tracker and web seed URLs are not stored without a saved encryption key: configure a key store or set WEAVER_ENCRYPTION_KEY"
    )]
    NoSavedKey,
}

// A stored value of a webhook.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WebhookColumn {
    Feed,
    Method,
    Route,
    ContentType,
    Id,
    SecretSlot,
}

impl std::fmt::Display for WebhookColumn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Feed => "feed",
            Self::Method => "method",
            Self::Route => "route",
            Self::ContentType => "content type",
            Self::Id => "id",
            Self::SecretSlot => "secret's part",
        })
    }
}

impl From<WebhookColumn> for StateError {
    fn from(column: WebhookColumn) -> Self {
        Self::Database(StoreFault::Webhook(column))
    }
}

// What a sealed value belongs to, where it did not open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealedSecret {
    ArchivePassword,
    ArchivePasswords,
    RuleArchivePasswords,
    PrivateKey,
    RulePrivateKey,
}

impl std::fmt::Display for SealedSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ArchivePassword => "archive password",
            Self::ArchivePasswords => "archive passwords",
            Self::RuleArchivePasswords => "a tracker rule's archive passwords",
            Self::PrivateKey => "the SSL private key",
            Self::RulePrivateKey => "a tracker rule's SSL private key",
        })
    }
}

// What a row that keeps a credential is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialRow {
    Server,
    SmbShare,
    RssFeed,
    Proxy,
    CrossSeedSource,
    WebhookAddress,
    WebhookPassword,
    WebhookSigningSecret,
    WebhookHeader,
    VpnSession,
    VpnTunnel,
    SignInProvider,
    OneTimeCode,
    ArchiveJob,
    ArchiveJobCandidates,
    ArchiveCandidate,
}

impl std::fmt::Display for CredentialRow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Server => "server",
            Self::SmbShare => "SMB share",
            Self::RssFeed => "RSS feed",
            Self::Proxy => "proxy",
            Self::CrossSeedSource => "cross-seed search source",
            Self::WebhookAddress => "webhook address",
            Self::WebhookPassword => "webhook password",
            Self::WebhookSigningSecret => "webhook signing secret",
            Self::WebhookHeader => "webhook header",
            Self::VpnSession => "VPN account session",
            Self::VpnTunnel => "VPN account tunnel",
            Self::SignInProvider => "sign-in provider",
            Self::OneTimeCode => "one-time code",
            Self::ArchiveJob => "archive job",
            Self::ArchiveJobCandidates => "archive job candidates",
            Self::ArchiveCandidate => "archive candidate",
        })
    }
}

// What a list of sealed values holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealedList {
    TorrentMetainfo,
    TorrentTrackerUrl,
    RssFeedUrl,
}

impl std::fmt::Display for SealedList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::TorrentMetainfo => "torrent metainfo",
            Self::TorrentTrackerUrl => "torrent tracker URL",
            Self::RssFeedUrl => "RSS feed URL",
        })
    }
}

// A stored credential, by where it is kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoredCredential {
    AutomaticBackupKey,
    // A row of a table, by what the row is.
    Row { kind: CredentialRow, id: i64 },
    Secret { name: String, id: String },
    ScriptInput { name: String, instance: String },
}

impl std::fmt::Display for StoredCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AutomaticBackupKey => f.write_str("persisted automatic backup key"),
            Self::Row { kind, id } => write!(f, "persisted {kind} credential {id}"),
            Self::Secret { name, id } => write!(f, "secret {name} ({id})"),
            Self::ScriptInput { name, instance } => {
                write!(f, "secret input {name} of script instance {instance}")
            }
        }
    }
}

// Why a write does not go with the state it found, by cause.
#[derive(Debug, thiserror::Error)]
pub enum ConflictFault {
    #[error("encryption key required")]
    NoKey,
    #[error("could not encrypt {0}")]
    NotSealed(SealedSecret),
    #[error("could not decrypt {0}")]
    NotOpened(SealedSecret),
    #[error("{0} are not encrypted")]
    PasswordsPlain(SealedSecret),
    #[error("{0} is not encrypted")]
    SecretPlain(SealedSecret),
    #[error("invalid archive passwords")]
    ArchivePasswords,
    #[error("archive password list holds more than {0} entries")]
    TooManyArchivePasswords(usize),
    #[error("archive password list is too large")]
    ArchivePasswordsTooLarge,
    #[error("invalid job id")]
    JobId,
    #[error("validated archive password is not encrypted")]
    ValidatedPasswordPlain,
    #[error("cannot decrypt validated archive password")]
    ValidatedPasswordNotOpened,
    #[error("persisted automatic backup key is not encrypted")]
    BackupKeyPlain,
    #[error("cannot decrypt {credential}: {error}")]
    CredentialNotOpened {
        credential: StoredCredential,
        error: super::encryption::SealFault,
    },
    // A sealed value of a list, by what the list holds.
    #[error("cannot decrypt a stored {kind}: {error}")]
    ListedNotOpened { kind: SealedList, error: Source },
    #[error("an app needs an address to be answered at")]
    NoRedirectAddress,
    #[error("the passkey is too large")]
    PasskeyTooLarge,
    #[error("the passkey cannot be written")]
    PasskeyUnwritable,
    #[error("a stored passkey cannot be read")]
    PasskeyUnreadable,
    #[error("the sign-in provider's client secret cannot be decrypted")]
    ProviderSecret,
    #[error("the sign-in provider's certificates are too large")]
    ProviderCertificates,
    #[error("the stored one-time code settings are not known")]
    OneTimeCodeSettings,
    #[error("a script job can be attached to a feed once")]
    ScriptAttachedTwice,
    #[error("script job not found")]
    ScriptNotFound,
    #[error("only a feed script job can be attached to a feed")]
    ScriptNotForFeeds,
    // Rolls a rules write back; its own refusal is what the caller gets.
    #[error("the write was refused")]
    WriteRefused,
    #[error("could not confirm scripts stopped for job {job} after seven attempts: {error}")]
    ScriptsNotStopped { job: u64, error: Box<StateError> },
    // A tracker file that was not applied, by its own crate's cause.
    #[error("{0}")]
    TrackerFile(Source),
}

impl From<ConflictFault> for StateError {
    fn from(fault: ConflictFault) -> Self {
        Self::Conflict(fault)
    }
}

const _: () = assert!(std::mem::size_of::<StateError>() < 128);

#[cfg(test)]
mod tests;
