// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The upload and posting tables' statements. Every write is one transaction through
// the writer gate; every read goes to the read executor. Lists page in SQL
// on an index: the unfiltered list on the primary key, a list by status on
// `(status, id)`, the runnable read and the counts of one kind on
// `(kind, status, id)`, retention on `(settled_at)`. The resume state is
// read by its job's id alone, a page's torrent rows by their job ids.
//
// Each call blocks its thread on the database: callers on the async
// runtime call it from a blocking task.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use weaver_server_db::persistence::WriteLabel;

use weaver_posting::{MAX_RESUME_BYTES, PostStage};
use weaver_server_db::persistence::encryption::{EncryptionKey, decrypt_value, seal_value};
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, max_rows_for_engine, max_rows_for_tx,
};
use weaver_server_db::persistence::{StateError, store_fault::PostingStoreFault};
use weaver_server_jobs::jobs::job_id_reservation::reserve_next_job_id_tx;
use weaver_server_settings::tags::{TagStore, delete_job_tags_tx, put_job_tags_tx};

use crate::code::UploadErrorCode;
use crate::model::{
    FIRST_SETTLED_CODE, JobFailure, JobFailureReason, JobPassword, LastTry,
    MAX_FAILURE_FIELD_CHARS, MAX_TORRENT_TEXT_BYTES, MAX_TORRENT_TRACKERS, MAX_TORRENT_URL_BYTES,
    MAX_TORRENT_WEB_SEEDS, MadeTorrent, NewUploadJob, PasswordUnreadable, RemovedFiles, RunTotals,
    SavedState, Settle, StatusCounts, StatusMove, StoredPlace, TextsUnreadable, TorrentJobFormat,
    TorrentList, TorrentOptions, TorrentTexts, UploadCounters, UploadJobRow, UploadKind,
    UploadOutline, UploadStatus, UploadTorrentRow,
};
use crate::settings::{
    MAX_PROFILES, POSTING_DEFAULTS_KEY, PostingSettings, ServerChoiceError, SettingsDecodeError,
    check_profile_name, check_servers, decode_profile, decode_settings, encode_profile,
    encode_settings,
};

const JOB_COLUMNS: &str = "id, kind, name, status, created_at, started_at, settled_at, profile_name, \
     base_dir, total_bytes, total_articles, posted_articles, accepted_articles, failed_tries, \
     reposts, elapsed_ms, \
     error_code, error_text, error_reason, failed_server, failed_message_id, failed_stage, \
     failed_reply_code, failed_reply_text, failed_sends, failed_message_ids, \
     nzb_path, nzb_len, nzb_blake3, staging_dir, staging_bytes, servers, password_in_nzb";

// The columns a job's failure is kept in, in the order `failure_args`
// gives them.
const FAILURE_COLUMNS: [&str; 8] = [
    "error_reason",
    "failed_server",
    "failed_message_id",
    "failed_stage",
    "failed_reply_code",
    "failed_reply_text",
    "failed_sends",
    "failed_message_ids",
];

// `SET` assignments clearing every failure column.
const CLEAR_FAILURE: &str = "error_reason = NULL, failed_server = NULL, \
     failed_message_id = NULL, failed_stage = NULL, failed_reply_code = NULL, \
     failed_reply_text = NULL, failed_sends = NULL, failed_message_ids = NULL";

// A failure's fields as written, each free text cut to `MAX_FAILURE_FIELD_CHARS`.
fn failure_args(failure: Option<&JobFailure>) -> [SqlArg; 8] {
    let cut = |text: &str| -> String { text.chars().take(MAX_FAILURE_FIELD_CHARS).collect() };
    let last = failure.and_then(|failure| failure.last_try.as_ref());
    [
        SqlArg::OptText(failure.map(|failure| failure.reason.code().to_owned())),
        SqlArg::OptText(last.and_then(|last| last.server.as_deref().map(cut))),
        SqlArg::OptText(last.and_then(|last| last.message_id.as_deref().map(cut))),
        SqlArg::OptText(last.map(|last| last.stage.code().to_owned())),
        SqlArg::OptI64(last.and_then(|last| last.reply_code.map(i64::from))),
        SqlArg::OptText(last.and_then(|last| last.reply_text.as_deref().map(cut))),
        SqlArg::OptI64(last.and_then(|last| last.sends.map(i64::from))),
        SqlArg::OptI64(last.and_then(|last| last.message_ids.map(i64::from))),
    ]
}

fn failure_from_row(row: &SqlRow) -> Result<Option<JobFailure>, StateError> {
    let Some(reason) = row.opt_text("error_reason")? else {
        return Ok(None);
    };
    let reason =
        JobFailureReason::from_code(&reason).ok_or_else(|| corrupt("failure reason", &reason))?;
    let small = |column: &str| -> Result<Option<u32>, StateError> {
        row.opt_i64(column)?
            .map(|value| u32::try_from(value).map_err(|_| corrupt(column, value)))
            .transpose()
    };
    let last_try = match row.opt_text("failed_stage")? {
        Some(stage) => Some(LastTry {
            server: row.opt_text("failed_server")?,
            message_id: row.opt_text("failed_message_id")?,
            stage: PostStage::from_code(&stage).ok_or_else(|| corrupt("failure stage", &stage))?,
            reply_code: row
                .opt_i64("failed_reply_code")?
                .map(|code| u16::try_from(code).map_err(|_| corrupt("reply code", code)))
                .transpose()?,
            reply_text: row.opt_text("failed_reply_text")?,
            sends: small("failed_sends")?,
            message_ids: small("failed_message_ids")?,
        }),
        None => None,
    };
    Ok(Some(JobFailure { reason, last_try }))
}

// A torrent job's row as lists read it: none of the text its .torrent
// carries, which `upload_torrent_texts` keeps.
pub(crate) const TORRENT_COLUMNS: &str = "job_id, source_path, format, piece_length, \
     requested_piece_length, total_pieces, private, ignore_dotfiles, start_seeding, \
     torrent_path, torrent_len, torrent_blake3, info_hash_v1, info_hash_v2, seed_job_id";

// What a rule reads of a job, by the primary keys of both tables.
const OUTLINES_SQL: &str = "SELECT j.id AS id, j.kind AS kind, j.name AS name, \
     j.status AS status, j.created_at AS created_at, j.settled_at AS settled_at, \
     j.profile_name AS profile_name, j.base_dir AS base_dir, j.total_bytes AS total_bytes, \
     j.total_articles AS total_articles, j.posted_articles AS posted_articles, \
     j.accepted_articles AS accepted_articles, j.failed_tries AS failed_tries, \
     j.reposts AS reposts, j.elapsed_ms AS elapsed_ms, j.error_code AS error_code, \
     j.password_in_nzb AS password_in_nzb, t.private AS private, \
     t.total_pieces AS total_pieces \
     FROM upload_jobs j LEFT JOIN upload_torrents t ON t.job_id = j.id";

const TORRENT_TEXT_COLUMNS: &str = "job_id, trackers, web_seeds, comment, source";

// The most tasks the torrent creator's `status` lists: as many as
// qBittorrent's creation manager keeps by default.
pub const MAX_TORRENT_TASKS: usize = 256;

// The pick's statements, each of one kind. Of the queued jobs that never
// started: the least staging, then the oldest, of all or of those that fit.
// Of those that started: a page, by id, with the folder each recorded and
// what it still needs.
pub const LEAST_QUEUED_STAGING_SQL: &str = "SELECT MIN(staging_bytes) AS least FROM upload_jobs \
     WHERE kind = {} AND status = {} AND staging_dir IS NULL";
pub const NEXT_QUEUED_SQL: &str = "SELECT id FROM upload_jobs WHERE kind = {} \
     AND status = {} AND staging_dir IS NULL AND id > {} ORDER BY id LIMIT 1";
pub const NEXT_QUEUED_FITTING_SQL: &str = "SELECT id FROM upload_jobs WHERE kind = {} \
     AND status = {} AND staging_dir IS NULL AND staging_bytes <= {} AND id > {} \
     ORDER BY id LIMIT 1";
pub const STARTED_QUEUED_SQL: &str = "SELECT id, staging_dir, staging_bytes FROM upload_jobs \
     WHERE kind = {} AND status = {} AND staging_dir IS NOT NULL AND id > {} \
     ORDER BY id LIMIT {}";

// A queued job that started before: the folder it recorded, and what its
// staging still needs as the queue last judged it, 0 when not since it
// started.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartedQueued {
    pub id: u64,
    pub staging_dir: String,
    pub staging_bytes: u64,
}

// The tags of a posting job past their bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TagsFault {
    #[error("a posting job takes at most {MAX_JOB_TAGS} tags, not {0}")]
    TooMany(usize),
    #[error("a tag is at most {MAX_TAG_BYTES} bytes; {0} bytes were given")]
    TooLong(usize),
}

// The texts of a torrent job that cannot be stored.
#[derive(Debug, thiserror::Error)]
pub enum TorrentTextsFault {
    #[error("a torrent takes at most {MAX_TORRENT_TRACKERS} trackers, not {0}")]
    TooManyTrackers(usize),
    #[error("a torrent takes at most {MAX_TORRENT_WEB_SEEDS} web seeds, not {0}")]
    TooManyWebSeeds(usize),
    #[error("a URL is at most {MAX_TORRENT_URL_BYTES} bytes; {0} bytes were given")]
    UrlTooLong(usize),
    #[error("a comment or source is at most {MAX_TORRENT_TEXT_BYTES} bytes; {0} bytes were given")]
    TextTooLong(usize),
    #[error("{0}")]
    Unwritable(#[source] weaver_json::JsonError),
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error(transparent)]
    State(#[from] StateError),
    #[error("the job's saved state is {0} bytes, over the {MAX_RESUME_BYTES} byte bound")]
    StateTooLarge(usize),
    #[error(transparent)]
    Settings(#[from] SettingsDecodeError),
    #[error("there are {MAX_PROFILES} posting profiles already")]
    TooManyProfiles,
    #[error("a posting profile cannot be called {0:?}")]
    ProfileName(String),
    #[error(transparent)]
    Tags(#[from] TagsFault),
    #[error(transparent)]
    TorrentOptions(#[from] TorrentTextsFault),
    #[error(transparent)]
    Servers(#[from] ServerChoiceError),
    #[error("the servers a job posts to cannot be stored: {0}")]
    ServersUnwritable(#[source] weaver_json::JsonError),
    // A key held in memory only is gone at the next start: an archive
    // password is not stored under one.
    #[error(
        "an archive password is not stored without a saved encryption key: configure a key \
         store or set WEAVER_ENCRYPTION_KEY"
    )]
    PasswordNeedsKey,
}

// The most tags one posting job takes, and the longest tag in bytes.
pub const MAX_JOB_TAGS: usize = 32;
pub const MAX_TAG_BYTES: usize = 64;

// Refuse more than `MAX_JOB_TAGS` tags, or a tag over `MAX_TAG_BYTES`.
pub fn check_tags(tags: &[String]) -> Result<(), StoreError> {
    if tags.len() > MAX_JOB_TAGS {
        return Err(TagsFault::TooMany(tags.len()).into());
    }
    if let Some(tag) = tags.iter().find(|tag| tag.len() > MAX_TAG_BYTES) {
        return Err(TagsFault::TooLong(tag.len()).into());
    }
    Ok(())
}

// Refuse a torrent job's text past the bounds: tracker and web seed counts,
// URL length, and comment and source length.
pub fn check_torrent_texts(options: &TorrentTexts) -> Result<(), StoreError> {
    let trackers = options.trackers.iter().map(Vec::len).sum::<usize>();
    if trackers > MAX_TORRENT_TRACKERS {
        return Err(TorrentTextsFault::TooManyTrackers(trackers).into());
    }
    if options.web_seeds.len() > MAX_TORRENT_WEB_SEEDS {
        return Err(TorrentTextsFault::TooManyWebSeeds(options.web_seeds.len()).into());
    }
    let urls = options.trackers.iter().flatten().chain(&options.web_seeds);
    if let Some(url) = urls
        .into_iter()
        .find(|url| url.len() > MAX_TORRENT_URL_BYTES)
    {
        return Err(TorrentTextsFault::UrlTooLong(url.len()).into());
    }
    for text in [&options.comment, &options.source].into_iter().flatten() {
        if text.len() > MAX_TORRENT_TEXT_BYTES {
            return Err(TorrentTextsFault::TextTooLong(text.len()).into());
        }
    }
    Ok(())
}

// A saved profile.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostingProfile {
    pub id: i64,
    pub name: String,
    pub settings: PostingSettings,
    // The servers its jobs post to, in the order they take them; empty for
    // every server that may post.
    pub servers: Vec<u32>,
}

// The posting tables of one database, and counts of the write
// transactions and read statements made through this handle and its
// clones.
#[derive(Clone)]
pub struct PostingStore<D> {
    db: D,
    writes: Arc<AtomicU64>,
    reads: Arc<AtomicU64>,
}

fn corrupt(what: &str, value: impl std::fmt::Display) -> StateError {
    StateError::from(PostingStoreFault::NotValid {
        what: what.to_owned(),
        value: value.to_string(),
    })
}

// For a caller that has no use for which cause it is.
impl From<TextsUnreadable> for StateError {
    fn from(why: TextsUnreadable) -> Self {
        match why {
            TextsUnreadable::Sealed { list, fault } => corrupt(list.name(), fault),
            TextsUnreadable::List { list, error } => PostingStoreFault::List {
                what: list.name(),
                error,
            }
            .into(),
        }
    }
}

// For a caller that has no use for which cause it is.
impl From<PasswordUnreadable> for StateError {
    fn from(why: PasswordUnreadable) -> Self {
        match why {
            PasswordUnreadable::Place(code) => corrupt("password place", code.unwrap_or(-1)),
            PasswordUnreadable::NoKey => corrupt("archive password", "no encryption key"),
            PasswordUnreadable::Sealed(fault) => corrupt("archive password", fault),
        }
    }
}

fn count(row: &SqlRow, column: &str) -> Result<u64, StateError> {
    let value = row.i64(column)?;
    u64::try_from(value).map_err(|_| corrupt(column, value))
}

fn job_from_row(row: &SqlRow) -> Result<UploadJobRow, StateError> {
    let kind = row.i64("kind")?;
    let status = row.i64("status")?;
    let nzb_blake3 = row
        .opt_bytes("nzb_blake3")?
        .map(|bytes| {
            <[u8; 32]>::try_from(bytes.as_slice()).map_err(|_| corrupt("NZB hash", bytes.len()))
        })
        .transpose()?;
    Ok(UploadJobRow {
        id: count(row, "id")?,
        kind: UploadKind::from_code(kind).ok_or_else(|| corrupt("kind", kind))?,
        name: row.text("name")?,
        status: UploadStatus::from_code(status).ok_or_else(|| corrupt("status", status))?,
        created_at: row.i64("created_at")?,
        started_at: row.opt_i64("started_at")?,
        settled_at: row.opt_i64("settled_at")?,
        profile_name: row.opt_text("profile_name")?,
        base_dir: row.text("base_dir")?,
        total_bytes: count(row, "total_bytes")?,
        total_articles: count(row, "total_articles")?,
        counters: UploadCounters {
            posted_articles: count(row, "posted_articles")?,
            accepted_articles: count(row, "accepted_articles")?,
            failed_tries: count(row, "failed_tries")?,
            reposts: count(row, "reposts")?,
            elapsed_ms: count(row, "elapsed_ms")?,
        },
        error_code: row
            .opt_text("error_code")?
            .map(UploadErrorCode::from_stored),
        error_text: row.opt_text("error_text")?,
        failure: failure_from_row(row)?,
        nzb_path: row.opt_text("nzb_path")?,
        nzb_len: row
            .opt_i64("nzb_len")?
            .map(|len| u64::try_from(len).map_err(|_| corrupt("NZB length", len)))
            .transpose()?,
        nzb_blake3,
        staging_dir: row.opt_text("staging_dir")?,
        staging_bytes: count(row, "staging_bytes")?,
        servers: match row.opt_text("servers")? {
            Some(text) => decode_servers(&text)?,
            None => Vec::new(),
        },
        password: row.opt_i64("password_in_nzb")?.map(StoredPlace::from_code),
    })
}

fn outline_from_row(row: &SqlRow) -> Result<UploadOutline, StateError> {
    let kind = row.i64("kind")?;
    let status = row.i64("status")?;
    Ok(UploadOutline {
        id: count(row, "id")?,
        kind: UploadKind::from_code(kind).ok_or_else(|| corrupt("kind", kind))?,
        name: row.text("name")?,
        status: UploadStatus::from_code(status).ok_or_else(|| corrupt("status", status))?,
        created_at: row.i64("created_at")?,
        settled_at: row.opt_i64("settled_at")?,
        profile_name: row.opt_text("profile_name")?,
        base_dir: row.text("base_dir")?,
        total_bytes: count(row, "total_bytes")?,
        total_articles: count(row, "total_articles")?,
        counters: UploadCounters {
            posted_articles: count(row, "posted_articles")?,
            accepted_articles: count(row, "accepted_articles")?,
            failed_tries: count(row, "failed_tries")?,
            reposts: count(row, "reposts")?,
            elapsed_ms: count(row, "elapsed_ms")?,
        },
        error_code: row
            .opt_text("error_code")?
            .map(UploadErrorCode::from_stored),
        has_password: row.opt_i64("password_in_nzb")?.is_some(),
        private: row.opt_bool("private")?.unwrap_or(false),
        total_pieces: row
            .opt_i64("total_pieces")?
            .map(|pieces| u64::try_from(pieces).map_err(|_| corrupt("total pieces", pieces)))
            .transpose()?,
    })
}

fn fixed<const N: usize>(row: &SqlRow, column: &str) -> Result<Option<[u8; N]>, StateError> {
    row.opt_bytes(column)?
        .map(|bytes| {
            <[u8; N]>::try_from(bytes.as_slice()).map_err(|_| corrupt(column, bytes.len()))
        })
        .transpose()
}

fn torrent_from_row(row: &SqlRow) -> Result<UploadTorrentRow, StateError> {
    let format = row.i64("format")?;
    let piece_length = row.i64("piece_length")?;
    let requested = row.i64("requested_piece_length")?;
    let opt_id = |column: &str| -> Result<Option<u64>, StateError> {
        row.opt_i64(column)?
            .map(|id| u64::try_from(id).map_err(|_| corrupt(column, id)))
            .transpose()
    };
    let made = match row.opt_text("torrent_path")? {
        Some(path) => Some(MadeTorrent {
            path,
            len: opt_id("torrent_len")?.unwrap_or(0),
            blake3: fixed(row, "torrent_blake3")?.unwrap_or_default(),
            info_hash_v1: fixed(row, "info_hash_v1")?,
            info_hash_v2: fixed(row, "info_hash_v2")?,
        }),
        None => None,
    };
    Ok(UploadTorrentRow {
        job_id: count(row, "job_id")?,
        options: TorrentOptions {
            source_path: row.text("source_path")?,
            format: TorrentJobFormat::from_code(format)
                .ok_or_else(|| corrupt("torrent format", format))?,
            piece_length: u32::try_from(piece_length)
                .map_err(|_| corrupt("piece length", piece_length))?,
            requested_piece_length: u32::try_from(requested)
                .map_err(|_| corrupt("requested piece length", requested))?,
            total_pieces: count(row, "total_pieces")?,
            private: row.i64("private")? != 0,
            ignore_dotfiles: row.i64("ignore_dotfiles")? != 0,
            start_seeding: row.i64("start_seeding")? != 0,
        },
        made,
        seed_job_id: opt_id("seed_job_id")?,
    })
}

// A torrent's trackers or web seeds as stored: their JSON, sealed with the
// instance key, for a URL carries a tracker's passkey or a login. An empty
// list has nothing to seal. A key held in memory only is gone at the next
// start, so no URL is stored under one.
fn seal_urls<T: serde::Serialize>(
    key: Option<&EncryptionKey>,
    urls: &[T],
) -> Result<String, StoreError> {
    let json = weaver_json::to_string(urls).map_err(TorrentTextsFault::Unwritable)?;
    if urls.is_empty() {
        return Ok(json);
    }
    let key = key
        .filter(|key| !key.is_ephemeral())
        .ok_or_else(|| StateError::from(PostingStoreFault::NoSavedKey))?;
    Ok(seal_value(key, &json).map_err(StateError::from)?)
}

// What `seal_urls` stored, opened. A list written before it was sealed
// reads as it is.
fn open_urls<T: serde::de::DeserializeOwned>(
    key: Option<&EncryptionKey>,
    list: TorrentList,
    stored: String,
) -> Result<Vec<T>, TextsUnreadable> {
    let json = match key {
        Some(key) => {
            decrypt_value(key, &stored).map_err(|fault| TextsUnreadable::Sealed { list, fault })?
        }
        None => stored,
    };
    weaver_json::from_str(&json).map_err(|error| TextsUnreadable::List { list, error })
}

fn texts_from_row(
    key: Option<&EncryptionKey>,
    row: &SqlRow,
) -> Result<(u64, TorrentTexts), StateError> {
    Ok((count(row, "job_id")?, texts_read_from_row(key, row)??))
}

// A texts row with its lists opened: the outer error when a column could
// not be read, the inner one when a list does not open or decode.
fn texts_read_from_row(
    key: Option<&EncryptionKey>,
    row: &SqlRow,
) -> Result<Result<TorrentTexts, TextsUnreadable>, StateError> {
    let trackers = row.text("trackers")?;
    let web_seeds = row.text("web_seeds")?;
    let comment = row.opt_text("comment")?;
    let source = row.opt_text("source")?;
    let opened = open_urls(key, TorrentList::Trackers, trackers).and_then(|trackers| {
        Ok(TorrentTexts {
            trackers,
            web_seeds: open_urls(key, TorrentList::WebSeeds, web_seeds)?,
            comment,
            source,
        })
    });
    Ok(opened)
}

fn removed_from_row(row: &SqlRow) -> Result<RemovedFiles, StateError> {
    Ok(RemovedFiles {
        id: count(row, "id")?,
        nzb_path: row.opt_text("nzb_path")?,
        torrent_path: row.opt_text("torrent_path")?,
    })
}

// A job's chosen servers as stored: a JSON array of ids, or none for every
// server that may post.
fn encode_servers(servers: &[u32]) -> Result<Option<String>, StoreError> {
    if servers.is_empty() {
        return Ok(None);
    }
    weaver_json::to_string(servers)
        .map(Some)
        .map_err(StoreError::ServersUnwritable)
}

fn decode_servers(text: &str) -> Result<Vec<u32>, StateError> {
    let servers: Vec<u32> =
        weaver_json::from_str(text).map_err(|error| corrupt("servers", error))?;
    check_servers(&servers).map_err(|error| corrupt("servers", error))?;
    Ok(servers)
}

// A stored archive password, opened, and where it is given.
fn open_password(
    key: Option<&EncryptionKey>,
    place: Option<i64>,
    sealed: &str,
) -> Result<JobPassword, PasswordUnreadable> {
    let place = match place.map(StoredPlace::from_code) {
        Some(StoredPlace::Known(place)) => place,
        Some(StoredPlace::Unknown(code)) => return Err(PasswordUnreadable::Place(Some(code))),
        None => return Err(PasswordUnreadable::Place(None)),
    };
    let key = key.ok_or(PasswordUnreadable::NoKey)?;
    let text = decrypt_value(key, sealed).map_err(PasswordUnreadable::Sealed)?;
    Ok(JobPassword { text, place })
}

fn db_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn id_list(ids: &[u64]) -> (String, Vec<SqlArg>) {
    (
        vec!["{}"; ids.len()].join(", "),
        ids.iter().map(|&id| SqlArg::I64(db_i64(id))).collect(),
    )
}

fn counter_args(counters: &UploadCounters) -> [SqlArg; 5] {
    [
        SqlArg::I64(db_i64(counters.posted_articles)),
        SqlArg::I64(db_i64(counters.accepted_articles)),
        SqlArg::I64(db_i64(counters.failed_tries)),
        SqlArg::I64(db_i64(counters.reposts)),
        SqlArg::I64(db_i64(counters.elapsed_ms)),
    ]
}

fn totals_args(totals: Option<RunTotals>) -> [SqlArg; 2] {
    [
        SqlArg::OptI64(totals.map(|totals| db_i64(totals.bytes))),
        SqlArg::OptI64(totals.map(|totals| db_i64(totals.articles))),
    ]
}

impl<D> PostingStore<D>
where
    D: TagStore + Clone + Send + Sync + 'static,
{
    pub fn new(db: D) -> Self {
        Self {
            db,
            writes: Arc::default(),
            reads: Arc::default(),
        }
    }

    pub fn database(&self) -> &D {
        &self.db
    }

    // Write transactions made so far.
    pub fn writes(&self) -> u64 {
        self.writes.load(Ordering::Relaxed)
    }

    fn wrote(&self) {
        self.writes.fetch_add(1, Ordering::Relaxed);
    }

    // Read statements made so far.
    pub fn reads(&self) -> u64 {
        self.reads.load(Ordering::Relaxed)
    }

    // Run one read statement, counted.
    #[track_caller]
    fn read_sql<T, Fut>(&self, future: Fut) -> Result<T, StateError>
    where
        T: Send + 'static,
        Fut: std::future::Future<Output = Result<T, StateError>> + Send + 'static,
    {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.db.run_sql_blocking_read(future)
    }

    // Write `job` under a new job id, with its state and tags, in one
    // transaction. Its id.
    pub fn create(&self, job: NewUploadJob) -> Result<u64, StoreError> {
        self.create_with(job, None, None)
    }

    // Write torrent job `job` as `create` does, with its torrent row.
    pub fn create_torrent(
        &self,
        job: NewUploadJob,
        options: TorrentOptions,
        texts: TorrentTexts,
    ) -> Result<u64, StoreError> {
        check_torrent_texts(&texts)?;
        let key = self.db.encryption_key();
        let trackers = seal_urls(key, &texts.trackers)?;
        let web_seeds = seal_urls(key, &texts.web_seeds)?;
        self.create_with(job, Some((options, texts, trackers, web_seeds)), None)
    }

    // Write torrent job `job` as `create_torrent` does, failed at
    // `settled_at` with `error` (its code and text) as it is written: no
    // state is kept and no run picks it. One transaction.
    pub fn create_failed_torrent(
        &self,
        job: NewUploadJob,
        options: TorrentOptions,
        texts: TorrentTexts,
        settled_at: i64,
        error: (UploadErrorCode, String),
    ) -> Result<u64, StoreError> {
        check_torrent_texts(&texts)?;
        let key = self.db.encryption_key();
        let trackers = seal_urls(key, &texts.trackers)?;
        let web_seeds = seal_urls(key, &texts.web_seeds)?;
        self.create_with(
            job,
            Some((options, texts, trackers, web_seeds)),
            Some((settled_at, error)),
        )
    }

    fn create_with(
        &self,
        job: NewUploadJob,
        torrent: Option<(TorrentOptions, TorrentTexts, String, String)>,
        failed: Option<(i64, (UploadErrorCode, String))>,
    ) -> Result<u64, StoreError> {
        if job.plan.len() > MAX_RESUME_BYTES {
            return Err(StoreError::StateTooLarge(job.plan.len()));
        }
        check_tags(&job.tags)?;
        check_servers(&job.servers)?;
        let servers = encode_servers(&job.servers)?;
        let sealed = match &job.password {
            Some(password) => {
                let key = self
                    .db
                    .encryption_key()
                    .filter(|key| !key.is_ephemeral())
                    .ok_or(StoreError::PasswordNeedsKey)?;
                Some(seal_value(key, &password.text).map_err(StateError::from)?)
            }
            None => None,
        };
        let sealed = Arc::new(sealed);
        let tagged = !job.tags.is_empty();
        let _writer = tagged.then(|| self.db.tag_cache().lock_writer());
        let datastore = self.db.datastore();
        let job = Arc::new(job);
        let torrent = Arc::new(torrent);
        let failed = Arc::new(failed);
        let id = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadCreateJob, |tx| {
                let job = Arc::clone(&job);
                let torrent = Arc::clone(&torrent);
                let failed = Arc::clone(&failed);
                let sealed = Arc::clone(&sealed);
                let servers = servers.clone();
                Box::pin(async move {
                    let id = reserve_next_job_id_tx(tx).await?;
                    let id = db_i64(id);
                    let (status, settled_at, code, text) = match failed.as_ref() {
                        Some((at, (code, text))) => (
                            UploadStatus::Failed,
                            Some(*at),
                            Some(code.as_str().to_owned()),
                            Some(text.clone()),
                        ),
                        None => (UploadStatus::Queued, None, None, None),
                    };
                    tx.execute(
                        "INSERT INTO upload_jobs (id, kind, name, status, created_at, \
                         profile_name, base_dir, total_bytes, total_articles, staging_bytes, \
                         settled_at, error_code, error_text, servers, password_in_nzb) \
                         VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                        &[
                            SqlArg::I64(id),
                            SqlArg::I64(job.kind.code()),
                            SqlArg::Text(job.name.clone()),
                            SqlArg::I64(status.code()),
                            SqlArg::I64(job.created_at),
                            SqlArg::OptText(job.profile_name.clone()),
                            SqlArg::Text(job.base_dir.clone()),
                            SqlArg::I64(db_i64(job.total_bytes)),
                            SqlArg::I64(db_i64(job.total_articles)),
                            SqlArg::I64(db_i64(job.staging_bytes)),
                            SqlArg::OptI64(settled_at),
                            SqlArg::OptText(code),
                            SqlArg::OptText(text),
                            SqlArg::OptText(servers),
                            SqlArg::OptI64(
                                job.password.as_ref().map(|password| password.place.code()),
                            ),
                        ],
                    )
                    .await?;
                    if let Some(sealed) = sealed.as_ref() {
                        tx.execute(
                            "INSERT INTO upload_job_passwords (job_id, password) VALUES ({}, {})",
                            &[SqlArg::I64(id), SqlArg::Text(sealed.clone())],
                        )
                        .await?;
                    }
                    if failed.is_none() {
                        tx.execute(
                            "INSERT INTO upload_job_state (job_id, plan_format, plan) \
                             VALUES ({}, {}, {})",
                            &[
                                SqlArg::I64(id),
                                SqlArg::I64(i64::from(job.plan_format)),
                                SqlArg::Bytes(job.plan.clone()),
                            ],
                        )
                        .await?;
                    }
                    if let Some((options, texts, trackers, web_seeds)) = torrent.as_ref() {
                        tx.execute(
                            "INSERT INTO upload_torrents (job_id, source_path, format, \
                             piece_length, requested_piece_length, total_pieces, private, \
                             ignore_dotfiles, start_seeding) \
                             VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {})",
                            &[
                                SqlArg::I64(id),
                                SqlArg::Text(options.source_path.clone()),
                                SqlArg::I64(options.format.code()),
                                SqlArg::I64(i64::from(options.piece_length)),
                                SqlArg::I64(i64::from(options.requested_piece_length)),
                                SqlArg::I64(db_i64(options.total_pieces)),
                                SqlArg::I64(i64::from(options.private)),
                                SqlArg::I64(i64::from(options.ignore_dotfiles)),
                                SqlArg::I64(i64::from(options.start_seeding)),
                            ],
                        )
                        .await?;
                        tx.execute(
                            "INSERT INTO upload_torrent_texts (job_id, trackers, web_seeds, \
                             comment, source) VALUES ({}, {}, {}, {}, {})",
                            &[
                                SqlArg::I64(id),
                                SqlArg::Text(trackers.clone()),
                                SqlArg::Text(web_seeds.clone()),
                                SqlArg::OptText(texts.comment.clone()),
                                SqlArg::OptText(texts.source.clone()),
                            ],
                        )
                        .await?;
                    }
                    if !job.tags.is_empty() {
                        put_job_tags_tx(tx, &[id], &job.tags).await?;
                    }
                    Ok(id as u64)
                })
            })
            .await
        })?;
        self.wrote();
        if tagged {
            self.db.tag_cache().changed();
        }
        Ok(id)
    }

    // A page of jobs, newest first: those after `after` (an id), at most
    // `limit`, of `status` when one is given. Served by the primary key, or
    // by `(status, id)` with a status.
    pub fn list(
        &self,
        status: Option<UploadStatus>,
        after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<UploadJobRow>, StateError> {
        self.list_of(None, status, after, limit)
    }

    // `list`, of jobs of `kind` only when one is given. Served by
    // `(kind, id)`, or by `(kind, status, id)` with a status too.
    pub fn list_of(
        &self,
        kind: Option<UploadKind>,
        status: Option<UploadStatus>,
        after: Option<u64>,
        limit: usize,
    ) -> Result<Vec<UploadJobRow>, StateError> {
        let mut clauses = Vec::new();
        let mut args = Vec::new();
        if let Some(kind) = kind {
            clauses.push("kind = {}");
            args.push(SqlArg::I64(kind.code()));
        }
        if let Some(status) = status {
            clauses.push("status = {}");
            args.push(SqlArg::I64(status.code()));
        }
        if let Some(after) = after {
            clauses.push("id < {}");
            args.push(SqlArg::I64(db_i64(after)));
        }
        let filter = if clauses.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", clauses.join(" AND "))
        };
        args.push(SqlArg::I64(db_i64(limit as u64)));
        let sql =
            format!("SELECT {JOB_COLUMNS} FROM upload_jobs {filter} ORDER BY id DESC LIMIT {{}}");
        let datastore = self.db.datastore();
        self.read_sql(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args)
                .await?
                .iter()
                .map(job_from_row)
                .collect()
        })
    }

    pub fn job(&self, id: u64) -> Result<Option<UploadJobRow>, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!("SELECT {JOB_COLUMNS} FROM upload_jobs WHERE id = {{}}"),
                &[SqlArg::I64(db_i64(id))],
            )
            .await?
            .as_ref()
            .map(job_from_row)
            .transpose()
        })
    }

    // Each job of `ids` there is, in no order: one statement per chunk of the
    // bind limit, by primary key.
    pub fn jobs_of(&self, ids: &[u64]) -> Result<Vec<UploadJobRow>, StateError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let datastore = self.db.datastore();
        let ids = ids.to_vec();
        self.read_sql(async move {
            let mut jobs = Vec::with_capacity(ids.len());
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let (placeholders, args) = id_list(chunk);
                for row in SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("SELECT {JOB_COLUMNS} FROM upload_jobs WHERE id IN ({placeholders})"),
                    &args,
                )
                .await?
                {
                    jobs.push(job_from_row(&row)?);
                }
            }
            Ok(jobs)
        })
    }

    // What a rule reads of at most `limit` jobs of either kind after job
    // `after`, oldest first.
    pub fn outlines(&self, after: u64, limit: usize) -> Result<Vec<UploadOutline>, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!("{OUTLINES_SQL} WHERE j.id > {{}} ORDER BY j.id LIMIT {{}}"),
                &[
                    SqlArg::I64(db_i64(after)),
                    SqlArg::I64(db_i64(limit as u64)),
                ],
            )
            .await?
            .iter()
            .map(outline_from_row)
            .collect()
        })
    }

    // What a rule reads of each job of `ids` there is, in no order: one
    // statement per chunk of the bind limit.
    pub fn outlines_of(&self, ids: &[u64]) -> Result<Vec<UploadOutline>, StateError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let datastore = self.db.datastore();
        let ids = ids.to_vec();
        self.read_sql(async move {
            let mut outlines = Vec::new();
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let (placeholders, args) = id_list(chunk);
                for row in SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("{OUTLINES_SQL} WHERE j.id IN ({placeholders})"),
                    &args,
                )
                .await?
                {
                    outlines.push(outline_from_row(&row)?);
                }
            }
            Ok(outlines)
        })
    }

    // The kind of each job of `ids` there is: one statement per chunk of the
    // bind limit, by primary key.
    pub fn kinds_of(&self, ids: &[u64]) -> Result<HashMap<u64, UploadKind>, StateError> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let datastore = self.db.datastore();
        let ids = ids.to_vec();
        self.read_sql(async move {
            let mut kinds = HashMap::with_capacity(ids.len());
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let (placeholders, args) = id_list(chunk);
                for row in SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!("SELECT id, kind FROM upload_jobs WHERE id IN ({placeholders})"),
                    &args,
                )
                .await?
                {
                    let kind = row.i64("kind")?;
                    kinds.insert(
                        count(&row, "id")?,
                        UploadKind::from_code(kind).ok_or_else(|| corrupt("kind", kind))?,
                    );
                }
            }
            Ok(kinds)
        })
    }

    // The kind and status of each job of `ids` there is, read as `kinds_of`
    // reads.
    fn standings(
        &self,
        ids: &[u64],
    ) -> Result<HashMap<u64, (UploadKind, UploadStatus)>, StateError> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let datastore = self.db.datastore();
        let ids = ids.to_vec();
        self.read_sql(async move {
            let mut standings = HashMap::with_capacity(ids.len());
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let (placeholders, args) = id_list(chunk);
                for row in SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT id, kind, status FROM upload_jobs WHERE id IN ({placeholders})"
                    ),
                    &args,
                )
                .await?
                {
                    let kind = row.i64("kind")?;
                    let status = row.i64("status")?;
                    standings.insert(
                        count(&row, "id")?,
                        (
                            UploadKind::from_code(kind).ok_or_else(|| corrupt("kind", kind))?,
                            UploadStatus::from_code(status)
                                .ok_or_else(|| corrupt("status", status))?,
                        ),
                    );
                }
            }
            Ok(standings)
        })
    }

    // The oldest queued job of `kind` after job `after` that never started,
    // by the `(kind, status, id)` index of such jobs; with `fits`, the
    // oldest whose staging needs no more than that. Whether any fits is
    // asked first, as the least staging such a job needs, from their
    // `(kind, status, staging_bytes)` index alone, so a queue where nothing
    // fits is answered without walking it. A job that started is read by
    // `started_queued`: it stages on the disk of the folder it recorded.
    pub fn next_queued(
        &self,
        kind: UploadKind,
        fits: Option<u64>,
        after: u64,
    ) -> Result<Option<u64>, StateError> {
        let kind_arg = SqlArg::I64(kind.code());
        let queued = SqlArg::I64(UploadStatus::Queued.code());
        let after_arg = SqlArg::I64(db_i64(after));
        let Some(fits) = fits else {
            return self.first_queued(NEXT_QUEUED_SQL, vec![kind_arg, queued, after_arg]);
        };
        if !self
            .least_queued_staging(kind)?
            .is_some_and(|least| least <= fits)
        {
            return Ok(None);
        }
        self.first_queued(
            NEXT_QUEUED_FITTING_SQL,
            vec![kind_arg, queued, SqlArg::I64(db_i64(fits)), after_arg],
        )
    }

    // Up to `limit` queued jobs of `kind` after job `after` that started
    // before, oldest first, by the `(kind, status, id)` index of such jobs.
    pub fn started_queued(
        &self,
        kind: UploadKind,
        after: u64,
        limit: usize,
    ) -> Result<Vec<StartedQueued>, StateError> {
        let datastore = self.db.datastore();
        let args = [
            SqlArg::I64(kind.code()),
            SqlArg::I64(UploadStatus::Queued.code()),
            SqlArg::I64(db_i64(after)),
            SqlArg::I64(i64::try_from(limit).unwrap_or(i64::MAX)),
        ];
        self.read_sql(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), STARTED_QUEUED_SQL, &args)
                .await?
                .iter()
                .map(|row| {
                    Ok(StartedQueued {
                        id: count(row, "id")?,
                        staging_dir: row.text("staging_dir")?,
                        staging_bytes: count(row, "staging_bytes")?,
                    })
                })
                .collect()
        })
    }

    fn first_queued(
        &self,
        sql: &'static str,
        args: Vec<SqlArg>,
    ) -> Result<Option<u64>, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), sql, &args)
                .await?
                .map(|row| count(&row, "id"))
                .transpose()
        })
    }

    // The least staging a queued job of `kind` needs, or none with no
    // queued job.
    fn least_queued_staging(&self, kind: UploadKind) -> Result<Option<u64>, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                LEAST_QUEUED_STAGING_SQL,
                &[
                    SqlArg::I64(kind.code()),
                    SqlArg::I64(UploadStatus::Queued.code()),
                ],
            )
            .await?
            .map(|row| row.opt_i64("least"))
            .transpose()
            .map(|least| {
                least
                    .flatten()
                    .map(|least| u64::try_from(least).unwrap_or(0))
            })
        })
    }

    // Whether any job of `kind` is unsettled: one `EXISTS` ranging on
    // `(kind, status, id)`.
    pub fn any_unsettled(&self, kind: UploadKind) -> Result<bool, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM upload_jobs WHERE kind = {{}} \
                     AND status < {FIRST_SETTLED_CODE}) AS found"
                ),
                &[SqlArg::I64(kind.code())],
            )
            .await?;
            Ok(row
                .map(|row| row.bool("found"))
                .transpose()?
                .unwrap_or(false))
        })
    }

    // Whether any job of `kind` exists, settled or not: one `EXISTS` that
    // stops at the first row of the `(kind, status, id)` index.
    pub fn any_job_of(&self, kind: UploadKind) -> Result<bool, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT EXISTS (SELECT 1 FROM upload_jobs WHERE kind = {}) AS found",
                &[SqlArg::I64(kind.code())],
            )
            .await?;
            Ok(row
                .map(|row| row.bool("found"))
                .transpose()?
                .unwrap_or(false))
        })
    }

    // Unsettled jobs of `kind` counted by status: one `GROUP BY` ranging
    // on `(kind, status, id)`.
    pub fn unsettled_counts(&self, kind: UploadKind) -> Result<StatusCounts, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!(
                    "SELECT status, COUNT(*) AS jobs FROM upload_jobs \
                     WHERE kind = {{}} AND status < {FIRST_SETTLED_CODE} GROUP BY status"
                ),
                &[SqlArg::I64(kind.code())],
            )
            .await?;
            let mut counts = StatusCounts::default();
            for row in &rows {
                let status = row.i64("status")?;
                let status =
                    UploadStatus::from_code(status).ok_or_else(|| corrupt("status", status))?;
                let jobs = count(row, "jobs")? as usize;
                counts.unsettled += jobs;
                if !matches!(status, UploadStatus::Paused | UploadStatus::Held) {
                    counts.active += jobs;
                }
                if status.running() {
                    counts.interrupted += jobs;
                }
                if status == UploadStatus::Held {
                    counts.held += jobs;
                }
            }
            Ok(counts)
        })
    }

    // Jobs of `kind` in `from` move to `to` in one statement, with `error`
    // as their error, or none, all but job `except` when one is named: how
    // many did.
    pub fn move_all(
        &self,
        kind: UploadKind,
        from: &[UploadStatus],
        to: UploadStatus,
        error: Option<(UploadErrorCode, String)>,
        except: Option<u64>,
    ) -> Result<u64, StateError> {
        let datastore = self.db.datastore();
        let codes = from
            .iter()
            .map(|status| status.code().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let (code, text) = error
            .map(|(code, text)| (code.as_str().to_owned(), text))
            .unzip();
        let moved = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadMoveAll, |tx| {
                let mut sql = format!(
                    "UPDATE upload_jobs SET status = {{}}, error_code = {{}}, error_text = {{}}, \
                     {CLEAR_FAILURE} \
                     WHERE kind = {{}} AND status IN ({codes})"
                );
                let mut args = vec![
                    SqlArg::I64(to.code()),
                    SqlArg::OptText(code.clone()),
                    SqlArg::OptText(text.clone()),
                    SqlArg::I64(kind.code()),
                ];
                if let Some(except) = except {
                    sql.push_str(" AND id <> {}");
                    args.push(SqlArg::I64(db_i64(except)));
                }
                Box::pin(async move { tx.execute(&sql, &args).await })
            })
            .await
        })?;
        self.wrote();
        Ok(moved)
    }

    // Each job of `ids` moves to `to`, with no error, when it is in one of
    // `from` and of `kind`, when one is named: what came of each, in the
    // order given. They are read together first, and those that move are
    // written in one transaction. A job named twice moves once.
    pub fn move_each(
        &self,
        ids: &[u64],
        kind: Option<UploadKind>,
        from: &[UploadStatus],
        to: UploadStatus,
    ) -> Result<Vec<StatusMove>, StateError> {
        let standings = self.standings(ids)?;
        let moves = |(of, status): (UploadKind, UploadStatus)| {
            kind.is_none_or(|kind| kind == of) && from.contains(&status)
        };
        let mut named = HashSet::new();
        let moving: Vec<u64> = ids
            .iter()
            .copied()
            .filter(|id| standings.get(id).copied().is_some_and(moves) && named.insert(*id))
            .collect();
        let mut moved = self.set_statuses(&moving, from, to, None)?;
        let was_moved = moved.clone();
        Ok(ids
            .iter()
            .map(|id| match standings.get(id).copied() {
                None => StatusMove::Gone,
                Some(standing) if !moves(standing) => StatusMove::Stands {
                    kind: standing.0,
                    status: standing.1,
                },
                Some(_) if moved.remove(id) => StatusMove::Moved,
                Some((kind, _)) if was_moved.contains(id) => {
                    StatusMove::Stands { kind, status: to }
                }
                Some(_) => StatusMove::Passed,
            })
            .collect())
    }

    // Job `id` moves to `to` when it is in one of `from`, with `error` as
    // its error, or none. Whether it moved.
    pub fn set_status(
        &self,
        id: u64,
        from: &[UploadStatus],
        to: UploadStatus,
        error: Option<(UploadErrorCode, String)>,
    ) -> Result<bool, StateError> {
        self.set_statuses(&[id], from, to, error)
            .map(|moved| !moved.is_empty())
    }

    // As `set_status`, for each of `ids` in one transaction: a statement per
    // chunk of the bind limit. Those that moved.
    fn set_statuses(
        &self,
        ids: &[u64],
        from: &[UploadStatus],
        to: UploadStatus,
        error: Option<(UploadErrorCode, String)>,
    ) -> Result<HashSet<u64>, StateError> {
        if ids.is_empty() {
            return Ok(HashSet::new());
        }
        let datastore = self.db.datastore();
        let ids = ids.to_vec();
        let codes = from
            .iter()
            .map(|status| status.code().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let (code, text) = error
            .map(|(code, text)| (code.as_str().to_owned(), text))
            .unzip();
        let moved = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadSetStatus, |tx| {
                let (ids, codes) = (ids.clone(), codes.clone());
                let set = [
                    SqlArg::I64(to.code()),
                    SqlArg::OptText(code.clone()),
                    SqlArg::OptText(text.clone()),
                ];
                Box::pin(async move {
                    let mut moved = HashSet::with_capacity(ids.len());
                    // Each statement binds what it sets beside its ids.
                    let most = max_rows_for_tx(tx, 1).saturating_sub(set.len()).max(1);
                    for chunk in ids.chunks(most) {
                        let (placeholders, ids) = id_list(chunk);
                        let sql = format!(
                            "UPDATE upload_jobs SET status = {{}}, error_code = {{}}, \
                             error_text = {{}}, {CLEAR_FAILURE} \
                             WHERE id IN ({placeholders}) AND status IN ({codes}) RETURNING id"
                        );
                        let args = [set.as_slice(), ids.as_slice()].concat();
                        for row in tx.fetch_all(&sql, &args).await? {
                            moved.insert(count(&row, "id")?);
                        }
                    }
                    Ok(moved)
                })
            })
            .await
        })?;
        self.wrote();
        Ok(moved)
    }

    // What the staging of queued job `id` still needs, as measured when it
    // was turned away for room. Nothing shown of the job changes.
    pub fn set_staging_left(&self, id: u64, bytes: u64) -> Result<(), StateError> {
        let datastore = self.db.datastore();
        self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadStagingLeft, |tx| {
                Box::pin(async move {
                    tx.execute(
                        "UPDATE upload_jobs SET staging_bytes = {} WHERE id = {} AND status = {}",
                        &[
                            SqlArg::I64(db_i64(bytes)),
                            SqlArg::I64(db_i64(id)),
                            SqlArg::I64(UploadStatus::Queued.code()),
                        ],
                    )
                    .await
                })
            })
            .await
        })?;
        Ok(())
    }

    // A queued job `id` starts preparing at `now`. Its staging folder is
    // `staging` when it never started before, and the folder it recorded
    // then when it did. The folder it runs in, or none when it was not
    // queued. What its staging still needs is no longer what it was made
    // with: it counts as none until [`Self::set_staging_left`] says, so the
    // job is looked at whatever room there is.
    pub fn start(&self, id: u64, now: i64, staging: &str) -> Result<Option<String>, StateError> {
        let datastore = self.db.datastore();
        let staging = staging.to_owned();
        let started = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadStartJob, |tx| {
                let staging = staging.clone();
                Box::pin(async move {
                    let moved = tx
                        .execute(
                            &format!(
                                "UPDATE upload_jobs SET status = {{}}, error_code = NULL, \
                                 error_text = NULL, {CLEAR_FAILURE}, \
                                 started_at = COALESCE(started_at, {{}}), \
                                 staging_dir = COALESCE(staging_dir, {{}}), \
                                 staging_bytes = 0 \
                                 WHERE id = {{}} AND status = {{}}"
                            ),
                            &[
                                SqlArg::I64(UploadStatus::Preparing.code()),
                                SqlArg::I64(now),
                                SqlArg::Text(staging),
                                SqlArg::I64(db_i64(id)),
                                SqlArg::I64(UploadStatus::Queued.code()),
                            ],
                        )
                        .await?;
                    if moved == 0 {
                        return Ok(None);
                    }
                    tx.fetch_optional(
                        "SELECT staging_dir FROM upload_jobs WHERE id = {}",
                        &[SqlArg::I64(db_i64(id))],
                    )
                    .await?
                    .map(|row| row.opt_text("staging_dir"))
                    .transpose()
                    .map(Option::flatten)
                })
            })
            .await
        })?;
        self.wrote();
        Ok(started)
    }

    // A queued job `id` that has no staging starts preparing at `now`.
    // Whether it was queued.
    pub fn begin(&self, id: u64, now: i64) -> Result<bool, StateError> {
        let datastore = self.db.datastore();
        let moved = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadBeginJob, |tx| {
                let args = [
                    SqlArg::I64(UploadStatus::Preparing.code()),
                    SqlArg::I64(now),
                    SqlArg::I64(db_i64(id)),
                    SqlArg::I64(UploadStatus::Queued.code()),
                ];
                Box::pin(async move {
                    tx.execute(
                        "UPDATE upload_jobs SET status = {}, error_code = NULL, \
                         error_text = NULL, started_at = COALESCE(started_at, {}) \
                         WHERE id = {} AND status = {}",
                        &args,
                    )
                    .await
                })
            })
            .await
        })?;
        self.wrote();
        Ok(moved > 0)
    }

    // Job `id`'s saved state: its plan and its last checkpoint.
    pub fn load_state(&self, id: u64) -> Result<Option<SavedState>, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT plan_format, plan, checkpoint_format, checkpoint \
                 FROM upload_job_state WHERE job_id = {}",
                &[SqlArg::I64(db_i64(id))],
            )
            .await?
            .map(|row| {
                let checkpoint = match row.opt_bytes("checkpoint")? {
                    Some(bytes) => Some((row.i64("checkpoint_format")?, bytes)),
                    None => None,
                };
                Ok(SavedState {
                    plan_format: row.i64("plan_format")?,
                    plan: row.bytes("plan")?,
                    checkpoint,
                })
            })
            .transpose()
        })
    }

    // Job `id`'s saved plan alone, while it has one: from its make until it
    // settles.
    pub fn load_plan(&self, id: u64) -> Result<Option<Vec<u8>>, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT plan FROM upload_job_state WHERE job_id = {}",
                &[SqlArg::I64(db_i64(id))],
            )
            .await?
            .map(|row| row.bytes("plan"))
            .transpose()
        })
    }

    // A checkpoint save: the checkpoint, the row's counters and, when it
    // moved, its status, in one transaction. The plan is not written. A
    // settled job is left as it is, its checkpoint not written again.
    pub fn save_progress(
        &self,
        id: u64,
        checkpoint_format: u16,
        checkpoint: Vec<u8>,
        counters: UploadCounters,
        status: Option<UploadStatus>,
    ) -> Result<(), StoreError> {
        if checkpoint.len() > MAX_RESUME_BYTES {
            return Err(StoreError::StateTooLarge(checkpoint.len()));
        }
        let datastore = self.db.datastore();
        let checkpoint = Arc::new(checkpoint);
        self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadSaveProgress, |tx| {
                let checkpoint = Arc::clone(&checkpoint);
                Box::pin(async move {
                    let [posted, accepted, failed, reposts, elapsed] = counter_args(&counters);
                    let moved = match status {
                        Some(status) => {
                            tx.execute(
                                &format!(
                                    "UPDATE upload_jobs SET posted_articles = {{}}, \
                                     accepted_articles = {{}}, failed_tries = {{}}, \
                                     reposts = {{}}, elapsed_ms = {{}}, \
                                     status = {{}} WHERE id = {{}} \
                                     AND status < {FIRST_SETTLED_CODE}"
                                ),
                                &[
                                    posted,
                                    accepted,
                                    failed,
                                    reposts,
                                    elapsed,
                                    SqlArg::I64(status.code()),
                                    SqlArg::I64(db_i64(id)),
                                ],
                            )
                            .await?
                        }
                        None => {
                            tx.execute(
                                &format!(
                                    "UPDATE upload_jobs SET posted_articles = {{}}, \
                                     accepted_articles = {{}}, failed_tries = {{}}, \
                                     reposts = {{}}, elapsed_ms = {{}} \
                                     WHERE id = {{}} AND status < {FIRST_SETTLED_CODE}"
                                ),
                                &[
                                    posted,
                                    accepted,
                                    failed,
                                    reposts,
                                    elapsed,
                                    SqlArg::I64(db_i64(id)),
                                ],
                            )
                            .await?
                        }
                    };
                    if moved == 0 {
                        return Ok(());
                    }
                    tx.execute(
                        "UPDATE upload_job_state SET checkpoint_format = {}, checkpoint = {} \
                         WHERE job_id = {}",
                        &[
                            SqlArg::I64(i64::from(checkpoint_format)),
                            SqlArg::Bytes(checkpoint.to_vec()),
                            SqlArg::I64(db_i64(id)),
                        ],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })?;
        self.wrote();
        Ok(())
    }

    // A run of job `id` stopped short of settling it: its counters, its
    // real totals once the run knew them, and its status, the state kept;
    // with why, when it stopped on an error, and where (`failure`). A
    // settled job is left as it is.
    pub fn stopped(
        &self,
        id: u64,
        status: UploadStatus,
        counters: UploadCounters,
        totals: Option<RunTotals>,
        error: Option<(UploadErrorCode, String)>,
        failure: Option<&JobFailure>,
    ) -> Result<(), StateError> {
        let datastore = self.db.datastore();
        let (code, text) = error
            .map(|(code, text)| (code.as_str().to_owned(), text))
            .unzip();
        let failure = failure_args(failure);
        self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadStopJob, |tx| {
                let [posted, accepted, failed, reposts, elapsed] = counter_args(&counters);
                let [total_bytes, total_articles] = totals_args(totals);
                let mut args = vec![
                    SqlArg::I64(status.code()),
                    posted,
                    accepted,
                    failed,
                    reposts,
                    elapsed,
                    total_bytes,
                    total_articles,
                    SqlArg::OptText(code.clone()),
                    SqlArg::OptText(text.clone()),
                ];
                args.extend(failure.clone());
                args.push(SqlArg::I64(db_i64(id)));
                let failure_set = FAILURE_COLUMNS
                    .iter()
                    .map(|column| format!("{column} = {{}}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                Box::pin(async move {
                    tx.execute(
                        &format!(
                            "UPDATE upload_jobs SET status = {{}}, posted_articles = {{}}, \
                             accepted_articles = {{}}, failed_tries = {{}}, reposts = {{}}, \
                             elapsed_ms = {{}}, total_bytes = COALESCE({{}}, total_bytes), \
                             total_articles = COALESCE({{}}, total_articles), \
                             error_code = {{}}, error_text = {{}}, {failure_set} WHERE id = {{}} \
                             AND status < {FIRST_SETTLED_CODE}"
                        ),
                        &args,
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })?;
        self.wrote();
        Ok(())
    }

    // Job `id` settles: its row says how, and its resume state goes.
    pub fn settle(&self, id: u64, settle: Settle) -> Result<(), StateError> {
        self.settle_with(id, settle, None)
    }

    // Torrent job `id` settles as `settle` does, with the .torrent it made
    // and the torrent job seeding it, when there are, in one transaction.
    pub fn settle_torrent(
        &self,
        id: u64,
        settle: Settle,
        made: Option<MadeTorrent>,
        seed_job_id: Option<u64>,
    ) -> Result<(), StateError> {
        self.settle_with(id, settle, Some((made, seed_job_id)))
    }

    fn settle_with(
        &self,
        id: u64,
        settle: Settle,
        torrent: Option<(Option<MadeTorrent>, Option<u64>)>,
    ) -> Result<(), StateError> {
        let datastore = self.db.datastore();
        let settle = Arc::new(settle);
        let torrent = Arc::new(torrent);
        self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadSettleJob, |tx| {
                let settle = Arc::clone(&settle);
                let torrent = Arc::clone(&torrent);
                Box::pin(async move {
                    let [posted, accepted, failed, reposts, elapsed] =
                        counter_args(&settle.counters);
                    let [total_bytes, total_articles] = totals_args(settle.totals);
                    let (code, text) = settle
                        .error
                        .as_ref()
                        .map(|(code, text)| (code.as_str().to_owned(), text.clone()))
                        .unzip();
                    let (nzb_path, nzb_len, nzb_blake3) = match &settle.nzb {
                        Some((path, len, hash)) => {
                            (Some(path.clone()), Some(db_i64(*len)), Some(hash.to_vec()))
                        }
                        None => (None, None, None),
                    };
                    let failure_set = FAILURE_COLUMNS
                        .iter()
                        .map(|column| format!("{column} = {{}}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let mut args = vec![
                        SqlArg::I64(settle.status.code()),
                        SqlArg::I64(settle.settled_at),
                        posted,
                        accepted,
                        failed,
                        reposts,
                        elapsed,
                        total_bytes,
                        total_articles,
                        SqlArg::OptText(code),
                        SqlArg::OptText(text),
                    ];
                    args.extend(failure_args(settle.failure.as_ref()));
                    args.extend([
                        SqlArg::OptText(nzb_path),
                        SqlArg::OptI64(nzb_len),
                        SqlArg::OptBytes(nzb_blake3),
                        SqlArg::I64(db_i64(id)),
                    ]);
                    tx.execute(
                        &format!(
                            "UPDATE upload_jobs SET status = {{}}, settled_at = {{}}, \
                             posted_articles = {{}}, accepted_articles = {{}}, \
                             failed_tries = {{}}, reposts = {{}}, elapsed_ms = {{}}, \
                             total_bytes = COALESCE({{}}, total_bytes), \
                             total_articles = COALESCE({{}}, total_articles), error_code = {{}}, \
                             error_text = {{}}, {failure_set}, nzb_path = {{}}, nzb_len = {{}}, \
                             nzb_blake3 = {{}} WHERE id = {{}}"
                        ),
                        &args,
                    )
                    .await?;
                    if let Some((made, seed_job_id)) = torrent.as_ref() {
                        let made = made.as_ref();
                        tx.execute(
                            "UPDATE upload_torrents SET torrent_path = {}, torrent_len = {}, \
                             torrent_blake3 = {}, info_hash_v1 = {}, info_hash_v2 = {}, \
                             seed_job_id = {} WHERE job_id = {}",
                            &[
                                SqlArg::OptText(made.map(|made| made.path.clone())),
                                SqlArg::OptI64(made.map(|made| db_i64(made.len))),
                                SqlArg::OptBytes(made.map(|made| made.blake3.to_vec())),
                                SqlArg::OptBytes(
                                    made.and_then(|made| made.info_hash_v1.map(|h| h.to_vec())),
                                ),
                                SqlArg::OptBytes(
                                    made.and_then(|made| made.info_hash_v2.map(|h| h.to_vec())),
                                ),
                                SqlArg::OptI64(seed_job_id.map(db_i64)),
                                SqlArg::I64(db_i64(id)),
                            ],
                        )
                        .await?;
                    }
                    tx.execute(
                        "DELETE FROM upload_job_state WHERE job_id = {}",
                        &[SqlArg::I64(db_i64(id))],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })?;
        self.wrote();
        Ok(())
    }

    // Torrent job `id`'s link: the torrent job seeding what it made.
    // Whether it has a torrent row.
    pub fn set_torrent_seed(&self, id: u64, seed_job_id: Option<u64>) -> Result<bool, StateError> {
        let datastore = self.db.datastore();
        let moved = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadTorrentLinks, |tx| {
                let args = [
                    SqlArg::OptI64(seed_job_id.map(db_i64)),
                    SqlArg::I64(db_i64(id)),
                ];
                Box::pin(async move {
                    tx.execute(
                        "UPDATE upload_torrents SET seed_job_id = {} WHERE job_id = {}",
                        &args,
                    )
                    .await
                })
            })
            .await
        })?;
        self.wrote();
        Ok(moved > 0)
    }

    // The torrent rows of jobs `ids`, in no order: one statement per chunk
    // of the bind limit, by primary key.
    pub fn torrents(&self, ids: &[u64]) -> Result<Vec<UploadTorrentRow>, StateError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let datastore = self.db.datastore();
        let ids = ids.to_vec();
        self.read_sql(async move {
            let mut rows = Vec::with_capacity(ids.len());
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let (placeholders, args) = id_list(chunk);
                for row in SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT {TORRENT_COLUMNS} FROM upload_torrents \
                         WHERE job_id IN ({placeholders})"
                    ),
                    &args,
                )
                .await?
                {
                    rows.push(torrent_from_row(&row)?);
                }
            }
            Ok(rows)
        })
    }

    pub fn torrent(&self, id: u64) -> Result<Option<UploadTorrentRow>, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!("SELECT {TORRENT_COLUMNS} FROM upload_torrents WHERE job_id = {{}}"),
                &[SqlArg::I64(db_i64(id))],
            )
            .await?
            .as_ref()
            .map(torrent_from_row)
            .transpose()
        })
    }

    // The text torrent jobs `ids` write into their .torrent, by job: one
    // statement per chunk of the bind limit, by primary key. A job with
    // none is left out.
    pub fn torrent_texts(
        &self,
        ids: &[u64],
    ) -> Result<std::collections::HashMap<u64, TorrentTexts>, StateError> {
        if ids.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        let datastore = self.db.datastore();
        let key = self.db.encryption_key().cloned();
        let ids = ids.to_vec();
        self.read_sql(async move {
            let mut texts = std::collections::HashMap::with_capacity(ids.len());
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let (placeholders, args) = id_list(chunk);
                for row in SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT {TORRENT_TEXT_COLUMNS} FROM upload_torrent_texts \
                         WHERE job_id IN ({placeholders})"
                    ),
                    &args,
                )
                .await?
                {
                    let (id, text) = texts_from_row(key.as_ref(), &row)?;
                    texts.insert(id, text);
                }
            }
            Ok(texts)
        })
    }

    // The archive password of job `id`, opened, and where it is given, by
    // its key: for a run that starts or resumes it, and for an Admin key.
    // None when it has none. The inner error is a password the database
    // returned and no later try reads; the outer one, a read that failed.
    pub fn archive_password(
        &self,
        id: u64,
    ) -> Result<Option<Result<JobPassword, PasswordUnreadable>>, StateError> {
        let datastore = self.db.datastore();
        let key = self.db.encryption_key().cloned();
        self.read_sql(async move {
            let Some(row) = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT p.password, j.password_in_nzb FROM upload_job_passwords p \
                 JOIN upload_jobs j ON j.id = p.job_id WHERE p.job_id = {}",
                &[SqlArg::I64(db_i64(id))],
            )
            .await?
            else {
                return Ok(None);
            };
            let code = row.opt_i64("password_in_nzb")?;
            let sealed = row.text("password")?;
            Ok(Some(open_password(key.as_ref(), code, &sealed)))
        })
    }

    // The text torrent job `id` writes into its .torrent, by its key.
    pub fn torrent_texts_of(&self, id: u64) -> Result<Option<TorrentTexts>, StateError> {
        match self.torrent_texts_read(id)? {
            None => Ok(None),
            Some(Ok(texts)) => Ok(Some(texts)),
            Some(Err(why)) => Err(why.into()),
        }
    }

    // As [`Self::torrent_texts_of`], telling a row the database returned
    // but whose lists do not open or decode (the inner error, which no
    // later try reads) from one it could not return.
    pub fn torrent_texts_read(
        &self,
        id: u64,
    ) -> Result<Option<Result<TorrentTexts, TextsUnreadable>>, StateError> {
        let datastore = self.db.datastore();
        let key = self.db.encryption_key().cloned();
        self.read_sql(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!(
                    "SELECT {TORRENT_TEXT_COLUMNS} FROM upload_torrent_texts WHERE job_id = {{}}"
                ),
                &[SqlArg::I64(db_i64(id))],
            )
            .await?
            .as_ref()
            .map(|row| texts_read_from_row(key.as_ref(), row))
            .transpose()
        })
    }

    // The torrent creator's tasks as qBittorrent's `status` lists them
    // (`TorrentCreationManager`'s `ByCompletion` order): the unsettled
    // torrent jobs, oldest first, then the settled ones, oldest first, at
    // most `limit` (up to `MAX_TORRENT_TASKS`) in all; past it, the
    // newest settled jobs are kept, as qBittorrent drops the oldest
    // finished task. One statement, an arm per status, each served by
    // `(kind, status, id)` and bounded by the limit.
    pub fn torrent_tasks(&self, limit: usize) -> Result<Vec<UploadJobRow>, StateError> {
        let limit = limit.min(MAX_TORRENT_TASKS);
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut arms = Vec::new();
        let mut args = Vec::new();
        for (index, status) in UploadStatus::ALL.into_iter().enumerate() {
            let order = if status.settled() { "DESC" } else { "ASC" };
            arms.push(format!(
                "SELECT {JOB_COLUMNS} FROM (SELECT {JOB_COLUMNS} FROM upload_jobs \
                 WHERE kind = {{}} AND status = {{}} ORDER BY id {order} LIMIT {{}}) AS arm{index}"
            ));
            args.push(SqlArg::I64(UploadKind::Torrent.code()));
            args.push(SqlArg::I64(status.code()));
            args.push(SqlArg::I64(db_i64(limit as u64)));
        }
        let sql = arms.join(" UNION ALL ");
        let datastore = self.db.datastore();
        let rows = self.read_sql(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args)
                .await?
                .iter()
                .map(job_from_row)
                .collect::<Result<Vec<_>, StateError>>()
        })?;
        let (mut unsettled, mut settled): (Vec<_>, Vec<_>) =
            rows.into_iter().partition(|row| !row.status.settled());
        unsettled.sort_unstable_by_key(|row| row.id);
        unsettled.truncate(limit);
        settled.sort_unstable_by_key(|row| std::cmp::Reverse(row.id));
        settled.truncate(limit - unsettled.len());
        settled.reverse();
        unsettled.extend(settled);
        Ok(unsettled)
    }

    // Job `id` goes, with its state, torrent row and tags, when it may be
    // removed: the row it had and the .torrent it made, or `None` when
    // there was none or it was running.
    pub fn remove(&self, id: u64) -> Result<Option<(UploadJobRow, Option<String>)>, StateError> {
        let _writer = self.db.tag_cache().lock_writer();
        let datastore = self.db.datastore();
        let removable = UploadStatus::ALL
            .into_iter()
            .filter(|status| status.removable())
            .map(|status| status.code().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let removed = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadRemoveJob, |tx| {
                let removable = removable.clone();
                Box::pin(async move {
                    let Some(row) = tx
                        .fetch_optional(
                            &format!(
                                "SELECT {JOB_COLUMNS} FROM upload_jobs \
                                 WHERE id = {{}} AND status IN ({removable})"
                            ),
                            &[SqlArg::I64(db_i64(id))],
                        )
                        .await?
                    else {
                        return Ok(None);
                    };
                    let row = job_from_row(&row)?;
                    let torrent_path = tx
                        .fetch_optional(
                            "SELECT torrent_path FROM upload_torrents WHERE job_id = {}",
                            &[SqlArg::I64(db_i64(id))],
                        )
                        .await?
                        .map(|row| row.opt_text("torrent_path"))
                        .transpose()?
                        .flatten();
                    tx.execute(
                        "DELETE FROM upload_job_state WHERE job_id = {}",
                        &[SqlArg::I64(db_i64(id))],
                    )
                    .await?;
                    tx.execute(
                        "DELETE FROM upload_torrents WHERE job_id = {}",
                        &[SqlArg::I64(db_i64(id))],
                    )
                    .await?;
                    tx.execute(
                        "DELETE FROM upload_torrent_texts WHERE job_id = {}",
                        &[SqlArg::I64(db_i64(id))],
                    )
                    .await?;
                    tx.execute(
                        "DELETE FROM upload_job_passwords WHERE job_id = {}",
                        &[SqlArg::I64(db_i64(id))],
                    )
                    .await?;
                    delete_job_tags_tx(tx, &[db_i64(id)]).await?;
                    tx.execute(
                        "DELETE FROM upload_jobs WHERE id = {}",
                        &[SqlArg::I64(db_i64(id))],
                    )
                    .await?;
                    Ok(Some((row, torrent_path)))
                })
            })
            .await
        })?;
        if removed.is_some() {
            self.wrote();
            self.db.tag_cache().jobs_deleted(&[id]);
        }
        Ok(removed)
    }

    // Up to `limit` jobs settled before `before` (milliseconds since the
    // epoch) go, with their tags, torrent rows and any state: each one's id
    // and the NZB or .torrent it made. A read through `(settled_at)`, each
    // torrent row by its key, first; nothing is written when none is due.
    pub fn prune_settled(
        &self,
        before: i64,
        limit: usize,
    ) -> Result<Vec<RemovedFiles>, StateError> {
        let datastore = self.db.datastore();
        let due = self.read_sql(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT upload_jobs.id AS id, upload_jobs.nzb_path AS nzb_path, \
                 upload_torrents.torrent_path AS torrent_path FROM upload_jobs \
                 LEFT JOIN upload_torrents ON upload_torrents.job_id = upload_jobs.id \
                 WHERE upload_jobs.settled_at < {} ORDER BY upload_jobs.settled_at LIMIT {}",
                &[SqlArg::I64(before), SqlArg::I64(db_i64(limit as u64))],
            )
            .await?
            .iter()
            .map(removed_from_row)
            .collect::<Result<Vec<_>, StateError>>()
        })?;
        if due.is_empty() {
            return Ok(due);
        }
        let ids: Arc<Vec<u64>> = Arc::new(due.iter().map(|removed| removed.id).collect());
        let _writer = self.db.tag_cache().lock_writer();
        let datastore = self.db.datastore();
        let deleted = Arc::clone(&ids);
        self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::UploadPruneSettled, |tx| {
                let ids = Arc::clone(&deleted);
                Box::pin(async move {
                    for chunk in ids.chunks(max_rows_for_tx(tx, 1)) {
                        let (placeholders, args) = id_list(chunk);
                        tx.execute(
                            &format!(
                                "DELETE FROM upload_job_state WHERE job_id IN ({placeholders})"
                            ),
                            &args,
                        )
                        .await?;
                        tx.execute(
                            &format!(
                                "DELETE FROM upload_torrents WHERE job_id IN ({placeholders})"
                            ),
                            &args,
                        )
                        .await?;
                        tx.execute(
                            &format!(
                                "DELETE FROM upload_torrent_texts WHERE job_id IN ({placeholders})"
                            ),
                            &args,
                        )
                        .await?;
                        tx.execute(
                            &format!(
                                "DELETE FROM upload_job_passwords WHERE job_id IN ({placeholders})"
                            ),
                            &args,
                        )
                        .await?;
                        let signed: Vec<i64> = chunk.iter().map(|&id| db_i64(id)).collect();
                        delete_job_tags_tx(tx, &signed).await?;
                        tx.execute(
                            &format!("DELETE FROM upload_jobs WHERE id IN ({placeholders})"),
                            &args,
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })?;
        self.wrote();
        self.db.tag_cache().jobs_deleted(&ids);
        Ok(due)
    }

    // Every profile, by name. At most `MAX_PROFILES` exist.
    pub fn profiles(&self) -> Result<Vec<PostingProfile>, StoreError> {
        let datastore = self.db.datastore();
        let rows = self.read_sql(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, name, settings FROM posting_profiles ORDER BY name LIMIT {}",
                &[SqlArg::I64(MAX_PROFILES as i64)],
            )
            .await?
            .iter()
            .map(|row| Ok((row.i64("id")?, row.text("name")?, row.text("settings")?)))
            .collect::<Result<Vec<_>, StateError>>()
        })?;
        rows.into_iter()
            .map(|(id, name, settings)| {
                let (settings, servers) = decode_profile(&settings)?;
                Ok(PostingProfile {
                    id,
                    name,
                    settings,
                    servers,
                })
            })
            .collect()
    }

    pub fn profile(&self, name: &str) -> Result<Option<PostingProfile>, StoreError> {
        let datastore = self.db.datastore();
        let name = name.to_owned();
        let row = self.read_sql(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT id, name, settings FROM posting_profiles WHERE name = {}",
                &[SqlArg::Text(name)],
            )
            .await?
            .map(|row| {
                Ok::<_, StateError>((row.i64("id")?, row.text("name")?, row.text("settings")?))
            })
            .transpose()
        })?;
        row.map(|(id, name, settings)| {
            let (settings, servers) = decode_profile(&settings)?;
            Ok(PostingProfile {
                id,
                name,
                settings,
                servers,
            })
        })
        .transpose()
    }

    // Save profile `name` with its chosen `servers`, made when there is
    // none, refused past `MAX_PROFILES`, and for a list past its bound or
    // naming a server twice.
    pub fn save_profile(
        &self,
        name: &str,
        settings: &PostingSettings,
        servers: &[u32],
    ) -> Result<PostingProfile, StoreError> {
        if !check_profile_name(name) {
            return Err(StoreError::ProfileName(name.to_owned()));
        }
        check_servers(servers)?;
        let text = encode_profile(settings, servers)?;
        let datastore = self.db.datastore();
        let owned = name.to_owned();
        let saved = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::PostingSaveProfile, |tx| {
                let name = owned.clone();
                let text = text.clone();
                Box::pin(async move {
                    let there = tx
                        .fetch_optional(
                            "SELECT id FROM posting_profiles WHERE name = {}",
                            &[SqlArg::Text(name.clone())],
                        )
                        .await?;
                    if there.is_none() {
                        let made = tx
                            .fetch_optional("SELECT COUNT(*) AS made FROM posting_profiles", &[])
                            .await?
                            .map(|row| row.i64("made"))
                            .transpose()?
                            .unwrap_or(0);
                        if made >= MAX_PROFILES as i64 {
                            return Ok(None);
                        }
                    }
                    tx.execute(
                        "INSERT INTO posting_profiles (name, settings) VALUES ({}, {}) \
                         ON CONFLICT(name) DO UPDATE SET settings = excluded.settings",
                        &[SqlArg::Text(name.clone()), SqlArg::Text(text)],
                    )
                    .await?;
                    let id = tx
                        .fetch_optional(
                            "SELECT id FROM posting_profiles WHERE name = {}",
                            &[SqlArg::Text(name)],
                        )
                        .await?
                        .map(|row| row.i64("id"))
                        .transpose()?
                        .unwrap_or_default();
                    Ok(Some(id))
                })
            })
            .await
        })?;
        let Some(id) = saved else {
            return Err(StoreError::TooManyProfiles);
        };
        self.wrote();
        Ok(PostingProfile {
            id,
            name: name.to_owned(),
            settings: settings.clone(),
            servers: servers.to_vec(),
        })
    }

    // Whether profile `name` was there to delete.
    pub fn delete_profile(&self, name: &str) -> Result<bool, StateError> {
        let datastore = self.db.datastore();
        let name = name.to_owned();
        let deleted = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::PostingDeleteProfile, |tx| {
                let name = name.clone();
                Box::pin(async move {
                    tx.execute(
                        "DELETE FROM posting_profiles WHERE name = {}",
                        &[SqlArg::Text(name)],
                    )
                    .await
                })
            })
            .await
        })?;
        self.wrote();
        Ok(deleted > 0)
    }

    // The saved defaults: empty when none were saved.
    pub fn defaults(&self) -> Result<PostingSettings, StoreError> {
        let datastore = self.db.datastore();
        let text = self.read_sql(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT value FROM settings WHERE key = {}",
                &[SqlArg::Text(POSTING_DEFAULTS_KEY.to_owned())],
            )
            .await?
            .map(|row| row.text("value"))
            .transpose()
        })?;
        Ok(match text {
            Some(text) => decode_settings(&text)?,
            None => PostingSettings::default(),
        })
    }

    pub fn save_defaults(&self, settings: &PostingSettings) -> Result<(), StoreError> {
        let text = encode_settings(settings)?;
        let datastore = self.db.datastore();
        self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::PostingSaveDefaults, |tx| {
                let text = text.clone();
                Box::pin(async move {
                    tx.execute(
                        "INSERT INTO settings (key, value) VALUES ({}, {}) \
                         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        &[
                            SqlArg::Text(POSTING_DEFAULTS_KEY.to_owned()),
                            SqlArg::Text(text),
                        ],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
        })?;
        self.wrote();
        Ok(())
    }
}

#[cfg(test)]
mod column_tests {
    use super::{JOB_COLUMNS, TORRENT_COLUMNS, TORRENT_TEXT_COLUMNS};

    fn columns(list: &str) -> Vec<&str> {
        list.split(',').map(str::trim).collect()
    }

    // The statements a list or the creator's `status` page reads select
    // none of the text a .torrent carries; only the keyed text read does.
    #[test]
    fn list_reads_select_no_torrent_text() {
        let text = ["trackers", "web_seeds", "comment", "source"];
        for list in [JOB_COLUMNS, TORRENT_COLUMNS] {
            for column in columns(list) {
                assert!(!text.contains(&column), "{column} in a list read");
            }
        }
        assert_eq!(
            columns(TORRENT_TEXT_COLUMNS),
            ["job_id", "trackers", "web_seeds", "comment", "source"]
        );
    }
}

#[cfg(test)]
mod stored_list_tests {
    use super::{TorrentList, decode_servers, open_urls};

    // A tracker's URL carries the account's passkey.
    #[test]
    fn a_stored_list_that_does_not_parse_is_refused_without_its_text() {
        let stored = r#"["https://tracker.invalid/passkey/announce", "https://passkey]"#;
        let error = open_urls::<String>(None, TorrentList::Trackers, stored.into()).unwrap_err();
        assert!(!format!("{error} {error:?}").contains("passkey"));
        let wrong_shape = r#"["passkey"]"#;
        let error = open_urls::<u32>(None, TorrentList::Trackers, wrong_shape.into()).unwrap_err();
        assert!(!format!("{error} {error:?}").contains("passkey"));
        let error = decode_servers(wrong_shape).unwrap_err();
        assert!(!format!("{error} {error:?}").contains("passkey"));
    }
}
