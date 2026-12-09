// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The upload and posting tables' statements. Every write is one transaction through
// the writer gate; every read goes to the read executor. Lists page in SQL
// on an index: the unfiltered list on the primary key, a list by status and
// the runnable read on `(status, id)`, retention on `(settled_at)`. The
// resume state is read by its job's id alone.
//
// Each call blocks its thread on the database: callers on the async
// runtime call it from a blocking task.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use weaver_posting::MAX_RESUME_BYTES;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime, max_rows_for_tx};
use weaver_server_jobs::jobs::job_id_reservation::reserve_next_job_id_tx;
use weaver_server_settings::tags::{TagStore, delete_job_tags_tx, put_job_tags_tx};

use crate::model::{
    FIRST_SETTLED_CODE, JobFailure, LastTry, MAX_FAILURE_FIELD_CHARS, NewUploadJob, RunTotals,
    SavedState, Settle, StatusCounts, UploadCounters, UploadJobRow, UploadKind, UploadStatus,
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
     nzb_path, nzb_len, nzb_blake3, staging_dir, servers";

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

// A failure's fields as written, each cut to `MAX_FAILURE_FIELD_CHARS`.
fn failure_args(failure: Option<&JobFailure>) -> [SqlArg; 8] {
    let cut = |text: &str| -> String { text.chars().take(MAX_FAILURE_FIELD_CHARS).collect() };
    let last = failure.and_then(|failure| failure.last_try.as_ref());
    [
        SqlArg::OptText(failure.map(|failure| cut(&failure.reason))),
        SqlArg::OptText(last.and_then(|last| last.server.as_deref().map(cut))),
        SqlArg::OptText(last.map(|last| cut(&last.message_id))),
        SqlArg::OptText(last.map(|last| cut(&last.stage))),
        SqlArg::OptI64(last.and_then(|last| last.reply_code.map(i64::from))),
        SqlArg::OptText(last.and_then(|last| last.reply_text.as_deref().map(cut))),
        SqlArg::OptI64(last.map(|last| i64::from(last.sends))),
        SqlArg::OptI64(last.map(|last| i64::from(last.message_ids))),
    ]
}

fn failure_from_row(row: &SqlRow) -> Result<Option<JobFailure>, StateError> {
    let Some(reason) = row.opt_text("error_reason")? else {
        return Ok(None);
    };
    let small = |column: &str| -> Result<Option<u32>, StateError> {
        row.opt_i64(column)?
            .map(|value| u32::try_from(value).map_err(|_| corrupt(column, value)))
            .transpose()
    };
    let last_try = match (
        row.opt_text("failed_message_id")?,
        row.opt_text("failed_stage")?,
    ) {
        (Some(message_id), Some(stage)) => Some(LastTry {
            server: row.opt_text("failed_server")?,
            message_id,
            stage,
            reply_code: row
                .opt_i64("failed_reply_code")?
                .map(|code| u16::try_from(code).map_err(|_| corrupt("reply code", code)))
                .transpose()?,
            reply_text: row.opt_text("failed_reply_text")?,
            sends: small("failed_sends")?.unwrap_or_default(),
            message_ids: small("failed_message_ids")?.unwrap_or_default(),
        }),
        _ => None,
    };
    Ok(Some(JobFailure { reason, last_try }))
}

// The disk-fit pick's statements: the least staging over the queued jobs,
// then the oldest queued job, of all or of those that fit.
pub const LEAST_QUEUED_STAGING_SQL: &str =
    "SELECT MIN(staging_bytes) AS least FROM upload_jobs WHERE status = {}";
pub const NEXT_QUEUED_SQL: &str =
    "SELECT id FROM upload_jobs WHERE status = {} ORDER BY id LIMIT 1";
pub const NEXT_QUEUED_FITTING_SQL: &str = "SELECT id FROM upload_jobs WHERE status = {} \
     AND staging_bytes <= {} ORDER BY id LIMIT 1";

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
    #[error("{0}")]
    Tags(String),
    #[error(transparent)]
    Servers(#[from] ServerChoiceError),
}

// The most tags one posting job takes, and the longest tag in bytes.
pub const MAX_JOB_TAGS: usize = 32;
pub const MAX_TAG_BYTES: usize = 64;

// Refuse more than `MAX_JOB_TAGS` tags, or a tag over `MAX_TAG_BYTES`.
pub fn check_tags(tags: &[String]) -> Result<(), StoreError> {
    if tags.len() > MAX_JOB_TAGS {
        return Err(StoreError::Tags(format!(
            "a posting job takes at most {MAX_JOB_TAGS} tags, not {}",
            tags.len()
        )));
    }
    if let Some(tag) = tags.iter().find(|tag| tag.len() > MAX_TAG_BYTES) {
        return Err(StoreError::Tags(format!(
            "a tag is at most {MAX_TAG_BYTES} bytes; {} bytes were given",
            tag.len()
        )));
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
    StateError::Database(format!("stored posting {what} is not valid: {value}"))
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
        error_code: row.opt_text("error_code")?,
        error_text: row.opt_text("error_text")?,
        failure: failure_from_row(row)?,
        nzb_path: row.opt_text("nzb_path")?,
        nzb_len: row
            .opt_i64("nzb_len")?
            .map(|len| u64::try_from(len).map_err(|_| corrupt("NZB length", len)))
            .transpose()?,
        nzb_blake3,
        staging_dir: row.opt_text("staging_dir")?,
        servers: match row.opt_text("servers")? {
            Some(text) => decode_servers(&text)?,
            None => Vec::new(),
        },
    })
}

// A job's chosen servers as stored: a JSON array of ids, or none for every
// server that may post.
fn encode_servers(servers: &[u32]) -> Option<String> {
    (!servers.is_empty()).then(|| serde_json::to_string(servers).unwrap_or_default())
}

fn decode_servers(text: &str) -> Result<Vec<u32>, StateError> {
    let servers: Vec<u32> =
        serde_json::from_str(text).map_err(|error| corrupt("servers", error))?;
    check_servers(&servers).map_err(|error| corrupt("servers", error))?;
    Ok(servers)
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
        if job.plan.len() > MAX_RESUME_BYTES {
            return Err(StoreError::StateTooLarge(job.plan.len()));
        }
        check_tags(&job.tags)?;
        check_servers(&job.servers)?;
        let tagged = !job.tags.is_empty();
        let _writer = tagged.then(|| self.db.tag_cache().lock_writer());
        let datastore = self.db.datastore();
        let job = Arc::new(job);
        let id = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "upload.create_job", |tx| {
                let job = Arc::clone(&job);
                Box::pin(async move {
                    let id = reserve_next_job_id_tx(tx).await?;
                    let id = db_i64(id);
                    tx.execute(
                        "INSERT INTO upload_jobs (id, kind, name, status, created_at, \
                         profile_name, base_dir, total_bytes, total_articles, staging_bytes, \
                         servers) VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})",
                        &[
                            SqlArg::I64(id),
                            SqlArg::I64(job.kind.code()),
                            SqlArg::Text(job.name.clone()),
                            SqlArg::I64(UploadStatus::Queued.code()),
                            SqlArg::I64(job.created_at),
                            SqlArg::OptText(job.profile_name.clone()),
                            SqlArg::Text(job.base_dir.clone()),
                            SqlArg::I64(db_i64(job.total_bytes)),
                            SqlArg::I64(db_i64(job.total_articles)),
                            SqlArg::I64(db_i64(job.staging_bytes)),
                            SqlArg::OptText(encode_servers(&job.servers)),
                        ],
                    )
                    .await?;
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
        let mut clauses = Vec::new();
        let mut args = Vec::new();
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

    // The oldest queued job, by `(status, id)`; with `fits`, the oldest
    // whose staging needs no more than that. Whether any queued job fits is
    // asked first, as the least staging a queued job needs, from the
    // `(status, staging_bytes)` index alone, so a queue where nothing fits
    // is answered without walking it; only when one fits are the queued
    // rows walked by id, the rows passed over filtered in that range.
    pub fn next_queued(&self, fits: Option<u64>) -> Result<Option<u64>, StateError> {
        let queued = SqlArg::I64(UploadStatus::Queued.code());
        if let Some(fits) = fits {
            let least = self.least_queued_staging()?;
            if least.is_none_or(|least| least > fits) {
                return Ok(None);
            }
        }
        let datastore = self.db.datastore();
        self.read_sql(async move {
            let row = match fits {
                None => {
                    SqlRuntime::fetch_optional(datastore.read_exec(), NEXT_QUEUED_SQL, &[queued])
                        .await?
                }
                Some(fits) => {
                    SqlRuntime::fetch_optional(
                        datastore.read_exec(),
                        NEXT_QUEUED_FITTING_SQL,
                        &[queued, SqlArg::I64(db_i64(fits))],
                    )
                    .await?
                }
            };
            row.map(|row| count(&row, "id")).transpose()
        })
    }

    // The least staging a queued job needs, or none with no queued job.
    fn least_queued_staging(&self) -> Result<Option<u64>, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                LEAST_QUEUED_STAGING_SQL,
                &[SqlArg::I64(UploadStatus::Queued.code())],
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

    // Whether any job is unsettled: one `EXISTS` ranging on `(status, id)`.
    pub fn any_unsettled(&self) -> Result<bool, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM upload_jobs WHERE status < {FIRST_SETTLED_CODE}) \
                     AS found"
                ),
                &[],
            )
            .await?;
            Ok(row.map(|row| row.i64("found")).transpose()?.unwrap_or(0) != 0)
        })
    }

    // Whether any job exists, settled or not: one `EXISTS` that stops at
    // the first row of the primary key.
    pub fn any_job(&self) -> Result<bool, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT EXISTS (SELECT 1 FROM upload_jobs) AS found",
                &[],
            )
            .await?;
            Ok(row.map(|row| row.i64("found")).transpose()?.unwrap_or(0) != 0)
        })
    }

    // Unsettled jobs counted by status: one `GROUP BY` ranging on
    // `(status, id)`.
    pub fn unsettled_counts(&self) -> Result<StatusCounts, StateError> {
        let datastore = self.db.datastore();
        self.read_sql(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!(
                    "SELECT status, COUNT(*) AS jobs FROM upload_jobs \
                     WHERE status < {FIRST_SETTLED_CODE} GROUP BY status"
                ),
                &[],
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

    // Jobs in `from` move to `to` in one statement, with `error` as their
    // error, or none, all but job `except` when one is named: how many did.
    pub fn move_all(
        &self,
        from: &[UploadStatus],
        to: UploadStatus,
        error: Option<(String, String)>,
        except: Option<u64>,
    ) -> Result<u64, StateError> {
        let datastore = self.db.datastore();
        let codes = from
            .iter()
            .map(|status| status.code().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let (code, text) = error.unzip();
        let moved = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "upload.move_all", |tx| {
                let mut sql = format!(
                    "UPDATE upload_jobs SET status = {{}}, error_code = {{}}, error_text = {{}}, \
                     {CLEAR_FAILURE} \
                     WHERE status IN ({codes})"
                );
                let mut args = vec![
                    SqlArg::I64(to.code()),
                    SqlArg::OptText(code.clone()),
                    SqlArg::OptText(text.clone()),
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

    // Job `id` moves to `to` when it is in one of `from`, with `error` as
    // its error, or none. Whether it moved.
    pub fn set_status(
        &self,
        id: u64,
        from: &[UploadStatus],
        to: UploadStatus,
        error: Option<(String, String)>,
    ) -> Result<bool, StateError> {
        let datastore = self.db.datastore();
        let codes = from
            .iter()
            .map(|status| status.code().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let (code, text) = error.unzip();
        let moved = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "upload.set_status", |tx| {
                let sql = format!(
                    "UPDATE upload_jobs SET status = {{}}, error_code = {{}}, error_text = {{}}, \
                     {CLEAR_FAILURE} \
                     WHERE id = {{}} AND status IN ({codes})"
                );
                let args = [
                    SqlArg::I64(to.code()),
                    SqlArg::OptText(code.clone()),
                    SqlArg::OptText(text.clone()),
                    SqlArg::I64(db_i64(id)),
                ];
                Box::pin(async move { tx.execute(&sql, &args).await })
            })
            .await
        })?;
        self.wrote();
        Ok(moved > 0)
    }

    // A queued job `id` starts preparing at `now`. Its staging folder is
    // `staging` when it never started before, and the folder it recorded
    // then when it did. The folder it runs in, or none when it was not
    // queued.
    pub fn start(&self, id: u64, now: i64, staging: &str) -> Result<Option<String>, StateError> {
        let datastore = self.db.datastore();
        let staging = staging.to_owned();
        let started = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "upload.start_job", |tx| {
                let staging = staging.clone();
                Box::pin(async move {
                    let moved = tx
                        .execute(
                            &format!(
                                "UPDATE upload_jobs SET status = {{}}, error_code = NULL, \
                                 error_text = NULL, {CLEAR_FAILURE}, \
                                 started_at = COALESCE(started_at, {{}}), \
                                 staging_dir = COALESCE(staging_dir, {{}}) \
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
            SqlRuntime::run_in_transaction(&datastore, "upload.save_progress", |tx| {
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
        error: Option<(String, String)>,
        failure: Option<&JobFailure>,
    ) -> Result<(), StateError> {
        let datastore = self.db.datastore();
        let (code, text) = error.unzip();
        let failure = failure_args(failure);
        self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "upload.stop_job", |tx| {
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
        let datastore = self.db.datastore();
        let settle = Arc::new(settle);
        self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "upload.settle_job", |tx| {
                let settle = Arc::clone(&settle);
                Box::pin(async move {
                    let [posted, accepted, failed, reposts, elapsed] =
                        counter_args(&settle.counters);
                    let [total_bytes, total_articles] = totals_args(settle.totals);
                    let (code, text) = settle.error.clone().unzip();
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

    // Job `id` goes, with its state and tags, when it may be removed: the
    // row it had, or `None` when there was none or it was running.
    pub fn remove(&self, id: u64) -> Result<Option<UploadJobRow>, StateError> {
        let _writer = self.db.tag_cache().lock_writer();
        let datastore = self.db.datastore();
        let removable = UploadStatus::ALL
            .into_iter()
            .filter(|status| status.removable())
            .map(|status| status.code().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        let removed = self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "upload.remove_job", |tx| {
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
                    tx.execute(
                        "DELETE FROM upload_job_state WHERE job_id = {}",
                        &[SqlArg::I64(db_i64(id))],
                    )
                    .await?;
                    delete_job_tags_tx(tx, &[db_i64(id)]).await?;
                    tx.execute(
                        "DELETE FROM upload_jobs WHERE id = {}",
                        &[SqlArg::I64(db_i64(id))],
                    )
                    .await?;
                    Ok(Some(row))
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
    // epoch) go, with their tags and any state: each one's id and NZB
    // path. A read through `(settled_at)` first; nothing is written when
    // none is due.
    pub fn prune_settled(
        &self,
        before: i64,
        limit: usize,
    ) -> Result<Vec<(u64, Option<String>)>, StateError> {
        let datastore = self.db.datastore();
        let due = self.read_sql(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, nzb_path FROM upload_jobs WHERE settled_at < {} \
                 ORDER BY settled_at LIMIT {}",
                &[SqlArg::I64(before), SqlArg::I64(db_i64(limit as u64))],
            )
            .await?
            .iter()
            .map(|row| Ok((count(row, "id")?, row.opt_text("nzb_path")?)))
            .collect::<Result<Vec<_>, StateError>>()
        })?;
        if due.is_empty() {
            return Ok(due);
        }
        let ids: Arc<Vec<u64>> = Arc::new(due.iter().map(|(id, _)| *id).collect());
        let _writer = self.db.tag_cache().lock_writer();
        let datastore = self.db.datastore();
        let deleted = Arc::clone(&ids);
        self.db.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, "upload.prune_settled", |tx| {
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
            SqlRuntime::run_in_transaction(&datastore, "posting.save_profile", |tx| {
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
            SqlRuntime::run_in_transaction(&datastore, "posting.delete_profile", |tx| {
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
            SqlRuntime::run_in_transaction(&datastore, "posting.save_defaults", |tx| {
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
