// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::borrow::Borrow;
use weaver_server_db::persistence::WriteLabel;

use super::event_kind::{EventKind, StoredEventKind};
use sqlx::{Postgres, QueryBuilder, Sqlite};
use weaver_server_db::persistence::sql_runtime::{
    POSTGRES_BATCH_BIND_LIMIT, SqlArg, SqlEngine, SqlRuntime, SqlTx, StoreDatastore,
    max_rows_for_engine, max_rows_for_tx,
};
use weaver_server_db::persistence::{StateError, connection::Database};

// A persisted job event.
#[derive(Debug, Clone)]
pub struct JobEvent {
    pub job_id: u64,
    pub timestamp: i64,
    pub kind: StoredEventKind,
    pub message: String,
    pub file_id: Option<String>,
}

// A job event read from durable storage together with its stable row id.
#[derive(Debug, Clone)]
pub struct JobEventRecord {
    pub id: u64,
    pub event: JobEvent,
}

impl std::ops::Deref for JobEventRecord {
    type Target = JobEvent;

    fn deref(&self) -> &Self::Target {
        &self.event
    }
}

pub const JOB_EVENT_DOWNLOAD_FINALIZATION_MARKER: &str = "__timeline:finalizing-download";

// Whether an event's stored `file_id` is the finalization mark, not a file.
pub fn marks_download_finalization(file_id: Option<&str>) -> bool {
    file_id == Some(JOB_EVENT_DOWNLOAD_FINALIZATION_MARKER)
}

// Per-job (kind, first_ts, last_ts) event bounds keyed by job id.
pub type JobEventStageBounds = std::collections::HashMap<u64, Vec<(EventKind, i64, i64)>>;

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: a batch on the transaction run_in_transaction opened under the gate; Postgres has no writer gate"
)]
async fn bulk_insert_job_events_tx(
    tx: &mut SqlTx<'_>,
    events: &[JobEvent],
) -> Result<(), StateError> {
    if events.is_empty() {
        return Ok(());
    }

    let chunk_size = max_rows_for_tx(tx, 5);
    match tx {
        SqlTx::Sqlite(tx) => {
            for chunk in events.chunks(chunk_size) {
                let mut builder = QueryBuilder::<Sqlite>::new(
                    "INSERT INTO job_events (job_id, timestamp, kind, message, file_id) ",
                );
                builder.push_values(chunk, |mut row, event| {
                    row.push_bind(event.job_id as i64)
                        .push_bind(event.timestamp)
                        .push_bind(event.kind.as_str())
                        .push_bind(&event.message)
                        .push_bind(&event.file_id);
                });
                builder
                    .build()
                    .execute(&mut **tx)
                    .await
                    .map_err(|error| StateError::Database(error.into()))?;
            }
        }
        SqlTx::Postgres(tx) => {
            for chunk in events.chunks(chunk_size) {
                let mut builder = QueryBuilder::<Postgres>::new(
                    "INSERT INTO job_events (job_id, timestamp, kind, message, file_id) ",
                );
                builder.push_values(chunk, |mut row, event| {
                    row.push_bind(event.job_id as i64)
                        .push_bind(event.timestamp)
                        .push_bind(event.kind.as_str())
                        .push_bind(&event.message)
                        .push_bind(&event.file_id);
                });
                builder
                    .build()
                    .execute(&mut **tx)
                    .await
                    .map_err(|error| StateError::Database(error.into()))?;
            }
        }
    }
    Ok(())
}

// The events window read: the job's events newest first, a range of the
// job's index from `before` down when there is one.
pub fn job_events_window_sql(
    job_id: u64,
    limit: u32,
    skip_newest: u32,
    before: Option<u64>,
) -> (String, Vec<SqlArg>) {
    let mut sql = String::from(
        "SELECT id, timestamp, kind, message, file_id FROM job_events WHERE job_id = {}",
    );
    let mut args = vec![SqlArg::I64(job_id as i64)];
    if let Some(before) = before {
        sql.push_str(" AND id < {}");
        args.push(SqlArg::I64(i64::try_from(before).unwrap_or(i64::MAX)));
    }
    sql.push_str(" ORDER BY id DESC LIMIT {} OFFSET {}");
    args.push(SqlArg::I64(i64::from(limit)));
    args.push(SqlArg::I64(i64::from(skip_newest)));
    (sql, args)
}

fn build_job_events_pg_sql(row_count: usize) -> String {
    let mut values = String::new();
    for row in 0..row_count {
        if row > 0 {
            values.push_str(", ");
        }
        if row == 0 {
            values.push_str("({}::bigint, {}::bigint, {}::text, {}::text, {}::text)");
        } else {
            values.push_str("({}, {}, {}, {}, {})");
        }
    }
    format!("INSERT INTO job_events (job_id, timestamp, kind, message, file_id) VALUES {values}")
}

pub async fn insert_job_events_sql(
    datastore: StoreDatastore,
    events: Vec<JobEvent>,
) -> Result<(), StateError> {
    match datastore.engine() {
        SqlEngine::Sqlite => {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::InsertJobEvents, |tx| {
                let events = events.clone();
                Box::pin(async move {
                    bulk_insert_job_events_tx(tx, &events).await?;
                    Ok(())
                })
            })
            .await
        }
        // Timeline rows are append-only diagnostics with no parent guard, so
        // there is nothing a surrounding transaction protects: each chunk is
        // one autocommit statement, and the BEGIN/COMMIT round trips the old
        // wrapper paid per call are gone.
        SqlEngine::Postgres => {
            const BINDS_PER_ROW: usize = 5;
            let chunk_size = (POSTGRES_BATCH_BIND_LIMIT / BINDS_PER_ROW).max(1);
            let started = std::time::Instant::now();
            for chunk in events.chunks(chunk_size) {
                let sql = build_job_events_pg_sql(chunk.len());
                let mut args = Vec::with_capacity(chunk.len() * BINDS_PER_ROW);
                for event in chunk {
                    args.push(SqlArg::I64(event.job_id as i64));
                    args.push(SqlArg::I64(event.timestamp));
                    args.push(SqlArg::Text(event.kind.as_str().to_string()));
                    args.push(SqlArg::Text(event.message.clone()));
                    args.push(SqlArg::OptText(event.file_id.clone()));
                }
                SqlRuntime::execute(datastore.write_exec(), &sql, &args).await?;
            }
            weaver_server_base::runtime::perf_probe::record_sql_op(
                SqlEngine::Postgres.as_str(),
                WriteLabel::InsertJobEvents.as_str(),
                started.elapsed(),
            );
            Ok(())
        }
    }
}

pub trait HistoryTimelineQueries {
    fn insert_job_event(
        &self,
        job_id: u64,
        timestamp: i64,
        kind: impl Into<StoredEventKind>,
        message: &str,
        file_id: Option<&str>,
    ) -> Result<(), StateError>;
    fn insert_job_events(&self, events: &[JobEvent]) -> Result<(), StateError>;
    fn get_job_events(&self, job_id: u64) -> Result<Vec<JobEvent>, StateError>;
    fn get_job_events_latest(&self, job_id: u64, cap: u32) -> Result<Vec<JobEvent>, StateError>;
    fn get_job_events_window(
        &self,
        job_id: u64,
        limit: u32,
        skip_newest: u32,
    ) -> Result<Vec<JobEvent>, StateError>;
    fn get_job_event_records_window(
        &self,
        job_id: u64,
        limit: u32,
        skip_newest: u32,
        before: Option<u64>,
    ) -> Result<Vec<JobEventRecord>, StateError>;
    fn count_job_events(&self, job_id: u64) -> Result<u64, StateError>;
    fn get_job_events_of_kinds(
        &self,
        job_id: u64,
        kinds: &[EventKind],
    ) -> Result<Vec<JobEvent>, StateError>;
    fn get_last_job_event_of_kinds(
        &self,
        job_id: u64,
        kinds: &[EventKind],
        download_finished_file_id: &str,
    ) -> Result<Option<JobEvent>, StateError>;
    fn get_job_event_kind_counts(
        &self,
        job_id: u64,
    ) -> Result<Vec<(StoredEventKind, u64, u64)>, StateError>;
    fn get_job_event_records_latest(
        &self,
        job_id: u64,
        cap: u32,
    ) -> Result<Vec<JobEventRecord>, StateError>;
    fn get_job_event_stage_bounds(
        &self,
        job_ids: &[u64],
        kinds: &[EventKind],
    ) -> Result<JobEventStageBounds, StateError>;
    fn get_recent_job_events_multi(
        &self,
        job_ids: &[u64],
        min_id: u64,
        limit: usize,
    ) -> Result<Vec<JobEventRecord>, StateError>;
    fn delete_job_events(&self, job_id: u64) -> Result<(), StateError>;
    fn delete_all_job_events(&self) -> Result<(), StateError>;
}

impl<T: Borrow<Database>> HistoryTimelineQueries for T {
    // Insert a single job event.
    fn insert_job_event(
        &self,
        job_id: u64,
        timestamp: i64,
        kind: impl Into<StoredEventKind>,
        message: &str,
        file_id: Option<&str>,
    ) -> Result<(), StateError> {
        let database = self.borrow();
        let datastore = database.datastore();
        let kind = kind.into().as_str().to_string();
        let message = message.to_string();
        let file_id = file_id.map(str::to_string);
        database.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO job_events (job_id, timestamp, kind, message, file_id)
                 VALUES ({}, {}, {}, {}, {})",
                &[
                    SqlArg::I64(job_id as i64),
                    SqlArg::I64(timestamp),
                    SqlArg::Text(kind),
                    SqlArg::Text(message),
                    SqlArg::OptText(file_id),
                ],
            )
            .await?;
            Ok(())
        })
    }

    // Batch-insert job events in a single transaction.
    fn insert_job_events(&self, events: &[JobEvent]) -> Result<(), StateError> {
        if events.is_empty() {
            return Ok(());
        }

        let database = self.borrow();
        let datastore = database.datastore();
        let events = events.to_vec();
        database.run_sql_blocking(insert_job_events_sql(datastore, events))
    }

    // Load all events for a specific job, ordered by insertion order.
    fn get_job_events(&self, job_id: u64) -> Result<Vec<JobEvent>, StateError> {
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT job_id, timestamp, kind, message, file_id
                   FROM job_events
                  WHERE job_id = {}
                  ORDER BY id ASC",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?;
            rows.into_iter()
                .map(|row| {
                    Ok(JobEvent {
                        job_id: row.i64("job_id")? as u64,
                        timestamp: row.i64("timestamp")?,
                        kind: StoredEventKind::of_stored(row.text("kind")?),
                        message: row.text("message")?,
                        file_id: row.opt_text("file_id")?,
                    })
                })
                .collect()
        })
    }

    // Load the most recent events for a job, ordered oldest-first, capped at
    // `cap` rows.
    //
    // Unlike [`Database::get_job_events`], which scans a job's entire event log,
    // this reads only the newest `cap` rows (`ORDER BY id DESC LIMIT cap`) and
    // reverses them in Rust so the returned slice is still oldest-first. It is
    // intended for read-only views that re-poll frequently and only render the
    // tail of a potentially huge log (large RAR jobs write several rows per
    // extracted member).
    fn get_job_events_latest(&self, job_id: u64, cap: u32) -> Result<Vec<JobEvent>, StateError> {
        self.get_job_events_window(job_id, cap, 0)
    }

    // Up to `limit` of a job's events, oldest-first, ending `skip_newest`
    // events before its newest one.
    fn get_job_events_window(
        &self,
        job_id: u64,
        limit: u32,
        skip_newest: u32,
    ) -> Result<Vec<JobEvent>, StateError> {
        Ok(self
            .get_job_event_records_window(job_id, limit, skip_newest, None)?
            .into_iter()
            .map(|record| record.event)
            .collect())
    }

    // Up to `limit` of a job's events with their row ids, oldest-first,
    // ending `skip_newest` events before the newest one older than `before`
    // (a row id), or than none. Each row id is fixed, so paging by `before`
    // stays put while events are added.
    fn get_job_event_records_window(
        &self,
        job_id: u64,
        limit: u32,
        skip_newest: u32,
        before: Option<u64>,
    ) -> Result<Vec<JobEventRecord>, StateError> {
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            let (sql, args) = job_events_window_sql(job_id, limit, skip_newest, before);
            let mut rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            // Restore ascending (oldest-first) order after the descending fetch.
            rows.reverse();
            rows.into_iter()
                .map(|row| {
                    Ok(JobEventRecord {
                        id: row.i64("id")? as u64,
                        event: JobEvent {
                            job_id,
                            timestamp: row.i64("timestamp")?,
                            kind: StoredEventKind::of_stored(row.text("kind")?),
                            message: row.text("message")?,
                            file_id: row.opt_text("file_id")?,
                        },
                    })
                })
                .collect()
        })
    }

    // How many events a job has.
    fn count_job_events(&self, job_id: u64) -> Result<u64, StateError> {
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT COUNT(*) AS events FROM job_events WHERE job_id = {}",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?;
            Ok(match row {
                Some(row) => row.i64("events")?.max(0) as u64,
                None => 0,
            })
        })
    }

    // Every one of a job's events of `kinds`, ordered by insertion order.
    fn get_job_events_of_kinds(
        &self,
        job_id: u64,
        kinds: &[EventKind],
    ) -> Result<Vec<JobEvent>, StateError> {
        if kinds.is_empty() {
            return Ok(Vec::new());
        }
        let mut args = vec![SqlArg::I64(job_id as i64)];
        args.extend(
            kinds
                .iter()
                .map(|kind| SqlArg::Text(kind.as_str().to_string())),
        );
        let sql = format!(
            "SELECT job_id, timestamp, kind, message, file_id
               FROM job_events
              WHERE job_id = {{}}
                AND kind IN ({})
              ORDER BY id ASC",
            vec!["{}"; kinds.len()].join(", ")
        );
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            rows.into_iter()
                .map(|row| {
                    Ok(JobEvent {
                        job_id: row.i64("job_id")? as u64,
                        timestamp: row.i64("timestamp")?,
                        kind: StoredEventKind::of_stored(row.text("kind")?),
                        message: row.text("message")?,
                        file_id: row.opt_text("file_id")?,
                    })
                })
                .collect()
        })
    }

    // The newest of a job's events of `kinds`, leaving out a `DownloadFinished`
    // that does not carry `download_finished_file_id`.
    fn get_last_job_event_of_kinds(
        &self,
        job_id: u64,
        kinds: &[EventKind],
        download_finished_file_id: &str,
    ) -> Result<Option<JobEvent>, StateError> {
        if kinds.is_empty() {
            return Ok(None);
        }
        let mut args = vec![SqlArg::I64(job_id as i64)];
        args.extend(
            kinds
                .iter()
                .map(|kind| SqlArg::Text(kind.as_str().to_string())),
        );
        args.push(SqlArg::Text(download_finished_file_id.to_string()));
        let sql = format!(
            "SELECT job_id, timestamp, kind, message, file_id
               FROM job_events
              WHERE job_id = {{}}
                AND kind IN ({})
                AND (kind <> 'DownloadFinished' OR file_id = {{}})
              ORDER BY id DESC
              LIMIT 1",
            vec!["{}"; kinds.len()].join(", ")
        );
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(datastore.read_exec(), &sql, &args).await?;
            row.map(|row| {
                Ok(JobEvent {
                    job_id: row.i64("job_id")? as u64,
                    timestamp: row.i64("timestamp")?,
                    kind: StoredEventKind::of_stored(row.text("kind")?),
                    message: row.text("message")?,
                    file_id: row.opt_text("file_id")?,
                })
            })
            .transpose()
        })
    }

    // How many events of each kind a job has, with the id of the newest of
    // each, ordered by that id.
    fn get_job_event_kind_counts(
        &self,
        job_id: u64,
    ) -> Result<Vec<(StoredEventKind, u64, u64)>, StateError> {
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT kind, COUNT(*) AS count, MAX(id) AS last_id
                   FROM job_events
                  WHERE job_id = {}
                  GROUP BY kind
                  ORDER BY last_id ASC",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?;
            rows.into_iter()
                .map(|row| {
                    Ok((
                        StoredEventKind::of_stored(row.text("kind")?),
                        row.i64("count")? as u64,
                        row.i64("last_id")? as u64,
                    ))
                })
                .collect()
        })
    }

    // Load the most recent events for a job with their stable database ids.
    // Results are returned oldest-first after the capped newest-row query.
    fn get_job_event_records_latest(
        &self,
        job_id: u64,
        cap: u32,
    ) -> Result<Vec<JobEventRecord>, StateError> {
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            let mut rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT id, job_id, timestamp, kind, message, file_id
                   FROM job_events
                  WHERE job_id = {}
                  ORDER BY id DESC
                  LIMIT {}",
                &[SqlArg::I64(job_id as i64), SqlArg::I64(i64::from(cap))],
            )
            .await?;
            rows.reverse();
            rows.into_iter()
                .map(|row| {
                    Ok(JobEventRecord {
                        id: row.i64("id")? as u64,
                        event: JobEvent {
                            job_id: row.i64("job_id")? as u64,
                            timestamp: row.i64("timestamp")?,
                            kind: StoredEventKind::of_stored(row.text("kind")?),
                            message: row.text("message")?,
                            file_id: row.opt_text("file_id")?,
                        },
                    })
                })
                .collect()
        })
    }

    // Batched min/max event timestamps per (job, kind) for stage-duration
    // reporting. One query regardless of how many jobs are listed; only the
    // stage-boundary kinds in `kinds` are scanned.
    fn get_job_event_stage_bounds(
        &self,
        job_ids: &[u64],
        kinds: &[EventKind],
    ) -> Result<JobEventStageBounds, StateError> {
        if job_ids.is_empty() || kinds.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        // Each job's ids sit in one chunk, so no job's groups are split.
        let mut job_ids = job_ids.to_vec();
        job_ids.sort_unstable();
        job_ids.dedup();
        let kinds: Vec<String> = kinds.iter().map(|kind| kind.as_str().to_string()).collect();
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            let chunk_size = max_rows_for_engine(datastore.engine(), 1)
                .saturating_sub(kinds.len())
                .max(1);
            let kind_placeholders = vec!["{}"; kinds.len()].join(", ");
            let mut bounds: std::collections::HashMap<u64, Vec<(EventKind, i64, i64)>> =
                std::collections::HashMap::new();
            for chunk in job_ids.chunks(chunk_size) {
                let id_placeholders = vec!["{}"; chunk.len()].join(", ");
                let sql = format!(
                    "SELECT job_id, kind, MIN(timestamp) AS first_ts, MAX(timestamp) AS last_ts
                       FROM job_events
                      WHERE job_id IN ({id_placeholders}) AND kind IN ({kind_placeholders})
                      GROUP BY job_id, kind"
                );
                let args: Vec<SqlArg> = chunk
                    .iter()
                    .map(|id| SqlArg::I64(*id as i64))
                    .chain(kinds.iter().cloned().map(SqlArg::Text))
                    .collect();
                for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                    // Only the kinds asked for are read.
                    let Some(kind) = EventKind::parse(&row.text("kind")?) else {
                        continue;
                    };
                    bounds.entry(row.i64("job_id")? as u64).or_default().push((
                        kind,
                        row.i64("first_ts")?,
                        row.i64("last_ts")?,
                    ));
                }
            }
            Ok(bounds)
        })
    }

    // Batched newest-first event read across multiple jobs in a single
    // query. Floored at the stable database row `min_id` and capped at
    // `limit` rows total (not per job).
    //
    // Unlike [`Database::get_job_events_latest`], the result is returned in
    // the raw `ORDER BY id DESC` order (newest first) and is not reversed.
    fn get_recent_job_events_multi(
        &self,
        job_ids: &[u64],
        min_id: u64,
        limit: usize,
    ) -> Result<Vec<JobEventRecord>, StateError> {
        if job_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut job_ids = job_ids.to_vec();
        job_ids.sort_unstable();
        job_ids.dedup();
        let min_id = min_id.min(i64::MAX as u64) as i64;
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            // Each chunk gives its newest `limit`, and the newest `limit` of
            // those is the newest `limit` over every listed job.
            let chunk_size = max_rows_for_engine(datastore.engine(), 1)
                .saturating_sub(1)
                .max(1);
            let chunks: Vec<&[u64]> = job_ids.chunks(chunk_size).collect();
            let mut events = Vec::new();
            for chunk in &chunks {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let sql = format!(
                    "SELECT id, job_id, timestamp, kind, message, file_id
                       FROM job_events
                      WHERE job_id IN ({placeholders}) AND id >= {{}}
                      ORDER BY id DESC
                      LIMIT {limit}"
                );
                let args: Vec<SqlArg> = chunk
                    .iter()
                    .map(|id| SqlArg::I64(*id as i64))
                    .chain(std::iter::once(SqlArg::I64(min_id)))
                    .collect();
                for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                    events.push(JobEventRecord {
                        id: row.i64("id")? as u64,
                        event: JobEvent {
                            job_id: row.i64("job_id")? as u64,
                            timestamp: row.i64("timestamp")?,
                            kind: StoredEventKind::of_stored(row.text("kind")?),
                            message: row.text("message")?,
                            file_id: row.opt_text("file_id")?,
                        },
                    });
                }
            }
            if chunks.len() > 1 {
                events.sort_by_key(|event| std::cmp::Reverse(event.id));
                events.truncate(limit);
            }
            Ok(events)
        })
    }

    // Delete all events for a job.
    fn delete_job_events(&self, job_id: u64) -> Result<(), StateError> {
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "DELETE FROM job_events WHERE job_id = {}",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?;
            Ok(())
        })
    }

    // Delete all job events across all jobs.
    fn delete_all_job_events(&self) -> Result<(), StateError> {
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking(async move {
            SqlRuntime::execute(datastore.write_exec(), "DELETE FROM job_events", &[]).await?;
            Ok(())
        })
    }
}

pub trait HistoryTimelineInternalQueries {
    fn get_last_job_events_of_kinds(
        &self,
        job_ids: &[u64],
        kinds: &[EventKind],
        download_finished_file_id: &str,
    ) -> Result<std::collections::HashMap<u64, JobEvent>, StateError>;
}

impl<T: Borrow<Database>> HistoryTimelineInternalQueries for T {
    // As `get_last_job_event_of_kinds`, for every job of `job_ids`: one
    // statement per bind-sized chunk, served by the (job_id, kind) index. A
    // job with no such event is absent from the map.
    fn get_last_job_events_of_kinds(
        &self,
        job_ids: &[u64],
        kinds: &[EventKind],
        download_finished_file_id: &str,
    ) -> Result<std::collections::HashMap<u64, JobEvent>, StateError> {
        if kinds.is_empty() || job_ids.is_empty() {
            return Ok(Default::default());
        }
        let fixed = kinds
            .iter()
            .map(|kind| SqlArg::Text(kind.as_str().to_string()))
            .chain(std::iter::once(SqlArg::Text(
                download_finished_file_id.to_string(),
            )))
            .collect::<Vec<_>>();
        let kind_placeholders = vec!["{}"; kinds.len()].join(", ");
        let ids = job_ids.iter().map(|id| *id as i64).collect::<Vec<_>>();
        let database = self.borrow();
        let datastore = database.datastore();
        database.run_sql_blocking_read(async move {
            let mut events = std::collections::HashMap::new();
            let chunk_len = max_rows_for_engine(datastore.engine(), 1)
                .saturating_sub(fixed.len())
                .max(1);
            for chunk in ids.chunks(chunk_len) {
                let sql = format!(
                    "SELECT e.job_id, e.timestamp, e.kind, e.message, e.file_id
                       FROM job_events AS e
                      WHERE e.id IN (
                        SELECT MAX(x.id) FROM job_events AS x
                         WHERE x.job_id IN ({})
                           AND x.kind IN ({kind_placeholders})
                           AND (x.kind <> 'DownloadFinished' OR x.file_id = {{}})
                         GROUP BY x.job_id)",
                    vec!["{}"; chunk.len()].join(", ")
                );
                let args = chunk
                    .iter()
                    .copied()
                    .map(SqlArg::I64)
                    .chain(fixed.iter().cloned())
                    .collect::<Vec<_>>();
                for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                    let event = JobEvent {
                        job_id: row.i64("job_id")? as u64,
                        timestamp: row.i64("timestamp")?,
                        kind: StoredEventKind::of_stored(row.text("kind")?),
                        message: row.text("message")?,
                        file_id: row.opt_text("file_id")?,
                    };
                    events.insert(event.job_id, event);
                }
            }
            Ok(events)
        })
    }
}
