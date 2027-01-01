// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::history::async_ops::DuplicateIdentityOnDelete;
use crate::history::attributes::is_public_history_attribute_key;
use crate::history::bundles::delete_job_history_bundles_tx;
use crate::history::cache::HistoryCacheQueries;
use crate::history::database::HistoryDatabase;
use crate::history::output_files::OutputFileListing;
use crate::history::record::{IntegrationEventRow, JobHistoryRow};
use sqlx::{Postgres, QueryBuilder, Sqlite};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::sql_runtime::{
    POSTGRES_BATCH_BIND_LIMIT, SqlArg, SqlEngine, SqlRuntime, SqlTx, max_rows_for_tx,
};
use weaver_server_db::persistence::store_fault::JobStoreFault;
use weaver_server_jobs::jobs::job_failure::StoredFailureCause;
use weaver_server_jobs::jobs::model::{CopiedHistoryStatus, KeptHistoryWord};
use weaver_server_jobs::jobs::share_send::{OutputShare, ShareSendFailure};

fn build_integration_events_pg_sql(row_count: usize) -> String {
    let mut values = String::new();
    for row in 0..row_count {
        if row > 0 {
            values.push_str(", ");
        }
        if row == 0 {
            values.push_str("({}::bigint, {}::text, {}::bigint, {}::text)");
        } else {
            values.push_str("({}, {}, {}, {})");
        }
    }
    format!(
        "INSERT INTO integration_events (timestamp, kind, item_id, payload_json) VALUES {values}"
    )
}

#[expect(
    clippy::disallowed_methods,
    reason = "writer gate: a batch on the transaction run_in_transaction opened under the gate; Postgres has no writer gate"
)]
async fn bulk_insert_integration_events_tx(
    tx: &mut SqlTx<'_>,
    events: &[IntegrationEventRow],
) -> Result<(), StateError> {
    if events.is_empty() {
        return Ok(());
    }

    let chunk_size = max_rows_for_tx(tx, 4);
    match tx {
        SqlTx::Sqlite(tx) => {
            for chunk in events.chunks(chunk_size) {
                let mut builder = QueryBuilder::<Sqlite>::new(
                    "INSERT INTO integration_events (timestamp, kind, item_id, payload_json) ",
                );
                builder.push_values(chunk, |mut row, event| {
                    row.push_bind(event.timestamp)
                        .push_bind(&event.kind)
                        .push_bind(event.item_id.map(|value| value as i64))
                        .push_bind(&event.payload_json);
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
                    "INSERT INTO integration_events (timestamp, kind, item_id, payload_json) ",
                );
                builder.push_values(chunk, |mut row, event| {
                    row.push_bind(event.timestamp)
                        .push_bind(&event.kind)
                        .push_bind(event.item_id.map(|value| value as i64))
                        .push_bind(&event.payload_json);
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

// The attribute rows of one finished job, replacing what it held.
pub async fn replace_job_history_attributes_tx(
    tx: &mut SqlTx<'_>,
    entry: &JobHistoryRow,
) -> Result<(), StateError> {
    write_history_attributes_tx(tx, &[(entry.job_id, entry.completed_at, &entry.metadata)]).await
}

// One finished job's attributes, as `(job, finish time, list)`.
pub type HistoryAttributes<'a> = (u64, i64, &'a [(String, String)]);

// The attribute rows of each of `entries`, replacing what each held: every
// pair at its index, duplicates kept, each marked public as the History
// filters judge it. One delete and one insert per bind-safe chunk.
pub async fn write_history_attributes_tx(
    tx: &mut SqlTx<'_>,
    entries: &[HistoryAttributes<'_>],
) -> Result<(), StateError> {
    let ids: Vec<i64> = entries
        .iter()
        .map(|(job_id, _, _)| *job_id as i64)
        .collect();
    delete_by_job_tx(tx, "job_history_attributes", &ids).await?;
    let rows: Vec<(i64, i64, &str, &str, i64)> = entries
        .iter()
        .flat_map(|(job_id, completed_at, list)| {
            list.iter()
                .enumerate()
                .map(move |(position, (key, value))| {
                    (
                        *job_id as i64,
                        position as i64,
                        key.as_str(),
                        value.as_str(),
                        *completed_at,
                    )
                })
        })
        .collect();
    for chunk in rows.chunks(max_rows_for_tx(tx, 6)) {
        let values = vec!["({}, {}, {}, {}, {}, {})"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 6);
        for (job_id, position, key, value, completed_at) in chunk {
            args.push(SqlArg::I64(*job_id));
            args.push(SqlArg::I64(*position));
            args.push(SqlArg::Text((*key).to_string()));
            args.push(SqlArg::Text((*value).to_string()));
            args.push(SqlArg::I64(i64::from(is_public_history_attribute_key(key))));
            args.push(SqlArg::I64(*completed_at));
        }
        tx.execute(
            &format!(
                "INSERT INTO job_history_attributes
                     (job_id, position, key, value, public, completed_at) VALUES {values}"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// The columns of a history row as `job_history_args` binds them.
const HISTORY_INSERT: &str = "INSERT INTO job_history
    (job_id, job_hash, name, status, error_message, failure_cause, total_bytes, downloaded_bytes,
     optional_recovery_bytes, optional_recovery_downloaded_bytes,
     failed_bytes, health, category, output_dir, nzb_path,
     created_at, completed_at, server_attribution, protocol,
     release_name, search_key, archived_at,
     output_share_id, output_share_host, output_share_port, output_share_name,
     output_share_path,
     failure_code, failure_file)
 VALUES ";
const HISTORY_ROW: &str = "({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})";
const HISTORY_ARGS: usize = 29;
const HISTORY_UPSERT: &str = " ON CONFLICT(job_id) DO UPDATE SET
    job_hash = excluded.job_hash,
    name = excluded.name,
    status = excluded.status,
    error_message = excluded.error_message,
    failure_cause = excluded.failure_cause,
    total_bytes = excluded.total_bytes,
    downloaded_bytes = excluded.downloaded_bytes,
    optional_recovery_bytes = excluded.optional_recovery_bytes,
    optional_recovery_downloaded_bytes = excluded.optional_recovery_downloaded_bytes,
    failed_bytes = excluded.failed_bytes,
    health = excluded.health,
    category = excluded.category,
    output_dir = excluded.output_dir,
    nzb_path = excluded.nzb_path,
    created_at = excluded.created_at,
    completed_at = excluded.completed_at,
    release_name = excluded.release_name,
    search_key = excluded.search_key,
    archived_at = excluded.archived_at,
    archived_file_count = CASE WHEN excluded.archived_at IS NULL
        THEN NULL ELSE job_history.archived_file_count END,
    archived_file_bytes = CASE WHEN excluded.archived_at IS NULL
        THEN NULL ELSE job_history.archived_file_bytes END,
    -- A rewritten entry is swept again.
    files_swept_at = NULL,
    server_attribution = COALESCE(excluded.server_attribution, job_history.server_attribution),
    output_share_id = excluded.output_share_id,
    output_share_host = excluded.output_share_host,
    output_share_port = excluded.output_share_port,
    output_share_name = excluded.output_share_name,
    output_share_path = excluded.output_share_path,
    failure_code = excluded.failure_code,
    failure_file = excluded.failure_file,
    protocol = excluded.protocol";

// The job's history row, its attributes and its duplicate identity's move
// to history, written in `tx`.
pub async fn insert_job_history_tx(
    tx: &mut SqlTx<'_>,
    entry: &JobHistoryRow,
) -> Result<(), StateError> {
    insert_copied_job_history_tx(tx, entry, &entry.status.into()).await
}

// `insert_job_history_tx` of a row copied from one a database holds,
// written with `status`, not `entry.status`: a kept word is written as it
// is and moves no duplicate identity.
pub async fn insert_copied_job_history_tx(
    tx: &mut SqlTx<'_>,
    entry: &JobHistoryRow,
    status: &CopiedHistoryStatus,
) -> Result<(), StateError> {
    write_job_history_row_tx(tx, entry, status).await?;
    match status {
        CopiedHistoryStatus::Parsed(status) => {
            weaver_server_jobs::jobs::duplicate_persistence::transition_duplicate_snapshot_for_history_tx(
                tx,
                JobId(entry.job_id),
                *status,
                entry.failure_code(),
                None,
                entry.completed_at,
            )
            .await?;
        }
        CopiedHistoryStatus::Kept(word) => warn_kept_word(entry.job_id, word),
    }
    Ok(())
}

// The line a row written with a kept status word leaves, once an hour per
// job at most.
fn warn_kept_word(job_id: u64, word: &KeptHistoryWord) {
    weaver_log_throttle::warn_throttled!(
        every = std::time::Duration::from_secs(3600),
        per = job_id,
        job_id,
        status = word.as_stored(),
        "a history row keeps a status no writer uses: written as it is, its duplicate identity left as it is"
    );
}

// The job's history row and its attributes, written in `tx` as they are,
// with `status`.
async fn write_job_history_row_tx(
    tx: &mut SqlTx<'_>,
    entry: &JobHistoryRow,
    status: &CopiedHistoryStatus,
) -> Result<(), StateError> {
    tx.execute(
        &format!("{HISTORY_INSERT}{HISTORY_ROW}{HISTORY_UPSERT}"),
        &job_history_args(entry, status),
    )
    .await?;
    // An entry written with its files keeps no record of
    // removed ones.
    if entry.archived_at.is_none() {
        clear_archived_history_files_tx(tx, entry.job_id as i64).await?;
    }
    replace_job_history_attributes_tx(tx, entry).await
}

/// `insert_job_history_tx` of each of `entries`, in order, in few
/// statements: the rows, the archive records they clear, their attributes
/// and their duplicate identities' moves each go in bind-sized chunks. A
/// job written twice is written in order: the batch splits before it.
pub async fn insert_job_histories_tx(
    tx: &mut SqlTx<'_>,
    entries: &[&JobHistoryRow],
) -> Result<(), StateError> {
    let statuses: Vec<CopiedHistoryStatus> =
        entries.iter().map(|entry| entry.status.into()).collect();
    let copied: Vec<(&JobHistoryRow, &CopiedHistoryStatus)> =
        entries.iter().copied().zip(&statuses).collect();
    insert_copied_job_histories_tx(tx, &copied).await
}

/// `insert_copied_job_history_tx` of each of `entries`, in order, as
/// `insert_job_histories_tx` writes them.
pub async fn insert_copied_job_histories_tx(
    tx: &mut SqlTx<'_>,
    entries: &[(&JobHistoryRow, &CopiedHistoryStatus)],
) -> Result<(), StateError> {
    for run in unique_runs(entries, |(entry, _)| entry.job_id) {
        insert_unique_job_histories_tx(tx, run).await?;
    }
    Ok(())
}

/// `items` split, in order, into runs in which no key appears twice: a
/// batch that writes each run at once writes as one item at a time would.
pub fn unique_runs<T, K: Ord>(items: &[T], key: impl Fn(&T) -> K) -> Vec<&[T]> {
    let mut runs = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut start = 0;
    for (at, item) in items.iter().enumerate() {
        if !seen.insert(key(item)) {
            runs.push(&items[start..at]);
            start = at;
            seen.clear();
            seen.insert(key(item));
        }
    }
    if start < items.len() {
        runs.push(&items[start..]);
    }
    runs
}

async fn insert_unique_job_histories_tx(
    tx: &mut SqlTx<'_>,
    entries: &[(&JobHistoryRow, &CopiedHistoryStatus)],
) -> Result<(), StateError> {
    if entries.is_empty() {
        return Ok(());
    }
    for chunk in entries.chunks(max_rows_for_tx(tx, HISTORY_ARGS)) {
        let rows = vec![HISTORY_ROW; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk
            .iter()
            .flat_map(|(entry, status)| job_history_args(entry, status))
            .collect();
        tx.execute(&format!("{HISTORY_INSERT}{rows}{HISTORY_UPSERT}"), &args)
            .await?;
    }
    // An entry written with its files keeps no record of removed ones.
    let cleared: Vec<i64> = entries
        .iter()
        .filter(|(entry, _)| entry.archived_at.is_none())
        .map(|(entry, _)| entry.job_id as i64)
        .collect();
    delete_by_job_tx(tx, "job_history_archived_files", &cleared).await?;
    let lists: Vec<HistoryAttributes<'_>> = entries
        .iter()
        .map(|(entry, _)| (entry.job_id, entry.completed_at, &*entry.metadata))
        .collect();
    write_history_attributes_tx(tx, &lists).await?;
    let moves: Vec<_> = entries
        .iter()
        .filter_map(|(entry, status)| match status {
            CopiedHistoryStatus::Parsed(history_status) => Some(
                weaver_server_jobs::jobs::duplicate_persistence::HistoryTransition {
                    job_id: JobId(entry.job_id),
                    history_status: *history_status,
                    failure: entry.failure_code(),
                    articles: None,
                    now: entry.completed_at,
                },
            ),
            CopiedHistoryStatus::Kept(word) => {
                warn_kept_word(entry.job_id, word);
                None
            }
        })
        .collect();
    weaver_server_jobs::jobs::duplicate_persistence::transition_duplicate_snapshots_for_history_tx(
        tx, &moves,
    )
    .await?;
    Ok(())
}

// The rows of `table` of each of `job_ids`, gone: one statement per
// bind-sized chunk.
pub async fn delete_by_job_tx(
    tx: &mut SqlTx<'_>,
    table: &str,
    job_ids: &[i64],
) -> Result<u64, StateError> {
    let mut changed = 0;
    for chunk in job_ids.chunks(max_rows_for_tx(tx, 1)) {
        let ids = vec!["{}"; chunk.len()].join(", ");
        let args: Vec<SqlArg> = chunk.iter().copied().map(SqlArg::I64).collect();
        changed += tx
            .execute(
                &format!("DELETE FROM {table} WHERE job_id IN ({ids})"),
                &args,
            )
            .await?;
    }
    Ok(changed)
}

pub trait HistoryPersistenceInsertJobHistoryQueries {
    fn insert_job_history(&self, entry: &JobHistoryRow) -> Result<(), StateError>;
    // A history row as a database may already hold it, its status word
    // stored as given even when no writer uses it, and no duplicate
    // identity moved: for tests of what readers make of such rows.
    #[cfg(any(test, feature = "test-support"))]
    fn insert_stored_job_history(
        &self,
        entry: &JobHistoryRow,
        word: &'static str,
    ) -> Result<(), StateError>;
    fn delete_job_history(&self, job_id: u64) -> Result<bool, StateError>;
    fn delete_job_history_and_forget_duplicate_identity(
        &self,
        job_id: u64,
    ) -> Result<bool, StateError>;
    fn delete_job_histories_and_forget_duplicate_identities(
        &self,
        job_ids: &[JobId],
    ) -> Result<Vec<JobId>, StateError>;
    fn delete_job_histories(
        &self,
        job_ids: &[JobId],
        duplicate_identity: DuplicateIdentityOnDelete,
    ) -> Result<Vec<JobId>, StateError>;
    fn insert_integration_events(&self, events: &[IntegrationEventRow]) -> Result<(), StateError>;
    fn delete_all_integration_events(&self) -> Result<(), StateError>;
}

impl<D: HistoryDatabase> HistoryPersistenceInsertJobHistoryQueries for D {
    fn insert_job_history(&self, entry: &JobHistoryRow) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        let cache_entry = entry.clone();
        // Capture the cache generation before the write so a delete racing this
        // insert (invalidating after its commit) makes the re-cache a no-op.
        let observed_generation = self.job_history_cache_generation();
        let entry_in_tx = entry.clone();
        let result = self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::InsertJobHistory, |tx| {
                let entry = entry_in_tx.clone();
                Box::pin(async move { insert_job_history_tx(tx, &entry).await })
            })
            .await
        });
        if result.is_ok() {
            self.cache_job_history_at(cache_entry, observed_generation);
        }
        result
    }

    #[cfg(any(test, feature = "test-support"))]
    fn insert_stored_job_history(
        &self,
        entry: &JobHistoryRow,
        word: &'static str,
    ) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        let observed_generation = self.job_history_cache_generation();
        let entry_in_tx = entry.clone();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
                let entry = entry_in_tx.clone();
                Box::pin(async move {
                    let status = CopiedHistoryStatus::of_stored(word.to_owned());
                    write_job_history_row_tx(tx, &entry, &status).await
                })
            })
            .await
        })?;
        let stored = JobHistoryRow {
            status: weaver_server_jobs::jobs::model::HistoryStatus::of_stored(word),
            ..entry.clone()
        };
        self.cache_job_history_at(stored, observed_generation);
        Ok(())
    }

    fn delete_job_history(&self, job_id: u64) -> Result<bool, StateError> {
        self.delete_job_history_bundles(&[JobId(job_id)], DuplicateIdentityOnDelete::Keep)
            .map(|deleted| !deleted.is_empty())
    }

    // Permanently removes visible history and the duplicate identity it owns:
    // an operator's delete. Unlike history retention and scheduler-internal
    // history cleanup, this records a tombstone so a stale backfill cannot
    // restore the identity after the delete commits.
    fn delete_job_history_and_forget_duplicate_identity(
        &self,
        job_id: u64,
    ) -> Result<bool, StateError> {
        self.delete_job_histories_and_forget_duplicate_identities(&[JobId(job_id)])
            .map(|deleted| !deleted.is_empty())
    }

    // The batched form of `delete_job_history_and_forget_duplicate_identity`:
    // every id's history bundle and duplicate identity go in one transaction.
    // Returns the ids that had a history row; an id without one is skipped.
    fn delete_job_histories_and_forget_duplicate_identities(
        &self,
        job_ids: &[JobId],
    ) -> Result<Vec<JobId>, StateError> {
        self.delete_job_history_bundles(job_ids, DuplicateIdentityOnDelete::Forget)
    }

    // A history delete of `job_ids` in one transaction. `Forget` is
    // `delete_job_histories_and_forget_duplicate_identities`. `Keep`, which
    // history retention uses, removes the same history rows and keeps every
    // duplicate identity row, writing no tombstone, so the same release added
    // again is still recognised; it clears only a settled candidate's stored
    // source (`clear_pruned_duplicate_sources_tx`). Returns the ids that had
    // a history row.
    fn delete_job_histories(
        &self,
        job_ids: &[JobId],
        duplicate_identity: DuplicateIdentityOnDelete,
    ) -> Result<Vec<JobId>, StateError> {
        self.delete_job_history_bundles(job_ids, duplicate_identity)
    }

    fn insert_integration_events(&self, events: &[IntegrationEventRow]) -> Result<(), StateError> {
        if events.is_empty() {
            return Ok(());
        }

        let datastore = self.borrow().datastore();
        let events = events.to_vec();
        self.borrow().run_sql_blocking(async move {
            match datastore.engine() {
                SqlEngine::Sqlite => {
                    SqlRuntime::run_in_transaction(
                        &datastore,
                        WriteLabel::InsertIntegrationEvents,
                        |tx| {
                            let events = events.clone();
                            Box::pin(async move {
                                bulk_insert_integration_events_tx(tx, &events).await?;
                                Ok(())
                            })
                        },
                    )
                    .await
                }
                // Integration events are append-only rows with no parent guard,
                // so each chunk rides one autocommit statement instead of
                // paying a BEGIN/COMMIT pair around it.
                SqlEngine::Postgres => {
                    const BINDS_PER_ROW: usize = 4;
                    let chunk_size = (POSTGRES_BATCH_BIND_LIMIT / BINDS_PER_ROW).max(1);
                    let started = std::time::Instant::now();
                    for chunk in events.chunks(chunk_size) {
                        let sql = build_integration_events_pg_sql(chunk.len());
                        let mut args = Vec::with_capacity(chunk.len() * BINDS_PER_ROW);
                        for event in chunk {
                            args.push(SqlArg::I64(event.timestamp));
                            args.push(SqlArg::Text(event.kind.clone()));
                            args.push(SqlArg::OptI64(event.item_id.map(|value| value as i64)));
                            args.push(SqlArg::Text(event.payload_json.clone()));
                        }
                        SqlRuntime::execute(datastore.write_exec(), &sql, &args).await?;
                    }
                    weaver_server_base::runtime::perf_probe::record_sql_op(
                        SqlEngine::Postgres,
                        WriteLabel::InsertIntegrationEvents.as_str(),
                        started.elapsed(),
                    );
                    Ok(())
                }
            }
        })
    }

    fn delete_all_integration_events(&self) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "DELETE FROM integration_events",
                &[],
            )
            .await?;
            Ok(())
        })
    }
}

trait HistoryPersistenceDeleteJobHistoryBundlesLocalQueries {
    fn delete_job_history_bundles(
        &self,
        job_ids: &[JobId],
        duplicate_identity: DuplicateIdentityOnDelete,
    ) -> Result<Vec<JobId>, StateError>;
}

impl<D: HistoryDatabase> HistoryPersistenceDeleteJobHistoryBundlesLocalQueries for D {
    fn delete_job_history_bundles(
        &self,
        job_ids: &[JobId],
        duplicate_identity: DuplicateIdentityOnDelete,
    ) -> Result<Vec<JobId>, StateError> {
        if job_ids.is_empty() {
            return Ok(Vec::new());
        }
        let _tags = self.lock_tag_writer();
        let datastore = self.borrow().datastore();
        // Deduped so no chunk or tombstone insert names an id twice.
        let job_ids = job_ids
            .iter()
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let result = self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::DeleteJobHistoryBundles, |tx| {
                let job_ids = job_ids.clone();
                Box::pin(async move {
                    let deleted = delete_job_history_bundles_tx(tx, &job_ids).await?;
                    // A job deleted from history takes its tags with it. A
                    // restart keeps them: it reuses the bundle delete above,
                    // not this.
                    let ids = deleted.iter().map(|id| id.0 as i64).collect::<Vec<_>>();
                    weaver_server_settings::tags::delete_job_tags_tx(tx, &ids).await?;
                    match duplicate_identity {
                        DuplicateIdentityOnDelete::Forget => {
                            weaver_server_jobs::jobs::duplicate_persistence::forget_duplicate_identities_for_history_delete_tx(
                                tx, &deleted,
                            )
                            .await?;
                        }
                        DuplicateIdentityOnDelete::Keep => {
                            weaver_server_jobs::jobs::duplicate_persistence::clear_pruned_duplicate_sources_tx(
                                tx, &deleted,
                            )
                            .await?;
                        }
                    }
                    Ok(deleted)
                })
            })
            .await
        });
        if let Ok(deleted) = &result
            && !deleted.is_empty()
        {
            let ids = deleted.iter().map(|id| id.0).collect::<Vec<_>>();
            self.forget_job_script_effects(&ids);
            self.invalidate_job_history_cache_for(&ids);
            self.job_history_bundles_deleted(&ids);
        }
        result
    }
}

// Deletes the history bundle of every id that has a history row, and
// returns those ids. Each chunk runs one `IN (...)` statement per table; the
// `script_output_state` lock is taken once, first, in the same order as
// insertion takes it.
pub trait HistoryPersistenceRecordArchivedHistoryFilesInternalQueries {
    fn record_archived_history_files(
        &self,
        records: &[(JobId, OutputFileListing)],
    ) -> Result<(), StateError>;
    fn stamp_history_archived(&self, job_ids: &[JobId], archived_at: i64)
    -> Result<(), StateError>;
    fn stamp_history_swept(
        &self,
        job_ids: &[JobId],
        swept_at: i64,
        finished_by: i64,
    ) -> Result<(), StateError>;
}

impl<D: HistoryDatabase> HistoryPersistenceRecordArchivedHistoryFilesInternalQueries for D {
    // Keeps the record of what each entry's output folder held, read before
    // its archive removes it: the totals and the first files, in one
    // transaction. Only an entry with neither a stamp nor a record takes
    // one, so a retry after an archive that failed part way keeps the record
    // of the whole folder.
    // The record is shown only once the entry is stamped.
    fn record_archived_history_files(
        &self,
        records: &[(JobId, OutputFileListing)],
    ) -> Result<(), StateError> {
        if records.is_empty() {
            return Ok(());
        }
        let records = records
            .iter()
            .map(|(job_id, listing)| {
                i64::try_from(job_id.0)
                    .map(|id| (id, listing.clone()))
                    .map_err(|_| StateError::from(JobStoreFault::IdTooLarge))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let job_ids = records.iter().map(|(id, _)| *id as u64).collect::<Vec<_>>();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(
                &datastore,
                WriteLabel::RecordArchivedHistoryFiles,
                |tx| {
                    let records = records.clone();
                    Box::pin(async move { record_archived_history_files_tx(tx, &records).await })
                },
            )
            .await
        })?;
        self.invalidate_job_history_cache_for(&job_ids);
        Ok(())
    }

    // Says that each entry was archived at `archived_at`, epoch seconds, in
    // one transaction. An entry that already says so keeps its first time;
    // the record kept before the archive is left as it is.
    fn stamp_history_archived(
        &self,
        job_ids: &[JobId],
        archived_at: i64,
    ) -> Result<(), StateError> {
        if job_ids.is_empty() {
            return Ok(());
        }
        let ids = job_ids
            .iter()
            .map(|job_id| {
                i64::try_from(job_id.0).map_err(|_| StateError::from(JobStoreFault::IdTooLarge))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::StampHistoryArchived, |tx| {
                let ids = ids.clone();
                Box::pin(async move {
                    for chunk in ids.chunks(max_rows_for_tx(tx, 1).saturating_sub(2).max(1)) {
                        let placeholders = vec!["{}"; chunk.len()].join(", ");
                        let mut args = Vec::with_capacity(chunk.len() + 1);
                        args.push(SqlArg::I64(archived_at));
                        args.extend(chunk.iter().map(|id| SqlArg::I64(*id)));
                        tx.execute(
                            &format!(
                                "UPDATE job_history SET archived_at = {{}}
                                  WHERE job_id IN ({placeholders})
                                    AND archived_at IS NULL"
                            ),
                            &args,
                        )
                        .await?;
                    }
                    // Its files are gone, so nothing can be made of them.
                    super::cross_seed_sources::clear_tx(tx, &ids).await
                })
            })
            .await
        })?;
        let job_ids = job_ids.iter().map(|id| id.0).collect::<Vec<_>>();
        self.invalidate_job_history_cache_for(&job_ids);
        Ok(())
    }

    // Says that housekeeping swept each failed entry at `swept_at`, epoch
    // seconds, and has nothing more to do for it, in one transaction.
    // Internal: no view of the entry reads it, so no cached entry changes. An
    // entry already stamped keeps its first time, and one that is no longer
    // the failure the sweep listed, as after a retry, is not stamped.
    fn stamp_history_swept(
        &self,
        job_ids: &[JobId],
        swept_at: i64,
        finished_by: i64,
    ) -> Result<(), StateError> {
        if job_ids.is_empty() {
            return Ok(());
        }
        let ids = job_ids
            .iter()
            .map(|job_id| {
                i64::try_from(job_id.0).map_err(|_| StateError::from(JobStoreFault::IdTooLarge))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::StampHistorySwept, |tx| {
                let ids = ids.clone();
                Box::pin(async move {
                    for chunk in ids.chunks(max_rows_for_tx(tx, 1).saturating_sub(2).max(1)) {
                        let placeholders = vec!["{}"; chunk.len()].join(", ");
                        let mut args = Vec::with_capacity(chunk.len() + 2);
                        args.push(SqlArg::I64(swept_at));
                        args.push(SqlArg::I64(finished_by));
                        args.extend(chunk.iter().map(|id| SqlArg::I64(*id)));
                        tx.execute(
                            &format!(
                                "UPDATE job_history SET files_swept_at = {{}}
                                  WHERE status = 'failed' AND files_swept_at IS NULL
                                    AND completed_at <= {{}}
                                    AND job_id IN ({placeholders})"
                            ),
                            &args,
                        )
                        .await?;
                    }
                    Ok(())
                })
            })
            .await
        })
    }
}

// The totals and the kept files of every entry with neither a stamp nor a
// record: one update per chunk of entries, then one insert per chunk of
// files, only for the entries the update took.
async fn record_archived_history_files_tx(
    tx: &mut SqlTx<'_>,
    records: &[(i64, OutputFileListing)],
) -> Result<(), StateError> {
    let mut recorded = std::collections::BTreeSet::new();
    for chunk in records.chunks(max_rows_for_tx(tx, 3).max(1)) {
        let values =
            vec!["(CAST({} AS BIGINT), CAST({} AS BIGINT), CAST({} AS BIGINT))"; chunk.len()]
                .join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 3);
        for (job_id, listing) in chunk {
            args.push(SqlArg::I64(*job_id));
            args.push(SqlArg::I64(
                i64::try_from(listing.total_count).unwrap_or(i64::MAX),
            ));
            args.push(SqlArg::I64(
                i64::try_from(listing.total_bytes).unwrap_or(i64::MAX),
            ));
        }
        let rows = tx
            .fetch_all(
                &format!(
                    "WITH archived (archived_id, file_count, file_bytes) AS (VALUES {values})
                     UPDATE job_history
                        SET archived_file_count = archived.file_count,
                            archived_file_bytes = archived.file_bytes
                       FROM archived
                      WHERE job_history.job_id = archived.archived_id
                        AND job_history.archived_at IS NULL
                        AND job_history.archived_file_count IS NULL
                  RETURNING job_id"
                ),
                &args,
            )
            .await?;
        for row in rows {
            recorded.insert(row.i64("job_id")?);
        }
    }

    let files = records
        .iter()
        .filter(|(job_id, _)| recorded.contains(job_id))
        .flat_map(|(job_id, listing)| {
            listing
                .files
                .iter()
                .enumerate()
                .map(move |(ordinal, file)| (*job_id, ordinal as i64, file))
        })
        .collect::<Vec<_>>();
    for chunk in files.chunks(max_rows_for_tx(tx, 4)) {
        let values = vec!["({}, {}, {}, {})"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 4);
        for (job_id, ordinal, file) in chunk {
            args.push(SqlArg::I64(*job_id));
            args.push(SqlArg::I64(*ordinal));
            args.push(SqlArg::Text(file.rel_path.clone()));
            args.push(SqlArg::I64(
                i64::try_from(file.size_bytes).unwrap_or(i64::MAX),
            ));
        }
        tx.execute(
            &format!(
                "INSERT INTO job_history_archived_files (job_id, ordinal, rel_path, size_bytes)
                 VALUES {values}"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// Forgets the archive record of `job_id`: its kept files and its totals. A
// job that finishes again has its files again.
pub async fn clear_archived_history_files_tx(
    tx: &mut SqlTx<'_>,
    job_id: i64,
) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM job_history_archived_files WHERE job_id = {}",
        &[SqlArg::I64(job_id)],
    )
    .await?;
    Ok(())
}

// The files `job_id` left in its output that are not whole, relative to the
// output folder, in place of any list before, and whether its history row
// has that list: `None` when nothing could say. In bind-sized chunks, each
// one statement. A path listed twice is one row.
pub async fn replace_job_history_incomplete_files_tx(
    tx: &mut SqlTx<'_>,
    job_id: i64,
    paths: Option<&[String]>,
) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM job_history_incomplete_files WHERE job_id = {}",
        &[SqlArg::I64(job_id)],
    )
    .await?;
    tx.execute(
        "UPDATE job_history SET incomplete_files_recorded = {} WHERE job_id = {}",
        &[SqlArg::Bool(paths.is_some()), SqlArg::I64(job_id)],
    )
    .await?;
    let mut paths: Vec<&String> = paths.unwrap_or_default().iter().collect();
    paths.sort_unstable();
    paths.dedup();
    let rows = max_rows_for_tx(tx, 2);
    for chunk in paths.chunks(rows) {
        let values = vec!["({}, {})"; chunk.len()].join(", ");
        let mut args = Vec::with_capacity(chunk.len() * 2);
        for path in chunk {
            args.push(SqlArg::I64(job_id));
            args.push(SqlArg::Text((*path).clone()));
        }
        tx.execute(
            &format!("INSERT INTO job_history_incomplete_files (job_id, path) VALUES {values}"),
            &args,
        )
        .await?;
    }
    Ok(())
}

// The five columns a row's share location is stored in, in the order every
// write names them.
pub fn output_share_args(share: Option<&OutputShare>) -> [SqlArg; 5] {
    [
        SqlArg::OptI64(share.map(|share| i64::from(share.share_id))),
        SqlArg::OptText(share.map(|share| share.host.clone())),
        SqlArg::OptI64(share.and_then(|share| share.port).map(i64::from)),
        SqlArg::OptText(share.map(|share| share.share.clone())),
        SqlArg::OptText(share.map(|share| share.path.clone())),
    ]
}

// The two columns a row's failed send is stored in, in the order every write
// names them.
pub fn failure_args(failure: Option<&ShareSendFailure>) -> [SqlArg; 2] {
    [
        SqlArg::OptText(failure.map(|failure| failure.code.as_str().to_string())),
        SqlArg::OptText(failure.and_then(|failure| failure.file.clone())),
    ]
}

// The column a row's cause of failure is stored in.
pub fn failure_cause_arg(cause: Option<&StoredFailureCause>) -> SqlArg {
    SqlArg::OptText(cause.map(|cause| cause.as_str().to_string()))
}

fn job_history_args(entry: &JobHistoryRow, status: &CopiedHistoryStatus) -> Vec<SqlArg> {
    let (release_name, search_key) =
        crate::history::attributes::history_search_columns(&entry.name, &entry.metadata);
    let mut args = vec![
        SqlArg::I64(entry.job_id as i64),
        SqlArg::OptBytes(entry.job_hash.clone()),
        SqlArg::Text(entry.name.clone()),
        SqlArg::Text(status.as_str().to_owned()),
        SqlArg::OptText(entry.error_message.clone()),
        failure_cause_arg(entry.failure_cause.as_ref()),
        SqlArg::I64(entry.total_bytes as i64),
        SqlArg::I64(entry.downloaded_bytes as i64),
        SqlArg::I64(entry.optional_recovery_bytes as i64),
        SqlArg::I64(entry.optional_recovery_downloaded_bytes as i64),
        SqlArg::I64(entry.failed_bytes as i64),
        SqlArg::I64(i64::from(entry.health)),
        SqlArg::OptText(entry.category.clone()),
        SqlArg::OptText(entry.output_dir.clone()),
        SqlArg::OptText(entry.nzb_path.clone()),
        SqlArg::I64(entry.created_at),
        SqlArg::I64(entry.completed_at),
        SqlArg::OptText(entry.server_attribution.clone()),
        SqlArg::Text(entry.protocol.as_str().to_string()),
        SqlArg::Text(release_name),
        SqlArg::Text(search_key),
        SqlArg::OptI64(entry.archived_at),
    ];
    args.extend(output_share_args(entry.output_share.as_ref()));
    args.extend(failure_args(entry.failure.as_ref()));
    args
}
