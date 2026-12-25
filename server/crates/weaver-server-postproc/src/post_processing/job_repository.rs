// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A job's archive to history, its delete from the queue, and the prune of
// rows a deleted job left behind. Here rather than in weaver-server-jobs
// because the archive writes history rows and folds in the job's script
// effects.

use crate::post_processing::database::PostprocDatabase;
use crate::post_processing::effects::{JobScriptEffects, PostProcessingEffectsInternalQueries};
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, SqlTx, StoreDatastore};
use weaver_server_history::history;
use weaver_server_history::history::cache::HistoryCacheQueries;
use weaver_server_history::history::persistence::replace_job_history_attributes_tx;
use weaver_server_jobs::jobs::child_rows::{
    ACTIVE_JOB_CHILD_TABLES, SENT_FILES_TABLE, delete_job_rows, delete_unowned_sent_files_tx,
};
use weaver_server_jobs::jobs::persistence::lock_active_job_for_delete_tx;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct OrphanActiveStateCounts {
    pub active_file_progress: usize,
    pub active_files: usize,
    pub active_file_identities: usize,
    pub active_extracted: usize,
    pub active_detected_archives: usize,
    // Stored NZBs of jobs in neither the queue nor the history.
    pub job_nzbs: usize,
    pub active_job_outlines: usize,
    // Every graph checkpoint table together.
    pub graph_checkpoint: usize,
}

impl OrphanActiveStateCounts {
    pub fn total_removed(self) -> usize {
        self.active_file_progress
            + self.active_files
            + self.active_file_identities
            + self.active_extracted
            + self.active_detected_archives
            + self.job_nzbs
            + self.active_job_outlines
            + self.graph_checkpoint
    }
}

// The jobs numbered below the bound, which every `{}` binds, that have rows
// in `table` and no active row. The job ids are walked one seek each, from
// each id to the next above it on the table's job-id key: a `DISTINCT` read
// every row of every job, every file and article of the whole queue, to
// find a few thousand ids.
pub fn orphan_jobs_sql(table: &str) -> String {
    format!(
        "WITH RECURSIVE ids(job_id) AS (
             SELECT (SELECT MIN(job_id) FROM {table} WHERE job_id < {{}})
             UNION ALL
             SELECT (SELECT MIN(job_id) FROM {table}
                      WHERE job_id > ids.job_id AND job_id < {{}})
               FROM ids WHERE ids.job_id IS NOT NULL
         )
         SELECT job_id FROM ids
          WHERE job_id IS NOT NULL AND NOT {}",
        weaver_server_jobs::jobs::graph_checkpoint::live_job("ids.job_id")
    )
}

// Deletes the rows these jobs left in `table`, for each job that has no
// active row. One statement for the whole chunk.
async fn delete_orphan_rows(
    tx: &mut SqlTx<'_>,
    table: &'static str,
    job_ids: &[i64],
) -> Result<usize, StateError> {
    let placeholders = vec!["{}"; job_ids.len()].join(", ");
    let args = job_ids.iter().copied().map(SqlArg::I64).collect::<Vec<_>>();
    let deleted = tx
        .execute(
            &format!(
                "DELETE FROM {table}
                 WHERE job_id IN ({placeholders}) AND NOT {}",
                weaver_server_jobs::jobs::graph_checkpoint::live_job(&format!("{table}.job_id"))
            ),
            &args,
        )
        .await?;
    Ok(deleted as usize)
}

// Deletes a job's active rows, and its stored NZB and list of files on a share
// unless its history row keeps them.
async fn delete_active_job_rows(tx: &mut SqlTx<'_>, id: i64) -> Result<(), StateError> {
    let mut tables = ACTIVE_JOB_CHILD_TABLES.to_vec();
    tables.push("active_jobs");
    delete_job_rows(tx, &tables, id).await?;
    weaver_server_jobs::jobs::nzb_persistence::delete_unowned_job_nzbs_tx(tx, &[id]).await?;
    delete_unowned_sent_files_tx(tx, &[id]).await?;
    Ok(())
}

fn history_args(history: &history::record::JobHistoryRow, job_id: JobId) -> Vec<SqlArg> {
    let (release_name, search_key) =
        history::attributes::history_search_columns(&history.name, &history.metadata);
    let mut args = vec![
        SqlArg::I64(job_id.0 as i64),
        SqlArg::OptBytes(history.job_hash.clone()),
        SqlArg::I64(job_id.0 as i64),
        SqlArg::Text(history.name.clone()),
        SqlArg::Text(history.status.as_str().to_string()),
        SqlArg::OptText(history.error_message.clone()),
        history::persistence::failure_cause_arg(history.failure_cause.as_ref()),
        SqlArg::I64(history.total_bytes as i64),
        SqlArg::I64(history.downloaded_bytes as i64),
        SqlArg::I64(history.optional_recovery_bytes as i64),
        SqlArg::I64(history.optional_recovery_downloaded_bytes as i64),
        SqlArg::I64(history.failed_bytes as i64),
        SqlArg::I64(history.health as i64),
        SqlArg::OptText(history.category.clone()),
        SqlArg::OptText(history.output_dir.clone()),
        SqlArg::OptText(history.nzb_path.clone()),
        SqlArg::I64(job_id.0 as i64),
        SqlArg::I64(history.created_at),
        SqlArg::I64(history.completed_at),
        SqlArg::Text(release_name),
        SqlArg::Text(search_key),
        SqlArg::I64(job_id.0 as i64),
        SqlArg::I64(job_id.0 as i64),
        SqlArg::OptText(history.server_attribution.clone()),
        SqlArg::I64(job_id.0 as i64),
        SqlArg::I64(job_id.0 as i64),
        SqlArg::Text(history.protocol.as_str().to_string()),
        SqlArg::I64(job_id.0 as i64),
    ];
    args.extend(history::persistence::output_share_args(
        history.output_share.as_ref(),
    ));
    args.extend(history::persistence::failure_args(history.failure.as_ref()));
    args
}

fn mark_submitted_password(metadata: &[(String, String)]) -> std::sync::Arc<[(String, String)]> {
    let key = weaver_server_history::history::attributes::SUBMITTED_PASSWORD_ATTRIBUTE_KEY;
    metadata
        .iter()
        .filter(|(name, _)| name != key)
        .cloned()
        .chain(std::iter::once((key.to_string(), "1".to_string())))
        .collect()
}

// What a finished job left in its output, written with its history row.
#[derive(Clone, Debug, Default)]
pub struct LeftFiles {
    // The files that are not whole, relative to the output folder; `None`
    // when nothing could say which.
    pub incomplete: Option<std::sync::Arc<[String]>>,
    // Those a cross-seed may be made of; `None` unless the operator has that
    // on, and nothing is then read or written of them.
    pub sources: Option<std::sync::Arc<[history::cross_seed_sources::SourceFile]>>,
}

pub async fn archive_job_sql(
    datastore: StoreDatastore,
    job_id: JobId,
    history: history::record::JobHistoryRow,
    // What the download counted against the articles the job lost.
    articles: Option<weaver_server_jobs::jobs::duplicate::SemanticTerminalCause>,
    left: LeftFiles,
) -> Result<Option<history::record::JobHistoryRow>, StateError> {
    let status = history.status;
    let archived = SqlRuntime::run_in_transaction(&datastore, WriteLabel::ArchiveJob, |tx| {
        let mut history = history.clone();
        let left = left.clone();
        Box::pin(async move {
            tx.execute("UPDATE script_output_state SET next_seq = next_seq WHERE singleton = 1", &[]).await?;
            lock_active_job_for_delete_tx(tx, job_id).await?;
            if let Some(row) = tx.fetch_optional("SELECT state FROM script_job_state WHERE job_id = {}", &[SqlArg::I64(job_id.0 as i64)]).await? {
                let effects: JobScriptEffects = weaver_json::from_str(&row.text("state")?).map_err(|error| StateError::Database(error.into()))?;
                let mut parameters: Vec<(String, String)> = history.metadata.to_vec();
                effects.merge_parameters(&mut parameters);
                history.metadata = parameters.into();
                if status == weaver_server_jobs::jobs::model::HistoryStatus::Cancelled && let Some(directory) = effects.directory {
                    history.output_dir = Some(directory.to_string_lossy().into_owned());
                }
            }
            // The password leaves with the active row; the history row keeps
            // only that the job was submitted with one.
            let submitted_password = tx
                .fetch_optional("SELECT password FROM active_jobs WHERE job_id = {}", &[SqlArg::I64(job_id.0 as i64)])
                .await?
                .map(|row| row.opt_text("password"))
                .transpose()?
                .flatten()
                .is_some_and(|password| !password.is_empty());
            if submitted_password {
                history.metadata = mark_submitted_password(&history.metadata);
            }
            let args = history_args(&history, job_id);
            let archived = tx
                .fetch_optional(
                "INSERT INTO job_history
                 (job_id, job_hash, name, status, error_message, failure_cause, total_bytes, downloaded_bytes,
                  optional_recovery_bytes, optional_recovery_downloaded_bytes,
                  failed_bytes, health, category, output_dir, nzb_path,
                  created_at, completed_at, release_name, search_key,
                  post_processing_summary, script_results_json, server_attribution, support_facts,
                  protocol, archived_at, download_summary,
                  output_share_id, output_share_host, output_share_port,
                  output_share_name, output_share_path,
                  failure_code, failure_file)
                 VALUES ({}, COALESCE({}, (SELECT nzb_hash FROM active_jobs WHERE job_id = {})),
                         {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {},
                         COALESCE({}, (SELECT nzb_path FROM active_jobs WHERE job_id = {})),
                         {}, {}, {}, {},
                         COALESCE((SELECT post_processing_summary FROM active_jobs WHERE job_id = {}), 'not_run'),
                         (SELECT script_results_json FROM active_jobs WHERE job_id = {}),
                         COALESCE({}, (SELECT server_attribution FROM active_jobs WHERE job_id = {})),
                         (SELECT support_facts FROM active_jobs WHERE job_id = {}),
                         {},
                         NULL,
                         (SELECT download_summary FROM active_jobs WHERE job_id = {}),
                         {}, {}, {}, {}, {}, {}, {})
                 ON CONFLICT(job_id) DO UPDATE SET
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
                    post_processing_summary = excluded.post_processing_summary,
                    script_results_json = excluded.script_results_json,
                    server_attribution =
                        COALESCE(excluded.server_attribution, job_history.server_attribution),
                    support_facts =
                        COALESCE(excluded.support_facts, job_history.support_facts),
                    protocol = excluded.protocol,
                    output_share_id = excluded.output_share_id,
                    output_share_host = excluded.output_share_host,
                    output_share_port = excluded.output_share_port,
                    output_share_name = excluded.output_share_name,
                    output_share_path = excluded.output_share_path,
                    failure_code = excluded.failure_code,
                    failure_file = excluded.failure_file,
                    -- A job that finishes again has its files again, so it is
                    -- no longer archived,
                    archived_at = NULL,
                    archived_file_count = NULL,
                    archived_file_bytes = NULL,
                    -- and is swept again once it fails again.
                    files_swept_at = NULL,
                    -- Built afresh each time the job finishes.
                    download_summary = excluded.download_summary
                 RETURNING job_id, job_hash, name, status, error_message, failure_cause, total_bytes, downloaded_bytes,
                    optional_recovery_bytes, optional_recovery_downloaded_bytes,
                    failed_bytes, health, category, output_dir, nzb_path,
                    created_at, completed_at, server_attribution, protocol, archived_at,
                    output_share_id, output_share_host, output_share_port,
                    output_share_name, output_share_path,
                    failure_code, failure_file",
                &args,
            )
            .await?
            .map(history::job_history_queries::job_history_row_from_sql)
            .transpose()?
            .map(|mut row| {
                // The list just written: shared with the row it was built in.
                row.metadata = history.metadata.clone();
                row
            });
            if let Some(row) = &archived {
                weaver_server_history::history::persistence::clear_archived_history_files_tx(tx, job_id.0 as i64)
                    .await?;
                weaver_server_history::history::persistence::replace_job_history_incomplete_files_tx(
                    tx,
                    job_id.0 as i64,
                    left.incomplete.as_deref(),
                )
                .await?;
                if let Some(sources) = &left.sources {
                    history::cross_seed_sources::replace_tx(tx, job_id, &row.name, sources).await?;
                }
                replace_job_history_attributes_tx(tx, row).await?;
                weaver_server_jobs::jobs::duplicate_persistence::transition_duplicate_snapshot_for_history_tx(
                    tx,
                    job_id,
                    status,
                    row.failure_code(),
                    articles,
                    row.completed_at,
                )
                .await?;
            }
            // An entry that is on no share lists nothing there.
            if history.output_share.is_none() {
                delete_job_rows(tx, &[SENT_FILES_TABLE], job_id.0 as i64).await?;
            }
            // The job's stored NZB stays with its history row.
            delete_active_job_rows(tx, job_id.0 as i64).await?;
            Ok(archived)
        })
    })
    .await?;
    Ok(archived)
}

pub trait JobsRepositoryQueries {
    fn archive_job(
        &self,
        job_id: JobId,
        history: &history::record::JobHistoryRow,
    ) -> Result<(), StateError>;
    fn delete_active_job(&self, job_id: JobId) -> Result<(), StateError>;
    fn prune_orphan_active_state(
        &self,
        below: JobId,
    ) -> Result<OrphanActiveStateCounts, StateError>;
}

impl<D: PostprocDatabase> JobsRepositoryQueries for D {
    fn archive_job(
        &self,
        job_id: JobId,
        history: &history::record::JobHistoryRow,
    ) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        let history = history.clone();
        // Capture the cache generation before the archive read so a concurrent
        // history-delete that bumps the generation makes the re-cache a no-op
        // instead of resurrecting the just-deleted row.
        let observed_generation = self.job_history_cache_generation();
        let result = self.borrow().run_sql_blocking(archive_job_sql(
            datastore,
            job_id,
            history,
            None,
            Default::default(),
        ));
        if let Ok(Some(row)) = &result {
            self.cache_job_history_at(row.clone(), observed_generation);
        }
        result.map(|_| ())
    }

    fn delete_active_job(&self, job_id: JobId) -> Result<(), StateError> {
        let datastore = self.borrow().datastore();
        let db = self.clone();
        let result = self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::DeleteActiveJob, |tx| {
                Box::pin(async move {
                    weaver_server_jobs::jobs::child_rows::delete_script_state_tx(
                        tx,
                        job_id.0 as i64,
                    )
                    .await?;
                    lock_active_job_for_delete_tx(tx, job_id).await?;
                    delete_active_job_rows(tx, job_id.0 as i64).await?;
                    Ok(())
                })
            })
            .await?;
            db.notify_script_events_changed();
            Ok(())
        });
        if result.is_ok() {
            self.forget_script_effects(job_id.0);
        }
        result
    }

    // Removes the rows a job left in the active tables after its own row
    // went, and the stored NZBs of jobs in neither the queue nor the history,
    // for jobs numbered below `below`: the jobs that existed when the caller
    // took that number, so a job created since is never looked at. The
    // orphans are found by reads, and then go a chunk of jobs at a time, one
    // statement per table and one transaction per chunk, so the writer is
    // never held for long.
    fn prune_orphan_active_state(
        &self,
        below: JobId,
    ) -> Result<OrphanActiveStateCounts, StateError> {
        const ACTIVE_TABLES: [&str; 6] = [
            "active_file_progress",
            "active_files",
            "active_file_identities",
            "active_extracted",
            "active_detected_archives",
            "active_job_outlines",
        ];
        // Jobs whose rows go in one transaction.
        const ORPHAN_CHUNK: usize = 32;
        let below = i64::try_from(below.0).unwrap_or(i64::MAX);
        let mut orphans = std::collections::BTreeSet::new();
        let finders = ACTIVE_TABLES
            .into_iter()
            .chain(weaver_server_jobs::jobs::graph_checkpoint::TABLES)
            .map(orphan_jobs_sql)
            .chain(std::iter::once(
                "SELECT job_id FROM job_nzbs
                  WHERE job_id < {} AND NOT EXISTS (
                      SELECT 1 FROM active_jobs WHERE active_jobs.job_id = job_nzbs.job_id
                  ) AND NOT EXISTS (
                      SELECT 1 FROM job_history WHERE job_history.job_id = job_nzbs.job_id
                  )"
                .to_string(),
            ));
        for sql in finders {
            let datastore = self.borrow().datastore();
            let args = vec![SqlArg::I64(below); sql.matches("{}").count()];
            let ids = self.borrow().run_sql_blocking_read(async move {
                SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args)
                    .await?
                    .into_iter()
                    .map(|row| row.i64("job_id"))
                    .collect::<Result<Vec<_>, _>>()
            })?;
            orphans.extend(ids);
        }

        let orphans = orphans.into_iter().collect::<Vec<_>>();
        let mut counts = OrphanActiveStateCounts::default();
        for chunk in orphans.chunks(ORPHAN_CHUNK) {
            let datastore = self.borrow().datastore();
            let chunk = chunk.to_vec();
            let (removed, nzbs) = self.borrow().run_sql_blocking(async move {
                SqlRuntime::run_in_transaction(
                    &datastore,
                    WriteLabel::PruneOrphanActiveState,
                    |tx| {
                        let chunk = chunk.clone();
                        Box::pin(async move {
                            let mut removed = Vec::new();
                            for table in ACTIVE_TABLES
                                .into_iter()
                                .chain(weaver_server_jobs::jobs::graph_checkpoint::TABLES)
                            {
                                removed.push(delete_orphan_rows(tx, table, &chunk).await?);
                            }
                            let nzbs =
                            weaver_server_jobs::jobs::nzb_persistence::delete_unowned_job_nzbs_tx(
                                tx, &chunk,
                            )
                            .await?;
                            Ok((removed, nzbs))
                        })
                    },
                )
                .await
            })?;
            counts.active_file_progress += removed[0];
            counts.active_files += removed[1];
            counts.active_file_identities += removed[2];
            counts.active_extracted += removed[3];
            counts.active_detected_archives += removed[4];
            counts.active_job_outlines += removed[5];
            counts.graph_checkpoint += removed[6..].iter().sum::<usize>();
            counts.job_nzbs += nzbs;
        }
        Ok(counts)
    }
}
