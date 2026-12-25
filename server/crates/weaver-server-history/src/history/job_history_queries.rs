// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::cache::HistoryCacheQueries;
use super::database::HistoryDatabase;
use crate::history::model::HistoryRowReader;
use std::path::PathBuf;

use super::model::{
    HistoryEditFields, HistoryFilter, HistoryOrder, HistoryOrderKey, HistoryOutput,
};
use super::record::{IntegrationEventRow, JobHistoryRow};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, max_rows_for_engine};
use weaver_server_jobs::jobs::job_failure::StoredFailureCause;
use weaver_server_jobs::jobs::model::HistoryStatus;
use weaver_server_jobs::jobs::share_send::{
    OutputShare, SentFile, ShareSendFailure, ShareSendFailureCode,
};

pub use super::queries::{HistoryFileState, SentFiles};
use super::queries::{
    HistoryIdSplit, append_history_from_clause, append_history_pagination,
    append_history_row_filter_predicates, archived_history_files_sql, count_history_rows,
    count_history_rows_by_category, count_history_rows_by_protocol, history_list_order_sql,
    sent_files_sql, split_history_ids,
};

pub use super::retention::HistoryInternalQueries;

type PersistedNzbRecord = (PathBuf, Option<Vec<u8>>);

const JOB_HISTORY_SELECT: &str =
    "SELECT job_id, job_hash, name, status, error_message, failure_cause, total_bytes, downloaded_bytes,
        optional_recovery_bytes, optional_recovery_downloaded_bytes,
        failed_bytes, health, category, output_dir, nzb_path,
        created_at, completed_at, server_attribution, protocol, archived_at,
        output_share_id, output_share_host, output_share_port, output_share_name,
        output_share_path,
        failure_code, failure_file
   FROM job_history";

const JOB_HISTORY_SELECT_ALIASED: &str =
    "SELECT h.job_id, h.job_hash, h.name, h.status, h.error_message, h.failure_cause, h.total_bytes, h.downloaded_bytes,
        h.optional_recovery_bytes, h.optional_recovery_downloaded_bytes,
        h.failed_bytes, h.health, h.category, h.output_dir, h.nzb_path,
        h.created_at, h.completed_at, h.server_attribution, h.protocol,
        h.archived_at, h.release_name, h.output_share_id, h.output_share_host,
        h.output_share_port, h.output_share_name, h.output_share_path, h.failure_code, h.failure_file
   FROM ";

// The column lists every history read decodes, for a test that keeps the
// download summary out of them.
#[cfg(any(test, feature = "test-support"))]
pub const JOB_HISTORY_SELECTS: [&str; 2] = [JOB_HISTORY_SELECT, JOB_HISTORY_SELECT_ALIASED];

/// A page of the files a torrent's history entry lists as held whole: the
/// folder they are under, and each file's place in the list with its path
/// relative to that folder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryCompletedFiles {
    pub root: String,
    pub files: Vec<(u64, String)>,
}

// A file a job put on its share, and its place in the job's list of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentFileAt {
    pub at: u64,
    pub file: SentFile,
}

// How many files a job put on its share, and their bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SentFileTotals {
    pub count: u64,
    pub bytes: u64,
}

pub trait HistoryQueries {
    fn get_job_history(&self, job_id: u64) -> Result<Option<JobHistoryRow>, StateError>;
    fn get_job_history_profiled(
        &self,
        job_id: u64,
        reader: HistoryRowReader,
    ) -> Result<Option<JobHistoryRow>, StateError>;
    fn list_job_history_output_dirs(
        &self,
        job_ids: &[weaver_server_base::jobs::ids::JobId],
    ) -> Result<
        std::collections::BTreeMap<weaver_server_base::jobs::ids::JobId, Option<String>>,
        StateError,
    >;
    fn shared_output_dirs(
        &self,
        dirs: &[String],
    ) -> Result<std::collections::BTreeSet<String>, StateError>;
    fn list_job_history_file_states(
        &self,
        job_ids: &[weaver_server_base::jobs::ids::JobId],
    ) -> Result<
        std::collections::BTreeMap<weaver_server_base::jobs::ids::JobId, HistoryFileState>,
        StateError,
    >;
    fn list_archived_history_files(
        &self,
        job_id: u64,
        from: u64,
        limit: usize,
    ) -> Result<Vec<(String, u64)>, StateError>;
    fn has_archived_history_file(&self, job_id: u64, ordinal: u64) -> Result<bool, StateError>;
    fn list_sent_files(
        &self,
        job_id: u64,
        which: SentFiles,
        from: u64,
        limit: usize,
    ) -> Result<Vec<SentFileAt>, StateError>;
    fn sent_file_totals(&self, job_id: u64) -> Result<Option<SentFileTotals>, StateError>;
    fn incomplete_history_files_among(
        &self,
        job_id: u64,
        paths: Vec<String>,
    ) -> Result<std::collections::HashSet<String>, StateError>;
    fn history_incomplete_files_recorded(&self, job_id: u64) -> Result<bool, StateError>;
    fn history_completed_files_page(
        &self,
        job_id: u64,
        from: u64,
        limit: usize,
    ) -> Result<Option<HistoryCompletedFiles>, StateError>;
    fn list_job_history(&self, filter: &HistoryFilter) -> Result<Vec<JobHistoryRow>, StateError>;
    fn count_job_history(&self, filter: &HistoryFilter) -> Result<u32, StateError>;
    fn count_job_history_by_category(
        &self,
        filter: &HistoryFilter,
    ) -> Result<Vec<(String, u32)>, StateError>;
    fn count_job_history_by_protocol(
        &self,
        filter: &HistoryFilter,
    ) -> Result<Vec<(weaver_server_jobs::jobs::model::Protocol, u32)>, StateError>;
    fn job_history_ids_among(&self, job_ids: &[u64]) -> Result<Vec<u64>, StateError>;
    fn job_history_edit_fields(&self, job_id: u64)
    -> Result<Option<HistoryEditFields>, StateError>;
    fn job_history_output(&self, job_id: u64) -> Result<Option<HistoryOutput>, StateError>;
    fn list_integration_events_after(
        &self,
        after_id: Option<i64>,
        item_id: Option<u64>,
        limit: Option<u32>,
    ) -> Result<Vec<IntegrationEventRow>, StateError>;
    fn latest_integration_event_id(&self) -> Result<Option<i64>, StateError>;
    fn max_job_id(&self) -> Result<u64, StateError>;
    fn load_history_job_persisted_nzb(
        &self,
        job_id: u64,
    ) -> Result<Option<PersistedNzbRecord>, StateError>;
}

impl<D: HistoryDatabase> HistoryQueries for D {
    fn get_job_history(&self, job_id: u64) -> Result<Option<JobHistoryRow>, StateError> {
        self.get_job_history_inner(job_id)
    }

    fn get_job_history_profiled(
        &self,
        job_id: u64,
        reader: HistoryRowReader,
    ) -> Result<Option<JobHistoryRow>, StateError> {
        let _probe = weaver_server_base::runtime::perf_probe::scope(reader.as_str());
        self.get_job_history_inner(job_id)
    }

    // The recorded output directory of every id that has a history row, read
    // in bind-sized chunks. An id without a row is absent from the map.
    fn list_job_history_output_dirs(
        &self,
        job_ids: &[weaver_server_base::jobs::ids::JobId],
    ) -> Result<
        std::collections::BTreeMap<weaver_server_base::jobs::ids::JobId, Option<String>>,
        StateError,
    > {
        if job_ids.is_empty() {
            return Ok(Default::default());
        }
        let datastore = self.borrow().datastore();
        let ids = job_ids.iter().map(|id| id.0 as i64).collect::<Vec<_>>();
        self.borrow().run_sql_blocking_read(async move {
            let mut dirs = std::collections::BTreeMap::new();
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let args = chunk.iter().copied().map(SqlArg::I64).collect::<Vec<_>>();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT job_id, output_dir FROM job_history WHERE job_id IN ({placeholders})"
                    ),
                    &args,
                )
                .await?;
                for row in rows {
                    dirs.insert(
                        weaver_server_base::jobs::ids::JobId(row.i64("job_id")? as u64),
                        row.opt_text("output_dir")?,
                    );
                }
            }
            Ok(dirs)
        })
    }

    // Which of `dirs` more than one job records as its output folder, across
    // history and the queue: one statement per bind-sized chunk, served by
    // the output-folder indexes.
    fn shared_output_dirs(
        &self,
        dirs: &[String],
    ) -> Result<std::collections::BTreeSet<String>, StateError> {
        if dirs.is_empty() {
            return Ok(Default::default());
        }
        let datastore = self.borrow().datastore();
        let dirs = dirs
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        self.borrow().run_sql_blocking_read(async move {
            let mut shared = std::collections::BTreeSet::new();
            for chunk in dirs.chunks(max_rows_for_engine(datastore.engine(), 2)) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let args = chunk
                    .iter()
                    .chain(chunk.iter())
                    .cloned()
                    .map(SqlArg::Text)
                    .collect::<Vec<_>>();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT output_dir FROM (
                             SELECT output_dir, job_id FROM job_history
                              WHERE output_dir IN ({placeholders})
                             UNION ALL
                             SELECT output_dir, job_id FROM active_jobs
                              WHERE output_dir IN ({placeholders})
                         ) recorded
                         GROUP BY output_dir
                         HAVING COUNT(DISTINCT job_id) > 1"
                    ),
                    &args,
                )
                .await?;
                for row in rows {
                    shared.insert(row.text("output_dir")?);
                }
            }
            Ok(shared)
        })
    }

    // What an archive reads of each id that has a history row: the
    // recorded output directory, when it was archived and the totals of the
    // folder its archive removed, read in bind-sized chunks. An id without a row
    // is absent from the map.
    fn list_job_history_file_states(
        &self,
        job_ids: &[weaver_server_base::jobs::ids::JobId],
    ) -> Result<
        std::collections::BTreeMap<weaver_server_base::jobs::ids::JobId, HistoryFileState>,
        StateError,
    > {
        if job_ids.is_empty() {
            return Ok(Default::default());
        }
        let datastore = self.borrow().datastore();
        let ids = job_ids.iter().map(|id| id.0 as i64).collect::<Vec<_>>();
        self.borrow().run_sql_blocking_read(async move {
            let mut states = std::collections::BTreeMap::new();
            for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let args = chunk.iter().copied().map(SqlArg::I64).collect::<Vec<_>>();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT job_id, protocol, output_dir, archived_at,
                                archived_file_count, archived_file_bytes,
                                output_share_id, output_share_host, output_share_port,
                                output_share_name, output_share_path
                           FROM job_history
                          WHERE job_id IN ({placeholders})"
                    ),
                    &args,
                )
                .await?;
                for row in rows {
                    states.insert(
                        weaver_server_base::jobs::ids::JobId(row.i64("job_id")? as u64),
                        HistoryFileState {
                            protocol: history_protocol(&row.text("protocol")?)?,
                            output_dir: row.opt_text("output_dir")?,
                            archived_at: row.opt_i64("archived_at")?,
                            archived_file_count: row
                                .opt_i64("archived_file_count")?
                                .map(|count| count.max(0) as u64),
                            archived_file_bytes: row
                                .opt_i64("archived_file_bytes")?
                                .map(|bytes| bytes.max(0) as u64),
                            output_share: output_share_from_sql(&row)?,
                        },
                    );
                }
            }
            Ok(states)
        })
    }

    // One page of the files a history entry recorded when its files were
    // removed, from position `from` on, in listing order, as
    // `(relative path, bytes)`. A range of the primary key.
    fn list_archived_history_files(
        &self,
        job_id: u64,
        from: u64,
        limit: usize,
    ) -> Result<Vec<(String, u64)>, StateError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let (sql, args) = archived_history_files_sql(job_id, from, limit);
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            rows.into_iter()
                .map(|row| Ok((row.text("rel_path")?, row.i64("size_bytes")?.max(0) as u64)))
                .collect()
        })
    }

    // Whether the record of an archive holds a file at position
    // `ordinal`: the record keeps fewer files than the totals count once the
    // folder was larger than the cap. One primary-key lookup.
    fn has_archived_history_file(&self, job_id: u64, ordinal: u64) -> Result<bool, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT 1 AS present FROM job_history_archived_files
                  WHERE job_id = {} AND ordinal = {}",
                &[SqlArg::I64(job_id as i64), SqlArg::I64(ordinal as i64)],
            )
            .await?;
            Ok(row.is_some())
        })
    }

    // One page of the files a job put on its share, from position `from` on,
    // in path order. A range of the primary key.
    fn list_sent_files(
        &self,
        job_id: u64,
        which: SentFiles,
        from: u64,
        limit: usize,
    ) -> Result<Vec<SentFileAt>, StateError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let (sql, args) = sent_files_sql(job_id, which, from, limit);
            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            rows.into_iter()
                .map(|row| {
                    Ok(SentFileAt {
                        at: row.i64("ordinal")?.max(0) as u64,
                        file: SentFile {
                            rel_path: row.text("rel_path")?,
                            size_bytes: row.i64("size_bytes")?.max(0) as u64,
                        },
                    })
                })
                .collect()
        })
    }

    // The totals of the files a job put on its share; `None` when nothing is
    // listed for it. A sum over the job's range of the primary key.
    fn sent_file_totals(&self, job_id: u64) -> Result<Option<SentFileTotals>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT COUNT(*) AS files, CAST(COALESCE(SUM(size_bytes), 0) AS BIGINT) AS bytes
                   FROM job_sent_files WHERE job_id = {}",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?;
            let Some(row) = row else {
                return Ok(None);
            };
            let totals = SentFileTotals {
                count: row.i64("files")?.max(0) as u64,
                bytes: row.i64("bytes")?.max(0) as u64,
            };
            Ok((totals.count > 0).then_some(totals))
        })
    }

    // Which of `paths`, relative to the job's output folder, the job left
    // not whole. Bind-sized chunks of primary-key lookups; a page of paths
    // fits one.
    fn incomplete_history_files_among(
        &self,
        job_id: u64,
        paths: Vec<String>,
    ) -> Result<std::collections::HashSet<String>, StateError> {
        if paths.is_empty() {
            return Ok(std::collections::HashSet::new());
        }
        let datastore = self.borrow().datastore();
        let per = max_rows_for_engine(datastore.engine(), 1)
            .saturating_sub(1)
            .max(1);
        self.borrow().run_sql_blocking_read(async move {
            let mut found = std::collections::HashSet::new();
            for chunk in paths.chunks(per) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let mut args = Vec::with_capacity(chunk.len() + 1);
                args.push(SqlArg::I64(job_id as i64));
                args.extend(chunk.iter().cloned().map(SqlArg::Text));
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT path FROM job_history_incomplete_files
                          WHERE job_id = {{}} AND path IN ({placeholders})"
                    ),
                    &args,
                )
                .await?;
                for row in rows {
                    found.insert(row.text("path")?);
                }
            }
            Ok(found)
        })
    }

    // Whether the history entry came with the list of files its job left
    // not whole; false for an entry that is not there.
    fn history_incomplete_files_recorded(&self, job_id: u64) -> Result<bool, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT incomplete_files_recorded FROM job_history WHERE job_id = {}",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?;
            row.map_or(Ok(false), |row| row.bool("incomplete_files_recorded"))
        })
    }

    // The files a torrent's history entry lists as held whole, from the
    // `from`th on, at most `limit` of them, and the folder they are under;
    // `None` when the entry is not there or came without that list. One
    // read of the entry by its key and one range of the list's.
    fn history_completed_files_page(
        &self,
        job_id: u64,
        from: u64,
        limit: usize,
    ) -> Result<Option<HistoryCompletedFiles>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let Some(row) = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT completed_files_root FROM job_history WHERE job_id = {}",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?
            else {
                return Ok(None);
            };
            let Some(root) = row.opt_text("completed_files_root")? else {
                return Ok(None);
            };
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT ordinal, path FROM job_history_completed_files
                  WHERE job_id = {} AND ordinal >= {}
                  ORDER BY ordinal LIMIT {}",
                &[
                    SqlArg::I64(job_id as i64),
                    SqlArg::I64(from.min(i64::MAX as u64) as i64),
                    SqlArg::I64(limit.min(i64::MAX as usize) as i64),
                ],
            )
            .await?;
            let files = rows
                .iter()
                .map(|row| Ok((row.i64("ordinal")?.max(0) as u64, row.text("path")?)))
                .collect::<Result<Vec<_>, StateError>>()?;
            Ok(Some(HistoryCompletedFiles { root, files }))
        })
    }

    // The visibility predicate is applied in SQL, before pagination.
    fn list_job_history(&self, filter: &HistoryFilter) -> Result<Vec<JobHistoryRow>, StateError> {
        let datastore = self.borrow().datastore();
        let (base, ids) = split_history_ids(datastore.engine(), filter);
        self.borrow().run_sql_blocking_read(async move {
            let (offset, limit) = (
                base.offset.unwrap_or(0) as usize,
                base.limit.map(|limit| limit as usize),
            );
            // A split list is read whole up to the page's end in each chunk,
            // and the page is cut from the merged rows in the same order.
            let through = |extra: usize| HistoryFilter {
                limit: limit.map(|limit| split_page_end(limit, offset, extra)),
                offset: None,
                ..base.clone()
            };
            let mut page = match &ids {
                HistoryIdSplit::Whole => fetch_history_rows(&datastore, &base).await?,
                HistoryIdSplit::In(chunks) => {
                    let mut page = Vec::new();
                    for chunk in chunks {
                        let filter = HistoryFilter {
                            item_ids: Some(chunk.clone()),
                            ..through(0)
                        };
                        page.extend(fetch_history_rows(&datastore, &filter).await?);
                    }
                    sort_history_rows(base.order, &mut page);
                    cut_page(&mut page, offset, limit);
                    page
                }
                HistoryIdSplit::NotIn(excluded, _) => {
                    let mut page = fetch_history_rows(&datastore, &through(excluded.len())).await?;
                    page.retain(|(row, _)| excluded.binary_search(&row.job_id).is_err());
                    cut_page(&mut page, offset, limit);
                    page
                }
            };
            let mut rows: Vec<JobHistoryRow> = page.drain(..).map(|(row, _)| row).collect();
            if base.attributes {
                fill_history_attributes(&datastore, &mut rows).await?;
            }
            Ok(rows)
        })
    }

    fn count_job_history(&self, filter: &HistoryFilter) -> Result<u32, StateError> {
        let datastore = self.borrow().datastore();
        let (base, ids) = split_history_ids(datastore.engine(), filter);
        self.borrow().run_sql_blocking_read(async move {
            let mut count = 0i64;
            for (filter, sign) in ids.statements(&base) {
                count += sign * count_history_rows(&datastore, &filter).await?;
            }
            Ok(count.max(0) as u32)
        })
    }

    // How many history rows each category holds, as `(category, count)`.
    //
    // A row with no category comes back under the empty string, which is what
    // the column holds for it. The aggregate runs in SQL so the caller can put
    // a number beside a facet without reading the table it is counting: the
    // whole point of the facet list is that it describes rows no page is
    // showing.
    fn count_job_history_by_category(
        &self,
        filter: &HistoryFilter,
    ) -> Result<Vec<(String, u32)>, StateError> {
        let datastore = self.borrow().datastore();
        let (base, ids) = split_history_ids(datastore.engine(), filter);
        self.borrow().run_sql_blocking_read(async move {
            let mut counts = std::collections::BTreeMap::<String, i64>::new();
            for (filter, sign) in ids.statements(&base) {
                for (category, count) in count_history_rows_by_category(&datastore, &filter).await?
                {
                    *counts.entry(category).or_default() += sign * count;
                }
            }
            Ok(counts
                .into_iter()
                .filter(|(_, count)| *count > 0)
                .map(|(category, count)| (category, count as u32))
                .collect())
        })
    }

    // How many history rows each class of job holds, counted in SQL as the
    // categories are. A stored key no class answers to is left out.
    fn count_job_history_by_protocol(
        &self,
        filter: &HistoryFilter,
    ) -> Result<Vec<(weaver_server_jobs::jobs::model::Protocol, u32)>, StateError> {
        use weaver_server_jobs::jobs::model::Protocol;
        let datastore = self.borrow().datastore();
        let (base, ids) = split_history_ids(datastore.engine(), filter);
        self.borrow().run_sql_blocking_read(async move {
            let mut counts = std::collections::BTreeMap::<Protocol, i64>::new();
            for (filter, sign) in ids.statements(&base) {
                for (key, count) in count_history_rows_by_protocol(&datastore, &filter).await? {
                    if let Some(protocol) = Protocol::parse(&key) {
                        *counts.entry(protocol).or_default() += sign * count;
                    }
                }
            }
            Ok(counts
                .into_iter()
                .filter(|(_, count)| *count > 0)
                .map(|(protocol, count)| (protocol, count as u32))
                .collect())
        })
    }

    // The ids among `job_ids` that have a history row, hidden or not, in no
    // particular order. Reads only the id column, through the primary key.
    fn job_history_ids_among(&self, job_ids: &[u64]) -> Result<Vec<u64>, StateError> {
        if job_ids.is_empty() {
            return Ok(Vec::new());
        }
        let datastore = self.borrow().datastore();
        let job_ids = job_ids.to_vec();
        self.borrow().run_sql_blocking_read(async move {
            let mut found = Vec::new();
            for chunk in job_ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let sql =
                    format!("SELECT job_id FROM job_history WHERE job_id IN ({placeholders})");
                let args: Vec<SqlArg> = chunk.iter().map(|id| SqlArg::I64(*id as i64)).collect();
                for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
                    found.push(row.i64("job_id")? as u64);
                }
            }
            Ok(found)
        })
    }

    // The name, category and metadata of `job_id`'s history row, the columns
    // a history edit changes, and its archive time, or `None` when it
    // has no row.
    fn job_history_edit_fields(
        &self,
        job_id: u64,
    ) -> Result<Option<HistoryEditFields>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            use weaver_server_db::persistence::attribute_rows::{
                AttributeReader, JOB_HISTORY_ATTRIBUTES, list_of,
            };
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT name, category, archived_at FROM job_history
                  WHERE job_id = {}",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?;
            let Some(row) = row else {
                return Ok(None);
            };
            let metadata = list_of(
                JOB_HISTORY_ATTRIBUTES
                    .load_one(AttributeReader::Store(&datastore), job_id as i64)
                    .await?,
            );
            Ok(Some(HistoryEditFields {
                name: row.text("name")?,
                category: row.opt_text("category")?,
                metadata,
                archived_at: row.opt_i64("archived_at")?,
            }))
        })
    }

    // The status, output folder, protocol and archive time of `job_id`'s
    // history row, as `get_job_history` decodes them, or `None` when it has
    // no row: what a read of the job's delivered files needs, without the
    // row's metadata and server attribution.
    fn job_history_output(&self, job_id: u64) -> Result<Option<HistoryOutput>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT status, output_dir, protocol, archived_at,
                        output_share_id, output_share_host, output_share_port,
                        output_share_name, output_share_path
                   FROM job_history WHERE job_id = {}",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?;
            row.map(|row| {
                Ok(HistoryOutput {
                    status: HistoryStatus::of_stored(&row.text("status")?),
                    output_dir: row.opt_text("output_dir")?,
                    protocol: history_protocol(&row.text("protocol")?)?,
                    archived_at: row.opt_i64("archived_at")?,
                    output_share: output_share_from_sql(&row)?,
                })
            })
            .transpose()
        })
    }

    fn list_integration_events_after(
        &self,
        after_id: Option<i64>,
        item_id: Option<u64>,
        limit: Option<u32>,
    ) -> Result<Vec<IntegrationEventRow>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let mut sql = String::from(
                "SELECT id, timestamp, kind, item_id, payload_json
                   FROM integration_events
                  WHERE 1=1",
            );
            let mut args = Vec::new();

            if let Some(after_id) = after_id {
                sql.push_str(" AND id > {}");
                args.push(SqlArg::I64(after_id));
            }

            if let Some(item_id) = item_id {
                sql.push_str(" AND item_id = {}");
                args.push(SqlArg::I64(item_id as i64));
            }

            sql.push_str(" ORDER BY id ASC");

            if let Some(limit) = limit {
                sql.push_str(" LIMIT {}");
                args.push(SqlArg::I64(i64::from(limit)));
            }

            let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
            rows.into_iter()
                .map(|row| {
                    Ok(IntegrationEventRow {
                        id: row.i64("id")?,
                        timestamp: row.i64("timestamp")?,
                        kind: row.text("kind")?,
                        item_id: row.opt_i64("item_id")?.map(|value| value as u64),
                        payload_json: row.text("payload_json")?,
                    })
                })
                .collect()
        })
    }

    fn latest_integration_event_id(&self) -> Result<Option<i64>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT MAX(id) AS id FROM integration_events",
                &[],
            )
            .await?
            .map(|row| row.opt_i64("id"))
            .transpose()
            .map(Option::flatten)
        })
    }

    fn max_job_id(&self) -> Result<u64, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let max = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT MAX(job_id) AS job_id FROM job_history",
                &[],
            )
            .await?
            .map(|row| row.opt_i64("job_id"))
            .transpose()?
            .flatten()
            .unwrap_or(0);
            Ok(max as u64)
        })
    }

    fn load_history_job_persisted_nzb(
        &self,
        job_id: u64,
    ) -> Result<Option<PersistedNzbRecord>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT h.nzb_path, n.nzb_zstd
                   FROM job_history AS h
                   LEFT JOIN job_nzbs AS n ON n.job_id = h.job_id
                  WHERE h.job_id = {}
                  LIMIT 1",
                &[SqlArg::I64(job_id as i64)],
            )
            .await?
            .map(|row| {
                let path = row
                    .opt_text("nzb_path")?
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from(format!("job-{job_id}.nzb")));
                Ok((path, row.opt_bytes("nzb_zstd")?))
            })
            .transpose()
        })
    }
}

trait HistoryLocalQueries {
    fn get_job_history_inner(&self, job_id: u64) -> Result<Option<JobHistoryRow>, StateError>;
}

impl<D: HistoryDatabase> HistoryLocalQueries for D {
    fn get_job_history_inner(&self, job_id: u64) -> Result<Option<JobHistoryRow>, StateError> {
        if let Some(row) = self.get_cached_job_history(job_id) {
            weaver_server_base::runtime::perf_probe::record(
                "db.get_job_history.cache_hit",
                std::time::Duration::ZERO,
            );
            return Ok(Some(row));
        }
        weaver_server_base::runtime::perf_probe::record(
            "db.get_job_history.cache_miss",
            std::time::Duration::ZERO,
        );
        // Snapshot the cache generation before the read so a delete that races
        // this read (invalidating after its own commit) makes the re-cache a
        // no-op instead of resurrecting the deleted row from a stale read.
        let observed_generation = self.job_history_cache_generation();
        self.history_row_read();
        let datastore = self.borrow().datastore();
        let row = self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                &format!("{JOB_HISTORY_SELECT} WHERE job_id = {{}} LIMIT 1"),
                &[SqlArg::I64(job_id as i64)],
            )
            .await?
            .map(job_history_row_from_sql)
            .transpose()?;
            let Some(row) = row else {
                return Ok(None);
            };
            let mut rows = [row];
            fill_history_attributes(&datastore, &mut rows).await?;
            let [row] = rows;
            Ok(Some(row))
        })?;
        if let Some(row) = &row {
            self.cache_job_history_at(row.clone(), observed_generation);
        }
        Ok(row)
    }
}

#[cfg(any(test, feature = "test-support"))]
pub trait HistoryUnpagedQueries {
    fn list_job_history_ids_by_status(
        &self,
        statuses: &[HistoryStatus],
    ) -> Result<Vec<u64>, StateError>;
}

#[cfg(any(test, feature = "test-support"))]
impl<D: HistoryDatabase> HistoryUnpagedQueries for D {
    // The ids of every history row, hidden ones too, whose status is one of
    // `statuses`, in the order `list_job_history` returns them by default:
    // newest first. The unpaged read the pages replace.
    fn list_job_history_ids_by_status(
        &self,
        statuses: &[HistoryStatus],
    ) -> Result<Vec<u64>, StateError> {
        if statuses.is_empty() {
            return Ok(Vec::new());
        }
        let datastore = self.borrow().datastore();
        let placeholders = vec!["{}"; statuses.len()].join(", ");
        let args = statuses
            .iter()
            .map(|status| SqlArg::Text(status.as_str().to_owned()))
            .collect::<Vec<_>>();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                &format!(
                    "SELECT job_id FROM job_history WHERE status IN ({placeholders})
                      ORDER BY completed_at DESC, job_id DESC"
                ),
                &args,
            )
            .await?;
            rows.into_iter()
                .map(|row| Ok(row.i64("job_id")? as u64))
                .collect()
        })
    }
}

// A row's place among the states `HistoryOrderKey::State` orders by.
fn history_state_rank(status: HistoryStatus) -> i64 {
    match status {
        HistoryStatus::Complete => 0,
        HistoryStatus::Partial | HistoryStatus::Failed | HistoryStatus::Cancelled => 1,
    }
}

// The page of `rows` from `offset`, at most `limit` of them.
fn cut_page<T>(rows: &mut Vec<T>, offset: usize, limit: Option<usize>) {
    rows.drain(..offset.min(rows.len()));
    if let Some(limit) = limit {
        rows.truncate(limit);
    }
}

// Fill each of `rows` with its attributes, in list order: one statement per
// bind-safe chunk of the rows' ids, along the table's primary key.
pub async fn fill_history_attributes(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    rows: &mut [JobHistoryRow],
) -> Result<(), StateError> {
    use weaver_server_db::persistence::attribute_rows::{
        AttributeReader, JOB_HISTORY_ATTRIBUTES, list_of,
    };
    if rows.is_empty() {
        return Ok(());
    }
    let ids: Vec<i64> = rows.iter().map(|row| row.job_id as i64).collect();
    let mut lists = JOB_HISTORY_ATTRIBUTES
        .load(AttributeReader::Store(datastore), &ids)
        .await?;
    for row in rows {
        if let Some(list) = lists.remove(&(row.job_id as i64)) {
            row.metadata = list_of(list).into();
        }
    }
    Ok(())
}

// Sorts `rows`, each with its stored full release name, into `order`,
// comparing the stored column values the way the database orders them. Each
// row's key is built once, not per comparison.
pub fn sort_history_rows(order: HistoryOrder, rows: &mut Vec<(JobHistoryRow, String)>) {
    let value = |(row, release_name): &(JobHistoryRow, String)| -> (i64, String) {
        match order.key {
            HistoryOrderKey::CompletedAt => (row.completed_at, String::new()),
            HistoryOrderKey::TotalBytes => (row.total_bytes as i64, String::new()),
            HistoryOrderKey::Health => (i64::from(row.health as i32), String::new()),
            HistoryOrderKey::State => (history_state_rank(row.status), String::new()),
            HistoryOrderKey::Name => (0, release_name.to_ascii_lowercase()),
            HistoryOrderKey::Category => (
                0,
                row.category
                    .as_deref()
                    .unwrap_or_default()
                    .to_ascii_lowercase(),
            ),
        }
    };
    let mut keyed = rows
        .drain(..)
        .map(|row| (value(&row), row))
        .collect::<Vec<_>>();
    keyed.sort_by(|(a_key, a), (b_key, b)| {
        let ascending = a_key.cmp(b_key).then_with(|| a.0.job_id.cmp(&b.0.job_id));
        if order.descending {
            ascending.reverse()
        } else {
            ascending
        }
    });
    rows.extend(keyed.into_iter().map(|(_, row)| row));
}

async fn fetch_history_rows(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    filter: &HistoryFilter,
) -> Result<Vec<(JobHistoryRow, String)>, StateError> {
    let mut sql = String::from(JOB_HISTORY_SELECT_ALIASED);
    let mut args = Vec::new();

    append_history_from_clause(&mut sql, &mut args, filter);
    append_history_row_filter_predicates(&mut sql, &mut args, filter, datastore.engine());
    sql.push_str(&history_list_order_sql(filter, datastore.engine()));

    append_history_pagination(&mut sql, &mut args, filter);

    let rows = SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await?;
    rows.into_iter()
        .map(|row| {
            let release_name = row.text("release_name")?;
            Ok((job_history_row_from_sql(row)?, release_name))
        })
        .collect()
}

pub fn job_history_row_from_sql(
    row: weaver_server_db::persistence::sql_runtime::SqlRow,
) -> Result<JobHistoryRow, StateError> {
    Ok(JobHistoryRow {
        job_id: row.i64("job_id")? as u64,
        job_hash: row.opt_bytes("job_hash")?,
        name: row.text("name")?,
        status: HistoryStatus::of_stored(&row.text("status")?),
        error_message: row.opt_text("error_message")?,
        failure_cause: row
            .opt_text("failure_cause")?
            .map(StoredFailureCause::of_stored),
        total_bytes: row.i64("total_bytes")? as u64,
        downloaded_bytes: row.i64("downloaded_bytes")? as u64,
        optional_recovery_bytes: row.i64("optional_recovery_bytes")? as u64,
        optional_recovery_downloaded_bytes: row.i64("optional_recovery_downloaded_bytes")? as u64,
        failed_bytes: row.i64("failed_bytes")? as u64,
        health: row.i32("health")? as u32,
        category: row.opt_text("category")?,
        output_dir: row.opt_text("output_dir")?,
        nzb_path: row.opt_text("nzb_path")?,
        created_at: row.i64("created_at")?,
        completed_at: row.i64("completed_at")?,
        metadata: std::sync::Arc::from([]),
        server_attribution: row.opt_text("server_attribution")?,
        protocol: history_protocol(&row.text("protocol")?)?,
        archived_at: row.opt_i64("archived_at")?,
        output_share: output_share_from_sql(&row)?,
        failure: failure_from_sql(&row)?,
    })
}

// Why a row's send to its share failed. A code this build does not know reads
// as none, and the row then has its text alone.
fn failure_from_sql(
    row: &weaver_server_db::persistence::sql_runtime::SqlRow,
) -> Result<Option<ShareSendFailure>, StateError> {
    let Some(code) = row
        .opt_text("failure_code")?
        .and_then(|code| ShareSendFailureCode::from_persisted(&code))
    else {
        return Ok(None);
    };
    Ok(Some(ShareSendFailure {
        code,
        file: row.opt_text("failure_file")?,
    }))
}

// A row's share location: every column, or none. The port alone may be missing,
// for a job sent before it was kept.
fn output_share_from_sql(
    row: &weaver_server_db::persistence::sql_runtime::SqlRow,
) -> Result<Option<OutputShare>, StateError> {
    let Some(share_id) = row.opt_i64("output_share_id")? else {
        return Ok(None);
    };
    Ok(Some(OutputShare {
        share_id: u32::try_from(share_id).map_err(|_| {
            StateError::Database("history share id is outside the supported range".into())
        })?,
        host: row.text("output_share_host")?,
        port: row
            .opt_i64("output_share_port")?
            .map(u16::try_from)
            .transpose()
            .map_err(|_| {
                StateError::Database("history share port is outside the supported range".into())
            })?,
        share: row.text("output_share_name")?,
        path: row.text("output_share_path")?,
    }))
}

fn history_protocol(
    protocol: &str,
) -> Result<weaver_server_jobs::jobs::model::Protocol, StateError> {
    weaver_server_jobs::jobs::model::Protocol::parse(protocol)
        .ok_or_else(|| StateError::Database(format!("unknown job protocol: {protocol}")))
}

// The rows one chunk of a split list reads: the page's end, `extra` rows
// past it, at most `u32::MAX`.
fn split_page_end(limit: usize, offset: usize, extra: usize) -> u32 {
    u32::try_from(limit.saturating_add(offset).saturating_add(extra)).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod split_page_tests {
    use super::split_page_end;

    // The end of a page near `u32::MAX` stops there and does not wrap, on
    // every pointer width.
    #[test]
    fn a_split_pages_end_stops_at_u32_max() {
        assert_eq!(split_page_end(10, 20, 5), 35);
        let max = usize::try_from(u32::MAX).unwrap();
        assert_eq!(split_page_end(max, max, 5), u32::MAX);
        assert_eq!(split_page_end(max, 0, 0), u32::MAX);
        assert_eq!(split_page_end(max - 1, 0, 1), u32::MAX);
        assert_eq!(split_page_end(max - 2, 1, 0), u32::MAX - 1);
    }
}
