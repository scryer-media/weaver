// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The finished Usenet jobs a cross-seed may be made of
// (`weaver_server_history::history::cross_seed_sources`), looked up by the
// length of a file, by about how many bytes their files are and by name, as
// torrents are (`file_index`, `title_key`).

use std::collections::HashMap;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::lookup::Searchees;
use weaver_server_cross_seed::torrent::Torrent;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime, max_rows_for_engine};
use weaver_server_db::persistence::{StateError, TorrentColumn};
pub use weaver_server_history::history::cross_seed_sources::SourceFile;
use weaver_torrent::core::Id32;

use super::exclusions::usenet_not_excluded;
use super::file_index::SaidSize;
use super::persistence::stored;
use super::queries::{TorrentDatabase, binds, corrupt, count};
use super::title_key::{keyed_args, keyed_sql};

/// The files of a length, of jobs not left out, in order past one: the length, the job and the
/// index of the file to begin past, and the most to read.
pub const USENET_OF_LENGTH_SQL: &str = concat!(
    "SELECT job_id, file_index FROM cross_seed_usenet_files f \
      WHERE length = {} AND (job_id, file_index) > ({}, {})",
    usenet_not_excluded!("f"),
    " ORDER BY job_id, file_index LIMIT {}"
);

/// Whether the files of a job not left out come to a total within a range.
pub const USENET_OF_TOTAL_SQL: &str = concat!(
    "SELECT job_id FROM cross_seed_usenet_jobs j \
      WHERE total_length BETWEEN {} AND {}",
    usenet_not_excluded!("j"),
    " LIMIT 1"
);

/// The files of `jobs` jobs, each job's in the order their indexes stand for.
pub fn usenet_files_sql(jobs: usize) -> String {
    format!(
        "SELECT job_id, rel_path, length FROM cross_seed_usenet_files \
          WHERE job_id IN ({}) ORDER BY job_id, file_index",
        binds(jobs)
    )
}

const PLACE_SQL: &str = "SELECT h.output_dir AS output_dir, h.category AS category \
       FROM cross_seed_usenet_jobs j JOIN job_history h ON h.job_id = j.job_id \
      WHERE j.job_id = {}";

/// The jobs not left out that have either of two keys, as either of theirs; `sized` ones,
/// those whose total is within a range.
pub fn usenet_by_title_sql(sized: bool) -> String {
    keyed_sql(
        "cross_seed_usenet_jobs",
        usenet_not_excluded!("cross_seed_usenet_jobs"),
        sized,
    )
}

/// Where a finished Usenet job's files are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsenetSource {
    /// The job's folder, as the history has it.
    pub dir: String,
    /// The name of its category.
    pub category: Option<String>,
    /// Each with its path under the folder, by the index a pairing names it
    /// by.
    pub files: Vec<SourceFile>,
}

pub trait UsenetSourceQueries {
    /// None for a job that has nothing for a cross-seed, or whose folder is
    /// not known.
    fn usenet_source(&self, job_id: JobId) -> Result<Option<UsenetSource>, StateError>;
    /// Whether a job's files come to about `size`.
    fn holds_usenet_job_of_about(&self, size: SaidSize) -> Result<bool, StateError>;
    /// Whether a job is called `name` or what that is without its ending, and
    /// is of about `size` when it is known.
    fn usenet_job_titled(&self, name: &str, size: Option<SaidSize>) -> Result<bool, StateError>;
}

// The files of each of `jobs`: one statement per chunk of the bind limit. A
// job with none is not among them.
fn files_among<T: TorrentDatabase + ?Sized>(
    db: &T,
    jobs: &[JobId],
) -> Result<HashMap<JobId, Vec<SourceFile>>, StateError> {
    let ids = jobs
        .iter()
        .map(|job_id| stored(job_id.0).map(SqlArg::I64))
        .collect::<Result<Vec<_>, _>>()?;
    let datastore = db.borrow().datastore();
    db.borrow().run_sql_blocking_read(async move {
        let mut files = HashMap::<_, Vec<_>>::with_capacity(ids.len());
        for chunk in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
            let sql = usenet_files_sql(chunk.len());
            for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, chunk).await? {
                files
                    .entry(JobId(count(&row, TorrentColumn::JobId)?))
                    .or_default()
                    .push(SourceFile {
                        path: row.text("rel_path")?,
                        length: count(&row, TorrentColumn::UsenetFileLength)?,
                    });
            }
        }
        Ok(files)
    })
}

async fn any(
    datastore: &weaver_server_db::persistence::sql_runtime::StoreDatastore,
    sql: &str,
    args: &[SqlArg],
) -> Result<bool, StateError> {
    SqlRuntime::fetch_optional(datastore.read_exec(), sql, args)
        .await
        .map(|found| found.is_some())
}

impl<T: TorrentDatabase> UsenetSourceQueries for T {
    fn usenet_source(&self, job_id: JobId) -> Result<Option<UsenetSource>, StateError> {
        let id = SqlArg::I64(stored(job_id.0)?);
        let datastore = self.borrow().datastore();
        let place = self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), PLACE_SQL, &[id])
                .await?
                .map(|row| Ok((row.opt_text("output_dir")?, row.opt_text("category")?)))
                .transpose()
        })?;
        let Some((Some(dir), category)) = place else {
            return Ok(None);
        };
        Ok(Some(UsenetSource {
            dir,
            category,
            files: files_among(self, &[job_id])?
                .remove(&job_id)
                .unwrap_or_default(),
        }))
    }

    fn holds_usenet_job_of_about(&self, size: SaidSize) -> Result<bool, StateError> {
        let args = <[i64; 2]>::from(size.totals()).map(SqlArg::I64);
        let datastore = self.borrow().datastore();
        self.borrow()
            .run_sql_blocking_read(async move { any(&datastore, USENET_OF_TOTAL_SQL, &args).await })
    }

    fn usenet_job_titled(&self, name: &str, size: Option<SaidSize>) -> Result<bool, StateError> {
        let Some(args) = keyed_args(name, size, 1) else {
            return Ok(false);
        };
        let sql = usenet_by_title_sql(size.is_some());
        let datastore = self.borrow().datastore();
        self.borrow()
            .run_sql_blocking_read(async move { any(&datastore, &sql, &args).await })
    }
}

/// The finished Usenet jobs a candidate may be matched to.
pub struct UsenetLookup<'a, T>(pub &'a T);

impl<T: TorrentDatabase> Searchees for UsenetLookup<'_, T> {
    type Id = JobId;
    type Error = StateError;

    fn of_length(
        &self,
        length: u64,
        after: Option<(JobId, u32)>,
        limit: usize,
    ) -> Result<Vec<(JobId, u32)>, StateError> {
        // No row is longer than the database can say.
        let Ok(length) = i64::try_from(length) else {
            return Ok(Vec::new());
        };
        let (job_id, file) = match after {
            Some((job_id, file)) => (stored(job_id.0)?, i64::from(file)),
            None => (-1, -1),
        };
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let args = [length, job_id, file, limit].map(SqlArg::I64);
        let datastore = self.0.borrow().datastore();
        self.0.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), USENET_OF_LENGTH_SQL, &args)
                .await?
                .iter()
                .map(|row| {
                    let file = row.i64("file_index")?;
                    let file =
                        u32::try_from(file).map_err(|_| corrupt(TorrentColumn::FileIndex, file))?;
                    Ok((JobId(count(row, TorrentColumn::JobId)?), file))
                })
                .collect()
        })
    }

    // A job is in no swarm: none of its files has a root.
    fn of_root(
        &self,
        _root: Id32,
        _length: u64,
        _after: Option<(JobId, u32)>,
        _limit: usize,
    ) -> Result<Vec<(JobId, u32)>, StateError> {
        Ok(Vec::new())
    }

    // A job's files are rows of a path and a length, read together for all
    // of `ids`.
    fn torrents(
        &self,
        ids: &[JobId],
        each: &mut dyn FnMut(JobId, Option<Torrent>),
    ) -> Result<(), StateError> {
        let mut files = files_among(self.0, ids)?;
        for &job_id in ids {
            let files = files.remove(&job_id).unwrap_or_default();
            let named = files.into_iter().map(|file| (file.path, file.length));
            each(job_id, Some(Torrent::of_files(named)));
        }
        Ok(())
    }
}
