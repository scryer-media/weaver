// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which torrents hold a file of a length, and which hold one of a v2 root
// and length. A metainfo is stored sealed, so SQL cannot read what files it
// lists: each file's length, and its root when it has one, is a row beside
// it, written in the transaction that stores the metainfo and gone with the
// torrent's row. Padding and empty files have no row.
//
// Torrents stored before there were rows get theirs from one pass after
// start-up (`file_index_backfill`), a small batch at a time. How far it got
// is kept in `duplicate_backfill_state` under `BACKFILL_KEY`, written in the
// transaction that writes the batch's rows, so a pass cut short goes on from
// its last batch and one that ended is never made again.

use std::collections::BTreeSet;
use std::sync::Arc;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, SqlTx, StoreDatastore, max_rows_for_tx,
};
use weaver_torrent::torrent_from_bytes;

use super::persistence::stored;
use super::queries::{TorrentDatabase, corrupt, count, metainfo_among};

// The files a lookup returns when its caller names no limit, and the most
// it returns whatever the caller names.
pub const DEFAULT_FILE_PAGE: usize = 50;
pub const MAX_FILE_PAGE: usize = 500;

// The row of `duplicate_backfill_state` the pass keeps its place in.
pub const BACKFILL_KEY: &str = "torrent-file-index/v1";
// The torrents one batch of the pass looks at, and the stored metainfo it
// reads of them: a batch takes one torrent however large, and more only
// while they fit.
const BACKFILL_PAGE: i64 = 64;
const BACKFILL_BYTES: u64 = 16 << 20;

// The page of torrents with a metainfo and no rows, past a torrent. The
// size is read from the value's length alone.
pub const BACKFILL_PAGE_SQL: &str = "SELECT m.job_id AS job_id, CAST(length(m.metainfo) AS BIGINT) AS bytes \
       FROM torrent_metainfo m \
      WHERE m.job_id > {} \
        AND NOT EXISTS (SELECT 1 FROM torrent_file_lengths f WHERE f.job_id = m.job_id) \
      ORDER BY m.job_id LIMIT {}";

// The lookups, each a page in key order past a place.
pub const BY_LENGTH_SQL: &str = "SELECT job_id, file_index FROM torrent_file_lengths \
      WHERE length = {} AND (job_id, file_index) > ({}, {}) \
      ORDER BY job_id, file_index LIMIT {}";
pub const BY_ROOT_SQL: &str = "SELECT job_id, file_index FROM torrent_file_roots \
      WHERE root = {} AND length = {} AND (job_id, file_index) > ({}, {}) \
      ORDER BY job_id, file_index LIMIT {}";

// A file of a stored torrent, by its index in the metainfo's listing. It is
// also the place a page ends at, which the next page is read past.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IndexedFile {
    pub job_id: JobId,
    pub file: u32,
}

// What the index holds of one torrent's files.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FileRows {
    lengths: Vec<(u32, i64)>,
    roots: Vec<(u32, [u8; 32], i64)>,
}

impl FileRows {
    // The rows of `metainfo`, or why it does not read.
    pub fn of(metainfo: &[u8]) -> Result<Self, weaver_torrent::core::Error> {
        let info = torrent_from_bytes(metainfo)?.info.data.validate()?;
        let mut rows = Self::default();
        for (index, file) in (0u32..).zip(info.iter_file_details()) {
            // A length past the database's range is past any torrent's.
            let Ok(length) = i64::try_from(file.len) else {
                continue;
            };
            if length == 0 || file.attrs().padding {
                continue;
            }
            rows.lengths.push((index, length));
            if let Some(root) = file.pieces_root {
                rows.roots.push((index, root.0, length));
            }
        }
        Ok(rows)
    }

    // The rows of the metainfo stored for a torrent: none for one that does
    // not read, which no other torrent can be matched against either.
    pub fn of_stored(job_id: JobId, metainfo: &[u8]) -> Self {
        Self::of(metainfo).unwrap_or_else(|error| {
            tracing::warn!(job_id = job_id.0, %error, "a torrent's metainfo does not read, so its files are not indexed");
            Self::default()
        })
    }
}

// The rows of each torrent `files` names, written in `tx`, a bind-sized
// chunk per statement. A row there already stays.
pub async fn insert_tx(tx: &mut SqlTx<'_>, files: &[(i64, &FileRows)]) -> Result<(), StateError> {
    let lengths: Vec<_> = files
        .iter()
        .flat_map(|(id, rows)| rows.lengths.iter().map(move |row| (*id, row)))
        .collect();
    for chunk in lengths.chunks(max_rows_for_tx(tx, 3)) {
        let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .flat_map(|(id, (file, length))| [*id, i64::from(*file), *length].map(SqlArg::I64))
            .collect();
        tx.execute(
            &format!(
                "INSERT INTO torrent_file_lengths (job_id, file_index, length) VALUES {values} \
                 ON CONFLICT (job_id, file_index) DO NOTHING"
            ),
            &args,
        )
        .await?;
    }
    let roots: Vec<_> = files
        .iter()
        .flat_map(|(id, rows)| rows.roots.iter().map(move |row| (*id, row)))
        .collect();
    for chunk in roots.chunks(max_rows_for_tx(tx, 4)) {
        let values = vec!["({}, {}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .flat_map(|(id, (file, root, length))| {
                [
                    SqlArg::I64(*id),
                    SqlArg::I64(i64::from(*file)),
                    SqlArg::Bytes(root.to_vec()),
                    SqlArg::I64(*length),
                ]
            })
            .collect();
        tx.execute(
            &format!(
                "INSERT INTO torrent_file_roots (job_id, file_index, root, length) VALUES {values} \
                 ON CONFLICT (job_id, file_index) DO NOTHING"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// Torrent `id`'s rows made `files`, in the transaction that writes the
// metainfo they are read from over the one it had.
pub async fn replace_tx(tx: &mut SqlTx<'_>, id: i64, files: &FileRows) -> Result<(), StateError> {
    for table in ["torrent_file_lengths", "torrent_file_roots"] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE job_id = {{}}"),
            &[SqlArg::I64(id)],
        )
        .await?;
    }
    insert_tx(tx, &[(id, files)]).await
}

// One run of the pass over torrents stored before the index.
#[derive(Clone, Debug)]
pub struct FileIndexBackfill {
    // The last torrent this run looked at.
    after: Option<i64>,
    /// The torrents it indexed.
    pub indexed: u64,
    /// Those whose metainfo does not read: they have no files to index.
    pub unreadable: u64,
    /// Those whose metainfo does not decrypt. The place kept stays before
    /// the first of them and the pass does not end, so a start with the key
    /// they were sealed under finds them.
    pub sealed: u64,
}

pub trait TorrentFileIndexQueries {
    /// The files of `length` bytes stored torrents list, past `after`, in
    /// order of torrent and file: at most `limit` of them, or
    /// [`DEFAULT_FILE_PAGE`], and never more than [`MAX_FILE_PAGE`].
    fn torrent_files_of_length(
        &self,
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError>;

    /// The files of v2 root `root` and `length` bytes, paged as
    /// [`Self::torrent_files_of_length`].
    fn torrent_files_of_root(
        &self,
        root: [u8; 32],
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError>;

    /// The pass over torrents stored before the index, from where it was
    /// left; none once it has ended. One read by key.
    fn file_index_backfill(&self) -> Result<Option<FileIndexBackfill>, StateError>;

    /// The next batch of `pass`. False when nothing is left of it. For a
    /// thread that may block: it opens and reads the batch's metainfo.
    fn index_stored_files(&self, pass: &mut FileIndexBackfill) -> Result<bool, StateError>;
}

fn page_args(after: Option<IndexedFile>, limit: Option<usize>) -> Result<[SqlArg; 3], StateError> {
    // Before every file when there is no place: no job id is negative.
    let (job, file) = match after {
        Some(at) => (stored(at.job_id.0)?, i64::from(at.file)),
        None => (-1, -1),
    };
    let limit = limit.unwrap_or(DEFAULT_FILE_PAGE).min(MAX_FILE_PAGE);
    Ok([job, file, limit as i64].map(SqlArg::I64))
}

async fn files_page(
    datastore: &StoreDatastore,
    sql: &str,
    args: &[SqlArg],
) -> Result<Vec<IndexedFile>, StateError> {
    SqlRuntime::fetch_all(datastore.read_exec(), sql, args)
        .await?
        .iter()
        .map(indexed_file)
        .collect()
}

fn indexed_file(row: &SqlRow) -> Result<IndexedFile, StateError> {
    let file = row.i64("file_index")?;
    Ok(IndexedFile {
        job_id: JobId(count(row, "job_id")?),
        file: u32::try_from(file).map_err(|_| corrupt("file index", file))?,
    })
}

fn epoch_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

// The place of the pass, written in `tx`; `ended` once nothing is left.
async fn save_place_tx(
    tx: &mut SqlTx<'_>,
    after: Option<i64>,
    ended: bool,
    now: i64,
) -> Result<(), StateError> {
    tx.execute(
        "INSERT INTO duplicate_backfill_state (backfill_key, cursor_job_id, completed_at, updated_at) \
         VALUES ({}, {}, {}, {}) \
         ON CONFLICT (backfill_key) DO UPDATE SET \
            cursor_job_id = excluded.cursor_job_id, \
            completed_at = excluded.completed_at, \
            updated_at = excluded.updated_at",
        &[
            SqlArg::Text(BACKFILL_KEY.to_owned()),
            SqlArg::OptI64(after),
            SqlArg::OptI64(ended.then_some(now)),
            SqlArg::I64(now),
        ],
    )
    .await?;
    Ok(())
}

// Those of `ids` still stored, held to the end of `tx`: a torrent removed
// since its metainfo was read takes no rows.
async fn still_stored_tx(tx: &mut SqlTx<'_>, ids: &[i64]) -> Result<BTreeSet<i64>, StateError> {
    if ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    let hold = match tx {
        SqlTx::Sqlite(_) => "",
        SqlTx::Postgres(_) => " FOR KEY SHARE",
    };
    let placeholders = vec!["{}"; ids.len()].join(", ");
    let args: Vec<_> = ids.iter().copied().map(SqlArg::I64).collect();
    tx.fetch_all(
        &format!("SELECT job_id FROM torrents WHERE job_id IN ({placeholders}){hold}"),
        &args,
    )
    .await?
    .iter()
    .map(|row| row.i64("job_id"))
    .collect()
}

impl<T: TorrentDatabase> TorrentFileIndexQueries for T {
    fn torrent_files_of_length(
        &self,
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError> {
        let mut args = vec![SqlArg::I64(stored(length)?)];
        args.extend(page_args(after, limit)?);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            files_page(&datastore, BY_LENGTH_SQL, &args).await
        })
    }

    fn torrent_files_of_root(
        &self,
        root: [u8; 32],
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError> {
        let mut args = vec![SqlArg::Bytes(root.to_vec()), SqlArg::I64(stored(length)?)];
        args.extend(page_args(after, limit)?);
        let datastore = self.borrow().datastore();
        self.borrow()
            .run_sql_blocking_read(async move { files_page(&datastore, BY_ROOT_SQL, &args).await })
    }

    fn file_index_backfill(&self) -> Result<Option<FileIndexBackfill>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT cursor_job_id, completed_at FROM duplicate_backfill_state \
                  WHERE backfill_key = {}",
                &[SqlArg::Text(BACKFILL_KEY.to_owned())],
            )
            .await?;
            let after = match row {
                None => None,
                Some(row) if row.opt_i64("completed_at")?.is_some() => return Ok(None),
                Some(row) => row.opt_i64("cursor_job_id")?,
            };
            Ok(Some(FileIndexBackfill {
                after,
                indexed: 0,
                unreadable: 0,
                sealed: 0,
            }))
        })
    }

    fn index_stored_files(&self, pass: &mut FileIndexBackfill) -> Result<bool, StateError> {
        let datastore = self.borrow().datastore();
        let after = pass.after;
        let read = self.borrow().run_sql_blocking_read(async move {
            let page = SqlRuntime::fetch_all(
                datastore.read_exec(),
                BACKFILL_PAGE_SQL,
                &[SqlArg::I64(after.unwrap_or(-1)), SqlArg::I64(BACKFILL_PAGE)],
            )
            .await?;
            let mut ids = Vec::with_capacity(page.len());
            let mut bytes = 0u64;
            for row in &page {
                bytes = bytes.saturating_add(count(row, "bytes")?);
                if !ids.is_empty() && bytes > BACKFILL_BYTES {
                    break;
                }
                ids.push(row.i64("job_id")?);
            }
            let last = ids.last().copied();
            if ids.is_empty() {
                return Ok((last, Vec::new()));
            }
            let placeholders = vec!["{}"; ids.len()].join(", ");
            let args: Vec<_> = ids.into_iter().map(SqlArg::I64).collect();
            let mut read = metainfo_among(&datastore, &placeholders, &args).await?;
            read.sort_unstable_by_key(|(job_id, _)| *job_id);
            Ok((last, read))
        })?;
        let (last, read) = read;
        let key = self.borrow().encryption_key();
        let mut files = Vec::with_capacity(read.len());
        // The last torrent before the first that does not decrypt.
        let mut kept = after;
        for (job_id, sealed) in read {
            let metainfo = match super::sealed::open_metainfo(key, sealed) {
                Ok(metainfo) => metainfo,
                Err(error) => {
                    tracing::warn!(job_id = job_id.0, %error, "a torrent's stored metainfo does not decrypt, so its files are not indexed");
                    pass.sealed += 1;
                    continue;
                }
            };
            let id = stored(job_id.0)?;
            if pass.sealed == 0 {
                kept = Some(id);
            }
            match FileRows::of(&metainfo) {
                Ok(rows) => files.push((id, rows)),
                Err(error) => {
                    tracing::warn!(job_id = job_id.0, %error, "a torrent's stored metainfo does not read, so its files are not indexed");
                    pass.unreadable += 1;
                }
            }
        }
        let ended = last.is_none();
        // Nothing to write: no row, and no place further on.
        let place = if pass.sealed == 0 {
            Some(last.or(after))
        } else {
            (kept != after).then_some(kept)
        };
        if !files.is_empty() || place.is_some() {
            let files = Arc::new(files);
            let datastore = self.borrow().datastore();
            let now = epoch_seconds();
            let indexed = self.borrow().run_sql_blocking(async move {
                SqlRuntime::run_in_transaction(&datastore, "index_stored_torrent_files", |tx| {
                    let files = Arc::clone(&files);
                    Box::pin(async move {
                        let ids: Vec<i64> = files.iter().map(|(id, _)| *id).collect();
                        let there = still_stored_tx(tx, &ids).await?;
                        let rows: Vec<_> = files
                            .iter()
                            .filter(|(id, _)| there.contains(id))
                            .map(|(id, rows)| (*id, rows))
                            .collect();
                        insert_tx(tx, &rows).await?;
                        if let Some(place) = place {
                            save_place_tx(tx, place, ended, now).await?;
                        }
                        Ok(rows.len() as u64)
                    })
                })
                .await
            })?;
            pass.indexed += indexed;
        }
        if last.is_some() {
            pass.after = last;
        }
        Ok(!ended)
    }
}
