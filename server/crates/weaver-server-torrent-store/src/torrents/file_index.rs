// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which torrents hold a file of a length, and which hold one of a v2 root
// and length. A metainfo is stored sealed, so SQL cannot read what files it
// lists: each file's length, and its root when it has one, is a row beside
// it, written in the transaction that stores the metainfo and gone with the
// torrent's row. Padding and empty files have no row. The sum of the lengths
// is on the torrent's own row, written with them: what finds a torrent of a
// size before any of the other's files is known. So is what its name is
// compared by, for the name of a torrent of one file may end as the file's.
//
// Torrents stored before there were rows get theirs from one pass after
// start-up (`file_index_backfill`), a small batch at a time. How far it got
// is kept in `duplicate_backfill_state` under `BACKFILL_KEY`, written in the
// transaction that writes the batch's rows, so a pass cut short goes on from
// its last batch and one that ended is never made again.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use weaver_server_db::persistence::WriteLabel;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRow, SqlRuntime, SqlTx, StoreDatastore, max_rows_for_tx,
};
use weaver_server_db::persistence::{StateError, TorrentColumn};
use weaver_server_settings::settings::model::{CrossSeedMatch, TorrentConfig};
use weaver_torrent::torrent_from_bytes;

use super::exclusions::torrent_not_excluded;
use super::persistence::{stored, update_column_tx};
use super::queries::{TorrentDatabase, corrupt, count, metainfo_among};

// The files a lookup returns when its caller names no limit, and the most
// it returns whatever the caller names.
pub const DEFAULT_FILE_PAGE: usize = 50;
pub const MAX_FILE_PAGE: usize = 500;

// The row of `duplicate_backfill_state` the pass keeps its place in.
pub const BACKFILL_KEY: &str = "torrent-file-index/v2";
// The torrents one batch of the pass looks at, and the stored metainfo it
// reads of them: a batch takes one torrent however large, and more only
// while they fit.
pub(super) const BACKFILL_PAGE: i64 = 64;
pub(super) const BACKFILL_BYTES: u64 = 16 << 20;

// The page of torrents with a metainfo and no total, past a torrent: one with
// a total has its rows, written with it. The size is read from the value's
// length alone.
pub const BACKFILL_PAGE_SQL: &str = "SELECT m.job_id AS job_id, CAST(length(m.metainfo) AS BIGINT) AS bytes \
       FROM torrent_metainfo m JOIN torrents t ON t.job_id = m.job_id \
      WHERE m.job_id > {} AND t.total_length IS NULL \
      ORDER BY m.job_id LIMIT {}";

/// Whose files a lookup is of. A page is of such files alone, and neither
/// is of a torrent on its way out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilesOf {
    /// Torrents whose download ended.
    Ended,
    /// Those whose download did not.
    Unfinished,
}

macro_rules! by_length {
    ($ended:literal) => {
        concat!(
            "SELECT job_id, file_index FROM torrent_file_lengths f \
              WHERE length = {} AND (job_id, file_index) > ({}, {}) \
                AND EXISTS (SELECT 1 FROM torrents t WHERE t.job_id = f.job_id \
                               AND t.completed_at_ms ",
            $ended,
            " AND t.retiring IS NULL",
            torrent_not_excluded!("t"),
            ") \
              ORDER BY job_id, file_index LIMIT {}"
        )
    };
}

macro_rules! by_root {
    ($ended:literal) => {
        concat!(
            "SELECT job_id, file_index FROM torrent_file_roots f \
              WHERE root = {} AND length = {} AND (job_id, file_index) > ({}, {}) \
                AND EXISTS (SELECT 1 FROM torrents t WHERE t.job_id = f.job_id \
                               AND t.completed_at_ms ",
            $ended,
            " AND t.retiring IS NULL",
            torrent_not_excluded!("t"),
            ") \
              ORDER BY job_id, file_index LIMIT {}"
        )
    };
}

impl FilesOf {
    // The lookups, each a page in key order past a place.
    pub const fn by_length_sql(self) -> &'static str {
        match self {
            Self::Ended => by_length!("IS NOT NULL"),
            Self::Unfinished => by_length!("IS NULL"),
        }
    }

    pub const fn by_root_sql(self) -> &'static str {
        match self {
            Self::Ended => by_root!("IS NOT NULL"),
            Self::Unfinished => by_root!("IS NULL"),
        }
    }
}

// Whether a torrent whose download ended is of a total within a range, and
// not on its way out or left out. One whose total is not known is of none.
pub const OF_TOTAL_SQL: &str = concat!(
    "SELECT job_id FROM torrents \
      WHERE total_length BETWEEN {} AND {} \
        AND completed_at_ms IS NOT NULL AND retiring IS NULL",
    torrent_not_excluded!("torrents"),
    " LIMIT 1"
);

/// How far apart, in hundredths of the greater, a torrent's total and the size
/// that is said of one may be.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SizeLeeway(u8);

impl SizeLeeway {
    /// As a size is said, rounded.
    pub const ROUNDED: Self = Self(2);

    /// What a torrent may lack of the one it is matched to, and no less than
    /// a size said is rounded by: one that lacks as much as a partial match
    /// allows is still of about the size.
    pub fn of(settings: &TorrentConfig) -> Self {
        match settings.cross_seed_match {
            CrossSeedMatch::Strict | CrossSeedMatch::Flexible => Self::ROUNDED,
            CrossSeedMatch::Partial => Self(
                settings
                    .cross_seed_partial_max_missing_percent
                    .clamp(Self::ROUNDED.0, TorrentConfig::MOST_PARTIAL_MISSING_PERCENT),
            ),
        }
    }

    pub const fn about(self, bytes: u64) -> SaidSize {
        SaidSize {
            bytes,
            leeway: self,
        }
    }
}

/// A size said of a torrent, and how near to it one here is of about it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SaidSize {
    bytes: u64,
    leeway: SizeLeeway,
}

impl SaidSize {
    /// Whether a torrent of `total` bytes may be the one it is said of, or
    /// lack no more of it than a partial match allows.
    pub fn is_of(self, total: u64) -> bool {
        let (least, most) = self.totals();
        i64::try_from(total).is_ok_and(|total| (least..=most).contains(&total))
    }

    // The totals of about it.
    pub(super) fn totals(self) -> (i64, i64) {
        let bound = |total: u128| i64::try_from(total).unwrap_or(i64::MAX);
        let (size, rest) = (u128::from(self.bytes), 100 - u128::from(self.leeway.0));
        (bound((size * rest).div_ceil(100)), bound(size * 100 / rest))
    }
}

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
    // The bytes of all its files but padding; None when they are not known,
    // or past the database's range.
    total: Option<i64>,
    // The name of the file of a torrent of one, padding not counted: what
    // tells how the torrent's own name ends (`title_key`).
    only: Option<String>,
}

impl FileRows {
    // The rows of `metainfo`, or why it does not read.
    pub fn of(metainfo: &[u8]) -> Result<Self, weaver_torrent::core::Error> {
        let info = torrent_from_bytes(metainfo)?.info.data.validate()?;
        let mut rows = Self::default();
        let mut total = 0u64;
        let mut files = 0usize;
        for (index, file) in (0u32..).zip(info.iter_file_details()) {
            if file.attrs().padding {
                continue;
            }
            files += 1;
            rows.only = match files {
                1 => file.filename.iter_components().last().map(Cow::into_owned),
                _ => None,
            };
            if file.len == 0 {
                continue;
            }
            total = total.saturating_add(file.len);
            // A length past the database's range is past any torrent's.
            let Ok(length) = i64::try_from(file.len) else {
                continue;
            };
            rows.lengths.push((index, length));
            if let Some(root) = file.pieces_root {
                rows.roots.push((index, root.0, length));
            }
        }
        rows.total = i64::try_from(total).ok();
        Ok(rows)
    }

    /// The name of the one file listed, when it is one.
    pub fn only(&self) -> Option<&str> {
        self.only.as_deref()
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

// The rows and the total of each torrent `files` names, written in `tx`, a
// bind-sized chunk per statement. A row there already stays.
pub async fn insert_tx(tx: &mut SqlTx<'_>, files: &[(i64, &FileRows)]) -> Result<(), StateError> {
    let totals: Vec<_> = files
        .iter()
        .filter_map(|(id, rows)| Some((*id, SqlArg::I64(rows.total?))))
        .collect();
    update_column_tx(tx, "total_length", &totals).await?;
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
    if files.total.is_none() {
        update_column_tx(tx, "total_length", &[(id, SqlArg::OptI64(None))]).await?;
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
    /// The files of `length` bytes the torrents of `of` list, past `after`, in
    /// order of torrent and file: at most `limit` of them, or
    /// [`DEFAULT_FILE_PAGE`], and never more than [`MAX_FILE_PAGE`].
    fn torrent_files_of_length(
        &self,
        of: FilesOf,
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError>;

    /// The files of v2 root `root` and `length` bytes, paged as
    /// [`Self::torrent_files_of_length`].
    fn torrent_files_of_root(
        &self,
        of: FilesOf,
        root: [u8; 32],
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError>;

    /// Whether a torrent whose download ended may be the one a feed says is
    /// of `size`, or lack no more of it than a partial match allows. One read
    /// of an index.
    fn holds_torrent_of_about(&self, size: SaidSize) -> Result<bool, StateError>;

    /// The pass over torrents stored before the index, from where it was
    /// left; none once it has ended. One read by key.
    fn file_index_backfill(&self) -> Result<Option<FileIndexBackfill>, StateError>;

    /// Whether the index holds every torrent it is going to: the pass has
    /// ended, or has none left to look at.
    fn file_index_filled(&self) -> Result<bool, StateError>;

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
        job_id: JobId(count(row, TorrentColumn::JobId)?),
        file: u32::try_from(file).map_err(|_| corrupt(TorrentColumn::FileIndex, file))?,
    })
}

pub(super) fn epoch_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

// Where the pass that keeps its place under `key` was left, none for its
// start; none at all once it has ended.
pub(super) async fn backfill_place(
    datastore: &StoreDatastore,
    key: &str,
) -> Result<Option<Option<i64>>, StateError> {
    let row = SqlRuntime::fetch_optional(
        datastore.read_exec(),
        "SELECT cursor_job_id, completed_at FROM duplicate_backfill_state \
          WHERE backfill_key = {}",
        &[SqlArg::Text(key.to_owned())],
    )
    .await?;
    match row {
        None => Ok(Some(None)),
        Some(row) if row.opt_i64("completed_at")?.is_some() => Ok(None),
        Some(row) => row.opt_i64("cursor_job_id").map(Some),
    }
}

// The place of the pass kept under `key`, written in `tx`; `ended` once
// nothing is left.
pub(super) async fn save_place_tx(
    tx: &mut SqlTx<'_>,
    key: &str,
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
            SqlArg::Text(key.to_owned()),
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
async fn still_stored_tx(
    tx: &mut SqlTx<'_>,
    ids: &[i64],
) -> Result<BTreeMap<i64, String>, StateError> {
    if ids.is_empty() {
        return Ok(BTreeMap::new());
    }
    let hold = match tx {
        SqlTx::Sqlite(_) => "",
        SqlTx::Postgres(_) => " FOR KEY SHARE",
    };
    let placeholders = vec!["{}"; ids.len()].join(", ");
    let args: Vec<_> = ids.iter().copied().map(SqlArg::I64).collect();
    tx.fetch_all(
        &format!("SELECT job_id, name FROM torrents WHERE job_id IN ({placeholders}){hold}"),
        &args,
    )
    .await?
    .iter()
    .map(|row| Ok((row.i64("job_id")?, row.text("name")?)))
    .collect()
}

impl<T: TorrentDatabase> TorrentFileIndexQueries for T {
    fn torrent_files_of_length(
        &self,
        of: FilesOf,
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError> {
        let mut args = vec![SqlArg::I64(stored(length)?)];
        args.extend(page_args(after, limit)?);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            files_page(&datastore, of.by_length_sql(), &args).await
        })
    }

    fn torrent_files_of_root(
        &self,
        of: FilesOf,
        root: [u8; 32],
        length: u64,
        after: Option<IndexedFile>,
        limit: Option<usize>,
    ) -> Result<Vec<IndexedFile>, StateError> {
        let mut args = vec![SqlArg::Bytes(root.to_vec()), SqlArg::I64(stored(length)?)];
        args.extend(page_args(after, limit)?);
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            files_page(&datastore, of.by_root_sql(), &args).await
        })
    }

    fn holds_torrent_of_about(&self, size: SaidSize) -> Result<bool, StateError> {
        let (least, most) = size.totals();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                OF_TOTAL_SQL,
                &[SqlArg::I64(least), SqlArg::I64(most)],
            )
            .await
            .map(|held| held.is_some())
        })
    }

    fn file_index_backfill(&self) -> Result<Option<FileIndexBackfill>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            Ok(backfill_place(&datastore, BACKFILL_KEY)
                .await?
                .map(|after| FileIndexBackfill {
                    after,
                    indexed: 0,
                    unreadable: 0,
                    sealed: 0,
                }))
        })
    }

    fn file_index_filled(&self) -> Result<bool, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let Some(after) = backfill_place(&datastore, BACKFILL_KEY).await? else {
                return Ok(true);
            };
            SqlRuntime::fetch_optional(
                datastore.read_exec(),
                BACKFILL_PAGE_SQL,
                &[SqlArg::I64(after.unwrap_or(-1)), SqlArg::I64(1)],
            )
            .await
            .map(|left| left.is_none())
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
                bytes = bytes.saturating_add(count(row, TorrentColumn::Bytes)?);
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
                SqlRuntime::run_in_transaction(
                    &datastore,
                    WriteLabel::IndexStoredTorrentFiles,
                    |tx| {
                        let files = Arc::clone(&files);
                        Box::pin(async move {
                            let ids: Vec<i64> = files.iter().map(|(id, _)| *id).collect();
                            let there = still_stored_tx(tx, &ids).await?;
                            let rows: Vec<_> = files
                                .iter()
                                .filter(|(id, _)| there.contains_key(id))
                                .map(|(id, rows)| (*id, rows))
                                .collect();
                            insert_tx(tx, &rows).await?;
                            let titles: Vec<_> = rows
                                .iter()
                                .map(|(id, rows)| (*id, there[id].as_str(), rows.only()))
                                .collect();
                            super::title_key::write_tx(tx, &titles).await?;
                            if let Some(place) = place {
                                save_place_tx(tx, BACKFILL_KEY, place, ended, now).await?;
                            }
                            Ok(rows.len() as u64)
                        })
                    },
                )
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

#[cfg(test)]
mod tests {
    use super::SizeLeeway;

    #[test]
    fn a_size_is_of_the_totals_within_the_leeway_of_it() {
        for leeway in [2, 10] {
            for total in [1u64, 49, 50, 700, 100_000, 5_000_000_019] {
                for size in
                    (88..=112).flat_map(|part| [total * part / 100, (total * part).div_ceil(100)])
                {
                    let greater = u128::from(size.max(total));
                    let within =
                        u128::from(size.abs_diff(total)) * 100 <= greater * u128::from(leeway);
                    let is_of = SizeLeeway(leeway).about(size).is_of(total);
                    assert_eq!(is_of, within, "{size} of {total}, {leeway}");
                }
            }
            assert_eq!(SizeLeeway(leeway).about(u64::MAX).totals().1, i64::MAX);
        }
    }
}
