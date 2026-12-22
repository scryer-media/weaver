// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which torrents list the file at a path. A torrent's names are in its
// sealed metainfo, so SQL cannot read them: each file but padding has a row
// with a digest of its absolute path. The rows are written whole in every
// transaction that stores where a torrent's files are or what they are
// named, so they always equal its layout, and go with the torrent's row.
//
// Torrents stored before there were rows get theirs from one pass after
// start-up (`file_paths_backfill`), kept as the file index's pass is, under
// `BACKFILL_KEY`. While the pass is not over, a stored torrent without rows
// may list any file (`super::shared`).

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRuntime, SqlTx, StoreDatastore, max_rows_for_tx,
};

use super::file_index::{
    BACKFILL_BYTES, BACKFILL_PAGE, backfill_place, epoch_seconds, save_place_tx,
};
use super::files::Files;
use super::metainfo;
use super::model::Renamed;
use super::persistence::stored;
use super::queries::{TorrentDatabase, count, metainfo_among, names_among};
use super::relocate::key_of;
use super::service::resolved;

// The row of `duplicate_backfill_state` the pass keeps its place in.
pub const BACKFILL_KEY: &str = "torrent-file-paths/v1";

// The page of torrents with files somewhere and no rows, past a torrent.
pub const BACKFILL_PAGE_SQL: &str = "SELECT m.job_id AS job_id, CAST(length(m.metainfo) AS BIGINT) AS bytes \
       FROM torrent_metainfo m JOIN torrents t ON t.job_id = m.job_id \
      WHERE m.job_id > {} AND COALESCE(t.files_dir, t.storage_dir) IS NOT NULL \
        AND NOT EXISTS (SELECT 1 FROM torrent_file_paths p WHERE p.job_id = m.job_id) \
      ORDER BY m.job_id LIMIT {}";

// What a path is known by: the first 16 bytes of BLAKE3 over it, its parts
// joined by `/` with case and Unicode form folded, so no spelling a disk
// takes for the same file hides one.
pub type PathHash = [u8; 16];

pub fn path_hash(path: &Path) -> PathHash {
    let mut hash = PathHash::default();
    hash.copy_from_slice(&blake3::hash(key_of(path).as_bytes()).as_bytes()[..16]);
    hash
}

// Where each of a torrent's files is, by its index in the metainfo's
// listing: `base` as the filesystem spells it, then the file's name now.
// Padding has none. Or why the metainfo or a name does not read. Reads the
// filesystem: run off the runtime.
pub fn file_paths(
    metainfo: &[u8],
    renamed: &Renamed,
    base: &Path,
) -> Result<Vec<(u32, PathBuf)>, String> {
    let parsed = metainfo::parse(metainfo)?;
    let base = resolved(base);
    let files =
        Files::new(&parsed.layout, renamed, base.clone()).map_err(|error| error.to_string())?;
    Ok((0u32..)
        .zip(files.names().iter())
        .filter_map(|(file, name)| Some((file, base.join(name.as_ref()?))))
        .collect())
}

// The rows of one torrent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PathRows(Vec<(u32, PathHash)>);

impl PathRows {
    pub fn of(metainfo: &[u8], renamed: &Renamed, base: &Path) -> Result<Self, String> {
        Ok(Self(
            file_paths(metainfo, renamed, base)?
                .into_iter()
                .map(|(file, path)| (file, path_hash(&path)))
                .collect(),
        ))
    }

    // The rows of a torrent being stored: none for one that does not read,
    // which has no file on disk.
    pub fn of_stored(job_id: JobId, metainfo: &[u8], renamed: &Renamed, base: &Path) -> Self {
        Self::of(metainfo, renamed, base).unwrap_or_else(|error| {
            tracing::warn!(job_id = job_id.0, %error, "a torrent's files do not read, so their paths are not indexed");
            Self::default()
        })
    }
}

// The rows of each torrent `files` names, written in `tx`, a bind-sized
// chunk per statement.
pub async fn insert_tx(tx: &mut SqlTx<'_>, files: &[(i64, &PathRows)]) -> Result<(), StateError> {
    let rows: Vec<_> = files
        .iter()
        .flat_map(|(id, rows)| rows.0.iter().map(move |row| (*id, row)))
        .collect();
    for chunk in rows.chunks(max_rows_for_tx(tx, 3)) {
        let values = vec!["({}, {}, {})"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .flat_map(|(id, (file, hash))| {
                [
                    SqlArg::I64(*id),
                    SqlArg::I64(i64::from(*file)),
                    SqlArg::Bytes(hash.to_vec()),
                ]
            })
            .collect();
        tx.execute(
            &format!(
                "INSERT INTO torrent_file_paths (job_id, file_index, path_hash) VALUES {values}"
            ),
            &args,
        )
        .await?;
    }
    Ok(())
}

// Torrent `id`'s rows made `rows`, in the transaction that writes what they
// follow from.
pub async fn replace_tx(tx: &mut SqlTx<'_>, id: i64, rows: &PathRows) -> Result<(), StateError> {
    tx.execute(
        "DELETE FROM torrent_file_paths WHERE job_id = {}",
        &[SqlArg::I64(id)],
    )
    .await?;
    insert_tx(tx, &[(id, rows)]).await
}

// What a stored torrent's files are read from.
#[derive(Debug, Default)]
pub(super) struct StoredLayout {
    pub storage_dir: Option<String>,
    pub files_dir: Option<String>,
    pub renamed: Renamed,
    // Sealed as kept; none for a magnet without one.
    pub metainfo: Option<Vec<u8>>,
}

impl StoredLayout {
    // The folder its files are under.
    pub fn base(&self) -> Option<&Path> {
        self.files_dir
            .as_deref()
            .or(self.storage_dir.as_deref())
            .map(Path::new)
    }
}

// The layouts of the torrents `ids` names, no more of them than one
// statement binds: three reads, each by its table's key.
pub(super) async fn stored_layouts(
    datastore: &StoreDatastore,
    ids: &[i64],
) -> Result<HashMap<JobId, StoredLayout>, StateError> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let among = vec!["{}"; ids.len()].join(", ");
    let args: Vec<_> = ids.iter().copied().map(SqlArg::I64).collect();
    let rows = SqlRuntime::fetch_all(
        datastore.read_exec(),
        &format!("SELECT job_id, storage_dir, files_dir FROM torrents WHERE job_id IN ({among})"),
        &args,
    )
    .await?;
    let mut layouts = HashMap::with_capacity(rows.len());
    for row in &rows {
        layouts.insert(
            JobId(count(row, "job_id")?),
            StoredLayout {
                storage_dir: row.opt_text("storage_dir")?,
                files_dir: row.opt_text("files_dir")?,
                ..StoredLayout::default()
            },
        );
    }
    for (job_id, file, name) in names_among(datastore, &among, &args).await? {
        if let Some(layout) = layouts.get_mut(&job_id) {
            layout.renamed.insert(file, name);
        }
    }
    for (job_id, metainfo) in metainfo_among(datastore, &among, &args).await? {
        if let Some(layout) = layouts.get_mut(&job_id) {
            layout.metainfo = Some(metainfo);
        }
    }
    Ok(layouts)
}

// One run of the pass over torrents stored before the rows.
#[derive(Clone, Debug)]
pub struct FilePathsBackfill {
    // The last torrent this run looked at.
    after: Option<i64>,
    /// The torrents it indexed.
    pub indexed: u64,
    /// Those whose metainfo or names do not read. The place kept stays
    /// before the first of them and the pass does not end, so none is taken
    /// for a torrent that lists nothing, and each start tries them again.
    pub unreadable: u64,
}

pub trait TorrentFilePathsQueries {
    /// The rows torrent `job_id` would have by its stored layout, changed by
    /// `change` first: what a write of where its files are, or what they are
    /// named, stores with it. None for a torrent with no metainfo. For a
    /// thread that may block.
    fn path_rows_after(
        &self,
        job_id: JobId,
        change: PathChange<'_>,
    ) -> Result<PathRows, StateError>;

    /// The pass over torrents stored before the rows, from where it was
    /// left; none once it has ended. One read by key.
    fn file_paths_backfill(&self) -> Result<Option<FilePathsBackfill>, StateError>;

    /// The next batch of `pass`. False when nothing is left of it. For a
    /// thread that may block: it opens and reads the batch's metainfo.
    fn index_stored_paths(&self, pass: &mut FilePathsBackfill) -> Result<bool, StateError>;

    /// Whether the stored rows of `job_id` equal its layout.
    #[cfg(any(test, feature = "test-support"))]
    fn path_rows_hold(&self, job_id: JobId) -> Result<bool, StateError>;
}

// What a write changes of where a torrent's files are.
#[derive(Clone, Copy, Debug)]
pub enum PathChange<'a> {
    Nothing,
    StorageDir(&'a str),
    FilesDir(Option<&'a str>),
    // Each file's name from now on; none for its metainfo's.
    Names(&'a [(u32, Option<String>)]),
}

impl<T: TorrentDatabase> TorrentFilePathsQueries for T {
    fn path_rows_after(
        &self,
        job_id: JobId,
        change: PathChange<'_>,
    ) -> Result<PathRows, StateError> {
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        let layout = self
            .borrow()
            .run_sql_blocking_read(async move { stored_layouts(&datastore, &[id]).await })?
            .remove(&job_id);
        let Some(mut layout) = layout else {
            return Ok(PathRows::default());
        };
        match change {
            PathChange::Nothing => {}
            PathChange::StorageDir(dir) => layout.storage_dir = Some(dir.to_owned()),
            PathChange::FilesDir(dir) => layout.files_dir = dir.map(str::to_owned),
            PathChange::Names(names) => {
                for (file, name) in names {
                    match name {
                        Some(name) => layout.renamed.insert(*file, name.clone()),
                        None => layout.renamed.remove(file),
                    };
                }
            }
        }
        let Some(sealed) = layout.metainfo.take() else {
            return Ok(PathRows::default());
        };
        let Some(base) = layout.base() else {
            return Ok(PathRows::default());
        };
        let metainfo = super::sealed::open_metainfo(self.borrow().encryption_key(), sealed)
            .map_err(|error| StateError::Database(error.to_string()))?;
        PathRows::of(&metainfo, &layout.renamed, base).map_err(StateError::Database)
    }

    fn file_paths_backfill(&self) -> Result<Option<FilePathsBackfill>, StateError> {
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            Ok(backfill_place(&datastore, BACKFILL_KEY)
                .await?
                .map(|after| FilePathsBackfill {
                    after,
                    indexed: 0,
                    unreadable: 0,
                }))
        })
    }

    fn index_stored_paths(&self, pass: &mut FilePathsBackfill) -> Result<bool, StateError> {
        let datastore = self.borrow().datastore();
        let after = pass.after;
        let (ids, mut layouts) = self.borrow().run_sql_blocking_read(async move {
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
            let layouts = stored_layouts(&datastore, &ids).await?;
            Ok((ids, layouts))
        })?;
        let last = ids.last().copied();
        let key = self.borrow().encryption_key();
        let mut rows = Vec::with_capacity(ids.len());
        // The last torrent before the first that does not read.
        let mut kept = after;
        for id in ids {
            let job_id = JobId(id as u64);
            let read = layouts.remove(&job_id).and_then(|mut layout| {
                let sealed = layout.metainfo.take()?;
                let base = layout.base()?;
                Some(
                    super::sealed::open_metainfo(key, sealed)
                        .map_err(|error| error.to_string())
                        .and_then(|metainfo| PathRows::of(&metainfo, &layout.renamed, base)),
                )
            });
            match read {
                Some(Ok(read)) => rows.push((id, read)),
                Some(Err(error)) => {
                    tracing::warn!(job_id = job_id.0, %error, "a stored torrent's files do not read, so their paths are not indexed; until it is removed no torrent's files are deleted, and moves copy");
                    pass.unreadable += 1;
                }
                // Removed since the page was read.
                None => {}
            }
            if pass.unreadable == 0 {
                kept = Some(id);
            }
        }
        let ended = last.is_none();
        // Nothing to write: no row, and no place further on.
        let place = if pass.unreadable == 0 {
            Some(last.or(after))
        } else {
            (kept != after).then_some(kept)
        };
        if !rows.is_empty() || place.is_some() {
            let rows = Arc::new(rows);
            let datastore = self.borrow().datastore();
            let now = epoch_seconds();
            pass.indexed += self.borrow().run_sql_blocking(async move {
                SqlRuntime::run_in_transaction(&datastore, "index_stored_torrent_paths", |tx| {
                    let rows = Arc::clone(&rows);
                    Box::pin(async move {
                        let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
                        // A move or a rename since the layout was read wrote
                        // the rows itself, and those are the ones that hold;
                        // one after this waits for the torrent's row.
                        let there = held_tx(tx, &ids).await?;
                        let written = with_rows_tx(tx, &ids).await?;
                        let rows: Vec<_> = rows
                            .iter()
                            .filter(|(id, _)| there.contains(id) && !written.contains(id))
                            .map(|(id, rows)| (*id, rows))
                            .collect();
                        insert_tx(tx, &rows).await?;
                        if let Some(place) = place {
                            save_place_tx(tx, BACKFILL_KEY, place, ended, now).await?;
                        }
                        Ok(rows.len() as u64)
                    })
                })
                .await
            })?;
        }
        if last.is_some() {
            pass.after = last;
        }
        Ok(!ended)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn path_rows_hold(&self, job_id: JobId) -> Result<bool, StateError> {
        let id = stored(job_id.0)?;
        let datastore = self.borrow().datastore();
        let rows = self.borrow().run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT file_index, path_hash FROM torrent_file_paths \
                  WHERE job_id = {} ORDER BY file_index",
                &[SqlArg::I64(id)],
            )
            .await?
            .iter()
            .map(|row| Ok((count(row, "file_index")?, row.bytes("path_hash")?)))
            .collect::<Result<Vec<_>, StateError>>()
        })?;
        let live = self.path_rows_after(job_id, PathChange::Nothing)?;
        Ok(rows
            == live
                .0
                .iter()
                .map(|(file, hash)| (u64::from(*file), hash.to_vec()))
                .collect::<Vec<_>>())
    }
}

// Those of `ids` still stored, no write of any but this one's to the end of
// `tx`.
async fn held_tx(tx: &mut SqlTx<'_>, ids: &[i64]) -> Result<BTreeSet<i64>, StateError> {
    if ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    let hold = match tx {
        SqlTx::Sqlite(_) => "",
        SqlTx::Postgres(_) => " FOR NO KEY UPDATE",
    };
    let among = vec!["{}"; ids.len()].join(", ");
    let args: Vec<_> = ids.iter().copied().map(SqlArg::I64).collect();
    tx.fetch_all(
        &format!("SELECT job_id FROM torrents WHERE job_id IN ({among}) ORDER BY job_id{hold}"),
        &args,
    )
    .await?
    .iter()
    .map(|row| row.i64("job_id"))
    .collect()
}

// Those of `ids` that have rows.
async fn with_rows_tx(tx: &mut SqlTx<'_>, ids: &[i64]) -> Result<BTreeSet<i64>, StateError> {
    if ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    let among = vec!["{}"; ids.len()].join(", ");
    let args: Vec<_> = ids.iter().copied().map(SqlArg::I64).collect();
    tx.fetch_all(
        &format!("SELECT DISTINCT job_id FROM torrent_file_paths WHERE job_id IN ({among})"),
        &args,
    )
    .await?
    .iter()
    .map(|row| row.i64("job_id"))
    .collect()
}
