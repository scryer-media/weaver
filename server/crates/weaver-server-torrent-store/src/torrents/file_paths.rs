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
//
// A torrent whose metainfo or names do not read has one row, for the folder
// its files are in as its own row in `torrents` says: it may list any file
// under that folder, and none elsewhere.
//
// Files about to be deleted are not to be listed anew. A removal marks its
// torrent as going with its files, and reads who else lists them, in that
// order; a transaction that writes where files are asks first whether one
// of them is a marked torrent's (`leaving_tx`). Whichever of the two commits
// first, the other sees it.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Component, Path};
use std::sync::Arc;
use weaver_server_db::persistence::WriteLabel;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRuntime, SqlTx, StoreDatastore, max_rows_for_engine, max_rows_for_tx,
};
use weaver_server_db::persistence::{StateError, TorrentColumn};
use weaver_server_disk::store::Location;

use super::file_index::{
    BACKFILL_BYTES, BACKFILL_PAGE, backfill_place, epoch_seconds, save_place_tx,
};
use super::files::Files;
use super::metainfo;
use super::model::Renamed;
use super::persistence::{RetiringMark, stored};
use super::queries::{TorrentDatabase, count, metainfo_among, names_among};
use super::relocate::place_key;
use super::service::{named_whole, resolved};

// The row of `duplicate_backfill_state` the pass keeps its place in.
pub const BACKFILL_KEY: &str = "torrent-file-paths/v1";

// The page of torrents with files somewhere and no rows, past a torrent.
pub const BACKFILL_PAGE_SQL: &str = "SELECT m.job_id AS job_id, CAST(length(m.metainfo) AS BIGINT) AS bytes \
       FROM torrent_metainfo m JOIN torrents t ON t.job_id = m.job_id \
      WHERE m.job_id > {} AND COALESCE(t.files_dir, t.storage_dir) IS NOT NULL \
        AND NOT EXISTS (SELECT 1 FROM torrent_file_paths p WHERE p.job_id = m.job_id) \
      ORDER BY m.job_id LIMIT {}";

// The rows of one torrent for the file at a path, by the path's digest.
pub const LISTED_AT_SQL: &str =
    "SELECT file_index FROM torrent_file_paths WHERE path_hash = {} AND job_id = {}";

// Whether unpacking placed a file by a name for a torrent.
pub const PLACED_NAME_SQL: &str =
    "SELECT 1 AS found FROM torrent_outputs WHERE job_id = {} AND name = {}";

// What a path is known by: the first 16 bytes of BLAKE3 over it, its parts
// joined by `/` with case and Unicode form folded, so no spelling a disk
// takes for the same file hides one.
pub type PathHash = [u8; 16];

pub fn path_hash(path: &Location) -> PathHash {
    let mut hash = PathHash::default();
    hash.copy_from_slice(&blake3::hash(place_key(path).as_bytes()).as_bytes()[..16]);
    hash
}

// The name, its parts joined by `/`, that `requested` gives a file under
// `root`: a path from there, or an absolute one under `root` as it is given
// or as the filesystem spells it. None for one that is not under it, or
// that goes up on its way. Reads the filesystem: run off the runtime.
pub fn name_under(root: &Location, requested: &str) -> Option<String> {
    let whole = Location::from_text(requested);
    let under = if named_whole(&whole) {
        whole
            .strip_prefix(root)
            .or_else(|| whole.strip_prefix(&resolved(root)))?
    } else {
        Cow::Borrowed(Path::new(requested))
    };
    let mut name = String::new();
    for part in under.components() {
        match part {
            Component::CurDir => {}
            Component::Normal(part) => {
                if !name.is_empty() {
                    name.push('/');
                }
                name.push_str(part.to_str()?);
            }
            Component::Prefix(_) | Component::RootDir | Component::ParentDir => return None,
        }
    }
    (!name.is_empty()).then_some(name)
}

// What a torrent's rows say of a name under the folder its files are in.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NamedFile {
    // Its own files that may be at that name, by their index in the
    // metainfo's listing: a digest folds case, so each is still to be
    // compared by its name.
    pub files: Vec<u32>,
    // Whether its unpacking placed one there.
    pub placed: bool,
}

// Why a stored torrent's files do not read.
#[derive(Debug, thiserror::Error)]
pub enum FilesUnread {
    #[error("it has no metainfo")]
    NoMetainfo,
    #[error("it has no folder")]
    NoFolder,
    #[error("{0}")]
    Unopened(#[from] super::sealed::Unopened),
    #[error("{0}")]
    Metainfo(#[from] metainfo::MetainfoFault),
    // A name of one is no path under its folder.
    #[error("{0}")]
    Names(#[from] std::io::Error),
}

// Where each of a torrent's files is, by its index in the metainfo's
// listing: `base` as the filesystem spells it, then the file's name now.
// Padding has none. Or why the metainfo or a name does not read. Reads the
// filesystem: run off the runtime.
pub fn file_paths(
    metainfo: &[u8],
    renamed: &Renamed,
    base: &Location,
) -> Result<Vec<(u32, Location)>, FilesUnread> {
    let parsed = metainfo::parse(metainfo)?;
    let base = resolved(base);
    let files = Files::new(&parsed.layout, renamed, base.clone())?;
    Ok((0u32..)
        .zip(files.names().iter())
        .filter_map(|(file, name)| Some((file, base.join(name.as_ref()?))))
        .collect())
}

// What a row stands for, kept in `file_index`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PathOf {
    // A file of the torrent, by its index in the metainfo's listing.
    File(u32),
    // A file unpacking placed for a torrent that goes with its files, by
    // its place among them: no one else is to list it either.
    Unpacked(u32),
    // The folder of a torrent whose own files do not read.
    Folder,
}

impl PathOf {
    const FOLDER: i64 = -1;
    const UNPACKED: i64 = 1 << 32;

    pub fn index(self) -> i64 {
        match self {
            Self::File(file) => i64::from(file),
            Self::Unpacked(place) => Self::UNPACKED + i64::from(place),
            Self::Folder => Self::FOLDER,
        }
    }

    // None for an index no build writes.
    pub fn of_index(index: i64) -> Option<Self> {
        if index == Self::FOLDER {
            return Some(Self::Folder);
        }
        if let Ok(file) = u32::try_from(index) {
            return Some(Self::File(file));
        }
        u32::try_from(index.checked_sub(Self::UNPACKED)?)
            .ok()
            .map(Self::Unpacked)
    }
}

// The rows of one torrent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PathRows(Vec<(PathOf, PathHash)>);

impl PathRows {
    pub fn of(metainfo: &[u8], renamed: &Renamed, base: &Location) -> Result<Self, FilesUnread> {
        Ok(Self(
            file_paths(metainfo, renamed, base)?
                .into_iter()
                .map(|(file, path)| (PathOf::File(file), path_hash(&path)))
                .collect(),
        ))
    }

    // The rows of a torrent stored: its folder's for one that does not read.
    pub fn of_stored(job_id: JobId, metainfo: &[u8], renamed: &Renamed, base: &Location) -> Self {
        Self::of(metainfo, renamed, base).unwrap_or_else(|error| {
            tracing::warn!(job_id = job_id.0, %error, "a torrent's files do not read, so it is taken to list every file in its folder");
            Self::folder(base)
        })
    }

    fn is_folder(&self) -> bool {
        matches!(self.0.as_slice(), [(PathOf::Folder, _)])
    }

    fn folder(base: &Location) -> Self {
        Self(vec![(PathOf::Folder, path_hash(&resolved(base)))])
    }

    // Those of the files `names` names.
    pub(super) fn only(&self, names: &[(u32, Option<String>)]) -> Self {
        let named: BTreeSet<u32> = names.iter().map(|(file, _)| *file).collect();
        Self(
            self.0
                .iter()
                .filter(|(of, _)| match of {
                    PathOf::File(file) => named.contains(file),
                    PathOf::Unpacked(_) | PathOf::Folder => false,
                })
                .copied()
                .collect(),
        )
    }

    pub(super) fn unpacked(base: &Location, outputs: &[String]) -> Self {
        Self(
            (0u32..)
                .zip(outputs)
                .map(|(place, output)| (PathOf::Unpacked(place), path_hash(&base.join(output))))
                .collect(),
        )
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
                    SqlArg::I64(file.index()),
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

// What came of a write that says where a torrent's files are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum PathsWritten {
    Written,
    // The torrent has no row, and nothing was written.
    NoTorrent,
    // A file would be one that this other torrent, going with its files, is
    // about to delete: nothing was written.
    Leaving(JobId),
}

// Taken before anything else by every transaction that writes where a
// torrent's files are and by the one that marks torrents as going with
// theirs, so of any two one sees all the other wrote. The writer gate does
// it on SQLite.
pub async fn hold_paths_tx(tx: &mut SqlTx<'_>) -> Result<(), StateError> {
    match tx {
        SqlTx::Sqlite(_) => Ok(()),
        SqlTx::Postgres(_) => tx
            .fetch_all(
                "SELECT pg_advisory_xact_lock({})",
                &[SqlArg::I64(PATHS_LOCK)],
            )
            .await
            .map(drop),
    }
}

const PATHS_LOCK: i64 = 0x7765_6176_7061_7468;

// A torrent other than `id` that is going with its files and has one where
// `rows` puts one: those files are being deleted, or are about to be.
// Before the row of a file is written, in the same transaction, after
// `hold_paths_tx`.
pub async fn leaving_tx(
    tx: &mut SqlTx<'_>,
    id: i64,
    rows: &PathRows,
) -> Result<Option<JobId>, StateError> {
    let mark = || SqlArg::Text(RetiringMark::Deleted.as_str().to_owned());
    // Most of the time none is, and no path is asked about.
    let any = tx
        .fetch_optional(
            "SELECT job_id FROM torrents \
              WHERE retiring IS NOT NULL AND retiring = {} AND job_id <> {} LIMIT 1",
            &[mark(), SqlArg::I64(id)],
        )
        .await?;
    if any.is_none() {
        return Ok(None);
    }
    let chunk = max_rows_for_tx(tx, 1).saturating_sub(2).max(1);
    for chunk in rows.0.chunks(chunk) {
        let among = vec!["{}"; chunk.len()].join(", ");
        let args: Vec<_> = chunk
            .iter()
            .map(|(_, hash)| SqlArg::Bytes(hash.to_vec()))
            .chain([SqlArg::I64(id), mark()])
            .collect();
        let hit = tx
            .fetch_optional(
                &format!(
                    "SELECT p.job_id AS job_id \
                       FROM torrent_file_paths p JOIN torrents t ON t.job_id = p.job_id \
                      WHERE p.path_hash IN ({among}) AND p.job_id <> {{}} AND t.retiring = {{}} \
                      LIMIT 1"
                ),
                &args,
            )
            .await?;
        if let Some(row) = hit {
            return Ok(Some(JobId(count(&row, TorrentColumn::JobId)?)));
        }
    }
    Ok(None)
}

// The rows of what unpacking placed for torrents going with their files, by
// job.
pub(super) type UnpackedRows = Vec<(i64, PathRows)>;

pub(super) trait UnpackedPathRows {
    // Those of `ids` that unpacked anything. Reads the filesystem: for a
    // thread that may block.
    fn unpacked_rows(&self, ids: &[i64]) -> Result<UnpackedRows, StateError>;
}

impl<T: TorrentDatabase> UnpackedPathRows for T {
    fn unpacked_rows(&self, ids: &[i64]) -> Result<UnpackedRows, StateError> {
        let datastore = self.borrow().datastore();
        let ids = ids.to_vec();
        let placed = self.borrow().run_sql_blocking_read(async move {
            let mut placed: BTreeMap<i64, (String, Vec<String>)> = BTreeMap::new();
            for ids in ids.chunks(max_rows_for_engine(datastore.engine(), 1)) {
                let among = vec!["{}"; ids.len()].join(", ");
                let args: Vec<_> = ids.iter().copied().map(SqlArg::I64).collect();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT o.job_id AS job_id, o.name AS name, \
                                COALESCE(t.files_dir, t.storage_dir) AS base \
                           FROM torrent_outputs o JOIN torrents t ON t.job_id = o.job_id \
                          WHERE o.job_id IN ({among}) ORDER BY o.job_id, o.place"
                    ),
                    &args,
                )
                .await?;
                for row in &rows {
                    if let Some(base) = row.opt_text("base")? {
                        placed
                            .entry(row.i64("job_id")?)
                            .or_insert_with(|| (base, Vec::new()))
                            .1
                            .push(row.text("name")?);
                    }
                }
            }
            Ok::<_, StateError>(placed)
        })?;
        Ok(placed
            .into_iter()
            .map(|(id, (base, outputs))| {
                (
                    id,
                    PathRows::unpacked(&resolved(&Location::from_text(&base)), &outputs),
                )
            })
            .collect())
    }
}

// Those rows written, in place of any an earlier mark wrote, for the
// torrents still stored.
pub(super) async fn add_unpacked_tx(
    tx: &mut SqlTx<'_>,
    rows: &UnpackedRows,
) -> Result<(), StateError> {
    for chunk in rows.chunks(max_rows_for_tx(tx, 2)) {
        let ids: Vec<i64> = chunk.iter().map(|(id, _)| *id).collect();
        let there = held_tx(tx, &ids).await?;
        let among = vec!["{}"; ids.len()].join(", ");
        let args: Vec<_> = ids
            .iter()
            .copied()
            .chain([PathOf::Unpacked(0).index()])
            .map(SqlArg::I64)
            .collect();
        tx.execute(
            &format!(
                "DELETE FROM torrent_file_paths \
                  WHERE job_id IN ({among}) AND file_index >= {{}}"
            ),
            &args,
        )
        .await?;
        let rows: Vec<_> = chunk
            .iter()
            .filter(|(id, _)| there.contains(id))
            .map(|(id, rows)| (*id, rows))
            .collect();
        insert_tx(tx, &rows).await?;
    }
    Ok(())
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
    pub fn base(&self) -> Option<Location> {
        self.files_dir
            .as_deref()
            .or(self.storage_dir.as_deref())
            .map(Location::from_text)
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
            JobId(count(row, TorrentColumn::JobId)?),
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
    /// Those whose metainfo or names do not read, indexed by their folder.
    pub unreadable: u64,
}

trait StoredPathRows {
    // The rows of torrent `job_id`, its metainfo as sealed: its folder's
    // when that does not open or read.
    fn rows_stored(
        &self,
        job_id: JobId,
        sealed: Vec<u8>,
        renamed: &Renamed,
        base: &Location,
    ) -> PathRows;
}

impl<T: TorrentDatabase> StoredPathRows for T {
    fn rows_stored(
        &self,
        job_id: JobId,
        sealed: Vec<u8>,
        renamed: &Renamed,
        base: &Location,
    ) -> PathRows {
        match super::sealed::open_metainfo(self.borrow().encryption_key(), sealed) {
            Ok(metainfo) => PathRows::of_stored(job_id, &metainfo, renamed, base),
            Err(error) => {
                tracing::warn!(job_id = job_id.0, %error, "a torrent's metainfo does not open, so it is taken to list every file in its folder");
                PathRows::folder(base)
            }
        }
    }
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

    /// What the rows of `job_id` have at `name` under `root`, the folder
    /// its files are in: one read by each table's index. For a thread that
    /// may block.
    fn torrent_file_named(
        &self,
        job_id: JobId,
        root: &Location,
        name: &str,
    ) -> Result<NamedFile, StateError>;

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
        Ok(self.rows_stored(job_id, sealed, &layout.renamed, &base))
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

    fn torrent_file_named(
        &self,
        job_id: JobId,
        root: &Location,
        name: &str,
    ) -> Result<NamedFile, StateError> {
        let id = stored(job_id.0)?;
        let hash = path_hash(&resolved(root).join(name));
        let name = name.to_owned();
        let datastore = self.borrow().datastore();
        self.borrow().run_sql_blocking_read(async move {
            let rows = SqlRuntime::fetch_all(
                datastore.read_exec(),
                LISTED_AT_SQL,
                &[SqlArg::Bytes(hash.to_vec()), SqlArg::I64(id)],
            )
            .await?;
            let mut files = Vec::with_capacity(rows.len());
            for row in &rows {
                if let Some(PathOf::File(file)) = PathOf::of_index(row.i64("file_index")?) {
                    files.push(file);
                }
            }
            let placed = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                PLACED_NAME_SQL,
                &[SqlArg::I64(id), SqlArg::Text(name)],
            )
            .await?
            .is_some();
            Ok(NamedFile { files, placed })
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
                bytes = bytes.saturating_add(count(row, TorrentColumn::Bytes)?);
                if !ids.is_empty() && bytes > BACKFILL_BYTES {
                    break;
                }
                ids.push(row.i64("job_id")?);
            }
            let layouts = stored_layouts(&datastore, &ids).await?;
            Ok((ids, layouts))
        })?;
        let last = ids.last().copied();
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let job_id = JobId(id as u64);
            // Removed since the page was read, when it is not there.
            let read = layouts.remove(&job_id).and_then(|mut layout| {
                let sealed = layout.metainfo.take()?;
                Some(self.rows_stored(job_id, sealed, &layout.renamed, &layout.base()?))
            });
            if let Some(read) = read {
                pass.unreadable += u64::from(read.is_folder());
                rows.push((id, read));
            }
        }
        let ended = last.is_none();
        let place = last.or(after);
        let rows = Arc::new(rows);
        let datastore = self.borrow().datastore();
        let now = epoch_seconds();
        pass.indexed += self.borrow().run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::IndexStoredTorrentPaths, |tx| {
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
                    save_place_tx(tx, BACKFILL_KEY, place, ended, now).await?;
                    Ok(rows.len() as u64)
                })
            })
            .await
        })?;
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
            .map(|row| Ok((row.i64("file_index")?, row.bytes("path_hash")?)))
            .collect::<Result<Vec<_>, StateError>>()
        })?;
        let live = self.path_rows_after(job_id, PathChange::Nothing)?;
        Ok(rows
            == live
                .0
                .iter()
                .map(|(file, hash)| (file.index(), hash.to_vec()))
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
