// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which of a torrent's files another torrent lists too. Two torrents may be
// at one place on disk, one added where the other's files already are;
// whatever deletes, moves or renames a torrent's files asks here first, so
// nothing done to one takes a file from the other.
//
// A file is known by its path. The path rows (`super::file_paths`) say who
// may list one, and each hit is confirmed against that torrent's own
// layout: the same path, or, where only case or Unicode form tells the two
// paths apart, the same file on disk. Two names of one file, as a hard link
// is, are two files here: removing one leaves the other.
//
// A torrent being removed with its files lists nothing; one being removed
// that keeps them lists them until it is gone, and to the end of the request
// that removes it (`Kept`). History keeps nothing: a file
// only a history entry lists, a removed torrent's or a finished job's, goes.
// A removal asks after what unpacking placed for the others too
// (`Listers::WithPlaced`), a move or a rename after their own files alone.
// Where the answer is not known (`Doubt`) the caller takes every file as
// shared.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::path::PathBuf;

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlEngine, SqlRuntime, StoreDatastore, max_rows_for_engine,
};
use weaver_server_db::persistence::{StateError, TorrentColumn};
use weaver_server_disk::store::{Cause, Disk, Location};
use weaver_server_jobs::jobs::working_dir::{
    OutputDirOwner, mark_weaver_owned_output_dir, output_dir_owner, remove_emptied_output_dir_but,
};

use super::file_index::{IndexedFile, backfill_place};
use super::file_paths::{
    BACKFILL_KEY, FilesUnread, PathHash, PathOf, StoredLayout, path_hash, stored_layouts,
};
use super::files::Files;
use super::history_persistence::HistoryFile;
use super::metainfo;
use super::persistence::stored;
use super::protected::{Protected, Roots};
use super::queries::{TorrentDatabase, count};
use super::relocate::{Shares, place_key};
use super::row_fault::TorrentRowFault;
use super::service::{Deletion, LiveHeld, resolved};

// Who lists a file at one of the paths asked for, other than the torrent
// asked about: a range of the path index for each. The mark in it is
// `RetiringMark::Deleted`'s.
pub const LISTED_SQL: &str = "SELECT p.path_hash AS path_hash, p.job_id AS job_id, p.file_index AS file_index \
       FROM torrent_file_paths p JOIN torrents t ON t.job_id = p.job_id \
      WHERE p.path_hash IN ({among}) AND p.job_id <> {} \
        AND (t.retiring IS NULL OR t.retiring <> 'deleted') \
      LIMIT {}";

// What unpacking placed for the torrents that hold one of the folders asked
// for, or a path in one, and the folder each placed it under. `{path}` is
// the held path, in the order its index has.
pub const PLACED_SQL: &str = "SELECT o.job_id AS job_id, o.name AS name, \
            COALESCE(t.files_dir, t.storage_dir) AS dir \
       FROM torrent_outputs o JOIN torrents t ON t.job_id = o.job_id \
      WHERE o.job_id IN (SELECT h.job_id FROM torrent_held_paths h WHERE {path} IN ({among})) \
        AND (t.retiring IS NULL OR t.retiring <> 'deleted') \
      LIMIT {}";

// A torrent the pass over the path rows has not reached that may list any
// file: the asked one, or one not being removed.
pub const UNINDEXED_SQL: &str = "SELECT m.job_id AS job_id \
       FROM torrent_metainfo m JOIN torrents t ON t.job_id = m.job_id \
      WHERE m.job_id > {} AND COALESCE(t.files_dir, t.storage_dir) IS NOT NULL \
        AND (t.retiring IS NULL OR t.retiring <> 'deleted' OR t.job_id = {}) \
        AND NOT EXISTS (SELECT 1 FROM torrent_file_paths p WHERE p.job_id = m.job_id) \
      ORDER BY m.job_id LIMIT 1";

// The most hits one question reads: past any real number of torrents at one
// place, and little enough to hold.
const HITS_AT_MOST: usize = 500_000;

// How many torrents' layouts are read at once: a metainfo may be large.
const LAYOUTS_AT_ONCE: usize = 16;

/// Why it is not known which files another torrent lists. Every file is
/// then taken as shared.
#[derive(Debug, Clone, thiserror::Error)]
pub enum Doubt {
    /// A stored torrent's paths are not indexed yet, so it may list any.
    #[error("torrent {} is not indexed by its files' paths yet", .0.0)]
    NotIndexed(JobId),
    #[error("the torrents at the same paths could not be read ({0})")]
    LookupFailed(super::fault::Shared<StateError>),
    #[error("more torrents list these paths than are looked at")]
    TooMany,
    /// What was found is of a place none of the paths asked about has.
    #[error("a file was found at none of the paths asked about")]
    Misplaced,
}

impl From<StateError> for Doubt {
    fn from(error: StateError) -> Self {
        Self::LookupFailed(error.into())
    }
}

/// The files another torrent lists too, each by its place in the paths
/// asked about, and who lists it. None there: a torrent may list the file,
/// but its own files do not read, so it could not be confirmed; or the file
/// was placed by another's unpacking (`kept`).
#[derive(Debug, Default)]
pub struct Shared {
    files: BTreeMap<usize, Vec<IndexedFile>>,
    // The torrents a file is kept for whose metainfo does not say it: their
    // unpacking placed it.
    kept: BTreeMap<usize, BTreeSet<JobId>>,
    // The folder each of those that list any has its files in, as the
    // filesystem spells it, for a hand-over.
    folders: HashMap<JobId, Location>,
}

/// The files of one job asked about: `paths`, under `dir`.
#[derive(Clone, Copy, Debug)]
pub struct Asked<'a> {
    pub job_id: JobId,
    pub dir: &'a Location,
    pub paths: &'a [Location],
}

/// Whose lists a question goes by.
#[derive(Clone, Copy, Debug)]
pub enum Listers {
    /// The torrents stored, by their own files.
    Stored,
    /// Those, and by what unpacking placed for them.
    WithPlaced,
}

impl Shared {
    pub fn is_empty(&self) -> bool {
        self.files.is_empty() && self.kept.is_empty()
    }

    pub fn holds(&self, at: usize) -> bool {
        self.files.contains_key(&at) || self.kept.contains_key(&at)
    }

    /// How many of the paths asked about are shared.
    fn count(&self) -> usize {
        let kept = self.kept.keys().filter(|at| !self.files.contains_key(at));
        self.files.len() + kept.count()
    }

    /// Whether a torrent is known to list the file, by its own layout.
    pub fn confirmed(&self, at: usize) -> bool {
        self.files.get(&at).is_some_and(|by| !by.is_empty())
    }

    pub fn files(&self) -> impl Iterator<Item = (usize, &[IndexedFile])> {
        self.files.iter().map(|(at, by)| (*at, by.as_slice()))
    }
}

// Where a torrent that shares a file has its own.
struct Sharer {
    // The folder its files are in, as its row has it and as the filesystem
    // spells it.
    dir: Location,
    base: Location,
    names: std::sync::Arc<Vec<Option<PathBuf>>>,
}

/// Which of torrent `job_id`'s files `files`, by their index in its
/// metainfo's listing, another torrent lists. For a thread that may block.
pub fn shared_files<D: TorrentDatabase>(
    db: &D,
    job_id: JobId,
    layout: &Files,
    files: &[u32],
) -> Result<BTreeMap<u32, Vec<IndexedFile>>, Doubt> {
    let names = layout.names();
    let dir = layout.dir();
    let (asked, paths): (Vec<u32>, Vec<Location>) = files
        .iter()
        .filter_map(|file| {
            let name = names.get(usize::try_from(*file).ok()?)?.as_ref()?;
            Some((*file, dir.join(name)))
        })
        .unzip();
    let shared = shared_paths(db, job_id, &dir, &paths)?;
    shared
        .files
        .into_iter()
        .map(|(at, by)| Ok((*asked.get(at).ok_or(Doubt::Misplaced)?, by)))
        .collect()
}

/// Which of `paths`, files of torrent `job_id` under `dir`, another torrent
/// lists. Reads the filesystem: for a thread that may block.
pub fn shared_paths<D: TorrentDatabase>(
    db: &D,
    job_id: JobId,
    dir: &Location,
    paths: &[Location],
) -> Result<Shared, Doubt> {
    shared_among(db, &[Asked { job_id, dir, paths }], Listers::Stored)
        .map(|mut shared| shared.pop().unwrap_or_default())
}

// One of the paths asked about: its place among the questions, and among
// that one's paths.
type Place = (usize, usize);

/// Which of its paths each of `asks` shares with one of `listers` other than
/// its own job. One lookup by the paths' digests for all of them, then the
/// layouts of the torrents that hit, each read and resolved once. Reads the
/// filesystem: for a thread that may block.
pub fn shared_among<D: TorrentDatabase>(
    db: &D,
    asks: &[Asked<'_>],
    listers: Listers,
) -> Result<Vec<Shared>, Doubt> {
    let mut shared: Vec<Shared> = asks.iter().map(|_| Shared::default()).collect();
    if asks.iter().all(|ask| ask.paths.is_empty()) {
        return Ok(shared);
    }
    // Each path as given and with its folder as the filesystem spells it,
    // as the rows were written.
    let mut bases: HashMap<&Location, Location> = HashMap::new();
    let spelled: Vec<Vec<Option<Location>>> = asks
        .iter()
        .map(|ask| {
            let base = bases.entry(ask.dir).or_insert_with(|| resolved(ask.dir));
            ask.paths
                .iter()
                .map(|path| {
                    let found = base.join(path.strip_prefix(ask.dir)?);
                    (found != *path).then_some(found)
                })
                .collect()
        })
        .collect();
    let spellings = || {
        asks.iter().enumerate().flat_map(|(ask, of)| {
            let spelled = &spelled[ask];
            of.paths.iter().enumerate().flat_map(move |(at, path)| {
                std::iter::once(path)
                    .chain(spelled[at].as_ref())
                    .map(move |path| ((ask, at), path))
            })
        })
    };
    let mut asked: HashMap<PathHash, Vec<Place>> = HashMap::new();
    // The folders the paths are in, each once: a torrent whose files do not
    // read may list any file under its own.
    let mut folders: HashMap<Location, PathHash> = HashMap::new();
    let mut folder = Location::local("");
    for (place, path) in spellings() {
        let places = asked.entry(path_hash(path)).or_default();
        if places.last() != Some(&place) {
            places.push(place);
        }
        folder.clone_from(path);
        // Those above one already met were met with it.
        while folder.pop() && !folders.contains_key(&folder) {
            folders.insert(folder.clone(), path_hash(&folder));
        }
    }
    // One torrent asked about is left out by the lookup. A job in history
    // has no rows there, and no torrent has the id -1.
    let but = match asks {
        [ask] => stored(ask.job_id.0)?,
        _ => -1,
    };
    let datastore = db.borrow().datastore();
    let hashes: Vec<Vec<u8>> = asked
        .keys()
        .chain(folders.values())
        .collect::<HashSet<_>>()
        .into_iter()
        .map(|hash| hash.to_vec())
        .collect();
    let hits = db
        .borrow()
        .run_sql_blocking_read(async move { listed(&datastore, but, &hashes).await })??;

    let mut by_torrent: BTreeMap<JobId, Vec<(PathHash, u32)>> = BTreeMap::new();
    let mut unread: HashMap<PathHash, Vec<JobId>> = HashMap::new();
    for (hash, other, of) in hits {
        match of {
            // A folder's digest a file has too is that file's alone.
            PathOf::File(file) if asked.contains_key(&hash) => {
                by_torrent.entry(other).or_default().push((hash, file));
            }
            PathOf::Folder => unread.entry(hash).or_default().push(other),
            // What unpacking placed is a leaving torrent's, which lists
            // nothing.
            PathOf::File(_) | PathOf::Unpacked(_) => {}
        }
    }
    if !unread.is_empty() {
        let unread: HashMap<&Location, &Vec<JobId>> = folders
            .iter()
            .filter_map(|(folder, hash)| Some((folder, unread.get(hash)?)))
            .collect();
        for ((ask, at), path) in spellings() {
            let another = |folder: &Location| {
                unread
                    .get(folder)
                    .is_some_and(|by| by.iter().any(|by| *by != asks[ask].job_id))
            };
            folder.clone_from(path);
            while folder.pop() {
                if another(&folder) {
                    shared[ask].files.entry(at).or_default();
                    break;
                }
            }
        }
    }
    let ids: Vec<JobId> = by_torrent.keys().copied().collect();
    for ids in ids.chunks(LAYOUTS_AT_ONCE) {
        let among = ids
            .iter()
            .map(|id| stored(id.0))
            .collect::<Result<Vec<_>, _>>()?;
        let datastore = db.borrow().datastore();
        let mut layouts = db
            .borrow()
            .run_sql_blocking_read(async move { stored_layouts(&datastore, &among).await })?;
        for other in ids {
            // Removed since the lookup: it lists nothing now.
            let Some(layout) = layouts.remove(other) else {
                continue;
            };
            let hits = by_torrent.remove(other).unwrap_or_default();
            let sharer = sharer(db, layout)
                .map_err(|error| {
                    tracing::warn!(job_id = other.0, %error, "a torrent's files do not read; those it may share with another stay");
                })
                .ok();
            for (hash, file) in hits {
                for &(ask, at) in asked.get(&hash).into_iter().flatten() {
                    if asks[ask].job_id == *other {
                        continue;
                    }
                    let shared = &mut shared[ask];
                    let Some(sharer) = &sharer else {
                        shared.files.entry(at).or_default();
                        continue;
                    };
                    let ours = [Some(&asks[ask].paths[at]), spelled[ask][at].as_ref()];
                    if sharer.lists(file, ours.into_iter().flatten()) {
                        shared.files.entry(at).or_default().push(IndexedFile {
                            job_id: *other,
                            file,
                        });
                        shared
                            .folders
                            .entry(*other)
                            .or_insert_with(|| sharer.base.clone());
                    }
                }
            }
        }
    }
    match listers {
        Listers::Stored => return Ok(shared),
        Listers::WithPlaced => {}
    }
    // What unpacking placed is found by the first part of its path, which its
    // torrent holds as written.
    let tops: Vec<String> = spellings()
        .map(|(_, path)| path)
        .chain(folders.keys())
        .map(Location::to_string)
        .filter(|path| !path.is_empty())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let datastore = db.borrow().datastore();
    let placed = db
        .borrow()
        .run_sql_blocking_read(async move { placed_rows(&datastore, &tops).await })?
        .ok_or(Doubt::TooMany)?;
    let mut bases: HashMap<String, Location> = HashMap::new();
    for row in placed {
        let Some(dir) = row.dir else {
            continue;
        };
        let base = bases
            .entry(dir)
            .or_insert_with_key(|dir| resolved(&Location::from_text(dir)));
        let places = asked.get(&path_hash(&base.join(&row.name)));
        for &(ask, at) in places.into_iter().flatten() {
            if asks[ask].job_id == row.job_id {
                continue;
            }
            let shared = &mut shared[ask];
            shared.kept.entry(at).or_default().insert(row.job_id);
            shared
                .folders
                .entry(row.job_id)
                .or_insert_with(|| base.clone());
        }
    }
    Ok(shared)
}

// What unpacking placed is found by what its torrent holds, whose index
// orders by bytes.
fn placed_sql(engine: SqlEngine) -> String {
    PLACED_SQL.replacen(
        "{path}",
        match engine {
            SqlEngine::Sqlite => "h.path",
            SqlEngine::Postgres => "h.path COLLATE \"C\"",
        },
        1,
    )
}

// One of the files unpacking placed: the torrent it was for, its name, and
// the folder it is under.
struct PlacedRow {
    job_id: JobId,
    name: String,
    dir: Option<String>,
}

// The rows of `PLACED_SQL` for `paths`, one statement for each bind-sized
// chunk of them. None when they are more than are looked at.
async fn placed_rows(
    datastore: &StoreDatastore,
    paths: &[String],
) -> Result<Option<Vec<PlacedRow>>, StateError> {
    let sql = placed_sql(datastore.engine());
    let mut found = Vec::new();
    // One bind is the limit.
    let chunk = max_rows_for_engine(datastore.engine(), 1)
        .saturating_sub(1)
        .max(1);
    for chunk in paths.chunks(chunk) {
        let room = HITS_AT_MOST.saturating_sub(found.len()) + 1;
        let sql = sql.replacen("{among}", &vec!["{}"; chunk.len()].join(", "), 1);
        let args: Vec<_> = chunk
            .iter()
            .cloned()
            .map(SqlArg::Text)
            .chain([SqlArg::I64(i64::try_from(room).unwrap_or(i64::MAX))])
            .collect();
        for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
            found.push(PlacedRow {
                job_id: JobId(count(&row, TorrentColumn::JobId)?),
                name: row.text("name")?,
                dir: row.opt_text("dir")?,
            });
        }
        if found.len() > HITS_AT_MOST {
            return Ok(None);
        }
    }
    Ok(Some(found))
}

// The rows of other torrents at `hashes`, no more than are looked at, once
// no torrent without rows may be among them.
async fn listed(
    datastore: &StoreDatastore,
    id: i64,
    hashes: &[Vec<u8>],
) -> Result<Result<Vec<(PathHash, JobId, PathOf)>, Doubt>, StateError> {
    if let Some(after) = backfill_place(datastore, BACKFILL_KEY).await? {
        let unindexed = SqlRuntime::fetch_optional(
            datastore.read_exec(),
            UNINDEXED_SQL,
            &[SqlArg::I64(after.unwrap_or(-1)), SqlArg::I64(id)],
        )
        .await?;
        if let Some(row) = unindexed {
            return Ok(Err(Doubt::NotIndexed(JobId(count(
                &row,
                TorrentColumn::JobId,
            )?))));
        }
    }
    let mut hits = Vec::new();
    // Two binds are the torrent and the limit.
    let chunk = max_rows_for_engine(datastore.engine(), 1)
        .saturating_sub(2)
        .max(1);
    for chunk in hashes.chunks(chunk) {
        let room = HITS_AT_MOST.saturating_sub(hits.len()) + 1;
        let sql = LISTED_SQL.replacen("{among}", &vec!["{}"; chunk.len()].join(", "), 1);
        let args: Vec<_> = chunk
            .iter()
            .cloned()
            .map(SqlArg::Bytes)
            .chain([
                SqlArg::I64(id),
                SqlArg::I64(i64::try_from(room).unwrap_or(i64::MAX)),
            ])
            .collect();
        for row in SqlRuntime::fetch_all(datastore.read_exec(), &sql, &args).await? {
            let hash = PathHash::try_from(row.bytes("path_hash")?.as_slice())
                .map_err(|_| TorrentRowFault::PathDigest)?;
            let index = row.i64("file_index")?;
            let of = PathOf::of_index(index).ok_or(TorrentRowFault::FileOutOfRange(index))?;
            hits.push((hash, JobId(count(&row, TorrentColumn::JobId)?), of));
        }
        if hits.len() > HITS_AT_MOST {
            return Ok(Err(Doubt::TooMany));
        }
    }
    Ok(Ok(hits))
}

fn sharer<D: TorrentDatabase>(db: &D, mut layout: StoredLayout) -> Result<Sharer, FilesUnread> {
    let sealed = layout.metainfo.take().ok_or(FilesUnread::NoMetainfo)?;
    let dir = layout.base().ok_or(FilesUnread::NoFolder)?;
    let metainfo = super::sealed::open_metainfo(db.borrow().encryption_key(), sealed)?;
    let parsed = metainfo::parse(&metainfo)?;
    let base = resolved(&dir);
    let files = Files::new(&parsed.layout, &layout.renamed, base.clone())?;
    Ok(Sharer {
        dir,
        base,
        names: files.names(),
    })
}

impl Sharer {
    // Whether its file `file` is the one at any of `ours`, spellings of one
    // path whose digest is that file's.
    fn lists<'a>(&self, file: u32, ours: impl Iterator<Item = &'a Location>) -> bool {
        let Some(name) = usize::try_from(file)
            .ok()
            .and_then(|file| self.names.get(file)?.as_ref())
        else {
            return false;
        };
        let (given, found) = (self.dir.join(name), self.base.join(name));
        let ours: Vec<&Location> = ours.collect();
        if ours.iter().any(|path| **path == given || **path == found) {
            return true;
        }
        // The two differ in case or form alone, or their digests met by
        // chance: the disk says whether they are one file. What it cannot
        // say is taken as shared.
        ours.first().is_some_and(|path| {
            match weaver_server_disk::runtime::fs::same_file(path, &found) {
                Ok(same) => same,
                Err(error) => error.kind() != io::ErrorKind::NotFound,
            }
        })
    }
}

// How many removals one lookup answers for: each asks after every file of
// its torrent.
const REMOVALS_AT_ONCE: usize = 64;

/// The files a removal of many torrents keeps for those of them that leave
/// their files, by the torrent that would take them. A keeper lists its files
/// while it is stored, and one request writes its torrents to history some at
/// a time: this is read before the first of them goes, so a keeper counts to
/// the end of its request.
#[derive(Debug, Default)]
pub struct Kept(HashMap<JobId, Result<KeptFiles, Doubt>>);

// Of one torrent's files, by their paths.
#[derive(Debug, Default)]
struct KeptFiles {
    // Who lists each, as `Shared` has it.
    files: HashMap<Location, Vec<IndexedFile>>,
    placed: HashMap<Location, BTreeSet<JobId>>,
    folders: HashMap<JobId, Location>,
}

impl Kept {
    /// What `keepers` keep of each of `going`, torrents that go with their
    /// files, all of them still stored. One lookup for each run of them. For
    /// a thread that may block.
    pub fn read<D: TorrentDatabase>(
        db: &D,
        keepers: &BTreeSet<JobId>,
        going: impl IntoIterator<Item = (JobId, Deletion)>,
    ) -> Self {
        // One with no folder has no file to ask after.
        let nowhere = Location::local("");
        let mut kept = HashMap::new();
        let mut going = going.into_iter();
        loop {
            let mut run: Vec<_> = going.by_ref().take(REMOVALS_AT_ONCE).collect();
            if run.is_empty() {
                return Self(kept);
            }
            let paths: Vec<Vec<Location>> = run
                .iter_mut()
                .map(|(job_id, deletion)| asked_of(*job_id, deletion))
                .collect();
            let asks: Vec<Asked<'_>> = run
                .iter()
                .zip(&paths)
                .map(|((job_id, deletion), paths)| Asked {
                    job_id: *job_id,
                    dir: deletion.dir.as_ref().unwrap_or(&nowhere),
                    paths,
                })
                .collect();
            let shared = each_shared(db, &asks);
            for ((ask, paths), shared) in asks.iter().zip(&paths).zip(shared) {
                let files = shared.and_then(|shared| KeptFiles::of(shared, paths, keepers));
                if !matches!(&files, Ok(files) if files.is_empty()) {
                    kept.insert(ask.job_id, files);
                }
            }
        }
    }

    /// Every file of each of `going` stays: what is kept of them could not
    /// be read.
    pub fn unread(going: impl IntoIterator<Item = JobId>, error: StateError) -> Self {
        let doubt = Doubt::from(error);
        Self(
            going
                .into_iter()
                .map(|job_id| (job_id, Err(doubt.clone())))
                .collect(),
        )
    }

    // `shared`, what others list of `asked`, the files of `job_id`, and what
    // is kept of them here.
    fn and(
        &self,
        job_id: JobId,
        asked: &[Location],
        shared: Result<Shared, Doubt>,
    ) -> Result<Shared, Doubt> {
        let Some(kept) = self.0.get(&job_id) else {
            return shared;
        };
        let kept = kept.as_ref().map_err(Doubt::clone)?;
        let mut shared = shared?;
        for (at, path) in asked.iter().enumerate() {
            if let Some(by) = kept.files.get(path) {
                let listing = shared.files.entry(at).or_default();
                for file in by {
                    if !listing.contains(file) {
                        listing.push(*file);
                    }
                }
            }
            if let Some(by) = kept.placed.get(path) {
                shared.kept.entry(at).or_default().extend(by);
            }
        }
        for (job_id, folder) in &kept.folders {
            shared
                .folders
                .entry(*job_id)
                .or_insert_with(|| folder.clone());
        }
        Ok(shared)
    }
}

impl KeptFiles {
    // What of `shared`, places in `paths`, is one of `keepers`'. A file whose
    // lister could not be confirmed may be.
    fn of(shared: Shared, paths: &[Location], keepers: &BTreeSet<JobId>) -> Result<Self, Doubt> {
        let Shared {
            files,
            kept,
            mut folders,
        } = shared;
        folders.retain(|job_id, _| keepers.contains(job_id));
        let path = |at: usize| paths.get(at).cloned().ok_or(Doubt::Misplaced);
        Ok(Self {
            files: files
                .into_iter()
                .filter_map(|(at, mut by)| {
                    let unconfirmed = by.is_empty();
                    by.retain(|file| keepers.contains(&file.job_id));
                    (unconfirmed || !by.is_empty()).then(|| Ok((path(at)?, by)))
                })
                .collect::<Result<_, Doubt>>()?,
            placed: kept
                .into_iter()
                .filter_map(|(at, mut by)| {
                    by.retain(|job_id| keepers.contains(job_id));
                    (!by.is_empty()).then(|| Ok((path(at)?, by)))
                })
                .collect::<Result<_, Doubt>>()?,
            folders,
        })
    }

    fn is_empty(&self) -> bool {
        self.files.is_empty() && self.placed.is_empty()
    }
}

// Leaves out of each of `deletions` every file another torrent lists, and
// passes a folder of a torrent's own on to one of those (`hand_over`): the
// last of them to go with its files takes both. Where it is not known who
// lists what, every file stays, and is still listed as the torrent's
// (`Deletion::spared`). Never fails: what is not certain stays. What `kept`
// has stays too, whether its keeper is still stored or not.
// For a thread that may block.
pub fn spare_shared<D: TorrentDatabase>(
    db: &D,
    deletions: &mut [(JobId, &mut Deletion)],
    kept: &Kept,
) {
    let read = spare_shared_all(db, deletions, kept);
    for ((job_id, deletion), read) in deletions.iter_mut().zip(read) {
        if !read {
            let asked = asked_of(*job_id, deletion);
            spare_every(deletion, asked);
        }
    }
}

// `spare_shared` of each of `deletions`, by one lookup for each run of them.
// Whether it was read: one whose lookup failed is left as it was, to be
// tried again.
pub(super) fn spare_shared_all<D: TorrentDatabase>(
    db: &D,
    deletions: &mut [(JobId, &mut Deletion)],
    kept: &Kept,
) -> Vec<bool> {
    // One with no folder has no file to ask after.
    let nowhere = Location::local("");
    let mut read = Vec::with_capacity(deletions.len());
    for run in deletions.chunks_mut(REMOVALS_AT_ONCE) {
        let paths: Vec<Vec<Location>> = run
            .iter_mut()
            .map(|(job_id, deletion)| asked_of(*job_id, deletion))
            .collect();
        let asks: Vec<Asked<'_>> = run
            .iter()
            .zip(&paths)
            .map(|((job_id, deletion), paths)| Asked {
                job_id: *job_id,
                dir: deletion.dir.as_ref().unwrap_or(&nowhere),
                paths,
            })
            .collect();
        let shared = each_shared(db, &asks);
        drop(asks);
        for (((job_id, deletion), paths), shared) in run.iter_mut().zip(paths).zip(shared) {
            let shared = kept.and(*job_id, &paths, shared);
            read.push(!matches!(shared, Err(Doubt::LookupFailed(_))));
            if let Err(Doubt::LookupFailed(error)) = &shared {
                tracing::warn!(job_id = job_id.0, %error, "could not read who lists a removed torrent's files; they stay");
                continue;
            }
            spare(*job_id, deletion, paths, shared);
        }
    }
    read
}

// Of each of `asks`, what others keep, by one lookup; or by one for each half
// of them when they meet more than one looks at.
fn each_shared<D: TorrentDatabase>(db: &D, asks: &[Asked<'_>]) -> Vec<Result<Shared, Doubt>> {
    match shared_among(db, asks, Listers::WithPlaced) {
        Ok(shared) => shared.into_iter().map(Ok).collect(),
        Err(Doubt::TooMany) if asks.len() > 1 => {
            let (one, other) = asks.split_at(asks.len() / 2);
            let mut shared = each_shared(db, one);
            shared.extend(each_shared(db, other));
            shared
        }
        Err(doubt) => asks.iter().map(|_| Err(doubt.clone())).collect(),
    }
}

fn asked_of(job_id: JobId, deletion: &mut Deletion) -> Vec<Location> {
    own_handed(job_id, deletion);
    deletion
        .paths
        .iter()
        .chain(&deletion.made)
        .cloned()
        .collect()
}

// `spare_shared`, once it is known which of `asked` others keep.
fn spare(
    job_id: JobId,
    deletion: &mut Deletion,
    asked: Vec<Location>,
    shared: Result<Shared, Doubt>,
) {
    let shared = match shared {
        Ok(shared) if shared.is_empty() => return,
        Ok(shared) => shared,
        Err(doubt) => {
            tracing::warn!(job_id = job_id.0, %doubt, files = asked.len(), "a removed torrent's files stay: another torrent may list them");
            spare_every(deletion, asked);
            return;
        }
    };
    tracing::info!(
        job_id = job_id.0,
        files = shared.count(),
        "files of a removed torrent stay: another torrent lists them"
    );
    if let Err(error) = hand_over(job_id, deletion, &asked, &shared) {
        tracing::warn!(job_id = job_id.0, %error, "the folder a removed torrent leaves to another could not be marked as that one's; its own removal will leave the folder on disk");
    }
    let mut at = 0..;
    let mut keep = |_: &Location| at.next().is_some_and(|at| !shared.holds(at));
    deletion.paths.retain(&mut keep);
    deletion.made.retain(&mut keep);
}

// Every one of `asked`, the files of `deletion`, stays.
fn spare_every(deletion: &mut Deletion, asked: Vec<Location>) {
    deletion.spared = asked;
    deletion.paths.clear();
    deletion.made.clear();
}

/// The files history lists for a torrent that is gone, under `dir`.
#[derive(Debug)]
pub struct Left {
    pub job_id: JobId,
    pub dir: Location,
    pub paths: Vec<Location>,
}

/// Which files of each of `left` a torrent stored lists; what another
/// history entry lists is not asked. One lookup for each run of them. For a
/// thread that may block.
pub fn history_shared<D: TorrentDatabase>(db: &D, left: &[Left]) -> Vec<Result<Shared, Doubt>> {
    let asks: Vec<Asked<'_>> = left
        .iter()
        .map(|left| Asked {
            job_id: left.job_id,
            dir: &left.dir,
            paths: &left.paths,
        })
        .collect();
    asks.chunks(REMOVALS_AT_ONCE)
        .flat_map(|asks| each_shared(db, asks))
        .collect()
}

// Has `remove` take what history may of `files`, those a torrent that is
// gone lists under `dir`: all but the ones another torrent lists (`shared`,
// asked of them in their order). The folder is then passed on to it, as the
// removal of the torrent with its files would have (`spare_shared`), while
// the folder's marker names the job. After, not before, as the marker `remove` goes by moves with it. For
// a thread that may block.
pub fn remove_unshared<R>(
    job_id: JobId,
    dir: &Location,
    files: Vec<HistoryFile>,
    shared: &Shared,
    remove: impl FnOnce(&[HistoryFile]) -> R,
) -> R {
    if shared.is_empty() {
        return remove(&files);
    }
    tracing::info!(
        job_id = job_id.0,
        files = shared.count(),
        "files history lists for a removed torrent stay: another torrent lists them"
    );
    let paths: Vec<Location> = files
        .iter()
        .map(|file| Location::from_text(&file.path))
        .collect();
    let its: Vec<HistoryFile> = files
        .into_iter()
        .enumerate()
        .filter(|(at, _)| !shared.holds(*at))
        .map(|(_, file)| file)
        .collect();
    let removed = remove(&its);
    if output_dir_owner(dir) == Some(OutputDirOwner::Job(job_id)) {
        let left = Deletion {
            owner: Some(job_id),
            paths: paths.clone(),
            dir: Some(dir.clone()),
            own: true,
            ..Deletion::default()
        };
        if let Err(error) = hand_over(job_id, &left, &paths, shared) {
            tracing::warn!(job_id = job_id.0, %error, "the folder history leaves to another torrent could not be marked as that one's; its own removal will leave the folder on disk");
        }
    }
    removed
}

// Whether a torrent may have files in `dir`, a folder about to go whole that
// is no torrent's: one holds something in it, or cannot be ruled out. For a
// thread that may block.
pub fn torrent_in<D: TorrentDatabase>(db: &D, dir: &Location) -> bool {
    another_in(db, None, dir)
}

// Whether a torrent other than `but` may have files in `dir`: it holds the
// folder or one above it, or something in it that is on disk. What it only
// means to write there is not taken from it. For a thread that may block.
fn another_in<D: TorrentDatabase>(db: &D, but: Option<JobId>, dir: &Location) -> bool {
    match LiveHeld::under_but(db, std::slice::from_ref(dir), but) {
        Ok(held) => {
            held.holds(dir, false)
                || held.paths.iter().any(|path| {
                    let missing = Disk::local()
                        .stat_entry_blocking(path)
                        .is_err_and(|error| error.cause() == Cause::NotFound);
                    !missing
                })
        }
        Err(error) => {
            tracing::warn!(dir = %dir, %error, "could not read what torrents hold; the folder is taken to hold a torrent's files");
            true
        }
    }
}

// A folder that is not the torrent's by its row, but was handed to it with
// another's files, is its own.
fn own_handed(job_id: JobId, deletion: &mut Deletion) {
    if !deletion.own && marked_for(deletion, job_id).is_some() {
        deletion.own = true;
    }
}

// The folder of `deletion`, while its marker names `job_id`.
fn marked_for(deletion: &Deletion, job_id: JobId) -> Option<&Location> {
    let dir = deletion.dir.as_ref()?;
    (output_dir_owner(dir) == Some(OutputDirOwner::Job(job_id))).then_some(dir)
}

/// What a move of a torrent's files leaves to the others that list them:
/// asked before the move, and handed over once it ended.
#[derive(Debug, Default)]
pub struct Leaving {
    pub shares: Shares,
    asked: Vec<Location>,
    // None while it is not known who lists what.
    shared: Option<Shared>,
}

impl Leaving {
    /// For a move of `files`, a torrent's paths under `dir`, each to the
    /// same name under `to`, over what is there when `replaces`. Where it is
    /// not known what others list, every file is taken as shared. For a
    /// thread that may block.
    pub fn of<D: TorrentDatabase>(
        db: &D,
        roots: Roots<'_>,
        job_id: JobId,
        dir: &Location,
        files: Vec<Location>,
        to: &Location,
        replaces: bool,
    ) -> Self {
        let mut leaving = Self::default();
        // Each folder once, whatever number of the files is in it.
        let mut seen = HashSet::new();
        let emptied = files
            .iter()
            .filter_map(Location::above)
            .filter(|at| seen.insert(*at))
            .map(|at| at.to_location())
            .chain([dir.clone()]);
        let folders = Protected::read(db, roots, &[job_id], emptied);
        // What the move may replace, by where it is.
        let there: Vec<Location> = match replaces {
            true => files
                .iter()
                .filter_map(|file| Some(to.join(file.strip_prefix(dir)?)))
                .collect(),
            false => Vec::new(),
        };
        let of = |shared: &Shared, paths: &[Location]| {
            shared
                .files()
                .map(|(at, _)| paths.get(at).cloned().ok_or(Doubt::Misplaced))
                .collect::<Result<_, _>>()
        };
        let found = shared_paths(db, job_id, dir, &files).and_then(|shared| {
            let met = shared_paths(db, job_id, to, &there)?;
            Ok((of(&shared, &files)?, of(&met, &there)?, shared))
        });
        match found {
            Ok((copied, kept, shared)) => {
                leaving.shares = Shares {
                    copied,
                    kept,
                    folders,
                };
                leaving.shared = Some(shared);
            }
            Err(doubt) => {
                tracing::warn!(job_id = job_id.0, %doubt, files = files.len(), "a moved torrent's files are copied and stay where they were: another torrent may list them");
                leaving.shares = Shares {
                    copied: files.iter().cloned().collect(),
                    kept: there.into_iter().collect(),
                    folders,
                };
            }
        }
        leaving.asked = files;
        leaving
    }

    /// Whether the folder `dir` of torrent `job_id`'s own cannot move whole:
    /// another torrent has files in it, these or others, or may have, or it
    /// or a folder in it is there for something else. For a thread that may
    /// block.
    pub fn stays<D: TorrentDatabase>(&self, db: &D, job_id: JobId, dir: &Location) -> bool {
        !self.shares.copied.is_empty()
            || self.shares.folders.keeps_any_in(dir)
            || another_in(db, Some(job_id), dir)
    }

    /// The torrent's files are elsewhere now: a folder of its own where they
    /// were, `deletion`'s, goes to one that lists files there, as when the
    /// torrent goes with its files; and one that holds nothing more goes.
    pub fn left(&self, job_id: JobId, mut deletion: Deletion) {
        own_handed(job_id, &mut deletion);
        if let Some(shared) = &self.shared
            && !shared.is_empty()
            && let Err(error) = hand_over(job_id, &deletion, &self.asked, shared)
        {
            tracing::warn!(job_id = job_id.0, %error, "the folder a moved torrent leaves to another could not be marked as that one's; its own removal will leave the folder on disk");
        }
        if deletion.own
            && let Some(dir) = marked_for(&deletion, job_id)
            && let Err(error) =
                remove_emptied_output_dir_but(dir, job_id, |at| self.shares.folders.keeps(at))
        {
            tracing::debug!(dir = %dir, %error, "the folder a torrent moved out of stays");
        }
    }
}

// Torrent `job_id`, going with what `deletion` takes, leaves the files of
// `shared`, places in `asked`, to those that list them: a folder of its own
// takes the marker of one whose files are in it, which is what lets the
// folder go once it is empty.
fn hand_over(
    job_id: JobId,
    deletion: &Deletion,
    asked: &[Location],
    shared: &Shared,
) -> io::Result<()> {
    let Some(dir) = marked_for(deletion, job_id).filter(|_| deletion.own) else {
        return Ok(());
    };
    let its: HashSet<&Location> = deletion.paths.iter().chain(&deletion.made).collect();
    let root = place_key(&resolved(dir));
    // One that lists a file takes it before one whose unpacking placed one.
    let listing = shared
        .files()
        .filter(|(at, _)| asked.get(*at).is_some_and(|path| its.contains(path)))
        .flat_map(|(_, by)| by.iter().map(|file| file.job_id))
        .collect::<BTreeSet<_>>();
    let keeping = shared
        .kept
        .iter()
        .filter(|(at, _)| asked.get(**at).is_some_and(|path| its.contains(path)))
        .flat_map(|(_, by)| by.iter().copied())
        .collect::<BTreeSet<_>>();
    let next = listing.into_iter().chain(keeping).find(|other| {
        shared
            .folders
            .get(other)
            .is_some_and(|folder| place_key(folder) == root)
    });
    if let Some(next) = next {
        mark_weaver_owned_output_dir(dir, next)?;
    }
    Ok(())
}
