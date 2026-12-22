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
// A torrent being removed with its files lists nothing; one removed that
// keeps them lists them still, and once it is gone its history entry does
// (`job_history_files`), until its files are archived. A removal asks after
// all of these (`Listers::Kept`), a move or a rename after stored torrents
// alone. History is known by its paths as written, in the two spellings a
// path is asked in. Where the answer is not known (`Doubt`) the caller takes
// every file as shared.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlEngine, SqlRuntime, StoreDatastore, max_rows_for_engine,
};
use weaver_server_jobs::jobs::working_dir::{
    OutputDirOwner, mark_weaver_owned_output_dir, output_dir_owner, remove_emptied_output_dir_but,
};

use super::file_index::{IndexedFile, backfill_place};
use super::file_paths::{BACKFILL_KEY, PathHash, PathOf, StoredLayout, path_hash, stored_layouts};
use super::files::{self, Files};
use super::history_persistence::HistoryFile;
use super::metainfo;
use super::model::Adopted;
use super::persistence::{TorrentsPersistenceHandOverInternalQueries, stored};
use super::protected::{Protected, Roots};
use super::queries::{TorrentDatabase, count};
use super::relocate::{Shares, key_of};
use super::service::{Deletion, LiveHeld, resolved};

// Who lists a file at one of the paths asked for, other than the torrent
// asked about: a range of the path index for each. The mark in it is
// `RetiringMark::Deleted`'s.
pub const LISTED_SQL: &str = "SELECT p.path_hash AS path_hash, p.job_id AS job_id, p.file_index AS file_index \
       FROM torrent_file_paths p JOIN torrents t ON t.job_id = p.job_id \
      WHERE p.path_hash IN ({among}) AND p.job_id <> {} \
        AND (t.retiring IS NULL OR t.retiring <> 'deleted') \
      LIMIT {}";

// The history entries that list a file at one of the paths asked for, and
// the folder each records: a range of the path index for each. An archived
// entry's files went, whatever is there now.
pub const HISTORY_LISTED_SQL: &str = "SELECT f.path AS path, f.job_id AS job_id, h.output_dir AS dir \
       FROM job_history_files f JOIN job_history h ON h.job_id = f.job_id \
      WHERE f.path IN ({among}) AND h.archived_at IS NULL \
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
#[derive(Debug, thiserror::Error)]
pub enum Doubt {
    /// A stored torrent's paths are not indexed yet, so it may list any.
    #[error("torrent {} is not indexed by its files' paths yet", .0.0)]
    NotIndexed(JobId),
    #[error("the torrents at the same paths could not be read ({0})")]
    LookupFailed(#[from] StateError),
    #[error("more torrents list these paths than are looked at")]
    TooMany,
}

/// The files another torrent lists too, each by its place in the paths
/// asked about, and who lists it. None there: a torrent may list the file,
/// but its own files do not read, so it could not be confirmed; or the file
/// is kept for a job (`kept`).
#[derive(Debug, Default)]
pub struct Shared {
    files: BTreeMap<usize, Vec<IndexedFile>>,
    // The jobs a file is kept for that no torrent's metainfo says: a
    // history entry that lists it, or a torrent whose unpacking placed it.
    kept: BTreeMap<usize, BTreeSet<JobId>>,
    // The folder each of those that list any has its files in, as the
    // filesystem spells it, for a hand-over.
    folders: HashMap<JobId, PathBuf>,
}

/// The files of one job asked about: `paths`, under `dir`.
#[derive(Clone, Copy, Debug)]
pub struct Asked<'a> {
    pub job_id: JobId,
    pub dir: &'a Path,
    pub paths: &'a [PathBuf],
}

/// Whose lists a question goes by.
#[derive(Clone, Copy, Debug)]
pub enum Listers<'a> {
    /// The torrents stored, by their own files.
    Stored,
    /// Those, what unpacking placed for them, and the history entries of
    /// torrents that went and left their files, but for the entries named,
    /// whose own files are going.
    Kept { going: &'a BTreeSet<JobId> },
}

// No history entry is going.
const NONE_GOING: &BTreeSet<JobId> = &BTreeSet::new();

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
    dir: PathBuf,
    base: PathBuf,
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
    let (asked, paths): (Vec<u32>, Vec<PathBuf>) = files
        .iter()
        .filter_map(|file| {
            let name = names.get(usize::try_from(*file).ok()?)?.as_ref()?;
            Some((*file, dir.join(name)))
        })
        .unzip();
    let shared = shared_paths(db, job_id, &dir, &paths)?;
    Ok(shared
        .files
        .into_iter()
        .map(|(at, by)| (asked[at], by))
        .collect())
}

/// Which of `paths`, files of torrent `job_id` under `dir`, another torrent
/// lists. Reads the filesystem: for a thread that may block.
pub fn shared_paths<D: TorrentDatabase>(
    db: &D,
    job_id: JobId,
    dir: &Path,
    paths: &[PathBuf],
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
    listers: Listers<'_>,
) -> Result<Vec<Shared>, Doubt> {
    let mut shared: Vec<Shared> = asks.iter().map(|_| Shared::default()).collect();
    if asks.iter().all(|ask| ask.paths.is_empty()) {
        return Ok(shared);
    }
    // Each path as given and with its folder as the filesystem spells it,
    // as the rows were written.
    let mut bases: HashMap<&Path, PathBuf> = HashMap::new();
    let spelled: Vec<Vec<Option<PathBuf>>> = asks
        .iter()
        .map(|ask| {
            let base = bases.entry(ask.dir).or_insert_with(|| resolved(ask.dir));
            ask.paths
                .iter()
                .map(|path| {
                    let found = base.join(path.strip_prefix(ask.dir).ok()?);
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
    let mut folders: HashMap<&Path, PathHash> = HashMap::new();
    for (place, path) in spellings() {
        let places = asked.entry(path_hash(path)).or_default();
        if places.last() != Some(&place) {
            places.push(place);
        }
        for folder in path.ancestors().skip(1) {
            // Those above one already met were met with it.
            if folders.contains_key(folder) {
                break;
            }
            folders.insert(folder, path_hash(folder));
        }
    }
    // One torrent asked about is left out by the lookup. History's jobs
    // have no rows there, and no torrent has the id -1.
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
        let unread: HashMap<&Path, &Vec<JobId>> = folders
            .iter()
            .filter_map(|(folder, hash)| Some((*folder, unread.get(hash)?)))
            .collect();
        for ((ask, at), path) in spellings() {
            let another = |folder: &Path| {
                unread
                    .get(folder)
                    .is_some_and(|by| by.iter().any(|by| *by != asks[ask].job_id))
            };
            if path.ancestors().skip(1).any(another) {
                shared[ask].files.entry(at).or_default();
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
    let going = match listers {
        Listers::Stored => return Ok(shared),
        Listers::Kept { going } => going,
    };
    // By their paths as written: history's, and the first part of each path
    // a torrent holds.
    let mut texts: HashMap<String, Vec<Place>> = HashMap::new();
    for (place, path) in spellings() {
        texts
            .entry(path.to_string_lossy().into_owned())
            .or_default()
            .push(place);
    }
    let paths: Vec<String> = texts.keys().cloned().collect();
    let tops: Vec<String> = folders
        .keys()
        .map(|folder| folder.to_string_lossy().into_owned())
        .chain(paths.iter().cloned())
        .filter(|path| !path.is_empty())
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let datastore = db.borrow().datastore();
    let (history, placed) = db.borrow().run_sql_blocking_read(async move {
        let history = kept_rows(&datastore, HISTORY_LISTED_SQL, "path", &paths).await?;
        let placed = kept_rows(&datastore, &placed_sql(datastore.engine()), "name", &tops).await?;
        Ok::<_, StateError>((history, placed))
    })?;
    let (Some(history), Some(placed)) = (history, placed) else {
        return Err(Doubt::TooMany);
    };
    let mut keep = |places: Option<&Vec<Place>>, by: JobId, dir: Option<&str>| {
        for &(ask, at) in places.into_iter().flatten() {
            if asks[ask].job_id == by {
                continue;
            }
            shared[ask].kept.entry(at).or_default().insert(by);
            if let Some(dir) = dir {
                shared[ask]
                    .folders
                    .entry(by)
                    .or_insert_with(|| resolved(Path::new(dir)));
            }
        }
    };
    for row in history {
        if !going.contains(&row.job_id) {
            keep(texts.get(&row.text), row.job_id, row.dir.as_deref());
        }
    }
    let mut bases: HashMap<String, PathBuf> = HashMap::new();
    for row in placed {
        let Some(dir) = row.dir else {
            continue;
        };
        let base = bases
            .entry(dir)
            .or_insert_with_key(|dir| resolved(Path::new(dir)));
        let places = asked.get(&path_hash(&base.join(&row.text)));
        keep(places, row.job_id, base.to_str());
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

// A row of the lookups by paths as written: the job, the path or name it
// lists, and the folder it is under.
struct KeptRow {
    job_id: JobId,
    text: String,
    dir: Option<String>,
}

// The rows `sql` has for `paths`, its `column` as their text, one statement
// for each bind-sized chunk of them. None when they are more than are looked
// at.
async fn kept_rows(
    datastore: &StoreDatastore,
    sql: &str,
    column: &str,
    paths: &[String],
) -> Result<Option<Vec<KeptRow>>, StateError> {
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
            found.push(KeptRow {
                job_id: JobId(count(&row, "job_id")?),
                text: row.text(column)?,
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
            return Ok(Err(Doubt::NotIndexed(JobId(count(&row, "job_id")?))));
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
                .map_err(|_| StateError::Database("a path digest is not 16 bytes".to_owned()))?;
            let index = row.i64("file_index")?;
            let of = PathOf::of_index(index)
                .ok_or_else(|| StateError::Database(format!("file {index} is out of range")))?;
            hits.push((hash, JobId(count(&row, "job_id")?), of));
        }
        if hits.len() > HITS_AT_MOST {
            return Ok(Err(Doubt::TooMany));
        }
    }
    Ok(Ok(hits))
}

fn sharer<D: TorrentDatabase>(db: &D, mut layout: StoredLayout) -> Result<Sharer, String> {
    let sealed = layout.metainfo.take().ok_or("it has no metainfo")?;
    let dir = layout.base().ok_or("it has no folder")?.to_path_buf();
    let metainfo = super::sealed::open_metainfo(db.borrow().encryption_key(), sealed)?;
    let parsed = metainfo::parse(&metainfo)?;
    let base = resolved(&dir);
    let files = Files::new(&parsed.layout, &layout.renamed, base.clone())
        .map_err(|error| error.to_string())?;
    Ok(Sharer {
        dir,
        base,
        names: files.names(),
    })
}

impl Sharer {
    // Whether its file `file` is the one at any of `ours`, spellings of one
    // path whose digest is that file's.
    fn lists<'a>(&self, file: u32, ours: impl Iterator<Item = &'a PathBuf>) -> bool {
        let Some(name) = usize::try_from(file)
            .ok()
            .and_then(|file| self.names.get(file)?.as_ref())
        else {
            return false;
        };
        let (given, found) = (self.dir.join(name), self.base.join(name));
        let ours: Vec<&PathBuf> = ours.collect();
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

// Leaves out of each of `deletions` every file another torrent lists or
// history keeps, and passes a folder of a torrent's own on to one of those
// (`hand_over`): the last of them to go with its files takes both. Where it
// is not known who lists what, every file stays, and is still listed as the
// torrent's (`Deletion::spared`). Never fails: what is not certain stays.
// For a thread that may block.
pub fn spare_shared<D: TorrentDatabase>(db: &D, deletions: &mut [(JobId, &mut Deletion)]) {
    let read = spare_shared_all(db, deletions);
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
) -> Vec<bool> {
    let mut read = Vec::with_capacity(deletions.len());
    for run in deletions.chunks_mut(REMOVALS_AT_ONCE) {
        let paths: Vec<Vec<PathBuf>> = run
            .iter_mut()
            .map(|(job_id, deletion)| asked_of(*job_id, deletion))
            .collect();
        let asks: Vec<Asked<'_>> = run
            .iter()
            .zip(&paths)
            .map(|((job_id, deletion), paths)| Asked {
                job_id: *job_id,
                dir: &deletion.dir,
                paths,
            })
            .collect();
        let shared = each_shared(db, &asks, NONE_GOING);
        drop(asks);
        for (((job_id, deletion), paths), shared) in run.iter_mut().zip(paths).zip(shared) {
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
fn each_shared<D: TorrentDatabase>(
    db: &D,
    asks: &[Asked<'_>],
    going: &BTreeSet<JobId>,
) -> Vec<Result<Shared, Doubt>> {
    match shared_among(db, asks, Listers::Kept { going }) {
        Ok(shared) => shared.into_iter().map(Ok).collect(),
        Err(Doubt::TooMany) if asks.len() > 1 => {
            let (one, other) = asks.split_at(asks.len() / 2);
            let mut shared = each_shared(db, one, going);
            shared.extend(each_shared(db, other, going));
            shared
        }
        Err(doubt) => {
            let again = |doubt: &Doubt| match doubt {
                Doubt::NotIndexed(job_id) => Doubt::NotIndexed(*job_id),
                Doubt::LookupFailed(error) => {
                    Doubt::LookupFailed(StateError::Database(error.to_string()))
                }
                Doubt::TooMany => Doubt::TooMany,
            };
            asks.iter().map(|_| Err(again(&doubt))).collect()
        }
    }
}

fn asked_of(job_id: JobId, deletion: &mut Deletion) -> Vec<PathBuf> {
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
    asked: Vec<PathBuf>,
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
        "files of a removed torrent stay: another torrent or history lists them"
    );
    if let Err(error) = hand_over(job_id, deletion, &asked, &shared) {
        tracing::warn!(job_id = job_id.0, %error, "the folder a removed torrent leaves to another could not be marked as that one's; its own removal will leave the folder on disk");
    }
    let mut at = 0..;
    let mut keep = |_: &PathBuf| at.next().is_some_and(|at| !shared.holds(at));
    deletion.paths.retain(&mut keep);
    deletion.made.retain(&mut keep);
}

// Every one of `asked`, the files of `deletion`, stays.
fn spare_every(deletion: &mut Deletion, asked: Vec<PathBuf>) {
    deletion.spared = asked;
    deletion.paths.clear();
    deletion.made.clear();
}

/// The files history lists for a torrent that is gone, under `dir`.
#[derive(Debug)]
pub struct Left {
    pub job_id: JobId,
    pub dir: PathBuf,
    pub paths: Vec<PathBuf>,
}

/// Which files of each of `left` a torrent stored or another history entry
/// lists, but for the entries `going`, whose own files go too. One lookup for
/// each run of them. For a thread that may block.
pub fn history_shared<D: TorrentDatabase>(
    db: &D,
    left: &[Left],
    going: &BTreeSet<JobId>,
) -> Vec<Result<Shared, Doubt>> {
    let asks: Vec<Asked<'_>> = left
        .iter()
        .map(|left| Asked {
            job_id: left.job_id,
            dir: &left.dir,
            paths: &left.paths,
        })
        .collect();
    asks.chunks(REMOVALS_AT_ONCE)
        .flat_map(|asks| each_shared(db, asks, going))
        .collect()
}

// Has `remove` take what history may of `files`, those a torrent that is
// gone lists under `dir`: all but the ones another lists (`shared`, asked of
// them in their order).
// The folder is then passed on to it, as the removal of the torrent with its
// files would have (`spare_shared`), while the folder's marker names the
// job. After, not before, as the marker `remove` goes by moves with it. For
// a thread that may block.
pub fn remove_unshared<R>(
    job_id: JobId,
    dir: &Path,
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
        "files history lists for a removed torrent stay: another torrent or history entry lists them"
    );
    let paths: Vec<PathBuf> = files.iter().map(|file| PathBuf::from(&file.path)).collect();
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
            dir: dir.to_path_buf(),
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
pub fn torrent_in<D: TorrentDatabase>(db: &D, dir: &Path) -> bool {
    another_in(db, None, dir)
}

// Whether a torrent other than `but` may have files in `dir`: it holds the
// folder or one above it, or something in it that is on disk. What it only
// means to write there is not taken from it. For a thread that may block.
fn another_in<D: TorrentDatabase>(db: &D, but: Option<JobId>, dir: &Path) -> bool {
    match LiveHeld::under_but(db, &[dir.to_path_buf()], but) {
        Ok(held) => {
            held.holds(dir, false)
                || held.paths.iter().any(|path| {
                    let missing = std::fs::symlink_metadata(path)
                        .is_err_and(|error| error.kind() == io::ErrorKind::NotFound);
                    !missing
                })
        }
        Err(error) => {
            tracing::warn!(dir = %dir.display(), %error, "could not read what torrents hold; the folder is taken to hold a torrent's files");
            true
        }
    }
}

// A folder that is not the torrent's by its row, but was handed to it with
// another's files, is its own.
fn own_handed(job_id: JobId, deletion: &mut Deletion) {
    if !deletion.own && output_dir_owner(&deletion.dir) == Some(OutputDirOwner::Job(job_id)) {
        deletion.own = true;
    }
}

/// What a move of a torrent's files leaves to the others that list them:
/// asked before the move, and handed over once it ended.
#[derive(Debug, Default)]
pub struct Leaving {
    pub shares: Shares,
    asked: Vec<PathBuf>,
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
        dir: &Path,
        files: Vec<PathBuf>,
        to: &Path,
        replaces: bool,
    ) -> Self {
        let mut leaving = Self::default();
        let emptied = files.iter().filter_map(|file| file.parent());
        let emptied = emptied.chain([dir]).map(Path::to_path_buf);
        let folders = Protected::read(db, roots, &[job_id], emptied);
        // What the move may replace, by where it is.
        let there: Vec<PathBuf> = match replaces {
            true => files
                .iter()
                .filter_map(|file| Some(to.join(file.strip_prefix(dir).ok()?)))
                .collect(),
            false => Vec::new(),
        };
        let found = shared_paths(db, job_id, dir, &files)
            .and_then(|shared| Ok((shared, shared_paths(db, job_id, to, &there)?)));
        match found {
            Ok((shared, met)) => {
                let of = |shared: &Shared, paths: &[PathBuf]| {
                    shared.files().map(|(at, _)| paths[at].clone()).collect()
                };
                leaving.shares = Shares {
                    copied: of(&shared, &files),
                    kept: of(&met, &there),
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
    pub fn stays<D: TorrentDatabase>(&self, db: &D, job_id: JobId, dir: &Path) -> bool {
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
            && output_dir_owner(&deletion.dir) == Some(OutputDirOwner::Job(job_id))
            && let Err(error) = remove_emptied_output_dir_but(&deletion.dir, job_id, |at| {
                self.shares.folders.keeps(at)
            })
        {
            tracing::debug!(dir = %deletion.dir.display(), %error, "the folder a torrent moved out of stays");
        }
    }
}

/// Torrent `job_id`'s record of what was there before it, made what `now`
/// makes of it. For a thread that may block.
fn set_adopted<D: TorrentDatabase>(
    db: &D,
    job_id: JobId,
    now: impl Fn(Adopted) -> Adopted,
) -> Result<(), StateError> {
    db.hand_over_files(&[job_id], |_, adopted| now(adopted))
}

/// Of the files down as there before torrent `job_id`, at `base`, those
/// that are gone since they were looked for: another torrent, removed with
/// them before this one was stored, deleted them. What this one writes
/// there is its own. `all` names every file of it as its metainfo does, and
/// as it is on disk.
/// Once it is stored nothing deletes one unseen (`file_paths::leaving_tx`),
/// so one look after that settles it. For a thread that may block.
pub fn drop_gone<D: TorrentDatabase>(
    db: &D,
    job_id: JobId,
    base: &Path,
    adopted: &Adopted,
    all: impl FnOnce() -> Vec<(String, String)>,
) -> Result<(), StateError> {
    let there = |name: &str| {
        files::relative(name).map_or(true, |name| {
            std::fs::symlink_metadata(base.join(name)).is_ok()
        })
    };
    let (names, gone): (Vec<String>, HashSet<String>) = match adopted.all_files {
        true => {
            let all = all();
            let gone = all.iter().filter(|(_, now)| !there(now));
            let gone = gone.map(|(name, _)| name.clone()).collect();
            (all.into_iter().map(|(name, _)| name).collect(), gone)
        }
        false => {
            let gone = adopted.files.iter().filter(|name| !there(name));
            (adopted.files.clone(), gone.cloned().collect())
        }
    };
    if gone.is_empty() {
        return Ok(());
    }
    set_adopted(db, job_id, |now| Adopted {
        all_files: false,
        files: match now.all_files {
            true => names.clone(),
            false => now.files,
        }
        .into_iter()
        .filter(|name| !gone.contains(name))
        .collect(),
        dirs: now.dirs,
    })
}

// Torrent `job_id`, going with what `deletion` takes, leaves the files of
// `shared`, places in `asked`, to those that list them: a folder of its own
// takes the marker of one whose files are in it, which is what lets the
// folder go once it is empty.
fn hand_over(
    job_id: JobId,
    deletion: &Deletion,
    asked: &[PathBuf],
    shared: &Shared,
) -> io::Result<()> {
    if !deletion.own || output_dir_owner(&deletion.dir) != Some(OutputDirOwner::Job(job_id)) {
        return Ok(());
    }
    let its: HashSet<&PathBuf> = deletion.paths.iter().chain(&deletion.made).collect();
    let root = key_of(&resolved(&deletion.dir));
    // A torrent stored takes it before a history entry does.
    let listing = shared
        .files()
        .filter(|(at, _)| its.contains(&asked[*at]))
        .flat_map(|(_, by)| by.iter().map(|file| file.job_id))
        .collect::<BTreeSet<_>>();
    let keeping = shared
        .kept
        .iter()
        .filter(|(at, _)| its.contains(&asked[**at]))
        .flat_map(|(_, by)| by.iter().copied())
        .collect::<BTreeSet<_>>();
    let next = listing.into_iter().chain(keeping).find(|other| {
        shared
            .folders
            .get(other)
            .is_some_and(|folder| key_of(folder) == root)
    });
    if let Some(next) = next {
        mark_weaver_owned_output_dir(&deletion.dir, next)?;
    }
    Ok(())
}
