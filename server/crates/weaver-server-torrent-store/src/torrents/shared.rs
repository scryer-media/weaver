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
// A torrent being removed lists nothing. Where the answer is not known
// (`Doubt`) the caller takes every file as shared.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};

use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::{
    SqlArg, SqlRuntime, StoreDatastore, max_rows_for_engine,
};
use weaver_server_jobs::jobs::working_dir::{
    OutputDirOwner, mark_weaver_owned_output_dir, output_dir_owner, remove_emptied_output_dir,
};

use super::file_index::{IndexedFile, backfill_place};
use super::file_paths::{BACKFILL_KEY, PathHash, PathOf, StoredLayout, path_hash, stored_layouts};
use super::files::{self, Files};
use super::history_persistence::HistoryFile;
use super::metainfo;
use super::model::Adopted;
use super::persistence::{TorrentsPersistenceHandOverInternalQueries, stored};
use super::queries::{TorrentDatabase, count};
use super::relocate::{Shares, key_of};
use super::service::{Deletion, LiveHeld, resolved};

// Who lists a file at one of the paths asked for, other than the torrent
// asked about: a range of the path index for each.
pub const LISTED_SQL: &str = "SELECT p.path_hash AS path_hash, p.job_id AS job_id, p.file_index AS file_index \
       FROM torrent_file_paths p JOIN torrents t ON t.job_id = p.job_id \
      WHERE p.path_hash IN ({among}) AND p.job_id <> {} AND t.retiring IS NULL \
      LIMIT {}";

// A torrent the pass over the path rows has not reached that may list any
// file: the asked one, or one not being removed.
pub const UNINDEXED_SQL: &str = "SELECT m.job_id AS job_id \
       FROM torrent_metainfo m JOIN torrents t ON t.job_id = m.job_id \
      WHERE m.job_id > {} AND COALESCE(t.files_dir, t.storage_dir) IS NOT NULL \
        AND (t.retiring IS NULL OR t.job_id = {}) \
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
/// but its own files do not read, so it could not be confirmed.
#[derive(Debug, Default)]
pub struct Shared {
    files: BTreeMap<usize, Vec<IndexedFile>>,
    // The torrents that list any, for a hand-over.
    sharers: HashMap<JobId, Sharer>,
}

impl Shared {
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    pub fn holds(&self, at: usize) -> bool {
        self.files.contains_key(&at)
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
#[derive(Debug)]
struct Sharer {
    // The folder its files are in, as its row has it and as the filesystem
    // spells it.
    dir: PathBuf,
    base: PathBuf,
    names: std::sync::Arc<Vec<Option<PathBuf>>>,
    originals: Vec<Option<PathBuf>>,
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
/// lists. One lookup by the paths' digests, then the layouts of the torrents
/// that hit, each read and resolved once. Reads the filesystem: for a thread
/// that may block.
pub fn shared_paths<D: TorrentDatabase>(
    db: &D,
    job_id: JobId,
    dir: &Path,
    paths: &[PathBuf],
) -> Result<Shared, Doubt> {
    shared_among(db, Some(job_id), &[(dir, paths)])
}

/// The same of the files under each of several folders, in the one lookup,
/// each by its place in all of them one folder's after another's. With no
/// torrent they are of, any that lists one counts.
pub fn shared_among<D: TorrentDatabase>(
    db: &D,
    of: Option<JobId>,
    under: &[(&Path, &[PathBuf])],
) -> Result<Shared, Doubt> {
    let paths: Vec<&PathBuf> = under.iter().flat_map(|(_, paths)| *paths).collect();
    if paths.is_empty() {
        return Ok(Shared::default());
    }
    // Each path as given and with its folder as the filesystem spells it,
    // as the rows were written.
    let mut spelled: Vec<Option<PathBuf>> = Vec::with_capacity(paths.len());
    for (dir, paths) in under {
        let base = resolved(dir);
        spelled.extend(paths.iter().map(|path| {
            let found = base.join(path.strip_prefix(dir).ok()?);
            (found != *path).then_some(found)
        }));
    }
    let mut asked: HashMap<PathHash, Vec<usize>> = HashMap::with_capacity(paths.len());
    for (at, (path, spelled)) in paths.iter().zip(&spelled).enumerate() {
        let given = path_hash(path);
        asked.entry(given).or_default().push(at);
        if let Some(found) = spelled.as_deref().map(path_hash)
            && found != given
        {
            asked.entry(found).or_default().push(at);
        }
    }
    // The folders the paths are in, each once: a torrent whose files do not
    // read may list any file under its own.
    let mut folders: HashMap<&Path, PathHash> = HashMap::new();
    for path in paths.iter().copied().chain(spelled.iter().flatten()) {
        for folder in path.ancestors().skip(1) {
            // Those above one already met were met with it.
            if folders.contains_key(folder) {
                break;
            }
            folders.insert(folder, path_hash(folder));
        }
    }
    // No torrent has the id -1.
    let id = of.map_or(Ok(-1), |job_id| stored(job_id.0))?;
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
        .run_sql_blocking_read(async move { listed(&datastore, id, &hashes).await })??;

    let mut by_torrent: BTreeMap<JobId, Vec<(PathHash, u32)>> = BTreeMap::new();
    let mut unread: HashSet<PathHash> = HashSet::new();
    for (hash, other, of) in hits {
        match of {
            // A folder's digest a file has too is that file's alone.
            PathOf::File(file) if asked.contains_key(&hash) => {
                by_torrent.entry(other).or_default().push((hash, file));
            }
            PathOf::Folder => {
                unread.insert(hash);
            }
            // What unpacking placed is a leaving torrent's, which lists
            // nothing.
            PathOf::File(_) | PathOf::Unpacked(_) => {}
        }
    }
    let mut shared = Shared::default();
    if !unread.is_empty() {
        let unread: HashSet<&Path> = folders
            .iter()
            .filter(|(_, hash)| unread.contains(*hash))
            .map(|(folder, _)| *folder)
            .collect();
        for (at, (path, spelled)) in paths.iter().zip(&spelled).enumerate() {
            let under = |path: &Path| path.ancestors().skip(1).any(|at| unread.contains(at));
            if under(path) || spelled.as_deref().is_some_and(under) {
                shared.files.entry(at).or_default();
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
                for &at in asked.get(&hash).into_iter().flatten() {
                    let Some(sharer) = &sharer else {
                        shared.files.entry(at).or_default();
                        continue;
                    };
                    let ours = [Some(paths[at]), spelled[at].as_ref()];
                    if sharer.lists(file, ours.into_iter().flatten()) {
                        shared.files.entry(at).or_default().push(IndexedFile {
                            job_id: *other,
                            file,
                        });
                    }
                }
            }
            if let Some(sharer) = sharer {
                shared.sharers.insert(*other, sharer);
            }
        }
    }
    Ok(shared)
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
        originals: files.originals().to_vec(),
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

// Leaves out of `deletion` every file another torrent lists, and passes
// what this torrent would have deleted on to those that list it, so the
// last of them to go with its files takes it. Where it is not known who
// lists what, every file stays, and is still listed as the torrent's
// (`Deletion::spared`). Never fails: what is not certain stays. For a
// thread that may block.
pub fn spare_shared<D: TorrentDatabase>(db: &D, job_id: JobId, deletion: &mut Deletion) {
    own_handed(job_id, deletion);
    let asked: Vec<PathBuf> = deletion
        .paths
        .iter()
        .chain(&deletion.made)
        .cloned()
        .collect();
    let shared = match shared_paths(db, job_id, &deletion.dir, &asked) {
        Ok(shared) if shared.is_empty() => return,
        Ok(shared) => shared,
        Err(doubt) => {
            tracing::warn!(job_id = job_id.0, %doubt, files = asked.len(), "a removed torrent's files stay: another torrent may list them");
            deletion.spared = asked;
            deletion.paths.clear();
            deletion.made.clear();
            return;
        }
    };
    tracing::info!(
        job_id = job_id.0,
        files = shared.files.len(),
        "files of a removed torrent stay: another torrent lists them"
    );
    if let Err(error) = hand_over(db, job_id, deletion, &asked, &shared) {
        tracing::warn!(job_id = job_id.0, %error, "the files a removed torrent leaves to another could not be recorded as that one's; its own removal will leave them on disk");
    }
    let mut at = 0..;
    let mut keep = |_: &PathBuf| at.next().is_some_and(|at| !shared.holds(at));
    deletion.paths.retain(&mut keep);
    deletion.made.retain(&mut keep);
}

// Whether it is known which of `files`, those a torrent that is gone lists
// under `dir`, a torrent still stored lists. For a thread that may block.
pub fn settled<D: TorrentDatabase>(
    db: &D,
    job_id: JobId,
    dir: &Path,
    files: &[HistoryFile],
) -> Result<(), Doubt> {
    shared_paths(db, job_id, dir, &listed_paths(files)).map(drop)
}

fn listed_paths(files: &[HistoryFile]) -> Vec<PathBuf> {
    files.iter().map(|file| PathBuf::from(&file.path)).collect()
}

// Has `remove` take what history may of `files`, those a torrent that is
// gone lists under `dir`: all but the ones a torrent still stored lists.
// Those are then passed on to it, as the removal of the torrent with its
// files would have (`spare_shared`), while the folder's marker names the
// job: without it they were not history's to remove. After, not before, as
// the marker `remove` goes by moves with them. For a thread that may block.
pub fn remove_unshared<D: TorrentDatabase, R>(
    db: &D,
    job_id: JobId,
    dir: &Path,
    files: Vec<HistoryFile>,
    remove: impl FnOnce(&[HistoryFile]) -> R,
) -> Result<R, Doubt> {
    let paths = listed_paths(&files);
    let shared = shared_paths(db, job_id, dir, &paths)?;
    if shared.is_empty() {
        return Ok(remove(&files));
    }
    tracing::info!(
        job_id = job_id.0,
        files = shared.files.len(),
        "files history lists for a removed torrent stay: another torrent lists them"
    );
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
        if let Err(error) = hand_over(db, job_id, &left, &paths, &shared) {
            tracing::warn!(job_id = job_id.0, %error, "the files history leaves to another torrent could not be recorded as that one's; its own removal will leave them on disk");
        }
    }
    Ok(removed)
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
    if !deletion.own
        && !deletion.kept_dirs.contains(&deletion.dir)
        && output_dir_owner(&deletion.dir) == Some(OutputDirOwner::Job(job_id))
    {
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
        job_id: JobId,
        dir: &Path,
        files: Vec<PathBuf>,
        to: &Path,
        replaces: bool,
    ) -> Self {
        let mut leaving = Self::default();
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
                };
                leaving.shared = Some(shared);
            }
            Err(doubt) => {
                tracing::warn!(job_id = job_id.0, %doubt, files = files.len(), "a moved torrent's files are copied and stay where they were: another torrent may list them");
                leaving.shares = Shares {
                    copied: files.iter().cloned().collect(),
                    kept: there.into_iter().collect(),
                };
            }
        }
        leaving.asked = files;
        leaving
    }

    /// Whether the folder `dir` of torrent `job_id`'s own cannot move whole:
    /// another torrent has files in it, these or others, or may have. For a
    /// thread that may block.
    pub fn stays<D: TorrentDatabase>(&self, db: &D, job_id: JobId, dir: &Path) -> bool {
        !self.shares.copied.is_empty() || another_in(db, Some(job_id), dir)
    }

    /// The torrent's files are elsewhere now: what it would have deleted
    /// where they were, `deletion`, and another lists there, is that one's
    /// from now on, as when the torrent goes with its files; and a folder
    /// of its own that holds nothing more goes.
    pub fn left<D: TorrentDatabase>(&self, db: &D, job_id: JobId, mut deletion: Deletion) {
        own_handed(job_id, &mut deletion);
        if let Some(shared) = &self.shared
            && !shared.is_empty()
            && let Err(error) = hand_over(db, job_id, &deletion, &self.asked, shared)
        {
            tracing::warn!(job_id = job_id.0, %error, "the files a moved torrent leaves to another could not be recorded as that one's; its own removal will leave them on disk");
        }
        if deletion.own
            && output_dir_owner(&deletion.dir) == Some(OutputDirOwner::Job(job_id))
            && let Err(error) = remove_emptied_output_dir(&deletion.dir, job_id)
        {
            tracing::debug!(dir = %deletion.dir.display(), %error, "the folder a torrent moved out of stays");
        }
    }
}

/// `adopted`, what was there before a torrent whose files its metainfo
/// names `originals`, less the files `mine`: copies made for it, or files
/// handed to it.
pub fn less(
    adopted: Adopted,
    originals: &[Option<PathBuf>],
    mine: impl IntoIterator<Item = impl AsRef<Path>>,
) -> Adopted {
    let mine: HashSet<PathBuf> = mine
        .into_iter()
        .map(|name| name.as_ref().to_path_buf())
        .collect();
    if mine.is_empty() {
        return adopted;
    }
    let there: Vec<String> = match adopted.all_files {
        true => originals
            .iter()
            .flatten()
            .map(|name| files::slashed(name))
            .collect(),
        false => adopted.files,
    };
    Adopted {
        all_files: false,
        files: there
            .into_iter()
            .filter(|name| files::relative(name).map_or(true, |name| !mine.contains(&name)))
            .collect(),
        dirs: adopted.dirs,
    }
}

/// Torrent `job_id`'s record of what was there before it, made what `now`
/// makes of it. For a thread that may block.
pub fn set_adopted<D: TorrentDatabase>(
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

// A torrent added where another's files are has them down as there before
// it, and never deletes them. Once the torrent that made them goes with its
// files, they are the ones left's: each such torrent's row stops naming
// them, and the folders made for them, as there before it, and a folder of
// the leaving torrent's own takes the marker of one whose files are in it.
fn hand_over<D: TorrentDatabase>(
    db: &D,
    job_id: JobId,
    deletion: &Deletion,
    asked: &[PathBuf],
    shared: &Shared,
) -> Result<(), StateError> {
    // A file that was there before this torrent too is not its to hand.
    let its: HashSet<&PathBuf> = deletion.paths.iter().chain(&deletion.made).collect();
    let mut handed: BTreeMap<JobId, HashSet<u32>> = BTreeMap::new();
    for (_, by) in shared.files().filter(|(at, _)| its.contains(&asked[*at])) {
        for file in by {
            handed.entry(file.job_id).or_default().insert(file.file);
        }
    }
    if handed.is_empty() {
        return Ok(());
    }
    // The folders this torrent made, by the key a disk that folds names
    // gives them.
    let root = resolved(&deletion.dir);
    let made: HashSet<String> = deletion
        .paths
        .iter()
        .chain(&deletion.made)
        .flat_map(|path| path.ancestors().skip(1))
        .filter(|folder| folder.starts_with(&deletion.dir))
        .filter(|folder| deletion.own || *folder != deletion.dir)
        .filter(|folder| !deletion.kept_dirs.contains(*folder))
        .filter_map(|folder| Some(root.join(folder.strip_prefix(&deletion.dir).ok()?)))
        .collect::<BTreeSet<_>>()
        .iter()
        .map(|folder| key_of(folder))
        .collect();
    let ids: Vec<JobId> = handed.keys().copied().collect();
    db.hand_over_files(&ids, |other, adopted| {
        let (Some(sharer), Some(files)) = (shared.sharers.get(&other), handed.get(&other)) else {
            return adopted;
        };
        sharer.taking(adopted, files, &made)
    })?;
    // The marker is what lets a torrent's own folder go once it is empty.
    if !deletion.own || !made.contains(&key_of(&root)) {
        return Ok(());
    }
    if output_dir_owner(&deletion.dir) != Some(OutputDirOwner::Job(job_id)) {
        return Ok(());
    }
    let next = ids.iter().find(|other| {
        shared
            .sharers
            .get(other)
            .is_some_and(|sharer| key_of(&sharer.base) == key_of(&root))
    });
    if let Some(next) = next {
        mark_weaver_owned_output_dir(&deletion.dir, *next)?;
    }
    Ok(())
}

impl Sharer {
    // `adopted`, what was there before this torrent, less its files `files`
    // and the folders of `made`.
    fn taking(&self, adopted: Adopted, files: &HashSet<u32>, made: &HashSet<String>) -> Adopted {
        let taken = files
            .iter()
            .filter_map(|file| self.originals.get(usize::try_from(*file).ok()?)?.as_deref());
        let mut adopted = less(adopted, &self.originals, taken);
        adopted.dirs.retain(|folder| {
            let at = match folder.is_empty() {
                true => self.base.clone(),
                false => self.base.join(folder),
            };
            !made.contains(&key_of(&at))
        });
        adopted
    }
}
