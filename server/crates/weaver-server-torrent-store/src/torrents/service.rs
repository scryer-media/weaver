// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a removed torrent leaves behind in history: the files a deletion
//! of it removes, what live torrents still hold, and the retiring rows a
//! start finishes. The torrent client lives in weaver-server-torrents.

use crate::torrents::files::Files;
use crate::torrents::history_persistence::HistoryFile;
use crate::torrents::history_persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::metainfo;
use crate::torrents::persistence::TorrentsPersistenceLiveHeldPathsInternalQueries;
use crate::torrents::protected::{Protected, Roots, emptied_by};
use crate::torrents::queries::TorrentDatabase;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_disk::operations::disk::beneath::{BeneathError, Holding};
use weaver_server_disk::store::{
    Cause, Disk, DiskError, EntryKind, Location, LocationRef, Named, Result as DiskResult, Stat,
};

// What a deletion of a torrent's files removes: see `written_paths`.
#[derive(Debug, Default)]
pub struct Deletion {
    // The job whose marker on `dir` or `claimed` lets that folder go once
    // the marker is all it holds.
    pub owner: Option<JobId>,
    // The torrent's own files, each removed only as a file.
    pub paths: Vec<Location>,
    // What its job made of them: unpacked files, each removed only while
    // its name holds a regular file. A folder or a link found there is not
    // what the job placed, and stays.
    pub made: Vec<Location>,
    // The directory the files are in; none for a torrent never placed.
    pub dir: Option<Location>,
    // Whether that directory is the torrent's own, to go once empty.
    pub own: bool,
    // The folder claimed for the torrent beside a shared one, to go once
    // empty.
    pub claimed: Option<Location>,
    // The torrent's unpacking directory, under its root, removed whole only
    // while its marker names the torrent's job.
    pub work: Option<(Location, Location, JobId)>,
    // The folder made for the torrent to download in before it moves,
    // removed once it is empty and only while its marker names `owner`.
    pub download_dir: Option<Location>,
    // The files left out of it because another torrent may list them: they
    // stay on disk, and stay listed as the torrent's.
    pub spared: Vec<Location>,
    // The folder its files are in leads elsewhere than when they were written:
    // none of what is there is its own, and nothing there is taken or listed.
    pub elsewhere: bool,
}

impl Deletion {
    // Nothing in the folder its files were in is its own any more.
    pub fn leads_elsewhere(&mut self) {
        self.paths.clear();
        self.made.clear();
        self.dir = None;
        self.own = false;
        self.elsewhere = true;
    }

    // The torrent is going, and what is left in its folders is kept: none
    // reads as left by a placement that never ended.
    pub fn finish_dirs(&self) {
        let Some(owner) = self.owner else {
            return;
        };
        let own = self.dir.iter().filter(|_| self.own);
        for dir in self.claimed.iter().chain(own) {
            finish_dir(dir, owner);
        }
    }
}

// The mark of an unfinished folder taken off `dir`, one of `job_id`'s
// (`finish_output_dir`).
pub(crate) fn finish_dir(dir: &Location, job_id: JobId) {
    if let Err(error) = weaver_server_jobs::jobs::working_dir::finish_output_dir(dir, job_id) {
        tracing::warn!(job_id = job_id.0, dir = %dir, %error, "a kept folder still has the mark of an unfinished one");
    }
}

/// Whose folder a torrent's files are in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilesFolder {
    /// The torrent's own, to go once empty.
    Own,
    /// One it shares, which stays however empty.
    Shared {
        /// The folder claimed for the torrent beside it, if one was.
        claimed: Option<Location>,
    },
}

impl FilesFolder {
    /// By the folders the torrent's row names.
    pub fn of(storage_dir: Option<&str>, files_dir: Option<&str>) -> Self {
        match files_dir {
            None => Self::Own,
            Some(_) => Self::Shared {
                claimed: storage_dir.map(Location::from_text),
            },
        }
    }

    // Whether it is the torrent's own, and the folder claimed beside it.
    fn parts(self) -> (bool, Option<Location>) {
        match self {
            Self::Own => (true, None),
            Self::Shared { claimed } => (false, claimed),
        }
    }
}

// What a deletion of the files takes: each listed file, whoever made it, by
// the name it has now, and each of `outputs`, in the directory the files are
// in, which is `folder`.
pub fn deletion(files: &Files, outputs: &[String], folder: FilesFolder) -> Deletion {
    let (own, claimed) = folder.parts();
    let dir = files.dir();
    let names = files.names();
    let paths = names.iter().flatten().map(|name| dir.join(name)).collect();
    let made = outputs.iter().map(|output| dir.join(output)).collect();
    Deletion {
        owner: None,
        paths,
        made,
        own,
        dir: Some(dir),
        claimed,
        work: None,
        download_dir: None,
        spared: Vec::new(),
        elsewhere: false,
    }
}

// [`history_files`], on the calling thread.
pub fn listed_files(deletion: &Deletion) -> Vec<HistoryFile> {
    {
        let listed = deletion.paths.iter().map(|path| (path.clone(), false));
        // An unpacked file is listed only while its name holds a regular
        // file: a folder or a link there is someone else's.
        let made = deletion
            .made
            .iter()
            .chain(&deletion.spared)
            .filter(|path| is_file(path))
            .map(|path| (path.clone(), false));
        let work = deletion.work.as_ref().and_then(|(root, work, job_id)| {
            let owned = weaver_server_jobs::jobs::working_dir::working_dir_owner(root, work)
                .is_ok_and(|owner| owner == Some(*job_id));
            owned.then(|| (work.clone(), true))
        });
        listed
            .chain(made)
            .chain(work)
            .filter(|(path, _)| entry(path).is_ok())
            .map(|(path, whole)| HistoryFile {
                path: path.to_string(),
                whole,
            })
            .collect()
    }
}

// Start-up, and the retry of what it left: each torrent a removal left
// retiring finishes its removal from its row. One whose removal asked for
// its files has them deleted as a live removal deletes them, from its
// metainfo and what unpacking placed, but for each file another torrent
// lists (`shared::spare_shared`); one that kept them lists them, its
// kept unpacking folder with them, so the sweep leaves it. Each comes back
// with its history row, built from its torrents row (`RetiringRow`), and the
// files that row lists. When what others list does not read, those that
// would delete stay retiring for the next try. Reads and deletes on the
// calling thread: run off the runtime.
pub fn finish_retiring<D: TorrentDatabase + 'static>(
    db: &D,
    roots: Roots<'_>,
) -> Result<Vec<crate::torrents::history_persistence::RetiringHistory>, StateError> {
    let rows = db.retiring_torrents()?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut planned: Vec<_> = rows
        .into_iter()
        .map(|row| {
            let deletion = retiring_deletion(&row, roots.work);
            (row, deletion)
        })
        .collect();
    // What another torrent lists is asked for all of them before any file
    // goes; one whose question failed stays retiring too. Every one that keeps
    // its files is still stored as it is asked, and lists them.
    let mut going: Vec<(JobId, &mut Deletion)> = planned
        .iter_mut()
        .filter(|(row, _)| row.delete_files)
        .map(|(row, deletion)| (row.job_id, deletion))
        .collect();
    for (_, deletion) in &mut going {
        spare_linked(deletion);
    }
    let mut read = super::shared::spare_shared_all(db, &mut going, &super::shared::Kept::default())
        .into_iter();
    planned.retain(|(row, _)| !row.delete_files || read.next().unwrap_or(false));
    let emptied = planned
        .iter()
        .filter(|(row, _)| row.delete_files)
        .flat_map(|(_, deletion)| emptied_by(deletion));
    let protected = Protected::read(db, roots, &[], emptied);
    Ok(finish_planned(planned, &protected))
}

// Each of `planned` ended: its files deleted where its removal asked for
// that, and what it leaves listed.
fn finish_planned(
    planned: Vec<(crate::torrents::history_persistence::RetiringRow, Deletion)>,
    protected: &Protected,
) -> Vec<crate::torrents::history_persistence::RetiringHistory> {
    let mut finished = Vec::with_capacity(planned.len());
    for (row, deletion) in planned {
        if row.delete_files {
            delete_written(&deletion, protected);
        }
        deletion.finish_dirs();
        finished.push((row.job_id, row.history, row.status, listed_files(&deletion)));
    }
    finished
}

// What a retiring torrent's removal takes, from its row (`written_paths`
// for a live one): its files by its metainfo under the folder they are in,
// and what unpacking placed; its unpacking folder by its marker. One whose
// metainfo does not read takes no file, and one with no folder takes only
// its unpacking folder.
fn retiring_deletion(
    row: &crate::torrents::history_persistence::RetiringRow,
    work: &Location,
) -> Deletion {
    let job_id = row.job_id;
    let folder = FilesFolder::of(row.storage_dir.as_deref(), row.files_dir.as_deref());
    let base = row.files_dir.as_deref().or(row.storage_dir.as_deref());
    let files = match (row.metainfo.as_deref(), base) {
        (Some(bytes), Some(base)) => match metainfo::parse(bytes) {
            Ok(parsed) => Files::new(&parsed.layout, &row.renamed, Location::from_text(base))
                .map_err(|error| tracing::warn!(job_id = job_id.0, error = %error, "a removed torrent's files do not read; they stay"))
                .ok(),
            Err(error) => {
                tracing::warn!(job_id = job_id.0, error = %error, "a removed torrent's metainfo does not read; its files stay");
                None
            }
        },
        _ => None,
    };
    let mut deletion = match files {
        Some(files) => deletion(&files, &row.outputs, folder),
        None => Deletion {
            dir: base.map(Location::from_text),
            claimed: folder.parts().1,
            ..Deletion::default()
        },
    };
    deletion.owner = Some(job_id);
    deletion.work = Some((work.clone(), unpacking_dir(work, job_id), job_id));
    deletion.download_dir = row.download_dir.as_deref().map(Location::from_text);
    if base
        .is_some_and(|base| folder_changed(&Location::from_text(base), row.resolved_dir.as_deref()))
    {
        deletion.leads_elsewhere();
    }
    deletion
}

// Leaves out of `deletion` every file of a folder that is a link: a start
// follows none, as a removal from history does not.
fn spare_linked(deletion: &mut Deletion) {
    // With no folder there is no file to spare.
    let linked = deletion
        .dir
        .as_ref()
        .is_some_and(|dir| entry(dir).is_ok_and(|found| found.is_link()));
    if linked {
        deletion.paths.clear();
        deletion.made.clear();
        deletion.own = false;
    }
}

// The one check that a removal under a torrent's folder does not leave it
// through a link (`SECURITY.md`, "Deletes are narrow"): whether a folder
// between `dir` and a path is a link. Each folder is read once, never
// followed. `dir` itself is not judged here.
pub struct Links<'a> {
    dir: &'a Location,
    seen: HashMap<Location, bool>,
    // The folder being asked about, its room used again for the next.
    at: Location,
}

impl<'a> Links<'a> {
    pub fn under(dir: &'a Location) -> Self {
        Self {
            dir,
            seen: HashMap::new(),
            at: Location::local(""),
        }
    }

    // Whether a folder above `path`, inside the folder, is a link.
    pub fn above(&mut self, path: &Location) -> bool {
        let Self { dir, seen, at } = self;
        at.clone_from(path);
        while at.pop() && *at != **dir && at.lies_in(dir) {
            let linked = match seen.get(at) {
                Some(linked) => *linked,
                None => {
                    let linked = entry(at).is_ok_and(|found| found.is_link());
                    seen.insert(at.clone(), linked);
                    linked
                }
            };
            if linked {
                return true;
            }
        }
        false
    }
}

// A look at what holds the name `path`, never following a link.
fn entry(path: &Location) -> DiskResult<Stat> {
    Disk::local().stat_entry_blocking(path)
}

// Whether `path` holds a regular file, never following a link.
fn is_file(path: &Location) -> bool {
    entry(path).is_ok_and(|found| found.is_plain_file())
}

// `path` with every link on it followed, as the filesystem spells it.
fn canonical(path: LocationRef<'_>) -> Option<Location> {
    Disk::local().canonicalize_blocking(path).ok()
}

// `path` as the filesystem spells it, so two spellings of one place (through
// a link, or in another case where the filesystem ignores case) are one:
// the whole of it resolved when it is there and not a link; a link at its
// end kept, not followed, under its folder resolved; and a part that is not
// there yet as given, under the deepest folder of it that is.
// A share spells no name back: a place on one is its own key.
pub fn held_key(path: &Location) -> Location {
    if path.share_key().is_some() {
        return path.clone();
    }
    if entry(path).is_ok_and(|found| !found.is_link())
        && let Some(found) = canonical(path.view())
    {
        return found;
    }
    under_resolved(path.view())
}

// `path` resolved, links and all, as far as it is there, and the rest as
// given: a folder's own spelling, a link to it included.
pub fn resolved<'a>(path: impl Into<LocationRef<'a>>) -> Location {
    let path = path.into();
    canonical(path).unwrap_or_else(|| under_resolved(path))
}

// Where the folder a torrent's files are in leads, as its row keeps it: none
// when it is not there, and for a place on a share, where no link is followed.
pub fn recorded_folder(dir: &Location) -> Option<String> {
    if dir.share_key().is_some() {
        return None;
    }
    canonical(dir.view()).map(Location::into_text)
}

// Whether `dir` leads elsewhere than `recorded`, a folder's path as
// `recorded_folder` gave it: not when none is, nor when it is not there.
pub fn folder_changed(dir: &Location, recorded: Option<&str>) -> bool {
    recorded.is_some_and(|recorded| recorded_folder(dir).is_some_and(|leads| leads != recorded))
}

// `path`'s folder resolved, links and all, as far as it is there, and the
// rest as given.
fn under_resolved(path: LocationRef<'_>) -> Location {
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) if !parent.is_nowhere() => resolved(parent).join(name),
        _ => path.to_location(),
    }
}

// The first part of each of `names`, paths relative to a torrent's folder;
// None when one names the folder itself.
pub fn held_tops<'a>(names: impl IntoIterator<Item = &'a str>) -> Option<BTreeSet<String>> {
    names
        .into_iter()
        .map(|name| {
            Path::new(name).components().find_map(|part| match part {
                std::path::Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
                _ => None,
            })
        })
        .collect()
}

// What a torrent holds where its files are (`torrent_held_paths`), through
// any link to its folders: under the folder its files are in, the first
// part of each of its files' and outputs' paths (`tops`), or that whole
// folder while they are not known, and the folder claimed for it when its
// files lie elsewhere. A part there now is held as the filesystem spells
// it ([`held_key`]: its case and form on disk, which an adopted folder may
// spell otherwise than the metainfo); one not there yet is held as the
// metainfo writes it, the name the torrent creates it by. Reads the
// filesystem: run off the runtime.
pub fn held_of(
    storage_dir: Option<&str>,
    files_dir: Option<&str>,
    tops: Option<&BTreeSet<String>>,
) -> Vec<String> {
    let Some(base) = files_dir.or(storage_dir) else {
        return Vec::new();
    };
    // The folders resolved whole: a save path given through a link holds
    // what lies where it leads.
    let base = resolved(&Location::from_text(base));
    let mut held: Vec<Location> = match tops {
        Some(tops) => tops.iter().map(|top| held_key(&base.join(top))).collect(),
        None => vec![base],
    };
    if let (Some(storage), Some(files)) = (storage_dir, files_dir)
        && storage != files
    {
        held.push(resolved(&Location::from_text(storage)));
    }
    held.iter().map(Location::to_string).collect()
}

// The paths live torrents hold under the folders history removes from, as
// [`held_key`] spells them, with every folder above each, so a listed
// folder that goes whole is known to hold one.
#[derive(Debug, Default)]
pub struct LiveHeld {
    pub paths: HashSet<Location>,
    pub above: HashSet<Location>,
}

impl LiveHeld {
    // What the live torrents hold under `dirs`, in one read for every
    // folder of the call (`live_held_paths`), never a torrent's metainfo.
    // Each folder is asked for as the filesystem spells it and as given:
    // the rows an upgrade seeds hold a torrent's folder as its row typed it,
    // until its first start writes them again as the filesystem spells
    // them. Reads the filesystem: run off the runtime.
    pub fn under<D: TorrentDatabase>(db: &D, dirs: &[Location]) -> Result<Self, StateError> {
        Self::under_but(db, dirs, None)
    }

    // `under`, but for what torrent `but` holds.
    pub fn under_but<D: TorrentDatabase>(
        db: &D,
        dirs: &[Location],
        but: Option<JobId>,
    ) -> Result<Self, StateError> {
        let mut keys: Vec<Location> = dirs.iter().map(held_key).collect();
        keys.extend(dirs.iter().cloned());
        keys.sort();
        keys.dedup();
        let mut held = Self::default();
        let mut above = Location::local("");
        for path in db.live_held_paths(&keys, but)? {
            above.clone_from(&path);
            while above.pop() {
                if !held.above.contains(&above) {
                    held.above.insert(above.clone());
                }
            }
            held.paths.insert(path);
        }
        Ok(held)
    }

    // Whether any torrent, one a removal left retiring too, holds `dir`,
    // something under it or a folder above it (`under`).
    pub fn any_under<D: TorrentDatabase>(db: &D, dir: &Location) -> Result<bool, StateError> {
        let keys = [held_key(dir), dir.clone()];
        Ok(!db.held_paths(&keys)?.is_empty())
    }

    // Whether a live torrent holds `path`, is in it, or, for one that goes
    // `whole`, holds anything in it, by the path as the filesystem spells it
    // or as given (`under`).
    pub fn holds(&self, path: &Location, whole: bool) -> bool {
        if self.paths.is_empty() {
            return false;
        }
        let key = held_key(path);
        let mut at = Location::local("");
        [&key, path].into_iter().any(|path| {
            at.clone_from(path);
            loop {
                if self.paths.contains(&at) {
                    return true;
                }
                if !at.pop() {
                    return whole && self.above.contains(path);
                }
            }
        })
    }
}

// What an archive from history, or a delete with files, did with what a
// torrent's job listed: how many paths were there and went, and the folders
// it left because nothing proves Weaver may remove from them. `elsewhere` is
// of a folder that leads elsewhere than when the files were written, which
// nothing was removed from.
#[derive(Debug, Default)]
pub struct ListedRemoval {
    pub removed: usize,
    pub not_managed: Vec<Location>,
    pub elsewhere: bool,
}

// Whether `at` names a place from a root: every place on a share does.
pub(super) fn named_whole<'a>(at: impl Into<LocationRef<'a>>) -> bool {
    at.into().local_path().is_none_or(Path::is_absolute)
}

// Whether a part of `at` climbs or stands still. A place on a share holds no
// such part: one is refused as its text is read.
fn climbs<'a>(at: impl Into<LocationRef<'a>>) -> bool {
    use std::path::Component;
    at.into().local_path().is_some_and(|path| {
        path.components()
            .any(|part| matches!(part, Component::ParentDir | Component::CurDir))
    })
}

// `at` with each part that climbs taken off the one before it, by name alone.
fn without_climbing(at: &Location) -> Location {
    use std::path::Component;
    let Some(path) = at.local_path() else {
        return at.clone();
    };
    let mut plain = PathBuf::new();
    for part in path.components() {
        match part {
            Component::ParentDir => {
                plain.pop();
            }
            Component::CurDir => {}
            part => plain.push(part),
        }
    }
    Location::local(plain)
}

// The folder the files a torrent's history row lists are under: `dir`, the
// folder its row records, when they all are; for one whose files went to a
// folder of others' beside it, `root`, the folder its row says they are in,
// or without one the deepest folder over all of them. What lies in
// `intermediate` is its unpacking's, and is not asked.
pub fn history_base(
    dir: &Location,
    root: Option<&Location>,
    files: &[HistoryFile],
    intermediate: &Location,
) -> Location {
    let named: Vec<Named<'_>> = files
        .iter()
        .map(|file| Named::from_text(&file.path))
        .collect();
    let folders = named
        .iter()
        .map(Named::view)
        .filter(|path| is_plain(*path) && !path.lies_in(intermediate))
        .filter_map(LocationRef::parent);
    if folders.clone().all(|folder| folder.lies_in(dir)) {
        return dir.clone();
    }
    if let Some(root) = root
        && folders.clone().all(|folder| folder.lies_in(root))
    {
        return root.clone();
    }
    deepest_over(folders)
        .unwrap_or_else(|| dir.view())
        .to_location()
}

// The deepest folder over all of `folders`; None of none.
fn deepest_over<'a>(folders: impl Iterator<Item = LocationRef<'a>>) -> Option<LocationRef<'a>> {
    folders.reduce(|over, folder| {
        over.ancestors()
            .find(|over| folder.lies_in(*over))
            .unwrap_or(over)
    })
}

// Whether the folder the files a history row lists are in leads elsewhere
// than `led`, where it led as they were written: not when the row has no such
// place, nor when the folder is not there. Without a `root` the row does not
// say which folder that was, only files under it: those beside `dir` when
// there are any, as they are in the folder of others' the torrent shared.
pub fn history_leads_elsewhere(
    dir: &Location,
    root: Option<&Location>,
    files: &[HistoryFile],
    intermediate: &Location,
    led: Option<&str>,
) -> bool {
    let Some(led) = led else {
        return false;
    };
    if let Some(root) = root {
        return folder_changed(root, Some(led));
    }
    let named: Vec<Named<'_>> = files
        .iter()
        .map(|file| Named::from_text(&file.path))
        .collect();
    let folders = || {
        named
            .iter()
            .map(Named::view)
            .filter(|path| is_plain(*path) && !path.lies_in(intermediate))
            .filter_map(LocationRef::parent)
    };
    let beside = deepest_over(folders().filter(|folder| !folder.lies_in(dir)));
    beside
        .or_else(|| deepest_over(folders()))
        .and_then(canonical)
        .is_some_and(|leads| !leads.lies_in(&Location::from_text(led)))
}

// Whether `path` names a place from a root and climbs nowhere.
fn is_plain<'a>(path: impl Into<LocationRef<'a>>) -> bool {
    let path = path.into();
    named_whole(path) && !climbs(path)
}

// An archive from history, or a delete with files, of a torrent's job whose
// torrent is gone: every file its row lists goes, whoever made it, as when
// the torrent is removed with its files (`delete_written`). They are under
// `base` (`history_base`): `dir`, the folder its row records, or a folder of
// others' beside it. A listed path stays when a folder between `base` and it
// is a link, or when it climbs out; one listed to go whole also when a live
// torrent holds anything in it (`held`). The files another torrent
// lists were left out before (`shared::remove_unshared`). The folders the
// removals empty go, deepest first, never `base`'s own parents nor one of
// `protected`. `base` and `dir` go only as the job's folders, once its marker
// is all they hold: a folder no marker says is the job's stays, as `dir` may
// be one the torrent shared.
// A folder listed to go whole goes only under `dir`; one under
// `intermediate`, its unpacking folder, goes by its marker as an NZB job's
// working folder does.
pub fn remove_history_files(
    job_id: JobId,
    intermediate: &Location,
    dir: &Location,
    base: &Location,
    files: &[HistoryFile],
    held: &LiveHeld,
    protected: &Protected,
) -> ListedRemoval {
    use weaver_server_jobs::jobs::working_dir::{
        OutputDirOwner, output_dir_owner, remove_emptied_output_dir_but,
    };
    let mut removal = ListedRemoval::default();
    let mut outside = BTreeSet::new();
    let mut inside = Vec::new();
    for file in files {
        let path = Location::from_text(&file.path);
        let plain = is_plain(&path);
        if plain && path.lies_in(intermediate) {
            continue;
        }
        let under = path != *base && path.lies_in(base);
        if !plain || !under || (file.whole && !path.lies_in(dir)) {
            // Said by the folder it is in, read without climbing: a
            // relative path names no folder, and is left unsaid.
            if named_whole(&path) && entry(&path).is_ok() {
                let mut at = without_climbing(&path);
                at.pop();
                outside.insert(at);
            }
            continue;
        }
        inside.push((path, file.whole));
    }
    removal.not_managed.extend(outside);
    // A folder that is a link is never followed: what it points at is not
    // what the row recorded.
    let is_link = |folder: &Location| entry(folder).is_ok_and(|found| found.is_link());
    if is_link(base) {
        tracing::warn!(job_id = job_id.0, dir = %base, "a torrent's recorded folder is a link; history leaves its files");
        removal.not_managed.push(base.clone());
        inside.clear();
    }
    // A link between the folder and a file would take the removal out of
    // it.
    let mut links = Links::under(base);
    let mut folders = BTreeSet::new();
    // One walk to each folder: what is listed in it goes while it is held.
    // Each is swept of the hidden copies its job's moves left there
    // (`JobMoves`), as a live removal sweeps them (`delete_written`). What
    // goes whole keeps its place in the list: a file listed in it is one of
    // those removed when it is listed before it, and gone with it when after.
    inside.retain(|(path, whole)| !(*whole && held.holds(path, true)));
    for listed in inside.chunk_by_mut(|(_, one), (_, next)| !one && !next) {
        listed.sort_by_cached_key(|(path, _)| path.parent());
    }
    let mut holding = Holding::default();
    let mut reached = None;
    for (path, whole) in inside {
        let folder = path.parent();
        let reach = match reached.take() {
            Some((last, reach)) if last == folder => reach,
            _ => reach(&mut holding, &mut links, Some(job_id), base, &path),
        };
        reached = Some((folder, reach));
        match reach {
            Reach::Held => {}
            Reach::Absent => continue,
            Reach::UnderLink => {
                tracing::warn!(file = %path, "a torrent's listed file is under a link, and stays");
                continue;
            }
        }
        let Ok(found) = holding.entry(base, &path) else {
            continue;
        };
        let removed = if found.kind == EntryKind::Folder && whole {
            holding.remove_dir_all(base, &path)
        } else if found.kind == EntryKind::Folder {
            tracing::warn!(file = %path, "a folder is where a torrent's file was, and stays");
            continue;
        } else {
            holding.remove_file(base, &path)
        };
        match removed.map_err(DiskError::from) {
            Ok(()) => removal.removed += 1,
            Err(error) if error.cause() == Cause::NotFound => {}
            Err(error) => {
                tracing::warn!(file = %path, error = %error, "could not remove a torrent's listed file");
            }
        }
        // The folders above one already taken were taken with it.
        let mut folder = path;
        while folder.pop() && folder != *base {
            if !folders.insert((folder.depth(), folder.clone())) {
                break;
            }
        }
    }
    // Deepest first, so a folder emptied by the one below it goes too; one
    // that is not empty stays, as `remove_dir` leaves it.
    for (_, folder) in folders.iter().rev() {
        if !protected.keeps(folder) {
            let _ = holding.remove_dir(base, folder);
        }
    }
    holding.let_go();
    let own: BTreeSet<&Location> = [dir, base].into_iter().collect();
    for folder in own.into_iter().rev() {
        let is_link = is_link(folder);
        let its = output_dir_owner(folder) == Some(OutputDirOwner::Job(job_id));
        if is_link || !its {
            // One another job marked is that one's, and stays with what is
            // still in it. It is said only when nothing went: a removal that
            // took the listed files did what was asked.
            if removal.removed == 0
                && folder == dir
                && !is_link
                && matches!(output_dir_owner(dir), Some(OutputDirOwner::Job(_)))
            {
                removal.not_managed.push(folder.clone());
            }
            continue;
        }
        match remove_emptied_output_dir_but(folder, job_id, |at| protected.keeps(at)) {
            Ok(true) => removal.removed += 1,
            Ok(false) => {}
            Err(error) => {
                tracing::debug!(dir = %folder, error = %error, "a torrent's folder stays");
            }
        }
    }
    removal
}

// The folder a listed file is in, for what its removal does there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reach {
    // Held open, or refused with an error each entry in it tells of.
    Held,
    Absent,
    // Under a link inside the torrent's directory: nothing there is its.
    UnderLink,
}

// Holds the folder `at` is in under `root`, and sweeps it of the hidden
// copies `job`'s moves left there.
fn reach(
    holding: &mut Holding,
    links: &mut Links<'_>,
    job: Option<JobId>,
    root: &Location,
    at: &Location,
) -> Reach {
    if links.above(at) {
        return Reach::UnderLink;
    }
    if let Err(error) = holding.hold(root, at) {
        return match DiskError::from(error).cause() {
            Cause::NotFound => Reach::Absent,
            _ => Reach::Held,
        };
    }
    if let Some(job) = job {
        holding.sweep(job.0, root, at);
    }
    Reach::Held
}

// What a live removal does with a file it lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Listed {
    // The torrent's own.
    File,
    // One its job made of them: it goes only as a regular file.
    Made,
    // Stays; its folder is swept with the others.
    Spared,
}

// libtorrent `storage_utils::delete_files`: the torrent's files go, here
// with what its job made of them, and then each folder above them, up to
// its directory, that this leaves empty. Whatever else is in its directory
// stays, and so does a folder found where one of the torrent's files was
// (`delete_one_file` removes a file, never a folder's contents). What its
// job made is an unpacked file: it goes only while its name holds a regular
// file, so a folder or a link someone put there stays, whole. Nothing goes
// through a link inside the directory (`Links`), on a live removal as at a
// start. A folder of `protected` stays, however empty.
pub fn delete_written(deletion: &Deletion, protected: &Protected) {
    use weaver_server_jobs::jobs::working_dir::{
        OutputDirOwner, output_dir_owner, remove_emptied_output_dir_but,
    };
    if deletion.elsewhere {
        let job_id = deletion.owner.map(|owner| owner.0);
        tracing::warn!(
            job_id,
            "a removed torrent's save folder leads elsewhere than when its files were written; they stay"
        );
    }
    if let Some((root, work, job_id)) = &deletion.work {
        match weaver_server_jobs::jobs::working_dir::remove_job_working_dir(root, work, *job_id) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                tracing::warn!(dir = %work, error = %error, "a torrent's unpacking directory is not its own, or could not go; it stays");
            }
        }
    }
    let mut folders = BTreeSet::new();
    let mut holding = Holding::default();
    // With no folder it lists no file.
    if let Some(dir) = &deletion.dir {
        remove_listed(deletion, dir, &mut holding, &mut folders);
    }
    folders.extend(
        deletion
            .claimed
            .iter()
            .chain(deletion.dir.iter().filter(|_| deletion.own))
            .map(|folder| (folder.depth(), folder.clone())),
    );
    // Deepest first, so a folder emptied by the one below it goes too; one
    // that is not empty stays, as `remove_dir` leaves it.
    // The torrent's own folder and the one claimed for it carry its job's
    // marker, which goes with them once it is all they hold.
    for (_, folder) in folders.iter().rev() {
        let marked = (deletion.own && deletion.dir.as_ref() == Some(folder))
            || deletion.claimed.as_ref() == Some(folder);
        match deletion.owner.filter(|_| marked) {
            Some(owner) => {
                holding.let_go();
                let _ = remove_emptied_output_dir_but(folder, owner, |at| protected.keeps(at));
            }
            None if protected.keeps(folder) => {}
            None => {
                // One of the torrent's own two is held to the folder it is
                // in.
                let _ = match (&deletion.dir, folder.parent()) {
                    (Some(dir), _) if folder != dir && folder.lies_in(dir) => {
                        holding.remove_dir(dir, folder)
                    }
                    (_, Some(above)) => holding.remove_dir(&above, folder),
                    (_, None) => Ok(()),
                };
            }
        }
    }
    holding.let_go();
    // The folder it downloaded in goes last, once the files under it went,
    // and only while its marker names the torrent's job: never a folder the
    // marker does not prove, and never through a link.
    if let (Some(dir), Some(owner)) = (&deletion.download_dir, deletion.owner)
        && output_dir_owner(dir) == Some(OutputDirOwner::Job(owner))
        && let Err(error) = remove_emptied_output_dir_but(dir, owner, |at| protected.keeps(at))
    {
        tracing::debug!(dir = %dir, error = %error, "a torrent's download folder stays");
    }
}

// Takes the files `deletion` lists away, all under `dir`, and adds each
// folder above one, up to `dir`, to `folders`, with its depth. One walk to
// each folder: what is listed in it goes while it is held. Each is swept of
// the hidden copies its job left there (`JobMoves`): of a move between disks,
// or of a file copied before it was written. One whose files stay is swept
// too.
fn remove_listed(
    deletion: &Deletion,
    dir: &Location,
    holding: &mut Holding,
    folders: &mut BTreeSet<(usize, Location)>,
) {
    let each = |paths, listed| std::iter::zip(paths, std::iter::repeat(listed));
    let mut entries: Vec<(&Location, Listed)> = each(&deletion.paths, Listed::File)
        .chain(each(&deletion.made, Listed::Made))
        .chain(each(&deletion.spared, Listed::Spared))
        .collect();
    entries.sort_by_cached_key(|(path, _)| path.parent());
    let mut links = Links::under(dir);
    let mut folder = Location::local("");
    for entries in entries.chunk_by(|(one, _), (next, _)| one.above() == next.above()) {
        let reach = reach(holding, &mut links, deletion.owner, dir, entries[0].0);
        for &(path, listed) in entries {
            if listed == Listed::Spared {
                continue;
            }
            match reach {
                Reach::UnderLink => {
                    tracing::warn!(file = %path, "a torrent's file is under a link, and stays");
                    continue;
                }
                Reach::Absent => {}
                Reach::Held => {
                    match remove_one(holding, dir, path, listed).map_err(DiskError::from) {
                        Ok(()) => {}
                        Err(error) if error.cause() == Cause::NotFound => {}
                        Err(error) => {
                            tracing::warn!(file = %path, error = %error, "could not delete a torrent's file");
                        }
                    }
                }
            }
            folder.clone_from(path);
            while folder.pop() {
                if !folder.lies_in(dir) || (folder == *dir && !deletion.own) {
                    break;
                }
                // The folders above one already taken were taken with it.
                if !folders.insert((folder.depth(), folder.clone())) {
                    break;
                }
            }
        }
    }
}

// The file `path` under `dir`, unless its name holds what is not the
// torrent's.
fn remove_one(
    holding: &mut Holding,
    dir: &Location,
    path: &Location,
    listed: Listed,
) -> Result<(), BeneathError> {
    match holding.entry(dir, path)?.kind {
        EntryKind::Folder => {
            tracing::warn!(file = %path, "a folder is where a torrent's file was, and stays");
            Ok(())
        }
        EntryKind::Link | EntryKind::Other if listed == Listed::Made => {
            tracing::warn!(file = %path, "an unpacked file's name does not hold a file, and is left");
            Ok(())
        }
        EntryKind::File | EntryKind::Link | EntryKind::Other => holding.remove_file(dir, path),
    }
}

// The directory a torrent's unpacking works in, under `work`, marked the
// torrent's job's as an NZB job's working directory is: `torrent-<id>`, or
// the job's own suffixed name when another job's marker holds that one.
// Found by its marker first, so the name a job's folder took is the one it
// keeps (`own_named_dir`).
pub fn unpacking_dir(work: &Location, job_id: JobId) -> Location {
    weaver_server_jobs::jobs::working_dir::own_named_dir(
        work,
        &format!("torrent-{}", job_id.0),
        job_id,
    )
}
