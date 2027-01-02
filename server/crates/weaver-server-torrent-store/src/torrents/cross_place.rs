// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A cross-seed's files, put where its torrent reads them as second entries
// of the files another torrent has: each a clone where the disk makes one,
// else a hard link, and never a copy. All of a placement is of one kind,
// decided on its first file. One that fails part way takes away the entries
// and folders it made, and nothing else.
//
// Where the disk makes neither, nothing is put anywhere for a whole match:
// the files are the source's own, where they are, each under the name the
// source has it by (`in_place`).
//
// A file the source has not is made too, empty. So every file of the torrent
// is one this made at a name nothing had, as the disk tells names apart: no
// later write to one can reach another, or a file of the source's.
//
// A folder that a placement left with no torrent, its process gone or its
// store of the torrent failed, is taken for the next one
// (`ToPlace::reclaim`). What tells one from a folder whose files were kept
// when its torrent was removed is the mark a placement has in its folder
// from before its first file (`UNFINISHED_DIR_MARK`). The mark goes once the
// torrent is known to be stored, and again wherever a torrent's folder is
// kept without it, so no folder that was kept has one. On the folder of a
// torrent that is stored it says nothing: the job its marker names is known.
//
// What is placed is on the disk before the torrent is stored: each file made
// here, and each folder that has an entry more. A clone's or a hard link's
// bytes are the source's, there already.
//
// Everything here waits on a disk, so it runs off the async runtime.

use std::collections::{HashMap, HashSet};
use std::io;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;
use tokio::sync::futures::Notified;

use weaver_model::files::sanitize_path_component;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::matcher::Pair;
use weaver_server_db::persistence::StateError;
use weaver_server_disk::operations::disk::beneath::{self, Access, BeneathError, Holding};
use weaver_server_disk::runtime::fs::{Linked, clone_exclusive, hard_link_exclusive};
use weaver_server_disk::store::{Cause, Disk, DiskError, DiskFile, Location};
use weaver_server_jobs::jobs::working_dir::{
    OUTPUT_DIR_MARKER, OutputDirOwner, UNFINISHED_DIR_MARK, finish_output_dir,
    is_unfinished_output_dir, make_under_shared_dirs, mark_unfinished_output_dir, output_dir_owner,
    remove_emptied_output_dir,
};

use super::files::{Files, relative, slashed, valid_name};
use super::layout::PieceLayout;
use super::model::{LinkKind, Renamed, TrackerEntry};
use super::shared::Doubt;
use super::writes::Place;

// The folder every cross-seed goes in, under the folder its source's
// category completes into.
const CROSS_SEED_DIR: &str = "cross-seed";
// The folder of those whose torrent names no tracker.
const NO_TRACKER_DIR: &str = "no-tracker";

// How a second entry of a file is asked for. Both make it under a free name
// and never copy (`weaver_server_disk::runtime::fs`).
pub trait Links: Send + Sync {
    fn clone_file(&self, source: &DiskFile, to: &Location) -> io::Result<Linked>;
    fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked>;

    // What is at `at` is on the disk when it returns: of a folder, its
    // entries.
    fn sync(&self, at: &Location) -> io::Result<()> {
        Disk::local().sync_blocking(at)?.noted(at);
        Ok(())
    }
}

// As the mount makes them.
pub struct OnMount;

impl Links for OnMount {
    fn clone_file(&self, source: &DiskFile, to: &Location) -> io::Result<Linked> {
        clone_exclusive(source, to)
    }

    fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
        hard_link_exclusive(source, to)
    }
}

// Whether a job's folder, or a file in it, is still anybody's.
pub trait Owners {
    // Whether `owner`, the job `dir`'s marker names if it has one, is
    // queued, stored, being removed or in history, or a torrent here, one
    // being removed too, has anything in `dir`.
    fn known(&self, owner: Option<JobId>, dir: &Location) -> Result<bool, StateError>;

    // Whether a torrent other than `owner` lists any of `files`, paths under
    // `dir`, by the index every removal asks (`super::shared`).
    fn listed(&self, owner: JobId, dir: &Location, files: &[Location]) -> Result<bool, Doubt>;
}

// The folders files are being placed in, each with the job they are placed
// for, which no row names yet. The lock is held to read or change the set
// alone, never over a disk or a database.
#[derive(Debug, Default)]
pub struct Placing {
    folders: Mutex<HashMap<String, JobId>>,
    ended: Notify,
}

impl Placing {
    fn folders(&self) -> MutexGuard<'_, HashMap<String, JobId>> {
        self.folders.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The placement in `dir`, begun for `job_id`; None while another there
    // is under way. Two names a disk may take for one are one here.
    fn begin(self: &Arc<Self>, dir: &Location, job_id: JobId) -> Option<Placed> {
        use std::collections::hash_map::Entry;
        let folder = dir.to_string().to_lowercase();
        match self.folders().entry(folder.clone()) {
            Entry::Occupied(_) => return None,
            Entry::Vacant(free) => free.insert(job_id),
        };
        Some(Placed {
            placing: Arc::clone(self),
            folder,
        })
    }

    fn places(&self, job_id: JobId) -> bool {
        self.folders().values().any(|placed| *placed == job_id)
    }

    // Resolves once a placement under way when this was asked ends.
    pub fn ended(&self) -> Notified<'_> {
        self.ended.notified()
    }
}

// One of them, until it is dropped.
#[derive(Debug)]
struct Placed {
    placing: Arc<Placing>,
    folder: String,
}

impl Drop for Placed {
    fn drop(&mut self) {
        self.placing.folders().remove(&self.folder);
        self.placing.ended.notify_waiters();
    }
}

// Why nothing was placed. A file is the candidate's, by its index.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    #[error("the folder it would go in is there already")]
    DestinationExists,
    #[error("another torrent is being placed in the folder it would go in")]
    BeingPlaced,
    #[error("whether a torrent has the folder it would go in could not be read")]
    OwnerUnread,
    #[error("the folder it would go in could not be made: {0}")]
    Folder(io::ErrorKind),
    #[error("the disk can link no file from where the files are to where they would go")]
    NoLink,
    #[error(
        "file {linked}, which would be linked, shares a piece with file {missing}, which is not here"
    )]
    SharedPiece { linked: u32, missing: u32 },
    #[error("the torrent matched keeps its files closed")]
    SourceClosed,
    #[error("the file matched to file {file} is not there")]
    SourceMissing { file: u32 },
    #[error("the file matched to file {file} leads outside its torrent's folder")]
    SourceOutside { file: u32 },
    #[error("what is matched to file {file} is no longer a file of its length")]
    SourceChanged { file: u32 },
    #[error("file {file} has no path of its own inside the folder")]
    Path { file: u32 },
    #[error("file {file} has the path of another of its files on this disk")]
    PathTaken { file: u32 },
    #[error("file {file} could not be placed: {cause}")]
    File { file: u32, cause: io::ErrorKind },
}

impl Refusal {
    // Whether there can be no link, so that a match that is whole is read
    // where its source has it: the disk makes none there, or no more of a
    // file.
    pub fn is_no_link(self) -> bool {
        matches!(
            self,
            Self::NoLink
                | Self::File {
                    cause: io::ErrorKind::TooManyLinks,
                    ..
                }
        )
    }

    // Whether a file of the source's is not the one it was matched by: gone,
    // of another length, or no longer in its folder.
    pub fn is_of_the_source(self) -> bool {
        match self {
            Self::SourceMissing { .. }
            | Self::SourceOutside { .. }
            | Self::SourceChanged { .. } => true,
            Self::DestinationExists
            | Self::BeingPlaced
            | Self::OwnerUnread
            | Self::SourceClosed
            | Self::NoLink
            | Self::SharedPiece { .. }
            | Self::Path { .. }
            | Self::PathTaken { .. }
            | Self::Folder(_)
            | Self::File { .. } => false,
        }
    }

    // Whether another attempt would end the same: it is about what the
    // torrents and the disk are. Any other is how they stand now.
    pub fn is_final(self) -> bool {
        match self {
            Self::DestinationExists
            | Self::NoLink
            | Self::SharedPiece { .. }
            | Self::SourceOutside { .. }
            | Self::Path { .. }
            | Self::PathTaken { .. } => true,
            Self::BeingPlaced
            | Self::OwnerUnread
            | Self::SourceClosed
            | Self::SourceMissing { .. }
            | Self::SourceChanged { .. } => false,
            // The disk is full, gone or refuses for now, unless what it
            // refuses is the name.
            Self::Folder(cause) | Self::File { cause, .. } => matches!(
                cause,
                io::ErrorKind::InvalidFilename | io::ErrorKind::InvalidInput
            ),
        }
    }
}

// The files of a cross-seed as its source has them.
#[derive(Debug)]
pub struct InPlace {
    // The folder the source's files are under.
    pub dir: Location,
    // The source's name of each file the cross-seed's metainfo names
    // otherwise.
    pub renamed: Renamed,
    // Every file's name under `dir`.
    pub names: Vec<String>,
    // The source's names, to tell a rename since.
    of: Arc<Vec<Option<PathBuf>>>,
    // The empty files its source had never made.
    made: Entries,
}

impl InPlace {
    // Nothing moved or renamed a file of `source` since.
    pub fn still(&self, source: &Files) -> bool {
        source.dir() == self.dir && Arc::ptr_eq(&source.names(), &self.of)
    }

    // Takes away the files made for a torrent that is not added.
    pub fn undo(&self) {
        self.made.undo();
    }
}

// Each file of `layout` where `source` has the one it is paired with: a
// whole match, every file there now at its length, under a name a torrent
// may keep. An empty one its source has not made is made there. A match that
// is not whole, or a name that cannot be kept, is `Refusal::NoLink`: it takes
// a link. For a thread that may block.
pub fn in_place(
    links: &dyn Links,
    layout: &PieceLayout,
    pairs: &[Pair],
    missing: &[u32],
    source: &Files,
) -> Result<InPlace, Refusal> {
    let files = layout.files().filter(|file| !file.padding).count();
    if !missing.is_empty() || pairs.len() != files {
        return Err(Refusal::NoLink);
    }
    let (dir, of) = (source.dir(), source.names());
    let held = source.placed();
    let mut made = Entries::new(dir.clone(), Within::Source);
    let looked = look_in_place(layout, pairs, &of, &held, &mut made);
    drop(held);
    match looked.and_then(|named| made.settle(links, Vec::new()).map(|()| named)) {
        Ok((renamed, names)) => Ok(InPlace {
            dir,
            renamed,
            names,
            of,
            made,
        }),
        Err(refused) => {
            made.undo();
            Err(refused)
        }
    }
}

// The names of `in_place`, with the empty files that are not there made.
fn look_in_place(
    layout: &PieceLayout,
    pairs: &[Pair],
    of: &[Option<PathBuf>],
    held: &super::files::Placed<'_>,
    made: &mut Entries,
) -> Result<(Renamed, Vec<String>), Refusal> {
    let mut renamed = Renamed::new();
    let mut names = Vec::with_capacity(pairs.len());
    for pair in pairs {
        let file = pair.candidate;
        let listed = layout.file(file as usize).ok_or(Refusal::Path { file })?;
        let there = held
            .place(pair.searchee as usize)
            .map_err(|_| Refusal::SourceMissing { file })?;
        match source_file(&there, file, listed.length) {
            Err(Refusal::SourceMissing { .. }) if listed.length == 0 => {
                made.empty_in_source(file, there)?;
            }
            looked => drop(looked?),
        }
        let now = of
            .get(pair.searchee as usize)
            .and_then(Option::as_deref)
            .ok_or(Refusal::SourceMissing { file })?;
        let name = slashed(now);
        let original = relative(&listed.name).map_err(|_| Refusal::Path { file })?;
        if original != now {
            // Read back, it is that name and no other.
            if !valid_name(&name).is_ok_and(|read| read == now) {
                return Err(Refusal::NoLink);
            }
            renamed.insert(file, name.clone());
        }
        names.push(name);
    }
    Ok((renamed, names))
}

// The folder a torrent of `trackers` is placed in under `cross-seed`: the
// host of the first, and no other part of it, since a tracker's path or
// query may hold the account's key.
pub fn tracker_dir(trackers: &[TrackerEntry]) -> String {
    trackers
        .first()
        .and_then(|tracker| weaver_torrent::tracker_url(&tracker.url).ok())
        .and_then(|url| url.host_str().map(sanitize_path_component))
        .unwrap_or_else(|| NO_TRACKER_DIR.to_owned())
}

// A placement to make, for the torrent of `job_id`.
pub struct ToPlace {
    pub job_id: JobId,
    // The folder the source's category completes into.
    pub parent: Location,
    // Of `tracker_dir`.
    pub tracker_dir: String,
    // The candidate's name, as its metainfo has it.
    pub name: String,
    pub layout: Arc<PieceLayout>,
    // The names its files have where the folder takes other ones.
    pub renamed: Renamed,
    // Each candidate file with the source's it is.
    pub pairs: Vec<Pair>,
    // The candidate files the source has none of: made empty.
    pub missing: Vec<u32>,
    pub source: Arc<Files>,
    pub placing: Arc<Placing>,
}

// Files placed: what was made, to be taken away again if the torrent they
// are for is not added. Kept until that torrent is stored, so its folder is
// not taken for one left behind.
#[derive(Debug)]
#[must_use = "a placement no torrent has is undone"]
pub struct Placement {
    pub dir: Location,
    pub link: LinkKind,
    made: Made,
    _placed: Placed,
}

impl Placement {
    // Its torrent is stored: the folder is no longer one a placement left.
    // One whose mark stays is known by its torrent, and loses it with that.
    pub fn stored(&self) {
        if let Err(error) = finish_output_dir(&self.dir, self.made.job_id) {
            tracing::warn!(dir = %self.dir, %error, "the mark of an unfinished cross-seed stays on a stored one's folder");
        }
    }

    // Takes away what was placed, for a torrent that is not added.
    pub fn undo(self) {
        self.made.undo();
    }
}

// Whose folder entries are made in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Within {
    // One made for them: a link in it is in the way.
    Own,
    // The source's, where a link to a folder may stand in a file's path.
    Source,
}

// The entries made under a folder, in the order they were made.
#[derive(Debug)]
struct Entries {
    dir: Location,
    within: Within,
    files: Vec<Location>,
    folders: Vec<Location>,
    // Of `files`, those made here and not of another's bytes.
    empty: Vec<Location>,
}

impl Entries {
    fn new(dir: Location, within: Within) -> Self {
        Self {
            dir,
            within,
            files: Vec::new(),
            folders: Vec::new(),
            empty: Vec::new(),
        }
    }

    // Takes each away again; whether none stays.
    fn undo(&self) -> bool {
        let mut all = true;
        let mut stays = |path: &Location, error: BeneathError| {
            let error = DiskError::from(error);
            // Its folder went with its torrent.
            if error.cause() != Cause::NotFound {
                all = false;
                tracing::warn!(path = %path, %error, "part of a cross-seed that was not added stays");
            }
        };
        let mut holding = Holding::default();
        for file in &self.files {
            if let Err(error) = holding.remove_file(&self.dir, file) {
                stays(file, error);
            }
        }
        for folder in self.folders.iter().rev() {
            if let Err(error) = holding.remove_dir(&self.dir, folder) {
                stays(folder, error);
            }
        }
        all
    }

    // `file`, made empty at `to`, where nothing is.
    fn empty_file(&mut self, file: u32, to: Location) -> Result<(), Refusal> {
        self.folders_of(&to)
            .and_then(|()| Ok(beneath::create_new(&self.dir, &to)?))
            .map_err(|error| not_made(file, &error))?;
        self.empty.push(to.clone());
        self.files.push(to);
        Ok(())
    }

    // The same in the source's folder, at the source's own path of the file.
    fn empty_in_source(&mut self, file: u32, place: Place) -> Result<(), Refusal> {
        let Place { path, within } = place;
        within
            .check()
            .map_err(|changed| source_failed(file, &changed.into()))?;
        let inside = beneath::resolves_inside(within.dir(), &path)
            .map_err(|error| source_failed(file, &error))?;
        if !inside {
            return Err(Refusal::SourceOutside { file });
        }
        self.empty_file(file, path)
            .map_err(|refused| match refused {
                // Something came there since it was looked at.
                Refusal::PathTaken { file } => Refusal::SourceChanged { file },
                refused => refused,
            })
    }

    // The folders of `file`, a path under `dir`, those not there made.
    fn folders_of(&mut self, file: &Location) -> io::Result<()> {
        let mut folder = file.clone();
        let disk = Disk::local();
        let mut missing = Vec::new();
        while folder.pop() && folder != self.dir {
            let found = match self.within {
                Within::Own => disk.stat_entry_blocking(&folder),
                Within::Source => disk.stat_blocking(&folder),
            };
            match found {
                Ok(found) if found.is_folder() => break,
                Ok(_) => return Err(io::ErrorKind::NotADirectory.into()),
                Err(error) if error.cause() == Cause::NotFound => missing.push(folder.clone()),
                Err(error) => return Err(error.into()),
            }
        }
        for folder in missing.into_iter().rev() {
            beneath::create_dir(&self.dir, &folder)?;
            self.folders.push(folder);
        }
        Ok(())
    }

    // Puts what was made on the disk: each empty file, and once each of
    // `gained` and the folders an entry was made in.
    fn settle(&self, links: &dyn Links, gained: Vec<Location>) -> Result<(), Refusal> {
        let failed = |error: io::Error| Refusal::Folder(error.kind());
        for file in &self.empty {
            links.sync(file).map_err(failed)?;
        }
        let made = self.files.iter().chain(&self.folders);
        let mut synced = HashSet::new();
        for folder in made.filter_map(Location::parent).chain(gained) {
            if synced.contains(&folder) {
                continue;
            }
            links.sync(&folder).map_err(failed)?;
            synced.insert(folder);
        }
        Ok(())
    }
}

// What a placement made in the folder of its own.
#[derive(Debug)]
struct Made {
    job_id: JobId,
    entries: Entries,
}

impl Made {
    // The mark goes with the folder, and stays with anything that does: the
    // next placement takes the rest away.
    fn undo(self) {
        if !self.entries.undo() {
            return;
        }
        let dir = &self.entries.dir;
        if let Err(error) = remove_emptied_output_dir(dir, self.job_id) {
            tracing::warn!(path = %dir, %error, "the folder of a cross-seed that was not added stays");
        }
    }
}

impl ToPlace {
    // Every file placed by `links`, or none and why.
    pub fn run(&self, links: &dyn Links, owners: &dyn Owners) -> Result<Placement, Refusal> {
        if self.source.is_shut() {
            return Err(Refusal::SourceClosed);
        }
        let above = self.above();
        let (dir, placed) = self.folder(owners)?;
        let mut made = Made {
            job_id: self.job_id,
            entries: Entries::new(dir, Within::Own),
        };
        if let Err(error) = mark_unfinished_output_dir(&made.entries.dir) {
            made.undo();
            return Err(Refusal::Folder(error.kind()));
        }
        let linked = self
            .link_all(links, &mut made.entries)
            .and_then(|link| self.settle(links, &made.entries, above).map(|()| link));
        match linked {
            Ok(link) => Ok(Placement {
                dir: made.entries.dir.clone(),
                link,
                made,
                _placed: placed,
            }),
            Err(refused) => {
                made.undo();
                Err(refused)
            }
        }
    }

    // The folders above the torrent's own that making it gives an entry: the
    // two cross-seeds share, the one those are in, and past it each whose
    // folder on the way is not there yet.
    fn above(&self) -> Vec<Location> {
        let shared = self.parent.join(CROSS_SEED_DIR);
        let mut above = vec![shared.join(&self.tracker_dir), shared, self.parent.clone()];
        let mut folder = self.parent.clone();
        while matches!(Disk::local().exists_blocking(&folder), Ok(false)) && folder.pop() {
            above.push(folder.clone());
        }
        above
    }

    // Puts the placement on the disk, with what tells its folder from any
    // other should the torrent never be stored.
    fn settle(
        &self,
        links: &dyn Links,
        made: &Entries,
        above: Vec<Location>,
    ) -> Result<(), Refusal> {
        for mark in [OUTPUT_DIR_MARKER, UNFINISHED_DIR_MARK] {
            links
                .sync(&made.dir.join(mark))
                .map_err(|error| Refusal::Folder(error.kind()))?;
        }
        let gained = std::iter::once(made.dir.clone()).chain(above).collect();
        made.settle(links, gained)
    }

    // The folder the files go in, made for the job. One placement is in a
    // folder at a time, from before it is made or taken.
    fn folder(&self, owners: &dyn Owners) -> Result<(Location, Placed), Refusal> {
        let name = sanitize_path_component(self.name.trim());
        let shared = [CROSS_SEED_DIR, &self.tracker_dir];
        let make = || make_under_shared_dirs(&self.parent, &shared, &name, self.job_id);
        let dir = self.parent.join(shared[0]).join(shared[1]).join(&name);
        let placed = self
            .placing
            .begin(&dir, self.job_id)
            .ok_or(Refusal::BeingPlaced)?;
        let made = match make() {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                self.reclaim(&dir, owners)?;
                make()
            }
            made => made,
        };
        let dir = made.map_err(|error| match error.kind() {
            io::ErrorKind::AlreadyExists => Refusal::DestinationExists,
            other => Refusal::Folder(other),
        })?;
        Ok((dir, placed))
    }

    // Takes away `dir` as a placement cut short left it, or as an empty
    // folder nothing here has. What proves it the first: its marker, made
    // for that very folder, names a job (a number no other job is ever
    // given), the mark of an unfinished placement is beside it, or nothing
    // is, that job is not being placed now and is stored nowhere, and no
    // torrent here has anything in it. What proves each thing in it
    // the placement's: it is a file at the path of one of the torrent's,
    // of that file's length or empty, and empty when the source has none of
    // it; or a folder on the way to one. All of it is looked at first, and
    // anything else there, a link too, or a file a torrent lists, leaves the
    // whole as it is.
    fn reclaim(&self, dir: &Location, owners: &dyn Owners) -> Result<(), Refusal> {
        let Some(OutputDirOwner::Job(owner)) = output_dir_owner(dir) else {
            return take_empty(dir, owners);
        };
        let failed = |error: io::Error| Refusal::Folder(error.kind());
        // Asked before whether it is stored: it is, once it is not placed.
        if owner != self.job_id && self.placing.places(owner) {
            return Err(Refusal::BeingPlaced);
        }
        nobodys(Some(owner), dir, owners)?;
        let (files, folders) = if is_unfinished_output_dir(dir).map_err(failed)? {
            self.left_behind(dir)?
        } else {
            // It goes only when its marker is all there is of it.
            Default::default()
        };
        match owners.listed(owner, dir, &files) {
            Ok(false) => {}
            Ok(true) => return Err(Refusal::DestinationExists),
            Err(doubt) => {
                tracing::warn!(dir = %dir, %doubt, "whether a torrent lists files of an unfinished cross-seed folder is not known");
                return Err(Refusal::OwnerUnread);
            }
        }
        let refused_under = |error: BeneathError| refused(error.into());
        let mut holding = Holding::default();
        for file in &files {
            holding.remove_file(dir, file).map_err(refused_under)?;
        }
        // Each is found after the one it is in.
        for folder in folders.iter().rev() {
            holding.remove_dir(dir, folder).map_err(refused_under)?;
        }
        holding.let_go();
        if !remove_emptied_output_dir(dir, owner).map_err(failed)? {
            return Err(Refusal::DestinationExists);
        }
        tracing::info!(dir = %dir, job_id = owner.0, files = files.len(), "a cross-seed folder that was never finished was taken away");
        Ok(())
    }

    // The files and folders in `dir`, when all of them are as this placement
    // would make them.
    fn left_behind(&self, dir: &Location) -> Result<(Vec<Location>, Vec<Location>), Refusal> {
        let there = Files::new(&self.layout, &self.renamed, dir.clone())
            .map_err(|error| Refusal::Folder(error.kind()))?;
        let there = there.placed();
        // Each file with the length it has once linked.
        let mut own = HashMap::new();
        let mut ways = HashSet::new();
        let mut above = Location::local("");
        let paired = self.pairs.iter().map(|pair| (pair.candidate, true));
        let missing = self.missing.iter().map(|&file| (file, false));
        for (file, linked) in paired.chain(missing) {
            let (Ok(path), Some(listed)) =
                (there.path(file as usize), self.layout.file(file as usize))
            else {
                continue;
            };
            above.clone_from(&path);
            while above.pop() && above != *dir && above.lies_in(dir) {
                if !ways.contains(&above) {
                    ways.insert(above.clone());
                }
            }
            own.insert(path, if linked { listed.length } else { 0 });
        }
        let (mut files, mut folders) = (Vec::new(), Vec::new());
        let mut next = Some(dir.clone());
        let mut looked = 0;
        while let Some(folder) = next {
            for entry in Disk::local().list_blocking(&folder).map_err(refused)? {
                let entry = entry.map_err(refused)?;
                let name = entry.name();
                let path = folder.join(&name);
                // Not through a link.
                let found = entry.stat_blocking().map_err(refused)?;
                if found.is_folder() && ways.contains(&path) {
                    folders.push(path);
                } else if found.is_plain_file()
                    && own
                        .get(&path)
                        .is_some_and(|length| [0, *length].contains(&found.len))
                {
                    files.push(path);
                } else if !(found.is_plain_file()
                    && folder == *dir
                    && [OUTPUT_DIR_MARKER, UNFINISHED_DIR_MARK]
                        .iter()
                        .any(|mark| *name == **mark))
                {
                    return Err(Refusal::DestinationExists);
                }
            }
            next = folders.get(looked).cloned();
            looked += 1;
        }
        Ok((files, folders))
    }

    fn link_all(&self, links: &dyn Links, made: &mut Entries) -> Result<LinkKind, Refusal> {
        // The paths the torrent's own store reads: a name that would leave
        // the folder is refused here as it is there.
        let there = Files::new(&self.layout, &self.renamed, made.dir.clone())
            .map_err(|error| Refusal::Folder(error.kind()))?;
        let there = there.placed();
        let place_of = |file: u32, dir: &Location| {
            there
                .path(file as usize)
                .ok()
                .filter(|to| to.lies_in(dir) && to != dir)
                .ok_or(Refusal::Path { file })
        };
        // Held over the whole placement, so no move takes the source's files
        // from under it.
        let held = self.source.placed();
        let mut kind = None;
        for pair in &self.pairs {
            let file = pair.candidate;
            let to = place_of(file, &made.dir)?;
            let length = self
                .layout
                .file(file as usize)
                .ok_or(Refusal::Path { file })?
                .length;
            if length == 0 {
                // It has no bytes to share, and its source may never have
                // been written.
                made.empty_file(file, to)?;
                continue;
            }
            made.folders_of(&to)
                .map_err(|error| not_made(file, &error))?;
            let source = held
                .place(pair.searchee as usize)
                .map_err(|_| Refusal::SourceMissing { file })?;
            let tried = match &kind {
                Some(kind) => std::slice::from_ref(kind),
                None => &[LinkKind::Cloned, LinkKind::HardLinked][..],
            };
            let mut linked = None;
            for tried in tried {
                if kind.is_none() && *tried == LinkKind::HardLinked {
                    self.no_shared_piece()?;
                }
                if source_linked(links, *tried, &source, &to, file, length)? {
                    linked = Some(*tried);
                    break;
                }
            }
            kind = Some(linked.ok_or(Refusal::NoLink)?);
            made.files.push(to.clone());
            // The entry is of the file looked at, not of one put in its
            // place meanwhile.
            let entry = Disk::local()
                .stat_entry_blocking(&to)
                .map_err(|error| not_made(file, error.io()))?;
            if !entry.is_plain_file() || entry.len != length {
                return Err(Refusal::SourceChanged { file });
            }
        }
        // Theirs last: a name the disk takes for a linked file's is found
        // here, and not by the first write to it.
        for &file in &self.missing {
            let to = place_of(file, &made.dir)?;
            made.empty_file(file, to)?;
        }
        kind.ok_or(Refusal::NoLink)
    }

    // No piece has bytes of a file that would be a hard link and of one not
    // here: fetching the piece would write to the first, which is the
    // source's own.
    fn no_shared_piece(&self) -> Result<(), Refusal> {
        if self.missing.is_empty() {
            return Ok(());
        }
        let mut absent = vec![false; self.layout.file_count()];
        for file in &self.missing {
            if let Some(absent) = absent.get_mut(*file as usize) {
                *absent = true;
            }
        }
        let absent = |index: usize| absent.get(index).copied().unwrap_or_default();
        // The last file of each kind with bytes, and the last piece it is
        // in.
        let (mut linked, mut missing) = (None, None);
        for (index, file) in self.layout.files().enumerate() {
            let pieces = self.layout.file_pieces(index);
            if file.padding || pieces.is_empty() {
                continue;
            }
            let here = (index as u32, pieces.end - 1);
            let (own, other) = if absent(index) {
                (&mut missing, &linked)
            } else {
                (&mut linked, &missing)
            };
            if let Some((other, last)) = *other
                && last >= pieces.start
            {
                let (linked, missing) = if absent(index) {
                    (other, here.0)
                } else {
                    (here.0, other)
                };
                return Err(Refusal::SharedPiece { linked, missing });
            }
            *own = Some(here);
        }
        Ok(())
    }
}

// Refuses `dir` while it is anybody's.
fn nobodys(owner: Option<JobId>, dir: &Location, owners: &dyn Owners) -> Result<(), Refusal> {
    match owners.known(owner, dir) {
        Ok(false) => Ok(()),
        Ok(true) => Err(Refusal::DestinationExists),
        Err(error) => {
            tracing::warn!(dir = %dir, %error, "could not read whether a cross-seed folder is a torrent's");
            Err(Refusal::OwnerUnread)
        }
    }
}

// Takes `dir` away when it is a folder with nothing at all in it. The disk
// takes away no other, whatever comes into it meanwhile.
fn take_empty(dir: &Location, owners: &dyn Owners) -> Result<(), Refusal> {
    let disk = Disk::local();
    let empty = disk.stat_entry_blocking(dir).map_err(refused)?.is_folder()
        && disk.list_blocking(dir).map_err(refused)?.next().is_none();
    if !empty {
        return Err(Refusal::DestinationExists);
    }
    nobodys(None, dir, owners)?;
    disk.remove_dir_blocking(dir)
        .map_err(|error| match error.io().kind() {
            io::ErrorKind::DirectoryNotEmpty | io::ErrorKind::NotADirectory => {
                Refusal::DestinationExists
            }
            other => Refusal::Folder(other),
        })
}

// What a folder's own step came to.
fn refused(error: DiskError) -> Refusal {
    Refusal::Folder(error.io().kind())
}

// Why the entry of `file` could not be made: all that is in the folder this
// placement put there, so what has its name already is another of its files,
// and what is in its way another where it has a folder.
fn not_made(file: u32, error: &io::Error) -> Refusal {
    match error.kind() {
        io::ErrorKind::AlreadyExists | io::ErrorKind::NotADirectory => Refusal::PathTaken { file },
        cause => Refusal::File { file, cause },
    }
}

fn source_failed(file: u32, error: &io::Error) -> Refusal {
    match error.kind() {
        io::ErrorKind::NotFound => Refusal::SourceMissing { file },
        cause => Refusal::File { file, cause },
    }
}

// Whether each file of `layout` that `pairs` gives one of `source` is there
// now: a file of its length, inside the source's folder. For a thread that
// may block.
pub fn there(layout: &PieceLayout, pairs: &[Pair], source: &Files) -> Result<(), Refusal> {
    let held = source.placed();
    for pair in pairs {
        let file = pair.candidate;
        let listed = layout.file(file as usize).ok_or(Refusal::Path { file })?;
        // One with no byte is made, not linked.
        if listed.length > 0 {
            let place = held
                .place(pair.searchee as usize)
                .map_err(|_| Refusal::SourceMissing { file })?;
            source_file(&place, file, listed.length)?;
        }
    }
    Ok(())
}

// The file at `source`, open to be read: a file of `length` inside its
// torrent's folder.
fn source_file(source: &Place, file: u32, length: u64) -> Result<DiskFile, Refusal> {
    let Place { path, within } = source;
    let name = path
        .strip_prefix(within.dir())
        .ok_or(Refusal::SourceOutside { file })?;
    let opened = within
        .open_file(&name, Access::Read)
        .map_err(|error| match error {
            BeneathError::Outside { .. } => Refusal::SourceOutside { file },
            BeneathError::Io(error) => source_failed(file, &error),
            error @ BeneathError::NotUnder { .. } => source_failed(file, &error.into()),
        })?;
    let found = opened
        .stat()
        .map_err(|error| source_failed(file, error.io()))?;
    if !found.is_plain_file() || found.len != length {
        return Err(Refusal::SourceChanged { file });
    }
    Ok(opened)
}

// Whether the file `source` has a second entry of
// `kind` at `to` now; false where the disk makes none of that kind.
fn source_linked(
    links: &dyn Links,
    kind: LinkKind,
    source: &Place,
    to: &Location,
    file: u32,
    length: u64,
) -> Result<bool, Refusal> {
    let Place { path, within } = source;
    let source_failed = |error: DiskError| source_failed(file, error.io());
    let opened = source_file(source, file, length)?;
    let linked = match kind {
        LinkKind::Cloned => links.clone_file(&opened, to),
        // What a move leaves, and files that are nowhere new: neither is a
        // second entry.
        LinkKind::Copied | LinkKind::InPlace => return Ok(false),
        LinkKind::HardLinked => {
            // Storage that does not say how many names a file has would
            // have either torrent write through the other's.
            if opened.links().map_err(source_failed)?.is_none() {
                return Ok(false);
            }
            // By its real path: a link by name would be a second name of a
            // symbolic link, not of the file it leads to.
            let disk = Disk::local();
            let real = disk.canonicalize_blocking(path).map_err(source_failed)?;
            let within = disk
                .canonicalize_blocking(within.dir())
                .map_err(source_failed)?;
            if !real.lies_in(&within) {
                return Err(Refusal::SourceOutside { file });
            }
            links.hard_link(&real, to)
        }
    };
    match linked {
        Ok(Linked::Made) => Ok(true),
        Ok(Linked::Unsupported) => Ok(false),
        Err(error) => Err(not_made(file, &error)),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::super::layout::PieceFile;
    use super::*;
    use weaver_server_disk::store::OpenMode;

    // Mounts as a test has them: which links there are, and the file whose
    // link fails.
    struct Mount {
        clones: bool,
        hard_links: bool,
        fails_at: Option<&'static str>,
    }

    impl Mount {
        fn answer(
            &self,
            there: bool,
            to: &Location,
            make: impl FnOnce() -> io::Result<Linked>,
        ) -> io::Result<Linked> {
            if !there {
                return Ok(Linked::Unsupported);
            }
            if self.fails_at.is_some_and(|name| to.ends_with(name)) {
                return Err(io::ErrorKind::StorageFull.into());
            }
            make()
        }
    }

    impl Links for Mount {
        fn clone_file(&self, source: &DiskFile, to: &Location) -> io::Result<Linked> {
            self.answer(self.clones, to, || clone_exclusive(source, to))
        }

        fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
            self.answer(self.hard_links, to, || hard_link_exclusive(source, to))
        }
    }

    const LINKS_ONLY: Mount = Mount {
        clones: false,
        hard_links: true,
        fails_at: None,
    };

    fn layout(files: &[(&str, u64, bool)]) -> Arc<PieceLayout> {
        let files = files
            .iter()
            .map(|(name, length, padding)| PieceFile {
                name: (*name).to_owned(),
                length: *length,
                padding: *padding,
            })
            .collect();
        Arc::new(PieceLayout::new(1024, files).unwrap())
    }

    // A source of two files, one renamed on disk, and a candidate that has
    // them in folders of its own, with padding between and an empty file.
    struct Rig {
        temp: tempfile::TempDir,
        source: Arc<Files>,
        held: Location,
        parent: Location,
        placing: Arc<Placing>,
        // The jobs stored, or None when that does not read.
        stored: Option<Vec<u64>>,
        // The files another torrent lists, or None when that is not known.
        listed: Option<Vec<Location>>,
    }

    impl Owners for Rig {
        fn known(&self, owner: Option<JobId>, dir: &Location) -> Result<bool, StateError> {
            assert!(dir.lies_in(&self.parent));
            match &self.stored {
                // With no owner, whether any torrent has it.
                Some(jobs) => Ok(owner.map_or(!jobs.is_empty(), |job| jobs.contains(&job.0))),
                None => Err(weaver_server_db::persistence::StoreFault::injected("closed").into()),
            }
        }

        fn listed(&self, _: JobId, dir: &Location, files: &[Location]) -> Result<bool, Doubt> {
            assert!(files.iter().all(|file| file.lies_in(dir)));
            match &self.listed {
                Some(listed) => Ok(files.iter().any(|file| listed.contains(file))),
                None => Err(Doubt::NotIndexed(JobId(3))),
            }
        }
    }

    impl Rig {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let held = Location::local(temp.path().join("held"));
            std::fs::create_dir(&held).unwrap();
            std::fs::write(held.join("now.bin"), [1; 1500]).unwrap();
            std::fs::write(held.join("b.bin"), [2; 700]).unwrap();
            let layout = layout(&[("a.bin", 1500, false), ("b.bin", 700, false)]);
            let renamed = super::super::model::Renamed::from([(0, "now.bin".to_owned())]);
            let source = Arc::new(Files::new(&layout, &renamed, held.clone()).unwrap());
            let parent = Location::local(temp.path().join("complete/tv"));
            Self {
                temp,
                source,
                held,
                parent,
                placing: Arc::default(),
                stored: Some(Vec::new()),
                listed: Some(Vec::new()),
            }
        }

        fn place(&self, links: &dyn Links) -> Result<Placement, Refusal> {
            self.place_with(links, &[], &[])
        }

        // The same with `more` after its files, those `missing` names not
        // here.
        fn place_with(
            &self,
            links: &dyn Links,
            more: &[(&str, u64, bool)],
            missing: &[u32],
        ) -> Result<Placement, Refusal> {
            self.to_place(7, more, missing).run(links, self)
        }

        fn to_place(&self, job: u64, more: &[(&str, u64, bool)], missing: &[u32]) -> ToPlace {
            let pair = |candidate, searchee| Pair {
                candidate,
                searchee,
                tie: None,
            };
            ToPlace {
                job_id: JobId(job),
                parent: self.parent.clone(),
                tracker_dir: "tracker.example".to_owned(),
                name: " A/Set ".to_owned(),
                layout: layout(
                    &[
                        &[
                            ("x/y/b.bin", 700, false),
                            (".pad/324", 324, true),
                            ("x/a.bin", 1500, false),
                            ("x/none", 0, false),
                        ],
                        more,
                    ]
                    .concat(),
                ),
                renamed: Renamed::new(),
                pairs: vec![pair(0, 1), pair(2, 0), pair(3, 9)],
                missing: missing.to_vec(),
                source: Arc::clone(&self.source),
                placing: Arc::clone(&self.placing),
            }
        }

        // The files of job 7 where the source has them, its layout without
        // the empty file.
        fn over(&self, missing: &[u32]) -> Result<InPlace, Refusal> {
            let mut asked = self.to_place(7, &[], missing);
            asked.layout = layout(&[
                ("x/y/b.bin", 700, false),
                (".pad/324", 324, true),
                ("now.bin", 1500, false),
            ]);
            asked.pairs.truncate(2);
            in_place(
                &OnMount,
                &asked.layout,
                &asked.pairs,
                &asked.missing,
                &asked.source,
            )
        }

        // The folder job 7 made, as a process that died before storing its
        // torrent leaves it.
        fn cut_short(&self) -> Location {
            let more = [(".pad/548", 548, true), ("x/c.bin", 900, false)];
            let placed = self.place_with(&LINKS_ONLY, &more, &[5]).unwrap();
            placed.dir.clone()
        }

        // What job 8 makes of the same torrent.
        fn again(&self) -> Result<Placement, Refusal> {
            let more = [(".pad/548", 548, true), ("x/c.bin", 900, false)];
            self.to_place(8, &more, &[5]).run(&LINKS_ONLY, self)
        }

        // Nothing of the placement is left, down to the folders it shares.
        fn assert_untouched(&self) {
            assert!(!self.parent.join(CROSS_SEED_DIR).exists());
            assert_eq!(std::fs::read(self.held.join("now.bin")).unwrap(), [1; 1500]);
            assert_eq!(std::fs::read(self.held.join("b.bin")).unwrap(), [2; 700]);
        }
    }

    // Every file is the source's, under the name it has now: kept where it is
    // not the candidate's own. The folders are the source's to begin with.
    #[test]
    fn a_whole_match_is_read_where_its_source_has_it() {
        let rig = Rig::new();
        let over = rig.over(&[]).unwrap();
        assert_eq!(over.dir, rig.held);
        assert_eq!(over.names, ["b.bin", "now.bin"]);
        assert_eq!(over.renamed, Renamed::from([(0, "b.bin".to_owned())]));
        assert!(over.still(&rig.source));
        rig.assert_untouched();
    }

    // A folder in a name is the source's too.
    #[test]
    fn a_file_in_a_folder_keeps_its_folder() {
        let rig = Rig::new();
        std::fs::create_dir_all(rig.held.join("in/it")).unwrap();
        std::fs::write(rig.held.join("in/it/c.bin"), [3; 90]).unwrap();
        let held = layout(&[("in/it/c.bin", 90, false)]);
        let source = Files::new(&held, &Renamed::new(), rig.held.clone()).unwrap();
        let pair = Pair {
            candidate: 0,
            searchee: 0,
            tie: None,
        };
        let asked = layout(&[("d.bin", 90, false)]);
        let over = in_place(&OnMount, &asked, &[pair], &[], &source).unwrap();
        assert_eq!(over.names, ["in/it/c.bin"]);
        // Another set of files is not the one looked at.
        assert!(!over.still(&rig.source));
    }

    #[test]
    fn a_match_that_is_not_whole_is_not_read_in_place() {
        let rig = Rig::new();
        assert_eq!(rig.over(&[4]).unwrap_err(), Refusal::NoLink);
        // Nor is one with a file no pair names.
        let asked = rig.to_place(7, &[], &[]);
        let pairs = &asked.pairs[..2];
        let refused = in_place(&OnMount, &asked.layout, pairs, &[], &asked.source).unwrap_err();
        assert_eq!(refused, Refusal::NoLink);
        // An empty file its source never made is not there to read.
        let refused =
            in_place(&OnMount, &asked.layout, &asked.pairs, &[], &asked.source).unwrap_err();
        assert_eq!(refused, Refusal::SourceMissing { file: 3 });
    }

    #[test]
    fn a_file_that_is_not_the_one_matched_is_not_read_in_place() {
        let rig = Rig::new();
        std::fs::write(rig.held.join("b.bin"), [2; 699]).unwrap();
        assert!(matches!(
            rig.over(&[]).unwrap_err(),
            Refusal::SourceChanged { file: 0 }
        ));
        std::fs::remove_file(rig.held.join("b.bin")).unwrap();
        assert_eq!(
            rig.over(&[]).unwrap_err(),
            Refusal::SourceMissing { file: 0 }
        );
        // A folder where the file was is none either.
        std::fs::create_dir(rig.held.join("b.bin")).unwrap();
        assert!(matches!(
            rig.over(&[]).unwrap_err(),
            Refusal::File { .. } | Refusal::SourceChanged { .. }
        ));
    }

    // The name on disk would not read back as the name a torrent was given.
    #[cfg(unix)]
    #[test]
    fn a_name_that_cannot_be_kept_is_not_read_in_place() {
        let rig = Rig::new();
        let name = "c\u{1}.bin";
        std::fs::write(rig.held.join(name), [3; 90]).unwrap();
        let held = layout(&[(name, 90, false)]);
        let source = Files::new(&held, &Renamed::new(), rig.held.clone()).unwrap();
        let pair = || Pair {
            candidate: 0,
            searchee: 0,
            tie: None,
        };
        let asked = layout(&[("c.bin", 90, false)]);
        let refused = in_place(&OnMount, &asked, &[pair()], &[], &source).unwrap_err();
        assert_eq!(refused, Refusal::NoLink);
        // The candidate's own name, it is not one to keep.
        assert!(
            in_place(&OnMount, &held, &[pair()], &[], &source)
                .unwrap()
                .renamed
                .is_empty()
        );
    }

    fn assert_placed(dir: &Path) {
        assert_eq!(std::fs::read(dir.join("x/a.bin")).unwrap(), [1; 1500]);
        assert_eq!(std::fs::read(dir.join("x/y/b.bin")).unwrap(), [2; 700]);
        assert_eq!(std::fs::read(dir.join("x/none")).unwrap(), [0; 0]);
        assert!(!dir.join(".pad").exists());
    }

    #[test]
    fn files_are_linked_at_the_candidates_own_paths_by_what_the_disk_makes() {
        let rig = Rig::new();
        let placed = rig.place(&OnMount).unwrap();
        assert_eq!(
            placed.dir,
            rig.parent.join("cross-seed/tracker.example/A_Set")
        );
        assert_placed(&placed.dir);
        // What the disk makes says what a write to one does to the other.
        std::fs::write(placed.dir.join("x/a.bin"), [9; 1500]).unwrap();
        let source = std::fs::read(rig.held.join("now.bin")).unwrap();
        match placed.link {
            LinkKind::Cloned => assert_eq!(source, [1; 1500]),
            LinkKind::HardLinked => assert_eq!(source, [9; 1500]),
            LinkKind::Copied | LinkKind::InPlace => panic!("a placement makes a second entry"),
        }
    }

    #[test]
    fn files_are_hard_linked_where_no_clone_is_made() {
        let rig = Rig::new();
        let placed = rig.place(&LINKS_ONLY).unwrap();
        assert_eq!(placed.link, LinkKind::HardLinked);
        assert_placed(&placed.dir);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let inode = |path: Location| std::fs::metadata(path).unwrap().ino();
            assert_eq!(
                inode(placed.dir.join("x/a.bin")),
                inode(rig.held.join("now.bin"))
            );
        }
        placed.undo();
        rig.assert_untouched();
    }

    #[test]
    fn a_disk_that_makes_no_link_is_a_refusal_and_never_a_copy() {
        let rig = Rig::new();
        let none = Mount {
            clones: false,
            hard_links: false,
            fails_at: None,
        };
        assert_eq!(rig.place(&none).unwrap_err(), Refusal::NoLink);
        rig.assert_untouched();
    }

    // An empty file its source never made is made there, in a folder not
    // there either, and taken away with the folder when the torrent is not
    // added.
    #[test]
    fn an_empty_file_its_source_never_made_is_made_in_place() {
        let rig = Rig::new();
        let content = [
            ("now.bin", 1500, false),
            ("b.bin", 700, false),
            ("sub/none", 0, false),
        ];
        let held = layout(&content);
        let source = Files::new(&held, &Renamed::new(), rig.held.clone()).unwrap();
        let pairs = [0, 1, 2].map(|file| Pair {
            candidate: file,
            searchee: file,
            tie: None,
        });
        let before = listed(rig.held.as_ref());
        let settled = Settled::default();
        let over = in_place(&settled, &held, &pairs, &[], &source).unwrap();
        assert_eq!(over.names, ["now.bin", "b.bin", "sub/none"]);
        assert_eq!(std::fs::read(rig.held.join("sub/none")).unwrap(), b"");
        assert_eq!(
            settled.at(),
            [
                rig.held.join("sub/none"),
                rig.held.join("sub"),
                rig.held.clone()
            ]
        );
        over.undo();
        assert_eq!(listed(rig.held.as_ref()), before);

        // One refused for a later file leaves none it made.
        std::fs::remove_file(rig.held.join("b.bin")).unwrap();
        let last_first = [pairs[2], pairs[0], pairs[1]];
        let refused = in_place(&OnMount, &held, &last_first, &[], &source).unwrap_err();
        assert_eq!(refused, Refusal::SourceMissing { file: 1 });
        assert!(!rig.held.join("sub").exists());
    }

    // What leads out of the source's folder is made nothing at.
    #[cfg(unix)]
    #[test]
    fn an_empty_file_is_never_made_outside_its_sources_folder() {
        let rig = Rig::new();
        let outside = rig.temp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, rig.held.join("sub")).unwrap();
        let held = layout(&[("sub/none", 0, false)]);
        let source = Files::new(&held, &Renamed::new(), rig.held.clone()).unwrap();
        let pair = Pair {
            candidate: 0,
            searchee: 0,
            tie: None,
        };
        let refused = in_place(&OnMount, &held, &[pair], &[], &source).unwrap_err();
        assert_eq!(refused, Refusal::SourceOutside { file: 0 });
        assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
    }

    // Hard links, and what was put on the disk, in order.
    #[derive(Default)]
    struct Settled {
        at: Mutex<Vec<Location>>,
        fails: bool,
    }

    impl Settled {
        fn at(&self) -> Vec<Location> {
            self.at.lock().unwrap().clone()
        }
    }

    impl Links for Settled {
        fn clone_file(&self, source: &DiskFile, to: &Location) -> io::Result<Linked> {
            LINKS_ONLY.clone_file(source, to)
        }

        fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
            LINKS_ONLY.hard_link(source, to)
        }

        fn sync(&self, at: &Location) -> io::Result<()> {
            if self.fails {
                return Err(io::ErrorKind::StorageFull.into());
            }
            self.at.lock().unwrap().push(at.clone());
            OnMount.sync(at)
        }
    }

    // Before its torrent can be stored, every folder with an entry more is on
    // the disk, once, and every file made here; no file that is the source's
    // is written out.
    #[test]
    fn a_placement_is_on_the_disk_once_it_is_made() {
        let rig = Rig::new();
        let settled = Settled::default();
        let placed = rig.place(&settled).unwrap();
        let dir = &placed.dir;
        let mut at = settled.at();
        let count = at.len();
        at.sort_by_key(ToString::to_string);
        at.dedup();
        assert_eq!(at.len(), count, "each once");
        let mut expected = vec![
            rig.parent.parent().unwrap().parent().unwrap(),
            rig.parent.parent().unwrap(),
            rig.parent.clone(),
            rig.parent.join("cross-seed"),
            rig.parent.join("cross-seed/tracker.example"),
            dir.clone(),
            dir.join(OUTPUT_DIR_MARKER),
            dir.join(UNFINISHED_DIR_MARK),
            dir.join("x"),
            dir.join("x/y"),
            dir.join("x/none"),
        ];
        expected.sort_by_key(ToString::to_string);
        assert_eq!(at, expected);
        placed.undo();

        let failing = Settled {
            fails: true,
            ..Settled::default()
        };
        assert_eq!(
            rig.place(&failing).unwrap_err(),
            Refusal::Folder(io::ErrorKind::StorageFull)
        );
        rig.assert_untouched();
    }

    // Every path under `dir`, sorted.
    fn listed(dir: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        let mut folders = vec![dir.to_path_buf()];
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder).unwrap() {
                let entry = entry.unwrap();
                if entry.file_type().unwrap().is_dir() {
                    folders.push(entry.path());
                }
                found.push(entry.path());
            }
        }
        found.sort();
        found
    }

    #[test]
    fn a_folder_left_by_a_placement_cut_short_is_taken() {
        let rig = Rig::new();
        let dir = rig.cut_short();
        // One of its files never came to be, one is there without its bytes.
        std::fs::remove_file(dir.join("x/none")).unwrap();
        std::fs::remove_file(dir.join("x/y/b.bin")).unwrap();
        std::fs::write(dir.join("x/y/b.bin"), b"").unwrap();
        let placed = rig.again().unwrap();
        assert_eq!(placed.dir, dir);
        assert_eq!(output_dir_owner(&dir), Some(OutputDirOwner::Job(JobId(8))));
        assert_placed(&dir);
        placed.undo();
        rig.assert_untouched();
    }

    // A file another torrent lists is that one's, whatever the folder's marks
    // say, and one that may be is left until it is known.
    #[test]
    fn a_folder_left_behind_with_a_file_a_torrent_lists_stays() {
        let mut rig = Rig::new();
        let dir = rig.cut_short();
        let before = listed(&dir);
        for (file, refused) in [
            (Some("x/y/b.bin"), Refusal::DestinationExists),
            (Some("x/none"), Refusal::DestinationExists),
            (None, Refusal::OwnerUnread),
        ] {
            rig.listed = file.map(|file| vec![dir.join(file)]);
            assert_eq!(rig.again().unwrap_err(), refused);
            assert_eq!(listed(&dir), before);
        }
        rig.listed = Some(vec![rig.held.join("now.bin")]);
        assert_placed(&rig.again().unwrap().dir);
    }

    // A torrent removed with its files kept, whose history is deleted, is
    // stored nowhere, and so is every torrent of another database. Its
    // folder has its marker, and only files a placement would make.
    #[test]
    fn a_folder_whose_files_were_kept_is_never_taken() {
        let rig = Rig::new();
        let more = [(".pad/548", 548, true), ("x/c.bin", 900, false)];
        let placed = rig.place_with(&LINKS_ONLY, &more, &[5]).unwrap();
        placed.stored();
        let dir = placed.dir.clone();
        drop(placed);
        assert_eq!(output_dir_owner(&dir), Some(OutputDirOwner::Job(JobId(7))));
        let before = listed(&dir);
        assert_eq!(rig.again().unwrap_err(), Refusal::DestinationExists);
        assert_eq!(listed(&dir), before);
        // Nor on the word of a folder by the mark's name.
        std::fs::create_dir(dir.join(UNFINISHED_DIR_MARK)).unwrap();
        assert_eq!(rig.again().unwrap_err(), Refusal::DestinationExists);
        std::fs::remove_dir(dir.join(UNFINISHED_DIR_MARK)).unwrap();
        assert_eq!(listed(&dir), before);
        assert_placed(&dir);
    }

    #[test]
    fn a_placement_finished_and_undone_leaves_nothing() {
        let rig = Rig::new();
        let placed = rig.place(&LINKS_ONLY).unwrap();
        assert!(is_unfinished_output_dir(&placed.dir).unwrap());
        placed.stored();
        assert!(!placed.dir.join(UNFINISHED_DIR_MARK).exists());
        placed.undo();
        rig.assert_untouched();
    }

    // What cannot be taken away keeps the mark, by which the next placement
    // takes it.
    #[test]
    fn what_an_undo_leaves_is_taken_by_the_next_placement() {
        let rig = Rig::new();
        let more = [(".pad/548", 548, true), ("x/c.bin", 900, false)];
        let placed = rig.place_with(&LINKS_ONLY, &more, &[5]).unwrap();
        let dir = placed.dir.clone();
        let mine = dir.join("x/mine");
        std::fs::write(&mine, b"mine").unwrap();
        placed.undo();
        assert!(is_unfinished_output_dir(&dir).unwrap());
        assert_eq!(rig.again().unwrap_err(), Refusal::DestinationExists);
        assert_eq!(std::fs::read(&mine).unwrap(), b"mine");
        std::fs::remove_file(&mine).unwrap();
        let _placed = rig.again().unwrap();
        assert_placed(&dir);
    }

    #[test]
    fn an_empty_folder_is_taken_unless_a_torrent_has_it() {
        let mut rig = Rig::new();
        let dir = rig.parent.join("cross-seed/tracker.example/A_Set");
        std::fs::create_dir_all(&dir).unwrap();
        rig.stored = Some(vec![3]);
        assert_eq!(rig.place(&OnMount).unwrap_err(), Refusal::DestinationExists);
        rig.stored = None;
        assert_eq!(rig.place(&OnMount).unwrap_err(), Refusal::OwnerUnread);
        assert!(dir.exists());
        rig.stored = Some(Vec::new());
        let placed = rig.place(&OnMount).unwrap();
        assert_eq!(placed.dir, dir);
        assert_placed(&dir);
        drop(placed);
        // One of a folder that holds one is not empty.
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::create_dir_all(dir.join("x")).unwrap();
        assert_eq!(rig.place(&OnMount).unwrap_err(), Refusal::DestinationExists);
        assert!(dir.join("x").exists());
    }

    #[test]
    fn a_folder_of_a_job_stored_or_being_placed_is_left_as_it_is() {
        let mut rig = Rig::new();
        let dir = rig.cut_short();
        let before = listed(&dir);
        rig.stored = Some(vec![7]);
        assert_eq!(rig.again().unwrap_err(), Refusal::DestinationExists);
        rig.stored = None;
        assert_eq!(rig.again().unwrap_err(), Refusal::OwnerUnread);
        assert_eq!(listed(&dir), before);

        // One made and not stored yet is no other's to take, until it is let
        // go of.
        rig.stored = Some(Vec::new());
        let placed = rig.again().unwrap();
        let refused = rig.again().unwrap_err();
        assert_eq!(refused, Refusal::BeingPlaced);
        assert!(!refused.is_final());
        assert_eq!(listed(&dir), before);
        drop(placed);
        let _placed = rig.again().unwrap();
    }

    // What the mark says is that it is there: a process that died, or lost
    // its power, as it wrote one leaves any part of it.
    #[test]
    fn a_mark_counts_whatever_is_in_it() {
        for mark in [&b""[..], b"weaver", b"weaver-unfinished-v1:6\n"] {
            let rig = Rig::new();
            let dir = rig.cut_short();
            std::fs::write(dir.join(UNFINISHED_DIR_MARK), mark).unwrap();
            assert_placed(&rig.again().unwrap().dir);
        }
    }

    // A process that died between a folder's marker and its mark leaves the
    // marker alone.
    #[test]
    fn a_folder_with_its_marker_alone_is_taken_once_its_job_is_nobodys() {
        let mut rig = Rig::new();
        let shared = [CROSS_SEED_DIR, "tracker.example"];
        let dir = make_under_shared_dirs(&rig.parent, &shared, "A_Set", JobId(7)).unwrap();
        let before = listed(&dir);
        rig.stored = Some(vec![7]);
        assert_eq!(rig.again().unwrap_err(), Refusal::DestinationExists);
        rig.stored = Some(Vec::new());
        let other = rig.placing.begin(&rig.held, JobId(7));
        assert_eq!(rig.again().unwrap_err(), Refusal::BeingPlaced);
        drop(other);
        std::fs::write(dir.join("mine"), b"mine").unwrap();
        assert_eq!(rig.again().unwrap_err(), Refusal::DestinationExists);
        std::fs::remove_file(dir.join("mine")).unwrap();
        assert_eq!(listed(&dir), before);
        assert_placed(&rig.again().unwrap().dir);
    }

    // Another placement can begin, and end, while one asks the database.
    #[test]
    fn nothing_is_locked_while_the_database_is_asked() {
        struct Asked<'a>(&'a Rig, std::cell::Cell<u32>);
        impl Asked<'_> {
            fn free(&self) {
                assert!(self.0.placing.folders.try_lock().is_ok());
                self.1.set(self.1.get() + 1);
            }
        }
        impl Owners for Asked<'_> {
            fn known(&self, owner: Option<JobId>, dir: &Location) -> Result<bool, StateError> {
                self.free();
                self.0.known(owner, dir)
            }

            fn listed(
                &self,
                owner: JobId,
                dir: &Location,
                files: &[Location],
            ) -> Result<bool, Doubt> {
                self.free();
                self.0.listed(owner, dir, files)
            }
        }
        let rig = Rig::new();
        rig.cut_short();
        let more = [(".pad/548", 548, true), ("x/c.bin", 900, false)];
        let asked = Asked(&rig, Default::default());
        let placed = rig.to_place(8, &more, &[5]).run(&LINKS_ONLY, &asked);
        assert_placed(&placed.unwrap().dir);
        assert_eq!(asked.1.get(), 2);
    }

    // Whatever it is, one thing a placement did not make keeps all of it.
    #[test]
    fn a_foreign_file_in_a_folder_left_behind_keeps_it() {
        type Spoils = fn(&Location) -> io::Result<()>;
        let spoils: [(&str, Spoils); 6] = [
            ("an unfinished mark below the top", |dir| {
                mark_unfinished_output_dir(&dir.join("x"))
            }),
            ("a file of no torrent", |dir| {
                std::fs::write(dir.join("x/mine.txt"), b"mine")
            }),
            ("a folder of no torrent", |dir| {
                std::fs::create_dir(dir.join("x/mine"))
            }),
            ("a file of another length", |dir| {
                std::fs::write(dir.join("x/none"), b"mine")
            }),
            ("a missing file with bytes", |dir| {
                std::fs::write(dir.join("x/c.bin"), [3; 900])
            }),
            #[cfg(unix)]
            ("a link where a file goes", |dir| {
                std::fs::remove_file(dir.join("x/none"))?;
                std::os::unix::fs::symlink(dir.join("x/a.bin"), dir.join("x/none"))
            }),
            #[cfg(not(unix))]
            ("a marker below the top", |dir| {
                std::fs::write(dir.join("x").join(OUTPUT_DIR_MARKER), b"mine")
            }),
        ];
        for (what, spoil) in spoils {
            let rig = Rig::new();
            let dir = rig.cut_short();
            spoil(&dir).unwrap();
            let before = listed(&dir);
            assert_eq!(
                rig.again().unwrap_err(),
                Refusal::DestinationExists,
                "{what}"
            );
            assert_eq!(listed(&dir), before, "{what}");
        }
    }

    // A path another file of the torrent has is found while placing, by a
    // file with bytes, by an empty one and by one the source has not.
    #[test]
    fn a_path_the_disk_takes_for_anothers_is_refused() {
        let rig = Rig::new();
        struct Taken;
        impl Links for Taken {
            fn clone_file(&self, _: &DiskFile, to: &Location) -> io::Result<Linked> {
                if to.ends_with("a.bin") {
                    return Err(io::ErrorKind::AlreadyExists.into());
                }
                Ok(Linked::Unsupported)
            }

            fn hard_link(&self, source: &Location, to: &Location) -> io::Result<Linked> {
                if to.ends_with("a.bin") {
                    return Err(io::ErrorKind::AlreadyExists.into());
                }
                hard_link_exclusive(source, to)
            }
        }
        assert_eq!(
            rig.place(&Taken).unwrap_err(),
            Refusal::PathTaken { file: 2 }
        );
        rig.assert_untouched();
        // Its folder would be where a file is.
        let more = [(".pad/548", 548, true), ("x/a.bin/c.bin", 900, false)];
        assert_eq!(
            rig.place_with(&LINKS_ONLY, &more, &[5]).unwrap_err(),
            Refusal::PathTaken { file: 5 }
        );
        rig.assert_untouched();
    }

    // Its files go under the names the folder takes, where the metainfo has
    // others.
    #[test]
    fn files_are_placed_under_the_names_they_are_given() {
        let rig = Rig::new();
        let place = ToPlace {
            renamed: Renamed::from([(0, "x/y/b_.bin".to_owned())]),
            ..rig.to_place(9, &[], &[])
        };
        let placement = place.run(&LINKS_ONLY, &rig).unwrap();
        let there = |name: &str| {
            Disk::local()
                .stat_entry_blocking(&placement.dir.join(name))
                .is_ok()
        };
        assert!(there("x/y/b_.bin") && there("x/a.bin"));
        assert!(!there("x/y/b.bin"));
    }

    // Some disks take names for one that differ in more than case. Where
    // this one does, a missing file with the name of a linked one is
    // refused, and the source's file is never written to.
    #[test]
    fn a_missing_file_never_shares_a_linked_files_name() {
        let rig = Rig::new();
        std::fs::write(rig.temp.path().join("ss"), b"one").unwrap();
        if !rig.temp.path().join("\u{df}").exists() {
            return;
        }
        std::fs::write(rig.held.join("ss.nfo"), [5; 2000]).unwrap();
        let held = layout(&[("ss.nfo", 2000, false)]);
        let place = ToPlace {
            job_id: JobId(9),
            layout: layout(&[
                ("ss.nfo", 2000, false),
                (".pad/48", 48, true),
                ("\u{df}.nfo", 30, false),
            ]),
            pairs: vec![Pair {
                candidate: 0,
                searchee: 0,
                tie: None,
            }],
            missing: vec![2],
            source: Arc::new(Files::new(&held, &Default::default(), rig.held.clone()).unwrap()),
            ..rig.to_place(9, &[], &[])
        };
        assert_eq!(
            place.run(&LINKS_ONLY, &rig).unwrap_err(),
            Refusal::PathTaken { file: 2 }
        );
        assert_eq!(std::fs::read(rig.held.join("ss.nfo")).unwrap(), [5; 2000]);
        rig.assert_untouched();
    }

    // `a.bin` ends 476 bytes into the third piece.
    #[test]
    fn a_missing_file_that_starts_a_piece_is_placed_beside_hard_links() {
        let rig = Rig::new();
        let more = [(".pad/548", 548, true), ("x/c.bin", 900, false)];
        let placed = rig.place_with(&LINKS_ONLY, &more, &[5]).unwrap();
        assert_eq!(placed.link, LinkKind::HardLinked);
        assert_placed(&placed.dir);
        // There, and empty: what is fetched of it is written to no file but
        // its own.
        assert_eq!(std::fs::read(placed.dir.join("x/c.bin")).unwrap(), [0; 0]);
        placed.undo();
        rig.assert_untouched();
    }

    #[test]
    fn a_piece_of_a_held_and_a_missing_file_refuses_hard_links_alone() {
        let rig = Rig::new();
        let more = [("x/c.bin", 900, false), ("x/d.bin", 10, false)];
        assert_eq!(
            rig.place_with(&LINKS_ONLY, &more, &[4, 5]).unwrap_err(),
            Refusal::SharedPiece {
                linked: 2,
                missing: 4
            }
        );
        rig.assert_untouched();
        // Clones are written like any file. This disk is only asked for one.
        struct Cloning;
        impl Links for Cloning {
            fn clone_file(&self, source: &DiskFile, to: &Location) -> io::Result<Linked> {
                let mut bytes = vec![0; source.stat()?.len as usize];
                source.read_exact_at(0, &mut bytes)?;
                Disk::local()
                    .open_blocking(to, OpenMode::CreateNew)?
                    .write_all_at(0, &bytes)?;
                Ok(Linked::Made)
            }

            fn hard_link(&self, _: &Location, _: &Location) -> io::Result<Linked> {
                unreachable!("a clone was made")
            }
        }
        let placed = rig.place_with(&Cloning, &more, &[4, 5]).unwrap();
        assert_eq!(placed.link, LinkKind::Cloned);
        assert_placed(&placed.dir);
        placed.undo();
        rig.assert_untouched();
    }

    #[test]
    fn a_failure_part_way_leaves_no_file_or_folder() {
        let rig = Rig::new();
        let failing = Mount {
            fails_at: Some("a.bin"),
            ..LINKS_ONLY
        };
        assert_eq!(
            rig.place(&failing).unwrap_err(),
            Refusal::File {
                file: 2,
                cause: io::ErrorKind::StorageFull
            }
        );
        rig.assert_untouched();
    }

    #[test]
    fn a_folder_there_already_is_refused_and_stays() {
        let rig = Rig::new();
        let taken = rig.parent.join("cross-seed/tracker.example/A_Set");
        std::fs::create_dir_all(&taken).unwrap();
        std::fs::write(taken.join("mine"), b"mine").unwrap();
        assert_eq!(rig.place(&OnMount).unwrap_err(), Refusal::DestinationExists);
        assert_eq!(std::fs::read(taken.join("mine")).unwrap(), b"mine");
        assert_eq!(std::fs::read_dir(&taken).unwrap().count(), 1);
    }

    #[test]
    fn a_source_file_gone_or_of_another_length_is_refused() {
        let rig = Rig::new();
        std::fs::write(rig.held.join("now.bin"), [1; 1499]).unwrap();
        assert_eq!(
            rig.place(&OnMount).unwrap_err(),
            Refusal::SourceChanged { file: 2 }
        );
        std::fs::remove_file(rig.held.join("now.bin")).unwrap();
        assert_eq!(
            rig.place(&OnMount).unwrap_err(),
            Refusal::SourceMissing { file: 2 }
        );
        assert!(!rig.parent.join(CROSS_SEED_DIR).exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_source_file_that_leads_outside_its_folder_is_refused() {
        let rig = Rig::new();
        let outside = rig.temp.path().join("outside");
        std::fs::write(&outside, [1; 1500]).unwrap();
        std::fs::remove_file(rig.held.join("now.bin")).unwrap();
        std::os::unix::fs::symlink(&outside, rig.held.join("now.bin")).unwrap();
        assert_eq!(
            rig.place(&LINKS_ONLY).unwrap_err(),
            Refusal::SourceOutside { file: 2 }
        );
        assert!(!rig.parent.join(CROSS_SEED_DIR).exists());
    }

    #[test]
    fn a_trackers_folder_is_its_host_alone() {
        let named =
            |url: &str| tracker_dir(&[super::super::metainfo::tracker(0, url.as_bytes()).unwrap()]);
        assert_eq!(
            named("https://user:word@Tracker.Example:8443/0123456789abcdef/announce?passkey=k"),
            "tracker.example"
        );
        assert_eq!(named("udp://[2001:db8::1]:80/k/announce"), "[2001_db8__1]");
        assert_eq!(tracker_dir(&[]), "no-tracker");
    }
}
