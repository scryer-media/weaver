// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A cross-seed's files, put where its torrent reads them as second entries
// of the files another torrent has: each a clone where the disk makes one,
// else a hard link, and never a copy. All of a placement is of one kind,
// decided on its first file. One that fails part way takes away the entries
// and folders it made, and nothing else.
//
// Or nothing is put anywhere: the files are the source's own, where they
// are, each under the name the source has it by (`in_place`).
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
// Everything here waits on a disk, so it runs off the async runtime.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::Notify;
use tokio::sync::futures::Notified;

use weaver_model::files::sanitize_path_component;
use weaver_server_base::jobs::ids::JobId;
use weaver_server_cross_seed::matcher::Pair;
use weaver_server_db::persistence::StateError;
use weaver_server_disk::operations::disk::beneath::{self, Access, BeneathError};
use weaver_server_disk::runtime::fs::{Linked, clone_exclusive, hard_link_exclusive};
use weaver_server_jobs::jobs::working_dir::{
    OUTPUT_DIR_MARKER, OutputDirOwner, UNFINISHED_DIR_MARK, finish_output_dir,
    is_unfinished_output_dir, make_under_shared_dirs, mark_unfinished_output_dir, output_dir_owner,
    remove_emptied_output_dir,
};

use super::files::{Files, relative, slashed, valid_name};
use super::layout::PieceLayout;
use super::model::{Adopted, LinkKind, Renamed, TrackerEntry};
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
    fn clone_file(&self, source: &File, to: &Path) -> io::Result<Linked>;
    fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked>;
}

// As the mount makes them.
pub struct OnMount;

impl Links for OnMount {
    fn clone_file(&self, source: &File, to: &Path) -> io::Result<Linked> {
        clone_exclusive(source, to)
    }

    fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked> {
        hard_link_exclusive(source, to)
    }
}

// Whether a job's folder, or a file in it, is still anybody's.
pub trait Owners {
    // Whether `owner`, the job `dir`'s marker names if it has one, is
    // queued, stored, being removed or in history, or a torrent here, one
    // being removed too, has anything in `dir`.
    fn known(&self, owner: Option<JobId>, dir: &Path) -> Result<bool, StateError>;

    // Whether a torrent here, one being removed too, has anything in each of
    // `dirs`, of one read.
    fn held(&self, dirs: &[&Path]) -> Result<Vec<bool>, StateError>;

    // Whether a torrent lists any of the files under each of some folders,
    // by the index every removal asks (`super::shared`), of one lookup.
    fn listed(&self, under: &[(&Path, &[PathBuf])]) -> Result<Vec<bool>, Doubt>;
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
    fn begin(self: &Arc<Self>, dir: &Path, job_id: JobId) -> Option<Placed> {
        use std::collections::hash_map::Entry;
        let folder = dir.to_string_lossy().to_lowercase();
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

// Why the files of a cross-seed cannot be its source's where they are. It
// is then linked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum NotInPlace {
    #[error("it has a file the torrent matched has none of")]
    Partial,
    #[error("the torrent matched is being moved, renamed or removed")]
    SourceChanging,
    #[error("a file matched is not one it can read where it is: {0}")]
    Source(Refusal),
    #[error("the name the file matched to file {file} has on disk cannot be kept")]
    Name { file: u32 },
    #[error("the folder of its own could not be made")]
    Folder,
}

// The files of a cross-seed as its source has them.
#[derive(Debug)]
pub struct InPlace {
    // The folder the source's files are under.
    pub dir: PathBuf,
    // The source's name of each file the cross-seed's metainfo names
    // otherwise.
    pub renamed: Renamed,
    // Every file's name under `dir`.
    pub names: Vec<String>,
    // The source's names, to tell a rename since.
    of: Arc<Vec<Option<PathBuf>>>,
}

impl InPlace {
    // Nothing moved or renamed a file of `source` since.
    pub fn still(&self, source: &Files) -> bool {
        source.dir() == self.dir && Arc::ptr_eq(&source.names(), &self.of)
    }

    // All of it was there before the cross-seed, which deletes none of it.
    pub fn adopted(&self) -> Adopted {
        let folders: BTreeSet<&str> = self
            .names
            .iter()
            .flat_map(|name| name.match_indices('/').map(|(end, _)| &name[..end]))
            .chain([""])
            .collect();
        Adopted {
            all_files: true,
            files: Vec::new(),
            dirs: folders.into_iter().map(str::to_owned).collect(),
        }
    }
}

// Each file of `layout` where `source` has the one it is paired with: a
// whole match, every file there now at its length, under a name a torrent
// may keep. For a thread that may block.
pub fn in_place(
    layout: &PieceLayout,
    pairs: &[Pair],
    missing: &[u32],
    source: &Files,
) -> Result<InPlace, NotInPlace> {
    let files = layout.files().filter(|file| !file.padding).count();
    if !missing.is_empty() || pairs.len() != files {
        return Err(NotInPlace::Partial);
    }
    let (dir, of) = (source.dir(), source.names());
    let held = source.placed();
    let mut renamed = Renamed::new();
    let mut names = Vec::with_capacity(pairs.len());
    for pair in pairs {
        let file = pair.candidate;
        let listed = layout
            .file(file as usize)
            .ok_or(NotInPlace::Source(Refusal::Path { file }))?;
        let there = held
            .place(pair.searchee as usize)
            .map_err(|_| NotInPlace::Source(Refusal::SourceMissing { file }))?;
        source_file(&there, file, listed.length).map_err(NotInPlace::Source)?;
        let now = of
            .get(pair.searchee as usize)
            .and_then(Option::as_deref)
            .ok_or(NotInPlace::Source(Refusal::SourceMissing { file }))?;
        let name = slashed(now);
        let original =
            relative(&listed.name).map_err(|_| NotInPlace::Source(Refusal::Path { file }))?;
        if original != now {
            // Read back, it is that name and no other.
            if !valid_name(&name).is_ok_and(|read| read == now) {
                return Err(NotInPlace::Name { file });
            }
            renamed.insert(file, name.clone());
        }
        names.push(name);
    }
    drop(held);
    Ok(InPlace {
        dir,
        renamed,
        names,
        of,
    })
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
    pub parent: PathBuf,
    // Of `tracker_dir`.
    pub tracker_dir: String,
    // The candidate's name, as its metainfo has it.
    pub name: String,
    pub layout: Arc<PieceLayout>,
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
    pub dir: PathBuf,
    pub link: LinkKind,
    made: Made,
    _placed: Placed,
}

impl Placement {
    // Its torrent is stored: the folder is no longer one a placement left.
    // One whose mark stays is known by its torrent, and loses it with that.
    pub fn stored(&self) {
        if let Err(error) = finish_output_dir(&self.dir, self.made.job_id) {
            tracing::warn!(dir = %self.dir.display(), %error, "the mark of an unfinished cross-seed stays on a stored one's folder");
        }
    }

    // Takes away what was placed, for a torrent known not to be stored.
    pub fn undo(self) {
        self.made.undo();
    }
}

// The entries a placement made, in the order it made them.
#[derive(Debug)]
struct Made {
    job_id: JobId,
    dir: PathBuf,
    files: Vec<PathBuf>,
    folders: Vec<PathBuf>,
}

impl Made {
    // The mark goes with the folder, and stays with anything that does: the
    // next placement takes the rest away.
    fn undo(self) {
        let mut all = true;
        let mut stays = |path: &Path, error: io::Error| {
            all = false;
            tracing::warn!(path = %path.display(), %error, "part of a cross-seed that was not added stays");
        };
        for file in &self.files {
            if let Err(error) = std::fs::remove_file(file) {
                stays(file, error);
            }
        }
        for folder in self.folders.iter().rev() {
            if let Err(error) = std::fs::remove_dir(folder) {
                stays(folder, error);
            }
        }
        if !all {
            return;
        }
        if let Err(error) = remove_emptied_output_dir(&self.dir, self.job_id) {
            tracing::warn!(path = %self.dir.display(), %error, "the folder of a cross-seed that was not added stays");
        }
    }

    // `file`, made empty at `to`, where nothing is.
    fn empty_file(&mut self, file: u32, to: PathBuf) -> Result<(), Refusal> {
        self.folders_of(&to)
            .and_then(|()| File::create_new(&to))
            .map_err(|error| not_made(file, &error))?;
        self.files.push(to);
        Ok(())
    }

    // The folders of `file`, a path under `dir`, those not there made.
    fn folders_of(&mut self, file: &Path) -> io::Result<()> {
        let Some(parent) = file.parent() else {
            return Ok(());
        };
        let mut missing = Vec::new();
        for folder in parent.ancestors().take_while(|folder| *folder != self.dir) {
            match std::fs::symlink_metadata(folder) {
                Ok(found) if found.is_dir() => break,
                Ok(_) => return Err(io::ErrorKind::NotADirectory.into()),
                Err(error) if error.kind() == io::ErrorKind::NotFound => missing.push(folder),
                Err(error) => return Err(error),
            }
        }
        for folder in missing.into_iter().rev() {
            std::fs::create_dir(folder)?;
            self.folders.push(folder.to_path_buf());
        }
        Ok(())
    }
}

impl ToPlace {
    // Every file placed by `links`, or none and why.
    pub fn run(&self, links: &dyn Links, owners: &dyn Owners) -> Result<Placement, Refusal> {
        if self.source.is_shut() {
            return Err(Refusal::SourceClosed);
        }
        let (dir, placed) = self.folder(owners)?;
        let mut made = Made {
            job_id: self.job_id,
            dir,
            files: Vec::new(),
            folders: Vec::new(),
        };
        if let Err(error) = mark_unfinished_output_dir(&made.dir) {
            made.undo();
            return Err(Refusal::Folder(error.kind()));
        }
        match self.link_all(links, &mut made) {
            Ok(link) => Ok(Placement {
                dir: made.dir.clone(),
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

    // Takes away what the placement of each of `these` left, their torrents
    // known not to be stored, as the next placement there would, with who
    // has anything in them read once for all. Nothing is done where a folder
    // is not its placement's any more. What came of each, in their order;
    // each folder is kept from other placements until all are done.
    pub fn take_back(these: &[Arc<Self>], owners: &dyn Owners) -> Vec<Result<(), Refusal>> {
        let mut taken = vec![Ok(()); these.len()];
        let mut left: Vec<(usize, JobId, PathBuf, Placed)> = Vec::new();
        for (at, this) in these.iter().enumerate() {
            let dir = this.dir();
            let ours = || output_dir_owner(&dir) == Some(OutputDirOwner::Job(this.job_id));
            if !ours() {
                continue;
            }
            match this.placing.begin(&dir, this.job_id) {
                // Asked again, now that no other placement begins there.
                Some(placed) if ours() => left.push((at, this.job_id, dir, placed)),
                Some(_) => {}
                None => taken[at] = Err(Refusal::BeingPlaced),
            }
        }
        let dirs: Vec<&Path> = left.iter().map(|(_, _, dir, _)| dir.as_path()).collect();
        let held = if dirs.is_empty() {
            Ok(Vec::new())
        } else {
            owners.held(&dirs)
        };
        let held = held.unwrap_or_else(|error| {
            tracing::warn!(folders = dirs.len(), %error, "could not read whether cross-seed folders are a torrent's");
            Vec::new()
        });
        let mut behind = Vec::with_capacity(left.len());
        for (one, (at, _, dir, _)) in left.iter().enumerate() {
            let found = match held.get(one) {
                Some(false) => these[*at].behind(dir),
                Some(true) => Err(Refusal::DestinationExists),
                None => Err(Refusal::OwnerUnread),
            };
            match found {
                Ok(found) => behind.push((*at, one, found)),
                Err(refusal) => taken[*at] = Err(refusal),
            }
        }
        let under: Vec<(&Path, &[PathBuf])> = behind
            .iter()
            .map(|(_, one, found)| (left[*one].2.as_path(), found.files.as_slice()))
            .collect();
        for (free, (at, one, found)) in unlisted(&under, owners).into_iter().zip(&behind) {
            let (_, owner, dir, _) = &left[*one];
            taken[*at] = free.and_then(|()| found.take_away(dir, *owner));
        }
        taken
    }

    fn dir(&self) -> PathBuf {
        self.parent
            .join(CROSS_SEED_DIR)
            .join(&self.tracker_dir)
            .join(sanitize_path_component(self.name.trim()))
    }

    // The folder the files go in, made for the job. One placement is in a
    // folder at a time, from before it is made or taken.
    fn folder(&self, owners: &dyn Owners) -> Result<(PathBuf, Placed), Refusal> {
        let name = sanitize_path_component(self.name.trim());
        let shared = [CROSS_SEED_DIR, &self.tracker_dir];
        let make = || make_under_shared_dirs(&self.parent, &shared, &name, self.job_id);
        let dir = self.dir();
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
    fn reclaim(&self, dir: &Path, owners: &dyn Owners) -> Result<(), Refusal> {
        let Some(OutputDirOwner::Job(owner)) = output_dir_owner(dir) else {
            return take_empty(dir, owners);
        };
        // Asked before whether it is stored: it is, once it is not placed.
        if owner != self.job_id && self.placing.places(owner) {
            return Err(Refusal::BeingPlaced);
        }
        nobodys(Some(owner), dir, owners)?;
        let found = self.behind(dir)?;
        unlisted(&[(dir, &found.files)], owners)
            .into_iter()
            .collect::<Result<(), _>>()?;
        found.take_away(dir, owner)
    }

    // What is in `dir`, a folder made for a placement, for it to go: nothing
    // when it has no mark, as it goes then only when its marker is all there
    // is of it.
    fn behind(&self, dir: &Path) -> Result<Behind, Refusal> {
        let unfinished =
            is_unfinished_output_dir(dir).map_err(|error| Refusal::Folder(error.kind()))?;
        if unfinished {
            self.left_behind(dir)
        } else {
            Ok(Behind::default())
        }
    }

    // The files and folders in `dir`, when all of them are as this placement
    // would make them.
    fn left_behind(&self, dir: &Path) -> Result<Behind, Refusal> {
        let there = Files::new(&self.layout, &Default::default(), dir.to_path_buf())
            .map_err(|error| Refusal::Folder(error.kind()))?;
        let there = there.placed();
        // Each file with the length it has once linked.
        let mut own = HashMap::new();
        let mut ways = HashSet::new();
        let paired = self.pairs.iter().map(|pair| (pair.candidate, true));
        let missing = self.missing.iter().map(|&file| (file, false));
        for (file, linked) in paired.chain(missing) {
            let (Ok(path), Some(listed)) =
                (there.path(file as usize), self.layout.file(file as usize))
            else {
                continue;
            };
            let above = path.ancestors().skip(1);
            ways.extend(
                above
                    .take_while(|folder| *folder != dir && folder.starts_with(dir))
                    .map(Path::to_path_buf),
            );
            own.insert(path, if linked { listed.length } else { 0 });
        }
        let failed = |error: io::Error| Refusal::Folder(error.kind());
        let (mut files, mut folders) = (Vec::new(), Vec::new());
        let mut next = Some(dir.to_path_buf());
        let mut looked = 0;
        while let Some(folder) = next {
            for entry in std::fs::read_dir(&folder).map_err(failed)? {
                let entry = entry.map_err(failed)?;
                let path = entry.path();
                // Not through a link.
                let found = std::fs::symlink_metadata(&path).map_err(failed)?;
                if found.is_dir() && ways.contains(&path) {
                    folders.push(path);
                } else if found.is_file()
                    && own
                        .get(&path)
                        .is_some_and(|length| [0, *length].contains(&found.len()))
                {
                    files.push(path);
                } else if !(found.is_file()
                    && folder == dir
                    && [OUTPUT_DIR_MARKER, UNFINISHED_DIR_MARK]
                        .iter()
                        .any(|mark| entry.file_name() == *mark))
                {
                    return Err(Refusal::DestinationExists);
                }
            }
            next = folders.get(looked).cloned();
            looked += 1;
        }
        Ok(Behind { files, folders })
    }

    fn link_all(&self, links: &dyn Links, made: &mut Made) -> Result<LinkKind, Refusal> {
        // The paths the torrent's own store reads: a name that would leave
        // the folder is refused here as it is there.
        let there = Files::new(&self.layout, &Default::default(), made.dir.clone())
            .map_err(|error| Refusal::Folder(error.kind()))?;
        let there = there.placed();
        let place_of = |file: u32, dir: &Path| {
            there
                .path(file as usize)
                .ok()
                .filter(|to| to.starts_with(dir) && to != dir)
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
            let entry = std::fs::symlink_metadata(&to).map_err(|error| not_made(file, &error))?;
            if !entry.is_file() || entry.len() != length {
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
        // The last file of each kind with bytes, and the last piece it is
        // in.
        let (mut linked, mut missing) = (None, None);
        for (index, file) in self.layout.files().enumerate() {
            let pieces = self.layout.file_pieces(index);
            if file.padding || pieces.is_empty() {
                continue;
            }
            let here = (index as u32, pieces.end - 1);
            let (own, other) = if absent[index] {
                (&mut missing, &linked)
            } else {
                (&mut linked, &missing)
            };
            if let Some((other, last)) = *other
                && last >= pieces.start
            {
                let (linked, missing) = if absent[index] {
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

// The files and folders a placement left in its folder.
#[derive(Default)]
struct Behind {
    files: Vec<PathBuf>,
    // Each after the one it is in.
    folders: Vec<PathBuf>,
}

impl Behind {
    // Takes them away, and `dir`, the folder they are in, made for `owner`.
    fn take_away(&self, dir: &Path, owner: JobId) -> Result<(), Refusal> {
        let failed = |error: io::Error| Refusal::Folder(error.kind());
        for file in &self.files {
            std::fs::remove_file(file).map_err(failed)?;
        }
        for folder in self.folders.iter().rev() {
            std::fs::remove_dir(folder).map_err(failed)?;
        }
        if !remove_emptied_output_dir(dir, owner).map_err(failed)? {
            return Err(Refusal::DestinationExists);
        }
        tracing::info!(dir = %dir.display(), job_id = owner.0, files = self.files.len(), "a cross-seed folder that was never finished was taken away");
        Ok(())
    }
}

// Refuses each folder of `under`, with its files, that a torrent lists a
// file of.
fn unlisted(under: &[(&Path, &[PathBuf])], owners: &dyn Owners) -> Vec<Result<(), Refusal>> {
    if under.is_empty() {
        return Vec::new();
    }
    match owners.listed(under) {
        Ok(listed) => listed
            .into_iter()
            .map(|listed| match listed {
                false => Ok(()),
                true => Err(Refusal::DestinationExists),
            })
            .collect(),
        Err(doubt) => {
            tracing::warn!(dir = %under[0].0.display(), folders = under.len(), %doubt, "whether a torrent lists files of an unfinished cross-seed folder is not known");
            vec![Err(Refusal::OwnerUnread); under.len()]
        }
    }
}

// Refuses `dir` while it is anybody's.
fn nobodys(owner: Option<JobId>, dir: &Path, owners: &dyn Owners) -> Result<(), Refusal> {
    match owners.known(owner, dir) {
        Ok(false) => Ok(()),
        Ok(true) => Err(Refusal::DestinationExists),
        Err(error) => {
            tracing::warn!(dir = %dir.display(), %error, "could not read whether a cross-seed folder is a torrent's");
            Err(Refusal::OwnerUnread)
        }
    }
}

// Takes `dir` away when it is a folder with nothing at all in it. The disk
// takes away no other, whatever comes into it meanwhile.
fn take_empty(dir: &Path, owners: &dyn Owners) -> Result<(), Refusal> {
    let failed = |error: io::Error| Refusal::Folder(error.kind());
    let empty = std::fs::symlink_metadata(dir).map_err(failed)?.is_dir()
        && std::fs::read_dir(dir).map_err(failed)?.next().is_none();
    if !empty {
        return Err(Refusal::DestinationExists);
    }
    nobodys(None, dir, owners)?;
    std::fs::remove_dir(dir).map_err(|error| match error.kind() {
        io::ErrorKind::DirectoryNotEmpty | io::ErrorKind::NotADirectory => {
            Refusal::DestinationExists
        }
        other => Refusal::Folder(other),
    })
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

// The file at `source`, open to be read: a file of `length` inside its
// torrent's folder.
fn source_file(source: &Place, file: u32, length: u64) -> Result<File, Refusal> {
    let Place { path, within } = source;
    let name = path
        .strip_prefix(within)
        .map_err(|_| Refusal::SourceOutside { file })?;
    let opened = beneath::open(within, name, Access::Read).map_err(|error| match error {
        BeneathError::Outside { .. } => Refusal::SourceOutside { file },
        BeneathError::Io(error) => source_failed(file, &error),
    })?;
    let found = opened
        .metadata()
        .map_err(|error| source_failed(file, &error))?;
    if !found.is_file() || found.len() != length {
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
    to: &Path,
    file: u32,
    length: u64,
) -> Result<bool, Refusal> {
    let Place { path, within } = source;
    let source_failed = |error: io::Error| source_failed(file, &error);
    let opened = source_file(source, file, length)?;
    let linked = match kind {
        LinkKind::Cloned => links.clone_file(&opened, to),
        // What a move leaves, and files that are nowhere new: neither is a
        // second entry.
        LinkKind::Copied | LinkKind::InPlace => return Ok(false),
        LinkKind::HardLinked => {
            // By its real path: a link by name would be a second name of a
            // symbolic link, not of the file it leads to.
            let real = path.canonicalize().map_err(source_failed)?;
            let within = within.canonicalize().map_err(source_failed)?;
            if !real.starts_with(within) {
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
    use super::super::layout::PieceFile;
    use super::*;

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
            to: &Path,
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
        fn clone_file(&self, source: &File, to: &Path) -> io::Result<Linked> {
            self.answer(self.clones, to, || clone_exclusive(source, to))
        }

        fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked> {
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
        held: PathBuf,
        parent: PathBuf,
        placing: Arc<Placing>,
        // The jobs stored, or None when that does not read.
        stored: Option<Vec<u64>>,
        // The files another torrent lists, or None when that is not known.
        listed: Option<Vec<PathBuf>>,
        // How many times who has the folders, and who lists the files, was
        // read.
        held_reads: std::cell::Cell<u32>,
        listed_reads: std::cell::Cell<u32>,
    }

    impl Owners for Rig {
        fn known(&self, owner: Option<JobId>, dir: &Path) -> Result<bool, StateError> {
            assert!(dir.starts_with(&self.parent));
            match &self.stored {
                // With no owner, whether any torrent has it.
                Some(jobs) => Ok(owner.map_or(!jobs.is_empty(), |job| jobs.contains(&job.0))),
                None => Err(StateError::Database("closed".to_owned())),
            }
        }

        fn held(&self, dirs: &[&Path]) -> Result<Vec<bool>, StateError> {
            self.held_reads.set(self.held_reads.get() + 1);
            dirs.iter().map(|dir| self.known(None, dir)).collect()
        }

        fn listed(&self, under: &[(&Path, &[PathBuf])]) -> Result<Vec<bool>, Doubt> {
            self.listed_reads.set(self.listed_reads.get() + 1);
            let Some(listed) = &self.listed else {
                return Err(Doubt::NotIndexed(JobId(3)));
            };
            let any = |(dir, files): &(&Path, &[PathBuf])| {
                assert!(files.iter().all(|file| file.starts_with(dir)));
                files.iter().any(|file| listed.contains(file))
            };
            Ok(under.iter().map(any).collect())
        }
    }

    impl Rig {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let held = temp.path().join("held");
            std::fs::create_dir(&held).unwrap();
            std::fs::write(held.join("now.bin"), [1; 1500]).unwrap();
            std::fs::write(held.join("b.bin"), [2; 700]).unwrap();
            let layout = layout(&[("a.bin", 1500, false), ("b.bin", 700, false)]);
            let renamed = super::super::model::Renamed::from([(0, "now.bin".to_owned())]);
            let source = Arc::new(Files::new(&layout, &renamed, held.clone()).unwrap());
            let parent = temp.path().join("complete/tv");
            Self {
                temp,
                source,
                held,
                parent,
                placing: Arc::default(),
                stored: Some(Vec::new()),
                listed: Some(Vec::new()),
                held_reads: Default::default(),
                listed_reads: Default::default(),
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
                pairs: vec![pair(0, 1), pair(2, 0), pair(3, 9)],
                missing: missing.to_vec(),
                source: Arc::clone(&self.source),
                placing: Arc::clone(&self.placing),
            }
        }

        // The files of job 7 where the source has them, its layout without
        // the empty file.
        fn over(&self, missing: &[u32]) -> Result<InPlace, NotInPlace> {
            let mut asked = self.to_place(7, &[], missing);
            asked.layout = layout(&[
                ("x/y/b.bin", 700, false),
                (".pad/324", 324, true),
                ("now.bin", 1500, false),
            ]);
            asked.pairs.truncate(2);
            in_place(&asked.layout, &asked.pairs, &asked.missing, &asked.source)
        }

        // The folder job 7 made, as a process that died before storing its
        // torrent leaves it.
        fn cut_short(&self) -> PathBuf {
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
        let adopted = over.adopted();
        assert!(adopted.all_files && adopted.files.is_empty());
        assert_eq!(adopted.dirs, [""]);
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
        let over = in_place(&asked, &[pair], &[], &source).unwrap();
        assert_eq!(over.names, ["in/it/c.bin"]);
        assert_eq!(over.adopted().dirs, ["", "in", "in/it"]);
        // Another set of files is not the one looked at.
        assert!(!over.still(&rig.source));
    }

    #[test]
    fn a_match_that_is_not_whole_is_not_read_in_place() {
        let rig = Rig::new();
        assert_eq!(rig.over(&[4]).unwrap_err(), NotInPlace::Partial);
        // Nor is one with a file no pair names.
        let asked = rig.to_place(7, &[], &[]);
        let pairs = &asked.pairs[..2];
        let refused = in_place(&asked.layout, pairs, &[], &asked.source).unwrap_err();
        assert_eq!(refused, NotInPlace::Partial);
        // An empty file its source never made is not there to read.
        let refused = in_place(&asked.layout, &asked.pairs, &[], &asked.source).unwrap_err();
        assert_eq!(
            refused,
            NotInPlace::Source(Refusal::SourceMissing { file: 3 })
        );
    }

    #[test]
    fn a_file_that_is_not_the_one_matched_is_not_read_in_place() {
        let rig = Rig::new();
        std::fs::write(rig.held.join("b.bin"), [2; 699]).unwrap();
        assert!(matches!(
            rig.over(&[]).unwrap_err(),
            NotInPlace::Source(Refusal::SourceChanged { file: 0 })
        ));
        std::fs::remove_file(rig.held.join("b.bin")).unwrap();
        assert_eq!(
            rig.over(&[]).unwrap_err(),
            NotInPlace::Source(Refusal::SourceMissing { file: 0 })
        );
        // A folder where the file was is none either.
        std::fs::create_dir(rig.held.join("b.bin")).unwrap();
        assert!(matches!(rig.over(&[]).unwrap_err(), NotInPlace::Source(_)));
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
        let refused = in_place(&asked, &[pair()], &[], &source).unwrap_err();
        assert_eq!(refused, NotInPlace::Name { file: 0 });
        // The candidate's own name, it is not one to keep.
        assert!(
            in_place(&held, &[pair()], &[], &source)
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
            let inode = |path: PathBuf| std::fs::metadata(path).unwrap().ino();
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

    // Taken back by what placed it, once its torrent is known not to be
    // stored, and only while it is still that one's.
    #[test]
    fn what_a_placement_left_is_taken_back() {
        let mut rig = Rig::new();
        let more = [(".pad/548", 548, true), ("x/c.bin", 900, false)];
        let seven = [Arc::new(rig.to_place(7, &more, &[5]))];
        let dir = rig.cut_short();
        let before = listed(&dir);
        rig.stored = None;
        assert_eq!(
            ToPlace::take_back(&seven, &rig),
            [Err(Refusal::OwnerUnread)]
        );
        rig.stored = Some(vec![7]);
        assert_eq!(
            ToPlace::take_back(&seven, &rig),
            [Err(Refusal::DestinationExists)]
        );
        rig.stored = Some(Vec::new());
        let other = rig.placing.begin(&dir, JobId(8));
        assert_eq!(
            ToPlace::take_back(&seven, &rig),
            [Err(Refusal::BeingPlaced)]
        );
        drop(other);
        assert_eq!(listed(&dir), before);
        assert_eq!(ToPlace::take_back(&seven, &rig), [Ok(())]);
        assert!(!dir.exists());
        assert_eq!(ToPlace::take_back(&seven, &rig), [Ok(())]);

        drop(rig.again().unwrap());
        assert_eq!(ToPlace::take_back(&seven, &rig), [Ok(())]);
        assert_eq!(listed(&dir), before);
    }

    // Several at once, each as it is alone, with what the database has asked
    // once.
    #[test]
    fn what_several_placements_left_is_taken_back_of_one_read() {
        let mut rig = Rig::new();
        let more = [(".pad/548", 548, true), ("x/c.bin", 900, false)];
        let cut = |job, name: &str| {
            let mut to_place = rig.to_place(job, &more, &[5]);
            to_place.name = name.to_owned();
            let placed = to_place.run(&LINKS_ONLY, &rig).unwrap();
            (Arc::new(to_place), placed.dir.clone())
        };
        let (these, dirs): (Vec<_>, Vec<_>) = [
            (7, "seven"),
            (8, "eight"),
            (9, "nine"),
            (10, "ten"),
            (11, "eleven"),
        ]
        .map(|(job, name)| cut(job, name))
        .into_iter()
        .unzip();
        // One a torrent lists a file of, one with a file of nobody's, one
        // another is placed in, and one that is another's by now.
        let taken_by = rig.placing.begin(&dirs[3], JobId(12));
        rig.listed = Some(vec![dirs[1].join("x/c.bin")]);
        std::fs::write(dirs[2].join("mine"), b"mine").unwrap();
        std::fs::remove_dir_all(&dirs[4]).unwrap();
        rig.held_reads.set(0);
        rig.listed_reads.set(0);
        assert_eq!(
            ToPlace::take_back(&these, &rig),
            [
                Ok(()),
                Err(Refusal::DestinationExists),
                Err(Refusal::DestinationExists),
                Err(Refusal::BeingPlaced),
                Ok(()),
            ]
        );
        assert_eq!((rig.held_reads.get(), rig.listed_reads.get()), (1, 1));
        let left: Vec<bool> = dirs.iter().map(|dir| dir.exists()).collect();
        assert_eq!(left, [false, true, true, true, false]);
        assert!(dirs[1].join("x/c.bin").exists());
        drop(taken_by);
        rig.listed = None;
        let refused = Err(Refusal::OwnerUnread);
        assert_eq!(ToPlace::take_back(&these[1..2], &rig), [refused]);
        rig.listed = Some(Vec::new());
        assert_eq!(ToPlace::take_back(&these[1..2], &rig), [Ok(())]);
        assert!(!dirs[1].exists());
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
            fn known(&self, owner: Option<JobId>, dir: &Path) -> Result<bool, StateError> {
                self.free();
                self.0.known(owner, dir)
            }

            fn held(&self, dirs: &[&Path]) -> Result<Vec<bool>, StateError> {
                self.free();
                self.0.held(dirs)
            }

            fn listed(&self, under: &[(&Path, &[PathBuf])]) -> Result<Vec<bool>, Doubt> {
                self.free();
                self.0.listed(under)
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
        type Spoils = fn(&Path) -> io::Result<()>;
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
            fn clone_file(&self, _: &File, to: &Path) -> io::Result<Linked> {
                if to.ends_with("a.bin") {
                    return Err(io::ErrorKind::AlreadyExists.into());
                }
                Ok(Linked::Unsupported)
            }

            fn hard_link(&self, source: &Path, to: &Path) -> io::Result<Linked> {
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
            fn clone_file(&self, mut source: &File, to: &Path) -> io::Result<Linked> {
                io::copy(&mut source, &mut File::create_new(to)?)?;
                Ok(Linked::Made)
            }

            fn hard_link(&self, _: &Path, _: &Path) -> io::Result<Linked> {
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
