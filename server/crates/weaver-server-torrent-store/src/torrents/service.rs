// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What a removed torrent leaves behind in history: the files a deletion
//! of it removes, what live torrents still hold, and the retiring rows a
//! start finishes. The torrent client lives in weaver-server-torrents.

use crate::torrents::files;
use crate::torrents::files::Files;
use crate::torrents::history_persistence::HistoryFile;
use crate::torrents::history_persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::metainfo;
use crate::torrents::model::Adopted;
use crate::torrents::persistence::TorrentsPersistenceLiveHeldPathsInternalQueries;
use crate::torrents::queries::TorrentDatabase;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use weaver_server_base::jobs::ids::JobId;
use weaver_server_db::persistence::StateError;
use weaver_server_disk::store::{Cause, Disk, Location, Result as DiskResult, Stat};

// What a deletion of a torrent's files removes: see `written_paths`.
#[derive(Debug, Default)]
pub struct Deletion {
    // The job whose marker on `dir` or `claimed` lets that folder go once
    // the marker is all it holds.
    pub owner: Option<JobId>,
    // The torrent's own files Weaver made, each removed only as a file.
    pub paths: Vec<Location>,
    // What its job made of them: unpacked files, each removed only while
    // its name holds a regular file. A folder or a link found there is not
    // what the job placed, and stays.
    pub made: Vec<Location>,
    // The directory the files are in; none for a torrent never placed.
    pub dir: Option<Location>,
    // Whether that directory is the torrent's own, to go once empty.
    pub own: bool,
    // The folders that were there before the torrent, which stay.
    pub kept_dirs: HashSet<Location>,
    // The folder claimed for the torrent beside a shared one, to go once
    // empty.
    pub claimed: Option<Location>,
    // The torrent's unpacking directory, under its root, removed whole only
    // while its marker names the torrent's job.
    pub work: Option<(Location, Location, JobId)>,
    // The folder made for the torrent to download in before it moves,
    // removed once it is empty and only while its marker names `owner`.
    pub download_dir: Option<Location>,
}

// What a deletion of the files takes: each listed file not among those
// adopted, and each of `outputs`, in the directory the files are in. With a
// folder `claimed` beside it, that directory is a shared one, and stays.
pub fn deletion(
    files: &Files,
    adopted: &Adopted,
    outputs: &[String],
    claimed: Option<Location>,
) -> Deletion {
    let dir = files.dir();
    let kept = files::adopted_paths(adopted);
    // What was there before is known by its metainfo name; the file is
    // removed under the name it has now.
    let names = files.names();
    let paths = names
        .iter()
        .zip(files.originals())
        .filter_map(|(name, original)| Some((name.as_ref()?, original.as_ref()?)))
        .filter(|(_, original)| !adopted.all_files && !kept.contains(*original))
        .map(|(name, _)| dir.join(name))
        .collect();
    let made = outputs.iter().map(|output| dir.join(output)).collect();
    let kept_dirs = adopted.dirs.iter().map(|folder| dir.join(folder)).collect();
    Deletion {
        owner: None,
        paths,
        made,
        own: claimed.is_none(),
        dir: Some(dir),
        kept_dirs,
        claimed,
        work: None,
        download_dir: None,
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
// metainfo, what was there before it and what unpacking placed, under the
// same rules a removal from history keeps (`spare_held`); one that kept
// them lists them, its kept unpacking folder with them, so the sweep leaves
// it. Each comes back with its history row, built from its torrents row
// (`RetiringRow`), and the files that row lists. What live torrents hold
// is read once for all of them; when that read fails, those that would
// delete stay retiring for the next try. Reads and deletes on the calling
// thread: run off the runtime.
pub fn finish_retiring<D: TorrentDatabase + 'static>(
    db: &D,
    work: &Location,
) -> Result<Vec<crate::torrents::history_persistence::RetiringHistory>, StateError> {
    let rows = db.retiring_torrents()?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let planned: Vec<_> = rows
        .into_iter()
        .map(|row| {
            let deletion = retiring_deletion(&row, work);
            (row, deletion)
        })
        .collect();
    let dirs: Vec<Location> = planned
        .iter()
        .filter(|(row, _)| row.delete_files)
        .filter_map(|(_, deletion)| deletion.dir.clone())
        .collect();
    let held = LiveHeld::under(db, &dirs);
    if let Err(error) = &held {
        tracing::warn!(error = %error, "could not read what live torrents hold; removed torrents whose files go stay retiring");
    }
    let mut finished = Vec::with_capacity(planned.len());
    for (row, mut deletion) in planned {
        if row.delete_files {
            let Ok(held) = &held else {
                continue;
            };
            spare_held(&mut deletion, held, row.job_id);
            delete_written(&deletion);
        }
        finished.push((row.job_id, row.history, row.status, listed_files(&deletion)));
    }
    Ok(finished)
}

// What a retiring torrent's removal takes, from its row (`written_paths`
// for a live one): its files by its metainfo under the folder they are in,
// less what was there before it, and what unpacking placed; its unpacking
// folder by its marker. One whose metainfo or what was there before it does
// not read takes no file, and one with no folder takes only its unpacking
// folder.
fn retiring_deletion(
    row: &crate::torrents::history_persistence::RetiringRow,
    work: &Location,
) -> Deletion {
    let job_id = row.job_id;
    let claimed = row
        .files_dir
        .as_ref()
        .and(row.storage_dir.as_deref())
        .map(Location::from_text);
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
    let mut deletion = match (files, &row.adopted) {
        (Some(files), Some(adopted)) => deletion(&files, adopted, &row.outputs, claimed),
        (files, ..) => Deletion {
            dir: files
                .map(|files| files.dir())
                .or_else(|| base.map(Location::from_text)),
            claimed,
            ..Deletion::default()
        },
    };
    deletion.owner = Some(job_id);
    deletion.work = Some((work.clone(), unpacking_dir(work, job_id), job_id));
    deletion.download_dir = row.download_dir.as_deref().map(Location::from_text);
    deletion
}

// Leaves out of `deletion` what a removal from history would leave: what a
// live torrent holds (`held`), what lies under a link inside its folder or
// in a folder that is a link, and, in a folder of its own, everything while
// that folder's marker does not name its job.
fn spare_held(deletion: &mut Deletion, held: &LiveHeld, job_id: JobId) {
    use weaver_server_jobs::jobs::working_dir::{OutputDirOwner, output_dir_owner};
    // With no folder there is no file to spare.
    let Some(dir) = deletion.dir.clone() else {
        return;
    };
    let linked = entry(&dir).is_ok_and(|found| found.is_link());
    let unowned = deletion.own && output_dir_owner(&dir) != Some(OutputDirOwner::Job(job_id));
    if linked || unowned {
        deletion.paths.clear();
        deletion.made.clear();
        deletion.own = false;
        return;
    }
    let mut links = Links::under(&dir);
    let mut spared = |path: &Location| held.holds(path, false) || links.above(path);
    deletion.paths.retain(|path| !spared(path));
    deletion.made.retain(|path| !spared(path));
}

// The one check that a removal under a torrent's folder does not leave it
// through a link (`SECURITY.md`, "Deletes are narrow"): whether a folder
// between `dir` and a path is a link. Each folder is read once, never
// followed. `dir` itself is not judged here.
pub struct Links<'a> {
    dir: &'a Location,
    seen: HashMap<Location, bool>,
}

impl<'a> Links<'a> {
    pub fn under(dir: &'a Location) -> Self {
        Self {
            dir,
            seen: HashMap::new(),
        }
    }

    // Whether a folder above `path`, inside the folder, is a link.
    pub fn above(&mut self, path: &Location) -> bool {
        let dir = self.dir;
        let seen = &mut self.seen;
        path.ancestors()
            .skip(1)
            .take_while(|folder| folder != dir && folder.lies_in(dir))
            .any(|folder| {
                if let Some(linked) = seen.get(&folder) {
                    return *linked;
                }
                let linked = entry(&folder).is_ok_and(|found| found.is_link());
                seen.insert(folder, linked);
                linked
            })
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
fn canonical(path: &Location) -> Option<Location> {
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
        && let Some(found) = canonical(path)
    {
        return found;
    }
    under_resolved(path)
}

// `path` resolved, links and all, as far as it is there, and the rest as
// given: a folder's own spelling, a link to it included.
pub fn resolved(path: &Location) -> Location {
    canonical(path).unwrap_or_else(|| under_resolved(path))
}

// `path`'s folder resolved, links and all, as far as it is there, and the
// rest as given.
fn under_resolved(path: &Location) -> Location {
    match (path.parent(), path.file_name()) {
        (Some(parent), Some(name)) if !parent.stable_bytes().is_empty() => {
            resolved(&parent).join(name)
        }
        _ => path.clone(),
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
        let mut keys: Vec<Location> = dirs.iter().map(held_key).collect();
        keys.extend(dirs.iter().cloned());
        keys.sort();
        keys.dedup();
        let mut held = Self::default();
        for path in db.live_held_paths(&keys)? {
            held.above.extend(path.ancestors().skip(1));
            held.paths.insert(path);
        }
        Ok(held)
    }

    // Whether a live torrent holds `path`, is in it, or, for one that goes
    // `whole`, holds anything in it, by the path as the filesystem spells it
    // or as given (`under`).
    pub fn holds(&self, path: &Location, whole: bool) -> bool {
        if self.paths.is_empty() {
            return false;
        }
        let key = held_key(path);
        [&key, path].into_iter().any(|path| {
            path.ancestors().any(|at| self.paths.contains(&at))
                || (whole && self.above.contains(path))
        })
    }
}

// What an archive from history, or a delete with files, did with what a
// torrent's job listed: how many paths were there and went, and the folders
// it left because nothing proves Weaver may remove from them.
#[derive(Debug, Default)]
pub struct ListedRemoval {
    pub removed: usize,
    pub not_managed: Vec<Location>,
}

// Whether `at` names a place from a root: every place on a share does.
fn named_whole(at: &Location) -> bool {
    at.local_path().is_none_or(Path::is_absolute)
}

// Whether a part of `at` climbs or stands still. A place on a share holds no
// such part: one is refused as its text is read.
fn climbs(at: &Location) -> bool {
    use std::path::Component;
    at.local_path().is_some_and(|path| {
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

// An archive from history, or a delete with files, of a torrent's job whose
// torrent is gone: the files its row lists go, under `dir`, the folder its
// row records, and only while that folder's marker names the job, read now
// (`output_dir_owner`), the proof an NZB job's archive takes of its output
// folder. A folder with no marker, or another job's, has nothing removed
// and is not managed. Under a proven folder a listed path stays when a live
// torrent holds it (`held`), when a folder between `dir` and it is a link,
// or when it climbs out; the folders each removal empties go, deepest
// first, never `dir`'s own parents, and `dir` goes once its marker is all
// it holds. A listed path outside `dir` is the torrent's in a shared
// folder, and stays, not managed; one under `intermediate`, its unpacking
// folder, goes by its marker as an NZB job's working folder does.
pub fn remove_history_files(
    job_id: JobId,
    intermediate: &Location,
    dir: &Location,
    files: &[HistoryFile],
    held: &LiveHeld,
) -> ListedRemoval {
    let mut removal = ListedRemoval::default();
    let mut outside = BTreeSet::new();
    let mut inside = Vec::new();
    for file in files {
        let path = Location::from_text(&file.path);
        let plain = named_whole(&path) && !climbs(&path);
        if plain && path.lies_in(intermediate) {
            continue;
        }
        if !plain || path == *dir || !path.lies_in(dir) {
            // Said by the folder it is in, read without climbing: a
            // relative path names no folder, and is left unsaid.
            if named_whole(&path) && entry(&path).is_ok() {
                let at = without_climbing(&path);
                outside.insert(at.parent().unwrap_or(at));
            }
            continue;
        }
        inside.push((path, file.whole));
    }
    removal.not_managed.extend(outside);
    match entry(dir) {
        Err(error) if error.cause() == Cause::NotFound => return removal,
        // A recorded folder that is a link is never followed: what it
        // points at was not proven the job's where the row recorded it.
        Ok(found) if found.is_link() => {
            tracing::warn!(job_id = job_id.0, dir = %dir, "a torrent's recorded folder is a link; history leaves its files");
            removal.not_managed.push(dir.clone());
            return removal;
        }
        _ => {}
    }
    if weaver_server_jobs::jobs::working_dir::output_dir_owner(dir)
        != Some(weaver_server_jobs::jobs::working_dir::OutputDirOwner::Job(
            job_id,
        ))
    {
        tracing::warn!(job_id = job_id.0, dir = %dir, "a torrent's folder does not carry its job's marker; history leaves its files");
        removal.not_managed.push(dir.clone());
        return removal;
    }
    // A link between the folder and a file would take the removal out of
    // it.
    let mut links = Links::under(dir);
    let mut folders = BTreeSet::new();
    // The folders its listed files are in, each swept once of the hidden
    // copies its job's moves left there (`JobMoves`), as a live removal
    // sweeps them (`delete_written`).
    let mut swept: HashSet<Location> = HashSet::new();
    for (path, whole) in inside {
        if held.holds(&path, whole) {
            continue;
        }
        if links.above(&path) {
            tracing::warn!(file = %path, "a torrent's listed file is under a link, and stays");
            continue;
        }
        if let Some(folder) = path.parent()
            && !swept.contains(&folder)
        {
            weaver_server_disk::runtime::fs::sweep_move_copies(job_id.0, &folder);
            swept.insert(folder);
        }
        let Ok(found) = entry(&path) else {
            continue;
        };
        let removed = if found.is_folder() && whole {
            Disk::local().remove_dir_all_blocking(&path)
        } else if found.is_folder() {
            tracing::warn!(file = %path, "a folder is where a torrent's file was, and stays");
            continue;
        } else {
            Disk::local().remove_file_blocking(&path)
        };
        match removed {
            Ok(()) => removal.removed += 1,
            Err(error) if error.cause() == Cause::NotFound => {}
            Err(error) => {
                tracing::warn!(file = %path, error = %error, "could not remove a torrent's listed file");
            }
        }
        for folder in path.ancestors().skip(1).take_while(|at| at != dir) {
            // The folders above one already taken were taken with it.
            if !folders.insert((depth(&folder), folder)) {
                break;
            }
        }
    }
    // Deepest first, so a folder emptied by the one below it goes too; one
    // that is not empty stays, as `remove_dir` leaves it.
    for (_, folder) in folders.iter().rev() {
        let _ = Disk::local().remove_dir_blocking(folder);
    }
    match weaver_server_jobs::jobs::working_dir::remove_emptied_output_dir(dir, job_id) {
        Ok(true) => removal.removed += 1,
        Ok(false) => {}
        Err(error) => {
            tracing::debug!(dir = %dir, error = %error, "a torrent's folder stays");
        }
    }
    removal
}

// How deep a folder lies, to take the deepest first.
fn depth(folder: &Location) -> usize {
    folder.ancestors().count()
}

// libtorrent `storage_utils::delete_files`: the torrent's files go, here
// with what its job made of them, and then each folder above them, up to
// its directory, that this leaves empty and that was not there before the
// torrent. Whatever else is in its directory stays, and so does a folder
// found where one of the torrent's files was (`delete_one_file` removes a
// file, never a folder's contents). What its job made is an unpacked file:
// it goes only while its name holds a regular file, so a folder or a link
// someone put there stays, whole. Nothing goes through a link inside the
// directory (`Links`), on a live removal as at a start.
pub fn delete_written(deletion: &Deletion) {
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
    // With no folder it lists no file.
    let mut links = deletion.dir.as_ref().map(Links::under);
    // The folders its unpacked files were moved into, each swept once of
    // the hidden copies its job's moves left there (`JobMoves`).
    let mut swept: HashSet<Location> = HashSet::new();
    let listed = deletion.paths.iter().map(|path| (path, false));
    let made = deletion.made.iter().map(|path| (path, true));
    for (path, made) in listed.chain(made) {
        if links.as_mut().is_some_and(|links| links.above(path)) {
            tracing::warn!(file = %path, "a torrent's file is under a link, and stays");
            continue;
        }
        if let (true, Some(owner), Some(folder)) = (made, deletion.owner, path.parent())
            && !swept.contains(&folder)
        {
            weaver_server_disk::runtime::fs::sweep_move_copies(owner.0, &folder);
            swept.insert(folder);
        }
        let removed = match entry(path) {
            Ok(found) if found.is_folder() => {
                tracing::warn!(file = %path, "a folder is where a torrent's file was, and stays");
                Ok(())
            }
            Ok(found) if made && !found.is_plain_file() => {
                tracing::warn!(file = %path, "an unpacked file's name does not hold a file, and is left");
                Ok(())
            }
            Ok(_) => Disk::local().remove_file_blocking(path),
            Err(error) => Err(error),
        };
        match removed {
            Ok(()) => {}
            Err(error) if error.cause() == Cause::NotFound => {}
            Err(error) => {
                tracing::warn!(file = %path, error = %error, "could not delete a torrent's file");
            }
        }
        for folder in path.ancestors().skip(1) {
            let Some(dir) = deletion.dir.as_ref().filter(|dir| folder.lies_in(dir)) else {
                break;
            };
            if folder == *dir && !deletion.own {
                break;
            }
            // The folders above one already taken were taken with it.
            if !folders.insert((depth(&folder), folder)) {
                break;
            }
        }
    }
    folders.extend(
        deletion
            .claimed
            .iter()
            .chain(deletion.dir.iter().filter(|_| deletion.own))
            .map(|folder| (depth(folder), folder.clone())),
    );
    // Deepest first, so a folder emptied by the one below it goes too; one
    // that is not empty stays, as `remove_dir` leaves it.
    // The torrent's own folder and the one claimed for it carry its job's
    // marker, which goes with them once it is all they hold.
    for (_, folder) in folders.iter().rev() {
        if deletion.kept_dirs.contains(folder) {
            continue;
        }
        let marked = (deletion.own && deletion.dir.as_ref() == Some(folder))
            || deletion.claimed.as_ref() == Some(folder);
        match deletion.owner.filter(|_| marked) {
            Some(owner) => {
                let _ =
                    weaver_server_jobs::jobs::working_dir::remove_emptied_output_dir(folder, owner);
            }
            None => {
                let _ = Disk::local().remove_dir_blocking(folder);
            }
        }
    }
    // The folder it downloaded in goes last, once the files under it went,
    // and only while its marker names the torrent's job: never a folder the
    // marker does not prove, and never through a link.
    if let (Some(dir), Some(owner)) = (&deletion.download_dir, deletion.owner) {
        use weaver_server_jobs::jobs::working_dir::{
            OutputDirOwner, output_dir_owner, remove_emptied_output_dir,
        };
        if output_dir_owner(dir) == Some(OutputDirOwner::Job(owner))
            && let Err(error) = remove_emptied_output_dir(dir, owner)
        {
            tracing::debug!(dir = %dir, error = %error, "a torrent's download folder stays");
        }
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
