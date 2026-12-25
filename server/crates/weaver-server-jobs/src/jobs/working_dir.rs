// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_base::jobs::ids::JobId;
use weaver_server_disk::store::{Cause, Disk, DiskFolder, EntryKind, Location, OpenMode};

pub use crate::jobs::dir_markers::{OUTPUT_DIR_MARKER, UNFINISHED_DIR_MARK, WORKING_DIR_MARKER};
// The folder under a destination that holds each job's staging directory,
// named by the job's id.
pub const STAGING_DIR_NAME: &str = ".weaver-staging";

pub fn sanitize_dirname(name: &str) -> String {
    weaver_model::files::sanitize_path_component(name)
}

pub fn compute_working_dir(intermediate_dir: &Location, job_id: JobId, name: &str) -> Location {
    let dir_name = sanitize_dirname(name);
    let candidate = intermediate_dir.join(&dir_name);
    if !Disk::local().exists_blocking(&candidate).unwrap_or(false) {
        candidate
    } else {
        suffixed_working_dir(intermediate_dir, &dir_name, job_id)
    }
}

// The job-specific name a job falls back to when its plain name is taken.
pub fn suffixed_working_dir(
    intermediate_dir: &Location,
    dir_name: &str,
    job_id: JobId,
) -> Location {
    intermediate_dir.join(weaver_model::files::path_component_with_suffix(
        dir_name,
        &format!(".#{}", job_id.0),
    ))
}

// A working directory claimed for a job at admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedWorkingDir {
    pub path: Location,
    // The directory was already on disk under the job's own suffixed name,
    // left by an earlier admission of this same job.
    pub existed: bool,
}

// One claim or adoption of a working directory at a time. A claim makes the
// directory and writes its marker under this lock, and an adoption reads
// the marker and writes its own under it, so no adoption ever sees a
// directory made for a job being added before that job's marker is in it.
// The lock is held for those two steps alone: the root is made, and an
// adoption's directory opened, before it is taken, so a place that hangs
// stalls its own caller and no other.
static CLAIMS: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn claims() -> std::sync::MutexGuard<'static, ()> {
    CLAIMS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

// Claims a job's working directory with the file system as the arbiter: the
// plain name is created, not checked, so two admissions sanitizing to one
// name cannot both take it. The one that finds the plain name taken takes
// its job-suffixed name instead. The directory is marked the job's in the
// same step, before anything else can judge it by its name.
pub fn claim_working_dir(
    intermediate_dir: &Location,
    job_id: JobId,
    name: &str,
) -> std::io::Result<ClaimedWorkingDir> {
    Disk::local().create_dir_all_blocking(intermediate_dir)?;
    #[cfg(target_os = "android")]
    hide_from_media_scan(intermediate_dir);
    claim_under_root(intermediate_dir, job_id, name)
}

// Android lists every video and audio file in shared storage for other
// apps, a half-downloaded one included. A `.nomedia` file in a folder keeps
// the folder and all below it out of that list. Written once: a file that
// is there is left alone, and a failure costs only the hiding.
#[cfg(any(target_os = "android", test))]
fn hide_from_media_scan(root: &Location) {
    let _ = Disk::local().open_blocking(
        &root.join(NO_MEDIA_FILE),
        weaver_server_disk::store::OpenMode::CreateNew,
    );
}

#[cfg(any(target_os = "android", test))]
const NO_MEDIA_FILE: &str = ".nomedia";

// The claim itself, under a root that is there: nothing here makes the root.
fn claim_under_root(
    intermediate_dir: &Location,
    job_id: JobId,
    name: &str,
) -> std::io::Result<ClaimedWorkingDir> {
    let _claims = claims();
    let claimed = create_working_dir(intermediate_dir, job_id, name)?;
    if let Err(error) = mark_weaver_owned_working_dir(intermediate_dir, &claimed.path, job_id) {
        if !claimed.existed {
            let _ = Disk::local().remove_dir_blocking(&claimed.path);
        }
        return Err(error);
    }
    Ok(claimed)
}

// A job added to work in the directory it names, as a reprocess is: the
// directory is made, if it is not there, and marked the job's in one step
// under the claim lock when it stands under `root`. Whether it was there.
pub fn claim_named_working_dir(
    root: &Location,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<bool> {
    let disk = Disk::local();
    let existed = match disk.stat_entry_blocking(path) {
        Ok(_) => true,
        Err(error) if error.cause() == Cause::NotFound => false,
        Err(error) => return Err(error.into()),
    };
    if !path.lies_in(root) {
        disk.create_dir_all_blocking(path)?;
        return Ok(existed);
    }
    disk.create_dir_all_blocking(root)?;
    #[cfg(target_os = "android")]
    hide_from_media_scan(root);
    let _claims = claims();
    disk.create_dir_all_blocking(path)?;
    mark_weaver_owned_working_dir(root, path, job_id)?;
    Ok(existed)
}

// The directory under `root` a job names for itself, as a torrent's
// unpacking does: the one already carrying its marker, the suffixed name
// first, as a claim falls back to it; else `name`, unless another job's
// marker holds it, and then the suffixed name. Asked again, it names the
// same directory while that one is there, whatever became of the other: at
// most two marker reads, no scan of the root.
pub fn own_named_dir(root: &Location, name: &str, job_id: JobId) -> Location {
    let dir_name = sanitize_dirname(name);
    let suffixed = suffixed_working_dir(root, &dir_name, job_id);
    if matches!(working_dir_owner(root, &suffixed), Ok(Some(owner)) if owner == job_id) {
        return suffixed;
    }
    let plain = root.join(&dir_name);
    match working_dir_owner(root, &plain) {
        Ok(Some(owner)) if owner != job_id => suffixed,
        _ => plain,
    }
}

fn create_working_dir(
    intermediate_dir: &Location,
    job_id: JobId,
    name: &str,
) -> std::io::Result<ClaimedWorkingDir> {
    let disk = Disk::local();
    let dir_name = sanitize_dirname(name);
    let candidate = intermediate_dir.join(&dir_name);
    match disk.create_dir_blocking(&candidate) {
        Ok(()) => {
            return Ok(ClaimedWorkingDir {
                path: candidate,
                existed: false,
            });
        }
        Err(error) if error.cause() == Cause::Exists => {}
        Err(error) => return Err(error.into()),
    }
    let suffixed = suffixed_working_dir(intermediate_dir, &dir_name, job_id);
    match disk.create_dir_blocking(&suffixed) {
        Ok(()) => Ok(ClaimedWorkingDir {
            path: suffixed,
            existed: false,
        }),
        Err(error) if error.cause() == Cause::Exists => Ok(ClaimedWorkingDir {
            path: suffixed,
            existed: true,
        }),
        Err(error) => Err(error.into()),
    }
}

pub fn working_dir_marker_path(dir: &Location) -> Location {
    dir.join(WORKING_DIR_MARKER)
}

pub fn is_weaver_owned_working_dir(dir: &Location) -> bool {
    dir.parent()
        .is_some_and(|root| owned_working_directory(&root, dir).is_ok())
}

// Why a directory does not stand as a job's own by its ownership marker.
#[derive(Debug, thiserror::Error)]
pub enum DirectoryOwnerFault {
    #[error("directory has no parent")]
    NoParent,
    #[error("script directory has a foreign ownership marker")]
    Foreign,
    #[error("{0}")]
    Unread(#[from] std::io::Error),
}

pub fn check_script_directory_owner(
    path: &Location,
    job_id: JobId,
) -> Result<(), DirectoryOwnerFault> {
    let parent = path.parent().ok_or(DirectoryOwnerFault::NoParent)?;
    let dir = open_working_directory(&parent, path)?;
    match read_working_marker(&dir) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
        Ok(stored)
            if marker_job_id(&stored) == Some(job_id)
                && !matches!(match_marker(path, &stored, job_id), MarkerMatch::Mismatch) =>
        {
            Ok(())
        }
        Ok(_) => Err(DirectoryOwnerFault::Foreign),
    }
}

// The working directory under `root` whose ownership marker is this job's.
// A moving job's row names where its delivery goes; what is still to move
// is found here by the job it belongs to, whatever the directory is named.
pub fn find_job_working_dir(root: &Location, job_id: JobId) -> std::io::Result<Option<Location>> {
    let entries = match Disk::local().list_blocking(root) {
        Ok(entries) => entries,
        Err(error) if error.cause() == Cause::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    for entry in entries {
        let path = root.join(entry?.name());
        if is_job_working_dir(root, &path, job_id)? {
            return Ok(Some(path));
        }
    }
    Ok(None)
}

// Whether `path` is a working directory under `root` that carries this
// job's ownership marker: the job's own working directory, by identity,
// never by where it sits.
pub fn is_job_working_dir(
    root: &Location,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<bool> {
    Ok(working_dir_owner(root, path)? == Some(job_id))
}

// The job whose ownership marker `path`, a working directory under `root`,
// carries, if it carries one that matches it.
pub fn working_dir_owner(root: &Location, path: &Location) -> std::io::Result<Option<JobId>> {
    let Ok(dir) = open_working_directory(root, path) else {
        return Ok(None);
    };
    let Ok(stored) = read_working_marker(&dir) else {
        return Ok(None);
    };
    let Some(job_id) = marker_job_id(&stored) else {
        return Ok(None);
    };
    Ok((!matches!(match_marker(path, &stored, job_id), MarkerMatch::Mismatch)).then_some(job_id))
}

// Every working directory under `root` whose ownership marker is one of
// `jobs`. A finished job's directory keeps its marker while it still holds
// something the job could not remove, and is found here by its job.
pub fn job_working_dirs(
    root: &Location,
    jobs: &std::collections::BTreeSet<JobId>,
) -> std::io::Result<std::collections::BTreeMap<JobId, Vec<Location>>> {
    marked_working_dirs(root, |owner| jobs.contains(&owner))
}

// One reading of an intermediate root for housekeeping: every working
// directory in it whose ownership marker matches it, with the job the
// marker names, and how many entries could not be read. An entry that
// cannot be read is counted, never taken for a directory that is not
// there: whoever uses the reading knows it missed something.
pub struct RootScan {
    pub marked: Vec<(JobId, Location)>,
    pub unreadable: usize,
}

// Whether an entry that failed this way is no working directory of ours at
// all, so a reading that passed it missed nothing: a folder the service may
// not open (it made every working directory itself, and could not remove
// this one either), and a marker that is not a regular file or does not
// read as text. Any other failure, such as an I/O error or a path that
// stops answering, may hide a job's folder.
pub fn not_ours_to_judge(kind: std::io::ErrorKind) -> bool {
    matches!(
        kind,
        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::InvalidData
    )
}

// A root that cannot be read, missing or not, is an error: nothing under it
// can be judged now. An entry that is not ours to judge is passed; any other
// that cannot be read is passed and counted.
pub fn scan_working_dirs(root: &Location) -> std::io::Result<RootScan> {
    let mut scan = RootScan {
        marked: Vec::new(),
        unreadable: 0,
    };
    for entry in Disk::local().list_blocking(root)? {
        let Ok(entry) = entry else {
            scan.unreadable += 1;
            continue;
        };
        match entry.kind_blocking() {
            Ok(EntryKind::Folder) => {}
            Ok(EntryKind::File | EntryKind::Link | EntryKind::Other) => continue,
            Err(_) => {
                scan.unreadable += 1;
                continue;
            }
        }
        let path = root.join(entry.name());
        let dir = match open_working_directory(root, &path) {
            Ok(dir) => dir,
            Err(error) => {
                scan.unreadable += usize::from(!not_ours_to_judge(error.kind()));
                continue;
            }
        };
        let stored = match read_working_marker(&dir) {
            Ok(stored) => stored,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                scan.unreadable += usize::from(!not_ours_to_judge(error.kind()));
                continue;
            }
        };
        let Some(owner) = marker_job_id(&stored) else {
            continue;
        };
        match match_marker(&path, &stored, owner) {
            MarkerMatch::Mismatch => {}
            MarkerMatch::Current | MarkerMatch::Legacy => scan.marked.push((owner, path)),
        }
    }
    Ok(scan)
}

fn marked_working_dirs(
    root: &Location,
    wanted: impl Fn(JobId) -> bool,
) -> std::io::Result<std::collections::BTreeMap<JobId, Vec<Location>>> {
    let mut found = std::collections::BTreeMap::<JobId, Vec<Location>>::new();
    let entries = match Disk::local().list_blocking(root) {
        Ok(entries) => entries,
        Err(error) if error.cause() == Cause::NotFound => return Ok(found),
        Err(error) => return Err(error.into()),
    };
    // An entry that cannot be read is passed and counted, so one bad entry
    // never stops the callers, who only remove what is found here.
    let mut unreadable = 0usize;
    for entry in entries {
        let Ok(entry) = entry else {
            unreadable += 1;
            continue;
        };
        let path = root.join(entry.name());
        match working_dir_owner(root, &path) {
            Ok(Some(owner)) if wanted(owner) => found.entry(owner).or_default().push(path),
            Ok(_) => {}
            Err(_) => unreadable += 1,
        }
    }
    if unreadable > 0 {
        tracing::warn!(
            root = %root,
            entries = unreadable,
            "entries of the intermediate directory could not be read; they are passed"
        );
    }
    Ok(found)
}

pub fn open_working_directory(root: &Location, path: &Location) -> std::io::Result<DiskFolder> {
    let relative = path.strip_prefix(root).ok_or_else(|| {
        std::io::Error::other(format!(
            "working directory {path} is not inside the intermediate folder {root}"
        ))
    })?;
    let mut components = relative.components();
    if !matches!(components.next(), Some(std::path::Component::Normal(_)))
        || components.next().is_some()
    {
        return Err(std::io::Error::other(
            "working directory must be a direct child of its configured root",
        ));
    }
    Ok(Disk::local().folder_blocking(root)?.folder(&relative)?)
}

pub const MARKER_V1_PREFIX: &str = "weaver-job-v1:";
pub const MARKER_V2_PREFIX: &str = "weaver-job-v2:";
pub const MARKER_V3_PREFIX: &str = "weaver-job-v3:";

// A marker's hash binds the directory's path and the job that owns it, and
// nothing the filesystem numbers: some give a file a new number at each
// mount, and some none at all. v1 bound the device's number and the file's
// too, v2 the file's, so neither can be told right or wrong from the
// directory as it is numbered now.
fn working_marker_value(path: &Location, job_id: JobId) -> String {
    let mut hash = blake3::Hasher::new();
    hash.update(&path.stable_bytes());
    hash.update(&job_id.0.to_le_bytes());
    format!(
        "{MARKER_V3_PREFIX}{}:{}\n",
        job_id.0,
        hash.finalize().to_hex()
    )
}

fn identity_mismatch() -> std::io::Error {
    std::io::Error::other("working directory ownership does not match its identity")
}

// The job a marker names, from any marker version.
pub fn marker_job_id(stored: &str) -> Option<JobId> {
    [MARKER_V3_PREFIX, MARKER_V2_PREFIX, MARKER_V1_PREFIX]
        .iter()
        .find_map(|version| stored.strip_prefix(version))
        .and_then(|value| value.split(':').next())
        .and_then(|value| value.parse().ok())
        .map(JobId)
}

// How a stored marker compares with what this directory should carry for
// the job it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkerMatch {
    // A v3 marker for this path and job.
    Current,
    // A v1 or v2 marker for this job, to be rewritten as v3.
    Legacy,
    // A marker for another path or another job, or no marker at all.
    Mismatch,
}

// What `stored`, read from the directory opened at `path` with no link
// followed, says of it. Where a v1 or v2 marker sits is all there is to say
// that it is for this path.
pub fn match_marker(path: &Location, stored: &str, job_id: JobId) -> MarkerMatch {
    if marker_job_id(stored) != Some(job_id) {
        MarkerMatch::Mismatch
    } else if stored == working_marker_value(path, job_id) {
        MarkerMatch::Current
    } else if stored.starts_with(MARKER_V3_PREFIX) {
        MarkerMatch::Mismatch
    } else {
        MarkerMatch::Legacy
    }
}

fn write_working_marker(dir: &DiskFolder, value: &str) -> std::io::Result<()> {
    Ok(dir
        .create_new(WORKING_DIR_MARKER)?
        .write_all_at(0, value.as_bytes())?)
}

// Where a marker is written before it replaces the one a folder has, in a
// working folder and in an output folder. Never read as a marker.
pub const WORKING_DIR_MARKER_UPGRADE: &str = ".weaver-job-dir.upgrade";

// Replaces an accepted v1 or v2 marker with its v3 form, so the directory
// stops depending on numbers that may change.
//
// The v3 value is written and synced under another name and then renamed
// over the marker, so a crash or a failed write leaves the older marker in
// place rather than a directory with no marker at all. A temporary left by
// an earlier attempt is removed first.
pub fn upgrade_legacy_marker(
    dir: &DiskFolder,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<()> {
    replace_marker(
        dir,
        path,
        WORKING_DIR_MARKER,
        &working_marker_value(path, job_id),
    )
}

// Puts `value` in the marker `name` of `dir`, the folder at `path`, in one
// step, by way of the temporary file.
fn replace_marker(
    dir: &DiskFolder,
    path: &Location,
    name: &str,
    value: &str,
) -> std::io::Result<()> {
    match dir.remove_file(WORKING_DIR_MARKER_UPGRADE) {
        Err(error) if error.cause() != Cause::NotFound => return Err(error.into()),
        _ => {}
    }
    let file = dir.create_new(WORKING_DIR_MARKER_UPGRADE)?;
    let written = file
        .write_all_at(0, value.as_bytes())
        .and_then(|()| file.sync());
    drop(file);
    let replaced = written.and_then(|synced| {
        synced.noted(&path.join(WORKING_DIR_MARKER_UPGRADE));
        dir.rename(WORKING_DIR_MARKER_UPGRADE, name)
    });
    if replaced.is_err() {
        // An output folder is the user's: nothing half made stays in it.
        let _ = dir.remove_file(WORKING_DIR_MARKER_UPGRADE);
    }
    Ok(replaced?)
}

pub fn read_working_marker(dir: &DiskFolder) -> std::io::Result<String> {
    read_marker(dir, WORKING_DIR_MARKER)
}

fn read_marker(dir: &DiskFolder, name: &str) -> std::io::Result<String> {
    let not_a_file = || {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "directory marker is not a regular file",
        )
    };
    if dir.kind_of(name)? != EntryKind::File {
        return Err(not_a_file());
    }
    let file = dir.open(name)?;
    if !file.stat()?.is_plain_file() {
        return Err(not_a_file());
    }
    String::from_utf8(file.read_up_to(256)?).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "stream did not contain valid UTF-8",
        )
    })
}

pub fn owned_working_directory(root: &Location, path: &Location) -> std::io::Result<DiskFolder> {
    let dir = open_working_directory(root, path)?;
    let stored = read_working_marker(&dir)?;
    let job_id = marker_job_id(&stored)
        .ok_or_else(|| std::io::Error::other("working directory has no valid ownership marker"))?;
    match match_marker(path, &stored, job_id) {
        MarkerMatch::Current => {}
        MarkerMatch::Legacy => upgrade_legacy_marker(&dir, path, job_id)?,
        MarkerMatch::Mismatch => {
            return Err(identity_mismatch());
        }
    }
    Ok(dir)
}

pub fn mark_weaver_owned_working_dir(
    root: &Location,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<()> {
    mark_open_working_dir(&open_working_directory(root, path)?, path, job_id)
}

fn mark_open_working_dir(dir: &DiskFolder, path: &Location, job_id: JobId) -> std::io::Result<()> {
    match read_working_marker(dir) {
        Ok(stored) if marker_job_id(&stored) == Some(job_id) => {
            match match_marker(path, &stored, job_id) {
                MarkerMatch::Current => return Ok(()),
                MarkerMatch::Legacy => return upgrade_legacy_marker(dir, path, job_id),
                MarkerMatch::Mismatch => {
                    return Err(std::io::Error::other(
                        "refusing to replace a foreign working directory marker",
                    ));
                }
            }
        }
        // Only trusted active-job restoration calls this migration path.
        Ok(stored) if stored.is_empty() => dir.remove_file(WORKING_DIR_MARKER)?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        _ => {
            return Err(std::io::Error::other(
                "refusing to replace a foreign working directory marker",
            ));
        }
    }
    write_working_marker(dir, &working_marker_value(path, job_id))
}

// Why a folder's marker could not follow the folder to its new path.
#[derive(Debug, thiserror::Error)]
pub enum MarkerMoveError {
    #[error("the folder or its marker could not be read: {0}")]
    Read(#[source] std::io::Error),
    #[error("the folder's marker could not be written: {0}")]
    Write(#[source] std::io::Error),
}

// What following a working root to its new path did with the directories in
// it. One with no marker is no working directory, and is not counted.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WorkingMarkersMoved {
    // Made for the directory's old path, and made again for its new one.
    pub rewritten: u64,
    // Valid where the directory is now: as it was.
    pub current: u64,
    // Made for neither path, or naming no job: as it was.
    pub left: u64,
    // The directory or its marker could not be read.
    pub unreadable: u64,
    // Made for the old path, and could not be replaced: as it was.
    pub unwritten: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WorkingMarkerMove {
    Unmarked,
    Rewritten,
    Current,
    Left,
}

// The working directories in `root`, a folder that was at `old_root` when
// their markers were written and moved whole since. A v3 marker is bound to
// the directory's path, so one made for the old path is replaced by one for
// the new path; an older one holds wherever it sits. Safe to repeat. A root
// that is not there holds none.
pub fn move_working_markers(
    root: &Location,
    old_root: &Location,
) -> Result<WorkingMarkersMoved, MarkerMoveError> {
    let mut moved = WorkingMarkersMoved::default();
    let entries = match Disk::local().list_blocking(root) {
        Ok(entries) => entries,
        Err(error) if error.cause() == Cause::NotFound => return Ok(moved),
        Err(error) => return Err(MarkerMoveError::Read(error.into())),
    };
    for entry in entries {
        let Ok(entry) = entry else {
            moved.unreadable += 1;
            continue;
        };
        match entry.kind_blocking() {
            Ok(EntryKind::Folder) => {}
            Ok(EntryKind::File | EntryKind::Link | EntryKind::Other) => continue,
            Err(_) => {
                moved.unreadable += 1;
                continue;
            }
        }
        let name = entry.name();
        match move_working_marker(root, &root.join(&*name), &old_root.join(&*name)) {
            Ok(WorkingMarkerMove::Unmarked) => {}
            Ok(WorkingMarkerMove::Rewritten) => moved.rewritten += 1,
            Ok(WorkingMarkerMove::Current) => moved.current += 1,
            Ok(WorkingMarkerMove::Left) => moved.left += 1,
            Err(MarkerMoveError::Read(_)) => moved.unreadable += 1,
            Err(MarkerMoveError::Write(_)) => moved.unwritten += 1,
        }
    }
    Ok(moved)
}

fn move_working_marker(
    root: &Location,
    path: &Location,
    old_path: &Location,
) -> Result<WorkingMarkerMove, MarkerMoveError> {
    // Opened before the lock is taken, as an adoption's directory is.
    let dir = open_working_directory(root, path).map_err(MarkerMoveError::Read)?;
    let _claims = claims();
    let stored = match read_working_marker(&dir) {
        Ok(stored) => stored,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(WorkingMarkerMove::Unmarked);
        }
        Err(error) => return Err(MarkerMoveError::Read(error)),
    };
    let Some(job_id) = marker_job_id(&stored) else {
        return Ok(WorkingMarkerMove::Left);
    };
    match match_marker(path, &stored, job_id) {
        MarkerMatch::Current | MarkerMatch::Legacy => return Ok(WorkingMarkerMove::Current),
        MarkerMatch::Mismatch => {}
    }
    if stored != working_marker_value(old_path, job_id) {
        return Ok(WorkingMarkerMove::Left);
    }
    replace_marker(
        &dir,
        path,
        WORKING_DIR_MARKER,
        &working_marker_value(path, job_id),
    )
    .map_err(MarkerMoveError::Write)?;
    Ok(WorkingMarkerMove::Rewritten)
}

// A job's staging directory is `<destination>/.weaver-staging/<job id>`, and
// the destination may be a folder other users can write to. Nothing under it
// is reached through a symbolic link: each of the two steps down from the
// destination is opened without following one, and what is then made, marked
// or removed is the directory that was opened, never a path looked up again.
fn staging_destination(staging: &Location, job_id: JobId) -> std::io::Result<Location> {
    let name = job_id.0.to_string();
    staging
        .parent()
        .filter(|parent| {
            staging.file_name() == Some(name.as_ref())
                && parent.file_name() == Some(STAGING_DIR_NAME.as_ref())
        })
        .and_then(|parent| parent.parent())
        .ok_or_else(|| std::io::Error::other("not a job's staging directory"))
}

// The directory `name` directly inside `parent`, or None when nothing is
// there. A symbolic link in its place is an error, never followed.
fn open_child_dir(parent: &DiskFolder, name: &str) -> std::io::Result<Option<DiskFolder>> {
    match parent.kind_of(name) {
        Ok(EntryKind::Link) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "the job's staging directory is reached through a symbolic link",
        )),
        Ok(EntryKind::File | EntryKind::Folder | EntryKind::Other) => {
            Ok(Some(parent.folder(name)?))
        }
        Err(error) if error.cause() == Cause::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn make_child_dir(parent: &DiskFolder, name: &str) -> std::io::Result<DiskFolder> {
    match parent.create_dir(name) {
        Err(error) if error.cause() != Cause::Exists => return Err(error.into()),
        _ => {}
    }
    open_child_dir(parent, name)?.ok_or_else(|| std::io::ErrorKind::NotFound.into())
}

// Make the job's staging directory and mark it the job's, as its working
// directory is.
pub fn make_job_staging_dir(staging: &Location, job_id: JobId) -> std::io::Result<()> {
    let destination = staging_destination(staging, job_id)?;
    Disk::local().create_dir_all_blocking(&destination)?;
    let destination = Disk::local().folder_blocking(&destination)?;
    let parent = make_child_dir(&destination, STAGING_DIR_NAME)?;
    let dir = make_child_dir(&parent, &job_id.0.to_string())?;
    mark_open_working_dir(&dir, staging, job_id)
}

// Whether the job's staging directory holds anything besides its ownership
// marker. A directory that is missing holds nothing; one reached through a
// symbolic link is an error, and its target is never listed.
pub fn job_staging_dir_holds_files(staging: &Location, job_id: JobId) -> std::io::Result<bool> {
    let destination = staging_destination(staging, job_id)?;
    let destination = match Disk::local().folder_blocking(&destination) {
        Ok(destination) => destination,
        Err(error) if error.cause() == Cause::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    let Some(parent) = open_child_dir(&destination, STAGING_DIR_NAME)? else {
        return Ok(false);
    };
    let Some(dir) = open_child_dir(&parent, &job_id.0.to_string())? else {
        return Ok(false);
    };
    for name in dir.names()? {
        let name = name?;
        if name != WORKING_DIR_MARKER && name != WORKING_DIR_MARKER_UPGRADE {
            return Ok(true);
        }
    }
    Ok(false)
}

// Remove the job's staging directory, whatever it still holds, when it
// carries this job's marker. One that was never marked goes only when it is
// empty. A directory already gone is removed.
pub fn remove_job_staging_dir(
    staging: &Location,
    job_id: JobId,
) -> std::io::Result<HistoryWorkingDir> {
    let name = job_id.0.to_string();
    let destination = staging_destination(staging, job_id)?;
    let destination = match Disk::local().folder_blocking(&destination) {
        Ok(destination) => destination,
        Err(error) if error.cause() == Cause::NotFound => {
            return Ok(HistoryWorkingDir::Owned);
        }
        Err(error) => return Err(error.into()),
    };
    let Some(parent) = open_child_dir(&destination, STAGING_DIR_NAME)? else {
        return Ok(HistoryWorkingDir::Owned);
    };
    let Some(dir) = open_child_dir(&parent, &name)? else {
        return Ok(HistoryWorkingDir::Owned);
    };
    let stored = match read_working_marker(&dir) {
        Ok(stored) => stored,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            drop(dir);
            return Ok(match parent.remove_dir(&name) {
                Ok(()) => HistoryWorkingDir::Owned,
                Err(error) => {
                    tracing::warn!(
                        job_id = job_id.0,
                        dir = %staging,
                        %error,
                        "a staging directory with no ownership marker is not empty; leaving it in place"
                    );
                    HistoryWorkingDir::LeftInPlace
                }
            });
        }
        Err(error) => return Err(error),
    };
    match judge_history_marker(&dir, staging, &stored, job_id)? {
        HistoryWorkingDir::Owned => {
            dir.remove_with_contents()?;
            Ok(HistoryWorkingDir::Owned)
        }
        HistoryWorkingDir::LeftInPlace => Ok(HistoryWorkingDir::LeftInPlace),
    }
}

pub fn remove_weaver_owned_working_dir(root: &Location, path: &Location) -> std::io::Result<()> {
    Ok(owned_working_directory(root, path)?.remove_with_contents()?)
}

// Every working directory under `root` whose ownership marker matches it,
// with the job the marker names, that `keep` does not claim. A directory
// without a marker that matches is never one of them.
pub fn unclaimed_working_dirs(
    root: &Location,
    keep: impl Fn(JobId, &Location) -> bool,
) -> std::io::Result<Vec<(JobId, Location)>> {
    let entries = match Disk::local().list_blocking(root) {
        Ok(entries) => entries,
        Err(error) if error.cause() == Cause::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut unclaimed = Vec::new();
    // An entry that cannot be read is passed and counted: it is never
    // removed, and never stops the rest.
    let mut unreadable = 0usize;
    for entry in entries {
        let Ok(entry) = entry else {
            unreadable += 1;
            continue;
        };
        let path = root.join(entry.name());
        let Some(owner) = working_dir_owner(root, &path).ok().flatten() else {
            continue;
        };
        if !keep(owner, &path) {
            unclaimed.push((owner, path));
        }
    }
    if unreadable > 0 {
        tracing::warn!(
            root = %root,
            entries = unreadable,
            "entries of the intermediate directory could not be read; they are passed"
        );
    }
    Ok(unclaimed)
}

// Removes one directory found unclaimed, when its marker still names
// `owner`, the job it was judged by: a directory that has changed hands
// since is left. One that still holds what it cannot give up stays for a
// later cleanup.
pub fn remove_unclaimed_working_dir(root: &Location, path: &Location, owner: JobId) -> bool {
    match remove_job_working_dir(root, path, owner) {
        Ok(HistoryWorkingDir::LeftInPlace) => false,
        Ok(HistoryWorkingDir::Owned) => {
            tracing::info!(dir = %path, "removed an unreferenced intermediate directory");
            true
        }
        Err(error) => {
            tracing::warn!(
                dir = %path,
                error = %error,
                "could not remove an unreferenced intermediate directory; it stays for a later cleanup"
            );
            false
        }
    }
}

// What a history cleanup did with one job's working directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistoryWorkingDir {
    // The directory is the job's (or is already gone) and may be removed.
    Owned,
    // The marker names this job but no longer matches the directory, so the
    // directory is left on disk. The history record can still go: nothing
    // about the mismatch makes the directory anyone else's.
    LeftInPlace,
}

fn judge_history_marker(
    dir: &DiskFolder,
    path: &Location,
    stored: &str,
    job_id: JobId,
) -> std::io::Result<HistoryWorkingDir> {
    // A marker naming another job is never this job's to delete.
    if marker_job_id(stored) != Some(job_id) {
        return Err(std::io::Error::other(
            "working directory no longer belongs to the expected job",
        ));
    }
    match match_marker(path, stored, job_id) {
        MarkerMatch::Current => Ok(HistoryWorkingDir::Owned),
        MarkerMatch::Legacy => {
            upgrade_legacy_marker(dir, path, job_id)?;
            Ok(HistoryWorkingDir::Owned)
        }
        MarkerMatch::Mismatch => {
            tracing::warn!(
                job_id = job_id.0,
                dir = %path,
                "working directory marker names this job but no longer matches the \
                 directory; leaving the directory in place"
            );
            Ok(HistoryWorkingDir::LeftInPlace)
        }
    }
}

// Delete only the directory still owned by the job selected for cleanup.
// Validation and removal use the same opened directory capability.
pub fn remove_job_working_dir(
    root: &Location,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<HistoryWorkingDir> {
    let dir = open_working_directory(root, path)?;
    let stored = read_working_marker(&dir)?;
    match judge_history_marker(&dir, path, &stored, job_id)? {
        HistoryWorkingDir::Owned => {
            dir.remove_with_contents()?;
            Ok(HistoryWorkingDir::Owned)
        }
        HistoryWorkingDir::LeftInPlace => Ok(HistoryWorkingDir::LeftInPlace),
    }
}

// `remove_job_working_dir`, for a remover that may come after another of
// the same directory: a directory that is gone is removed, and so owned.
pub fn remove_job_working_dir_if_there(
    root: &Location,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<HistoryWorkingDir> {
    match remove_job_working_dir(root, path, job_id) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && is_gone(path) => {
            Ok(HistoryWorkingDir::Owned)
        }
        result => result,
    }
}

// Whether nothing is at `path`, not even a link. One that cannot be told is
// not gone.
fn is_gone(path: &Location) -> bool {
    matches!(
        Disk::local().stat_entry_blocking(path),
        Err(error) if error.cause() == Cause::NotFound
    )
}

// A failed job's working directory keeps only what the job delivered. The
// graph's internals and the run's caches go: their checkpoint leaves with
// the job, so nothing could read them again. A directory left holding nothing but its ownership
// marker goes whole. A directory this job does not own is left as it is.
pub fn release_failed_working_dir(
    root: &Location,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<()> {
    let dir = match open_working_directory(root, path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        result => result?,
    };
    let stored = read_working_marker(&dir)?;
    if judge_history_marker(&dir, path, &stored, job_id)? != HistoryWorkingDir::Owned {
        return Ok(());
    }
    for scratch in [
        weaver_graph::names::INTERNAL_DIR,
        weaver_graph::names::CACHE_DIR,
    ] {
        match dir.remove_dir_all(scratch) {
            Err(error) if error.cause() != Cause::NotFound => return Err(error.into()),
            _ => {}
        }
    }
    let mut delivered = false;
    for name in dir.names()? {
        delivered |= name? != WORKING_DIR_MARKER;
    }
    if !delivered {
        dir.remove_with_contents()?;
    }
    Ok(())
}

// The working directory a job that never started was given under the
// intermediate folder set now, and the one it had, still on disk until the
// job's row names the new one.
pub struct FollowedDir {
    pub path: Location,
    root: Location,
    job_id: JobId,
    // The claim found the directory already there, under the job's own
    // suffixed name: giving the claim up leaves it.
    existed: bool,
    // The directory the job had, when it was there: this job's own, holding
    // nothing but its marker. Only its path is kept: on Windows a folder held
    // open cannot be removed by anyone else, and a cancel's cleanup may
    // remove it while the row is written.
    old: Option<Location>,
}

impl FollowedDir {
    // The job's row names the new directory: the old one goes, if it still
    // holds nothing but the marker.
    pub fn leave_old(self) {
        let Some(path) = self.old else {
            return;
        };
        let Some(old_root) = path.parent() else {
            return;
        };
        // Opened again by its path and judged as at the claim: gone
        // meanwhile, or no longer the job's own with nothing but its marker,
        // and it is left.
        let emptied = match open_working_directory(&old_root, &path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
            Ok(dir) => holds_only_its_marker(&dir, &path, self.job_id).and_then(|only| {
                if only {
                    dir.remove_with_contents()?;
                }
                Ok(only)
            }),
        };
        if let Err(error) = emptied {
            tracing::warn!(job_id = self.job_id.0, dir = %path, %error, "could not remove the working directory a job moved out of");
        }
    }

    // The new directory is not the job's after all: what the claim made
    // goes, and whatever the job had stays as it is. It goes while it holds
    // nothing but its marker, or not even that, as a removal of it cut short
    // leaves it: anything else in it is not the claim's to remove.
    pub fn abandon(self) {
        if self.existed {
            return;
        }
        let removed = (|| {
            let dir = match open_working_directory(&self.root, &self.path) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
                result => result?,
            };
            let mut entries = 0;
            for name in dir.names()? {
                if name? != WORKING_DIR_MARKER {
                    return Ok(());
                }
                entries += 1;
            }
            if entries == 0 {
                // Judged under the claim lock, so a claim of the same name
                // that has made the directory and not yet marked it is not
                // taken for one cut short.
                let _claims = claims();
                if dir.names()?.next().is_none() {
                    dir.remove_with_contents()?;
                }
                return Ok(());
            }
            if holds_only_its_marker(&dir, &self.path, self.job_id)? {
                dir.remove_with_contents()?;
            }
            Ok::<_, std::io::Error>(())
        })();
        if let Err(error) = removed
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(job_id = self.job_id.0, dir = %self.path, %error, "could not remove a working directory claimed for a job that did not take it");
        }
    }
}

// Whether the working directory `dir`, at `path`, is `job_id`'s own and holds
// nothing but its marker. A marker that cannot be read proves nothing.
fn holds_only_its_marker(
    dir: &DiskFolder,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<bool> {
    let Ok(stored) = read_working_marker(dir) else {
        return Ok(false);
    };
    if marker_job_id(&stored) != Some(job_id)
        || !matches!(
            match_marker(path, &stored, job_id),
            MarkerMatch::Current | MarkerMatch::Legacy
        )
    {
        return Ok(false);
    }
    for name in dir.names()? {
        if name? != WORKING_DIR_MARKER {
            return Ok(false);
        }
    }
    Ok(true)
}

// A job that never started works under the intermediate folder set now. Its
// working directory elsewhere is claimed again, marked, under `root`, when
// the one it has is this job's own and holds nothing but its marker, or is
// gone, folder or root: a job that never started left nothing there. One
// that is another's or holds anything else is left as it is, and the job
// keeps it: None. A directory already under `root` is kept while it is
// there, and claimed again when it is gone. Nothing is removed here: the
// caller records the new directory, then leaves the old.
pub fn follow_intermediate_dir(
    root: &Location,
    current: &Location,
    job_id: JobId,
    name: &str,
) -> std::io::Result<Option<FollowedDir>> {
    let Some(old_root) = current.parent() else {
        return Ok(None);
    };
    // Under `root` already: one existence check, and the directory is kept
    // unless it is gone. Gone with the root itself not there, as under a
    // mount that is not up yet, the job keeps what it has: a claim under
    // the root the job already had never makes that root.
    let same_root = old_root == *root;
    if same_root && (!is_gone(current) || Disk::local().stat_entry_blocking(root).is_err()) {
        return Ok(None);
    }
    let old = match open_working_directory(&old_root, current) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error),
        // The handle is dropped here, before the claim: see `FollowedDir::old`.
        Ok(dir) => {
            if !holds_only_its_marker(&dir, current, job_id)? {
                return Ok(None);
            }
            Some(current.clone())
        }
    };
    let claimed = if same_root {
        claim_under_root(root, job_id, name)?
    } else {
        claim_working_dir(root, job_id, name)?
    };
    Ok(Some(FollowedDir {
        path: claimed.path,
        root: root.clone(),
        job_id,
        existed: claimed.existed,
        old,
    }))
}

pub async fn stamp_working_dir(
    root: &Location,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<()> {
    let root = root.clone();
    let path = path.clone();
    tokio::task::spawn_blocking(move || mark_weaver_owned_working_dir(&root, &path, job_id))
        .await
        .map_err(std::io::Error::other)?
}

pub async fn prepare_history_working_dir(
    root: &Location,
    path: &Location,
    job_id: JobId,
) -> std::io::Result<HistoryWorkingDir> {
    let root = root.clone();
    let path = path.clone();
    tokio::task::spawn_blocking(move || {
        let dir = match open_working_directory(&root, &path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(HistoryWorkingDir::Owned);
            }
            result => result?,
        };
        // An adoption never reads or writes a marker beside a claim: a
        // directory made for a job being added has that job's marker before
        // it is judged here, whenever it was opened.
        let stored = {
            let _claims = claims();
            // The caller names this as the job's own working directory, so
            // one with no marker at all is adopted as one with an empty
            // marker is.
            let stored = match read_working_marker(&dir) {
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
                result => result?,
            };
            if stored.is_empty() {
                // The durable history row supplies the legacy directory's job identity.
                mark_open_working_dir(&dir, &path, job_id)?;
                return Ok(HistoryWorkingDir::Owned);
            }
            stored
        };
        judge_history_marker(&dir, &path, &stored, job_id)
    })
    .await
    .map_err(std::io::Error::other)?
}

// Who an output directory's ownership marker says delivered it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutputDirOwner {
    // The job the marker names.
    Job(JobId),
    // A marker written before markers named their job: it proves the
    // directory is one Weaver delivered, not which job delivered it.
    Legacy,
}

impl OutputDirOwner {
    // Whether the marker lets `job_id` remove the directory: one naming that
    // job, or a legacy one when `legacy_ok` says no other job records the
    // same directory.
    pub fn admits(self, job_id: JobId, legacy_ok: bool) -> bool {
        match self {
            Self::Job(owner) => owner == job_id,
            Self::Legacy => legacy_ok,
        }
    }
}

const OUTPUT_MARKER_V1_PREFIX: &str = "weaver-output-v1:";
const OUTPUT_MARKER_V2_PREFIX: &str = "weaver-output-v2:";

// Marks `dir` as the output `job_id` delivered.
pub fn mark_weaver_owned_output_dir(dir: &Location, job_id: JobId) -> std::io::Result<()> {
    let value = output_marker_value(dir, job_id)?;
    Ok(Disk::local().write_blocking(&dir.join(OUTPUT_DIR_MARKER), &value)?)
}

// The owner `dir`'s marker names, when `dir` is a real directory holding a
// marker made for this very directory; `None` otherwise.
pub fn output_dir_owner(dir: &Location) -> Option<OutputDirOwner> {
    let disk = Disk::local();
    if !disk.stat_entry_blocking(dir).ok()?.is_folder() {
        return None;
    }
    let marker = dir.join(OUTPUT_DIR_MARKER);
    if !disk.stat_entry_blocking(&marker).ok()?.is_plain_file() {
        return None;
    }
    let canonical = disk.canonicalize_blocking(dir).ok()?;
    parse_output_marker(
        &disk.read_blocking(&marker).ok()?,
        &output_path_digest(&canonical),
    )
}

// Whether `dir` carries a valid marker of any owner.
pub fn is_weaver_owned_output_dir(dir: &Location) -> bool {
    output_dir_owner(dir).is_some()
}

fn output_path_digest(at: &Location) -> String {
    blake3::hash(&at.stable_bytes()).to_hex().to_string()
}

// The owner a stored marker names when it was made for the path of `digest`.
fn parse_output_marker(stored: &[u8], digest: &str) -> Option<OutputDirOwner> {
    let text = std::str::from_utf8(stored).ok()?.strip_suffix('\n')?;
    if let Some(rest) = text.strip_prefix(OUTPUT_MARKER_V2_PREFIX) {
        let (job_id, hash) = rest.split_once(':')?;
        let job_id = job_id.parse::<u64>().ok()?;
        return (hash == digest).then_some(OutputDirOwner::Job(JobId(job_id)));
    }
    let hash = text.strip_prefix(OUTPUT_MARKER_V1_PREFIX)?;
    (hash == digest).then_some(OutputDirOwner::Legacy)
}

// A marker as a build before job-named markers wrote it, for tests of how
// one is still read.
#[cfg(any(test, feature = "test-support"))]
pub fn mark_legacy_output_dir(dir: &Location) -> std::io::Result<()> {
    let canonical = Disk::local().canonicalize_blocking(dir)?;
    let value = output_marker_line(OutputDirOwner::Legacy, &canonical);
    Ok(Disk::local().write_blocking(&dir.join(OUTPUT_DIR_MARKER), value.as_bytes())?)
}

// What following a delivered folder to its new path did with its marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputMarkerMove {
    // Made for the folder's old path, and made again for its new one, naming
    // the same owner.
    Rewritten,
    // Valid for the new path already.
    Current,
    // Valid for neither path: as it was.
    Left,
    // No folder there, a link in its place, or no marker in it.
    NothingToDo,
}

// The marker of the delivered folder `dir`, which was at `old` when it was
// marked and moved since with a folder above it. Safe to repeat.
pub fn move_output_marker(
    dir: &Location,
    old: &Location,
) -> Result<OutputMarkerMove, MarkerMoveError> {
    let disk = Disk::local();
    match disk.stat_entry_blocking(dir) {
        Ok(found) if found.is_folder() => {}
        Ok(_) => return Ok(OutputMarkerMove::NothingToDo),
        Err(error) if error.cause() == Cause::NotFound => return Ok(OutputMarkerMove::NothingToDo),
        Err(error) => return Err(MarkerMoveError::Read(error.into())),
    }
    let canonical = disk
        .canonicalize_blocking(dir)
        .map_err(|error| MarkerMoveError::Read(error.into()))?;
    let opened = disk
        .folder_blocking(&canonical)
        .map_err(|error| MarkerMoveError::Read(error.into()))?;
    let stored = match read_marker(&opened, OUTPUT_DIR_MARKER) {
        Ok(stored) => stored,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(OutputMarkerMove::NothingToDo);
        }
        // Not a file of text: no marker Weaver wrote.
        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
            return Ok(OutputMarkerMove::Left);
        }
        Err(error) => return Err(MarkerMoveError::Read(error)),
    };
    let owner_at = |at: &Location| parse_output_marker(stored.as_bytes(), &output_path_digest(at));
    if owner_at(&canonical).is_some() {
        return Ok(OutputMarkerMove::Current);
    }
    let owner = canonical_before(dir, old, &canonical)
        .and_then(|old| owner_at(&old))
        .or_else(|| owner_at(old));
    let Some(owner) = owner else {
        return Ok(OutputMarkerMove::Left);
    };
    replace_marker(
        &opened,
        &canonical,
        OUTPUT_DIR_MARKER,
        &output_marker_line(owner, &canonical),
    )
    .map_err(MarkerMoveError::Write)?;
    Ok(OutputMarkerMove::Rewritten)
}

// What `old` resolved to while the folder now at `dir` was there. The old
// path is gone and cannot be resolved, but the folders above where the two
// paths part are the same ones, and `canonical`, `dir` resolved, says what
// they resolve to. None when a link below that point is on the way.
fn canonical_before(dir: &Location, old: &Location, canonical: &Location) -> Option<Location> {
    let mut shared = dir.clone();
    while !old.lies_in(&shared) {
        if !shared.pop() {
            return None;
        }
    }
    let moved = dir.strip_prefix(&shared)?;
    let was = old.strip_prefix(&shared)?;
    let mut above = canonical.clone();
    for _ in moved.components() {
        above.pop();
    }
    let below = |path: &std::path::Path| {
        path.components()
            .fold(above.clone(), |at, part| at.join(part))
    };
    (below(&moved) == *canonical).then(|| below(&was))
}

// Marks `dir`, whose marker was just made, as one whose files are yet to be
// placed and their torrent stored (`UNFINISHED_DIR_MARK`).
pub fn mark_unfinished_output_dir(dir: &Location) -> std::io::Result<()> {
    Disk::local().open_blocking(&dir.join(UNFINISHED_DIR_MARK), OpenMode::CreateNew)?;
    Ok(())
}

// Whether `dir` has that mark: a file of its own, whatever is in it, and not
// a link.
pub fn is_unfinished_output_dir(dir: &Location) -> std::io::Result<bool> {
    match Disk::local().stat_entry_blocking(&dir.join(UNFINISHED_DIR_MARK)) {
        Ok(found) => Ok(found.is_plain_file()),
        Err(error) if error.cause() == Cause::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

// Takes that mark off `dir`, a folder of `job_id`'s by its marker: what is in
// it stays, whatever becomes of the job.
pub fn finish_output_dir(dir: &Location, job_id: JobId) -> std::io::Result<()> {
    if !is_unfinished_output_dir(dir)? || output_dir_owner(dir) != Some(OutputDirOwner::Job(job_id))
    {
        return Ok(());
    }
    match Disk::local().remove_file_blocking(&dir.join(UNFINISHED_DIR_MARK)) {
        Err(error) if error.cause() != Cause::NotFound => Err(error.into()),
        _ => Ok(()),
    }
}

// Removes `dir` once it holds nothing but, at most, the marker naming
// `job_id` and the mark of a folder unfinished: the folder a torrent's job
// made for its files, which goes once they have, as an empty one did before
// it was marked. One holding anything
// else, or another job's marker, stays. Whether it went. The shared folders
// Weaver made above it go too, each once it holds nothing else
// (`make_under_shared_dirs`).
pub fn remove_emptied_output_dir(dir: &Location, job_id: JobId) -> std::io::Result<bool> {
    remove_emptied_output_dir_but(dir, job_id, |_| false)
}

// `remove_emptied_output_dir`, but for a folder that `stays` answers for:
// one that is there for something else too. The job's marks come off it, and
// it is left with nothing in it.
pub fn remove_emptied_output_dir_but(
    dir: &Location,
    job_id: JobId,
    stays: impl Fn(&Location) -> bool,
) -> std::io::Result<bool> {
    let disk = Disk::local();
    let (mut marker, mut unfinished) = (false, false);
    for entry in disk.list_blocking(dir)? {
        let entry = entry?;
        let name = entry.name();
        if *name == *OUTPUT_DIR_MARKER {
            marker = true;
        } else if *name == *UNFINISHED_DIR_MARK && entry.kind_blocking()? == EntryKind::File {
            unfinished = true;
        } else {
            return Ok(false);
        }
    }
    if unfinished && !marker {
        return Ok(false);
    }
    if marker {
        if output_dir_owner(dir) != Some(OutputDirOwner::Job(job_id)) {
            return Ok(false);
        }
        // Before the marker, which alone says whose the folder is.
        if unfinished {
            disk.remove_file_blocking(&dir.join(UNFINISHED_DIR_MARK))?;
        }
        disk.remove_file_blocking(&dir.join(OUTPUT_DIR_MARKER))?;
    }
    if stays(dir) {
        return Ok(false);
    }
    disk.remove_dir_blocking(dir)?;
    remove_emptied_shared_dirs(dir, stays);
    Ok(true)
}

const SHARED_MARKER_V1_PREFIX: &str = "weaver-shared-v1:";

// Held while a folder is made under shared ones, and while an emptied shared
// folder is taken away, so none goes between its making and its first use.
static SHARED_DIRS: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn shared_dirs() -> std::sync::MutexGuard<'static, ()> {
    SHARED_DIRS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn shared_marker_value(dir: &Location) -> std::io::Result<Vec<u8>> {
    let canonical = Disk::local().canonicalize_blocking(dir)?;
    Ok(format!(
        "{SHARED_MARKER_V1_PREFIX}{}\n",
        output_path_digest(&canonical)
    )
    .into_bytes())
}

// Whether `dir` is a real folder that Weaver made to hold several jobs'
// folders, by the marker made for that very folder. No job owns one: its
// marker names none, so nothing that removes a job's folder takes it.
pub fn is_shared_output_dir(dir: &Location) -> bool {
    let disk = Disk::local();
    let marker = dir.join(OUTPUT_DIR_MARKER);
    disk.stat_entry_blocking(dir)
        .is_ok_and(|found| found.is_folder())
        && disk
            .stat_entry_blocking(&marker)
            .is_ok_and(|found| found.is_plain_file())
        && disk
            .read_blocking(&marker)
            .is_ok_and(|stored| shared_marker_value(dir).is_ok_and(|value| value == stored))
}

// The folder `name` made for `job_id` and marked its own, under `shared`,
// each a folder in the one before it and the first in `root`. A shared
// folder not there is made and marked Weaver's; one there already is used as
// it is. `name` there already is `AlreadyExists`, and stays. A failure
// takes away what this made.
pub fn make_under_shared_dirs(
    root: &Location,
    shared: &[&str],
    name: &str,
    job_id: JobId,
) -> std::io::Result<Location> {
    let disk = Disk::local();
    disk.create_dir_all_blocking(root)?;
    let _held = shared_dirs();
    let mut dir = root.clone();
    let made = (|| -> std::io::Result<Location> {
        for part in shared {
            let next = dir.join(part);
            match disk.create_dir_blocking(&next) {
                Ok(()) => {
                    let marked = shared_marker_value(&next).and_then(|value| {
                        Ok(disk.write_blocking(&next.join(OUTPUT_DIR_MARKER), &value)?)
                    });
                    if let Err(error) = marked {
                        let _ = disk.remove_file_blocking(&next.join(OUTPUT_DIR_MARKER));
                        let _ = disk.remove_dir_blocking(&next);
                        return Err(error);
                    }
                }
                Err(error) if error.cause() == Cause::Exists => {
                    // Something other than a folder there is in the way,
                    // which is not `name` being taken.
                    if !disk.stat_blocking(&next)?.is_folder() {
                        return Err(std::io::ErrorKind::NotADirectory.into());
                    }
                }
                Err(error) => return Err(error.into()),
            }
            dir = next;
        }
        let own = dir.join(name);
        disk.create_dir_blocking(&own)?;
        if let Err(error) = mark_weaver_owned_output_dir(&own, job_id) {
            let _ = disk.remove_file_blocking(&own.join(OUTPUT_DIR_MARKER));
            let _ = disk.remove_dir_blocking(&own);
            return Err(error);
        }
        Ok(own)
    })();
    if made.is_err() {
        remove_emptied_shared(&dir, |_| false);
    }
    made
}

fn remove_emptied_shared_dirs(gone: &Location, stays: impl Fn(&Location) -> bool) {
    if let Some(above) = gone.parent() {
        let _held = shared_dirs();
        remove_emptied_shared(&above, stays);
    }
}

// `dir` and each folder above it, while it is a shared folder Weaver made
// that holds nothing but its marker, and `stays` does not answer for it.
// Under `SHARED_DIRS`.
fn remove_emptied_shared(dir: &Location, stays: impl Fn(&Location) -> bool) {
    let disk = Disk::local();
    let mut dir = dir.clone();
    loop {
        let alone = is_shared_output_dir(&dir)
            && disk.list_blocking(&dir).is_ok_and(|mut entries| {
                entries.all(|entry| entry.is_ok_and(|entry| *entry.name() == *OUTPUT_DIR_MARKER))
            });
        if !alone || stays(&dir) {
            return;
        }
        let gone = disk
            .remove_file_blocking(&dir.join(OUTPUT_DIR_MARKER))
            .and_then(|()| disk.remove_dir_blocking(&dir));
        if let Err(error) = gone {
            tracing::debug!(dir = %dir, error = %error, "an emptied shared folder stays");
            return;
        }
        if !dir.pop() {
            return;
        }
    }
}

// Removes an output directory its marker proved Weaver's, the marker last:
// everything else in it first, then the marker, then the directory. A
// removal that fails part way leaves the marker, so a retry still proves the
// rest Weaver's and finishes. A link inside is removed, never followed.
pub fn remove_owned_output_dir(dir: &Location) -> std::io::Result<()> {
    let disk = Disk::local();
    for entry in disk.list_blocking(dir)? {
        let entry = entry?;
        if *entry.name() == *OUTPUT_DIR_MARKER {
            continue;
        }
        match entry.kind_blocking()? {
            EntryKind::Folder => disk.remove_dir_all_blocking(&entry.at())?,
            // A directory link on Windows goes as a directory.
            EntryKind::Link => {
                let at = entry.at();
                disk.remove_file_blocking(&at)
                    .or_else(|error| disk.remove_dir_blocking(&at).map_err(|_| error))?;
            }
            EntryKind::File | EntryKind::Other => disk.remove_file_blocking(&entry.at())?,
        }
        #[cfg(any(test, feature = "test-support"))]
        injected_removal_failure(dir)?;
    }
    match disk.remove_file_blocking(&dir.join(OUTPUT_DIR_MARKER)) {
        Err(error) if error.cause() != Cause::NotFound => return Err(error.into()),
        _ => {}
    }
    Ok(disk.remove_dir_blocking(dir)?)
}

// Output directories whose removal fails once one entry is gone, for tests
// of a removal that fails part way. Keyed by directory, so tests in
// separate temporary directories do not meet.
#[cfg(any(test, feature = "test-support"))]
static INJECTED_REMOVAL_FAILURES: std::sync::Mutex<Vec<Location>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "test-support"))]
pub fn inject_removal_failure(dir: &Location, fail: bool) {
    let mut failing = INJECTED_REMOVAL_FAILURES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    failing.retain(|failing| failing != dir);
    if fail {
        failing.push(dir.clone());
    }
}

#[cfg(any(test, feature = "test-support"))]
fn injected_removal_failure(dir: &Location) -> std::io::Result<()> {
    let failing = INJECTED_REMOVAL_FAILURES
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if failing.iter().any(|failing| failing == dir) {
        return Err(std::io::Error::other("injected removal failure"));
    }
    Ok(())
}

// Whether `dir` is the output `job_id` delivered at `previous`, moved since
// by the job's own script: its marker names `previous` and the job, or is a
// legacy marker for `previous`, and nothing is left at `previous`.
pub fn is_relocated_output_dir(dir: &Location, previous: &Location, job_id: JobId) -> bool {
    if !is_gone(previous) {
        return false;
    }
    let disk = Disk::local();
    let Some(parent) = previous
        .parent()
        .and_then(|parent| disk.canonicalize_blocking(&parent).ok())
    else {
        return false;
    };
    let Some(name) = previous.file_name() else {
        return false;
    };
    let previous = parent.join(name);
    if !disk
        .stat_entry_blocking(dir)
        .is_ok_and(|found| found.is_folder())
    {
        return false;
    }
    let marker = dir.join(OUTPUT_DIR_MARKER);
    if !disk
        .stat_entry_blocking(&marker)
        .is_ok_and(|found| found.is_plain_file())
    {
        return false;
    }
    let Ok(stored) = disk.read_blocking(&marker) else {
        return false;
    };
    parse_output_marker(&stored, &output_path_digest(&previous))
        .is_some_and(|owner| owner.admits(job_id, true))
}

fn output_marker_value(dir: &Location, job_id: JobId) -> std::io::Result<Vec<u8>> {
    let canonical = Disk::local().canonicalize_blocking(dir)?;
    Ok(output_marker_line(OutputDirOwner::Job(job_id), &canonical).into_bytes())
}

// The marker of `owner` for the folder at `canonical`.
fn output_marker_line(owner: OutputDirOwner, canonical: &Location) -> String {
    let digest = output_path_digest(canonical);
    match owner {
        OutputDirOwner::Job(job_id) => {
            format!("{OUTPUT_MARKER_V2_PREFIX}{}:{digest}\n", job_id.0)
        }
        OutputDirOwner::Legacy => format!("{OUTPUT_MARKER_V1_PREFIX}{digest}\n"),
    }
}

// Moved from the pipeline's queue: history's file removal below the pipeline
// reaches the same staging paths.
// Where a job writes the files it delivers when no rename crosses from its
// intermediate directory to its destination (another device, or another
// mount of one disk): its staging directory under the destination, so
// finalize renames them into place there instead of copying every byte
// across. When a rename crosses, nothing is staged. Whether one does is the
// disk owner's answer,
// [`crate::operations::StorageCapacity::same_filesystem`].
pub fn staging_dir_on(
    one_device: bool,
    destination_root: &Location,
    job_id: JobId,
) -> Option<Location> {
    (!one_device).then(|| staging_dir_for(destination_root, job_id))
}

pub fn staging_dir_for(destination_root: &Location, job_id: JobId) -> Location {
    destination_root
        .join(STAGING_DIR_NAME)
        .join(job_id.0.to_string())
}

// The job's staging directories under each of `roots`, whatever they still
// hold. Only a directory carrying the job's marker goes, and no symbolic link
// on the way down from a root is followed.
//
// `roots` is `destination_roots`: the complete folder first, then each
// category's folder. A job's staging directory is under the complete folder
// unless its category delivers elsewhere, and a history row does not say
// which, so every root is swept. The complete folder must be reachable. A
// category folder in which the job's staging directory cannot be looked up
// is passed over with a warning, so one unreachable category does not stop
// the cleanup of jobs that never used it; whatever is found under a folder
// that can be searched is removed or fails as before.
pub async fn remove_job_staging(
    roots: &[Location],
    id: JobId,
) -> Result<(), crate::jobs::error::SchedulerError> {
    remove_job_staging_checked(roots, id).await.map(|_| ())
}

// `remove_job_staging`, saying whether every root was searched: false when a
// category folder was passed over, so the job's staging there is not known
// to be gone.
pub async fn remove_job_staging_checked(
    roots: &[Location],
    id: JobId,
) -> Result<bool, crate::jobs::error::SchedulerError> {
    let mut checked = true;
    for (index, root) in roots.iter().enumerate() {
        let staging = staging_dir_for(root, id);
        if index > 0 && !staging_dir_reachable(root.clone(), staging.clone(), id).await? {
            checked = false;
            continue;
        }
        remove_staging_dir(staging, id).await?;
    }
    Ok(checked)
}

// Whether the job's staging directory under a category's folder can be looked
// up, which is what removing it needs. Opening the folder is not the test: on
// Linux a directory opens with `O_PATH` even when its mode lets nothing be
// looked up in it. A staging directory that does not exist is reachable, as
// there is nothing to remove.
async fn staging_dir_reachable(
    root: Location,
    staging: Location,
    id: JobId,
) -> Result<bool, crate::jobs::error::SchedulerError> {
    tokio::task::spawn_blocking(move || match Disk::local().stat_entry_blocking(&staging) {
        Ok(_) => true,
        Err(error) if error.cause() == Cause::NotFound => true,
        Err(error) => {
            tracing::warn!(
                job_id = id.0,
                dir = %root,
                %error,
                "a category folder could not be searched; its staging directory for the job is not checked"
            );
            false
        }
    })
    .await
    .map_err(|error| crate::jobs::error::SchedulerError::Internal(
crate::jobs::error::InternalFault::TaskEnded(error)))
}

async fn remove_staging_dir(
    staging: Location,
    id: JobId,
) -> Result<(), crate::jobs::error::SchedulerError> {
    let removed = tokio::task::spawn_blocking(move || remove_job_staging_dir(&staging, id))
        .await
        .map_err(|error| {
            crate::jobs::error::SchedulerError::Internal(
                crate::jobs::error::InternalFault::TaskEnded(error),
            )
        })?;
    match removed {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::InvalidInput => {
            Err(crate::jobs::error::SchedulerError::Conflict(
                crate::jobs::error::ConflictCause::StagingRefused(error),
            ))
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod marker_tests {
    use super::*;

    const PATH: &str = "/srv/weaver/incomplete/Show.S01E01";
    // Of the path and the job, as `b3sum` gives it.
    const V3: &str = "a7ef6059083a82615f0cc915c545f6f1473c356222e8b41c8f7f75be7eeb0153";

    fn line(prefix: &str, job: u64) -> String {
        format!("{prefix}{job}:{V3}\n")
    }

    #[test]
    fn a_marker_is_of_the_path_and_the_job_alone() {
        let path = &Location::local(PATH);
        let written = working_marker_value(path, JobId(26));
        assert_eq!(written, line(MARKER_V3_PREFIX, 26));
        // At another path, for another job, and with a hash that is not its own.
        let elsewhere = path.parent().unwrap().join("Show.S01E01.copy");
        for (path, stored, job_id, judged) in [
            (path, written.clone(), 26, MarkerMatch::Current),
            (&elsewhere, written.clone(), 26, MarkerMatch::Mismatch),
            (path, written, 27, MarkerMatch::Mismatch),
            (path, line(MARKER_V3_PREFIX, 27), 27, MarkerMatch::Mismatch),
        ] {
            assert_eq!(match_marker(path, &stored, JobId(job_id)), judged);
        }
    }

    // Their hashes held the numbers the filesystem gave the folder, which may
    // have changed since: the job they name is what they are taken by.
    #[test]
    fn an_older_marker_is_taken_by_the_job_it_names() {
        let path = &Location::local(PATH);
        for prefix in [MARKER_V1_PREFIX, MARKER_V2_PREFIX] {
            let stored = line(prefix, 26);
            assert_eq!(match_marker(path, &stored, JobId(26)), MarkerMatch::Legacy);
            assert_eq!(
                match_marker(path, &stored, JobId(27)),
                MarkerMatch::Mismatch
            );
        }
        for stored in ["", "weaver-job-v2:", "weaver-job-v2:x:00\n", "26:00\n"] {
            assert_eq!(
                match_marker(path, stored, JobId(26)),
                MarkerMatch::Mismatch,
                "{stored:?}"
            );
        }
    }

    // The digests of these two texts as `b3sum` gives them. The first is in
    // markers already written.
    #[test]
    fn an_output_marker_is_made_of_the_bytes_it_always_was() {
        let local = Location::local("/srv/weaver/complete/lantern");
        assert_eq!(
            output_path_digest(&local),
            "e79c2edde1709b30144fdd4d4753e433bbe3abea247ba2da707b1f982729cae1"
        );
        let share = Location::parse("/smb/nas/Media/complete/lantern").unwrap();
        assert_eq!(
            output_path_digest(&share),
            "9875ba36bfaa841ccd4a301a1802d8fd7627aae16e69c38957cb2d125c0ccd0d"
        );
    }
}

#[cfg(test)]
mod media_scan_tests {
    use super::*;

    #[test]
    fn the_no_media_file_is_written_once_and_job_lookups_pass_it() {
        let root = std::env::temp_dir().join(format!("weaver-no-media-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let root = root.as_path();
        hide_from_media_scan(&Location::local(root));
        let marker = root.join(NO_MEDIA_FILE);
        assert!(marker.is_file());

        // One that is there is left as it is.
        std::fs::write(&marker, b"kept").unwrap();
        hide_from_media_scan(&Location::local(root));
        assert_eq!(std::fs::read(&marker).unwrap(), b"kept");

        // A root that is not there fails quietly.
        hide_from_media_scan(&Location::local(root.join("missing")));
        assert!(!root.join("missing").exists());

        let claimed = claim_working_dir(&Location::local(root), JobId(7), "job").unwrap();
        assert_eq!(
            find_job_working_dir(&Location::local(root), JobId(7)).unwrap(),
            Some(claimed.path)
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}
