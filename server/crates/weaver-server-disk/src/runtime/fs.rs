// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;
use std::io;
use std::path::{Component, Path, PathBuf};
#[cfg(unix)]
use std::sync::OnceLock;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::operations::disk::beneath;
use crate::runtime::file_cache;
#[cfg(unix)]
use crate::store::Owner;
use crate::store::{
    Cause, Disk, DiskError, DiskFile, DiskFolder, EntryKind, FileId, LinkTo, Location, LocationRef,
    OpenMode, Synced,
};

// The bytes of a whole `copy` are on the disk before it takes the name of
// what it stands for, where the filesystem or the share can say so. One that
// cannot is placed all the same.
pub fn sync_copy(copy: &Location) -> io::Result<Synced> {
    match Disk::local().sync_blocking(copy) {
        // A share whose server gives no flush.
        Err(error) if error.cause() == Cause::Unsupported => Ok(Synced::Unconfirmed),
        // Windows and a share sync only through a handle that may write,
        // which a copy that took a read-only mode from its source does not
        // give.
        Err(error)
            if error.cause() == Cause::Permission
                && (cfg!(windows) || copy.share_key().is_some()) =>
        {
            Ok(Synced::Unconfirmed)
        }
        synced => Ok(synced?),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryFingerprint {
    // None where the storage gives a folder none: a share may not.
    id: Option<FileId>,
}

// The folder `at` lies in; a bare root lies in the current one.
fn parent_of(at: &Location) -> LocationRef<'_> {
    at.above()
        .unwrap_or_else(|| LocationRef::local(Path::new(".")))
}

// Why a move or a placement of a name was refused here, before or beside
// anything the system said. Carried whole inside the `io::Error`, under the
// kind its callers go by.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MoveRefused {
    #[error("directory moves require copy fallback for no-overwrite placement")]
    FolderNeedsCopy,
    #[error("source is not a regular file: {0}")]
    NotAFile(Location),
    #[error("destination already exists: {0}")]
    Taken(Location),
    #[error("destination parent changed during copy: {0}")]
    ParentChanged(Location),
    #[error("destination parent is not a directory: {0}")]
    ParentNotAFolder(Location),
    #[error("unsupported move source")]
    UnsupportedSource,
    #[error("could not allocate temporary path for case-only rename")]
    NoTemporaryName,
}

impl MoveRefused {
    // The refusal `error` carries, when it is one.
    pub fn of(error: &io::Error) -> Option<&Self> {
        error.get_ref().and_then(|inner| inner.downcast_ref())
    }
}

impl From<MoveRefused> for io::Error {
    fn from(refused: MoveRefused) -> Self {
        let kind = match &refused {
            MoveRefused::FolderNeedsCopy => io::ErrorKind::Unsupported,
            MoveRefused::NotAFile(_)
            | MoveRefused::ParentNotAFolder(_)
            | MoveRefused::UnsupportedSource => io::ErrorKind::InvalidInput,
            MoveRefused::Taken(_) | MoveRefused::NoTemporaryName => io::ErrorKind::AlreadyExists,
            MoveRefused::ParentChanged(_) => io::ErrorKind::Other,
        };
        Self::new(kind, refused)
    }
}

// Moves a directory or a file and never replaces an existing target. Atomic
// wherever the mount takes the exclusive rename; see `rename_down_the_ladder`
// for the mounts that refuse it.
pub fn rename_path_exclusive(src: &Location, dst: &Location) -> io::Result<()> {
    rename_exclusive_on(Disk::local(), src, dst, Unlinkable::Copied)
}

// `rename_path_exclusive` for a caller with a disk of its own.
pub fn rename_exclusive(disk: &Disk, src: &Location, dst: &Location) -> crate::store::Result<()> {
    Ok(rename_exclusive_on(disk, src, dst, Unlinkable::Copied)?)
}

// `rename_path_exclusive` that never copies: a move of names alone, however
// large the file. The same exclusive rename, then the same link and unlink.
// A symbolic link that neither took is made again at the target, which
// never replaces, and removed at the source.
//
// Anything else is looked for at the target and then renamed, as
// libtorrent moves a torrent's files (`storage_utils.cpp` `move_storage`:
// `exists`, then `move_file`; `path.cpp` `rename` is a plain rename(2)),
// whenever neither the exclusive rename nor the link moved it. Only two
// answers of those end the move: the target exists (`AlreadyExists`, for
// the caller to number or refuse), and another device (`CrossesDevices`,
// for the caller to copy). Any other, as network and FUSE mounts give
// (EINVAL, ENOTSUP, EPERM, EACCES, EMLINK and more), passes to the next
// step, and the plain rename's own answer is the move's.
//
// An entry made at the target between that look and that rename is
// replaced by a file: no move left there refuses it.
pub fn rename_path_exclusive_in_place(src: &Location, dst: &Location) -> io::Result<()> {
    rename_exclusive_on(Disk::local(), src, dst, Unlinkable::Renamed)
}

// What becomes of a file on a mount with neither an exclusive rename nor
// hard links.
#[derive(Clone, Copy)]
enum Unlinkable {
    // Renamed over a name reserved for it, else copied into a file made
    // new, and its source removed.
    Copied,
    // Renamed after a look at the target.
    Renamed,
}

fn rename_exclusive_on(
    disk: &Disk,
    src: &Location,
    dst: &Location,
    unlinkable: Unlinkable,
) -> io::Result<()> {
    if src == dst {
        return Ok(());
    }
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    {
        rename_down_the_ladder(disk, src, dst, unlinkable)
    }
    // Elsewhere the exclusive rename is the whole move.
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    {
        let _ = unlinkable;
        Ok(disk.rename_no_replace_blocking(src, dst)?)
    }
}

// One job's file moves that never replace what is there, in one run of
// placing or moving its files.
//
// `rename_path_exclusive_in_place` is the move: an entry at the target,
// whenever it came, is answered `AlreadyExists` and stays as it was (but on
// a mount with no move that refuses, where it is looked for first). A file
// is copied only across devices, never on its own. Across devices,
// where no rename goes, the file is copied to a new hidden name in the
// target's folder and moved from there by the same never-replacing move, so
// the target is never a file half written. The copy is removed whenever the
// move does not end at the target.
//
// The hidden copy is named for the job (`move_copy_name`), one of
// `MOVE_COPY_TRIES` names. A run that died mid-copy leaves one behind; the
// job's next move into that folder removes it first (`sweep_move_copies`),
// and so does a removal of the torrent with its files.
pub struct JobMoves {
    job: u64,
    // The folders swept of the job's left copies in this run.
    swept: std::cell::RefCell<std::collections::HashSet<Location>>,
}

// How many names a job's hidden copy may take in one folder. A move that
// finds every one taken, or cannot make any, fails with that error.
pub(crate) const MOVE_COPY_TRIES: u32 = 16;

// The `n`th name of `job`'s hidden copy.
pub fn move_copy_name(job: u64, n: u32) -> String {
    format!(".wvr-{job}-{n:x}")
}

// The hidden copies this process is making or about to put in place, each by
// its path with the folder as the disk spells it. A job may have two at once
// (one of its moves, and the copy of a file with another name), and neither
// is a copy left behind.
static UNDER_WAY: Mutex<BTreeSet<Location>> = Mutex::new(BTreeSet::new());

fn under_way() -> MutexGuard<'static, BTreeSet<Location>> {
    UNDER_WAY.lock().unwrap_or_else(PoisonError::into_inner)
}

fn as_the_disk_spells(folder: LocationRef<'_>) -> Location {
    Disk::local()
        .canonicalize_blocking(folder)
        .unwrap_or_else(|_| folder.to_location())
}

// One of them, until it is dropped.
struct UnderWay(Location);

impl UnderWay {
    // None when another copy of the job's has the name.
    fn claim(copy: Location) -> Option<Self> {
        let claimed = under_way().insert(copy.clone());
        // Made only for a name taken here: dropped, it gives the name up.
        claimed.then(|| Self(copy))
    }
}

impl Drop for UnderWay {
    fn drop(&mut self) {
        under_way().remove(&self.0);
    }
}

// Removes from `folder` the hidden copies `job`'s moves left there: only a
// regular file under one of that job's own names, never another job's, never
// a folder or a link, and never a copy still under way.
fn sweep_move_copies<'a>(job: u64, folder: impl Into<LocationRef<'a>>) {
    let folder = folder.into();
    // One not there has no copy.
    if let Ok(held) = Disk::local().folder_blocking(&folder.to_location()) {
        sweep_held(job, &held, folder);
    }
}

// The same of `folder`, which lies under `root`, through no link that leads
// outside that.
pub fn sweep_move_copies_under(job: u64, root: &Location, folder: &Location) {
    if let Ok(held) = beneath::folder_inside(root, folder) {
        sweep_held(job, &held, folder.view());
    }
}

// The same of `held`, the folder at `folder`.
fn sweep_held(job: u64, held: &DiskFolder, folder: LocationRef<'_>) {
    let spelled = as_the_disk_spells(folder);
    for n in 0..MOVE_COPY_TRIES {
        let copy = move_copy_name(job, n);
        // Held over the removal: no copy takes the name meanwhile.
        let under_way = under_way();
        if under_way.contains(&spelled.join(&copy)) {
            continue;
        }
        if held
            .kind_of(&copy)
            .is_ok_and(|kind| kind == EntryKind::File)
            && let Err(error) = held.remove_file(&copy)
        {
            tracing::warn!(path = %folder.join(&copy), error = %error, "a left copy of a moved file could not be removed");
        }
    }
}

impl JobMoves {
    pub fn of(job: u64) -> Self {
        Self {
            job,
            swept: Default::default(),
        }
    }

    // Moves the file `src` to `dst`, never over what is there.
    pub fn move_file(&self, src: &Location, dst: &Location) -> io::Result<()> {
        self.move_file_using(src, dst, rename_path_exclusive_in_place)
    }

    // Copies the file `src` to `dst`, never over what is there, by way of
    // the hidden copy a move between disks makes. `src` stays.
    pub fn copy_file(&self, src: &Location, dst: &Location) -> io::Result<()> {
        self.copy_file_using(src, dst, rename_path_exclusive_in_place)
    }

    pub(crate) fn move_file_using(
        &self,
        src: &Location,
        dst: &Location,
        rename: impl Fn(&Location, &Location) -> io::Result<()>,
    ) -> io::Result<()> {
        self.sweep(dst);
        match rename(src, dst) {
            Err(error) if error.kind() == io::ErrorKind::CrossesDevices => {}
            moved => return moved,
        }
        self.copy_file_using(src, dst, rename)?;
        // The file is at `dst`, whole: a source that will not go is only
        // left behind.
        if let Err(error) = Disk::local().remove_file_blocking(src)
            && error.cause() != Cause::NotFound
        {
            tracing::warn!(path = %src, error = %error, "a moved file was copied but could not be removed from where it was");
        }
        Ok(())
    }

    // The hidden copies earlier moves left in `dst`'s folder go, once.
    fn sweep(&self, dst: &Location) {
        let folder = parent_of(dst);
        if self.swept.borrow().contains(folder.key()) {
            return;
        }
        self.swept.borrow_mut().insert(folder.to_location());
        sweep_move_copies(self.job, folder);
    }

    fn copy_file_using(
        &self,
        src: &Location,
        dst: &Location,
        rename: impl Fn(&Location, &Location) -> io::Result<()>,
    ) -> io::Result<()> {
        self.sweep(dst);
        // No copy is made for a name that is taken already.
        if Disk::local().stat_entry_blocking(dst).is_ok() {
            return Err(io::Error::from(io::ErrorKind::AlreadyExists));
        }
        let (copy, _under_way) =
            self.hidden_copy(dst, |copy| file_cache::copy_large_file(src, copy).map(drop))?;
        renamed_or_gone(&copy, rename(&copy, dst))
    }

    // Puts a copy of the file `src` at `dst`, over what is there: by way of
    // the hidden copy a move between disks makes, a clone where the disk
    // makes one, renamed over `dst` once it is whole and on the disk: the
    // rename may take the only name of good bytes. What was at `dst`
    // loses that name and is never written into, so another name of it, or
    // what a link there leads to, keeps its bytes. `src` may be `dst`
    // itself: its other names are then of another file. `go_on` is asked as
    // the bytes are copied, and once more before the rename; its error, or
    // any other, leaves `dst` as it was and no copy behind. `let_go` is run
    // right before the rename, for the caller to close what it holds open
    // of `dst`: Windows may refuse to replace a file held open.
    pub fn copy_over(
        &self,
        src: &Location,
        dst: &Location,
        mut go_on: impl FnMut() -> io::Result<()>,
        let_go: impl FnOnce(),
    ) -> io::Result<()> {
        let disk = Disk::local();
        self.sweep(dst);
        let (copy, _under_way) = self.hidden_copy(dst, |copy| {
            let source = disk.open_blocking(src, OpenMode::Read)?;
            match clone_exclusive(&source, copy)? {
                Linked::Made => Ok(()),
                Linked::Unsupported => {
                    file_cache::copy_large_file_with_progress(src, copy, |_| go_on()).map(drop)
                }
            }
        })?;
        let over = || {
            // The bytes of the copy are on the disk.
            sync_copy(&copy)?.noted(&copy);
            go_on()?;
            if let Some(mode) = disk.stat_blocking(src)?.permissions {
                let kept = disk.set_permissions_blocking(&copy, mode);
                apply_metadata_change(&copy, "copied mode", kept)?;
            }
            let_go();
            Ok(disk.rename_blocking(&copy, dst)?)
        };
        renamed_or_gone(&copy, over())
    }

    // A new hidden file of this job's in `dst`'s folder, which `make` makes
    // at the path given it, or leaves nothing there. No sweep takes it while
    // what is returned with it is held.
    fn hidden_copy(
        &self,
        dst: &Location,
        mut make: impl FnMut(&Location) -> io::Result<()>,
    ) -> io::Result<(Location, UnderWay)> {
        let folder = parent_of(dst);
        let spelled = as_the_disk_spells(folder);
        let mut taken = io::Error::from(io::ErrorKind::AlreadyExists);
        for n in 0..MOVE_COPY_TRIES {
            let copy = folder.join(move_copy_name(self.job, n));
            let Some(claimed) = UnderWay::claim(spelled.join(move_copy_name(self.job, n))) else {
                continue;
            };
            // Made new, so it is this move's own; a name something else
            // holds is passed over. The copy that failed removed what it
            // made, so a name still held is held by something else, which
            // Windows answers as denied when it is a folder.
            match make(&copy) {
                Ok(()) => return Ok((copy, claimed)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => taken = error,
                Err(_) if Disk::local().stat_entry_blocking(&copy).is_ok() => {
                    taken = io::Error::from(io::ErrorKind::AlreadyExists);
                }
                Err(error) => return Err(error),
            }
        }
        // Every name was taken, or the folder itself cannot be made (a file
        // holds its name): the last answer, never another try.
        Err(taken)
    }
}

// What a rename of the hidden `copy` came to: one that failed takes the
// copy with it.
fn renamed_or_gone(copy: &Location, renamed: io::Result<()>) -> io::Result<()> {
    renamed.inspect_err(|_| {
        let _ = Disk::local().remove_file_blocking(copy);
    })
}

// The exclusive rename, and what is done on a mount that cannot refuse an
// existing target in the rename itself (`Cause::Unsupported`). Files fall
// back to link/unlink, then a rename over a name reserved with an empty file
// made new, then an exclusively created copy. A check followed by plain
// rename could overwrite a file created between the two. Directories retain
// their inode for the working-directory ownership journal; plain rename
// cannot replace a file or a nonempty directory with a directory.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn rename_down_the_ladder(
    disk: &Disk,
    src: &Location,
    dst: &Location,
    unlinkable: Unlinkable,
) -> io::Result<()> {
    // Whether an answer of the first two rungs passes to the next one. In
    // place, only "the target exists" and "another device" end the move
    // there, and a name that is none at all: network and FUSE mounts answer
    // these calls with many codes where a plain rename still works, and the
    // last rung's rename says what is wrong when nothing works. A move that
    // copies when no name move goes passes on "not supported" alone, and from
    // the link on "too many links" too, so a refusal never turns into a copy
    // on the same device.
    let exclusive_passes = |error: &DiskError| match unlinkable {
        Unlinkable::Renamed => !matches!(
            error.cause(),
            Cause::Exists | Cause::CrossDevice | Cause::Other(io::ErrorKind::InvalidInput)
        ),
        Unlinkable::Copied => error.cause() == Cause::Unsupported,
    };
    match disk.rename_no_replace_blocking(src, dst) {
        Err(error) if exclusive_passes(&error) => {}
        moved => return Ok(moved?),
    }
    // A directory has no hard links: link(2) answers it EPERM.
    match disk.hard_link_blocking(src, dst) {
        Ok(()) => {
            return Ok(disk.remove_file_blocking(src).inspect_err(|_| {
                let _ = disk.remove_file_blocking(dst);
            })?);
        }
        Err(error) => match (error.cause(), unlinkable) {
            (Cause::Exists, _) => return finish_or_refuse(disk, src, dst),
            // Another device: no move of names goes there, and the caller
            // that never copies in place is told so.
            (Cause::CrossDevice, Unlinkable::Renamed) => return Err(error.into()),
            (Cause::CrossDevice | Cause::Unsupported | Cause::TooManyLinks, Unlinkable::Copied) => {
            }
            (
                Cause::NotFound
                | Cause::NoSpace
                | Cause::Quota
                | Cause::Permission
                | Cause::Unsupported
                | Cause::TooManyLinks
                | Cause::Offline
                | Cause::Other(_),
                Unlinkable::Renamed,
            ) => {}
            (
                Cause::NotFound
                | Cause::NoSpace
                | Cause::Quota
                | Cause::Permission
                | Cause::Offline
                | Cause::Other(_),
                Unlinkable::Copied,
            ) => return Err(error.into()),
        },
    }
    let source = disk.stat_entry_blocking(src)?;
    if let Some(settled) = settled_before_copy(disk, src, dst) {
        return settled;
    }
    // A symbolic link is made again at the target, which never replaces:
    // neither a copy nor a rename that cannot refuse.
    if source.is_link() {
        return move_symlink_no_overwrite(disk, src, dst);
    }
    if matches!(unlinkable, Unlinkable::Renamed) {
        // The limit `rename_path_exclusive_in_place` names: the look
        // above, then a rename that cannot refuse.
        return Ok(disk.rename_blocking(src, dst)?);
    }
    if source.is_plain_file() {
        if on_a_share(src, dst) {
            return copy_file_no_overwrite_then_remove_source(disk, src, dst);
        }
        return match rename_over_reservation(disk, src, dst, Disk::rename_blocking) {
            Reservation::Renamed => Ok(()),
            Reservation::Taken => Err(already_exists(dst)),
            Reservation::Refused(_) => copy_file_no_overwrite_then_remove_source(disk, src, dst),
        };
    }
    if !source.is_folder() {
        return Err(MoveRefused::UnsupportedSource.into());
    }
    Ok(disk.rename_blocking(src, dst)?)
}

// The target exists. A file whose target is its own inode is a link and
// unlink cut off between the two: the move finishes by unlinking the
// source. Any other target is refused.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn finish_or_refuse(disk: &Disk, src: &Location, dst: &Location) -> io::Result<()> {
    let source = disk.stat_entry_blocking(src)?;
    let target = disk.stat_entry_blocking(dst)?;
    if !source.is_folder() && source.id.is_some_and(|id| id.file != 0) && source.id == target.id {
        let src_parent = parent_of(src);
        let from = disk.stat_blocking(src_parent)?;
        let to = disk.stat_blocking(parent_of(dst))?;
        if from.id == to.id {
            if src.file_name() == dst.file_name() {
                return Ok(());
            }
            // Case-folding and Unicode-normalizing mounts can resolve two
            // spellings to one entry. Only unlink a proven second link.
            let mut links = 0;
            let mut source_named = false;
            let mut target_named = false;
            for entry in disk.list_blocking(src_parent)? {
                let entry = entry?;
                let found = entry.stat_blocking()?;
                if found.id == source.id {
                    links += 1;
                    let name = entry.name();
                    source_named |= Some(&*name) == src.file_name();
                    target_named |= Some(&*name) == dst.file_name();
                }
            }
            if links == 1 {
                return Ok(());
            }
            if !source_named || !target_named {
                return Err(io::Error::from_raw_os_error(libc::EEXIST));
            }
        }
        return Ok(disk.remove_file_blocking(src)?);
    }
    Err(io::Error::from_raw_os_error(libc::EEXIST))
}

// Whether two names are one entry by name alone. A place on a share is held
// in one spelling already.
pub fn paths_equivalent_for_placement(left: &Location, right: &Location) -> bool {
    match (left.local_path(), right.local_path()) {
        (Some(left), Some(right)) => path_equivalence_key(left) == path_equivalence_key(right),
        _ => left == right,
    }
}

// What asking for a second entry of a file came to, when it did not fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Linked {
    Made,
    // The mount makes none of this kind here, or not between these two
    // places. Nothing was made.
    Unsupported,
}

// A second name of the file `src` at `dst`, which must be free: an entry
// there is `AlreadyExists`, and stays. Never a copy. `src` itself is linked
// when it is a symbolic link, so a caller that wants a file looks first.
pub fn hard_link_exclusive(src: &Location, dst: &Location) -> io::Result<Linked> {
    hard_link_exclusive_on(Disk::local(), src, dst)
}

fn hard_link_exclusive_on(disk: &Disk, src: &Location, dst: &Location) -> io::Result<Linked> {
    linked(disk.hard_link_blocking(src, dst))
}

// A copy-on-write copy of the open file `src` at `dst`, which must be free:
// an entry there is `AlreadyExists`, and stays. Its blocks are shared until
// either file is written, so it takes no room and neither sees the other's
// writes. Never a copy of the bytes: a mount with no such call, and a system
// weaver knows none on, answers `Unsupported`.
pub fn clone_exclusive(src: &DiskFile, dst: &Location) -> io::Result<Linked> {
    linked(src.clone_to(dst))
}

// "Not here" told apart from "failed", for a link or a clone.
fn linked(made: crate::store::Result<()>) -> io::Result<Linked> {
    // `ERROR_INVALID_FUNCTION`: a Windows volume with no hard links.
    const INVALID_FUNCTION: i32 = 1;
    let Err(error) = made else {
        return Ok(Linked::Made);
    };
    match error.cause() {
        Cause::Unsupported | Cause::CrossDevice => Ok(Linked::Unsupported),
        Cause::Other(_) if cfg!(windows) && error.io().raw_os_error() == Some(INVALID_FUNCTION) => {
            Ok(Linked::Unsupported)
        }
        Cause::NotFound
        | Cause::Exists
        | Cause::NoSpace
        | Cause::Quota
        | Cause::Permission
        | Cause::TooManyLinks
        | Cause::Offline
        | Cause::Other(_) => Err(error.into()),
    }
}

// Why a step that moves a file by name did not move it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RefusalCause {
    // This filesystem or kernel has no such call.
    Unsupported,
    // The two names lie on two filesystems.
    OtherFilesystem,
    // EACCES: the folder's modes, or a security policy.
    AccessDenied,
    // EPERM.
    NotPermitted,
    // Any other failure of the step.
    Failed,
}

// A step's refusal: its cause, and the number the system gave with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub cause: RefusalCause,
    pub errno: Option<i32>,
}

impl Refusal {
    pub fn of(error: &DiskError) -> Self {
        let errno = error.io().raw_os_error();
        #[cfg(unix)]
        let not_permitted = errno == Some(libc::EPERM);
        #[cfg(not(unix))]
        let not_permitted = false;
        // The number is read first: what a link answers with EPERM the
        // error calls not offered, and here it is told apart.
        let cause = if crate::store::rename_not_offered(error.io()) {
            RefusalCause::Unsupported
        } else if not_permitted {
            RefusalCause::NotPermitted
        } else if error.io().kind() == io::ErrorKind::PermissionDenied {
            RefusalCause::AccessDenied
        } else {
            match error.cause() {
                Cause::Unsupported => RefusalCause::Unsupported,
                Cause::CrossDevice => RefusalCause::OtherFilesystem,
                Cause::Permission => RefusalCause::AccessDenied,
                Cause::NotFound
                | Cause::Exists
                | Cause::NoSpace
                | Cause::Quota
                | Cause::TooManyLinks
                | Cause::Offline
                | Cause::Other(_) => RefusalCause::Failed,
            }
        };
        Self { cause, errno }
    }
}

// What each step tried answered before a copy was all that was left. None
// for a step that was not tried.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StepsRefused {
    pub exclusive_rename: Option<Refusal>,
    pub reserved_rename: Option<Refusal>,
    pub link: Option<Refusal>,
    pub folder_rename: Option<Refusal>,
}

// The step that placed an entry by name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlacedBy {
    // The rename that refuses an existing target.
    ExclusiveRename,
    // A plain rename over an empty file made new at the target, where the
    // filesystem answered the exclusive rename with `exclusive_rename`.
    ReservedRename { exclusive_rename: Refusal },
    // A hard link, and the source's name removed.
    Link,
    // A folder's plain rename.
    FolderRename,
    // A symbolic link made again at the target.
    SymlinkMade,
    // The target already was the source's own entry, under this name or
    // another.
    SameEntry,
}

// Where a move by name alone left an entry.
#[derive(Debug)]
pub enum Placement {
    // At its destination.
    Placed(PlacedBy),
    // Still at its source, the destination free when this was said: the
    // mount could not place it by name (across devices, or by calls it
    // refuses), and only a copy can. `why` is what each step answered and
    // `error` the last one's own. The caller makes that copy where it may
    // take its time, exclusively created, never over an entry that appears
    // meanwhile.
    Copy { why: StepsRefused, error: io::Error },
}

// A call that takes a source and a destination.
pub type NameCall = fn(&Disk, &Location, &Location) -> crate::store::Result<()>;

// Which step places a file first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FirstStep {
    Link,
    // Where the system refuses an app's link(2).
    ExclusiveRename,
}

// The calls a file is placed by, and which of them goes first. On a share the
// exclusive rename goes first whatever `first` says: the server refuses a
// taken name in that same rename, which a link and an unlink would only
// imitate.
#[derive(Clone, Copy, Debug)]
pub struct NameCalls {
    pub first: FirstStep,
    pub exclusive_rename: NameCall,
    pub rename: NameCall,
    pub link: NameCall,
}

impl NameCalls {
    pub fn system() -> Self {
        Self {
            first: if cfg!(target_os = "android") {
                FirstStep::ExclusiveRename
            } else {
                FirstStep::Link
            },
            exclusive_rename: exclusive_rename_on,
            rename: Disk::rename_blocking,
            link: Disk::hard_link_blocking,
        }
    }
}

// The exclusive rename where it is a step of a placement: on a share, and on
// the systems whose local filesystems may lack links.
fn exclusive_rename_on(disk: &Disk, src: &Location, dst: &Location) -> crate::store::Result<()> {
    if cfg!(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos"
    )) || src.share_key().is_some()
    {
        disk.rename_no_replace_blocking(src, dst)
    } else {
        Err(io::Error::from(io::ErrorKind::Unsupported).into())
    }
}

// Moves a file and never replaces an existing target, copying it when the
// mount cannot move it by name. A caller that must not spend a copy's time
// where it stands uses `place_no_overwrite` and copies elsewhere.
pub fn rename_no_overwrite(src: &Location, dst: &Location) -> io::Result<()> {
    rename_no_overwrite_on(Disk::local(), src, dst)
}

fn rename_no_overwrite_on(disk: &Disk, src: &Location, dst: &Location) -> io::Result<()> {
    match place_on(disk, src, dst, &NameCalls::system())? {
        Placement::Placed(_) => Ok(()),
        Placement::Copy { .. } => copy_file_no_overwrite_then_remove_source(disk, src, dst),
    }
}

// `rename_no_overwrite` up to the copy: only metadata changes, a link and
// an unlink, a rename or a symlink made again.
pub fn place_no_overwrite(src: &Location, dst: &Location) -> io::Result<Placement> {
    place_on(Disk::local(), src, dst, &NameCalls::system())
}

// How the step of a delivery made by name is made.
#[derive(Clone, Copy, Debug)]
pub enum Placing {
    // As the mount takes it.
    ByName,
    // By the calls of a test's mount.
    #[cfg(any(test, feature = "test-support"))]
    By(NameCalls),
    // A test's devices that differ are filesystems no name crosses
    // (`test_devices`).
    #[cfg(any(test, feature = "test-support"))]
    AcrossTestDevices,
}

// The step of a delivery move made by name alone: the metadata change, a
// rename or a link and unlink, never a copy. What only a copy can place is
// said, for the mover to copy.
pub fn place_for_delivery(
    disk: &Disk,
    src: &Location,
    dst: &Location,
    placing: Placing,
) -> crate::store::Result<Placement> {
    let calls = match placing {
        Placing::ByName => NameCalls::system(),
        #[cfg(any(test, feature = "test-support"))]
        Placing::By(calls) => calls,
        #[cfg(any(test, feature = "test-support"))]
        Placing::AcrossTestDevices => {
            if !same_device(src, dst) {
                let error = DiskError::from(io::Error::from(io::ErrorKind::CrossesDevices));
                return Ok(Placement::Copy {
                    why: StepsRefused {
                        link: Some(Refusal::of(&error)),
                        ..StepsRefused::default()
                    },
                    error: error.into(),
                });
            }
            NameCalls::system()
        }
    };
    if !disk.stat_entry_blocking(src)?.is_folder() {
        return Ok(place_on(disk, src, dst, &calls)?);
    }

    match disk.stat_entry_blocking(dst) {
        Ok(_) => return Err(already_exists(dst).into()),
        Err(error) if error.cause() == Cause::NotFound => {}
        Err(error) => return Err(error),
    }
    match (calls.rename)(disk, src, dst) {
        Ok(()) => Ok(Placement::Placed(PlacedBy::FolderRename)),
        Err(error) if error.cause() == Cause::CrossDevice => Ok(Placement::Copy {
            why: StepsRefused {
                folder_rename: Some(Refusal::of(&error)),
                ..StepsRefused::default()
            },
            error: error.into(),
        }),
        Err(error) => Err(error),
    }
}

fn place_on(
    disk: &Disk,
    src: &Location,
    dst: &Location,
    calls: &NameCalls,
) -> io::Result<Placement> {
    if paths_equivalent_for_placement(src, dst) {
        if src != dst {
            rename_equivalent_path(disk, src, dst)?;
        }
        return Ok(Placement::Placed(PlacedBy::SameEntry));
    }

    let source = disk.stat_entry_blocking(src)?;
    if source.is_link() {
        return move_symlink_no_overwrite(disk, src, dst)
            .map(|()| Placement::Placed(PlacedBy::SymlinkMade));
    }

    if source.is_folder() {
        return Err(MoveRefused::FolderNeedsCopy.into());
    }

    if !source.is_plain_file() {
        return Err(MoveRefused::NotAFile(src.clone()).into());
    }

    let first = if src.share_key().is_some() {
        FirstStep::ExclusiveRename
    } else {
        calls.first
    };
    let mut why = StepsRefused::default();
    if first == FirstStep::ExclusiveRename
        && let Some(placed) = place_by_rename(disk, src, dst, calls, &mut why)
    {
        return placed;
    }
    let error = match (calls.link)(disk, src, dst) {
        Ok(()) => {
            disk.remove_file_blocking(src)?;
            return Ok(Placement::Placed(PlacedBy::Link));
        }
        Err(error) if error.cause() == Cause::Exists => return Err(already_exists(dst)),
        Err(error) => error,
    };
    let link = Refusal::of(&error);
    why.link = Some(link);
    if let Some(settled) = place_settled(disk, src, dst) {
        return settled;
    }
    // Two filesystems: no rename goes there either.
    if first == FirstStep::Link
        && link.cause != RefusalCause::OtherFilesystem
        && let Some(placed) = place_by_rename(disk, src, dst, calls, &mut why)
    {
        return placed;
    }
    Ok(Placement::Copy {
        why,
        error: error.into(),
    })
}

fn already_exists(dst: &Location) -> io::Error {
    MoveRefused::Taken(dst.clone()).into()
}

// Whether either end is on a share, where no name is reserved: its server
// refuses a taken name in its own rename.
fn on_a_share(src: &Location, dst: &Location) -> bool {
    src.share_key().is_some() || dst.share_key().is_some()
}

// The file moved by a rename that never replaces: the exclusive one, or on
// a filesystem without it a plain one over a name reserved for it. Placed,
// or refused because the target exists. None when neither answered either
// way, with what each said in `why`, for the other steps to go on.
fn place_by_rename(
    disk: &Disk,
    src: &Location,
    dst: &Location,
    calls: &NameCalls,
    why: &mut StepsRefused,
) -> Option<io::Result<Placement>> {
    let exclusive_rename = match (calls.exclusive_rename)(disk, src, dst) {
        Ok(()) => return Some(Ok(Placement::Placed(PlacedBy::ExclusiveRename))),
        Err(error) if error.cause() == Cause::Exists => return Some(Err(already_exists(dst))),
        Err(error) => Refusal::of(&error),
    };
    why.exclusive_rename = Some(exclusive_rename);
    match exclusive_rename.cause {
        RefusalCause::Unsupported => {}
        RefusalCause::OtherFilesystem
        | RefusalCause::AccessDenied
        | RefusalCause::NotPermitted
        | RefusalCause::Failed => return None,
    }
    if on_a_share(src, dst) {
        return None;
    }
    if let Some(settled) = place_settled(disk, src, dst) {
        return Some(settled);
    }
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    match rename_over_reservation(disk, src, dst, calls.rename) {
        Reservation::Renamed => Some(Ok(Placement::Placed(PlacedBy::ReservedRename {
            exclusive_rename,
        }))),
        Reservation::Taken => Some(Err(already_exists(dst))),
        Reservation::Refused(error) => {
            why.reserved_rename = Some(Refusal::of(&error));
            None
        }
    }
    // Not taken here: the system's own move refuses an existing target.
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    {
        let unsupported = io::Error::from(io::ErrorKind::Unsupported);
        why.reserved_rename = Some(Refusal::of(&unsupported.into()));
        None
    }
}

// What a rename over a reserved name came to.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
enum Reservation {
    Renamed,
    // The name was taken before it could be reserved.
    Taken,
    // The name could not be reserved, or the rename over it failed.
    Refused(DiskError),
}

// Reserves `dst` with an empty file made new, which refuses an existing
// entry, and renames `src` over it. A rename that fails takes the
// reservation with it, while that is still the empty file made here.
//
// A kill between the two leaves the empty file at `dst` and `src` whole, as
// a copy stopped before its first byte does: whoever goes on after an
// interrupted copy goes on after this. Between the two, an entry another
// program puts in the reservation's place is replaced.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn rename_over_reservation(
    disk: &Disk,
    src: &Location,
    dst: &Location,
    rename: NameCall,
) -> Reservation {
    let reserved = match disk.open_blocking(dst, OpenMode::CreateNew) {
        // Closed before the rename: a mount refuses to replace a file its
        // own client holds open.
        Ok(made) => made.stat().ok().and_then(|made| made.id),
        Err(error) if error.cause() == Cause::Exists => return Reservation::Taken,
        Err(error) => return Reservation::Refused(error),
    };
    let Err(error) = rename(disk, src, dst) else {
        return Reservation::Renamed;
    };
    // Whatever else stands there now, the source itself moved by a rename
    // whose answer was lost among it, stays.
    if let (Some(reserved), Ok(found)) = (reserved, disk.stat_entry_blocking(dst))
        && reserved.file != 0
        && found.id == Some(reserved)
        && found.is_plain_file()
        && found.len == 0
    {
        let _ = disk.remove_file_blocking(dst);
    }
    Reservation::Refused(error)
}

// `settled_before_copy` as a placement.
fn place_settled(disk: &Disk, src: &Location, dst: &Location) -> Option<io::Result<Placement>> {
    settled_before_copy(disk, src, dst).map(|settled| match settled {
        Ok(()) => Ok(Placement::Placed(PlacedBy::SameEntry)),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Err(already_exists(dst)),
        Err(error) => Err(error),
    })
}

// Some mounts reject a link or rename before checking whether the target
// exists. A target that is there is settled before any copy: another
// spelling or link of the source, which finishes the move without taking
// its only name, or another entry, which refuses it. None when the target
// is free. The copy itself still creates exclusively against a later
// collision.
fn settled_before_copy(disk: &Disk, src: &Location, dst: &Location) -> Option<io::Result<()>> {
    match disk.stat_entry_blocking(dst) {
        Ok(_) => {}
        Err(error) if error.cause() == Cause::NotFound => return None,
        Err(error) => return Some(Err(error.into())),
    }
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    {
        Some(finish_or_refuse(disk, src, dst))
    }
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    {
        let _ = src;
        Some(Err(io::Error::from(io::ErrorKind::AlreadyExists)))
    }
}

fn copy_file_no_overwrite_then_remove_source(
    disk: &Disk,
    src: &Location,
    dst: &Location,
) -> io::Result<()> {
    let parent = parent_of(dst);
    disk.create_dir_all_blocking(parent)?;
    let made_in = directory_fingerprint(disk, parent)?;
    file_cache::copy_on(disk, src, dst, |_| Ok(()))?;
    if directory_fingerprint(disk, parent)? != made_in {
        return Err(MoveRefused::ParentChanged(dst.clone()).into());
    }
    Ok(disk.remove_file_blocking(src)?)
}

// A symbolic link left where it was, because a share is at one end of its
// move: it is neither followed nor copied there.
#[derive(Debug, thiserror::Error)]
#[error("{at} is a symbolic link, which is not followed or copied on a network share")]
pub struct LinkRefused {
    pub at: Location,
}

impl LinkRefused {
    // The refusal `error` carries, when it is one.
    pub fn of(error: &io::Error) -> Option<&Self> {
        error.get_ref().and_then(|inner| inner.downcast_ref())
    }
}

fn move_symlink_no_overwrite(disk: &Disk, src: &Location, dst: &Location) -> io::Result<()> {
    if src.share_key().is_some() || dst.share_key().is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            LinkRefused { at: src.clone() },
        ));
    }
    if let Some(parent) = dst.above() {
        disk.create_dir_all_blocking(parent)?;
    }
    let target = disk.read_link_blocking(src)?;
    // Only Windows makes a link to a folder another way than one to a file.
    let to = match cfg!(windows) && disk.stat_blocking(src).is_ok_and(|found| found.is_folder()) {
        true => LinkTo::Folder,
        false => LinkTo::File,
    };
    disk.symlink_blocking(&target, dst, to)
        .map_err(|error| match error.cause() {
            Cause::Exists => already_exists(dst),
            Cause::NotFound
            | Cause::NoSpace
            | Cause::Quota
            | Cause::Permission
            | Cause::Unsupported
            | Cause::CrossDevice
            | Cause::TooManyLinks
            | Cause::Offline
            | Cause::Other(_) => error.into(),
        })?;
    Ok(disk.remove_file_blocking(src)?)
}

pub fn prepare_destination_parent(dst: &Location) -> io::Result<DirectoryFingerprint> {
    let disk = Disk::local();
    let parent = parent_of(dst);
    disk.create_dir_all_blocking(parent)?;
    directory_fingerprint(disk, parent)
}

pub fn destination_parent_matches(
    dst: &Location,
    expected: &DirectoryFingerprint,
) -> io::Result<bool> {
    let parent = parent_of(dst);
    directory_fingerprint(Disk::local(), parent).map(|actual| &actual == expected)
}

fn path_equivalence_key(path: &Path) -> String {
    let normalized = lexical_normalize(path);
    let key = normalized.to_string_lossy();
    #[cfg(windows)]
    {
        key.replace('/', "\\").to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        key.into_owned()
    }
}

fn lexical_normalize(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    normalized.push(component.as_os_str());
                }
            }
            Component::Normal(_) | Component::RootDir | Component::Prefix(_) => {
                normalized.push(component.as_os_str());
            }
        }
    }
    normalized
}

#[cfg(windows)]
fn rename_equivalent_path(disk: &Disk, src: &Location, dst: &Location) -> io::Result<()> {
    let parent = parent_of(src);
    let pid = std::process::id();
    for attempt in 0..100u32 {
        let tmp = parent.join(format!(".weaver-rename-{pid}-{attempt}.tmp"));
        if disk.exists_blocking(&tmp)? {
            continue;
        }
        disk.rename_blocking(src, &tmp)?;
        match disk.rename_blocking(&tmp, dst) {
            Ok(()) => return Ok(()),
            Err(error) => {
                let _ = disk.rename_blocking(&tmp, src);
                return Err(error.into());
            }
        }
    }
    Err(MoveRefused::NoTemporaryName.into())
}

#[cfg(not(windows))]
fn rename_equivalent_path(_disk: &Disk, _src: &Location, _dst: &Location) -> io::Result<()> {
    Ok(())
}

// Devices a test gives the directories it makes, so one machine's disk
// reads as several: a path reads as the place of the longest directory it
// lies under. Each test names only its own temporary directories, so tests
// running together never read each other's.
#[cfg(any(test, feature = "test-support"))]
pub mod test_devices {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    use crate::operations::disk::{NameRules, Place};

    static DEVICES: Mutex<Vec<(PathBuf, Place)>> = Mutex::new(Vec::new());

    // `dir` reads as device `device`, off any Docker Desktop share.
    pub fn assign(dir: &Path, device: u64) {
        assign_place(dir, Place::on_device(device));
    }

    // `dir` reads as `place`: a disk behind a Docker Desktop share, say.
    pub fn assign_place(dir: &Path, place: Place) {
        DEVICES.lock().unwrap().push((dir.to_path_buf(), place));
    }

    static NAMES: Mutex<Vec<(PathBuf, NameRules)>> = Mutex::new(Vec::new());

    // Everything under `dir` reads as on a filesystem that takes `rules`.
    pub fn assign_names(dir: &Path, rules: NameRules) {
        NAMES.lock().unwrap().push((dir.to_path_buf(), rules));
    }

    pub(crate) fn names_of(path: &Path) -> Option<NameRules> {
        NAMES
            .lock()
            .unwrap()
            .iter()
            .filter(|(dir, _)| path.starts_with(dir))
            .max_by_key(|(dir, _)| dir.components().count())
            .map(|(_, rules)| *rules)
    }

    // Directories whose device reads are held: each read announces itself
    // on the sender and waits until the hold is dropped.
    type Hold = (
        PathBuf,
        tokio::sync::mpsc::UnboundedSender<PathBuf>,
        std::sync::Arc<(Mutex<bool>, std::sync::Condvar)>,
    );
    static HELD: Mutex<Vec<Hold>> = Mutex::new(Vec::new());

    // Releases the device reads of its directory when dropped.
    pub struct HeldDevice(std::sync::Arc<(Mutex<bool>, std::sync::Condvar)>);

    impl Drop for HeldDevice {
        fn drop(&mut self) {
            *self.0.0.lock().unwrap() = true;
            self.0.1.notify_all();
        }
    }

    // Hold every device read of `dir` until the returned hold is dropped;
    // each read is announced on the receiver as it begins.
    pub fn hold(dir: &Path) -> (HeldDevice, tokio::sync::mpsc::UnboundedReceiver<PathBuf>) {
        let (entered, announced) = tokio::sync::mpsc::unbounded_channel();
        let gate = std::sync::Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        HELD.lock()
            .unwrap()
            .push((dir.to_path_buf(), entered, std::sync::Arc::clone(&gate)));
        (HeldDevice(gate), announced)
    }

    // Directories whose device cannot be read while the returned guard
    // lives, as a mount that fails its reads.
    static REFUSED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    pub struct RefusedDevice(PathBuf);

    impl Drop for RefusedDevice {
        fn drop(&mut self) {
            REFUSED.lock().unwrap().retain(|dir| *dir != self.0);
        }
    }

    pub fn refuse(dir: &Path) -> RefusedDevice {
        REFUSED.lock().unwrap().push(dir.to_path_buf());
        RefusedDevice(dir.to_path_buf())
    }

    pub(crate) fn refused(path: &Path) -> bool {
        REFUSED
            .lock()
            .unwrap()
            .iter()
            .any(|dir| path.starts_with(dir))
    }

    pub(crate) fn of(path: &Path) -> Option<Place> {
        let held = HELD
            .lock()
            .unwrap()
            .iter()
            .find(|(dir, _, _)| path == dir)
            .map(|(_, entered, gate)| (entered.clone(), std::sync::Arc::clone(gate)));
        if let Some((entered, gate)) = held {
            let _ = entered.send(path.to_path_buf());
            let (released, wake) = &*gate;
            drop(wake.wait_while(released.lock().unwrap(), |released| !*released));
        }
        DEVICES
            .lock()
            .unwrap()
            .iter()
            .filter(|(dir, _)| path.starts_with(dir))
            .max_by_key(|(dir, _)| dir.components().count())
            .map(|(_, place)| place.clone())
    }
}

// Whether a file can be renamed between two directories (one mount where
// the mount is read, else one device), read on the spot: for tests only. Everything else asks the disk owner,
// [`crate::operations::StorageCapacity`].
#[cfg(any(test, feature = "test-support"))]
pub use crate::operations::disk::same_device_now as same_device;

/// Whether two locations are one file on disk, a link at the end of either
/// not followed: the same device and file number. Two names of one file, as
/// a hard link makes, are the same file too. An error when either is not
/// there, or cannot be looked at.
pub fn same_file(a: &Location, b: &Location) -> io::Result<bool> {
    let disk = Disk::local();
    let (one, other) = (disk.stat_entry_blocking(a)?, disk.stat_entry_blocking(b)?);
    // Two storages may number their files alike.
    if a == b || a.share_key() != b.share_key() {
        return Ok(a == b);
    }
    let id = |at: &Location, found: Option<FileId>| match found {
        Some(id) => Ok(id),
        None => disk.entry_identity_blocking(at),
    };
    Ok(id(a, one.id)? == id(b, other.id)?)
}

fn directory_fingerprint<'a>(
    disk: &Disk,
    at: impl Into<LocationRef<'a>>,
) -> io::Result<DirectoryFingerprint> {
    let at = at.into();
    let found = disk.stat_blocking(at)?;
    if !found.is_folder() {
        return Err(MoveRefused::ParentNotAFolder(at.to_location()).into());
    }
    // Through a link, as the look was; where a look names no file, the
    // folder is opened for it.
    let id = match found.id {
        Some(id) => Some(id),
        None => match disk.identity_blocking(at) {
            Ok(id) => Some(id),
            Err(error) if error.cause() == Cause::Unsupported => None,
            Err(error) => return Err(error.into()),
        },
    };
    Ok(DirectoryFingerprint { id })
}

// Give a delivered tree to the user Weaver runs as: every entry under
// `path`, and `path` itself, owned by the effective uid and gid, and each
// file granting at least 0o666 and directory 0o777 less the process umask.
// An entry that already has that owner and grants that much is not written
// to. Links are owned over but never followed or given a mode. Unix only;
// elsewhere nothing, and nothing on a share, whose server keeps both.
pub fn normalize_extracted_tree(at: &Location) -> io::Result<()> {
    if at.share_key().is_some() {
        return Ok(());
    }
    let disk = Disk::local();
    match disk.stat_entry_blocking(at) {
        Ok(_) => {}
        Err(error) if error.cause() == Cause::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }

    #[cfg(unix)]
    {
        // SAFETY: neither call has preconditions.
        let owner = unsafe {
            Owner {
                user: libc::geteuid(),
                group: libc::getegid(),
            }
        };
        normalize_entry(disk, at, owner, current_umask())
    }

    #[cfg(not(unix))]
    {
        Ok(())
    }
}

#[cfg(unix)]
fn normalize_entry(disk: &Disk, at: &Location, owner: Owner, umask: u32) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let found = match disk.stat_entry_blocking(at) {
        Ok(found) => found,
        Err(error) if error.cause() == Cause::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };

    if found.owner != Some(owner)
        && let Err(error) = disk.set_owner_blocking(at, owner)
    {
        if error.cause() == Cause::NotFound {
            return Ok(());
        }
        apply_metadata_change(at, "ownership", Err(error))?;
    }

    if found.is_link() {
        return Ok(());
    }

    // Only an entry that withholds access is given a mode, and it keeps
    // the bits it has. Setting a mode on a share that manages access
    // itself (a Synology ACL share) drops the rules the entry inherited
    // from its folder, so an entry that already grants enough is left.
    let wanted = (if found.is_folder() { 0o777 } else { 0o666 }) & !umask;
    if let Some(mut permissions) = found.permissions.clone()
        && permissions.mode() & wanted != wanted
    {
        permissions.set_mode((permissions.mode() & 0o7777) | wanted);
        if let Err(error) = disk.set_permissions_blocking(at, permissions) {
            if error.cause() == Cause::NotFound {
                return Ok(());
            }
            apply_metadata_change(at, "mode", Err(error))?;
        }
    }

    if found.is_folder() {
        let entries = match disk.list_blocking(at) {
            Ok(entries) => entries,
            Err(error) if error.cause() == Cause::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) if error.cause() == Cause::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            normalize_entry(disk, &entry.at(), owner, umask)?;
        }
    }

    Ok(())
}

// Remote and non-POSIX mounts may fix ownership and modes by mount policy.
// Those optional attributes must not turn successfully written data into a
// failed delivery. Other errors still fail, including missing files and I/O.
pub(super) fn apply_metadata_change(
    at: &Location,
    operation: &str,
    result: crate::store::Result<()>,
) -> io::Result<()> {
    match result {
        Err(error) if metadata_is_mount_managed(&error) => {
            tracing::warn!(path = %at, operation, %error, "filesystem retains its own file metadata");
            Ok(())
        }
        result => Ok(result?),
    }
}

fn metadata_is_mount_managed(error: &DiskError) -> bool {
    if matches!(error.cause(), Cause::Unsupported | Cause::Permission) {
        return true;
    }
    let code = error.io().raw_os_error();
    #[cfg(unix)]
    if code.is_some_and(|code| {
        [libc::ENOSYS, libc::ENOTSUP, libc::EOPNOTSUPP, libc::EROFS].contains(&code)
    }) {
        return true;
    }
    #[cfg(windows)]
    if matches!(code, Some(1 | 50)) {
        // ERROR_INVALID_FUNCTION / ERROR_NOT_SUPPORTED.
        return true;
    }
    #[cfg(not(any(unix, windows)))]
    let _ = code;
    false
}

#[cfg(unix)]
fn current_umask() -> u32 {
    static UMASK: OnceLock<u32> = OnceLock::new();
    *UMASK.get_or_init(|| {
        let mask = unsafe { libc::umask(0o022) };
        unsafe {
            libc::umask(mask);
        }
        mask as u32
    })
}

#[cfg(test)]
mod tests {
    // A caller goes by the kind, an operator reads the words, and the
    // cause itself is there to ask for.
    #[test]
    fn a_refused_move_is_carried_whole() {
        let at = || Location::local("/a/b");
        for (refused, kind, words) in [
            (
                MoveRefused::FolderNeedsCopy,
                io::ErrorKind::Unsupported,
                "directory moves require copy fallback for no-overwrite placement",
            ),
            (
                MoveRefused::NotAFile(at()),
                io::ErrorKind::InvalidInput,
                "source is not a regular file: /a/b",
            ),
            (
                MoveRefused::Taken(at()),
                io::ErrorKind::AlreadyExists,
                "destination already exists: /a/b",
            ),
            (
                MoveRefused::ParentChanged(at()),
                io::ErrorKind::Other,
                "destination parent changed during copy: /a/b",
            ),
            (
                MoveRefused::ParentNotAFolder(at()),
                io::ErrorKind::InvalidInput,
                "destination parent is not a directory: /a/b",
            ),
        ] {
            let error = io::Error::from(refused.clone());
            assert_eq!(error.kind(), kind);
            assert_eq!(error.to_string(), words);
            assert_eq!(MoveRefused::of(&error), Some(&refused));
        }
        assert_eq!(MoveRefused::of(&io::Error::other("disk")), None);
    }

    // A copy under way is no copy left behind: another run of the same job's
    // moves that sweeps its folder leaves it, takes a name of its own beside
    // it, and still removes one a dead run left.
    #[test]
    fn a_sweep_leaves_a_copy_under_way() {
        let dir = tempfile::tempdir().unwrap();
        let folder = Location::local(dir.path());
        let file = dir.path().join("file");
        let moved = dir.path().join("moved");
        let left = dir.path().join(move_copy_name(7, 9));
        std::fs::write(&file, b"bytes").unwrap();
        std::fs::write(&moved, b"others").unwrap();
        let there = |n: u32| dir.path().join(move_copy_name(7, n));
        JobMoves::of(7)
            .copy_over(
                &Location::local(&file),
                &Location::local(&file),
                || Ok(()),
                || {
                    assert!(there(0).exists());
                    std::fs::write(&left, b"left").unwrap();
                    sweep_move_copies(7, &folder);
                    assert!(there(0).exists());
                    assert!(!left.exists());
                    // By a run that has swept nothing yet.
                    JobMoves::of(7)
                        .copy_over(
                            &Location::local(&moved),
                            &Location::local(&moved),
                            || Ok(()),
                            || assert!(there(0).exists() && there(1).exists()),
                        )
                        .unwrap();
                    assert!(there(0).exists());
                },
            )
            .unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"bytes");
        assert_eq!(std::fs::read(&moved).unwrap(), b"others");
        // Both names are free again.
        std::fs::write(there(0), b"left").unwrap();
        sweep_move_copies(7, &folder);
        assert!(!there(0).exists() && !there(1).exists());
    }

    // On a share a copy put over a file is flushed first. One whose server
    // gives no flush, or refuses it for a copy made read-only, is placed
    // without one, whole, and no copy is left beside it.
    #[test]
    fn a_copy_put_over_a_file_on_a_share_is_flushed_where_the_server_can() {
        use crate::store::test_shares::TestShare;
        use crate::store::{NamePolicy, ShareError, SharePath};

        let share = TestShare::installed(1 << 20);
        let dir = tempfile::tempdir().unwrap();
        let body = b"the new bytes";
        for (name, flushes, read_only) in [
            ("flushed.mkv", true, false),
            ("unflushed.mkv", false, false),
            ("shut.mkv", true, true),
        ] {
            let src = dir.path().join(name);
            std::fs::write(&src, body).unwrap();
            let mut permissions = std::fs::metadata(&src).unwrap().permissions();
            permissions.set_readonly(read_only);
            std::fs::set_permissions(&src, permissions).unwrap();
            let dst = share.root().join(name);
            Disk::local().write_blocking(&dst, b"old").unwrap();
            if !flushes {
                share.memory().fail_next_flush(ShareError::FlushUnsupported);
            }

            JobMoves::of(7)
                .copy_over(&Location::local(&src), &dst, || Ok(()), || {})
                .unwrap_or_else(|error| panic!("{name}: {error}"));

            let on_the_disk = if flushes && !read_only {
                body.len() as u64
            } else {
                0
            };
            let placed = SharePath::parse(name, NamePolicy::Refuse).unwrap();
            assert_eq!(
                share.memory().durable_bytes(&placed),
                Some(on_the_disk),
                "{name}"
            );
        }
        let held = share.everything();
        assert_eq!(
            held.keys().collect::<Vec<_>>(),
            ["flushed.mkv", "shut.mkv", "unflushed.mkv"]
        );
        assert!(held.values().all(|bytes| bytes.as_deref() == Some(body)));
    }

    #[test]
    fn two_directories_on_one_device_are_one_device_even_before_they_exist() {
        let root = tempfile::tempdir().expect("temp dir");
        let made = root.path().join("made");
        std::fs::create_dir(&made).expect("dir");
        assert!(super::same_device(
            &Location::local(&made),
            &Location::local(root.path().join("not/yet/made"))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn directories_on_two_devices_are_told_apart() {
        let root = tempfile::tempdir().expect("temp dir");
        let ours = std::fs::metadata(root.path()).expect("meta");
        // `/dev` is its own filesystem wherever the tests run; when it is not,
        // there is nothing to tell apart and the case says nothing.
        use std::os::unix::fs::MetadataExt;
        let dev = std::fs::metadata("/dev").expect("meta");
        if dev.dev() != ours.dev() {
            assert!(!super::same_device(
                &Location::local(root.path()),
                &Location::local(std::path::Path::new("/dev"))
            ));
        }
    }

    use super::*;
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    use crate::store::{
        OpenMode,
        recording::{self, Op, Script},
    };

    // How a mount answers the exclusive rename: with an error, or as the
    // filesystem that holds the test does.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    type ExclusiveRename = fn() -> Option<i32>;

    // A move on a mount that answers the exclusive rename as `exclusive`
    // says and a link as `link` does, and what the disk was asked.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn moved_on_a_mount(
        src: &Path,
        dst: &Path,
        exclusive: ExclusiveRename,
        unlinkable: Unlinkable,
        link: impl Fn() -> io::Result<()> + Send + Sync + 'static,
    ) -> (io::Result<()>, Vec<Op>) {
        let (disk, record) = recording::disk(Script {
            exclusive_errno: exclusive(),
            link: Some(Box::new(link)),
            ..Script::default()
        });
        let moved = rename_exclusive_on(
            &disk,
            &Location::local(src),
            &Location::local(dst),
            unlinkable,
        );
        (moved, record.ops())
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn rename_exclusive_with_link(
        src: &Path,
        dst: &Path,
        exclusive: ExclusiveRename,
        unlinkable: Unlinkable,
        link: impl Fn() -> io::Result<()> + Send + Sync + 'static,
    ) -> io::Result<()> {
        moved_on_a_mount(src, dst, exclusive, unlinkable, link).0
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn named(name: &str) -> String {
        name.to_owned()
    }

    // Each rung is asked once and in order, and the copy that ends the move
    // is made new before the source goes.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_refused_exclusive_rename_asks_for_a_link_a_reserved_name_and_then_a_copy() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = (dir.path().join("a.bin"), dir.path().join("b.bin"));
        std::fs::write(&src, b"payload").unwrap();
        let mount = |rename_errno| {
            recording::disk(Script {
                exclusive_errno: Some(libc::EINVAL),
                rename_errno,
                link: Some(Box::new(|| Err(io::Error::from_raw_os_error(libc::EPERM)))),
                ..Script::default()
            })
        };
        let moved = |disk: &Disk, src: &Path, dst: &Path| {
            rename_exclusive_on(
                disk,
                &Location::local(src),
                &Location::local(dst),
                Unlinkable::Copied,
            )
        };

        // The name reserved, and the file renamed over it.
        let (disk, record) = mount(None);
        moved(&disk, &src, &dst).unwrap();
        assert_eq!(
            record.ops(),
            [
                Op::RenameNoReplace(named("a.bin"), named("b.bin")),
                Op::HardLink(named("a.bin"), named("b.bin")),
                Op::Open(named("b.bin"), OpenMode::CreateNew),
                Op::Rename(named("a.bin"), named("b.bin")),
            ]
        );
        std::fs::rename(&dst, &src).unwrap();

        // That rename refused too: the reservation goes, and a copy ends it.
        let (disk, record) = mount(Some(libc::EIO));
        moved(&disk, &src, &dst).unwrap();
        let folder = dir.path().file_name().unwrap().to_str().unwrap();
        assert_eq!(
            record.ops(),
            [
                Op::RenameNoReplace(named("a.bin"), named("b.bin")),
                Op::HardLink(named("a.bin"), named("b.bin")),
                Op::Open(named("b.bin"), OpenMode::CreateNew),
                Op::Rename(named("a.bin"), named("b.bin")),
                Op::Remove(named("b.bin")),
                Op::CreateFolders(named(folder)),
                Op::Open(named("a.bin"), OpenMode::Read),
                Op::CreateFolders(named(folder)),
                Op::Open(named("b.bin"), OpenMode::CreateNew),
                Op::Write { offset: 0, len: 7 },
                Op::Remove(named("a.bin")),
            ]
        );
        assert_eq!(std::fs::read(&dst).unwrap(), b"payload");
        assert!(!src.exists());
    }

    // A placement links first. A link refused with the target free leaves
    // the file to a copy, which is never made over a file.
    #[cfg(all(unix, not(target_os = "android")))]
    #[test]
    fn a_placement_links_and_then_copies_never_over_a_file() {
        let across = || Script {
            link: Some(Box::new(|| {
                Err(io::Error::from(io::ErrorKind::CrossesDevices))
            })),
            ..Script::default()
        };
        let dir = tempfile::tempdir().unwrap();
        let (src, dst) = (dir.path().join("a.bin"), dir.path().join("b.bin"));
        std::fs::write(&src, b"payload").unwrap();

        let (disk, record) = recording::disk(Script::default());
        rename_no_overwrite_on(&disk, &Location::local(&src), &Location::local(&dst)).unwrap();
        assert_eq!(
            record.ops(),
            [
                Op::HardLink(named("a.bin"), named("b.bin")),
                Op::Remove(named("a.bin")),
            ]
        );

        let (disk, record) = recording::disk(across());
        let copied = dir.path().join("c.bin");
        rename_no_overwrite_on(&disk, &Location::local(&dst), &Location::local(&copied)).unwrap();
        let ops = record.ops();
        assert_eq!(ops[0], Op::HardLink(named("b.bin"), named("c.bin")));
        assert!(ops.contains(&Op::Open(named("c.bin"), OpenMode::CreateNew)));
        assert_eq!(ops.last(), Some(&Op::Remove(named("b.bin"))));
        assert_eq!(std::fs::read(&copied).unwrap(), b"payload");

        // A taken name is refused before any copy, and both files stay.
        std::fs::write(&src, b"second").unwrap();
        let (disk, record) = recording::disk(across());
        let error =
            rename_no_overwrite_on(&disk, &Location::local(&src), &Location::local(&copied))
                .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(record.ops(), [Op::HardLink(named("a.bin"), named("c.bin"))]);
        assert_eq!(std::fs::read(&src).unwrap(), b"second");
        assert_eq!(std::fs::read(&copied).unwrap(), b"payload");
    }

    // The same with the links of the filesystem that holds the test.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn rename_exclusive_with(src: &Path, dst: &Path, exclusive: ExclusiveRename) -> io::Result<()> {
        let (disk, _) = recording::disk(Script {
            exclusive_errno: exclusive(),
            ..Script::default()
        });
        rename_exclusive_on(
            &disk,
            &Location::local(src),
            &Location::local(dst),
            Unlinkable::Copied,
        )
    }

    // A placement by the calls `calls` names, on this machine's disk.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn place_no_overwrite_with(src: &Path, dst: &Path, calls: &NameCalls) -> io::Result<Placement> {
        place_on(
            Disk::local(),
            &Location::local(src),
            &Location::local(dst),
            calls,
        )
    }

    // A clone and a hard link never replace what is there, and a clone's
    // bytes are its own: written to, its source stays as it was.
    // Two paths are one file by what the disk holds, not by their text: a
    // hard link is the same one, a copy and a link to it are not.
    #[test]
    fn a_file_is_the_same_by_what_is_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let [file, linked, copied] = ["a", "b", "c"].map(|name| dir.path().join(name));
        let same_file =
            |a: &Path, b: &Path| super::same_file(&Location::local(a), &Location::local(b));
        std::fs::write(&file, b"bytes").unwrap();
        std::fs::hard_link(&file, &linked).unwrap();
        std::fs::copy(&file, &copied).unwrap();
        assert!(same_file(&file, &file).unwrap());
        assert!(same_file(&file, &linked).unwrap());
        assert!(!same_file(&file, &copied).unwrap());
        #[cfg(unix)]
        {
            let link = dir.path().join("link");
            std::os::unix::fs::symlink(&file, &link).unwrap();
            assert!(!same_file(&file, &link).unwrap());
        }
        assert!(same_file(&file, &dir.path().join("none")).is_err());
    }

    #[test]
    fn a_link_takes_a_free_name_alone_and_a_clone_is_its_own_file() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src");
        std::fs::write(&src, b"bytes").unwrap();
        let taken = temp.path().join("taken");
        std::fs::write(&taken, b"theirs").unwrap();
        let open = Disk::local()
            .open_blocking(&Location::local(&src), OpenMode::Read)
            .unwrap();
        let clone_exclusive =
            |src: &DiskFile, dst: &Path| clone_exclusive(src, &Location::local(dst));
        let hard_link_exclusive = |src: &Path, dst: &Path| {
            hard_link_exclusive(&Location::local(src), &Location::local(dst))
        };

        let cloned = temp.path().join("cloned");
        match clone_exclusive(&open, &cloned).unwrap() {
            Linked::Made => {
                assert_eq!(std::fs::read(&cloned).unwrap(), b"bytes");
                std::fs::write(&cloned, b"other").unwrap();
                assert_eq!(std::fs::read(&src).unwrap(), b"bytes");
                assert_eq!(
                    clone_exclusive(&open, &taken).unwrap_err().kind(),
                    io::ErrorKind::AlreadyExists
                );
            }
            Linked::Unsupported => assert!(!cloned.exists()),
        }

        let named = temp.path().join("named");
        assert_eq!(hard_link_exclusive(&src, &named).unwrap(), Linked::Made);
        assert_eq!(std::fs::read(&named).unwrap(), b"bytes");
        assert!(src.exists());
        assert_eq!(
            hard_link_exclusive(&src, &taken).unwrap_err().kind(),
            io::ErrorKind::AlreadyExists
        );
        assert_eq!(std::fs::read(&taken).unwrap(), b"theirs");
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_link_the_mount_cannot_make_is_told_from_one_that_failed() {
        let of = |code| {
            let (disk, _) = recording::disk(Script {
                link: Some(Box::new(move || Err(io::Error::from_raw_os_error(code)))),
                ..Script::default()
            });
            hard_link_exclusive_on(&disk, &Location::local("a"), &Location::local("b"))
        };
        for code in [libc::EXDEV, libc::EPERM, libc::EOPNOTSUPP, libc::EINVAL] {
            assert_eq!(of(code).unwrap(), Linked::Unsupported);
        }
        for code in [libc::ENOSPC, libc::EIO, libc::EEXIST, libc::ENOENT] {
            assert_eq!(of(code).unwrap_err().raw_os_error(), Some(code));
        }
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_mount_without_exclusive_rename_or_links_moves_without_overwriting_or_copying() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("source.bin");
        let dst = dir.path().join("destination.bin");
        std::fs::write(&src, b"source").unwrap();
        let inode = std::fs::metadata(&src).unwrap().ino();
        let no_links = || Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP));
        rename_exclusive_with_link(
            &src,
            &dst,
            refuse::<{ libc::EINVAL }>,
            Unlinkable::Copied,
            no_links,
        )
        .unwrap();
        assert_eq!(std::fs::metadata(&dst).unwrap().ino(), inode);
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
        assert!(!src.exists());

        std::fs::write(&src, b"second").unwrap();
        let error = rename_exclusive_with_link(
            &src,
            &dst,
            refuse::<{ libc::EINVAL }>,
            Unlinkable::Copied,
            no_links,
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&src).unwrap(), b"second");
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
    }

    // A link refused the way `refuses` says, on a mount that refuses the
    // exclusive rename too, by the move that never copies.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn in_place_without_links(src: &Path, dst: &Path, refuses: i32) -> io::Result<()> {
        rename_exclusive_with_link(
            src,
            dst,
            refuse::<{ libc::EINVAL }>,
            Unlinkable::Renamed,
            move || Err(io::Error::from_raw_os_error(refuses)),
        )
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_mount_without_exclusive_rename_or_links_renames_and_never_copies() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("source.bin");
        let dst = dir.path().join("destination.bin");
        std::fs::write(&src, b"source").unwrap();
        let inode = std::fs::metadata(&src).unwrap().ino();
        in_place_without_links(&src, &dst, libc::EOPNOTSUPP).unwrap();
        // The very file under its new name: a copy would be another.
        assert_eq!(std::fs::metadata(&dst).unwrap().ino(), inode);
        assert!(!src.exists());

        // A name that is taken when it is looked at is still refused.
        std::fs::write(&src, b"second").unwrap();
        let error = in_place_without_links(&src, &dst, libc::EOPNOTSUPP).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&src).unwrap(), b"second");
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
    }

    // A symbolic link that no exclusive rename and no link took is made
    // again at the target, by a call that never replaces: it is not
    // renamed after a look.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_symlink_moved_in_place_without_links_is_made_again_not_renamed() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("source.link");
        let dst = dir.path().join("destination.link");
        std::os::unix::fs::symlink("pointed/at", &src).unwrap();
        let inode = std::fs::symlink_metadata(&src).unwrap().ino();
        in_place_without_links(&src, &dst, libc::EPERM).unwrap();
        let made = std::fs::symlink_metadata(&dst).unwrap();
        assert!(made.file_type().is_symlink());
        assert_eq!(std::fs::read_link(&dst).unwrap(), Path::new("pointed/at"));
        // Made while the source was still there: a rename would have kept
        // the source's own entry.
        assert_ne!(made.ino(), inode);
        assert!(std::fs::symlink_metadata(&src).is_err());
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_link_across_devices_is_told_and_nothing_is_copied_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("source.bin");
        let dst = dir.path().join("destination.bin");
        std::fs::write(&src, b"source").unwrap();
        let error = in_place_without_links(&src, &dst, libc::EXDEV).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::CrossesDevices);
        assert_eq!(std::fs::read(&src).unwrap(), b"source");
        assert!(!dst.exists());
    }

    // A move in place whose exclusive rename answers `exclusive` and whose
    // link answers `link`: the file is the very one, under its new name, so
    // the plain rename moved it and nothing copied it. The link was asked
    // once.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn renamed_in_place_after(exclusive: ExclusiveRename, link: i32) {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("source.bin");
        let dst = dir.path().join("destination.bin");
        std::fs::write(&src, b"source").unwrap();
        let inode = std::fs::metadata(&src).unwrap().ino();
        let (moved, ops) =
            moved_on_a_mount(&src, &dst, exclusive, Unlinkable::Renamed, move || {
                Err(io::Error::from_raw_os_error(link))
            });
        moved.unwrap();
        let (from, to) = ("source.bin".to_owned(), "destination.bin".to_owned());
        assert_eq!(
            ops,
            [
                Op::RenameNoReplace(from.clone(), to.clone()),
                Op::HardLink(from.clone(), to.clone()),
                Op::Rename(from, to),
            ]
        );
        assert_eq!(std::fs::metadata(&dst).unwrap().ino(), inode);
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
        assert!(!src.exists());
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn only_android_takes_an_eacces_link_as_refused() {
        let passes = |code: i32, android: bool| {
            let error = crate::store::link_refusal(io::Error::from_raw_os_error(code), android);
            matches!(error.cause(), Cause::Unsupported | Cause::CrossDevice)
        };
        assert!(passes(libc::EACCES, true));
        assert!(!passes(libc::EACCES, false));
        for code in [libc::EPERM, libc::EXDEV, libc::EOPNOTSUPP] {
            assert!(passes(code, true));
            assert!(passes(code, false));
        }
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_link_answered_eacces_in_place_still_moves_the_file_by_rename() {
        renamed_in_place_after(refuse::<{ libc::EINVAL }>, libc::EACCES);
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn an_exclusive_rename_answered_eperm_in_place_still_moves_the_file_by_rename() {
        renamed_in_place_after(refuse::<{ libc::EPERM }>, libc::EOPNOTSUPP);
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_link_answered_emlink_in_place_still_moves_the_file_by_rename() {
        renamed_in_place_after(refuse::<{ libc::EINVAL }>, libc::EMLINK);
    }

    // A file with as many names as its filesystem gives one takes no other,
    // so a move that copies where it cannot link copies it.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_link_answered_emlink_is_copied_where_a_move_may_copy() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("source.bin");
        let dst = dir.path().join("destination.bin");
        std::fs::write(&src, b"source").unwrap();
        rename_exclusive_with_link(
            &src,
            &dst,
            refuse::<{ libc::EINVAL }>,
            Unlinkable::Copied,
            || Err(io::Error::from_raw_os_error(libc::EMLINK)),
        )
        .unwrap();
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
        assert!(!src.exists());
    }

    // In place, the exclusive rename's "another device" and "the target
    // exists" still end the move there, the target untouched.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn in_place_only_another_device_or_a_taken_target_end_the_exclusive_rename() {
        for (errno, kind) in [
            (libc::EXDEV, io::ErrorKind::CrossesDevices),
            (libc::EEXIST, io::ErrorKind::AlreadyExists),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let src = dir.path().join("source.bin");
            let dst = dir.path().join("destination.bin");
            std::fs::write(&src, b"source").unwrap();
            let exclusive: ExclusiveRename = match errno {
                libc::EXDEV => refuse::<{ libc::EXDEV }>,
                _ => refuse::<{ libc::EEXIST }>,
            };
            let error =
                rename_exclusive_with_link(&src, &dst, exclusive, Unlinkable::Renamed, move || {
                    panic!("no link is asked after {errno}")
                })
                .unwrap_err();
            assert_eq!(error.kind(), kind);
            assert_eq!(std::fs::read(&src).unwrap(), b"source");
            assert!(!dst.exists());
        }
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_mount_without_links_recognizes_an_alias_before_copying() {
        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("parent");
        std::fs::create_dir(&parent).unwrap();
        let src = dir.path().join("source.bin");
        let dst = parent.join("../source.bin");
        std::fs::write(&src, b"source").unwrap();
        let no_links = || Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP));
        rename_exclusive_with_link(
            &src,
            &dst,
            refuse::<{ libc::EINVAL }>,
            Unlinkable::Copied,
            no_links,
        )
        .unwrap();
        assert_eq!(std::fs::read(&src).unwrap(), b"source");
    }

    #[test]
    fn a_copy_that_cannot_open_its_source_never_cleans_an_existing_destination() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("missing.bin");
        let dst = dir.path().join("destination.bin");
        std::fs::write(&dst, b"another owner").unwrap();
        assert!(
            copy_file_no_overwrite_then_remove_source(
                Disk::local(),
                &Location::local(&src),
                &Location::local(&dst)
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&dst).unwrap(), b"another owner");
    }

    // Every entry of `dir`, by name, in order.
    fn entries(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort_unstable();
        names
    }

    // A rename that will not cross from one folder to another, as one
    // across devices will not.
    fn across(src: &Location, dst: &Location) -> io::Result<()> {
        if src.parent() == dst.parent() {
            rename_path_exclusive(src, dst)
        } else {
            Err(io::Error::from(io::ErrorKind::CrossesDevices))
        }
    }

    #[test]
    fn a_file_moved_across_devices_arrives_whole_and_leaves_no_copy() {
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("from"), dir.path().join("to"));
        std::fs::create_dir(&from).unwrap();
        std::fs::create_dir(&to).unwrap();
        std::fs::write(from.join("a.bin"), b"moved").unwrap();
        JobMoves::of(7)
            .move_file_using(
                &Location::local(from.join("a.bin")),
                &Location::local(to.join("a.bin")),
                across,
            )
            .unwrap();
        assert_eq!(std::fs::read(to.join("a.bin")).unwrap(), b"moved");
        assert_eq!(entries(&to), ["a.bin"]);
        assert!(entries(&from).is_empty());
    }

    // The name is taken while the copy is made: the file there stays as it
    // was, the source stays, and the hidden copy is gone.
    #[test]
    fn a_move_across_devices_never_replaces_and_leaves_no_copy_when_it_fails() {
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("from"), dir.path().join("to"));
        std::fs::create_dir(&from).unwrap();
        std::fs::create_dir(&to).unwrap();
        let (src, dst) = (from.join("a.bin"), to.join("a.bin"));
        std::fs::write(&src, b"moved").unwrap();
        let meets = |src: &Location, dst: &Location| {
            if src.parent() == dst.parent() {
                std::fs::write(dst, b"another's").unwrap();
            }
            across(src, dst)
        };
        let error = JobMoves::of(7)
            .move_file_using(&Location::local(&src), &Location::local(&dst), meets)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&dst).unwrap(), b"another's");
        assert_eq!(entries(&to), ["a.bin"]);
        assert_eq!(std::fs::read(&src).unwrap(), b"moved");

        // A name taken before the move makes no copy at all.
        let error = JobMoves::of(7)
            .move_file_using(&Location::local(&src), &Location::local(&dst), across)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(entries(&to), ["a.bin"]);

        // Any other failure of the last move removes the copy too.
        std::fs::remove_file(&dst).unwrap();
        let refused = |src: &Location, dst: &Location| {
            if src.parent() == dst.parent() {
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            } else {
                across(src, dst)
            }
        };
        let error = JobMoves::of(7)
            .move_file_using(&Location::local(&src), &Location::local(&dst), refused)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert!(entries(&to).is_empty());
        assert_eq!(std::fs::read(&src).unwrap(), b"moved");
    }

    // A move across devices tries a bounded number of hidden names and then
    // answers. Where a file holds the name of the target's folder no copy
    // can ever be made: the move ends with that error, and the source stays.
    #[test]
    fn a_move_across_devices_gives_up_when_no_copy_can_be_made() {
        let dir = tempfile::tempdir().unwrap();
        let from = dir.path().join("from");
        std::fs::create_dir(&from).unwrap();
        let src = from.join("a.bin");
        std::fs::write(&src, b"moved").unwrap();
        std::fs::write(dir.path().join("to"), b"a file, not a folder").unwrap();
        let error = JobMoves::of(7)
            .move_file_using(
                &Location::local(&src),
                &Location::local(dir.path().join("to/a.bin")),
                across,
            )
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&src).unwrap(), b"moved");
        assert_eq!(
            std::fs::read(dir.path().join("to")).unwrap(),
            b"a file, not a folder"
        );

        // Every hidden name held by something that is not the job's to
        // sweep: the move ends, and each of them stays.
        let to = dir.path().join("full");
        std::fs::create_dir(&to).unwrap();
        for n in 0..MOVE_COPY_TRIES {
            std::fs::create_dir(to.join(move_copy_name(7, n))).unwrap();
        }
        let error = JobMoves::of(7)
            .move_file_using(
                &Location::local(&src),
                &Location::local(to.join("a.bin")),
                across,
            )
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(entries(&to).len(), MOVE_COPY_TRIES as usize);
        assert_eq!(std::fs::read(&src).unwrap(), b"moved");
    }

    // A copy a dead run left is the job's own, by its exact name: the job's
    // next move into the folder removes it, and nothing else. Another job's
    // copy, a name that only starts like one, and a folder under the job's
    // name all stay.
    #[test]
    fn a_jobs_left_copies_are_swept_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("from"), dir.path().join("to"));
        std::fs::create_dir(&from).unwrap();
        std::fs::create_dir(&to).unwrap();
        std::fs::write(from.join("a.bin"), b"moved").unwrap();
        std::fs::write(to.join(move_copy_name(7, 0)), b"left").unwrap();
        std::fs::write(to.join(move_copy_name(7, 3)), b"left").unwrap();
        std::fs::write(to.join(move_copy_name(70, 0)), b"another job's").unwrap();
        std::fs::write(to.join(".wvr-7-0.txt"), b"not a copy").unwrap();
        std::fs::write(to.join(".wvr-7-10"), b"past the names").unwrap();
        std::fs::create_dir(to.join(move_copy_name(7, 1))).unwrap();
        JobMoves::of(7)
            .move_file_using(
                &Location::local(from.join("a.bin")),
                &Location::local(to.join("a.bin")),
                across,
            )
            .unwrap();
        assert_eq!(
            entries(&to),
            [
                ".wvr-7-0.txt",
                ".wvr-7-1",
                ".wvr-7-10",
                ".wvr-70-0",
                "a.bin"
            ]
        );
        assert_eq!(std::fs::read(to.join("a.bin")).unwrap(), b"moved");
    }

    #[test]
    fn metadata_fallback_accepts_mount_policy_but_not_data_errors() {
        let path = &Location::local("payload.bin");
        for kind in [io::ErrorKind::Unsupported, io::ErrorKind::PermissionDenied] {
            apply_metadata_change(path, "mode", Err(io::Error::from(kind).into())).unwrap();
        }
        for kind in [
            io::ErrorKind::NotFound,
            io::ErrorKind::StorageFull,
            io::ErrorKind::InvalidData,
        ] {
            let error =
                apply_metadata_change(path, "mode", Err(io::Error::from(kind).into())).unwrap_err();
            assert_eq!(error.kind(), kind);
        }
    }

    #[cfg(unix)]
    #[test]
    fn unix_mount_metadata_refusals_do_not_turn_delivery_into_failure() {
        for errno in [
            libc::EPERM,
            libc::EACCES,
            libc::EOPNOTSUPP,
            libc::ENOSYS,
            libc::EROFS,
        ] {
            apply_metadata_change(
                &Location::local("payload.bin"),
                "ownership",
                Err(io::Error::from_raw_os_error(errno).into()),
            )
            .unwrap();
        }
        let error = apply_metadata_change(
            &Location::local("payload.bin"),
            "ownership",
            Err(io::Error::from_raw_os_error(libc::EIO).into()),
        )
        .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
    }

    #[test]
    fn path_equivalence_matches_platform_case_rules() {
        let left = Path::new("A/B.RAR");
        let right = Path::new("a\\b.rar");

        #[cfg(windows)]
        assert!(paths_equivalent_for_placement(
            &Location::local(left),
            &Location::local(right)
        ));
        #[cfg(not(windows))]
        assert!(!paths_equivalent_for_placement(
            &Location::local(left),
            &Location::local(right)
        ));
    }

    #[test]
    fn rename_no_overwrite_rejects_existing_destination() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src.bin");
        let dst = temp.path().join("dst.bin");
        std::fs::write(&src, b"source").unwrap();
        std::fs::write(&dst, b"dest").unwrap();

        let error =
            rename_no_overwrite(&Location::local(&src), &Location::local(&dst)).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&src).unwrap(), b"source");
        assert_eq!(std::fs::read(&dst).unwrap(), b"dest");
    }

    #[test]
    fn rename_no_overwrite_moves_regular_file() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src.bin");
        let dst = temp.path().join("dst.bin");
        std::fs::write(&src, b"source").unwrap();

        rename_no_overwrite(&Location::local(&src), &Location::local(&dst)).unwrap();

        assert!(!src.exists());
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
    }

    #[cfg(unix)]
    #[test]
    fn rename_no_overwrite_moves_symlink_without_following_target() {
        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("target.bin");
        let src = temp.path().join("link-src");
        let dst = temp.path().join("link-dst");
        std::fs::write(&target, b"target").unwrap();
        std::os::unix::fs::symlink(&target, &src).unwrap();

        rename_no_overwrite(&Location::local(&src), &Location::local(&dst)).unwrap();

        assert!(!src.exists());
        assert!(
            std::fs::symlink_metadata(&dst)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(std::fs::read_link(&dst).unwrap(), target);
    }

    #[cfg(unix)]
    #[test]
    fn rename_no_overwrite_rejects_existing_symlink_destination() {
        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("target.bin");
        let src = temp.path().join("link-src");
        let dst = temp.path().join("link-dst");
        std::fs::write(&target, b"target").unwrap();
        std::os::unix::fs::symlink(&target, &src).unwrap();
        std::fs::write(&dst, b"existing").unwrap();

        let error =
            rename_no_overwrite(&Location::local(&src), &Location::local(&dst)).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert!(
            std::fs::symlink_metadata(&src)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(std::fs::read(&dst).unwrap(), b"existing");
    }

    // The exclusive call as a mount that refuses it answers.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn refuse<const ERRNO: i32>() -> Option<i32> {
        Some(ERRNO)
    }

    // A step as a mount that refuses it answers.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn step_refused<const ERRNO: i32>(
        _: &Disk,
        _: &Location,
        _: &Location,
    ) -> crate::store::Result<()> {
        Err(io::Error::from_raw_os_error(ERRNO).into())
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn refusal(cause: RefusalCause, errno: i32) -> Refusal {
        Refusal {
            cause,
            errno: Some(errno),
        }
    }

    // An app's shared storage: no exclusive rename, and link(2) denied.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn shared_storage(first: FirstStep) -> NameCalls {
        NameCalls {
            first,
            exclusive_rename: step_refused::<{ libc::EINVAL }>,
            link: step_refused::<{ libc::EACCES }>,
            ..NameCalls::system()
        }
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_mount_without_exclusive_rename_or_links_places_a_file_by_a_reserved_rename() {
        use std::os::unix::fs::MetadataExt;
        for first in [FirstStep::ExclusiveRename, FirstStep::Link] {
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = (dir.path().join("a.mkv"), dir.path().join("b.mkv"));
            std::fs::write(&src, b"payload").unwrap();
            let inode = std::fs::metadata(&src).unwrap().ino();
            let calls = shared_storage(first);

            let placed = place_no_overwrite_with(&src, &dst, &calls).unwrap();
            assert!(
                matches!(
                    placed,
                    Placement::Placed(PlacedBy::ReservedRename { exclusive_rename })
                        if exclusive_rename
                            == refusal(RefusalCause::Unsupported, libc::EINVAL)
                ),
                "{first:?}: {placed:?}"
            );
            assert!(!src.exists());
            assert_eq!(std::fs::metadata(&dst).unwrap().ino(), inode);

            // An entry at the target is refused, an empty file too, and
            // both stay as they were.
            for theirs in [b"theirs".as_slice(), b""] {
                std::fs::write(&src, b"second").unwrap();
                std::fs::write(&dst, theirs).unwrap();
                let error = place_no_overwrite_with(&src, &dst, &calls).unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
                assert_eq!(std::fs::read(&src).unwrap(), b"second");
                assert_eq!(std::fs::read(&dst).unwrap(), theirs);
            }
        }
    }

    // Only "not supported" is answered by a reservation: any other refusal
    // of the exclusive rename goes on to the steps after it.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_name_is_reserved_only_where_the_exclusive_rename_is_unsupported() {
        let answers: [(NameCall, i32, RefusalCause); 8] = [
            (
                step_refused::<{ libc::EINVAL }>,
                libc::EINVAL,
                RefusalCause::Unsupported,
            ),
            (
                step_refused::<{ libc::ENOSYS }>,
                libc::ENOSYS,
                RefusalCause::Unsupported,
            ),
            (
                step_refused::<{ libc::ENOTTY }>,
                libc::ENOTTY,
                RefusalCause::Unsupported,
            ),
            (
                step_refused::<{ libc::EOPNOTSUPP }>,
                libc::EOPNOTSUPP,
                RefusalCause::Unsupported,
            ),
            (
                step_refused::<{ libc::EXDEV }>,
                libc::EXDEV,
                RefusalCause::OtherFilesystem,
            ),
            (
                step_refused::<{ libc::EACCES }>,
                libc::EACCES,
                RefusalCause::AccessDenied,
            ),
            (
                step_refused::<{ libc::EPERM }>,
                libc::EPERM,
                RefusalCause::NotPermitted,
            ),
            (
                step_refused::<{ libc::EIO }>,
                libc::EIO,
                RefusalCause::Failed,
            ),
        ];
        for (exclusive_rename, errno, cause) in answers {
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = (dir.path().join("a.mkv"), dir.path().join("b.mkv"));
            std::fs::write(&src, b"payload").unwrap();
            let calls = NameCalls {
                exclusive_rename,
                ..shared_storage(FirstStep::ExclusiveRename)
            };
            let placed = place_no_overwrite_with(&src, &dst, &calls).unwrap();
            if cause == RefusalCause::Unsupported {
                assert!(
                    matches!(placed, Placement::Placed(PlacedBy::ReservedRename { .. })),
                    "{errno}: {placed:?}"
                );
                continue;
            }
            let Placement::Copy { why, error } = placed else {
                panic!("{errno}: {placed:?}");
            };
            assert_eq!(
                why,
                StepsRefused {
                    exclusive_rename: Some(refusal(cause, errno)),
                    link: Some(refusal(RefusalCause::AccessDenied, libc::EACCES)),
                    ..StepsRefused::default()
                }
            );
            assert_eq!(error.raw_os_error(), Some(libc::EACCES));
            assert!(!dst.exists());
            assert_eq!(std::fs::read(&src).unwrap(), b"payload");
        }
    }

    // A rename over the reservation that fails takes the reservation with
    // it and nothing else, and leaves the file to the steps after it.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_failed_rename_removes_only_its_own_reservation() {
        fn another_took_the_name(
            _: &Disk,
            _: &Location,
            dst: &Location,
        ) -> crate::store::Result<()> {
            let dst = dst.local_path().unwrap();
            // Made before the reservation goes, so it is a file of its own.
            let theirs = dst.with_extension("theirs");
            std::fs::write(&theirs, b"")?;
            std::fs::rename(&theirs, dst)?;
            Err(io::Error::from_raw_os_error(libc::EIO).into())
        }
        fn another_wrote_into_it(
            _: &Disk,
            _: &Location,
            dst: &Location,
        ) -> crate::store::Result<()> {
            std::fs::write(dst.local_path().unwrap(), b"theirs")?;
            Err(io::Error::from_raw_os_error(libc::EIO).into())
        }
        let renames: [(NameCall, Option<&[u8]>); 3] = [
            (step_refused::<{ libc::EIO }>, None),
            (another_took_the_name, Some(b"")),
            (another_wrote_into_it, Some(b"theirs")),
        ];
        for (rename, left) in renames {
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = (dir.path().join("a.mkv"), dir.path().join("b.mkv"));
            std::fs::write(&src, b"payload").unwrap();
            let calls = NameCalls {
                rename,
                ..shared_storage(FirstStep::ExclusiveRename)
            };
            let placed = place_no_overwrite_with(&src, &dst, &calls);
            assert_eq!(std::fs::read(&src).unwrap(), b"payload");
            assert_eq!(std::fs::read(&dst).ok().as_deref(), left);
            if left.is_some() {
                assert_eq!(placed.unwrap_err().kind(), io::ErrorKind::AlreadyExists);
                continue;
            }
            let Placement::Copy { why, .. } = placed.unwrap() else {
                panic!("nothing placed the file");
            };
            assert_eq!(
                why.reserved_rename,
                Some(refusal(RefusalCause::Failed, libc::EIO))
            );

            // A link the mount does make is the next step.
            let calls = NameCalls {
                link: Disk::hard_link_blocking,
                ..calls
            };
            assert!(matches!(
                place_no_overwrite_with(&src, &dst, &calls).unwrap(),
                Placement::Placed(PlacedBy::Link)
            ));
            assert_eq!(std::fs::read(&dst).unwrap(), b"payload");
        }
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn an_exclusive_rename_places_a_file_by_name_and_never_over_another() {
        use std::os::unix::fs::MetadataExt;
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("incomplete")).unwrap();
        std::fs::create_dir(dir.path().join("complete")).unwrap();
        let src = dir.path().join("incomplete/a.mkv");
        let dst = dir.path().join("complete/a.mkv");
        std::fs::write(&src, b"payload").unwrap();
        let inode = std::fs::metadata(&src).unwrap().ino();
        // Whichever goes first, a denied link leaves the file to it.
        for first in [FirstStep::ExclusiveRename, FirstStep::Link] {
            let calls = NameCalls {
                first,
                link: step_refused::<{ libc::EACCES }>,
                ..NameCalls::system()
            };
            assert!(matches!(
                place_no_overwrite_with(&src, &dst, &calls).unwrap(),
                Placement::Placed(PlacedBy::ExclusiveRename)
            ));
            assert!(!src.exists());
            assert_eq!(std::fs::metadata(&dst).unwrap().ino(), inode);

            // An occupied target is refused and both files stay.
            std::fs::write(&src, b"second").unwrap();
            let error = place_no_overwrite_with(&src, &dst, &calls).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(std::fs::read(&src).unwrap(), b"second");
            assert_eq!(std::fs::read(&dst).unwrap(), b"payload");
            std::fs::rename(&dst, &src).unwrap();
        }

        // Where links are made and go first, a link places it.
        assert!(matches!(
            place_no_overwrite_with(
                &src,
                &dst,
                &NameCalls {
                    first: FirstStep::Link,
                    ..NameCalls::system()
                }
            )
            .unwrap(),
            Placement::Placed(PlacedBy::Link)
        ));
    }

    // Between two filesystems only a copy goes, and no name is reserved.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_move_across_filesystems_is_left_to_a_copy() {
        for first in [FirstStep::ExclusiveRename, FirstStep::Link] {
            let dir = tempfile::tempdir().unwrap();
            let (src, dst) = (dir.path().join("a.mkv"), dir.path().join("b.mkv"));
            std::fs::write(&src, b"payload").unwrap();
            let calls = NameCalls {
                first,
                exclusive_rename: step_refused::<{ libc::EXDEV }>,
                link: step_refused::<{ libc::EXDEV }>,
                rename: |_, _, _| panic!("a rename across filesystems"),
            };
            let Placement::Copy { why, .. } = place_no_overwrite_with(&src, &dst, &calls).unwrap()
            else {
                panic!("a move by name across filesystems");
            };
            assert_eq!(
                why.link,
                Some(refusal(RefusalCause::OtherFilesystem, libc::EXDEV))
            );
            assert!(!dst.exists());
        }
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_refused_exclusive_rename_still_moves_a_file() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("graph-waiting-0-3");
        let dst = temp.path().join("movie.mkv");
        std::fs::write(&src, b"source").unwrap();

        rename_exclusive_with(&src, &dst, refuse::<{ libc::EINVAL }>).unwrap();

        assert!(!src.exists());
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_refused_exclusive_rename_still_moves_a_directory() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("old");
        let dst = temp.path().join("new");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("inside.bin"), b"inside").unwrap();

        rename_exclusive_with(&src, &dst, refuse::<{ libc::EINVAL }>).unwrap();

        assert!(!src.exists());
        assert_eq!(std::fs::read(dst.join("inside.bin")).unwrap(), b"inside");
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_refused_exclusive_rename_never_replaces_an_existing_file() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src.bin");
        let dst = temp.path().join("dst.bin");
        std::fs::write(&src, b"source").unwrap();
        std::fs::write(&dst, b"dest").unwrap();

        let error = rename_exclusive_with(&src, &dst, refuse::<{ libc::EINVAL }>).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&src).unwrap(), b"source");
        assert_eq!(std::fs::read(&dst).unwrap(), b"dest");
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_refused_exclusive_rename_never_replaces_an_existing_directory() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("old");
        let dst = temp.path().join("new");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("inside.bin"), b"inside").unwrap();
        // Empty, so a plain rename(2) would replace it.
        std::fs::create_dir(&dst).unwrap();

        let error = rename_exclusive_with(&src, &dst, refuse::<{ libc::EINVAL }>).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(src.join("inside.bin")).unwrap(), b"inside");
        assert_eq!(std::fs::read_dir(&dst).unwrap().count(), 0);
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_file_already_linked_at_both_names_finishes_its_move() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("graph-waiting-0-3");
        let dst = temp.path().join("movie.mkv");
        std::fs::write(&src, b"source").unwrap();
        std::fs::hard_link(&src, &dst).unwrap();

        rename_exclusive_with(&src, &dst, refuse::<{ libc::EINVAL }>).unwrap();

        assert!(!src.exists());
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_fallback_move_through_an_alias_never_unlinks_its_only_entry() {
        let temp = tempfile::tempdir().unwrap();
        let parent = temp.path().join("parent");
        std::fs::create_dir(&parent).unwrap();
        let src = temp.path().join("source.bin");
        let dst = parent.join("../source.bin");
        std::fs::write(&src, b"source").unwrap();

        rename_exclusive_with(&src, &dst, refuse::<{ libc::EINVAL }>).unwrap();

        assert_eq!(std::fs::read(&src).unwrap(), b"source");
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn a_different_file_with_the_same_bytes_is_still_refused() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src.bin");
        let dst = temp.path().join("dst.bin");
        std::fs::write(&src, b"same").unwrap();
        std::fs::write(&dst, b"same").unwrap();

        let error = rename_exclusive_with(&src, &dst, refuse::<{ libc::EINVAL }>).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&src).unwrap(), b"same");
        assert_eq!(std::fs::read(&dst).unwrap(), b"same");
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn an_unimplemented_exclusive_rename_falls_back_as_a_refused_one_does() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src.bin");
        let dst = temp.path().join("dst.bin");
        std::fs::write(&src, b"source").unwrap();

        rename_exclusive_with(&src, &dst, refuse::<{ libc::ENOSYS }>).unwrap();

        assert!(!src.exists());
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn any_other_exclusive_rename_error_is_returned_unchanged() {
        let failures: [ExclusiveRename; 3] = [
            refuse::<{ libc::EACCES }>,
            refuse::<{ libc::ENOENT }>,
            refuse::<{ libc::EXDEV }>,
        ];
        for (failure, errno) in failures
            .into_iter()
            .zip([libc::EACCES, libc::ENOENT, libc::EXDEV])
        {
            let temp = tempfile::tempdir().unwrap();
            let src = temp.path().join("src.bin");
            let dst = temp.path().join("dst.bin");
            std::fs::write(&src, b"source").unwrap();

            let error = rename_exclusive_with(&src, &dst, failure).unwrap_err();

            assert_eq!(error.raw_os_error(), Some(errno));
            assert_eq!(std::fs::read(&src).unwrap(), b"source");
            assert!(!dst.exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn normalize_extracted_tree_opens_entries_the_umask_would_have_left_open() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("out");
        let dir = root.join("nested");
        let file = dir.join("movie.mkv");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&file, b"media").unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();

        normalize_extracted_tree(&Location::local(&root)).unwrap();

        let mask = current_umask();
        assert_eq!(
            std::fs::metadata(&root).unwrap().permissions().mode() & 0o777,
            0o700 | (0o777 & !mask)
        );
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700 | (0o777 & !mask)
        );
        assert_eq!(
            std::fs::metadata(&file).unwrap().permissions().mode() & 0o777,
            0o600 | (0o666 & !mask)
        );
    }

    // A share that manages access itself (a Synology ACL share shows every
    // entry as 0o777) drops its inherited rules from an entry the moment the
    // entry is given a mode. An entry that already grants everything the
    // umask allows is therefore left exactly as it is.
    #[cfg(unix)]
    #[test]
    fn normalize_extracted_tree_leaves_an_entry_that_already_grants_enough() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("out");
        let dir = root.join("nested");
        let file = dir.join("movie.mkv");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&file, b"media").unwrap();
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o777)).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o777)).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o777)).unwrap();

        normalize_extracted_tree(&Location::local(&root)).unwrap();

        for path in [&root, &dir, &file] {
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o777,
                "{} was given a mode it did not need",
                path.display()
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn normalize_extracted_tree_treats_missing_paths_as_already_gone() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("vanished");

        normalize_extracted_tree(&Location::local(&root)).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn normalize_extracted_tree_does_not_follow_symlink_targets() {
        use std::os::unix::fs::PermissionsExt;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("out");
        let target = temp.path().join("target.bin");
        let link = root.join("link.bin");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(&target, b"target").unwrap();
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();

        normalize_extracted_tree(&Location::local(&root)).unwrap();

        assert!(
            std::fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            std::fs::metadata(&target).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[cfg(unix)]
    #[test]
    fn normalize_extracted_tree_gives_every_entry_to_the_effective_user() {
        use std::os::unix::fs::MetadataExt;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("out");
        let dir = root.join("nested");
        let file = dir.join("movie.mkv");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(&file, b"media").unwrap();
        let uid = unsafe { libc::geteuid() };
        let gid = unsafe { libc::getegid() };
        // Moved to another of the user's groups where it has one, so the
        // tree starts owned otherwise than it ends.
        let mut groups = vec![0 as libc::gid_t; 64];
        let count = unsafe { libc::getgroups(groups.len() as libc::c_int, groups.as_mut_ptr()) };
        groups.truncate(usize::try_from(count).unwrap_or(0));
        if let Some(other) = groups.into_iter().find(|group| *group != gid) {
            std::os::unix::fs::lchown(&file, None, Some(other)).unwrap();
            assert_eq!(std::fs::metadata(&file).unwrap().gid(), other);
        }

        normalize_extracted_tree(&Location::local(&root)).unwrap();

        for path in [&root, &dir, &file] {
            let metadata = std::fs::symlink_metadata(path).unwrap();
            assert_eq!((metadata.uid(), metadata.gid()), (uid, gid), "{path:?}");
        }
    }
}
