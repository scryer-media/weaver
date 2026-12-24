// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;
use std::io;
use std::path::{Component, Path, PathBuf};
#[cfg(unix)]
use std::sync::OnceLock;
use std::sync::{Mutex, MutexGuard, PoisonError};

use crate::runtime::file_cache;

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(windows)]
use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    GetFileInformationByHandle,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryFingerprint {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(windows)]
    volume_serial_number: u32,
    #[cfg(windows)]
    file_index: u64,
}

// Moves a directory or a file and never replaces an existing target. Atomic
// wherever the mount takes the exclusive rename; see `rename_exclusive_with`
// for the mounts that refuse it.
pub fn rename_path_exclusive(src: &Path, dst: &Path) -> io::Result<()> {
    rename_path_exclusive_or(src, dst, Unlinkable::Copied)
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
pub fn rename_path_exclusive_in_place(src: &Path, dst: &Path) -> io::Result<()> {
    rename_path_exclusive_or(src, dst, Unlinkable::Renamed)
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

fn rename_path_exclusive_or(src: &Path, dst: &Path, unlinkable: Unlinkable) -> io::Result<()> {
    if src == dst {
        return Ok(());
    }
    // `MoveFileExW` below, without `MOVEFILE_COPY_ALLOWED` or
    // `MOVEFILE_REPLACE_EXISTING`, never copies and never replaces.
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    let _ = unlinkable;
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    {
        rename_exclusive_with_link(src, dst, exclusive_rename_native, unlinkable, |src, dst| {
            std::fs::hard_link(src, dst)
        })
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let path = |path: &Path| -> io::Result<Vec<u16>> {
            let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
            if wide.contains(&0) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "path contains NUL",
                ));
            }
            wide.push(0);
            Ok(wide)
        };
        let src = path(src)?;
        let dst = path(dst)?;
        // No REPLACE_EXISTING or COPY_ALLOWED: the destination stays exclusive.
        let result = unsafe {
            windows_sys::Win32::Storage::FileSystem::MoveFileExW(
                src.as_ptr(),
                dst.as_ptr(),
                windows_sys::Win32::Storage::FileSystem::MOVEFILE_WRITE_THROUGH,
            )
        };
        if result != 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        windows
    )))]
    {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "atomic exclusive file moves are unsupported on this platform",
        ))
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
    swept: std::cell::RefCell<std::collections::HashSet<PathBuf>>,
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
static UNDER_WAY: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

fn under_way() -> MutexGuard<'static, BTreeSet<PathBuf>> {
    UNDER_WAY.lock().unwrap_or_else(PoisonError::into_inner)
}

fn as_the_disk_spells(folder: &Path) -> PathBuf {
    std::fs::canonicalize(folder).unwrap_or_else(|_| folder.to_path_buf())
}

// One of them, until it is dropped.
struct UnderWay(PathBuf);

impl UnderWay {
    // None when another copy of the job's has the name.
    fn claim(copy: PathBuf) -> Option<Self> {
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
pub fn sweep_move_copies(job: u64, folder: &Path) {
    let spelled = as_the_disk_spells(folder);
    for n in 0..MOVE_COPY_TRIES {
        let copy = folder.join(move_copy_name(job, n));
        // Held over the removal: no copy takes the name meanwhile.
        let under_way = under_way();
        if under_way.contains(&spelled.join(move_copy_name(job, n))) {
            continue;
        }
        if std::fs::symlink_metadata(&copy).is_ok_and(|found| found.file_type().is_file())
            && let Err(error) = std::fs::remove_file(&copy)
        {
            tracing::warn!(path = %copy.display(), error = %error, "a left copy of a moved file could not be removed");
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
    pub fn move_file(&self, src: &Path, dst: &Path) -> io::Result<()> {
        self.move_file_using(src, dst, rename_path_exclusive_in_place)
    }

    // Copies the file `src` to `dst`, never over what is there, by way of
    // the hidden copy a move between disks makes. `src` stays.
    pub fn copy_file(&self, src: &Path, dst: &Path) -> io::Result<()> {
        self.copy_file_using(src, dst, rename_path_exclusive_in_place)
    }

    pub(crate) fn move_file_using(
        &self,
        src: &Path,
        dst: &Path,
        rename: impl Fn(&Path, &Path) -> io::Result<()>,
    ) -> io::Result<()> {
        self.sweep(dst);
        match rename(src, dst) {
            Err(error) if error.kind() == io::ErrorKind::CrossesDevices => {}
            moved => return moved,
        }
        self.copy_file_using(src, dst, rename)?;
        // The file is at `dst`, whole: a source that will not go is only
        // left behind.
        if let Err(error) = std::fs::remove_file(src)
            && error.kind() != io::ErrorKind::NotFound
        {
            tracing::warn!(path = %src.display(), error = %error, "a moved file was copied but could not be removed from where it was");
        }
        Ok(())
    }

    // The hidden copies earlier moves left in `dst`'s folder go, once.
    fn sweep(&self, dst: &Path) {
        let folder = dst.parent().unwrap_or_else(|| Path::new("."));
        if self.swept.borrow_mut().insert(folder.to_path_buf()) {
            sweep_move_copies(self.job, folder);
        }
    }

    fn copy_file_using(
        &self,
        src: &Path,
        dst: &Path,
        rename: impl Fn(&Path, &Path) -> io::Result<()>,
    ) -> io::Result<()> {
        self.sweep(dst);
        // No copy is made for a name that is taken already.
        if std::fs::symlink_metadata(dst).is_ok() {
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
        src: &Path,
        dst: &Path,
        mut go_on: impl FnMut() -> io::Result<()>,
        let_go: impl FnOnce(),
    ) -> io::Result<()> {
        self.sweep(dst);
        let (copy, _under_way) = self.hidden_copy(dst, |copy| {
            let source = std::fs::File::open(src)?;
            match clone_exclusive(&source, copy)? {
                Linked::Made => Ok(()),
                Linked::Unsupported => {
                    file_cache::copy_large_file_with_progress(src, copy, |_| go_on()).map(drop)
                }
            }
        })?;
        let over = synced(&copy)
            .and_then(|()| go_on())
            .and_then(|()| {
                let mode = std::fs::metadata(src)?.permissions();
                apply_metadata_change(&copy, "copied mode", std::fs::set_permissions(&copy, mode))
            })
            .and_then(|()| {
                let_go();
                std::fs::rename(&copy, dst)
            });
        renamed_or_gone(&copy, over)
    }

    // A new hidden file of this job's in `dst`'s folder, which `make` makes
    // at the path given it, or leaves nothing there. No sweep takes it while
    // what is returned with it is held.
    fn hidden_copy(
        &self,
        dst: &Path,
        mut make: impl FnMut(&Path) -> io::Result<()>,
    ) -> io::Result<(PathBuf, UnderWay)> {
        let folder = dst.parent().unwrap_or_else(|| Path::new("."));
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
                Err(_) if std::fs::symlink_metadata(&copy).is_ok() => {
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

// The bytes of `copy` are on the disk.
fn synced(copy: &Path) -> io::Result<()> {
    // Windows syncs only through a handle that may write.
    std::fs::OpenOptions::new()
        .read(true)
        .write(cfg!(windows))
        .open(copy)?
        .sync_all()
}

// What a rename of the hidden `copy` came to: one that failed takes the
// copy with it.
fn renamed_or_gone(copy: &Path, renamed: io::Result<()>) -> io::Result<()> {
    renamed.inspect_err(|_| {
        let _ = std::fs::remove_file(copy);
    })
}

// The one call that both moves and refuses an existing target, atomically.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
type ExclusiveRename = fn(&std::ffi::CStr, &std::ffi::CStr) -> io::Result<()>;

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn exclusive_rename_native(src: &std::ffi::CStr, dst: &std::ffi::CStr) -> io::Result<()> {
    // Below the Android release that allows the call it is never made: the
    // answer "not supported" sends the move down the ladder.
    #[cfg(target_os = "android")]
    if !weaver_server_base::runtime::android_api::renameat2_allowed() {
        return Err(io::Error::from_raw_os_error(libc::ENOSYS));
    }
    // The raw syscall rather than the libc wrapper: musl's static libc has
    // no renameat2 symbol, so the portable release binary cannot link it.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            src.as_ptr(),
            libc::AT_FDCWD,
            dst.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    let result = unsafe { libc::renamex_np(src.as_ptr(), dst.as_ptr(), libc::RENAME_EXCL) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

// A mount that cannot refuse an existing target in the rename itself (NFS,
// CIFS, 9p, virtiofs, FUSE without the flag) answers the flag with one of
// these, as systemd's rename_noreplace() reads them (src/basic/fs-util.c).
// Files fall back to link/unlink, then a rename over a name reserved with an
// empty file made new, then an exclusively created copy. A check followed
// by plain rename could overwrite a file created between the two. Directories retain their inode for the
// working-directory ownership journal; plain rename cannot replace a file
// or a nonempty directory with a directory.
#[cfg(all(
    test,
    any(target_os = "linux", target_os = "android", target_os = "macos")
))]
fn rename_exclusive_with(src: &Path, dst: &Path, exclusive: ExclusiveRename) -> io::Result<()> {
    rename_exclusive_with_link(src, dst, exclusive, Unlinkable::Copied, |src, dst| {
        std::fs::hard_link(src, dst)
    })
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn rename_exclusive_with_link(
    src: &Path,
    dst: &Path,
    exclusive: ExclusiveRename,
    unlinkable: Unlinkable,
    link: impl FnOnce(&Path, &Path) -> io::Result<()>,
) -> io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let path = |path: &Path| {
        std::ffi::CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))
    };
    // Whether an answer of the first two rungs passes to the next one. In
    // place, only "the target exists" and "another device" end the move
    // there: network and FUSE mounts answer these calls with many codes
    // where a plain rename still works, and the last rung's rename says
    // what is wrong when nothing works. A move that copies when no name
    // move goes passes on "not supported" alone, so a refusal never turns
    // into a copy on the same device.
    let passes = |error: &io::Error, also: &[i32]| match unlinkable {
        Unlinkable::Renamed => !matches!(error.raw_os_error(), Some(libc::EEXIST | libc::EXDEV)),
        Unlinkable::Copied => refused(error, also),
    };
    match exclusive(&path(src)?, &path(dst)?) {
        Err(error) if passes(&error, &[]) => {}
        moved => return moved,
    }
    // A directory has no hard links: link(2) answers it EPERM.
    match link(src, dst) {
        Ok(()) => {
            return std::fs::remove_file(src).inspect_err(|_| {
                let _ = std::fs::remove_file(dst);
            });
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            return finish_or_refuse(src, dst);
        }
        // Another device: no move of names goes there, and the caller that
        // never copies in place is told so.
        Err(error)
            if matches!(unlinkable, Unlinkable::Renamed)
                && error.kind() == io::ErrorKind::CrossesDevices =>
        {
            return Err(error);
        }
        Err(error) if passes(&error, link_refusals(cfg!(target_os = "android"))) => {}
        Err(error) => return Err(error),
    }
    let source = std::fs::symlink_metadata(src)?;
    if let Some(settled) = settled_before_copy(src, dst) {
        return settled;
    }
    // A symbolic link is made again at the target, which never replaces:
    // neither a copy nor a rename that cannot refuse.
    if source.file_type().is_symlink() {
        return move_symlink_no_overwrite(src, dst);
    }
    if matches!(unlinkable, Unlinkable::Renamed) {
        // The limit `rename_path_exclusive_in_place` names: the look
        // above, then a rename that cannot refuse.
        return std::fs::rename(src, dst);
    }
    if source.is_file() {
        return match rename_over_reservation(src, dst, |src, dst| std::fs::rename(src, dst)) {
            Reservation::Renamed => Ok(()),
            Reservation::Taken => Err(already_exists(dst)),
            Reservation::Refused(_) => copy_file_no_overwrite_then_remove_source(src, dst),
        };
    }
    if !source.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsupported move source",
        ));
    }
    std::fs::rename(src, dst)
}

// The target exists. A file whose target is its own inode is a link and
// unlink cut off between the two: the move finishes by unlinking the
// source. Any other target is refused.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn finish_or_refuse(src: &Path, dst: &Path) -> io::Result<()> {
    let source = std::fs::symlink_metadata(src)?;
    let target = std::fs::symlink_metadata(dst)?;
    if !source.is_dir()
        && source.ino() != 0
        && (source.dev(), source.ino()) == (target.dev(), target.ino())
    {
        let src_parent = src.parent().unwrap_or_else(|| Path::new("."));
        let dst_parent = dst.parent().unwrap_or_else(|| Path::new("."));
        let from = std::fs::metadata(src_parent)?;
        let to = std::fs::metadata(dst_parent)?;
        if (from.dev(), from.ino()) == (to.dev(), to.ino()) {
            if src.file_name() == dst.file_name() {
                return Ok(());
            }
            // Case-folding and Unicode-normalizing mounts can resolve two
            // spellings to one entry. Only unlink a proven second link.
            let mut links = 0;
            let mut source_named = false;
            let mut target_named = false;
            for entry in std::fs::read_dir(src_parent)? {
                let entry = entry?;
                let metadata = std::fs::symlink_metadata(entry.path())?;
                if (metadata.dev(), metadata.ino()) == (source.dev(), source.ino()) {
                    links += 1;
                    source_named |= Some(entry.file_name().as_os_str()) == src.file_name();
                    target_named |= Some(entry.file_name().as_os_str()) == dst.file_name();
                }
            }
            if links == 1 {
                return Ok(());
            }
            if !source_named || !target_named {
                return Err(io::Error::from_raw_os_error(libc::EEXIST));
            }
        }
        return std::fs::remove_file(src);
    }
    Err(io::Error::from_raw_os_error(libc::EEXIST))
}

// What a refused link answers, beyond "not supported": EPERM for a
// directory or a filesystem without links, EXDEV across devices, and on
// Android EACCES too, the SELinux policy's answer to an app's link(2).
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn link_refusals(android: bool) -> &'static [i32] {
    if android {
        &[libc::EPERM, libc::EXDEV, libc::EACCES]
    } else {
        &[libc::EPERM, libc::EXDEV]
    }
}

// The call is not supported here, as opposed to failed.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn refused(error: &io::Error, also: &[i32]) -> bool {
    const UNSUPPORTED: [i32; 5] = [
        libc::EINVAL,
        libc::ENOSYS,
        libc::ENOTTY,
        libc::EOPNOTSUPP,
        libc::ENOTSUP,
    ];
    error
        .raw_os_error()
        .is_some_and(|code| UNSUPPORTED.contains(&code) || also.contains(&code))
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
pub fn hard_link_exclusive(src: &Path, dst: &Path) -> io::Result<Linked> {
    linked(std::fs::hard_link(src, dst))
}

// A copy-on-write copy of the open file `src` at `dst`, which must be free:
// an entry there is `AlreadyExists`, and stays. Its blocks are shared until
// either file is written, so it takes no room and neither sees the other's
// writes. Never a copy of the bytes: a mount with no such call, and a system
// weaver knows none on, answers `Unsupported`.
pub fn clone_exclusive(src: &std::fs::File, dst: &Path) -> io::Result<Linked> {
    #[cfg(target_os = "macos")]
    {
        linked(
            rustix::fs::fclonefileat(src, rustix::fs::CWD, dst, rustix::fs::CloneFlags::empty())
                .map_err(io::Error::from),
        )
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let made = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dst)?;
        let cloned = linked(rustix::fs::ioctl_ficlone(&made, src).map_err(io::Error::from));
        if !matches!(cloned, Ok(Linked::Made)) {
            drop(made);
            std::fs::remove_file(dst)?;
        }
        cloned
    }
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    {
        let _ = (src, dst);
        Ok(Linked::Unsupported)
    }
}

// "Not here" told apart from "failed", for a link or a clone.
fn linked(made: io::Result<()>) -> io::Result<Linked> {
    match made {
        Ok(()) => Ok(Linked::Made),
        Err(error) if no_link_here(&error) => Ok(Linked::Unsupported),
        Err(error) => Err(error),
    }
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn no_link_here(error: &io::Error) -> bool {
    refused(error, link_refusals(cfg!(target_os = "android")))
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
fn no_link_here(error: &io::Error) -> bool {
    // `ERROR_INVALID_FUNCTION`: a Windows volume with no hard links.
    const INVALID_FUNCTION: i32 = 1;
    matches!(
        error.kind(),
        io::ErrorKind::Unsupported | io::ErrorKind::CrossesDevices
    ) || (cfg!(windows) && error.raw_os_error() == Some(INVALID_FUNCTION))
}

pub fn paths_equivalent_for_placement(left: &Path, right: &Path) -> bool {
    path_equivalence_key(left) == path_equivalence_key(right)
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
    pub fn of(error: &io::Error) -> Self {
        let errno = error.raw_os_error();
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
        let (unsupported, not_permitted) = (refused(error, &[]), errno == Some(libc::EPERM));
        #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
        let (unsupported, not_permitted) = (false, false);
        let cause = if unsupported || error.kind() == io::ErrorKind::Unsupported {
            RefusalCause::Unsupported
        } else if error.kind() == io::ErrorKind::CrossesDevices {
            RefusalCause::OtherFilesystem
        } else if not_permitted {
            RefusalCause::NotPermitted
        } else if error.kind() == io::ErrorKind::PermissionDenied {
            RefusalCause::AccessDenied
        } else {
            RefusalCause::Failed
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
pub type NameCall = fn(&Path, &Path) -> io::Result<()>;

// Which step places a file first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FirstStep {
    Link,
    // Where the system refuses an app's link(2).
    ExclusiveRename,
}

// The calls a file is placed by, and which of them goes first.
#[derive(Clone, Copy)]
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
            exclusive_rename: exclusive_rename_paths,
            rename: |src, dst| std::fs::rename(src, dst),
            link: |src, dst| std::fs::hard_link(src, dst),
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn exclusive_rename_paths(src: &Path, dst: &Path) -> io::Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let src = std::ffi::CString::new(src.as_os_str().as_bytes())?;
    let dst = std::ffi::CString::new(dst.as_os_str().as_bytes())?;
    exclusive_rename_native(&src, &dst)
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
fn exclusive_rename_paths(_src: &Path, _dst: &Path) -> io::Result<()> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}

// Moves a file and never replaces an existing target, copying it when the
// mount cannot move it by name. A caller that must not spend a copy's time
// where it stands uses `place_no_overwrite` and copies elsewhere.
pub fn rename_no_overwrite(src: &Path, dst: &Path) -> io::Result<()> {
    match place_no_overwrite(src, dst)? {
        Placement::Placed(_) => Ok(()),
        Placement::Copy { .. } => copy_file_no_overwrite_then_remove_source(src, dst),
    }
}

// `rename_no_overwrite` up to the copy: only metadata changes, a link and
// an unlink, a rename or a symlink made again.
pub fn place_no_overwrite(src: &Path, dst: &Path) -> io::Result<Placement> {
    place_no_overwrite_with(src, dst, &NameCalls::system())
}

pub fn place_no_overwrite_with(src: &Path, dst: &Path, calls: &NameCalls) -> io::Result<Placement> {
    if paths_equivalent_for_placement(src, dst) {
        if src != dst {
            rename_equivalent_path(src, dst)?;
        }
        return Ok(Placement::Placed(PlacedBy::SameEntry));
    }

    let metadata = std::fs::symlink_metadata(src)?;
    if metadata.file_type().is_symlink() {
        return move_symlink_no_overwrite(src, dst)
            .map(|()| Placement::Placed(PlacedBy::SymlinkMade));
    }

    if metadata.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "directory moves require copy fallback for no-overwrite placement",
        ));
    }

    if !metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("source is not a regular file: {}", src.display()),
        ));
    }

    let mut why = StepsRefused::default();
    if calls.first == FirstStep::ExclusiveRename
        && let Some(placed) = place_by_rename(src, dst, calls, &mut why)
    {
        return placed;
    }
    let error = match (calls.link)(src, dst) {
        Ok(()) => {
            std::fs::remove_file(src)?;
            return Ok(Placement::Placed(PlacedBy::Link));
        }
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            return Err(already_exists(dst));
        }
        Err(error) => error,
    };
    let link = Refusal::of(&error);
    why.link = Some(link);
    if let Some(settled) = place_settled(src, dst) {
        return settled;
    }
    // Two filesystems: no rename goes there either.
    if calls.first == FirstStep::Link
        && link.cause != RefusalCause::OtherFilesystem
        && let Some(placed) = place_by_rename(src, dst, calls, &mut why)
    {
        return placed;
    }
    Ok(Placement::Copy { why, error })
}

fn already_exists(dst: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("destination already exists: {}", dst.display()),
    )
}

// The file moved by a rename that never replaces: the exclusive one, or on
// a filesystem without it a plain one over a name reserved for it. Placed,
// or refused because the target exists. None when neither answered either
// way, with what each said in `why`, for the other steps to go on.
fn place_by_rename(
    src: &Path,
    dst: &Path,
    calls: &NameCalls,
    why: &mut StepsRefused,
) -> Option<io::Result<Placement>> {
    let exclusive_rename = match (calls.exclusive_rename)(src, dst) {
        Ok(()) => return Some(Ok(Placement::Placed(PlacedBy::ExclusiveRename))),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            return Some(Err(already_exists(dst)));
        }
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
    if let Some(settled) = place_settled(src, dst) {
        return Some(settled);
    }
    match rename_over_reservation(src, dst, calls.rename) {
        Reservation::Renamed => Some(Ok(Placement::Placed(PlacedBy::ReservedRename {
            exclusive_rename,
        }))),
        Reservation::Taken => Some(Err(already_exists(dst))),
        Reservation::Refused(error) => {
            why.reserved_rename = Some(Refusal::of(&error));
            None
        }
    }
}

// What a rename over a reserved name came to.
enum Reservation {
    Renamed,
    // The name was taken before it could be reserved.
    Taken,
    // The name could not be reserved, or the rename over it failed.
    Refused(io::Error),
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
fn rename_over_reservation(src: &Path, dst: &Path, rename: NameCall) -> Reservation {
    let reserved = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dst)
    {
        // Closed before the rename: a share refuses to replace a file its
        // own client holds open.
        Ok(made) => made.metadata().map(|made| (made.dev(), made.ino())),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Reservation::Taken,
        Err(error) => return Reservation::Refused(error),
    };
    let Err(error) = rename(src, dst) else {
        return Reservation::Renamed;
    };
    // Whatever else stands there now, the source itself moved by a rename
    // whose answer was lost among it, stays.
    if let (Ok(reserved), Ok(found)) = (reserved, std::fs::symlink_metadata(dst))
        && reserved.1 != 0
        && reserved == (found.dev(), found.ino())
        && found.is_file()
        && found.len() == 0
    {
        let _ = std::fs::remove_file(dst);
    }
    Reservation::Refused(error)
}

// Not taken here: the system's own move refuses an existing target.
#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
fn rename_over_reservation(_src: &Path, _dst: &Path, _rename: NameCall) -> Reservation {
    Reservation::Refused(io::Error::from(io::ErrorKind::Unsupported))
}

// `settled_before_copy` as a placement.
fn place_settled(src: &Path, dst: &Path) -> Option<io::Result<Placement>> {
    settled_before_copy(src, dst).map(|settled| match settled {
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
fn settled_before_copy(src: &Path, dst: &Path) -> Option<io::Result<()>> {
    match std::fs::symlink_metadata(dst) {
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => return None,
        Err(error) => return Some(Err(error)),
    }
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    {
        Some(finish_or_refuse(src, dst))
    }
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    {
        let _ = src;
        Some(Err(io::Error::from(io::ErrorKind::AlreadyExists)))
    }
}

fn copy_file_no_overwrite_then_remove_source(src: &Path, dst: &Path) -> io::Result<()> {
    let parent_fingerprint = prepare_destination_parent(dst)?;
    file_cache::copy_large_file(src, dst)?;
    if !destination_parent_matches(dst, &parent_fingerprint)? {
        return Err(io::Error::other(format!(
            "destination parent changed during copy: {}",
            dst.display()
        )));
    }
    std::fs::remove_file(src)
}

fn move_symlink_no_overwrite(src: &Path, dst: &Path) -> io::Result<()> {
    if let Some(parent) = dst.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let target = std::fs::read_link(src)?;
    create_symlink_no_overwrite(src, &target, dst)?;
    std::fs::remove_file(src)
}

#[cfg(unix)]
fn create_symlink_no_overwrite(_src: &Path, target: &Path, dst: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, dst).map_err(|error| {
        if error.kind() == io::ErrorKind::AlreadyExists {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("destination already exists: {}", dst.display()),
            )
        } else {
            error
        }
    })
}

#[cfg(windows)]
fn create_symlink_no_overwrite(src: &Path, target: &Path, dst: &Path) -> io::Result<()> {
    let target_is_dir = std::fs::metadata(src)
        .map(|metadata| metadata.is_dir())
        .unwrap_or(false);
    let result = if target_is_dir {
        std::os::windows::fs::symlink_dir(target, dst)
    } else {
        std::os::windows::fs::symlink_file(target, dst)
    };
    result.map_err(|error| {
        if error.kind() == io::ErrorKind::AlreadyExists {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("destination already exists: {}", dst.display()),
            )
        } else {
            error
        }
    })
}

#[cfg(not(any(unix, windows)))]
fn create_symlink_no_overwrite(_src: &Path, _target: &Path, dst: &Path) -> io::Result<()> {
    let _ = dst;
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "symlink placement is unsupported on this platform",
    ))
}

pub fn prepare_destination_parent(dst: &Path) -> io::Result<DirectoryFingerprint> {
    let parent = dst.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)?;
    directory_fingerprint_from_path(parent)
}

pub fn destination_parent_matches(dst: &Path, expected: &DirectoryFingerprint) -> io::Result<bool> {
    let parent = dst.parent().unwrap_or_else(|| Path::new("."));
    directory_fingerprint_from_path(parent).map(|actual| &actual == expected)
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
fn rename_equivalent_path(src: &Path, dst: &Path) -> io::Result<()> {
    let parent = src.parent().unwrap_or_else(|| Path::new("."));
    let pid = std::process::id();
    for attempt in 0..100u32 {
        let tmp = parent.join(format!(".weaver-rename-{pid}-{attempt}.tmp"));
        if tmp.try_exists()? {
            continue;
        }
        std::fs::rename(src, &tmp)?;
        match std::fs::rename(&tmp, dst) {
            Ok(()) => return Ok(()),
            Err(error) => {
                let _ = std::fs::rename(&tmp, src);
                return Err(error);
            }
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate temporary path for case-only rename",
    ))
}

#[cfg(not(windows))]
fn rename_equivalent_path(_src: &Path, _dst: &Path) -> io::Result<()> {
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

    use crate::operations::disk::Place;

    static DEVICES: Mutex<Vec<(PathBuf, Place)>> = Mutex::new(Vec::new());

    // `dir` reads as device `device`, off any Docker Desktop share.
    pub fn assign(dir: &Path, device: u64) {
        assign_place(dir, Place::on_device(device));
    }

    // `dir` reads as `place`: a disk behind a Docker Desktop share, say.
    pub fn assign_place(dir: &Path, place: Place) {
        DEVICES.lock().unwrap().push((dir.to_path_buf(), place));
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

/// Whether two paths are one file on disk, a link at the end of either not
/// followed: the same device and file number. Two names of one file, as a
/// hard link makes, are the same file too. An error when either is not
/// there, or cannot be looked at.
pub fn same_file(a: &Path, b: &Path) -> io::Result<bool> {
    #[cfg(unix)]
    {
        let (a, b) = (std::fs::symlink_metadata(a)?, std::fs::symlink_metadata(b)?);
        Ok((a.dev(), a.ino()) == (b.dev(), b.ino()))
    }
    #[cfg(windows)]
    {
        Ok(file_identity(a)? == file_identity(b)?)
    }
    #[cfg(not(any(unix, windows)))]
    {
        Ok(std::fs::canonicalize(a)? == std::fs::canonicalize(b)?)
    }
}

// The volume and the file number of what is at `path`, not of what a link
// there leads to. Asks for no access to its data, so one open elsewhere
// still answers.
#[cfg(windows)]
fn file_identity(path: &Path) -> io::Result<(u32, u64)> {
    let file = std::fs::OpenOptions::new()
        .access_mode(0)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let info = file_information(&file)?;
    Ok((
        info.dwVolumeSerialNumber,
        (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
    ))
}

#[cfg(windows)]
fn file_information(file: &std::fs::File) -> io::Result<BY_HANDLE_FILE_INFORMATION> {
    let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::zeroed();
    let result = unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) };
    if result == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { info.assume_init() })
}

/// How many names the open `file` has on its disk, every hard link one of
/// them. One where the system does not say.
pub fn link_count(file: &std::fs::File) -> io::Result<u64> {
    #[cfg(unix)]
    {
        Ok(file.metadata()?.nlink())
    }
    #[cfg(windows)]
    {
        Ok(u64::from(file_information(file)?.nNumberOfLinks))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = file;
        Ok(1)
    }
}

fn directory_fingerprint_from_path(path: &Path) -> io::Result<DirectoryFingerprint> {
    let metadata = std::fs::metadata(path)?;
    if !metadata.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("destination parent is not a directory: {}", path.display()),
        ));
    }

    #[cfg(unix)]
    {
        Ok(DirectoryFingerprint {
            dev: metadata.dev(),
            ino: metadata.ino(),
        })
    }
    #[cfg(windows)]
    {
        let directory = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?;
        let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::zeroed();
        let result =
            unsafe { GetFileInformationByHandle(directory.as_raw_handle(), info.as_mut_ptr()) };
        if result == 0 {
            return Err(io::Error::last_os_error());
        }
        let info = unsafe { info.assume_init() };
        let file_index = ((info.nFileIndexHigh as u64) << 32) | info.nFileIndexLow as u64;
        Ok(DirectoryFingerprint {
            volume_serial_number: info.dwVolumeSerialNumber,
            file_index,
        })
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = metadata;
        Ok(DirectoryFingerprint {})
    }
}

// Give a delivered tree to the user Weaver runs as: every entry under
// `path`, and `path` itself, owned by the effective uid and gid, and each
// file granting at least 0o666 and directory 0o777 less the process umask.
// An entry that already has that owner and grants that much is not written
// to. Links are owned over but never followed or given a mode. Unix only;
// elsewhere nothing.
pub fn normalize_extracted_tree(path: &Path) -> io::Result<()> {
    normalize_extracted_path(path, true)
}

fn normalize_extracted_path(path: &Path, recursive: bool) -> io::Result<()> {
    if let Err(error) = std::fs::symlink_metadata(path) {
        if error.kind() == io::ErrorKind::NotFound {
            return Ok(());
        }
        return Err(error);
    }

    #[cfg(unix)]
    {
        normalize_extracted_tree_unix(path, recursive)
    }

    #[cfg(not(unix))]
    {
        let _ = (path, recursive);
        Ok(())
    }
}

#[cfg(unix)]
fn normalize_extracted_tree_unix(path: &Path, recursive: bool) -> io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::PermissionsExt;

    fn normalize_one(
        path: &Path,
        uid: libc::uid_t,
        gid: libc::gid_t,
        umask: u32,
        recursive: bool,
    ) -> io::Result<()> {
        let metadata = match std::fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        let path_c = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("path contains NUL byte: {}", path.display()),
            )
        })?;

        if metadata.uid() != uid || metadata.gid() != gid {
            let chown_result = unsafe { libc::lchown(path_c.as_ptr(), uid, gid) };
            if chown_result != 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::NotFound {
                    return Ok(());
                }
                apply_metadata_change(path, "ownership", Err(error))?;
            }
        }

        if metadata.file_type().is_symlink() {
            return Ok(());
        }

        // Only an entry that withholds access is given a mode, and it keeps
        // the bits it has. Setting a mode on a share that manages access
        // itself (a Synology ACL share) drops the rules the entry inherited
        // from its folder, so an entry that already grants enough is left.
        let wanted = (if metadata.is_dir() { 0o777 } else { 0o666 }) & !umask;
        let current = metadata.permissions().mode();
        if current & wanted != wanted {
            let mut permissions = metadata.permissions();
            permissions.set_mode((current & 0o7777) | wanted);
            if let Err(error) = std::fs::set_permissions(path, permissions) {
                if error.kind() == io::ErrorKind::NotFound {
                    return Ok(());
                }
                apply_metadata_change(path, "mode", Err(error))?;
            }
        }

        if recursive && metadata.is_dir() {
            let entries = match std::fs::read_dir(path) {
                Ok(entries) => entries,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
            };
            for entry in entries {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error),
                };
                normalize_one(&entry.path(), uid, gid, umask, true)?;
            }
        }

        Ok(())
    }

    normalize_one(
        path,
        unsafe { libc::geteuid() },
        unsafe { libc::getegid() },
        current_umask(),
        recursive,
    )
}

// Remote and non-POSIX mounts may fix ownership and modes by mount policy.
// Those optional attributes must not turn successfully written data into a
// failed delivery. Other errors still fail, including missing files and I/O.
pub(super) fn apply_metadata_change(
    path: &Path,
    operation: &str,
    result: io::Result<()>,
) -> io::Result<()> {
    match result {
        Err(error) if metadata_is_mount_managed(&error) => {
            tracing::warn!(path = %path.display(), operation, %error, "filesystem retains its own file metadata");
            Ok(())
        }
        result => result,
    }
}

fn metadata_is_mount_managed(error: &io::Error) -> bool {
    if matches!(
        error.kind(),
        io::ErrorKind::Unsupported | io::ErrorKind::PermissionDenied
    ) {
        return true;
    }
    #[cfg(unix)]
    if error.raw_os_error().is_some_and(|code| {
        [libc::ENOSYS, libc::ENOTSUP, libc::EOPNOTSUPP, libc::EROFS].contains(&code)
    }) {
        return true;
    }
    #[cfg(windows)]
    if matches!(error.raw_os_error(), Some(1 | 50)) {
        // ERROR_INVALID_FUNCTION / ERROR_NOT_SUPPORTED.
        return true;
    }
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
    // A copy under way is no copy left behind: another run of the same job's
    // moves that sweeps its folder leaves it, takes a name of its own beside
    // it, and still removes one a dead run left.
    #[test]
    fn a_sweep_leaves_a_copy_under_way() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        let moved = dir.path().join("moved");
        let left = dir.path().join(move_copy_name(7, 9));
        std::fs::write(&file, b"bytes").unwrap();
        std::fs::write(&moved, b"others").unwrap();
        let there = |n: u32| dir.path().join(move_copy_name(7, n));
        JobMoves::of(7)
            .copy_over(
                &file,
                &file,
                || Ok(()),
                || {
                    assert!(there(0).exists());
                    std::fs::write(&left, b"left").unwrap();
                    sweep_move_copies(7, dir.path());
                    assert!(there(0).exists());
                    assert!(!left.exists());
                    // By a run that has swept nothing yet.
                    JobMoves::of(7)
                        .copy_over(
                            &moved,
                            &moved,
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
        sweep_move_copies(7, dir.path());
        assert!(!there(0).exists() && !there(1).exists());
    }

    #[test]
    fn a_files_names_on_its_disk_are_counted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a");
        std::fs::write(&path, b"a").unwrap();
        let file = std::fs::File::open(&path).unwrap();
        assert_eq!(link_count(&file).unwrap(), 1);
        std::fs::hard_link(&path, dir.path().join("b")).unwrap();
        assert_eq!(link_count(&file).unwrap(), 2);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(link_count(&file).unwrap(), 1);
    }

    #[test]
    fn two_directories_on_one_device_are_one_device_even_before_they_exist() {
        let root = tempfile::tempdir().expect("temp dir");
        let made = root.path().join("made");
        std::fs::create_dir(&made).expect("dir");
        assert!(super::same_device(&made, &root.path().join("not/yet/made")));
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
                root.path(),
                std::path::Path::new("/dev")
            ));
        }
    }

    use super::*;

    // A clone and a hard link never replace what is there, and a clone's
    // bytes are its own: written to, its source stays as it was.
    // Two paths are one file by what the disk holds, not by their text: a
    // hard link is the same one, a copy and a link to it are not.
    #[test]
    fn a_file_is_the_same_by_what_is_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let [file, linked, copied] = ["a", "b", "c"].map(|name| dir.path().join(name));
        std::fs::write(&file, b"bytes").unwrap();
        std::fs::hard_link(&file, &linked).unwrap();
        std::fs::copy(&file, &copied).unwrap();
        assert!(super::same_file(&file, &file).unwrap());
        assert!(super::same_file(&file, &linked).unwrap());
        assert!(!super::same_file(&file, &copied).unwrap());
        #[cfg(unix)]
        {
            let link = dir.path().join("link");
            std::os::unix::fs::symlink(&file, &link).unwrap();
            assert!(!super::same_file(&file, &link).unwrap());
        }
        assert!(super::same_file(&file, &dir.path().join("none")).is_err());
    }

    #[test]
    fn a_link_takes_a_free_name_alone_and_a_clone_is_its_own_file() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src");
        std::fs::write(&src, b"bytes").unwrap();
        let taken = temp.path().join("taken");
        std::fs::write(&taken, b"theirs").unwrap();
        let open = std::fs::File::open(&src).unwrap();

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
        let of = |code| linked(Err(io::Error::from_raw_os_error(code)));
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
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("source.bin");
        let dst = dir.path().join("destination.bin");
        std::fs::write(&src, b"source").unwrap();
        let inode = std::fs::metadata(&src).unwrap().ino();
        let no_links = |_: &Path, _: &Path| Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP));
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
            |_, _| Err(io::Error::from_raw_os_error(refuses)),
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
        let asked = std::cell::Cell::new(0);
        rename_exclusive_with_link(&src, &dst, exclusive, Unlinkable::Renamed, |_, _| {
            asked.set(asked.get() + 1);
            Err(io::Error::from_raw_os_error(link))
        })
        .unwrap();
        assert_eq!(asked.get(), 1);
        assert_eq!(std::fs::metadata(&dst).unwrap().ino(), inode);
        assert_eq!(std::fs::read(&dst).unwrap(), b"source");
        assert!(!src.exists());
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[test]
    fn only_android_takes_an_eacces_link_as_refused() {
        let denied = io::Error::from_raw_os_error(libc::EACCES);
        assert!(refused(&denied, link_refusals(true)));
        assert!(!refused(&denied, link_refusals(false)));
        for code in [libc::EPERM, libc::EXDEV, libc::EOPNOTSUPP] {
            let error = io::Error::from_raw_os_error(code);
            assert!(refused(&error, link_refusals(true)));
            assert!(refused(&error, link_refusals(false)));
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
                rename_exclusive_with_link(&src, &dst, exclusive, Unlinkable::Renamed, |_, _| {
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
        let no_links = |_: &Path, _: &Path| Err(io::Error::from_raw_os_error(libc::EOPNOTSUPP));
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
        assert!(copy_file_no_overwrite_then_remove_source(&src, &dst).is_err());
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
    fn across(src: &Path, dst: &Path) -> io::Result<()> {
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
            .move_file_using(&from.join("a.bin"), &to.join("a.bin"), across)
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
        let meets = |src: &Path, dst: &Path| {
            if src.parent() == dst.parent() {
                std::fs::write(dst, b"another's").unwrap();
            }
            across(src, dst)
        };
        let error = JobMoves::of(7)
            .move_file_using(&src, &dst, meets)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(&dst).unwrap(), b"another's");
        assert_eq!(entries(&to), ["a.bin"]);
        assert_eq!(std::fs::read(&src).unwrap(), b"moved");

        // A name taken before the move makes no copy at all.
        let error = JobMoves::of(7)
            .move_file_using(&src, &dst, across)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(entries(&to), ["a.bin"]);

        // Any other failure of the last move removes the copy too.
        std::fs::remove_file(&dst).unwrap();
        let refused = |src: &Path, dst: &Path| {
            if src.parent() == dst.parent() {
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            } else {
                across(src, dst)
            }
        };
        let error = JobMoves::of(7)
            .move_file_using(&src, &dst, refused)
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
            .move_file_using(&src, &dir.path().join("to/a.bin"), across)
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
            .move_file_using(&src, &to.join("a.bin"), across)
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
            .move_file_using(&from.join("a.bin"), &to.join("a.bin"), across)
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
        let path = Path::new("payload.bin");
        for kind in [io::ErrorKind::Unsupported, io::ErrorKind::PermissionDenied] {
            apply_metadata_change(path, "mode", Err(io::Error::from(kind))).unwrap();
        }
        for kind in [
            io::ErrorKind::NotFound,
            io::ErrorKind::StorageFull,
            io::ErrorKind::InvalidData,
        ] {
            let error =
                apply_metadata_change(path, "mode", Err(io::Error::from(kind))).unwrap_err();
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
                Path::new("payload.bin"),
                "ownership",
                Err(io::Error::from_raw_os_error(errno)),
            )
            .unwrap();
        }
        let error = apply_metadata_change(
            Path::new("payload.bin"),
            "ownership",
            Err(io::Error::from_raw_os_error(libc::EIO)),
        )
        .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EIO));
    }

    #[test]
    fn path_equivalence_matches_platform_case_rules() {
        let left = Path::new("A/B.RAR");
        let right = Path::new("a\\b.rar");

        #[cfg(windows)]
        assert!(paths_equivalent_for_placement(left, right));
        #[cfg(not(windows))]
        assert!(!paths_equivalent_for_placement(left, right));
    }

    #[test]
    fn rename_no_overwrite_rejects_existing_destination() {
        let temp = tempfile::tempdir().unwrap();
        let src = temp.path().join("src.bin");
        let dst = temp.path().join("dst.bin");
        std::fs::write(&src, b"source").unwrap();
        std::fs::write(&dst, b"dest").unwrap();

        let error = rename_no_overwrite(&src, &dst).unwrap_err();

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

        rename_no_overwrite(&src, &dst).unwrap();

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

        rename_no_overwrite(&src, &dst).unwrap();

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

        let error = rename_no_overwrite(&src, &dst).unwrap_err();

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
    fn refuse<const ERRNO: i32>(_: &std::ffi::CStr, _: &std::ffi::CStr) -> io::Result<()> {
        Err(io::Error::from_raw_os_error(ERRNO))
    }

    // A step as a mount that refuses it answers.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn step_refused<const ERRNO: i32>(_: &Path, _: &Path) -> io::Result<()> {
        Err(io::Error::from_raw_os_error(ERRNO))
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
        fn another_took_the_name(_: &Path, dst: &Path) -> io::Result<()> {
            // Made before the reservation goes, so it is a file of its own.
            let theirs = dst.with_extension("theirs");
            std::fs::write(&theirs, b"")?;
            std::fs::rename(&theirs, dst)?;
            Err(io::Error::from_raw_os_error(libc::EIO))
        }
        fn another_wrote_into_it(_: &Path, dst: &Path) -> io::Result<()> {
            std::fs::write(dst, b"theirs")?;
            Err(io::Error::from_raw_os_error(libc::EIO))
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
                link: |src, dst| std::fs::hard_link(src, dst),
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
                rename: |_, _| panic!("a rename across filesystems"),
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

        normalize_extracted_tree(&root).unwrap();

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

        normalize_extracted_tree(&root).unwrap();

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

        normalize_extracted_tree(&root).unwrap();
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

        normalize_extracted_tree(&root).unwrap();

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

        normalize_extracted_tree(&root).unwrap();

        for path in [&root, &dir, &file] {
            let metadata = std::fs::symlink_metadata(path).unwrap();
            assert_eq!((metadata.uid(), metadata.gid()), (uid, gid), "{path:?}");
        }
    }
}
