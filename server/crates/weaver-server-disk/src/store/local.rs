// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// This machine's own filesystems, through the standard library and the
// platform's calls.
//
// disk-guard: the one module that calls the filesystem for the rest.

use std::fs::{self, File, Metadata, OpenOptions, Permissions};
#[cfg(unix)]
use std::io::IoSlice;
use std::io::{self, IoSliceMut, Read};
use std::path::{Path, PathBuf};

use cap_fs_ext::{DirExt, FollowSymlinks, OpenOptionsFollowExt};
use cap_std::ambient_authority;
use cap_std::fs::Dir;

#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    GetFileInformationByHandle,
};

use super::backend::{
    Backend, CacheHint, EntryKind, EntryLook, FileId, Folder, Handle, HeldBy, HintAnswer, LinkTo,
    Listed, ListedEntry, Listing, Look, OpenMode, Owner, Stat, Synced, Walk,
};
use super::error::{self, Result};
use super::folder::Names;
use super::location::{Location, LocationRef};
use super::mapping::Mapping;
use super::space::{self, Space};

pub(crate) struct LocalBackend;

// `full`, or the plainest sync there is where the filesystem has no full one.
fn sync_file(file: &File, full: impl Fn(&File) -> io::Result<()>) -> Result<Synced> {
    synced(&[
        &|| full(file),
        // The standard library's syncs ask macOS to empty the disk's own
        // cache, which a network or FUSE mount may refuse where it still
        // takes a plain one.
        #[cfg(target_os = "macos")]
        &|| plain_sync(file),
    ])
}

#[cfg(target_os = "macos")]
fn plain_sync(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    loop {
        // SAFETY: `file` holds the descriptor open for the call.
        if unsafe { libc::fsync(file.as_raw_fd()) } == 0 {
            return Ok(());
        }
        let error = io::Error::last_os_error();
        if error.kind() != io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

// The first of `ways` the filesystem has. Any other failure is one.
fn synced(ways: &[&dyn Fn() -> io::Result<()>]) -> Result<Synced> {
    for way in ways {
        match way() {
            Ok(()) => return Ok(Synced::Durable),
            Err(error) if error::has_no_sync(&error) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(Synced::Unconfirmed)
}

// The path of `at`: only locations on this machine are asked about here.
fn path<'a>(at: impl Into<LocationRef<'a>>) -> Result<&'a Path> {
    Ok(at.into().on_this_machine()?)
}

// What of a removed entry is cleared of the read-only attribute: the entry
// itself, or all in it too.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reach {
    Entry,
    Tree,
}

// Windows refuses to remove an entry that has the read-only attribute.
// `remove` is tried first, and only a refusal has `clear` clear it, which
// says of which entries, for one more try. When that fails too, `set` sets it
// again on those: a folder that is not empty keeps it.
fn removing(
    remove: impl Fn() -> io::Result<()>,
    clear: impl FnOnce() -> Vec<PathBuf>,
    set: impl FnOnce(&[PathBuf]),
) -> io::Result<()> {
    let refused = match remove() {
        Err(error) if error.kind() == io::ErrorKind::PermissionDenied => error,
        done => return done,
    };
    let cleared = clear();
    if cleared.is_empty() {
        return Err(refused);
    }
    remove().inspect_err(|_| set(&cleared))
}

// `at` removed by `remove`, read-only or not.
fn remove_at<'a>(
    at: &'a Path,
    reach: Reach,
    remove: impl Fn(&'a Path) -> io::Result<()>,
) -> Result<()> {
    Ok(removing(
        || remove(at),
        || read_only::clear_at(at, reach),
        |cleared| read_only::set_at(at, cleared),
    )?)
}

// The same of `name` in `folder`.
fn remove_in<'a>(
    folder: &'a Dir,
    name: &'a Path,
    reach: Reach,
    remove: impl Fn(&'a Dir, &'a Path) -> io::Result<()>,
) -> Result<()> {
    Ok(removing(
        || remove(folder, name),
        || read_only::clear(folder, name, reach),
        |cleared| read_only::set(folder, cleared),
    )?)
}

// The read-only attribute of entries, each by its path under a folder.
#[cfg(windows)]
mod read_only {
    use std::os::windows::io::AsRawHandle;

    use cap_std::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL, FILE_ATTRIBUTE_READONLY,
        FILE_ATTRIBUTE_REPARSE_POINT, FILE_BASIC_INFO, FILE_READ_ATTRIBUTES, FILE_WRITE_ATTRIBUTES,
        FileBasicInfo, SetFileInformationByHandle,
    };

    use super::*;

    // Clears it of `name` in `folder`, and of all under it for a tree; those
    // that had it. One it cannot be cleared of is left out: the removal is
    // refused for it again.
    pub(super) fn clear(folder: &Dir, name: &Path, reach: Reach) -> Vec<PathBuf> {
        let mut cleared = Vec::new();
        let mut pending = vec![name.to_path_buf()];
        while let Some(at) = pending.pop() {
            let Ok(found) = change(folder, &at, false) else {
                continue;
            };
            if reach == Reach::Tree
                && found.is_folder
                && let Ok(entries) = folder
                    .open_dir_nofollow(&at)
                    .and_then(|inside| inside.entries())
            {
                pending.extend(entries.flatten().map(|entry| at.join(entry.file_name())));
            }
            if found.changed {
                cleared.push(at);
            }
        }
        cleared
    }

    // Sets it on each of `cleared` that is still there.
    pub(super) fn set(folder: &Dir, cleared: &[PathBuf]) {
        for at in cleared {
            match change(folder, at, true) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => {
                    tracing::warn!(%error, "an entry that was not removed is no longer read-only");
                }
                Ok(_) | Err(_) => {}
            }
        }
    }

    // `clear` of the entry at `at`, by its path under the folder it is in.
    pub(super) fn clear_at(at: &Path, reach: Reach) -> Vec<PathBuf> {
        match placed(at) {
            Ok((folder, name)) => clear(&folder, name, reach),
            Err(_) => Vec::new(),
        }
    }

    pub(super) fn set_at(at: &Path, cleared: &[PathBuf]) {
        match placed(at) {
            Ok((folder, _)) => set(&folder, cleared),
            Err(error) => {
                tracing::warn!(%error, "an entry that was not removed is no longer read-only");
            }
        }
    }

    // The folder `at` is in, and its name there.
    fn placed(at: &Path) -> io::Result<(Dir, &Path)> {
        let (Some(parent), Some(name)) = (at.parent(), at.file_name()) else {
            return Err(io::ErrorKind::InvalidInput.into());
        };
        let parent = match parent.as_os_str().is_empty() {
            true => Path::new("."),
            false => parent,
        };
        let folder = Dir::open_ambient_dir(parent, ambient_authority())?;
        Ok((folder, Path::new(name)))
    }

    struct Found {
        is_folder: bool,
        changed: bool,
    }

    // Sets or clears it on the entry itself, by one handle: a link is opened
    // as the link it is, and left alone.
    fn change(folder: &Dir, at: &Path, read_only: bool) -> io::Result<Found> {
        let mut options = cap_std::fs::OpenOptions::new();
        options
            .access_mode(FILE_READ_ATTRIBUTES | FILE_WRITE_ATTRIBUTES)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .follow(FollowSymlinks::No);
        let entry = folder.open_with(at, &options)?.into_std();
        let held = handle_information(&entry)?.dwFileAttributes;
        let is_link = held & FILE_ATTRIBUTE_REPARSE_POINT != 0;
        let is_folder = held & FILE_ATTRIBUTE_DIRECTORY != 0 && !is_link;
        if is_link || (held & FILE_ATTRIBUTE_READONLY != 0) == read_only {
            return Ok(Found {
                is_folder,
                changed: false,
            });
        }
        let info = FILE_BASIC_INFO {
            // A time of zero is left as it is, and so are attributes of zero:
            // an entry with none has the one that says so.
            FileAttributes: match held ^ FILE_ATTRIBUTE_READONLY {
                0 => FILE_ATTRIBUTE_NORMAL,
                attributes => attributes,
            },
            ..Default::default()
        };
        // SAFETY: the handle is open for as long as `entry` lives, and `info`
        // is what the call reads for `FileBasicInfo`, of the size given.
        let done = unsafe {
            SetFileInformationByHandle(
                entry.as_raw_handle(),
                FileBasicInfo,
                std::ptr::from_ref(&info).cast(),
                size_of::<FILE_BASIC_INFO>() as u32,
            )
        };
        if done == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Found {
            is_folder,
            changed: true,
        })
    }
}

// Elsewhere what may be removed is told by the folder it is in, and nothing
// is changed for a removal that was refused.
#[cfg(not(windows))]
mod read_only {
    use super::*;

    pub(super) fn clear(_folder: &Dir, _name: &Path, _reach: Reach) -> Vec<PathBuf> {
        Vec::new()
    }

    pub(super) fn set(_folder: &Dir, _cleared: &[PathBuf]) {}

    pub(super) fn clear_at(_at: &Path, _reach: Reach) -> Vec<PathBuf> {
        Vec::new()
    }

    pub(super) fn set_at(_at: &Path, _cleared: &[PathBuf]) {}
}

pub(super) fn kind_of(kind: fs::FileType) -> EntryKind {
    if kind.is_file() {
        EntryKind::File
    } else if kind.is_dir() {
        EntryKind::Folder
    } else if kind.is_symlink() {
        EntryKind::Link
    } else {
        EntryKind::Other
    }
}

// A look at a listed entry itself. On Windows the listing holds one, whose
// length and times may be behind those of a file that is open or has a second
// name: the entry is looked at there.
pub(super) fn entry_stat(entry: &fs::DirEntry) -> Result<Stat> {
    #[cfg(windows)]
    let found = fs::symlink_metadata(entry.path());
    #[cfg(not(windows))]
    let found = entry.metadata();
    Ok(stat_of(&found?))
}

fn stat_of(metadata: &Metadata) -> Stat {
    #[cfg(unix)]
    let (id, owner, allocated) = {
        use std::os::unix::fs::MetadataExt;
        (
            Some(FileId {
                volume: metadata.dev(),
                file: metadata.ino(),
            }),
            Some(Owner {
                user: metadata.uid(),
                group: metadata.gid(),
            }),
            // Counted in units of 512 bytes whatever the block size.
            Some(metadata.blocks().saturating_mul(512)),
        )
    };
    #[cfg(not(unix))]
    let (id, owner, allocated) = (None, None, None);
    // Junctions and volume mount points redirect a traversal just as a
    // symbolic link does, and the kind of an entry does not tell them: the
    // attribute itself does.
    #[cfg(windows)]
    let redirects = {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;
        metadata.file_type().is_symlink()
            || metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
    };
    #[cfg(not(windows))]
    let redirects = metadata.file_type().is_symlink();
    Stat {
        kind: kind_of(metadata.file_type()),
        len: metadata.len(),
        permissions: Some(metadata.permissions()),
        id,
        owner,
        allocated,
        modified: metadata.modified().ok(),
        accessed: metadata.accessed().ok(),
        created: metadata.created().ok(),
        redirects,
    }
}

impl Backend for LocalBackend {
    fn stat(&self, at: LocationRef<'_>) -> Result<Stat> {
        Ok(stat_of(&fs::metadata(path(at)?)?))
    }

    fn stat_entry(&self, at: LocationRef<'_>) -> Result<Stat> {
        Ok(stat_of(&fs::symlink_metadata(path(at)?)?))
    }

    fn exists(&self, at: &Location) -> Result<bool> {
        Ok(fs::exists(path(at)?)?)
    }

    #[cfg(unix)]
    fn identity(&self, at: LocationRef<'_>) -> Result<FileId> {
        self.stat_entry(at)?
            .id
            .ok_or_else(|| io::Error::from(io::ErrorKind::Unsupported).into())
    }

    // A look carries no id here: the entry is opened, a folder too.
    #[cfg(windows)]
    fn identity(&self, at: LocationRef<'_>) -> Result<FileId> {
        use std::os::windows::fs::OpenOptionsExt;
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path(at)?)?;
        file.identity()
    }

    #[cfg(not(any(unix, windows)))]
    fn identity(&self, _at: LocationRef<'_>) -> Result<FileId> {
        Ok(FileId { volume: 0, file: 0 })
    }

    #[cfg(not(windows))]
    fn entry_identity(&self, at: &Location) -> Result<FileId> {
        self.identity(at.into())
    }

    // One open elsewhere still answers: no access is asked for.
    #[cfg(windows)]
    fn entry_identity(&self, at: &Location) -> Result<FileId> {
        use std::os::windows::fs::OpenOptionsExt;
        let file = OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path(at)?)?;
        file.identity()
    }

    fn space(&self, at: LocationRef<'_>) -> Result<Space> {
        Ok(space::of(path(at)?)?)
    }

    fn list(&self, at: LocationRef<'_>) -> Result<Listing> {
        let entries = fs::read_dir(path(at)?)?;
        Ok(Box::new(
            entries.map(|entry| Ok(Listed(ListedEntry::Local(entry?)))),
        ))
    }

    fn create_dir_all(&self, at: LocationRef<'_>) -> Result<()> {
        Ok(fs::create_dir_all(path(at)?)?)
    }

    fn create_dir(&self, at: &Location) -> Result<()> {
        Ok(fs::create_dir(path(at)?)?)
    }

    fn remove_dir(&self, at: LocationRef<'_>) -> Result<()> {
        remove_at(path(at)?, Reach::Entry, fs::remove_dir)
    }

    fn remove_dir_all(&self, at: &Location) -> Result<()> {
        remove_at(path(at)?, Reach::Tree, fs::remove_dir_all)
    }

    fn remove_file(&self, at: &Location) -> Result<()> {
        remove_at(path(at)?, Reach::Entry, fs::remove_file)
    }

    fn rename(&self, from: &Location, to: &Location) -> Result<()> {
        Ok(fs::rename(path(from)?, path(to)?)?)
    }

    fn rename_no_replace(&self, from: &Location, to: &Location) -> Result<()> {
        rename_no_replace(path(from)?, path(to)?)
    }

    fn copy(&self, from: &Location, to: &Location) -> Result<()> {
        fs::copy(path(from)?, path(to)?)?;
        Ok(())
    }

    fn hard_link(&self, from: &Location, to: &Location) -> Result<()> {
        fs::hard_link(path(from)?, path(to)?)
            .map_err(|source| error::hard_link(source, cfg!(target_os = "android")))
    }

    #[cfg(unix)]
    fn symlink(&self, target: &Path, at: &Location, _to: LinkTo) -> Result<()> {
        Ok(std::os::unix::fs::symlink(target, path(at)?)?)
    }

    #[cfg(windows)]
    fn symlink(&self, target: &Path, at: &Location, to: LinkTo) -> Result<()> {
        Ok(match to {
            LinkTo::Folder => std::os::windows::fs::symlink_dir(target, path(at)?),
            LinkTo::File => std::os::windows::fs::symlink_file(target, path(at)?),
        }?)
    }

    #[cfg(not(any(unix, windows)))]
    fn symlink(&self, _target: &Path, _at: &Location, _to: LinkTo) -> Result<()> {
        Err(io::Error::new(io::ErrorKind::Unsupported, error::StoreFault::NoSymlink).into())
    }

    fn read_link(&self, at: &Location) -> Result<PathBuf> {
        Ok(fs::read_link(path(at)?)?)
    }

    fn canonicalize(&self, at: LocationRef<'_>) -> Result<Location> {
        Ok(Location::local(fs::canonicalize(path(at)?)?))
    }

    fn set_permissions(&self, at: &Location, permissions: Permissions) -> Result<()> {
        Ok(fs::set_permissions(path(at)?, permissions)?)
    }

    #[cfg(unix)]
    fn set_owner(&self, at: &Location, owner: Owner) -> Result<()> {
        Ok(std::os::unix::fs::lchown(
            path(at)?,
            Some(owner.user),
            Some(owner.group),
        )?)
    }

    #[cfg(not(unix))]
    fn set_owner(&self, _at: &Location, _owner: Owner) -> Result<()> {
        Err(io::Error::from(io::ErrorKind::Unsupported).into())
    }

    fn sync(&self, at: &Location) -> Result<Synced> {
        let at = path(at)?;
        let mut options = OpenOptions::new();
        options.read(true);
        // Windows refuses to flush a file through a read-only handle, and
        // opens no folder this way: a folder's entries have no sync there.
        #[cfg(windows)]
        {
            if fs::metadata(at)?.is_dir() {
                return Ok(Synced::Unconfirmed);
            }
            options.write(true);
        }
        sync_file(&options.open(at)?, File::sync_all)
    }

    fn open(&self, at: &Location, mode: OpenMode) -> Result<Box<dyn Handle>> {
        let mut options = OpenOptions::new();
        match mode {
            OpenMode::Read => options.read(true),
            OpenMode::ReadNoWait => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options.custom_flags(libc::O_NONBLOCK);
                }
                options.read(true)
            }
            OpenMode::Existing => options.read(true).write(true),
            OpenMode::CreateNew => options.write(true).create_new(true),
            OpenMode::CreateNewPrivate => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    options
                        .mode(0o600)
                        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
                }
                options.read(true).write(true).create_new(true)
            }
            OpenMode::ReadWrite => options.read(true).write(true).create(true).truncate(false),
            OpenMode::Replace => options.write(true).create(true).truncate(true),
        };
        Ok(Box::new(options.open(path(at)?)?))
    }

    fn open_folder(&self, at: &Location) -> Result<Box<dyn Folder>> {
        let dir = Dir::open_ambient_dir(path(at)?, ambient_authority())?;
        Ok(Box::new(LocalFolder(dir)))
    }

    fn adopt(&self, file: File) -> Box<dyn Handle> {
        Box::new(file)
    }
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn rename_no_replace(from: &Path, to: &Path) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    // Below the Android release that allows the call it is never made: the
    // answer is that it is not offered.
    #[cfg(target_os = "android")]
    if !weaver_server_base::runtime::android_api::renameat2_allowed() {
        return Err(error::exclusive_rename(io::Error::from_raw_os_error(
            libc::ENOSYS,
        )));
    }
    let path = |path: &Path| {
        std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|_| io::Error::from(PathHasNul))
    };
    let (from, to) = (path(from)?, path(to)?);
    // The raw syscall rather than the libc wrapper: musl's static libc has
    // no renameat2 symbol, so the portable release binary cannot link it.
    // SAFETY: both names are NUL-terminated and outlive the call.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            from.as_ptr(),
            libc::AT_FDCWD,
            to.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    // SAFETY: both names are NUL-terminated and outlive the call.
    #[cfg(target_os = "macos")]
    let result = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
    if result == 0 {
        Ok(())
    } else {
        Err(error::exclusive_rename(io::Error::last_os_error()))
    }
}

// A name the system's call cannot be given.
#[cfg(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    windows
))]
#[derive(Debug, thiserror::Error)]
#[error("path contains NUL")]
struct PathHasNul;

#[cfg(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    windows
))]
impl From<PathHasNul> for io::Error {
    fn from(fault: PathHasNul) -> Self {
        Self::new(io::ErrorKind::InvalidInput, fault)
    }
}

#[cfg(windows)]
fn wide(path: &Path) -> io::Result<Vec<u16>> {
    use std::os::windows::ffi::OsStrExt;
    let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
    if wide.contains(&0) {
        return Err(PathHasNul.into());
    }
    wide.push(0);
    Ok(wide)
}

// Where the open `file` is now.
#[cfg(windows)]
fn path_of_handle(file: &impl std::os::windows::io::AsRawHandle) -> io::Result<PathBuf> {
    use std::os::windows::ffi::OsStringExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_NAME_NORMALIZED, GetFinalPathNameByHandleW,
    };
    let mut buffer = vec![0u16; 512];
    loop {
        let room = u32::try_from(buffer.len()).unwrap_or(u32::MAX);
        // SAFETY: the handle is open for as long as `file` is borrowed, and
        // the call writes at most `room` units into `buffer`, which is that
        // long.
        let len = unsafe {
            GetFinalPathNameByHandleW(
                file.as_raw_handle() as _,
                buffer.as_mut_ptr(),
                room,
                FILE_NAME_NORMALIZED,
            )
        };
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        // The length of the name, or the room it needs.
        let len = len as usize;
        if let Some(name) = buffer.get(..len).filter(|_| len < buffer.len()) {
            return Ok(std::ffi::OsString::from_wide(name).into());
        }
        buffer.resize(len.saturating_add(1), 0);
    }
}

// `MoveFileExW` without `MOVEFILE_COPY_ALLOWED` or
// `MOVEFILE_REPLACE_EXISTING`: it never copies and never replaces.
#[cfg(windows)]
fn rename_no_replace(from: &Path, to: &Path) -> Result<()> {
    use windows_sys::Win32::Storage::FileSystem::{MOVEFILE_WRITE_THROUGH, MoveFileExW};
    let (from, to) = (wide(from)?, wide(to)?);
    // SAFETY: both names are NUL-terminated and outlive the call.
    if unsafe { MoveFileExW(from.as_ptr(), to.as_ptr(), MOVEFILE_WRITE_THROUGH) } != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error().into())
    }
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    windows
)))]
fn rename_no_replace(_from: &Path, _to: &Path) -> Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        error::StoreFault::NoExclusiveMove,
    )
    .into())
}

#[cfg(windows)]
fn handle_information(file: &File) -> Result<BY_HANDLE_FILE_INFORMATION> {
    use std::os::windows::io::AsRawHandle;
    let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::zeroed();
    // SAFETY: the handle is open for as long as `file` is borrowed, and
    // `info` is as large as the call writes.
    if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) } == 0 {
        return Err(io::Error::last_os_error().into());
    }
    // SAFETY: zeroed is a valid value, and the call filled it.
    Ok(unsafe { info.assume_init() })
}

impl Handle for File {
    #[cfg(unix)]
    fn read_at(&self, offset: u64, out: &mut [u8]) -> Result<usize> {
        Ok(std::os::unix::fs::FileExt::read_at(self, out, offset)?)
    }

    #[cfg(windows)]
    fn read_at(&self, offset: u64, out: &mut [u8]) -> Result<usize> {
        Ok(std::os::windows::fs::FileExt::seek_read(self, out, offset)?)
    }

    fn read_vectored_at(&self, offset: u64, out: &mut [IoSliceMut<'_>]) -> Result<usize> {
        // `off_t` is 32 bits on some 32-bit targets: past it, and where there
        // is no such call, one buffer is read.
        #[cfg(unix)]
        {
            use std::os::fd::AsRawFd;
            let total: u64 = out.iter().map(|buf| buf.len() as u64).sum();
            if libc::off_t::try_from(offset.saturating_add(total)).is_ok() {
                let at = libc::off_t::try_from(offset).map_err(io::Error::other)?;
                let count = libc::c_int::try_from(out.len()).map_err(io::Error::other)?;
                // SAFETY: the descriptor is open for as long as `self` is
                // borrowed, and an `IoSliceMut` is an `iovec` by its own
                // promise; `out` holds `count` of them, borrowed for the call.
                let read =
                    unsafe { libc::preadv(self.as_raw_fd(), out.as_ptr().cast(), count, at) };
                return Ok(usize::try_from(read).map_err(|_| io::Error::last_os_error())?);
            }
        }
        match out.iter_mut().find(|buf| !buf.is_empty()) {
            Some(buf) => Handle::read_at(self, offset, buf),
            None => Ok(0),
        }
    }

    #[cfg(unix)]
    fn write_vectored_at(&self, offset: u64, bufs: &[IoSlice<'_>]) -> Result<usize> {
        use std::os::fd::AsRawFd;
        // More than one call takes are left for the next.
        let bufs = &bufs[..bufs.len().min(1024)];
        let total: u64 = bufs.iter().map(|buf| buf.len() as u64).sum();
        // As for `read_vectored_at`.
        if libc::off_t::try_from(offset.saturating_add(total)).is_ok() {
            let at = libc::off_t::try_from(offset).map_err(io::Error::other)?;
            let count = libc::c_int::try_from(bufs.len()).map_err(io::Error::other)?;
            // SAFETY: the descriptor is open for as long as `self` is
            // borrowed, and an `IoSlice` is an `iovec` by its own promise;
            // `bufs` holds `count` of them, borrowed for the call.
            let written =
                unsafe { libc::pwritev(self.as_raw_fd(), bufs.as_ptr().cast(), count, at) };
            return Ok(usize::try_from(written).map_err(|_| io::Error::last_os_error())?);
        }
        let Some(first) = bufs.iter().find(|buf| !buf.is_empty()) else {
            return Ok(0);
        };
        Handle::write_all_at(self, offset, first)?;
        Ok(first.len())
    }

    fn read_on(&self, most: u64) -> Result<Vec<u8>> {
        let mut file = self;
        // Read whole, the library sizes the one read by the file itself.
        if most == u64::MAX {
            let mut read = Vec::new();
            file.read_to_end(&mut read)?;
            return Ok(read);
        }
        // A pipe and a file the system makes up say no length.
        let len = self.metadata().map_or(0, |metadata| metadata.len());
        let mut read = Vec::new();
        read.try_reserve_exact(usize::try_from(len.min(most)).unwrap_or(0))
            .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
        Read::by_ref(&mut file).take(most).read_to_end(&mut read)?;
        Ok(read)
    }

    #[cfg(unix)]
    fn write_all_at(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        Ok(std::os::unix::fs::FileExt::write_all_at(
            self, bytes, offset,
        )?)
    }

    #[cfg(windows)]
    fn write_all_at(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        let mut written = 0;
        while written < bytes.len() {
            let wrote = std::os::windows::fs::FileExt::seek_write(
                self,
                &bytes[written..],
                offset + written as u64,
            )?;
            if wrote == 0 {
                return Err(io::Error::from(io::ErrorKind::WriteZero).into());
            }
            written += wrote;
        }
        Ok(())
    }

    fn set_len(&self, len: u64) -> Result<()> {
        Ok(File::set_len(self, len)?)
    }

    fn stat(&self) -> Result<Stat> {
        Ok(stat_of(&self.metadata()?))
    }

    #[cfg(unix)]
    fn identity(&self) -> Result<FileId> {
        Handle::stat(self)?
            .id
            .ok_or_else(|| io::Error::from(io::ErrorKind::Unsupported).into())
    }

    #[cfg(windows)]
    fn identity(&self) -> Result<FileId> {
        let info = handle_information(self)?;
        Ok(FileId {
            volume: u64::from(info.dwVolumeSerialNumber),
            file: (u64::from(info.nFileIndexHigh) << 32) | u64::from(info.nFileIndexLow),
        })
    }

    #[cfg(not(any(unix, windows)))]
    fn identity(&self) -> Result<FileId> {
        Err(io::Error::new(io::ErrorKind::Unsupported, error::StoreFault::NoIdentity).into())
    }

    #[cfg(unix)]
    fn links(&self) -> Result<Option<u64>> {
        use std::os::unix::fs::MetadataExt;
        Ok(Some(self.metadata()?.nlink()))
    }

    #[cfg(windows)]
    fn links(&self) -> Result<Option<u64>> {
        Ok(Some(u64::from(handle_information(self)?.nNumberOfLinks)))
    }

    #[cfg(not(any(unix, windows)))]
    fn links(&self) -> Result<Option<u64>> {
        Ok(None)
    }

    #[cfg(target_os = "macos")]
    fn clone_to(&self, to: &Location) -> Result<()> {
        let none = rustix::fs::CloneFlags::empty();
        rustix::fs::fclonefileat(self, rustix::fs::CWD, path(to)?, none)
            .map_err(|errno| error::hard_link(errno.into(), false))
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn clone_to(&self, to: &Location) -> Result<()> {
        let to = path(to)?;
        let made = OpenOptions::new().write(true).create_new(true).open(to)?;
        match rustix::fs::ioctl_ficlone(&made, self) {
            Ok(()) => Ok(()),
            Err(errno) => {
                drop(made);
                fs::remove_file(to)?;
                Err(error::hard_link(errno.into(), cfg!(target_os = "android")))
            }
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    fn clone_to(&self, _to: &Location) -> Result<()> {
        Err(io::Error::from(io::ErrorKind::Unsupported).into())
    }

    #[cfg(target_os = "macos")]
    fn clone_into(&self, folder: &dyn Folder, name: &Path) -> Result<()> {
        let folder = local_folder(folder)?;
        let none = rustix::fs::CloneFlags::empty();
        rustix::fs::fclonefileat(self, &folder.0, name, none)
            .map_err(|errno| error::hard_link(errno.into(), false))
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn clone_into(&self, folder: &dyn Folder, name: &Path) -> Result<()> {
        local_folder(folder)?.filled(name, |made| {
            rustix::fs::ioctl_ficlone(made, self)
                .map_err(|errno| error::hard_link(errno.into(), cfg!(target_os = "android")))
        })
    }

    // The standard library's copy of a file, between two open ones.
    #[cfg(target_os = "macos")]
    fn copy_into(&self, folder: &dyn Folder, name: &Path) -> Result<()> {
        use rustix::fs::CopyfileFlags;
        let held = local_folder(folder)?;
        plain_file(self)?;
        match self.clone_into(folder, name) {
            Ok(()) => return Ok(()),
            Err(error)
                if matches!(
                    error.cause(),
                    error::Cause::Unsupported | error::Cause::CrossDevice
                ) => {}
            Err(error) => return Err(error),
        }
        held.filled(name, |made| {
            let state = rustix::fs::copyfile_state_alloc().map_err(io::Error::from)?;
            // SAFETY: both files are open for the call, and the state was
            // made right above and is freed once, after it.
            let copied = unsafe {
                let copied = rustix::fs::fcopyfile(self, made, state, CopyfileFlags::ALL);
                let _ = rustix::fs::copyfile_state_free(state);
                copied
            };
            copied.map_err(|errno| io::Error::from(errno).into())
        })
    }

    #[cfg(not(any(target_os = "macos", windows)))]
    fn copy_into(&self, folder: &dyn Folder, name: &Path) -> Result<()> {
        let held = local_folder(folder)?;
        let permissions = plain_file(self)?;
        held.filled(name, |made| {
            made.set_permissions(permissions.clone())?;
            // Between two files the library asks the system to copy, where
            // it has a call for that.
            io::copy(&mut &*self, &mut &*made)?;
            Ok(())
        })
    }

    // The held folder cannot be renamed or replaced while it is open here,
    // so its path names it for the call.
    #[cfg(windows)]
    fn copy_into(&self, folder: &dyn Folder, name: &Path) -> Result<()> {
        use windows_sys::Win32::Storage::FileSystem::CopyFileW;
        let to = local_folder(folder)?.path_of(name)?;
        plain_file(self)?;
        let (from, to) = (wide(&path_of_handle(self)?)?, wide(&to)?);
        // SAFETY: both names are NUL-terminated and outlive the call.
        if unsafe { CopyFileW(from.as_ptr(), to.as_ptr(), 1) } != 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error().into())
        }
    }

    fn set_permissions(&self, permissions: Permissions) -> Result<()> {
        Ok(File::set_permissions(self, permissions)?)
    }

    // `FSCTL_SET_SPARSE` with no input buffer, which is the "make it sparse"
    // form (the optional `FILE_SET_SPARSE_BUFFER` only exists to turn it back
    // off).
    #[cfg(windows)]
    fn mark_sparse(&self) -> Result<()> {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::System::IO::DeviceIoControl;
        use windows_sys::Win32::System::Ioctl::FSCTL_SET_SPARSE;

        let mut returned: u32 = 0;
        // SAFETY: the handle is open for as long as `self` is borrowed, and
        // the call takes no buffer.
        let ok = unsafe {
            DeviceIoControl(
                self.as_raw_handle() as _,
                FSCTL_SET_SPARSE,
                std::ptr::null(),
                0,
                std::ptr::null_mut(),
                0,
                &mut returned,
                std::ptr::null_mut(),
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error().into());
        }
        Ok(())
    }

    // Unix files are sparse by writing past a hole, so there is nothing to
    // ask for.
    #[cfg(not(windows))]
    fn mark_sparse(&self) -> Result<()> {
        Ok(())
    }

    // A file that took the sparse mark makes holes, only such a file is
    // asked about, and no call is made.
    #[cfg(windows)]
    fn makes_holes(&self) -> Option<bool> {
        Some(true)
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn makes_holes(&self) -> Option<bool> {
        use std::os::fd::AsRawFd;

        // SAFETY: `fstatfs` fills a zeroed `libc::statfs` for an open
        // descriptor; the return code is checked before any field is read.
        let magic = unsafe {
            let mut stat: libc::statfs = std::mem::zeroed();
            if libc::fstatfs(self.as_raw_fd(), &mut stat) != 0 {
                return None;
            }
            (stat.f_type as u64) & 0xFFFF_FFFF
        };
        Some(crate::operations::disk::holes::linux_makes_holes(magic))
    }

    #[cfg(target_vendor = "apple")]
    fn makes_holes(&self) -> Option<bool> {
        use std::os::fd::AsRawFd;

        // SAFETY: as above; `f_fstypename` is a NUL-terminated array.
        let filesystem = unsafe {
            let mut stat: libc::statfs = std::mem::zeroed();
            if libc::fstatfs(self.as_raw_fd(), &mut stat) != 0 {
                return None;
            }
            crate::runtime::system_profile::FilesystemType::named(
                &std::ffi::CStr::from_ptr(stat.f_fstypename.as_ptr()).to_string_lossy(),
            )
        };
        Some(crate::operations::disk::holes::apple_makes_holes(
            &filesystem,
        ))
    }

    #[cfg(not(any(
        windows,
        target_os = "linux",
        target_os = "android",
        target_vendor = "apple"
    )))]
    fn makes_holes(&self) -> Option<bool> {
        Some(false)
    }

    fn hint(&self, hint: CacheHint, offset: u64, len: u64) -> Result<HintAnswer> {
        cache_hint(self, hint, offset, len)
    }

    // The native reservation: blocks the filesystem allocates now, never a
    // zero-filling fallback that some filesystems do not count as allocated.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn reserve(&self, len: u64) -> Result<()> {
        use std::os::fd::AsRawFd;
        let len = off(len)?;
        loop {
            // SAFETY: a valid open descriptor; mode 0 allocates and extends
            // the file to `len`.
            #[cfg(target_os = "android")]
            let done = unsafe { libc::fallocate64(self.as_raw_fd(), 0, 0, len) } == 0;
            #[cfg(not(target_os = "android"))]
            let done = unsafe { libc::fallocate(self.as_raw_fd(), 0, 0, len) } == 0;
            if done {
                return Ok(());
            }
            let source = io::Error::last_os_error();
            if source.kind() != io::ErrorKind::Interrupted {
                return Err(error::reserve_or_map(source));
            }
        }
    }

    #[cfg(target_os = "macos")]
    fn reserve(&self, len: u64) -> Result<()> {
        use std::os::fd::AsRawFd;
        let mut store = libc::fstore_t {
            fst_flags: libc::F_ALLOCATEALL,
            fst_posmode: libc::F_PEOFPOSMODE,
            fst_offset: 0,
            fst_length: off(len)?,
            fst_bytesalloc: 0,
        };
        // SAFETY: a valid open descriptor and a live fstore_t.
        if unsafe { libc::fcntl(self.as_raw_fd(), libc::F_PREALLOCATE, &mut store) } == -1 {
            return Err(error::reserve_or_map(io::Error::last_os_error()));
        }
        File::set_len(self, len).map_err(error::reserve_or_map)
    }

    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    fn reserve(&self, _len: u64) -> Result<()> {
        Err(io::Error::from(io::ErrorKind::Unsupported).into())
    }

    fn sync(&self) -> Result<Synced> {
        sync_file(self, File::sync_all)
    }

    fn sync_data(&self) -> Result<Synced> {
        sync_file(self, File::sync_data)
    }

    fn map(&self, len: usize) -> Result<Mapping> {
        #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
        {
            Mapping::of(self, len).map_err(error::reserve_or_map)
        }
        #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
        {
            Ok(Mapping::of(self, len)?)
        }
    }

    // A share over the network, on Linux: nowhere else was one seen to pile
    // up unwritten pages.
    #[cfg(target_os = "linux")]
    fn wants_write_out(&self) -> bool {
        crate::operations::disk::file_on_network(self)
    }

    #[cfg(not(target_os = "linux"))]
    fn wants_write_out(&self) -> bool {
        false
    }

    // One `sync_file_range` over the whole file with `WAIT_BEFORE | WRITE`.
    // It waits for no write-out it starts, and no metadata is written: no
    // byte is on disk because it returned.
    #[cfg(target_os = "linux")]
    fn start_write_out(&self) -> Result<()> {
        use std::os::fd::AsRawFd;

        // SAFETY: the descriptor is open for as long as `self` is borrowed;
        // an offset and length of zero name the whole file.
        let started = unsafe {
            libc::sync_file_range(
                self.as_raw_fd(),
                0,
                0,
                libc::SYNC_FILE_RANGE_WAIT_BEFORE | libc::SYNC_FILE_RANGE_WRITE,
            )
        };
        if started == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error().into())
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn start_write_out(&self) -> Result<()> {
        Err(io::Error::from(io::ErrorKind::Unsupported).into())
    }

    fn into_local(self: Box<Self>) -> Option<File> {
        Some(*self)
    }
}

// Android's `off_t` is 32 bits on 32-bit targets; its 64-bit calls are used
// there so a window past 2 GiB is not refused for the type alone.
#[cfg(target_os = "android")]
type Off = libc::off64_t;
#[cfg(any(target_os = "linux", target_os = "macos"))]
type Off = libc::off_t;

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn off(len: u64) -> io::Result<Off> {
    Off::try_from(len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            error::StoreFault::WindowTooLarge,
        )
    })
}

// The advice call with offsets of 64 bits, as above: a file past 2 GiB must
// still be advised.
#[cfg(target_os = "linux")]
use libc::posix_fadvise;
#[cfg(target_os = "android")]
use libc::posix_fadvise64 as posix_fadvise;

#[cfg(any(target_os = "linux", target_os = "android"))]
fn cache_hint(file: &File, hint: CacheHint, offset: u64, len: u64) -> Result<HintAnswer> {
    use std::os::fd::AsRawFd;

    let offset = Off::try_from(offset).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, error::StoreFault::AdviceOffset)
    })?;
    let len = Off::try_from(len).map_err(|_| {
        io::Error::new(io::ErrorKind::InvalidInput, error::StoreFault::AdviceLength)
    })?;
    let advice = match hint {
        CacheHint::Sequential => libc::POSIX_FADV_SEQUENTIAL,
        CacheHint::WillNeed => libc::POSIX_FADV_WILLNEED,
        CacheHint::DontNeed => libc::POSIX_FADV_DONTNEED,
    };
    // SAFETY: the descriptor is open for as long as `file` is borrowed, and
    // the call reads no memory of ours.
    let rc = unsafe { posix_fadvise(file.as_raw_fd(), offset, len, advice) };
    if rc == 0 {
        Ok(HintAnswer::Taken)
    } else {
        Err(io::Error::from_raw_os_error(rc).into())
    }
}

#[cfg(target_os = "macos")]
fn cache_hint(file: &File, hint: CacheHint, offset: u64, len: u64) -> Result<HintAnswer> {
    use std::os::fd::AsRawFd;

    match hint {
        CacheHint::Sequential | CacheHint::DontNeed => Ok(HintAnswer::NotOffered),
        CacheHint::WillNeed => {
            let overflow = |_| io::Error::from(io::ErrorKind::InvalidInput);
            let advice = libc::radvisory {
                ra_offset: libc::off_t::try_from(offset).map_err(overflow)?,
                ra_count: libc::c_int::try_from(len.min(libc::c_int::MAX as u64))
                    .map_err(overflow)?,
            };
            // SAFETY: the descriptor is open for as long as `file` is
            // borrowed, and `advice` outlives the call, which only reads it.
            if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_RDADVISE, &advice) } == -1 {
                return Err(io::Error::last_os_error().into());
            }
            Ok(HintAnswer::Taken)
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
fn cache_hint(_file: &File, _hint: CacheHint, _offset: u64, _len: u64) -> Result<HintAnswer> {
    Ok(HintAnswer::NotOffered)
}

// A handle on a folder that resolves names one part at a time
// (`operations::disk::beneath`).
pub(crate) struct LocalFolder(Dir);

// `folder` where this machine's own filesystems hold it.
fn local_folder(folder: &dyn Folder) -> Result<&LocalFolder> {
    match folder.held_by() {
        HeldBy::Local(folder) => Ok(folder),
        HeldBy::Share(_) => Err(io::Error::from(io::ErrorKind::CrossesDevices).into()),
    }
}

// The permissions of a file that is one: a folder or a pipe has no bytes to
// copy.
fn plain_file(file: &File) -> Result<Permissions> {
    let found = file.metadata()?;
    match found.is_file() {
        true => Ok(found.permissions()),
        false => Err(io::Error::from(io::ErrorKind::InvalidInput).into()),
    }
}

impl LocalFolder {
    // The entry `name` made new and filled by `fill`; taken away again where
    // that fails, if it is still the one made.
    #[cfg(not(windows))]
    fn filled(&self, name: &Path, fill: impl FnOnce(&File) -> Result<()>) -> Result<()> {
        let mut options = cap_std::fs::OpenOptions::new();
        options
            .write(true)
            .create_new(true)
            .follow(FollowSymlinks::No);
        let made = self.0.open_with(name, &options)?.into_std();
        let filled = fill(&made);
        if filled.is_err() {
            let own = Handle::identity(&made).ok();
            drop(made);
            if own.is_some() && self.entry(name).ok().and_then(|found| found.id) == own {
                let _ = self.0.remove_file(name);
            }
        }
        filled
    }

    // The path of an entry. Windows renames no folder that is held open, so
    // it stays the entry's while this is.
    #[cfg(windows)]
    fn path_of(&self, name: &Path) -> io::Result<PathBuf> {
        Ok(path_of_handle(&self.0)?.join(name))
    }
}

impl Folder for LocalFolder {
    fn open(&self, name: &Path, mode: OpenMode) -> std::result::Result<Box<dyn Handle>, Walk> {
        let mut options = cap_std::fs::OpenOptions::new();
        match mode {
            OpenMode::Read => options.read(true),
            OpenMode::ReadWrite => options.read(true).write(true).create(true).truncate(false),
            // Asked by no one under a folder's handle.
            OpenMode::ReadNoWait
            | OpenMode::Existing
            | OpenMode::CreateNew
            | OpenMode::CreateNewPrivate
            | OpenMode::Replace => {
                return Err(walk(io::ErrorKind::Unsupported.into()));
            }
        };
        let file = self.0.open_with(name, &options).map_err(walk)?;
        Ok(Box::new(file.into_std()))
    }

    fn look(&self, name: &Path) -> std::result::Result<Look, Walk> {
        let found = self.0.metadata(name).map_err(walk)?;
        Ok(Look {
            is_file: found.is_file(),
            len: found.len(),
            modified: found
                .modified()
                .ok()
                .map(cap_std::time::SystemTime::into_std),
        })
    }

    fn create_dir_all(&self, name: &Path) -> std::result::Result<(), Walk> {
        self.0.create_dir_all(name).map_err(walk)
    }

    // Asked of the open handle, on every platform that opens one.
    fn identity(&self) -> Result<Option<FileId>> {
        use cap_fs_ext::MetadataExt;
        let found = self.0.dir_metadata()?;
        Ok(Some(FileId {
            volume: found.dev(),
            file: found.ino(),
        }))
    }

    fn entry(&self, name: &Path) -> Result<EntryLook> {
        use cap_fs_ext::MetadataExt;
        let found = self.0.symlink_metadata(name)?;
        let kind = found.file_type();
        Ok(EntryLook {
            kind: if kind.is_file() {
                EntryKind::File
            } else if kind.is_dir() {
                EntryKind::Folder
            } else if kind.is_symlink() {
                EntryKind::Link
            } else {
                EntryKind::Other
            },
            id: Some(FileId {
                volume: found.dev(),
                file: found.ino(),
            }),
        })
    }

    fn names(&self) -> Result<Names> {
        let entries = self.0.entries()?;
        Ok(Box::new(entries.map(|entry| Ok(entry?.file_name()))))
    }

    fn entry_folder(&self, name: &Path) -> Result<Box<dyn Folder>> {
        Ok(Box::new(LocalFolder(self.0.open_dir_nofollow(name)?)))
    }

    fn open_entry(&self, name: &Path) -> Result<Box<dyn Handle>> {
        let mut options = cap_std::fs::OpenOptions::new();
        options.read(true).follow(FollowSymlinks::No);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NONBLOCK);
        }
        Ok(Box::new(self.0.open_with(name, &options)?.into_std()))
    }

    fn create_entry(&self, name: &Path) -> Result<Box<dyn Handle>> {
        let mut options = cap_std::fs::OpenOptions::new();
        options
            .write(true)
            .create_new(true)
            .follow(FollowSymlinks::No);
        Ok(Box::new(self.0.open_with(name, &options)?.into_std()))
    }

    fn create_dir(&self, name: &Path) -> Result<()> {
        Ok(self.0.create_dir(name)?)
    }

    fn remove_file(&self, name: &Path) -> Result<()> {
        remove_in(&self.0, name, Reach::Entry, Dir::remove_file)
    }

    fn remove_dir(&self, name: &Path) -> Result<()> {
        remove_in(&self.0, name, Reach::Entry, Dir::remove_dir)
    }

    fn remove_dir_all(&self, name: &Path) -> Result<()> {
        remove_in(&self.0, name, Reach::Tree, Dir::remove_dir_all)
    }

    fn rename(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()> {
        Ok(self.0.rename(from, &local_folder(to)?.0, name)?)
    }

    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    fn rename_no_replace(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()> {
        // As for the call by path.
        #[cfg(target_os = "android")]
        if !weaver_server_base::runtime::android_api::renameat2_allowed() {
            return Err(error::exclusive_rename(io::Error::from_raw_os_error(
                libc::ENOSYS,
            )));
        }
        let never = rustix::fs::RenameFlags::NOREPLACE;
        rustix::fs::renameat_with(&self.0, from, &local_folder(to)?.0, name, never)
            .map_err(|errno| error::exclusive_rename(errno.into()))
    }

    #[cfg(windows)]
    fn rename_no_replace(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()> {
        let to = local_folder(to)?;
        rename_no_replace(&self.path_of(from)?, &to.path_of(name)?)
    }

    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        windows
    )))]
    fn rename_no_replace(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()> {
        local_folder(to)?;
        rename_no_replace(from, name)
    }

    fn hard_link(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()> {
        self.0
            .hard_link(from, &local_folder(to)?.0, name)
            .map_err(|source| error::hard_link(source, cfg!(target_os = "android")))
    }

    // The target as it is written, wherever it leads: it is not followed.
    fn read_link(&self, name: &Path) -> Result<PathBuf> {
        Ok(self.0.read_link_contents(name)?)
    }

    #[cfg(not(windows))]
    fn symlink(&self, target: &Path, name: &Path, _to: LinkTo) -> Result<()> {
        Ok(self.0.symlink_contents(target, name)?)
    }

    #[cfg(windows)]
    fn symlink(&self, target: &Path, name: &Path, to: LinkTo) -> Result<()> {
        let at = self.path_of(name)?;
        Ok(match to {
            LinkTo::Folder => std::os::windows::fs::symlink_dir(target, at),
            LinkTo::File => std::os::windows::fs::symlink_file(target, at),
        }?)
    }

    fn held_by(&self) -> HeldBy<'_> {
        HeldBy::Local(self)
    }

    fn remove_with_contents(self: Box<Self>) -> Result<()> {
        Ok(self.0.remove_open_dir_all()?)
    }
}

// The walk's refusal to leave the folder is told by the system as another
// device, and by the walk itself as a permission error it makes. The
// system's own refusal of permission carries its code and no made error.
fn walk(source: io::Error) -> Walk {
    let left = match source.kind() {
        io::ErrorKind::CrossesDevices => true,
        io::ErrorKind::PermissionDenied => source.get_ref().is_some(),
        _ => false,
    };
    match left {
        true => Walk::Outside,
        false => Walk::Failed(source.into()),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::store::Cause;

    // A name that leads out of the folder is told from a file the system
    // refuses, whatever either says in words.
    #[test]
    fn a_way_out_of_the_folder_is_told_from_a_refused_permission() {
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held");
        std::fs::create_dir(&held).unwrap();
        std::fs::write(dir.path().join("beside"), b"x").unwrap();
        let folder =
            LocalFolder(Dir::open_ambient_dir(&held, cap_std::ambient_authority()).unwrap());
        for name in ["../beside", "/beside"] {
            assert!(matches!(folder.look(name.as_ref()), Err(Walk::Outside)));
        }

        let made = io::Error::new(io::ErrorKind::PermissionDenied, "reworded");
        assert!(matches!(walk(made), Walk::Outside));
        assert!(matches!(
            walk(io::ErrorKind::CrossesDevices.into()),
            Walk::Outside
        ));
        #[cfg(unix)]
        let denied = io::Error::from_raw_os_error(libc::EACCES);
        // ERROR_ACCESS_DENIED.
        #[cfg(windows)]
        let denied = io::Error::from_raw_os_error(5);
        for denied in [denied, io::ErrorKind::PermissionDenied.into()] {
            let Walk::Failed(failed) = walk(denied) else {
                panic!("the system's refusal is not a way out");
            };
            assert_eq!(failed.cause(), Cause::Permission);
        }
    }

    // A removal refused for want of permission is made once more with the
    // read-only attribute cleared, and one refused again has it back.
    #[test]
    fn a_refused_removal_is_made_once_more_without_the_read_only_attribute() {
        let denied = || Err(io::Error::from(io::ErrorKind::PermissionDenied));
        let not_empty = || Err(io::Error::from(io::ErrorKind::DirectoryNotEmpty));
        // Each try's answer in turn and what clearing cleared; how it ended,
        // the tries made, and what was cleared and set again.
        type Try<'a> = &'a dyn Fn() -> io::Result<()>;
        let run = |tries: &[Try<'_>], marked: &[&str]| {
            let marked: Vec<PathBuf> = marked.iter().map(PathBuf::from).collect();
            let (made, cleared, restored) = (Cell::new(0), Cell::new(false), Cell::new(Vec::new()));
            let ended = removing(
                || {
                    made.set(made.get() + 1);
                    tries[made.get() - 1]()
                },
                || {
                    cleared.set(true);
                    marked.clone()
                },
                |entries| restored.set(entries.to_vec()),
            );
            let restored: Vec<PathBuf> = restored.take();
            (
                ended.map_err(|error| error.kind()),
                made.get(),
                cleared.get(),
                restored == marked && !restored.is_empty(),
            )
        };
        let (refused, full) = (
            Err(io::ErrorKind::PermissionDenied),
            Err(io::ErrorKind::DirectoryNotEmpty),
        );

        assert_eq!(run(&[&|| Ok(())], &["a"]), (Ok(()), 1, false, false));
        assert_eq!(run(&[&not_empty], &["a"]), (full, 1, false, false));
        assert_eq!(run(&[&denied], &[]), (refused, 1, true, false));
        assert_eq!(
            run(&[&denied, &|| Ok(())], &["a", "a/b"]),
            (Ok(()), 2, true, false)
        );
        assert_eq!(
            run(&[&denied, &not_empty], &["a", "a/b"]),
            (full, 2, true, true)
        );
        assert_eq!(run(&[&denied, &denied], &["a"]), (refused, 2, true, true));
    }

    // A removal the folder's mode refuses stays refused here: no mode is
    // changed for it, and nothing goes.
    #[cfg(unix)]
    #[test]
    fn a_removal_refused_by_its_folder_changes_no_mode() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("held");
        fs::create_dir(&folder).unwrap();
        let file = folder.join("a.bin");
        fs::write(&file, b"a").unwrap();
        fs::set_permissions(&file, Permissions::from_mode(0o400)).unwrap();
        let mode = |at: &Path| fs::symlink_metadata(at).unwrap().permissions().mode() & 0o777;
        fs::set_permissions(&folder, Permissions::from_mode(0o500)).unwrap();
        // An owner no mode binds is refused nothing here.
        let bound = fs::write(folder.join("b.bin"), b"b").is_err();
        if bound {
            for removed in [
                LocalBackend.remove_file(&Location::local(&file)),
                LocalBackend.remove_dir_all(&Location::local(&folder)),
            ] {
                assert_eq!(removed.unwrap_err().cause(), Cause::Permission);
            }
            assert_eq!((mode(&folder), mode(&file)), (0o500, 0o400));
        }
        fs::set_permissions(&folder, Permissions::from_mode(0o700)).unwrap();
        LocalBackend
            .remove_dir_all(&Location::local(&folder))
            .unwrap();
        assert!(!folder.exists());
    }

    // A sync the filesystem does not have goes to the next one, and with
    // none left what was written is unconfirmed. One that failed is an error.
    #[test]
    fn a_filesystem_without_a_sync_is_told_from_one_whose_sync_failed() {
        let none = || Err(io::Error::from(io::ErrorKind::Unsupported));
        let failed = || Err(io::Error::from(io::ErrorKind::PermissionDenied));
        let asked = Cell::new(0);
        let made = || {
            asked.set(asked.get() + 1);
            Ok(())
        };

        assert_eq!(synced(&[&made, &made]).unwrap(), Synced::Durable);
        assert_eq!(asked.take(), 1);
        assert_eq!(synced(&[&none, &made]).unwrap(), Synced::Durable);
        assert_eq!(asked.take(), 1);
        assert_eq!(synced(&[&none, &none]).unwrap(), Synced::Unconfirmed);
        assert_eq!(synced(&[&none]).unwrap(), Synced::Unconfirmed);
        for ways in [[&failed as &dyn Fn() -> _, &made], [&none, &failed]] {
            assert_eq!(synced(&ways).unwrap_err().cause(), Cause::Permission);
        }
        assert_eq!(asked.take(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn each_code_for_no_sync_is_read_as_none() {
        for code in [libc::ENOTSUP, libc::EOPNOTSUPP, libc::ENOSYS, libc::EINVAL] {
            let refused = || Err(io::Error::from_raw_os_error(code));
            assert_eq!(synced(&[&refused]).unwrap(), Synced::Unconfirmed);
        }
        let failed = || Err(io::Error::from_raw_os_error(libc::EIO));
        assert_eq!(
            synced(&[&failed]).unwrap_err().io().raw_os_error(),
            Some(libc::EIO)
        );
    }
}
