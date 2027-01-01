// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a kind of storage must be able to do. Each method is one operation a
// caller makes; a backend answers with the cause of a failure, never with
// text to be read.
//
// Every call blocks until the storage has answered.

use std::borrow::Cow;
use std::ffi::{OsStr, OsString};
use std::fs::{File, Permissions};
use std::io::{self, IoSlice, IoSliceMut};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use super::error::{Cause, DiskError, Result};
use super::folder::Names;
use super::location::{Location, LocationRef};
use super::mapping::Mapping;
use super::space::Space;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryKind {
    File,
    Folder,
    Link,
    // A device, a socket, a pipe.
    Other,
}

// Which file it is, whatever its names: two names with one id are one file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileId {
    pub volume: u64,
    pub file: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Owner {
    pub user: u32,
    pub group: u32,
}

// What one look at an entry found.
#[derive(Clone, Debug)]
pub struct Stat {
    pub kind: EntryKind,
    pub len: u64,
    // None where the storage keeps none of this machine's kind.
    pub permissions: Option<Permissions>,
    // None where a look does not say (`Disk::identity_blocking`).
    pub id: Option<FileId>,
    pub owner: Option<Owner>,
    // The bytes the filesystem holds for it; none where it does not say.
    pub allocated: Option<u64>,
    // None where the file system keeps no such time.
    pub modified: Option<SystemTime>,
    pub accessed: Option<SystemTime>,
    pub created: Option<SystemTime>,
    // A symbolic link, or on Windows any other reparse point: what is done
    // under it is done elsewhere.
    pub redirects: bool,
}

impl Stat {
    pub fn is_plain_file(&self) -> bool {
        self.kind == EntryKind::File
    }

    pub fn is_folder(&self) -> bool {
        self.kind == EntryKind::Folder
    }

    pub fn is_link(&self) -> bool {
        self.kind == EntryKind::Link
    }
}

// What an entry of a held folder is, a link not followed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryLook {
    pub kind: EntryKind,
    // None where the storage does not say.
    pub id: Option<FileId>,
}

// What a look at a file by its name under a folder found, through the links
// that stay inside.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Look {
    pub is_file: bool,
    pub len: u64,
    // None where the file system keeps no time for it.
    pub modified: Option<SystemTime>,
}

// How a file is opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenMode {
    Read,
    // To read, never waiting for the other end of a pipe.
    ReadNoWait,
    // To read and write one that is there; never made, never cut.
    Existing,
    // To write, made here: an entry already there refuses it.
    CreateNew,
    // To read and write, made here, for the user Weaver runs as alone, and
    // never through a link.
    CreateNewPrivate,
    // To read and write, made when it is not there; never cut.
    ReadWrite,
    // To write from the start, made when it is not there and emptied when
    // it is.
    Replace,
}

// What a symbolic link points at, which some platforms must be told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkTo {
    File,
    Folder,
}

// How a file's bytes are about to be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheHint {
    // Read front to back.
    Sequential,
    // Read soon.
    WillNeed,
    // Not needed again.
    DontNeed,
}

// What became of a hint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HintAnswer {
    Taken,
    // The platform has no such hint.
    NotOffered,
}

// One entry of a folder being listed.
pub struct Listed(pub(crate) ListedEntry);

// What the listing itself holds of an entry, the rest read only when asked.
// A local entry is large on Windows, and is held as it is: a box would cost an
// allocation for each entry of every local listing.
#[cfg_attr(windows, allow(clippy::large_enum_variant))]
pub(crate) enum ListedEntry {
    Local(std::fs::DirEntry),
    // The listing said all there is to say of it.
    Share {
        at: Location,
        name: OsString,
        stat: Stat,
    },
}

impl Listed {
    // Where it is, made for each call on this machine: a caller with more
    // than one use keeps it.
    pub fn at(&self) -> Cow<'_, Location> {
        match &self.0 {
            ListedEntry::Local(entry) => Cow::Owned(Location::local(entry.path())),
            ListedEntry::Share { at, .. } => Cow::Borrowed(at),
        }
    }

    // Its name in the folder, made as `at` is.
    pub fn name(&self) -> Cow<'_, OsStr> {
        match &self.0 {
            ListedEntry::Local(entry) => Cow::Owned(entry.file_name()),
            ListedEntry::Share { name, .. } => Cow::Borrowed(name),
        }
    }

    // What the entry is, a link not followed.
    pub fn kind_blocking(&self) -> Result<EntryKind> {
        match &self.0 {
            ListedEntry::Local(entry) => Ok(super::local::kind_of(entry.file_type()?)),
            ListedEntry::Share { stat, .. } => Ok(stat.kind),
        }
    }

    // What a look at the entry itself finds, where the listing said it: the
    // caller is spared a trip for each. None where it would take a look.
    pub fn told(&self) -> Option<Stat> {
        match &self.0 {
            ListedEntry::Local(_) => None,
            ListedEntry::Share { stat, .. } => Some(stat.clone()),
        }
    }

    // A look at the entry itself: on a share, what the listing said of it.
    pub fn stat_blocking(&self) -> Result<Stat> {
        match &self.0 {
            ListedEntry::Local(entry) => super::local::entry_stat(entry),
            ListedEntry::Share { stat, .. } => Ok(stat.clone()),
        }
    }
}

pub type Listing = Box<dyn Iterator<Item = Result<Listed>> + Send>;

// What a sync came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum Synced {
    // What was written is on the disk.
    Durable,
    // The filesystem has no sync: what was written can be read back, and
    // when it is on the disk is not told.
    Unconfirmed,
}

impl Synced {
    // Goes on either way; a sync not confirmed is noted for `at`.
    pub fn noted(self, at: &Location) {
        match self {
            Self::Durable => {}
            Self::Unconfirmed => {
                tracing::trace!(path = %at, "the filesystem has no sync; going on without one");
            }
        }
    }
}

pub(crate) trait Backend: Send + Sync + 'static {
    // A look at what the location leads to, through links.
    fn stat(&self, at: LocationRef<'_>) -> Result<Stat>;
    // A look at the entry itself.
    fn stat_entry(&self, at: LocationRef<'_>) -> Result<Stat>;
    fn exists(&self, at: &Location) -> Result<bool>;
    // Which file the entry is.
    fn identity(&self, at: LocationRef<'_>) -> Result<FileId>;
    // `identity` of the entry itself, never of what a link leads to, and
    // with no access to its bytes asked for.
    fn entry_identity(&self, at: &Location) -> Result<FileId>;
    // Of the storage holding what is there, a missing one refused.
    fn space(&self, at: LocationRef<'_>) -> Result<Space>;
    fn list(&self, at: LocationRef<'_>) -> Result<Listing>;
    fn create_dir_all(&self, at: LocationRef<'_>) -> Result<()>;
    // One folder, refused when anything is there.
    fn create_dir(&self, at: &Location) -> Result<()>;
    fn remove_file(&self, at: &Location) -> Result<()>;
    // An empty folder.
    fn remove_dir(&self, at: LocationRef<'_>) -> Result<()>;
    // A folder with everything in it, no link followed.
    fn remove_dir_all(&self, at: &Location) -> Result<()>;
    // Replaces a file at `to`.
    fn rename(&self, from: &Location, to: &Location) -> Result<()>;
    // Never replaces: `Cause::Unsupported` where the filesystem cannot
    // refuse an existing target in the call itself.
    fn rename_no_replace(&self, from: &Location, to: &Location) -> Result<()>;
    // The bytes and permissions of `from`, in place of any file at `to`.
    fn copy(&self, from: &Location, to: &Location) -> Result<()>;
    fn hard_link(&self, from: &Location, to: &Location) -> Result<()>;
    fn symlink(&self, target: &Path, at: &Location, to: LinkTo) -> Result<()>;
    fn read_link(&self, at: &Location) -> Result<PathBuf>;
    fn canonicalize(&self, at: LocationRef<'_>) -> Result<Location>;
    fn set_permissions(&self, at: &Location, permissions: Permissions) -> Result<()>;
    // Of the entry itself, never what a link leads to.
    fn set_owner(&self, at: &Location, owner: Owner) -> Result<()>;
    // What was written at `at` is on the disk, or as near it as the
    // filesystem says; for a folder, its entries.
    fn sync(&self, at: &Location) -> Result<Synced>;
    fn open(&self, at: &Location, mode: OpenMode) -> Result<Box<dyn Handle>>;
    fn open_folder(&self, at: &Location) -> Result<Box<dyn Folder>>;
    // A file opened by code that does not open through a backend yet.
    fn adopt(&self, file: File) -> Box<dyn Handle>;
}

// An open file. Reads and writes name their offset, and none moves another's.
pub(crate) trait Handle: Send + Sync {
    // One read; fewer bytes than asked for is no error, and none is the end.
    fn read_at(&self, offset: u64, out: &mut [u8]) -> Result<usize>;
    // One read into the buffers in turn, as far as it goes; none is the end,
    // or no room in any of them.
    fn read_vectored_at(&self, offset: u64, out: &mut [IoSliceMut<'_>]) -> Result<usize>;
    // From where a file just opened stands to its end, or `most` bytes, each
    // read going on from the last: a pipe is read this way and no other.
    fn read_on(&self, most: u64) -> Result<Vec<u8>>;

    // As much of `bufs`, one after the other, as one write takes at `offset`:
    // the first that holds anything where there is no such call.
    fn write_vectored_at(&self, offset: u64, bufs: &[IoSlice<'_>]) -> Result<usize> {
        let Some(first) = bufs.iter().find(|buf| !buf.is_empty()) else {
            return Ok(0);
        };
        self.write_all_at(offset, first)?;
        Ok(first.len())
    }
    // All of `bytes`, in one call to the backend however many the system
    // takes.
    fn write_all_at(&self, offset: u64, bytes: &[u8]) -> Result<()>;
    fn set_len(&self, len: u64) -> Result<()>;
    fn stat(&self) -> Result<Stat>;
    fn identity(&self) -> Result<FileId>;
    // The names the file has; none where the storage does not say.
    fn links(&self) -> Result<Option<u64>>;
    // A copy of the file at `to`, which must be free, that shares its bytes
    // until either is written. Never the bytes copied: `Cause::Unsupported`
    // or `Cause::CrossDevice` where there is no such call, nothing made.
    fn clone_to(&self, to: &Location) -> Result<()>;
    // `clone_to` the entry `name` directly in `folder`.
    fn clone_into(&self, _folder: &dyn Folder, _name: &Path) -> Result<()> {
        Err(io::Error::from(io::ErrorKind::Unsupported).into())
    }
    // The file's bytes and permissions as the entry `name` directly in
    // `folder`, which must be free, by the system's own copy and never
    // through a buffer here: `Cause::Unsupported` where there is none between
    // the two, nothing made.
    fn copy_into(&self, _folder: &dyn Folder, _name: &Path) -> Result<()> {
        Err(io::Error::from(io::ErrorKind::Unsupported).into())
    }
    fn set_permissions(&self, permissions: Permissions) -> Result<()>;
    // A region never written takes no space from here on.
    fn mark_sparse(&self) -> Result<()>;
    // Whether the filesystem keeps an unwritten length as a hole; none when
    // it could not be told.
    fn makes_holes(&self) -> Option<bool>;
    fn hint(&self, hint: CacheHint, offset: u64, len: u64) -> Result<HintAnswer>;
    // Disk space for `len` bytes from the start, the file that long after.
    fn reserve(&self, len: u64) -> Result<()>;
    // Everything written is on the disk, the file's own record with it, or
    // the filesystem has no sync.
    fn sync(&self) -> Result<Synced>;
    // Everything written can be read back after a crash, the file's length
    // with it; its times may lag. No more than `sync` does.
    fn sync_data(&self) -> Result<Synced>;
    // The first `len` bytes as memory.
    fn map(&self, len: usize) -> Result<Mapping>;
    // Whether the file must be told to send its written pages on
    // (`start_write_out`) or the system piles them up.
    fn wants_write_out(&self) -> bool;
    // Start sending every page written and not yet sent, after waiting for
    // the ones already on their way. It is no sync.
    fn start_write_out(&self) -> Result<()>;
    // The file as this machine opened it, where it did.
    fn into_local(self: Box<Self>) -> Option<File>;
}

// An open folder, which a name under it cannot lead out of.
pub(crate) trait Folder: Send + Sync {
    fn open(&self, name: &Path, mode: OpenMode) -> std::result::Result<Box<dyn Handle>, Walk>;
    fn look(&self, name: &Path) -> std::result::Result<Look, Walk>;
    fn create_dir_all(&self, name: &Path) -> std::result::Result<(), Walk>;

    // Which folder this is; none where the storage does not say.
    fn identity(&self) -> Result<Option<FileId>>;
    // From here on `name` is of an entry directly in the folder, and a link
    // in its place is not followed.
    fn entry(&self, name: &Path) -> Result<EntryLook>;
    fn names(&self) -> Result<Names>;
    fn entry_folder(&self, name: &Path) -> Result<Box<dyn Folder>>;
    // To read, never waiting for the other end of a pipe.
    fn open_entry(&self, name: &Path) -> Result<Box<dyn Handle>>;
    // To write, refused when anything is there.
    fn create_entry(&self, name: &Path) -> Result<Box<dyn Handle>>;
    fn create_dir(&self, name: &Path) -> Result<()>;
    fn remove_file(&self, name: &Path) -> Result<()>;
    fn remove_dir(&self, name: &Path) -> Result<()>;
    fn remove_dir_all(&self, name: &Path) -> Result<()>;
    // To the entry `name` directly in `to`, replacing a file there. Between
    // two storages it is `Cause::CrossDevice`, as the two below are.
    fn rename(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()>;
    // `rename` that never replaces: `Cause::Unsupported` where the filesystem
    // cannot refuse an existing target in the call itself.
    fn rename_no_replace(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()>;
    fn hard_link(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()>;
    fn read_link(&self, name: &Path) -> Result<PathBuf>;
    fn symlink(&self, target: &Path, name: &Path, to: LinkTo) -> Result<()>;
    // Which storage holds it, for a call between two folders.
    fn held_by(&self) -> HeldBy<'_>;
    // The folder itself, by the handle it is held by.
    fn remove_with_contents(self: Box<Self>) -> Result<()>;
}

// A held folder as its own storage knows it.
pub(crate) enum HeldBy<'a> {
    Local(&'a super::local::LocalFolder),
    Share(&'a super::smb::ShareFolder),
}

// Why a name under a folder was not reached.
#[derive(Debug)]
pub(crate) enum Walk {
    // It leads out of the folder.
    Outside,
    Failed(DiskError),
}

impl Walk {
    pub(crate) fn is_not_found(&self) -> bool {
        matches!(self, Self::Failed(error) if error.cause() == Cause::NotFound)
    }
}
