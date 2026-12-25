// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A backend for tests: this machine's filesystems, with every change and
// open written down in order, and chosen calls answered as a test says.

use std::fs::{File, Permissions};
use std::io::{self, IoSliceMut};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::backend::*;
use super::error::{self, Result};
use super::local::LocalBackend;
use super::{Disk, Location, LocationRef, Mapping};

// One call the backend was asked for, by the last part of each name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    CreateFolders(String),
    CreateFolder(String),
    Remove(String),
    RemoveFolder(String),
    RemoveTree(String),
    Rename(String, String),
    RenameNoReplace(String, String),
    Copy(String, String),
    HardLink(String, String),
    Clone(String),
    Symlink(String),
    SetPermissions(String),
    SetOwner(String),
    Open(String, OpenMode),
    Adopt,
    Write { offset: u64, len: usize },
    SetLen(u64),
    Sync,
    SyncData,
    SyncAt(String),
}

type Link = Box<dyn Fn() -> io::Result<()> + Send + Sync>;

// What a test says of the storage. Anything not said is the machine's own.
#[derive(Default)]
pub(crate) struct Script {
    // What every exclusive rename answers.
    pub(crate) exclusive_errno: Option<i32>,
    // What every plain rename answers.
    pub(crate) rename_errno: Option<i32>,
    // What every hard link answers.
    pub(crate) link: Option<Link>,
    // The most bytes writes put on the disk before it is full, together.
    pub(crate) room: Option<u64>,
}

#[derive(Default)]
struct Shared {
    ops: Mutex<Vec<Op>>,
    script: Script,
    written: Mutex<u64>,
}

impl Shared {
    fn note(&self, op: Op) {
        self.ops.lock().unwrap().push(op);
    }
}

// What a `Recording` was asked, for the test that made it.
#[derive(Clone)]
pub(crate) struct Record(Arc<Shared>);

impl Record {
    pub(crate) fn ops(&self) -> Vec<Op> {
        self.0.ops.lock().unwrap().clone()
    }
}

pub(crate) struct Recording(Arc<Shared>);

// A disk that goes by `script`, and the record of what it is asked.
pub(crate) fn disk(script: Script) -> (Disk, Record) {
    let shared = Arc::new(Shared {
        script,
        ..Shared::default()
    });
    (Disk::with(Recording(Arc::clone(&shared))), Record(shared))
}

fn name<'a>(at: impl Into<LocationRef<'a>>) -> String {
    let at = at.into();
    at.file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| at.to_string())
}

impl Recording {
    fn handle(&self, file: Box<dyn Handle>) -> Box<dyn Handle> {
        Box::new(RecordedFile {
            file,
            shared: Arc::clone(&self.0),
        })
    }
}

impl Backend for Recording {
    fn stat(&self, at: LocationRef<'_>) -> Result<Stat> {
        LocalBackend.stat(at)
    }

    fn stat_entry(&self, at: LocationRef<'_>) -> Result<Stat> {
        LocalBackend.stat_entry(at)
    }

    fn exists(&self, at: &Location) -> Result<bool> {
        LocalBackend.exists(at)
    }

    fn identity(&self, at: LocationRef<'_>) -> Result<FileId> {
        LocalBackend.identity(at)
    }

    fn entry_identity(&self, at: &Location) -> Result<FileId> {
        LocalBackend.entry_identity(at)
    }

    fn space(&self, at: LocationRef<'_>) -> Result<super::Space> {
        LocalBackend.space(at)
    }

    fn list(&self, at: LocationRef<'_>) -> Result<Listing> {
        LocalBackend.list(at)
    }

    fn create_dir_all(&self, at: LocationRef<'_>) -> Result<()> {
        self.0.note(Op::CreateFolders(name(at)));
        LocalBackend.create_dir_all(at)
    }

    fn create_dir(&self, at: &Location) -> Result<()> {
        self.0.note(Op::CreateFolder(name(at)));
        LocalBackend.create_dir(at)
    }

    fn remove_dir(&self, at: LocationRef<'_>) -> Result<()> {
        self.0.note(Op::RemoveFolder(name(at)));
        LocalBackend.remove_dir(at)
    }

    fn remove_dir_all(&self, at: &Location) -> Result<()> {
        self.0.note(Op::RemoveTree(name(at)));
        LocalBackend.remove_dir_all(at)
    }

    fn remove_file(&self, at: &Location) -> Result<()> {
        self.0.note(Op::Remove(name(at)));
        LocalBackend.remove_file(at)
    }

    fn rename(&self, from: &Location, to: &Location) -> Result<()> {
        self.0.note(Op::Rename(name(from), name(to)));
        match self.0.script.rename_errno {
            Some(errno) => Err(io::Error::from_raw_os_error(errno).into()),
            None => LocalBackend.rename(from, to),
        }
    }

    fn rename_no_replace(&self, from: &Location, to: &Location) -> Result<()> {
        self.0.note(Op::RenameNoReplace(name(from), name(to)));
        match self.0.script.exclusive_errno {
            #[cfg(any(
                target_os = "linux",
                target_os = "android",
                target_os = "macos",
                target_os = "ios"
            ))]
            Some(errno) => Err(error::exclusive_rename(io::Error::from_raw_os_error(errno))),
            #[cfg(not(any(
                target_os = "linux",
                target_os = "android",
                target_os = "macos",
                target_os = "ios"
            )))]
            Some(errno) => Err(io::Error::from_raw_os_error(errno).into()),
            None => LocalBackend.rename_no_replace(from, to),
        }
    }

    fn copy(&self, from: &Location, to: &Location) -> Result<()> {
        self.0.note(Op::Copy(name(from), name(to)));
        LocalBackend.copy(from, to)
    }

    fn hard_link(&self, from: &Location, to: &Location) -> Result<()> {
        self.0.note(Op::HardLink(name(from), name(to)));
        match &self.0.script.link {
            Some(answer) => {
                answer().map_err(|source| error::hard_link(source, cfg!(target_os = "android")))
            }
            None => LocalBackend.hard_link(from, to),
        }
    }

    fn symlink(&self, target: &Path, at: &Location, to: LinkTo) -> Result<()> {
        self.0.note(Op::Symlink(name(at)));
        LocalBackend.symlink(target, at, to)
    }

    fn read_link(&self, at: &Location) -> Result<PathBuf> {
        LocalBackend.read_link(at)
    }

    fn canonicalize(&self, at: LocationRef<'_>) -> Result<Location> {
        LocalBackend.canonicalize(at)
    }

    fn set_permissions(&self, at: &Location, permissions: Permissions) -> Result<()> {
        self.0.note(Op::SetPermissions(name(at)));
        LocalBackend.set_permissions(at, permissions)
    }

    fn set_owner(&self, at: &Location, owner: Owner) -> Result<()> {
        self.0.note(Op::SetOwner(name(at)));
        LocalBackend.set_owner(at, owner)
    }

    fn sync(&self, at: &Location) -> Result<Synced> {
        self.0.note(Op::SyncAt(name(at)));
        LocalBackend.sync(at)
    }

    fn open(&self, at: &Location, mode: OpenMode) -> Result<Box<dyn Handle>> {
        self.0.note(Op::Open(name(at), mode));
        LocalBackend.open(at, mode).map(|file| self.handle(file))
    }

    fn open_folder(&self, at: &Location) -> Result<Box<dyn Folder>> {
        LocalBackend.open_folder(at)
    }

    fn adopt(&self, file: File) -> Box<dyn Handle> {
        self.0.note(Op::Adopt);
        self.handle(LocalBackend.adopt(file))
    }
}

struct RecordedFile {
    file: Box<dyn Handle>,
    shared: Arc<Shared>,
}

impl Handle for RecordedFile {
    fn read_at(&self, offset: u64, out: &mut [u8]) -> Result<usize> {
        self.file.read_at(offset, out)
    }

    fn read_vectored_at(&self, offset: u64, out: &mut [IoSliceMut<'_>]) -> Result<usize> {
        self.file.read_vectored_at(offset, out)
    }

    fn read_on(&self, most: u64) -> Result<Vec<u8>> {
        self.file.read_on(most)
    }

    // A write past the room left puts nothing on the disk.
    fn write_all_at(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        self.shared.note(Op::Write {
            offset,
            len: bytes.len(),
        });
        let mut written = self.shared.written.lock().unwrap();
        let after = *written + bytes.len() as u64;
        if self.shared.script.room.is_some_and(|room| after > room) {
            return Err(io::Error::from(io::ErrorKind::StorageFull).into());
        }
        *written = after;
        self.file.write_all_at(offset, bytes)
    }

    fn set_len(&self, len: u64) -> Result<()> {
        self.shared.note(Op::SetLen(len));
        self.file.set_len(len)
    }

    fn stat(&self) -> Result<Stat> {
        self.file.stat()
    }

    fn identity(&self) -> Result<FileId> {
        self.file.identity()
    }

    fn links(&self) -> Result<Option<u64>> {
        self.file.links()
    }

    fn clone_to(&self, to: &Location) -> Result<()> {
        self.shared.note(Op::Clone(name(to)));
        self.file.clone_to(to)
    }

    fn set_permissions(&self, permissions: Permissions) -> Result<()> {
        self.file.set_permissions(permissions)
    }

    fn mark_sparse(&self) -> Result<()> {
        self.file.mark_sparse()
    }

    fn makes_holes(&self) -> Option<bool> {
        self.file.makes_holes()
    }

    fn hint(&self, hint: CacheHint, offset: u64, len: u64) -> Result<HintAnswer> {
        self.file.hint(hint, offset, len)
    }

    fn reserve(&self, len: u64) -> Result<()> {
        self.file.reserve(len)
    }

    fn sync(&self) -> Result<Synced> {
        self.shared.note(Op::Sync);
        self.file.sync()
    }

    fn sync_data(&self) -> Result<Synced> {
        self.shared.note(Op::SyncData);
        self.file.sync_data()
    }

    fn map(&self, len: usize) -> Result<Mapping> {
        self.file.map(len)
    }

    fn wants_write_out(&self) -> bool {
        self.file.wants_write_out()
    }

    fn start_write_out(&self) -> Result<()> {
        self.file.start_write_out()
    }

    fn into_local(self: Box<Self>) -> Option<File> {
        self.file.into_local()
    }
}
