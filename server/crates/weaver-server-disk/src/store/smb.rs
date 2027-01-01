// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Shares on the network, over connections others make (`ShareSource`).
//
// The client is asynchronous and the calls here are not: each stands on the
// blocking thread it was made on until the server has answered, driven by the
// runtime this was built with. Called on a worker of a runtime it panics, as
// the calls of a `Disk` must never be made there.
//
// A lost connection stays lost: every file and folder opened over it answers
// `Cause::Offline` from then on, and has to be opened again.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::ffi::OsString;
use std::fs::{File, Permissions};
use std::io::{self, IoSliceMut};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use smb_share::{Entry, FileFacts, ReadHandle, SparseFiles, WorkHandle, WorkOpen};
use tokio::runtime::{Handle as Threads, RuntimeFlavor};

use super::backend::{
    Backend, CacheHint, EntryKind, EntryLook, FileId, Folder, Handle, HeldBy, HintAnswer, LinkTo,
    Listed, ListedEntry, Listing, Look, OpenMode, Owner, Stat, Synced, Walk,
};
use super::error::{Cause, DiskError, Result};
use super::folder::Names;
use super::location::{Location, LocationRef};
use super::mapping::Mapping;
use super::shares::{NameRefused, Share, ShareError, ShareKey, SharePath, SharePlace, ShareSource};
use super::space::Space;

fn unsupported() -> DiskError {
    io::Error::from(io::ErrorKind::Unsupported).into()
}

fn kind_of(kind: smb_share::EntryKind) -> EntryKind {
    match kind {
        smb_share::EntryKind::File => EntryKind::File,
        smb_share::EntryKind::Dir => EntryKind::Folder,
        smb_share::EntryKind::Link => EntryKind::Link,
    }
}

fn id_of(id: smb_share::FileIdentity) -> FileId {
    FileId {
        volume: id.volume,
        file: id.file,
    }
}

pub(super) fn stat_of(entry: &Entry) -> Stat {
    let kind = kind_of(entry.kind);
    Stat {
        kind,
        len: entry.size,
        permissions: None,
        id: entry.identity.map(id_of),
        owner: None,
        allocated: None,
        modified: Some(entry.modified),
        accessed: entry.accessed,
        created: entry.created,
        redirects: kind == EntryKind::Link,
    }
}

fn stat_of_open(facts: &FileFacts) -> Stat {
    Stat {
        kind: EntryKind::File,
        len: facts.size,
        permissions: None,
        id: facts.identity.map(id_of),
        owner: None,
        allocated: None,
        modified: Some(facts.modified),
        accessed: facts.accessed,
        created: facts.created,
        redirects: false,
    }
}

// The root has no entry to look at: it is a folder, and that is all.
fn root_stat() -> Stat {
    Stat {
        kind: EntryKind::Folder,
        len: 0,
        permissions: None,
        id: None,
        owner: None,
        allocated: None,
        modified: None,
        accessed: None,
        created: None,
        redirects: false,
    }
}

// What drives a share's connections.
#[derive(Clone)]
struct Runtime(Threads);

impl Runtime {
    // `work` done, this thread standing still until it is, as a call to a
    // filesystem of this machine would. A thread that itself drives async
    // work may not wait on more of it: a worker hands its other tasks on
    // first, and the one thread of a runtime that has no other to hand them
    // to waits on a thread beside it.
    fn block_on<F>(&self, work: F) -> F::Output
    where
        F: Future + Send,
        F::Output: Send,
    {
        match Threads::try_current().map(|here| here.runtime_flavor()) {
            Err(_) => self.0.block_on(work),
            Ok(RuntimeFlavor::MultiThread) => tokio::task::block_in_place(|| self.0.block_on(work)),
            Ok(_) => {
                std::thread::scope(
                    |beside| match beside.spawn(|| self.0.block_on(work)).join() {
                        Ok(answer) => answer,
                        Err(panicked) => std::panic::resume_unwind(panicked),
                    },
                )
            }
        }
    }
}

// One connection and what drives it.
#[derive(Clone)]
struct Wire {
    share: Arc<Share>,
    runtime: Runtime,
}

impl Wire {
    fn stat(&self, path: &SharePath) -> Result<Stat> {
        if path.components().is_empty() {
            // Listed only to hear that it is there.
            self.runtime.block_on(self.share.list(path))?;
            return Ok(root_stat());
        }
        Ok(stat_of(&self.runtime.block_on(self.share.stat(path))?))
    }

    // Each entry with its path, read a reply at a time.
    fn entries(&self, folder: &SharePath) -> Result<Entries> {
        Ok(Entries {
            rest: Some(self.runtime.block_on(self.share.list(folder))?),
            runtime: self.runtime.clone(),
            read: VecDeque::new(),
        })
    }

    // A link is refused, never followed.
    fn open(
        &self,
        path: &SharePath,
        mode: OpenMode,
    ) -> std::result::Result<Box<dyn Handle>, ShareError> {
        let work = match mode {
            OpenMode::Read | OpenMode::ReadNoWait => {
                let file = self.runtime.block_on(self.share.open_read(path))?;
                return Ok(self.handle(Open::Read(file)));
            }
            OpenMode::Existing => WorkOpen::Existing,
            OpenMode::CreateNew | OpenMode::CreateNewPrivate => WorkOpen::CreateNew,
            OpenMode::ReadWrite => WorkOpen::CreateOrOpen,
            OpenMode::Replace => WorkOpen::Replace,
        };
        match (
            self.runtime.block_on(self.share.open_work(path, work)),
            work,
        ) {
            (Ok(file), _) => Ok(self.handle(Open::Work(file))),
            // A new file is refused by whatever has its name.
            (Err(ShareError::IsALink), WorkOpen::CreateNew) => Err(ShareError::AlreadyExists),
            (Err(error), _) => Err(error),
        }
    }

    fn handle(&self, file: Open) -> Box<dyn Handle> {
        let can = self.share.capabilities();
        Box::new(ShareFile {
            file,
            runtime: self.runtime.clone(),
            most: usize::try_from(can.max_read).unwrap_or(usize::MAX).max(1),
            sparse: can.sparse_files,
        })
    }

    // A link goes itself, never what it leads to.
    fn remove_dir_all(&self, path: &SharePath) -> std::result::Result<(), ShareError> {
        self.runtime.block_on(self.share.remove_dir_all(path))
    }

    // The client replaces only a file by a file. A folder takes a name
    // nothing has.
    fn rename(&self, from: &SharePath, to: &SharePath) -> Result<()> {
        Ok(self.runtime.block_on(async {
            match self.share.rename_replace(from, to).await {
                Err(ShareError::IsADirectory) => self.share.rename_no_replace(from, to).await,
                renamed => renamed,
            }
        })?)
    }
}

pub(super) struct SmbBackend {
    source: Arc<dyn ShareSource>,
    runtime: Runtime,
}

impl SmbBackend {
    pub(super) fn new(source: Arc<dyn ShareSource>, runtime: Threads) -> Self {
        Self {
            source,
            runtime: Runtime(runtime),
        }
    }

    fn wire(&self, key: &ShareKey) -> Result<Wire> {
        Ok(Wire {
            share: Arc::new(self.source.share(key)?),
            runtime: self.runtime.clone(),
        })
    }

    // The connection `at` is reached over, and its path there.
    fn reach<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<(Wire, Cow<'a, SharePath>)> {
        let (key, place) = at.into().on_share().ok_or_else(unsupported)?;
        // A name no server holds is told before a connection is asked for.
        let path = match place {
            Cow::Borrowed(place) => Cow::Borrowed(place.path()?),
            Cow::Owned(place) => Cow::Owned(place.path()?.clone()),
        };
        Ok((self.wire(key)?, path))
    }

    fn reach_both<'a>(
        &self,
        from: &'a Location,
        to: &'a Location,
    ) -> Result<(Wire, Cow<'a, SharePath>, &'a SharePath)> {
        let (wire, from) = self.reach(from)?;
        let (_, to) = to.on_share().ok_or_else(unsupported)?;
        Ok((wire, from, to.path()?))
    }
}

impl Backend for SmbBackend {
    // A link is told as itself.
    fn stat(&self, at: LocationRef<'_>) -> Result<Stat> {
        let (wire, path) = self.reach(at)?;
        wire.stat(&path)
    }

    fn stat_entry(&self, at: LocationRef<'_>) -> Result<Stat> {
        self.stat(at)
    }

    fn exists(&self, at: &Location) -> Result<bool> {
        match self.stat(at.into()) {
            Ok(_) => Ok(true),
            Err(error) if error.cause() == Cause::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn identity(&self, at: LocationRef<'_>) -> Result<FileId> {
        self.stat(at)?.id.ok_or_else(unsupported)
    }

    fn entry_identity(&self, at: &Location) -> Result<FileId> {
        self.identity(at.into())
    }

    fn space(&self, at: LocationRef<'_>) -> Result<Space> {
        let (wire, path) = self.reach(at)?;
        if !path.components().is_empty() {
            wire.stat(&path)?;
        }
        let space = wire.runtime.block_on(wire.share.free_space())?;
        Ok(Space {
            free: space.free_bytes,
            total: space.total_bytes,
        })
    }

    fn list(&self, at: LocationRef<'_>) -> Result<Listing> {
        let (wire, path) = self.reach(at)?;
        if !path.components().is_empty() {
            unlinked(wire.stat(&path)?)?;
        }
        let folder = at.to_location();
        Ok(Box::new(wire.entries(&path)?.map(move |entry| {
            let entry = entry?;
            Ok(Listed(ListedEntry::Share {
                at: folder.join(entry.name.as_str()),
                name: OsString::from(entry.name.as_str()),
                stat: stat_of(&entry),
            }))
        })))
    }

    fn create_dir_all(&self, at: LocationRef<'_>) -> Result<()> {
        let (wire, path) = self.reach(at)?;
        Ok(wire.runtime.block_on(wire.share.create_dir_all(&path))?)
    }

    fn create_dir(&self, at: &Location) -> Result<()> {
        let (wire, path) = self.reach(at)?;
        Ok(wire.runtime.block_on(wire.share.create_dir(&path))?)
    }

    fn remove_file(&self, at: &Location) -> Result<()> {
        let (wire, path) = self.reach(at)?;
        Ok(wire.runtime.block_on(wire.share.remove_file(&path))?)
    }

    fn remove_dir(&self, at: LocationRef<'_>) -> Result<()> {
        let (wire, path) = self.reach(at)?;
        Ok(wire.runtime.block_on(wire.share.remove_empty_dir(&path))?)
    }

    fn remove_dir_all(&self, at: &Location) -> Result<()> {
        let (wire, path) = self.reach(at)?;
        Ok(wire.remove_dir_all(&path)?)
    }

    fn rename(&self, from: &Location, to: &Location) -> Result<()> {
        let (wire, from, to) = self.reach_both(from, to)?;
        wire.rename(&from, to)
    }

    fn rename_no_replace(&self, from: &Location, to: &Location) -> Result<()> {
        let (wire, from, to) = self.reach_both(from, to)?;
        Ok(wire
            .runtime
            .block_on(wire.share.rename_no_replace(&from, to))?)
    }

    // The server's own copy, which never goes over what is at `to`: that is
    // `Cause::Exists`, and the owner copies the bytes itself. It refuses a link
    // at either name.
    fn copy(&self, from: &Location, to: &Location) -> Result<()> {
        let (wire, from, to) = self.reach_both(from, to)?;
        wire.runtime.block_on(wire.share.server_copy(&from, to))?;
        Ok(())
    }

    fn hard_link(&self, from: &Location, to: &Location) -> Result<()> {
        let (wire, from, to) = self.reach_both(from, to)?;
        Ok(wire.runtime.block_on(wire.share.hard_link(&from, to))?)
    }

    fn symlink(&self, _target: &Path, _at: &Location, _to: LinkTo) -> Result<()> {
        Err(unsupported())
    }

    fn read_link(&self, _at: &Location) -> Result<PathBuf> {
        Err(unsupported())
    }

    fn canonicalize(&self, at: LocationRef<'_>) -> Result<Location> {
        Ok(at.to_location())
    }

    // A share keeps one of them: whether the file is read-only.
    fn set_permissions(&self, at: &Location, permissions: Permissions) -> Result<()> {
        let (wire, path) = self.reach(at)?;
        unlinked(wire.stat(&path)?)?;
        let read_only = permissions.readonly();
        Ok(wire
            .runtime
            .block_on(wire.share.set_read_only(&path, read_only))?)
    }

    fn set_owner(&self, _at: &Location, _owner: Owner) -> Result<()> {
        Err(unsupported())
    }

    fn sync(&self, at: &Location) -> Result<Synced> {
        let (wire, path) = self.reach(at)?;
        if path.components().is_empty() {
            return Err(unsupported());
        }
        let synced = wire.runtime.block_on(async {
            let file = wire.share.open_work(&path, WorkOpen::Existing).await?;
            let flushed = file.flush().await;
            let closed = file.close().await;
            flushed.and(closed)
        });
        match synced {
            // A server flushes files, and a folder's entries never.
            Err(ShareError::IsADirectory) => Err(unsupported()),
            synced => {
                synced?;
                Ok(Synced::Durable)
            }
        }
    }

    fn open(&self, at: &Location, mode: OpenMode) -> Result<Box<dyn Handle>> {
        let (wire, path) = self.reach(at)?;
        Ok(wire.open(&path, mode)?)
    }

    fn open_folder(&self, at: &Location) -> Result<Box<dyn Folder>> {
        let (wire, path) = self.reach(at)?;
        wire.folder(at.share_key().ok_or_else(unsupported)?, &path)
    }

    // A file this machine opened is on no share.
    fn adopt(&self, file: File) -> Box<dyn Handle> {
        Box::new(file)
    }
}

// A folder being listed.
struct Entries {
    runtime: Runtime,
    // None once the end was read, or nothing more can be.
    rest: Option<smb_share::Listing>,
    read: VecDeque<Entry>,
}

impl Iterator for Entries {
    type Item = Result<Entry>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(entry) = self.read.pop_front() {
                return Some(Ok(entry));
            }
            match self.runtime.block_on(self.rest.as_mut()?.next_batch()) {
                Ok(Some(batch)) => self.read = batch.into(),
                Ok(None) => self.rest = None,
                // One name that cannot be held: the rest still come.
                Err(error @ ShareError::NameInvalid(_)) => return Some(Err(error.into())),
                Err(error) => {
                    self.rest = None;
                    return Some(Err(error.into()));
                }
            }
        }
    }
}

enum Open {
    Read(ReadHandle),
    Work(WorkHandle),
}

struct ShareFile {
    file: Open,
    runtime: Runtime,
    // The most bytes one trip to the server brings.
    most: usize,
    sparse: SparseFiles,
}

impl ShareFile {
    fn len(&self) -> Result<u64> {
        match &self.file {
            Open::Read(file) => Ok(file.size()),
            Open::Work(file) => Ok(self.runtime.block_on(file.len())?),
        }
    }

    fn facts(&self) -> Result<FileFacts> {
        Ok(match &self.file {
            Open::Read(file) => self.runtime.block_on(file.facts()),
            Open::Work(file) => self.runtime.block_on(file.facts()),
        }?)
    }

    // The file as one that may be written, or the refusal of one opened to
    // be read.
    fn work(&self) -> Result<&WorkHandle> {
        match &self.file {
            Open::Read(_) => Err(io::Error::from(io::ErrorKind::PermissionDenied).into()),
            Open::Work(file) => Ok(file),
        }
    }
}

impl Handle for ShareFile {
    fn read_at(&self, offset: u64, out: &mut [u8]) -> Result<usize> {
        match &self.file {
            Open::Read(file) => {
                let want = u32::try_from(out.len().min(self.most)).unwrap_or(u32::MAX);
                if want == 0 {
                    return Ok(0);
                }
                let read = self.runtime.block_on(file.read_at(offset, want))?;
                let count = read.len().min(out.len());
                out[..count].copy_from_slice(&read[..count]);
                Ok(count)
            }
            Open::Work(file) => Ok(self.runtime.block_on(file.read_at(offset, out))?),
        }
    }

    // Small buffers share one trip to the server.
    fn read_vectored_at(&self, offset: u64, out: &mut [IoSliceMut<'_>]) -> Result<usize> {
        let total = out
            .iter()
            .fold(0usize, |total, buf| total.saturating_add(buf.len()));
        let Some(first) = out.iter_mut().find(|buf| !buf.is_empty()) else {
            return Ok(0);
        };
        if first.len() == total || first.len() >= self.most {
            return self.read_at(offset, first);
        }
        let mut read = vec![0; total.min(self.most)];
        let count = self.read_at(offset, &mut read)?;
        let mut left = &read[..count];
        for buf in out {
            let (now, after) = left.split_at(left.len().min(buf.len()));
            buf[..now.len()].copy_from_slice(now);
            left = after;
        }
        Ok(count)
    }

    fn read_on(&self, most: u64) -> Result<Vec<u8>> {
        let len = usize::try_from(self.len()?.min(most)).unwrap_or(usize::MAX);
        let mut read = Vec::new();
        read.try_reserve_exact(len)
            .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
        read.resize(len, 0);
        let mut filled = 0;
        while filled < len {
            match self.read_at(filled as u64, &mut read[filled..])? {
                // Cut since its length was told.
                0 => break,
                count => filled += count,
            }
        }
        read.truncate(filled);
        Ok(read)
    }

    fn write_all_at(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        Ok(self
            .runtime
            .block_on(self.work()?.write_at(offset, bytes))?)
    }

    fn set_len(&self, len: u64) -> Result<()> {
        Ok(self.runtime.block_on(self.work()?.set_len(len))?)
    }

    fn stat(&self) -> Result<Stat> {
        Ok(stat_of_open(&self.facts()?))
    }

    fn identity(&self) -> Result<FileId> {
        self.facts()?.identity.map(id_of).ok_or_else(unsupported)
    }

    // What is asked of the server for a file does not tell its names.
    fn links(&self) -> Result<Option<u64>> {
        Ok(None)
    }

    fn clone_to(&self, _to: &Location) -> Result<()> {
        Err(unsupported())
    }

    // A share keeps one of them: whether the file is read-only.
    fn set_permissions(&self, permissions: Permissions) -> Result<()> {
        let read_only = permissions.readonly();
        Ok(self
            .runtime
            .block_on(self.work()?.set_read_only(read_only))?)
    }

    fn mark_sparse(&self) -> Result<()> {
        Ok(self.runtime.block_on(self.work()?.mark_sparse())?)
    }

    // Told of a file that took the sparse mark, as on Windows.
    fn makes_holes(&self) -> Option<bool> {
        match self.sparse {
            SparseFiles::Supported => Some(true),
            SparseFiles::Unsupported => Some(false),
            SparseFiles::Unknown => None,
        }
    }

    fn hint(&self, _hint: CacheHint, _offset: u64, _len: u64) -> Result<HintAnswer> {
        Ok(HintAnswer::NotOffered)
    }

    fn reserve(&self, len: u64) -> Result<()> {
        Ok(self.runtime.block_on(self.work()?.reserve(len))?)
    }

    fn sync(&self) -> Result<Synced> {
        self.runtime.block_on(self.work()?.flush())?;
        Ok(Synced::Durable)
    }

    // A share has the one flush.
    fn sync_data(&self) -> Result<Synced> {
        self.sync()
    }

    fn map(&self, _len: usize) -> Result<Mapping> {
        Err(unsupported())
    }

    fn wants_write_out(&self) -> bool {
        false
    }

    fn start_write_out(&self) -> Result<()> {
        Err(unsupported())
    }

    fn into_local(self: Box<Self>) -> Option<File> {
        None
    }
}

// A folder on a share, known by its path: the server holds nothing open for
// it, so each part of a name under it is looked at before it is used.
pub(crate) struct ShareFolder {
    key: ShareKey,
    wire: Wire,
    path: SharePath,
}

impl Wire {
    fn folder(&self, key: &ShareKey, path: &SharePath) -> Result<Box<dyn Folder>> {
        match unlinked(self.stat(path)?)? {
            EntryKind::Folder => Ok(Box::new(ShareFolder {
                key: key.clone(),
                wire: self.clone(),
                path: path.clone(),
            })),
            EntryKind::File | EntryKind::Link | EntryKind::Other => {
                Err(ShareError::NotADirectory.into())
            }
        }
    }
}

impl ShareFolder {
    // The path of `name`, of one part or several.
    fn under(&self, name: &Path) -> std::result::Result<SharePath, Walk> {
        let leaves = name.components().any(|part| match part {
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => true,
            Component::CurDir | Component::Normal(_) => false,
        });
        if leaves {
            return Err(Walk::Outside);
        }
        let place = SharePlace::at(self.path.clone()).join(name);
        Ok(place.path()?.clone())
    }

    // The path of an entry directly in the folder.
    fn path_of(&self, name: &Path) -> Result<SharePath> {
        let place = SharePlace::at(self.path.clone()).join(name);
        let path = place.path()?;
        if path.parent().as_ref() == Some(&self.path) {
            return Ok(path.clone());
        }
        // No part, or several.
        let why = match path == &self.path {
            true => NameRefused::Empty,
            false => NameRefused::Separator,
        };
        Err(ShareError::NameInvalid(why).into())
    }

    // What is at `path`, reached through folders only. The first part that is
    // not there ends the walk.
    fn walk(&self, path: &SharePath) -> std::result::Result<Stat, Walk> {
        let mut at = self.path.clone();
        let mut found = None;
        for name in &path.components()[self.path.components().len()..] {
            at = at.join(name);
            found = Some(passed(self.wire.stat(&at)?)?);
        }
        match found {
            Some(found) => Ok(found),
            None => Ok(self.wire.stat(&at)?),
        }
    }

    // `to` as a folder of the same share.
    fn beside<'a>(&self, to: &'a dyn Folder) -> Result<&'a Self> {
        match to.held_by() {
            HeldBy::Share(to) if to.key == self.key => Ok(to),
            HeldBy::Share(_) | HeldBy::Local(_) => {
                Err(io::Error::from(io::ErrorKind::CrossesDevices).into())
            }
        }
    }

    // An entry that is no link.
    fn plain_entry(&self, name: &Path) -> Result<SharePath> {
        let path = self.path_of(name)?;
        unlinked(self.wire.stat(&path)?)?;
        Ok(path)
    }
}

// A part of a name on the way: a link leads out of the folder, wherever it
// points.
pub(super) fn passed(found: Stat) -> std::result::Result<Stat, Walk> {
    match found.is_link() {
        true => Err(Walk::Outside),
        false => Ok(found),
    }
}

// What an entry is once it is no link.
pub(super) fn unlinked(found: Stat) -> Result<EntryKind> {
    match found.is_link() {
        true => Err(ShareError::IsALink.into()),
        false => Ok(found.kind),
    }
}

impl From<DiskError> for Walk {
    fn from(error: DiskError) -> Self {
        Self::Failed(error)
    }
}

impl From<ShareError> for Walk {
    fn from(error: ShareError) -> Self {
        match error {
            ShareError::IsALink => Self::Outside,
            error => Self::Failed(error.into()),
        }
    }
}

impl Folder for ShareFolder {
    fn open(&self, name: &Path, mode: OpenMode) -> std::result::Result<Box<dyn Handle>, Walk> {
        let path = self.under(name)?;
        match self.walk(&path) {
            Ok(_) => {}
            // The mode says whether one is made, and the server whether the
            // folder it would be made in is there.
            Err(missing) if missing.is_not_found() => {}
            Err(refused) => return Err(refused),
        }
        Ok(self.wire.open(&path, mode)?)
    }

    fn look(&self, name: &Path) -> std::result::Result<Look, Walk> {
        let found = self.walk(&self.under(name)?)?;
        Ok(Look {
            is_file: found.is_plain_file(),
            len: found.len,
            modified: found.modified,
        })
    }

    fn create_dir_all(&self, name: &Path) -> std::result::Result<(), Walk> {
        let path = self.under(name)?;
        match self.walk(&path) {
            Ok(_) => {}
            Err(missing) if missing.is_not_found() => {}
            Err(refused) => return Err(refused),
        }
        Ok(self
            .wire
            .runtime
            .block_on(self.wire.share.create_dir_all(&path))?)
    }

    fn identity(&self) -> Result<Option<FileId>> {
        Ok(self.wire.stat(&self.path)?.id)
    }

    fn entry(&self, name: &Path) -> Result<EntryLook> {
        let found = self.wire.stat(&self.path_of(name)?)?;
        Ok(EntryLook {
            kind: found.kind,
            id: found.id,
        })
    }

    fn names(&self) -> Result<Names> {
        let entries = self.wire.entries(&self.path)?;
        Ok(Box::new(
            entries.map(|entry| Ok(OsString::from(entry?.name.as_str()))),
        ))
    }

    fn entry_folder(&self, name: &Path) -> Result<Box<dyn Folder>> {
        self.wire.folder(&self.key, &self.path_of(name)?)
    }

    fn open_entry(&self, name: &Path) -> Result<Box<dyn Handle>> {
        let path = self.plain_entry(name)?;
        Ok(self.wire.open(&path, OpenMode::ReadNoWait)?)
    }

    fn create_entry(&self, name: &Path) -> Result<Box<dyn Handle>> {
        Ok(self.wire.open(&self.path_of(name)?, OpenMode::CreateNew)?)
    }

    fn create_dir(&self, name: &Path) -> Result<()> {
        let path = self.path_of(name)?;
        Ok(self
            .wire
            .runtime
            .block_on(self.wire.share.create_dir(&path))?)
    }

    fn remove_file(&self, name: &Path) -> Result<()> {
        let path = self.path_of(name)?;
        Ok(self
            .wire
            .runtime
            .block_on(self.wire.share.remove_file(&path))?)
    }

    fn remove_dir(&self, name: &Path) -> Result<()> {
        let path = self.path_of(name)?;
        Ok(self
            .wire
            .runtime
            .block_on(self.wire.share.remove_empty_dir(&path))?)
    }

    fn remove_dir_all(&self, name: &Path) -> Result<()> {
        Ok(self.wire.remove_dir_all(&self.path_of(name)?)?)
    }

    fn rename(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()> {
        let to = self.beside(to)?.path_of(name)?;
        self.wire.rename(&self.path_of(from)?, &to)
    }

    fn rename_no_replace(&self, from: &Path, to: &dyn Folder, name: &Path) -> Result<()> {
        let to = self.beside(to)?.path_of(name)?;
        let from = self.path_of(from)?;
        Ok(self
            .wire
            .runtime
            .block_on(self.wire.share.rename_no_replace(&from, &to))?)
    }

    // A share makes no links.
    fn hard_link(&self, _from: &Path, to: &dyn Folder, _name: &Path) -> Result<()> {
        self.beside(to)?;
        Err(unsupported())
    }

    fn read_link(&self, _name: &Path) -> Result<PathBuf> {
        Err(unsupported())
    }

    fn symlink(&self, _target: &Path, _name: &Path, _to: LinkTo) -> Result<()> {
        Err(unsupported())
    }

    fn held_by(&self) -> HeldBy<'_> {
        HeldBy::Share(self)
    }

    fn remove_with_contents(self: Box<Self>) -> Result<()> {
        Ok(self.wire.remove_dir_all(&self.path)?)
    }
}
