// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The one owner of file operations.
//
// Everything that reads, writes, makes, moves or removes a file asks a
// `Disk` about a `Location`. What serves it is a backend: this machine's own
// filesystems, and in tests one that records what it is asked and answers
// as told. A caller never learns which, and decides on the `Cause` of a
// failure, never on its text.
//
// Every method named `*_blocking`, and every method of a `DiskFile`, stands
// until the storage has answered: a mount can hold it for minutes. On the
// async runtime use the method without the suffix, or `Disk::run` for work
// of several steps; both do it on a blocking thread.
//
// disk-guard: `local.rs` is the one file here that calls the filesystem.

use std::collections::VecDeque;
use std::fs::{File, Permissions};
use std::io::{self, IoSliceMut};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};

mod backend;
#[cfg(test)]
mod disk_guard_tests;
mod error;
mod folder;
mod local;
mod location;
mod mapping;
#[cfg(test)]
pub(crate) mod recording;
mod stream;
#[cfg(test)]
mod tests;

pub(crate) use backend::{Backend, Folder, Handle, Walk};
pub use backend::{
    CacheHint, EntryKind, FileId, HintAnswer, LinkTo, Listed, Listing, Look, OpenMode, Owner, Stat,
};
#[cfg(all(
    test,
    any(target_os = "linux", target_os = "android", target_os = "macos")
))]
pub(crate) use error::hard_link as link_refusal;
pub use error::{Cause, DiskError, Result};
pub use folder::{DiskFolder, Names};
pub use location::Location;
pub(crate) use mapping::Mapping;
pub use stream::{DiskCursor, DiskStream};

// The way to the storage. Cheap to clone: every clone is the same one.
#[derive(Clone)]
pub struct Disk {
    backend: Arc<dyn Backend>,
}

static LOCAL: LazyLock<Disk> = LazyLock::new(|| Disk::with(local::LocalBackend));

impl Disk {
    pub(crate) fn with(backend: impl Backend) -> Self {
        Self {
            backend: Arc::new(backend),
        }
    }

    // This machine's filesystems, one `Disk` for the process: for the
    // functions that take a path and have no `Disk` handed to them.
    pub fn local() -> &'static Self {
        &LOCAL
    }

    // A look at what `at` leads to, through links.
    pub fn stat_blocking(&self, at: &Location) -> Result<Stat> {
        self.backend.stat(at)
    }

    // A look at the entry itself: a link is not followed.
    pub fn stat_entry_blocking(&self, at: &Location) -> Result<Stat> {
        self.backend.stat_entry(at)
    }

    // Whether anything is there, through links.
    pub fn exists_blocking(&self, at: &Location) -> Result<bool> {
        self.backend.exists(at)
    }

    pub fn identity_blocking(&self, at: &Location) -> Result<FileId> {
        self.backend.identity(at)
    }

    // The entries of a folder, read as they are taken.
    pub fn list_blocking(&self, at: &Location) -> Result<Listing> {
        self.backend.list(at)
    }

    pub fn create_dir_all_blocking(&self, at: &Location) -> Result<()> {
        self.backend.create_dir_all(at)
    }

    // One folder, its parent already there: `Cause::Exists` when anything is
    // at `at`.
    pub fn create_dir_blocking(&self, at: &Location) -> Result<()> {
        self.backend.create_dir(at)
    }

    pub fn remove_file_blocking(&self, at: &Location) -> Result<()> {
        self.backend.remove_file(at)
    }

    // An empty folder.
    pub fn remove_dir_blocking(&self, at: &Location) -> Result<()> {
        self.backend.remove_dir(at)
    }

    // The folder with everything in it; a link in it goes, never what it
    // leads to.
    pub fn remove_dir_all_blocking(&self, at: &Location) -> Result<()> {
        self.backend.remove_dir_all(at)
    }

    // Replaces a file at `to`.
    pub fn rename_blocking(&self, from: &Location, to: &Location) -> Result<()> {
        self.backend.rename(from, to)
    }

    // Never replaces: `Cause::Exists` when something is at `to`, and
    // `Cause::Unsupported` where the filesystem cannot promise that in the
    // call itself.
    pub fn rename_no_replace_blocking(&self, from: &Location, to: &Location) -> Result<()> {
        self.backend.rename_no_replace(from, to)
    }

    // The bytes and permissions of `from`, in place of any file at `to`.
    pub fn copy_blocking(&self, from: &Location, to: &Location) -> Result<()> {
        self.backend.copy(from, to)
    }

    pub fn hard_link_blocking(&self, from: &Location, to: &Location) -> Result<()> {
        self.backend.hard_link(from, to)
    }

    // A link at `at` that says `target`, never over what is there.
    pub fn symlink_blocking(&self, target: &Path, at: &Location, to: LinkTo) -> Result<()> {
        self.backend.symlink(target, at, to)
    }

    pub fn read_link_blocking(&self, at: &Location) -> Result<PathBuf> {
        self.backend.read_link(at)
    }

    pub fn canonicalize_blocking(&self, at: &Location) -> Result<Location> {
        self.backend.canonicalize(at)
    }

    pub fn set_permissions_blocking(&self, at: &Location, permissions: Permissions) -> Result<()> {
        self.backend.set_permissions(at, permissions)
    }

    // The entry itself given to `owner`: a link is not followed.
    pub fn set_owner_blocking(&self, at: &Location, owner: Owner) -> Result<()> {
        self.backend.set_owner(at, owner)
    }

    // What was written at `at` is on the disk when it returns; for a folder,
    // its entries, where the platform opens one.
    pub fn sync_blocking(&self, at: &Location) -> Result<()> {
        self.backend.sync(at)
    }

    pub fn open_blocking(&self, at: &Location, mode: OpenMode) -> Result<DiskFile> {
        self.backend.open(at, mode).map(DiskFile)
    }

    // Every byte of the file, or of the pipe until its writers are gone.
    pub fn read_blocking(&self, at: &Location) -> Result<Vec<u8>> {
        self.read_first_blocking(at, u64::MAX)
    }

    // [`Self::read_blocking`], and no more than its first `most` bytes.
    pub fn read_first_blocking(&self, at: &Location, most: u64) -> Result<Vec<u8>> {
        self.backend.open(at, OpenMode::Read)?.read_on(most)
    }

    // [`Self::read_blocking`] as text: a file that is not UTF-8 is refused.
    pub fn read_to_string_blocking(&self, at: &Location) -> Result<String> {
        Ok(io::read_to_string(self.read_blocking(at)?.as_slice())?)
    }

    // The file made, or emptied, and given `bytes`.
    pub fn write_blocking(&self, at: &Location, bytes: &[u8]) -> Result<()> {
        self.open_blocking(at, OpenMode::Replace)?
            .write_all_at(0, bytes)
    }

    // A folder a name under it cannot lead out of.
    pub(crate) fn open_folder_blocking(&self, at: &Location) -> Result<Box<dyn Folder>> {
        self.backend.open_folder(at)
    }

    // A file some other code opened, from here on this disk's.
    pub(crate) fn adopt(&self, file: File) -> DiskFile {
        DiskFile(self.backend.adopt(file))
    }

    // `work` on a blocking thread, for steps that belong together. A panic
    // in it goes on in the caller.
    pub async fn run<R: Send + 'static>(
        &self,
        work: impl FnOnce(&Self) -> Result<R> + Send + 'static,
    ) -> Result<R> {
        let disk = self.clone();
        let done =
            weaver_server_base::runtime::panic_trap::spawn_blocking(move || work(&disk)).await;
        match done {
            Ok(done) => done,
            Err(stopped) => match stopped.try_into_panic() {
                Ok(panic) => std::panic::resume_unwind(panic),
                Err(cancelled) => Err(io::Error::other(cancelled).into()),
            },
        }
    }

    pub async fn stat(&self, at: Location) -> Result<Stat> {
        self.run(move |disk| disk.stat_blocking(&at)).await
    }

    pub async fn stat_entry(&self, at: Location) -> Result<Stat> {
        self.run(move |disk| disk.stat_entry_blocking(&at)).await
    }

    pub async fn exists(&self, at: Location) -> Result<bool> {
        self.run(move |disk| disk.exists_blocking(&at)).await
    }

    // The entries of a folder, read a batch at a time as they are taken.
    pub async fn list(&self, at: Location) -> Result<Entries> {
        let mut entries = Entries {
            disk: self.clone(),
            read: VecDeque::new(),
            rest: Some(self.run(move |disk| disk.list_blocking(&at)).await?),
        };
        entries.read_batch().await?;
        Ok(entries)
    }

    pub async fn create_dir_all(&self, at: Location) -> Result<()> {
        self.run(move |disk| disk.create_dir_all_blocking(&at))
            .await
    }

    pub async fn remove_file(&self, at: Location) -> Result<()> {
        self.run(move |disk| disk.remove_file_blocking(&at)).await
    }

    pub async fn create_dir(&self, at: Location) -> Result<()> {
        self.run(move |disk| disk.create_dir_blocking(&at)).await
    }

    pub async fn remove_dir(&self, at: Location) -> Result<()> {
        self.run(move |disk| disk.remove_dir_blocking(&at)).await
    }

    pub async fn remove_dir_all(&self, at: Location) -> Result<()> {
        self.run(move |disk| disk.remove_dir_all_blocking(&at))
            .await
    }

    pub async fn rename(&self, from: Location, to: Location) -> Result<()> {
        self.run(move |disk| disk.rename_blocking(&from, &to)).await
    }

    pub async fn rename_no_replace(&self, from: Location, to: Location) -> Result<()> {
        self.run(move |disk| disk.rename_no_replace_blocking(&from, &to))
            .await
    }

    pub async fn open(&self, at: Location, mode: OpenMode) -> Result<DiskFile> {
        self.run(move |disk| disk.open_blocking(&at, mode)).await
    }
}

impl std::fmt::Debug for Disk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Disk").finish_non_exhaustive()
    }
}

// A folder being listed from the async runtime (`Disk::list`).
pub struct Entries {
    disk: Disk,
    // Read and not taken yet.
    read: VecDeque<Result<Listed>>,
    // None once the end was read.
    rest: Option<Listing>,
}

impl Entries {
    // How many entries one trip to a blocking thread reads.
    const BATCH: usize = 32;

    // The next entry; none at the end. After a failure the listing goes on.
    pub async fn next(&mut self) -> Result<Option<Listed>> {
        if self.read.is_empty() {
            self.read_batch().await?;
        }
        self.read.pop_front().transpose()
    }

    async fn read_batch(&mut self) -> Result<()> {
        let Some(mut rest) = self.rest.take() else {
            return Ok(());
        };
        (self.read, self.rest) = self
            .disk
            .run(move |_| {
                let mut read = VecDeque::with_capacity(Self::BATCH);
                while read.len() < Self::BATCH {
                    match rest.next() {
                        Some(entry) => {
                            let failed = entry.is_err();
                            read.push_back(entry);
                            if failed {
                                break;
                            }
                        }
                        None => return Ok((read, None)),
                    }
                }
                Ok((read, Some(rest)))
            })
            .await?;
        Ok(())
    }
}

// An open file, closed when it is dropped. Each call is one call to the
// backend and stands until the storage has answered.
pub struct DiskFile(Box<dyn Handle>);

impl From<Box<dyn Handle>> for DiskFile {
    fn from(file: Box<dyn Handle>) -> Self {
        Self(file)
    }
}

impl std::fmt::Debug for DiskFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskFile").finish_non_exhaustive()
    }
}

impl DiskFile {
    // One read; fewer bytes than asked for is no error, and none is the end.
    pub fn read_at(&self, offset: u64, out: &mut [u8]) -> Result<usize> {
        self.0.read_at(offset, out)
    }

    // All of `out`, or `UnexpectedEof` when the file ends first.
    pub fn read_exact_at(&self, offset: u64, out: &mut [u8]) -> Result<()> {
        let mut filled = 0;
        while filled < out.len() {
            match self.read_at(offset + filled as u64, &mut out[filled..]) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "failed to fill whole buffer",
                    )
                    .into());
                }
                Ok(read) => filled += read,
                Err(error) if error.cause() == Cause::Other(io::ErrorKind::Interrupted) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    // `bufs` filled whole, one after the other, from the bytes at `offset`,
    // in as few reads as the platform allows; `UnexpectedEof` when the file
    // ends first.
    pub fn read_exact_vectored_at(&self, offset: u64, bufs: &mut [&mut [u8]]) -> Result<()> {
        let mut slices: Vec<IoSliceMut<'_>> =
            bufs.iter_mut().map(|buf| IoSliceMut::new(buf)).collect();
        let mut left: &mut [IoSliceMut<'_>] = &mut slices;
        // Empty ones first in line go: a read of no bytes tells the end too.
        IoSliceMut::advance_slices(&mut left, 0);
        let mut at = offset;
        while !left.is_empty() {
            match self.0.read_vectored_at(at, left) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()),
                Ok(read) => {
                    at += read as u64;
                    IoSliceMut::advance_slices(&mut left, read);
                }
                Err(error) if error.cause() == Cause::Other(io::ErrorKind::Interrupted) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    // The file from its start to its end, or its first `most` bytes, wherever
    // it was read before.
    pub fn read_up_to(&self, most: u64) -> Result<Vec<u8>> {
        let mut read = Vec::new();
        let mut part = [0u8; 8192];
        loop {
            let left = most.saturating_sub(read.len() as u64);
            let want = usize::try_from(left).unwrap_or(part.len()).min(part.len());
            match self.read_at(read.len() as u64, &mut part[..want]) {
                Ok(0) => return Ok(read),
                Ok(count) => read.extend_from_slice(&part[..count]),
                Err(error) if error.cause() == Cause::Other(io::ErrorKind::Interrupted) => {}
                Err(error) => return Err(error),
            }
        }
    }

    pub fn write_all_at(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        self.0.write_all_at(offset, bytes)
    }

    pub fn set_len(&self, len: u64) -> Result<()> {
        self.0.set_len(len)
    }

    pub fn len(&self) -> Result<u64> {
        self.stat().map(|stat| stat.len)
    }

    pub fn is_empty(&self) -> Result<bool> {
        self.len().map(|len| len == 0)
    }

    pub fn stat(&self) -> Result<Stat> {
        self.0.stat()
    }

    pub fn identity(&self) -> Result<FileId> {
        self.0.identity()
    }

    pub fn set_permissions(&self, permissions: Permissions) -> Result<()> {
        self.0.set_permissions(permissions)
    }

    // A region never written takes no space from here on.
    pub fn mark_sparse(&self) -> Result<()> {
        self.0.mark_sparse()
    }

    // Whether the filesystem keeps an unwritten length as a hole; none when
    // it could not be told.
    pub fn makes_holes(&self) -> Option<bool> {
        self.0.makes_holes()
    }

    pub fn hint(&self, hint: CacheHint, offset: u64, len: u64) -> Result<HintAnswer> {
        self.0.hint(hint, offset, len)
    }

    // Disk space for `len` bytes from the start, the file that long after.
    pub fn reserve(&self, len: u64) -> Result<()> {
        self.0.reserve(len)
    }

    // Everything written is on the disk when it returns.
    pub fn sync(&self) -> Result<()> {
        self.0.sync()
    }

    pub(crate) fn map(&self, len: usize) -> Result<Mapping> {
        self.0.map(len)
    }

    pub(crate) fn wants_write_out(&self) -> bool {
        self.0.wants_write_out()
    }

    pub(crate) fn start_write_out(&self) -> Result<()> {
        self.0.start_write_out()
    }

    // The file as this machine opened it, for code that still reads and
    // writes one itself.
    pub fn into_local(self) -> Result<File> {
        self.0
            .into_local()
            .ok_or_else(|| io::Error::from(io::ErrorKind::Unsupported).into())
    }
}
