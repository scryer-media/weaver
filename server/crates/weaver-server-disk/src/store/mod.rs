// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The one owner of file operations.
//
// Everything that reads, writes, makes, moves or removes a file asks a
// `Disk` about a `Location`. What serves it is a backend: this machine's own
// filesystems, a share on the network, and in tests one that records what it
// is asked and answers as told. A caller never learns which, and decides on
// the `Cause` of a failure, never on its text.
//
// Every method named `*_blocking`, and every method of a `DiskFile`, stands
// until the storage has answered: a mount can hold it for minutes. On the
// async runtime use the method without the suffix, or `Disk::run` for work
// of several steps; both do it on a blocking thread.
//
// disk-guard: `local.rs` is the one file here that calls the filesystem.

use std::collections::VecDeque;
use std::fs::{File, Permissions};
use std::io::{self, IoSlice, IoSliceMut};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};

use tokio::runtime::Handle as Runtime;

mod backend;
#[cfg(test)]
mod both_tests;
#[cfg(test)]
mod disk_guard_tests;
mod error;
mod folder;
mod local;
mod location;
mod mapping;
#[cfg(test)]
pub(crate) mod recording;
mod shares;
mod smb;
#[cfg(test)]
mod smb_tests;
mod space;
mod stream;
#[cfg(any(test, feature = "test-support"))]
pub mod test_shares;
#[cfg(test)]
mod tests;

pub(crate) use backend::{Backend, Folder, Handle, Walk};
pub use backend::{
    CacheHint, EntryKind, EntryLook, FileId, HintAnswer, LinkTo, Listed, Listing, Look, OpenMode,
    Owner, Stat, Synced,
};
#[cfg(all(
    test,
    any(target_os = "linux", target_os = "android", target_os = "macos")
))]
pub(crate) use error::hard_link as link_refusal;
pub(crate) use error::rename_not_offered;
pub use error::{Cause, DiskError, Result};
pub use folder::{DiskFolder, Names};
use location::Storage;
pub use location::{Location, LocationRef, Named, Viewed};
pub(crate) use mapping::Mapping;
pub use shares::{
    LocationRefused, NamePolicy, NameRefused, Share, ShareError, ShareKey, SharePath, ShareSource,
    ShareUnavailable,
};
pub use space::{DiskProbeError, Space};
pub use stream::{DiskCursor, DiskStream};

// The way to the storage. Cheap to clone: every clone is the same one.
#[derive(Clone)]
pub struct Disk {
    // Every location on this machine.
    backend: Arc<dyn Backend>,
    shares: Shares,
}

// What serves the locations on a share.
#[derive(Clone)]
enum Shares {
    // What `install_shares` gave the process, once it has.
    Installed,
    Given(Arc<dyn Backend>),
}

static LOCAL: LazyLock<Disk> = LazyLock::new(|| Disk {
    backend: Arc::new(local::LocalBackend),
    shares: Shares::Installed,
});

static INSTALLED: OnceLock<Arc<dyn Backend>> = OnceLock::new();

// Shares were given to the process before, and stay as they were.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the process has its shares already")]
pub struct SharesInstalled;

// The shares `Disk::local` reaches, given once at start-up: who hands out
// their connections, and the runtime of several threads that drives them.
// Until then a location on a share is `Cause::Unsupported`.
pub fn install_shares(
    source: Arc<dyn ShareSource>,
    runtime: Runtime,
) -> std::result::Result<(), SharesInstalled> {
    INSTALLED
        .set(Arc::new(smb::SmbBackend::new(source, runtime)))
        .map_err(|_| SharesInstalled)
}

// How many bytes a copy between two kinds of storage holds at once.
const COPY_BUFFER_BYTES: usize = 1024 * 1024;

// How many bytes a unique name is made of, and how many names are
// tried before the folder is taken to refuse them all.
const UNIQUE_BYTES: usize = 8;
const UNIQUE_NAMES: usize = 64;

// Bytes no other call in this process had, for
// `Disk::create_unique_blocking`: they count on from a number the system drew
// at random once. Without that draw there are none, and the next call asks
// again.
pub fn process_unique(out: &mut [u8; UNIQUE_BYTES]) -> io::Result<()> {
    static FIRST: OnceLock<u64> = OnceLock::new();
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let first = match FIRST.get() {
        Some(first) => *first,
        None => {
            let mut drawn = [0u8; UNIQUE_BYTES];
            getrandom::fill(&mut drawn).map_err(io::Error::other)?;
            *FIRST.get_or_init(|| u64::from_ne_bytes(drawn))
        }
    };
    let next = NEXT.fetch_add(1, Ordering::Relaxed);
    *out = first.wrapping_add(next).to_be_bytes();
    Ok(())
}

impl Disk {
    #[cfg(test)]
    pub(crate) fn with(backend: impl Backend) -> Self {
        Self {
            backend: Arc::new(backend),
            shares: Shares::Installed,
        }
    }

    // This machine's filesystems and the shares `source` has connections to,
    // driven by `runtime`, one of several threads.
    pub fn with_shares(source: Arc<dyn ShareSource>, runtime: Runtime) -> Self {
        Self {
            backend: Arc::new(local::LocalBackend),
            shares: Shares::Given(Arc::new(smb::SmbBackend::new(source, runtime))),
        }
    }

    // This machine's filesystems, one `Disk` for the process: for the
    // functions that take a path and have no `Disk` handed to them.
    pub fn local() -> &'static Self {
        &LOCAL
    }

    // What serves `at`.
    fn serving<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<&dyn Backend> {
        let shares = match at.into().storage() {
            Storage::Local => return Ok(self.backend.as_ref()),
            Storage::Share(_) => match &self.shares {
                Shares::Installed => INSTALLED.get(),
                Shares::Given(backend) => Some(backend),
            },
        };
        match shares {
            Some(backend) => Ok(backend.as_ref()),
            None => Err(io::Error::from(io::ErrorKind::Unsupported).into()),
        }
    }

    // What serves both, where one call can: two storages share no names.
    fn serving_both(&self, from: &Location, to: &Location) -> Result<&dyn Backend> {
        match from.storage() == to.storage() {
            true => self.serving(from),
            false => Err(io::Error::from(io::ErrorKind::CrossesDevices).into()),
        }
    }

    // A look at what `at` leads to, through links.
    pub fn stat_blocking<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<Stat> {
        let at = at.into();
        self.serving(at)?.stat(at)
    }

    // A look at the entry itself: a link is not followed.
    pub fn stat_entry_blocking<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<Stat> {
        let at = at.into();
        self.serving(at)?.stat_entry(at)
    }

    // Whether anything is there, through links.
    pub fn exists_blocking(&self, at: &Location) -> Result<bool> {
        self.serving(at)?.exists(at)
    }

    pub fn identity_blocking<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<FileId> {
        let at = at.into();
        self.serving(at)?.identity(at)
    }

    // `identity_blocking` of the entry itself: a link is not followed.
    pub fn entry_identity_blocking(&self, at: &Location) -> Result<FileId> {
        self.serving(at)?.entry_identity(at)
    }

    // The space of the filesystem or the share `at` is on, where something is
    // there.
    pub fn space_blocking<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<Space> {
        let at = at.into();
        self.serving(at)?.space(at)
    }

    // The entries of a folder, read as they are taken.
    pub fn list_blocking<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<Listing> {
        let at = at.into();
        self.serving(at)?.list(at)
    }

    // Whether a file can be renamed from one to the other: on this machine
    // both are on one filesystem, on the network both on one share. Each is
    // looked at as the entry it leads to.
    pub fn same_volume_blocking(&self, one: &Location, other: &Location) -> Result<bool> {
        match (one.storage(), other.storage()) {
            (Storage::Local, Storage::Local) => {
                let volume = |at| {
                    let found = self.stat_blocking(at)?;
                    match found.id {
                        Some(id) => Ok(id.volume),
                        None => self.identity_blocking(at).map(|id| id.volume),
                    }
                };
                Ok(volume(one)? == volume(other)?)
            }
            (one, other) => Ok(one == other),
        }
    }

    pub fn create_dir_all_blocking<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<()> {
        let at = at.into();
        self.serving(at)?.create_dir_all(at)
    }

    // One folder, its parent already there: `Cause::Exists` when anything is
    // at `at`.
    pub fn create_dir_blocking(&self, at: &Location) -> Result<()> {
        self.serving(at)?.create_dir(at)
    }

    pub fn remove_file_blocking(&self, at: &Location) -> Result<()> {
        self.serving(at)?.remove_file(at)
    }

    // An empty folder.
    pub fn remove_dir_blocking<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<()> {
        let at = at.into();
        self.serving(at)?.remove_dir(at)
    }

    // The folder with everything in it; a link in it goes, never what it
    // leads to.
    pub fn remove_dir_all_blocking(&self, at: &Location) -> Result<()> {
        self.serving(at)?.remove_dir_all(at)
    }

    // Replaces a file at `to`.
    pub fn rename_blocking(&self, from: &Location, to: &Location) -> Result<()> {
        self.serving_both(from, to)?.rename(from, to)
    }

    // Never replaces: `Cause::Exists` when something is at `to`, and
    // `Cause::Unsupported` where the filesystem cannot promise that in the
    // call itself.
    pub fn rename_no_replace_blocking(&self, from: &Location, to: &Location) -> Result<()> {
        self.serving_both(from, to)?.rename_no_replace(from, to)
    }

    // The bytes of `from`, in place of any file at `to`, and on this machine
    // its permissions. A share copies its own file where it can, and never
    // over another; any other way the bytes come through here.
    pub fn copy_blocking(&self, from: &Location, to: &Location) -> Result<()> {
        match (from.storage(), to.storage()) {
            (Storage::Local, Storage::Local) => return self.serving(from)?.copy(from, to),
            (Storage::Share(source), Storage::Share(target)) if source == target => {
                match self.serving(from)?.copy(from, to) {
                    Err(error) if matches!(error.cause(), Cause::Unsupported | Cause::Exists) => {}
                    copied => return copied,
                }
            }
            (Storage::Share(_), Storage::Share(_))
            | (Storage::Local, Storage::Share(_))
            | (Storage::Share(_), Storage::Local) => {}
        }
        self.copy_bytes(from, to)
    }

    // `from` read and `to` written, a buffer at a time. The target is cut
    // last: the two may be one file under two names, which then keeps what
    // it holds.
    fn copy_bytes(&self, from: &Location, to: &Location) -> Result<()> {
        let source = self.open_blocking(from, OpenMode::Read)?;
        let target = self.open_blocking(to, OpenMode::ReadWrite)?;
        let mut buffer = vec![0; COPY_BUFFER_BYTES];
        let mut copied = 0;
        loop {
            match source.read_at(copied, &mut buffer) {
                Ok(0) => return target.set_len(copied),
                Ok(read) => {
                    target.write_all_at(copied, &buffer[..read])?;
                    copied += read as u64;
                }
                Err(error) if error.cause() == Cause::Other(io::ErrorKind::Interrupted) => {}
                Err(error) => return Err(error),
            }
        }
    }

    pub fn hard_link_blocking(&self, from: &Location, to: &Location) -> Result<()> {
        self.serving_both(from, to)?.hard_link(from, to)
    }

    // A link at `at` that says `target`, never over what is there.
    pub fn symlink_blocking(&self, target: &Path, at: &Location, to: LinkTo) -> Result<()> {
        self.serving(at)?.symlink(target, at, to)
    }

    pub fn read_link_blocking(&self, at: &Location) -> Result<PathBuf> {
        self.serving(at)?.read_link(at)
    }

    pub fn canonicalize_blocking<'a>(&self, at: impl Into<LocationRef<'a>>) -> Result<Location> {
        let at = at.into();
        self.serving(at)?.canonicalize(at)
    }

    pub fn set_permissions_blocking(&self, at: &Location, permissions: Permissions) -> Result<()> {
        self.serving(at)?.set_permissions(at, permissions)
    }

    // The entry itself given to `owner`: a link is not followed.
    pub fn set_owner_blocking(&self, at: &Location, owner: Owner) -> Result<()> {
        self.serving(at)?.set_owner(at, owner)
    }

    // What was written at `at` is on the disk when it returns, unless the
    // filesystem has no sync; for a folder, its entries, where the platform
    // opens one.
    pub fn sync_blocking(&self, at: &Location) -> Result<Synced> {
        self.serving(at)?.sync(at)
    }

    pub fn open_blocking(&self, at: &Location, mode: OpenMode) -> Result<DiskFile> {
        self.serving(at)?.open(at, mode).map(DiskFile)
    }

    // Every byte of the file, or of the pipe until its writers are gone.
    pub fn read_blocking(&self, at: &Location) -> Result<Vec<u8>> {
        self.read_first_blocking(at, u64::MAX)
    }

    // [`Self::read_blocking`], and no more than its first `most` bytes.
    pub fn read_first_blocking(&self, at: &Location, most: u64) -> Result<Vec<u8>> {
        self.serving(at)?.open(at, OpenMode::Read)?.read_on(most)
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
        self.serving(at)?.open_folder(at)
    }

    // A new file in `folder`, named `prefix` and what `unique` gave, with
    // where it is. A name already taken is passed over for the next.
    pub fn create_unique_blocking(
        &self,
        folder: &Location,
        prefix: &str,
        unique: &mut dyn FnMut(&mut [u8; UNIQUE_BYTES]) -> io::Result<()>,
    ) -> Result<(Location, DiskFile)> {
        for _ in 0..UNIQUE_NAMES {
            let mut drawn = [0u8; UNIQUE_BYTES];
            unique(&mut drawn)?;
            let mut name = String::with_capacity(prefix.len() + 2 * UNIQUE_BYTES);
            name.push_str(prefix);
            for byte in drawn {
                name.push(char::from(b"0123456789abcdef"[usize::from(byte >> 4)]));
                name.push(char::from(b"0123456789abcdef"[usize::from(byte & 0xf)]));
            }
            let at = folder.join(name);
            match self.open_blocking(&at, OpenMode::CreateNewPrivate) {
                Ok(file) => return Ok((at, file)),
                Err(error) if error.cause() == Cause::Exists => {}
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::from(io::ErrorKind::AlreadyExists).into())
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
        let (read, rest) = self
            .run(move |disk| Ok(Entries::batch(disk.list_blocking(&at)?)))
            .await?;
        Ok(Entries {
            disk: self.clone(),
            read,
            rest,
        })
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
        let Some(rest) = self.rest.take() else {
            return Ok(());
        };
        (self.read, self.rest) = self.disk.run(move |_| Ok(Self::batch(rest))).await?;
        Ok(())
    }

    // The next entries of `rest`, up to one that failed, and what is left.
    fn batch(mut rest: Listing) -> (VecDeque<Result<Listed>>, Option<Listing>) {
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
                None => return (read, None),
            }
        }
        (read, Some(rest))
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
        // What makes its bytes up as they are read says no length.
        let len = self.len().map_or(0, |len| len.min(most));
        let len = usize::try_from(len).unwrap_or(0);
        let mut read = Vec::new();
        read.try_reserve_exact(len)
            .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
        read.resize(len, 0);
        let mut filled = 0;
        loop {
            // Past the length told, the bytes come through here, so a file
            // that ends where it said takes no more room.
            let mut more = [0u8; 8192];
            let left = usize::try_from(most.saturating_sub(filled as u64)).unwrap_or(more.len());
            let past = filled == read.len();
            let into = match past {
                true => &mut more[..left.min(8192)],
                false => &mut read[filled..],
            };
            match self.read_at(filled as u64, into) {
                Ok(0) => {
                    read.truncate(filled);
                    return Ok(read);
                }
                Ok(count) => {
                    if past {
                        read.extend_from_slice(&more[..count]);
                    }
                    filled += count;
                }
                Err(error) if error.cause() == Cause::Other(io::ErrorKind::Interrupted) => {}
                Err(error) => return Err(error),
            }
        }
    }

    // As much of `bufs`, one after the other, as one write takes at `offset`.
    pub(crate) fn write_vectored_at(&self, offset: u64, bufs: &[IoSlice<'_>]) -> Result<usize> {
        self.0.write_vectored_at(offset, bufs)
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

    // The names the file has on its storage, its hard links; none where the
    // storage does not say, as a share does not.
    pub fn links(&self) -> Result<Option<u64>> {
        self.0.links()
    }

    // A copy of the file at `to`, which must be free, that takes no room and
    // shares its bytes until either is written. The bytes are never copied:
    // `Cause::Unsupported` or `Cause::CrossDevice` where the filesystem has
    // no such call or not between these two, and nothing is made.
    pub fn clone_to(&self, to: &Location) -> Result<()> {
        self.0.clone_to(to)
    }

    // `clone_to` the entry `name` directly in `folder`.
    pub(crate) fn clone_into(&self, folder: &DiskFolder, name: &Path) -> Result<()> {
        self.0.clone_into(folder.raw(), name)
    }

    // The file's bytes and permissions as the entry `name` of `folder`, which
    // must be free, by the system's own copy: `Cause::Unsupported` where there
    // is none between the two, and nothing is made.
    pub(crate) fn copy_into(&self, folder: &DiskFolder, name: &Path) -> Result<()> {
        self.0.copy_into(folder.raw(), name)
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

    // Everything written is on the disk when it returns, unless the filesystem
    // has no sync.
    pub fn sync(&self) -> Result<Synced> {
        self.0.sync()
    }

    // `sync` for the bytes and the length alone: the file's times may still
    // be on their way. On a share the two are one.
    pub fn sync_data(&self) -> Result<Synced> {
        self.0.sync_data()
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
