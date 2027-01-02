// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent's files on disk, as its metainfo lists them under the directory
// they are placed in. Verified pieces are written to them by the writer of
// the volume they are on (`super::writes`), and peers are served and pieces
// checked from here: these files are the torrent's own, whatever unpacking
// makes of them beside.
//
// Handles to read are shared by every torrent through one pool, so a file read again
// and again, as a seed's are by its peers, is opened once rather than at
// every read (libtorrent `file_pool`). A handle is known by a key, never by
// path: a file takes fresh keys whenever it may have moved, so no handle
// outlives the file it was opened on. At most `CAPACITY` stay open, the
// least recently used closed first; one not used for `IDLE` is closed by a
// sweep that runs only while any is open.

use std::collections::HashSet;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard};
use std::time::Duration;

use tokio::time::Instant;
use weaver_torrent::session_stats::disk::FileEnds;

use super::layout::PieceLayout;
use super::model::Renamed;
use super::shared::{Doubt, Shared};
use weaver_server_disk::operations::disk::beneath::{self, Access, BeneathError};
use weaver_server_disk::operations::disk::save_folder::{FolderChanged, SaveFolder};
#[cfg(any(target_os = "linux", target_os = "android"))]
use weaver_server_disk::store::CacheHint;
use weaver_server_disk::store::{Cause, Disk, DiskFile, Location};

// What every torrent's file calls and the handle pool did since the process
// started: one relaxed add per call, read by a scrape without a lock. The
// handles are shared by every route, so these are not counted by route.
#[derive(Debug, Default)]
pub struct FileStats {
    // Files opened because no handle was open under their key, and handles
    // closed to make room for one or for going unused.
    opens: AtomicU64,
    closed_for_room: AtomicU64,
    closed_idle: AtomicU64,
    // Positional calls. Their bytes and their time are counted once, by the
    // session whose disk call they serve.
    writes: AtomicU64,
    reads: AtomicU64,
    // Calls that did not start where the last one of the same file ended.
    write_seeks: AtomicU64,
    read_seeks: AtomicU64,
}

/// One direction of the file calls.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FileCallsSnapshot {
    pub calls: u64,
    /// Calls that did not start where the last one of the same file ended.
    pub seeks: u64,
}

/// The file calls of every torrent, and the handle pool, since the process
/// started.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FileStatsSnapshot {
    pub opens: u64,
    pub closed_for_room: u64,
    pub closed_idle: u64,
    pub writes: FileCallsSnapshot,
    pub reads: FileCallsSnapshot,
}

pub static STATS: FileStats = FileStats::new();

impl FileStats {
    const fn new() -> Self {
        Self {
            opens: AtomicU64::new(0),
            closed_for_room: AtomicU64::new(0),
            closed_idle: AtomicU64::new(0),
            writes: AtomicU64::new(0),
            reads: AtomicU64::new(0),
            write_seeks: AtomicU64::new(0),
            read_seeks: AtomicU64::new(0),
        }
    }

    pub fn snapshot(&self) -> FileStatsSnapshot {
        FileStatsSnapshot {
            opens: self.opens.load(Ordering::Relaxed),
            closed_for_room: self.closed_for_room.load(Ordering::Relaxed),
            closed_idle: self.closed_idle.load(Ordering::Relaxed),
            writes: FileCallsSnapshot {
                calls: self.writes.load(Ordering::Relaxed),
                seeks: self.write_seeks.load(Ordering::Relaxed),
            },
            reads: FileCallsSnapshot {
                calls: self.reads.load(Ordering::Relaxed),
                seeks: self.read_seeks.load(Ordering::Relaxed),
            },
        }
    }
}

// A call of `len` bytes at `offset` of a file whose last call of the kind
// ended at `last_end`: counted in `calls`, and in `seeks` when it does not
// start there.
fn counted(last_end: &AtomicU64, offset: u64, len: usize, calls: &AtomicU64, seeks: &AtomicU64) {
    calls.fetch_add(1, Ordering::Relaxed);
    if last_end.swap(offset + len as u64, Ordering::Relaxed) != offset {
        seeks.fetch_add(1, Ordering::Relaxed);
    }
}

// qBittorrent's `FilePoolSize` default; libtorrent's own `file_pool_size`
// is 40.
pub(crate) const CAPACITY: usize = 100;
// libtorrent `close_file_interval` on Windows. libtorrent closes nothing for
// idleness elsewhere; here every platform lets an idle handle go, so a
// torrent no peer reads holds no descriptor.
pub(crate) const IDLE: Duration = Duration::from_secs(240);

struct Handle {
    key: u64,
    file: Arc<DiskFile>,
    used: Instant,
    // When it was last used, in uses: the least recently used is the one
    // with the lowest, whatever the clock says.
    turn: u64,
}

struct Handles {
    open: Vec<Handle>,
    turns: u64,
    // Whether a sweep is running; set and cleared under the lock, so a
    // handle opened as the last sweep ends starts the next.
    sweeping: bool,
}

// A pool of handles. Every torrent's files open through `SHARED`; a test
// makes its own, so no other test's opens or clock reach it.
pub(crate) struct HandlePool(Mutex<Handles>);

pub(crate) static SHARED: HandlePool = HandlePool::new();

impl std::fmt::Debug for HandlePool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HandlePool").finish_non_exhaustive()
    }
}

static NEXT_KEY: AtomicU64 = AtomicU64::new(1);

// A key no handle is open under, in any pool.
fn key() -> u64 {
    NEXT_KEY.fetch_add(1, Ordering::Relaxed)
}

impl Handles {
    // The handle under `key`, marked used now.
    fn used(&mut self, key: u64, now: Instant) -> Option<Arc<DiskFile>> {
        self.turns += 1;
        let turn = self.turns;
        let handle = self.open.iter_mut().find(|handle| handle.key == key)?;
        handle.used = now;
        handle.turn = turn;
        Some(Arc::clone(&handle.file))
    }
}

impl HandlePool {
    pub(crate) const fn new() -> Self {
        Self(Mutex::new(Handles {
            open: Vec::new(),
            turns: 0,
            sweeping: false,
        }))
    }

    fn handles(&self) -> std::sync::MutexGuard<'_, Handles> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The handle open under `key`, opened by `open` when none is.
    fn open(
        &'static self,
        key: u64,
        open: impl FnOnce() -> io::Result<DiskFile>,
    ) -> io::Result<Arc<DiskFile>> {
        let now = Instant::now();
        if let Some(file) = self.handles().used(key, now) {
            return Ok(file);
        }
        // Opened outside the lock: another open never waits on it.
        let file = Arc::new(open()?);
        STATS.opens.fetch_add(1, Ordering::Relaxed);
        let mut handles = self.handles();
        if let Some(file) = handles.used(key, now) {
            return Ok(file);
        }
        if handles.open.len() >= CAPACITY
            && let Some(oldest) = (0..handles.open.len()).min_by_key(|&at| handles.open[at].turn)
        {
            handles.open.swap_remove(oldest);
            STATS.closed_for_room.fetch_add(1, Ordering::Relaxed);
        }
        handles.turns += 1;
        let turn = handles.turns;
        handles.open.push(Handle {
            key,
            file: Arc::clone(&file),
            used: now,
            turn,
        });
        if !handles.sweeping
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            handles.sweeping = true;
            runtime.spawn(self.sweep());
        }
        Ok(file)
    }

    // The handles under `keys` are closed once their last use ends.
    fn forget(&self, keys: &[u64]) {
        self.handles()
            .open
            .retain(|handle| !keys.contains(&handle.key));
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn is_open(&self, key: u64) -> bool {
        self.handles().open.iter().any(|handle| handle.key == key)
    }

    // Closes each handle once it has gone `IDLE` unused, sleeping until the
    // first one could, and ends when none is open.
    async fn sweep(&'static self) {
        loop {
            let next = {
                let mut handles = self.handles();
                let now = Instant::now();
                let before = handles.open.len();
                handles
                    .open
                    .retain(|handle| now.duration_since(handle.used) < IDLE);
                let closed = before - handles.open.len();
                if closed > 0 {
                    STATS
                        .closed_idle
                        .fetch_add(closed as u64, Ordering::Relaxed);
                }
                let Some(oldest) = handles.open.iter().map(|handle| handle.used).min() else {
                    handles.sweeping = false;
                    return;
                };
                oldest + IDLE
            };
            tokio::time::sleep_until(next).await;
        }
    }
}

// Where the files are, what each is named there, and the keys their
// handles to read are open under.
struct At {
    folder: Arc<SaveFolder>,
    // Each file's path under the directory now; none for padding, which is
    // never on disk. Changed only under the write lock, by a rename.
    names: Arc<Vec<Option<PathBuf>>>,
    // One changes while the files stay where they are when its file is
    // replaced there (`Placed::renew`).
    reads: Vec<AtomicU64>,
    // No read is made of the files: a move left one among them that is not
    // the torrent's own while the torrent still holds its pieces as had
    // (`Files::relocate`), until those are forgotten (`Files::let_read`,
    // which the store calls wherever it forgets every piece).
    // Read under the guard every read already takes to learn where the
    // files are.
    shut: bool,
}

impl At {
    fn new(folder: Arc<SaveFolder>, names: Arc<Vec<Option<PathBuf>>>, shut: bool) -> Self {
        Self {
            folder,
            reads: (0..names.len()).map(|_| AtomicU64::new(key())).collect(),
            names,
            shut,
        }
    }

    // The key the file's handle to read is open under.
    fn key(&self, file: usize) -> u64 {
        self.reads[file].load(Ordering::Acquire)
    }

    fn keys(&self) -> Vec<u64> {
        (0..self.reads.len()).map(|file| self.key(file)).collect()
    }

    // A read is refused while the files are shut.
    fn read(&self) -> io::Result<()> {
        if self.shut {
            return Err(weaver_torrent::storage::FilesShut::refused());
        }
        Ok(())
    }

    fn dir(&self) -> &Location {
        self.folder.dir()
    }

    // The file opened to be read. One whose folder leads elsewhere by now is
    // refused as the files shut are: what is there is not the torrent's.
    fn open(&self, name: &Path) -> io::Result<DiskFile> {
        self.folder.open_file(name, Access::Read).map_err(|error| {
            if FolderChanged::is_beneath(&error) {
                weaver_torrent::storage::FilesShut::refused()
            } else {
                error.into()
            }
        })
    }

    // The file's path under the directory; an error for padding, which is
    // never on disk.
    fn name(&self, file: usize) -> io::Result<&Path> {
        self.names
            .get(file)
            .and_then(Option::as_deref)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, FileFault::NotOnDisk { file })
            })
    }
}

/// A file of the torrent that has no usable place on disk, and why.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FileFault {
    #[error("the torrent has no file {file} on disk")]
    NotOnDisk { file: usize },
    #[error("the torrent's file {name:?} would land outside its directory")]
    Outside { name: String },
    /// The name an operator gave it, as it is stored.
    #[error("the name kept for the torrent's file {file} does not read: {fault}")]
    KeptName { file: usize, fault: NameFault },
}

pub struct Files {
    // Each file's path under the directory as its metainfo names it; none
    // for padding.
    original: Vec<Option<PathBuf>>,
    at: RwLock<At>,
    // Whether the directory was found to lead elsewhere (`SaveFolder`), read
    // with no lock.
    changed: Arc<AtomicBool>,
    pool: &'static HandlePool,
    // Where each file's last read and last write ended.
    ends: Vec<FileEnds>,
}

// A metainfo name as a path under the directory, or why it cannot be one:
// it must stay under it, so no component climbs out or roots it.
pub(super) fn relative(name: &str) -> io::Result<PathBuf> {
    let path: PathBuf = name.split('/').collect();
    let inside = name
        .split('/')
        .all(|part| !part.is_empty() && part != "." && part != "..")
        && path
            .components()
            .all(|component| matches!(component, Component::Normal(_)));
    if !inside {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            FileFault::Outside {
                name: name.to_owned(),
            },
        ));
    }
    Ok(path)
}

// A path `relative` made, as the metainfo names it.
pub(super) fn slashed(path: &Path) -> String {
    path.components()
        .map(|part| part.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

// The longest part of a name an operator gives, in bytes: qBittorrent
// `Utils::Fs::isValidFileName` refuses a longer one, as most file systems
// do.
const NAME_PART_BYTES: usize = 255;

/// A name a file or folder of a torrent cannot have, and why.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the name {name:?} is not valid: {why}")]
pub struct NameFault {
    pub name: String,
    pub why: NameWhy,
}

/// Why a name is not one a torrent's file or folder can have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum NameWhy {
    #[error("a part of it is longer than 255 bytes")]
    LongPart,
    #[error("it holds a control character")]
    ControlCharacter,
    #[error("it must be a path inside the torrent's folder, each part a name")]
    Outside,
}

/// A name an operator gives a torrent's file or folder, components joined
/// by `/`, as a path under the torrent's folder, or why it cannot be one:
/// what [`relative`] asks of a metainfo name, and of each part what
/// qBittorrent asks of a file name (`Utils::Fs::isValidFileName`): at most
/// 255 bytes, and no control character. Nothing is cleaned: an empty part,
/// `.` or `..` is refused, not dropped. The one check of every name given,
/// at every entry point, and of every name read back.
pub fn valid_name(name: &str) -> Result<PathBuf, NameFault> {
    let invalid = |why| NameFault {
        name: name.to_owned(),
        why,
    };
    for part in name.split('/') {
        if part.len() > NAME_PART_BYTES {
            return Err(invalid(NameWhy::LongPart));
        }
        if part.chars().any(|c| (c as u32) < 32 || c as u32 == 127) {
            return Err(invalid(NameWhy::ControlCharacter));
        }
    }
    relative(name).map_err(|_| invalid(NameWhy::Outside))
}

// Each file's path under the directory, by file index; padding has none.
type Names = Vec<Option<PathBuf>>;

// Each file's path under the directory as its metainfo names it, and as it
// is named now: its metainfo's, or the name it was given in `renamed`,
// which is checked again as it is read back.
fn names_of(layout: &PieceLayout, renamed: &Renamed) -> io::Result<(Names, Names)> {
    let mut original = Vec::with_capacity(layout.file_count());
    let mut names = Vec::with_capacity(layout.file_count());
    for (index, file) in layout.files().enumerate() {
        if file.padding {
            original.push(None);
            names.push(None);
            continue;
        }
        let path = relative(&file.name)?;
        let name = match u32::try_from(index)
            .ok()
            .and_then(|index| renamed.get(&index))
        {
            Some(given) => valid_name(given).map_err(|fault| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    FileFault::KeptName { file: index, fault },
                )
            })?,
            None => path.clone(),
        };
        original.push(Some(path));
        names.push(Some(name));
    }
    Ok((original, names))
}

impl Files {
    // The files of `layout`, named as `renamed` says where it names them,
    // under `dir`: the one way a torrent's files are made.
    pub fn new(
        layout: &PieceLayout,
        renamed: &Renamed,
        dir: impl Into<SaveFolder>,
    ) -> io::Result<Self> {
        Self::in_pool(layout, renamed, dir, &SHARED)
    }

    pub(crate) fn in_pool(
        layout: &PieceLayout,
        renamed: &Renamed,
        dir: impl Into<SaveFolder>,
        pool: &'static HandlePool,
    ) -> io::Result<Self> {
        let (original, names) = names_of(layout, renamed)?;
        let folder = Arc::new(dir.into());
        let changed = folder.changed_flag();
        let at = At::new(folder, Arc::new(names), false);
        Ok(Self {
            changed,
            ends: original.iter().map(|_| FileEnds::default()).collect(),
            original,
            at: RwLock::new(at),
            pool,
        })
    }

    fn at(&self) -> RwLockReadGuard<'_, At> {
        self.at.read().unwrap_or_else(PoisonError::into_inner)
    }

    // The directory the files are under now.
    pub fn dir(&self) -> Location {
        self.at().dir().clone()
    }

    pub fn folder(&self) -> Arc<SaveFolder> {
        Arc::clone(&self.at().folder)
    }

    // `folder`, or none while a move holds the files: it waits for none.
    pub fn folder_unless_moving(&self) -> Option<Arc<SaveFolder>> {
        match self.at.try_read() {
            Ok(at) => Some(Arc::clone(&at.folder)),
            Err(std::sync::TryLockError::Poisoned(at)) => Some(Arc::clone(&at.into_inner().folder)),
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }

    // Whether the directory was found to lead elsewhere than when its files
    // were written there. It waits for no move.
    pub fn folder_changed(&self) -> bool {
        self.changed.load(Ordering::Acquire)
    }

    // Where the directory led when the files were last written or checked
    // there (`SaveFolder`), as a row keeps it.
    pub fn folder_led(&self) -> Option<String> {
        self.at().folder.recorded().map(Location::into_text)
    }

    // Each file's path under the directory now; padding has none.
    pub fn names(&self) -> Arc<Vec<Option<PathBuf>>> {
        Arc::clone(&self.at().names)
    }

    // Each file's path under the directory as its metainfo names it;
    // padding has none.
    pub fn originals(&self) -> &[Option<PathBuf>] {
        &self.original
    }

    // Where the file is now; none for padding.
    #[cfg(any(test, feature = "test-support"))]
    pub fn path(&self, file: usize) -> Option<Location> {
        let at = self.at();
        let name = at.names.get(file)?.as_ref()?;
        Some(at.dir().join(name))
    }

    // Where the files are, held there while the guard is: a move waits for
    // it, so writes queued under it are queued for the files where they
    // are.
    pub fn placed(&self) -> Placed<'_> {
        Placed {
            files: self,
            at: self.at(),
        }
    }

    // The file's bytes from `offset` into `out`, which is filled whole or
    // not at all: a file not there, or too short, says so.
    pub fn read(&self, file: usize, offset: u64, out: &mut [u8]) -> io::Result<()> {
        let at = self.at();
        let name = at.name(file)?;
        at.read()?;
        let key = at.key(file);
        let handle = self.pool.open(key, || at.open(name))?;
        counted(
            &self.ends[file].read,
            offset,
            out.len(),
            &STATS.reads,
            &STATS.read_seeks,
        );
        #[cfg(any(test, feature = "test-support"))]
        READS.with(|reads| reads.set(reads.get() + 1));
        self.told(key, handle.read_exact_at(offset, out))
    }

    // The file's `len` bytes from `offset` are about to be read in order:
    // the system is told, and reads them ahead. A file not there is left
    // to the read that follows.
    pub fn will_read(&self, file: usize, offset: u64, len: u64) {
        let at = self.at();
        let Ok(name) = at.name(file) else {
            return;
        };
        if at.shut {
            return;
        }
        if let Ok(handle) = self.pool.open(at.key(file), || at.open(name)) {
            advise_will_need(&handle, offset, len);
        }
    }

    // `outs` filled one after the other from the file's bytes at `offset`,
    // in one positional read where the platform has one.
    pub fn readv(&self, file: usize, offset: u64, outs: &mut [&mut [u8]]) -> io::Result<()> {
        let at = self.at();
        let name = at.name(file)?;
        at.read()?;
        let key = at.key(file);
        let handle = self.pool.open(key, || at.open(name))?;
        let len = outs.iter().map(|out| out.len()).sum();
        counted(
            &self.ends[file].read,
            offset,
            len,
            &STATS.reads,
            &STATS.read_seeks,
        );
        #[cfg(any(test, feature = "test-support"))]
        READS.with(|reads| reads.set(reads.get() + 1));
        self.told(key, handle.read_exact_vectored_at(offset, outs))
    }

    // What a read through the handle under `key` came to. One whose storage
    // went away answers nothing again, so it is let go, and the next read
    // opens the file afresh.
    fn told(&self, key: u64, read: weaver_server_disk::store::Result<()>) -> io::Result<()> {
        read.map_err(|error| {
            if error.cause() == Cause::Offline {
                self.pool.forget(&[key]);
            }
            error.into()
        })
    }

    // How many bytes the file holds on disk, by its size alone: none when
    // what is there is not a file, and nothing known when nothing can be
    // found there at all.
    #[cfg(any(test, feature = "test-support"))]
    pub fn held(&self, file: usize) -> Option<u64> {
        self.held_since(file).map(|(held, _)| held)
    }

    // `held`, with the file's time as [`stamp`] takes it, from the same one
    // look: none when it has no usable one.
    pub fn held_since(&self, file: usize) -> Option<(u64, Option<i64>)> {
        let (dir, name) = {
            let at = self.at();
            (at.dir().clone(), at.name(file).ok()?.to_path_buf())
        };
        #[cfg(any(test, feature = "test-support"))]
        LOOKS.with(|looks| looks.set(looks.get() + 1));
        match beneath::look(&dir, &name) {
            Ok(found) if found.is_file => Some((found.len, stamp(found.modified))),
            Ok(_) => Some((0, None)),
            // Something is there, but through a link that leads out of the
            // folder: it holds none of the torrent's bytes.
            Err(BeneathError::Outside { .. }) => Some((0, None)),
            Err(BeneathError::Io(_) | BeneathError::NotUnder { .. }) => None,
        }
    }

    // Where the files are now, or none while a move holds them: a caller
    // that must not wait out a move asks this.
    pub fn dir_unless_moving(&self) -> Option<Location> {
        match self.at.try_read() {
            Ok(at) => Some(at.dir().clone()),
            Err(std::sync::TryLockError::Poisoned(at)) => Some(at.into_inner().dir().clone()),
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }

    // The files `files` names under `dir`, to have their times taken off
    // this thread.
    pub fn stamping(&self, dir: Location, files: Vec<u32>) -> Stamping {
        let at = self.at();
        let names = files
            .into_iter()
            .filter_map(|file| Some((file, at.names.get(file as usize)?.clone()?)))
            .collect();
        Stamping { dir, names }
    }

    // Every handle to read let go, so the files can be moved, removed or
    // replaced; the next read opens them again under fresh keys.
    pub fn release(&self) {
        let mut at = self.at.write().unwrap_or_else(PoisonError::into_inner);
        self.pool.forget(&at.keys());
        *at = At::new(Arc::clone(&at.folder), Arc::clone(&at.names), at.shut);
    }

    // Whether any handle to read them is open.
    #[cfg(any(test, feature = "test-support"))]
    pub fn any_open(&self) -> bool {
        let keys = self.at().keys();
        keys.into_iter().any(|key| self.pool.is_open(key))
    }

    // Move the files, under the lock no write or read gets past, with
    // `relocate`, which is given where they are and says where they went:
    // the files are read and written there from then on. One that fails
    // leaves them where it found them.
    //
    // `shut` is asked how the move ended, still under that lock: when it
    // says so the files come out of the move shut to reads, wherever they
    // are, and stay shut until the store forgets every piece
    // (`let_read`). For a move that ends with a file
    // among them that is not the torrent's own while the torrent has not
    // forgotten its pieces: no read is made of that file, so none of its
    // bytes is served, from the moment the lock is let go.
    pub fn relocate<T, E>(
        &self,
        relocate: impl FnOnce(&Location) -> Result<(Location, T), E>,
        shut: impl FnOnce(Result<&T, &E>) -> bool,
    ) -> Result<T, E> {
        let mut at = self.at.write().unwrap_or_else(PoisonError::into_inner);
        self.pool.forget(&at.keys());
        match relocate(at.dir()) {
            Ok((to, outcome)) => {
                let shut = at.shut || shut(Ok(&outcome));
                let folder = Arc::new(at.folder.moved_to(to));
                *at = At::new(folder, Arc::clone(&at.names), shut);
                Ok(outcome)
            }
            Err(error) => {
                at.shut |= shut(Err(&error));
                Err(error)
            }
        }
    }

    // Rename the files `changes` names, each to the name it gives, under
    // the lock no write or read gets past (libtorrent `rename_file`, for
    // each at once): `before` runs first under that lock, and `record`
    // once every file on disk is renamed, still under it, given the names
    // the files have from then (`super::rename`); `shared` says which of the
    // files on disk another torrent has too, and any refuses the rename. The
    // files are read and written under their new names only once both are
    // done: a refusal, a failure on disk, or a record that fails, leaves
    // every file and name as it was.
    pub fn rename(
        &self,
        changes: &[(usize, String)],
        outputs: &[String],
        shared: impl Fn(&Location, &[Location]) -> Result<Shared, Doubt>,
        folders: &super::protected::Protected,
        before: impl FnOnce(),
        record: impl FnOnce(&super::rename::Done<'_>) -> Result<(), super::rename::RenameRefusal>,
    ) -> Result<(), super::rename::RenameRefusal> {
        let mut at = self.at.write().unwrap_or_else(PoisonError::into_inner);
        before();
        self.pool.forget(&at.keys());
        let names = super::rename::rename(
            at.dir(),
            &at.names,
            changes,
            outputs,
            shared,
            folders,
            record,
        );
        // Every handle was let go: fresh keys whatever the outcome.
        let names = names.map(Arc::new);
        let kept = Arc::clone(&at.names);
        let folder = Arc::clone(&at.folder);
        *at = At::new(folder, names.as_ref().map_or(kept, Arc::clone), at.shut);
        names.map(|_| ())
    }

    // The files are read again: the store has forgotten every piece, so
    // the only reads to come are a check's, and what that passes. Called
    // by the store alone, where it forgets them
    // (`TorrentStore::check_every_piece`), so every way a torrent comes to
    // check all its pieces opens them.
    pub fn let_read(&self) {
        self.at.write().unwrap_or_else(PoisonError::into_inner).shut = false;
    }

    pub fn is_shut(&self) -> bool {
        self.at().shut
    }
}

// The files where they are, while no move can take them elsewhere.
pub struct Placed<'a> {
    files: &'a Files,
    at: RwLockReadGuard<'a, At>,
}

impl Placed<'_> {
    // Where the file is; an error for padding, which is never on disk.
    pub fn path(&self, file: usize) -> io::Result<Location> {
        Ok(self.at.dir().join(self.at.name(file)?))
    }

    // Where the file is, with the folder it must resolve inside.
    pub fn place(&self, file: usize) -> io::Result<super::writes::Place> {
        Ok(super::writes::Place {
            path: self.path(file)?,
            within: Arc::clone(&self.at.folder),
        })
    }

    // The handle held to read the file by is closed, once the reads under
    // way with it end: the next read opens one again.
    pub fn let_go(&self, file: usize) {
        let held = self.at.reads[file].load(Ordering::Acquire);
        self.files.pool.forget(&[held]);
    }

    // Another file is at the file's path now: the next read opens that one.
    pub fn renew(&self, file: usize) {
        let old = self.at.reads[file].swap(key(), Ordering::AcqRel);
        self.files.pool.forget(&[old]);
    }

    // A write of `len` bytes at `offset` of the file, counted as it is
    // handed to its writer.
    pub fn count_write(&self, file: usize, offset: u64, len: usize) {
        counted(
            &self.files.ends[file].write,
            offset,
            len,
            &STATS.writes,
            &STATS.write_seeks,
        );
    }
}

// The folders under `dir` that torrent files named `names` go in and that
// are there, relative to it, `""` for `dir` itself; none when it is not
// there. A name that cannot be a path under `dir` is never written, so it is
// not looked for.
pub fn folders_there(dir: &Location, names: &[String]) -> Vec<String> {
    if !is_folder(dir) {
        return Vec::new();
    }
    let mut there = vec![String::new()];
    let mut seen = HashSet::new();
    for path in names.iter().filter_map(|name| relative(name).ok()) {
        for folder in path.ancestors().skip(1) {
            // The folders above one already looked at were looked at too.
            if folder.is_empty() || !seen.insert(folder.to_path_buf()) {
                break;
            }
            if is_folder(&dir.join(folder)) {
                there.push(folder.to_string_lossy().into_owned());
            }
        }
    }
    there
}

// Whether any torrent file named one of `names` is there under `dir`.
pub fn any_there(dir: &Location, names: &[String]) -> bool {
    let there = |name| Disk::local().stat_entry_blocking(&dir.join(name)).is_ok();
    let mut names = names.iter().filter_map(|name| relative(name).ok());
    let Some(first) = names.next() else {
        return false;
    };
    // The folder is looked at only where the first is not there: one that is
    // missing holds none of the others.
    there(first) || (is_folder(dir) && names.any(there))
}

fn is_folder(at: &Location) -> bool {
    Disk::local()
        .stat_blocking(at)
        .is_ok_and(|found| found.is_folder())
}

// A file's modified time as the database keeps it, nanoseconds since the
// epoch: none when the filesystem gives none, or one at or before the epoch
// or past what the column holds, which says nothing of a change.
pub fn stamp(modified: Option<std::time::SystemTime>) -> Option<i64> {
    let since = modified?.duration_since(std::time::UNIX_EPOCH).ok()?;
    if since.is_zero() {
        return None;
    }
    i64::try_from(since.as_nanos()).ok()
}

// Files whose times a checkpoint takes, where they are as it is taken.
pub struct Stamping {
    dir: Location,
    names: Vec<(u32, PathBuf)>,
}

impl Stamping {
    // Each file's time, one look each: none for one with no usable time,
    // or not there as a file under the folder.
    pub fn look(&self) -> Vec<(u32, Option<i64>)> {
        self.names
            .iter()
            .map(|(file, name)| {
                #[cfg(any(test, feature = "test-support"))]
                LOOKS.with(|looks| looks.set(looks.get() + 1));
                let time = beneath::look(&self.dir, name)
                    .ok()
                    .filter(|found| found.is_file)
                    .and_then(|found| stamp(found.modified));
                (*file, time)
            })
            .collect()
    }

    pub fn is_empty(&self) -> bool {
        self.names.is_empty()
    }
}

// How many times this thread looked at a file's size, and read from a file.
#[cfg(any(test, feature = "test-support"))]
thread_local! {
    pub static LOOKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    pub static READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

// The system is told the file's `len` bytes from `offset` are about to be
// read, and starts reading them. Advice only: a refusal changes nothing.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn advise_will_need(file: &DiskFile, offset: u64, len: u64) {
    // The system reads ahead no more per call than the device's largest
    // request, 128 KiB on many, so the range is told in steps of that.
    const STEP: u64 = 128 << 10;
    let mut at = offset;
    let end = offset.saturating_add(len);
    while at < end {
        let told = file.hint(CacheHint::WillNeed, at, STEP.min(end - at));
        // An offset past what the system can hold: so is every one after.
        if told.is_err_and(|error| error.cause() == Cause::Other(io::ErrorKind::InvalidInput)) {
            return;
        }
        at += STEP;
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn advise_will_need(_file: &DiskFile, _offset: u64, _len: u64) {}

#[cfg(test)]
mod tests {
    use super::super::layout::PieceFile;
    use super::*;
    use weaver_server_disk::store::OpenMode;

    fn layout(names: &[(&str, u64)]) -> PieceLayout {
        PieceLayout::new(
            4,
            names
                .iter()
                .map(|(name, length)| PieceFile {
                    name: (*name).to_owned(),
                    length: *length,
                    padding: name.starts_with(".pad"),
                })
                .collect(),
        )
        .unwrap()
    }

    fn pool() -> &'static HandlePool {
        Box::leak(Box::new(HandlePool::new()))
    }

    // `bytes` put at `offset` of the file at `path`, as its writer puts a
    // piece's share.
    fn put(path: &Path, offset: u64, bytes: &[u8]) {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        let file = Disk::local()
            .open_blocking(&Location::local(path), OpenMode::ReadWrite)
            .unwrap();
        file.write_all_at(offset, bytes).unwrap();
    }

    // A file reads back what was written to it where its name places it; a
    // file not there is not read as zeros.
    #[test]
    fn a_file_reads_back_what_was_written_where_it_is_placed() {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::in_pool(
            &layout(&[("a/b.bin", 8), ("c.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        let path = files.placed().path(0).unwrap();
        assert_eq!(path, dir.path().join("a").join("b.bin"));
        put(&path, 4, b"wxyz");
        let mut out = [0; 4];
        files.read(0, 4, &mut out).unwrap();
        assert_eq!(&out, b"wxyz");
        assert_eq!(
            files.read(1, 0, &mut out).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
    }

    // Told what is read next, a file is not made, changed or grown: one
    // not there is still not there, one there reads back the same, past
    // its end included, and padding is no file to tell of.
    #[test]
    fn telling_what_is_read_next_changes_no_file() {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::in_pool(
            &layout(&[("a.bin", 8), (".pad/4", 4), ("c.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        put(&files.placed().path(0).unwrap(), 0, b"abcdwxyz");
        assert!(files.placed().path(1).is_err());
        files.will_read(0, 0, 8);
        files.will_read(0, 4, 1 << 30);
        files.will_read(1, 0, 4);
        files.will_read(2, 0, 4);
        files.will_read(9, 0, 4);
        let mut out = [0; 8];
        files.read(0, 0, &mut out).unwrap();
        assert_eq!(&out, b"abcdwxyz");
        assert_eq!(
            std::fs::metadata(dir.path().join("a.bin")).unwrap().len(),
            8
        );
        assert_eq!(
            files.read(2, 0, &mut out[..4]).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(!dir.path().join("c.bin").exists());
    }

    // A name that would climb out of the directory, or root itself, is no
    // file of the torrent's.
    #[test]
    fn a_name_outside_the_directory_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["../x", "/etc/x", "a/../../x", ""] {
            assert!(
                Files::in_pool(
                    &layout(&[(name, 1)]),
                    &Renamed::new(),
                    Location::local(dir.path()),
                    pool()
                )
                .is_err(),
                "{name}"
            );
        }
    }

    // Let go, a file is opened again under a fresh key: the handle open on
    // the file before is not the one used after.
    #[test]
    fn released_handles_are_never_used_again() {
        let dir = tempfile::tempdir().unwrap();
        let pool = pool();
        let files = Files::in_pool(
            &layout(&[("a.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool,
        )
        .unwrap();
        put(&dir.path().join("a.bin"), 0, b"abcd");
        let mut out = [0; 4];
        files.read(0, 0, &mut out).unwrap();
        let before = files.at().key(0);
        assert!(pool.is_open(before));
        files.release();
        assert!(!pool.is_open(before));
        files.read(0, 0, &mut out).unwrap();
        assert!(pool.is_open(files.at().key(0)));
        assert_ne!(files.at().key(0), before);
    }

    // No byte is read, served or sized through a link that leads out of
    // the save folder: a file linked to one outside, a linked folder, and a
    // link in the middle of the name. Each read says why; a look finds
    // nothing held, so a check counts none of it as there. A link that stays
    // inside is read through. A look finds such a file holding nothing, so
    // the pieces kept in it are had no longer at restore.
    #[cfg(unix)]
    #[test]
    fn a_read_through_a_link_that_leads_outside_is_refused() {
        use std::os::unix::fs::symlink;
        let top = tempfile::tempdir().unwrap();
        let (save, away) = (top.path().join("save"), top.path().join("away"));
        std::fs::create_dir_all(save.join("mid")).unwrap();
        std::fs::create_dir_all(away.join("deep")).unwrap();
        put(&away.join("secret"), 0, b"theirs");
        put(&away.join("payload.bin"), 0, b"theirs");
        put(&away.join("deep/payload.bin"), 0, b"theirs");
        symlink(away.join("secret"), save.join("file.bin")).unwrap();
        symlink(&away, save.join("dir")).unwrap();
        symlink(&away, save.join("mid/link")).unwrap();
        std::fs::create_dir_all(save.join("real")).unwrap();
        put(&save.join("real/ok.bin"), 0, b"inside");
        symlink("real", save.join("in")).unwrap();
        let files = Files::in_pool(
            &layout(&[
                ("file.bin", 6),
                ("dir/payload.bin", 6),
                ("mid/link/deep/payload.bin", 6),
                ("in/ok.bin", 6),
            ]),
            &Renamed::new(),
            Location::local(save.clone()),
            pool(),
        )
        .unwrap();
        let outside = |error: &io::Error| {
            matches!(
                BeneathError::carried(error),
                Some(BeneathError::Outside { .. })
            )
        };
        for file in 0..3 {
            let mut out = [0; 6];
            let read = files.read(file, 0, &mut out).unwrap_err();
            assert!(outside(&read), "{file}: {read}");
            let mut outs = [&mut out[..]];
            let readv = files.readv(file, 0, &mut outs).unwrap_err();
            assert!(outside(&readv), "{file}: {readv}");
            assert_eq!(files.held(file), Some(0), "{file}");
            files.will_read(file, 0, 6);
            assert_eq!(out, [0; 6]);
        }
        let mut out = [0; 6];
        files.read(3, 0, &mut out).unwrap();
        assert_eq!(&out, b"inside");
        assert_eq!(files.held(3), Some(6));
    }

    use super::super::rename::RenameCode;

    // `files.rename` of `changes`, with nothing unpacked, its record kept as
    // given.
    fn rename(
        files: &Files,
        changes: &[(usize, &str)],
    ) -> Result<(), super::super::rename::RenameRefusal> {
        let changes: Vec<(usize, String)> = changes
            .iter()
            .map(|(file, name)| (*file, (*name).to_owned()))
            .collect();
        files.rename(
            &changes,
            &[],
            |_, _| Ok(Shared::default()),
            &Default::default(),
            || {},
            |_| Ok(()),
        )
    }

    // A name given is a path under the folder, each part a name of at most
    // 255 bytes with no control character; nothing is cleaned into one.
    #[test]
    fn a_given_name_is_a_path_under_the_folder_and_is_never_cleaned() {
        for name in ["a.mkv", "Season 1/b c.mkv", &"x".repeat(255), "ü/é.mkv"] {
            assert!(valid_name(name).is_ok(), "{name}");
        }
        for name in [
            "",
            "/",
            "a//b",
            "./a",
            "a/.",
            "a/..",
            "../a",
            "/a",
            "a/",
            "a\nb",
            "a\u{7f}",
            &"x".repeat(256),
        ] {
            assert_eq!(valid_name(name).unwrap_err().name, name);
        }
    }

    // A renamed file is read and written at its new name from then on;
    // the folder it left, emptied, goes; the one it went to was made.
    #[test]
    fn a_renamed_file_is_read_at_its_new_name_and_its_old_folder_goes() {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::in_pool(
            &layout(&[("a/b.bin", 4), ("c.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        put(&dir.path().join("a/b.bin"), 0, b"wxyz");
        let mut out = [0; 4];
        files.read(0, 0, &mut out).unwrap();
        rename(&files, &[(0, "d/e.bin")]).unwrap();
        assert!(!dir.path().join("a").exists());
        assert_eq!(std::fs::read(dir.path().join("d/e.bin")).unwrap(), b"wxyz");
        let mut out = [0; 4];
        files.read(0, 0, &mut out).unwrap();
        assert_eq!(&out, b"wxyz");
        assert_eq!(files.placed().path(0).unwrap(), dir.path().join("d/e.bin"));
        assert_eq!(files.originals()[0], Some(PathBuf::from("a/b.bin")));
        assert_eq!(files.names()[0], Some(PathBuf::from("d/e.bin")));
    }

    // A file not on disk yet only takes its name: it is written there.
    #[test]
    fn a_file_not_on_disk_takes_its_new_name_alone() {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::in_pool(
            &layout(&[("a.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        rename(&files, &[(0, "x/b.bin")]).unwrap();
        assert!(!dir.path().join("x").exists());
        assert_eq!(files.placed().path(0).unwrap(), dir.path().join("x/b.bin"));
    }

    // A name that is another file's, a folder of the torrent's, under one
    // of its files, what unpacking placed, or something on disk, is
    // refused; so are padding, a file it does not have and a name that is
    // none. Nothing moves.
    #[test]
    fn a_taken_or_bad_name_is_refused_and_nothing_moves() {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::in_pool(
            &layout(&[("a.bin", 4), (".pad/4", 4), ("s/b.bin", 4), ("c.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        put(&dir.path().join("a.bin"), 0, b"aaaa");
        put(&dir.path().join("s/b.bin"), 0, b"bbbb");
        put(&dir.path().join("theirs.bin"), 0, b"tttt");
        for (changes, code) in [
            (vec![(0, "c.bin")], RenameCode::NameTaken),
            (vec![(0, "s")], RenameCode::NameTaken),
            (vec![(0, "c.bin/x")], RenameCode::NameTaken),
            (vec![(0, "theirs.bin")], RenameCode::NameTaken),
            (vec![(0, "x.bin"), (3, "x.bin")], RenameCode::NameTaken),
            (vec![(1, "x.bin")], RenameCode::PaddingFile),
            (vec![(9, "x.bin")], RenameCode::NoSuchPath),
            (vec![(0, "../x.bin")], RenameCode::InvalidName),
        ] {
            assert_eq!(
                rename(&files, &changes).unwrap_err().code,
                code,
                "{changes:?}"
            );
        }
        let unpacked = files.rename(
            &[(0, "out/x.mkv".to_owned())],
            &["out".to_owned()],
            |_, _| Ok(Shared::default()),
            &Default::default(),
            || {},
            |_| Ok(()),
        );
        assert_eq!(unpacked.unwrap_err().code, RenameCode::NameTaken);
        assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), b"aaaa");
        assert_eq!(
            std::fs::read(dir.path().join("theirs.bin")).unwrap(),
            b"tttt"
        );
        assert_eq!(files.names()[0], Some(PathBuf::from("a.bin")));
    }

    // Two files may trade names in one call only as the whole of it: each
    // name is checked against the names all have after it.
    #[test]
    fn files_swapping_names_on_disk_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::in_pool(
            &layout(&[("a.bin", 4), ("b.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        put(&dir.path().join("a.bin"), 0, b"aaaa");
        put(&dir.path().join("b.bin"), 0, b"bbbb");
        let refused = rename(&files, &[(0, "b.bin"), (1, "a.bin")]).unwrap_err();
        assert_eq!(refused.code, RenameCode::NameTaken);
        assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), b"aaaa");
        assert_eq!(std::fs::read(dir.path().join("b.bin")).unwrap(), b"bbbb");
    }

    // A record that fails puts every file back and takes away the folders
    // the rename made; the files keep their names.
    #[test]
    fn a_failed_record_puts_every_file_back() {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::in_pool(
            &layout(&[("a.bin", 4), ("b.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        put(&dir.path().join("a.bin"), 0, b"aaaa");
        put(&dir.path().join("b.bin"), 0, b"bbbb");
        let refused = files
            .rename(
                &[(0, "n/a.bin".to_owned()), (1, "n/m/b.bin".to_owned())],
                &[],
                |_, _| Ok(Shared::default()),
                &Default::default(),
                || {},
                |_| Err(super::super::rename::RenameCause::NoRow.into()),
            )
            .unwrap_err();
        assert_eq!(refused.code, RenameCode::RenameFailed);
        assert_eq!(refused.cause, super::super::rename::RenameCause::NoRow);
        assert!(!dir.path().join("n").exists());
        assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), b"aaaa");
        assert_eq!(std::fs::read(dir.path().join("b.bin")).unwrap(), b"bbbb");
        assert_eq!(files.names()[1], Some(PathBuf::from("b.bin")));
        let mut out = [0; 4];
        files.read(1, 0, &mut out).unwrap();
        assert_eq!(&out, b"bbbb");
    }

    // A folder already on the way to a new name is used as it is. One the
    // files leave goes when they leave it empty, whoever made it, and stays
    // while it holds anything else.
    #[test]
    fn a_folder_the_files_leave_goes_only_when_it_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::in_pool(
            &layout(&[("k/a.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        put(&dir.path().join("k/a.bin"), 0, b"aaaa");
        put(&dir.path().join("theirs/note.txt"), 0, b"n");
        std::fs::create_dir_all(dir.path().join("empty")).unwrap();
        rename(&files, &[(0, "theirs/a.bin")]).unwrap();
        assert!(!dir.path().join("k").exists());
        assert!(dir.path().join("empty").is_dir());
        rename(&files, &[(0, "empty/a.bin")]).unwrap();
        assert_eq!(
            std::fs::read(dir.path().join("theirs/note.txt")).unwrap(),
            b"n"
        );
        rename(&files, &[(0, "a.bin")]).unwrap();
        assert!(!dir.path().join("empty").exists());
        assert!(dir.path().join("theirs").is_dir());
        assert_eq!(std::fs::read(dir.path().join("a.bin")).unwrap(), b"aaaa");
    }

    // A rename that changes only the case of a name is made, on a volume
    // that folds case as on one that does not.
    #[test]
    fn a_rename_of_case_alone_is_made() {
        let dir = tempfile::tempdir().unwrap();
        let files = Files::in_pool(
            &layout(&[("a.bin", 4)]),
            &Renamed::new(),
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        put(&dir.path().join("a.bin"), 0, b"aaaa");
        rename(&files, &[(0, "A.bin")]).unwrap();
        let listed: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(listed, vec!["A.bin".to_owned()]);
        let mut out = [0; 4];
        files.read(0, 0, &mut out).unwrap();
        assert_eq!(&out, b"aaaa");
    }

    // No file is renamed through a link, from or to: a linked folder on
    // either way is refused, and nothing moves.
    #[cfg(unix)]
    #[test]
    fn a_rename_through_a_link_is_refused() {
        use std::os::unix::fs::symlink;
        let top = tempfile::tempdir().unwrap();
        let (save, away) = (top.path().join("save"), top.path().join("away"));
        std::fs::create_dir_all(&away).unwrap();
        put(&save.join("a.bin"), 0, b"aaaa");
        put(&away.join("b.bin"), 0, b"bbbb");
        symlink(&away, save.join("out")).unwrap();
        let files = Files::in_pool(
            &layout(&[("a.bin", 4), ("out/b.bin", 4)]),
            &Renamed::new(),
            Location::local(save.clone()),
            pool(),
        )
        .unwrap();
        for changes in [[(0, "out/a.bin")], [(1, "b.bin")]] {
            assert_eq!(
                rename(&files, &changes).unwrap_err().code,
                RenameCode::LinkedPath,
                "{changes:?}"
            );
        }
        assert_eq!(std::fs::read(save.join("a.bin")).unwrap(), b"aaaa");
        assert!(!away.join("a.bin").exists());
        assert_eq!(std::fs::read(away.join("b.bin")).unwrap(), b"bbbb");
    }

    // A name kept for a file is read back as given; one that is no name
    // does not read.
    #[test]
    fn a_kept_name_is_read_back_and_a_bad_one_refused() {
        let dir = tempfile::tempdir().unwrap();
        let kept = Renamed::from([(0, "x/y.bin".to_owned())]);
        let files = Files::in_pool(
            &layout(&[("a.bin", 4)]),
            &kept,
            Location::local(dir.path()),
            pool(),
        )
        .unwrap();
        assert_eq!(files.placed().path(0).unwrap(), dir.path().join("x/y.bin"));
        let bad = Renamed::from([(0, "../y.bin".to_owned())]);
        let error = Files::in_pool(
            &layout(&[("a.bin", 4)]),
            &bad,
            Location::local(dir.path()),
            pool(),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }
}
