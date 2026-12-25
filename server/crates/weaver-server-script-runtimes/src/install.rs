// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The folder the toolchains live in, and one install into it.
//
//   runtimes/<name>/<version>/   one toolchain
//   runtimes/<name>/<version>/.complete   the archive it is all of
//   runtimes/<name>/current      the version in use, written last
//   runtimes/.partial/<name>/<unique>/   what an install works in
//
// Each step is on the disk before the next: a toolchain is whole before it has
// its name, and has its name before `current` says it.

use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use weaver_server_base::runtime::panic_trap::spawn_blocking;
use weaver_server_disk::store::{self, Cause, Disk, EntryKind, Location, OpenMode};

use crate::error::{ArchiveFault, FetchError, InstallError};
use crate::listing::Release;
use crate::model::{Runtime, Version};
use crate::source::Source;
use crate::unpack::{Bounds, unpack};

const PARTIAL_DIR: &str = ".partial";
const CURRENT_FILE: &str = "current";
const COMPLETE_FILE: &str = ".complete";
// The largest archive taken where the listing states no size: several times
// the largest there is.
pub(crate) const MAX_ARCHIVE_BYTES: u64 = 512 * 1024 * 1024;
// Chunks of an archive that may wait for the disk.
const WRITE_QUEUE: usize = 32;

#[derive(Clone)]
pub(crate) struct Home {
    root: PathBuf,
}

impl Home {
    pub fn new(data_dir: &Path) -> Self {
        let root = data_dir.join(crate::RUNTIMES_DIR);
        Self {
            // A script is run from a folder of its own, where a relative path
            // would lead elsewhere.
            root: std::path::absolute(&root).unwrap_or(root),
        }
    }

    fn runtime_dir(&self, runtime: Runtime) -> PathBuf {
        self.root.join(runtime.dir_name())
    }

    pub fn version_dir(&self, runtime: Runtime, version: Version) -> PathBuf {
        self.runtime_dir(runtime).join(version.to_string())
    }

    fn partial_dir(&self, runtime: Runtime) -> PathBuf {
        self.root.join(PARTIAL_DIR).join(runtime.dir_name())
    }

    // The version in use, none when nothing whole is installed.
    pub fn installed(&self, runtime: Runtime) -> io::Result<Option<Version>> {
        let pointer = Location::local(self.runtime_dir(runtime).join(CURRENT_FILE));
        let text = match Disk::local().read_to_string_blocking(&pointer) {
            Ok(text) => text,
            Err(error) if error.cause() == Cause::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let Ok(version) = text.trim().parse() else {
            return Ok(None);
        };
        Ok(has_interpreter(runtime, &self.version_dir(runtime, version)).then_some(version))
    }

    // Sets aside every version but `keep`, and names all that is left over
    // to delete. Only for a start: a script may use a version until then.
    pub fn retire(&self, runtime: Runtime, keep: Option<Version>) -> io::Result<Vec<PathBuf>> {
        let mut leftovers = children(&self.partial_dir(runtime))?;
        for path in children(&self.runtime_dir(runtime))? {
            let version = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.parse::<Version>().ok());
            if version.is_none() || version == keep {
                continue;
            }
            let aside = self.staging(runtime)?;
            rename(&path, &aside.join("old"))?;
            leftovers.push(aside);
        }
        Ok(leftovers)
    }

    // Takes `runtime` out of use. Its versions stay for `retire`.
    pub fn take_out(&self, runtime: Runtime) -> io::Result<()> {
        let dir = self.runtime_dir(runtime);
        let pointer = Location::local(dir.join(CURRENT_FILE));
        match Disk::local().remove_file_blocking(&pointer) {
            Err(error) if error.cause() != Cause::NotFound => Err(error.into()),
            _ => sync_dir(&dir),
        }
    }

    // Whether all of the archive `sha256` is unpacked as `version` already.
    fn holds(&self, runtime: Runtime, version: Version, sha256: [u8; 32]) -> bool {
        let dir = self.version_dir(runtime, version);
        Disk::local()
            .read_to_string_blocking(&Location::local(dir.join(COMPLETE_FILE)))
            .is_ok_and(|held| held == hex::encode(sha256))
            && has_interpreter(runtime, &dir)
    }

    // A new folder of its own beside the toolchains, on their file system.
    fn staging(&self, runtime: Runtime) -> io::Result<PathBuf> {
        let mut unique = [0; 16];
        getrandom::fill(&mut unique).map_err(io::Error::other)?;
        let dir = self.partial_dir(runtime).join(hex::encode(unique));
        Disk::local().create_dir_all_blocking(&Location::local(&dir))?;
        Ok(dir)
    }

    // Gives the toolchain unpacked at `tree` its place as `version`.
    fn place(
        &self,
        runtime: Runtime,
        version: Version,
        sha256: [u8; 32],
        staging: &Path,
        tree: &Path,
    ) -> io::Result<()> {
        let dir = self.version_dir(runtime, version);
        let runtime_dir = self.runtime_dir(runtime);
        Disk::local().create_dir_all_blocking(&Location::local(&runtime_dir))?;
        write_synced(&tree.join(COMPLETE_FILE), &hex::encode(sha256))?;
        sync_dirs(tree)?;
        // Left by an install that ended before it was put in use.
        match rename(&dir, &staging.join("old")) {
            Err(error) if error.cause() != Cause::NotFound => return Err(error.into()),
            _ => {}
        }
        rename(tree, &dir)?;
        // The folders above may be new as well.
        for dir in runtime_dir.ancestors().take(3) {
            sync_dir(dir)?;
        }
        Ok(())
    }

    // Has scripts run on `version`, which is in its place, from here on.
    fn put_in_use(&self, runtime: Runtime, version: Version, staging: &Path) -> io::Result<()> {
        let pointer = staging.join(CURRENT_FILE);
        write_synced(&pointer, &format!("{version}\n"))?;
        let dir = self.runtime_dir(runtime);
        rename(&pointer, &dir.join(CURRENT_FILE))?;
        sync_dir(&dir)
    }
}

fn rename(from: &Path, to: &Path) -> store::Result<()> {
    Disk::local().rename_blocking(&Location::local(from), &Location::local(to))
}

// Whether the toolchain in `dir` has the program scripts are run with.
fn has_interpreter(runtime: Runtime, dir: &Path) -> bool {
    Disk::local()
        .stat_blocking(&Location::local(runtime.interpreter_in(dir)))
        .is_ok_and(|found| found.is_plain_file())
}

fn write_synced(path: &Path, text: &str) -> io::Result<()> {
    let at = Location::local(path);
    let file = Disk::local().open_blocking(&at, OpenMode::CreateNew)?;
    file.write_all_at(0, text.as_bytes())?;
    file.sync()?.noted(&at);
    Ok(())
}

// Syncs `dir` and every folder in it, following no link.
fn sync_dirs(dir: &Path) -> io::Result<()> {
    let mut todo = vec![dir.to_owned()];
    while let Some(dir) = todo.pop() {
        for entry in Disk::local().list_blocking(&Location::local(&dir))? {
            let entry = entry?;
            match entry.kind_blocking()? {
                EntryKind::Folder => todo.push(entry.at().into_owned().into_local()?),
                EntryKind::File | EntryKind::Link | EntryKind::Other => {}
            }
        }
        sync_dir(&dir)?;
    }
    Ok(())
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    let at = Location::local(dir);
    Disk::local().sync_blocking(&at)?.noted(&at);
    Ok(())
}

// Toolchains are installed on Linux alone.
#[cfg(not(unix))]
fn sync_dir(_: &Path) -> io::Result<()> {
    Ok(())
}

fn children(dir: &Path) -> io::Result<Vec<PathBuf>> {
    match Disk::local().list_blocking(&Location::local(dir)) {
        Ok(entries) => entries
            .map(|entry| entry?.at().into_owned().into_local())
            .collect(),
        Err(error) if error.cause() == Cause::NotFound => Ok(Vec::new()),
        Err(error) => Err(error.into()),
    }
}

// Deletes what an install left behind. What stays is tried
// again before the next install and at the next start.
pub(crate) fn delete(leftovers: &[PathBuf]) {
    for path in leftovers {
        if let Err(error) = Disk::local().remove_dir_all_blocking(&Location::local(path))
            && error.cause() != Cause::NotFound
        {
            tracing::warn!(path = %path.display(), %error, "could not delete a leftover toolchain folder");
        }
    }
}

// Runs `work` off the async runtime.
async fn off_runtime<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, InstallError> + Send + 'static,
) -> Result<T, InstallError> {
    spawn_blocking(work)
        .await
        .unwrap_or(Err(InstallError::Disk(io::ErrorKind::Other)))
}

// Downloads `release`, checks it, unpacks it and puts it in use; one that is
// still held from earlier in this run is put in use as it is. `progress` is
// told the bytes received and the bytes to come, 0 while not known.
pub(crate) async fn install(
    home: &Home,
    source: &dyn Source,
    runtime: Runtime,
    release: &Release,
    progress: &(dyn Fn(u64, u64) + Sync),
) -> Result<(), InstallError> {
    let staging = {
        let home = home.clone();
        off_runtime(move || {
            delete(&children(&home.partial_dir(runtime)).map_err(InstallError::disk)?);
            home.staging(runtime).map_err(InstallError::disk)
        })
        .await?
    };
    let installed = install_in(home, source, runtime, release, progress, &staging).await;
    // The answer does not wait on the disk's.
    spawn_blocking(move || delete(&[staging]));
    installed
}

async fn install_in(
    home: &Home,
    source: &dyn Source,
    runtime: Runtime,
    release: &Release,
    progress: &(dyn Fn(u64, u64) + Sync),
    staging: &Path,
) -> Result<(), InstallError> {
    let (version, expected) = (release.version, release.sha256);
    let held = {
        let (home, staging) = (home.clone(), staging.to_owned());
        off_runtime(move || {
            let held = home.holds(runtime, version, expected);
            if held {
                home.put_in_use(runtime, version, &staging)
                    .map_err(InstallError::disk)?;
            }
            Ok(held)
        })
        .await?
    };
    if held {
        return Ok(());
    }
    let archive = staging.join("archive");
    let digest = download(source, release, archive.clone(), progress).await?;
    let (home, staging) = (home.clone(), staging.to_owned());
    off_runtime(move || {
        if digest != expected {
            Disk::local()
                .remove_file_blocking(&Location::local(&archive))
                .map_err(|error| InstallError::disk(error.into()))?;
            return Err(InstallError::HashMismatch);
        }
        let tree = staging.join("tree");
        Disk::local()
            .create_dir_blocking(&Location::local(&tree))
            .map_err(|error| InstallError::disk(error.into()))?;
        unpack(&archive, &tree, runtime.archive_root(), Bounds::default())?;
        if !has_interpreter(runtime, &tree) {
            return Err(InstallError::ArchiveUnsafe(ArchiveFault::NoInterpreter));
        }
        home.place(runtime, version, expected, &staging, &tree)
            .and_then(|()| home.put_in_use(runtime, version, &staging))
            .map_err(InstallError::disk)
    })
    .await
}

// Streams `release` to `path` and gives its SHA-256. The bytes are written
// and hashed off the async runtime.
async fn download(
    source: &dyn Source,
    release: &Release,
    path: PathBuf,
    progress: &(dyn Fn(u64, u64) + Sync),
) -> Result<[u8; 32], InstallError> {
    let mut body = source.archive(&release.url).await?;
    let declared = body.declared_length();
    let expected = match (release.size, declared) {
        (Some(expected), Some(received)) if expected != received => {
            return Err(InstallError::LengthMismatch { expected, received });
        }
        (Some(expected), _) => Some(expected),
        (None, declared) => declared,
    };
    let limit = expected.unwrap_or(MAX_ARCHIVE_BYTES);
    if limit > MAX_ARCHIVE_BYTES {
        return Err(FetchError::TooLarge {
            limit: MAX_ARCHIVE_BYTES,
        }
        .into());
    }

    let (chunks, queue) = mpsc::channel(WRITE_QUEUE);
    let writer = spawn_blocking(move || write_hashed(&path, queue));
    let total = expected.unwrap_or(0);
    let mut received = 0_u64;
    progress(received, total);
    let read = async {
        while let Some(chunk) = body.chunk().await? {
            received += chunk.len() as u64;
            if received > limit {
                return Err(too_long(expected, received));
            }
            // The writer is gone only for an error of its own, told below.
            if chunks.send(chunk).await.is_err() {
                break;
            }
            progress(received, total);
        }
        Ok(())
    }
    .await;
    drop(chunks);
    let written = writer
        .await
        .unwrap_or(Err(io::ErrorKind::Other.into()))
        .map_err(InstallError::disk);
    read?;
    let digest = written?;
    match expected {
        Some(expected) if expected != received => {
            Err(InstallError::LengthMismatch { expected, received })
        }
        _ => Ok(digest),
    }
}

fn too_long(expected: Option<u64>, received: u64) -> InstallError {
    match expected {
        Some(expected) => InstallError::LengthMismatch { expected, received },
        None => FetchError::TooLarge {
            limit: MAX_ARCHIVE_BYTES,
        }
        .into(),
    }
}

fn write_hashed(path: &Path, mut queue: mpsc::Receiver<Bytes>) -> io::Result<[u8; 32]> {
    let file = Disk::local().open_blocking(&Location::local(path), OpenMode::CreateNew)?;
    let mut file = BufWriter::with_capacity(256 * 1024, file.cursor(0));
    let mut hash = Sha256::new();
    while let Some(chunk) = queue.blocking_recv() {
        hash.update(&chunk);
        file.write_all(&chunk)?;
    }
    file.flush()?;
    Ok(hash.finalize().into())
}
