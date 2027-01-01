// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A folder files are kept in, with where it led when its files were last
// written or checked there. A link on its path exchanged for another leads to
// files that are not those: nothing is opened there, and its owner is told.
//
// It is looked at as a file is opened, never as an open one is read or
// written. The folder is opened and asked which it is: the one seen before is
// the folder recorded, and the file is opened through it. Any other, and the
// first of a run, has its whole path resolved and compared with the one
// recorded. Another folder at the same resolved path, as of a drive mounted
// again, is no exchange.
//
// A folder on a share is not looked at: no link is followed there, and which
// folder it is takes a call over the network to learn.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use super::beneath::{self, Access, BeneathError};
use crate::store::{Cause, Disk, DiskFile, DiskFolder, FileId, Location};

// Why a file was not opened: its folder leads elsewhere than it did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the folder leads to another place than when its files were written")]
pub struct FolderChanged;

impl FolderChanged {
    // Whether `error` carries it.
    pub fn is_io(error: &io::Error) -> bool {
        error.get_ref().is_some_and(|error| error.is::<Self>())
    }

    pub fn is_beneath(error: &BeneathError) -> bool {
        matches!(error, BeneathError::Io(error) if Self::is_io(error))
    }
}

impl From<FolderChanged> for io::Error {
    fn from(changed: FolderChanged) -> Self {
        Self::other(changed)
    }
}

impl From<FolderChanged> for BeneathError {
    fn from(changed: FolderChanged) -> Self {
        Self::Io(changed.into())
    }
}

// What its owner is told, on the thread that opened the file. It may not wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Found {
    // Where it leads, when nothing was recorded.
    Leads(Location),
    // It leads elsewhere: told once.
    Changed,
}

pub type Tell = Arc<dyn Fn(Found) + Send + Sync>;

pub struct SaveFolder {
    dir: Location,
    // None for a folder nobody follows: its files open as they are found.
    tell: Option<Tell>,
    known: Mutex<Known>,
    // Shared by every place its files move to.
    changed: Arc<AtomicBool>,
    #[cfg(any(test, feature = "test-support"))]
    looks: [std::sync::atomic::AtomicU64; 2],
}

#[derive(Clone, Default)]
struct Known {
    // Where it led.
    recorded: Option<Location>,
    // Which folder was open when it last led there.
    seen: Option<FileId>,
}

// A folder nobody follows.
impl From<Location> for SaveFolder {
    fn from(dir: Location) -> Self {
        Self::plain(dir)
    }
}

impl std::fmt::Debug for SaveFolder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SaveFolder")
            .field("dir", &self.dir)
            .field("changed", &self.changed())
            .finish_non_exhaustive()
    }
}

impl SaveFolder {
    fn with(dir: Location, tell: Option<Tell>, known: Known, changed: Arc<AtomicBool>) -> Self {
        Self {
            dir,
            tell,
            known: Mutex::new(known),
            changed,
            #[cfg(any(test, feature = "test-support"))]
            looks: Default::default(),
        }
    }

    // `dir` as it is found, followed by nobody.
    pub fn plain(dir: Location) -> Self {
        Self::with(dir, None, Known::default(), Arc::default())
    }

    // `dir`, which led to `recorded` when that is known.
    pub fn followed(dir: Location, recorded: Option<Location>, tell: Tell) -> Self {
        let known = Known {
            recorded,
            seen: None,
        };
        Self::with(dir, Some(tell), known, Arc::default())
    }

    // The same files' folder from now on, at `dir`, followed by the same
    // owner: where that leads is recorded, and is for whoever moved them to
    // keep. One that led elsewhere still does: the files it was recorded for
    // are not known to be at `dir`.
    pub fn moved_to(&self, dir: Location) -> Self {
        let changed = self.changed();
        let recorded = self.known().recorded.clone().filter(|_| changed);
        let known = Known {
            recorded,
            seen: None,
        };
        let moved = Self::with(dir, self.tell.clone(), known, Arc::clone(&self.changed));
        if !changed {
            moved.record_anew();
        }
        moved
    }

    // `changed`, for one who reads it without the folder.
    pub fn changed_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.changed)
    }

    // The folder as it is configured.
    pub fn dir(&self) -> &Location {
        &self.dir
    }

    // Where it led when its files were last written or checked there.
    pub fn recorded(&self) -> Option<Location> {
        self.known().recorded.clone()
    }

    // Where its files are, every link followed when that is known.
    pub fn place(&self) -> Location {
        self.recorded().unwrap_or_else(|| self.dir.clone())
    }

    // Whether it was found to lead elsewhere.
    pub fn changed(&self) -> bool {
        self.changed.load(Ordering::Acquire)
    }

    // How many times a folder was asked which it is, and the whole path
    // resolved.
    #[cfg(any(test, feature = "test-support"))]
    pub fn looks(&self) -> [u64; 2] {
        std::array::from_fn(|at| self.looks[at].load(Ordering::Acquire))
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // The file `name`, a relative path, opened under it.
    pub fn open_file(&self, name: &Path, access: Access) -> Result<DiskFile, BeneathError> {
        if !self.is_followed() {
            return beneath::open_file(&self.dir, name, access);
        }
        let held = self.held(access)?;
        beneath::open_file_in(&held, &self.dir, name, access)
    }

    // `open_file`, for a file named by its whole path, which must lie under
    // the folder.
    pub fn open_path(&self, at: &Location, access: Access) -> Result<DiskFile, BeneathError> {
        self.open_file(&beneath::name_under(&self.dir, at)?, access)
    }

    // Looked at with no file to open: an error when it leads elsewhere. One
    // that is not there, or cannot be looked at, is left to what opens a file
    // in it.
    pub fn check(&self) -> Result<(), FolderChanged> {
        if !self.is_followed() {
            return Ok(());
        }
        match self.held(Access::Read) {
            Err(error) if FolderChanged::is_beneath(&error) => Err(FolderChanged),
            Ok(_) | Err(_) => Ok(()),
        }
    }

    // Where it leads now is recorded, whatever it led to: none when it is not
    // there, which the first file made in it records.
    pub fn record_anew(&self) {
        self.record_anew_once(|_| Ok::<_, std::convert::Infallible>(()))
            .unwrap_or_else(|never| match never {});
    }

    // The same, once `keep` kept where it leads: until then, and when it could
    // not, the folder is as it was.
    pub fn record_anew_once<E>(
        &self,
        keep: impl FnOnce(Option<&Location>) -> Result<(), E>,
    ) -> Result<(), E> {
        let found = self.is_followed().then(|| self.found().ok()).flatten();
        let (recorded, seen) = match found {
            Some((_, leads, seen)) => (Some(leads), seen),
            None => (None, None),
        };
        keep(recorded.as_ref())?;
        *self.known() = Known { recorded, seen };
        self.changed.store(false, Ordering::Release);
        Ok(())
    }

    fn is_followed(&self) -> bool {
        self.tell.is_some() && self.dir.share_key().is_none()
    }

    // The folder held open, once it is the one recorded.
    fn held(&self, access: Access) -> Result<DiskFolder, BeneathError> {
        if self.changed() {
            return Err(FolderChanged.into());
        }
        let seen = self.known().seen;
        if let Some(seen) = seen {
            match Disk::local().folder_blocking(&self.dir) {
                Ok(held) => {
                    if self.identity(&held)? == Some(seen) {
                        return Ok(held);
                    }
                }
                // Made below, or said there to be missing.
                Err(error) if error.cause() == Cause::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        match self.found() {
            Err(BeneathError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                let place = self.place_when_made()?;
                match access {
                    Access::Read => Err(error.into()),
                    Access::Write => {
                        Disk::local().create_dir_all_blocking(&place)?;
                        self.judged(self.found()?)
                    }
                }
            }
            found => self.judged(found?),
        }
    }

    // The folder its path leads to, held open by that path, and which it is.
    fn found(&self) -> Result<(DiskFolder, Location, Option<FileId>), BeneathError> {
        #[cfg(any(test, feature = "test-support"))]
        self.looks[1].fetch_add(1, Ordering::AcqRel);
        let disk = Disk::local();
        let leads = disk.canonicalize_blocking(&self.dir)?;
        let held = disk.folder_blocking(&leads)?;
        let identity = self.identity(&held)?;
        Ok((held, leads, identity))
    }

    fn identity(&self, held: &DiskFolder) -> Result<Option<FileId>, BeneathError> {
        #[cfg(any(test, feature = "test-support"))]
        self.looks[0].fetch_add(1, Ordering::AcqRel);
        Ok(held.identity()?)
    }

    // `found` compared with what is recorded, which it becomes when nothing
    // is.
    fn judged(
        &self,
        (held, leads, seen): (DiskFolder, Location, Option<FileId>),
    ) -> Result<DiskFolder, BeneathError> {
        let recorded = {
            let mut known = self.known();
            match &known.recorded {
                None => {
                    known.recorded = Some(leads.clone());
                    known.seen = seen;
                    None
                }
                Some(recorded) => Some(recorded.clone()),
            }
        };
        match recorded {
            None => {
                self.say(Found::Leads(leads));
                Ok(held)
            }
            Some(recorded) if same_place(&recorded, &leads, seen) => {
                self.known().seen = seen;
                Ok(held)
            }
            Some(_) => Err(self.refuse()),
        }
    }

    // Where the folder, which is not there, is to be made: the place it is
    // recorded at when it is. One whose path leads elsewhere by now is made in
    // neither place.
    fn place_when_made(&self) -> Result<Location, BeneathError> {
        let Some(recorded) = self.recorded() else {
            return Ok(self.dir.clone());
        };
        match leads_when_made(&self.dir)? {
            // A link to nothing: made as any folder is, which says so.
            None => Ok(self.dir.clone()),
            Some(leads) if leads == recorded || key(&leads) == key(&recorded) => Ok(recorded),
            Some(_) => Err(self.refuse()),
        }
    }

    fn refuse(&self) -> BeneathError {
        if !self.changed.swap(true, Ordering::AcqRel) {
            self.say(Found::Changed);
        }
        FolderChanged.into()
    }

    fn say(&self, found: Found) {
        if let Some(tell) = &self.tell {
            tell(found);
        }
    }
}

// Whether `leads`, the folder `seen`, is the place `recorded`. Two spellings
// that differ in what some file systems fold are one place when they open the
// same folder.
fn same_place(recorded: &Location, leads: &Location, seen: Option<FileId>) -> bool {
    recorded == leads
        || (key(recorded) == key(leads)
            && seen.is_some()
            && Disk::local()
                .folder_blocking(recorded)
                .and_then(|held| held.identity())
                .is_ok_and(|there| there == seen))
}

fn key(at: &Location) -> String {
    weaver_graph::names::key(&at.to_string())
}

// Where `dir`, which is not there, would be once made: the folders above it
// that are there resolved, and the rest of its path after them. None when a
// part of it is a link to nothing.
fn leads_when_made(dir: &Location) -> io::Result<Option<Location>> {
    let disk = Disk::local();
    let mut at = dir.clone();
    let mut rest = PathBuf::new();
    loop {
        match disk.canonicalize_blocking(&at) {
            Ok(above) if rest.as_os_str().is_empty() => return Ok(Some(above)),
            Ok(above) => return Ok(Some(above.join(&rest))),
            Err(error) if error.cause() == Cause::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        if disk.stat_entry_blocking(&at).is_ok() {
            return Ok(None);
        }
        let (Some(above), Some(name)) = (at.parent(), at.file_name().map(PathBuf::from)) else {
            return Ok(None);
        };
        rest = if rest.as_os_str().is_empty() {
            name
        } else {
            name.join(&rest)
        };
        at = above;
    }
}

#[cfg(all(test, unix))]
mod tests;
