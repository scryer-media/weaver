// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What a volume's writer does to a file or folder between the writes of a
// key: one closed list, each made through the disk owner. A caller names
// the operation and never hands the writer code that touches a file.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::mpsc;

use crate::operations::disk::beneath::{self, Access};
use crate::runtime::fs::{Placement, Placing, place_for_delivery, rename_exclusive};
use crate::store::{Cause, Disk, Location, OpenMode, Result};

pub(super) enum Verb {
    // Nothing is done: what is submitted after stands behind what was
    // submitted before.
    Fence {
        at: Location,
    },
    // The folder and every one above it that is missing.
    MakeFolders {
        at: Location,
    },
    // The file at `from` given the second name `at`, or an empty file made
    // there (`second_name_or_empty`). It fails nothing.
    SecondName {
        from: Location,
        at: Location,
    },
    // One already gone is no failure.
    RemoveFile {
        at: Location,
    },
    // Only an empty one goes: one that holds something stays, and one
    // already gone is no failure.
    RemoveFolder {
        at: Location,
    },
    // A shared folder of no bytes: made at `to`, whoever else made it, and
    // removed at `from` when nothing is left in it.
    MoveFolder {
        from: Location,
        to: Location,
    },
    // Never over what is at `to`, whose folders are made. `named` is the
    // name the file was given.
    MoveFile {
        from: Location,
        to: Location,
        named: String,
    },
    // The step of a delivery made by name, its result told to the mover.
    Place {
        from: Location,
        to: Location,
        placing: Placing,
        answer: Answer<Placement>,
    },
    // The file made at least `length` long, opened inside `within`.
    Grow {
        at: Location,
        within: Location,
        length: u64,
        answer: Answer<()>,
    },
    // Whatever a test runs in an operation's place.
    #[cfg(any(test, feature = "test-support"))]
    Test {
        at: Location,
        run: Box<dyn FnOnce() -> io::Result<()> + Send>,
    },
}

impl Verb {
    // What the operation is about, to name a failure.
    pub(super) fn at(&self) -> PathBuf {
        let at = match self {
            Verb::Fence { at }
            | Verb::MakeFolders { at }
            | Verb::SecondName { at, .. }
            | Verb::RemoveFile { at }
            | Verb::RemoveFolder { at }
            | Verb::Grow { at, .. } => at,
            Verb::MoveFolder { from, .. }
            | Verb::MoveFile { from, .. }
            | Verb::Place { from, .. } => from,
            #[cfg(any(test, feature = "test-support"))]
            Verb::Test { at, .. } => at,
        };
        at.local_path().map(Path::to_path_buf).unwrap_or_default()
    }

    // Whether the caller hears the result itself, and makes the operation
    // or its failure its own when the volume drops it unrun.
    pub(super) fn answers(&self) -> bool {
        match self {
            Verb::Place { .. } | Verb::Grow { .. } => true,
            Verb::Fence { .. }
            | Verb::MakeFolders { .. }
            | Verb::SecondName { .. }
            | Verb::RemoveFile { .. }
            | Verb::RemoveFolder { .. }
            | Verb::MoveFolder { .. }
            | Verb::MoveFile { .. } => false,
            #[cfg(any(test, feature = "test-support"))]
            Verb::Test { .. } => false,
        }
    }

    // What fails here fails the key. An operation that answers its caller
    // never does.
    pub(super) fn make(self, disk: &Disk) -> Result<()> {
        match self {
            Verb::Fence { .. } => Ok(()),
            Verb::MakeFolders { at } => disk.create_dir_all_blocking(&at),
            Verb::SecondName { from, at } => {
                second_name_or_empty(disk, &from, &at);
                Ok(())
            }
            Verb::RemoveFile { at } => match disk.remove_file_blocking(&at) {
                Err(error) if error.cause() != Cause::NotFound => Err(error),
                _ => Ok(()),
            },
            Verb::RemoveFolder { at } => remove_folder(disk, &at),
            Verb::MoveFolder { from, to } => {
                disk.create_dir_all_blocking(&to)?;
                remove_folder(disk, &from)
            }
            Verb::MoveFile { from, to, named } => {
                if let Some(parent) = to.parent() {
                    disk.create_dir_all_blocking(&parent)?;
                }
                rename_exclusive(disk, &from, &to)?;
                // The file sits at its new name and nothing records that yet.
                weaver_server_base::e2e_failpoint::fire_rename(&named);
                Ok(())
            }
            Verb::Place {
                from,
                to,
                placing,
                answer,
            } => {
                answer.tell(place_for_delivery(disk, &from, &to, placing));
                Ok(())
            }
            Verb::Grow {
                at,
                within,
                length,
                answer,
            } => {
                answer.tell(grow(&at, &within, length));
                Ok(())
            }
            #[cfg(any(test, feature = "test-support"))]
            Verb::Test { run, .. } => Ok(run()?),
        }
    }
}

// The writer's end of an answer. Dropped untold when the operation is.
pub(super) struct Answer<T>(mpsc::SyncSender<Result<T>>);

impl<T> Answer<T> {
    fn tell(self, result: Result<T>) {
        let _ = self.0.send(result);
    }
}

// The result of an operation the writer makes for a caller who waits.
pub struct Answered<T>(mpsc::Receiver<Result<T>>);

impl<T> Answered<T> {
    // Stands until the writer has made the operation. None when it was
    // dropped unmade: the volume has no thread, or the key was given up.
    pub fn wait(self) -> Option<Result<T>> {
        self.0.recv().ok()
    }
}

pub(super) fn answer<T>() -> (Answer<T>, Answered<T>) {
    let (tell, told) = mpsc::sync_channel(1);
    (Answer(tell), Answered(told))
}

fn remove_folder(disk: &Disk, at: &Location) -> Result<()> {
    match disk.remove_dir_blocking(at) {
        Err(error)
            if !matches!(
                error.cause(),
                Cause::NotFound | Cause::Other(io::ErrorKind::DirectoryNotEmpty)
            ) =>
        {
            Err(error)
        }
        _ => Ok(()),
    }
}

// The file made `length` long when it is shorter, so a file whose pieces
// are all had is there whole, an empty one among them. A longer one stays
// as it is.
fn grow(at: &Location, within: &Location, length: u64) -> Result<()> {
    let file = beneath::open_path(
        within.on_this_machine()?,
        at.on_this_machine()?,
        Access::Write,
    )?;
    if file.len()? < length {
        file.set_len(length)?;
    }
    Ok(())
}

// Give the file at `from` the second name `at`. Whether it has it: a file
// system that gives a file no second name leaves nothing at `at`.
pub fn second_name(disk: &Disk, from: &Location, at: &Location) -> bool {
    #[cfg(any(test, feature = "test-support"))]
    if refused::SECOND_NAMES.get() {
        return false;
    }
    make_parent(disk, at)
        .and_then(|()| disk.hard_link_blocking(from, at))
        .is_ok()
}

// As `second_name`, for a name that must be a file after: where the file
// system gives no second name, an empty file is made there. A disk that
// cannot make even that says so on the first write to the file.
pub fn second_name_or_empty(disk: &Disk, from: &Location, at: &Location) {
    if second_name(disk, from, at) {
        return;
    }
    let _ = make_parent(disk, at).and_then(|()| disk.open_blocking(at, OpenMode::ReadWrite));
}

fn make_parent(disk: &Disk, at: &Location) -> Result<()> {
    at.parent()
        .map_or(Ok(()), |parent| disk.create_dir_all_blocking(&parent))
}

// A test's file system that gives no file a second name: on the test's own
// thread only, so a test that sets it never reaches another running beside it.
#[cfg(any(test, feature = "test-support"))]
pub mod refused {
    thread_local! {
        pub static SECOND_NAMES: std::cell::Cell<bool> =
            const { std::cell::Cell::new(false) };
    }
}

#[cfg(test)]
mod tests;
