// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One server at a time on a data directory. When Android stops the app, the
// server it ran is still shutting down while the restarted service starts
// the next one on the same database. The next one takes an exclusive lock on
// a file in the data directory before the database opens, and waits there
// while the old one holds it.
//
// The descriptor is close-on-exec, so no child process holds the lock. The
// in-place re-exec is the one exception: the descriptor is handed across it
// and the new image adopts it, so the lock is never let go in between.

use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::path::Path;

use weaver_server_disk::store::{Disk, FileId, Location, OpenMode};

// The lock file, in the data directory beside the database.
pub(crate) const LOCK_FILE: &str = "weaver-instance.lock";

// The descriptor of the held lock, for the image the re-exec starts.
pub(crate) const LOCK_FD_ENV: &str = "WEAVER_ANDROID_LOCK_FD";

// Takes the lock on `dir`'s lock file. A descriptor handed across a re-exec
// is adopted when it is that very file; otherwise the file is opened. When
// another process holds the lock, `waiting` is called once and the call
// blocks until the lock is free.
pub(crate) fn acquire(
    dir: &Path,
    inherited: Option<RawFd>,
    waiting: impl FnOnce(),
) -> io::Result<File> {
    let at = Location::local(dir).join(LOCK_FILE);
    let file = match inherited.and_then(|fd| adopt(fd, &at)) {
        Some(file) => file,
        // The lock is taken on the descriptor itself.
        None => Disk::local()
            .open_blocking(&at, OpenMode::ReadWrite)?
            .into_local()?,
    };
    if !lock(&file, false)? {
        waiting();
        lock(&file, true)?;
    }
    Ok(file)
}

// The descriptor as a file, if it is open on the lock file at `at`; it is
// made close-on-exec again.
fn adopt(fd: RawFd, at: &Location) -> Option<File> {
    if fd < 0 {
        return None;
    }
    // SAFETY: `fstat` fills a zeroed `stat` and reads no memory of ours; a
    // descriptor that is not open answers an error.
    let mut stat: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(fd, &mut stat) } != 0 {
        return None;
    }
    let named = Disk::local().stat_blocking(at).ok()?.id?;
    #[allow(clippy::unnecessary_cast)]
    let held = FileId {
        volume: stat.st_dev as u64,
        file: stat.st_ino as u64,
    };
    if held != named {
        return None;
    }
    // SAFETY: the descriptor is open and names the lock file, and nothing
    // else in this process owns it: the image that opened it handed it over
    // in its environment and is gone.
    let file = unsafe { File::from_raw_fd(fd) };
    set_close_on_exec(&file, true).ok()?;
    Some(file)
}

// An exclusive `flock` on `file`. Without `wait`, false when another holds
// it; with `wait`, blocks until it is taken.
fn lock(file: &File, wait: bool) -> io::Result<bool> {
    let operation = if wait {
        libc::LOCK_EX
    } else {
        libc::LOCK_EX | libc::LOCK_NB
    };
    loop {
        // SAFETY: a valid open descriptor; `flock` reads no memory of ours.
        if unsafe { libc::flock(file.as_raw_fd(), operation) } == 0 {
            return Ok(true);
        }
        let error = io::Error::last_os_error();
        match error.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock if !wait => return Ok(false),
            _ => return Err(error),
        }
    }
}

// Sets or clears `file`'s close-on-exec flag.
pub(crate) fn set_close_on_exec(file: &File, close: bool) -> io::Result<()> {
    let fd = file.as_raw_fd();
    // SAFETY: a valid open descriptor; F_GETFD and F_SETFD read and write
    // only its descriptor flags.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    let flags = if close {
        flags | libc::FD_CLOEXEC
    } else {
        flags & !libc::FD_CLOEXEC
    };
    // SAFETY: as above.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, flags) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::OpenOptions;

    fn close_on_exec(file: &File) -> bool {
        // SAFETY: a valid open descriptor.
        let flags = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFD) };
        flags & libc::FD_CLOEXEC != 0
    }

    #[test]
    fn the_lock_is_taken_close_on_exec_and_a_second_holder_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut waited = false;
        let held = acquire(dir.path(), None, || waited = true).unwrap();
        assert!(!waited);
        assert!(close_on_exec(&held));
        // A second open file description is another holder, as another
        // process would be.
        let other = OpenOptions::new()
            .read(true)
            .write(true)
            .open(dir.path().join(LOCK_FILE))
            .unwrap();
        assert!(!lock(&other, false).unwrap());
        drop(held);
        assert!(lock(&other, false).unwrap());
    }

    #[test]
    fn a_waiting_taker_is_told_once_and_gets_the_lock_when_it_is_let_go() {
        let dir = tempfile::tempdir().unwrap();
        let held = acquire(dir.path(), None, || {}).unwrap();
        let (told, heard) = std::sync::mpsc::channel();
        let path = dir.path().to_path_buf();
        let taker = std::thread::spawn(move || {
            acquire(&path, None, || told.send(()).unwrap()).unwrap();
        });
        heard.recv().unwrap();
        drop(held);
        taker.join().unwrap();
    }

    #[test]
    fn a_descriptor_handed_across_exec_is_adopted_only_when_it_is_the_lock_file() {
        let dir = tempfile::tempdir().unwrap();
        let held = acquire(dir.path(), None, || {}).unwrap();
        set_close_on_exec(&held, false).unwrap();
        let fd = held.as_raw_fd();
        // The new image adopts the descriptor that already holds the lock,
        // so it never waits, and the descriptor is close-on-exec again. The
        // adopted file owns the descriptor from here on.
        let _held = std::mem::ManuallyDrop::new(held);
        let mut waited = false;
        let adopted = acquire(dir.path(), Some(fd), || waited = true).unwrap();
        assert!(!waited);
        assert_eq!(adopted.as_raw_fd(), fd);
        assert!(close_on_exec(&adopted));

        // A descriptor on any other file is not adopted.
        let stray = tempfile::tempfile().unwrap();
        assert!(
            adopt(
                stray.as_raw_fd(),
                &Location::local(dir.path().join(LOCK_FILE))
            )
            .is_none()
        );
        assert!(adopt(-1, &Location::local(dir.path().join(LOCK_FILE))).is_none());
    }
}
