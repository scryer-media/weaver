// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::io;
use std::path::Path;

// Unlike std::fs::rename, these APIs never replace an occupied destination.
// Why an archive was not published, where no system call had failed. Carried
// inside the `io::Error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum PublishFault {
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        windows
    ))]
    #[error("NUL in log path")]
    NulInLog,
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
    #[error("NUL in archive path")]
    NulInArchive,
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        windows
    )))]
    #[error("exclusive archive publication unavailable")]
    Unsupported,
}

// Both paths are in the same directory; the source is a closed, synced gzip.
#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
pub(super) fn rename_exclusive(source: &Path, destination: &Path) -> io::Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let source = CString::new(source.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, PublishFault::NulInLog))?;
    let destination = CString::new(destination.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, PublishFault::NulInArchive))?;
    // Below the Android release that allows the call, an exclusively
    // created copy publishes instead; it never replaces either.
    #[cfg(target_os = "android")]
    if !super::super::android_api::renameat2_allowed() {
        return copy_exclusive(&source, &destination);
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let result = {
        // The raw syscall: musl exports no `renameat2` wrapper, and the release
        // binaries link statically against musl.
        // SAFETY: both C strings are NUL-terminated and live for this call.
        unsafe {
            libc::syscall(
                libc::SYS_renameat2,
                libc::AT_FDCWD,
                source.as_ptr(),
                libc::AT_FDCWD,
                destination.as_ptr(),
                libc::RENAME_NOREPLACE,
            ) as i32
        }
    };
    #[cfg(target_os = "macos")]
    let result = {
        unsafe extern "C" {
            fn renamex_np(
                old: *const std::ffi::c_char,
                new: *const std::ffi::c_char,
                flags: u32,
            ) -> i32;
        }
        // SAFETY: both C strings are NUL-terminated and live for this call.
        // RENAME_EXCL = 0x4 prevents replacing any existing destination.
        unsafe { renamex_np(source.as_ptr(), destination.as_ptr(), 0x4) }
    };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

// Copies `source` to a newly created `destination`, refusing one that
// exists (a dangling symbolic link included), then removes the source.
#[cfg(any(target_os = "android", all(test, unix)))]
fn copy_exclusive(source: &std::ffi::CStr, destination: &std::ffi::CStr) -> io::Result<()> {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    let source = Path::new(OsStr::from_bytes(source.to_bytes()));
    let destination = Path::new(OsStr::from_bytes(destination.to_bytes()));
    let mut input = std::fs::File::open(source)?;
    let mut output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)?;
    let copied = io::copy(&mut input, &mut output).and_then(|_| output.sync_all());
    if let Err(error) = copied {
        drop(output);
        let _ = std::fs::remove_file(destination);
        return Err(error);
    }
    std::fs::remove_file(source)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn c(path: &Path) -> std::ffi::CString {
        use std::os::unix::ffi::OsStrExt;
        std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap()
    }

    #[test]
    fn the_copy_publishes_and_never_replaces() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("owned.tmp");
        let destination = dir.path().join("archive.gz");
        std::fs::write(&source, "ours").unwrap();
        copy_exclusive(&c(&source), &c(&destination)).unwrap();
        assert_eq!(std::fs::read_to_string(&destination).unwrap(), "ours");
        assert!(!source.exists());

        std::fs::write(&source, "again").unwrap();
        assert!(copy_exclusive(&c(&source), &c(&destination)).is_err());
        assert_eq!(std::fs::read_to_string(&source).unwrap(), "again");
        assert_eq!(std::fs::read_to_string(&destination).unwrap(), "ours");

        let dangling = dir.path().join("dangling.gz");
        std::os::unix::fs::symlink("missing", &dangling).unwrap();
        assert!(copy_exclusive(&c(&source), &c(&dangling)).is_err());
        assert_eq!(std::fs::read_link(&dangling).unwrap(), Path::new("missing"));
    }
}

#[cfg(windows)]
pub(super) fn rename_exclusive(source: &Path, destination: &Path) -> io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    fn wide(path: &Path) -> io::Result<Vec<u16>> {
        let mut value: Vec<_> = path.as_os_str().encode_wide().collect();
        if value.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                PublishFault::NulInLog,
            ));
        }
        value.push(0);
        Ok(value)
    }
    let source = wide(source)?;
    let destination = wide(destination)?;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn MoveFileExW(source: *const u16, destination: *const u16, flags: u32) -> i32;
    }
    // SAFETY: both UTF-16 buffers are NUL-terminated and live for this call.
    // MOVEFILE_WRITE_THROUGH = 0x8, without MOVEFILE_REPLACE_EXISTING.
    let result = unsafe { MoveFileExW(source.as_ptr(), destination.as_ptr(), 0x8) };
    if result != 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    windows
)))]
pub(super) fn rename_exclusive(_source: &Path, _destination: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        PublishFault::Unsupported,
    ))
}
