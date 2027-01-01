// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A torrent's files reached under its save folder. The folder itself is
//! opened where it leads; below it no link is followed, so no name a torrent
//! lists leads out of it.

use std::fs::File;
use std::io;
use std::path::{Component, Path};

/// `name` split into its folders and its last part, every part a plain name.
fn parts(name: &Path) -> io::Result<(Vec<&std::ffi::OsStr>, &std::ffi::OsStr)> {
    let mut parts = name
        .components()
        .map(|part| match part {
            Component::Normal(part) => Ok(part),
            _ => Err(io::Error::from(io::ErrorKind::InvalidInput)),
        })
        .collect::<io::Result<Vec<_>>>()?;
    let last = parts.pop().ok_or(io::ErrorKind::InvalidInput)?;
    Ok((parts, last))
}

#[cfg(unix)]
mod system {
    use std::ffi::OsStr;
    use std::os::fd::OwnedFd;

    use nix::errno::Errno;
    use nix::fcntl::{OFlag, openat};
    use nix::sys::stat::{Mode, mkdirat};
    use nix::unistd::{UnlinkatFlags, unlinkat};

    use super::*;

    /// The folder `folders` lead to, each opened from the one before, made
    /// first where `make` says so.
    fn walk(root: &Path, folders: &[&OsStr], make: bool) -> io::Result<OwnedFd> {
        let flags = OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
        let mut dir = OwnedFd::from(File::open(root)?);
        for &part in folders {
            let opened = match openat(&dir, part, flags, Mode::empty()) {
                Err(Errno::ENOENT) if make => {
                    match mkdirat(&dir, part, Mode::from_bits_truncate(0o777)) {
                        Ok(()) | Err(Errno::EEXIST) => {}
                        Err(error) => return Err(error.into()),
                    }
                    openat(&dir, part, flags, Mode::empty())
                }
                opened => opened,
            };
            dir = opened?;
        }
        Ok(dir)
    }

    pub fn open(root: &Path, name: &Path, new_only: bool) -> io::Result<File> {
        let (folders, last) = parts(name)?;
        let dir = walk(root, &folders, true)?;
        let mut flags = OFlag::O_RDWR | OFlag::O_CREAT | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC;
        if new_only {
            flags |= OFlag::O_EXCL;
        }
        let file = openat(&dir, last, flags, Mode::from_bits_truncate(0o666))?;
        Ok(File::from(file))
    }

    pub fn remove_file(root: &Path, name: &Path) -> io::Result<()> {
        let (folders, last) = parts(name)?;
        let dir = walk(root, &folders, false)?;
        Ok(unlinkat(&dir, last, UnlinkatFlags::NoRemoveDir)?)
    }

    pub fn remove_dir(root: &Path, name: &Path) -> io::Result<()> {
        let (folders, last) = parts(name)?;
        let dir = walk(root, &folders, false)?;
        Ok(unlinkat(&dir, last, UnlinkatFlags::RemoveDir)?)
    }
}

// Elsewhere each folder on the way is looked at by name before the next.
#[cfg(not(unix))]
mod system {
    use std::ffi::OsStr;
    use std::fs::OpenOptions;
    use std::path::PathBuf;

    use super::*;

    fn walk(root: &Path, folders: &[&OsStr], make: bool) -> io::Result<PathBuf> {
        let mut dir = root.to_path_buf();
        for part in folders {
            dir.push(part);
            if make {
                match std::fs::create_dir(&dir) {
                    Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
                        return Err(error);
                    }
                    _ => {}
                }
            }
            if !std::fs::symlink_metadata(&dir)?.is_dir() {
                return Err(io::ErrorKind::NotADirectory.into());
            }
        }
        Ok(dir)
    }

    pub fn open(root: &Path, name: &Path, new_only: bool) -> io::Result<File> {
        let (folders, last) = parts(name)?;
        let at = walk(root, &folders, true)?.join(last);
        if std::fs::symlink_metadata(&at).is_ok_and(|found| found.is_symlink()) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        OpenOptions::new()
            .create(!new_only)
            .create_new(new_only)
            .truncate(false)
            .read(true)
            .write(true)
            .open(at)
    }

    pub fn remove_file(root: &Path, name: &Path) -> io::Result<()> {
        let (folders, last) = parts(name)?;
        std::fs::remove_file(walk(root, &folders, false)?.join(last))
    }

    pub fn remove_dir(root: &Path, name: &Path) -> io::Result<()> {
        let (folders, last) = parts(name)?;
        std::fs::remove_dir(walk(root, &folders, false)?.join(last))
    }
}

/// The file `name`, to read and write, made with its folders when it is not
/// there. With `new_only` one that is there is refused.
pub(super) fn open(root: &Path, name: &Path, new_only: bool) -> io::Result<File> {
    std::fs::create_dir_all(root)?;
    system::open(root, name, new_only)
}

pub(super) fn remove_file(root: &Path, name: &Path) -> io::Result<()> {
    system::remove_file(root, name)
}

/// The empty folder `name`; the empty name is the save folder itself.
pub(super) fn remove_dir(root: &Path, name: &Path) -> io::Result<()> {
    if name.as_os_str().is_empty() {
        return std::fs::remove_dir(root);
    }
    system::remove_dir(root, name)
}

#[cfg(all(test, unix))]
mod tests {
    use std::io::Write;
    use std::os::unix::fs::symlink;

    use super::*;

    // A folder or a file that is a link under the save folder takes no
    // write, makes no file where it leads and removes none there; the save
    // folder may be a link itself.
    #[test]
    fn nothing_is_reached_through_a_link_under_the_save_folder() {
        let top = tempfile::tempdir().unwrap();
        let (real, away) = (top.path().join("real"), top.path().join("away"));
        std::fs::create_dir(&real).unwrap();
        std::fs::create_dir_all(away.join("empty")).unwrap();
        std::fs::write(away.join("held.bin"), b"theirs").unwrap();
        let save = top.path().join("save");
        symlink(&real, &save).unwrap();
        symlink(&away, real.join("link")).unwrap();
        symlink(away.join("held.bin"), real.join("leaf.bin")).unwrap();

        for new_only in [true, false] {
            for name in [
                "link/new.bin",
                "link/held.bin",
                "leaf.bin",
                "../away/up.bin",
            ] {
                assert!(open(&save, Path::new(name), new_only).is_err(), "{name}");
            }
        }
        assert!(remove_file(&save, Path::new("link/held.bin")).is_err());
        assert!(remove_dir(&save, Path::new("link/empty")).is_err());
        assert_eq!(std::fs::read(away.join("held.bin")).unwrap(), b"theirs");
        assert_eq!(std::fs::read_dir(&away).unwrap().count(), 2);

        let name = Path::new("sub/deep/a.bin");
        open(&save, name, true).unwrap().write_all(b"ours").unwrap();
        assert!(open(&save, name, true).is_err());
        assert!(open(&save, name, false).is_ok());
        assert_eq!(std::fs::read(real.join(name)).unwrap(), b"ours");
        remove_file(&save, name).unwrap();
        remove_dir(&save, Path::new("sub/deep")).unwrap();
        assert!(!real.join("sub/deep").exists());
    }
}
