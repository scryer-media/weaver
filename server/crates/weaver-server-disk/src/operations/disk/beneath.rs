// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A file opened, made or looked at by its name under a folder, never through
// a link that leads out of that folder. A link that stays inside is followed;
// one at any part of the name that leads outside is refused, with why.
//
// The name is resolved from a handle on the folder, one part at a time
// (`openat2` with `RESOLVE_BENEATH` where the system has it, a walk of
// `openat` calls elsewhere), so no link swapped in between a look and the
// open can take it outside: there is no look apart from the open. A link
// with an absolute target is refused by that walk even when it lands
// inside; for it alone the name is resolved by path, and opened again from
// the folder's handle along the path it resolved to, which holds no link,
// so a link swapped in meanwhile is refused all the same.
//
// The cost is the folder's handle, once per open or look: a file kept open
// is read and written with no further call.

use std::borrow::Cow;
use std::io;
use std::path::{Component, Path, PathBuf};

pub use crate::store::Look;
use crate::store::{Cause, Disk, DiskError, DiskFile, Folder, Handle, Location, OpenMode, Walk};

// How a file is opened.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Read,
    // To read and write, made with the folders it is in when it is not
    // there, the folder itself among them; never cut.
    Write,
}

// Why a file was not opened or looked at.
#[derive(Debug, thiserror::Error)]
pub enum BeneathError {
    // Its name leads outside its folder.
    #[error("{} leads outside {root} through a link, so it is not opened", .name.display())]
    Outside { root: Location, name: PathBuf },
    // Its whole path does not lie under its folder.
    #[error("{at} is not under {root}, so it is not opened")]
    NotUnder { root: Location, at: Location },
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl BeneathError {
    // The one `error` carries, when it was made from one.
    pub fn carried(error: &io::Error) -> Option<&Self> {
        error.get_ref()?.downcast_ref()
    }

    fn outside(root: &Location, name: &Path) -> Self {
        Self::Outside {
            root: root.clone(),
            name: name.to_path_buf(),
        }
    }
}

impl From<DiskError> for BeneathError {
    fn from(error: DiskError) -> Self {
        Self::Io(error.into())
    }
}

impl From<BeneathError> for DiskError {
    fn from(error: BeneathError) -> Self {
        io::Error::from(error).into()
    }
}

// For a caller whose own error is the system's: `BeneathError::carried`
// reads the refusal back.
impl From<BeneathError> for io::Error {
    fn from(error: BeneathError) -> Self {
        match error {
            BeneathError::Outside { .. } | BeneathError::NotUnder { .. } => {
                Self::new(io::ErrorKind::InvalidInput, error)
            }
            BeneathError::Io(error) => error,
        }
    }
}

// The file `name`, a relative path, under `root`.
pub fn open_file(root: &Location, name: &Path, access: Access) -> Result<DiskFile, BeneathError> {
    let dir = folder(root, access)?;
    let file = beneath(root, name, |name| open_in(&*dir, name, access))?;
    Ok(file.into())
}

// `open_file`, for a file named by its whole path, which must lie under `root`.
pub fn open_path(root: &Location, at: &Location, access: Access) -> Result<DiskFile, BeneathError> {
    open_file(root, &name_under(root, at)?, access)
}

// `at` as it is named under `root`.
pub fn name_under<'a>(root: &Location, at: &'a Location) -> Result<Cow<'a, Path>, BeneathError> {
    at.strip_prefix(root).ok_or_else(|| BeneathError::NotUnder {
        root: root.clone(),
        at: at.clone(),
    })
}

// The file `name` under `root` looked at, following the links that stay
// inside: not there is `NotFound`.
pub fn look(root: &Location, name: &Path) -> Result<Look, BeneathError> {
    let dir = folder(root, Access::Read)?;
    beneath(root, name, |name| dir.look(name))
}

// Where the file `name` under `root` is, with no link on the way: for a step
// that works by path, as `resolves_inside` is.
pub fn real_path(root: &Location, name: &Path) -> Result<Location, BeneathError> {
    // A share resolves no link by path: the walk of the name refuses one.
    if root.share_key().is_some() {
        look(root, name)?;
        return Ok(root.join(name));
    }
    let inside = resolved(root, name)?.ok_or_else(|| BeneathError::outside(root, name))?;
    Ok(Disk::local().canonicalize_blocking(root)?.join(inside))
}

// Whether `at`, a place under `root` by name, resolves inside `root` as far
// as it is there: a part not there yet stays where its folder is. For a step
// that works by path (a rename), which this cannot hold to the answer: a
// link swapped in after it is not seen.
pub fn resolves_inside(root: &Location, at: &Location) -> io::Result<bool> {
    let Some(name) = at.strip_prefix(root) else {
        return Ok(false);
    };
    // A share resolves no link by path: the walk of the name tells of one,
    // and none on a share is followed.
    if root.share_key().is_some() {
        if name.as_os_str().is_empty() {
            return Ok(false);
        }
        return match look(root, &name) {
            Ok(_) => Ok(true),
            Err(BeneathError::Outside { .. }) => Ok(false),
            Err(BeneathError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(true),
            Err(BeneathError::Io(error)) => Err(error),
            Err(error @ BeneathError::NotUnder { .. }) => Err(error.into()),
        };
    }
    // A folder not there yet holds no link.
    if Disk::local()
        .stat_entry_blocking(root)
        .is_err_and(|error| error.cause() == Cause::NotFound)
    {
        return Ok(true);
    }
    Ok(resolved(root, &name)?.is_some())
}

// The folder, made first for a write when it is not there.
fn folder(root: &Location, access: Access) -> io::Result<Box<dyn Folder>> {
    let disk = Disk::local();
    match disk.open_folder_blocking(root) {
        Err(error) if error.cause() == Cause::NotFound && access == Access::Write => {
            disk.create_dir_all_blocking(root)?;
            Ok(disk.open_folder_blocking(root)?)
        }
        opened => Ok(opened?),
    }
}

// `run` on `name` from the folder's handle; on a refusal to leave it, again
// on the path `name` resolves to, when that is inside.
fn beneath<T>(
    root: &Location,
    name: &Path,
    run: impl Fn(&Path) -> Result<T, Walk>,
) -> Result<T, BeneathError> {
    if !name
        .components()
        .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(BeneathError::outside(root, name));
    }
    match run(name) {
        Ok(done) => Ok(done),
        Err(Walk::Failed(error)) if error.cause() != Cause::Permission => Err(error.into()),
        // The walk's refusal to leave the folder, or a permission error,
        // which may be one on the way out.
        Err(Walk::Outside | Walk::Failed(_)) => {
            let Some(inside) = resolved(root, name)? else {
                return Err(BeneathError::outside(root, name));
            };
            run(&inside).map_err(|walk| match walk {
                Walk::Outside => BeneathError::outside(root, name),
                Walk::Failed(error) => error.into(),
            })
        }
    }
}

// `name` under `root` resolved by path as far as it is there, the rest as
// given, relative to `root` resolved; None when it is not inside.
fn resolved(root: &Location, name: &Path) -> io::Result<Option<PathBuf>> {
    let disk = Disk::local();
    let base = disk.canonicalize_blocking(root)?;
    let mut rest = Vec::new();
    let whole = root.join(name);
    let mut at = whole.view();
    let found = loop {
        match disk.canonicalize_blocking(at) {
            Ok(found) => break found,
            Err(error) if error.cause() == Cause::NotFound => {
                let (Some(part), Some(parent)) = (at.file_name(), at.parent()) else {
                    return Err(error.into());
                };
                rest.push(part);
                at = parent;
            }
            Err(error) => return Err(error.into()),
        }
    };
    let Some(inside) = found.strip_prefix(&base) else {
        return Ok(None);
    };
    let mut inside = inside.into_owned();
    inside.extend(rest.into_iter().rev());
    Ok((!inside.is_empty()).then_some(inside))
}

fn open_in(dir: &dyn Folder, name: &Path, access: Access) -> Result<Box<dyn Handle>, Walk> {
    match access {
        Access::Read => dir.open(name, OpenMode::Read),
        Access::Write => match dir.open(name, OpenMode::ReadWrite) {
            Err(walk) if walk.is_not_found() => {
                if let Some(parent) = name.parent()
                    && !parent.is_empty()
                {
                    dir.create_dir_all(parent)?;
                }
                dir.open(name, OpenMode::ReadWrite)
            }
            opened => opened,
        },
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::io::{Read, Write};
    use std::os::unix::fs::symlink;

    use super::*;

    // A save folder beside a folder outside it.
    fn places() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let top = tempfile::tempdir().unwrap();
        let save = top.path().join("save");
        let away = top.path().join("away");
        std::fs::create_dir_all(&save).unwrap();
        std::fs::create_dir_all(&away).unwrap();
        (top, save, away)
    }

    fn refused_outside(error: &BeneathError) -> bool {
        matches!(error, BeneathError::Outside { .. })
    }

    fn open(root: &Path, name: &str, access: Access) -> Result<std::fs::File, BeneathError> {
        Ok(open_file(&Location::local(root), Path::new(name), access)?.into_local()?)
    }

    fn write(root: &Path, name: &str, bytes: &[u8]) -> Result<(), BeneathError> {
        Ok(open(root, name, Access::Write)?.write_all(bytes)?)
    }

    fn read(root: &Path, name: &str) -> Result<Vec<u8>, BeneathError> {
        let mut out = Vec::new();
        open(root, name, Access::Read)?.read_to_end(&mut out)?;
        Ok(out)
    }

    // A link to a file outside, a link to a folder outside, and a link in
    // the middle of a name to a folder outside: none is written or read
    // through, and nothing is made outside.
    #[test]
    fn a_link_that_leads_outside_is_refused_for_write_and_read() {
        let (_top, save, away) = places();
        std::fs::write(away.join("secret"), b"theirs").unwrap();
        std::fs::create_dir_all(away.join("deep")).unwrap();
        symlink(away.join("secret"), save.join("file.bin")).unwrap();
        symlink(&away, save.join("dir")).unwrap();
        std::fs::create_dir_all(save.join("mid")).unwrap();
        symlink(&away, save.join("mid/link")).unwrap();
        // Relative targets too: the walk sees them for what they are.
        symlink("../../away", save.join("mid/relative")).unwrap();
        for name in [
            "file.bin",
            "dir/payload.bin",
            "mid/link/deep/payload.bin",
            "mid/relative/payload.bin",
        ] {
            let wrote = write(&save, name, b"ours").unwrap_err();
            assert!(refused_outside(&wrote), "{name}: {wrote}");
            let read = read(&save, name).unwrap_err();
            assert!(refused_outside(&read), "{name}: {read}");
            let looked = look(&Location::local(&save), Path::new(name)).unwrap_err();
            assert!(refused_outside(&looked), "{name}: {looked}");
        }
        assert_eq!(std::fs::read(away.join("secret")).unwrap(), b"theirs");
        assert!(!away.join("payload.bin").exists());
        assert!(!away.join("deep/payload.bin").exists());
    }

    // Links that stay inside, relative or absolute, to a file or a folder,
    // are written and read through, and so is a name with none.
    #[test]
    fn a_link_that_stays_inside_works() {
        let (_top, save, _away) = places();
        std::fs::create_dir_all(save.join("real")).unwrap();
        symlink("real", save.join("in")).unwrap();
        symlink(save.join("real"), save.join("absolute")).unwrap();
        write(&save, "in/a.bin", b"aaaa").unwrap();
        write(&save, "absolute/b.bin", b"bb").unwrap();
        write(&save, "plain/c.bin", b"c").unwrap();
        assert_eq!(std::fs::read(save.join("real/a.bin")).unwrap(), b"aaaa");
        assert_eq!(std::fs::read(save.join("real/b.bin")).unwrap(), b"bb");
        assert_eq!(read(&save, "in/a.bin").unwrap(), b"aaaa");
        assert_eq!(read(&save, "absolute/b.bin").unwrap(), b"bb");
        assert_eq!(read(&save, "plain/c.bin").unwrap(), b"c");
        symlink("real/a.bin", save.join("to_file")).unwrap();
        assert_eq!(read(&save, "to_file").unwrap(), b"aaaa");
        let found = look(&Location::local(&save), Path::new("to_file")).unwrap();
        assert!(found.is_file);
        assert_eq!(found.len, 4);
        assert!(found.modified.is_some());
    }

    // A save folder not there yet is made by the first write.
    #[test]
    fn a_write_makes_the_folder_and_a_read_does_not() {
        let (_top, save, _away) = places();
        let fresh = save.join("fresh");
        assert!(matches!(
            read(&fresh, "a.bin").unwrap_err(),
            BeneathError::Io(error) if error.kind() == io::ErrorKind::NotFound
        ));
        assert!(!fresh.exists());
        write(&fresh, "sub/a.bin", b"x").unwrap();
        assert_eq!(std::fs::read(fresh.join("sub/a.bin")).unwrap(), b"x");
    }

    // A name that climbs or roots itself is refused before anything is
    // opened.
    #[test]
    fn a_name_that_climbs_is_refused() {
        let (_top, save, away) = places();
        for name in ["../away/x", "/etc/passwd", "a/../../away/x"] {
            assert!(
                refused_outside(&write(&save, name, b"x").unwrap_err()),
                "{name}"
            );
        }
        assert!(!away.join("x").exists());
    }

    // The refusal goes through a caller whose own error is the system's and
    // is read back by its kind; no other error of the same kind is one.
    #[test]
    fn a_refusal_is_read_back_from_the_error_that_carries_it() {
        let (_top, save, away) = places();
        symlink(&away, save.join("out")).unwrap();
        let refused = look(&Location::local(&save), Path::new("out/a.bin")).unwrap_err();
        let carried = io::Error::from(refused);
        assert_eq!(carried.kind(), io::ErrorKind::InvalidInput);
        assert!(matches!(
            BeneathError::carried(&carried),
            Some(BeneathError::Outside { name, .. }) if name == Path::new("out/a.bin")
        ));
        let same_words = io::Error::new(io::ErrorKind::InvalidInput, carried.to_string());
        assert!(BeneathError::carried(&same_words).is_none());
        let missing =
            io::Error::from(look(&Location::local(&save), Path::new("none")).unwrap_err());
        assert_eq!(missing.kind(), io::ErrorKind::NotFound);
        assert!(BeneathError::carried(&missing).is_none());
    }

    // What a move asks: a path that resolves inside, through a link or not,
    // and one that leaves.
    #[test]
    fn a_path_is_judged_where_it_resolves() {
        let (_top, save, away) = places();
        std::fs::create_dir_all(save.join("real")).unwrap();
        symlink(save.join("real"), save.join("in")).unwrap();
        symlink(&away, save.join("out")).unwrap();
        assert!(
            resolves_inside(
                &Location::local(&save),
                &Location::local(save.join("in/a.bin"))
            )
            .unwrap()
        );
        assert!(
            resolves_inside(
                &Location::local(&save),
                &Location::local(save.join("new/deeper/a.bin"))
            )
            .unwrap()
        );
        assert!(
            !resolves_inside(
                &Location::local(&save),
                &Location::local(save.join("out/a.bin"))
            )
            .unwrap()
        );
        assert!(
            !resolves_inside(
                &Location::local(&save),
                &Location::local(away.join("a.bin"))
            )
            .unwrap()
        );
    }
}

#[cfg(test)]
mod share_tests {
    use super::*;
    use crate::store::test_shares::TestShare;

    // On a share a link met on the way, or at the name itself, leads out;
    // what is there, and what is not there yet, stays in.
    #[test]
    fn a_place_on_a_share_is_inside_unless_a_link_is_met() {
        let share = TestShare::installed(1 << 20);
        let root = share.root().join("ours");
        let disk = Disk::local();
        disk.create_dir_all_blocking(&root.join("sub")).unwrap();
        disk.create_dir_all_blocking(&share.root().join("theirs"))
            .unwrap();
        disk.write_blocking(&root.join("sub/a.bin"), b"ours")
            .unwrap();
        assert!(share.add_link("ours/link", "theirs"));

        for (at, inside) in [
            ("sub", true),
            ("sub/a.bin", true),
            ("sub/none", true),
            ("none/none", true),
            ("link", false),
            ("link/a.bin", false),
        ] {
            assert_eq!(
                resolves_inside(&root, &root.join(at)).unwrap(),
                inside,
                "{at}"
            );
        }
        assert!(!resolves_inside(&root, &root).unwrap());
        assert!(!resolves_inside(&root, &share.root().join("theirs")).unwrap());
        let gone = share.root().join("gone");
        assert!(resolves_inside(&gone, &gone.join("a.bin")).unwrap());
    }
}
