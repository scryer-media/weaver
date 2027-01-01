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
//
// An entry is made new or removed the same way: from a handle on the folder
// it is directly in, which was opened folder by folder with no link followed,
// so the entry is that folder's whatever its path leads to since. The entry
// itself is never followed: a link in its place is what is removed or renamed,
// and is in the way of what would be made. A rename holds the folder of each
// of its two ends, each opened beneath its own root.
//
// A caller with many entries gives them to one `Holding` (or `Between`, for
// the two ends of a rename), which keeps the last folder open: entries of one
// folder that come one after another cost one walk to it, and one call each.

use std::borrow::Cow;
use std::ffi::OsString;
use std::io;
use std::path::{Component, Path, PathBuf};

use crate::runtime::file_cache;
use crate::runtime::fs::{HeldEnd, rename_held_exclusive, sweep_held};
pub use crate::store::Look;
use crate::store::{
    Cause, Disk, DiskError, DiskFile, DiskFolder, EntryKind, EntryLook, Folder, Handle, Location,
    OpenMode, Walk,
};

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

// `open_file` from `dir`, `root` held open earlier: the links it follows are
// those that stay inside the folder held, whatever `root` leads to since.
pub fn open_file_in(
    dir: &DiskFolder,
    root: &Location,
    name: &Path,
    access: Access,
) -> Result<DiskFile, BeneathError> {
    let file = beneath(root, name, |name| open_in(dir.raw(), name, access))?;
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

// A place, after the root it lies under.
pub type Under<'a> = (&'a Location, &'a Location);

// The folder the last entry asked about is in, held open for the next one.
#[derive(Debug, Default)]
pub struct Holding(Option<Held>);

#[derive(Debug)]
struct Held {
    root: Location,
    // Under `root`, as the entries name it.
    at: PathBuf,
    folder: DiskFolder,
}

impl Holding {
    // The folder `at` under `root` is directly in, and the name of `at`
    // there. The folder held before is closed when it is another.
    pub(crate) fn end(
        &mut self,
        root: &Location,
        at: &Location,
    ) -> Result<(&DiskFolder, OsString), BeneathError> {
        let name = name_under(root, at)?;
        let (Some(Component::Normal(last)), Some(above)) =
            (name.components().next_back(), name.parent())
        else {
            return Err(BeneathError::outside(root, &name));
        };
        let held = match self
            .0
            .take()
            .filter(|held| held.at == above && held.root == *root)
        {
            Some(held) => held,
            None => Held {
                root: root.clone(),
                at: above.to_path_buf(),
                folder: inner(root, above)?,
            },
        };
        Ok((&self.0.insert(held).folder, last.to_os_string()))
    }

    // Holds the folder `at` is in, for what is done there next.
    pub fn hold(&mut self, root: &Location, at: &Location) -> Result<(), BeneathError> {
        self.end(root, at).map(drop)
    }

    // What is at `at` itself, a link not followed.
    pub fn entry(&mut self, root: &Location, at: &Location) -> Result<EntryLook, BeneathError> {
        let (folder, name) = self.end(root, at)?;
        Ok(folder.entry(name)?)
    }

    // The file `at` under `root` removed, or the link in its place.
    pub fn remove_file(&mut self, root: &Location, at: &Location) -> Result<(), BeneathError> {
        let (folder, name) = self.end(root, at)?;
        Ok(folder.remove_file(name)?)
    }

    // The folder `at` under `root` removed, when it is empty.
    pub fn remove_dir(&mut self, root: &Location, at: &Location) -> Result<(), BeneathError> {
        let (folder, name) = self.end(root, at)?;
        Ok(folder.remove_dir(name)?)
    }

    // The folder `at` under `root` removed with all in it, no link in it
    // followed.
    pub fn remove_dir_all(&mut self, root: &Location, at: &Location) -> Result<(), BeneathError> {
        let (folder, name) = self.end(root, at)?;
        Ok(folder.remove_dir_all(name)?)
    }

    // The hidden copies `job`'s moves left in the folder `at` is in
    // (`fs::JobMoves`). One not there has none.
    pub fn sweep(&mut self, job: u64, root: &Location, at: &Location) {
        if let (Ok((folder, _)), Some(above)) = (self.end(root, at), at.above()) {
            sweep_held(job, folder, above);
        }
    }

    // Closes it: Windows removes and renames no folder that is held open.
    pub fn let_go(&mut self) {
        self.0 = None;
    }
}

// The folders of the two ends of a rename.
#[derive(Debug, Default)]
pub struct Between {
    pub from: Holding,
    pub to: Holding,
}

impl Between {
    // The entry `from` moved to `to`, never over what is there: a move of
    // names alone (`fs::rename_held_exclusive`). Another device is
    // `CrossesDevices`, for the caller to copy. The folder `to` is in must
    // be there.
    pub fn rename_new(&mut self, from: Under<'_>, to: Under<'_>) -> Result<(), BeneathError> {
        if from.1 == to.1 {
            return Ok(());
        }
        let (source, source_name, target, target_name) = self.ends(from, to)?;
        let held = |folder, name| HeldEnd { folder, name };
        Ok(rename_held_exclusive(
            (held(source, source_name.as_ref()), from.1),
            (held(target, target_name.as_ref()), to.1),
        )?)
    }

    // The entry `from` moved to `to` in one rename, in place of a file there.
    pub fn rename_over(&mut self, from: Under<'_>, to: Under<'_>) -> Result<(), BeneathError> {
        let (source, source_name, target, target_name) = self.ends(from, to)?;
        Ok(source.rename_to(source_name, target, target_name)?)
    }

    // The folder each end is in, and its name there. Two ends in one folder
    // are both in the folder `to` holds: it is not walked to again.
    fn ends(
        &mut self,
        from: Under<'_>,
        to: Under<'_>,
    ) -> Result<(&DiskFolder, OsString, &DiskFolder, OsString), BeneathError> {
        if from.0 == to.0 && from.1.above() == to.1.above() {
            let (_, source_name) = self.to.end(from.0, from.1)?;
            let (folder, target_name) = self.to.end(to.0, to.1)?;
            return Ok((folder, source_name, folder, target_name));
        }
        let (source, source_name) = self.from.end(from.0, from.1)?;
        let (target, target_name) = self.to.end(to.0, to.1)?;
        Ok((source, source_name, target, target_name))
    }

    // The file `from` copied, permissions too, to `to`, whose name must be
    // free, by the system's own copy: never through a buffer here. A link at
    // `from` that stays inside is copied as what it leads to. The folder `to`
    // is in must be there.
    //
    // A share has no such copy between two open files: with one at either
    // end the copy is made by path.
    pub fn copy_by_system(&mut self, from: Under<'_>, to: Under<'_>) -> Result<(), BeneathError> {
        if from.1.share_key().is_some() || to.1.share_key().is_some() {
            return Ok(Disk::local().copy_blocking(from.1, to.1)?);
        }
        let (folder, name) = self.from.end(from.0, from.1)?;
        let input = match folder.entry(&name)?.kind {
            EntryKind::File => folder.open(&name)?,
            EntryKind::Folder | EntryKind::Link | EntryKind::Other => {
                open_path(from.0, from.1, Access::Read)?
            }
        };
        let (folder, name) = self.to.end(to.0, to.1)?;
        Ok(input.copy_into(folder, name.as_ref())?)
    }

    pub fn let_go(&mut self) {
        *self = Self::default();
    }
}

// The file `name` under `root` looked at, following the links that stay
// inside: not there is `NotFound`.
pub fn look(root: &Location, name: &Path) -> Result<Look, BeneathError> {
    let dir = folder(root, Access::Read)?;
    beneath(root, name, |name| dir.look(name))
}

// Where the file `name` under `root` is, with no link on the way, after the
// root it lies under so.
pub fn real_path(root: &Location, name: &Path) -> Result<(Location, Location), BeneathError> {
    // A share resolves no link by path: the walk of the name refuses one.
    if root.share_key().is_some() {
        look(root, name)?;
        return Ok((root.clone(), root.join(name)));
    }
    let inside = resolved(root, name)?.ok_or_else(|| BeneathError::outside(root, name))?;
    let root = Disk::local().canonicalize_blocking(root)?;
    let at = root.join(inside);
    Ok((root, at))
}

// Whether `at`, a place under `root` by name, resolves inside `root` as far
// as it is there: a part not there yet stays where its folder is. A look
// before anything is done; what is done then goes by a folder held open.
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

// The file `at` under `root`, made new, to write: what holds its name already
// refuses it. The folder it is in must be there.
pub fn create_new(root: &Location, at: &Location) -> Result<DiskFile, BeneathError> {
    let mut holding = Holding::default();
    let (folder, name) = holding.end(root, at)?;
    Ok(folder.create_new(name)?)
}

// The folder `at` under `root`, made new, in one that is there.
pub fn create_dir(root: &Location, at: &Location) -> Result<(), BeneathError> {
    let mut holding = Holding::default();
    let (folder, name) = holding.end(root, at)?;
    Ok(folder.create_dir(name)?)
}

// The folder `at`, `root` or one under it, made with those it is in when it
// is not there, `root` among them.
pub fn create_dir_all(root: &Location, at: &Location) -> Result<(), BeneathError> {
    let name = name_under(root, at)?;
    let dir = folder(root, Access::Write)?;
    if name.as_os_str().is_empty() {
        return Ok(());
    }
    match beneath(root, &name, |name| dir.create_dir_all(name)) {
        // The walk sees no folder in a link that leaves it, or in one with an
        // absolute target, which may lead inside.
        Err(BeneathError::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists => {
            match inner(root, &name) {
                Ok(_) => Ok(()),
                Err(outside @ BeneathError::Outside { .. }) => Err(outside),
                Err(_) => Err(error.into()),
            }
        }
        made => made,
    }
}

// The file `at` under `root` removed, or the link in its place.
pub fn remove_file(root: &Location, at: &Location) -> Result<(), BeneathError> {
    Holding::default().remove_file(root, at)
}

// The folder `at` under `root` removed, when it is empty.
pub fn remove_dir(root: &Location, at: &Location) -> Result<(), BeneathError> {
    Holding::default().remove_dir(root, at)
}

// The folder `at` under `root` removed with all in it, no link in it
// followed.
pub fn remove_dir_all(root: &Location, at: &Location) -> Result<(), BeneathError> {
    Holding::default().remove_dir_all(root, at)
}

// The file `from` under `from_root` copied into `to` under `to_root`, a file
// made new with the folders it is in. A copy that fails is taken away.
pub fn copy_new(
    (from_root, from): (&Location, &Location),
    (to_root, to): (&Location, &Location),
) -> Result<u64, BeneathError> {
    let input = open_path(from_root, from, Access::Read)?;
    if let Some(parent) = to.parent().filter(|_| to != to_root) {
        create_dir_all(to_root, &parent)?;
    }
    let mut holding = Holding::default();
    let (folder, name) = holding.end(to_root, to)?;
    let output = folder.create_new(&name)?;
    let copied = file_cache::copy_opened((&input, from), (&output, to), |_| Ok(()));
    if copied.is_err() {
        file_cache::discard_in(folder, output, name.as_ref());
    }
    Ok(copied?)
}

// The folder `name` under `root`, or `root` for an empty name, held open: a
// link on the way that stays inside is followed, by the path it resolves to.
fn inner(root: &Location, name: &Path) -> Result<DiskFolder, BeneathError> {
    let top = || Disk::local().folder_blocking(root);
    match descend(root, top()?, name) {
        Err(BeneathError::Outside { .. })
            if name
                .components()
                .all(|part| matches!(part, Component::Normal(_))) =>
        {
            let inside = resolved(root, name)?.ok_or_else(|| BeneathError::outside(root, name))?;
            descend(root, top()?, &inside)
        }
        held => held,
    }
}

// The folder `at`, which lies under `root`, held open: `root` is opened where
// it leads, as the operator named it, and each folder from there on with no
// link followed. What is then read or removed through the handle is in the
// folder that was opened, whatever its path leads to since.
pub fn folder_under(root: &Location, at: &Location) -> Result<DiskFolder, BeneathError> {
    descend(
        root,
        Disk::local().folder_blocking(root)?,
        &name_under(root, at)?,
    )
}

// `folder_under` the innermost of `roots` that `at` lies in, for a folder
// Weaver recorded: one that lies in none of them is held to the folder it is
// directly in.
pub fn recorded_folder(roots: &[Location], at: &Location) -> Result<DiskFolder, BeneathError> {
    let root = roots
        .iter()
        .filter(|root| *root != at && at.lies_in(root))
        .max_by_key(|root| root.depth());
    match (root, at.parent()) {
        (Some(root), _) => folder_under(root, at),
        (None, Some(above)) => folder_under(&above, at),
        (None, None) => Ok(Disk::local().folder_blocking(at)?),
    }
}

// The folder `at`, a whole path that had no link in it when it was recorded,
// held open: a link in any part of it is there since, and is refused.
pub fn resolved_folder(at: &Location) -> Result<DiskFolder, BeneathError> {
    // A share follows no link on the way.
    let Some(path) = at.local_path() else {
        return Ok(Disk::local().folder_blocking(at)?);
    };
    let top = Location::local(
        path.components()
            .take_while(|part| matches!(part, Component::Prefix(_) | Component::RootDir))
            .collect::<PathBuf>(),
    );
    folder_under(&top, at)
}

fn descend(root: &Location, top: DiskFolder, name: &Path) -> Result<DiskFolder, BeneathError> {
    let mut dir = top;
    for part in name.components() {
        let Component::Normal(part) = part else {
            return Err(BeneathError::outside(root, name));
        };
        dir = match dir.folder(part) {
            Ok(next) => next,
            Err(_) if dir.kind_of(part).is_ok_and(|kind| kind == EntryKind::Link) => {
                return Err(BeneathError::outside(root, name));
            }
            Err(error) => return Err(error.into()),
        };
    }
    Ok(dir)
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

    // A recorded folder replaced by a link, or reached through one put in its
    // path since, is refused; the operator's own link at the root is not.
    #[test]
    fn a_recorded_folder_is_held_without_a_link_under_its_root() {
        let (top, save, away) = places();
        std::fs::create_dir_all(save.join("tv/job")).unwrap();
        std::fs::write(save.join("tv/job/a.bin"), b"ours").unwrap();
        std::fs::create_dir_all(away.join("job")).unwrap();
        let linked_root = top.path().join("by-link");
        symlink(&save, &linked_root).unwrap();
        let root = Location::local(&linked_root);
        let job = root.join("tv/job");

        let held = recorded_folder(std::slice::from_ref(&root), &job).unwrap();
        assert_eq!(held.open("a.bin").unwrap().read_up_to(16).unwrap(), b"ours");
        // Held, it is the same folder whatever takes its place.
        std::fs::rename(save.join("tv"), save.join("old")).unwrap();
        symlink(&away, save.join("tv")).unwrap();
        assert!(held.open("a.bin").is_ok());
        assert!(refused_outside(
            &recorded_folder(&[root], &job).unwrap_err()
        ));
        // In no root, its own entry is what is judged.
        std::fs::write(away.join("job/secret"), b"theirs").unwrap();
        symlink(away.join("job"), save.join("job")).unwrap();
        assert!(refused_outside(
            &recorded_folder(&[], &Location::local(save.join("job"))).unwrap_err()
        ));
    }

    // Opened under a folder held since before a link took its place: the
    // folder's own links are followed, and the other folder is not read.
    #[test]
    fn a_file_is_opened_under_the_folder_held() {
        let (_top, save, away) = places();
        std::fs::create_dir_all(save.join("sub")).unwrap();
        std::fs::write(save.join("sub/a.bin"), b"ours").unwrap();
        symlink("sub", save.join("inner")).unwrap();
        symlink(&away, save.join("outer")).unwrap();
        std::fs::write(away.join("a.bin"), b"theirs").unwrap();
        let root = Location::local(&save);
        let held = Disk::local().folder_blocking(&root).unwrap();
        let read = |name: &str| {
            open_file_in(&held, &root, Path::new(name), Access::Read)
                .map(|file| file.read_up_to(16).unwrap())
        };
        assert_eq!(read("inner/a.bin").unwrap(), b"ours");
        assert!(refused_outside(&read("outer/a.bin").unwrap_err()));
        std::fs::rename(&save, save.with_extension("old")).unwrap();
        symlink(&away, &save).unwrap();
        assert!(read("a.bin").is_err());
        assert_eq!(read("sub/a.bin").unwrap(), b"ours");
    }

    // A path recorded with no link in it: a link put in any part since is
    // refused.
    #[test]
    fn a_resolved_folder_is_refused_once_a_part_of_it_is_a_link() {
        let (_top, save, away) = places();
        std::fs::create_dir_all(save.join("a/b")).unwrap();
        std::fs::create_dir_all(away.join("b")).unwrap();
        let at = Location::local(save.canonicalize().unwrap().join("a/b"));
        assert!(resolved_folder(&at).is_ok());
        std::fs::rename(save.join("a"), save.join("old")).unwrap();
        symlink(&away, save.join("a")).unwrap();
        assert!(refused_outside(&resolved_folder(&at).unwrap_err()));
    }

    // A file of a held folder is opened by folders and a file alone.
    #[test]
    fn a_file_of_a_held_folder_is_opened_through_no_link() {
        let (_top, save, away) = places();
        std::fs::create_dir_all(save.join("sub")).unwrap();
        std::fs::write(save.join("sub/a.bin"), b"ours").unwrap();
        std::fs::write(away.join("a.bin"), b"theirs").unwrap();
        symlink(&away, save.join("dir")).unwrap();
        symlink(away.join("a.bin"), save.join("leaf")).unwrap();
        let held = Disk::local()
            .folder_blocking(&Location::local(&save))
            .unwrap();
        assert!(held.open_under("sub/a.bin").is_ok());
        assert!(held.open_under("dir/a.bin").is_err());
        assert!(held.open_under("leaf").is_err());
        assert!(held.open_under("sub/../leaf").is_err());
    }

    // An entry is made or removed in the folder its name is in, and nowhere
    // through a link that leads outside: one in the middle of the name, one
    // that is the folder, and a name that climbs. What is outside is as it
    // was, read from the disk.
    #[test]
    fn nothing_is_made_or_removed_through_a_link_that_leads_outside() {
        let (top, save, away) = places();
        std::fs::create_dir(away.join("empty")).unwrap();
        std::fs::write(away.join("held.bin"), b"theirs").unwrap();
        // The root may be a link itself.
        let linked = top.path().join("by-link");
        symlink(&save, &linked).unwrap();
        let root = Location::local(&linked);
        symlink(&away, save.join("link")).unwrap();
        symlink("../away", save.join("relative")).unwrap();
        let source = root.join("ours.bin");
        std::fs::write(&source, b"ours").unwrap();
        for folder in ["link", "relative", "../away"] {
            let at = |name: &str| root.join(folder).join(name);
            let refused = [
                create_new(&root, &at("new.bin")).map(drop),
                create_dir(&root, &at("new")),
                create_dir_all(&root, &at("new/deep")),
                remove_file(&root, &at("held.bin")),
                remove_dir(&root, &at("empty")),
                remove_dir_all(&root, &at("empty")),
                copy_new((&root, &source), (&root, &at("new.bin"))).map(drop),
                copy_new((&root, &at("held.bin")), (&root, &root.join("taken"))).map(drop),
            ];
            for (step, refused) in refused.into_iter().enumerate() {
                let refused = refused.unwrap_err();
                assert!(refused_outside(&refused), "{folder} {step}: {refused}");
            }
        }
        assert_eq!(std::fs::read(away.join("held.bin")).unwrap(), b"theirs");
        assert!(away.join("empty").is_dir());
        assert_eq!(std::fs::read_dir(&away).unwrap().count(), 2);
        assert!(!save.join("taken").exists());
        let stranger = Location::local(away.join("held.bin"));
        assert!(matches!(
            remove_file(&root, &stranger),
            Err(BeneathError::NotUnder { .. })
        ));
    }

    // The entry itself is never followed: a link is what is removed, and is
    // in the way of a file made new.
    #[test]
    fn a_link_in_an_entrys_place_is_the_entry() {
        let (_top, save, away) = places();
        std::fs::write(away.join("held.bin"), b"theirs").unwrap();
        symlink(away.join("held.bin"), save.join("leaf")).unwrap();
        symlink(away.join("none"), save.join("dangling")).unwrap();
        symlink(&away, save.join("folder")).unwrap();
        let root = Location::local(&save);
        for name in ["leaf", "dangling"] {
            let BeneathError::Io(taken) = create_new(&root, &root.join(name)).unwrap_err() else {
                panic!("{name}");
            };
            assert_eq!(taken.kind(), io::ErrorKind::AlreadyExists, "{name}");
        }
        assert!(remove_dir(&root, &root.join("folder")).is_err());
        for name in ["leaf", "dangling", "folder"] {
            remove_file(&root, &root.join(name)).unwrap();
        }
        assert_eq!(std::fs::read_dir(&save).unwrap().count(), 0);
        assert_eq!(std::fs::read(away.join("held.bin")).unwrap(), b"theirs");
        assert_eq!(std::fs::read_dir(&away).unwrap().count(), 1);
    }

    // Plain names, and links that stay inside, relative or absolute.
    #[test]
    fn entries_are_made_copied_and_removed_inside() {
        let (_top, save, _away) = places();
        let root = Location::local(save.join("fresh"));
        create_dir_all(&root, &root).unwrap();
        create_dir_all(&root, &root.join("real/deep")).unwrap();
        symlink("real", root.join("relative")).unwrap();
        symlink(root.join("real"), root.join("absolute")).unwrap();
        for folder in ["real", "relative", "absolute"] {
            let dir = root.join(folder);
            create_dir_all(&root, &dir).unwrap();
            create_dir_all(&root, &dir.join("a/b")).unwrap();
            create_dir(&root, &dir.join("a/b/c")).unwrap();
            let file = dir.join("a/file.bin");
            create_new(&root, &file)
                .unwrap()
                .write_all_at(0, b"ours")
                .unwrap();
            assert!(create_new(&root, &file).is_err(), "{folder}");
            let copy = dir.join("new/copy.bin");
            assert_eq!(copy_new((&root, &file), (&root, &copy)).unwrap(), 4);
            assert_eq!(
                std::fs::read(root.join("real/new/copy.bin")).unwrap(),
                b"ours"
            );
            assert!(
                copy_new((&root, &file), (&root, &copy)).is_err(),
                "{folder}"
            );
            assert_eq!(
                std::fs::read(&copy).unwrap(),
                b"ours",
                "the one there stays"
            );
            assert!(remove_dir(&root, &dir.join("a")).is_err(), "not empty");
            remove_file(&root, &copy).unwrap();
            remove_dir(&root, &dir.join("new")).unwrap();
            remove_dir_all(&root, &dir.join("a")).unwrap();
            let gone = DiskError::from(remove_file(&root, &file).unwrap_err());
            assert_eq!(gone.cause(), Cause::NotFound, "{folder}");
        }
        assert!(root.join("real/deep").is_dir());
        assert_eq!(std::fs::read_dir(root.join("real")).unwrap().count(), 1);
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

    // Folder `at` takes the name `aside`, and a link to `away` its own.
    fn swapped(at: &Path, aside: &Path, away: &Path) {
        std::fs::rename(at, aside).unwrap();
        symlink(away, at).unwrap();
    }

    // Everything under `dir` by its path there, a file with its bytes, no
    // link followed.
    fn tree(dir: &Path) -> Vec<(String, Option<Vec<u8>>)> {
        let mut out = Vec::new();
        let mut left = vec![dir.to_path_buf()];
        while let Some(folder) = left.pop() {
            for entry in std::fs::read_dir(folder).unwrap() {
                let entry = entry.unwrap();
                let at = entry.path();
                let name = at.strip_prefix(dir).unwrap().to_str().unwrap().to_owned();
                let kind = entry.file_type().unwrap();
                if kind.is_dir() {
                    left.push(at);
                    out.push((name, None));
                } else if kind.is_file() {
                    out.push((name, Some(std::fs::read(at).unwrap())));
                }
            }
        }
        out.sort();
        out
    }

    // The folder of either end swapped for a link that leads outside, before
    // the move and while it holds the folder: outside, nothing is made,
    // replaced or removed. A folder held is the one that was opened, by
    // whatever name it goes now.
    #[test]
    fn a_rename_goes_through_no_folder_swapped_for_a_link() {
        type Move = fn(&mut Between, Under<'_>, Under<'_>) -> Result<(), BeneathError>;
        let moves: [(&str, Move); 3] = [
            ("new", Between::rename_new),
            ("over", Between::rename_over),
            ("copy", Between::copy_by_system),
        ];
        for (named, go) in moves {
            for swap in ["from", "to"] {
                for held in [false, true] {
                    let case = format!("{named} {swap} held {held}");
                    let (_top, save, away) = places();
                    for folder in ["from", "to"] {
                        std::fs::create_dir(save.join(folder)).unwrap();
                    }
                    for name in ["a.bin", "first.bin"] {
                        std::fs::write(save.join("from").join(name), b"ours").unwrap();
                        std::fs::write(away.join(name), b"theirs").unwrap();
                    }
                    let outside = tree(&away);
                    let root = Location::local(&save);
                    let (from, to) = (root.join("from"), root.join("to"));
                    let mut between = Between::default();
                    if held {
                        go(
                            &mut between,
                            (&root, &from.join("first.bin")),
                            (&root, &to.join("first.bin")),
                        )
                        .unwrap();
                    }
                    swapped(&save.join(swap), &save.join("aside"), &away);
                    let (a, b) = (from.join("a.bin"), to.join("a.bin"));
                    let went = go(&mut between, (&root, &a), (&root, &b));
                    assert_eq!(tree(&away), outside, "{case}");
                    if held {
                        went.unwrap_or_else(|error| panic!("{case}: {error}"));
                        let to = if swap == "to" { "aside" } else { "to" };
                        assert_eq!(
                            std::fs::read(save.join(to).join("a.bin")).unwrap(),
                            b"ours",
                            "{case}"
                        );
                    } else {
                        let refused = went.unwrap_err();
                        assert!(refused_outside(&refused), "{case}: {refused}");
                        let from = if swap == "from" { "aside" } else { "from" };
                        assert_eq!(
                            std::fs::read(save.join(from).join("a.bin")).unwrap(),
                            b"ours",
                            "{case}"
                        );
                    }
                }
            }
        }
    }

    // The entry at either end is never followed: a link is what moves, and
    // is in the way of a move that replaces nothing.
    #[test]
    fn a_rename_moves_a_link_and_is_refused_by_one() {
        let (_top, save, away) = places();
        std::fs::write(away.join("held.bin"), b"theirs").unwrap();
        std::fs::write(save.join("ours.bin"), b"ours").unwrap();
        symlink(away.join("held.bin"), save.join("link")).unwrap();
        symlink(away.join("none"), save.join("dangling")).unwrap();
        let root = Location::local(&save);
        let mut between = Between::default();
        for taken in ["link", "dangling"] {
            let BeneathError::Io(error) = between
                .rename_new((&root, &root.join("ours.bin")), (&root, &root.join(taken)))
                .unwrap_err()
            else {
                panic!("{taken}");
            };
            assert_eq!(error.kind(), io::ErrorKind::AlreadyExists, "{taken}");
        }
        between
            .rename_new((&root, &root.join("link")), (&root, &root.join("moved")))
            .unwrap();
        assert_eq!(
            std::fs::read_link(save.join("moved")).unwrap(),
            away.join("held.bin")
        );
        between
            .rename_over(
                (&root, &root.join("ours.bin")),
                (&root, &root.join("moved")),
            )
            .unwrap();
        assert_eq!(std::fs::read(save.join("moved")).unwrap(), b"ours");
        assert_eq!(
            tree(&away),
            [("held.bin".to_owned(), Some(b"theirs".to_vec()))]
        );
    }

    // The system's copy is whole, keeps the permissions, and replaces
    // nothing.
    #[test]
    fn a_copy_by_the_system_is_made_new() {
        use std::os::unix::fs::PermissionsExt;

        let (_top, save, _away) = places();
        let body = vec![7u8; 300_000];
        std::fs::write(save.join("a.bin"), &body).unwrap();
        std::fs::set_permissions(save.join("a.bin"), std::fs::Permissions::from_mode(0o640))
            .unwrap();
        let root = Location::local(&save);
        let (a, b) = (root.join("a.bin"), root.join("b.bin"));
        let mut between = Between::default();
        between.copy_by_system((&root, &a), (&root, &b)).unwrap();
        assert_eq!(std::fs::read(save.join("b.bin")).unwrap(), body);
        let mode = std::fs::metadata(save.join("b.bin")).unwrap().permissions();
        assert_eq!(mode.mode() & 0o777, 0o640);
        std::fs::write(save.join("b.bin"), b"there").unwrap();
        let BeneathError::Io(taken) = between
            .copy_by_system((&root, &a), (&root, &b))
            .unwrap_err()
        else {
            panic!("a copy over a file");
        };
        assert_eq!(taken.kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(std::fs::read(save.join("b.bin")).unwrap(), b"there");
    }
}

#[cfg(test)]
mod share_tests {
    use super::*;
    use crate::store::test_shares::TestShare;

    // Entries are made and removed on a share as on a disk, and none through
    // a link.
    #[test]
    fn entries_of_a_share_are_made_and_removed_through_no_link() {
        let share = TestShare::installed(1 << 20);
        let root = share.root().join("ours");
        let theirs = share.root().join("theirs");
        let disk = Disk::local();
        disk.create_dir_all_blocking(&theirs).unwrap();
        disk.write_blocking(&theirs.join("a.bin"), b"theirs")
            .unwrap();
        create_dir_all(&root, &root.join("sub/deep")).unwrap();
        create_new(&root, &root.join("sub/deep/a.bin"))
            .unwrap()
            .write_all_at(0, b"ours")
            .unwrap();
        let copy = root.join("new/copy.bin");
        copy_new((&root, &root.join("sub/deep/a.bin")), (&root, &copy)).unwrap();
        assert!(share.add_link("ours/link", "theirs"));
        let under = |name: &str| root.join("link").join(name);
        assert!(create_new(&root, &under("new.bin")).is_err());
        assert!(create_dir(&root, &under("new")).is_err());
        assert!(create_dir_all(&root, &under("new/deep")).is_err());
        assert!(remove_file(&root, &under("a.bin")).is_err());

        remove_file(&root, &copy).unwrap();
        remove_dir(&root, &root.join("new")).unwrap();
        remove_dir_all(&root, &root.join("sub")).unwrap();
        let left = share.everything();
        assert_eq!(
            left.get("theirs/a.bin"),
            Some(&Some(b"theirs".to_vec())),
            "{left:?}"
        );
        assert!(!left.keys().any(|at| at.starts_with("ours/sub")
            || at.starts_with("ours/new")
            || at.starts_with("theirs/new")));
    }

    // A rename on a share, over what is there or not, through no link.
    #[test]
    fn a_rename_on_a_share_goes_through_no_link() {
        let share = TestShare::installed(1 << 20);
        let root = share.root().join("ours");
        let theirs = share.root().join("theirs");
        let disk = Disk::local();
        for folder in [&root, &theirs] {
            disk.create_dir_all_blocking(folder).unwrap();
            disk.write_blocking(&folder.join("a.bin"), b"first")
                .unwrap();
        }
        disk.write_blocking(&root.join("b.bin"), b"second").unwrap();
        assert!(share.add_link("ours/link", "theirs"));
        let mut between = Between::default();
        let (a, b) = (root.join("a.bin"), root.join("b.bin"));
        let out = root.join("link").join("a.bin");
        for (from, to) in [(&a, &out), (&out, &root.join("c.bin"))] {
            assert!(between.rename_new((&root, from), (&root, to)).is_err());
            assert!(between.rename_over((&root, from), (&root, to)).is_err());
        }
        let BeneathError::Io(taken) = between.rename_new((&root, &a), (&root, &b)).unwrap_err()
        else {
            panic!("a move over a file");
        };
        assert_eq!(taken.kind(), io::ErrorKind::AlreadyExists);
        between
            .rename_new((&root, &a), (&root, &root.join("c.bin")))
            .unwrap();
        between
            .rename_over((&root, &root.join("c.bin")), (&root, &b))
            .unwrap();
        let left = share.everything();
        assert_eq!(left.get("theirs/a.bin"), Some(&Some(b"first".to_vec())));
        assert_eq!(left.get("ours/b.bin"), Some(&Some(b"first".to_vec())));
        assert!(!left.contains_key("ours/a.bin") && !left.contains_key("ours/c.bin"));
    }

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
