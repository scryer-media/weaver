// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent's files renamed under its folder (libtorrent
// `storage_utils::rename_file`, for several files at once): every name is
// checked before any file moves, each file on disk is renamed in place, and
// a failure puts back what the call had renamed.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};

use super::fault::Shared as Held;
use super::files::{NameFault, valid_name};
use super::protected::Protected;
use super::relocate::key_of;
use super::service::Links;
use super::shared::{Doubt, Shared};
use weaver_server_db::persistence::StateError;
use weaver_server_disk::operations::disk::beneath::{self, Between, Holding};
use weaver_server_disk::store::{Disk, Location, Result as DiskResult};

/// Why a rename was refused, as a caller tells it apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RenameCode {
    /// The name is not one a file or folder can have under the torrent's
    /// folder.
    InvalidName,
    /// The torrent has no such file or folder.
    NoSuchPath,
    /// Another of the torrent's files or folders, what unpacking placed, or
    /// something on disk, already has the name.
    NameTaken,
    /// The file is padding, which is never on disk.
    PaddingFile,
    /// A folder on the way to the file or to its new name is a link.
    LinkedPath,
    /// The torrent's files are not in a folder of their own.
    NoRootFolder,
    /// Another torrent has the file at its present name, or may have.
    SharedFile,
    /// The file could not be renamed on disk, or the names not kept.
    RenameFailed,
}

/// Why a rename was refused. Its words name paths only as they are under
/// the torrent's folder.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum RenameCause {
    #[error("{0}")]
    Name(NameFault),
    #[error("Incorrect torrent name")]
    NoName,
    #[error("the name {0:?} is not valid: a folder's name is one part")]
    FolderParts(String),
    /// The filesystem it would be on writes it another way.
    #[error("the name {0:?} is not valid: the disk it is on does not keep it")]
    NotKept(String),
    #[error("the torrent has no file {0}")]
    NoFile(usize),
    /// No file by the index an operator gave.
    #[error("No such file: '{0}'.")]
    NoSuchFile(u32),
    #[error("No such folder: '{0}'.")]
    NoSuchFolder(String),
    #[error("The folder already exists: '{0}'.")]
    FolderExists(String),
    #[error("something is already at {}", shown(.0))]
    OnDisk(PathBuf),
    /// Its names stand and something came to one of them on disk.
    #[error("something is already at that name")]
    OnDiskSince,
    #[error("{} is already taken in the torrent", shown(.0))]
    Taken(PathBuf),
    #[error("another torrent has a file at that name, and is being removed with its files")]
    LeavingWithFiles,
    #[error("the torrent's file {0} is padding and cannot be renamed")]
    Padding(usize),
    #[error("a folder on the way to {} or to {} is a link", shown(.from), shown(.to))]
    Linked { from: PathBuf, to: PathBuf },
    #[error("the torrent's files have no folder of their own")]
    NoRootFolder,
    #[error("another torrent has the file {} too", shown(.0))]
    Shared(PathBuf),
    #[error("another torrent may have the files too, which is not known yet")]
    MaybeShared,
    #[error("{} could not be renamed to {}: {error}", shown(.from), shown(.to))]
    Failed {
        from: PathBuf,
        to: PathBuf,
        error: io::ErrorKind,
    },
    #[error("what the torrent holds could not be read ({0})")]
    HeldUnread(Held<StateError>),
    #[error("the new names could not be recorded (the torrent has no row)")]
    NoRow,
    #[error("the new names could not be recorded ({0})")]
    Unrecorded(Held<StateError>),
    /// A move needed the rename, and stopped with it.
    #[error(
        "the torrent was not moved: its new folder does not keep all of its files' names, \
         and they could not be renamed for it ({0})"
    )]
    ForMove(Box<RenameCause>),
}

impl RenameCause {
    /// What a caller tells the cause apart by.
    pub fn code(&self) -> RenameCode {
        match self {
            Self::Name(_) | Self::NoName | Self::FolderParts(_) | Self::NotKept(_) => {
                RenameCode::InvalidName
            }
            Self::NoFile(_) | Self::NoSuchFile(_) | Self::NoSuchFolder(_) => RenameCode::NoSuchPath,
            Self::FolderExists(_)
            | Self::OnDisk(_)
            | Self::OnDiskSince
            | Self::Taken(_)
            | Self::LeavingWithFiles => RenameCode::NameTaken,
            Self::Padding(_) => RenameCode::PaddingFile,
            Self::Linked { .. } => RenameCode::LinkedPath,
            Self::NoRootFolder => RenameCode::NoRootFolder,
            Self::Shared(_) | Self::MaybeShared => RenameCode::SharedFile,
            Self::Failed { .. } | Self::HeldUnread(_) | Self::NoRow | Self::Unrecorded(_) => {
                RenameCode::RenameFailed
            }
            Self::ForMove(cause) => cause.code(),
        }
    }
}

/// A refused rename: why, and the code of that.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("{cause}")]
pub struct RenameRefusal {
    pub code: RenameCode,
    pub cause: RenameCause,
}

impl From<RenameCause> for RenameRefusal {
    fn from(cause: RenameCause) -> Self {
        Self {
            code: cause.code(),
            cause,
        }
    }
}

/// A rename done on disk, for its caller to keep before the files go by
/// their new names.
pub struct Done<'a> {
    /// Each file's path under the folder from now on; none for padding.
    pub names: &'a [Option<PathBuf>],
}

// What the call did on disk, undone in reverse.
#[derive(Default)]
struct Undo {
    // Each file renamed, from and to.
    renamed: Vec<(Location, Location)>,
    // Each folder made, in the order made.
    made: Vec<Location>,
}

impl Undo {
    // `dir` is the torrent's folder.
    fn undo(self, dir: &Location) {
        let mut back = Between::default();
        for (from, to) in self.renamed.into_iter().rev() {
            if let Err(error) = back.rename_over((dir, &to), (dir, &from)) {
                tracing::warn!(error = %error, "a renamed file could not be given its name back");
            }
        }
        back.let_go();
        let mut holding = Holding::default();
        for folder in self.made.into_iter().rev() {
            let _ = holding.remove_dir(dir, &folder);
        }
    }
}

// Whether anything holds the name `at`, a link there not followed.
fn held(at: &Location) -> bool {
    Disk::local().stat_entry_blocking(at).is_ok()
}

fn canonical(at: &Location) -> DiskResult<Location> {
    Disk::local().canonicalize_blocking(at)
}

// Whether two names are one entry on disk: by the path the filesystem spells
// each as, and on a share, which spells none, by the file each is.
fn one_entry(name: &Location, other: &Location) -> bool {
    match name.share_key() {
        None => canonical(name).ok() == canonical(other).ok(),
        Some(_) => {
            let identity = |at| Disk::local().identity_blocking(at).ok();
            identity(name).is_some_and(|id| id.file != 0 && identity(other) == Some(id))
        }
    }
}

fn shown(path: &Path) -> String {
    path.components()
        .map(|part| part.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

/// Refused when `shared` finds one of `files`, on disk under `dir`, another
/// torrent's too, or cannot tell.
pub fn unshared(
    dir: &Location,
    files: &[Location],
    shared: impl FnOnce(&Location, &[Location]) -> Result<Shared, Doubt>,
) -> Result<(), RenameRefusal> {
    if files.is_empty() {
        return Ok(());
    }
    let cause = match shared(dir, files) {
        Ok(shared) => match shared.files().next() {
            Some((at, _)) => {
                let name = files[at]
                    .strip_prefix(dir)
                    .map_or_default(|name| name.into_owned());
                RenameCause::Shared(name)
            }
            None => return Ok(()),
        },
        Err(doubt) => {
            tracing::warn!(%doubt, "a rename is refused: another torrent may have the files");
            RenameCause::MaybeShared
        }
    };
    Err(cause.into())
}

// Rename each file `changes` names to the name it gives, under `dir`, where
// the files are named `current`, and return the names they have from then:
// see `Files::rename`. Nothing moves unless every name passes and `shared`
// finds none of the files that would, given by their paths, another
// torrent's too; and nothing stays moved unless `record` keeps the new
// names. A file not on disk may take the name of one that is when `shared`
// finds that one another torrent's: nothing moves, and both have it. A
// folder the renames leave empty goes, but for one of `folders`.
pub(crate) fn rename(
    dir: &Location,
    current: &[Option<PathBuf>],
    changes: &[(usize, String)],
    outputs: &[String],
    shared: impl Fn(&Location, &[Location]) -> Result<Shared, Doubt>,
    folders: &Protected,
    record: impl FnOnce(&Done<'_>) -> Result<(), RenameRefusal>,
) -> Result<Vec<Option<PathBuf>>, RenameRefusal> {
    // Every name is checked before anything is done (libtorrent refuses a
    // bad name before it touches the disk).
    let mut wanted = BTreeMap::new();
    for (file, name) in changes {
        let Some(slot) = current.get(*file) else {
            return Err(RenameCause::NoFile(*file).into());
        };
        if slot.is_none() {
            return Err(RenameCause::Padding(*file).into());
        }
        let path = valid_name(name).map_err(RenameCause::Name)?;
        wanted.insert(*file, path);
    }
    let mut next = current.to_vec();
    for (file, path) in &wanted {
        next[*file] = Some(path.clone());
    }
    let moving: Vec<(usize, PathBuf, PathBuf)> = wanted
        .into_iter()
        .filter_map(|(file, to)| {
            let from = current[file].clone()?;
            (from != to).then_some((file, from, to))
        })
        .collect();
    if moving.is_empty() {
        return Ok(next);
    }
    taken_by_name(&next, &moving, outputs)?;

    // Each file's path on disk checked before any moves.
    let mut links = Links::under(dir);
    let mut plan = Vec::with_capacity(moving.len());
    let mut found_paths = Vec::new();
    for (_, from, to) in &moving {
        let source = dir.join(from);
        let target = dir.join(to);
        if links.above(&source) || links.above(&target) {
            return Err(RenameCause::Linked {
                from: from.clone(),
                to: to.clone(),
            }
            .into());
        }
        let present = held(&source);
        // A rename that changes only the case of a name, on a volume that
        // folds case, finds the file itself at its new name.
        let itself = present && key_of(from) == key_of(to) && one_entry(&source, &target);
        if !itself && let Ok(there) = Disk::local().stat_entry_blocking(&target) {
            if present || !there.is_plain_file() {
                return Err(on_disk_already(to));
            }
            found_paths.push(target.clone());
        }
        plan.push((from, to, source, target, present, itself));
    }

    // Only a file another torrent has may be taken for this one's: Weaver
    // takes up none that no torrent lists.
    if !found_paths.is_empty() {
        let theirs = shared(dir, &found_paths).unwrap_or_else(|doubt| {
            tracing::warn!(%doubt, "a rename onto a file on disk is refused: whether another torrent has it is not known");
            Shared::default()
        });
        if let Some(at) = (0..found_paths.len()).find(|at| !theirs.confirmed(*at)) {
            let name = found_paths[at].strip_prefix(dir).unwrap_or_default();
            return Err(on_disk_already(&name));
        }
    }

    // Only a file on disk is another's to lose; one not there only takes
    // its new name.
    let on_disk: Vec<Location> = plan
        .iter()
        .filter(|(.., present, _)| *present)
        .map(|(_, _, source, ..)| source.clone())
        .collect();
    unshared(dir, &on_disk, &shared)?;

    let mut undo = Undo::default();
    let mut between = Between::default();
    for (from, to, source, target, present, itself) in &plan {
        for folder in to.ancestors().skip(1).collect::<Vec<_>>().into_iter().rev() {
            if folder.as_os_str().is_empty() {
                continue;
            }
            let at = dir.join(folder);
            match held(&at) {
                true => {}
                // A file not on disk yet makes no folder: the rest of the
                // way is made when its pieces come.
                false if !present => break,
                false => match beneath::create_dir(dir, &at) {
                    Ok(()) => undo.made.push(at),
                    Err(error) => {
                        between.let_go();
                        undo.undo(dir);
                        return Err(failed(from, to, &error.into()));
                    }
                },
            }
        }
        // A file not on disk yet only takes its new name: it is written
        // there when its pieces come.
        if !present {
            continue;
        }
        // No copy where a rename cannot be made, as libtorrent's
        // `rename_file` copies across devices: a rename under the torrent's
        // folder that fails, for whatever reason, is refused and undone.
        let renamed = if *itself {
            between.rename_over((dir, source), (dir, target))
        } else {
            between.rename_new((dir, source), (dir, target))
        };
        if let Err(error) = renamed {
            between.let_go();
            undo.undo(dir);
            return Err(failed(from, to, &error.into()));
        }
        undo.renamed.push((source.clone(), target.clone()));
    }

    between.let_go();

    let done = Done { names: &next };
    if let Err(refusal) = record(&done) {
        undo.undo(dir);
        return Err(refusal);
    }
    let sources: Vec<&Location> = plan
        .iter()
        .filter(|(.., present, itself)| *present && !*itself)
        .map(|(_, _, source, ..)| source)
        .collect();
    super::relocate::remove_emptied(dir, sources.into_iter(), folders);
    Ok(next)
}

fn on_disk_already(name: &Path) -> RenameRefusal {
    RenameCause::OnDisk(name.to_path_buf()).into()
}

fn failed(from: &Path, to: &Path, error: &io::Error) -> RenameRefusal {
    RenameCause::Failed {
        from: from.to_path_buf(),
        to: to.to_path_buf(),
        error: error.kind(),
    }
    .into()
}

// The folders on the way to the name `key` is the key of, nearest first.
fn above(key: &str) -> impl Iterator<Item = &str> {
    key.rmatch_indices('/').map(|(at, _)| &key[..at])
}

// A new name that is already another file's, a folder of the torrent's, or
// what unpacking placed; or one under a name that is a file. Names are
// compared by the key a volume that folds names gives them (`key_of`): two
// names that differ only in case are one path there, and two files written
// to it would overwrite each other. A file keeps its own name in another
// case, having no other file's key.
fn taken_by_name(
    next: &[Option<PathBuf>],
    moving: &[(usize, PathBuf, PathBuf)],
    outputs: &[String],
) -> Result<(), RenameRefusal> {
    let keys: Vec<Option<String>> = next
        .iter()
        .map(|name| name.as_deref().map(key_of))
        .collect();
    let moved: HashSet<usize> = moving.iter().map(|(file, ..)| *file).collect();
    let mut files: HashMap<&str, usize> = HashMap::new();
    let mut folders: HashSet<&str> = HashSet::new();
    for (file, (name, key)) in next.iter().zip(&keys).enumerate() {
        let (Some(name), Some(key)) = (name, key) else {
            continue;
        };
        if let Some(other) = files.insert(key, file)
            && (moved.contains(&file) || moved.contains(&other))
        {
            return Err(taken(name));
        }
        folders.extend(above(key));
    }
    // What unpacking placed, and every path on the way to one, each set
    // built once: a new name is taken when it is at or under an output, or
    // an output is at or under it.
    let made: HashSet<String> = outputs
        .iter()
        .map(|output| key_of(Path::new(output)))
        .collect();
    let above_made: HashSet<&str> = made.iter().flat_map(|output| above(output)).collect();
    for (file, _, to) in moving {
        let Some(key) = keys[*file].as_deref() else {
            continue;
        };
        if folders.contains(key) || above(key).any(|folder| files.contains_key(folder)) {
            return Err(taken(to));
        }
        if above_made.contains(key) || made.contains(key) || above(key).any(|at| made.contains(at))
        {
            return Err(taken(to));
        }
    }
    Ok(())
}

fn taken(name: &Path) -> RenameRefusal {
    RenameCause::Taken(name.to_path_buf()).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    // Whether file 0, now `a/one.bin` beside `a/two.bin`, may take `to`
    // with `outputs` unpacked.
    fn free(to: &str, outputs: &[&str]) -> bool {
        let next = [Some(PathBuf::from(to)), Some(PathBuf::from("a/two.bin"))];
        let moving = [(0, PathBuf::from("a/one.bin"), PathBuf::from(to))];
        let outputs: Vec<String> = outputs.iter().map(|&output| output.to_owned()).collect();
        taken_by_name(&next, &moving, &outputs).is_ok()
    }

    // A name the disk would not keep is no valid name, and a move that
    // stopped for want of a rename answers with that rename's code.
    #[test]
    fn a_name_the_disk_does_not_keep_reads_as_released() {
        let not_kept = RenameCause::NotKept("a/b.".to_owned());
        assert_eq!(not_kept.code(), RenameCode::InvalidName);
        assert_eq!(
            not_kept.to_string(),
            r#"the name "a/b." is not valid: the disk it is on does not keep it"#
        );
        let moved = RenameCause::ForMove(Box::new(RenameCause::OnDiskSince));
        assert_eq!(moved.code(), RenameCode::NameTaken);
        assert_eq!(
            moved.to_string(),
            "the torrent was not moved: its new folder does not keep all of its files' names, and \
             they could not be renamed for it (something is already at that name)"
        );
    }

    // Files are renamed under one new folder, which the first makes; one
    // not on disk yet takes its new name, and makes no folder.
    #[test]
    fn files_are_renamed_under_a_folder_the_first_of_them_makes() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["a.bin", "b.bin"] {
            std::fs::write(dir.path().join(name), b"x").unwrap();
        }
        let current = ["a.bin", "b.bin", "c.bin"].map(|name| Some(PathBuf::from(name)));
        let changes = [(0, "new/a.bin"), (1, "new/b.bin"), (2, "later/c.bin")]
            .map(|(file, name)| (file, name.to_owned()));
        let names = rename(
            &Location::local(dir.path()),
            &current,
            &changes,
            &[],
            |_, _| Ok(Shared::default()),
            &Protected::default(),
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(names[2], Some(PathBuf::from("later/c.bin")));
        assert!(dir.path().join("new/b.bin").is_file());
        assert!(!dir.path().join("later").exists());
    }

    // The folder of a file swapped for a link that leads outside after its
    // names were checked: the rename is refused and undone, and what is
    // outside keeps its names.
    #[cfg(unix)]
    #[test]
    fn no_file_is_renamed_through_a_folder_swapped_for_a_link() {
        for swap in ["from", "to"] {
            let top = tempfile::tempdir().unwrap();
            let (dir, away) = (top.path().join("dir"), top.path().join("away"));
            for folder in [&away, &dir.join("from"), &dir.join("to")] {
                std::fs::create_dir_all(folder).unwrap();
            }
            std::fs::write(dir.join("first.bin"), b"ours").unwrap();
            std::fs::write(dir.join("from/a.bin"), b"ours").unwrap();
            std::fs::write(away.join("a.bin"), b"theirs").unwrap();
            let current = ["first.bin", "from/a.bin"].map(|name| Some(PathBuf::from(name)));
            let changes =
                [(0, "moved.bin"), (1, "to/b.bin")].map(|(file, name)| (file, name.to_owned()));
            let refused = rename(
                &Location::local(&dir),
                &current,
                &changes,
                &[],
                |_, _| {
                    std::fs::rename(dir.join(swap), dir.join("aside")).unwrap();
                    std::os::unix::fs::symlink(&away, dir.join(swap)).unwrap();
                    Ok(Shared::default())
                },
                &Protected::default(),
                |_| panic!("the names of a refused rename are kept"),
            )
            .unwrap_err();
            assert_eq!(refused.code, RenameCode::RenameFailed, "{swap}");
            assert_eq!(std::fs::read(away.join("a.bin")).unwrap(), b"theirs");
            assert_eq!(std::fs::read_dir(&away).unwrap().count(), 1, "{swap}");
            assert_eq!(std::fs::read(dir.join("first.bin")).unwrap(), b"ours");
            let from = if swap == "from" { "aside" } else { "from" };
            assert_eq!(
                std::fs::read(dir.join(from).join("a.bin")).unwrap(),
                b"ours",
                "{swap}"
            );
        }
    }

    // A new name is taken by what unpacking placed: at an output, under
    // one, or above one. Names are compared a part at a time, so one that
    // only starts with an output's letters is free.
    #[test]
    fn a_new_name_is_checked_against_what_unpacking_placed() {
        let outputs = ["out/movie.mkv", "out/extras/notes.txt", "single.bin"];
        for taken in [
            "out/movie.mkv",
            "single.bin",
            "out",
            "out/extras",
            "out/movie.mkv/inside.bin",
            "single.bin/inside.bin",
        ] {
            assert!(!free(taken, &outputs), "{taken}");
        }
        for open in [
            "out/movie.mkv2",
            "out/other.mkv",
            "out/extras/other.txt",
            "outer/movie.mkv",
            "single.bin2",
            "ou",
            "a/three.bin",
        ] {
            assert!(free(open, &outputs), "{open}");
        }
        assert!(free("out/movie.mkv", &[]));
        // The torrent's own names are checked as before.
        assert!(!free("a/two.bin", &outputs));
        assert!(!free("a", &outputs));
        assert!(!free("a/two.bin/inside.bin", &outputs));
    }

    // A name that differs only in case from another file's, from a folder
    // of the torrent's or from what unpacking placed is one path on a volume
    // that folds names, and is taken.
    #[test]
    fn a_new_name_in_another_case_is_taken() {
        let outputs = ["out/movie.mkv"];
        for taken in [
            "a/TWO.bin",
            "A/Two.bin",
            "A",
            "a/TWO.bin/inside.bin",
            "OUT/Movie.mkv",
            "Out",
            "out/MOVIE.mkv/inside.bin",
        ] {
            assert!(!free(taken, &outputs), "{taken}");
        }
        // A file's own name in another case, or under its own folder in
        // another case, is no other file's.
        for open in ["a/ONE.bin", "A/one.bin", "A/three.bin"] {
            assert!(free(open, &outputs), "{open}");
        }
    }

    // Two files not on disk yet cannot be given names a folding volume
    // would write to one path: nothing on disk refuses it, so the names do.
    #[test]
    fn a_file_not_on_disk_yet_cannot_take_another_files_name_in_another_case() {
        let dir = tempfile::tempdir().unwrap();
        let current = [
            Some(PathBuf::from("one.bin")),
            Some(PathBuf::from("two.bin")),
        ];
        let refused = rename(
            &Location::local(dir.path()),
            &current,
            &[(1, "ONE.bin".to_owned())],
            &[],
            |_, _| Ok(Shared::default()),
            &Protected::default(),
            |_| panic!("a refused rename is not recorded"),
        )
        .unwrap_err();
        assert_eq!(refused.code, RenameCode::NameTaken);
    }

    // The check does not rescan the outputs for each file: a folder of
    // many files renamed beside many outputs is checked at once.
    #[test]
    fn many_files_are_checked_against_many_outputs() {
        let count = 20_000;
        let next: Vec<Option<PathBuf>> = (0..count)
            .map(|n| Some(PathBuf::from(format!("new/{n}.bin"))))
            .collect();
        let moving: Vec<(usize, PathBuf, PathBuf)> = (0..count)
            .map(|n| {
                (
                    n,
                    PathBuf::from(format!("old/{n}.bin")),
                    PathBuf::from(format!("new/{n}.bin")),
                )
            })
            .collect();
        let mut outputs: Vec<String> = (0..count).map(|n| format!("out/{n}.mkv")).collect();
        assert!(taken_by_name(&next, &moving, &outputs).is_ok());
        outputs.push(format!("new/{}.bin/deep.mkv", count - 1));
        assert!(taken_by_name(&next, &moving, &outputs).is_err());
    }
}
