// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent's files renamed under its folder (libtorrent
// `storage_utils::rename_file`, for several files at once): every name is
// checked before any file moves, each file on disk is renamed in place, and
// a failure puts back what the call had renamed.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::path::{Path, PathBuf};

use super::files::valid_name;
use super::relocate::key_of;
use super::service::Links;
use super::shared::{Doubt, Shared};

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

/// A refused rename, with a message that names paths only as they are
/// under the torrent's folder.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct RenameRefusal {
    pub code: RenameCode,
    pub message: String,
}

impl RenameRefusal {
    pub fn new(code: RenameCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// A rename done on disk, for its caller to keep before the files go by
/// their new names.
pub struct Done<'a> {
    /// Each file's path under the folder from now on; none for padding.
    pub names: &'a [Option<PathBuf>],
    /// The folders, under the folder, that were already on the way to a
    /// new name and hold none of the torrent's files or what unpacking
    /// placed: someone else's, kept on removal as what was there before.
    pub found_dirs: &'a [PathBuf],
    /// The torrent's files, by index, that were not on disk and now go by
    /// the name of one that is: another torrent's, which both have from
    /// here, kept as what was there before.
    pub found_files: &'a [usize],
}

// What the call did on disk, undone in reverse.
#[derive(Default)]
struct Undo {
    // Each file renamed, from and to.
    renamed: Vec<(PathBuf, PathBuf)>,
    // Each folder made, in the order made.
    made: Vec<PathBuf>,
}

impl Undo {
    fn undo(self) {
        for (from, to) in self.renamed.into_iter().rev() {
            if let Err(error) = std::fs::rename(&to, &from) {
                tracing::warn!(error = %error, "a renamed file could not be given its name back");
            }
        }
        for folder in self.made.into_iter().rev() {
            let _ = std::fs::remove_dir(folder);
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
    dir: &Path,
    files: &[PathBuf],
    shared: impl FnOnce(&Path, &[PathBuf]) -> Result<Shared, Doubt>,
) -> Result<(), RenameRefusal> {
    if files.is_empty() {
        return Ok(());
    }
    let message = match shared(dir, files) {
        Ok(shared) => match shared.files().next() {
            Some((at, _)) => {
                let name = files[at].strip_prefix(dir).unwrap_or(&files[at]);
                format!("another torrent has the file {} too", shown(name))
            }
            None => return Ok(()),
        },
        Err(doubt) => {
            tracing::warn!(%doubt, "a rename is refused: another torrent may have the files");
            "another torrent may have the files too, which is not known yet".to_owned()
        }
    };
    Err(RenameRefusal::new(RenameCode::SharedFile, message))
}

// Rename each file `changes` names to the name it gives, under `dir`, where
// the files are named `current`, and return the names they have from then:
// see `Files::rename`. Nothing moves unless every name passes and `shared`
// finds none of the files that would, given by their paths, another
// torrent's too; and nothing stays moved unless `record` keeps the new
// names. A file not on disk may take the name of one that is when `shared`
// finds that one another torrent's: nothing moves, and both have it.
pub(crate) fn rename(
    dir: &Path,
    current: &[Option<PathBuf>],
    changes: &[(usize, String)],
    outputs: &[String],
    kept_dirs: &HashSet<PathBuf>,
    shared: impl Fn(&Path, &[PathBuf]) -> Result<Shared, Doubt>,
    record: impl FnOnce(&Done<'_>) -> Result<(), RenameRefusal>,
) -> Result<Vec<Option<PathBuf>>, RenameRefusal> {
    // Every name is checked before anything is done (libtorrent refuses a
    // bad name before it touches the disk).
    let mut wanted = BTreeMap::new();
    for (file, name) in changes {
        let Some(slot) = current.get(*file) else {
            return Err(RenameRefusal::new(
                RenameCode::NoSuchPath,
                format!("the torrent has no file {file}"),
            ));
        };
        if slot.is_none() {
            return Err(RenameRefusal::new(
                RenameCode::PaddingFile,
                format!("the torrent's file {file} is padding and cannot be renamed"),
            ));
        }
        let path = valid_name(name)
            .map_err(|error| RenameRefusal::new(RenameCode::InvalidName, error.to_string()))?;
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
    let mut found_files = Vec::new();
    let mut found_paths = Vec::new();
    for (file, from, to) in &moving {
        let source = dir.join(from);
        let target = dir.join(to);
        if links.above(&source) || links.above(&target) {
            return Err(RenameRefusal::new(
                RenameCode::LinkedPath,
                format!(
                    "a folder on the way to {} or to {} is a link",
                    shown(from),
                    shown(to)
                ),
            ));
        }
        let present = std::fs::symlink_metadata(&source).is_ok();
        // A rename that changes only the case of a name, on a volume that
        // folds case, finds the file itself at its new name.
        let itself = present
            && key_of(from) == key_of(to)
            && std::fs::canonicalize(&source).ok() == std::fs::canonicalize(&target).ok();
        if !itself && let Ok(there) = std::fs::symlink_metadata(&target) {
            if present || !there.is_file() {
                return Err(on_disk_already(to));
            }
            found_files.push(*file);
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
            let path = &found_paths[at];
            return Err(on_disk_already(path.strip_prefix(dir).unwrap_or(path)));
        }
    }

    // Only a file on disk is another's to lose; one not there only takes
    // its new name.
    let on_disk: Vec<PathBuf> = plan
        .iter()
        .filter(|(.., present, _)| *present)
        .map(|(_, _, source, ..)| source.clone())
        .collect();
    unshared(dir, &on_disk, &shared)?;

    // The folders a file of the torrent or an unpacked one lives in now:
    // Weaver's, or kept already.
    let used: HashSet<&Path> = current
        .iter()
        .flatten()
        .map(PathBuf::as_path)
        .chain(outputs.iter().map(Path::new))
        .flat_map(Path::ancestors)
        .collect();

    let mut undo = Undo::default();
    // The folders found on the way, in the order they were met, and the
    // same as a set; and the ones this call made, which are Weaver's.
    let mut found = Vec::new();
    let mut seen: HashSet<&Path> = HashSet::new();
    let mut made: HashSet<&Path> = HashSet::new();
    for (from, to, source, target, present, itself) in &plan {
        for folder in to.ancestors().skip(1).collect::<Vec<_>>().into_iter().rev() {
            if folder.as_os_str().is_empty() {
                continue;
            }
            let at = dir.join(folder);
            match std::fs::symlink_metadata(&at) {
                Ok(_) => {
                    if !used.contains(folder) && !made.contains(folder) && seen.insert(folder) {
                        found.push(folder.to_path_buf());
                    }
                }
                // A file not on disk yet makes no folder: the rest of the
                // way is made, as Weaver's, when its pieces come.
                Err(_) if !present => break,
                Err(_) => match std::fs::create_dir(&at) {
                    Ok(()) => {
                        undo.made.push(at);
                        made.insert(folder);
                    }
                    Err(error) => {
                        undo.undo();
                        return Err(failed(from, to, &error));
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
            std::fs::rename(source, target)
        } else {
            weaver_server_disk::runtime::fs::rename_path_exclusive_in_place(source, target)
        };
        if let Err(error) = renamed {
            undo.undo();
            return Err(failed(from, to, &error));
        }
        undo.renamed.push((source.clone(), target.clone()));
    }

    let done = Done {
        names: &next,
        found_dirs: &found,
        found_files: &found_files,
    };
    if let Err(refusal) = record(&done) {
        undo.undo();
        return Err(refusal);
    }
    let sources: Vec<&Path> = plan
        .iter()
        .filter(|(.., present, itself)| *present && !*itself)
        .map(|(_, _, source, ..)| source.as_path())
        .collect();
    let mut kept: HashSet<PathBuf> = kept_dirs.clone();
    kept.extend(found.iter().map(|folder| dir.join(folder)));
    super::relocate::remove_emptied_but(dir, sources.into_iter(), &kept);
    Ok(next)
}

fn on_disk_already(name: &Path) -> RenameRefusal {
    RenameRefusal::new(
        RenameCode::NameTaken,
        format!("something is already at {}", shown(name)),
    )
}

fn failed(from: &Path, to: &Path, error: &io::Error) -> RenameRefusal {
    RenameRefusal::new(
        RenameCode::RenameFailed,
        format!(
            "{} could not be renamed to {}: {}",
            shown(from),
            shown(to),
            error.kind()
        ),
    )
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
    RenameRefusal::new(
        RenameCode::NameTaken,
        format!("{} is already taken in the torrent", shown(name)),
    )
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

    // A new name is taken by what unpacking placed: at an output, under
    // one, or above one. Names are compared a part at a time, so one that
    // only starts with an output's letters is free.
    // The folders `rename` reports as found, renaming under a new folder
    // `dir` whose files are named `current` and are on disk when `present`
    // names them, with `there` made beforehand.
    fn found_by(
        current: &[&str],
        present: &[&str],
        there: &[&str],
        changes: &[(usize, &str)],
    ) -> (tempfile::TempDir, Vec<PathBuf>) {
        let dir = tempfile::tempdir().unwrap();
        for folder in there {
            std::fs::create_dir_all(dir.path().join(folder)).unwrap();
        }
        for file in present {
            std::fs::write(dir.path().join(file), b"x").unwrap();
        }
        let current: Vec<Option<PathBuf>> = current
            .iter()
            .map(|name| Some(PathBuf::from(name)))
            .collect();
        let changes: Vec<(usize, String)> = changes
            .iter()
            .map(|(file, name)| (*file, (*name).to_owned()))
            .collect();
        let mut found = Vec::new();
        rename(
            dir.path(),
            &current,
            &changes,
            &[],
            &HashSet::new(),
            |_, _| Ok(Shared::default()),
            |done| {
                found = done.found_dirs.to_vec();
                Ok(())
            },
        )
        .unwrap();
        (dir, found)
    }

    // A file not on disk yet, renamed under a folder that was already
    // there, has that folder kept as someone else's, and makes no folder.
    #[test]
    fn a_file_not_on_disk_yet_finds_the_folders_already_there() {
        let (dir, found) = found_by(&["a.bin"], &[], &["theirs"], &[(0, "theirs/new/a.bin")]);
        assert_eq!(found, [PathBuf::from("theirs")]);
        assert!(!dir.path().join("theirs/new").exists());
    }

    // A folder the rename made for one file is Weaver's when the next file
    // goes under it, whether that file is on disk or not.
    #[test]
    fn a_folder_the_rename_made_is_not_found() {
        let (dir, found) = found_by(
            &["a.bin", "b.bin", "c.bin"],
            &["a.bin", "b.bin"],
            &["theirs"],
            &[(0, "new/a.bin"), (1, "new/b.bin"), (2, "new/c.bin")],
        );
        assert_eq!(found, Vec::<PathBuf>::new());
        assert!(dir.path().join("new/b.bin").is_file());
    }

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
            dir.path(),
            &current,
            &[(1, "ONE.bin".to_owned())],
            &[],
            &HashSet::new(),
            |_, _| Ok(Shared::default()),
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
