// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn dir() -> Dir {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "weaver-posting-walk-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&path).unwrap();
    Dir(path)
}

fn write(root: &Path, name: &str, len: usize) {
    let path = root.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, vec![7u8; len]).unwrap();
}

fn names(walked: &Walked) -> Vec<&str> {
    walked.files.iter().map(|file| file.name.as_str()).collect()
}

// A folder's files are named from the job's folder in path order; empty
// files and folders are listed apart.
#[test]
fn a_folder_walks_to_its_files_in_path_order() {
    let root = dir();
    write(&root.0, "show/b.bin", 3);
    write(&root.0, "show/a dir/z ü.bin", 1);
    write(&root.0, "show/a dir/empty.bin", 0);
    std::fs::create_dir_all(root.0.join("show/nothing/inside")).unwrap();

    let walked = walk_inputs(&root.0, &[PathBuf::from("show")]).unwrap();
    assert_eq!(names(&walked), ["show/a dir/z ü.bin", "show/b.bin"]);
    assert_eq!(walked.files[0].size, 1);
    assert_eq!(walked.files[0].path, root.0.join("show/a dir/z ü.bin"));
    assert_eq!(walked.empty_files, ["show/a dir/empty.bin"]);
    assert_eq!(walked.empty_dirs, ["show/nothing/inside"]);
}

// A job of one file carries the bare name, wherever the file sits.
#[test]
fn one_file_carries_its_bare_name() {
    let root = dir();
    write(&root.0, "deep/inside/movie.mkv", 5);
    let walked = walk_inputs(&root.0, &[root.0.join("deep/inside/movie.mkv")]).unwrap();
    assert_eq!(names(&walked), ["movie.mkv"]);
}

#[test]
fn two_inputs_naming_one_file_are_refused() {
    let root = dir();
    write(&root.0, "a/x.bin", 2);
    let error = walk_inputs(&root.0, &[PathBuf::from("a"), PathBuf::from("a/x.bin")]).unwrap_err();
    assert!(matches!(error, WalkError::Duplicate { name } if name == "a/x.bin"));
}

#[test]
fn an_input_outside_the_folder_is_refused() {
    let root = dir();
    let other = dir();
    write(&other.0, "x.bin", 2);
    let error = walk_inputs(&root.0, &[other.0.join("x.bin")]).unwrap_err();
    assert!(matches!(error, WalkError::OutsideBase { .. }));
    let error = walk_inputs(&root.0, &[PathBuf::from("../x.bin")]).unwrap_err();
    assert!(matches!(error, WalkError::OutsideBase { .. }));
}

#[test]
fn a_control_character_in_a_name_is_refused() {
    let root = dir();
    write(&root.0, "bad\u{1}name.bin", 2);
    let error = walk_inputs(&root.0, &[PathBuf::from("bad\u{1}name.bin")]).unwrap_err();
    assert!(matches!(error, WalkError::ForbiddenCharacter { .. }));
}

#[cfg(unix)]
#[test]
fn a_symbolic_link_is_refused() {
    let root = dir();
    write(&root.0, "real.bin", 2);
    std::os::unix::fs::symlink(root.0.join("real.bin"), root.0.join("link.bin")).unwrap();
    let error = walk_inputs(&root.0, std::slice::from_ref(&root.0)).unwrap_err();
    assert!(matches!(error, WalkError::Symlink { .. }));
}

// An input reached through a linked folder is refused, though the input
// itself is a plain file.
#[cfg(unix)]
#[test]
fn an_input_under_a_linked_folder_is_refused() {
    let root = dir();
    let other = dir();
    write(&other.0, "inner/movie.mkv", 5);
    std::os::unix::fs::symlink(&other.0, root.0.join("linked")).unwrap();
    let error = walk_inputs(&root.0, &[PathBuf::from("linked/inner/movie.mkv")]).unwrap_err();
    assert!(
        matches!(&error, WalkError::Symlink { path } if *path == root.0.join("linked")),
        "{error:?}"
    );
}

// A walked file is read only while its open handle is a regular file of
// the walked size.
#[test]
fn a_walked_file_opens_only_as_a_regular_file_of_its_size() {
    let root = dir();
    write(&root.0, "a.bin", 4);
    std::fs::create_dir_all(root.0.join("folder")).unwrap();
    assert!(open_walked(&root.0.join("a.bin"), 4).is_ok());
    assert!(matches!(
        open_walked(&root.0.join("a.bin"), 5),
        Err(OpenWalkedError::SizeChanged { found: 4 })
    ));
    assert!(matches!(
        open_walked(&root.0.join("folder"), 0),
        Err(OpenWalkedError::Io(error)) if error.kind() == std::io::ErrorKind::InvalidData
    ));
}

// A lone file beside an empty folder keeps its path, so the folder's name
// still sits beside it.
#[test]
fn one_file_beside_an_empty_folder_keeps_its_path() {
    let root = dir();
    write(&root.0, "show/movie.mkv", 5);
    std::fs::create_dir_all(root.0.join("show/extras")).unwrap();
    let walked = walk_inputs(&root.0, &[PathBuf::from("show")]).unwrap();
    assert_eq!(names(&walked), ["show/movie.mkv"]);
    assert_eq!(walked.empty_dirs, ["show/extras"]);
}

#[test]
fn modified_times_before_the_epoch_keep_their_order() {
    let before = UNIX_EPOCH - std::time::Duration::from_millis(1500);
    assert_eq!(
        FileTime::of(before),
        FileTime {
            secs: -2,
            nanos: 500_000_000
        }
    );
    let after = UNIX_EPOCH + std::time::Duration::new(3, 9);
    assert_eq!(FileTime::of(after), FileTime { secs: 3, nanos: 9 });
}

// A seeded list of `files` files, `empty` empty files and `dirs` empty
// folders, each name 255 bytes.
pub(crate) fn seeded(files: usize, empty: usize, dirs: usize) -> Walked {
    let name = |kind: char, index: usize| {
        let mut name = format!("{kind}{index:08}");
        name.push_str(&"n".repeat(255 - name.len()));
        name
    };
    Walked {
        files: (0..files)
            .map(|index| WalkedFile {
                path: PathBuf::from("/base").join(name('f', index)),
                name: name('f', index),
                size: 1,
                modified: FileTime { secs: 0, nanos: 0 },
            })
            .collect(),
        empty_files: (0..empty).map(|index| name('e', index)).collect(),
        empty_dirs: (0..dirs).map(|index| name('d', index)).collect(),
    }
}

// Files, empty files and empty folders count together toward the bound.
#[test]
fn a_job_at_the_bound_walks_and_one_past_it_is_refused() {
    assert!(check_job_size(&seeded(MAX_JOB_FILES, 0, 0)).is_ok());
    assert!(check_job_size(&seeded(MAX_JOB_FILES - 2, 1, 1)).is_ok());
    for walked in [
        seeded(MAX_JOB_FILES + 1, 0, 0),
        seeded(MAX_JOB_FILES, 1, 0),
        seeded(MAX_JOB_FILES, 0, 1),
    ] {
        assert!(matches!(
            check_job_size(&walked),
            Err(WalkError::TooManyFiles)
        ));
    }
}

#[test]
fn only_a_name_the_walk_makes_passes() {
    for good in ["a", "a/b", "set/ünï.bin", "a b/c.d", "..a", "a.."] {
        assert_eq!(check_name(good), Ok(()), "{good}");
    }
    assert_eq!(check_name(""), Err(NameError::Empty));
    for bad in [
        "/a", "a/", "a//b", ".", "..", "a/./b", "a/../b", "../a", "a/..",
    ] {
        assert_eq!(check_name(bad), Err(NameError::Part), "{bad}");
    }
    for bad in ["a\u{0}b", "a\nb", "a/\u{ffff}"] {
        assert_eq!(check_name(bad), Err(NameError::Forbidden), "{bad:?}");
    }
}
