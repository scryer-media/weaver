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
