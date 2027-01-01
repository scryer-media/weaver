// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::store::recording::{self, Op, Script};

// A file or folder already gone is no failure, and a folder something is
// still in stays.
#[test]
fn a_removal_leaves_what_is_held_and_forgives_what_is_gone() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    let root = Location::local(dir.path());
    let folder = root.join("shelf");
    let file = folder.join("a.bin");
    std::fs::create_dir(folder.local_path().unwrap()).unwrap();
    std::fs::write(file.local_path().unwrap(), b"lantern").unwrap();

    let remove_folder = || Verb::RemoveFolder { at: folder.clone() };
    let remove_file = || Verb::RemoveFile { at: file.clone() };
    remove_folder().make(&disk).unwrap();
    assert!(file.local_path().unwrap().is_file());
    remove_file().make(&disk).unwrap();
    remove_file().make(&disk).unwrap();
    remove_folder().make(&disk).unwrap();
    remove_folder().make(&disk).unwrap();
    assert!(!folder.local_path().unwrap().exists());
    let (shelf, bin) = (|| "shelf".to_owned(), || "a.bin".to_owned());
    assert_eq!(
        record.ops(),
        [
            Op::RemoveFolder(shelf()),
            Op::Remove(bin()),
            Op::Remove(bin()),
            Op::RemoveFolder(shelf()),
            Op::RemoveFolder(shelf()),
        ]
    );
}

// A moved file never lands on one already at its new name.
#[test]
fn a_move_never_lands_on_a_file_that_is_there() {
    let dir = tempfile::tempdir().unwrap();
    let from = dir.path().join("a.bin");
    let to = dir.path().join("shelf").join("b.bin");
    std::fs::write(&from, b"lantern").unwrap();
    let moved = || Verb::MoveFile {
        from: Location::local(&from),
        to: Location::local(&to),
        named: "shelf/b.bin".to_owned(),
    };
    moved().make(Disk::local()).unwrap();
    assert_eq!(std::fs::read(&to).unwrap(), b"lantern");
    assert!(!from.exists());

    std::fs::write(&from, b"another").unwrap();
    let error = moved().make(Disk::local()).unwrap_err();
    assert_eq!(error.cause(), Cause::Exists);
    assert_eq!(std::fs::read(&to).unwrap(), b"lantern");
    assert_eq!(std::fs::read(&from).unwrap(), b"another");
}

// A grown file is never cut, and its caller hears the result.
#[test]
fn a_file_grows_and_is_never_cut() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a.bin");
    for (length, after) in [(7, 7), (3, 7), (9, 9)] {
        let (tell, told) = answer();
        let grow = Verb::Grow {
            at: Location::local(&path),
            within: Arc::new(Location::local(dir.path()).into()),
            length,
            answer: tell,
        };
        grow.make(Disk::local()).unwrap();
        told.wait().unwrap().unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), after);
    }
}

// An operation dropped before it was made says so to its caller.
#[test]
fn a_dropped_operation_answers_nothing() {
    let (tell, told) = answer::<()>();
    drop(tell);
    assert!(told.wait().is_none());
}
