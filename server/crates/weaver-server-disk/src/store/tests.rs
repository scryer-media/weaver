// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::recording::{self, Op, Script};
use super::*;

#[test]
fn a_place_is_named_by_its_parts() {
    let folder = Location::local("save");
    let file = folder.join("a.bin");
    assert_eq!(file.file_name(), Some("a.bin".as_ref()));
    assert_eq!(file.parent(), Some(folder));
    assert_eq!(
        file.to_string(),
        Path::new("save").join("a.bin").display().to_string()
    );
    assert_eq!(
        file.local_path(),
        Some(Path::new("save").join("a.bin").as_path())
    );
}

// A write the disk has no room for says so by its cause, and the error that
// callers of `io::Error` receive reads as out of space too.
#[test]
fn a_write_without_room_is_told_as_no_space() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script {
        room: Some(4),
        ..Script::default()
    });
    let at = Location::local(dir.path()).join("a.bin");
    let file = disk.open_blocking(&at, OpenMode::CreateNew).unwrap();
    file.write_all_at(0, b"full").unwrap();
    let error = file.write_all_at(4, b"more").unwrap_err();
    assert_eq!(error.cause(), Cause::NoSpace);
    assert!(error.is_out_of_space());
    assert!(!error.is_quota_exceeded());
    assert!(crate::operations::is_out_of_space(&error.into()));
    assert_eq!(file.len().unwrap(), 4);
    assert_eq!(
        record.ops(),
        [
            Op::Open("a.bin".to_owned(), OpenMode::CreateNew),
            Op::Write { offset: 0, len: 4 },
            Op::Write { offset: 4, len: 4 },
        ]
    );
}

// A read that reaches past the end gives what is there, one past the end
// gives nothing, and one that must be whole fails.
#[test]
fn a_read_past_the_end_gives_what_is_there() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.bin"), b"lantern").unwrap();
    let (disk, _) = recording::disk(Script::default());
    let at = Location::local(dir.path()).join("a.bin");
    let file = disk.open_blocking(&at, OpenMode::Read).unwrap();
    let mut out = [0u8; 8];
    assert_eq!(file.read_at(3, &mut out).unwrap(), 4);
    assert_eq!(&out[..4], b"tern");
    assert_eq!(file.read_at(7, &mut out).unwrap(), 0);
    assert_eq!(file.read_at(100, &mut out).unwrap(), 0);
    file.read_exact_at(3, &mut out[..4]).unwrap();
    let error = file.read_exact_at(3, &mut out).unwrap_err();
    assert_eq!(error.cause(), Cause::Other(io::ErrorKind::UnexpectedEof));
}

#[test]
fn a_file_made_new_never_takes_one_that_is_there() {
    let dir = tempfile::tempdir().unwrap();
    let at = Location::local(dir.path()).join("a.bin");
    std::fs::write(dir.path().join("a.bin"), b"theirs").unwrap();
    for mode in [OpenMode::CreateNew, OpenMode::CreateNewPrivate] {
        let refused = Disk::local().open_blocking(&at, mode).map(|_| ());
        assert_eq!(refused.unwrap_err().cause(), Cause::Exists, "{mode:?}");
    }
    let kept = Disk::local()
        .open_blocking(&at, OpenMode::ReadWrite)
        .unwrap();
    assert_eq!(kept.len().unwrap(), 6);
}

// The awaited form does its work on another thread than the one that waits.
#[tokio::test]
async fn an_awaited_call_leaves_the_runtime() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    let here = std::thread::current().id();
    let there = disk.run(|_| Ok(std::thread::current().id())).await.unwrap();
    assert_ne!(here, there);
    let folder = Location::local(dir.path()).join("made");
    disk.create_dir_all(folder.clone()).await.unwrap();
    assert!(disk.exists(folder).await.unwrap());
    assert_eq!(record.ops(), [Op::CreateFolders("made".to_owned())]);
    let missing = Location::local(dir.path()).join("missing");
    let error = disk.remove_file(missing).await.unwrap_err();
    assert_eq!(error.cause(), Cause::NotFound);
}

// A folder is made only where there is none, goes only once it is empty,
// and with all it holds only when that is what was asked.
#[test]
fn a_folder_goes_empty_or_whole_as_asked() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    let folder = Location::local(dir.path()).join("shelf");
    disk.create_dir_blocking(&folder).unwrap();
    let again = disk.create_dir_blocking(&folder).unwrap_err();
    assert_eq!(again.cause(), Cause::Exists);

    disk.open_blocking(&folder.join("a.bin"), OpenMode::CreateNew)
        .unwrap();
    let held = disk.remove_dir_blocking(&folder).unwrap_err();
    assert_eq!(held.cause(), Cause::Other(io::ErrorKind::DirectoryNotEmpty));
    disk.remove_dir_all_blocking(&folder).unwrap();
    let gone = disk.remove_dir_blocking(&folder).unwrap_err();
    assert_eq!(gone.cause(), Cause::NotFound);

    let shelf = || "shelf".to_owned();
    assert_eq!(
        record.ops(),
        [
            Op::CreateFolder(shelf()),
            Op::CreateFolder(shelf()),
            Op::Open("a.bin".to_owned(), OpenMode::CreateNew),
            Op::RemoveFolder(shelf()),
            Op::RemoveTree(shelf()),
            Op::RemoveFolder(shelf()),
        ]
    );
}

// An awaited listing is read in parts, and gives every entry once.
#[tokio::test]
async fn an_awaited_listing_gives_every_entry_once() {
    let dir = tempfile::tempdir().unwrap();
    let made: std::collections::BTreeSet<_> = (0..70)
        .map(|index| dir.path().join(format!("{index}.bin")))
        .collect();
    for path in &made {
        std::fs::write(path, b"x").unwrap();
    }
    let mut entries = Disk::local()
        .list(Location::local(dir.path()))
        .await
        .unwrap();
    let mut listed = Vec::new();
    while let Some(entry) = entries.next().await.unwrap() {
        listed.push(entry.at.local_path().unwrap().to_path_buf());
    }
    assert_eq!(listed.len(), made.len());
    assert_eq!(
        listed
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        made
    );
}
