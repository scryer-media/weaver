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

// A copy takes the place of what was there and leaves its source, and a
// sync never makes the file it is asked about.
#[test]
fn a_copy_replaces_and_a_sync_makes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.bin"), b"lantern").unwrap();
    std::fs::write(dir.path().join("b.bin"), b"a longer one").unwrap();
    let (disk, record) = recording::disk(Script::default());
    let folder = Location::local(dir.path());
    let (from, to) = (folder.join("a.bin"), folder.join("b.bin"));
    disk.copy_blocking(&from, &to).unwrap();
    disk.sync_blocking(&to).unwrap();
    #[cfg(unix)]
    disk.sync_blocking(&folder).unwrap();
    assert_eq!(disk.read_blocking(&from).unwrap(), b"lantern");
    assert_eq!(disk.read_blocking(&to).unwrap(), b"lantern");
    let missing = folder.join("c.bin");
    let refused = disk.sync_blocking(&missing).unwrap_err();
    assert_eq!(refused.cause(), Cause::NotFound);
    assert!(!disk.exists_blocking(&missing).unwrap());
    assert_eq!(
        record.ops()[..2],
        [
            Op::Copy("a.bin".to_owned(), "b.bin".to_owned()),
            Op::SyncAt("b.bin".to_owned()),
        ]
    );
}

// A file replaced is made when it is not there and cut when it is, read
// back whole or up to a length.
#[test]
fn a_file_replaced_holds_only_what_it_was_given() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    let at = Location::local(dir.path()).join("a.bin");
    let long = vec![7u8; 20_000];
    disk.write_blocking(&at, &long).unwrap();
    assert_eq!(disk.read_blocking(&at).unwrap(), long);
    disk.write_blocking(&at, b"lantern").unwrap();
    assert_eq!(disk.read_blocking(&at).unwrap(), b"lantern");
    let file = disk.open_blocking(&at, OpenMode::ReadWrite).unwrap();
    assert_eq!(file.read_up_to(4).unwrap(), b"lant");
    file.sync().unwrap();
    assert_eq!(record.ops().last(), Some(&Op::Sync));
}

// What is done through an open folder is done to entries directly in it.
#[test]
fn an_open_folder_changes_only_what_is_in_it() {
    let dir = tempfile::tempdir().unwrap();
    let at = Location::local(dir.path());
    let root = Disk::local().folder_blocking(&at).unwrap();
    root.create_dir("shelf").unwrap();
    assert_eq!(root.create_dir("shelf").unwrap_err().cause(), Cause::Exists);
    let shelf = root.folder("shelf").unwrap();
    assert_eq!(shelf.kind_of("note").unwrap_err().cause(), Cause::NotFound);
    shelf
        .create_new("note")
        .unwrap()
        .write_all_at(0, b"kept")
        .unwrap();
    assert_eq!(shelf.create_new("note").unwrap_err().cause(), Cause::Exists);
    assert_eq!(shelf.kind_of("note").unwrap(), EntryKind::File);
    shelf.rename("note", "letter").unwrap();
    assert_eq!(
        shelf.open("letter").unwrap().read_up_to(256).unwrap(),
        b"kept"
    );
    let names: Vec<_> = shelf.names().unwrap().map(Result::unwrap).collect();
    assert_eq!(names, ["letter"]);

    assert!(root.remove_dir("shelf").is_err());
    shelf.create_dir("inner").unwrap();
    shelf.create_new("letter.2").unwrap();
    shelf.remove_file("letter.2").unwrap();
    shelf.remove_dir_all("inner").unwrap();
    shelf.remove_with_contents().unwrap();
    assert_eq!(root.kind_of("shelf").unwrap_err().cause(), Cause::NotFound);
}

// A folder held open is the one its path named, by the identity a look at
// that path gives.
#[cfg(unix)]
#[test]
fn an_open_folder_is_known_by_the_identity_of_its_path() {
    let dir = tempfile::tempdir().unwrap();
    let at = Location::local(dir.path());
    let folder = Disk::local().folder_blocking(&at).unwrap();
    let id = Disk::local().stat_blocking(&at).unwrap().id;
    assert!(id.is_some());
    assert_eq!(folder.identity().unwrap(), id);
}

#[cfg(unix)]
#[test]
fn an_open_folder_follows_no_link_in_an_entrys_place() {
    let dir = tempfile::tempdir().unwrap();
    let away = tempfile::tempdir().unwrap();
    std::fs::write(away.path().join("theirs"), b"theirs").unwrap();
    std::os::unix::fs::symlink(away.path(), dir.path().join("folder")).unwrap();
    std::os::unix::fs::symlink(away.path().join("theirs"), dir.path().join("file")).unwrap();
    std::os::unix::fs::symlink(away.path().join("made"), dir.path().join("dangling")).unwrap();
    let root = Disk::local()
        .folder_blocking(&Location::local(dir.path()))
        .unwrap();
    assert_eq!(root.kind_of("folder").unwrap(), EntryKind::Link);
    assert!(root.folder("folder").is_err());
    assert!(root.open("file").is_err());
    assert_eq!(
        root.create_new("dangling").unwrap_err().cause(),
        Cause::Exists
    );
    root.remove_with_contents().unwrap();
    assert_eq!(
        std::fs::read(away.path().join("theirs")).unwrap(),
        b"theirs"
    );
    assert!(!away.path().join("made").exists());
}

// One opened as it is keeps what it holds, and is never made.
#[test]
fn an_existing_file_is_added_to_and_never_made() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    let at = Location::local(dir.path()).join("a.bin");
    let missing = disk.open_blocking(&at, OpenMode::Existing).map(|_| ());
    assert_eq!(missing.unwrap_err().cause(), Cause::NotFound);
    assert!(!disk.exists_blocking(&at).unwrap());

    disk.write_blocking(&at, b"lantern").unwrap();
    let file = disk.open_blocking(&at, OpenMode::Existing).unwrap();
    let end = file.len().unwrap();
    let mut cursor = file.cursor(end);
    io::Write::write_all(&mut cursor, b" and").unwrap();
    io::Write::write_all(&mut cursor, b" oil").unwrap();
    cursor.file().sync().unwrap();
    assert_eq!(
        disk.read_to_string_blocking(&at).unwrap(),
        "lantern and oil"
    );
    let opened = |mode| Op::Open("a.bin".to_owned(), mode);
    assert_eq!(
        record.ops(),
        [
            opened(OpenMode::Existing),
            opened(OpenMode::Replace),
            Op::Write { offset: 0, len: 7 },
            opened(OpenMode::Existing),
            Op::Write { offset: 7, len: 4 },
            Op::Write { offset: 11, len: 4 },
            Op::Sync,
            opened(OpenMode::Read),
        ]
    );
}

#[test]
fn a_file_that_is_not_text_is_refused_as_text() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, _) = recording::disk(Script::default());
    let at = Location::local(dir.path()).join("a.bin");
    disk.write_blocking(&at, &[0xff, 0xfe]).unwrap();
    let refused = disk.read_to_string_blocking(&at).unwrap_err();
    assert_eq!(refused.cause(), Cause::Other(io::ErrorKind::InvalidData));
}

// A cursor and a stream give the file in order, in however many reads.
#[tokio::test]
async fn a_file_is_streamed_from_front_to_back() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    let at = Location::local(dir.path()).join("a.bin");
    let held: Vec<u8> = (0..200_000u32).map(|byte| byte as u8).collect();
    disk.write_blocking(&at, &held).unwrap();

    let mut read = Vec::new();
    let mut cursor = disk.open_blocking(&at, OpenMode::Read).unwrap().cursor(5);
    io::Read::read_to_end(&mut cursor, &mut read).unwrap();
    assert_eq!(read, held[5..]);

    let mut stream = disk
        .open(at.clone(), OpenMode::Read)
        .await
        .unwrap()
        .stream();
    let mut read = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut read)
        .await
        .unwrap();
    assert_eq!(read, held);
    let opened = |mode| Op::Open("a.bin".to_owned(), mode);
    assert_eq!(
        record.ops(),
        [
            opened(OpenMode::Replace),
            Op::Write {
                offset: 0,
                len: 200_000
            },
            opened(OpenMode::Read),
            opened(OpenMode::Read),
        ]
    );
}

// A pipe with no writer is opened at once, and told as no plain file.
#[cfg(unix)]
#[test]
fn a_pipe_is_opened_without_waiting_for_its_other_end() {
    use std::os::unix::ffi::OsStrExt;
    let dir = tempfile::tempdir().unwrap();
    let pipe = dir.path().join("pipe");
    let name = std::ffi::CString::new(pipe.as_os_str().as_bytes()).unwrap();
    // SAFETY: the name is NUL-terminated and outlives the call.
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let (disk, record) = recording::disk(Script::default());
    let file = disk
        .open_blocking(&Location::local(pipe), OpenMode::ReadNoWait)
        .unwrap();
    assert_eq!(file.stat().unwrap().kind, EntryKind::Other);
    assert_eq!(
        record.ops(),
        [Op::Open("pipe".to_owned(), OpenMode::ReadNoWait)]
    );
}

// Read whole, in its first bytes and as text, a pipe gives what is written to
// it until its writer is gone: it has no offsets to read at.
#[cfg(unix)]
#[test]
fn a_pipe_is_read_whole() {
    use std::os::unix::ffi::OsStrExt;
    let dir = tempfile::tempdir().unwrap();
    let pipe = dir.path().join("pipe");
    let name = std::ffi::CString::new(pipe.as_os_str().as_bytes()).unwrap();
    // SAFETY: the name is NUL-terminated and outlives the call.
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
    let (disk, record) = recording::disk(Script::default());
    let at = Location::local(&pipe);
    // Each open waits for the other's, and the read ends when the writer has
    // closed its end.
    let written = |bytes: Vec<u8>| {
        let pipe = pipe.clone();
        std::thread::spawn(move || std::fs::write(pipe, bytes))
    };
    // More than a pipe holds at once.
    let held: Vec<u8> = (0..200_000u32).map(|byte| byte as u8).collect();
    let writer = written(held.clone());
    assert_eq!(disk.read_blocking(&at).unwrap(), held);
    writer.join().unwrap().unwrap();

    let writer = written(b"lantern".to_vec());
    assert_eq!(disk.read_to_string_blocking(&at).unwrap(), "lantern");
    writer.join().unwrap().unwrap();

    let writer = written(b"lantern".to_vec());
    assert_eq!(disk.read_first_blocking(&at, 4).unwrap(), b"lant");
    writer.join().unwrap().unwrap();
    let opened = || Op::Open("pipe".to_owned(), OpenMode::Read);
    assert_eq!(record.ops(), [opened(), opened(), opened()]);
}

#[test]
fn a_file_is_read_no_further_than_asked() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    let at = Location::local(dir.path()).join("a.bin");
    disk.write_blocking(&at, b"lantern").unwrap();
    for (most, read) in [
        (0, &b""[..]),
        (4, b"lant"),
        (7, b"lantern"),
        (8, b"lantern"),
    ] {
        assert_eq!(disk.read_first_blocking(&at, most).unwrap(), read);
    }
    let missing = Location::local(dir.path()).join("b.bin");
    let refused = disk.read_blocking(&missing).unwrap_err();
    assert_eq!(refused.cause(), Cause::NotFound);
    assert_eq!(
        record.ops().last(),
        Some(&Op::Open("b.bin".to_owned(), OpenMode::Read))
    );
}

// Each buffer is filled in turn from the bytes at the offset, an empty one
// among them, and a read past the end of the file says so.
#[test]
fn buffers_are_filled_in_turn_from_one_offset() {
    let dir = tempfile::tempdir().unwrap();
    let held: Vec<u8> = (0..50_000u32).map(|byte| (byte / 7) as u8).collect();
    std::fs::write(dir.path().join("a.bin"), &held).unwrap();
    let (disk, _) = recording::disk(Script::default());
    let at = Location::local(dir.path()).join("a.bin");
    let file = disk.open_blocking(&at, OpenMode::Read).unwrap();

    let (mut a, mut b, mut c, mut d) = (vec![], vec![0; 16_387], vec![], vec![0; 9_000]);
    file.read_exact_vectored_at(77, &mut [&mut a, &mut b, &mut c, &mut d])
        .unwrap();
    assert_eq!(b, held[77..16_464]);
    assert_eq!(d, held[16_464..25_464]);

    let (mut e, mut f) = (vec![0; 100], vec![0; 100]);
    let past = file
        .read_exact_vectored_at(49_850, &mut [&mut e, &mut f])
        .unwrap_err();
    assert_eq!(past.cause(), Cause::Other(io::ErrorKind::UnexpectedEof));

    // Buffers that hold nothing are filled by reading nothing, at the end of
    // the file as anywhere.
    file.read_exact_vectored_at(50_000, &mut [&mut a, &mut c])
        .unwrap();
    file.read_exact_vectored_at(77, &mut []).unwrap();
}
