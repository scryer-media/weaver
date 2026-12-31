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

// Places on this machine come first, in path order, then those on shares in
// the order of their text, whatever part of it two of them differ in.
#[test]
fn places_are_in_path_order_and_then_in_the_order_of_their_text() {
    let shares = [
        "/smb/nas/Media",
        "/smb/nas/Media/a",
        "/smb/nas/Media/a/b",
        "/smb/nas/Media/a!/b",
        "/smb/nas/Media/a0",
        "/smb/nas/Media-2/a",
        "/smb/nas/Media 2",
        "/smb/nas:445/Media",
        "/smb/nas:44/Media/a",
        "/smb/nas:4450/Media",
        "/smb/nas:10000/Media",
        "/smb/nas:9/Media",
        "/smb/nas-2/Media",
        "/smb/nas.lan/Media",
        "/smb/nas0/Media",
        "/smb/NAS/Media",
        "/smb/[fd00::1]/Media",
        "/smb/[fd00::1]:445/Media/a",
        "/smb/10.0.0.1/Media/\u{e9}",
    ];
    let mut places: Vec<Location> = shares
        .iter()
        .map(|text| Location::parse(text).unwrap())
        .collect();
    // Names a share refuses, and what was joined to them.
    let folder = places[0].clone();
    for name in ["..", "../a", "a:b", "a:b/c", "a:b/c/d", "a|", "a/x:y"] {
        places.push(folder.join(name));
    }
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        places.push(folder.join(std::ffi::OsStr::from_bytes(b"a\xff\xfe")));
        places.push(folder.join(std::ffi::OsStr::from_bytes(b"a\xffb")));
    }
    for path in ["", "/", "/a", "/a/b", "/a-b", "/smb", "a", "a/b", "/z"] {
        places.push(Location::local(path));
    }

    for one in &places {
        for other in &places {
            let expected = match (one.local_path(), other.local_path()) {
                (Some(one), Some(other)) => one.cmp(other),
                (Some(_), None) => std::cmp::Ordering::Less,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (None, None) => one.to_string().cmp(&other.to_string()),
            };
            assert_eq!(one.cmp(other), expected, "{one} and {other}");
        }
    }
}

// Up from under a name a share refuses: each part joined, then the folder.
#[test]
fn a_place_under_a_refused_name_steps_up_as_its_parents_do() {
    let folder = Location::parse("/smb/nas/Media/films").unwrap();
    let under = Path::new("a:b/c/d");
    let mut at = folder.join(under);
    // As many parts as the host reads in the name.
    assert_eq!(at.depth(), folder.depth() + under.components().count());
    while let Some(parent) = at.parent() {
        assert!(at.pop());
        assert_eq!(at, parent);
    }
    assert!(!at.pop());
    assert_eq!(at, Location::parse("/smb/nas/Media").unwrap());
}

// The whole file, or its first bytes, whatever was read of it before.
#[test]
fn a_file_is_read_up_to_a_bound_from_its_start() {
    let dir = tempfile::tempdir().unwrap();
    let at = Location::local(dir.path().join("a.bin"));
    let bytes: Vec<u8> = (0..20_000).map(|at| (at % 251) as u8).collect();
    Disk::local().write_blocking(&at, &bytes).unwrap();
    let file = Disk::local().open_blocking(&at, OpenMode::Read).unwrap();
    for most in [0, 1, 8191, 8192, 8193, 19_999, 20_000, 20_001, u64::MAX] {
        let first = usize::try_from(most).unwrap_or(usize::MAX).min(bytes.len());
        assert!(file.read_up_to(most).unwrap() == bytes[..first], "{most}");
    }
}

// A file that says it holds nothing is still read to its end.
#[cfg(target_os = "linux")]
#[test]
fn a_file_the_system_makes_up_is_read_whole() {
    let at = Location::local("/proc/self/limits");
    let file = Disk::local().open_blocking(&at, OpenMode::Read).unwrap();
    assert_eq!(file.len().unwrap(), 0);
    let read = file.read_up_to(1 << 20).unwrap();
    assert!(read.starts_with(b"Limit"));
    assert_eq!(file.read_up_to(5).unwrap(), b"Limit");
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
    both_tests::a_write_without_room_is_told_as_no_space(&disk, &Location::local(dir.path()));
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
    both_tests::a_read_past_the_end_gives_what_is_there(
        Disk::local(),
        &Location::local(dir.path()),
    );
}

#[test]
fn a_file_made_new_never_takes_one_that_is_there() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::a_file_made_new_never_takes_one_that_is_there(
        Disk::local(),
        &Location::local(dir.path()),
    );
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
    both_tests::a_folder_goes_only_empty(&disk, &Location::local(dir.path()));
    let folder = Location::local(dir.path()).join("shelf");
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
    let folder = Location::local(dir.path());
    both_tests::an_awaited_listing_gives_every_entry_once(Disk::local(), folder).await;
}

// A copy takes the place of what was there and leaves its source, and a
// sync never makes the file it is asked about.
#[test]
fn a_copy_replaces_and_a_sync_makes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    let folder = Location::local(dir.path());
    both_tests::a_copy_replaces_and_a_sync_makes_nothing(&disk, &folder);
    let named = |name: &str| name.to_owned();
    let opened = |name, mode| Op::Open(named(name), mode);
    assert_eq!(
        record.ops(),
        [
            opened("a.bin", OpenMode::CreateNew),
            Op::Write { offset: 0, len: 7 },
            opened("b.bin", OpenMode::CreateNew),
            Op::Write { offset: 0, len: 12 },
            Op::Copy(named("a.bin"), named("b.bin")),
            Op::SyncAt(named("b.bin")),
            opened("a.bin", OpenMode::Read),
            opened("b.bin", OpenMode::Read),
            Op::SyncAt(named("c.bin")),
        ]
    );
    #[cfg(unix)]
    let _ = disk.sync_blocking(&folder).unwrap();
}

// A file replaced is made when it is not there and cut when it is, read
// back whole or up to a length.
#[test]
fn a_file_replaced_holds_only_what_it_was_given() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    both_tests::a_file_replaced_holds_only_what_it_was_given(&disk, &Location::local(dir.path()));
    let at = Location::local(dir.path()).join("a.bin");
    let file = disk.open_blocking(&at, OpenMode::ReadWrite).unwrap();
    assert_eq!(file.read_up_to(4).unwrap(), b"lant");
    let _ = file.sync().unwrap();
    assert_eq!(record.ops().last(), Some(&Op::Sync));
}

// What is done through an open folder is done to entries directly in it.
#[test]
fn an_open_folder_changes_only_what_is_in_it() {
    let dir = tempfile::tempdir().unwrap();
    let at = Location::local(dir.path());
    both_tests::an_open_folder_changes_only_what_is_in_it(Disk::local(), &at);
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
    both_tests::an_existing_file_is_added_to_and_never_made(&disk, &Location::local(dir.path()));
    let opened = |mode| Op::Open("a.bin".to_owned(), mode);
    assert_eq!(
        record.ops(),
        [
            opened(OpenMode::Existing),
            opened(OpenMode::CreateNew),
            Op::Write { offset: 0, len: 7 },
            opened(OpenMode::Existing),
            Op::Write { offset: 7, len: 4 },
            Op::Write { offset: 11, len: 4 },
            Op::SyncData,
            Op::Sync,
            opened(OpenMode::Read),
        ]
    );
}

#[test]
fn a_file_that_is_not_text_is_refused_as_text() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::a_file_that_is_not_text_is_refused_as_text(
        Disk::local(),
        &Location::local(dir.path()),
    );
}

// A cursor and a stream give the file in order, in however many reads.
#[tokio::test]
async fn a_file_is_streamed_from_front_to_back() {
    let dir = tempfile::tempdir().unwrap();
    let (disk, record) = recording::disk(Script::default());
    both_tests::a_file_is_streamed_from_front_to_back(&disk, Location::local(dir.path())).await;
    let opened = |mode| Op::Open("a.bin".to_owned(), mode);
    assert_eq!(
        record.ops(),
        [
            opened(OpenMode::CreateNew),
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
    both_tests::a_file_is_read_no_further_than_asked(&disk, &Location::local(dir.path()));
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
    both_tests::buffers_are_filled_in_turn_from_one_offset(
        Disk::local(),
        &Location::local(dir.path()),
    );
}

#[test]
fn a_rename_replaces_only_when_asked() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::a_rename_replaces_only_when_asked(Disk::local(), &Location::local(dir.path()));
}

#[test]
fn a_second_name_is_the_same_file() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::a_second_name_is_the_same_file(Disk::local(), &Location::local(dir.path()));
}

#[test]
fn a_files_names_are_counted_where_the_storage_says() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::a_files_names_are_counted_where_the_storage_says(
        Disk::local(),
        &Location::local(dir.path()),
        true,
    );
}

#[test]
fn a_clone_is_its_own_file_or_none() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::a_clone_is_its_own_file_or_none(Disk::local(), &Location::local(dir.path()));
}

#[test]
fn a_folder_goes_with_all_it_holds() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::a_folder_goes_with_all_it_holds(Disk::local(), &Location::local(dir.path()));
}

#[test]
fn an_open_folder_goes_with_its_contents() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::an_open_folder_goes_with_its_contents(Disk::local(), &Location::local(dir.path()));
}

#[test]
fn an_open_file_is_the_one_its_path_names() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::an_open_file_is_the_one_its_path_names(Disk::local(), &Location::local(dir.path()));
}

#[test]
fn an_open_file_outlives_its_name() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::an_open_file_outlives_its_name(Disk::local(), &Location::local(dir.path()));
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
#[test]
fn room_set_aside_never_cuts_a_file() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::room_set_aside_never_cuts_a_file(Disk::local(), &Location::local(dir.path()));
}

#[test]
fn the_space_is_that_of_what_is_there() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::the_space_is_that_of_what_is_there(Disk::local(), &Location::local(dir.path()));
}

#[test]
fn two_folders_side_by_side_are_on_one_volume() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::two_folders_side_by_side_are_on_one_volume(
        Disk::local(),
        &Location::local(dir.path()),
    );
}

#[test]
fn a_unique_file_takes_a_name_nothing_holds() {
    let dir = tempfile::tempdir().unwrap();
    both_tests::a_unique_file_takes_a_name_nothing_holds(
        Disk::local(),
        &Location::local(dir.path()),
    );
}

#[test]
fn a_name_below_a_folder_is_told_apart_from_it() {
    both_tests::a_name_below_a_folder_is_told_apart_from_it(&Location::local("/data/jobs"));
}

// A digest stored before is still the one made: the path's own bytes.
#[test]
fn the_stable_bytes_of_a_path_are_its_own() {
    assert_eq!(
        *Location::local("/data/jobs/a.bin").stable_bytes(),
        *b"/data/jobs/a.bin"
    );
}
