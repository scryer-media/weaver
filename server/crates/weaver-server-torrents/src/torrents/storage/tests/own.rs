// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent's files with another name on the disk, hard links of them, are
// copied before the torrent writes to them, so the other name keeps its
// bytes.

use std::fs::File;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::sync::mpsc;

use super::*;
use crate::torrents::writes::GivenUp;

const FILES: [(&str, usize, usize); 3] = [
    ("a.bin", 0, 1000),
    ("b.bin", 1000, 3500),
    ("c.bin", 3500, 4200),
];

// The torrent's files there before it, whole and with `there`'s bytes, each
// under a second name in the folder returned.
fn linked_there(shim: &Shim, there: &[u8]) -> tempfile::TempDir {
    let others = tempfile::tempdir().unwrap();
    for (name, from, to) in FILES {
        let other = others.path().join(name);
        std::fs::write(&other, &there[from..to]).unwrap();
        std::fs::hard_link(other, shim.dir.path().join(name)).unwrap();
    }
    others
}

fn bytes_in(dir: &Path) -> Vec<u8> {
    FILES
        .iter()
        .flat_map(|(name, ..)| std::fs::read(dir.join(name)).unwrap())
        .collect()
}

fn names_in(dir: &Path) -> Vec<String> {
    let mut names = walkdir(dir);
    names.sort();
    names
}

fn inode(path: &Path) -> u64 {
    std::fs::metadata(path).unwrap().ino()
}

fn piece(torrent: &[u8], piece: usize) -> Bytes {
    Bytes::copy_from_slice(&torrent[piece * 1024..torrent.len().min((piece + 1) * 1024)])
}

// The piece handed over as a session hands it, and what it came to.
fn stored(shim: &Shim, at: u32, bytes: Bytes) -> anyhow::Result<()> {
    let (told, heard) = mpsc::channel();
    Arc::clone(&shim.store).store(
        at,
        bytes,
        None,
        Box::new(move |written| told.send(written).unwrap()),
    );
    heard.recv().unwrap()
}

#[test]
fn a_file_with_another_name_is_copied_before_it_is_written() {
    let (shim, torrent) = three_files();
    let there = noise(4200, 9);
    let others = linked_there(&shim, &there);
    // A handle to read is open on each before.
    assert_eq!(shim.read(0), there[..1024]);
    // Every piece handed over at once: those that come while a file is
    // copied wait for it.
    let (told, heard) = mpsc::channel();
    for at in 0..5 {
        let told = told.clone();
        Arc::clone(&shim.store).store(
            at,
            piece(&torrent, at as usize),
            None,
            Box::new(move |written| told.send(written).unwrap()),
        );
    }
    drop(told);
    let written: Vec<_> = heard.iter().collect();
    assert_eq!(written.len(), 5);
    assert!(written.iter().all(Result::is_ok), "{written:?}");

    assert_eq!(bytes_in(others.path()), there);
    assert_eq!(bytes_in(shim.dir.path()), torrent);
    for at in 0..5 {
        assert_eq!(shim.read(at), piece(&torrent, at as usize));
    }
    // Nothing of the copies is left beside them.
    assert_eq!(names_in(shim.dir.path()), ["a.bin", "b.bin", "c.bin"]);
}

#[test]
fn a_file_with_no_other_name_is_written_where_it_is() {
    let (shim, torrent) = three_files();
    let others = linked_there(&shim, &noise(4200, 9));
    drop(others);
    let was = FILES.map(|(name, ..)| inode(&shim.dir.path().join(name)));
    for at in 0..5 {
        shim.complete(at, &torrent);
    }
    shim.store.writes().settle();
    assert_eq!(bytes_in(shim.dir.path()), torrent);
    assert_eq!(
        FILES.map(|(name, ..)| inode(&shim.dir.path().join(name))),
        was
    );
}

// The look is once a run: a second one follows a check of every piece, not
// a write.
#[test]
fn a_file_is_looked_at_for_another_name_once() {
    let (shim, torrent) = three_files();
    let others = linked_there(&shim, &noise(4200, 9));
    stored(&shim, 1, piece(&torrent, 1)).unwrap();
    let b = shim.dir.path().join("b.bin");
    let copy = inode(&b);
    assert_ne!(copy, inode(&others.path().join("b.bin")));

    let later = others.path().join("later");
    std::fs::hard_link(&b, &later).unwrap();
    stored(&shim, 2, piece(&torrent, 2)).unwrap();
    assert_eq!(inode(&b), copy);

    shim.store.checking().unwrap();
    let before = std::fs::read(&later).unwrap();
    stored(&shim, 1, piece(&noise(4200, 5), 1)).unwrap();
    assert_ne!(inode(&b), copy);
    assert_eq!(std::fs::read(&later).unwrap(), before);
}

#[test]
fn a_copy_that_fails_is_the_writes_fault_and_leaves_the_file_as_it_was() {
    let (shim, torrent) = three_files();
    let there = noise(4200, 9);
    let others = linked_there(&shim, &there);
    let dir = shim.dir.path();
    // No file can be made beside them.
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();
    let refused = stored(&shim, 1, piece(&torrent, 1)).unwrap_err();
    let error = refused.downcast_ref::<std::io::Error>().unwrap();
    assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied);
    assert!(error.raw_os_error().is_some());
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(bytes_in(dir), there);
    assert_eq!(bytes_in(others.path()), there);
    assert_eq!(names_in(dir), ["a.bin", "b.bin", "c.bin"]);
    assert_eq!(
        inode(&dir.join("b.bin")),
        inode(&others.path().join("b.bin"))
    );
    assert!(!shim.store.has(1));
    // And is tried again by the next write.
    stored(&shim, 1, piece(&torrent, 1)).unwrap();
    assert_eq!(bytes_in(others.path()), there);
    assert_eq!(shim.read(1), piece(&torrent, 1));
}

#[test]
fn a_file_with_another_name_is_copied_before_it_is_made_longer() {
    let (shim, torrent) = three_files();
    for at in 0..5 {
        shim.complete(at, &torrent);
    }
    shim.store.writes().settle();
    // Found with another name, and short, after its files moved.
    let others = tempfile::tempdir().unwrap();
    let other = others.path().join("b.bin");
    std::fs::hard_link(shim.dir.path().join("b.bin"), &other).unwrap();
    File::options()
        .write(true)
        .open(&other)
        .unwrap()
        .set_len(100)
        .unwrap();
    shim.store
        .relocate(|dir| Ok::<_, ()>((dir.to_path_buf(), ())), |_| false)
        .unwrap();
    shim.store.grow(1, 2500).unwrap();
    assert_eq!(std::fs::read(&other).unwrap(), torrent[1000..1100]);
    let grown = std::fs::read(shim.dir.path().join("b.bin")).unwrap();
    assert_eq!(grown.len(), 2500);
    assert_eq!(grown[..100], torrent[1000..1100]);
}

// Turned on with a piece in the side store: the piece is copied into the
// file, which has another name.
#[test]
fn a_file_with_another_name_is_copied_before_its_side_pieces_go_into_it() {
    let work = tempfile::tempdir().unwrap();
    let others = tempfile::tempdir().unwrap();
    let shim = wanted_then_ignored(work.path(), tempfile::tempdir().unwrap(), None);
    let torrent = noise(3584, 3);
    shim.complete(1, &torrent);
    shim.store.writes().settle();
    let other = others.path().join("b.bin");
    let theirs = noise(2048, 9);
    std::fs::write(&other, &theirs).unwrap();
    std::fs::create_dir_all(shim.dir.path().join("sub")).unwrap();
    let b = shim.dir.path().join("sub/b.bin");
    std::fs::hard_link(&other, &b).unwrap();
    shim.store.relevel(&[false, false]).unwrap();
    assert_eq!(std::fs::read(&other).unwrap(), theirs);
    let now = std::fs::read(&b).unwrap();
    assert_eq!(now[..512], torrent[1536..2048]);
    assert_eq!(now[512..], theirs[512..]);
}

// A file with nothing on disk is not known to be the torrent's own: turned
// on, then renamed, it is looked at where it is written, where one with
// another name is by then.
#[test]
fn a_file_turned_on_and_renamed_is_looked_at_before_it_is_written() {
    let work = tempfile::tempdir().unwrap();
    let others = tempfile::tempdir().unwrap();
    let shim = wanted_then_ignored(work.path(), tempfile::tempdir().unwrap(), None);
    let torrent = noise(3584, 3);
    let other = others.path().join("other");
    let theirs = noise(2048, 9);
    std::fs::write(&other, &theirs).unwrap();
    shim.store.relevel(&[false, false]).unwrap();
    renamed(&shim, 1, "c.bin");
    let c = shim.dir.path().join("c.bin");
    std::fs::hard_link(&other, &c).unwrap();
    stored(&shim, 2, piece(&torrent, 2)).unwrap();
    assert_eq!(std::fs::read(&other).unwrap(), theirs);
    assert_eq!(shim.read(2), piece(&torrent, 2));
    // Its own by then, and one with another name after a rename again.
    let later = others.path().join("later");
    let before = std::fs::read(&c).unwrap();
    std::fs::hard_link(&c, &later).unwrap();
    renamed(&shim, 1, "d.bin");
    stored(&shim, 3, piece(&torrent, 3)).unwrap();
    assert_eq!(std::fs::read(&later).unwrap(), before);
    assert_eq!(shim.read(3), piece(&torrent, 3));
}

fn renamed(shim: &Shim, file: usize, to: &str) {
    shim.store
        .rename(
            &[(file, to.to_owned())],
            &[],
            |_, _| Ok(Default::default()),
            &Default::default(),
            |_| Ok(()),
        )
        .unwrap();
}

// Found its own once, and moved while the change of levels waits for the
// torrent's reads: it is looked at again where the bytes go.
#[test]
fn a_file_moved_while_its_side_pieces_wait_is_looked_at_again() {
    let work = tempfile::tempdir().unwrap();
    let others = tempfile::tempdir().unwrap();
    let shim = wanted_then_ignored(work.path(), tempfile::tempdir().unwrap(), None);
    let torrent = noise(3584, 3);
    shim.complete(1, &torrent);
    shim.store.writes().settle();
    std::fs::create_dir_all(shim.dir.path().join("sub")).unwrap();
    let b = shim.dir.path().join("sub/b.bin");
    let first = others.path().join("first");
    let theirs = noise(2048, 9);
    std::fs::write(&first, &theirs).unwrap();
    std::fs::hard_link(&first, &b).unwrap();
    let linked = inode(&b);

    let held = shim.store.hold_reads();
    let store = Arc::clone(&shim.store);
    let change = std::thread::spawn(move || store.relevel(&[false, false]));
    // It was copied: what is left waits for the reads.
    while inode(&b) == linked {
        std::thread::yield_now();
    }
    // A move waits for the look that copied it.
    shim.store
        .relocate(|dir| Ok::<_, ()>((dir.to_path_buf(), ())), |_| false)
        .unwrap();
    let later = others.path().join("later");
    std::fs::hard_link(&b, &later).unwrap();
    drop(held);
    change.join().unwrap().unwrap();
    assert_eq!(std::fs::read(&first).unwrap(), theirs);
    assert_eq!(std::fs::read(&later).unwrap(), theirs);
    assert_eq!(std::fs::read(&b).unwrap()[..512], torrent[1536..2048]);
}

// A torrent that went away copies nothing, whatever asks.
#[test]
fn nothing_is_copied_for_a_torrent_gone() {
    let (shim, torrent) = three_files();
    for at in 0..5 {
        shim.complete(at, &torrent);
    }
    shim.store.writes().settle();
    let others = tempfile::tempdir().unwrap();
    let b = shim.dir.path().join("b.bin");
    std::fs::hard_link(&b, others.path().join("b.bin")).unwrap();
    File::options()
        .write(true)
        .open(&b)
        .unwrap()
        .set_len(100)
        .unwrap();
    shim.store
        .relocate(|dir| Ok::<_, ()>((dir.to_path_buf(), ())), |_| false)
        .unwrap();
    let was = inode(&b);
    drop(shim.store.writes().retire());
    let given_up = shim.store.grow(1, 2500).unwrap_err();
    let given_up = anyhow::Error::from(given_up);
    assert_eq!(GivenUp::of(&given_up), Some(GivenUp::Copy));
    assert_eq!(inode(&b), was);
    assert_eq!(names_in(shim.dir.path()), ["a.bin", "b.bin", "c.bin"]);
}

// The copy is booked on the disk before it is made, as a piece is: with no
// room for it over the reserve nothing is copied, the file stays as it was
// and the torrent waits for both. The room given back, it goes on.
#[test]
fn a_copy_with_no_room_on_the_disk_is_not_begun() {
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::torrents::intake::{Heard, Intake, Room};
    use weaver_server_disk::operations::disk::{Capacity, CapacityReader, CapacityReading};

    let free = Arc::new(AtomicU64::new(100 + 1024));
    let reading = Arc::clone(&free);
    let reader = CapacityReader::from_fn(move || {
        Capacity::Known(CapacityReading {
            available_bytes: reading.load(Ordering::SeqCst),
            total_bytes: 1 << 40,
            sampled_at: std::time::Instant::now(),
            stale: false,
        })
    });
    let mut limits =
        weaver_server_disk::pipeline::extraction::safety::ExtractionLimits::unbounded();
    limits.min_free_bytes = 100;

    let (shim, torrent) = three_files();
    let there = noise(4200, 9);
    let others = linked_there(&shim, &there);
    let b = shim.dir.path().join("b.bin");
    let was = inode(&b);
    let room = Arc::new(Room::new(Arc::new(limits), reader.clone()));
    shim.store.books_on(&room);
    let (told, heard) = mpsc::channel();
    let intake = Arc::new(Intake::new(
        Arc::clone(&shim.store) as Arc<dyn Pieces>,
        room,
        Box::new(move |said| told.send(said).unwrap()),
    ));
    let store = |at: u32| {
        let (told, came) = mpsc::channel();
        Arc::clone(&intake).store(
            at,
            piece(&torrent, at as usize),
            None,
            Box::new(move |written| told.send(written).unwrap()),
        );
        came.recv().unwrap()
    };
    // Room for the piece, not for the 2500 bytes of the file beside it.
    assert!(store(1).is_err());
    assert_eq!(heard.recv().unwrap(), Heard::NotBooked(1024 + 2500));
    assert_eq!(inode(&b), was);
    assert_eq!(bytes_in(shim.dir.path()), there);
    assert_eq!(names_in(shim.dir.path()), ["a.bin", "b.bin", "c.bin"]);
    assert!(!shim.store.has(1));

    free.store(1 << 30, Ordering::SeqCst);
    store(1).unwrap();
    assert_ne!(inode(&b), was);
    assert_eq!(shim.read(1), piece(&torrent, 1));
    assert_eq!(bytes_in(others.path()), there);
}
