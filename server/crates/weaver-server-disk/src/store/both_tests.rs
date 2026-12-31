// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What every kind of storage answers alike, asked of an empty `folder` on
// `disk`. `tests` runs each on this machine and `smb_tests` on a share.

use std::collections::{BTreeSet, HashSet};

use super::*;

pub(super) fn put(disk: &Disk, at: &Location, bytes: &[u8]) {
    disk.open_blocking(at, OpenMode::CreateNew)
        .unwrap()
        .write_all_at(0, bytes)
        .unwrap();
}

// `disk` has room for four bytes.
pub(super) fn a_write_without_room_is_told_as_no_space(disk: &Disk, folder: &Location) {
    let file = disk
        .open_blocking(&folder.join("a.bin"), OpenMode::CreateNew)
        .unwrap();
    file.write_all_at(0, b"full").unwrap();
    let error = file.write_all_at(4, b"more").unwrap_err();
    assert_eq!(error.cause(), Cause::NoSpace);
    assert!(error.is_out_of_space());
    assert!(!error.is_quota_exceeded());
    assert!(crate::operations::is_out_of_space(&error.into()));
    assert_eq!(file.len().unwrap(), 4);
}

pub(super) fn a_read_past_the_end_gives_what_is_there(disk: &Disk, folder: &Location) {
    let at = folder.join("a.bin");
    put(disk, &at, b"lantern");
    for mode in [OpenMode::Read, OpenMode::Existing] {
        let file = disk.open_blocking(&at, mode).unwrap();
        let mut out = [0u8; 8];
        assert_eq!(file.read_at(3, &mut out).unwrap(), 4);
        assert_eq!(&out[..4], b"tern");
        assert_eq!(file.read_at(7, &mut out).unwrap(), 0);
        assert_eq!(file.read_at(100, &mut out).unwrap(), 0);
        assert_eq!(file.read_at(0, &mut []).unwrap(), 0);
        file.read_exact_at(3, &mut out[..4]).unwrap();
        let error = file.read_exact_at(3, &mut out).unwrap_err();
        assert_eq!(error.cause(), Cause::Other(io::ErrorKind::UnexpectedEof));
    }
}

pub(super) fn a_file_made_new_never_takes_one_that_is_there(disk: &Disk, folder: &Location) {
    let at = folder.join("a.bin");
    put(disk, &at, b"theirs");
    for mode in [OpenMode::CreateNew, OpenMode::CreateNewPrivate] {
        let refused = disk.open_blocking(&at, mode).map(|_| ());
        assert_eq!(refused.unwrap_err().cause(), Cause::Exists, "{mode:?}");
    }
    let kept = disk.open_blocking(&at, OpenMode::ReadWrite).unwrap();
    assert_eq!(kept.len().unwrap(), 6);
}

// Leaves the folder "shelf" with the file "a.bin" in it.
pub(super) fn a_folder_goes_only_empty(disk: &Disk, folder: &Location) {
    let shelf = folder.join("shelf");
    disk.create_dir_blocking(&shelf).unwrap();
    let again = disk.create_dir_blocking(&shelf).unwrap_err();
    assert_eq!(again.cause(), Cause::Exists);

    disk.open_blocking(&shelf.join("a.bin"), OpenMode::CreateNew)
        .unwrap();
    let held = disk.remove_dir_blocking(&shelf).unwrap_err();
    assert_eq!(held.cause(), Cause::Other(io::ErrorKind::DirectoryNotEmpty));
}

pub(super) async fn an_awaited_listing_gives_every_entry_once(disk: &Disk, folder: Location) {
    let made: BTreeSet<_> = (0..70).map(|index| format!("{index}.bin")).collect();
    let (names, at) = (made.clone(), folder.clone());
    disk.run(move |disk| {
        for name in &names {
            put(disk, &at.join(name), b"x");
        }
        Ok(())
    })
    .await
    .unwrap();
    let mut entries = disk.list(folder.clone()).await.unwrap();
    let mut listed = Vec::new();
    while let Some(entry) = entries.next().await.unwrap() {
        assert_eq!(*entry.at(), folder.join(entry.name()));
        assert_eq!(entry.kind_blocking().unwrap(), EntryKind::File);
        // What a listing says without a look is what a look finds.
        if let Some(told) = entry.told() {
            let found = disk.stat_entry(entry.at().into_owned()).await.unwrap();
            assert_eq!((told.kind, told.len), (found.kind, found.len));
            assert_eq!(told.modified, found.modified);
        }
        listed.push(entry.name().into_owned().into_string().unwrap());
    }
    assert_eq!(listed.len(), made.len());
    assert_eq!(listed.into_iter().collect::<BTreeSet<_>>(), made);
}

// Leaves "a.bin" and "b.bin", which hold the same.
pub(super) fn a_copy_replaces_and_a_sync_makes_nothing(disk: &Disk, folder: &Location) {
    let (from, to) = (folder.join("a.bin"), folder.join("b.bin"));
    put(disk, &from, b"lantern");
    put(disk, &to, b"a longer one");
    disk.copy_blocking(&from, &to).unwrap();
    let _ = disk.sync_blocking(&to).unwrap();
    assert_eq!(disk.read_blocking(&from).unwrap(), b"lantern");
    assert_eq!(disk.read_blocking(&to).unwrap(), b"lantern");
    let missing = folder.join("c.bin");
    let refused = disk.sync_blocking(&missing).unwrap_err();
    assert_eq!(refused.cause(), Cause::NotFound);
    assert!(!disk.exists_blocking(&missing).unwrap());
}

pub(super) fn a_rename_replaces_only_when_asked(disk: &Disk, folder: &Location) {
    let (from, to) = (folder.join("a.bin"), folder.join("b.bin"));
    put(disk, &from, b"lantern");
    put(disk, &to, b"theirs");
    let refused = disk.rename_no_replace_blocking(&from, &to).unwrap_err();
    assert_eq!(refused.cause(), Cause::Exists);
    assert_eq!(disk.read_blocking(&to).unwrap(), b"theirs");
    disk.rename_blocking(&from, &to).unwrap();
    assert!(!disk.exists_blocking(&from).unwrap());
    assert_eq!(disk.read_blocking(&to).unwrap(), b"lantern");
    disk.rename_no_replace_blocking(&to, &from).unwrap();
    assert_eq!(disk.read_blocking(&from).unwrap(), b"lantern");
    let gone = disk.rename_blocking(&to, &from).unwrap_err();
    assert_eq!(gone.cause(), Cause::NotFound);

    let (shelf, moved) = (folder.join("shelf"), folder.join("moved"));
    disk.create_dir_all_blocking(&shelf.join("inner")).unwrap();
    disk.rename_blocking(&shelf, &moved).unwrap();
    assert!(!disk.exists_blocking(&shelf).unwrap());
    let inner = disk.stat_blocking(&moved.join("inner")).unwrap();
    assert!(inner.is_folder() && !inner.redirects);
}

pub(super) fn a_second_name_is_the_same_file(disk: &Disk, folder: &Location) {
    let (from, to) = (folder.join("a.bin"), folder.join("b.bin"));
    put(disk, &from, b"lantern");
    disk.hard_link_blocking(&from, &to).unwrap();
    assert_eq!(
        disk.identity_blocking(&from).unwrap(),
        disk.identity_blocking(&to).unwrap()
    );
    let again = disk.hard_link_blocking(&from, &to).unwrap_err();
    assert_eq!(again.cause(), Cause::Exists);
    disk.remove_file_blocking(&from).unwrap();
    assert_eq!(disk.read_blocking(&to).unwrap(), b"lantern");
}

// A storage that says how many names a file has counts them all.
pub(super) fn a_files_names_are_counted_where_the_storage_says(
    disk: &Disk,
    folder: &Location,
    says: bool,
) {
    let (first, second) = (folder.join("a.bin"), folder.join("b.bin"));
    put(disk, &first, b"lantern");
    let file = disk.open_blocking(&first, OpenMode::Read).unwrap();
    let names = |count: u64| says.then_some(count);
    assert_eq!(file.links().unwrap(), names(1));
    disk.hard_link_blocking(&first, &second).unwrap();
    assert_eq!(file.links().unwrap(), names(2));
    // The file left is still open, under its other name.
    disk.remove_file_blocking(&second).unwrap();
    assert_eq!(file.links().unwrap(), names(1));
}

// A clone holds the same bytes and is a file of its own; where the storage
// makes none, nothing is made. Neither goes over what is there.
pub(super) fn a_clone_is_its_own_file_or_none(disk: &Disk, folder: &Location) {
    let [from, to, taken] = ["a.bin", "b.bin", "c.bin"].map(|name| folder.join(name));
    put(disk, &from, b"lantern");
    put(disk, &taken, b"theirs");
    let file = disk.open_blocking(&from, OpenMode::Read).unwrap();
    match file.clone_to(&to) {
        Ok(()) => {
            assert_eq!(disk.read_blocking(&to).unwrap(), b"lantern");
            let made = disk.open_blocking(&to, OpenMode::Existing).unwrap();
            made.write_all_at(0, b"L").unwrap();
            assert_eq!(disk.read_blocking(&from).unwrap(), b"lantern");
            assert_eq!(file.clone_to(&taken).unwrap_err().cause(), Cause::Exists);
        }
        Err(error) => {
            assert_eq!(error.cause(), Cause::Unsupported);
            assert!(!disk.exists_blocking(&to).unwrap());
            assert!(file.clone_to(&taken).is_err());
        }
    }
    assert_eq!(disk.read_blocking(&taken).unwrap(), b"theirs");
}

// Leaves the folder "shelf" with the file "letter" in it.
pub(super) fn an_open_folder_changes_only_what_is_in_it(disk: &Disk, folder: &Location) {
    let root = disk.folder_blocking(folder).unwrap();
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
    shelf.create_new("letter.2").unwrap();
    shelf.remove_file("letter.2").unwrap();
    shelf.create_dir("inner").unwrap();
    shelf.remove_dir("inner").unwrap();
}

pub(super) fn an_existing_file_is_added_to_and_never_made(disk: &Disk, folder: &Location) {
    let at = folder.join("a.bin");
    let missing = disk.open_blocking(&at, OpenMode::Existing).map(|_| ());
    assert_eq!(missing.unwrap_err().cause(), Cause::NotFound);
    assert!(!disk.exists_blocking(&at).unwrap());

    put(disk, &at, b"lantern");
    let file = disk.open_blocking(&at, OpenMode::Existing).unwrap();
    let end = file.len().unwrap();
    let mut cursor = file.cursor(end);
    io::Write::write_all(&mut cursor, b" and").unwrap();
    io::Write::write_all(&mut cursor, b" oil").unwrap();
    let _ = cursor.file().sync_data().unwrap();
    let _ = cursor.file().sync().unwrap();
    assert_eq!(
        disk.read_to_string_blocking(&at).unwrap(),
        "lantern and oil"
    );
}

pub(super) fn a_file_that_is_not_text_is_refused_as_text(disk: &Disk, folder: &Location) {
    let at = folder.join("a.bin");
    put(disk, &at, &[0xff, 0xfe]);
    let refused = disk.read_to_string_blocking(&at).unwrap_err();
    assert_eq!(refused.cause(), Cause::Other(io::ErrorKind::InvalidData));
}

pub(super) async fn a_file_is_streamed_from_front_to_back(disk: &Disk, folder: Location) {
    let at = folder.join("a.bin");
    let held: Vec<u8> = (0..200_000u32).map(|byte| byte as u8).collect();
    let (written, to) = (held.clone(), at.clone());
    let read = disk
        .run(move |disk| {
            put(disk, &to, &written);
            let mut read = Vec::new();
            let mut cursor = disk.open_blocking(&to, OpenMode::Read)?.cursor(5);
            io::Read::read_to_end(&mut cursor, &mut read)?;
            Ok(read)
        })
        .await
        .unwrap();
    assert_eq!(read, held[5..]);

    let mut stream = disk.open(at, OpenMode::Read).await.unwrap().stream();
    let mut read = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut stream, &mut read)
        .await
        .unwrap();
    assert_eq!(read, held);
}

pub(super) fn a_file_is_read_no_further_than_asked(disk: &Disk, folder: &Location) {
    let at = folder.join("a.bin");
    put(disk, &at, b"lantern");
    for (most, read) in [
        (0, &b""[..]),
        (4, b"lant"),
        (7, b"lantern"),
        (8, b"lantern"),
    ] {
        assert_eq!(disk.read_first_blocking(&at, most).unwrap(), read);
    }
    let refused = disk.read_blocking(&folder.join("b.bin")).unwrap_err();
    assert_eq!(refused.cause(), Cause::NotFound);
}

pub(super) fn buffers_are_filled_in_turn_from_one_offset(disk: &Disk, folder: &Location) {
    let held: Vec<u8> = (0..50_000u32).map(|byte| (byte / 7) as u8).collect();
    let at = folder.join("a.bin");
    put(disk, &at, &held);
    for mode in [OpenMode::Read, OpenMode::Existing] {
        let file = disk.open_blocking(&at, mode).unwrap();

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

        // Buffers that hold nothing are filled by reading nothing, at the end
        // of the file as anywhere.
        file.read_exact_vectored_at(50_000, &mut [&mut a, &mut c])
            .unwrap();
        file.read_exact_vectored_at(77, &mut []).unwrap();
    }
}

pub(super) fn a_folder_goes_with_all_it_holds(disk: &Disk, folder: &Location) {
    let shelf = folder.join("shelf");
    let inner = shelf.join("inner").join("deep");
    disk.create_dir_all_blocking(&inner).unwrap();
    for at in [shelf.join("a.bin"), inner.join("b.bin")] {
        put(disk, &at, b"lantern");
    }
    let kept = folder.join("shelf.bin");
    put(disk, &kept, b"kept");
    disk.remove_dir_all_blocking(&shelf).unwrap();
    assert!(!disk.exists_blocking(&shelf).unwrap());
    let gone = disk.remove_dir_all_blocking(&shelf).unwrap_err();
    assert_eq!(gone.cause(), Cause::NotFound);
    let file = disk.remove_dir_all_blocking(&kept).unwrap_err();
    assert_eq!(file.cause(), Cause::Other(io::ErrorKind::NotADirectory));
    assert_eq!(disk.read_blocking(&kept).unwrap(), b"kept");
}

pub(super) fn an_open_folder_goes_with_its_contents(disk: &Disk, folder: &Location) {
    let root = disk.folder_blocking(folder).unwrap();
    root.create_dir("shelf").unwrap();
    let shelf = root.folder("shelf").unwrap();
    shelf.create_new("note").unwrap();
    shelf.create_dir("inner").unwrap();
    let inner = shelf.folder("inner").unwrap();
    inner.create_new("deep").unwrap();
    // Windows removes no folder that is held open.
    drop(inner);
    shelf.remove_dir_all("inner").unwrap();
    assert_eq!(shelf.kind_of("inner").unwrap_err().cause(), Cause::NotFound);
    assert_eq!(shelf.kind_of("note").unwrap(), EntryKind::File);
    shelf.remove_with_contents().unwrap();
    assert_eq!(root.kind_of("shelf").unwrap_err().cause(), Cause::NotFound);
}

// Leaves "a.bin", which holds "lantern".
pub(super) fn a_file_replaced_holds_only_what_it_was_given(disk: &Disk, folder: &Location) {
    let at = folder.join("a.bin");
    let long = vec![7u8; 20_000];
    disk.write_blocking(&at, &long).unwrap();
    assert_eq!(disk.read_blocking(&at).unwrap(), long);
    disk.write_blocking(&at, b"lantern").unwrap();
    assert_eq!(disk.read_blocking(&at).unwrap(), b"lantern");
}

pub(super) fn an_open_file_is_the_one_its_path_names(disk: &Disk, folder: &Location) {
    let (at, other) = (folder.join("a.bin"), folder.join("b.bin"));
    put(disk, &at, b"lantern");
    put(disk, &other, b"lantern");
    let named = disk.stat_blocking(&at).unwrap();
    assert!(named.modified.is_some());
    for mode in [OpenMode::Read, OpenMode::Existing] {
        let file = disk.open_blocking(&at, mode).unwrap();
        let id = file.identity().unwrap();
        assert_eq!(id, disk.identity_blocking(&at).unwrap());
        assert_ne!(id, disk.identity_blocking(&other).unwrap());
        let found = file.stat().unwrap();
        assert!(found.is_plain_file() && !found.redirects);
        assert_eq!((found.len, found.id), (7, named.id));
        assert_eq!(found.modified, named.modified);
        assert_eq!(found.created, named.created);
    }
}

pub(super) fn an_open_file_outlives_its_name(disk: &Disk, folder: &Location) {
    let (at, moved) = (folder.join("a.bin"), folder.join("b.bin"));
    put(disk, &at, b"lantern");
    let file = disk.open_blocking(&at, OpenMode::Existing).unwrap();
    disk.rename_blocking(&at, &moved).unwrap();
    file.write_all_at(7, b" and").unwrap();
    assert_eq!(disk.read_blocking(&moved).unwrap(), b"lantern and");
    disk.remove_file_blocking(&moved).unwrap();
    file.write_all_at(11, b" oil").unwrap();
    assert_eq!(file.read_up_to(64).unwrap(), b"lantern and oil");
}

pub(super) fn room_set_aside_never_cuts_a_file(disk: &Disk, folder: &Location) {
    let at = folder.join("a.bin");
    put(disk, &at, b"lantern");
    let file = disk.open_blocking(&at, OpenMode::Existing).unwrap();
    file.mark_sparse().unwrap();
    file.reserve(64 * 1024).unwrap();
    assert_eq!(file.len().unwrap(), 64 * 1024);
    let held = file.read_up_to(64).unwrap();
    assert_eq!(&held[..7], b"lantern");
    assert!(held[7..].iter().all(|byte| *byte == 0));
}

// Of its own storage: what is not there has none.
pub(super) fn the_space_is_that_of_what_is_there(disk: &Disk, folder: &Location) {
    let at = folder.join("a.bin");
    let refused = disk.space_blocking(&at).unwrap_err();
    assert_eq!(refused.cause(), Cause::NotFound);
    put(disk, &at, b"lantern");
    for at in [folder, &at] {
        let space = disk.space_blocking(at).unwrap();
        assert!(space.total > 0 && space.free <= space.total, "{at}");
    }
}

pub(super) fn two_folders_side_by_side_are_on_one_volume(disk: &Disk, folder: &Location) {
    let (one, other) = (folder.join("one"), folder.join("other"));
    disk.create_dir_blocking(&one).unwrap();
    disk.create_dir_blocking(&other).unwrap();
    assert!(disk.same_volume_blocking(&one, &other).unwrap());
    assert!(disk.same_volume_blocking(&one, &one).unwrap());
}

// A name that is taken is passed over, never opened, and a folder that takes
// none is told so.
pub(super) fn a_unique_file_takes_a_name_nothing_holds(disk: &Disk, folder: &Location) {
    let taken = folder.join("part-0000000000000000");
    put(disk, &taken, b"theirs");
    let mut drawn = 0u8;
    let mut counting = |out: &mut [u8; 8]| {
        out.fill(drawn);
        drawn += 1;
        Ok(())
    };
    let (at, file) = disk
        .create_unique_blocking(folder, "part-", &mut counting)
        .unwrap();
    assert_eq!(at, folder.join("part-0101010101010101"));
    file.write_all_at(0, b"ours").unwrap();
    drop(file);
    assert_eq!(drawn, 2);
    assert_eq!(disk.read_blocking(&at).unwrap(), b"ours");
    assert_eq!(disk.read_blocking(&taken).unwrap(), b"theirs");

    let refused = |random: &mut dyn FnMut(&mut [u8; 8]) -> io::Result<()>| {
        disk.create_unique_blocking(folder, "part-", random)
            .map(|_| ())
            .unwrap_err()
            .cause()
    };
    let same = &mut |out: &mut [u8; 8]| {
        out.fill(0);
        Ok(())
    };
    assert_eq!(refused(same), Cause::Exists);
    // No name is made up without the random bytes.
    let dry = &mut |_: &mut [u8; 8]| Err(io::ErrorKind::Interrupted.into());
    assert_eq!(refused(dry), Cause::Other(io::ErrorKind::Interrupted));

    // Within the process each name is the one after the last, never the same.
    let given: HashSet<Location> = (0..8)
        .map(|_| {
            disk.create_unique_blocking(folder, "part-", &mut crate::store::process_unique)
                .unwrap()
                .0
        })
        .collect();
    assert_eq!(given.len(), 8);
}

pub(super) fn a_name_below_a_folder_is_told_apart_from_it(folder: &Location) {
    let at = folder.join("shelf").join("a.bin");
    assert_eq!(
        at.strip_prefix(folder).as_deref(),
        Some(Path::new("shelf/a.bin"))
    );
    assert_eq!(folder.strip_prefix(folder).as_deref(), Some(Path::new("")));
    assert_eq!(folder.strip_prefix(&at), None);
    assert_eq!(at.strip_prefix(&folder.join("she")), None);
    let mut above = folder.clone();
    above.clone_from(&at);
    assert_eq!((&above, above.depth()), (&at, folder.depth() + 2));

    // A folder seen from below is the folder itself, in a set too.
    let kept = HashSet::from([folder.clone()]);
    let seen = at.above().unwrap().parent().unwrap();
    assert!(kept.contains(seen.key()));
    assert!(!kept.contains(at.above().unwrap().key()));
    assert_eq!((seen, seen.to_location()), (folder.view(), folder.clone()));
    assert_eq!(seen.file_name(), folder.file_name());
    assert!(at.view().lies_in(seen) && !seen.lies_in(&at));
    let climbed: Vec<Location> = at.view().ancestors().map(|at| at.to_location()).collect();
    let popped = std::iter::successors(Some(at.clone()), Location::parent);
    assert_eq!(climbed, popped.collect::<Vec<_>>());
    assert!(above.pop());
    assert_eq!(above, folder.join("shelf"));
    assert!(above.pop());
    assert_eq!(above, *folder);
    // Each step is the parent, down to a root that stays.
    let mut depth = above.depth();
    while let Some(parent) = above.parent() {
        assert!(above.pop());
        depth -= 1;
        assert_eq!((&above, above.depth()), (&parent, depth));
    }
    assert_eq!(depth, 1);
    let root = above.clone();
    assert!(!above.pop());
    assert_eq!(above, root);
}
