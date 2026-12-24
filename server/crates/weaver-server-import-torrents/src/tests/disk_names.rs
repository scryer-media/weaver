// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::{DiskMark, read_disk_name};

#[test]
fn what_was_added_on_disk_is_taken_off_and_named() {
    let names = [
        ("set/a.mkv", "set/a.mkv", DiskMark::None),
        ("a.mkv", "a.mkv", DiskMark::None),
        ("", "", DiskMark::None),
        ("set/a.mkv.!qB", "set/a.mkv", DiskMark::Unfinished),
        ("a.mkv.!QB", "a.mkv", DiskMark::Unfinished),
        ("set/.unwanted/a.mkv", "set/a.mkv", DiskMark::Unwanted),
        (".unwanted/a.mkv", "a.mkv", DiskMark::Unwanted),
        ("/set/.unwanted/a.mkv", "/set/a.mkv", DiskMark::Unwanted),
        (
            "set/.unwanted/a.mkv.!qB",
            "set/a.mkv",
            DiskMark::UnfinishedAndUnwanted,
        ),
        (
            "set\\.unwanted\\a.mkv.!qB",
            "set\\a.mkv",
            DiskMark::UnfinishedAndUnwanted,
        ),
        ("set/caf\u{e9}.!qB", "set/caf\u{e9}", DiskMark::Unfinished),
        ("\u{e9}\u{e9}\u{e9}", "\u{e9}\u{e9}\u{e9}", DiskMark::None),
    ];
    for (on_disk, path, mark) in names {
        let read = read_disk_name(on_disk);
        assert_eq!((read.path.as_str(), read.mark), (path, mark), "{on_disk}");
    }
}

#[test]
fn only_what_was_added_counts() {
    for path in [
        // A folder of the torrent, not the one right above the file.
        ".unwanted/set/a.mkv",
        "set/my.unwanted/a.mkv",
        "set/.Unwanted/a.mkv",
        "set/.unwanted",
        "set.!qB/a.mkv",
        // Nothing would be left of the name.
        "set/.!qB",
        "a.!qB.mkv",
    ] {
        let read = read_disk_name(path);
        assert_eq!((read.path.as_str(), read.mark), (path, DiskMark::None));
    }
}
