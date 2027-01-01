// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What cross-seed's comparison of two file trees accepts and refuses, as
// inputs to the matcher. cross-seed's rules, read from its source:
//
// - strict: src/decide.ts:150-173 (`compareFileTrees`)
// - flexible: src/decide.ts:175-197 (`compareFileTreesIgnoringNames`)
// - the order they are asked in: src/decide.ts:395-448
//
// Each case says what cross-seed answers in each mode; where Weaver answers
// otherwise on purpose, the case says why. A pairing Weaver accepts is still
// proven by reading before anything is added, which cross-seed leaves to the
// client's own check.

use weaver_server_cross_seed::matcher::{Decision, Mode, Refusal, decide};
use weaver_server_cross_seed::torrent::Torrent;

const PIECE: u64 = 16 << 10;

fn text(out: &mut Vec<u8>, text: &str) {
    out.extend_from_slice(format!("{}:{text}", text.len()).as_bytes());
}

// The torrent `name` of `files`; one of a single file named as it is lists
// no folder. Its piece hashes stand for no content: matching reads none.
fn torrent(name: &str, files: &[(&str, u64)]) -> Torrent {
    let total: u64 = files.iter().map(|(_, length)| length).sum();
    let mut out = b"d4:infod".to_vec();
    if let [(only, length)] = files
        && *only == name
    {
        out.extend_from_slice(format!("6:lengthi{length}e").as_bytes());
    } else {
        out.extend_from_slice(b"5:filesl");
        for (path, length) in files {
            out.extend_from_slice(format!("d6:lengthi{length}e4:pathl").as_bytes());
            path.split('/').for_each(|part| text(&mut out, part));
            out.extend_from_slice(b"ee");
        }
        out.push(b'e');
    }
    out.extend_from_slice(b"4:name");
    text(&mut out, name);
    out.extend_from_slice(format!("12:piece lengthi{PIECE}e6:pieces").as_bytes());
    let hashes = 20 * total.div_ceil(PIECE) as usize;
    out.extend_from_slice(format!("{hashes}:").as_bytes());
    out.resize(out.len() + hashes, 7);
    out.extend_from_slice(b"ee");
    Torrent::parse(&out).unwrap()
}

fn accepted(candidate: &Torrent, searchee: &Torrent, mode: Mode) -> bool {
    !matches!(decide(candidate, searchee, mode), Decision::Refused(_))
}

type Tree<'a> = (&'a str, &'a [(&'a str, u64)]);

struct Case<'a> {
    what: &'a str,
    candidate: Tree<'a>,
    searchee: Tree<'a>,
    // What cross-seed answers, strict then flexible. A strict match is one
    // in either mode, as cross-seed asks for it first.
    cross_seed: [bool; 2],
}

fn weaver(case: &Case<'_>) -> [bool; 2] {
    let candidate = torrent(case.candidate.0, case.candidate.1);
    let searchee = torrent(case.searchee.0, case.searchee.1);
    [Mode::Strict, Mode::Flexible].map(|mode| accepted(&candidate, &searchee, mode))
}

#[test]
fn the_rules_shared_with_cross_seed_answer_alike() {
    const HELD: &[(&str, u64)] = &[("a.mkv", 700_000), ("sub/b.srt", 9_000)];
    let cases = [
        Case {
            what: "every file under its path, listed in another order",
            candidate: ("Set", &[("sub/b.srt", 9_000), ("a.mkv", 700_000)]),
            searchee: ("Set", HELD),
            cross_seed: [true, true],
        },
        Case {
            what: "fewer files than are held",
            candidate: ("Set", &[("a.mkv", 700_000)]),
            searchee: ("Set", HELD),
            cross_seed: [true, true],
        },
        Case {
            what: "a file under another name",
            candidate: ("Set", &[("new.mkv", 700_000), ("sub/b.srt", 9_000)]),
            searchee: ("Set", HELD),
            cross_seed: [false, true],
        },
        Case {
            what: "a file in another folder",
            candidate: ("Set", &[("a.mkv", 700_000), ("b.srt", 9_000)]),
            searchee: ("Set", HELD),
            cross_seed: [false, true],
        },
        Case {
            what: "a name in another case",
            candidate: ("Set", &[("A.mkv", 700_000)]),
            searchee: ("Set", HELD),
            cross_seed: [false, true],
        },
        Case {
            what: "a file nothing held is as long as",
            candidate: ("Set", &[("a.mkv", 700_000), ("sample.mkv", 40_000)]),
            searchee: ("Set", HELD),
            cross_seed: [false, false],
        },
        Case {
            what: "the same path a byte longer",
            candidate: ("Set", &[("a.mkv", 700_001), ("sub/b.srt", 9_000)]),
            searchee: ("Set", HELD),
            cross_seed: [false, false],
        },
        Case {
            what: "two files of one length, and one held",
            candidate: ("Set", &[("a.mkv", 700_000), ("again.mkv", 700_000)]),
            searchee: ("Set", HELD),
            cross_seed: [false, false],
        },
        Case {
            what: "files of one length told apart by name in other folders",
            candidate: ("Set", &[("y/2.bin", 50_000), ("x/1.bin", 50_000)]),
            searchee: ("Set", &[("1.bin", 50_000), ("2.bin", 50_000)]),
            cross_seed: [false, true],
        },
        Case {
            what: "the last file of a length takes the last one left",
            candidate: ("Set", &[("1.bin", 50_000), ("new.bin", 50_000)]),
            searchee: ("Set", &[("1.bin", 50_000), ("2.bin", 50_000)]),
            cross_seed: [false, true],
        },
        Case {
            what: "one file under another name, in no folder",
            candidate: ("new.mkv", &[("new.mkv", 700_000)]),
            searchee: ("old.mkv", &[("old.mkv", 700_000)]),
            cross_seed: [false, true],
        },
    ];
    for case in &cases {
        assert_eq!(weaver(case), case.cross_seed, "{}", case.what);
    }
}

// Where the two answer otherwise, Weaver accepts the more: it takes no
// torrent folder for a part of a file's path, and it proves by reading what
// cross-seed would leave unmatched.
#[test]
fn what_differs_from_cross_seed_differs_on_purpose() {
    let cases = [
        // cross-seed's paths start with the torrent's folder, so a renamed
        // folder is no strict match. Weaver's do not: the folder is chosen
        // where the torrent is placed.
        (
            Case {
                what: "the same files in a folder of another name",
                candidate: ("Renamed", &[("a.mkv", 700_000)]),
                searchee: ("Set", &[("a.mkv", 700_000), ("b.srt", 9_000)]),
                cross_seed: [false, true],
            },
            [true, true],
        ),
        // The same difference, for a torrent of one file and no folder.
        (
            Case {
                what: "one file in no folder, held in one",
                candidate: ("a.mkv", &[("a.mkv", 700_000)]),
                searchee: ("Set", &[("a.mkv", 700_000), ("b.srt", 9_000)]),
                cross_seed: [false, true],
            },
            [true, true],
        ),
        // Several held files of the length and none of the name: cross-seed
        // gives up. Weaver takes one and marks the choice arbitrary, and the
        // proof reads such a file.
        (
            Case {
                what: "files of one length, all under other names",
                candidate: ("Set", &[("x.bin", 50_000), ("y.bin", 50_000)]),
                searchee: ("Set", &[("1.bin", 50_000), ("2.bin", 50_000)]),
                cross_seed: [false, false],
            },
            [false, true],
        ),
        // cross-seed pairs in the candidate's order, so its answer turns on
        // which file is listed first. Weaver pairs by path and by name over
        // the whole torrent before it takes what is left.
        (
            Case {
                what: "the renamed file listed before the one that kept its name",
                candidate: ("Set", &[("new.bin", 50_000), ("1.bin", 50_000)]),
                searchee: ("Set", &[("1.bin", 50_000), ("2.bin", 50_000)]),
                cross_seed: [false, false],
            },
            [false, true],
        ),
    ];
    for (case, answered) in &cases {
        assert_eq!(weaver(case), *answered, "{}", case.what);
        assert_ne!(case.cross_seed, *answered, "{}", case.what);
    }
}

// cross-seed's partial mode (src/decide.ts:214-238) takes a torrent short
// of files or with one of another length once enough of its pieces are held.
// Neither of the two modes here takes a length that differs or a file with
// no partner, however much of the torrent the rest is.
#[test]
fn a_difference_of_one_byte_is_no_match_in_either_mode() {
    let held = torrent("Set", &[("a.mkv", 90_000_000), ("b.srt", 9_000)]);
    let longer = torrent("Set", &[("a.mkv", 90_000_000), ("b.srt", 9_001)]);
    let more = torrent(
        "Set",
        &[("a.mkv", 90_000_000), ("b.srt", 9_000), ("c.nfo", 1)],
    );
    for mode in [Mode::Strict, Mode::Flexible] {
        assert_eq!(
            decide(&longer, &held, mode),
            Decision::Refused(Refusal::NoPartner { file: 1 })
        );
        assert_eq!(
            decide(&more, &held, mode),
            Decision::Refused(Refusal::NoPartner { file: 2 })
        );
    }
}

// The torrent itself is refused before its files are compared
// (src/decide.ts:395-397).
#[test]
fn the_torrent_itself_is_no_match_for_itself() {
    let held = || torrent("Set", &[("a.mkv", 700_000)]);
    for mode in [Mode::Strict, Mode::Flexible] {
        assert_eq!(
            decide(&held(), &held(), mode),
            Decision::Refused(Refusal::SameInfoHash)
        );
    }
}
