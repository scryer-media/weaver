// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Torrents made of files written for the test, matched and proven against
// one another. The searchee's files are read from memory, each read counted.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;

use weaver_torrent::create::{HashRun, NoHints, Stop, finish, hash, list_source, plan};
use weaver_torrent::storage::ReadTurns;
use weaver_torrent::{SourceReads, TorrentFormat, TorrentMeta};

use crate::lookup::{Found, GROUP_BYTES, MAX_EXAMINED, Metainfos, Searchees, find, groups};
use crate::matcher::{Decision, Mode, Pair, Pairing, Refusal as NoMatch, Tie, decide};
use crate::prover::{
    self, Checked, MOST_TRIES, Proof, ReadCause, Refusal, SPREAD, SearcheeFiles, SearcheeState,
};
use crate::torrent::Torrent;

const PIECE: usize = 16 << 10;

type Content = BTreeMap<String, Vec<u8>>;

// `length` bytes unlike those of any other `seed`, no two pieces alike.
fn bytes(seed: u8, length: usize) -> Vec<u8> {
    let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (u64::from(seed) + 1).wrapping_mul(0x0123_4567_89ab);
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

fn content(files: &[(&str, Vec<u8>)]) -> Content {
    files
        .iter()
        .map(|(path, bytes)| ((*path).to_owned(), bytes.clone()))
        .collect()
}

// The torrent of `content` in a folder named `name`.
fn torrent(name: &str, content: &Content, format: TorrentFormat, piece: usize) -> Torrent {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join(name);
    for (path, bytes) in content {
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    let listing = list_source(&root, false).unwrap();
    let plan = plan(&listing, format, Some(piece as u32)).unwrap();
    let hashes = hash(
        &listing,
        &plan,
        &HashRun {
            threads: 1,
            reads: SourceReads::InOrder,
            read_turns: ReadTurns::private(),
            progress: &AtomicU64::new(0),
            stop: &Stop::new(),
            hints: &NoHints,
        },
    )
    .unwrap();
    let made = finish(&listing, &plan, &TorrentMeta::default(), &hashes).unwrap();
    Torrent::parse(&made.torrent_bytes()).unwrap()
}

// A searchee's files as they are on its disk.
struct Disk {
    files: Vec<Option<Vec<u8>>>,
    reads: Cell<usize>,
    // The largest read, which stays within what was offered.
    largest: Cell<usize>,
    at_once: usize,
}

impl Disk {
    fn of(torrent: &Torrent, content: &Content) -> Self {
        Self {
            files: torrent
                .files()
                .iter()
                .map(|file| content.get(&file.path).cloned())
                .collect(),
            reads: Cell::new(0),
            largest: Cell::new(0),
            at_once: 1 << 20,
        }
    }
}

impl SearcheeFiles for Disk {
    fn read(&self, file: u32, offset: u64, out: &mut [u8]) -> Result<(), ReadCause> {
        self.reads.set(self.reads.get() + 1);
        self.largest.set(self.largest.get().max(out.len()));
        let bytes = self.files[file as usize]
            .as_ref()
            .ok_or(ReadCause::Missing)?;
        let from = bytes
            .get(offset as usize..offset as usize + out.len())
            .ok_or(ReadCause::Truncated)?;
        out.copy_from_slice(from);
        Ok(())
    }

    fn read_bytes(&self) -> usize {
        self.at_once
    }
}

fn index(torrent: &Torrent, path: &str) -> u32 {
    torrent
        .files()
        .iter()
        .position(|file| file.path == path)
        .unwrap() as u32
}

// The searchee paths each candidate path was paired with, and the tie.
fn named<'a>(
    candidate: &'a Torrent,
    searchee: &'a Torrent,
    pairing: &Pairing,
) -> Vec<(&'a str, &'a str, Option<Tie>)> {
    pairing
        .pairs()
        .iter()
        .map(|pair| {
            (
                candidate.files()[pair.candidate as usize].path.as_str(),
                searchee.files()[pair.searchee as usize].path.as_str(),
                pair.tie,
            )
        })
        .collect()
}

fn by_length(candidate: &Torrent, searchee: &Torrent) -> Pairing {
    match decide(candidate, searchee, Mode::Flexible) {
        Decision::MatchedByLength(pairing) => pairing,
        other => panic!("{other:?}"),
    }
}

fn exactly(candidate: &Torrent, searchee: &Torrent) -> Pairing {
    match decide(candidate, searchee, Mode::Flexible) {
        Decision::MatchedExactly(pairing) => pairing,
        other => panic!("{other:?}"),
    }
}

const DONE: SearcheeState = SearcheeState::Complete;

// What proves `pairing`, the searchee checked as the engine does.
fn prove(
    candidate: &Torrent,
    searchee: &Torrent,
    pairing: &Pairing,
    state: SearcheeState,
    disk: &Disk,
) -> Result<Proof, Refusal> {
    let checked = Checked::by_engine(searchee);
    prover::prove(candidate, searchee, pairing, state, &checked, disk).map(|(proof, _)| proof)
}

#[test]
fn a_subset_is_matched_exactly_and_proven() {
    let all = content(&[
        ("e1.mkv", bytes(1, 100_000)),
        ("e2.mkv", bytes(2, 120_000)),
        ("e3.mkv", bytes(3, 90_000)),
    ]);
    let mut one = all.clone();
    one.retain(|path, _| path == "e2.mkv");
    let searchee = torrent("pack", &all, TorrentFormat::V1, PIECE);
    let candidate = torrent("single", &one, TorrentFormat::V1, PIECE);
    for mode in [Mode::Strict, Mode::Flexible] {
        let Decision::MatchedExactly(pairing) = decide(&candidate, &searchee, mode) else {
            panic!("{mode:?}");
        };
        assert_eq!(
            named(&candidate, &searchee, &pairing),
            [("e2.mkv", "e2.mkv", None)]
        );
        // Seven whole pieces and the rest, every one read.
        let disk = Disk::of(&searchee, &all);
        assert_eq!(
            prove(&candidate, &searchee, &pairing, DONE, &disk),
            Ok(Proof::ByReading { pieces: 8 })
        );
    }
    // The other way round two files have no partner.
    assert_eq!(
        decide(&searchee, &candidate, Mode::Flexible),
        Decision::Refused(NoMatch::NoPartner { file: 0 })
    );
}

#[test]
fn renamed_files_match_by_length_and_not_strictly() {
    let here = content(&[("a.mkv", bytes(1, 100_000)), ("b.nfo", bytes(2, 700))]);
    let renamed = content(&[
        ("Show/one.mkv", bytes(1, 100_000)),
        ("Show/z.nfo", bytes(2, 700)),
    ]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent("there", &renamed, TorrentFormat::V1, 2 * PIECE);
    let pairing = by_length(&candidate, &searchee);
    assert_eq!(
        named(&candidate, &searchee, &pairing),
        [
            ("Show/one.mkv", "a.mkv", None),
            ("Show/z.nfo", "b.nfo", None)
        ]
    );
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &pairing,
            DONE,
            &Disk::of(&searchee, &here)
        ),
        Ok(Proof::ByReading { pieces: 4 })
    );
    assert_eq!(
        decide(&candidate, &searchee, Mode::Strict),
        Decision::Refused(NoMatch::NoPartner { file: 0 })
    );
}

#[test]
fn lengths_match_exactly_or_not_at_all() {
    let searchee = torrent(
        "a",
        &content(&[("a", bytes(1, 50_000))]),
        TorrentFormat::V1,
        PIECE,
    );
    let candidate = torrent(
        "b",
        &content(&[("a", bytes(1, 50_001))]),
        TorrentFormat::V1,
        PIECE,
    );
    for mode in [Mode::Strict, Mode::Flexible] {
        assert_eq!(
            decide(&candidate, &searchee, mode),
            Decision::Refused(NoMatch::NoPartner { file: 0 })
        );
        assert_eq!(
            decide(&searchee, &searchee, mode),
            Decision::Refused(NoMatch::SameInfoHash)
        );
    }
}

// A film and its sample, of which another torrent here lacks the notes.
fn film_with_notes(notes: usize) -> (Content, Content) {
    let whole = content(&[
        ("film.mkv", bytes(1, 1_000_000)),
        ("notes.nfo", bytes(2, notes)),
        ("sample.mkv", bytes(3, 100_000)),
    ]);
    let mut held = whole.clone();
    held.remove("notes.nfo");
    (whole, held)
}

const PARTIAL: Mode = Mode::Partial {
    most_missing_percent: 2,
};

fn partly(candidate: &Torrent, searchee: &Torrent) -> Pairing {
    match decide(candidate, searchee, PARTIAL) {
        Decision::MatchedPartly(pairing) => pairing,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_small_file_may_be_missing_from_a_partial_match_alone() {
    let (whole, held) = film_with_notes(700);
    let searchee = torrent("here", &held, TorrentFormat::V1, PIECE);
    let candidate = torrent("there", &whole, TorrentFormat::V1, PIECE);
    let notes = index(&candidate, "notes.nfo");
    let pairing = partly(&candidate, &searchee);
    assert_eq!(
        named(&candidate, &searchee, &pairing),
        [
            ("film.mkv", "film.mkv", None),
            ("sample.mkv", "sample.mkv", None),
        ]
    );
    assert_eq!(pairing.missing(), [notes]);
    // The notes lie in one piece, between the film's end and the sample.
    assert_eq!(pairing.left(&candidate), PIECE as u64);
    for mode in [Mode::Strict, Mode::Flexible] {
        assert_eq!(
            decide(&candidate, &searchee, mode),
            Decision::Refused(NoMatch::NoPartner { file: notes })
        );
    }
    // Nothing missing is a match as any other.
    assert!(matches!(
        decide(&searchee, &candidate, PARTIAL),
        Decision::MatchedExactly(pairing) if pairing.missing().is_empty()
    ));
}

#[test]
fn a_partial_match_is_refused_over_its_bound() {
    let decided = |notes: u64, most_missing_percent| {
        let (whole, held) = film_with_notes(notes as usize);
        decide(
            &torrent("there", &whole, TorrentFormat::V1, PIECE),
            &torrent("here", &held, TorrentFormat::V1, PIECE),
            Mode::Partial {
                most_missing_percent,
            },
        )
    };
    for percent in [0, 2, 10] {
        // So many hundredths of the whole, to the byte, and one byte more.
        let at_bound = 1_100_000 * u64::from(percent) / (100 - u64::from(percent));
        if at_bound > 0 {
            assert!(matches!(
                decided(at_bound, percent),
                Decision::MatchedPartly(_)
            ));
        }
        assert_eq!(
            decided(at_bound + 1, percent),
            Decision::Refused(NoMatch::TooMuchMissing {
                missing: at_bound + 1,
                total: 1_100_000 + at_bound + 1,
            })
        );
    }
}

#[test]
fn a_partial_match_pairs_a_file_at_least() {
    let of = |seed, length| {
        torrent(
            "a",
            &content(&[("a", bytes(seed, length))]),
            TorrentFormat::V1,
            PIECE,
        )
    };
    assert_eq!(
        decide(&of(1, 50_000), &of(2, 60_000), PARTIAL),
        Decision::Refused(NoMatch::NothingPaired)
    );
}

// The piece the notes lie in is not whole here, and no hash of it is known
// to anyone: every other is read as in a full match.
#[test]
fn a_piece_a_missing_file_has_bytes_in_is_never_read() {
    let (whole, held) = film_with_notes(700);
    let searchee = torrent("here", &held, TorrentFormat::V1, PIECE);
    let candidate = torrent("there", &whole, TorrentFormat::V1, PIECE);
    let mut pairing = partly(&candidate, &searchee);
    // Read whole, as for a tie.
    for pair in &mut pairing.pairs {
        pair.tie = Some(Tie::ByName);
    }
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &pairing,
            DONE,
            &Disk::of(&searchee, &held)
        ),
        Ok(Proof::ByReading {
            pieces: candidate.piece_count() as u32 - 1
        })
    );
    // One whose only piece is shared with a missing file proves nothing.
    let whole = content(&[("a.nfo", bytes(1, PIECE - 20)), ("b.nfo", bytes(2, 10))]);
    let mut shifted = whole.clone();
    shifted.insert("0.nfo".into(), bytes(3, 10));
    let searchee = torrent("here", &whole, TorrentFormat::V1, PIECE);
    let candidate = torrent("there", &shifted, TorrentFormat::V1, PIECE);
    let pairing = partly(&candidate, &searchee);
    assert_eq!(pairing.left(&candidate), PIECE as u64);
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &pairing,
            DONE,
            &Disk::of(&searchee, &whole)
        ),
        Err(Refusal::Unproven)
    );
}

#[test]
fn what_is_left_counts_a_piece_once() {
    let mut held = content(&[("film.mkv", bytes(1, 1_000_000))]);
    let searchee = torrent("here", &held, TorrentFormat::Hybrid, PIECE);
    held.insert("x/1.nfo".into(), bytes(2, 100));
    held.insert("x/2.nfo".into(), bytes(3, 200));
    let left = |format| {
        let candidate = torrent("there", &held, format, PIECE);
        partly(&candidate, &searchee).left(&candidate)
    };
    // Both in the piece the film ends in.
    let v1 = 1_000_300 - 1_000_000 / PIECE as u64 * PIECE as u64;
    assert_eq!(left(TorrentFormat::V1), v1);
    assert_eq!(left(TorrentFormat::V2), 300);
}

// Files are given out by path, then by name, then as they come, and a file
// one names is never given to another before it. A path names one file alone,
// so nothing was chosen there.
#[test]
fn a_length_tie_is_settled_by_name_first() {
    let searchee = torrent(
        "here",
        &content(&[
            ("a.bin", bytes(1, 40_000)),
            ("b.bin", bytes(2, 40_000)),
            ("c.bin", bytes(3, 40_000)),
            ("only", bytes(4, 10)),
        ]),
        TorrentFormat::V1,
        PIECE,
    );
    let candidate = torrent(
        "there",
        &content(&[
            ("0.bin", bytes(3, 40_000)),
            ("b.bin", bytes(2, 40_000)),
            ("sub/a.bin", bytes(1, 40_000)),
            ("sub/other", bytes(4, 10)),
        ]),
        TorrentFormat::V1,
        PIECE,
    );
    assert_eq!(
        named(&candidate, &searchee, &by_length(&candidate, &searchee)),
        [
            ("0.bin", "c.bin", Some(Tie::Arbitrary)),
            ("b.bin", "b.bin", None),
            ("sub/a.bin", "a.bin", Some(Tie::ByName)),
            ("sub/other", "only", None),
        ]
    );
    // Two candidate files, one of the length: the second has none left.
    let two = torrent(
        "two",
        &content(&[("x", bytes(8, 10)), ("y", bytes(9, 10))]),
        TorrentFormat::V1,
        PIECE,
    );
    assert_eq!(
        decide(&two, &searchee, Mode::Flexible),
        Decision::Refused(NoMatch::NoPartner { file: 1 })
    );
}

// A name is the same one whatever its case and its accents, so a file is not
// given another of its length that comes before the one it names.
#[test]
fn a_name_settles_a_length_tie_whatever_its_case_and_accents() {
    let searchee = torrent(
        "here",
        &content(&[
            ("debian-12.iso", bytes(1, 40_000)),
            ("ubuntu-24.04.iso", bytes(2, 40_000)),
            ("notes.txt", bytes(3, 20_000)),
            ("résumé.txt", bytes(4, 20_000)),
        ]),
        TorrentFormat::V1,
        PIECE,
    );
    let candidate = torrent(
        "there",
        &content(&[
            ("Resume.txt", bytes(4, 20_000)),
            ("Ubuntu-24.04.ISO", bytes(2, 40_000)),
        ]),
        TorrentFormat::V1,
        PIECE,
    );
    assert_eq!(
        named(&candidate, &searchee, &by_length(&candidate, &searchee)),
        [
            ("Resume.txt", "résumé.txt", Some(Tie::ByName)),
            ("Ubuntu-24.04.ISO", "ubuntu-24.04.iso", Some(Tie::ByName)),
        ]
    );
    // One named exactly is not given to a name that is only alike, though
    // that asks first, nor is its twin given in its place.
    let twins = torrent(
        "twins",
        &content(&[
            ("1/Ubuntu.iso", bytes(5, 40_000)),
            ("2/ubuntu.iso", bytes(6, 40_000)),
        ]),
        TorrentFormat::V1,
        PIECE,
    );
    let exact = torrent(
        "exact",
        &content(&[("ubuntu.iso", bytes(6, 40_000))]),
        TorrentFormat::V1,
        PIECE,
    );
    assert_eq!(
        named(&exact, &twins, &by_length(&exact, &twins)),
        [("ubuntu.iso", "2/ubuntu.iso", Some(Tie::ByName))]
    );
    let both = torrent(
        "both",
        &content(&[
            ("a/UBUNTU.iso", bytes(5, 40_000)),
            ("b/ubuntu.iso", bytes(6, 40_000)),
        ]),
        TorrentFormat::V1,
        PIECE,
    );
    assert_eq!(
        named(&both, &twins, &by_length(&both, &twins)),
        [
            ("a/UBUNTU.iso", "1/Ubuntu.iso", Some(Tie::ByName)),
            ("b/ubuntu.iso", "2/ubuntu.iso", Some(Tie::ByName)),
        ]
    );
}

// A v2 root names the bytes themselves, so it pairs files before a path does,
// and leaves no tie.
#[test]
fn files_of_one_root_are_paired_before_those_of_one_path() {
    let (first, second) = (bytes(1, 40_000), bytes(2, 40_000));
    let here = content(&[("a.bin", first.clone()), ("b.bin", second.clone())]);
    let searchee = torrent("here", &here, TorrentFormat::Hybrid, PIECE);
    let candidate = torrent(
        "there",
        &content(&[("a.bin", second), ("c.bin", first)]),
        TorrentFormat::V2,
        2 * PIECE,
    );
    let pairing = by_length(&candidate, &searchee);
    assert_eq!(
        named(&candidate, &searchee, &pairing),
        [("a.bin", "b.bin", None), ("c.bin", "a.bin", None)]
    );
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &pairing,
            DONE,
            &Disk::of(&searchee, &here)
        ),
        Ok(Proof::ByRoot)
    );
}

// Volumes of one length under their own paths are chosen between by nothing,
// so they are not read whole: the ends of each, and a few pieces more.
#[test]
fn volumes_of_one_length_and_the_same_paths_are_not_read_whole() {
    let here: Content = (0..4)
        .map(|n| (format!("x.r{n:02}"), bytes(n, 40 * PIECE)))
        .collect();
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent("there", &here, TorrentFormat::V1, 2 * PIECE);
    let pairing = exactly(&candidate, &searchee);
    assert!(pairing.pairs().iter().all(|pair| pair.tie.is_none()));
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &pairing,
            DONE,
            &Disk::of(&searchee, &here),
        ),
        Ok(Proof::ByReading {
            pieces: 2 * 4 + SPREAD as u32
        })
    );
}

// However many files a candidate has, the pieces read are two of each at
// most, and `SPREAD` more.
#[test]
fn a_candidate_of_a_thousand_files_is_read_at_their_ends() {
    let mut here: Content = (0..999u32)
        .map(|n| (format!("s/{n:03}.nfo"), bytes(n as u8, 100 + n as usize)))
        .collect();
    here.insert("film.mkv".into(), bytes(7, 1200 * PIECE));
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent("there", &here, TorrentFormat::V1, 2 * PIECE);
    let small = here.len() as u32 - 1;
    let of_small = (small * 100 + small * (small - 1) / 2).div_ceil(2 * PIECE as u32) + 1;
    let Ok(Proof::ByReading { pieces }) = prove(
        &candidate,
        &searchee,
        &exactly(&candidate, &searchee),
        DONE,
        &Disk::of(&searchee, &here),
    ) else {
        panic!("the files are the same");
    };
    assert!(pieces <= 2 + of_small + SPREAD as u32, "{pieces}");
    assert!(pieces <= 2 * here.len() as u32 + SPREAD as u32);
}

// A small file that differs is found wherever it lies, whatever proves the
// files beside it.
#[test]
fn a_small_file_that_differs_is_found() {
    let (film, notes) = (bytes(1, 60 * PIECE), bytes(2, 700));
    let tail = bytes(3, 40 * PIECE);
    // The small file last, in the torrent's short last piece; between two
    // others; and last after two others, of the same piece length.
    let last = content(&[("a.mkv", film.clone()), ("b.nfo", notes.clone())]);
    let between = content(&[
        ("a.mkv", film.clone()),
        ("b.nfo", notes.clone()),
        ("c.mkv", tail.clone()),
    ]);
    let after = content(&[("a.mkv", film), ("b.mkv", tail), ("z.nfo", notes)]);
    for (here, small, piece, at) in [
        (&last, "b.nfo", 2 * PIECE, 30),
        (&between, "b.nfo", PIECE, 60),
        (&after, "z.nfo", PIECE, 100),
    ] {
        let searchee = torrent("here", here, TorrentFormat::V1, PIECE);
        let same = torrent("same", here, TorrentFormat::V1, piece);
        let disk = Disk::of(&searchee, here);
        assert!(
            prove(&same, &searchee, &exactly(&same, &searchee), DONE, &disk).is_ok(),
            "{small}"
        );
        let mut there = here.clone();
        there.insert(small.to_owned(), bytes(9, 700));
        let differs = torrent("there", &there, TorrentFormat::V1, piece);
        assert_eq!(
            prove(
                &differs,
                &searchee,
                &exactly(&differs, &searchee),
                DONE,
                &disk
            ),
            Err(Refusal::Mismatch { piece: at }),
            "{small}"
        );
    }
}

// A name two files share under two folders settles nothing between them.
#[test]
fn a_name_several_files_have_leaves_the_tie_arbitrary() {
    let searchee = torrent(
        "here",
        &content(&[
            ("one/x.bin", bytes(1, 40_000)),
            ("two/x.bin", bytes(2, 40_000)),
        ]),
        TorrentFormat::V1,
        PIECE,
    );
    let candidate = torrent(
        "there",
        &content(&[("x.bin", bytes(2, 40_000))]),
        TorrentFormat::V1,
        PIECE,
    );
    assert_eq!(
        named(&candidate, &searchee, &by_length(&candidate, &searchee)),
        [("x.bin", "one/x.bin", Some(Tie::Arbitrary))]
    );
}

// Two files of one length: where the pairing took the wrong one, the other
// is tried, and proven with every piece read. The pairing it is proven in is
// the one with it.
#[test]
fn a_wrong_choice_between_files_of_one_length_is_put_right() {
    let length = 40 * PIECE;
    let here = content(&[("a.bin", bytes(1, length)), ("b.bin", bytes(2, length))]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    // Cut at another piece length, so only reading can tell.
    let candidate = torrent(
        "there",
        &content(&[("x.bin", bytes(2, length))]),
        TorrentFormat::V1,
        2 * PIECE,
    );
    let disk = Disk::of(&searchee, &here);
    let wrong = by_length(&candidate, &searchee);
    assert_eq!(
        named(&candidate, &searchee, &wrong),
        [("x.bin", "a.bin", Some(Tie::Arbitrary))]
    );
    let right = Pairing {
        pairs: vec![Pair {
            candidate: 0,
            searchee: index(&searchee, "b.bin"),
            tie: Some(Tie::Arbitrary),
        }],
        missing: Vec::new(),
    };
    let checked = Checked::by_engine(&searchee);
    for pairing in [&wrong, &right] {
        assert_eq!(
            prover::prove(&candidate, &searchee, pairing, DONE, &checked, &disk),
            Ok((Proof::ByReading { pieces: 20 }, right.clone()))
        );
    }
    // With the tie settled, a byte wrong in any piece is found.
    for piece in 0..20 {
        let mut flipped = Disk::of(&searchee, &here);
        let file = flipped.files[index(&searchee, "b.bin") as usize]
            .as_mut()
            .unwrap();
        file[piece * 2 * PIECE + 5] ^= 1;
        assert_eq!(
            prove(&candidate, &searchee, &right, DONE, &flipped),
            Err(Refusal::Mismatch {
                piece: piece as u32
            })
        );
    }
}

// Files that change places are both read again, and one whose first pieces
// are another's too is told from it by a later one.
#[test]
fn files_of_one_length_take_each_others_place() {
    let length = 6 * PIECE;
    let mut like_one = bytes(1, length);
    like_one[5 * PIECE] ^= 1;
    let here = content(&[
        ("a.bin", bytes(1, length)),
        ("b.bin", bytes(2, length)),
        ("c.bin", like_one.clone()),
    ]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent(
        "there",
        &content(&[
            ("x.bin", like_one),
            ("y.bin", bytes(1, length)),
            ("z.bin", bytes(2, length)),
        ]),
        TorrentFormat::V1,
        2 * PIECE,
    );
    let pairing = by_length(&candidate, &searchee);
    let (proof, pairing) = prover::prove(
        &candidate,
        &searchee,
        &pairing,
        DONE,
        &Checked::by_engine(&searchee),
        &Disk::of(&searchee, &here),
    )
    .unwrap();
    assert_eq!(proof, Proof::ByReading { pieces: 9 });
    let tie = Some(Tie::Arbitrary);
    assert_eq!(
        named(&candidate, &searchee, &pairing),
        [
            ("x.bin", "c.bin", tie),
            ("y.bin", "a.bin", tie),
            ("z.bin", "b.bin", tie)
        ]
    );
}

// Eight others are tried and no more, by reading and by the hashes alike,
// though the tenth is the one.
#[test]
fn no_more_than_eight_other_files_are_tried() {
    let here: Content = (0..12)
        .map(|n| (format!("{n:02}.bin"), bytes(n, 2 * PIECE)))
        .collect();
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let of = |n: usize, piece| {
        torrent(
            "there",
            &content(&[("x.bin", bytes(n as u8, 2 * PIECE))]),
            TorrentFormat::V1,
            piece,
        )
    };
    for piece in [PIECE, 2 * PIECE] {
        let disk = Disk::of(&searchee, &here);
        let nearest = of(MOST_TRIES, piece);
        assert!(
            prove(
                &nearest,
                &searchee,
                &by_length(&nearest, &searchee),
                DONE,
                &disk
            )
            .is_ok()
        );
        let farther = of(MOST_TRIES + 1, piece);
        let disk = Disk::of(&searchee, &here);
        assert_eq!(
            prove(
                &farther,
                &searchee,
                &by_length(&farther, &searchee),
                DONE,
                &disk
            ),
            Err(Refusal::Mismatch { piece: 0 })
        );
        let reads = if piece == PIECE { 0 } else { 1 + MOST_TRIES };
        assert_eq!(disk.reads.get(), reads);
    }
}

// Of forty-one pieces the two at the ends are read and eight between. A byte
// that differs in one of those is found; in any other it is not, which is
// the limit of not reading all.
#[test]
fn a_flipped_byte_is_found_in_a_piece_read_only() {
    let here = content(&[("a.bin", bytes(1, 80 * PIECE + 100))]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent(
        "there",
        &content(&[("x.bin", bytes(1, 80 * PIECE + 100))]),
        TorrentFormat::V1,
        2 * PIECE,
    );
    let pairing = by_length(&candidate, &searchee);
    let mut found = Vec::new();
    for piece in 0..41 {
        let mut disk = Disk::of(&searchee, &here);
        disk.files[0].as_mut().unwrap()[piece * 2 * PIECE + 77] ^= 0x80;
        match prove(&candidate, &searchee, &pairing, DONE, &disk) {
            Err(Refusal::Mismatch { piece: at }) => {
                assert_eq!(at as usize, piece);
                found.push(piece);
            }
            Ok(Proof::ByReading { pieces }) => assert_eq!(pieces as usize, 2 + SPREAD),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(found, [0, 1, 6, 11, 17, 22, 28, 33, 39, 40]);
}

// A torrent of both formats was checked by one kind of its hashes: the other
// kind is only what its metainfo says, here of other bytes.
#[test]
fn hashes_a_searchee_was_not_checked_by_prove_nothing() {
    let (own, others) = (bytes(1, 5 * PIECE), bytes(2, 5 * PIECE));
    let here = content(&[("a.bin", own)]);
    let claimed = content(&[("a.bin", others)]);
    let hybrid = |content| torrent("here", content, TorrentFormat::Hybrid, PIECE);
    let (mut by_v2, mut by_v1) = (hybrid(&here), hybrid(&here));
    let claims = hybrid(&claimed);
    // Its layers are there, so its v1 hashes were never looked at.
    by_v2.v1 = claims.v1.clone();
    // They are not, so nor was its root.
    by_v1.files[0].root = claims.files[0].root;
    by_v1.layers = Vec::new();
    for (searchee, format) in [(&by_v2, TorrentFormat::V1), (&by_v1, TorrentFormat::V2)] {
        let disk = Disk::of(searchee, &here);
        let wrong = torrent("there", &claimed, format, PIECE);
        assert_eq!(
            prove(&wrong, searchee, &exactly(&wrong, searchee), DONE, &disk),
            Err(Refusal::Mismatch { piece: 0 }),
            "{format:?}"
        );
        assert_ne!(disk.reads.get(), 0);
        // Nor do they refuse what the files hold.
        let right = torrent("there", &here, format, PIECE);
        assert_eq!(
            prove(&right, searchee, &exactly(&right, searchee), DONE, &disk),
            Ok(Proof::ByReading { pieces: 5 }),
            "{format:?}"
        );
    }
}

#[test]
fn a_v2_pair_of_one_root_is_proven_with_no_read() {
    let here = content(&[("a.bin", bytes(1, 100_000)), ("b.bin", bytes(2, 90))]);
    let renamed = content(&[("x.bin", bytes(1, 100_000)), ("y.bin", bytes(2, 90))]);
    // A root does not depend on the piece length, nor on whether the torrent
    // has v1 hashes too.
    let searchee = torrent("here", &here, TorrentFormat::Hybrid, PIECE);
    let candidate = torrent("there", &renamed, TorrentFormat::V2, 4 * PIECE);
    let disk = Disk::of(&searchee, &here);
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &by_length(&candidate, &searchee),
            DONE,
            &disk
        ),
        Ok(Proof::ByRoot)
    );
    assert_eq!(disk.reads.get(), 0);

    // Two roots that differ are two files, known with no read either.
    let other = torrent(
        "other",
        &content(&[("x.bin", bytes(3, 100_000)), ("y.bin", bytes(2, 90))]),
        TorrentFormat::V2,
        PIECE,
    );
    assert_eq!(
        prove(
            &other,
            &searchee,
            &by_length(&other, &searchee),
            DONE,
            &disk
        ),
        Err(Refusal::RootsDiffer { file: 0 })
    );
    assert_eq!(disk.reads.get(), 0);
}

#[test]
fn an_aligned_v1_pair_is_proven_with_no_read() {
    // `b.bin` starts on a piece in both, though not on the same one.
    let here = content(&[
        ("a.bin", bytes(1, 3 * PIECE)),
        ("b.bin", bytes(2, 5 * PIECE + 9)),
    ]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent(
        "there",
        &content(&[("x.bin", bytes(2, 5 * PIECE + 9))]),
        TorrentFormat::V1,
        PIECE,
    );
    let disk = Disk::of(&searchee, &here);
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &by_length(&candidate, &searchee),
            DONE,
            &disk
        ),
        Ok(Proof::ByPieceHashes)
    );
    // One that differs in a piece is refused by the hashes as well.
    let mut wrong = bytes(2, 5 * PIECE + 9);
    wrong[3 * PIECE] ^= 1;
    let wrong = torrent(
        "wrong",
        &content(&[("x.bin", wrong)]),
        TorrentFormat::V1,
        PIECE,
    );
    assert_eq!(
        prove(
            &wrong,
            &searchee,
            &by_length(&wrong, &searchee),
            DONE,
            &disk
        ),
        Err(Refusal::Mismatch { piece: 3 })
    );
    assert_eq!(disk.reads.get(), 0);
}

// The piece at the end of an aligned file may hold the start of another
// file: hashes that differ there say nothing, and the file is read.
#[test]
fn an_aligned_file_whose_end_shares_a_piece_is_read() {
    let here = content(&[
        ("a.bin", bytes(1, 3 * PIECE + 50)),
        ("b.bin", bytes(2, PIECE)),
    ]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent(
        "there",
        &content(&[("x.bin", bytes(1, 3 * PIECE + 50))]),
        TorrentFormat::V1,
        PIECE,
    );
    let disk = Disk::of(&searchee, &here);
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &by_length(&candidate, &searchee),
            DONE,
            &disk
        ),
        Ok(Proof::ByReading { pieces: 4 })
    );
}

// All there is of the candidate is its short last piece.
#[test]
fn a_file_of_less_than_a_piece_is_read() {
    let here = content(&[("a.nfo", bytes(1, 900)), ("b.bin", bytes(2, 3 * PIECE))]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    for format in [TorrentFormat::V1, TorrentFormat::V2] {
        for (seed, proven) in [
            (1, Ok(Proof::ByReading { pieces: 1 })),
            (5, Err(Refusal::Mismatch { piece: 0 })),
        ] {
            let candidate = torrent(
                "there",
                &content(&[("x.nfo", bytes(seed, 900))]),
                format,
                2 * PIECE,
            );
            let disk = Disk::of(&searchee, &here);
            assert_eq!(
                prove(
                    &candidate,
                    &searchee,
                    &by_length(&candidate, &searchee),
                    DONE,
                    &disk
                ),
                proven
            );
        }
    }
}

// A file whose piece hashes the metainfo leaves out has nothing to be proven
// by, tie or not, whatever is proven of the files beside it.
#[test]
fn a_file_no_piece_can_be_checked_of_is_unproven() {
    let here = content(&[
        ("a.bin", bytes(1, 4 * PIECE)),
        ("b.bin", bytes(2, 3 * PIECE)),
    ]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let mut candidate = torrent("there", &here, TorrentFormat::V2, PIECE);
    candidate.layers[1] = None;
    let pairing = exactly(&candidate, &searchee);
    assert!(pairing.pairs().iter().all(|pair| pair.tie.is_none()));
    let disk = Disk::of(&searchee, &here);
    assert_eq!(
        prove(&candidate, &searchee, &pairing, DONE, &disk),
        Err(Refusal::Unproven)
    );
    assert_eq!(disk.reads.get(), 0);
}

#[test]
fn a_file_missing_or_short_on_disk_is_refused_by_name() {
    let here = content(&[("a.bin", bytes(1, 9)), ("b.bin", bytes(2, 6 * PIECE))]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent(
        "there",
        &content(&[("x.bin", bytes(2, 6 * PIECE))]),
        TorrentFormat::V1,
        PIECE,
    );
    let pairing = by_length(&candidate, &searchee);
    let mut disk = Disk::of(&searchee, &here);
    disk.files[1] = None;
    assert_eq!(
        prove(&candidate, &searchee, &pairing, DONE, &disk),
        Err(Refusal::FileMissing { file: 1 })
    );
    disk.files[1] = Some(bytes(2, 6 * PIECE - 1));
    assert_eq!(
        prove(&candidate, &searchee, &pairing, DONE, &disk),
        Err(Refusal::Read {
            file: 1,
            cause: ReadCause::Truncated
        })
    );
}

// Neither its hashes nor its files say anything of a searchee that has not
// checked them.
#[test]
fn a_searchee_not_whole_and_checked_proves_nothing() {
    let here = content(&[("a.bin", bytes(1, 100_000))]);
    let searchee = torrent("here", &here, TorrentFormat::Hybrid, PIECE);
    let candidate = torrent("there", &here, TorrentFormat::V2, PIECE);
    let pairing = exactly(&candidate, &searchee);
    let disk = Disk::of(&searchee, &here);
    for (state, refusal) in [
        (SearcheeState::SeedModeUnchecked, Refusal::SeedModeUnchecked),
        (SearcheeState::Incomplete, Refusal::Incomplete),
    ] {
        assert_eq!(
            prove(&candidate, &searchee, &pairing, state, &disk),
            Err(refusal)
        );
    }
    assert_eq!(disk.reads.get(), 0);
}

// A candidate of both formats is proven by the hashes the engine checks it
// by: its v2 ones, and a file's v1 ones only where its layer is left out.
#[test]
fn a_hybrid_is_proven_by_the_hashes_the_engine_goes_by() {
    let here = content(&[("a.bin", bytes(1, 5 * PIECE)), ("b.bin", bytes(3, 70))]);
    let others = content(&[("a.bin", bytes(2, 5 * PIECE)), ("b.bin", bytes(4, 70))]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let disk = Disk::of(&searchee, &here);
    let hybrid = |content| torrent("there", content, TorrentFormat::Hybrid, PIECE);
    let proven = |candidate: &Torrent| {
        prove(
            candidate,
            &searchee,
            &exactly(candidate, &searchee),
            DONE,
            &disk,
        )
    };
    let (ours, theirs) = (hybrid(&here), hybrid(&others));
    // Its v1 hashes are of the files held, its v2 ones of others.
    let by_v1 = Torrent {
        v1: ours.v1.clone(),
        ..theirs.clone()
    };
    assert_eq!(proven(&by_v1), Err(Refusal::Mismatch { piece: 0 }));
    // The other way about.
    let by_v2 = Torrent {
        v1: theirs.v1,
        ..ours
    };
    assert_eq!(proven(&by_v2), Ok(Proof::ByReading { pieces: 6 }));
    // Without the layer of its first file, that one goes by v1.
    let mut mixed = by_v2;
    mixed.layers = Vec::new();
    assert_eq!(proven(&mixed), Err(Refusal::Mismatch { piece: 0 }));
}

// A metainfo that has fewer hashes than its files have pieces proves
// nothing.
#[test]
fn a_piece_with_no_hash_is_unproven() {
    let here = content(&[("a.bin", bytes(1, 5 * PIECE + 9))]);
    let other_cut = torrent("here", &here, TorrentFormat::V1, 2 * PIECE);
    let same_cut = torrent("here", &here, TorrentFormat::V1, PIECE);
    let mut v1 = torrent("there", &here, TorrentFormat::V1, PIECE);
    v1.v1.as_mut().unwrap().truncate(5);
    let mut v2 = torrent("there", &here, TorrentFormat::V2, PIECE);
    v2.layers[0].as_mut().unwrap().truncate(3);
    for candidate in [&v1, &v2] {
        for searchee in [&other_cut, &same_cut] {
            let disk = Disk::of(searchee, &here);
            let pairing = exactly(candidate, searchee);
            assert_eq!(
                prove(candidate, searchee, &pairing, DONE, &disk),
                Err(Refusal::Unproven)
            );
        }
    }
}

// A v2 candidate and a hybrid are read by their files' piece hashes, each
// piece to its file's end; and a read is never larger than was offered.
#[test]
fn v2_and_padded_candidates_are_read_too() {
    let here = content(&[
        ("a.bin", bytes(1, 5 * PIECE + 40)),
        ("b.bin", bytes(2, 2 * PIECE)),
        ("c.bin", bytes(3, 70)),
    ]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    // Pieces of 32 KiB: three of `a.bin`, one of `b.bin` and one of `c.bin`.
    // The last of each file stops at its end.
    for format in [TorrentFormat::V2, TorrentFormat::Hybrid] {
        let candidate = torrent("there", &here, format, 2 * PIECE);
        let pairing = exactly(&candidate, &searchee);
        let mut disk = Disk::of(&searchee, &here);
        disk.at_once = PIECE;
        assert_eq!(
            prove(&candidate, &searchee, &pairing, DONE, &disk),
            Ok(Proof::ByReading { pieces: 5 }),
            "{format:?}"
        );
        assert_eq!(disk.largest.get(), PIECE);
        disk.files[1].as_mut().unwrap()[PIECE + 3] ^= 1;
        assert!(matches!(
            prove(&candidate, &searchee, &pairing, DONE, &disk),
            Err(Refusal::Mismatch { .. })
        ));
    }
}

// Stored torrents by number, and what was asked of them.
#[derive(Default)]
struct Store {
    torrents: BTreeMap<u32, Option<Torrent>>,
    // Files of a length by torrent and index, as the index holds them.
    lengths: Vec<(u64, u32, u32)>,
    // What is stored of a torrent comes to; one not here, to 1 KiB.
    sizes: BTreeMap<u32, u64>,
    opened: RefCell<Vec<u32>>,
    sized: Cell<usize>,
    // The torrents of each read of what is stored.
    reads: RefCell<Vec<Vec<u32>>>,
    pages: Cell<usize>,
}

impl Store {
    fn hold(&mut self, id: u32, torrent: Torrent) {
        for (index, file) in (0..).zip(torrent.files()) {
            self.lengths.push((file.length, id, index));
        }
        self.lengths.sort_unstable();
        self.torrents.insert(id, Some(torrent));
    }

    fn page(
        &self,
        after: Option<(u32, u32)>,
        limit: usize,
        of: impl Fn(u64, u32, u32) -> bool,
    ) -> Vec<(u32, u32)> {
        self.pages.set(self.pages.get() + 1);
        self.lengths
            .iter()
            .filter(|(length, id, file)| of(*length, *id, *file))
            .map(|(_, id, file)| (*id, *file))
            .filter(|at| after.is_none_or(|after| *at > after))
            .take(limit)
            .collect()
    }
}

impl Metainfos for Store {
    type Id = u32;
    type Error = std::convert::Infallible;

    fn torrents(
        &self,
        ids: &[u32],
        each: &mut dyn FnMut(u32, Option<Torrent>),
    ) -> Result<(), Self::Error> {
        self.sized.set(self.sized.get() + 1);
        for group in groups(ids, |id| self.sizes.get(&id).copied().unwrap_or(1 << 10)) {
            self.reads.borrow_mut().push(group.to_vec());
            for id in group {
                self.opened.borrow_mut().push(*id);
                each(*id, self.torrents[id].clone());
            }
        }
        Ok(())
    }
}

impl Searchees for Store {
    fn of_length(
        &self,
        length: u64,
        after: Option<(u32, u32)>,
        limit: usize,
    ) -> Result<Vec<(u32, u32)>, Self::Error> {
        Ok(self.page(after, limit, |there, _, _| there == length))
    }

    fn of_root(
        &self,
        root: weaver_torrent::core::Id32,
        length: u64,
        after: Option<(u32, u32)>,
        limit: usize,
    ) -> Result<Vec<(u32, u32)>, Self::Error> {
        Ok(self.page(after, limit, |there, id, file| {
            there == length
                && self.torrents[&id]
                    .as_ref()
                    .is_some_and(|torrent| torrent.files()[file as usize].root == Some(root))
        }))
    }
}

fn found(store: &Store, candidate: &Torrent, limit: Option<usize>) -> Found<u32> {
    let Ok(found) = find(store, candidate, Mode::Flexible, limit);
    found
}

#[test]
fn a_candidate_is_looked_up_by_its_largest_file() {
    let mut store = Store::default();
    let big = bytes(1, 60_000);
    let v1 = |name: &str, files: &[(&str, Vec<u8>)]| {
        torrent(name, &content(files), TorrentFormat::V1, PIECE)
    };
    // One holds both files, one the largest only, one neither, and one the
    // largest under a root, as the candidate's.
    store.hold(4, v1("four", &[("a", big.clone()), ("b", bytes(2, 500))]));
    store.hold(7, v1("seven", &[("a", big.clone())]));
    store.hold(8, v1("eight", &[("b", bytes(2, 500))]));
    let both = content(&[("a", big), ("b", bytes(2, 500))]);
    store.hold(9, torrent("nine", &both, TorrentFormat::Hybrid, PIECE));
    let candidate = torrent("new", &both, TorrentFormat::V2, PIECE);

    let all = found(&store, &candidate, None);
    assert_eq!(
        all.examined
            .iter()
            .map(|examined| (
                examined.id,
                matches!(examined.decision, Decision::MatchedExactly(_))
            ))
            .collect::<Vec<_>>(),
        [(9, true), (4, true), (7, false)]
    );
    assert_eq!((all.unread, all.more), (0, false));
    // Each opened once, though 9 was found twice.
    assert_eq!(*store.opened.borrow(), [9, 4, 7]);

    store.torrents.insert(4, None);
    let all = found(&store, &candidate, None);
    assert_eq!((all.examined.len(), all.unread), (2, 1));
}

// No more torrents are opened than the limit, and one with more files of the
// length than a page holds costs one page.
#[test]
fn a_lookup_opens_no_more_than_its_limit() {
    let candidate = torrent(
        "new",
        &content(&[("x", bytes(1, 300))]),
        TorrentFormat::V1,
        PIECE,
    );
    let many: Content = (0..120)
        .map(|n| (format!("{n:03}"), bytes(n, 300)))
        .collect();
    let mut store = Store::default();
    store.hold(1, torrent("many", &many, TorrentFormat::V1, PIECE));
    for id in 2..=6 {
        store.hold(
            id,
            torrent(
                &format!("t{id}"),
                &content(&[("a", bytes(1, 300))]),
                TorrentFormat::V1,
                PIECE,
            ),
        );
    }
    let few = found(&store, &candidate, Some(3));
    assert_eq!(few.examined.len(), 3);
    assert!(few.more);
    assert_eq!(*store.opened.borrow(), [1, 2, 3]);
    assert_eq!(store.pages.get(), 2);

    let all = found(&store, &candidate, Some(6));
    assert_eq!((all.examined.len(), all.more), (6, false));

    // The most holds whatever is asked.
    let one = store.torrents[&2].clone();
    for id in 7..=(MAX_EXAMINED as u32 + 20) {
        store.lengths.push((300, id, 0));
        store.torrents.insert(id, one.clone());
    }
    store.opened.borrow_mut().clear();
    let most = found(&store, &candidate, Some(usize::MAX));
    assert!(most.more);
    assert_eq!(store.opened.borrow().len(), MAX_EXAMINED);
}

// Small torrents a page of the index names are read together: one read of
// their sizes and one of their metainfo for each page that names any not yet
// seen, and none for one that does not.
#[test]
fn a_page_of_torrents_is_one_read_of_their_metainfo() {
    let one = torrent(
        "t",
        &content(&[("a", bytes(1, 300))]),
        TorrentFormat::V1,
        PIECE,
    );
    let mut store = Store::default();
    for id in 1..=60 {
        store.hold(id, one.clone());
    }
    store.torrents.insert(2, None);

    let few = found(&store, &one, Some(20));
    assert_eq!((store.sized.get(), store.reads.borrow().len()), (1, 1));
    assert_eq!(*store.opened.borrow(), (1..=20).collect::<Vec<_>>());
    assert_eq!((few.examined.len(), few.unread, few.more), (19, 1, true));

    store.sized.set(0);
    store.reads.borrow_mut().clear();
    store.opened.borrow_mut().clear();
    let all = found(&store, &one, Some(60));
    // Two pages of the index, and a third that says none is left.
    assert_eq!((store.sized.get(), store.reads.borrow().len()), (2, 2));
    assert_eq!(*store.opened.borrow(), (1..=60).collect::<Vec<_>>());
    assert_eq!((all.examined.len(), all.unread, all.more), (59, 1, false));
}

// Torrents whose metainfo comes to more than a group holds are read in
// several, in order, and one of more than a group is read alone. What is
// found is the same.
#[test]
fn large_metainfos_are_read_a_group_at_a_time() {
    let one = torrent(
        "t",
        &content(&[("a", bytes(1, 300))]),
        TorrentFormat::V1,
        PIECE,
    );
    let mut store = Store::default();
    for id in 1..=7 {
        store.hold(id, one.clone());
    }
    let together = found(&store, &one, None);
    assert_eq!(*store.reads.borrow(), [(1..=7).collect::<Vec<_>>()]);

    // Two that fill a group to the byte, a third over it.
    store.sizes = BTreeMap::from([
        (1, GROUP_BYTES - 5),
        (2, 5),
        (3, 1),
        (4, 1),
        (5, 100 << 20),
        (6, 1),
        (7, 1),
    ]);
    store.sized.set(0);
    store.reads.borrow_mut().clear();
    let grouped = found(&store, &one, None);
    assert_eq!(store.sized.get(), 1);
    assert_eq!(
        *store.reads.borrow(),
        [vec![1, 2], vec![3, 4], vec![5], vec![6, 7]]
    );
    assert_eq!(grouped, together);
}
