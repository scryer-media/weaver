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

use crate::lookup::{Found, MAX_EXAMINED, Searchees, find};
use crate::matcher::{
    Decision, MOST_MISSING_PERCENT, Mode, Pair, Pairing, Refusal as NoMatch, Tie, decide,
};
use crate::prover::{Proof, ReadCause, Refusal, SAMPLED, SearcheeFiles, SearcheeState, prove};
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
        // Seven whole pieces, every one read.
        let disk = Disk::of(&searchee, &all);
        assert_eq!(
            prove(&candidate, &searchee, &pairing, DONE, &disk),
            Ok(Proof::ByReading { pieces: 7 })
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
        Ok(Proof::ByReading { pieces: 3 })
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

fn partly(candidate: &Torrent, searchee: &Torrent) -> Pairing {
    match decide(candidate, searchee, Mode::Partial) {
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
        decide(&searchee, &candidate, Mode::Partial),
        Decision::MatchedExactly(pairing) if pairing.missing().is_empty()
    ));
}

#[test]
fn a_partial_match_is_refused_over_its_bound() {
    // Two hundredths of the whole, to the byte, and one byte more.
    let at_bound = 1_100_000 * MOST_MISSING_PERCENT / (100 - MOST_MISSING_PERCENT);
    let decided = |notes: u64| {
        let (whole, held) = film_with_notes(notes as usize);
        decide(
            &torrent("there", &whole, TorrentFormat::V1, PIECE),
            &torrent("here", &held, TorrentFormat::V1, PIECE),
            Mode::Partial,
        )
    };
    assert!(matches!(decided(at_bound), Decision::MatchedPartly(_)));
    assert_eq!(
        decided(at_bound + 1),
        Decision::Refused(NoMatch::TooMuchMissing {
            missing: at_bound + 1,
            total: 1_100_000 + at_bound + 1,
        })
    );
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
        decide(&of(1, 50_000), &of(2, 60_000), Mode::Partial),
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
    let whole_pieces = candidate.total / PIECE as u64;
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &pairing,
            DONE,
            &Disk::of(&searchee, &held)
        ),
        Ok(Proof::ByReading {
            pieces: whole_pieces as u32 - 1
        })
    );
    // One whose only whole piece is shared with a missing file proves nothing.
    let whole = content(&[("a.nfo", bytes(1, PIECE)), ("b.nfo", bytes(2, 10))]);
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
// so they are sampled and not read whole.
#[test]
fn volumes_of_one_length_and_the_same_paths_are_sampled() {
    let here: Content = (0..4)
        .map(|n| (format!("x.r{n:02}"), bytes(n, 40 * PIECE)))
        .collect();
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent("there", &here, TorrentFormat::V1, 2 * PIECE);
    let pairing = exactly(&candidate, &searchee);
    assert!(pairing.pairs().iter().all(|pair| pair.tie.is_none()));
    let whole = 4 * 20;
    let Ok(Proof::ByReading { pieces }) = prove(
        &candidate,
        &searchee,
        &pairing,
        DONE,
        &Disk::of(&searchee, &here),
    ) else {
        panic!("the files are the same");
    };
    assert!(pieces < whole, "{pieces}");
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

// Two files of one length: the pairing that takes the wrong one is refused
// at a piece, whatever the piece, and the right one is proven, every whole
// piece read.
#[test]
fn a_wrong_choice_between_files_of_one_length_is_refused() {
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
    assert_eq!(
        prove(&candidate, &searchee, &wrong, DONE, &disk),
        Err(Refusal::Mismatch { piece: 0 })
    );
    let right = Pairing {
        pairs: vec![Pair {
            candidate: 0,
            searchee: index(&searchee, "b.bin"),
            tie: Some(Tie::Arbitrary),
        }],
        missing: Vec::new(),
    };
    assert_eq!(
        prove(&candidate, &searchee, &right, DONE, &disk),
        Ok(Proof::ByReading { pieces: 20 })
    );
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

// Of forty pieces eight are read, the first and the last among them. A byte
// that differs in one of those is found; in any other it is not, which is
// the limit of a sample.
#[test]
fn a_flipped_byte_is_found_in_a_sampled_piece_only() {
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
    for piece in 0..40 {
        let mut disk = Disk::of(&searchee, &here);
        disk.files[0].as_mut().unwrap()[piece * 2 * PIECE + 77] ^= 0x80;
        match prove(&candidate, &searchee, &pairing, DONE, &disk) {
            Err(Refusal::Mismatch { piece: at }) => {
                assert_eq!(at as usize, piece);
                found.push(piece);
            }
            Ok(Proof::ByReading { pieces }) => assert_eq!(pieces as usize, SAMPLED),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(found, [0, 5, 11, 16, 22, 27, 33, 39]);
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
        Ok(Proof::ByReading { pieces: 3 })
    );
}

#[test]
fn a_file_with_no_whole_piece_is_refused_as_unproven() {
    let here = content(&[("a.nfo", bytes(1, 900)), ("b.bin", bytes(2, 3 * PIECE))]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    let candidate = torrent(
        "there",
        &content(&[("x.nfo", bytes(1, 900))]),
        TorrentFormat::V1,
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
        Err(Refusal::Unproven)
    );
    assert_eq!(disk.reads.get(), 0);
}

// Files of a settled tie that no whole piece reaches have a name to go by
// and nothing else, so what is proven of the other files does not carry
// them.
#[test]
fn a_tied_file_no_whole_piece_reaches_is_unproven() {
    let here = content(&[
        ("a.bin", bytes(1, 4 * PIECE)),
        ("y.srt", bytes(2, 90)),
        ("z.srt", bytes(3, 90)),
    ]);
    let searchee = torrent("here", &here, TorrentFormat::V1, 2 * PIECE);
    let candidate = torrent(
        "there",
        &content(&[("a.bin", bytes(1, 4 * PIECE)), ("sub/y.srt", bytes(9, 90))]),
        TorrentFormat::V1,
        PIECE,
    );
    let pairing = by_length(&candidate, &searchee);
    assert_eq!(pairing.pairs()[1].tie, Some(Tie::ByName));
    assert_eq!(
        prove(
            &candidate,
            &searchee,
            &pairing,
            DONE,
            &Disk::of(&searchee, &here)
        ),
        Err(Refusal::Unproven)
    );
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

// A v2 candidate is read by its files' piece hashes, a hybrid by its v1
// ones, whose pieces run over the padding between files; and a read is never
// larger than was offered.
#[test]
fn v2_and_padded_candidates_are_read_too() {
    let here = content(&[
        ("a.bin", bytes(1, 5 * PIECE + 40)),
        ("b.bin", bytes(2, 2 * PIECE)),
        ("c.bin", bytes(3, 70)),
    ]);
    let searchee = torrent("here", &here, TorrentFormat::V1, PIECE);
    // Whole v2 pieces of 32 KiB: two of `a.bin`, and `b.bin`, one piece
    // long, by its root. Hybrid ones: three of `a.bin`, one of `b.bin` and
    // one of `c.bin`, the last of each file filled out by its padding.
    for (format, whole) in [(TorrentFormat::V2, 3), (TorrentFormat::Hybrid, 5)] {
        let candidate = torrent("there", &here, format, 2 * PIECE);
        let pairing = exactly(&candidate, &searchee);
        let mut disk = Disk::of(&searchee, &here);
        disk.at_once = PIECE;
        assert_eq!(
            prove(&candidate, &searchee, &pairing, DONE, &disk),
            Ok(Proof::ByReading { pieces: whole }),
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
    opened: RefCell<Vec<u32>>,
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

impl Searchees for Store {
    type Id = u32;
    type Error = std::convert::Infallible;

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

    fn torrent(&self, id: u32) -> Result<Option<Torrent>, Self::Error> {
        self.opened.borrow_mut().push(id);
        Ok(self.torrents[&id].clone())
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
