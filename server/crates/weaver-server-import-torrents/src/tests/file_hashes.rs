// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use sha2::{Digest, Sha256};

use super::fixtures::{parse_with, resume, torrent, v1_hash, v2_hash, v2_info};
use super::writer::{Ben, ints, text};
use crate::{FileHashes, ImportedTorrent, SkipReason, parse};

type Hash = [u8; 32];

/// Two blocks to a piece.
const PIECE_LENGTH: i64 = 32768;
const BLOCK: i64 = 16384;
const ZERO: Hash = [0; 32];

fn pair(left: Hash, right: Hash) -> Hash {
    Sha256::digest([left, right].concat()).into()
}

/// A file of five blocks: two whole pieces and half of a third.
struct Tree {
    blocks: [Hash; 5],
    pieces: [Hash; 3],
    upper: [Hash; 2],
    root: Hash,
}

fn tree() -> Tree {
    let blocks = [[1; 32], [2; 32], [3; 32], [4; 32], [5; 32]];
    let pieces = [
        pair(blocks[0], blocks[1]),
        pair(blocks[2], blocks[3]),
        pair(blocks[4], ZERO),
    ];
    let upper = [
        pair(pieces[0], pieces[1]),
        pair(pieces[2], pair(ZERO, ZERO)),
    ];
    Tree {
        blocks,
        pieces,
        upper,
        root: pair(upper[0], upper[1]),
    }
}

fn file(length: i64, root: Hash) -> Ben {
    Ben::Dict(vec![(
        "",
        Ben::Dict(vec![
            ("length", Ben::Int(length)),
            ("pieces root", Ben::Bytes(root.to_vec())),
        ]),
    )])
}

fn info(files: Vec<(&'static str, Ben)>) -> Ben {
    v2_info()
        .with("file tree", Ben::Dict(files))
        .with("piece length", Ben::Int(PIECE_LENGTH))
}

fn hashes(hashes: &[Hash]) -> Ben {
    Ben::Dict(vec![("hashes", Ben::Bytes(hashes.concat()))])
}

/// A mask with `set` set, of the tree's fifteen nodes.
fn mask(set: std::ops::Range<usize>) -> Ben {
    let mut bytes = vec![0; 2];
    for bit in set {
        bytes[bit / 8] |= 0x80 >> (bit % 8);
    }
    Ben::Bytes(bytes)
}

fn read(info: &Ben, trees: Vec<Ben>) -> ImportedTorrent {
    let saved = resume([0; 20], v2_hash(info)).with("trees", Ben::List(trees));
    parse(&saved.write(), Some(&torrent(info))).unwrap()
}

/// The hashes of the one file of [`tree`], from `saved`.
fn read_one(saved: Ben) -> FileHashes {
    let info = info(vec![("file", file(5 * BLOCK, tree().root))]);
    let mut read = read(&info, vec![saved, hashes(&[])]);
    assert!(read.skipped.is_empty());
    assert_eq!(read.file_hashes.len(), 1);
    read.file_hashes.remove(0)
}

fn whole() -> FileHashes {
    let tree = tree();
    FileHashes::Pieces {
        root: tree.root,
        pieces: tree.pieces.to_vec(),
    }
}

fn missing() -> FileHashes {
    FileHashes::Missing { root: tree().root }
}

#[test]
fn a_piece_layer_is_read_as_held() {
    let saved = hashes(&tree().pieces).with("mask", mask(3..6));
    assert_eq!(read_one(saved), whole());
}

#[test]
fn a_block_layer_is_added_up_to_its_pieces() {
    let saved = hashes(&tree().blocks).with("mask", mask(7..12));
    assert_eq!(read_one(saved), whole());
}

#[test]
fn a_tree_held_in_part_gives_its_pieces_when_all_are_there() {
    let tree = tree();
    let nodes = [&[tree.root][..], &tree.upper, &tree.pieces].concat();
    // Padding is held too, and one block.
    let nodes = [&nodes[..], &[pair(ZERO, ZERO), tree.blocks[0]]].concat();
    let saved = hashes(&nodes).with("mask", mask(0..8));
    assert_eq!(read_one(saved), whole());
}

#[test]
fn a_tree_without_a_mask_is_a_whole_one() {
    let tree = tree();
    let nodes = [
        &[tree.root][..],
        &tree.upper,
        &tree.pieces,
        &[pair(ZERO, ZERO)],
        &tree.blocks,
        &[ZERO; 3],
    ]
    .concat();
    assert_eq!(read_one(hashes(&nodes)), whole());
}

#[test]
fn a_mask_of_an_older_file_has_a_digit_for_each_node() {
    let info = info(vec![("file", file(5 * BLOCK, tree().root))]);
    let saved = hashes(&tree().pieces).with("mask", text("000111000000000"));
    let saved = resume([0; 20], v2_hash(&info))
        .with("file-version", Ben::Int(1))
        .with("trees", Ben::List(vec![saved]));
    let read = parse(&saved.write(), Some(&torrent(&info))).unwrap();
    assert_eq!(read.file_hashes, [whole()]);
}

#[test]
fn hashes_that_are_not_all_there_or_do_not_add_up_are_missing() {
    let tree = tree();
    let wrong = [tree.pieces[1], tree.pieces[0], tree.pieces[2]];
    let torn = Ben::Dict(vec![("hashes", Ben::Bytes(vec![1; 33]))]);
    for saved in [
        hashes(&[]).with("mask", mask(0..0)),
        hashes(&tree.pieces[..2]).with("mask", mask(3..5)),
        // The mask promises a hash that is not there.
        hashes(&tree.pieces[..2]).with("mask", mask(3..6)),
        hashes(&wrong).with("mask", mask(3..6)),
        hashes(&tree.pieces),
        torn,
        Ben::Dict(vec![("hashes", Ben::Int(1))]),
        Ben::Dict(vec![]),
    ] {
        assert_eq!(read_one(saved), missing());
    }
}

#[test]
fn trees_are_matched_to_files_past_the_padding() {
    let tree = tree();
    let two_pieces = pair(tree.pieces[0], tree.pieces[1]);
    let link = Ben::Dict(vec![("", Ben::Dict(vec![("attr", text("l"))]))]);
    let info = info(vec![
        // Ends inside a piece, so an index of padding follows it.
        ("a", file(5 * BLOCK, tree.root)),
        ("b", file(4 * BLOCK, two_pieces)),
        ("c", link),
        ("d", file(1, [8; 32])),
        ("e", file(5 * BLOCK, tree.root)),
        ("f", file(5 * BLOCK, tree.root)),
    ]);
    let none = || hashes(&[]);
    let five_blocks = || hashes(&tree.pieces).with("mask", mask(3..6));
    let trees = vec![
        five_blocks(),
        none(),
        hashes(&tree.pieces[..2]).with("mask", mask(1..3)),
        none(),
        none(),
        none(),
        five_blocks(),
        // Nothing is written for the last file.
    ];
    let read = read(&info, trees);
    assert_eq!(
        read.file_hashes,
        [
            whole(),
            FileHashes::Pieces {
                root: two_pieces,
                pieces: tree.pieces[..2].to_vec(),
            },
            FileHashes::Empty,
            FileHashes::OnePiece { root: [8; 32] },
            whole(),
            missing(),
        ]
    );
}

#[test]
fn a_v2_torrent_without_trees_still_names_its_roots() {
    let info = info(vec![("file", file(5 * BLOCK, tree().root))]);
    let saved = resume([0; 20], v2_hash(&info));
    let plain = parse(&saved.write(), Some(&torrent(&info))).unwrap();
    assert_eq!(plain.file_hashes, [missing()]);
    let saved = saved.with("trees", ints(&[1]));
    let read = parse(&saved.write(), Some(&torrent(&info))).unwrap();
    assert_eq!(read.file_hashes, [missing()]);
    assert_eq!(read.skipped[0].reason, SkipReason::WrongType);
}

#[test]
fn a_length_far_past_the_hashes_held_is_missing() {
    // The most pieces there can be, of blocks no mask could cover.
    let piece_length = 1 << 40;
    let info = v2_info().with("piece length", Ben::Int(piece_length)).with(
        "file tree",
        Ben::Dict(vec![("file", file(piece_length << 21, tree().root))]),
    );
    let read = read(
        &info,
        vec![hashes(&tree().pieces).with("mask", mask(0..15))],
    );
    assert_eq!(read.file_hashes, [missing()]);
}

#[test]
fn only_a_v2_torrent_has_file_hashes() {
    let trees = Ben::List(vec![hashes(&tree().pieces)]);
    assert!(
        parse_with("trees", trees.clone())
            .unwrap()
            .file_hashes
            .is_empty()
    );
    let magnet = resume(v1_hash(&v2_info()), [0; 32]).with("trees", trees);
    assert!(parse(&magnet.write(), None).unwrap().file_hashes.is_empty());
}
