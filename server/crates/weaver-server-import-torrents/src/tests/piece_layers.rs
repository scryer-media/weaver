// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::fixtures::{hybrid_info, resume, single_file_info, torrent, v1_hash, v2_hash};
use super::writer::{Ben, text};
use crate::{Blob, FileHashes, MAX_TORRENT_BYTES, TorrentImportError, parse, torrent_file};

fn pieces(root: u8, count: u8) -> FileHashes {
    FileHashes::Pieces {
        root: [root; 32],
        pieces: (0..count).map(|piece| [piece; 32]).collect(),
    }
}

fn layers(files: &[(u8, u8)]) -> Vec<u8> {
    let mut out = b"12:piece layersd".to_vec();
    for &(root, count) in files {
        out.extend_from_slice(b"32:");
        out.extend_from_slice(&[root; 32]);
        out.extend_from_slice(format!("{}:", usize::from(count) * 32).as_bytes());
        for piece in 0..count {
            out.extend_from_slice(&[piece; 32]);
        }
    }
    out.push(b'e');
    out
}

#[test]
fn the_hashes_go_beside_the_info_sorted_by_root_and_once() {
    let saved = Ben::Dict(vec![
        ("created by", text("a client")),
        ("info", hybrid_info()),
        ("url-list", text("")),
    ]);
    let hashes = [
        pieces(9, 3),
        FileHashes::Empty,
        FileHashes::OnePiece { root: [1; 32] },
        FileHashes::Missing { root: [2; 32] },
        pieces(4, 2),
        pieces(9, 3),
    ];
    let added = torrent_file(b"", Some(&saved.write()), &hashes)
        .unwrap()
        .unwrap();
    let expected = [
        b"d10:created by8:a client4:info".to_vec(),
        hybrid_info().write(),
        layers(&[(4, 2), (9, 3)]),
        b"8:url-list0:e".to_vec(),
    ]
    .concat();
    assert_eq!(added, expected);
}

#[test]
fn a_torrent_with_layers_or_without_hashes_is_as_it_was() {
    let plain = torrent(&single_file_info());
    let missing = [FileHashes::Missing { root: [2; 32] }];
    for hashes in [&[][..], &missing] {
        assert_eq!(
            torrent_file(b"", Some(&plain), hashes).unwrap(),
            Some(plain.clone())
        );
    }
    let held = Ben::Dict(vec![
        ("info", hybrid_info()),
        ("piece layers", Ben::Dict(vec![])),
    ])
    .write();
    assert_eq!(
        torrent_file(b"", Some(&held), &[pieces(4, 2)]).unwrap(),
        Some(held)
    );
}

#[test]
fn an_info_only_the_resume_data_holds_makes_the_torrent() {
    let info = hybrid_info();
    let saved = resume(v1_hash(&info), v2_hash(&info)).with("info", info.clone());
    let read = parse(&saved.write(), None).unwrap();
    let made = torrent_file(&saved.write(), None, &read.file_hashes).unwrap();
    assert_eq!(made, Some(torrent(&info)));
    let magnet = resume([1; 20], [0; 32]).write();
    assert_eq!(torrent_file(&magnet, Some(b""), &[]).unwrap(), None);
}

#[test]
fn hashes_past_the_bound_of_a_torrent_are_refused() {
    let hashes = [FileHashes::Pieces {
        root: [1; 32],
        pieces: vec![[0; 32]; MAX_TORRENT_BYTES / 32],
    }];
    assert_eq!(
        torrent_file(b"", Some(&torrent(&hybrid_info())), &hashes),
        Err(TorrentImportError::TooLarge {
            blob: Blob::Torrent,
            limit: MAX_TORRENT_BYTES,
        })
    );
}
