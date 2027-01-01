// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use sha1::{Digest, Sha1};
use sha2::Sha256;

use super::writer::{Ben, text, texts};
use crate::{ImportedTorrent, TorrentImportError};

pub(super) const PASSKEY: &str = "0invented0passkey0";
pub(super) const TRACKER: &str = "https://tracker.example.test:8443/0invented0passkey0/announce";
pub(super) const WEB_SEED: &str = "http://seed.example.test/0invented0passkey0/";
pub(super) const PIECE_LENGTH: i64 = 16384;

pub(super) fn v1_hash(info: &Ben) -> [u8; 20] {
    Sha1::digest(info.write()).into()
}

pub(super) fn v2_hash(info: &Ben) -> [u8; 32] {
    Sha256::digest(info.write()).into()
}

/// A single file of three pieces.
pub(super) fn single_file_info() -> Ben {
    Ben::Dict(vec![
        ("length", Ben::Int(2 * PIECE_LENGTH + 1)),
        ("name", text("disc.iso")),
        ("piece length", Ben::Int(PIECE_LENGTH)),
        ("pieces", Ben::Bytes(vec![7; 60])),
    ])
}

/// Four files over ten pieces.
pub(super) fn multi_file_info() -> Ben {
    let file = |name: &str| {
        Ben::Dict(vec![
            ("length", Ben::Int(5 * PIECE_LENGTH / 2)),
            ("path", texts(&["folder", name])),
        ])
    };
    Ben::Dict(vec![
        (
            "files",
            Ben::List(vec![file("a"), file("b"), file("c"), file("d")]),
        ),
        ("name", text("set")),
        ("piece length", Ben::Int(PIECE_LENGTH)),
        ("pieces", Ben::Bytes(vec![9; 200])),
    ])
}

/// A file of a v2 tree.
pub(super) fn tree_file(length: i64) -> Ben {
    Ben::Dict(vec![(
        "",
        Ben::Dict(vec![
            ("length", Ben::Int(length)),
            ("pieces root", Ben::Bytes(vec![3; 32])),
        ]),
    )])
}

/// Two files, one in a folder: three pieces and one.
pub(super) fn v2_info() -> Ben {
    Ben::Dict(vec![
        (
            "file tree",
            Ben::Dict(vec![
                ("a.bin", tree_file(2 * PIECE_LENGTH + 1)),
                ("folder", Ben::Dict(vec![("b.bin", tree_file(1))])),
            ]),
        ),
        ("meta version", Ben::Int(2)),
        ("name", text("second")),
        ("piece length", Ben::Int(PIECE_LENGTH)),
    ])
}

/// One file of three pieces, listed both ways.
pub(super) fn hybrid_info() -> Ben {
    let tree = Ben::Dict(vec![("disc.iso", tree_file(2 * PIECE_LENGTH + 1))]);
    Ben::Dict(vec![("file tree", tree)])
        .with("length", Ben::Int(2 * PIECE_LENGTH + 1))
        .with("meta version", Ben::Int(2))
        .with("name", text("disc.iso"))
        .with("piece length", Ben::Int(PIECE_LENGTH))
        .with("pieces", Ben::Bytes(vec![7; 60]))
}

pub(super) fn torrent(info: &Ben) -> Vec<u8> {
    Ben::Dict(vec![("info", info.clone())]).write()
}

/// The least resume data that loads, with the hashes given.
pub(super) fn resume(v1: [u8; 20], v2: [u8; 32]) -> Ben {
    Ben::Dict(vec![
        ("file-format", text("libtorrent resume file")),
        ("file-version", Ben::Int(2)),
        ("info-hash", Ben::Bytes(v1.to_vec())),
        ("info-hash2", Ben::Bytes(v2.to_vec())),
        ("save_path", text("/downloads")),
    ])
}

/// The least resume data for a v1 torrent.
pub(super) fn v1_resume(info: &Ben) -> Ben {
    resume(v1_hash(info), [0; 32])
}

/// The resume data of [`single_file_info`] and its torrent, read together.
pub(super) fn parse_single(resume: &Ben) -> Result<ImportedTorrent, TorrentImportError> {
    crate::parse(&resume.write(), Some(&torrent(&single_file_info())))
}

/// [`parse_single`] of the least resume data with `name` set to `value`.
pub(super) fn parse_with(
    name: &'static str,
    value: Ben,
) -> Result<ImportedTorrent, TorrentImportError> {
    parse_single(&v1_resume(&single_file_info()).with(name, value))
}
