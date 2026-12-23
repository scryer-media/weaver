// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::fixtures::{
    hybrid_info, parse_single, parse_with, resume, single_file_info, torrent, v1_hash, v1_resume,
    v2_info,
};
use super::writer::{Ben, ints, text};
use crate::{Blob, Key, ResumeKey, TorrentImportError as Error, TorrentKey, parse};

fn info_error(info: &Ben) -> Error {
    parse(&v1_resume(info).write(), Some(&torrent(info))).unwrap_err()
}

#[test]
fn a_blob_that_is_no_bencoded_dictionary_is_refused() {
    let saved = v1_resume(&single_file_info()).write();
    let blob = Blob::ResumeData;
    assert_eq!(parse(b"", None).unwrap_err(), Error::NotBencode { blob });
    assert_eq!(
        parse(&saved[..saved.len() - 1], None).unwrap_err(),
        Error::NotBencode { blob }
    );
    assert_eq!(
        parse(b"le", None).unwrap_err(),
        Error::NotADictionary { blob }
    );
    let blob = Blob::Torrent;
    assert_eq!(
        parse(&saved, Some(b"<html>")).unwrap_err(),
        Error::NotBencode { blob }
    );
    assert_eq!(
        parse(&saved, Some(b"i1e")).unwrap_err(),
        Error::NotADictionary { blob }
    );
}

#[test]
fn a_resume_key_that_is_needed_must_be_there() {
    let missing = |name: &str| parse_single(&v1_resume(&single_file_info()).without(name));
    assert_eq!(
        missing("file-format").unwrap_err(),
        Error::MissingKey(Key::Resume(ResumeKey::FileFormat))
    );
    assert_eq!(
        missing("save_path").unwrap_err(),
        Error::MissingKey(Key::Resume(ResumeKey::SavePath))
    );
    assert_eq!(
        parse_with("save_path", text("")).unwrap_err(),
        Error::MissingKey(Key::Resume(ResumeKey::SavePath))
    );
    // With no metadata, something must name the torrent.
    let unnamed = resume([0; 20], [0; 32]);
    for saved in [
        unnamed.clone(),
        unnamed.without("info-hash").without("info-hash2"),
    ] {
        assert_eq!(
            parse(&saved.write(), None).unwrap_err(),
            Error::MissingKey(Key::Resume(ResumeKey::InfoHash))
        );
    }
}

#[test]
fn a_torrent_key_that_is_needed_must_be_there() {
    let saved = v1_resume(&single_file_info()).write();
    assert_eq!(
        parse(&saved, Some(b"de")).unwrap_err(),
        Error::MissingKey(Key::Torrent(TorrentKey::Info))
    );
    for (info, name, key) in [
        (single_file_info(), "piece length", TorrentKey::PieceLength),
        (single_file_info(), "pieces", TorrentKey::Pieces),
        (single_file_info(), "length", TorrentKey::Length),
        (v2_info(), "file tree", TorrentKey::FileTree),
    ] {
        assert_eq!(
            info_error(&info.without(name)),
            Error::MissingKey(Key::Torrent(key))
        );
    }
}

#[test]
fn an_identity_key_of_the_wrong_type_is_named() {
    let wrong = [
        ("file-format", ResumeKey::FileFormat),
        ("file-version", ResumeKey::FileVersion),
        ("info-hash", ResumeKey::InfoHash),
        ("info-hash2", ResumeKey::InfoHash2),
        ("save_path", ResumeKey::SavePath),
    ];
    for (name, key) in wrong {
        assert_eq!(
            parse_with(name, ints(&[1])).unwrap_err(),
            Error::WrongType(Key::Resume(key))
        );
    }
    let saved = v1_resume(&single_file_info()).with("info", Ben::Int(1));
    assert_eq!(
        parse(&saved.write(), None).unwrap_err(),
        Error::WrongType(Key::Resume(ResumeKey::Info))
    );
    assert_eq!(
        parse(&saved.write(), Some(b"d4:infoi1ee")).unwrap_err(),
        Error::WrongType(Key::Torrent(TorrentKey::Info))
    );
    for (info, name, key) in [
        (single_file_info(), "piece length", TorrentKey::PieceLength),
        (single_file_info(), "private", TorrentKey::Private),
        (single_file_info(), "files", TorrentKey::Files),
        (single_file_info(), "length", TorrentKey::Length),
        (v2_info(), "file tree", TorrentKey::FileTree),
    ] {
        assert_eq!(
            info_error(&info.with(name, text("x"))),
            Error::WrongType(Key::Torrent(key))
        );
    }
}

#[test]
fn a_value_a_key_cannot_have_is_refused() {
    let invalid = [
        ("file-format", ResumeKey::FileFormat, text("another file")),
        ("file-version", ResumeKey::FileVersion, Ben::Int(3)),
        ("info-hash", ResumeKey::InfoHash, text("short")),
        ("info-hash2", ResumeKey::InfoHash2, text("short")),
        ("qBt-ratioLimit", ResumeKey::QbtRatioLimit, text("plenty")),
        ("qBt-ratioLimit", ResumeKey::QbtRatioLimit, text("inf")),
    ];
    for (name, key, value) in invalid {
        assert_eq!(
            parse_with(name, value).unwrap_err(),
            Error::InvalidValue(Key::Resume(key))
        );
    }
    for (name, key, value) in [
        ("piece length", TorrentKey::PieceLength, Ben::Int(0)),
        ("pieces", TorrentKey::Pieces, Ben::Bytes(vec![1; 21])),
        ("meta version", TorrentKey::MetaVersion, Ben::Int(3)),
    ] {
        assert_eq!(
            info_error(&single_file_info().with(name, value)),
            Error::InvalidValue(Key::Torrent(key))
        );
    }
}

#[test]
fn a_text_that_is_not_utf8_is_refused() {
    assert_eq!(
        parse_with("qBt-savePath", Ben::Bytes(vec![0xff, 0xfe])).unwrap_err(),
        Error::NotUtf8(Key::Resume(ResumeKey::QbtSavePath))
    );
    let names = Ben::List(vec![text("a"), Ben::Bytes(vec![0xff, 0xfe])]);
    assert_eq!(
        parse_with("mapped_files", names).unwrap_err(),
        Error::NotUtf8(Key::Resume(ResumeKey::MappedFiles))
    );
}

#[test]
fn blobs_of_two_torrents_are_refused() {
    let hybrid = hybrid_info();
    let single = single_file_info();
    let both = [
        // Another v1 torrent.
        (v1_resume(&hybrid), &single),
        // The right v1 hash and another v2 hash.
        (resume(v1_hash(&hybrid), [9; 32]), &hybrid),
        // A v2 hash for a torrent that has none.
        (resume(v1_hash(&single), [9; 32]), &single),
    ];
    for (saved, info) in both {
        assert_eq!(
            parse(&saved.write(), Some(&torrent(info))).unwrap_err(),
            Error::InfoHashMismatch
        );
    }
    // Metadata inside the resume data is held to the same check.
    let saved = v1_resume(&hybrid).with("info", single);
    assert_eq!(
        parse(&saved.write(), None).unwrap_err(),
        Error::InfoHashMismatch
    );
}

#[test]
fn a_file_of_a_v2_tree_must_be_whole() {
    let of = |file: Vec<(&'static str, Ben)>| {
        let tree = Ben::Dict(vec![("file", Ben::Dict(vec![("", Ben::Dict(file))]))]);
        info_error(&v2_info().with("file tree", tree))
    };
    let length = || ("length", Ben::Int(5));
    assert_eq!(
        of(vec![]),
        Error::MissingKey(Key::Torrent(TorrentKey::Length))
    );
    assert_eq!(
        of(vec![("length", Ben::Int(-1))]),
        Error::InvalidValue(Key::Torrent(TorrentKey::Length))
    );
    assert_eq!(
        of(vec![length()]),
        Error::MissingKey(Key::Torrent(TorrentKey::PiecesRoot))
    );
    assert_eq!(
        of(vec![length(), ("pieces root", Ben::Int(1))]),
        Error::WrongType(Key::Torrent(TorrentKey::PiecesRoot))
    );
    assert_eq!(
        of(vec![length(), ("pieces root", text("short"))]),
        Error::InvalidValue(Key::Torrent(TorrentKey::PiecesRoot))
    );
    for piece_length in [8192, 16384 * 3] {
        assert_eq!(
            info_error(&v2_info().with("piece length", Ben::Int(piece_length))),
            Error::InvalidValue(Key::Torrent(TorrentKey::PieceLength))
        );
    }
}
