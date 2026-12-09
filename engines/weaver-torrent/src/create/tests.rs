// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::*;
use crate::core::Id32;
use crate::core::torrent_metainfo::torrent_from_bytes;
use crate::core::v2_test_torrent::{file_hashes, payload};
use crate::sha1w::{ISha1, Sha1};

const FF20: [u8; 20] = [0xff; 20];
const FF32: [u8; 32] = [0xff; 32];

fn listing(name: &str, single_file: bool, files: &[(&str, u64)]) -> Listing {
    Listing {
        name: name.to_owned(),
        single_file,
        save_path: PathBuf::from("/nowhere"),
        files: files
            .iter()
            .map(|&(path, length)| SourceFile {
                path: match single_file {
                    true => Vec::new(),
                    false => path.split('/').map(str::to_owned).collect(),
                },
                disk: PathBuf::from("/nowhere").join(path),
                length,
            })
            .collect(),
    }
}

/// The torrent file of the layout with every hash all ones and creation
/// date 1337, as libtorrent's `test_create_torrent` writes it.
fn golden(listing: &Listing, format: TorrentFormat, piece: u32) -> Vec<u8> {
    let plan = plan(listing, format, Some(piece)).unwrap();
    let mut hashes = Hashes::default();
    if format.has_v1() {
        hashes.v1 = vec![FF20; plan.pieces as usize];
    }
    if format.has_v2() {
        for entry in &plan.entries {
            let real = !entry.pad && entry.length > 0;
            let pieces = entry.length.div_ceil(u64::from(piece)) as usize;
            hashes.roots.push(real.then_some(Id32::new(FF32)));
            hashes
                .layers
                .push((real && pieces > 1).then(|| vec![Id32::new(FF32); pieces]));
        }
    }
    let meta = TorrentMeta {
        creation_date: Some(1337),
        ..Default::default()
    };
    write::torrent_bytes(
        &plan,
        &meta,
        &hashes,
        write::info_bytes(&plan, &meta, &hashes),
    )
}

fn ff(n: usize) -> String {
    "\u{ff}".repeat(n)
}

/// `text` as bytes, each char below 256 one byte.
fn bytes(text: &str) -> Vec<u8> {
    text.chars()
        .map(|c| u8::try_from(u32::from(c)).unwrap())
        .collect()
}

#[test]
fn hybrid_pads_every_file() {
    let l = listing("test", false, &[("1-small", 0x3fff), ("2-small", 0x3fff)]);
    let want = format!(
        "d13:creation datei1337e4:infod9:file treed7:1-smalld0:d6:lengthi16383e11:pieces root32:{r}ee7:2-smalld0:d6:lengthi16383e11:pieces root32:{r}eee5:filesld6:lengthi16383e4:pathl7:1-smallee\
d4:attr1:p6:lengthi1e4:pathl4:.pad1:1eed6:lengthi16383e4:pathl7:2-smalleed4:attr1:p6:lengthi1e4:pathl4:.pad1:1eee\
12:meta versioni2e4:name4:test12:piece lengthi16384e6:pieces40:{p}e12:piece layersdee",
        r = ff(32),
        p = ff(40)
    );
    assert_eq!(golden(&l, TorrentFormat::Hybrid, 0x4000), bytes(&want));
}

#[test]
fn hybrid_single_file_is_not_padded() {
    let l = listing("1-small", true, &[("1-small", 0x3fff)]);
    let want = format!(
        "d13:creation datei1337e4:infod9:file treed7:1-smalld0:d6:lengthi16383e11:pieces root32:{r}eee\
6:lengthi16383e12:meta versioni2e4:name7:1-small12:piece lengthi16384e6:pieces20:{p}e12:piece layersdee",
        r = ff(32),
        p = ff(20)
    );
    assert_eq!(golden(&l, TorrentFormat::Hybrid, 0x4000), bytes(&want));
}

#[test]
fn hybrid_folder_of_one_file_is_not_padded() {
    let l = listing("test", false, &[("1-small", 0x3fff)]);
    let want = format!(
        "d13:creation datei1337e4:infod9:file treed7:1-smalld0:d6:lengthi16383e11:pieces root32:{r}eee\
5:filesld6:lengthi16383e4:pathl7:1-smalleee12:meta versioni2e4:name4:test12:piece lengthi16384e6:pieces20:{p}e12:piece layersdee",
        r = ff(32),
        p = ff(20)
    );
    assert_eq!(golden(&l, TorrentFormat::Hybrid, 0x4000), bytes(&want));
}

#[test]
fn v2_sorts_files() {
    let l = listing("test", false, &[("2-small", 0x3fff), ("1-small", 0x3fff)]);
    let want = format!(
        "d13:creation datei1337e4:infod9:file treed7:1-smalld0:d6:lengthi16383e11:pieces root32:{r}ee7:2-smalld0:d6:lengthi16383e11:pieces root32:{r}eee\
12:meta versioni2e4:name4:test12:piece lengthi16384ee12:piece layersdee",
        r = ff(32)
    );
    assert_eq!(golden(&l, TorrentFormat::V2, 0x4000), bytes(&want));
}

#[test]
fn v1_is_not_padded() {
    let l = listing("test", false, &[("1-small", 0x3fff), ("2-small", 0x3fff)]);
    let want = format!(
        "d13:creation datei1337e4:infod5:filesld6:lengthi16383e4:pathl7:1-smalleed6:lengthi16383e4:pathl7:2-smallee\
e4:name4:test12:piece lengthi16384e6:pieces40:{p}ee",
        p = ff(40)
    );
    assert_eq!(golden(&l, TorrentFormat::V1, 0x4000), bytes(&want));
}

#[test]
fn v2_layout_pads_between_files() {
    let l = listing("test", false, &[("A", 0x8002), ("B", 0x4002)]);
    let p = plan(&l, TorrentFormat::V2, Some(0x4000)).unwrap();
    let shape: Vec<_> = p.entries.iter().map(|e| (e.pad, e.length)).collect();
    assert_eq!(
        shape,
        [
            (false, 0x8002),
            (true, 0x3ffe),
            (false, 0x4002),
            (true, 0x3ffe)
        ]
    );
    assert_eq!(p.pieces, 5);
}

#[test]
fn small_files_are_padded_in_path_order() {
    let l = listing("s", false, &[("2", 0x7000), ("1", 1), ("3", 0x7001)]);
    let p = plan(&l, TorrentFormat::Hybrid, Some(0x4000)).unwrap();
    let shape: Vec<_> = p
        .entries
        .iter()
        .map(|e| (e.path.join("/"), e.length, e.pad))
        .collect();
    assert_eq!(
        shape,
        [
            ("1".to_owned(), 1, false),
            (".pad/16383".to_owned(), 0x3fff, true),
            ("2".to_owned(), 0x7000, false),
            (".pad/4096".to_owned(), 0x1000, true),
            ("3".to_owned(), 0x7001, false),
            (".pad/4095".to_owned(), 0x0fff, true),
        ]
    );
}

#[test]
fn paths_sort_by_component() {
    let l = listing(
        "b",
        false,
        &[
            ("2/a", 0x4000),
            ("1/a", 0x4000),
            ("3/a", 0x4000),
            ("11", 0x4000),
        ],
    );
    let p = plan(&l, TorrentFormat::Hybrid, Some(0x4000)).unwrap();
    let paths: Vec<_> = p.entries.iter().map(|e| e.path.join("/")).collect();
    assert_eq!(paths, ["1/a", "11", "2/a", "3/a"]);
}

#[test]
fn a_file_and_a_folder_of_one_name_clash() {
    let l = listing(
        "test",
        false,
        &[
            ("A/tmp", 0x4000),
            ("a", 0x4000),
            ("A", 0x4000),
            ("filler", 0x4000),
        ],
    );
    let err = plan(&l, TorrentFormat::Hybrid, Some(0x4000)).unwrap_err();
    assert_eq!(err.code(), "NAME_CLASH");
}

#[test]
fn auto_piece_size_follows_the_payload() {
    const KIB: u64 = 1024;
    const MIB: u64 = 1024 * KIB;
    const GIB: u64 = 1024 * MIB;
    for (total, want) in [
        (100, 16 * KIB),
        (3 * MIB, 32 * KIB),
        (11 * MIB, 64 * KIB),
        (43 * MIB, 128 * KIB),
        (172 * MIB, 256 * KIB),
        (688 * MIB, 512 * KIB),
        (3 * GIB, MIB),
        (11 * GIB, 2 * MIB),
        (44 * GIB, 4 * MIB),
        (176 * GIB, 8 * MIB),
        (704 * GIB, 16 * MIB),
    ] {
        assert_eq!(
            u64::from(piece_size::auto_piece_length(total)),
            want,
            "{total}"
        );
    }
}

#[test]
fn piece_size_rules_by_format() {
    use TorrentFormat::{Hybrid, V1};
    let ok = |f, s| piece_size::piece_length_for(f, s).ok();
    assert_eq!(ok(Hybrid, 15000), Some(16384));
    assert_eq!(ok(Hybrid, 500), Some(16384));
    assert_eq!(ok(V1, 15000), None);
    assert_eq!(ok(V1, 8000), None);
    assert_eq!(ok(V1, 8192), Some(8192));
    assert_eq!(ok(Hybrid, 32 * 1024), Some(32 * 1024));
    assert_eq!(ok(V1, 32 * 1024), Some(32 * 1024));
    assert_eq!(ok(Hybrid, 48 * 1024), None);
    assert_eq!(ok(V1, 48 * 1024), Some(48 * 1024));
    assert_eq!(ok(V1, 47 * 1024), None);
    assert_eq!(ok(Hybrid, 47 * 1024), None);
    assert_eq!(ok(Hybrid, 0x800_0000), Some(0x800_0000));
    assert_eq!(ok(V1, 0x800_0001), None);
    assert_eq!(ok(Hybrid, 0x1000_0000), None);
}

#[test]
fn too_many_pieces_names_the_smallest_size_that_fits() {
    // 0x200001 pieces of 16 KiB: one too many.
    let l = listing("big", true, &[("big", 0x20_0001 * 0x4000)]);
    let err = plan(&l, TorrentFormat::V1, Some(0x4000)).unwrap_err();
    assert_eq!(err.code(), "TOO_MANY_PIECES");
    assert_eq!(err.fits(), Some(0x8000));
}

#[test]
fn empty_sources_are_refused() {
    let l = listing("e", false, &[("a", 0), ("b", 0)]);
    assert_eq!(
        plan(&l, TorrentFormat::Hybrid, None).unwrap_err().code(),
        "ZERO_SIZE"
    );
    let l = listing("e", false, &[]);
    assert_eq!(
        plan(&l, TorrentFormat::Hybrid, None).unwrap_err().code(),
        "NO_FILES"
    );
}

#[test]
fn fields_are_written() {
    let l = listing("t", true, &[("t", 100)]);
    let p = plan(&l, TorrentFormat::V1, Some(0x4000)).unwrap();
    let hashes = Hashes {
        v1: vec![FF20],
        ..Default::default()
    };
    let meta = TorrentMeta {
        trackers: vec![
            vec!["http://a/announce".into(), "http://b/announce".into()],
            vec!["http://c/announce".into()],
        ],
        web_seeds: vec!["http://seed/".into()],
        comment: Some("foobar".into()),
        created_by: Some("Weaver 1".into()),
        creation_date: Some(1337),
        private: true,
        source: Some("SRC".into()),
        ssl_cert: None,
    };
    let out = write::torrent_bytes(&p, &meta, &hashes, write::info_bytes(&p, &meta, &hashes));
    let want = format!(
        "d8:announce17:http://a/announce13:announce-listll17:http://a/announce17:http://b/announceel17:http://c/announceee\
7:comment6:foobar10:created by8:Weaver 113:creation datei1337e4:infod6:lengthi100e4:name1:t12:piece lengthi16384e\
6:pieces20:{p}7:privatei1e6:source3:SRCe8:url-list12:http://seed/e",
        p = ff(20)
    );
    assert_eq!(out, bytes(&want));
}

fn run_with<T>(threads: usize, f: impl FnOnce(&HashRun<'_>) -> T) -> T {
    let progress = AtomicU64::new(0);
    let stop = AtomicBool::new(false);
    f(&HashRun {
        threads,
        read_turns: ReadTurns::private(),
        progress: &progress,
        stop: &stop,
    })
}

/// A torrent made of `files` under a new folder, the files and the
/// torrent.
fn made(
    files: &[(&str, usize)],
    format: TorrentFormat,
    piece: u32,
    threads: usize,
) -> (tempfile::TempDir, Vec<Vec<u8>>, Plan, CreatedTorrent) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("src");
    let mut datas = Vec::new();
    for (i, (path, len)) in files.iter().enumerate() {
        let data = payload(*len, i as u8);
        let at = root.join(path);
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        std::fs::write(&at, &data).unwrap();
        datas.push(data);
    }
    let listing = list_source(&root, false).unwrap();
    let plan = plan(&listing, format, Some(piece)).unwrap();
    let created = run_with(threads, |run| {
        let hashes = hash(&listing, &plan, run).unwrap();
        assert_eq!(run.progress.load(Ordering::Relaxed), plan.total);
        finish(&listing, &plan, &TorrentMeta::default(), &hashes).unwrap()
    });
    (dir, datas, plan, created)
}

/// The hashes of a made torrent are those of its files: each piece's
/// SHA-1 over the padded payload, each file's root from its blocks.
fn assert_hashes_match(files: &[(&str, usize)], format: TorrentFormat, piece: u32, threads: usize) {
    let (_dir, datas, plan, created) = made(files, format, piece, threads);
    let bytes = created.torrent_bytes();
    let metadata = crate::core::v2_test_torrent::metadata(&bytes);
    assert_eq!(metadata.lengths().total_pieces(), plan.pieces);
    let by_path = |path: &[String]| {
        let i = files
            .iter()
            .position(|(p, _)| p.split('/').eq(path.iter().map(String::as_str)))
            .unwrap();
        &datas[i]
    };
    if format.has_v1() {
        let mut padded = Vec::new();
        for entry in &plan.entries {
            match entry.pad {
                true => padded.resize(padded.len() + entry.length as usize, 0),
                false => padded.extend_from_slice(by_path(&entry.path)),
            }
        }
        for (i, chunk) in padded.chunks(piece as usize).enumerate() {
            let mut sha = Sha1::new();
            sha.update(chunk);
            let index = metadata.lengths().validate_piece_index(i as u32).unwrap();
            assert_eq!(
                metadata.info.v1_hash_matches(index, sha.finish()),
                Some(true),
                "piece {i}"
            );
        }
    }
    if format.has_v2() {
        let parsed = torrent_from_bytes(&bytes).unwrap();
        let layers = parsed.piece_layers.clone().unwrap();
        let info = parsed.info.data.validate().unwrap();
        let held = info.piece_layers(&layers).unwrap();
        let files = info.v2_files().unwrap();
        for (file, held) in files.iter().zip(held) {
            if file.path.first().map(String::as_str) == Some(".pad") {
                continue;
            }
            let (root, layer) = file_hashes(by_path(&file.path), u64::from(piece));
            assert_eq!(file.pieces_root, root, "{:?}", file.path);
            assert_eq!(held, layer, "{:?}", file.path);
        }
    }
}

#[test]
fn made_hashes_match_their_files() {
    let files: &[(&str, usize)] = &[
        ("a/one", 70_000),
        ("a/two", 16_384),
        ("b", 1),
        ("c/empty", 0),
        ("d/long", 300_000),
    ];
    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        for piece in [16 * 1024, 64 * 1024] {
            for threads in [1, 2, 4, 64] {
                assert_hashes_match(files, format, piece, threads);
            }
        }
    }
}

#[test]
fn a_single_file_makes_a_single_file_torrent() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join("movie.mkv");
    let data = payload(100_000, 7);
    std::fs::write(&at, &data).unwrap();
    let listing = list_source(&at, false).unwrap();
    assert!(listing.single_file);
    assert_eq!(listing.save_path, dir.path());
    let plan = plan(&listing, TorrentFormat::Hybrid, Some(32 * 1024)).unwrap();
    assert_eq!(plan.entries.len(), 1);
    let created = run_with(2, |run| {
        let hashes = hash(&listing, &plan, run).unwrap();
        finish(&listing, &plan, &TorrentMeta::default(), &hashes).unwrap()
    });
    let metadata = crate::core::v2_test_torrent::metadata(&created.torrent_bytes());
    assert_eq!(
        metadata
            .file_infos
            .iter()
            .filter(|f| !f.attrs.padding)
            .count(),
        1
    );
    assert_eq!(created.name(), "movie.mkv");
    assert!(created.info_hashes().v1.is_some() && created.info_hashes().v2.is_some());
}

#[test]
fn dotfiles_are_left_out_when_asked() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("src");
    std::fs::create_dir_all(root.join(".hidden")).unwrap();
    std::fs::write(root.join(".hidden/x"), b"x").unwrap();
    std::fs::write(root.join(".dot"), b"x").unwrap();
    assert_eq!(list_source(&root, false).unwrap().files.len(), 2);
    assert_eq!(
        list_source(&root, true).unwrap_err().code(),
        "ALL_FILES_FILTERED"
    );
    std::fs::write(root.join("seen"), b"x").unwrap();
    let listing = list_source(&root, true).unwrap();
    let paths: Vec<_> = listing.files.iter().map(|f| f.path.join("/")).collect();
    assert_eq!(paths, ["seen"]);
}

#[cfg(unix)]
#[test]
fn links_must_stay_inside_the_source() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("src");
    std::fs::create_dir_all(root.join("in")).unwrap();
    std::fs::write(root.join("in/file"), b"data").unwrap();
    std::os::unix::fs::symlink(root.join("in/file"), root.join("inside")).unwrap();
    let listing = list_source(&root, false).unwrap();
    assert_eq!(listing.files.len(), 2);

    std::fs::write(dir.path().join("outside"), b"secret").unwrap();
    std::os::unix::fs::symlink(dir.path().join("outside"), root.join("leak")).unwrap();
    assert_eq!(
        list_source(&root, false).unwrap_err().code(),
        "LINK_OUTSIDE_SOURCE"
    );
    std::fs::remove_file(root.join("leak")).unwrap();

    std::os::unix::fs::symlink(&root, root.join("in/loop")).unwrap();
    assert_eq!(list_source(&root, false).unwrap_err().code(), "LINK_LOOP");
}

#[test]
fn a_file_that_shrinks_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("src");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("a"), payload(50_000, 1)).unwrap();
    let listing = list_source(&root, false).unwrap();
    let plan = plan(&listing, TorrentFormat::Hybrid, Some(16 * 1024)).unwrap();
    std::fs::write(root.join("a"), payload(20_000, 1)).unwrap();
    let err = run_with(1, |run| hash(&listing, &plan, run).unwrap_err());
    assert_eq!(err.code(), "SOURCE_CHANGED");
}

#[test]
fn a_stop_ends_the_hashing() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("src");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("a"), payload(200_000, 1)).unwrap();
    let listing = list_source(&root, false).unwrap();
    let plan = plan(&listing, TorrentFormat::Hybrid, Some(16 * 1024)).unwrap();
    let progress = AtomicU64::new(0);
    let stop = AtomicBool::new(true);
    let run = HashRun {
        threads: 2,
        read_turns: ReadTurns::private(),
        progress: &progress,
        stop: &stop,
    };
    assert_eq!(hash(&listing, &plan, &run).unwrap_err().code(), "STOPPED");
}
