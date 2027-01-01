// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::sync::atomic::{AtomicU64, Ordering};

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
                modified_ms: None,
                attrs: FileAttrs::default(),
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
            let pieces = usize::try_from(entry.length.div_ceil(u64::from(piece))).unwrap();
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
    write::torrent(&plan, &meta, &hashes).0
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
    assert_eq!(err.code().as_str(), "NAME_CLASH");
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
    assert_eq!(err.code().as_str(), "TOO_MANY_PIECES");
    assert_eq!(err.fits(), Some(0x8000));
}

#[test]
fn empty_sources_are_refused() {
    let l = listing("e", false, &[("a", 0), ("b", 0)]);
    assert_eq!(
        plan(&l, TorrentFormat::Hybrid, None)
            .unwrap_err()
            .code()
            .as_str(),
        "ZERO_SIZE"
    );
    let l = listing("e", false, &[]);
    assert_eq!(
        plan(&l, TorrentFormat::Hybrid, None)
            .unwrap_err()
            .code()
            .as_str(),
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
    let (out, _) = write::torrent(&p, &meta, &hashes);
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
    let stop = Stop::new();
    f(&HashRun {
        threads,
        reads: SourceReads::AtOnce,
        read_turns: ReadTurns::private(),
        progress: &progress,
        stop: &stop,
        hints: &NoHints,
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
        let data = payload(*len, u8::try_from(i).unwrap());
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
                true => padded.resize(padded.len() + usize::try_from(entry.length).unwrap(), 0),
                false => padded.extend_from_slice(by_path(&entry.path)),
            }
        }
        for (i, chunk) in padded.chunks(piece as usize).enumerate() {
            let mut sha = Sha1::new();
            sha.update(chunk);
            let index = metadata
                .lengths()
                .validate_piece_index(u32::try_from(i).unwrap())
                .unwrap();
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
        list_source(&root, true).unwrap_err().code().as_str(),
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
        list_source(&root, false).unwrap_err().code().as_str(),
        "LINK_OUTSIDE_SOURCE"
    );
    std::fs::remove_file(root.join("leak")).unwrap();

    std::os::unix::fs::symlink(&root, root.join("in/loop")).unwrap();
    assert_eq!(
        list_source(&root, false).unwrap_err().code().as_str(),
        "LINK_LOOP"
    );
}

/// The turns of a volume that does not read whole pieces, where threads
/// read runs of pieces, and of one that does, where the pieces are read
/// in order.
fn both_volumes() -> [ReadTurns; 2] {
    [
        ReadTurns::private(),
        ReadTurns::new(std::sync::Arc::new(tokio::sync::Semaphore::new(1)), true),
    ]
}

#[test]
fn a_file_that_shrinks_is_refused() {
    for turns in both_volumes() {
        for threads in [1, 4] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("src");
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join("a"), payload(50_000, 1)).unwrap();
            std::fs::write(root.join("b"), payload(900_000, 2)).unwrap();
            let listing = list_source(&root, false).unwrap();
            let plan = plan(&listing, TorrentFormat::Hybrid, Some(16 * 1024)).unwrap();
            std::fs::write(root.join("a"), payload(20_000, 1)).unwrap();
            let progress = AtomicU64::new(0);
            let stop = Stop::new();
            let run = HashRun {
                threads,
                reads: SourceReads::AtOnce,
                read_turns: turns.clone(),
                progress: &progress,
                stop: &stop,
                hints: &NoHints,
            };
            let err = hash(&listing, &plan, &run).unwrap_err();
            assert_eq!(err.code().as_str(), "SOURCE_CHANGED", "{threads} threads");
        }
    }
}

/// A file written again at the length it had is a source that changed: its
/// modified time is no longer the one it was listed with.
#[test]
fn a_source_rewritten_at_its_length_changed() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("src");
    std::fs::create_dir_all(&root).unwrap();
    let at = root.join("a");
    std::fs::write(&at, payload(200_000, 1)).unwrap();
    let listing = list_source(&root, false).unwrap();
    let plan = plan(&listing, TorrentFormat::Hybrid, Some(16384)).unwrap();
    run_with(2, |run| hash(&listing, &plan, run)).unwrap();

    std::fs::write(&at, payload(200_000, 2)).unwrap();
    let listed = std::time::Duration::from_millis(listing.files[0].modified_ms.unwrap() as u64);
    std::fs::File::options()
        .write(true)
        .open(&at)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + listed + std::time::Duration::from_secs(2))
        .unwrap();
    let err = run_with(2, |run| hash(&listing, &plan, run)).unwrap_err();
    assert_eq!(err.code().as_str(), "SOURCE_CHANGED");
}

#[test]
fn a_stop_ends_the_hashing() {
    for turns in both_volumes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("src");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("a"), payload(200_000, 1)).unwrap();
        let listing = list_source(&root, false).unwrap();
        let plan = plan(&listing, TorrentFormat::Hybrid, Some(16 * 1024)).unwrap();
        let progress = AtomicU64::new(0);
        let stop = Stop::new();
        stop.stop();
        let run = HashRun {
            threads: 2,
            reads: SourceReads::AtOnce,
            read_turns: turns,
            progress: &progress,
            stop: &stop,
            hints: &NoHints,
        };
        assert_eq!(
            hash(&listing, &plan, &run).unwrap_err().code().as_str(),
            "STOPPED"
        );
    }
}

/// A stop set once a read slice is hashed ends the threads before their
/// next slice: every thread sets it after its first, so none hashes more
/// than one, and one thread hashes exactly one.
#[test]
fn a_stop_mid_span_ends_the_workers() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("src");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("a"), payload(40 << 20, 1)).unwrap();
    let listing = list_source(&root, false).unwrap();
    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        let plan = plan(&listing, format, Some(16 * 1024)).unwrap();
        for threads in [1, 2, 4] {
            let progress = AtomicU64::new(0);
            let stop = Stop::new();
            let run = HashRun {
                threads,
                reads: SourceReads::AtOnce,
                read_turns: ReadTurns::private(),
                progress: &progress,
                stop: &stop,
                hints: &NoHints,
            };
            let err = hash::by_workers(&listing, &plan, &run, &|| stop.stop()).unwrap_err();
            assert_eq!(err.code().as_str(), "STOPPED");
            let slice = crate::file_ops::CHECK_MEMORY.slice as u64;
            let hashed = progress.load(Ordering::Relaxed);
            assert!(hashed <= slice * threads as u64, "{hashed}");
            assert!(hashed >= slice, "{hashed}");
            if threads == 1 {
                assert_eq!(hashed, slice);
            }
        }
    }
}

/// A run waiting for its read turn ends when it is stopped: every turn of
/// the volume is held, and the stop wakes the wait. A volume that reads
/// whole pieces counts a piece, then waits to read it: the stop comes once
/// it has, so it finds the run waiting or about to, and no piece follows.
#[test]
fn a_stop_ends_the_wait_for_a_turn() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("src");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("a"), payload(100_000, 1)).unwrap();
    let listing = list_source(&root, false).unwrap();
    let plan = plan(&listing, TorrentFormat::Hybrid, Some(16 * 1024)).unwrap();
    for (reads, whole_pieces) in [
        (SourceReads::AtOnce, false),
        (SourceReads::InOrder, false),
        (SourceReads::InOrder, true),
    ] {
        let turns = std::sync::Arc::new(tokio::sync::Semaphore::new(2));
        let _held = turns.clone().try_acquire_many_owned(2).unwrap();
        let progress = AtomicU64::new(0);
        let stop = Stop::new();
        let run = HashRun {
            threads: 2,
            reads,
            read_turns: ReadTurns::new(turns, whole_pieces),
            progress: &progress,
            stop: &stop,
            hints: &NoHints,
        };
        let err = std::thread::scope(|s| {
            let waiting = s.spawn(|| hash(&listing, &plan, &run));
            while whole_pieces && progress.load(Ordering::Relaxed) == 0 {
                std::thread::yield_now();
            }
            stop.stop();
            waiting.join().unwrap()
        })
        .unwrap_err();
        let case = format!("{reads:?}, whole pieces {whole_pieces}");
        assert_eq!(err.code().as_str(), "STOPPED", "{case}");
        let counted = if whole_pieces { 16 * 1024 } else { 0 };
        assert_eq!(progress.load(Ordering::Relaxed), counted, "{case}");
    }
}

/// Hints a run gives, counted.
#[derive(Default)]
struct CountedHints(AtomicU64);

impl ReadHints for CountedHints {
    fn sequential(&self, _: &std::fs::File) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    fn will_read(&self, _: &std::fs::File, _: u64, _: u64) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

/// Only a run that reads at once, on a volume that does not read whole
/// pieces, hashes on its workers; the workers alone give hints, as they
/// read spans of files longer than a read slice. Every path makes the same
/// hashes.
#[test]
fn the_reads_pick_the_path() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("src");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("a"), payload(3 << 20, 1)).unwrap();
    std::fs::write(root.join("b"), payload(100_000, 2)).unwrap();
    let listing = list_source(&root, false).unwrap();
    let spinning = ReadTurns::new(std::sync::Arc::new(tokio::sync::Semaphore::new(1)), true);
    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        let plan = plan(&listing, format, Some(16 * 1024)).unwrap();
        let mut made = Vec::new();
        for (reads, turns, workers) in [
            (SourceReads::AtOnce, ReadTurns::private(), true),
            (SourceReads::InOrder, ReadTurns::private(), false),
            (SourceReads::AtOnce, spinning.clone(), false),
            (SourceReads::InOrder, spinning.clone(), false),
        ] {
            let case = format!("{format:?} {reads:?} whole pieces {}", turns.whole_pieces());
            let (progress, stop, hints) = (AtomicU64::new(0), Stop::new(), CountedHints::default());
            let run = HashRun {
                threads: 4,
                reads,
                read_turns: turns,
                progress: &progress,
                stop: &stop,
                hints: &hints,
            };
            made.push(hash(&listing, &plan, &run).unwrap());
            assert_eq!(hints.0.load(Ordering::Relaxed) > 0, workers, "{case}");
        }
        assert!(made.windows(2).all(|w| w[0] == w[1]), "{format:?}");
    }
}

/// A span holds whole pieces, at least [`hash::SPAN`] bytes but for the
/// last, and never ends inside a file smaller than that: such a file is
/// read by one thread, through one handle.
#[test]
fn spans_keep_small_files_whole() {
    let span = hash::SPAN;
    let lengths = [
        span / 3,
        span - 1,
        span + 1,
        5,
        3 * span,
        span / 2 + 7,
        span / 2,
        1,
        0,
        2 * span - 3,
        span / 5,
    ];
    let files: Vec<(String, u64)> = lengths
        .iter()
        .enumerate()
        .map(|(i, len)| (format!("d/f{i:02}"), *len))
        .collect();
    let files: Vec<(&str, u64)> = files.iter().map(|(p, l)| (p.as_str(), *l)).collect();
    let l = listing("t", false, &files);
    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        for piece in [16u32 << 10, 1 << 20, 4 << 20, 16 << 20] {
            let plan = plan(&l, format, Some(piece)).unwrap();
            let piece = u64::from(piece);
            let spans = hash::probe::spans(&l, &plan);
            let case = format!("{format:?} {piece}");
            assert_eq!(spans.first().unwrap().start, 0, "{case}");
            assert_eq!(spans.last().unwrap().end, u64::from(plan.pieces), "{case}");
            for pair in spans.windows(2) {
                assert_eq!(pair[0].end, pair[1].start, "{case}");
            }
            let mut start = 0;
            for entry in &plan.entries {
                let end = start + entry.length;
                for s in &spans[..spans.len() - 1] {
                    let bytes = (s.end - s.start) * piece;
                    assert!(bytes >= span, "{case}");
                    let cut = s.end * piece;
                    // Where pieces are shared, a span stops growing at
                    // twice the least.
                    let capped = !format.has_v2() && bytes >= 2 * span;
                    if !entry.pad && entry.length < span && !capped {
                        assert!(!(start < cut && cut < end), "{case}: cuts {entry:?}");
                    }
                }
                start = end;
            }
        }
    }
}

/// The payloads of [`the_paths_make_the_same_torrent`]: one file, and a
/// folder of small files of every awkward length, padded between them
/// in v2 and hybrid.
fn seeded_payloads(dir: &Path) -> Vec<PathBuf> {
    let single = dir.join("single.bin");
    std::fs::write(&single, payload(2_500_000, 9)).unwrap();
    let tree = dir.join("tree");
    let lengths = [
        0, 1, 2, 16_383, 16_384, 16_385, 40_000, 65_536, 100_001, 262_143, 262_144, 262_145,
        300_000, 524_288, 1_048_575, 1_048_577, 7, 3_000, 99_999, 131_072,
    ];
    for (i, len) in lengths.into_iter().enumerate() {
        let at = tree.join(format!("d{}/f{i:02}", i % 3));
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        std::fs::write(&at, payload(len, u8::try_from(i).unwrap())).unwrap();
    }
    vec![single, tree]
}

/// The threads that read runs of pieces make the hashes, and the torrent
/// file, the check that reads the pieces in order makes: for each format,
/// pieces below, at and above a read slice, and any number of threads.
#[test]
fn the_paths_make_the_same_torrent() {
    let dir = tempfile::tempdir().unwrap();
    let meta = TorrentMeta {
        creation_date: Some(1337),
        trackers: vec![vec!["http://t.example/announce".into()]],
        ..Default::default()
    };
    for source in seeded_payloads(dir.path()) {
        let listing = list_source(&source, false).unwrap();
        for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
            for piece in [16 << 10, 256 << 10, 1 << 20] {
                let plan = plan(&listing, format, Some(piece)).unwrap();
                let ordered = run_with(2, |run| hash::in_order(&listing, &plan, run).unwrap());
                let want = finish(&listing, &plan, &meta, &ordered).unwrap();
                for threads in [1, 2, 4, 64] {
                    let case = format!("{source:?} {format:?} {piece} on {threads}");
                    let by_workers = run_with(threads, |run| {
                        let hashes = hash::by_workers(&listing, &plan, run, &|| {}).unwrap();
                        assert_eq!(run.progress.load(Ordering::Relaxed), plan.total, "{case}");
                        hashes
                    });
                    assert_eq!(by_workers, ordered, "{case}");
                    let got = finish(&listing, &plan, &meta, &by_workers).unwrap();
                    assert_eq!(got.torrent_bytes(), want.torrent_bytes(), "{case}");
                    assert_eq!(got.info_hashes(), want.info_hashes(), "{case}");
                }
            }
        }
    }
}

/// The info hashes a made torrent names are those a client that loads it
/// takes.
#[test]
fn made_info_hashes_are_the_loaded_ones() {
    let files: &[(&str, usize)] = &[("a", 70_000), ("b/c", 20_000)];
    for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
        let (_dir, _, _, created) = made(files, format, 16 * 1024, 2);
        let loaded = hash::load(&created.torrent_bytes()).unwrap();
        assert_eq!(created.info_hashes(), loaded.info_hashes, "{format:?}");
    }
}

/// A thread making a torrent holds one read slice and the block hashes of
/// one piece, sized when it starts and never grown.
#[test]
fn a_worker_holds_one_slice_and_one_pieces_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let slice = crate::file_ops::CHECK_MEMORY.slice;
    for source in seeded_payloads(dir.path()) {
        let listing = list_source(&source, false).unwrap();
        for format in [TorrentFormat::V1, TorrentFormat::V2, TorrentFormat::Hybrid] {
            for piece in [16u32 << 10, 48 << 10, 256 << 10, 4 << 20] {
                let Ok(plan) = plan(&listing, format, Some(piece)) else {
                    continue;
                };
                let (before, after, run_pieces) = hash::probe::worker_memory(&listing, &plan);
                let blocks = match format.has_v2() {
                    true => piece as usize / 16384,
                    false => 0,
                };
                let case = format!("{format:?} {piece}");
                assert_eq!(
                    before,
                    [slice, blocks, usize::try_from(run_pieces).unwrap()],
                    "{case}"
                );
                assert_eq!(after, before, "{case}");
                // A run fills a slice, with fewer than a piece more.
                let run = run_pieces * u64::from(piece);
                assert!(
                    run >= slice as u64 && run - (slice as u64) < u64::from(piece),
                    "{case}"
                );
            }
        }
    }
}

/// A tracker's copy that keeps `info` shares the info hash; one that adds
/// a source over the same data, or drops the v2 keys of a hybrid, is the
/// same data; one over other pieces is not.
#[test]
fn a_trackers_copy_is_compared_by_its_hash_sets() {
    let files = [("a.bin", 40_000), ("b/c.bin", 70_000)];
    let (dir, _, plan, first) = made(&files, TorrentFormat::Hybrid, 16384, 2);
    let ours = first.torrent_bytes();
    let listing = list_source(&dir.path().join("src"), false).unwrap();
    let hashes = run_with(1, |run| hash(&listing, &plan, run).unwrap());
    let copy = |plan: &Plan, meta: TorrentMeta, hashes: &Hashes| {
        finish(&listing, plan, &meta, hashes)
            .unwrap()
            .torrent_bytes()
    };

    let announced = TorrentMeta {
        trackers: vec![vec!["https://t.example/announce".to_owned()]],
        ..Default::default()
    };
    assert_eq!(
        compare(&ours, &copy(&plan, announced, &hashes)).unwrap(),
        Sameness::SameInfoHash
    );
    let sourced = TorrentMeta {
        source: Some("TRK".to_owned()),
        ..Default::default()
    };
    assert_eq!(
        compare(&ours, &copy(&plan, sourced.clone(), &hashes)).unwrap(),
        Sameness::SameData
    );
    let v1_only = Plan {
        format: TorrentFormat::V1,
        ..plan.clone()
    };
    let v1_hashes = Hashes {
        v1: hashes.v1.clone(),
        ..Hashes::default()
    };
    assert_eq!(
        compare(&ours, &copy(&v1_only, sourced.clone(), &v1_hashes)).unwrap(),
        Sameness::SameData,
        "a copy without v2 that keeps every v1 hash"
    );
    let mut other = hashes.clone();
    other.v1[0][0] ^= 1;
    assert_eq!(
        compare(&ours, &copy(&plan, sourced, &other)).unwrap(),
        Sameness::Different
    );
    let (_dir, _, _, bigger) = made(&files, TorrentFormat::Hybrid, 32768, 1);
    assert_eq!(
        compare(&ours, &bigger.torrent_bytes()).unwrap(),
        Sameness::Different,
        "another piece length"
    );
}

/// A fixture's payload byte `i` of the file seeded `seed`.
fn seeded(len: usize, seed: u64) -> Vec<u8> {
    (0..len as u64)
        .map(|i| (((i * 31 + seed * 7) * 2_654_435_761) >> 13).to_le_bytes()[0])
        .collect()
}

/// Torrents another client made from seeded payloads, in
/// `resources/test/made/`: made here from the same payloads and fields,
/// each is the same to the byte.
#[test]
fn made_torrents_match_their_fixtures() {
    const TREE: &[(&str, usize, u64)] = &[
        ("café/naïve.bin", 9_000, 1),
        ("日本語/ファイル.bin", 21_345, 2),
        ("Ünïcödé.bin", 33_690, 3),
        ("emoji_😀.bin", 1, 4),
        ("empty.bin", 0, 5),
        ("B/x.bin", 17_000, 6),
        ("a/y.bin", 20_001, 7),
        ("a/d/e.bin", 5, 8),
        ("Z.bin", 16_384, 9),
    ];
    let full = TorrentMeta {
        trackers: vec![
            vec![
                "http://a.example/announce".into(),
                "http://b.example/announce".into(),
            ],
            vec!["udp://c.example:6969/announce".into()],
        ],
        web_seeds: vec!["http://seed.example/files/".into()],
        comment: Some("made for a test".into()),
        created_by: Some("Weaver test".into()),
        creation_date: Some(1_700_000_000),
        private: true,
        source: Some("SRC".into()),
        ssl_cert: None,
    };
    let tracked = TorrentMeta {
        trackers: vec![vec!["http://a.example/announce".into()]],
        created_by: Some("libtorrent".into()),
        creation_date: Some(1_700_000_000),
        private: true,
        ..Default::default()
    };
    let bare = TorrentMeta {
        creation_date: Some(1),
        ..Default::default()
    };
    // A URL given twice keeps its first place, as libtorrent's
    // `add_tracker` keeps it.
    let repeated = TorrentMeta {
        trackers: tracker_tiers(vec![
            vec![
                "http://a.example/announce".into(),
                "http://b.example/announce".into(),
            ],
            vec![
                "http://a.example/announce".into(),
                "udp://c.example:6969/announce".into(),
            ],
            vec!["http://b.example/announce".into()],
        ]),
        created_by: Some("libtorrent".into()),
        creation_date: Some(1_700_000_000),
        ..Default::default()
    };
    macro_rules! fixture {
        ($name:literal) => {
            include_bytes!(concat!("../../resources/test/made/", $name, ".torrent")).as_slice()
        };
    }
    type Files = &'static [(&'static str, usize, u64)];
    type Case<'a> = (
        &'a [u8],
        Files,
        bool,
        TorrentFormat,
        Option<u32>,
        &'a TorrentMeta,
    );
    let cases: [Case; 16] = [
        (
            fixture!("single-v1"),
            &[("single.bin", 100_000, 11)],
            true,
            TorrentFormat::V1,
            Some(16384),
            &full,
        ),
        (
            fixture!("single-v2"),
            &[("single.bin", 100_000, 11)],
            true,
            TorrentFormat::V2,
            Some(16384),
            &full,
        ),
        (
            fixture!("single-hybrid"),
            &[("single.bin", 100_000, 11)],
            true,
            TorrentFormat::Hybrid,
            Some(16384),
            &full,
        ),
        (
            fixture!("tiny-v1"),
            &[("tiny.bin", 5_000, 12)],
            true,
            TorrentFormat::V1,
            None,
            &bare,
        ),
        (
            fixture!("tiny-v2"),
            &[("tiny.bin", 5_000, 12)],
            true,
            TorrentFormat::V2,
            None,
            &bare,
        ),
        (
            fixture!("tiny-hybrid"),
            &[("tiny.bin", 5_000, 12)],
            true,
            TorrentFormat::Hybrid,
            None,
            &bare,
        ),
        (
            fixture!("tree-v1"),
            TREE,
            false,
            TorrentFormat::V1,
            None,
            &tracked,
        ),
        (
            fixture!("tree-v2"),
            TREE,
            false,
            TorrentFormat::V2,
            None,
            &tracked,
        ),
        (
            fixture!("tree-hybrid"),
            TREE,
            false,
            TorrentFormat::Hybrid,
            None,
            &tracked,
        ),
        (
            fixture!("auto32k-v1"),
            &[("auto.bin", 2_684_356, 13)],
            true,
            TorrentFormat::V1,
            None,
            &bare,
        ),
        (
            fixture!("auto32k-v2"),
            &[("auto.bin", 2_684_356, 13)],
            true,
            TorrentFormat::V2,
            None,
            &bare,
        ),
        (
            fixture!("auto32k-hybrid"),
            &[("auto.bin", 2_684_356, 13)],
            true,
            TorrentFormat::Hybrid,
            None,
            &bare,
        ),
        (
            fixture!("boundary-hybrid"),
            &[("exact.bin", 32_768, 14)],
            true,
            TorrentFormat::Hybrid,
            Some(16384),
            &tracked,
        ),
        (
            fixture!("dup-v1"),
            &[("dup.bin", 40_000, 16)],
            true,
            TorrentFormat::V1,
            Some(16384),
            &repeated,
        ),
        (
            fixture!("dup-v2"),
            &[("dup.bin", 40_000, 16)],
            true,
            TorrentFormat::V2,
            Some(16384),
            &repeated,
        ),
        (
            fixture!("dup-hybrid"),
            &[("dup.bin", 40_000, 16)],
            true,
            TorrentFormat::Hybrid,
            Some(16384),
            &repeated,
        ),
    ];
    for (i, (want, files, single, format, piece, meta)) in cases.into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let root = match single {
            true => dir.path().to_owned(),
            false => dir.path().join("tree"),
        };
        for (path, len, seed) in files {
            let at = root.join(path);
            std::fs::create_dir_all(at.parent().unwrap()).unwrap();
            std::fs::write(&at, seeded(*len, *seed)).unwrap();
        }
        let source = match single {
            true => root.join(files[0].0),
            false => root,
        };
        let listing = list_source(&source, false).unwrap();
        let plan = plan(&listing, format, piece).unwrap();
        let hashes = run_with(2, |run| hash(&listing, &plan, run).unwrap());
        let made = finish(&listing, &plan, meta, &hashes).unwrap();
        assert_eq!(made.torrent_bytes().as_ref(), want, "case {i} {format:?}");
    }
}

/// A single file its owner may run carries `attr` `x` in each listing a
/// format writes, as libtorrent's `list_files` gives it: the same to the
/// byte as `resources/test/made/exec-*`. Unix only: the mode bit is what
/// is read, and Windows has none to set.
#[cfg(unix)]
#[test]
fn an_executable_single_file_matches_its_fixtures() {
    use std::os::unix::fs::PermissionsExt;
    let bare = TorrentMeta {
        creation_date: Some(1),
        ..Default::default()
    };
    let cases: [(&[u8], TorrentFormat); 3] = [
        (
            include_bytes!("../../resources/test/made/exec-v1.torrent"),
            TorrentFormat::V1,
        ),
        (
            include_bytes!("../../resources/test/made/exec-v2.torrent"),
            TorrentFormat::V2,
        ),
        (
            include_bytes!("../../resources/test/made/exec-hybrid.torrent"),
            TorrentFormat::Hybrid,
        ),
    ];
    for (want, format) in cases {
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path().join("exec.bin");
        std::fs::write(&at, seeded(70_000, 15)).unwrap();
        std::fs::set_permissions(&at, std::fs::Permissions::from_mode(0o755)).unwrap();
        let listing = list_source(&at, false).unwrap();
        assert!(listing.files[0].attrs.executable);
        let plan = plan(&listing, format, Some(16384)).unwrap();
        let hashes = run_with(2, |run| hash(&listing, &plan, run).unwrap());
        let made = finish(&listing, &plan, &bare, &hashes).unwrap();
        assert_eq!(made.torrent_bytes().as_ref(), want, "{format:?}");
    }
}

/// A folder's files carry no attributes, whatever their mode, as
/// qBittorrent lists a folder by name and size only.
#[cfg(unix)]
#[test]
fn a_folders_files_carry_no_attributes() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("tree");
    std::fs::create_dir_all(&root).unwrap();
    let at = root.join("run.sh");
    std::fs::write(&at, b"#!/bin/sh").unwrap();
    std::fs::set_permissions(&at, std::fs::Permissions::from_mode(0o755)).unwrap();
    let listing = list_source(&root, false).unwrap();
    assert_eq!(listing.files[0].attrs, FileAttrs::default());
}

/// A hidden single file is written `h` before `x`, libtorrent's order
/// (`get_file_attrs`), at the head of a v1 info dict and in its v2 leaf.
/// The hidden flag is read on Windows only, where no fixture can be made
/// here, so the encoding is checked directly.
#[test]
fn hidden_and_executable_attrs_are_written_in_libtorrents_order() {
    let mut listing = listing("h.bin", true, &[("h.bin", 5_000)]);
    listing.files[0].attrs = FileAttrs {
        hidden: true,
        executable: true,
    };
    let torrent = golden(&listing, TorrentFormat::Hybrid, 16384);
    let info = torrent
        .windows(b"4:infod".len())
        .position(|w| w == b"4:infod")
        .unwrap();
    assert!(torrent[info..].starts_with(b"4:infod4:attr2:hx9:file tree"));
    assert!(
        torrent
            .windows(b"d4:attr2:hx6:lengthi5000e11:pieces root".len())
            .any(|w| w == b"d4:attr2:hx6:lengthi5000e11:pieces root")
    );
}

/// With dot files ignored, a single file whose name starts with a dot
/// leaves nothing, as qBittorrent's filter leaves nothing of it.
#[test]
fn a_dotted_single_file_is_all_filtered() {
    let dir = tempfile::tempdir().unwrap();
    let at = dir.path().join(".hidden.bin");
    std::fs::write(&at, b"data").unwrap();
    assert_eq!(
        list_source(&at, true).unwrap_err().code().as_str(),
        "ALL_FILES_FILTERED"
    );
    assert_eq!(list_source(&at, false).unwrap().files.len(), 1);
}

#[test]
fn repeated_tracker_urls_keep_their_first_place() {
    let tiers = tracker_tiers(vec![
        vec!["a".into(), "".into(), "a".into()],
        vec!["a".into()],
        vec!["b".into(), "c".into()],
        vec![],
        vec!["c".into(), "d".into()],
    ]);
    assert_eq!(
        tiers,
        vec![
            vec!["a".to_owned()],
            vec!["b".to_owned(), "c".to_owned()],
            vec!["d".to_owned()]
        ]
    );
}
