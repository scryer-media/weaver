// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::PathBuf;

use super::*;
use crate::walk::FileTime;

fn walked(name: &str, size: u64) -> WalkedFile {
    WalkedFile {
        path: PathBuf::from("/nowhere").join(name),
        name: name.to_owned(),
        posted: name.rsplit('/').next().unwrap().to_owned(),
        size,
        modified: FileTime { secs: 0, nanos: 0 },
    }
}

// An LZMA2 block at level 3 is four 4 MiB dictionaries.
#[test]
fn an_lzma2_block_at_level_3_is_16_mib() {
    assert_eq!(lzma2_block_bytes(), 16 * 1024 * 1024);
}

// One thread on one core or for a member under one block; else a thread
// per block, at most one per core.
#[test]
fn lzma2_threads_follow_the_member_and_the_cores() {
    let block = lzma2_block_bytes();
    assert_eq!(lzma2_plan(block - 1, 8).threads, 1);
    assert_eq!(lzma2_plan(10, 8).threads, 1);
    assert_eq!(lzma2_plan(3 * block, 1).threads, 1);
    assert_eq!(lzma2_plan(3 * block, 0).threads, 1);
    assert_eq!(lzma2_plan(block, 8).threads, 1);
    assert_eq!(lzma2_plan(block + 1, 8).threads, 2);
    assert_eq!(lzma2_plan(3 * block, 8).threads, 3);
    assert_eq!(lzma2_plan(100 * block, 4).threads, 4);
    assert!(lzma2_plan(100 * block, 4).block == block);
    let options = |plan| {
        lzma2_methods(plan, None)[0]
            .options
            .as_ref()
            .unwrap()
            .get_lzma_dict_size()
    };
    assert_eq!(options(lzma2_plan(10, 8)), 4 * 1024 * 1024);
    assert_eq!(options(lzma2_plan(3 * block, 8)), 4 * 1024 * 1024);
}

// Without Compress every member is stored and nothing is read: the files
// need not exist.
#[test]
fn without_compress_every_member_is_stored_unread() {
    let files = [walked("a.txt", 10), walked("b.bin", 0)];
    let stored = member_decisions(
        &crate::files::local_files::LocalFiles::anywhere(),
        &files,
        SevenZSettings {
            compress: false,
            encrypt: false,
        },
    )
    .unwrap();
    assert_eq!(stored, [true, true]);
    let error = member_decisions(
        &crate::files::local_files::LocalFiles::anywhere(),
        &files,
        SevenZSettings {
            compress: true,
            encrypt: false,
        },
    )
    .unwrap_err();
    assert!(
        matches!(&error, ArchiveError::Read { name, .. } if name == "a.txt"),
        "{error}"
    );
}

// The LZMA2 folders start past the start header and the stored members;
// the estimate books framing for compressed members only.
#[test]
fn the_coded_folders_start_past_the_stored_ones() {
    let files = [walked("a", 100), walked("b", 1_000_000), walked("c", 7)];
    assert_eq!(coded_at(&files, &[true, false, true], false), 32 + 107);
    assert_eq!(coded_at(&files, &[false, false, false], false), 32);
    let inputs = ArchiveInputs {
        files: &files,
        empty_files: &[],
        empty_dirs: &[],
    };
    let stored = archive_estimate(inputs, &[true, true, true], false);
    let coded = archive_estimate(inputs, &[true, false, true], false);
    assert_eq!(coded - stored, 1_000_000 / 1024 + 64);
}

// The IV seed is derived from the job's seed: the same for the same job,
// another for another, and never the job's seed itself.
#[test]
fn the_iv_seed_is_derived_from_the_jobs() {
    let one = JobSeed([1; 32]);
    assert_eq!(iv_seed(&one), iv_seed(&JobSeed([1; 32])));
    assert_ne!(iv_seed(&one), iv_seed(&JobSeed([2; 32])));
    assert_ne!(iv_seed(&one), one.0);
}

// The LZMA2 memory figure covers a level 3 dictionary per thread, and is
// none when no member is compressed.
#[test]
fn lzma2_memory_covers_the_dictionary_of_each_thread() {
    let files = [walked("a", 100), walked("b", 3 * lzma2_block_bytes())];
    let seed = JobSeed([1; 32]);
    let inputs = ArchiveInputs {
        files: &files,
        empty_files: &[],
        empty_dirs: &[],
    };
    let stored = planned_archive("set", inputs, vec![true, true], &seed, false);
    assert_eq!(lzma2_memory_bytes(&stored, &files), None);
    let small = planned_archive("set", inputs, vec![false, true], &seed, false);
    let one = lzma2_memory_bytes(&small, &files).unwrap();
    assert!(one > 4 * 1024 * 1024);
    let large = planned_archive("set", inputs, vec![true, false], &seed, false);
    let threads = lzma2_plan(files[1].size, cores()).threads;
    assert_eq!(
        lzma2_memory_bytes(&large, &files),
        Some(one * u64::from(threads))
    );
}

// A saved folder and entry turn back into what they were taken from.
#[test]
fn a_saved_entry_is_the_entry() {
    let mut entry = ArchiveEntry::new_file("set/a b.bin");
    entry.size = 12;
    entry.has_stream = true;
    entry.has_crc = true;
    entry.crc = 0xdead_beef;
    entry.compressed_size = 9;
    let saved = SavedEntry::of(&entry);
    assert_eq!(SavedEntry::of(&saved.entry()), saved);
    let folder = SavedEntry::of(&ArchiveEntry::new_directory("set/nothing"));
    assert!(folder.directory);
    assert_eq!(SavedEntry::of(&folder.entry()), folder);
}
