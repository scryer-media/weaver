// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::PathBuf;

use sevenz_turbo::{ArchiveReader, Password};

use super::*;
use crate::job::tests::{bytes, dir, make_set};
use crate::walk::walk_inputs;

const CODECS: [SevenZCodec; 3] = [
    SevenZCodec::Store,
    SevenZCodec::Lzma2 { level: 5 },
    SevenZCodec::Zstd { level: 3 },
];

// Each entry of the archive at `path`: a file's bytes, or `None` for a
// folder.
fn entries(path: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut reader = ArchiveReader::open(path, Password::empty()).expect("the archive opens");
    let mut out = BTreeMap::new();
    reader
        .for_each_entries(|entry, data| {
            let value = if entry.is_directory() {
                None
            } else {
                let mut bytes = Vec::new();
                data.read_to_end(&mut bytes)?;
                Some(bytes)
            };
            out.insert(entry.name().to_owned(), value);
            Ok(true)
        })
        .expect("every entry reads");
    out
}

fn write(path: &Path, inputs: ArchiveInputs<'_>, settings: SevenZSettings, threads: u32) {
    write_archive_with(
        path,
        inputs,
        &settings,
        threads,
        &PostCancel::new(),
        &|_| {},
    )
    .expect("the archive is written");
}

// Every codec, solid or not, holds each file's bytes and each empty file
// and empty folder, and its size is within the estimate.
#[test]
fn an_archive_holds_every_file_and_empty_entry_within_its_estimate() {
    let root = dir("archive-tree");
    let files = make_set(&root.0);
    let walked = walk_inputs(&root.0, &[PathBuf::from("set")]).unwrap();
    let inputs = ArchiveInputs {
        files: &walked.files,
        empty_files: &walked.empty_files,
        empty_dirs: &walked.empty_dirs,
    };
    let mut expected: BTreeMap<String, Option<Vec<u8>>> = files
        .iter()
        .map(|(name, data)| (name.clone(), Some(data.clone())))
        .collect();
    expected.insert("set/empty.bin".into(), Some(Vec::new()));
    expected.insert("set/nothing".into(), None);
    for codec in CODECS {
        for solid in [false, true] {
            let settings = SevenZSettings { codec, solid };
            let path = root.0.join("out.7z");
            write(&path, inputs, settings, 1);
            assert_eq!(entries(&path), expected, "{settings:?}");
            let size = std::fs::metadata(&path).unwrap().len();
            assert!(
                size <= archive_estimate(inputs, &settings),
                "{settings:?}: {size} bytes"
            );
        }
    }
}

// The estimate holds for bytes no codec can shrink, over many small files.
#[test]
fn the_estimate_holds_for_incompressible_files() {
    let root = dir("archive-noise");
    for index in 0..40 {
        let name = format!("noise/file {index:02} with a longer name ✓.bin");
        let path = root.0.join(&name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        // A small random-looking file, the last one large.
        let len = if index == 39 {
            300_000
        } else {
            17 + index * 31
        };
        std::fs::write(&path, bytes(len, 1_000 + index as u32)).unwrap();
    }
    let walked = walk_inputs(&root.0, &[PathBuf::from("noise")]).unwrap();
    let inputs = ArchiveInputs {
        files: &walked.files,
        empty_files: &walked.empty_files,
        empty_dirs: &walked.empty_dirs,
    };
    for codec in CODECS {
        for solid in [false, true] {
            let settings = SevenZSettings { codec, solid };
            let path = root.0.join("out.7z");
            write(&path, inputs, settings, 1);
            let size = std::fs::metadata(&path).unwrap().len();
            assert!(
                size <= archive_estimate(inputs, &settings),
                "{settings:?}: {size} bytes"
            );
        }
    }
}

// Plan 24.5: the same inputs make the same archive bytes on a second run,
// and LZMA2 the same at one thread and at four.
#[test]
fn each_codec_writes_the_same_bytes_twice_and_lzma2_at_any_thread_count() {
    let root = dir("archive-repro");
    let name = "data/big.bin";
    let path = root.0.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    // Compressible and long enough for several LZMA2 blocks.
    let mut data = Vec::new();
    for round in 0..48u32 {
        data.extend_from_slice(&bytes(64 * 1024, round % 5));
    }
    std::fs::write(&path, &data).unwrap();
    std::fs::write(root.0.join("data/small.bin"), bytes(5_000, 7)).unwrap();
    let walked = walk_inputs(&root.0, &[PathBuf::from("data")]).unwrap();
    let inputs = ArchiveInputs {
        files: &walked.files,
        empty_files: &walked.empty_files,
        empty_dirs: &walked.empty_dirs,
    };
    for codec in CODECS {
        for solid in [false, true] {
            let settings = SevenZSettings { codec, solid };
            let first = root.0.join("first.7z");
            let second = root.0.join("second.7z");
            write(&first, inputs, settings, 1);
            write(&second, inputs, settings, 1);
            assert_eq!(
                std::fs::read(&first).unwrap(),
                std::fs::read(&second).unwrap(),
                "{settings:?} twice"
            );
        }
    }
    // At level 1 the dictionary, and so each block, is 256 KiB: the 3 MiB
    // file is twelve blocks, enough for every thread to code some.
    for solid in [false, true] {
        let settings = SevenZSettings {
            codec: SevenZCodec::Lzma2 { level: 1 },
            solid,
        };
        let read = |threads: u32| {
            let path = root.0.join(format!("threads-{threads}.7z"));
            write(&path, inputs, settings, threads);
            std::fs::read(&path).unwrap()
        };
        let one = read(1);
        let two = read(2);
        let four = read(4);
        assert!(two == four, "solid={solid}: two threads and four differ");
        assert!(two == read(2), "solid={solid}: two threads differ twice");
        // Blocks coded apart are not the one stream a single thread codes.
        assert!(one != two, "solid={solid}: one thread and two agree");
    }
}

// A cancel between two files stops the archive there.
#[test]
fn a_cancel_while_reading_stops_the_archive() {
    let root = dir("archive-cancel");
    make_set(&root.0);
    let walked = walk_inputs(&root.0, &[PathBuf::from("set")]).unwrap();
    let inputs = ArchiveInputs {
        files: &walked.files,
        empty_files: &walked.empty_files,
        empty_dirs: &walked.empty_dirs,
    };
    for solid in [false, true] {
        let cancel = PostCancel::new();
        let done = RefCell::new(Vec::new());
        let error = write_archive(
            &root.0.join("out.7z"),
            inputs,
            &SevenZSettings {
                codec: SevenZCodec::Store,
                solid,
            },
            &cancel,
            &|index| {
                done.borrow_mut().push(index);
                cancel.cancel();
            },
        )
        .unwrap_err();
        assert!(matches!(error, ArchiveError::Cancelled), "{error}");
        assert_eq!(*done.borrow(), [0], "solid={solid}");
    }
}

// The LZMA2 memory figure is over the level's dictionary as sevenz-turbo
// sets it, and grows with the level; the other codecs have none.
#[test]
fn lzma2_memory_covers_the_dictionary_of_each_level() {
    let mut last = 0;
    for level in 0..=MAX_LZMA2_LEVEL {
        let codec = SevenZCodec::Lzma2 { level };
        let memory = lzma2_memory_bytes(codec).unwrap();
        let dictionary = content_methods(codec, LZMA2_THREADS)
            .options
            .as_ref()
            .unwrap()
            .get_lzma_dict_size();
        assert!(memory > u64::from(dictionary), "level {level}");
        assert!(memory >= last, "level {level}");
        last = memory;
    }
    assert_eq!(lzma2_memory_bytes(SevenZCodec::Store), None);
    assert_eq!(lzma2_memory_bytes(SevenZCodec::Zstd { level: 22 }), None);
}

// A file that grew since the plan is refused by name, not archived.
#[test]
fn a_file_that_changed_size_is_refused() {
    let root = dir("archive-changed");
    make_set(&root.0);
    let walked = walk_inputs(&root.0, &[PathBuf::from("set")]).unwrap();
    std::fs::write(root.0.join("set/one.bin"), b"now two").unwrap();
    for solid in [false, true] {
        let error = write_archive(
            &root.0.join("out.7z"),
            ArchiveInputs {
                files: &walked.files,
                empty_files: &walked.empty_files,
                empty_dirs: &walked.empty_dirs,
            },
            &SevenZSettings {
                codec: SevenZCodec::Store,
                solid,
            },
            &PostCancel::new(),
            &|_| {},
        )
        .unwrap_err();
        assert!(
            matches!(&error, ArchiveError::InputChanged { name } if name == "set/one.bin"),
            "{error}"
        );
    }
}
