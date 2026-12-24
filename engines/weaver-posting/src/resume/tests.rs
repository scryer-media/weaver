// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use sevenz_turbo::{ArchiveEntry, ArchiveWriter, BlockIv, SourceReader, stream_block};

use super::*;
use crate::archive::{lzma2_methods, lzma2_plan, stored_methods};
use crate::par3_sizing::par3_shape;

pub(crate) fn plan() -> JobPlan {
    let identity = IdentityPlan {
        seed: JobSeed([3; 32]),
        obfuscation: Obfuscation::Names,
        from: "poster <poster@example.invalid>".into(),
        domain: None,
    };
    let mut settings = JobSettings::new(identity, vec!["alt.binaries.test".into()], 1_700, 4);
    settings.check_delay = Duration::new(5, 250);
    settings.keep_staging = true;
    let base = PathBuf::from("/data/jobs");
    JobPlan {
        name: "set".into(),
        files: vec![
            WalkedFile {
                path: base.join("set/a b.bin"),
                name: "set/a b.bin".into(),
                posted: "a b.bin".into(),
                size: 70 * 716_800,
                modified: FileTime {
                    secs: -5,
                    nanos: 999_999_999,
                },
            },
            WalkedFile {
                path: base.join("set/ünï.bin"),
                name: "set/ünï.bin".into(),
                posted: "ünï.bin".into(),
                size: 1,
                modified: FileTime { secs: 7, nanos: 0 },
            },
        ],
        base,
        empty_files: vec!["set/empty".into()],
        empty_paths: vec![PathBuf::from("/data/jobs/set/empty")],
        empty_dirs: vec!["set/nothing".into()],
        renames: Renames::default(),
        left_out: LeftOut::default(),
        archive: None,
        par2: Some(Par2Shape {
            slice_bytes: 716_800,
            input_blocks: 71,
            recovery_blocks: 7,
            volumes: vec![1, 2, 4],
        }),
        par3: None,
        settings,
    }
}

pub(crate) fn checkpoint() -> PostCheckpoint {
    let mut delivered = DeliveredParts::new(70);
    for part in [0, 1, 63, 64, 69] {
        delivered.set(part);
    }
    PostCheckpoint {
        staging: vec![
            RecoveryFile {
                name: "set.par2".into(),
                size: 40_000,
                blake3: [0xa5; 32],
                par2_blake3_pin: Some([0xc3; 32]),
            },
            RecoveryFile {
                name: "set.vol0+1.par2".into(),
                size: 760_000,
                blake3: [0x5a; 32],
                par2_blake3_pin: None,
            },
        ],
        files: vec![
            FileCheckpoint {
                delivered,
                exceptions: vec![
                    PartException {
                        part: 2,
                        attempt: 1,
                        server_id: None,
                    },
                    PartException {
                        part: 63,
                        attempt: 0,
                        server_id: Some("own@server".into()),
                    },
                ],
                first_accepted: Some(1_800_000_123),
                mark: 66,
                hashes: None,
                owed: vec![
                    (5, StableServerId(7)),
                    (9, StableServerId(2)),
                    (10, StableServerId(7)),
                ],
            },
            FileCheckpoint {
                delivered: DeliveredParts::new(1),
                exceptions: Vec::new(),
                first_accepted: None,
                mark: 1,
                hashes: Some(WholeFileHashes {
                    crc32: 0xdead_beef,
                    blake3: [0x11; 32],
                }),
                owed: Vec::new(),
            },
        ],
        archive: None,
    }
}

fn decode(plan: &JobPlan) -> Result<JobPlan, ResumeError> {
    decode_plan(&encode_plan(plan).unwrap())
}

#[test]
fn a_plan_and_a_checkpoint_each_decode_to_themselves() {
    let plan = plan();
    assert_eq!(decode(&plan).unwrap(), plan);
    let checkpoint = checkpoint();
    let bytes = checkpoint.encode().unwrap();
    assert_eq!(PostCheckpoint::decode(&bytes, &plan).unwrap(), checkpoint);

    let fresh = PostCheckpoint::default();
    let bytes = fresh.encode().unwrap();
    assert_eq!(PostCheckpoint::decode(&bytes, &plan).unwrap(), fresh);
}

// A BLAKE3 index pin is kept only for the job's PAR2 index file: on a
// volume, or on any file of a job that makes no PAR2 set, it is refused.
#[test]
fn a_pin_on_a_file_other_than_the_par2_index_is_refused() {
    let refused = Err(ResumeError::Value(
        "a BLAKE3 index pin on a file other than the PAR2 index",
    ));
    let mut on_volume = checkpoint();
    on_volume.staging[1].par2_blake3_pin = Some([1; 32]);
    let bytes = on_volume.encode().unwrap();
    assert_eq!(PostCheckpoint::decode(&bytes, &plan()), refused);

    let mut no_par2 = plan();
    no_par2.par2 = None;
    no_par2.settings.recovery = Recovery::None;
    let bytes = checkpoint().encode().unwrap();
    assert_eq!(PostCheckpoint::decode(&bytes, &no_par2), refused);
}

// A checkpoint lists at most `MAX_OWED_CHECKS` owed checks over its files.
#[test]
fn a_checkpoint_past_the_owed_check_bound_is_refused() {
    let plan = plan();
    let parts = MAX_OWED_CHECKS as u32 + 1;
    let file = |owed: u32| FileCheckpoint {
        delivered: DeliveredParts::new(parts),
        exceptions: Vec::new(),
        first_accepted: None,
        mark: 0,
        hashes: None,
        owed: (0..owed).map(|part| (part, StableServerId(1))).collect(),
    };
    let at_bound = PostCheckpoint {
        staging: Vec::new(),
        files: vec![file(MAX_OWED_CHECKS as u32 - 1), file(1)],
        archive: None,
    };
    let bytes = at_bound.encode().unwrap();
    assert_eq!(PostCheckpoint::decode(&bytes, &plan).unwrap(), at_bound);
    let past = PostCheckpoint {
        files: vec![file(MAX_OWED_CHECKS as u32), file(1)],
        ..at_bound
    };
    let bytes = past.encode().unwrap();
    assert!(matches!(
        PostCheckpoint::decode(&bytes, &plan),
        Err(ResumeError::Value(_))
    ));
}

// Owed checks are refused past the file's parts, or listed twice for one
// part.
#[test]
fn owed_checks_past_the_parts_or_listed_twice_are_refused() {
    let plan = plan();
    for owed in [
        vec![(70, StableServerId(1))],
        vec![(5, StableServerId(1)), (5, StableServerId(2))],
    ] {
        let mut bad = checkpoint();
        bad.files[0].owed = owed;
        let bytes = bad.encode().unwrap();
        assert!(
            matches!(
                PostCheckpoint::decode(&bytes, &plan),
                Err(ResumeError::Value(_))
            ),
            "{:?}",
            bad.files[0].owed
        );
    }
}

// A plan is not a checkpoint, nor a checkpoint a plan.
#[test]
fn a_plan_and_a_checkpoint_are_not_taken_for_each_other() {
    let plan = plan();
    let plan_bytes = encode_plan(&plan).unwrap();
    let checkpoint_bytes = checkpoint().encode().unwrap();
    assert_eq!(
        PostCheckpoint::decode(&plan_bytes, &plan),
        Err(ResumeError::Magic("checkpoint"))
    );
    assert_eq!(
        decode_plan(&checkpoint_bytes),
        Err(ResumeError::Magic("plan"))
    );
}

// The fixture with `recovery` and the shapes its sets take.
fn with_recovery(recovery: Recovery) -> JobPlan {
    let mut plan = plan();
    let sizes: Vec<u64> = plan.files.iter().map(|file| file.size).collect();
    plan.settings.recovery = recovery;
    if !recovery.par2() {
        plan.par2 = None;
    }
    plan.par3 = recovery.par3().then(|| {
        par3_shape(
            &sizes,
            plan.settings.article_bytes,
            plan.settings.recovery_percent,
        )
        .unwrap()
    });
    plan
}

// Each recovery kind decodes to itself, its PAR3 shape with it; a shape
// for a set the job does not make, or none for one it does, is refused.
#[test]
fn each_recovery_kind_decodes_to_itself() {
    for recovery in [
        Recovery::None,
        Recovery::Par2,
        Recovery::Par3,
        Recovery::Par2AndPar3,
    ] {
        let plan = with_recovery(recovery);
        assert_eq!(decode(&plan).unwrap(), plan);
        for other in [Recovery::None, Recovery::Par2AndPar3] {
            if other == recovery {
                continue;
            }
            let mut wrong = plan.clone();
            wrong.settings.recovery = other;
            assert_eq!(
                decode(&wrong),
                Err(ResumeError::Value("a recovery shape the job does not make")),
                "{recovery:?} as {other:?}"
            );
        }
    }
}

// A PAR3 shape the sizing could not have made is refused on decode: a block
// other than the article, input blocks other than the files lay out in, and
// a recovery count or cohorts other than `par3-rs` resolves. A recovery
// count other than the curve's, in whole rows, is kept as planned.
#[test]
fn a_par3_shape_no_sizing_could_make_is_refused() {
    type Change = (fn(&mut Par3Shape), &'static str);
    let cases: [Change; 7] = [
        (|s| s.block_bytes += 4, "a PAR3 block size"),
        (|s| s.input_blocks += 1, "a PAR3 input block count"),
        (|s| s.cohorts = 2, "a PAR3 recovery geometry"),
        (|s| s.capacity_log2 += 1, "a PAR3 recovery geometry"),
        (|s| s.capacity_log2 = 16, "a PAR3 recovery geometry"),
        (
            |s| s.recovery_blocks = 70 * 32_768 + 1,
            "a PAR3 recovery geometry",
        ),
        (|s| s.recovery_blocks = 0, "a PAR3 recovery geometry"),
    ];
    for (change, what) in cases {
        let mut plan = with_recovery(Recovery::Par3);
        change(plan.par3.as_mut().unwrap());
        assert_eq!(decode(&plan), Err(ResumeError::Value(what)), "{what}");
    }
    let mut kept = with_recovery(Recovery::Par3);
    let shape = kept.par3.as_mut().unwrap();
    shape.recovery_blocks = 5;
    shape.capacity_log2 = 3;
    assert_eq!(decode(&kept).unwrap(), kept);
}

// A 7z plan's PAR3 geometry, fixed over the archive's upper bound, decodes
// to itself: an interleaved one over 60,000 blocks keeps its two cohorts and
// each cohort's capacity.
#[test]
fn a_sevenz_plan_keeps_its_par3_geometry() {
    let mut plan = sevenz_plan(false);
    plan.files[0].size = 60_000 * plan.settings.article_bytes;
    let archive = planned_archive(
        &plan.name,
        ArchiveInputs {
            files: &plan.files,
            empty_files: &plan.empty_files,
            empty_dirs: &plan.empty_dirs,
        },
        vec![true, true],
        &plan.settings.identity.seed,
        false,
    );
    plan.settings.recovery = Recovery::Par3;
    plan.par2 = None;
    let shape = par3_shape(
        &[archive.estimate_bytes],
        plan.settings.article_bytes,
        plan.settings.recovery_percent,
    )
    .unwrap();
    assert_eq!((shape.cohorts, shape.capacity_log2), (2, 13));
    plan.archive = Some(archive);
    plan.par3 = Some(shape);
    assert_eq!(decode(&plan).unwrap(), plan);
}

// The 7z plan of a job: with Compress, its first member compressed and
// its second stored; without, both stored.
fn sevenz_plan(compress: bool) -> JobPlan {
    let mut plan = plan();
    plan.settings.packaging = Packaging::SevenZ(SevenZSettings {
        compress,
        encrypt: false,
    });
    let stored = vec![!compress, true];
    plan.archive = Some(planned_archive(
        &plan.name,
        ArchiveInputs {
            files: &plan.files,
            empty_files: &plan.empty_files,
            empty_dirs: &plan.empty_dirs,
        },
        stored,
        &plan.settings.identity.seed,
        false,
    ));
    plan
}

// The 7z plan decodes to itself, its member decisions and where its LZMA2
// folders start, and its estimate and IV seed are derived again.
#[test]
fn a_sevenz_plan_decodes_to_itself() {
    for compress in [false, true] {
        let plan = sevenz_plan(compress);
        let archive = plan.archive.as_ref().unwrap();
        assert_eq!(archive.name, "set.7z");
        assert!(archive.estimate_bytes > 70 * 716_800 + 1);
        assert_eq!(decode(&plan).unwrap(), plan);
    }
}

// An encrypted archive's plan keeps that it is, its padded offsets and its
// salt.
#[test]
fn an_encrypted_sevenz_plan_decodes_to_itself() {
    let mut plan = sevenz_plan(false);
    plan.settings.packaging = Packaging::SevenZ(SevenZSettings {
        compress: false,
        encrypt: true,
    });
    plan.archive = Some(planned_archive(
        &plan.name,
        ArchiveInputs {
            files: &plan.files,
            empty_files: &plan.empty_files,
            empty_dirs: &plan.empty_dirs,
        },
        vec![true, true],
        &plan.settings.identity.seed,
        true,
    ));
    let decoded = decode(&plan).unwrap();
    assert!(decoded.archive.as_ref().unwrap().encrypted);
    assert_eq!(decoded, plan);
}

// Member decisions the plan could not have made are refused: not one per
// file, a compressed member without Compress, the LZMA2 folders placed
// anywhere but past the stored ones, and an archive in direct mode.
#[test]
fn a_sevenz_plan_no_plan_could_make_is_refused() {
    let mut count = sevenz_plan(true);
    count.archive.as_mut().unwrap().stored.push(true);
    assert_eq!(
        decode(&count),
        Err(ResumeError::Value("an archive's member decisions"))
    );
    let mut compressed = sevenz_plan(true);
    compressed.settings.packaging = Packaging::SevenZ(SevenZSettings {
        compress: false,
        encrypt: false,
    });
    assert_eq!(
        decode(&compressed),
        Err(ResumeError::Value(
            "a compressed member in a stored archive"
        ))
    );
    let mut placed = sevenz_plan(true);
    placed.archive.as_mut().unwrap().coded_at += 1;
    assert_eq!(
        decode(&placed),
        Err(ResumeError::Value("where an archive's LZMA2 folders start"))
    );
    let mut direct = sevenz_plan(false);
    direct.settings.packaging = Packaging::Direct;
    assert_eq!(
        decode(&direct),
        Err(ResumeError::Value("an archive the packaging does not make"))
    );
}

// How far a 7z archive of `sevenz_plan(true)` is written: its compressed
// member coded, and its stored member started.
fn archive_checkpoint() -> ArchiveCheckpoint {
    let data = b"some bytes to code ".repeat(100);
    let mut entry = ArchiveEntry::new_file("set/a b.bin");
    entry.size = data.len() as u64;
    let block = stream_block(
        std::sync::Arc::new(lzma2_methods(lzma2_plan(data.len() as u64, 1), None)),
        vec![entry],
        vec![SourceReader::new(&data[..])],
        BlockIv::Seeded {
            seed: [1; 32],
            index: 1,
        },
        &mut Vec::new(),
    )
    .unwrap();
    let (record, entries) = block.into_parts();
    let mut writer = ArchiveWriter::new(std::io::Cursor::new(Vec::new())).unwrap();
    writer.set_content_methods(stored_methods(None));
    let mut stored = ArchiveEntry::new_file("set/ünï.bin");
    stored.size = 1;
    writer.start_stored_entry(stored).unwrap();
    ArchiveCheckpoint {
        streamed: vec![(SavedBlock::of(&record), SavedEntry::of(&entries[0]))],
        total: Some(12_345),
        writer: Some(SavedWriter::of(&writer.checkpoint().unwrap())),
    }
}

// A checkpoint with an archive's progress decodes to itself, and is
// refused for a job with no archive, under another format tag, and when
// cut anywhere.
#[test]
fn an_archive_checkpoint_decodes_to_itself() {
    let plan = sevenz_plan(true);
    let mut checkpoint = checkpoint();
    checkpoint.archive = Some(archive_checkpoint());
    assert!(
        checkpoint
            .archive
            .as_ref()
            .unwrap()
            .writer
            .as_ref()
            .unwrap()
            .open
            .is_some()
    );
    let bytes = checkpoint.encode().unwrap();
    assert_eq!(PostCheckpoint::decode(&bytes, &plan).unwrap(), checkpoint);
    assert_eq!(
        PostCheckpoint::decode(&bytes, &super::tests::plan()),
        Err(ResumeError::Value(
            "an archive's progress for a job without one"
        ))
    );
    let mut tagged = checkpoint.clone();
    tagged.archive = None;
    let at = tagged.encode().unwrap().len() - 1;
    let mut other = bytes.clone();
    // The option byte, then the tag.
    other[at + 1] = 2;
    assert_eq!(
        PostCheckpoint::decode(&other, &plan),
        Err(ResumeError::Value("an archive's progress format"))
    );
    for len in 0..bytes.len() {
        assert!(
            PostCheckpoint::decode(&bytes[..len], &plan).is_err(),
            "cut at {len}"
        );
    }
    for at in 0..bytes.len() {
        let mut changed = bytes.clone();
        changed[at] ^= 0x41;
        let _ = PostCheckpoint::decode(&changed, &plan);
    }
}

#[test]
fn an_older_newer_or_unknown_version_is_refused() {
    let plan = plan();
    let mut plan_bytes = encode_plan(&plan).unwrap();
    let mut checkpoint_bytes = checkpoint().encode().unwrap();
    assert_eq!(plan_bytes[4..6], 8u16.to_le_bytes());
    assert_eq!(checkpoint_bytes[4..6], 4u16.to_le_bytes());
    // A plan of format 2, saved before PAR3 had a shape of its own, is
    // refused rather than read under the new shape. Format 3 is read (see
    // `a_format_3_plan_reads_each_file_from_its_name`), and so is format 4
    // (see `a_format_4_plan_loads_with_no_renames`).
    for found in [0u16, 1, 2, 9] {
        plan_bytes[4..6].copy_from_slice(&found.to_le_bytes());
        let refused = ResumeError::Version { found, expected: 8 };
        assert_eq!(decode_plan(&plan_bytes).unwrap_err(), refused);
    }
    // A checkpoint of an earlier format, saved before a PAR2 index file
    // kept its pin, is refused rather than read without one.
    for found in [0u16, 1, 2, 3, 5] {
        checkpoint_bytes[4..6].copy_from_slice(&found.to_le_bytes());
        let refused = ResumeError::Version { found, expected: 4 };
        assert_eq!(
            PostCheckpoint::decode(&checkpoint_bytes, &plan).unwrap_err(),
            refused
        );
    }
}

// Neither saved value panics on any bad input: a wrong magic, every cut,
// a trailing byte, a value past the bound, and every single byte changed.
#[test]
fn a_bad_value_is_refused_without_a_panic() {
    let plan = plan();
    let plan_bytes = encode_plan(&plan).unwrap();
    let checkpoint_bytes = checkpoint().encode().unwrap();
    assert_eq!(decode_plan(b"nope"), Err(ResumeError::Magic("plan")));
    assert_eq!(decode_plan(b"WP"), Err(ResumeError::Truncated));
    assert_eq!(
        PostCheckpoint::decode(b"nope", &plan),
        Err(ResumeError::Magic("checkpoint"))
    );
    // Every cut is refused.
    for len in 0..plan_bytes.len() {
        assert!(
            decode_plan(&plan_bytes[..len]).is_err(),
            "plan cut at {len}"
        );
    }
    for len in 0..checkpoint_bytes.len() {
        assert!(
            PostCheckpoint::decode(&checkpoint_bytes[..len], &plan).is_err(),
            "checkpoint cut at {len}"
        );
    }
    let mut longer = plan_bytes.clone();
    longer.push(0);
    assert_eq!(decode_plan(&longer), Err(ResumeError::Trailing(1)));
    let mut longer = checkpoint_bytes.clone();
    longer.push(0);
    assert_eq!(
        PostCheckpoint::decode(&longer, &plan),
        Err(ResumeError::Trailing(1))
    );
    let huge = vec![0; MAX_RESUME_BYTES + 1];
    let too_large = ResumeError::TooLarge {
        len: MAX_RESUME_BYTES + 1,
    };
    assert_eq!(decode_plan(&huge).unwrap_err(), too_large);
    assert_eq!(PostCheckpoint::decode(&huge, &plan).unwrap_err(), too_large);
    // Any byte changed decodes or is refused; neither panics.
    for at in 0..checkpoint_bytes.len() {
        for flip in [0x01, 0x80, 0xff] {
            let mut changed = checkpoint_bytes.clone();
            changed[at] ^= flip;
            let _ = PostCheckpoint::decode(&changed, &plan);
        }
    }
    for at in 0..plan_bytes.len() {
        let mut changed = plan_bytes.clone();
        changed[at] ^= 0xff;
        let _ = decode_plan(&changed);
    }
}

#[test]
fn a_staged_name_outside_staging_is_refused() {
    let mut checkpoint = checkpoint();
    checkpoint.staging = vec![RecoveryFile {
        name: "../elsewhere.par2".into(),
        size: 1,
        blake3: [0; 32],
        par2_blake3_pin: None,
    }];
    let bytes = checkpoint.encode().unwrap();
    assert_eq!(
        PostCheckpoint::decode(&bytes, &plan()),
        Err(ResumeError::Value("a staged file is not a bare name"))
    );
}

// A ship mark past its file's parts is refused.
#[test]
fn a_mark_past_its_files_parts_is_refused() {
    let mut checkpoint = checkpoint();
    checkpoint.files[1].mark = 2;
    let bytes = checkpoint.encode().unwrap();
    assert_eq!(
        PostCheckpoint::decode(&bytes, &plan()),
        Err(ResumeError::Value("a ship mark past its file's parts"))
    );
}

// A name the walk could not have made is refused, wherever the plan
// lists it.
#[test]
fn a_file_name_the_walk_could_not_make_is_refused() {
    for bad in ["../x", "/abs", "a/./b", "", "a\u{1}b"] {
        let mut files = plan();
        files.files[1].name = bad.into();
        let mut empty = plan();
        empty.empty_files = vec![bad.into()];
        let mut dirs = plan();
        dirs.empty_dirs = vec![bad.into()];
        for plan in [files, empty, dirs] {
            assert_eq!(
                decode(&plan),
                Err(ResumeError::Value("a file's name")),
                "{bad:?}"
            );
        }
    }
    let mut plan = plan();
    plan.name = "../set".into();
    assert_eq!(decode(&plan), Err(ResumeError::Value("a job's name")));
}

// Two files of one name, or a file and an empty file, are refused as the
// walk refuses them.
#[test]
fn a_name_listed_twice_is_refused() {
    let mut files = plan();
    files.files[1].name = files.files[0].name.clone();
    // Read from its name, as the walk would read it.
    files.files[1].path = files.files[0].path.clone();
    let mut empty = plan();
    empty.empty_files = vec![empty.files[0].name.clone()];
    for plan in [files, empty] {
        assert_eq!(
            decode(&plan),
            Err(ResumeError::Value("a file's name, twice"))
        );
    }
}

// Settings `plan_job` would refuse are refused on decode by the same check.
type SettingsCase = (fn(&mut JobSettings), &'static str);

#[test]
fn settings_a_plan_could_not_have_are_refused() {
    let cases: [SettingsCase; 7] = [
        (|s| s.lane_count = 0, "a lane count"),
        (|s| s.article_bytes = 0, "an article size"),
        (|s| s.line_length = 0, "a line length"),
        (|s| s.line_length = 10_000, "a line length"),
        (|s| s.groups.clear(), "a newsgroup"),
        (|s| s.groups = vec!["a,b".into()], "a newsgroup"),
        (|s| s.identity.from.clear(), "a From value"),
    ];
    for (change, what) in cases {
        let mut plan = plan();
        change(&mut plan.settings);
        assert_eq!(
            crate::job::validate_settings(&plan.settings).map_err(|e| e.what()),
            Err(what)
        );
        assert_eq!(decode(&plan), Err(ResumeError::Value(what)));
    }
}

// A PAR2 shape the sizing could not have made is refused on decode.
type ShapeCase = (fn(&mut Par2Shape), &'static str);

#[test]
fn a_par2_shape_no_sizing_could_make_is_refused() {
    let cases: [ShapeCase; 6] = [
        (|s| s.slice_bytes = 0, "a PAR2 slice size"),
        (|s| s.slice_bytes = 716_802, "a PAR2 slice size"),
        (
            |s| s.slice_bytes = u64::MAX - 3,
            "a PAR2 slice size past the job's largest",
        ),
        (|s| s.input_blocks = 32_769, "a PAR2 block count"),
        (
            |s| {
                s.recovery_blocks = 32_769;
                s.volumes = vec![32_769];
            },
            "a PAR2 block count",
        ),
        (
            |s| s.volumes = vec![1, 2, 3],
            "PAR2 volumes that do not hold the recovery blocks",
        ),
    ];
    for (change, what) in cases {
        let mut plan = plan();
        change(plan.par2.as_mut().unwrap());
        assert_eq!(decode(&plan), Err(ResumeError::Value(what)));
    }
}

// A try past what the job's reposts allow is refused on decode.
#[test]
fn a_try_past_the_jobs_reposts_is_refused() {
    let plan = plan();
    let max = plan.settings.limits.max_attempt();
    let mut checkpoint = checkpoint();
    checkpoint.files[0].exceptions[0].attempt = max;
    let bytes = checkpoint.encode().unwrap();
    assert!(PostCheckpoint::decode(&bytes, &plan).is_ok());
    checkpoint.files[0].exceptions[0].attempt = max + 1;
    let bytes = checkpoint.encode().unwrap();
    assert_eq!(
        PostCheckpoint::decode(&bytes, &plan),
        Err(ResumeError::Value("a try past the job's reposts"))
    );
}

// A wait past a day is refused on decode, before the settings are judged.
#[test]
fn a_wait_past_a_day_is_refused() {
    let mut plan = plan();
    plan.settings.check_delay = Duration::from_secs(24 * 60 * 60 + 1);
    assert_eq!(
        decode(&plan),
        Err(ResumeError::Value("a duration past a day"))
    );
}

// A list's count is checked against its items' least size before anything
// is reserved: ten files cannot fit in 100 bytes, so the count is refused
// before an item is read (an item read would refuse its empty name).
#[test]
fn a_count_past_what_the_bytes_left_can_hold_is_refused() {
    let mut bytes = PLAN_MAGIC.to_vec();
    bytes.extend_from_slice(&PLAN_FORMAT_VERSION.to_le_bytes());
    for text in ["set", "/base"] {
        bytes.extend_from_slice(&(text.len() as u32).to_le_bytes());
        bytes.extend_from_slice(text.as_bytes());
    }
    bytes.extend_from_slice(&10u32.to_le_bytes());
    bytes.extend_from_slice(&[0; 100]);
    assert_eq!(decode_plan(&bytes), Err(ResumeError::Truncated));
}

// A plan at the walk's bound, every name 255 bytes, and a checkpoint for
// every file, each encode under the bound and decode to themselves.
#[test]
fn a_plan_at_the_job_bound_encodes() {
    let walked = crate::walk::tests::seeded(crate::walk::MAX_JOB_FILES, 0, 0);
    let mut plan = plan();
    let base = plan.base.clone();
    plan.files = walked
        .files
        .into_iter()
        .map(|file| WalkedFile {
            path: base.join(&file.name),
            ..file
        })
        .collect();
    plan.empty_files.clear();
    plan.empty_paths.clear();
    plan.empty_dirs.clear();
    let bytes = encode_plan(&plan).unwrap();
    assert!(bytes.len() < MAX_RESUME_BYTES / 2, "{}", bytes.len());
    assert_eq!(decode_plan(&bytes).unwrap(), plan);
    let checkpoint = PostCheckpoint {
        staging: Vec::new(),
        files: (0..crate::walk::MAX_JOB_FILES)
            .map(|_| FileCheckpoint {
                delivered: DeliveredParts::new(1),
                exceptions: Vec::new(),
                first_accepted: Some(1),
                mark: 1,
                hashes: Some(WholeFileHashes {
                    crc32: 1,
                    blake3: [1; 32],
                }),
                owed: Vec::new(),
            })
            .collect(),
        archive: None,
    };
    let bytes = checkpoint.encode().unwrap();
    assert!(bytes.len() < MAX_RESUME_BYTES / 2, "{}", bytes.len());
    assert_eq!(PostCheckpoint::decode(&bytes, &plan).unwrap(), checkpoint);
}

#[test]
fn a_plan_past_the_bound_is_not_encoded() {
    let mut plan = plan();
    plan.empty_dirs = vec!["d".repeat(1024); MAX_RESUME_BYTES / 1024 + 1];
    assert!(matches!(
        encode_plan(&plan),
        Err(ResumeError::TooLarge { .. })
    ));
}

// A plan of the job's one file in a folder below its base: posted under its
// bare name, read from its path.
fn lone_plan() -> JobPlan {
    let mut plan = plan();
    let mut file = plan.files.remove(0);
    file.name = "a b.bin".into();
    file.path = plan.base.join("deep/er/a b.bin");
    plan.files = vec![file];
    plan.empty_files.clear();
    plan.empty_paths.clear();
    plan.empty_dirs.clear();
    plan
}

// `plan` as a plan saved before format 5 loads: each file posted under its
// set name, and its PAR2 files cut as every format before 8 cut them.
fn posted_as_named(plan: &JobPlan) -> JobPlan {
    let mut plan = plan.clone();
    plan.settings.par2_cut = CutStyle::Fixed;
    for file in &mut plan.files {
        file.posted = file.name.clone();
    }
    plan
}

// Where the files start in a plan's bytes of format 4 or before: past its
// version, name, folder and file count.
fn files_at_before_5(plan: &JobPlan) -> usize {
    6 + 4 + plan.name.len() + 4 + plan.base.to_str().unwrap().len() + 4
}

// The plan's bytes in format 7: nothing of how its PAR2 files are cut. The
// field is found as the one byte that changes with it.
fn as_format_7(plan: &JobPlan) -> Vec<u8> {
    let encoded = |cut: CutStyle| {
        let mut plan = plan.clone();
        plan.settings.par2_cut = cut;
        encode_plan(&plan).unwrap()
    };
    let mut bytes = encoded(CutStyle::Fixed);
    let at = bytes
        .iter()
        .zip(&encoded(CutStyle::Par2PacketAligned))
        .position(|(a, b)| a != b)
        .unwrap();
    bytes.remove(at);
    bytes[4..6].copy_from_slice(&7u16.to_le_bytes());
    bytes
}

// A plan saved in format 7, before a job recorded how its PAR2 files are
// cut, loads as one cut at the fixed article size. Each cut decodes to
// itself, and no other value does.
#[test]
fn a_format_7_plan_loads_with_the_fixed_cut() {
    let mut plan = plan();
    assert_eq!(plan.settings.par2_cut, CutStyle::Par2PacketAligned);
    let decoded = decode_plan(&as_format_7(&plan)).unwrap();
    assert_eq!(decoded.settings.par2_cut, CutStyle::Fixed);
    let aligned = encode_plan(&plan).unwrap();
    assert_eq!(decode_plan(&aligned).unwrap(), plan);
    plan.settings.par2_cut = CutStyle::Fixed;
    assert_eq!(decoded, plan);
    let mut bytes = encode_plan(&plan).unwrap();
    assert_eq!(decode_plan(&bytes).unwrap(), plan);
    let at = bytes
        .iter()
        .zip(&aligned)
        .position(|(a, b)| a != b)
        .unwrap();
    bytes[at] = 2;
    assert_eq!(
        decode_plan(&bytes),
        Err(ResumeError::Value("a PAR2 article cut"))
    );
}

// The plan's bytes in format 5: no recovery percentage in its settings. The
// field is found as the first byte that changes with it.
fn as_format_5(plan: &JobPlan) -> Vec<u8> {
    let bytes = as_format_7(plan);
    let mut other = plan.clone();
    other.settings.recovery_percent = if plan.settings.recovery_percent == 77 {
        78
    } else {
        77
    };
    let changed = as_format_7(&other);
    let at = bytes
        .iter()
        .zip(&changed)
        .position(|(a, b)| a != b)
        .unwrap();
    let mut out = bytes[..at].to_vec();
    out[4..6].copy_from_slice(&5u16.to_le_bytes());
    out.extend_from_slice(&bytes[at + 4..]);
    out
}

// A plan saved in format 5, before the recovery percentage was saved,
// loads with the default percentage.
#[test]
fn a_format_5_plan_loads_with_the_default_recovery() {
    let mut plan = plan();
    plan.settings.par2_cut = CutStyle::Fixed;
    plan.settings.recovery_percent = DEFAULT_RECOVERY_PERCENT;
    let decoded = decode_plan(&as_format_5(&plan)).unwrap();
    assert_eq!(decoded, plan);
    plan.settings.recovery_percent = 40;
    let decoded = decode_plan(&as_format_5(&plan)).unwrap();
    assert_eq!(decoded.settings.recovery_percent, DEFAULT_RECOVERY_PERCENT);
    assert_eq!(decode_plan(&encode_plan(&plan).unwrap()).unwrap(), plan);
}

// The plan's bytes in format 4: no renames ahead of its name, no root after
// its folder, no posted name option after each file's name, and no
// empty-file read paths after its archive. `plan` must list no renames,
// have its folder as its root, post each file under its set name's last
// part, and read every empty file from its name.
fn as_format_4(plan: &JobPlan) -> Vec<u8> {
    let bytes = as_format_5(plan);
    assert_eq!(bytes[6..14], [0; 8], "no renames");
    assert_eq!(
        bytes[bytes.len() - 4..],
        [0; 4],
        "every empty file at its name"
    );
    let mut out = bytes[..6].to_vec();
    out[4..6].copy_from_slice(&4u16.to_le_bytes());
    let head = files_at_before_5(plan) - 6 - 4;
    let mut at = 14;
    out.extend_from_slice(&bytes[at..at + head]);
    at += head;
    assert_eq!(bytes[at..at + 4], [0; 4], "the root is the job's folder");
    at += 4;
    out.extend_from_slice(&bytes[at..at + 4]);
    at += 4;
    for file in &plan.files {
        let name = 4 + file.name.len();
        out.extend_from_slice(&bytes[at..at + name]);
        at += name;
        assert_eq!(bytes[at], 0, "{} is posted under its last part", file.name);
        at += 1;
        let read = if bytes[at] == 0 {
            1
        } else {
            1 + 4 + u32::from_le_bytes(bytes[at + 1..at + 5].try_into().unwrap()) as usize
        };
        out.extend_from_slice(&bytes[at..at + read + 20]);
        at += read + 20;
    }
    out.extend_from_slice(&bytes[at..bytes.len() - 4]);
    out
}

// The plan's bytes in format 3: no read path option after each file's
// name. Every file of `plan` must be read from its name.
fn as_format_3(plan: &JobPlan) -> Vec<u8> {
    let mut bytes = as_format_4(plan);
    bytes[4..6].copy_from_slice(&3u16.to_le_bytes());
    let mut at = files_at_before_5(plan);
    for file in &plan.files {
        at += 4 + file.name.len();
        assert_eq!(bytes.remove(at), 0, "{} is read from its name", file.name);
        at += 8 + 8 + 4;
    }
    bytes
}

// The format 4 bytes of a one-file `plan` whose file is read from `path`
// below its folder, as that format saved a lone file below its base.
fn lone_as_format_4(plan: &JobPlan, path: &[u8]) -> Vec<u8> {
    let mut at_name = plan.clone();
    at_name.files[0].path = at_name.base.join(&at_name.files[0].name);
    let mut bytes = as_format_4(&at_name);
    let at = files_at_before_5(plan) + 4 + plan.files[0].name.len();
    assert_eq!(bytes[at], 0);
    let mut option = vec![1];
    option.extend_from_slice(&(path.len() as u32).to_le_bytes());
    option.extend_from_slice(path);
    bytes.splice(at..=at, option);
    bytes
}

// The one file of a job keeps the path it is read from apart from its name,
// through a save and a load, with no read path saved: the plan's root is
// its folder.
#[test]
fn a_lone_file_below_the_base_is_read_from_its_path_after_a_load() {
    let plan = lone_plan();
    let bytes = encode_plan(&plan).unwrap();
    assert!(!bytes.windows(15).any(|window| window == b"deep/er/a b.bin"));
    assert!(bytes.windows(7).any(|window| window == b"deep/er"));
    let decoded = decode(&plan).unwrap();
    assert_eq!(decoded, plan);
    assert_eq!(decoded.files[0].name, "a b.bin");
    assert_eq!(decoded.files[0].path, plan.base.join("deep/er/a b.bin"));
}

// A file read from its name below the root saves no read path, and one
// posted under its name's last part no posted name: with no renames, the
// plan's bytes are those of format 3 but for two zero bytes a file, the
// empty renames list, root and empty-file read paths, and its version.
#[test]
fn a_file_read_from_its_name_saves_no_read_path() {
    let plan = plan();
    let bytes = as_format_5(&plan);
    assert_eq!(
        as_format_3(&plan).len(),
        bytes.len() - 2 * plan.files.len() - 16
    );
}

// A plan saved in format 4, before names were cleaned, loads with no
// renames and each file posted under its set name, as it was posted; its
// bytes are format 5's (see `as_format_5`) but for the version, the root, the posted name
// options and the two empty lists.
#[test]
fn a_format_4_plan_loads_with_no_renames() {
    let lone = lone_plan();
    for (plan, bytes) in [
        (plan(), as_format_4(&plan())),
        (lone.clone(), lone_as_format_4(&lone, b"deep/er/a b.bin")),
    ] {
        let decoded = decode_plan(&bytes).unwrap();
        assert_eq!(decoded, posted_as_named(&plan));
        assert_eq!(plan_renames(&bytes).unwrap(), Renames::default());
        for len in 0..bytes.len() {
            assert!(decode_plan(&bytes[..len]).is_err(), "cut at {len}");
        }
    }
}

// Cleaned names keep their read paths, files and empty files alike, and the
// renames, through a save and a load; the renames read from the head alone
// are the same.
#[test]
fn cleaned_names_keep_their_read_paths_and_renames() {
    let mut plan = plan();
    plan.files[0].name = "set/a_b.bin".into();
    plan.files[0].posted = "a_b.bin".into();
    plan.files[0].path = plan.base.join("set/a\u{1}b.bin");
    plan.files[1].posted = "u.bin".into();
    plan.empty_files = vec!["set/_mpty".into()];
    plan.empty_paths = vec![plan.base.join("elsewhere/\u{1}mpty")];
    let mut reasons = RenameReasons::default();
    reasons.insert(crate::names::RenameReason::ControlCharacter);
    plan.renames = Renames {
        listed: vec![Rename {
            from: "set/a\u{1}b.bin".into(),
            to: Some("a_b.bin".into()),
            set_name: "set/a_b.bin".into(),
            reasons,
        }],
        count: 1,
    };
    let bytes = encode_plan(&plan).unwrap();
    assert_eq!(decode_plan(&bytes).unwrap(), plan);
    assert_eq!(plan_renames(&bytes).unwrap(), plan.renames);
    for len in 0..bytes.len() {
        assert!(decode_plan(&bytes[..len]).is_err(), "cut at {len}");
    }
    // A listed count past the total, or reasons no rule gives, are refused.
    let mut listed_past = bytes.clone();
    listed_past[6..10].copy_from_slice(&0u32.to_le_bytes());
    assert_eq!(
        decode_plan(&listed_past),
        Err(ResumeError::Value("the listed renames"))
    );
    let mut bad_reasons = bytes.clone();
    let at =
        6 + 4 + 4 + 4 + "set/a\u{1}b.bin".len() + 1 + 4 + "a_b.bin".len() + 4 + "set/a_b.bin".len();
    assert_eq!(bad_reasons[at], reasons.bits());
    bad_reasons[at] = 0;
    assert_eq!(
        decode_plan(&bad_reasons),
        Err(ResumeError::Value("a rename's reasons"))
    );
    // Two files posted under one name, or a posted name with a folder, are
    // refused.
    let mut twice = plan.clone();
    twice.files[1].posted = "a_b.bin".into();
    assert_eq!(
        decode_plan(&encode_plan(&twice).unwrap()),
        Err(ResumeError::Value("a file's posted name, twice"))
    );
    let mut folder = plan.clone();
    folder.files[1].posted = "set/u.bin".into();
    assert_eq!(
        decode_plan(&encode_plan(&folder).unwrap()),
        Err(ResumeError::Value("a file's posted name"))
    );
}

// A read path that is not UTF-8 is saved as the platform's bytes.
#[cfg(unix)]
#[test]
fn a_read_path_that_is_not_utf8_is_saved_as_bytes() {
    use std::os::unix::ffi::OsStrExt;
    let mut plan = plan();
    plan.files[0].name = "set/bad_.bin".into();
    plan.files[0].path = plan
        .base
        .join(std::ffi::OsStr::from_bytes(b"set/bad\xff\xfe.bin"));
    let bytes = encode_plan(&plan).unwrap();
    assert!(bytes.windows(4).any(|window| window == b"\xff\xfe.b"));
    assert_eq!(decode_plan(&bytes).unwrap(), plan);
}

// A plan saved in format 3, before read paths were saved, still loads: each
// file is read from its name and posted under it, as it was.
#[test]
fn a_format_3_plan_reads_each_file_from_its_name() {
    let plan = plan();
    let bytes = as_format_3(&plan);
    assert_eq!(bytes[4..6], 3u16.to_le_bytes());
    let decoded = decode_plan(&bytes).unwrap();
    assert_eq!(decoded, posted_as_named(&plan));
    for file in &decoded.files {
        assert_eq!(file.path, plan.base.join(&file.name));
    }
    // A cut format 3 plan is refused like a cut format 4 one.
    for len in 0..bytes.len() {
        assert!(decode_plan(&bytes[..len]).is_err(), "cut at {len}");
    }
}

// A read path the walk could not have made is refused: one with an empty,
// `.` or `..` part, one outside the base, and in format 4, one whose last
// part is not the file's name or beside other entries (that walk kept a
// file's path as its name there). From format 5 any file may be read from
// a path other than its name, and a root the same way.
#[test]
fn a_read_path_the_walk_could_not_make_is_refused() {
    // Saved over a read path of the same length, `..`, `.` and empty parts
    // are refused, in a file's read path and in the root.
    let mut elsewhere = plan();
    elsewhere.files[1].path = elsewhere.base.join("deep/er/a b.bin");
    let lone = encode_plan(&lone_plan()).unwrap();
    for (bytes, good) in [
        (encode_plan(&elsewhere).unwrap(), &b"deep/er/a b.bin"[..]),
        (lone, b"deep/er"),
    ] {
        let at = bytes
            .windows(good.len())
            .position(|window| window == good)
            .unwrap();
        for bad in [
            &b"../e/../a b.bin"[..],
            b"deep/./a b.bin.",
            b"deep//a b.bin..",
            b"/eep/er/a b.bin",
        ] {
            let bad = &bad[..good.len()];
            let mut changed = bytes.clone();
            changed[at..at + bad.len()].copy_from_slice(bad);
            assert_eq!(
                decode_plan(&changed),
                Err(ResumeError::Value("a file's read path")),
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
    }
    assert_eq!(decode(&elsewhere).unwrap(), elsewhere);

    let lone = lone_plan();
    assert_eq!(
        decode_plan(&lone_as_format_4(&lone, b"deep/er/other.bin")),
        Err(ResumeError::Value("a file's read path"))
    );
    let mut beside = lone_plan();
    beside.empty_dirs = vec!["nothing".into()];
    assert_eq!(decode(&beside).unwrap(), beside);
    assert_eq!(
        decode_plan(&lone_as_format_4(&beside, b"deep/er/a b.bin")),
        Err(ResumeError::Value("a file's read path"))
    );

    // A file outside the base is not saved at all.
    for outside in ["/elsewhere/a b.bin", "/data/jobs/../a b.bin"] {
        let mut plan = plan();
        plan.files[1].path = PathBuf::from(outside);
        assert_eq!(
            encode_plan(&plan),
            Err(ResumeError::Value("a file outside the job's folder")),
            "{outside}"
        );
    }
}
