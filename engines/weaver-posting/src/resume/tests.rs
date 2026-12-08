// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

pub(crate) fn state() -> ResumeState {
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
    let mut delivered = DeliveredParts::new(70);
    for part in [0, 1, 63, 64, 69] {
        delivered.set(part);
    }
    ResumeState {
        plan: JobPlan {
            name: "set".into(),
            files: vec![
                WalkedFile {
                    path: base.join("set/a b.bin"),
                    name: "set/a b.bin".into(),
                    size: 70 * 716_800,
                    modified: FileTime {
                        secs: -5,
                        nanos: 999_999_999,
                    },
                },
                WalkedFile {
                    path: base.join("set/ünï.bin"),
                    name: "set/ünï.bin".into(),
                    size: 1,
                    modified: FileTime { secs: 7, nanos: 0 },
                },
            ],
            base,
            empty_files: vec!["set/empty".into()],
            empty_dirs: vec!["set/nothing".into()],
            archive: None,
            par2: Some(Par2Shape {
                slice_bytes: 716_800,
                input_blocks: 71,
                recovery_blocks: 7,
                volumes: vec![1, 2, 4],
            }),
            settings,
        },
        progress: ResumeProgress {
            archive: None,
            recovery: Some(vec![
                RecoveryFile {
                    name: "set.par2".into(),
                    size: 40_000,
                    blake3: [0xa5; 32],
                },
                RecoveryFile {
                    name: "set.vol0+1.par2".into(),
                    size: 760_000,
                    blake3: [0x5a; 32],
                },
            ]),
            posting: Some(PostCheckpoint {
                mark: 66,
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
                    },
                    FileCheckpoint {
                        delivered: DeliveredParts::new(1),
                        exceptions: Vec::new(),
                        first_accepted: None,
                    },
                ],
            }),
        },
    }
}

#[test]
fn a_state_decodes_to_itself() {
    let state = state();
    let bytes = state.encode().unwrap();
    assert_eq!(ResumeState::decode(&bytes).unwrap(), state);

    let fresh = ResumeState {
        progress: ResumeProgress::default(),
        ..state
    };
    let bytes = fresh.encode().unwrap();
    assert_eq!(ResumeState::decode(&bytes).unwrap(), fresh);
}

// Each recovery kind decodes to itself.
#[test]
fn each_recovery_kind_decodes_to_itself() {
    for recovery in [
        Recovery::None,
        Recovery::Par2,
        Recovery::Par3,
        Recovery::Par2AndPar3,
    ] {
        let mut state = state();
        state.plan.settings.recovery = recovery;
        let bytes = state.encode().unwrap();
        assert_eq!(ResumeState::decode(&bytes).unwrap(), state);
    }
}

// The 7z state of a job decodes to itself, codec, level, solid and the
// archive it wrote with it, and its planned archive is derived again.
fn sevenz_state(codec: SevenZCodec, solid: bool) -> ResumeState {
    let mut state = state();
    state.plan.settings.packaging = Packaging::SevenZ(SevenZSettings { codec, solid });
    let plan = &state.plan;
    state.plan.archive = planned_archive(
        &plan.name,
        ArchiveInputs {
            files: &plan.files,
            empty_files: &plan.empty_files,
            empty_dirs: &plan.empty_dirs,
        },
        &plan.settings,
    );
    state.progress.archive = Some(RecoveryFile {
        name: "set.7z".into(),
        size: 50_176_123,
        blake3: [0x3c; 32],
    });
    state
}

#[test]
fn a_sevenz_state_decodes_to_itself() {
    for (codec, solid) in [
        (SevenZCodec::Store, false),
        (SevenZCodec::Lzma2 { level: 9 }, true),
        (SevenZCodec::Zstd { level: 22 }, false),
    ] {
        let state = sevenz_state(codec, solid);
        let archive = state.plan.archive.as_ref().unwrap();
        assert_eq!(archive.name, "set.7z");
        assert!(archive.estimate_bytes > 70 * 716_800 + 1);
        let bytes = state.encode().unwrap();
        assert_eq!(ResumeState::decode(&bytes).unwrap(), state);
    }
}

// An archive recorded for a direct-mode job, or a level past its codec's, is
// refused.
#[test]
fn a_sevenz_state_no_plan_could_make_is_refused() {
    let mut direct = sevenz_state(SevenZCodec::Store, false);
    direct.plan.settings.packaging = Packaging::Direct;
    direct.plan.archive = None;
    let bytes = direct.encode().unwrap();
    assert_eq!(
        ResumeState::decode(&bytes),
        Err(ResumeError::Value("an archive in a direct-mode job"))
    );
    let level = sevenz_state(SevenZCodec::Zstd { level: 23 }, false);
    let bytes = level.encode().unwrap();
    assert_eq!(
        ResumeState::decode(&bytes),
        Err(ResumeError::Value("a compression level"))
    );
}

#[test]
fn an_older_newer_or_unknown_version_is_refused() {
    let mut bytes = state().encode().unwrap();
    assert_eq!(bytes[4..6], 3u16.to_le_bytes());
    for found in [1u16, 2, 4] {
        bytes[4..6].copy_from_slice(&found.to_le_bytes());
        assert_eq!(
            ResumeState::decode(&bytes),
            Err(ResumeError::Version { found })
        );
    }
    bytes[4..6].copy_from_slice(&0u16.to_le_bytes());
    assert_eq!(
        ResumeState::decode(&bytes),
        Err(ResumeError::Version { found: 0 })
    );
}

#[test]
fn a_bad_value_is_refused_without_a_panic() {
    let bytes = state().encode().unwrap();
    assert_eq!(ResumeState::decode(b"nope"), Err(ResumeError::Magic));
    assert_eq!(ResumeState::decode(b"WP"), Err(ResumeError::Truncated));
    // Every cut is refused.
    for len in 0..bytes.len() {
        assert!(ResumeState::decode(&bytes[..len]).is_err(), "cut at {len}");
    }
    let mut longer = bytes.clone();
    longer.push(0);
    assert_eq!(ResumeState::decode(&longer), Err(ResumeError::Trailing(1)));
    let huge = vec![0; MAX_RESUME_BYTES + 1];
    assert_eq!(
        ResumeState::decode(&huge),
        Err(ResumeError::TooLarge {
            len: MAX_RESUME_BYTES + 1
        })
    );
}

#[test]
fn a_recovery_name_outside_staging_is_refused() {
    let mut state = state();
    state.progress.recovery = Some(vec![RecoveryFile {
        name: "../elsewhere.par2".into(),
        size: 1,
        blake3: [0; 32],
    }]);
    let bytes = state.encode().unwrap();
    assert_eq!(
        ResumeState::decode(&bytes),
        Err(ResumeError::Value("a staged file is not a bare name"))
    );
}

// A name the walk could not have made is refused, wherever the plan
// lists it.
#[test]
fn a_file_name_the_walk_could_not_make_is_refused() {
    for bad in ["../x", "/abs", "a/./b", "", "a\u{1}b"] {
        let mut files = state();
        files.plan.files[1].name = bad.into();
        let mut empty = state();
        empty.plan.empty_files = vec![bad.into()];
        let mut dirs = state();
        dirs.plan.empty_dirs = vec![bad.into()];
        for state in [files, empty, dirs] {
            let bytes = state.encode().unwrap();
            assert_eq!(
                ResumeState::decode(&bytes),
                Err(ResumeError::Value("a file's name")),
                "{bad:?}"
            );
        }
    }
    let mut state = state();
    state.plan.name = "../set".into();
    let bytes = state.encode().unwrap();
    assert_eq!(
        ResumeState::decode(&bytes),
        Err(ResumeError::Value("a job's name"))
    );
}

// Two files of one name, or a file and an empty file, are refused as the
// walk refuses them.
#[test]
fn a_name_listed_twice_is_refused() {
    let mut files = state();
    files.plan.files[1].name = files.plan.files[0].name.clone();
    let mut empty = state();
    empty.plan.empty_files = vec![empty.plan.files[0].name.clone()];
    for state in [files, empty] {
        let bytes = state.encode().unwrap();
        assert_eq!(
            ResumeState::decode(&bytes),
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
        let mut state = state();
        change(&mut state.plan.settings);
        assert_eq!(
            crate::job::validate_settings(&state.plan.settings).map_err(|e| e.what()),
            Err(what)
        );
        let bytes = state.encode().unwrap();
        assert_eq!(ResumeState::decode(&bytes), Err(ResumeError::Value(what)));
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
        let mut state = state();
        change(state.plan.par2.as_mut().unwrap());
        let bytes = state.encode().unwrap();
        assert_eq!(ResumeState::decode(&bytes), Err(ResumeError::Value(what)));
    }
}

// A try past what the job's reposts allow is refused on decode.
#[test]
fn a_try_past_the_jobs_reposts_is_refused() {
    let mut state = state();
    let max = state.plan.settings.limits.max_attempt();
    let posting = state.progress.posting.as_mut().unwrap();
    posting.files[0].exceptions[0].attempt = max;
    let bytes = state.encode().unwrap();
    assert!(ResumeState::decode(&bytes).is_ok());
    state.progress.posting.as_mut().unwrap().files[0].exceptions[0].attempt = max + 1;
    let bytes = state.encode().unwrap();
    assert_eq!(
        ResumeState::decode(&bytes),
        Err(ResumeError::Value("a try past the job's reposts"))
    );
}

// A wait past a day is refused on decode, before the settings are judged.
#[test]
fn a_wait_past_a_day_is_refused() {
    let mut state = state();
    state.plan.settings.check_delay = Duration::from_secs(24 * 60 * 60 + 1);
    let bytes = state.encode().unwrap();
    assert_eq!(
        ResumeState::decode(&bytes),
        Err(ResumeError::Value("a duration past a day"))
    );
}

// A list's count is checked against its items' least size before anything
// is reserved: ten files cannot fit in 100 bytes, so the count is refused
// before an item is read (an item read would refuse its empty name).
#[test]
fn a_count_past_what_the_bytes_left_can_hold_is_refused() {
    let mut bytes = MAGIC.to_vec();
    bytes.extend_from_slice(&RESUME_FORMAT_VERSION.to_le_bytes());
    for text in ["set", "/base"] {
        bytes.extend_from_slice(&(text.len() as u32).to_le_bytes());
        bytes.extend_from_slice(text.as_bytes());
    }
    bytes.extend_from_slice(&10u32.to_le_bytes());
    bytes.extend_from_slice(&[0; 100]);
    assert_eq!(ResumeState::decode(&bytes), Err(ResumeError::Truncated));
}

// A plan at the walk's bound, every name 255 bytes, with a checkpoint for
// every file, encodes under the bound and decodes to itself.
#[test]
fn a_plan_at_the_job_bound_encodes() {
    let walked = crate::walk::tests::seeded(crate::walk::MAX_JOB_FILES, 0, 0);
    let mut state = state();
    let base = state.plan.base.clone();
    state.plan.files = walked
        .files
        .into_iter()
        .map(|file| WalkedFile {
            path: base.join(&file.name),
            ..file
        })
        .collect();
    state.plan.empty_files.clear();
    state.plan.empty_dirs.clear();
    state.progress.posting = Some(PostCheckpoint {
        mark: 1,
        files: (0..crate::walk::MAX_JOB_FILES)
            .map(|_| FileCheckpoint {
                delivered: DeliveredParts::new(1),
                exceptions: Vec::new(),
                first_accepted: Some(1),
            })
            .collect(),
    });
    let bytes = state.encode().unwrap();
    assert!(bytes.len() < MAX_RESUME_BYTES / 2, "{}", bytes.len());
    assert_eq!(ResumeState::decode(&bytes).unwrap(), state);
}

#[test]
fn a_state_past_the_bound_is_not_encoded() {
    let mut state = state();
    state.plan.empty_dirs = vec!["d".repeat(1024); MAX_RESUME_BYTES / 1024 + 1];
    assert!(matches!(state.encode(), Err(ResumeError::TooLarge { .. })));
}
