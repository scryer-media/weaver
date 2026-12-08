// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

fn state() -> ResumeState {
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
            par2: Some(Par2Shape {
                slice_bytes: 716_800,
                input_blocks: 71,
                recovery_blocks: 7,
                volumes: vec![1, 2, 4],
            }),
            settings,
        },
        progress: ResumeProgress {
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

#[test]
fn an_older_newer_or_unknown_version_is_refused() {
    let mut bytes = state().encode().unwrap();
    assert_eq!(bytes[4..6], 2u16.to_le_bytes());
    for found in [1u16, 3] {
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
        Err(ResumeError::Value("a recovery file is not a bare name"))
    );
}

#[test]
fn a_state_past_the_bound_is_not_encoded() {
    let mut state = state();
    state.plan.empty_dirs = vec!["d".repeat(1024); MAX_RESUME_BYTES / 1024 + 1];
    assert!(matches!(state.encode(), Err(ResumeError::TooLarge { .. })));
}
