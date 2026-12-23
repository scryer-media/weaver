// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The BLAKE3 index packet of a posted PAR2 set: written whenever `par2-rs`
// can write it for the set, and its pin carried in the NZB head as one
// `par2-blake3-pin` entry under the index file's name.

use par2_rs::{Blake3Pin, Blake3Verifier, Par2FileSet};

use super::*;

// Flat files directly in `root/set`, each of several parts but one.
pub(super) fn make_flat_set(root: &Path) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    for (name, len, seed) in [
        ("a.bin", 70_000, 31),
        ("b c.bin", 3 * 65_536 + 123, 32),
        ("one.bin", 1, 33),
    ] {
        let data = bytes(len, seed);
        let path = root.join("set").join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &data).unwrap();
        out.push((name.to_owned(), data));
    }
    out
}

fn plan_with(root: &Path, recovery: Recovery) -> JobPlan {
    let mut settings = settings(Obfuscation::None);
    settings.recovery = recovery;
    plan_job("set", root, &[PathBuf::from("set")], settings).unwrap()
}

// The head's `par2-blake3-pin` entries, in order.
pub(super) fn pin_entries(nzb: &[u8]) -> Vec<String> {
    parse_nzb(nzb)
        .unwrap()
        .meta
        .tags
        .into_iter()
        .filter(|(key, _)| key == weaver_nzb::HashKind::Par2Blake3Pin.key())
        .map(|(_, value)| value)
        .collect()
}

// The pin a `par2-blake3-pin` entry names for `index`.
fn entry_pin(entry: &str, index: &str) -> Blake3Pin {
    let (hex, name) = entry.split_once("  ").unwrap();
    assert_eq!(name, index);
    assert_eq!(hex.len(), 64);
    assert!(
        hex.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    hex.parse().unwrap()
}

// A flat PAR2 job: its `.par2` files, rebuilt from the posted articles, carry
// an index that opens under the pin its NZB names, and each source file
// verifies by that index alone.
#[test]
fn a_posted_par2_index_authenticates_under_the_nzb_pin() {
    let root = dir("b3-tree");
    let staging = dir("b3-staging");
    let out = dir("b3-out");
    let files = make_flat_set(&root.0);
    let plan = plan_with(&root.0, Recovery::Par2);
    let harness = Harness::new(Script::default(), 3);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");

    let entries = pin_entries(&posted.nzb);
    assert_eq!(entries.len(), 1, "{entries:?}");
    let pin = entry_pin(&entries[0], "set.par2");
    // The entry follows every other head entry.
    let tags = parse_nzb(&posted.nzb).unwrap().meta.tags;
    assert_eq!(tags.last().unwrap().1, entries[0]);
    assert!(tags.iter().rev().nth(1).unwrap().0 == "blake3");

    let state = harness.server.lock();
    rebuild(&posted.nzb, &state, &out.0, false);
    drop(state);
    let paths: Vec<PathBuf> = par2_names(&posted.nzb)
        .iter()
        .map(|name| out.0.join(name))
        .collect();
    let index_bytes = std::fs::read(&paths[0]).unwrap();
    let set = Par2FileSet::from_files(&[&index_bytes]).unwrap();
    let verifier = Blake3Verifier::open(&paths, &set, pin).unwrap();
    assert_eq!(verifier.pin(), pin);
    // Any other pin is refused.
    let other: Blake3Pin = "00".repeat(32).parse().unwrap();
    assert!(Blake3Verifier::open(&paths, &set, other).is_err());

    assert_eq!(set.files.len(), files.len());
    for (name, data) in &files {
        let (id, _) = set
            .files
            .iter()
            .find(|(_, description)| description.filename == *name)
            .unwrap();
        let mut check = verifier.index().file_check(id).unwrap();
        check.update(data);
        let verdict = check.finish();
        assert!(verdict.full_matches && verdict.prefix_matches, "{name}");
        // A changed byte fails it.
        let mut changed = data.clone();
        changed[0] ^= 1;
        let mut check = verifier.index().file_check(id).unwrap();
        check.update(&changed);
        assert!(!check.finish().full_matches, "{name}");
    }
}

// Creation hands the pin back on the index alone, and the index file holds
// the packet it pins.
#[test]
fn create_par2_returns_the_pin_on_the_index_alone() {
    let root = dir("b3-create");
    let staging = dir("b3-create-staging");
    make_flat_set(&root.0);
    let plan = plan_with(&root.0, Recovery::Par2);
    let shape = plan.par2.clone().unwrap();
    let staged = crate::recovery::create_par2(
        &plan.files,
        &crate::recovery::Par2Request {
            source: &source_of(&plan),
            staging: &LocalFiles::new(&staging.0),
            stem: "set",
            shape: &shape,
            memory_limit: 16 * 1024 * 1024,
            progress: None,
        },
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap();
    assert_eq!(staged[0].name, "set.par2");
    let pin = staged[0].par2_blake3_pin.expect("the index has a pin");
    assert!(
        staged[1..]
            .iter()
            .all(|file| file.par2_blake3_pin.is_none())
    );
    let paths: Vec<PathBuf> = staged
        .iter()
        .map(|file| staging.0.join(&file.name))
        .collect();
    let set = Par2FileSet::from_files(&[&std::fs::read(&paths[0]).unwrap()]).unwrap();
    let opened = Blake3Verifier::open_unpinned(&paths[..1], &set).unwrap();
    assert_eq!(opened.pin().as_bytes(), &pin);
}

// The set made through the job's source is the set `par2-rs` makes of the same
// files opened by path: the same names, bytes and pin.
#[test]
fn a_par2_set_is_the_one_made_from_paths() {
    let root = dir("b3-paths");
    make_flat_set(&root.0);
    make_set(&root.0);
    let plan = plan_with(&root.0, Recovery::Par2);
    assert!(plan.files.iter().any(|file| file.name.contains('/')));
    let shape = plan.par2.clone().unwrap();
    let limit = 16 * 1024 * 1024;

    let made = dir("b3-paths-made");
    let staged = crate::recovery::create_par2(
        &plan.files,
        &crate::recovery::Par2Request {
            source: &source_of(&plan),
            staging: &LocalFiles::new(&made.0),
            stem: "set",
            shape: &shape,
            memory_limit: limit,
            progress: None,
        },
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap();

    let from_paths = dir("b3-paths-reference");
    let mut options = par2_rs::Par2CreatorOptions::with_output(
        from_paths.0.join("set.par2"),
        None,
        plan.files
            .iter()
            .map(|file| plan.base.join(&file.path))
            .collect(),
    );
    options.block_sizing = par2_rs::BlockSizing::Bytes(shape.slice_bytes);
    options.recovery_amount = par2_rs::RecoveryAmount::Count(shape.recovery_blocks);
    options.volume_scheme = par2_rs::VolumeScheme::Variable;
    options.memory_limit = Some(limit);
    let creator = par2_rs::Par2Creator::with_source_names(
        options,
        plan.files.iter().map(|file| file.name.clone()).collect(),
    );
    let (_, pin) = creator.create_blake3(&creator.plan().unwrap()).unwrap();

    let set = |dir: &Path| {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap())
            .map(|entry| (entry.file_name(), std::fs::read(entry.path()).unwrap()))
            .collect::<HashMap<_, _>>()
    };
    let reference = set(&from_paths.0);
    assert_eq!(reference.len(), 1 + shape.volumes.len());
    assert!(set(&made.0) == reference, "the sets differ");
    assert_eq!(staged[0].par2_blake3_pin.as_ref(), Some(pin.as_bytes()));
}

// A source that is gone, or has a folder in its place, is refused with no
// file written.
#[test]
fn a_par2_set_refuses_a_source_that_is_no_file() {
    let root = dir("b3-gone");
    make_flat_set(&root.0);
    let plan = plan_with(&root.0, Recovery::Par2);
    let shape = plan.par2.clone().unwrap();
    let made = dir("b3-gone-made");
    let at = plan.base.join(&plan.files[0].path);
    std::fs::remove_file(&at).unwrap();
    for folder in [false, true] {
        if folder {
            std::fs::create_dir(&at).unwrap();
        }
        let refused = crate::recovery::create_par2(
            &plan.files,
            &crate::recovery::Par2Request {
                source: &source_of(&plan),
                staging: &LocalFiles::new(&made.0),
                stem: "set",
                shape: &shape,
                memory_limit: 16 * 1024 * 1024,
                progress: None,
            },
            &PostCancel::new(),
            &mut |_| {},
        );
        assert!(
            matches!(
                refused,
                Err(crate::recovery::RecoveryError::Par2(
                    par2_rs::Par2Error::UnsafeCreationSource { .. }
                ))
            ),
            "{refused:?}"
        );
        assert_eq!(std::fs::read_dir(&made.0).unwrap().count(), 0);
    }
}

// A PAR2 set with a PAR3 set beside it has one pin, for the PAR2 index; a job
// with PAR3 alone, or with no recovery, has none.
#[test]
fn only_a_par2_set_puts_a_pin_in_the_nzb() {
    let root = dir("b3-kinds");
    make_flat_set(&root.0);
    for (recovery, pins) in [
        (Recovery::Par2AndPar3, 1),
        (Recovery::Par3, 0),
        (Recovery::None, 0),
    ] {
        let staging = dir("b3-kinds-staging");
        let plan = plan_with(&root.0, recovery);
        let harness = Harness::new(Script::default(), 3);
        let posted = run(&harness, &plan, &options(&staging.0))
            .outcome
            .expect("the job is posted");
        let entries = pin_entries(&posted.nzb);
        assert_eq!(entries.len(), pins, "{recovery:?}: {entries:?}");
        for entry in &entries {
            entry_pin(entry, "set.par2");
        }
    }
}

// A set with a file in a subfolder gets the index and its pin, as a flat
// one does, and still verifies.
#[test]
fn a_set_with_a_subfolder_posts_with_a_pin() {
    let root = dir("b3-sub");
    let staging = dir("b3-sub-staging");
    let out = dir("b3-sub-out");
    let files = make_set(&root.0);
    assert!(files.iter().any(|(name, _)| name.contains('/')));
    let plan = plan_with(&root.0, Recovery::Par2);
    let shape = plan.par2.clone().unwrap();
    let made = dir("b3-sub-made");
    let staged = crate::recovery::create_par2(
        &plan.files,
        &crate::recovery::Par2Request {
            source: &source_of(&plan),
            staging: &LocalFiles::new(&made.0),
            stem: "set",
            shape: &shape,
            memory_limit: 16 * 1024 * 1024,
            progress: None,
        },
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap();
    let pinned: Vec<&str> = staged
        .iter()
        .filter(|file| file.par2_blake3_pin.is_some())
        .map(|file| file.name.as_str())
        .collect();
    assert_eq!(pinned, ["set.par2"]);

    let harness = Harness::new(Script::default(), 3);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    let entries = pin_entries(&posted.nzb);
    assert_eq!(entries.len(), 1, "{entries:?}");
    entry_pin(&entries[0], "set.par2");
    let state = harness.server.lock();
    rebuild(&posted.nzb, &state, &out.0, false);
    drop(state);
    place(&out.0, files.iter().map(|(name, _)| name.as_str()));
    let outcome = Par2Repairer::new(Par2RepairerOptions::new(
        out.0.clone(),
        vec![out.0.join("set.par2")],
    ))
    .verify_or_repair()
    .unwrap();
    assert_eq!(outcome.status, Par2RepairStatus::Verified);
}

// A job that fails on its last PAR2 volume hands back the NZB of what was
// accepted; the index file is in it with its whole-file hashes, and so with
// its pin, the one an uninterrupted run writes.
#[test]
fn a_failed_job_nzb_carries_the_pin_beside_the_index_hashes() {
    let root = dir("b3-failed");
    make_flat_set(&root.0);
    let mut job_settings = settings(Obfuscation::None);
    job_settings.recovery = Recovery::Par2;
    job_settings.lane_count = 1;
    job_settings.check = false;
    let plan = plan_job("set", &root.0, &[PathBuf::from("set")], job_settings).unwrap();

    let whole_staging = dir("b3-failed-whole");
    let whole = Harness::new(Script::default(), 1);
    let posted = run(&whole, &plan, &options(&whole_staging.0))
        .outcome
        .expect("the job is posted");
    let expected = pin_entries(&posted.nzb);
    assert_eq!(expected.len(), 1);
    let parsed = parse_nzb(&posted.nzb).unwrap();
    let last = parsed.files.last().unwrap();
    let last_name = last.filename().unwrap().to_owned();
    assert!(last_name.ends_with(".par2") && last_name != "set.par2");
    let last_part = u32::try_from(last.segments.len()).unwrap();

    let staging = dir("b3-failed-staging");
    let mut harness = Harness::new(
        Script {
            reject: HashMap::from([(key(&last_name, last_part), u32::MAX)]),
            ..Script::default()
        },
        1,
    );
    harness.buffer = PostingBuffer::new(
        crate::driver::article_reservation_bytes(
            plan.settings
                .par2_cut
                .largest_part(plan.settings.article_bytes),
            plan.settings.line_length,
            64,
        )
        .unwrap(),
    );
    let run = run(&harness, &plan, &options(&staging.0));
    assert!(
        matches!(
            &run.outcome,
            Err(JobError::Post(PostJobError::PartFailed { .. }))
        ),
        "{:?}",
        run.outcome.as_ref().err()
    );
    let failed = run.failed_nzb.expect("a failed NZB");
    assert!(weaver_nzb::check_nzb_well_formed(&failed).is_empty());
    let tags = parse_nzb(&failed).unwrap().meta.tags;
    assert!(
        tags.iter()
            .any(|(key, value)| key == "blake3" && value.ends_with("  set.par2"))
    );
    assert_eq!(pin_entries(&failed), expected);
    assert_eq!(tags.last().unwrap().1, expected[0]);
}
