// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// PAR3: a set made with the PAR2 set's slice and recovery count, posted
// after any PAR2 files, that repairs a lost part, records the empty files
// and folders in direct mode, and is written again byte for byte on resume.

use par3_rs::{Par3Set, RepairOptions, repair_set, scan_packets_from_path, verify_set};

use super::resume::{Settle, stopped_at_reply};
use super::sevenz::{reference_nzb, resume_and_compare};
use super::*;
use crate::archive::SevenZSettings;
use crate::par2_sizing::volumes;

fn par3_settings(recovery: Recovery) -> JobSettings {
    let mut settings = settings(Obfuscation::None);
    settings.recovery = recovery;
    settings
}

fn plan_set(root: &Path, settings: JobSettings) -> JobPlan {
    plan_job("set", root, &[PathBuf::from("set")], settings).unwrap()
}

// The PAR3 set read from every `.par3` file the NZB names, in `out`.
fn par3_set(nzb: &[u8], out: &Path) -> Par3Set {
    let packets = parse_nzb(nzb)
        .unwrap()
        .files
        .iter()
        .map(|file| file.filename().unwrap().to_owned())
        .filter(|name| name.ends_with(".par3"))
        .flat_map(|name| scan_packets_from_path(&out.join(name)).unwrap())
        .map(|(_, packet)| packet)
        .collect();
    let mut sets = Par3Set::from_packets(packets).unwrap();
    assert_eq!(sets.len(), 1);
    sets.remove(0)
}

// The names come out as `par3-rs` writes them: both numbers padded to the
// widest of their kind, the volumes holding 1, 2, 4, ... blocks.
#[test]
fn par3_names_pad_like_the_creator() {
    let shape = Par2Shape {
        slice_bytes: 4,
        input_blocks: 100,
        recovery_blocks: 20,
        volumes: volumes(20),
    };
    assert_eq!(shape.volumes, [1, 2, 4, 8, 5]);
    assert_eq!(
        crate::recovery::par3_names("set", &shape),
        [
            "set.par3",
            "set.vol00+1.par3",
            "set.vol01+2.par3",
            "set.vol03+4.par3",
            "set.vol07+8.par3",
            "set.vol15+5.par3",
        ]
    );
    assert_eq!(
        crate::recovery::par3_names("set.par3", &shape)[0],
        "set.par3"
    );
    assert_eq!(crate::recovery::par3_memory_bytes(&shape), 21 * 4);
}

// The plan takes the PAR2 shape for PAR3 too, and says the empty entries
// are recorded in PAR3 only in direct mode.
#[test]
fn a_par3_plan_records_empty_entries_in_direct_mode_only() {
    let root = dir("tree");
    make_set(&root.0);
    let par2 = plan_set(&root.0, par3_settings(Recovery::Par2));
    assert!(!par2.par3_records_empty_entries());
    assert_eq!(par2.par3_memory_bytes(), None);
    for recovery in [Recovery::Par3, Recovery::Par2AndPar3] {
        let plan = plan_set(&root.0, par3_settings(recovery));
        assert_eq!(plan.par2, par2.par2);
        assert!(plan.par3_records_empty_entries());
        let shape = plan.par2.as_ref().unwrap();
        assert_eq!(
            plan.par3_memory_bytes(),
            Some((u64::from(shape.recovery_blocks) + 1) * shape.slice_bytes)
        );
    }
    let mut sevenz = par3_settings(Recovery::Par3);
    sevenz.packaging = Packaging::SevenZ(SevenZSettings { compress: false });
    let plan = plan_set(&root.0, sevenz);
    assert!(plan.packs_empty_entries());
    assert!(!plan.par3_records_empty_entries());
}

// PAR3 only and PAR2 with PAR3: the recovery files follow the payload, PAR2
// before PAR3, each index before its volumes. With one part of a file lost,
// the PAR3 set read back from the articles repairs it and makes the empty
// file no article carried, and it records the empty folder; with both, the
// PAR2 set repairs the same loss on its own.
#[test]
fn par3_only_and_with_par2_post_a_set_that_repairs_a_lost_part() {
    for recovery in [Recovery::Par3, Recovery::Par2AndPar3] {
        let root = dir("tree");
        let staging = dir("staging");
        let files = make_set(&root.0);
        std::fs::write(staging.0.join("foreign.txt"), b"not the job's").unwrap();
        let plan = plan_set(&root.0, par3_settings(recovery));
        let shape = plan.par2.clone().unwrap();
        let harness = Harness::new(Script::default(), 3);
        let posted = run(&harness, &plan, &options(&staging.0))
            .outcome
            .expect("the job is posted");

        let names: Vec<&str> = posted.files.iter().map(|file| file.name.as_str()).collect();
        let mut at = files.len();
        let payload: Vec<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names[..at], payload[..]);
        if recovery.par2() {
            assert_eq!(names[at], "set.par2");
            at += 1 + shape.volumes.len();
            assert!(
                names[..at]
                    .iter()
                    .skip(files.len())
                    .all(|name| name.ends_with(".par2"))
            );
        }
        assert_eq!(names[at], "set.par3", "{recovery:?}");
        assert_eq!(names.len(), at + 1 + shape.volumes.len());
        assert!(names[at..].iter().all(|name| name.ends_with(".par3")));
        let mut expected = crate::recovery::par3_names("set", &shape);
        expected[1..].sort();
        let mut found: Vec<String> = names[at..].iter().map(|name| (*name).to_owned()).collect();
        found[1..].sort();
        assert_eq!(found, expected);
        assert_eq!(
            staged_names(&staging.0),
            HashSet::from(["foreign.txt".to_owned()])
        );

        let multi = posted
            .files
            .iter()
            .find(|file| file.name == "set/sub/multi.bin")
            .unwrap();
        let lost = multi.message_ids[1].clone();
        let damaged = |out: &Path| {
            let mut state = harness.server.lock();
            let held = state.store.remove(&lost);
            rebuild(&posted.nzb, &state, out, false);
            if let Some(held) = held {
                state.store.insert(lost.clone(), held);
            }
        };

        let out = dir("out");
        damaged(&out.0);
        let set = par3_set(&posted.nzb, &out.0);
        assert_eq!(set.block_size(), shape.slice_bytes);
        assert_eq!(set.recovery_blocks().len() as u32, shape.recovery_blocks);
        let directories: Vec<&str> = set.directories().iter().map(|dir| dir.path()).collect();
        assert!(directories.contains(&"set/nothing"), "{directories:?}");
        let before = verify_set(&set, &out.0).unwrap();
        assert!(!before.is_complete());
        let report = repair_set(&set, &out.0, &RepairOptions::default()).unwrap();
        assert!(report.is_complete(), "{recovery:?}");
        for (name, data) in &files {
            assert_eq!(&std::fs::read(out.0.join(name)).unwrap(), data, "{name}");
        }
        // The empty folder is in the set (above); `par3-rs`'s repair makes
        // missing files only, so it is not checked on disk.
        assert_eq!(std::fs::read(out.0.join("set/empty.bin")).unwrap(), b"");

        if recovery.par2() {
            let out = dir("out");
            damaged(&out.0);
            let par2: Vec<PathBuf> = par2_names(&posted.nzb)
                .iter()
                .map(|name| out.0.join(name))
                .collect();
            let outcome = Par2Repairer::new(Par2RepairerOptions::new(out.0.clone(), par2))
                .verify_or_repair()
                .unwrap();
            assert_eq!(outcome.status, Par2RepairStatus::Repaired);
            for (name, data) in &files {
                assert_eq!(&std::fs::read(out.0.join(name)).unwrap(), data, "{name}");
            }
        }
    }
}

// In 7z mode the PAR3 set covers the one archive, and repairs it.
#[test]
fn a_sevenz_job_posts_a_par3_set_over_its_archive() {
    let root = dir("tree");
    let staging = dir("staging");
    let out = dir("out");
    make_set(&root.0);
    let mut job_settings = par3_settings(Recovery::Par3);
    job_settings.packaging = Packaging::SevenZ(SevenZSettings { compress: true });
    let plan = plan_set(&root.0, job_settings);
    let harness = Harness::new(Script::default(), 2);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    let names: Vec<&str> = posted.files.iter().map(|file| file.name.as_str()).collect();
    assert_eq!(names[..2], ["set.7z", "set.par3"]);
    let archive = posted
        .files
        .iter()
        .find(|file| file.name == "set.7z")
        .unwrap();
    let mut state = harness.server.lock();
    state.store.remove(&archive.message_ids[1]).unwrap();
    rebuild(&posted.nzb, &state, &out.0, false);
    drop(state);
    let set = par3_set(&posted.nzb, &out.0);
    let paths: Vec<&str> = set.files().iter().map(|file| file.path()).collect();
    assert_eq!(paths, ["set.7z"]);
    let report = repair_set(&set, &out.0, &RepairOptions::default()).unwrap();
    assert!(report.is_complete());
}

// A PAR2-and-PAR3 job stopped while posting its payload, and one stopped
// while posting its PAR3 set, resume to the NZB an uninterrupted run
// writes, from kept staging and from recovery files written again.
#[test]
fn a_par3_job_stopped_mid_post_resumes_to_the_same_nzb() {
    let root = dir("tree");
    make_set(&root.0);
    let plan = plan_set(&root.0, par3_settings(Recovery::Par2AndPar3));
    let expected = reference_nzb(&plan);
    // The reply that posts the PAR3 index's first part, with one lane.
    let parsed = parse_nzb(&expected).unwrap();
    let before_par3: usize = parsed
        .files
        .iter()
        .take_while(|file| !file.filename().unwrap().ends_with(".par3"))
        .map(|file| file.segments.len())
        .sum();
    for keep_staging in [true, false] {
        for reply in [4, before_par3 + 1] {
            let mut plan = plan.clone();
            plan.settings.keep_staging = keep_staging;
            let staging = dir("staging");
            // The sets are made while the payload posts: stopped once a
            // checkpoint lists the PAR3 set.
            let (server, state) =
                stopped_at_reply(&plan, &staging.0, reply, Settle::Now, |state| {
                    state.staging.iter().any(|file| file.name == "set.par3")
                });
            let listed = &state.staging;
            assert!(listed.iter().any(|file| file.name == "set.par3"));
            let posting = &state;
            let delivered: u32 = posting
                .files
                .iter()
                .map(|file| file.delivered.count())
                .sum();
            let total: u32 = posting
                .files
                .iter()
                .map(|file| file.delivered.parts())
                .sum();
            assert!(delivered < total, "stopped before its end");
            let kept = staged_names(&staging.0);
            if keep_staging {
                assert_eq!(kept.len(), listed.len(), "{kept:?}");
            } else {
                assert!(kept.is_empty(), "{kept:?}");
            }
            resume_and_compare(&server, &plan, Some(state), &staging.0, &expected);
            assert!(staged_names(&staging.0).is_empty());
        }
    }
}

// A PAR3 file a killed run left under its final name, listed nowhere, is
// replaced by the next run, which posts the NZB an uninterrupted run writes.
#[test]
fn a_par3_file_left_by_a_killed_run_is_replaced() {
    let root = dir("tree");
    make_set(&root.0);
    let mut job_settings = par3_settings(Recovery::Par3);
    job_settings.keep_staging = true;
    let plan = plan_set(&root.0, job_settings);
    let expected = reference_nzb(&plan);
    let staging = dir("staging");
    std::fs::write(staging.0.join("set.par3"), b"PAR3\0partial").unwrap();
    let harness = Harness::new(Script::default(), 2);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    assert_eq!(
        String::from_utf8_lossy(&posted.nzb),
        String::from_utf8_lossy(&expected)
    );
    assert!(staged_names(&staging.0).is_empty());
}
