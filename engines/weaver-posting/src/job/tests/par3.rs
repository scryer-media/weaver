// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// PAR3: a set of article-sized blocks with its own recovery count, posted
// after any PAR2 files, that repairs a lost part, records the empty files in
// direct mode, and is written again byte for byte on resume. Repairs run
// through the `par3-rs` repair session, the engine Weaver's download side
// drives, which reads FFT sets as well as Cauchy ones.

use std::sync::Arc;

use par3_rs::creation::{
    CreationOptions, CreationPlan, CreationSource, MetadataCopies, VolumeLayout, fft_geometry_for,
};
use par3_rs::ingest::{PacketScanner, ScanEvent};
use par3_rs::runtime::ExecutionOptions;
use par3_rs::session::RepairStatus;
use par3_rs::source::{DiskSourceAccess, MemorySourceAccess, SourceId};
use par3_rs::{Par3RepairSession, Par3Set, ScanLimits, scan_packets_from_path};

use super::resume::{Settle, stopped_at_reply};
use super::sevenz::{reference_nzb, resume_and_compare};
use super::*;
use crate::archive::SevenZSettings;
use crate::par2_sizing::{DEFAULT_RECOVERY_PERCENT, par2_shape};
use crate::par3_sizing::{
    Par3Shape, Par3SizingError, par3_input_blocks, par3_shape, par3_shape_for,
};

fn par3_settings(recovery: Recovery) -> JobSettings {
    let mut settings = settings(Obfuscation::None);
    settings.recovery = recovery;
    settings
}

fn plan_set(root: &Path, settings: JobSettings) -> JobPlan {
    plan_job("set", root, &[PathBuf::from("set")], settings).unwrap()
}

// Every `.par3` file the NZB names, in `out`.
pub(super) fn par3_carriers(nzb: &[u8], out: &Path) -> Vec<PathBuf> {
    parse_nzb(nzb)
        .unwrap()
        .files
        .iter()
        .map(|file| file.filename().unwrap().to_owned())
        .filter(|name| name.ends_with(".par3"))
        .map(|name| out.join(name))
        .collect()
}

// The PAR3 set read from `carriers`.
fn par3_set(carriers: &[PathBuf]) -> Par3Set {
    let packets = carriers
        .iter()
        .flat_map(|path| scan_packets_from_path(path).unwrap())
        .map(|(_, packet)| packet)
        .collect();
    let mut sets = Par3Set::from_packets(packets).unwrap();
    assert_eq!(sets.len(), 1);
    sets.remove(0)
}

// The set's files in `out` checked against `carriers` by the `par3-rs`
// repair session; a set that is not complete is repaired in place. Returns
// what the session found before any repair.
pub(super) fn session_repair(carriers: &[PathBuf], out: &Path) -> RepairStatus {
    session_repair_in(carriers, out, ExecutionOptions::default())
}

// `session_repair` under `execution`'s budget.
fn session_repair_in(
    carriers: &[PathBuf],
    out: &Path,
    execution: ExecutionOptions,
) -> RepairStatus {
    let set = par3_set(carriers);
    let mut access = DiskSourceAccess::with_options(execution.clone());
    for (index, file) in set.files().iter().enumerate() {
        access.insert(SourceId(index as u64), out.join(file.path()));
    }
    let mut session =
        Par3RepairSession::new(set.input_set_id(), Arc::new(access), execution.clone()).unwrap();
    for (index, file) in set.files().iter().enumerate() {
        session
            .bind_file(file.path(), SourceId(index as u64))
            .unwrap();
    }
    for path in carriers {
        let mut disk = DiskSourceAccess::with_options(execution.clone());
        disk.insert(SourceId(u64::MAX), path.clone());
        let mut scanner = PacketScanner::new(
            Arc::new(disk),
            SourceId(u64::MAX),
            execution.clone(),
            ScanLimits::default(),
        )
        .unwrap();
        loop {
            match scanner.poll().unwrap() {
                ScanEvent::Packet(packet) => {
                    session.merge(packet).unwrap();
                }
                ScanEvent::End => break,
                ScanEvent::NeedData { .. } => panic!("{} is cut short", path.display()),
            }
        }
    }
    let status = session.assess().unwrap().status;
    if status != RepairStatus::Complete {
        session.repair(out, false).unwrap();
    }
    status
}

// The names come out as `par3-rs` writes them: both numbers padded to the
// widest of their kind, the volumes holding 1, 2, 4, ... rows, an
// interleaved set's names counting rows, not blocks.
#[test]
fn par3_names_pad_like_the_creator() {
    let expected = [
        "set.par3",
        "set.vol00+1.par3",
        "set.vol01+2.par3",
        "set.vol03+4.par3",
        "set.vol07+8.par3",
        "set.vol15+5.par3",
    ];
    for cohorts in [1, 2, 3] {
        let shape = Par3Shape {
            block_bytes: 4,
            input_blocks: 100,
            recovery_blocks: 20 * cohorts,
            cohorts,
            capacity_log2: 5,
        };
        assert_eq!(shape.volumes(), [1, 2, 4, 8, 5]);
        assert_eq!(crate::recovery::par3_names("set", &shape), expected);
        assert_eq!(
            crate::recovery::par3_names("set.par3", &shape)[0],
            "set.par3"
        );
    }
}

// The plan sizes PAR3 on its own, at the article size, and PAR2 only when
// the job makes it, as `par2_shape` always has. It says the empty entries
// are recorded in PAR3 only in direct mode.
#[test]
fn a_par3_plan_records_empty_entries_in_direct_mode_only() {
    let root = dir("tree");
    make_set(&root.0);
    let par2 = plan_set(&root.0, par3_settings(Recovery::Par2));
    assert!(!par2.par3_records_empty_entries());
    assert_eq!(par2.par3_memory_bytes(&root.0, 64 << 20).unwrap(), None);
    assert_eq!(par2.par3_sizes(), None);
    assert_eq!(par2.par3, None);
    let sizes: Vec<u64> = par2.files.iter().map(|file| file.size).collect();
    let article = par2.settings.article_bytes;
    assert_eq!(
        par2.par2,
        Some(par2_shape(&sizes, article, DEFAULT_RECOVERY_PERCENT).unwrap())
    );
    for recovery in [Recovery::Par3, Recovery::Par2AndPar3] {
        let plan = plan_set(&root.0, par3_settings(recovery));
        let expected_par2 = recovery.par2().then(|| par2.par2.clone().unwrap());
        assert_eq!(plan.par2, expected_par2);
        assert_eq!(
            plan.par3,
            Some(par3_shape(&sizes, article, DEFAULT_RECOVERY_PERCENT).unwrap())
        );
        assert_eq!(plan.par3.as_ref().unwrap().block_bytes, article);
        assert!(plan.par3_records_empty_entries());
        assert!(plan.par3_memory_bytes(&root.0, 64 << 20).unwrap().is_some());
        assert_eq!(
            plan.par3_sizes().unwrap().len(),
            1 + plan.par3.as_ref().unwrap().volumes().len()
        );
    }
    let mut sevenz = par3_settings(Recovery::Par3);
    sevenz.packaging = Packaging::SevenZ(SevenZSettings {
        compress: false,
        encrypt: false,
    });
    let plan = plan_set(&root.0, sevenz);
    assert!(plan.packs_empty_entries());
    assert!(!plan.par3_records_empty_entries());
}

// PAR3 only and PAR2 with PAR3 plan the same PAR3 set, whose recovery is
// the PAR2 shape's recovery bytes for the same files in article-sized
// blocks, rounded up and completed to whole rows. The file sizes the plan
// states are those of that count, and creation is asked for that count.
#[test]
fn par3_only_and_with_par2_plan_the_par2_recovery_bytes() {
    let root = dir("tree");
    make_set(&root.0);
    let only = plan_set(&root.0, par3_settings(Recovery::Par3));
    let both = plan_set(&root.0, par3_settings(Recovery::Par2AndPar3));
    assert_eq!(only.par2, None);
    assert_eq!(only.par3, both.par3);

    let shape = only.par3.clone().unwrap();
    let article = only.settings.article_bytes;
    let sizes: Vec<u64> = only.files.iter().map(|file| file.size).collect();
    let par2 = par2_shape(&sizes, article, DEFAULT_RECOVERY_PERCENT).unwrap();
    assert_eq!(both.par2.as_ref(), Some(&par2));
    let wanted =
        crate::par3_sizing::par3_recovery_blocks(shape.input_blocks, DEFAULT_RECOVERY_PERCENT);
    assert_eq!(
        shape.recovery_blocks,
        wanted.div_ceil(shape.cohorts) * shape.cohorts
    );

    let options = crate::recovery::par3_options(&shape, crate::recovery::par3_execution(64 << 20));
    assert_eq!(options.recovery_count, shape.recovery_blocks);
    let planned = only.par3_sizes().unwrap();
    assert_eq!(planned, crate::par3_file_sizes(&shape, planned[0]));
    // Each volume's size is its metadata copy and its rows' packets.
    let packet = shape.cohorts * (48 + 40 + shape.block_bytes);
    let rows: u64 = planned[1..]
        .iter()
        .map(|&size| (size - planned[0]) / packet)
        .sum();
    assert_eq!(rows * shape.cohorts, shape.recovery_blocks);
}

// PAR3 only and PAR2 with PAR3: the recovery files follow the payload, PAR2
// before PAR3, each index before its volumes. With one part of a file lost,
// the PAR3 set read back from the articles repairs it and describes the
// empty file and the empty folder no article carried; with both, the PAR2
// set repairs the same loss on its own.
#[test]
fn par3_only_and_with_par2_post_a_set_that_repairs_a_lost_part() {
    for recovery in [Recovery::Par3, Recovery::Par2AndPar3] {
        let root = dir("tree");
        let staging = dir("staging");
        let files = make_set(&root.0);
        std::fs::write(staging.0.join("foreign.txt"), b"not the job's").unwrap();
        let plan = plan_set(&root.0, par3_settings(recovery));
        let shape = plan.par3.clone().unwrap();
        let harness = Harness::new(Script::default(), 3);
        let posted = run(&harness, &plan, &options(&staging.0))
            .outcome
            .expect("the job is posted");

        let names: Vec<&str> = posted.files.iter().map(|file| file.name.as_str()).collect();
        let mut at = files.len();
        let payload: Vec<&str> = files.iter().map(|(name, _)| posted_name(name)).collect();
        assert_eq!(names[..at], payload[..]);
        if recovery.par2() {
            assert_eq!(names[at], "set.par2");
            at += 1 + plan.par2.as_ref().unwrap().volumes.len();
            assert!(
                names[..at]
                    .iter()
                    .skip(files.len())
                    .all(|name| name.ends_with(".par2"))
            );
        }
        assert_eq!(names[at], "set.par3", "{recovery:?}");
        assert_eq!(names.len(), at + 1 + shape.volumes().len());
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
            .find(|file| file.name == "multi.bin")
            .unwrap();
        let lost = multi.message_ids[1].clone();
        let damaged = |out: &Path| {
            let mut state = harness.server.lock();
            let held = state.store.remove(&lost);
            rebuild(&posted.nzb, &state, out, false);
            place(out, files.iter().map(|(name, _)| name.as_str()));
            if let Some(held) = held {
                state.store.insert(lost.clone(), held);
            }
        };

        let out = dir("out");
        damaged(&out.0);
        let carriers = par3_carriers(&posted.nzb, &out.0);
        let set = par3_set(&carriers);
        assert_eq!(set.block_size(), plan.settings.article_bytes);
        assert_eq!(set.recovery_blocks().len() as u64, shape.recovery_blocks);
        let described: Vec<&str> = set.files().iter().map(|file| file.path()).collect();
        assert!(described.contains(&"empty.bin"), "{described:?}");
        let directories: Vec<&str> = set.directories().iter().map(|dir| dir.path()).collect();
        assert!(directories.contains(&"nothing"), "{directories:?}");
        assert_eq!(session_repair(&carriers, &out.0), RepairStatus::Ready);
        for (name, data) in &files {
            assert_eq!(&std::fs::read(out.0.join(name)).unwrap(), data, "{name}");
        }
        assert_eq!(std::fs::read(out.0.join("empty.bin")).unwrap(), b"");
        assert_eq!(session_repair(&carriers, &out.0), RepairStatus::Complete);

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
    job_settings.packaging = Packaging::SevenZ(SevenZSettings {
        compress: true,
        encrypt: false,
    });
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
    let carriers = par3_carriers(&posted.nzb, &out.0);
    let paths: Vec<String> = par3_set(&carriers)
        .files()
        .iter()
        .map(|file| file.path().to_owned())
        .collect();
    assert_eq!(paths, ["set.7z"]);
    assert_eq!(session_repair(&carriers, &out.0), RepairStatus::Ready);
    assert_eq!(session_repair(&carriers, &out.0), RepairStatus::Complete);
}

// A 7z job whose PAR3 geometry was planned over an upper bound of 65,529
// blocks, one past where a single cohort holds its 8 recovery blocks, so
// `par3-rs` interleaves two, while its archive takes a few: the set is made
// in that geometry, under the planned names and recovery count, where
// `FftAuto` over the archive would take one cohort, and it repairs a lost
// archive article. An archive of 65,529 blocks is 4.3 GB at the smallest
// article, so the bound is set on the plan.
#[test]
fn a_sevenz_par3_set_keeps_the_geometry_of_its_upper_bound() {
    let root = dir("tree");
    let staging = dir("staging");
    let out = dir("out");
    make_set(&root.0);
    let mut job_settings = par3_settings(Recovery::Par3);
    job_settings.packaging = Packaging::SevenZ(SevenZSettings {
        compress: false,
        encrypt: false,
    });
    let mut plan = plan_set(&root.0, job_settings);
    let planned = par3_shape_for(MIN_ARTICLE_BYTES, 65_529, 8).unwrap();
    assert_eq!((planned.cohorts, planned.recovery_blocks), (2, 8));
    assert_eq!(planned.volumes(), [1, 2, 1]);
    plan.par3 = Some(planned.clone());
    let harness = Harness::new(Script::default(), 2);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    let par3: Vec<&str> = posted
        .files
        .iter()
        .map(|file| file.name.as_str())
        .filter(|name| name.ends_with(".par3"))
        .collect();
    assert_eq!(par3, crate::recovery::par3_names("set", &planned));
    assert_eq!(
        par3,
        [
            "set.par3",
            "set.vol0+1.par3",
            "set.vol1+2.par3",
            "set.vol3+1.par3"
        ]
    );
    let archive = posted
        .files
        .iter()
        .find(|file| file.name == "set.7z")
        .unwrap();
    let real = archive.message_ids.len() as u64;
    assert!((2..65_529).contains(&real), "{real}");
    // Over the archive alone, `FftAuto` would take one cohort.
    assert_eq!(
        par3_shape_for(MIN_ARTICLE_BYTES, real, 8).unwrap().cohorts,
        1
    );
    let mut state = harness.server.lock();
    state.store.remove(&archive.message_ids[1]).unwrap();
    rebuild(&posted.nzb, &state, &out.0, false);
    drop(state);
    let carriers = par3_carriers(&posted.nzb, &out.0);
    assert_eq!(session_repair(&carriers, &out.0), RepairStatus::Ready);
    assert_eq!(session_repair(&carriers, &out.0), RepairStatus::Complete);
}

// A 7z archive past the blocks its PAR3 geometry was planned for fails the
// job as a plan error, before any set is made.
#[test]
fn a_sevenz_archive_past_its_planned_par3_blocks_fails_as_a_plan_error() {
    let root = dir("tree");
    let staging = dir("staging");
    make_set(&root.0);
    let mut job_settings = par3_settings(Recovery::Par3);
    job_settings.packaging = Packaging::SevenZ(SevenZSettings {
        compress: false,
        encrypt: false,
    });
    let mut plan = plan_set(&root.0, job_settings);
    plan.par3 = Some(par3_shape_for(MIN_ARTICLE_BYTES, 1, 1).unwrap());
    let harness = Harness::new(Script::default(), 2);
    let outcome = run(&harness, &plan, &options(&staging.0)).outcome;
    assert!(
        matches!(
            outcome,
            Err(JobError::Par3Sizing(Par3SizingError::PastPlan {
                planned: 1,
                ..
            }))
        ),
        "{outcome:?}"
    );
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
            // The sets are made while the payload posts. Each is on disk
            // before a save lists it, and the PAR3 set may be listed first:
            // stopped once a checkpoint lists both.
            let lists = |state: &PostCheckpoint, name: &str| {
                state.staging.iter().any(|file| file.name == name)
            };
            let (server, state) =
                stopped_at_reply(&plan, &staging.0, reply, Settle::Now, |state| {
                    lists(state, "set.par2") && lists(state, "set.par3")
                });
            let listed = &state.staging;
            assert!(lists(&state, "set.par2") && lists(&state, "set.par3"));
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

// The input `create_par3` is given in these tests: `big.bin`, one file of
// many slices, planned as a direct job.
fn big_plan(root: &Path, len: usize) -> JobPlan {
    std::fs::write(root.join("big.bin"), bytes(len, 5)).unwrap();
    plan_job(
        "big",
        root,
        std::slice::from_ref(&root.to_path_buf()),
        par3_settings(Recovery::Par3),
    )
    .unwrap()
}

fn create_big(
    plan: &JobPlan,
    staging: &Path,
    memory_limit: usize,
    progress: Option<ProgressCallback>,
    cancel: &PostCancel,
    made: &mut dyn FnMut(&Path),
) -> Result<Vec<crate::recovery::StagedFile>, crate::recovery::RecoveryError> {
    crate::recovery::create_par3(
        &plan.files,
        &plan.empty_files,
        &plan.empty_paths,
        &plan.empty_dirs,
        &crate::recovery::Par3Request {
            source: &source_of(plan),
            staging: &LocalFiles::new(staging),
            stem: "big",
            shape: plan.par3.as_ref().unwrap(),
            memory_limit,
            progress,
        },
        cancel,
        made,
    )
}

// The files in `dir`, by name.
fn names_in(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

// A cancel raised while the recovery is encoded stops creation part way:
// it ends cancelled, and leaves no file in staging, at a final name or a
// scratch one.
#[test]
fn a_cancel_while_par3_encodes_stops_it_and_leaves_no_file() {
    let root = dir("tree");
    let staging = dir("staging");
    let plan = big_plan(&root.0, 40 * 65_536);
    let cancel = Arc::new(PostCancel::new());
    let updates = Arc::new(Mutex::new(Vec::new()));
    let progress: ProgressCallback = {
        let cancel = Arc::clone(&cancel);
        let updates = Arc::clone(&updates);
        Arc::new(move |update: par2_rs::ProgressUpdate| {
            if update.phase == par2_rs::ProgressPhase::RecoveryEncode {
                cancel.cancel();
            }
            updates.lock().unwrap().push(update);
        })
    };
    let mut made = Vec::new();
    let created = create_big(
        &plan,
        &staging.0,
        16 << 20,
        Some(progress),
        &cancel,
        &mut |path| made.push(path.to_path_buf()),
    );
    assert!(
        matches!(created, Err(crate::recovery::RecoveryError::Cancelled)),
        "{created:?}"
    );
    let updates = updates.lock().unwrap();
    let encoded: Vec<u64> = updates
        .iter()
        .filter(|update| update.phase == par2_rs::ProgressPhase::RecoveryEncode)
        .map(|update| update.bytes_processed)
        .collect();
    let total = updates.last().unwrap().total_bytes.unwrap();
    assert!(!encoded.is_empty());
    assert!(
        encoded.last().unwrap() < &total,
        "the encode ran to its end: {encoded:?} of {total}"
    );
    assert_eq!(made, Vec::<PathBuf>::new());
    assert!(!staging.0.join(crate::PAR3_WORK_DIR).exists());
    assert_eq!(names_in(&staging.0), Vec::<String>::new());
}

// A run that finds what a killed run left (a work folder holding a part
// written set, a scratch file and a spool, and a file at one of the set's
// names in staging) starts clean, succeeds, and leaves staging holding only
// the set, each file of it counted as made.
#[test]
fn a_par3_run_after_a_kill_starts_clean_and_leaves_only_the_set() {
    let root = dir("tree");
    let staging = dir("staging");
    let plan = big_plan(&root.0, 40 * 65_536);
    let names = crate::par3_names("big", plan.par3.as_ref().unwrap());
    let work = staging.0.join(crate::PAR3_WORK_DIR);
    std::fs::create_dir_all(work.join("recovery-spool")).unwrap();
    for stray in [names[0].as_str(), names[1].as_str(), ".par3-repair-0.tmp"] {
        std::fs::write(work.join(stray), b"left by a kill").unwrap();
    }
    std::fs::write(work.join("recovery-spool").join("spool"), b"spool").unwrap();
    std::fs::write(staging.0.join(&names[1]), b"left by a kill").unwrap();

    let mut made = Vec::new();
    let staged = create_big(
        &plan,
        &staging.0,
        16 << 20,
        None,
        &PostCancel::new(),
        &mut |path| made.push(path.to_path_buf()),
    )
    .unwrap();

    let mut expected = names.clone();
    expected.sort();
    assert_eq!(names_in(&staging.0), expected);
    assert!(!work.exists());
    let made_names: Vec<&str> = made
        .iter()
        .map(|path| path.file_name().unwrap().to_str().unwrap())
        .collect();
    assert_eq!(made_names, names);
    for file in &staged {
        let path = staging.0.join(&file.name);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), file.size);
        assert_ne!(std::fs::read(&path).unwrap(), b"left by a kill");
    }
    assert_eq!(
        par3_set(
            &staged
                .iter()
                .map(|file| staging.0.join(&file.name))
                .collect::<Vec<_>>()
        )
        .files()
        .len(),
        1
    );
}

// Progress comes as PAR2 creation's does: the source scan, then the
// recovery encode, each rising in order to its total.
#[test]
fn par3_progress_rises_to_each_total() {
    let root = dir("tree");
    let staging = dir("staging");
    let plan = big_plan(&root.0, 40 * 65_536 + 77);
    let shape = plan.par3.clone().unwrap();
    let updates = Arc::new(Mutex::new(Vec::new()));
    let progress: ProgressCallback = {
        let updates = Arc::clone(&updates);
        Arc::new(move |update| updates.lock().unwrap().push(update))
    };
    let staged = create_big(
        &plan,
        &staging.0,
        16 << 20,
        Some(progress),
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap();
    assert_eq!(staged.len(), 1 + shape.volumes().len());
    let updates = updates.lock().unwrap();
    let phases: Vec<par2_rs::ProgressPhase> = updates.iter().map(|update| update.phase).collect();
    let scanned = phases
        .iter()
        .take_while(|phase| **phase == par2_rs::ProgressPhase::SourceScan)
        .count();
    assert!(scanned > 0);
    assert!(
        phases[scanned..]
            .iter()
            .all(|phase| *phase == par2_rs::ProgressPhase::RecoveryEncode),
        "{phases:?}"
    );
    let totals = [40 * 65_536 + 77, shape.recovery_blocks * shape.block_bytes];
    for (part, total) in [&updates[..scanned], &updates[scanned..]]
        .into_iter()
        .zip(totals)
    {
        assert!(part.len() > 1);
        for pair in part.windows(2) {
            assert!(pair[0].bytes_processed < pair[1].bytes_processed);
            assert!(pair[0].current <= pair[1].current);
        }
        for update in part {
            assert_eq!(update.stage, par2_rs::ProgressStage::Creating);
            assert_eq!(update.total_bytes, Some(total));
            assert_eq!(u64::from(update.total), total.div_ceil(shape.block_bytes));
        }
        let last = part.last().unwrap();
        assert_eq!(last.bytes_processed, total);
        assert_eq!(last.current, last.total);
    }
}

// A set `create_par3` makes verifies clean over its files, and repairs one
// of them damaged in place, through the repair session.
#[test]
fn a_created_par3_set_verifies_and_repairs_a_damaged_file() {
    let root = dir("tree");
    let staging = dir("staging");
    let files = make_set(&root.0);
    // Enough recovery for the two damaged blocks of this small set.
    let mut settings = par3_settings(Recovery::Par3);
    settings.recovery_percent = 100;
    let plan = plan_set(&root.0, settings);
    let staged = crate::recovery::create_par3(
        &plan.files,
        &plan.empty_files,
        &plan.empty_paths,
        &plan.empty_dirs,
        &crate::recovery::Par3Request {
            source: &source_of(&plan),
            staging: &LocalFiles::new(&staging.0),
            stem: "set",
            shape: plan.par3.as_ref().unwrap(),
            memory_limit: 16 << 20,
            progress: None,
        },
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap();
    let carriers: Vec<PathBuf> = staged
        .iter()
        .map(|file| staging.0.join(&file.name))
        .collect();
    // The set names each file by its path below the picked folder.
    let set = root.0.join("set");
    assert_eq!(session_repair(&carriers, &set), RepairStatus::Complete);

    let damaged = set.join("sub/multi.bin");
    let mut bytes = std::fs::read(&damaged).unwrap();
    bytes[70_000] ^= 0xff;
    bytes[140_000] ^= 0x01;
    std::fs::write(&damaged, &bytes).unwrap();
    assert_eq!(session_repair(&carriers, &set), RepairStatus::Ready);
    for (name, data) in &files {
        assert_eq!(&std::fs::read(set.join(name)).unwrap(), data, "{name}");
    }
    assert_eq!(session_repair(&carriers, &set), RepairStatus::Complete);
}

// A job of 4,001 small files and one of two articles: PAR2 grows its slice
// to two articles so that every file is one block, as it always has; PAR3
// keeps the article. The set made at that block repairs the large file with
// one article of it lost.
#[test]
fn a_par3_set_of_article_blocks_repairs_one_lost_article() {
    let root = dir("tree");
    let staging = dir("staging");
    let set = root.0.join("set");
    std::fs::create_dir_all(&set).unwrap();
    let article = crate::geometry::MIN_ARTICLE_BYTES;
    let large = bytes(2 * article as usize, 9);
    std::fs::write(set.join("large.bin"), &large).unwrap();
    for index in 0..4_001u32 {
        let folder = set.join(format!("part {}", index / 800));
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(
            folder.join(format!("small {index:04}.bin")),
            bytes(50, index),
        )
        .unwrap();
    }
    let mut settings = par3_settings(Recovery::Par2AndPar3);
    settings.article_bytes = article;
    let plan = plan_set(&root.0, settings);
    let sizes: Vec<u64> = plan.files.iter().map(|file| file.size).collect();

    let par2 = plan.par2.clone().unwrap();
    assert_eq!(
        par2,
        par2_shape(&sizes, article, DEFAULT_RECOVERY_PERCENT).unwrap()
    );
    assert_eq!(
        (par2.slice_bytes, par2.input_blocks, par2.recovery_blocks),
        (2 * article, 4_002, 601)
    );
    assert_eq!(par2.volumes, [1, 2, 4, 8, 16, 32, 64, 128, 256, 90]);

    // Two blocks of the large file, and the 50-byte tails packed 1,310 to
    // a block.
    let shape = plan.par3.clone().unwrap();
    assert_eq!(
        shape,
        par3_shape(&sizes, article, DEFAULT_RECOVERY_PERCENT).unwrap()
    );
    assert_eq!(
        (shape.block_bytes, shape.input_blocks, shape.cohorts),
        (article, 6, 1)
    );
    let staged = crate::recovery::create_par3(
        &plan.files,
        &plan.empty_files,
        &plan.empty_paths,
        &plan.empty_dirs,
        &crate::recovery::Par3Request {
            source: &source_of(&plan),
            staging: &LocalFiles::new(&staging.0),
            stem: "set",
            shape: &shape,
            memory_limit: 64 << 20,
            progress: None,
        },
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap();
    let carriers: Vec<PathBuf> = staged
        .iter()
        .map(|file| staging.0.join(&file.name))
        .collect();
    let made = par3_set(&carriers);
    assert_eq!(made.block_size(), article);
    assert_eq!(made.recovery_blocks().len() as u64, shape.recovery_blocks);
    // The 4,002 file descriptions take more metadata than the default
    // budget admits.
    let repair = || {
        let mut execution = ExecutionOptions::default();
        execution.memory = par3_rs::runtime::MemoryBudget::new(1 << 30);
        execution.retained_bytes = 1 << 30;
        session_repair_in(&carriers, &set, execution)
    };
    assert_eq!(repair(), RepairStatus::Complete);

    // The large file's second article, lost.
    let mut damaged = large.clone();
    for byte in &mut damaged[article as usize..] {
        *byte = 0;
    }
    std::fs::write(set.join("large.bin"), &damaged).unwrap();
    assert_eq!(repair(), RepairStatus::Ready);
    assert_eq!(std::fs::read(set.join("large.bin")).unwrap(), large);
    assert_eq!(repair(), RepairStatus::Complete);
}

// The names the job plans for a PAR3 set are the names the creation plan
// gives its outputs: one file, many, files in folders, no recovery, a
// recovery count past the input blocks, and 100,000 and 1,000,000 input
// blocks at 10% recovery (interleaved over 2 and 18 cohorts), under a stem
// with and without `.par3`. The shape's blocks, cohorts and recovery count
// are the plan's.
#[test]
fn par3_names_are_the_creation_plan_output_paths() {
    let many: Vec<(String, usize)> = (0..40)
        .map(|index| (format!("file {index:02}.bin"), 37 * index + 5))
        .collect();
    let folders: Vec<(String, usize)> = [
        ("a/b/c.bin", 300),
        ("a/d.bin", 64),
        ("e/f.bin", 1),
        ("g.bin", 129),
    ]
    .into_iter()
    .map(|(name, len)| (name.to_owned(), len))
    .collect();
    // Two-byte blocks of zeros: a million blocks in 2 MB.
    let zeros = |blocks: usize| vec![("zero.bin".to_owned(), 2 * blocks)];
    type Case = (&'static str, Vec<(String, usize)>, u64, u64, u64);
    let cases: [Case; 7] = [
        ("one file", vec![("one.bin".to_owned(), 1000)], 100, 3, 1),
        ("many files", many, 64, 17, 1),
        ("folders", folders, 32, 9, 1),
        ("no recovery", vec![("one.bin".to_owned(), 1000)], 100, 0, 1),
        (
            "large recovery",
            vec![("one.bin".to_owned(), 4000)],
            4,
            30_000,
            1,
        ),
        ("100,000 blocks", zeros(100_000), 2, 10_000, 2),
        ("1,000,000 blocks", zeros(1_000_000), 2, 100_000, 18),
    ];
    for (case, inputs, block_bytes, wanted, cohorts) in cases {
        let mut access = MemorySourceAccess::default();
        let mut sources = Vec::new();
        let mut sizes = Vec::new();
        for (index, (name, len)) in inputs.iter().enumerate() {
            let source = SourceId(index as u64);
            let data = match block_bytes {
                2 => vec![0; *len],
                _ => bytes(*len, index as u32),
            };
            access.insert(source, 1, data.into());
            sources.push(CreationSource {
                name: name.clone(),
                source,
            });
            sizes.push(*len as u64);
        }
        let input_blocks = par3_input_blocks(&sizes, block_bytes);
        let shape = par3_shape_for(block_bytes, input_blocks, wanted).unwrap();
        assert_eq!(shape.cohorts, cohorts, "{case}");
        assert!(
            (wanted..wanted + cohorts).contains(&shape.recovery_blocks),
            "{case}: {shape:?}"
        );
        // The explicit geometry is the one `FftAuto` resolves.
        if wanted > 0 {
            assert_eq!(
                fft_geometry_for(input_blocks, 0, wanted).unwrap(),
                (shape.codec(), shape.recovery_blocks),
                "{case}"
            );
        }
        let plan = explicit_plan(access, &sources, &shape);
        let requirements = plan.requirements();
        assert_eq!(
            (
                requirements.blocks,
                requirements.cohorts,
                requirements.recovery_count,
                requirements.codec,
            ),
            (
                shape.input_blocks,
                shape.cohorts,
                shape.recovery_blocks,
                shape.codec()
            ),
            "{case}"
        );
        let planned: Vec<String> = plan
            .output_paths(Path::new("set"))
            .map(|path| path.to_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            crate::recovery::par3_names("set", &shape),
            planned,
            "{case}"
        );
        assert_eq!(
            crate::recovery::par3_names("set.par3", &shape),
            planned,
            "{case}"
        );
    }
}

// The creation plan of `sources` under `shape`'s geometry as given, with
// the room a plan keeps per block, a kilobyte, for a million blocks.
fn explicit_plan(
    access: MemorySourceAccess,
    sources: &[CreationSource],
    shape: &Par3Shape,
) -> CreationPlan {
    let mut execution = ExecutionOptions::default();
    execution.retained_bytes = 2 << 30;
    execution.memory = par3_rs::runtime::MemoryBudget::new(2 << 30);
    let options = CreationOptions {
        block_size: shape.block_bytes,
        recovery_count: shape.recovery_blocks,
        codec: shape.codec(),
        volumes: VolumeLayout::Variable,
        execution,
        ..CreationOptions::default()
    };
    CreationPlan::build(Arc::new(access), sources, options).unwrap()
}

// A geometry planned for 100,000 blocks (two cohorts) is taken by
// `par3-rs` as given for any real count from one block to the plan's: the
// recovery count and the names stay the planned ones, though `FftAuto`
// would pick one cohort up to 49,152 blocks. Past the plan it is refused.
#[test]
fn a_planned_geometry_holds_any_count_up_to_its_plan() {
    let planned = par3_shape_for(2, 100_000, 10_000).unwrap();
    assert_eq!(planned.cohorts, 2);
    assert_eq!(par3_shape_for(2, 49_152, 10_000).unwrap().cohorts, 1);
    assert_eq!(par3_shape_for(2, 49_153, 10_000).unwrap().cohorts, 2);
    let names = crate::recovery::par3_names("set", &planned);
    for real in [1u64, 2, 3, 49_152, 49_153, 99_999, 100_000] {
        let shape = planned.over(real).unwrap();
        assert_eq!(shape.input_blocks, real);
        let mut access = MemorySourceAccess::default();
        access.insert(SourceId(0), 1, vec![1; 2 * real as usize].into());
        let sources = [CreationSource {
            name: "zero.bin".to_owned(),
            source: SourceId(0),
        }];
        let plan = explicit_plan(access, &sources, &shape);
        let requirements = plan.requirements();
        assert_eq!(
            (
                requirements.blocks,
                requirements.cohorts,
                requirements.recovery_count
            ),
            (real, 2, planned.recovery_blocks),
            "{real}"
        );
        let paths: Vec<String> = plan
            .output_paths(Path::new("set"))
            .map(|path| path.to_str().unwrap().to_owned())
            .collect();
        assert_eq!(paths, names, "{real}");
    }
    assert_eq!(
        planned.over(100_001),
        Err(Par3SizingError::PastPlan {
            input_blocks: 100_001,
            planned: 100_000
        })
    );
    assert_eq!(planned.over(0), Err(Par3SizingError::NoBlocks));
}

// The memory figure the job takes from `par3-rs`'s counts, before any
// source is read, makes the set, with the recovery rows over that budget
// spilled to staging: one large file, many small files, files beside empty
// folders, and the job's own set. A budget well under it makes nothing and
// leaves staging empty.
#[test]
fn par3_memory_bytes_is_enough_to_make_the_set() {
    let cases: [(&str, Vec<(String, usize)>); 4] = [
        ("large", vec![("big.bin".to_owned(), 32 << 20)]),
        (
            "many",
            (0..300)
                .map(|index| (format!("many/file {index:03}.bin"), 1000 + 97 * index))
                .collect(),
        ),
        ("small", vec![("one.bin".to_owned(), 70_000)]),
        (
            "folders",
            vec![
                ("a/b/c.bin".to_owned(), 300_000),
                ("a/d.bin".to_owned(), 70_000),
            ],
        ),
    ];
    for (case, inputs) in cases {
        let root = dir("tree");
        let staging = dir("staging");
        for (index, (name, len)) in inputs.iter().enumerate() {
            let path = root.0.join("set").join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(&path, bytes(*len, index as u32)).unwrap();
        }
        if case == "folders" {
            std::fs::create_dir_all(root.0.join("set/a/empty/deeper")).unwrap();
            std::fs::create_dir_all(root.0.join("set/blank")).unwrap();
        }
        let mut settings = par3_settings(Recovery::Par3);
        settings.article_bytes = 256 * 1024;
        let mut plan = plan_set(&root.0, settings);
        if case == "large" {
            // More recovery than the job would plan, so the rows outgrow
            // the budget.
            let shape = plan.par3.as_mut().unwrap();
            *shape = par3_shape_for(shape.block_bytes, shape.input_blocks, 100).unwrap();
        }
        let shape = plan.par3.clone().unwrap();
        let need = plan
            .par3_memory_bytes(&staging.0, 64 << 20)
            .unwrap()
            .unwrap();
        let rows = shape.recovery_blocks * shape.block_bytes;
        if case == "large" {
            assert!(rows > need, "{case}: {rows} rows fit in {need}");
        }
        let create = |memory_limit: u64| {
            crate::recovery::create_par3(
                &plan.files,
                &plan.empty_files,
                &plan.empty_paths,
                &plan.empty_dirs,
                &crate::recovery::Par3Request {
                    source: &source_of(&plan),
                    staging: &LocalFiles::new(&staging.0),
                    stem: "set",
                    shape: &shape,
                    memory_limit: usize::try_from(memory_limit).unwrap(),
                    progress: None,
                },
                &PostCancel::new(),
                &mut |_| {},
            )
        };
        let short = create(need / 4);
        assert!(short.is_err(), "{case}: made in {} bytes", need / 4);
        assert_eq!(names_in(&staging.0), Vec::<String>::new(), "{case}");
        let staged = create(need).unwrap_or_else(|error| panic!("{case}: {error} in {need} bytes"));
        assert_eq!(staged.len(), 1 + shape.volumes().len(), "{case}");
        let mut written: Vec<String> = staged.iter().map(|file| file.name.clone()).collect();
        written.sort();
        assert_eq!(names_in(&staging.0), written, "{case}");
    }
}

// The creation plan `create_par3` makes for `plan`'s set of `shape`, with
// one metadata copy a file, under a budget of `memory_limit`.
fn once_plan(plan: &JobPlan, shape: &Par3Shape, memory_limit: usize) -> CreationPlan {
    let execution = crate::recovery::par3_execution(memory_limit);
    let mut access = DiskSourceAccess::with_options(execution.clone());
    let mut sources = Vec::new();
    let paths = plan
        .files
        .iter()
        .map(|file| (file.name.as_str(), plan.base.join(&file.path)))
        .chain(
            plan.empty_files
                .iter()
                .zip(&plan.empty_paths)
                .map(|(name, path)| (name.as_str(), plan.base.join(path))),
        );
    for (index, (name, path)) in paths.enumerate() {
        access.insert(SourceId(index as u64), path);
        sources.push(CreationSource {
            name: name.to_owned(),
            source: SourceId(index as u64),
        });
    }
    let options = crate::recovery::par3_options(shape, execution);
    let mut made = CreationPlan::build_with_directories(
        Arc::new(access),
        &sources,
        &plan.empty_dirs,
        options,
        None,
    )
    .unwrap();
    made.set_metadata_copies(MetadataCopies::Once).unwrap();
    made
}

// A set written with one metadata copy a file has the sizes the job's
// layout gives over the metadata `par3-rs` wrote, its index: each volume is
// that copy and its rows' recovery packets, no further copies. The job's
// planned sizes, over its bound of the metadata, are no smaller; the
// creation plan states the same sizes, and the most it holds on disk is the
// peak the job reckons from them. The set describes the empty file and
// folder.
#[test]
fn a_set_is_written_at_the_sizes_of_one_metadata_copy() {
    let root = dir("tree");
    let staging = dir("staging");
    make_set(&root.0);
    let mut settings = par3_settings(Recovery::Par3);
    settings.article_bytes = crate::geometry::MIN_ARTICLE_BYTES;
    let mut plan = plan_set(&root.0, settings);
    // More recovery than the job would plan, so the set has volumes of
    // 1, 2, 4, 8 and 5 rows.
    let planned = plan.par3.as_mut().unwrap();
    *planned = par3_shape_for(planned.block_bytes, planned.input_blocks, 20).unwrap();
    let shape = plan.par3.clone().unwrap();
    assert_eq!(shape.volumes(), [1, 2, 4, 8, 5]);
    let staged = crate::recovery::create_par3(
        &plan.files,
        &plan.empty_files,
        &plan.empty_paths,
        &plan.empty_dirs,
        &crate::recovery::Par3Request {
            source: &source_of(&plan),
            staging: &LocalFiles::new(&staging.0),
            stem: "set",
            shape: &shape,
            memory_limit: 16 << 20,
            progress: None,
        },
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap();
    let names = crate::par3_names("set", &shape);
    let written: Vec<u64> = names
        .iter()
        .map(|name| std::fs::metadata(staging.0.join(name)).unwrap().len())
        .collect();
    let metadata = written[0];
    assert_eq!(written, crate::par3_file_sizes(&shape, metadata));
    let planned = plan.par3_sizes().unwrap();
    assert_eq!(planned.len(), written.len());
    for ((name, planned), written) in names.iter().zip(&planned).zip(&written) {
        assert!(
            planned >= written,
            "{name}: planned {planned}, wrote {written}"
        );
    }
    let set = par3_set(
        &staged
            .iter()
            .map(|file| staging.0.join(&file.name))
            .collect::<Vec<_>>(),
    );
    let directories: Vec<&str> = set.directories().iter().map(|dir| dir.path()).collect();
    assert!(directories.contains(&"nothing"), "{directories:?}");
    let files: Vec<&str> = set.files().iter().map(|file| file.path()).collect();
    assert!(files.contains(&"empty.bin"), "{files:?}");

    let made = once_plan(&plan, &shape, 16 << 20);
    let requirements = made.requirements();
    assert_eq!(requirements.metadata_bytes, metadata);
    assert_eq!(requirements.output_sizes, written);
    let peak = crate::par3_peak_bytes(&shape, &written);
    assert_eq!(peak, made.peak_disk_bytes());
    assert!(crate::par3_peak_bytes(&shape, &planned) >= peak);
    assert!(peak >= written.iter().sum::<u64>());
}

// A set split over cohorts is written under the names the job planned:
// `par3-rs` numbers a volume by rows, one recovery block per cohort, and so
// does the job. 60,000 two-byte blocks at 10% take two cohorts. Its sizes,
// disk peak and memory figure hold as for one cohort, and the set read back
// carries the planned recovery.
#[test]
fn a_set_over_cohorts_is_written_under_its_planned_names() {
    let root = dir("tree");
    let staging = dir("staging");
    let set = root.0.join("set");
    std::fs::create_dir_all(&set).unwrap();
    std::fs::write(set.join("zero.bin"), vec![0u8; 2 * 60_000]).unwrap();
    let mut plan = plan_set(&root.0, par3_settings(Recovery::Par3));
    let shape = par3_shape_for(2, par3_input_blocks(&[2 * 60_000], 2), 6_000).unwrap();
    assert_eq!(shape.input_blocks, 60_000);
    assert!(shape.cohorts >= 2, "{shape:?}");
    plan.par3 = Some(shape.clone());
    let need = plan
        .par3_memory_bytes(&staging.0, 64 << 20)
        .unwrap()
        .unwrap();
    let staged = crate::recovery::create_par3(
        &plan.files,
        &plan.empty_files,
        &plan.empty_paths,
        &plan.empty_dirs,
        &crate::recovery::Par3Request {
            source: &source_of(&plan),
            staging: &LocalFiles::new(&staging.0),
            stem: "set",
            shape: &shape,
            memory_limit: usize::try_from(need).unwrap(),
            progress: None,
        },
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap_or_else(|error| panic!("{error} in {need} bytes"));
    let names = crate::par3_names("set", &shape);
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names_in(&staging.0), sorted);
    let mut found: Vec<&str> = staged.iter().map(|file| file.name.as_str()).collect();
    found.sort_unstable();
    assert_eq!(found, sorted);
    let written: Vec<u64> = names
        .iter()
        .map(|name| std::fs::metadata(staging.0.join(name)).unwrap().len())
        .collect();
    assert_eq!(written, crate::par3_file_sizes(&shape, written[0]));
    let made = once_plan(&plan, &shape, usize::try_from(need).unwrap());
    assert_eq!(made.requirements().cohorts, shape.cohorts);
    assert_eq!(made.requirements().output_sizes, written);
    assert_eq!(
        crate::par3_peak_bytes(&shape, &written),
        made.peak_disk_bytes()
    );
    let carriers: Vec<PathBuf> = staged
        .iter()
        .map(|file| staging.0.join(&file.name))
        .collect();
    assert_eq!(
        par3_set(&carriers).recovery_blocks().len() as u64,
        shape.recovery_blocks
    );
}
