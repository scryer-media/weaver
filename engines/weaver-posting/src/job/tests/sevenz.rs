// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// 7z mode: the inputs post as one archive and a PAR2 set over it, the
// archive rebuilt from the articles opens to the inputs, and a stopped job
// resumes to the same NZB.

use std::collections::BTreeMap;

use sevenz_turbo::{ArchiveReader, Password};

use super::resume::{Saved, resumable, stopped_at_reply};
use super::*;
use crate::archive::{SevenZCodec, SevenZSettings};
use crate::driver::tests::Server;

fn sevenz_settings(codec: SevenZCodec, solid: bool) -> JobSettings {
    let mut settings = settings(Obfuscation::None);
    settings.packaging = Packaging::SevenZ(SevenZSettings { codec, solid });
    settings
}

fn plan_set(root: &Path, settings: JobSettings) -> JobPlan {
    plan_job("set", root, &[PathBuf::from("set")], settings).unwrap()
}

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

// What the 14.2 set's archive holds: every file, the empty file and the
// empty folder.
fn expected_entries(files: &[(String, Vec<u8>)]) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut expected: BTreeMap<String, Option<Vec<u8>>> = files
        .iter()
        .map(|(name, data)| (name.clone(), Some(data.clone())))
        .collect();
    expected.insert("set/empty.bin".into(), Some(Vec::new()));
    expected.insert("set/nothing".into(), None);
    expected
}

// The plan names the archive, packs the empty entries, and sizes the PAR2
// set over the archive's estimate; a level past its codec's is refused.
#[test]
fn a_sevenz_plan_names_its_archive_and_packs_empty_entries() {
    let root = dir("tree");
    make_set(&root.0);
    let direct = plan_set(&root.0, settings(Obfuscation::None));
    assert!(direct.archive.is_none());
    assert!(!direct.packs_empty_entries());

    let plan = plan_set(&root.0, sevenz_settings(SevenZCodec::Store, false));
    let archive = plan.archive.clone().unwrap();
    assert_eq!(archive.name, "set.7z");
    assert!(plan.packs_empty_entries());
    let payload: u64 = plan.files.iter().map(|file| file.size).sum();
    assert!(archive.estimate_bytes > payload);
    assert_eq!(
        plan.par2,
        Some(par2_shape(&[archive.estimate_bytes], MIN_ARTICLE_BYTES).unwrap())
    );

    for codec in [
        SevenZCodec::Lzma2 { level: 10 },
        SevenZCodec::Zstd { level: 0 },
    ] {
        let error = plan_job(
            "set",
            &root.0,
            &[PathBuf::from("set")],
            sevenz_settings(codec, false),
        )
        .unwrap_err();
        assert!(
            matches!(error, JobError::Settings(SettingsError::Level(_))),
            "{error}"
        );
    }
}

// Every codec, solid or not: the NZB names only the archive and its PAR2
// set, the archive rebuilt from the articles opens to every file and empty
// entry, the PAR2 set verifies it, and staging keeps nothing of the job.
#[test]
fn each_codec_posts_one_archive_that_opens_to_the_inputs() {
    let root = dir("tree");
    let files = make_set(&root.0);
    for codec in [
        SevenZCodec::Store,
        SevenZCodec::Lzma2 { level: 5 },
        SevenZCodec::Zstd { level: 3 },
    ] {
        for solid in [false, true] {
            let staging = dir("staging");
            let out = dir("out");
            std::fs::write(staging.0.join("foreign.txt"), b"not the job's").unwrap();
            let plan = plan_set(&root.0, sevenz_settings(codec, solid));
            let harness = Harness::new(Script::default(), 3);
            let posted = run(&harness, &plan, &options(&staging.0))
                .outcome
                .expect("the job is posted");
            let names: Vec<&str> = posted.files.iter().map(|file| file.name.as_str()).collect();
            assert_eq!(names[..2], ["set.7z", "set.par2"], "{codec:?} {solid}");
            assert!(names[2..].iter().all(|name| name.ends_with(".par2")));
            // No input's name is in the NZB.
            let nzb = String::from_utf8_lossy(&posted.nzb).into_owned();
            assert!(!nzb.contains("multi.bin"), "{nzb}");

            let state = harness.server.lock();
            rebuild(&posted.nzb, &state, &out.0, false);
            drop(state);
            assert_eq!(
                entries(&out.0.join("set.7z")),
                expected_entries(&files),
                "{codec:?} {solid}"
            );
            let outcome = Par2Repairer::new(Par2RepairerOptions::new(
                out.0.clone(),
                vec![out.0.join("set.par2")],
            ))
            .verify_or_repair()
            .unwrap();
            assert_eq!(outcome.status, Par2RepairStatus::Verified);
            assert_eq!(outcome.files_complete, 1);
            assert_eq!(
                staged_names(&staging.0),
                HashSet::from(["foreign.txt".to_owned()])
            );
        }
    }
}

// An archive part whose article is lost is restored by the PAR2 set posted
// over the archive.
#[test]
fn a_lost_archive_part_is_repaired_from_the_par2_over_it() {
    let root = dir("tree");
    let staging = dir("staging");
    let out = dir("out");
    let files = make_set(&root.0);
    let plan = plan_set(&root.0, sevenz_settings(SevenZCodec::Store, false));
    let harness = Harness::new(Script::default(), 2);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    let archive = posted
        .files
        .iter()
        .find(|file| file.name == "set.7z")
        .unwrap();
    let mut state = harness.server.lock();
    state.store.remove(&archive.message_ids[1]).unwrap();
    rebuild(&posted.nzb, &state, &out.0, false);
    drop(state);
    let par2: Vec<PathBuf> = par2_names(&posted.nzb)
        .iter()
        .map(|name| out.0.join(name))
        .collect();
    let outcome = Par2Repairer::new(Par2RepairerOptions::new(out.0.clone(), par2))
        .verify_or_repair()
        .unwrap();
    assert_eq!(outcome.status, Par2RepairStatus::Repaired);
    assert_eq!(entries(&out.0.join("set.7z")), expected_entries(&files));
}

// The NZB an uninterrupted run of `plan` writes.
pub(super) fn reference_nzb(plan: &JobPlan) -> Vec<u8> {
    let staging = dir("staging");
    let harness = Harness::new(Script::default(), 3);
    run(&harness, plan, &options(&staging.0))
        .outcome
        .expect("the uninterrupted job is posted")
        .nzb
}

// Resume `state` on `server` and check the NZB is `expected` and no
// Message-ID went out twice. Returns how often the archive read an input.
pub(super) fn resume_and_compare(
    server: &Server,
    state: ResumeState,
    staging: &Path,
    expected: &[u8],
) -> usize {
    let second = Harness::on(Server::clone(server), 3);
    let saved = Arc::new(Saved::default());
    let mut options = resumable(staging, &saved);
    options.resume_from = Some(state.progress);
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&reads);
    options.archive_progress = Some(Arc::new(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    let posted = run(&second, &state.plan, &options)
        .outcome
        .expect("the resumed job is posted");
    assert_eq!(
        String::from_utf8_lossy(&posted.nzb),
        String::from_utf8_lossy(expected)
    );
    let server = second.server.lock();
    let ids: Vec<String> = server
        .articles()
        .into_iter()
        .map(|(_, _, id, _, _)| id)
        .collect();
    let unique: HashSet<&String> = ids.iter().collect();
    assert_eq!(unique.len(), ids.len(), "no Message-ID went out twice");
    drop(server);
    reads.load(Ordering::SeqCst)
}

// A job stopped while posting its archive resumes to the NZB an
// uninterrupted run writes: from the kept archive when staging is kept,
// and from one written again, byte for byte, when it is not.
#[test]
fn a_sevenz_job_stopped_mid_archive_post_resumes_to_the_same_nzb() {
    for (codec, keep_staging) in [
        (SevenZCodec::Store, true),
        (SevenZCodec::Store, false),
        (SevenZCodec::Lzma2 { level: 5 }, false),
        (SevenZCodec::Zstd { level: 3 }, false),
    ] {
        let root = dir("tree");
        make_set(&root.0);
        let mut job_settings = sevenz_settings(codec, false);
        job_settings.keep_staging = keep_staging;
        let plan = plan_set(&root.0, job_settings);
        let expected = reference_nzb(&plan);

        let staging = dir("staging");
        let (server, state) = stopped_at_reply(&plan, &staging.0, 4);
        assert!(state.progress.archive.is_some());
        let posting = state.progress.posting.as_ref().expect("a checkpoint");
        assert!(posting.files[0].delivered.count() < posting.files[0].delivered.parts());
        let kept = staged_names(&staging.0);
        if keep_staging {
            assert!(kept.contains("set.7z"), "{kept:?}");
        } else {
            assert!(kept.is_empty(), "{kept:?}");
        }
        let reads = resume_and_compare(&server, state, &staging.0, &expected);
        if keep_staging {
            assert_eq!(reads, 0, "the kept archive is posted as it is");
        } else {
            assert!(reads > 0, "the archive is written again");
        }
        assert!(staged_names(&staging.0).is_empty());
    }
}

// A cancel while the archive is written leaves nothing in staging and no
// archive in the state. A run killed there leaves a partial archive the
// state never listed; the resumed run writes it again over that and posts
// the NZB an uninterrupted run writes.
#[test]
fn a_stop_while_archiving_leaves_only_listed_files_and_resume_rebuilds() {
    let root = dir("tree");
    make_set(&root.0);
    let mut job_settings = sevenz_settings(SevenZCodec::Lzma2 { level: 1 }, false);
    job_settings.keep_staging = true;
    let plan = plan_set(&root.0, job_settings);
    let expected = reference_nzb(&plan);

    let staging = dir("staging");
    std::fs::write(staging.0.join("foreign.txt"), b"not the job's").unwrap();
    let harness = Harness::new(Script::default(), 1);
    let saved = Arc::new(Saved::default());
    let mut options = resumable(&staging.0, &saved);
    // Cancelled once the archive has read its first input.
    let cancel = Arc::new(PostCancel::new());
    let on_read = Arc::clone(&cancel);
    options.archive_progress = Some(Arc::new(move |_| on_read.cancel()));
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let context = JobContext {
        lanes: &lanes,
        clock: &harness.clock,
        buffer: &harness.buffer,
        progress: &harness.progress,
        cancel: &cancel,
    };
    let stopped = run_job(&plan, &options, &context);
    assert!(
        matches!(stopped.outcome, Err(JobError::Cancelled)),
        "{:?}",
        stopped.outcome
    );
    assert_eq!(
        staged_names(&staging.0),
        HashSet::from(["foreign.txt".to_owned()])
    );
    let state = saved.last();
    assert_eq!(state.progress, ResumeProgress::default());
    assert_eq!(harness.server.lock().offers(), 0);

    // What a killed run leaves: part of an archive, listed nowhere.
    std::fs::write(staging.0.join("set.7z"), b"7z\xbc\xaf\x27\x1c partial").unwrap();
    let reads = resume_and_compare(&harness.server, state, &staging.0, &expected);
    assert!(reads > 0);
    assert_eq!(
        staged_names(&staging.0),
        HashSet::from(["foreign.txt".to_owned()])
    );
}

// An archive written again for a resume that is not the one the state
// records fails the job by its name, before anything more is posted.
#[test]
fn a_rewritten_archive_unlike_its_record_fails_the_job() {
    let root = dir("tree");
    make_set(&root.0);
    let plan = plan_set(&root.0, sevenz_settings(SevenZCodec::Store, false));
    let staging = dir("staging");
    let (server, mut state) = stopped_at_reply(&plan, &staging.0, 4);
    state.progress.archive.as_mut().expect("an archive").blake3[0] ^= 0xff;
    let offers = server.lock().offers();

    let second = Harness::on(Server::clone(&server), 2);
    let saved = Arc::new(Saved::default());
    let mut options = resumable(&staging.0, &saved);
    options.resume_from = Some(state.progress);
    match run(&second, &state.plan, &options).outcome {
        Err(JobError::ArchiveChanged { name }) => assert_eq!(name, "set.7z"),
        other => panic!("{other:?}"),
    }
    assert_eq!(server.lock().offers(), offers, "nothing more was posted");
    assert!(staged_names(&staging.0).is_empty());
}
