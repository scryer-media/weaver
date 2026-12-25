// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::{HashMap, HashSet};
use std::io::{Seek, SeekFrom, Write};
use std::sync::atomic::AtomicUsize;

use par2_rs::{Par2RepairStatus, Par2Repairer, Par2RepairerOptions};
use weaver_nntp::pool::ServerId;
use weaver_nzb::parse_nzb;

use super::*;
use crate::driver::tests::{Event, Harness, MANUAL_CLOCK_EPOCH, Script, ServerState, key};
use crate::files::local_files::{LocalFiles, below};
use crate::geometry::MIN_ARTICLE_BYTES;
use crate::identity::{JobSeed, Obfuscation};
use crate::lanes::PoolLanes;

mod blake3_index;
mod lone;
mod names;
mod obfuscation;
mod par2_cut;
mod par3;
mod resume;
mod sevenz;
mod sevenz_password;

// A folder of the test's own, removed when the test ends.
pub(crate) struct Dir(pub(crate) PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn dir(label: &str) -> Dir {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "weaver-posting-job-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&path).unwrap();
    Dir(path)
}

// Bytes of every value, the ones yEnc escapes included.
pub(crate) fn bytes(len: usize, seed: u32) -> Vec<u8> {
    let mut state = seed;
    (0..len)
        .map(|_| {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 16) as u8
        })
        .collect()
}

// The folder `set` of scenario 14.2: an empty file, a 1-byte file, names
// with spaces and non-ASCII characters, a file of several parts in a
// subfolder, and an empty folder. Returns each file with bytes, by its
// name in the job of the folder `set` alone, which is its path below it.
pub(crate) fn make_set(root: &Path) -> Vec<(String, Vec<u8>)> {
    let files = [
        ("one.bin", 1, 11),
        ("with spaces.bin", 70_000, 12),
        ("ünïcødé ✓.bin", 100_000, 13),
        ("sub/multi.bin", 3 * 65_536 + 123, 14),
    ];
    let mut out = Vec::new();
    for (name, len, seed) in files {
        let path = root.join("set").join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let data = bytes(len, seed);
        std::fs::write(&path, &data).unwrap();
        out.push((name.to_owned(), data));
    }
    std::fs::write(root.join("set/empty.bin"), b"").unwrap();
    std::fs::create_dir_all(root.join("set/nothing")).unwrap();
    out.sort();
    out
}

pub(crate) fn settings(obfuscation: Obfuscation) -> JobSettings {
    let identity = IdentityPlan {
        seed: JobSeed([9; 32]),
        obfuscation,
        from: "poster <poster@example.invalid>".into(),
        domain: Some("example.invalid".into()),
    };
    let mut settings =
        JobSettings::new(identity, vec!["alt.binaries.test".into()], 1_700_000_000, 3);
    settings.article_bytes = MIN_ARTICLE_BYTES;
    settings.check_delay = Duration::ZERO;
    // A check that misses reposts at once, so no test waits on the clock.
    settings.limits.check_tries = 1;
    settings
}

// `plan_job` over the folder `base` of this machine.
pub(crate) fn plan_job(
    name: &str,
    base: &Path,
    inputs: &[PathBuf],
    settings: JobSettings,
) -> Result<JobPlan, JobError> {
    super::plan_job(name, &LocalFiles::new(base), &below(base, inputs), settings)
}

// The folder of this machine `plan`'s files are below.
pub(crate) fn source_of(plan: &JobPlan) -> Arc<dyn SourceFiles> {
    Arc::new(LocalFiles::new(&plan.base))
}

// `run_job` with the plan's files read from its folder on this machine.
pub(crate) fn run_job<L: PostingLanes, C: Clock>(
    plan: &JobPlan,
    options: &RunOptions,
    context: &JobContext<'_, L, C>,
) -> JobRun {
    super::run_job(plan, &source_of(plan), options, context)
}

pub(crate) fn options(staging: &Path) -> RunOptions {
    RunOptions::new(Arc::new(LocalFiles::new(staging)), 16 * 1024 * 1024)
}

pub(crate) fn run(harness: &Harness, plan: &JobPlan, options: &RunOptions) -> JobRun {
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let context = JobContext {
        lanes: &lanes,
        clock: &harness.clock,
        buffer: &harness.buffer,
        progress: &harness.progress,
        cancel: &harness.cancel,
    };
    run_job(plan, options, &context)
}

// Rebuild every file the NZB names from the articles the server holds,
// with Weaver's NZB parser and yEnc decoder, into `out`. A file is written
// under its name from the NZB subject, or under its yEnc name when
// `yenc_names`; a part whose articles are gone is left as a hole of zeros.
pub(crate) fn rebuild(
    nzb: &[u8],
    state: &ServerState,
    out: &Path,
    yenc_names: bool,
) -> Vec<String> {
    let parsed = parse_nzb(nzb).expect("the NZB parses");
    let mut names = Vec::new();
    for file in &parsed.files {
        let mut name = file.filename().expect("a name").to_owned();
        let mut size = None;
        let mut parts = Vec::new();
        for segment in &file.segments {
            let Some((body, _)) = state.store.get(segment.message_id()) else {
                continue;
            };
            let mut decoded = vec![0; weaver_yenc::max_decoded_len(body.len())];
            let result = weaver_yenc::decode(body, &mut decoded).expect("the article decodes");
            decoded.truncate(result.bytes_written);
            if yenc_names {
                name = result.metadata.name.clone();
            }
            size = Some(result.metadata.size);
            let at = result.metadata.begin.map_or(0, |begin| begin - 1);
            parts.push((at, decoded));
        }
        let path = out.join(&name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut written = std::fs::File::create(&path).unwrap();
        written.set_len(size.expect("some part is held")).unwrap();
        for (at, data) in parts {
            written.seek(SeekFrom::Start(at)).unwrap();
            written.write_all(&data).unwrap();
        }
        names.push(name);
    }
    names
}

// The name a file of set name `name` is posted under: its last part.
pub(crate) fn posted_name(name: &str) -> &str {
    name.rsplit('/').next().unwrap_or(name)
}

// Move each rebuilt file, written under its posted name, to its set name
// below `out`, where a recovery set or archive names it.
pub(crate) fn place<'a>(out: &Path, names: impl IntoIterator<Item = &'a str>) {
    for name in names {
        let posted = posted_name(name);
        if posted != name {
            let path = out.join(name);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::rename(out.join(posted), path).unwrap();
        }
    }
}

// Each file the job made in staging, by name.
fn staged_names(staging: &Path) -> HashSet<String> {
    std::fs::read_dir(staging)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect()
}

// The par2 set's file names in the NZB, index first.
fn par2_names(nzb: &[u8]) -> Vec<String> {
    parse_nzb(nzb)
        .unwrap()
        .files
        .iter()
        .map(|file| file.filename().unwrap().to_owned())
        .filter(|name| name.ends_with(".par2"))
        .collect()
}

// Settings no article could be posted under are refused before the walk.
#[test]
fn a_plan_with_settings_that_cannot_post_is_refused() {
    let root = dir("settings");
    std::fs::write(root.0.join("a.bin"), b"a").unwrap();
    let mut lanes = settings(Obfuscation::None);
    lanes.lane_count = 0;
    let mut domain = settings(Obfuscation::None);
    domain.identity.domain = Some("has space".into());
    for (settings, expected) in [
        (lanes, SettingsError::NoLanes),
        (domain, SettingsError::Domain),
    ] {
        let error = plan_job("set", &root.0, &[root.0.join("a.bin")], settings).unwrap_err();
        assert!(
            matches!(&error, JobError::Settings(found) if *found == expected),
            "{error}"
        );
    }
    let planned = plan_job(
        "set",
        &root.0,
        &[root.0.join("a.bin")],
        settings(Obfuscation::None),
    );
    assert!(planned.is_ok());
}

// Waits, counts and names past their bounds are refused, and the bounds
// themselves pass.
#[test]
fn settings_past_their_bounds_are_refused() {
    let base = || settings(Obfuscation::None);
    let over = Duration::from_secs(60 * 60) + Duration::from_nanos(1);
    let cases: Vec<(JobSettings, SettingsError)> = vec![
        (
            JobSettings {
                check_delay: over,
                ..base()
            },
            SettingsError::CheckDelay(over),
        ),
        (
            {
                let mut s = base();
                s.limits.recheck_delay = over;
                s
            },
            SettingsError::RecheckDelay(over),
        ),
        (
            {
                let mut s = base();
                s.limits.busy_retry = Duration::from_secs(601);
                s
            },
            SettingsError::BusyRetry(Duration::from_secs(601)),
        ),
        (
            {
                let mut s = base();
                s.limits.resends = 101;
                s
            },
            SettingsError::Resends(101),
        ),
        (
            {
                let mut s = base();
                s.limits.check_tries = 101;
                s
            },
            SettingsError::CheckTries(101),
        ),
        (
            {
                let mut s = base();
                s.identity.domain = Some("d".repeat(256));
                s
            },
            SettingsError::Domain,
        ),
        (
            {
                let mut s = base();
                s.identity.from = "poster\t<p@example.invalid>".into();
                s
            },
            SettingsError::From,
        ),
        (
            {
                let mut s = base();
                s.identity.from = "poster\u{7f}<p@example.invalid>".into();
                s
            },
            SettingsError::From,
        ),
    ];
    for (settings, expected) in cases {
        assert_eq!(validate_settings(&settings), Err(expected));
    }

    let mut at_bounds = base();
    at_bounds.check_delay = Duration::from_secs(60 * 60);
    at_bounds.limits.recheck_delay = Duration::from_secs(60 * 60);
    at_bounds.limits.busy_retry = Duration::from_secs(600);
    at_bounds.limits.resends = 100;
    at_bounds.limits.check_tries = 100;
    at_bounds.identity.domain = Some("d".repeat(255));
    assert_eq!(validate_settings(&at_bounds), Ok(()));
}

// A job name that cannot name a file on every platform is refused.
#[test]
fn job_names_that_cannot_name_a_file_everywhere_are_refused() {
    for bad in [
        "a<b",
        "a>b",
        "a:b",
        "a\"b",
        "a|b",
        "a?b",
        "a*b",
        "trailing.",
        "trailing ",
        "CON",
        "con",
        "Nul.txt",
        "com1",
        "LPT9.tar.gz",
        "aux.",
    ] {
        assert!(!check_job_name(bad), "{bad:?}");
    }
    assert!(!check_job_name(&"n".repeat(201)));
    for good in ["show", "COM0", "LPT10", "console", "con-artist", "a.b"] {
        assert!(check_job_name(good), "{good:?}");
    }
    assert!(check_job_name(&"n".repeat(200)));
}

// Scenario 14.2: a folder posts as its files and a PAR2 set over them, one
// NZB names every file, and each file rebuilds from the stored articles
// byte for byte, the PAR2 files included. Staging keeps only the file the
// test put there.
#[test]
fn a_folder_posts_with_par2_and_rebuilds_byte_for_byte() {
    let root = dir("tree");
    let staging = dir("staging");
    let out = dir("out");
    let files = make_set(&root.0);
    std::fs::write(staging.0.join("foreign.txt"), b"not the job's").unwrap();

    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    assert_eq!(plan.empty_files, ["empty.bin"]);
    assert_eq!(plan.empty_dirs, ["nothing"]);
    let shape = plan.par2.clone().unwrap();
    assert_eq!(shape.slice_bytes, MIN_ARTICLE_BYTES);

    let harness = Harness::new(Script::default(), 3);
    let run = run(&harness, &plan, &options(&staging.0));
    let posted = run.outcome.expect("the job is posted");

    let names: Vec<&str> = posted.files.iter().map(|file| file.name.as_str()).collect();
    let mut expected: Vec<&str> = files.iter().map(|(name, _)| posted_name(name)).collect();
    expected.push("set.par2");
    assert_eq!(&names[..expected.len()], &expected[..]);
    assert_eq!(names.len(), expected.len() + shape.volumes.len());
    let par2 = par2_names(&posted.nzb);
    assert_eq!(par2.len(), 1 + shape.volumes.len());
    // The head names the job; each file is dated when its first article
    // was accepted, on the run's clock, not the articles' `Date`.
    let parsed = parse_nzb(&posted.nzb).unwrap();
    assert_eq!(parsed.meta.title.as_deref(), Some("set"));
    for file in &parsed.files {
        assert_eq!(file.date, MANUAL_CLOCK_EPOCH.as_secs());
    }

    let state = harness.server.lock();
    let rebuilt = rebuild(&posted.nzb, &state, &out.0, false);
    assert_eq!(rebuilt, names);
    place(&out.0, files.iter().map(|(name, _)| name.as_str()));
    for (name, data) in &files {
        assert_eq!(&std::fs::read(out.0.join(name)).unwrap(), data, "{name}");
    }
    let articles: u64 = posted
        .files
        .iter()
        .map(|file| file.message_ids.len() as u64)
        .sum();
    assert_eq!(run.report.articles, articles);
    assert_eq!(
        state.articles as u64, articles,
        "every article went out once"
    );
    assert_eq!(run.report.reposts, 0);
    assert_eq!(run.report.failures, 0);
    assert!(run.report.bytes >= state.store.values().map(|(_, len)| *len as u64).sum());
    drop(state);

    // The rebuilt PAR2 set verifies the rebuilt files.
    let outcome = Par2Repairer::new(Par2RepairerOptions::new(
        out.0.clone(),
        vec![out.0.join("set.par2")],
    ))
    .verify_or_repair()
    .unwrap();
    assert_eq!(outcome.status, Par2RepairStatus::Verified);
    assert_eq!(outcome.files_complete, files.len() as u32);

    assert_eq!(
        staged_names(&staging.0),
        HashSet::from(["foreign.txt".to_owned()])
    );
}

// A source part whose articles are lost is restored by the PAR2 set posted
// with it.
#[test]
fn a_lost_source_part_is_repaired_from_the_posted_par2() {
    let root = dir("tree");
    let staging = dir("staging");
    let out = dir("out");
    let files = make_set(&root.0);
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    let harness = Harness::new(Script::default(), 2);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");

    let multi = posted
        .files
        .iter()
        .find(|file| file.name == "multi.bin")
        .unwrap();
    let mut state = harness.server.lock();
    state.store.remove(&multi.message_ids[1]).unwrap();
    rebuild(&posted.nzb, &state, &out.0, false);
    drop(state);
    place(&out.0, files.iter().map(|(name, _)| name.as_str()));
    let (_, data) = files
        .iter()
        .find(|(name, _)| name == "sub/multi.bin")
        .unwrap();
    assert_ne!(&std::fs::read(out.0.join("sub/multi.bin")).unwrap(), data);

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

// Scenario 14.3: the server takes every article but loses a chosen 3% of
// them. The job ends posted, its NZB holds only ids the server finds, and
// each loss is a repost in the report.
#[test]
fn a_server_losing_three_percent_after_accepting_ends_posted_with_reposts() {
    let root = dir("tree");
    let staging = dir("staging");
    let mut data = Vec::new();
    for index in 0..4 {
        let name = format!("file{index}.bin");
        let bytes = bytes(25 * 65_536, 20 + index);
        std::fs::write(root.0.join(&name), &bytes).unwrap();
        data.push(name);
    }
    let plan = plan_job(
        "lossy",
        &root.0,
        std::slice::from_ref(&root.0),
        settings(Obfuscation::None),
    )
    .unwrap();
    // 100 source articles; 3 of them are lost after the server takes them.
    let lost: HashSet<_> = [
        key("file0.bin", 7),
        key("file2.bin", 1),
        key("file3.bin", 25),
    ]
    .into_iter()
    .collect();
    let harness = Harness::new(
        Script {
            hide_first: lost.clone(),
            ..Script::default()
        },
        3,
    );
    let run = run(&harness, &plan, &options(&staging.0));
    let posted = run.outcome.expect("the job is posted");
    assert_eq!(run.report.reposts, 3);
    assert_eq!(run.report.failures, 3);

    let state = harness.server.lock();
    let nzb = parse_nzb(&posted.nzb).unwrap();
    let mut ids = 0;
    for segment in nzb.files.iter().flat_map(|file| &file.segments) {
        for id in &segment.message_ids {
            ids += 1;
            assert_eq!(state.stats(id).last(), Some(&true), "{id} passes STAT");
        }
    }
    assert_eq!(ids as u64, run.report.articles);
    let reposted = state
        .articles()
        .into_iter()
        .filter(|(_, _, _, at, _)| lost.contains(at))
        .count();
    assert_eq!(reposted, 6, "each lost part went out twice");
    assert!(staged_names(&staging.0).is_empty());
}

// A job whose last part is refused for good fails, and its run hands back
// the NZB of what the server accepted first: every earlier part, under the id
// the server holds, and nothing for the refused part, its head marked
// incomplete once. One lane and a buffer of one article post the parts in
// order, so every earlier part is answered before the last is offered.
#[test]
fn a_job_failing_after_accepted_articles_hands_back_their_nzb_marked_incomplete() {
    let root = dir("tree");
    let staging = dir("staging");
    for index in 0..2 {
        let name = format!("file{index}.bin");
        std::fs::write(root.0.join(&name), bytes(3 * 65_536, 40 + index)).unwrap();
    }
    let mut job_settings = settings(Obfuscation::None);
    job_settings.recovery = Recovery::None;
    job_settings.lane_count = 1;
    job_settings.check = false;
    let plan = plan_job(
        "failing",
        &root.0,
        std::slice::from_ref(&root.0),
        job_settings,
    )
    .unwrap();
    let mut harness = Harness::new(
        Script {
            reject: HashMap::from([(key("file1.bin", 3), u32::MAX)]),
            ..Script::default()
        },
        1,
    );
    harness.buffer = PostingBuffer::new(
        crate::driver::article_reservation_bytes(
            plan.settings.article_bytes,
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
    let text = String::from_utf8(failed.clone()).unwrap();
    assert_eq!(
        text.matches("<meta type=\"x-weaver-incomplete\">true</meta>")
            .count(),
        1,
        "{text}"
    );
    assert!(weaver_nzb::check_nzb_well_formed(&failed).is_empty());
    let nzb = parse_nzb(&failed).unwrap();
    assert!(weaver_nzb::is_incomplete(&nzb.meta));
    let state = harness.server.lock();
    let stored: HashSet<String> = state
        .articles()
        .into_iter()
        .filter(|(_, _, _, _, stored)| *stored)
        .map(|(_, _, id, _, _)| id)
        .collect();
    let listed: Vec<(String, u32, String)> = nzb
        .files
        .iter()
        .flat_map(|file| {
            let name = file.filename().unwrap().to_owned();
            file.segments.iter().map(move |segment| {
                (
                    name.clone(),
                    segment.number,
                    segment.message_id().to_owned(),
                )
            })
        })
        .collect();
    // The three parts of file0, and the two of file1 before its refused
    // last part (parts are numbered from 1).
    let numbers: Vec<(String, u32)> = listed
        .iter()
        .map(|(name, number, _)| (name.clone(), *number))
        .collect();
    assert_eq!(
        numbers,
        [
            ("file0.bin".to_owned(), 1),
            ("file0.bin".to_owned(), 2),
            ("file0.bin".to_owned(), 3),
            ("file1.bin".to_owned(), 1),
            ("file1.bin".to_owned(), 2),
        ]
    );
    for (_, _, id) in &listed {
        assert!(stored.contains(id), "{id} is held by the server");
    }
    assert_eq!(listed.len(), stored.len());
    assert_eq!(listed.len() as u64, run.report.articles);
}

// With checks on, a job that fails before any check is due still hands back
// the NZB of every part the server accepted: none is confirmed yet, each is
// listed under the id the server took, and the head is marked incomplete
// once. The clock never reaches the check delay, so no STAT is sent.
#[test]
fn a_job_failing_before_its_checks_lists_every_accepted_part() {
    let root = dir("tree");
    let staging = dir("staging");
    for index in 0..2 {
        let name = format!("file{index}.bin");
        std::fs::write(root.0.join(&name), bytes(3 * 65_536, 70 + index)).unwrap();
    }
    let mut job_settings = settings(Obfuscation::None);
    job_settings.recovery = Recovery::None;
    job_settings.lane_count = 1;
    job_settings.check = true;
    job_settings.check_delay = Duration::from_secs(60 * 60);
    let plan = plan_job(
        "unchecked",
        &root.0,
        std::slice::from_ref(&root.0),
        job_settings,
    )
    .unwrap();
    let mut harness = Harness::new(
        Script {
            reject: HashMap::from([(key("file1.bin", 3), u32::MAX)]),
            ..Script::default()
        },
        1,
    );
    harness.buffer = PostingBuffer::new(
        crate::driver::article_reservation_bytes(
            plan.settings.article_bytes,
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
    let failed = run.failed_nzb.expect("a failed NZB of the accepted parts");
    let text = String::from_utf8(failed.clone()).unwrap();
    assert_eq!(
        text.matches("<meta type=\"x-weaver-incomplete\">true</meta>")
            .count(),
        1,
        "{text}"
    );
    let nzb = parse_nzb(&failed).unwrap();
    let state = harness.server.lock();
    let stored: HashSet<String> = state
        .articles()
        .into_iter()
        .filter(|(_, _, _, _, stored)| *stored)
        .map(|(_, _, id, _, _)| id)
        .collect();
    let listed: Vec<(String, u32, String, u32)> = nzb
        .files
        .iter()
        .flat_map(|file| {
            let name = file.filename().unwrap().to_owned();
            file.segments.iter().map(move |segment| {
                (
                    name.clone(),
                    segment.number,
                    segment.message_id().to_owned(),
                    segment.bytes,
                )
            })
        })
        .collect();
    let numbers: Vec<(&str, u32)> = listed
        .iter()
        .map(|(name, number, _, _)| (name.as_str(), *number))
        .collect();
    assert_eq!(
        numbers,
        [
            ("file0.bin", 1),
            ("file0.bin", 2),
            ("file0.bin", 3),
            ("file1.bin", 1),
            ("file1.bin", 2),
        ]
    );
    for (_, _, id, bytes) in &listed {
        assert!(stored.contains(id), "{id} is held by the server");
        assert!(state.stats(id).is_empty(), "{id} was never checked");
        assert!(*bytes > 0, "{id} carries the size it was sent at");
    }
    assert_eq!(listed.len(), stored.len());
    // None was checked, yet the run counts as posted what its NZB lists.
    assert_eq!(harness.progress.parts_delivered.load(Ordering::SeqCst), 0);
    assert_eq!(run.failed_articles, 5);
}

// A job whose every article was accepted but which failed after its NZB was
// made hands back that NZB marked incomplete: the same files and ids, and the
// mark once, first in the head.
#[test]
fn a_complete_nzb_marked_incomplete_keeps_every_id_and_carries_the_mark_once() {
    let root = dir("tree");
    let staging = dir("staging");
    std::fs::write(root.0.join("whole.bin"), bytes(2 * 65_536, 60)).unwrap();
    let mut job_settings = settings(Obfuscation::None);
    job_settings.recovery = Recovery::None;
    let plan = plan_job(
        "whole",
        &root.0,
        std::slice::from_ref(&root.0),
        job_settings,
    )
    .unwrap();
    let harness = Harness::new(Script::default(), 1);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    let marked = crate::driver::mark_incomplete(&posted.nzb).expect("a marked NZB");
    let again = crate::driver::mark_incomplete(&marked).expect("marked again");
    assert_eq!(marked, again, "the mark is written once");
    let before = parse_nzb(&posted.nzb).unwrap();
    let after = parse_nzb(&marked).unwrap();
    assert!(!weaver_nzb::is_incomplete(&before.meta));
    assert_eq!(
        after.meta.tags.first(),
        Some(&("x-weaver-incomplete".to_owned(), "true".to_owned()))
    );
    assert_eq!(after.meta.tags[1..], before.meta.tags[..]);
    assert_eq!(after.files, before.files);
}

// A run's totals are what it posted: the bytes of every file it sent, its
// PAR2 set as written included, and the articles of them all.
#[test]
fn a_runs_totals_are_the_bytes_and_articles_it_posted() {
    let root = dir("tree");
    let staging = dir("staging");
    let out = dir("out");
    make_set(&root.0);
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    assert!(plan.par2.is_some());
    let harness = Harness::new(Script::default(), 2);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    let state = harness.server.lock();
    let rebuilt = rebuild(&posted.nzb, &state, &out.0, false);
    let bytes: u64 = rebuilt
        .iter()
        .map(|name| std::fs::metadata(out.0.join(name)).unwrap().len())
        .sum();
    let articles: u64 = posted
        .files
        .iter()
        .map(|file| file.message_ids.len() as u64)
        .sum();
    assert_eq!(harness.progress.job_bytes.load(Ordering::SeqCst), bytes);
    assert_eq!(
        harness.progress.job_articles.load(Ordering::SeqCst),
        articles
    );
}

// A part found changed when it is read again to be sent again fails the job
// as an input that changed.
#[test]
fn a_part_changed_since_it_was_sent_fails_the_job_as_input_changed() {
    match post_error(PostJobError::PartChanged {
        name: "set/a.bin".to_owned(),
        part: 3,
    }) {
        JobError::InputChanged { name } => assert_eq!(name, "set/a.bin"),
        other => panic!("{other:?}"),
    }
}

// A job refused at its first article has nothing accepted, and hands back no
// NZB.
#[test]
fn a_job_failing_before_any_article_is_accepted_hands_back_no_nzb() {
    let root = dir("tree");
    let staging = dir("staging");
    std::fs::write(root.0.join("only.bin"), bytes(65_536, 50)).unwrap();
    let mut job_settings = settings(Obfuscation::None);
    job_settings.recovery = Recovery::None;
    job_settings.lane_count = 1;
    let plan = plan_job(
        "refused",
        &root.0,
        std::slice::from_ref(&root.0),
        job_settings,
    )
    .unwrap();
    let harness = Harness::new(
        Script {
            reject: HashMap::from([(key("only.bin", 1), u32::MAX)]),
            ..Script::default()
        },
        1,
    );
    let run = run(&harness, &plan, &options(&staging.0));
    assert!(run.outcome.is_err());
    assert!(run.failed_nzb.is_none());
    assert_eq!(
        harness
            .server
            .lock()
            .articles()
            .iter()
            .filter(|a| a.4)
            .count(),
        0
    );
}

// Scenario 14.4: the only server, greeting with 201 and answering 440,
// refusing again after the quiet time stops the job as one no server will
// post, after two offers per lane at most; a job that does not keep its
// staging deletes the staged PAR2 set.
#[test]
fn a_server_refusing_posts_twice_fails_the_job() {
    let root = dir("tree");
    let staging = dir("staging");
    make_set(&root.0);
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    let harness = Harness::new(
        Script {
            greet_no_posting: true,
            refuse_offers: true,
            ..Script::default()
        },
        3,
    );
    // Refused on every lane and on the redial made once none is left, it
    // waits out the quiet time, and is refused again.
    let quiet = weaver_nntp::plan_timing::timing().login_refusal_cooldown;
    let run = std::thread::scope(|scope| {
        let running = scope.spawn(|| run(&harness, &plan, &options(&staging.0)));
        harness.clock.wait_for_waiter(quiet);
        harness.clock.advance_to(quiet);
        running.join().unwrap()
    });
    match run.outcome {
        Err(JobError::Post(PostJobError::ServersRefused { refusal, .. })) => {
            assert_eq!(refusal, crate::ServerRefusal::NotPermitted);
        }
        other => panic!("expected a refusal, got {other:?}"),
    }
    let state = harness.server.lock();
    assert!(state.offers() <= 3 * plan.settings.lane_count);
    assert_eq!(state.articles, 0);
    assert!(staged_names(&staging.0).is_empty());
}

// Scenario 14.7: an input that changes size between plan and post fails the
// job naming it, before anything is staged or posted.
#[test]
fn an_input_that_changes_size_fails_the_job_naming_it() {
    let root = dir("tree");
    let staging = dir("staging");
    make_set(&root.0);
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    std::fs::write(root.0.join("set/with spaces.bin"), bytes(70_001, 12)).unwrap();
    let harness = Harness::new(Script::default(), 2);
    let run = run(&harness, &plan, &options(&staging.0));
    assert!(
        matches!(&run.outcome, Err(JobError::InputChanged { name }) if name == "with spaces.bin"),
        "{:?}",
        run.outcome
    );
    assert_eq!(harness.server.lock().offers(), 0);
    assert!(staged_names(&staging.0).is_empty());
}

// A job of two files posted on one lane with a buffer of one article: the
// reply to its first article is held, so the second file is not opened
// yet, while `change` acts on it. Then the gate opens and the job runs on.
fn run_changing_the_second_file_mid_job(change: impl FnOnce(&Path)) -> JobRun {
    let root = dir("tree");
    let staging = dir("staging");
    std::fs::write(root.0.join("file0.bin"), bytes(2 * 65_536, 80)).unwrap();
    std::fs::write(root.0.join("file1.bin"), bytes(65_536, 81)).unwrap();
    let mut job_settings = settings(Obfuscation::None);
    job_settings.recovery = Recovery::None;
    job_settings.lane_count = 1;
    job_settings.check = false;
    let plan = plan_job(
        "changing",
        &root.0,
        std::slice::from_ref(&root.0),
        job_settings,
    )
    .unwrap();
    let mut harness = Harness::new(
        Script {
            gate_reply: Some(1),
            ..Script::default()
        },
        1,
    );
    harness.buffer = PostingBuffer::new(
        crate::driver::article_reservation_bytes(
            plan.settings.article_bytes,
            plan.settings.line_length,
            64,
        )
        .unwrap(),
    );
    std::thread::scope(|scope| {
        let running = scope.spawn(|| run(&harness, &plan, &options(&staging.0)));
        drop(
            harness
                .server
                .wait_until(|state| state.events.contains(&Event::Held)),
        );
        change(&root.0.join("file1.bin"));
        harness.server.open_gate();
        running.join().unwrap()
    })
}

// An input that changes size after the job checked it, found as its file is
// opened to be read, fails the job as a changed input naming it.
#[test]
fn an_input_that_changes_size_before_it_is_opened_fails_as_changed() {
    let run = run_changing_the_second_file_mid_job(|path| {
        std::fs::write(path, bytes(65_537, 81)).unwrap();
    });
    assert!(
        matches!(&run.outcome, Err(JobError::InputChanged { name }) if name == "file1.bin"),
        "{:?}",
        run.outcome
    );
}

// An input that cannot be opened for another reason keeps its own error.
#[test]
fn an_input_gone_before_it_is_opened_fails_as_unopened() {
    let run = run_changing_the_second_file_mid_job(|path| {
        std::fs::remove_file(path).unwrap();
    });
    assert!(
        matches!(
            &run.outcome,
            Err(JobError::Post(PostJobError::Open { name, source }))
                if name == "file1.bin" && source.kind() == std::io::ErrorKind::NotFound
        ),
        "{:?}",
        run.outcome
    );
}

// An input swapped for a link to a file of the same size and modified time
// fails the job naming it, before anything is posted.
#[cfg(unix)]
#[test]
fn an_input_swapped_for_a_link_fails_the_job_naming_it() {
    let root = dir("tree");
    let other = dir("other");
    let staging = dir("staging");
    make_set(&root.0);
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    let input = root.0.join("set/with spaces.bin");
    let copy = other.0.join("copy.bin");
    std::fs::copy(&input, &copy).unwrap();
    let modified = std::fs::metadata(&input).unwrap().modified().unwrap();
    std::fs::File::options()
        .write(true)
        .open(&copy)
        .unwrap()
        .set_modified(modified)
        .unwrap();
    std::fs::remove_file(&input).unwrap();
    std::os::unix::fs::symlink(&copy, &input).unwrap();
    let harness = Harness::new(Script::default(), 2);
    let run = run(&harness, &plan, &options(&staging.0));
    assert!(
        matches!(&run.outcome, Err(JobError::InputChanged { name }) if name == "with spaces.bin"),
        "{:?}",
        run.outcome
    );
    assert_eq!(harness.server.lock().offers(), 0);
}

// An empty file that has bytes by the time the job runs fails it, naming the
// file, before anything is staged or posted.
#[test]
fn an_empty_file_that_grew_fails_the_job_naming_it() {
    let root = dir("tree");
    let staging = dir("staging");
    make_set(&root.0);
    std::fs::write(root.0.join("set/grows.bin"), b"").unwrap();
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    assert!(plan.empty_files.iter().any(|name| name == "grows.bin"));
    std::fs::write(root.0.join("set/grows.bin"), b"late").unwrap();
    let harness = Harness::new(Script::default(), 2);
    let run = run(&harness, &plan, &options(&staging.0));
    assert!(
        matches!(&run.outcome, Err(JobError::InputChanged { name }) if name == "grows.bin"),
        "{:?}",
        run.outcome
    );
    assert_eq!(harness.server.lock().offers(), 0);
    assert!(staged_names(&staging.0).is_empty());
}

// A cancelled job deletes what it staged and leaves the rest.
#[test]
fn a_cancelled_job_deletes_its_staged_files_only() {
    let root = dir("tree");
    let staging = dir("staging");
    make_set(&root.0);
    std::fs::write(staging.0.join("set.par2.keep"), b"not the job's").unwrap();
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    let harness = Harness::new(
        Script {
            gate_reply: Some(2),
            ..Script::default()
        },
        2,
    );
    std::thread::scope(|scope| {
        let running = scope.spawn(|| run(&harness, &plan, &options(&staging.0)));
        // The PAR2 set is made while the payload posts: once one of its
        // articles is posted on the other connection, it is all in staging.
        drop(harness.server.wait_until(|state| {
            state.events.contains(&crate::driver::tests::Event::Held)
                && state
                    .articles()
                    .iter()
                    .any(|(_, _, _, key, _)| key.0.ends_with(".par2"))
        }));
        assert!(staged_names(&staging.0).contains("set.par2"));
        harness.cancel.cancel();
        harness.server.open_gate();
        let run = running.join().unwrap();
        assert!(
            matches!(run.outcome, Err(JobError::Cancelled)),
            "{:?}",
            run.outcome
        );
    });
    assert_eq!(
        staged_names(&staging.0),
        HashSet::from(["set.par2.keep".to_owned()])
    );
}

// The forward-processing buffers PAR2 creation plans fit the budget the run
// gives it.
#[test]
fn par2_creation_plans_its_buffers_within_the_budget() {
    let root = dir("tree");
    let staging = dir("staging");
    std::fs::write(root.0.join("big.bin"), bytes(40 * 65_536, 5)).unwrap();
    let plan = plan_job(
        "big",
        &root.0,
        std::slice::from_ref(&root.0),
        settings(Obfuscation::None),
    )
    .unwrap();
    let shape = plan.par2.clone().unwrap();
    let limit = 1024 * 1024;
    let mut creation = par2_rs::Par2CreatorOptions::with_output(
        staging.0.join("big.par2"),
        Some(root.0.clone()),
        vec![root.0.join("big.bin")],
    );
    creation.block_sizing = par2_rs::BlockSizing::Bytes(shape.slice_bytes);
    creation.recovery_amount = par2_rs::RecoveryAmount::Count(shape.recovery_blocks);
    creation.memory_limit = Some(limit);
    let planned = par2_rs::Par2Creator::new(creation).plan().unwrap();
    assert_eq!(planned.memory.processing_buffer_limit_bytes, limit);
    assert!(planned.memory.processing_peak_bytes <= limit);

    let staged = crate::recovery::create_par2(
        &plan.files,
        &crate::recovery::Par2Request {
            source: &source_of(&plan),
            staging: &LocalFiles::new(&staging.0),
            stem: "big",
            shape: &shape,
            memory_limit: limit,
            progress: None,
        },
        &PostCancel::new(),
        &mut |_| {},
    )
    .unwrap();
    assert_eq!(staged[0].name, "big.par2");
    assert_eq!(staged.len(), 1 + shape.volumes.len());
}

// A cancel while the set is hashed leaves every file it wrote listed, so
// deleting what was made leaves staging empty.
#[test]
fn a_cancel_while_hashing_leaves_no_file_unlisted() {
    let root = dir("tree");
    let staging_dir = dir("staging");
    std::fs::write(root.0.join("big.bin"), bytes(40 * 65_536, 5)).unwrap();
    let plan = plan_job(
        "big",
        &root.0,
        std::slice::from_ref(&root.0),
        settings(Obfuscation::None),
    )
    .unwrap();
    let shape = plan.par2.clone().unwrap();
    let cancel = PostCancel::new();
    let staging_files = LocalFiles::new(&staging_dir.0);
    let mut staging = crate::staging::Staging::open(&staging_files).unwrap();
    let made = crate::recovery::create_par2(
        &plan.files,
        &crate::recovery::Par2Request {
            source: &source_of(&plan),
            staging: &LocalFiles::new(&staging_dir.0),
            stem: "big",
            shape: &shape,
            memory_limit: 1024 * 1024,
            progress: None,
        },
        &cancel,
        &mut |path| {
            // The set is written: cancel before the first file is hashed.
            cancel.cancel();
            staging.made(path.to_path_buf());
        },
    );
    assert!(matches!(
        made,
        Err(crate::recovery::RecoveryError::Cancelled)
    ));
    assert!(std::fs::read_dir(&staging_dir.0).unwrap().next().is_some());
    staging.delete_made().unwrap();
    assert_eq!(std::fs::read_dir(&staging_dir.0).unwrap().count(), 0);
}
