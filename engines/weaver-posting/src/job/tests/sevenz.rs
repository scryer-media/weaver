// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// 7z mode: the inputs post as one archive and a PAR2 set over it, the
// archive rebuilt from the articles opens to the inputs, and a stopped job
// resumes to the same NZB.

use std::collections::BTreeMap;
use std::sync::Condvar;

use sevenz_turbo::{ArchiveReader, Password};

use super::resume::{Saved, Settle, resumable, stopped_at_reply};
use super::*;
use crate::archive::{ArchiveCheckpoint, SevenZSettings};
use crate::buffer::PostingBuffer;
use crate::driver::read_log::reads_of;
use crate::driver::tests::Server;
use crate::sevenz::tests::{on_chunk, set_no_room, teed_of};

pub(super) fn sevenz_settings(compress: bool) -> JobSettings {
    let mut settings = settings(Obfuscation::None);
    settings.packaging = Packaging::SevenZ(SevenZSettings {
        compress,
        encrypt: false,
    });
    settings
}

pub(super) fn plan_set(root: &Path, settings: JobSettings) -> JobPlan {
    plan_job("set", root, &[PathBuf::from("set")], settings).unwrap()
}

// The 14.2 set, with a JPEG past one stored chunk, which a sniff stores,
// and a text file, which it compresses.
pub(super) fn mixed_set(root: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files = make_set(root);
    let mut photo = vec![0xff, 0xd8, 0xff, 0xe0];
    photo.extend(bytes(3 * 1024 * 1024 + 77, 15));
    let notes: Vec<u8> = (0..6_000)
        .flat_map(|line| format!("line {line} of the notes\n").into_bytes())
        .collect();
    for (name, data) in [("photo.jpg", photo), ("notes.txt", notes)] {
        std::fs::write(root.join("set").join(name), &data).unwrap();
        files.push((name.to_owned(), data));
    }
    files.sort();
    files
}

// Each entry of the archive at `path`: a file's bytes, or `None` for a
// folder.
pub(super) fn entries(path: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    entries_under(path, Password::empty())
}

// Each entry of the archive at `path`, opened with `password`.
pub(super) fn entries_under(path: &Path, password: Password) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut reader = ArchiveReader::open(path, password).expect("the archive opens");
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

// What the set's archive holds: every file, the empty file and the empty
// folder.
pub(super) fn expected_entries(files: &[(String, Vec<u8>)]) -> BTreeMap<String, Option<Vec<u8>>> {
    let mut expected: BTreeMap<String, Option<Vec<u8>>> = files
        .iter()
        .map(|(name, data)| (name.clone(), Some(data.clone())))
        .collect();
    expected.insert("empty.bin".into(), Some(Vec::new()));
    expected.insert("nothing".into(), None);
    expected
}

// `7zz t` on the archive, when 7-Zip is on the PATH.
fn seven_zip_tests(path: &Path) {
    seven_zip_tests_under(path, None);
}

// `7zz t` on the archive with `password`, when 7-Zip is on the PATH.
pub(super) fn seven_zip_tests_under(path: &Path, password: Option<&str>) {
    let mut command = std::process::Command::new("7zz");
    command.arg("t");
    if let Some(password) = password {
        command.arg(format!("-p{password}"));
    }
    match command.arg(path).output() {
        Ok(output) => assert!(
            output.status.success(),
            "7zz t: {}",
            String::from_utf8_lossy(&output.stdout)
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => panic!("7zz: {error}"),
    }
}

pub(super) fn index_of(plan: &JobPlan, name: &str) -> usize {
    plan.files
        .iter()
        .position(|file| file.name == name)
        .unwrap()
}

// The plan names the archive, packs the empty entries and sizes the PAR2
// set over the archive's estimate. Without Compress every member is stored;
// with it the sniff stores the JPEG and compresses the text, and the LZMA2
// folders start past the stored ones.
#[test]
fn a_sevenz_plan_names_its_archive_and_decides_each_member() {
    let root = dir("tree");
    mixed_set(&root.0);
    let direct = plan_set(&root.0, settings(Obfuscation::None));
    assert!(direct.archive.is_none());
    assert!(!direct.packs_empty_entries());

    let stored = plan_set(&root.0, sevenz_settings(false));
    let archive = stored.archive.clone().unwrap();
    assert_eq!(archive.name, "set.7z");
    assert!(stored.packs_empty_entries());
    assert!(archive.stored.iter().all(|stored| *stored));
    let payload: u64 = stored.files.iter().map(|file| file.size).sum();
    assert_eq!(archive.coded_at, 32 + payload);
    assert!(archive.estimate_bytes > payload);
    assert_eq!(
        stored.par2,
        Some(
            par2_shape(
                &[archive.estimate_bytes],
                MIN_ARTICLE_BYTES,
                DEFAULT_RECOVERY_PERCENT
            )
            .unwrap()
        )
    );
    assert_eq!(stored.lzma2_memory_bytes(), None);

    let compressed = plan_set(&root.0, sevenz_settings(true));
    let archive = compressed.archive.clone().unwrap();
    let photo = index_of(&compressed, "photo.jpg");
    assert!(archive.stored[photo]);
    assert!(!archive.stored[index_of(&compressed, "notes.txt")]);
    assert_eq!(archive.coded_at, 32 + compressed.files[photo].size);
    assert_eq!(archive.iv_seed, stored.archive.unwrap().iv_seed);
    assert!(compressed.lzma2_memory_bytes().is_some());
}

// With Compress off and on: the NZB names only the archive and its PAR2
// set, the archive rebuilt from the articles is the size the run predicted,
// in as many parts, with the whole-file hashes the run reported, and opens
// to every file and empty entry, the PAR2 set
// verifies it, and staging keeps nothing of the job. With Compress on the
// JPEG is stored: its bytes are the archive's from byte 32.
#[test]
fn each_setting_posts_one_archive_that_opens_to_the_inputs() {
    let root = dir("tree");
    let files = mixed_set(&root.0);
    for compress in [false, true] {
        let staging = dir("staging");
        let out = dir("out");
        std::fs::write(staging.0.join("foreign.txt"), b"not the job's").unwrap();
        let plan = plan_set(&root.0, sevenz_settings(compress));
        let harness = Harness::new(Script::default(), 3);
        let posted = run(&harness, &plan, &options(&staging.0))
            .outcome
            .expect("the job is posted");
        let names: Vec<&str> = posted.files.iter().map(|file| file.name.as_str()).collect();
        assert_eq!(names[..2], ["set.7z", "set.par2"], "{compress}");
        assert!(names[2..].iter().all(|name| name.ends_with(".par2")));
        // No input's name is in the NZB.
        let nzb = String::from_utf8_lossy(&posted.nzb).into_owned();
        assert!(!nzb.contains("multi.bin"), "{nzb}");

        let state = harness.server.lock();
        rebuild(&posted.nzb, &state, &out.0, false);
        drop(state);
        let path = out.0.join("set.7z");
        let archive = posted
            .files
            .iter()
            .find(|file| file.name == "set.7z")
            .unwrap();
        let written = std::fs::read(&path).unwrap();
        let size = written.len() as u64;
        // The whole-file hashes, in file order.
        assert_eq!(archive.blake3, *blake3::hash(&written).as_bytes());
        let mut crc = weaver_yenc::crc::Crc32::new();
        crc.update(&written);
        assert_eq!(archive.crc32, crc.finalize(), "{compress}");
        assert_eq!(
            archive.message_ids.len() as u64,
            size.div_ceil(MIN_ARTICLE_BYTES),
            "{compress}"
        );
        assert!(size <= plan.archive.as_ref().unwrap().estimate_bytes);
        assert_eq!(entries(&path), expected_entries(&files), "{compress}");
        seven_zip_tests(&path);
        if compress {
            let photo = &files
                .iter()
                .find(|(name, _)| name == "photo.jpg")
                .unwrap()
                .1;
            assert_eq!(&written[32..32 + photo.len()], &photo[..]);
        }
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

// The estimate holds for bytes LZMA2 cannot shrink, over many small files.
#[test]
fn the_estimate_holds_for_incompressible_files() {
    let root = dir("noise");
    for index in 0..40 {
        let name = format!("set/file {index:02} with a longer name ✓.bin");
        let path = root.0.join(&name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let len = if index == 39 {
            300_000
        } else {
            17 + index * 31
        };
        std::fs::write(&path, bytes(len, 1_000 + index as u32)).unwrap();
    }
    for compress in [false, true] {
        let staging = dir("staging");
        let out = dir("out");
        let plan = plan_set(&root.0, sevenz_settings(compress));
        let harness = Harness::new(Script::default(), 3);
        let posted = run(&harness, &plan, &options(&staging.0))
            .outcome
            .expect("the job is posted");
        rebuild(&posted.nzb, &harness.server.lock(), &out.0, false);
        let size = std::fs::metadata(out.0.join("set.7z")).unwrap().len();
        let estimate = plan.archive.unwrap().estimate_bytes;
        assert!(size <= estimate, "{compress}: {size} of {estimate}");
    }
}

// An archive part whose article is lost is restored by the PAR2 set posted
// over the archive.
#[test]
fn a_lost_archive_part_is_repaired_from_the_par2_over_it() {
    let root = dir("tree");
    let staging = dir("staging");
    let out = dir("out");
    let files = mixed_set(&root.0);
    let plan = plan_set(&root.0, sevenz_settings(true));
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

// The archive's first and last articles are the last two of it posted.
#[test]
fn the_first_and_last_archive_articles_go_last() {
    let root = dir("tree");
    let staging = dir("staging");
    mixed_set(&root.0);
    let plan = plan_set(&root.0, sevenz_settings(true));
    let harness = Harness::new(Script::default(), 1);
    let posted = run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    let count = posted
        .files
        .iter()
        .find(|file| file.name == "set.7z")
        .unwrap()
        .message_ids
        .len() as u32;
    assert!(count > 2);
    let parts: Vec<u32> = harness
        .server
        .lock()
        .articles()
        .into_iter()
        .filter(|(_, _, _, key, _)| key.0 == "set.7z")
        .map(|(_, _, _, key, _)| key.1)
        .collect();
    assert_eq!(parts.len() as u32, count, "each part once");
    // The server keys articles by their yEnc part number, from 1.
    let mut last_two = parts[parts.len() - 2..].to_vec();
    last_two.sort_unstable();
    assert_eq!(last_two, [1, count]);
}

// Stored parts are shipped as they are written when the buffer has room;
// with none, every part is posted from staging, to the same NZB.
#[test]
fn stored_parts_ship_as_written_or_from_staging_to_the_same_nzb() {
    let root = dir("tree");
    mixed_set(&root.0);
    let plan = plan_set(&root.0, sevenz_settings(false));
    let mut nzbs = Vec::new();
    for room in [true, false] {
        let staging = dir("staging");
        let archive = staging.0.join("set.7z");
        if !room {
            set_no_room(archive.clone());
        }
        let harness = Harness::new(Script::default(), 2);
        let posted = run(&harness, &plan, &options(&staging.0))
            .outcome
            .expect("the job is posted");
        let teed = teed_of(&archive);
        assert_eq!(teed.len(), 1, "written once");
        if room {
            assert!(teed[0] > 0, "parts went out as written");
        } else {
            assert_eq!(teed[0], 0);
        }
        nzbs.push(posted.nzb);
    }
    assert_eq!(
        String::from_utf8_lossy(&nzbs[0]),
        String::from_utf8_lossy(&nzbs[1])
    );
}

// Each input is opened once, from its start, whether it is stored or
// compressed.
#[test]
fn each_input_is_opened_once() {
    let root = dir("tree");
    let staging = dir("staging");
    mixed_set(&root.0);
    let plan = plan_set(&root.0, sevenz_settings(true));
    let harness = Harness::new(Script::default(), 2);
    run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    for file in &plan.files {
        assert_eq!(reads_of(&plan.base.join(&file.path)), [0], "{}", file.name);
    }
}

// A compressed member far larger than the posting buffer posts through it:
// it is coded into staging, never held.
#[test]
fn a_large_compressed_member_is_not_held() {
    let root = dir("tree");
    let staging = dir("staging");
    std::fs::create_dir_all(root.0.join("set")).unwrap();
    let member = bytes(1536 * 1024, 31);
    std::fs::write(root.0.join("set/large.bin"), &member).unwrap();
    let mut job_settings = sevenz_settings(true);
    job_settings.recovery = Recovery::None;
    let plan = plan_set(&root.0, job_settings);
    assert!(!plan.archive.as_ref().unwrap().stored[0]);
    let mut harness = Harness::new(Script::default(), 2);
    let budget = 384 * 1024;
    harness.buffer = PostingBuffer::new(budget);
    run(&harness, &plan, &options(&staging.0))
        .outcome
        .expect("the job is posted");
    assert!(harness.buffer.high_water() <= budget);
    assert!(harness.buffer.high_water() < member.len() as u64 / 3);
}

// The NZB an uninterrupted run of `plan` writes.
pub(super) fn reference_nzb(plan: &JobPlan) -> Vec<u8> {
    let staging = dir("staging");
    let harness = Harness::new(Script::default(), 3);
    let mut options = options(&staging.0);
    options.archive_password = test_password(plan);
    run(&harness, plan, &options)
        .outcome
        .expect("the uninterrupted job is posted")
        .nzb
}

// Resume `plan` from `state` on `server` and check the NZB is `expected`
// and no Message-ID went out twice. Returns how often the archive finished
// an input.
pub(super) fn resume_and_compare(
    server: &Server,
    plan: &JobPlan,
    state: Option<PostCheckpoint>,
    staging: &Path,
    expected: &[u8],
) -> usize {
    let second = Harness::on(Server::clone(server), 3);
    let saved = Arc::new(Saved::default());
    let mut options = resumable(staging, &saved);
    options.resume_from = state;
    options.archive_password = test_password(plan);
    let reads = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&reads);
    options.archive_progress = Some(Arc::new(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    let posted = run(&second, plan, &options)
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
    for (compress, keep_staging) in [(false, true), (false, false), (true, false)] {
        let root = dir("tree");
        make_set(&root.0);
        let mut job_settings = sevenz_settings(compress);
        job_settings.keep_staging = keep_staging;
        let plan = plan_set(&root.0, job_settings);
        let expected = reference_nzb(&plan);

        let staging = dir("staging");
        let (server, state) = stopped_at_reply(&plan, &staging.0, 4, Settle::Now, |state| {
            state.staging.iter().any(|file| file.name == "set.7z")
        });
        assert!(state.staging.iter().any(|file| file.name == "set.7z"));
        assert!(state.files[0].delivered.count() < state.files[0].delivered.parts());
        let kept = staged_names(&staging.0);
        if keep_staging {
            assert!(kept.contains("set.7z"), "{kept:?}");
        } else {
            assert!(kept.is_empty(), "{kept:?}");
        }
        let reads = resume_and_compare(&server, &plan, Some(state), &staging.0, &expected);
        if keep_staging {
            assert_eq!(reads, 0, "the kept archive is posted as it is");
        } else {
            assert!(reads > 0, "the archive is written again");
        }
        assert!(staged_names(&staging.0).is_empty());
    }
}

// A cancel while the archive is written, staging not kept, leaves nothing
// in staging and no archive listed in the state. A run killed there leaves
// a partial archive the state never listed; the resumed run writes it again
// over that and posts the NZB an uninterrupted run writes.
#[test]
fn a_stop_while_archiving_leaves_only_listed_files_and_resume_rebuilds() {
    let root = dir("tree");
    make_set(&root.0);
    let plan = plan_set(&root.0, sevenz_settings(true));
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
    let state = saved.last(&plan);
    assert!(state.as_ref().is_none_or(|state| state.staging.is_empty()));
    assert_eq!(harness.server.lock().offers(), 0);

    // What a killed run leaves: part of an archive, listed nowhere.
    std::fs::write(staging.0.join("set.7z"), b"7z\xbc\xaf\x27\x1c partial").unwrap();
    let reads = resume_and_compare(&harness.server, &plan, state, &staging.0, &expected);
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
    let plan = plan_set(&root.0, sevenz_settings(false));
    let staging = dir("staging");
    let (server, mut state) = stopped_at_reply(&plan, &staging.0, 4, Settle::Now, |state| {
        state.staging.iter().any(|file| file.name == "set.7z")
    });
    state
        .staging
        .iter_mut()
        .find(|file| file.name == "set.7z")
        .expect("an archive")
        .blake3[0] ^= 0xff;
    let offers = server.lock().offers();

    let second = Harness::on(Server::clone(&server), 2);
    let saved = Arc::new(Saved::default());
    let mut options = resumable(&staging.0, &saved);
    options.resume_from = Some(state);
    match run(&second, &plan, &options).outcome {
        Err(JobError::ArchiveChanged { name }) => assert_eq!(name, "set.7z"),
        other => panic!("{other:?}"),
    }
    assert_eq!(server.lock().offers(), offers, "nothing more was posted");
    assert!(staged_names(&staging.0).is_empty());
}

// The checkpoints a stopped run's sink was given, until the archive's
// progress met the stop's condition; none after.
struct Stop {
    // Encoded checkpoints, and whether the run was stopped.
    state: Mutex<(Vec<Vec<u8>>, bool)>,
    changed: Condvar,
    cancel: Arc<PostCancel>,
}

impl Stop {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((Vec::new(), false)),
            changed: Condvar::new(),
            cancel: Arc::new(PostCancel::new()),
        })
    }

    fn sink(self: &Arc<Self>) -> ResumeSink {
        let stop = Arc::clone(self);
        Arc::new(move |checkpoint: &PostCheckpoint| {
            let bytes = checkpoint.encode().expect("the checkpoint encodes");
            let mut state = stop.state.lock().unwrap();
            if !state.1 {
                state.0.push(bytes);
                stop.changed.notify_all();
            }
            Ok(())
        })
    }

    // Wait for a checkpoint whose archive meets `until`, keep it as the
    // last, and cancel the run.
    fn stop_when(&self, plan: &JobPlan, until: impl Fn(&ArchiveCheckpoint) -> bool) {
        let mut state = self.state.lock().unwrap();
        while !state.0.last().is_some_and(|bytes| {
            PostCheckpoint::decode(bytes, plan)
                .expect("the checkpoint decodes")
                .archive
                .as_ref()
                .is_some_and(&until)
        }) {
            state = self.changed.wait(state).unwrap();
        }
        state.1 = true;
        drop(state);
        self.cancel.cancel();
    }

    fn last(&self, plan: &JobPlan) -> PostCheckpoint {
        let state = self.state.lock().unwrap();
        PostCheckpoint::decode(state.0.last().expect("a checkpoint"), plan).unwrap()
    }
}

// Where a stopped run's archive worker waits for its stop.
pub(super) enum StopPoint {
    // When it has finished input `index`.
    Finished(usize),
    // After its first stored chunk.
    Chunk,
}

// Run `plan` with staging kept and a save each chance, and stop it at
// `point` once a checkpoint's archive meets `until`. Returns the server and
// the last checkpoint.
pub(super) fn stopped_in_archive(
    plan: &JobPlan,
    staging: &Path,
    point: StopPoint,
    until: impl Fn(&ArchiveCheckpoint) -> bool + Send + Sync + 'static,
) -> (Server, PostCheckpoint) {
    let stop = Stop::new();
    let harness = Harness::new(Script::default(), 1);
    let mut options = options(staging);
    options.archive_password = test_password(plan);
    options.resume_sink = Some(stop.sink());
    options.checkpoint_window = 4;
    options.checkpoint_interval = Duration::ZERO;
    let until = Arc::new(until);
    let once = Arc::new(std::sync::Once::new());
    let hook = {
        let (stop, plan, until, once) = (
            Arc::clone(&stop),
            plan.clone(),
            Arc::clone(&until),
            Arc::clone(&once),
        );
        Arc::new(move || once.call_once(|| stop.stop_when(&plan, &*until)))
    };
    match point {
        StopPoint::Finished(at) => {
            options.archive_progress = Some(Arc::new(move |index| {
                if index == at {
                    hook();
                }
            }));
        }
        StopPoint::Chunk => on_chunk(staging.join("set.7z"), hook),
    }
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let context = JobContext {
        lanes: &lanes,
        clock: &harness.clock,
        buffer: &harness.buffer,
        progress: &harness.progress,
        cancel: &stop.cancel,
    };
    let outcome = run_job(plan, &options, &context).outcome;
    assert!(matches!(outcome, Err(JobError::Cancelled)), "{outcome:?}");
    (Server::clone(&harness.server), stop.last(plan))
}

// The resumed run's NZB opens: the archive rebuilt from every article the
// server holds is the inputs.
// The password the tests write an encrypted archive under.
pub(super) const TEST_PASSWORD: &str = "correct horse battery staple";

// The run's password for `plan`: the test password when its archive is
// encrypted, named in the NZB.
pub(super) fn test_password(plan: &JobPlan) -> Option<crate::archive::ArchivePassword> {
    plan.archive
        .as_ref()
        .filter(|archive| archive.encrypted)
        .map(|_| crate::archive::ArchivePassword {
            text: TEST_PASSWORD.to_owned(),
            in_nzb: true,
        })
}

fn assert_opens(server: &Server, nzb: &[u8], files: &[(String, Vec<u8>)]) {
    let out = dir("out");
    rebuild(nzb, &server.lock(), &out.0, false);
    let path = out.0.join("set.7z");
    assert_eq!(entries(&path), expected_entries(files));
    seven_zip_tests(&path);
}

// Stopped inside a stored member, the resumed run reads that member from
// where the checkpoint stood, and posts the NZB an uninterrupted run
// writes, under the same ids, to an archive that opens.
#[test]
fn a_stop_inside_a_stored_member_resumes_at_its_offset() {
    let root = dir("tree");
    let files = mixed_set(&root.0);
    let mut job_settings = sevenz_settings(true);
    job_settings.keep_staging = true;
    let plan = plan_set(&root.0, job_settings);
    let expected = reference_nzb(&plan);
    let staging = dir("staging");
    let (server, state) = stopped_in_archive(&plan, &staging.0, StopPoint::Chunk, |archive| {
        archive.writer.as_ref().is_some_and(|writer| {
            writer
                .open
                .as_ref()
                .is_some_and(|open| open.plaintext_len > 0 && open.plaintext_len < open.entry.size)
        })
    });
    let archive = state.archive.clone().expect("the archive's progress");
    let open = archive.writer.unwrap().open.unwrap();
    assert_eq!(open.entry.name, "photo.jpg");
    let photo = &plan
        .base
        .join(&plan.files[index_of(&plan, "photo.jpg")].path);
    let before = reads_of(photo).len();
    resume_and_compare(&server, &plan, Some(state), &staging.0, &expected);
    assert_eq!(reads_of(photo)[before..], [open.plaintext_len]);
    assert_opens(&server, &expected, &files);
}

// Stopped between two stored members, the resumed run reads neither the
// finished member nor any coded one again.
#[test]
fn a_stop_between_stored_members_resumes_at_the_next() {
    let root = dir("tree");
    let files = mixed_set(&root.0);
    let mut job_settings = sevenz_settings(false);
    job_settings.keep_staging = true;
    let plan = plan_set(&root.0, job_settings);
    let expected = reference_nzb(&plan);
    let staging = dir("staging");
    let first = 0;
    let (server, state) =
        stopped_in_archive(&plan, &staging.0, StopPoint::Finished(first), |archive| {
            archive
                .writer
                .as_ref()
                .is_some_and(|writer| writer.entries.len() == 1 && writer.open.is_none())
        });
    let done = &plan.base.join(&plan.files[first].path);
    let next = &plan.base.join(&plan.files[first + 1].path);
    let (done_before, next_before) = (reads_of(done).len(), reads_of(next).len());
    resume_and_compare(&server, &plan, Some(state), &staging.0, &expected);
    assert_eq!(reads_of(done).len(), done_before, "the finished member");
    assert_eq!(reads_of(next)[next_before..], [0]);
    assert_opens(&server, &expected, &files);
}

// Stopped while a member is coded, with part of its folder on disk, the
// resumed run codes that member again from its start and keeps the member
// coded before it.
#[test]
fn a_stop_inside_a_compressed_member_codes_it_again() {
    let root = dir("tree");
    let files = mixed_set(&root.0);
    let mut job_settings = sevenz_settings(true);
    job_settings.keep_staging = true;
    let plan = plan_set(&root.0, job_settings);
    let archive = plan.archive.as_ref().unwrap();
    let coded: Vec<usize> = (0..plan.files.len())
        .filter(|&index| !archive.stored[index])
        .collect();
    assert!(coded.len() >= 2);
    let expected = reference_nzb(&plan);
    let staging = dir("staging");
    let (server, state) = stopped_in_archive(
        &plan,
        &staging.0,
        StopPoint::Finished(coded[0]),
        |archive| archive.streamed.len() == 1 && archive.writer.is_none(),
    );
    // What a run killed inside the next folder leaves past the first.
    let path = staging.0.join("set.7z");
    let mut partial = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    partial.write_all(&bytes(5_000, 3)).unwrap();
    drop(partial);
    let first = &plan.base.join(&plan.files[coded[0]].path);
    let second = &plan.base.join(&plan.files[coded[1]].path);
    let (first_before, second_before) = (reads_of(first).len(), reads_of(second).len());
    resume_and_compare(&server, &plan, Some(state), &staging.0, &expected);
    assert_eq!(
        reads_of(first).len(),
        first_before,
        "the coded member is kept"
    );
    assert_eq!(reads_of(second)[second_before..], [0]);
    assert_opens(&server, &expected, &files);
}
