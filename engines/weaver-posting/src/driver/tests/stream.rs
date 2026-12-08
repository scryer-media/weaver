// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Streamed files: parts that arrive once from a producer, held in the
// posting buffer or in scratch files until they pass.

use std::io::Cursor;

use super::*;

fn run_sourced(
    harness: &Harness,
    job: &PostJob,
    sources: Vec<PartSource>,
    plan: Option<ScratchPlan<'_>>,
    resume: PostResume<'_>,
) -> Result<PostedJob, PostJobError> {
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    post_files_sourced(
        job,
        &lanes,
        &harness.clock,
        &harness.buffer,
        &harness.progress,
        &harness.cancel,
        resume,
        sources,
        plan,
    )
}

// Every file streamed from its bytes in memory.
fn streams(files: &Files) -> Vec<PartSource> {
    files
        .data
        .iter()
        .map(|data| PartSource::Stream(Box::new(Cursor::new(data.clone()))))
        .collect()
}

fn plan<'a>(
    dir: &Path,
    roll_bytes: u64,
    booked_bytes: u64,
    made: Option<&'a (dyn Fn(&Path) + Sync)>,
) -> ScratchPlan<'a> {
    ScratchPlan {
        dir: dir.to_path_buf(),
        roll_bytes,
        booked_bytes,
        made,
    }
}

// The names in `dir` scratch files are written under.
fn scratch_names(dir: &Path) -> Vec<String> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut names: Vec<String> = entries
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("posting-scratch-"))
        .collect();
    names.sort();
    names
}

// A posting buffer with room for `lanes` lanes and the producer's chunk,
// and none for a held part.
fn tight_buffer(lanes: u64) -> PostingBuffer {
    PostingBuffer::new(
        lanes * lane_scratch_bytes(DEFAULT_LINE_LENGTH).unwrap() + READ_CHUNK_BYTES as u64,
    )
}

// A streamed file posts the same articles and NZB as the same file read
// from disk. Its path is never read, the buffer holds its parts, and no
// scratch file is made.
#[test]
fn a_streamed_file_posts_what_the_same_file_read_from_disk_posts() {
    let files = make_files(&[5 * 65_536 + 100, 40_000]);
    let job = job(&files, 2);
    let disk = Harness::new(Script::default(), 2);
    let from_disk = disk.run(&job).expect("the job is delivered");

    let streamed = Harness::new(Script::default(), 2);
    let mut streamed_job = job.clone();
    for file in &mut streamed_job.files {
        file.path = files.dir.join("not-there");
    }
    let staging = files.dir.join("staging");
    let posted = run_sourced(
        &streamed,
        &streamed_job,
        streams(&files),
        Some(plan(&staging, 4 * 65_536, 8 * 65_536, None)),
        PostResume::NONE,
    )
    .expect("the streamed job is delivered");

    assert_eq!(posted.nzb, from_disk.nzb);
    assert_eq!(posted.files, from_disk.files);
    assert_eq!(streamed.server.lock().store, disk.server.lock().store);
    assert!(scratch_names(&staging).is_empty());
    assert!(streamed.buffer.high_water() <= streamed.buffer.budget());
    assert!(
        streamed.buffer.high_water()
            > 2 * lane_scratch_bytes(DEFAULT_LINE_LENGTH).unwrap() + READ_CHUNK_BYTES as u64,
        "parts were held in the buffer"
    );
    assert_eq!(streamed.buffer.in_use(), 0);
    assert_eq!(streamed.progress.held_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(streamed.progress.scratch_bytes.load(Ordering::SeqCst), 0);
}

// With no buffer room for a held part, streamed parts go to scratch files,
// each on the job's list before it is written. A part the check misses is
// read back from scratch and posted under its next id, and every scratch
// file is deleted by the end. The buffer is never passed.
#[test]
fn a_part_held_in_scratch_is_read_back_for_its_repost() {
    let files = make_files(&[8 * 65_536]);
    let name = files.files[0].name.clone();
    let mut harness = Harness::new(
        Script {
            hide_first: HashSet::from([key(&name, 3)]),
            ..Script::default()
        },
        2,
    );
    harness.buffer = tight_buffer(2);
    let mut job = job(&files, 2);
    job.limits.check_tries = 1;
    let staging = files.dir.join("staging");
    let made: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());
    let on_made = |path: &Path| {
        assert!(!path.exists(), "listed before it is written");
        made.lock().unwrap().push(path.to_path_buf());
    };
    let posted = run_sourced(
        &harness,
        &job,
        streams(&files),
        Some(plan(&staging, 2 * 65_536, 4 * 65_536, Some(&on_made))),
        PostResume::NONE,
    )
    .expect("the job is delivered");

    let next = message_id(&job, 0, 2, 1);
    assert_eq!(nzb_ids(&posted)[0][2], next);
    let state = harness.server.lock();
    let (body, _) = &state.store[&next];
    let mut out = vec![0; weaver_yenc::max_decoded_len(body.len())];
    let decoded = weaver_yenc::decode(body, &mut out).unwrap();
    assert_eq!(
        &out[..decoded.bytes_written],
        &files.data[0][2 * 65_536..3 * 65_536]
    );
    drop(state);
    assert_eq!(posted.files[0].crc32, crc32(&files.data[0]));
    let made = made.into_inner().unwrap();
    assert!(made.len() >= 4, "{} scratch files", made.len());
    assert!(scratch_names(&staging).is_empty(), "every one is deleted");
    assert_eq!(harness.buffer.high_water(), harness.buffer.budget());
    assert_eq!(harness.buffer.in_use(), 0);
    assert_eq!(harness.progress.scratch_bytes.load(Ordering::SeqCst), 0);
}

// With its one booked scratch file holding a part that has not passed, the
// producer waits; the 240 that lets that part go lets the producer go on.
#[test]
fn a_producer_with_no_scratch_room_waits_for_a_part_to_pass() {
    let files = make_files(&[4 * 65_536]);
    let mut harness = Harness::new(
        Script {
            gate_reply: Some(2),
            ..Script::default()
        },
        1,
    );
    harness.buffer = tight_buffer(1);
    let mut job = job(&files, 1);
    job.check = false;
    let staging = files.dir.join("staging");
    let made = AtomicUsize::new(0);
    let on_made = |_: &Path| {
        made.fetch_add(1, Ordering::SeqCst);
    };
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            run_sourced(
                &harness,
                &job,
                streams(&files),
                Some(plan(&staging, 2 * 65_536, 2 * 65_536, Some(&on_made))),
                PostResume::NONE,
            )
        });
        drop(
            harness
                .server
                .wait_until(|state| state.events.contains(&Event::Held)),
        );
        // The second part's reply is held: its scratch file cannot go, and
        // no second one is booked.
        assert_eq!(made.load(Ordering::SeqCst), 1);
        assert_eq!(
            harness.progress.scratch_bytes.load(Ordering::SeqCst),
            2 * 65_536
        );
        assert_eq!(harness.server.lock().articles().len(), 2);
        harness.server.open_gate();
        let posted = running.join().unwrap().expect("the job is delivered");
        assert_eq!(posted.files[0].crc32, crc32(&files.data[0]));
    });
    assert_eq!(made.load(Ordering::SeqCst), 2);
    assert!(scratch_names(&staging).is_empty());
}

// A cancelled streamed job leaves no scratch file and nothing reserved.
#[test]
fn a_cancelled_streamed_job_leaves_no_scratch() {
    let files = make_files(&[6 * 65_536]);
    let mut harness = Harness::new(
        Script {
            gate_reply: Some(2),
            ..Script::default()
        },
        1,
    );
    harness.buffer = tight_buffer(1);
    let job = job(&files, 1);
    let staging = files.dir.join("staging");
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            run_sourced(
                &harness,
                &job,
                streams(&files),
                Some(plan(&staging, 2 * 65_536, 4 * 65_536, None)),
                PostResume::NONE,
            )
        });
        drop(
            harness
                .server
                .wait_until(|state| state.events.contains(&Event::Held)),
        );
        assert!(!scratch_names(&staging).is_empty());
        harness.cancel.cancel();
        harness.server.open_gate();
        assert!(matches!(
            running.join().unwrap(),
            Err(PostJobError::Cancelled)
        ));
    });
    assert!(scratch_names(&staging).is_empty());
    assert_eq!(harness.buffer.in_use(), 0);
    assert_eq!(harness.progress.scratch_bytes.load(Ordering::SeqCst), 0);
}

// A streamed job resumed from its checkpoint is produced again from the
// start: no article goes out twice, and its NZB is the one a run that was
// never stopped writes.
#[test]
fn a_resumed_streamed_job_posts_nothing_twice_and_writes_the_same_nzb() {
    let files = make_files(&[6 * 65_536]);
    let mut job = job(&files, 1);
    job.check = false;
    let whole = Harness::new(Script::default(), 1);
    let expected = whole.run(&job).expect("the job is delivered");

    let mut first = Harness::new(
        Script {
            gate_reply: Some(3),
            ..Script::default()
        },
        1,
    );
    first.buffer = tight_buffer(1);
    let staging = files.dir.join("staging");
    let saved: Mutex<Option<PostCheckpoint>> = Mutex::new(None);
    let sink = |checkpoint: PostCheckpoint| {
        *saved.lock().unwrap() = Some(checkpoint);
        Ok(())
    };
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            run_sourced(
                &first,
                &job,
                streams(&files),
                Some(plan(&staging, 2 * 65_536, 4 * 65_536, None)),
                PostResume {
                    sink: Some(&sink),
                    window: 2,
                    ..PostResume::NONE
                },
            )
        });
        drop(
            first
                .server
                .wait_until(|state| state.events.contains(&Event::Held)),
        );
        first.cancel.cancel();
        first.server.open_gate();
        assert!(matches!(
            running.join().unwrap(),
            Err(PostJobError::Cancelled)
        ));
    });
    assert!(scratch_names(&staging).is_empty());
    let prior = saved.into_inner().unwrap().expect("a checkpoint was saved");

    let second = Harness::on(first.server.clone(), 1);
    let posted = run_sourced(
        &second,
        &job,
        streams(&files),
        Some(plan(&staging, 2 * 65_536, 4 * 65_536, None)),
        PostResume {
            prior: Some(&prior),
            ..PostResume::NONE
        },
    )
    .expect("the resumed job is delivered");

    assert_eq!(posted.nzb, expected.nzb);
    let state = second.server.lock();
    let mut stored: Vec<String> = state
        .articles()
        .into_iter()
        .filter(|(_, _, _, _, stored)| *stored)
        .map(|(_, _, id, _, _)| id)
        .collect();
    let count = stored.len();
    stored.sort();
    stored.dedup();
    assert_eq!(stored.len(), count, "no article goes out twice");
    assert_eq!(count, 6);
    assert!(scratch_names(&staging).is_empty());
}

// A job whose files are all read again from disk reserves nothing past its
// lanes and makes no scratch file, with a scratch plan given or not.
#[test]
fn a_reread_job_holds_nothing() {
    let files = make_files(&[3 * 65_536]);
    let harness = Harness::new(Script::default(), 2);
    let job = job(&files, 2);
    let staging = files.dir.join("staging");
    run_sourced(
        &harness,
        &job,
        vec![PartSource::Reread],
        Some(plan(&staging, 2 * 65_536, 4 * 65_536, None)),
        PostResume::NONE,
    )
    .expect("the job is delivered");
    assert_eq!(
        harness.buffer.high_water(),
        2 * lane_scratch_bytes(DEFAULT_LINE_LENGTH).unwrap()
    );
    assert!(!staging.exists());
    assert_eq!(harness.progress.held_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(harness.progress.scratch_bytes.load(Ordering::SeqCst), 0);
}

// Scratch files an earlier run left are deleted at the start, by the names
// this layer writes; another file in the folder stays.
#[test]
fn scratch_an_earlier_run_left_is_deleted_at_the_start() {
    let files = make_files(&[2 * 65_536]);
    let harness = Harness::new(Script::default(), 1);
    let job = job(&files, 1);
    let staging = files.dir.join("staging");
    std::fs::create_dir_all(&staging).unwrap();
    std::fs::write(staging.join("posting-scratch-7.roll"), b"left").unwrap();
    std::fs::write(staging.join("other.bin"), b"kept").unwrap();
    run_sourced(
        &harness,
        &job,
        streams(&files),
        Some(plan(&staging, 2 * 65_536, 4 * 65_536, None)),
        PostResume::NONE,
    )
    .expect("the job is delivered");
    assert!(scratch_names(&staging).is_empty());
    assert_eq!(std::fs::read(staging.join("other.bin")).unwrap(), b"kept");
}

// A producer that gives fewer or more bytes than the file's size fails the
// job naming the file.
#[test]
fn a_stream_of_the_wrong_length_fails_the_job() {
    for len in [3 * 65_536 - 1, 3 * 65_536 + 1] {
        let files = make_files(&[3 * 65_536]);
        let harness = Harness::new(Script::default(), 1);
        let job = job(&files, 1);
        let mut bytes = files.data[0].clone();
        bytes.resize(len, 0);
        let result = run_sourced(
            &harness,
            &job,
            vec![PartSource::Stream(Box::new(Cursor::new(bytes)))],
            Some(plan(
                &files.dir.join("staging"),
                2 * 65_536,
                4 * 65_536,
                None,
            )),
            PostResume::NONE,
        );
        match result {
            Err(PostJobError::Read { name, .. }) => assert_eq!(name, files.files[0].name),
            other => panic!("the job fails on its read: {other:?}"),
        }
    }
}

// A streamed file with no scratch plan, or a plan that cannot hold an
// article, is refused before anything is sent.
#[test]
fn a_streamed_file_needs_a_scratch_plan_that_holds_an_article() {
    let files = make_files(&[2 * 65_536]);
    let harness = Harness::new(Script::default(), 1);
    let job = job(&files, 1);
    for plan in [
        None,
        Some(plan(&files.dir, 65_535, 4 * 65_536, None)),
        Some(plan(&files.dir, 65_536, 65_535, None)),
    ] {
        assert!(matches!(
            run_sourced(&harness, &job, streams(&files), plan, PostResume::NONE),
            Err(PostJobError::Sources(_))
        ));
    }
    assert_eq!(harness.server.lock().offers(), 0);
}
