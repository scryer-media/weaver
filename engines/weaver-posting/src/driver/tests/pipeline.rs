// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The pipeline: a failed article goes back through the ledger to the worker
// that owns its file, which reads it again; a posting worker never opens a
// file; one worker posts while another is still making its files; the
// encoder waits for room in the buffer; a resumed run asks only below each
// file's mark; and a large job holds no more than the buffer.

use super::*;
use crate::driver::encoder::{ArticleInput, Encoder, ShipError};
use crate::driver::ledger::{Ledger, Task};
use crate::driver::read_log::reads_of;
use crate::driver::stack::ReadyArticle;

// How often each offset of `path` was read.
fn read_counts(path: &std::path::Path) -> HashMap<u64, usize> {
    let mut counts = HashMap::new();
    for offset in reads_of(path) {
        *counts.entry(offset).or_insert(0) += 1;
    }
    counts
}

// Post a file of three parts whose second part fails once as `script`
// says. The pipeline worker reads that part a second time, after its first
// read, and the job is delivered; every other part is read once. The read
// log's guard fails the run if a posting worker opens or reads a file.
fn read_again_after(script: impl FnOnce(&str) -> Script) {
    let files = make_files(&[3 * 65_536]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(script(&name), 2);
    let job = job(&files, 1);
    let posted = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run(&job);
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    })
    .expect("the job is delivered");

    let path = &files.files[0].path;
    assert_eq!(
        read_counts(path),
        HashMap::from([(0, 1), (65_536, 2), (131_072, 1)])
    );
    let reads = reads_of(path);
    let again = reads.iter().rposition(|&at| at == 65_536).unwrap();
    let first = reads.iter().position(|&at| at == 65_536).unwrap();
    assert!(first < again);
    assert!(
        harness.server.lock().offers() >= 4,
        "the part went out again"
    );
    assert_eq!(nzb_ids(&posted)[0].len(), 3);
}

// Refused (441): retried under its id from a fresh read.
#[test]
fn a_refused_article_is_read_again_by_its_owner() {
    read_again_after(|name| Script {
        reject: HashMap::from([(key(name, 2), 1)]),
        ..Script::default()
    });
}

// Its reply lost and the article not held: sent again from a fresh read.
#[test]
fn an_article_whose_reply_was_lost_is_read_again_by_its_owner() {
    read_again_after(|name| Script {
        hang_after: Some((key(name, 2), false)),
        ..Script::default()
    });
}

// Missing at its checks: reposted under its next id from a fresh read.
#[test]
fn an_article_the_checks_miss_is_read_again_by_its_owner() {
    read_again_after(|name| Script {
        hide_first: HashSet::from([key(name, 2)]),
        ..Script::default()
    });
}

// Cut off while it was sent: sent again from a fresh read on a new lane.
#[test]
fn an_article_cut_off_while_sent_is_read_again_by_its_owner() {
    read_again_after(|name| Script {
        hang_mid: Some(key(name, 2)),
        ..Script::default()
    });
}

// A second worker, standing for a recovery worker in direct mode, waits
// for the payload's inputs, and makes its file only once every payload
// article is on the server: the payload posts while the other worker is
// still making its file.
#[test]
fn the_payload_posts_while_a_recovery_file_is_still_made() {
    let files = make_files(&[3 * 65_536, 2 * 65_536]);
    let payload = files.files[0].clone();
    let recovery = files.files[1].clone();
    let made = files.data[1].clone();
    std::fs::remove_file(&recovery.path).unwrap();
    let harness = Harness::new(Script::default(), 2);
    let job = job(&files, 2);
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let run = Run {
        job: &job,
        lanes: &lanes,
        clock: &harness.clock,
        buffer: &harness.buffer,
        progress: &harness.progress,
        cancel: &harness.cancel,
        resume: PostResume::NONE,
    };
    let payload_stored = |state: &ServerState| {
        state
            .articles()
            .iter()
            .filter(|(_, _, _, (at, _), stored)| *stored && *at == payload.name)
            .count()
    };
    let payload_worker: PipelineWorker<'_, '_, ManualClock, PostJobError> = Box::new(|feed| {
        feed.raise(Gate::PayloadInputs);
        feed.written(u64::MAX);
        if feed.open(0, &ANYWHERE, &payload.path, payload.size)? {
            feed.post();
        }
        Ok(())
    });
    let recovery_worker: PipelineWorker<'_, '_, ManualClock, PostJobError> = Box::new(|feed| {
        if !feed.wait(Gate::PayloadInputs) {
            return Ok(());
        }
        drop(
            harness
                .server
                .wait_until(|state| payload_stored(state) == 3),
        );
        std::fs::write(&recovery.path, &made).unwrap();
        feed.written(u64::MAX);
        if feed.open(1, &ANYWHERE, &recovery.path, recovery.size)? {
            feed.post();
        }
        Ok(())
    });
    let posted = run
        .post(&[0, 1], vec![payload_worker, recovery_worker])
        .expect("the job is delivered");

    let state = harness.server.lock();
    let articles = state.articles();
    let last_payload = articles
        .iter()
        .rposition(|(_, _, _, (at, _), _)| *at == payload.name)
        .unwrap();
    let first_recovery = articles
        .iter()
        .position(|(_, _, _, (at, _), _)| *at == recovery.name)
        .unwrap();
    assert!(last_payload < first_recovery);
    assert_eq!(payload_stored(&state), 3);
    let ids = nzb_ids(&posted);
    assert_eq!((ids[0].len(), ids[1].len()), (3, 2));
}

// A cancel wins over whatever fails after it: a pipeline worker that ends
// with an error once the cancel stopped its wait does not turn the
// cancelled run into a failed one.
#[test]
fn a_worker_failing_after_the_cancel_leaves_the_run_cancelled() {
    let files = make_files(&[65_536]);
    let payload = files.files[0].clone();
    let harness = Harness::new(Script::default(), 1);
    let job = job(&files, 1);
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let run = Run {
        job: &job,
        lanes: &lanes,
        clock: &harness.clock,
        buffer: &harness.buffer,
        progress: &harness.progress,
        cancel: &harness.cancel,
        resume: PostResume::NONE,
    };
    // The worker opens its file and waits for a gate nobody raises; the
    // test cancels once it waits, and the worker then fails.
    let opened = Mutex::new(false);
    let opened_changed = Condvar::new();
    let worker: PipelineWorker<'_, '_, ManualClock, &'static str> = Box::new(|feed| {
        feed.written(u64::MAX);
        feed.open(0, &ANYWHERE, &payload.path, payload.size)
            .map_err(|_| "open")?;
        *opened.lock().unwrap() = true;
        opened_changed.notify_all();
        if feed.wait(Gate::Par2Made) {
            return Ok(());
        }
        Err("failed after the cancel")
    });
    let result = std::thread::scope(|scope| {
        let running = scope.spawn(|| run.post(&[0], vec![worker]));
        let mut seen = opened.lock().unwrap();
        while !*seen {
            seen = opened_changed.wait(seen).unwrap();
        }
        drop(seen);
        harness.cancel.cancel();
        running.join().unwrap()
    });
    assert!(
        matches!(result, Err(Halt::Post(PostJobError::Cancelled))),
        "{result:?}"
    );
}

// `try_ship` says there is no room while one article holds the whole
// buffer; `ship` waits for it, and ships once the posting worker has sent
// that article and given its bytes back.
#[test]
fn try_ship_finds_no_room_and_ship_waits_for_a_sent_article() {
    // Three parts, so neither shipped part is the last, which carries the
    // whole file's CRC32.
    let files = make_files(&[3 * 65_536]);
    let job = job(&files, 1);
    let name = job.files[0].name.as_str();
    let parts = FileParts::new(job.files[0].size, job.article_bytes).unwrap();
    let raw = &files.data[0];
    let input = |part: u32| {
        let range = parts.range(part);
        ArticleInput {
            post: Post::first(0, part, 0),
            name,
            parts: &parts,
            raw: &raw[range.start as usize..range.end as usize],
            file_crc32: None,
        }
    };
    let buffer = PostingBuffer::new(
        article_reservation_bytes(job.article_bytes, job.line_length, name.len()).unwrap(),
    );
    let clock = ManualClock::default();
    let progress = PostProgress::default();
    let cancel = PostCancel::new();
    let run = Run {
        job: &job,
        lanes: &(),
        clock: &clock,
        buffer: &buffer,
        progress: &progress,
        cancel: &cancel,
        resume: PostResume::NONE,
    };
    let ledger = Ledger::new(&run, &[0], 1);
    let encoder = Encoder::new(&buffer, job.line_length, &ledger);

    encoder.ship(input(0)).expect("the first article fits");
    assert!(matches!(encoder.try_ship(input(1)), Err(ShipError::NoRoom)));
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| encoder.ship(input(1)));
        buffer.wait_for_waiter();
        let first = ledger
            .shared
            .lock()
            .ready
            .take()
            .expect("the first article");
        assert_eq!(first.post.part, 0);
        assert!(ledger.shared.lock().ready.take().is_none());
        // The posting worker has sent it, whatever the answer.
        ledger.release(first.reserved);
        drop(first);
        waiting.join().unwrap().expect("shipped once there is room");
    });
    let second = ledger
        .shared
        .lock()
        .ready
        .take()
        .expect("the second article");
    assert_eq!(second.post.part, 1);
    assert!(buffer.high_water() <= buffer.budget());
    ledger.release(second.reserved);
    assert_eq!(buffer.in_use(), 0);
}

// A resumed run checks each file below its own mark: the parts there that
// were not delivered are asked about with STAT, and posted only when the
// server does not hold them. Delivered parts are read again for the whole
// file's hashes, never posted, and parts at or past the mark are posted
// without a STAT.
#[test]
fn a_resumed_run_asks_below_each_files_mark_and_posts_nothing_twice() {
    let files = make_files(&[4 * 65_536, 3 * 65_536]);
    let first = files.files[0].name.clone();
    let second = files.files[1].name.clone();
    let harness = Harness::new(Script::default(), 2);
    let mut job = job(&files, 2);
    job.check = false;
    let held = message_id(&job, 0, 2, 0);
    let missing = message_id(&job, 1, 0, 0);
    harness
        .server
        .lock()
        .store
        .insert(held.clone(), (Vec::new(), 0));
    let mut delivered = DeliveredParts::new(4);
    delivered.set(0);
    delivered.set(1);
    let prior = PostCheckpoint {
        staging: Vec::new(),
        files: vec![
            FileCheckpoint {
                delivered,
                exceptions: Vec::new(),
                first_accepted: Some(1_700_000_000),
                mark: 3,
                hashes: None,
                owed: Vec::new(),
            },
            FileCheckpoint {
                delivered: DeliveredParts::new(3),
                exceptions: Vec::new(),
                first_accepted: None,
                mark: 1,
                hashes: None,
                owed: Vec::new(),
            },
        ],
        archive: None,
    };
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let posted = post_files_resumable(
        on_disk(&job),
        &lanes,
        &harness.clock,
        &harness.buffer,
        &harness.progress,
        &harness.cancel,
        PostResume {
            prior: Some(&prior),
            ..PostResume::NONE
        },
    )
    .expect("the job is delivered");

    let state = harness.server.lock();
    let mut asked: Vec<String> = state
        .events
        .iter()
        .filter_map(|event| match event {
            Event::Stat { id, .. } => Some(id.clone()),
            _ => None,
        })
        .collect();
    asked.sort();
    let mut expected = vec![held.clone(), missing.clone()];
    expected.sort();
    assert_eq!(asked, expected, "STAT only below each file's mark");
    let mut sent: Vec<PartKey> = state
        .articles()
        .into_iter()
        .map(|(_, _, _, at, _)| at)
        .collect();
    sent.sort();
    assert_eq!(
        sent,
        vec![
            key(&first, 4),
            key(&second, 1),
            key(&second, 2),
            key(&second, 3),
        ],
        "nothing delivered or held is posted"
    );
    assert_eq!(
        read_counts(&files.files[0].path),
        HashMap::from([(0, 1), (65_536, 1), (131_072, 1), (196_608, 1)])
    );
    // The part the STAT missed is read again to be posted.
    assert_eq!(
        read_counts(&files.files[1].path),
        HashMap::from([(0, 2), (65_536, 1), (131_072, 1)])
    );
    assert_eq!(posted.files[0].crc32, crc32(&files.data[0]));
    assert_eq!(posted.files[1].crc32, crc32(&files.data[1]));
    assert_eq!(posted.files[0].message_ids[2], held);
    assert_eq!(posted.files[1].message_ids[0], missing);
}

// A job of 200,000 parts through the ledger, the ready stack and the
// buffer, with the reader, the encoder and the posting worker as doubles:
// the articles in flight never pass the buffer, every byte goes back, and
// once every part is delivered nothing is left for any part but its
// encoded size for the NZB and its bits in the delivered bitmaps.
#[test]
fn a_200_000_part_job_holds_no_more_than_the_buffer() {
    const PARTS: u32 = 200_000;
    const ARTICLE: u64 = 1024;
    let mut job = PostJob::new(
        vec![PostFile {
            path: PathBuf::from("never-read"),
            name: "large.bin".into(),
            size: u64::from(PARTS) * MIN_ARTICLE_BYTES,
        }],
        identity(),
        vec!["alt.binaries.test".into()],
        1_700_000_000,
        4,
    );
    job.article_bytes = MIN_ARTICLE_BYTES;
    job.check = false;
    let buffer = PostingBuffer::new(4 * ARTICLE);
    let clock = ManualClock::default();
    let progress = PostProgress::default();
    let cancel = PostCancel::new();
    let run = Run {
        job: &job,
        lanes: &(),
        clock: &clock,
        buffer: &buffer,
        progress: &progress,
        cancel: &cancel,
        resume: PostResume::NONE,
    };
    let ledger = Ledger::new(&run, &[0], 1);
    ledger.written(0, u64::MAX);
    ledger
        .open(
            &job,
            &progress,
            0,
            FileParts::new(job.files[0].size, job.article_bytes).unwrap(),
        )
        .expect("the file opens");

    let mut shipped = 0u32;
    loop {
        // The pipeline worker ships while the buffer has room.
        while let Some(reservation) = buffer.try_reserve(ARTICLE) {
            let task = ledger.shared.lock().take_task(0);
            match task {
                Some(Task::Fresh {
                    post,
                    parts,
                    ship: true,
                }) => {
                    shipped += 1;
                    let article = ReadyArticle {
                        post,
                        file_size: parts.file_size(),
                        total_parts: parts.count(),
                        raw_len: MIN_ARTICLE_BYTES,
                        bytes: vec![0; ARTICLE as usize],
                        ybegin_end: 0,
                        reserved: ARTICLE,
                    };
                    ledger.push_ready(reservation, article);
                }
                None => break,
                Some(_) => panic!("only fresh parts to ship"),
            }
        }
        // A posting worker sends one, and gives its bytes back.
        let Some(article) = ledger.shared.lock().ready.take() else {
            break;
        };
        let encoded = u32::try_from(article.bytes.len()).unwrap();
        ledger.shared.lock().settle_accepted(
            &job,
            &progress,
            ServerId(0),
            article.post,
            String::new(),
            None,
            encoded,
            Duration::ZERO,
            1_700_000_000,
        );
        ledger.release(article.reserved);
    }

    assert_eq!(shipped, PARTS);
    assert_eq!(
        progress.parts_delivered.load(Ordering::Acquire),
        u64::from(PARTS)
    );
    assert!(buffer.high_water() <= buffer.budget());
    assert_eq!(buffer.in_use(), 0);
    let mut state = ledger.shared.lock();
    assert!(state.ready.take().is_none());
    assert!(state.no_checks());
    assert!(state.owners[0].resends.is_empty());
    let file = &state.files[0];
    assert!(file.attempts.is_empty());
    assert!(file.server_ids.is_empty());
    let opened = file.opened.as_ref().unwrap();
    assert_eq!(opened.encoded_bytes.capacity(), PARTS as usize);
    assert_eq!(opened.delivered.count(), PARTS);
}

// A resumed run counts each part an earlier run delivered as accepted once,
// and each part it posts itself once: the job ends with every part counted.
#[test]
fn a_resumed_run_counts_the_parts_delivered_before_it_once() {
    let files = make_files(&[4 * 65_536]);
    let harness = Harness::new(Script::default(), 1);
    let mut job = job(&files, 1);
    job.check = false;
    let mut delivered = DeliveredParts::new(4);
    delivered.set(0);
    delivered.set(1);
    let prior = PostCheckpoint {
        staging: Vec::new(),
        files: vec![FileCheckpoint {
            delivered,
            exceptions: Vec::new(),
            first_accepted: Some(1_700_000_000),
            mark: 2,
            hashes: None,
            owed: Vec::new(),
        }],
        archive: None,
    };
    post_files_resumable(
        on_disk(&job),
        &PoolLanes::new(&harness.client, ServerId(0)),
        &harness.clock,
        &harness.buffer,
        &harness.progress,
        &harness.cancel,
        PostResume {
            prior: Some(&prior),
            ..PostResume::NONE
        },
    )
    .expect("the job is delivered");
    assert_eq!(harness.server.lock().articles().len(), 2);
    assert_eq!(harness.progress.parts_accepted.load(Ordering::SeqCst), 4);
}

// A part sent again is read again, and its bytes must be the ones first
// sent. The file is written over at its size while the first reply is held;
// the server refuses that article, and the resend's read finds other bytes:
// the job stops with the part changed, and nothing more is posted.
#[test]
fn a_resend_that_reads_bytes_unlike_its_first_read_stops_the_job_as_changed() {
    let files = make_files(&[50_000]);
    let name = files.files[0].name.clone();
    let harness = Harness::new(
        Script {
            gate_reply: Some(1),
            reject: HashMap::from([(key(&name, 1), 1)]),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.check = false;
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        drop(
            harness
                .server
                .wait_until(|state| state.position(&Event::Held).is_some()),
        );
        let changed: Vec<u8> = files.data[0].iter().map(|byte| !byte).collect();
        std::fs::write(&files.files[0].path, changed).unwrap();
        harness.server.open_gate();
        match running.join().unwrap() {
            Err(PostJobError::PartChanged { name: found, part }) => {
                assert_eq!((found.as_str(), part), (name.as_str(), 1));
            }
            other => panic!("{other:?}"),
        }
    });
    assert_eq!(harness.server.lock().articles().len(), 1);
}

// A resumed run that fails before it reads a file whole hands back an NZB
// that carries that file's whole-file hashes as its checkpoint holds them.
// The pipeline worker measures the two parts an earlier run delivered, then
// fails before it reads the rest.
#[test]
fn a_failed_resumed_run_lists_the_saved_hashes_of_a_file_it_did_not_read_again() {
    let files = make_files(&[4 * 65_536]);
    let harness = Harness::new(Script::default(), 1);
    let mut job = job(&files, 1);
    job.check = false;
    let hashes = WholeFileHashes {
        crc32: crc32(&files.data[0]),
        blake3: *blake3::hash(&files.data[0]).as_bytes(),
    };
    let mut delivered = DeliveredParts::new(4);
    delivered.set(0);
    delivered.set(1);
    let prior = PostCheckpoint {
        staging: Vec::new(),
        files: vec![FileCheckpoint {
            delivered,
            exceptions: Vec::new(),
            first_accepted: Some(1_700_000_000),
            mark: 2,
            hashes: Some(hashes),
            owed: Vec::new(),
        }],
        archive: None,
    };
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let run = Run {
        job: &job,
        lanes: &lanes,
        clock: &harness.clock,
        buffer: &harness.buffer,
        progress: &harness.progress,
        cancel: &harness.cancel,
        resume: PostResume {
            prior: Some(&prior),
            ..PostResume::NONE
        },
    };
    let file = &job.files[0];
    let data = &files.data[0];
    let worker: PipelineWorker<'_, '_, ManualClock, PostJobError> = Box::new(move |feed| {
        feed.written(u64::MAX);
        if !feed.open(0, &ANYWHERE, &file.path, file.size)? {
            return Ok(());
        }
        let parts = FileParts::new(file.size, job.article_bytes).unwrap();
        for part in 0..2 {
            let range = parts.range(part);
            let raw = &data[range.start as usize..range.end as usize];
            match feed.claim(0, part, true) {
                Some(Claim::Skip(post)) => feed
                    .measure_part(post, &parts, raw)
                    .map_err(|error| error.unwrap_or(PostJobError::Cancelled))?,
                _ => panic!("a delivered part is skipped"),
            }
        }
        Err(PostJobError::Checkpoint(CheckpointMisfit::Files {
            saved: 0,
            job: 1,
        }))
    });
    let mut accepted = None;
    let result = run.post_keeping_accepted(&[0], vec![worker], Some(&mut accepted));
    assert!(matches!(result, Err(Halt::Worker(_))), "{result:?}");
    let nzb = parse_nzb(&accepted.expect("an NZB of the delivered parts")).unwrap();
    let numbers: Vec<u32> = nzb.files[0]
        .segments
        .iter()
        .map(|segment| segment.number)
        .collect();
    assert_eq!(numbers, [1, 2]);
    assert!(weaver_nzb::is_incomplete(&nzb.meta));
    assert_eq!(
        nzb.meta.tags[1..],
        weaver_nzb::file_hash_tags(&[(job.files[0].name.as_str(), hashes.crc32, hashes.blake3)])[..]
    );
}
