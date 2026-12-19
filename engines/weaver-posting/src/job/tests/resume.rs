// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Scenario 14.6: a run stopped at a point the server scripts, resumed from
// the last checkpoint its sink was given, posts no Message-ID twice and ends
// with the NZB an uninterrupted run with the same seed writes.

use std::sync::Condvar;

use crate::driver::tests::{Event, MANUAL_CLOCK_EPOCH, Server};

use super::*;

// Every checkpoint a run's sink was given, encoded as a caller keeps it.
// With `hold_at`, the sink keeps that checkpoint (counted from one) and
// then holds its call until the test lets it go, so the run can post
// nothing past the marks saved before it.
#[derive(Default)]
pub(super) struct Saved {
    hold_at: Option<usize>,
    // The checkpoints, and whether the held call is let go.
    state: Mutex<(Vec<Vec<u8>>, bool)>,
    changed: Condvar,
}

impl Saved {
    pub(super) fn sink(self: &Arc<Self>) -> ResumeSink {
        let saved = Arc::clone(self);
        Arc::new(move |checkpoint: &PostCheckpoint| {
            let bytes = checkpoint.encode().expect("the checkpoint encodes");
            let mut held = saved.state.lock().unwrap();
            held.0.push(bytes);
            saved.changed.notify_all();
            if saved.hold_at == Some(held.0.len()) {
                while !held.1 {
                    held = saved.changed.wait(held).unwrap();
                }
            }
            Ok(())
        })
    }

    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }

    // The last checkpoint saved, decoded for `plan`, if one was.
    pub(super) fn last(&self, plan: &JobPlan) -> Option<PostCheckpoint> {
        let saved = self.state.lock().unwrap();
        saved
            .0
            .last()
            .map(|bytes| PostCheckpoint::decode(bytes, plan).expect("the checkpoint decodes"))
    }

    // Wait until the last checkpoint saved, decoded for `plan`, meets
    // `until`.
    fn wait_for(&self, plan: &JobPlan, until: impl Fn(&PostCheckpoint) -> bool) {
        let mut saved = self.state.lock().unwrap();
        while !saved.0.last().is_some_and(|bytes| {
            until(&PostCheckpoint::decode(bytes, plan).expect("the checkpoint decodes"))
        }) {
            saved = self.changed.wait(saved).unwrap();
        }
    }

    fn count(&self) -> usize {
        self.state.lock().unwrap().0.len()
    }
}

// A PAR2 progress callback that counts its calls and, when `stop` is set,
// holds its first call until the test lets it go.
#[derive(Default)]
struct Par2Gate {
    stop: bool,
    // Calls so far, and whether the first is let go.
    state: Mutex<(usize, bool)>,
    changed: Condvar,
}

impl Par2Gate {
    fn callback(self: &Arc<Self>) -> ProgressCallback {
        let gate = Arc::clone(self);
        Arc::new(move |_| {
            let mut state = gate.state.lock().unwrap();
            state.0 += 1;
            gate.changed.notify_all();
            if gate.stop && state.0 == 1 {
                while !state.1 {
                    state = gate.changed.wait(state).unwrap();
                }
            }
        })
    }

    fn wait_for_call(&self) {
        let mut state = self.state.lock().unwrap();
        while state.0 == 0 {
            state = self.changed.wait(state).unwrap();
        }
    }

    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }

    fn calls(&self) -> usize {
        self.state.lock().unwrap().0
    }
}

// Where the first run is stopped.
enum StopAt {
    // While the server holds its reply to this post.
    Reply(usize),
    // While PAR2 creation is under way.
    Recovery,
    // While the server holds this STAT.
    Stat(usize),
}

// A window of four parts, so the mark moves several times in the run.
pub(super) fn resumable(staging: &Path, saved: &Arc<Saved>) -> RunOptions {
    let mut options = options(staging);
    options.resume_sink = Some(saved.sink());
    options.checkpoint_window = 4;
    options
}

// Stop a run of the 14.2 set at `stop_at`, resume it from the last
// checkpoint its sink saw, and compare with an uninterrupted run. With `tamper_kept`,
// a byte of a kept recovery file is changed in place before the resume.
// Returns how often the resumed run's PAR2 creation reported progress.
fn stop_then_resume(stop_at: StopAt, keep_staging: bool, tamper_kept: bool) -> usize {
    stop_then_resume_set(
        |root| {
            make_set(root);
        },
        stop_at,
        keep_staging,
        tamper_kept,
    )
    .0
}

// `stop_then_resume` over the set `make` writes below its root, the resumed
// run's NZB returned beside its PAR2 progress count.
fn stop_then_resume_set(
    make: impl Fn(&Path),
    stop_at: StopAt,
    keep_staging: bool,
    tamper_kept: bool,
) -> (usize, Vec<u8>) {
    let root = dir("tree");
    make(&root.0);
    let mut job_settings = settings(Obfuscation::None);
    job_settings.keep_staging = keep_staging;
    let plan = plan_job("set", &root.0, &[PathBuf::from("set")], job_settings).unwrap();

    let reference_staging = dir("staging");
    let reference = Harness::new(Script::default(), 3);
    let expected = run(&reference, &plan, &options(&reference_staging.0))
        .outcome
        .expect("the uninterrupted job is posted")
        .nzb;

    let staging = dir("staging");
    // Mid-check, the second posting checkpoint is held: nothing past its
    // mark goes out, so the checks the held STAT shares a batch with leave
    // parts still to post.
    let saved = Arc::new(Saved {
        hold_at: matches!(stop_at, StopAt::Stat(_)).then_some(2),
        ..Saved::default()
    });
    let script = match stop_at {
        StopAt::Reply(number) => Script {
            gate_reply: Some(number),
            ..Script::default()
        },
        StopAt::Stat(number) => Script {
            gate_stat: Some(number),
            ..Script::default()
        },
        StopAt::Recovery => Script::default(),
    };
    // One connection, so a held reply holds the whole run and the stop
    // lands with parts still to post. Mid-check, a second: the thread in
    // the held sink keeps its connection.
    let connections = if matches!(stop_at, StopAt::Stat(_)) {
        2
    } else {
        1
    };
    let first = Harness::new(script, connections);
    let gate = Arc::new(Par2Gate {
        stop: matches!(stop_at, StopAt::Recovery),
        ..Par2Gate::default()
    });
    let mut first_options = resumable(&staging.0, &saved);
    first_options.par2_progress = Some(gate.callback());
    std::thread::scope(|scope| {
        let running = scope.spawn(|| run(&first, &plan, &first_options));
        match stop_at {
            StopAt::Recovery => {
                gate.wait_for_call();
                first.cancel.cancel();
                gate.release();
            }
            StopAt::Reply(_) | StopAt::Stat(_) => {
                drop(
                    first
                        .server
                        .wait_until(|state| state.events.contains(&Event::Held)),
                );
                // The PAR2 set is made while the payload posts; once it is
                // made, a checkpoint lists it, whatever the held reply.
                if keep_staging {
                    saved.wait_for(&plan, |state| !state.staging.is_empty());
                }
                first.cancel.cancel();
                first.server.open_gate();
                saved.release();
            }
        }
        let stopped = running.join().unwrap();
        assert!(
            matches!(stopped.outcome, Err(JobError::Cancelled)),
            "{:?}",
            stopped.outcome
        );
    });
    let state = saved.last(&plan);
    match stop_at {
        // The payload posts while the PAR2 set is made; a set cut short is
        // never listed.
        StopAt::Recovery => {
            if let Some(state) = &state {
                assert_eq!(state.staging, []);
            }
        }
        StopAt::Reply(_) | StopAt::Stat(_) => {
            let posting = state.as_ref().expect("a checkpoint");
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
            assert!(delivered < total, "the job was stopped before its end");
            assert!(posting.files.iter().any(|file| file.mark > 0));
        }
    }
    let kept: HashSet<String> = staged_names(&staging.0);
    if keep_staging {
        let listed = &state.as_ref().expect("a checkpoint").staging;
        assert_eq!(kept.len(), listed.len());
        if tamper_kept {
            let path = staging.0.join(&listed.last().unwrap().name);
            let mut bytes = std::fs::read(&path).unwrap();
            let at = bytes.len() / 2;
            bytes[at] ^= 0xff;
            std::fs::write(&path, bytes).unwrap();
        }
    } else {
        assert!(kept.is_empty(), "{kept:?}");
    }

    // The second run, on the same server, from that checkpoint.
    let second = Harness::on(first.server.clone(), 3);
    let resumed_gate = Arc::new(Par2Gate::default());
    let mut second_options = resumable(&staging.0, &saved);
    // A part past its file's saved mark can only ship once a save moves the
    // mark. How far the first run's marks got depends on how far it read
    // ahead before the stop, so a checkpoint may leave none short.
    let mark_short = state.as_ref().is_some_and(|state| {
        state
            .files
            .iter()
            .any(|file| file.mark < file.delivered.parts())
    });
    second_options.resume_from = state;
    second_options.par2_progress = Some(resumed_gate.callback());
    let saves_before = saved.count();
    let posted = run(&second, &plan, &second_options)
        .outcome
        .expect("the resumed job is posted");
    if mark_short {
        assert!(saved.count() > saves_before, "a save moved the short mark");
    }
    assert_eq!(
        String::from_utf8_lossy(&posted.nzb),
        String::from_utf8_lossy(&expected)
    );

    let server = second.server.lock();
    let posted_ids: Vec<String> = server
        .articles()
        .into_iter()
        .map(|(_, _, id, _, stored)| {
            assert!(stored);
            id
        })
        .collect();
    let unique: HashSet<&String> = posted_ids.iter().collect();
    assert_eq!(
        unique.len(),
        posted_ids.len(),
        "no Message-ID went out twice"
    );
    let segments = parse_nzb(&posted.nzb)
        .unwrap()
        .files
        .iter()
        .map(|file| file.segments.len())
        .sum::<usize>();
    assert_eq!(posted_ids.len(), segments, "every part went out once");
    drop(server);
    assert!(staged_names(&staging.0).is_empty());
    (resumed_gate.calls(), posted.nzb)
}

// A PAR2 set the BLAKE3 index covers, kept in staging and posted as it is on
// resume, or written again, gives the same pin entry an uninterrupted run
// writes: the resumed NZB is that run's, and carries one pin.
#[test]
fn a_resumed_job_writes_the_pin_an_uninterrupted_one_writes() {
    let flat = |root: &Path| {
        super::blake3_index::make_flat_set(root);
    };
    let (calls, nzb) = stop_then_resume_set(flat, StopAt::Reply(4), true, false);
    assert_eq!(calls, 0, "the kept PAR2 set is posted as it is");
    assert_eq!(super::blake3_index::pin_entries(&nzb).len(), 1);
    let (calls, nzb) = stop_then_resume_set(flat, StopAt::Stat(3), false, false);
    assert!(calls > 0, "the PAR2 set is written again");
    assert_eq!(super::blake3_index::pin_entries(&nzb).len(), 1);
}

#[test]
fn a_job_stopped_mid_file_resumes_to_the_same_nzb_reusing_kept_staging() {
    let par2_calls = stop_then_resume(StopAt::Reply(4), true, false);
    assert_eq!(par2_calls, 0, "the kept PAR2 set is posted as it is");
}

#[test]
fn a_kept_recovery_file_changed_at_its_size_is_written_again() {
    let par2_calls = stop_then_resume(StopAt::Reply(4), true, true);
    assert!(par2_calls > 0, "the PAR2 set is written again");
}

#[test]
fn a_job_stopped_mid_recovery_resumes_to_the_same_nzb() {
    let par2_calls = stop_then_resume(StopAt::Recovery, false, false);
    assert!(par2_calls > 0, "the PAR2 set is written again");
}

#[test]
fn a_job_stopped_mid_check_resumes_to_the_same_nzb_rebuilding_staging() {
    let par2_calls = stop_then_resume(StopAt::Stat(3), false, false);
    assert!(par2_calls > 0, "the PAR2 set is written again");
}

// How long `stopped_at_reply` waits on the run's clock once the reply is
// held: not at all, or for a save of what the run has seen since its last.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Settle {
    Now,
    Interval,
}

// Stop a run of the 14.2 set while the server holds its reply to `reply`,
// with one connection, once a checkpoint saved meets `until`. Returns the
// server and the last checkpoint saved.
pub(super) fn stopped_at_reply(
    plan: &JobPlan,
    staging: &Path,
    reply: usize,
    settle: Settle,
    until: impl Fn(&PostCheckpoint) -> bool,
) -> (Server, PostCheckpoint) {
    let saved = Arc::new(Saved::default());
    let first = Harness::new(
        Script {
            gate_reply: Some(reply),
            ..Script::default()
        },
        1,
    );
    let ended = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let outcome = run(&first, plan, &resumable(staging, &saved));
            ended.store(true, Ordering::Release);
            // Wakes the wait below for a run that ends before the reply.
            first.server.open_gate();
            outcome
        });
        let held = first.server.wait_until(|state| {
            state.events.contains(&Event::Held) || ended.load(Ordering::Acquire)
        });
        let was_held = held.events.contains(&Event::Held);
        drop(held);
        if !was_held {
            panic!("the run ended first: {:?}", running.join().unwrap().outcome);
        }
        if settle == Settle::Interval {
            first.clock.advance_to(DEFAULT_CHECKPOINT_INTERVAL);
        }
        saved.wait_for(plan, &until);
        first.cancel.cancel();
        first.server.open_gate();
        assert!(matches!(
            running.join().unwrap().outcome,
            Err(JobError::Cancelled)
        ));
    });
    let last = saved.last(plan).expect("a checkpoint was saved");
    (Server::clone(&first.server), last)
}

// A recovery file written again for a resume that is not the one the state
// records fails the job by its name, before anything is posted.
#[test]
fn a_rewritten_recovery_file_unlike_its_record_fails_the_job() {
    let root = dir("tree");
    make_set(&root.0);
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    let staging = dir("staging");
    let (server, mut state) = stopped_at_reply(&plan, &staging.0, 4, Settle::Now, |state| {
        !state.staging.is_empty()
    });
    let changed = state.staging.last_mut().expect("a recovery list");
    changed.blake3[0] ^= 0xff;
    let name = changed.name.clone();
    let recovery_articles = |server: &Server| {
        server
            .lock()
            .articles()
            .iter()
            .filter(|(_, _, _, key, _)| key.0.ends_with(".par2"))
            .count()
    };
    let recovery_before = recovery_articles(&server);

    let second = Harness::on(Server::clone(&server), 2);
    let saved = Arc::new(Saved::default());
    let mut options = resumable(&staging.0, &saved);
    options.resume_from = Some(state);
    match run(&second, &plan, &options).outcome {
        Err(JobError::RecoveryChanged { name: found }) => assert_eq!(found, name),
        other => panic!("{other:?}"),
    }
    // The payload posts while the set is written again; none of the set
    // goes out.
    assert_eq!(
        recovery_articles(&server),
        recovery_before,
        "no recovery article was posted"
    );
    assert!(staged_names(&staging.0).is_empty());
}

// A file keeps the date its first accepted article gave it across a
// resume; a file first accepted in the resumed run takes that run's time.
#[test]
fn nzb_dates_carry_across_a_resume() {
    let root = dir("tree");
    make_set(&root.0);
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    let staging = dir("staging");
    // A save waits for the interval once the reply is held, so the
    // checkpoint records the acceptances before it.
    let (server, state) = stopped_at_reply(&plan, &staging.0, 6, Settle::Interval, |state| {
        state.files.iter().any(|file| file.first_accepted.is_some())
    });
    let recorded: Vec<Option<u64>> = state.files.iter().map(|file| file.first_accepted).collect();

    let second = Harness::on(server, 2);
    let later = Duration::from_secs(1_000);
    second.clock.advance_to(later);
    let saved = Arc::new(Saved::default());
    let mut options = resumable(&staging.0, &saved);
    options.resume_from = Some(state);
    let posted = run(&second, &plan, &options)
        .outcome
        .expect("the resumed job is posted");
    let dates: Vec<u64> = parse_nzb(&posted.nzb)
        .unwrap()
        .files
        .iter()
        .map(|file| file.date)
        .collect();
    assert_eq!(dates.len(), recorded.len());
    let (mut kept, mut new) = (0, 0);
    for (date, recorded) in dates.iter().zip(&recorded) {
        match recorded {
            Some(at) => {
                assert_eq!(*at, MANUAL_CLOCK_EPOCH.as_secs());
                assert_eq!(date, at);
                kept += 1;
            }
            None => {
                assert_eq!(*date, (MANUAL_CLOCK_EPOCH + later).as_secs());
                new += 1;
            }
        }
    }
    assert!(kept > 0 && new > 0, "{recorded:?}");
}

// A resumed run reads a part delivered before it was stopped, and posts it
// under the id the server named for it.
#[test]
fn a_part_filed_under_the_servers_id_keeps_that_id_after_a_resume() {
    let root = dir("tree");
    make_set(&root.0);
    let plan = plan_job(
        "set",
        &root.0,
        &[PathBuf::from("set")],
        settings(Obfuscation::None),
    )
    .unwrap();
    let staging = dir("staging");
    let saved = Arc::new(Saved::default());
    let first = Harness::new(
        Script {
            server_id: Some((key("one.bin", 1), "own@server.invalid".into())),
            gate_reply: Some(6),
            ..Script::default()
        },
        1,
    );
    // Kept apart from `stopped_at_reply`: its script names the server's id.
    std::thread::scope(|scope| {
        let running = scope.spawn(|| run(&first, &plan, &resumable(&staging.0, &saved)));
        drop(
            first
                .server
                .wait_until(|state| state.events.contains(&Event::Held)),
        );
        first.cancel.cancel();
        first.server.open_gate();
        assert!(matches!(
            running.join().unwrap().outcome,
            Err(JobError::Cancelled)
        ));
    });
    let state = saved.last(&plan);
    let second = Harness::on(Server::clone(&first.server), 2);
    let mut options = resumable(&staging.0, &saved);
    options.resume_from = state;
    let posted = run(&second, &plan, &options)
        .outcome
        .expect("the resumed job is posted");
    let one = posted
        .files
        .iter()
        .find(|file| file.name == "one.bin")
        .unwrap();
    assert_eq!(one.message_ids, ["own@server.invalid"]);
}

// A run stopped after its PAR2 set was made, resumed from a checkpoint that
// lists `listed` of the set's files, the others still in staging under the
// set's names: the set is written again and posted under those names, to
// the NZB an uninterrupted run writes. A file the set does not name is left
// alone.
fn resume_over_an_unsaved_set(listed: usize) {
    let root = dir("tree");
    make_set(&root.0);
    let mut job_settings = settings(Obfuscation::None);
    job_settings.keep_staging = true;
    let plan = plan_job("set", &root.0, &[PathBuf::from("set")], job_settings).unwrap();

    let reference_staging = dir("staging");
    let reference = Harness::new(Script::default(), 3);
    let expected = run(&reference, &plan, &options(&reference_staging.0))
        .outcome
        .expect("the uninterrupted job is posted")
        .nzb;

    let staging = dir("staging");
    let saved = Arc::new(Saved::default());
    let first = Harness::new(
        Script {
            gate_reply: Some(4),
            ..Script::default()
        },
        1,
    );
    let first_options = resumable(&staging.0, &saved);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| run(&first, &plan, &first_options));
        drop(
            first
                .server
                .wait_until(|state| state.events.contains(&Event::Held)),
        );
        saved.wait_for(&plan, |state| !state.staging.is_empty());
        first.cancel.cancel();
        first.server.open_gate();
        let stopped = running.join().unwrap();
        assert!(matches!(stopped.outcome, Err(JobError::Cancelled)));
    });
    let mut state = saved.last(&plan).expect("a checkpoint");
    let set: Vec<String> = state.staging.iter().map(|file| file.name.clone()).collect();
    assert!(set.len() > listed, "{set:?}");
    assert_eq!(staged_names(&staging.0), set.iter().cloned().collect());
    // As a stop between the set being made and a save listing it leaves it.
    state.staging.truncate(listed);
    let foreign = staging.0.join("not-of-the-set.par2.bak");
    std::fs::write(&foreign, b"kept as it is").unwrap();

    let second = Harness::on(first.server.clone(), 3);
    let resumed_gate = Arc::new(Par2Gate::default());
    let mut second_options = resumable(&staging.0, &saved);
    second_options.resume_from = Some(state);
    second_options.par2_progress = Some(resumed_gate.callback());
    let posted = run(&second, &plan, &second_options)
        .outcome
        .expect("the resumed job is posted");
    assert!(resumed_gate.calls() > 0, "the PAR2 set is written again");
    assert_eq!(
        String::from_utf8_lossy(&posted.nzb),
        String::from_utf8_lossy(&expected)
    );
    assert_eq!(par2_names(&posted.nzb), set);

    let server = second.server.lock();
    let ids: Vec<String> = server
        .articles()
        .into_iter()
        .map(|(_, _, id, _, _)| id)
        .collect();
    let unique: HashSet<&String> = ids.iter().collect();
    assert_eq!(unique.len(), ids.len(), "no Message-ID went out twice");
    drop(server);
    assert_eq!(
        staged_names(&staging.0),
        HashSet::from(["not-of-the-set.par2.bak".to_owned()])
    );
    assert_eq!(std::fs::read(&foreign).unwrap(), b"kept as it is");
}

#[test]
fn a_par2_set_made_but_not_listed_is_written_again() {
    resume_over_an_unsaved_set(0);
}

#[test]
fn a_par2_set_listed_in_part_is_written_again() {
    resume_over_an_unsaved_set(1);
}

// Saves that keep failing stop the run, and the job is paused to resume
// from its last saved state: what it staged is kept for that when the job
// keeps its staging, and deleted when it does not.
#[test]
fn a_run_stopped_by_failed_saves_keeps_its_staging_for_the_resume() {
    for keep_staging in [true, false] {
        let root = dir("tree");
        make_set(&root.0);
        let mut job_settings = settings(Obfuscation::None);
        job_settings.keep_staging = keep_staging;
        let plan = plan_job("set", &root.0, &[PathBuf::from("set")], job_settings).unwrap();
        let staging = dir("staging");
        let harness = Harness::new(Script::default(), 3);
        let mut run_options = options(&staging.0);
        // Saves go through until the recovery set is staged, then fail;
        // a failed save is tried again at once.
        run_options.resume_sink = Some(Arc::new(|checkpoint: &PostCheckpoint| {
            if checkpoint.staging.is_empty() {
                Ok(())
            } else {
                Err("the disk is full".to_owned())
            }
        }));
        run_options.checkpoint_window = 1;
        run_options.checkpoint_interval = Duration::ZERO;
        match run(&harness, &plan, &run_options).outcome {
            Err(JobError::Post(PostJobError::StateSaveFailed(error))) => {
                assert_eq!(error, "the disk is full");
            }
            other => panic!("the run stops on failed saves: {other:?}"),
        }
        let staged = std::fs::read_dir(&staging.0)
            .map(|entries| entries.count())
            .unwrap_or(0);
        if keep_staging {
            assert!(staged > 0, "the staging is kept");
        } else {
            assert_eq!(staged, 0, "the staging is deleted");
        }
    }
}
