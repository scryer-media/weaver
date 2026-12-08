// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Scenario 14.6: a run stopped at a point the server scripts, resumed from
// the last state its sink was given, posts no Message-ID twice and ends
// with the NZB an uninterrupted run with the same seed writes.

use std::sync::Condvar;

use crate::driver::tests::{Event, Server};

use super::*;

// Every state a run's sink was given, encoded as a caller keeps it. With
// `hold_at`, the sink keeps that posting checkpoint (counted from one)
// and then holds its call until the test lets it go, so the run can post
// nothing past the mark saved before it.
#[derive(Default)]
struct Saved {
    hold_at: Option<usize>,
    // The states, the posting checkpoints among them, and whether the
    // held call is let go.
    state: Mutex<(Vec<Vec<u8>>, usize, bool)>,
    changed: Condvar,
}

impl Saved {
    fn sink(self: &Arc<Self>) -> ResumeSink {
        let saved = Arc::clone(self);
        Arc::new(move |state: &ResumeState| {
            let bytes = state.encode().expect("the state encodes");
            let mut held = saved.state.lock().unwrap();
            held.0.push(bytes);
            if state.progress.posting.is_some() {
                held.1 += 1;
                saved.changed.notify_all();
                if saved.hold_at == Some(held.1) {
                    while !held.2 {
                        held = saved.changed.wait(held).unwrap();
                    }
                }
            }
        })
    }

    fn release(&self) {
        self.state.lock().unwrap().2 = true;
        self.changed.notify_all();
    }

    fn last(&self) -> ResumeState {
        let saved = self.state.lock().unwrap();
        ResumeState::decode(saved.0.last().expect("a state was saved")).unwrap()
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
fn resumable(staging: &Path, saved: &Arc<Saved>) -> RunOptions {
    let mut options = options(staging);
    options.resume_sink = Some(saved.sink());
    options.checkpoint_window = 4;
    options
}

// Stop a run of the 14.2 set at `stop_at`, resume it from the last state
// its sink saw, and compare with an uninterrupted run. Returns how often
// the resumed run's PAR2 creation reported progress.
fn stop_then_resume(stop_at: StopAt, keep_staging: bool) -> usize {
    let root = dir("tree");
    make_set(&root.0);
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
    let state = saved.last();
    assert_eq!(state.plan, plan);
    match stop_at {
        StopAt::Recovery => {
            assert_eq!(state.progress, ResumeProgress::default());
            assert_eq!(first.server.lock().offers(), 0);
        }
        StopAt::Reply(_) | StopAt::Stat(_) => {
            let posting = state.progress.posting.as_ref().expect("a checkpoint");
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
            assert!(posting.mark > 0);
        }
    }
    let kept: HashSet<String> = staged_names(&staging.0);
    if keep_staging {
        let listed = state.progress.recovery.as_ref().expect("a recovery list");
        assert_eq!(kept.len(), listed.len());
    } else {
        assert!(kept.is_empty(), "{kept:?}");
    }

    // The second run, on the same server, from that state.
    let second = Harness::on(first.server.clone(), 3);
    let resumed_gate = Arc::new(Par2Gate::default());
    let mut second_options = resumable(&staging.0, &saved);
    second_options.resume_from = Some(state.progress);
    second_options.par2_progress = Some(resumed_gate.callback());
    let saves_before = saved.count();
    let posted = run(&second, &state.plan, &second_options)
        .outcome
        .expect("the resumed job is posted");
    assert!(saved.count() > saves_before);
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
    resumed_gate.calls()
}

#[test]
fn a_job_stopped_mid_file_resumes_to_the_same_nzb_reusing_kept_staging() {
    let par2_calls = stop_then_resume(StopAt::Reply(4), true);
    assert_eq!(par2_calls, 0, "the kept PAR2 set is posted as it is");
}

#[test]
fn a_job_stopped_mid_recovery_resumes_to_the_same_nzb() {
    let par2_calls = stop_then_resume(StopAt::Recovery, false);
    assert!(par2_calls > 0, "the PAR2 set is written again");
}

#[test]
fn a_job_stopped_mid_check_resumes_to_the_same_nzb_rebuilding_staging() {
    let par2_calls = stop_then_resume(StopAt::Stat(3), false);
    assert!(par2_calls > 0, "the PAR2 set is written again");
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
            server_id: Some((key("set/one.bin", 1), "own@server.invalid".into())),
            gate_reply: Some(6),
            ..Script::default()
        },
        1,
    );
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
    let state = saved.last();
    let second = Harness::on(Server::clone(&first.server), 2);
    let mut options = resumable(&staging.0, &saved);
    options.resume_from = Some(state.progress);
    let posted = run(&second, &state.plan, &options)
        .outcome
        .expect("the resumed job is posted");
    let one = posted
        .files
        .iter()
        .find(|file| file.name == "set/one.bin")
        .unwrap();
    assert_eq!(one.message_ids, ["own@server.invalid"]);
}
