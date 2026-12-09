// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// When a post holds its lanes and when it gives them back: the job, not a
// worker, decides it has nothing to send; a lane that is open takes work
// before another is dialled. The clock moves only while every thread of the
// run waits on it, so each dial and give-back happens at a time the test
// names.

use std::collections::VecDeque;

use super::*;
use crate::holds::LaneHolds;

// Four lanes post four articles, then have nothing to send until the checks
// come due a minute later: all four go back once, when the idle hold has
// passed, and one lane is dialled for the checks, given back at the end.
// Nothing is dialled or given back per check batch.
#[test]
fn in_the_check_phase_the_surplus_lanes_go_back_once_and_one_lane_takes_the_checks() {
    let files = make_files(&[50_000, 50_000, 50_000, 50_000]);
    let harness = Harness::new(
        Script {
            // Every lane is in its offer before any is answered: each worker
            // dials one.
            gate_offers: (1..=4).collect(),
            ..Script::default()
        },
        4,
    );
    let mut job = job(&files, 4);
    let delay = Duration::from_secs(60);
    job.check_delay = delay;
    let lanes = harness.dial_log();
    let posted = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        drop(harness.server.wait_until(|state| {
            state
                .events
                .iter()
                .filter(|event| **event == Event::Held)
                .count()
                == 4
        }));
        harness.server.open_gate();
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    })
    .expect("the job is delivered");

    assert_eq!(lanes.dials(), secs(&[0, 0, 0, 0, 60]));
    assert_eq!(lanes.given_back(), secs(&[2, 2, 2, 2, 60]));
    assert_eq!(lanes.discards(), 0);
    let state = harness.server.lock();
    for id in nzb_ids(&posted).iter().flatten() {
        assert_eq!(state.stats(id), vec![true], "each article is checked once");
    }
}

// A reader slower than the idle hold: while it is still reading the file,
// the job has an article to come, so its lane stays open through ten idle
// holds and posts each part as it comes. Nothing is given back until the
// job ends, and no second lane is dialled.
#[test]
fn a_slow_reader_keeps_the_lane_through_the_idle_hold_while_it_reads() {
    let files = make_files(&[3 * 65_536]);
    let harness = Harness::new(Script::default(), 2);
    let mut job = job(&files, 2);
    job.check = false;
    let lanes = harness.dial_log();
    let gate = ReadGate::default();
    let run = Run {
        job: &job,
        lanes: &lanes,
        clock: &harness.clock,
        buffer: &harness.buffer,
        progress: &harness.progress,
        cancel: &harness.cancel,
        resume: PostResume::NONE,
    };
    // The reader waits at the gate, off the clock.
    let waiting = threads(&job) - 1;
    let slow = IDLE_LANE_HOLD * 10;
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = run.post(&[0], vec![gated_reader(&job, &files, &gate)]);
            harness.clock.finish();
            result
        });
        for part in 1..3 {
            gate.let_through(part);
            gate.wait_at(part);
            assert_eq!(harness.clock.wait_quiet(waiting), None);
            assert_eq!(harness.server.lock().articles().len(), part as usize);
            harness.clock.advance_to(slow * part);
            assert_eq!(harness.clock.wait_quiet(waiting), None);
            assert!(lanes.given_back().is_empty(), "kept at {:?}", slow * part);
        }
        gate.let_through(3);
        harness.clock.run_quiet(threads(&job));
        assert!(running.join().unwrap().is_ok());
    });

    assert_eq!(lanes.dials(), secs(&[0]));
    assert_eq!(lanes.given_back(), vec![slow * 2], "only at the job's end");
    assert_eq!(harness.server.lock().articles().len(), 3);
}

// Parts that come one at a time go out on the lane that is open, with a
// second posting worker free to dial: it never does.
#[test]
fn work_goes_to_the_lane_that_is_open_before_another_is_dialled() {
    let files = make_files(&[4 * 65_536]);
    let harness = Harness::new(Script::default(), 4);
    let mut job = job(&files, 4);
    job.check = false;
    let lanes = harness.dial_log();
    let gate = ReadGate::default();
    let run = Run {
        job: &job,
        lanes: &lanes,
        clock: &harness.clock,
        buffer: &harness.buffer,
        progress: &harness.progress,
        cancel: &harness.cancel,
        resume: PostResume::NONE,
    };
    let waiting = threads(&job) - 1;
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = run.post(&[0], vec![gated_reader(&job, &files, &gate)]);
            harness.clock.finish();
            result
        });
        for part in 1..4 {
            gate.let_through(part);
            gate.wait_at(part);
            harness.clock.wait_quiet(waiting);
        }
        gate.let_through(4);
        harness.clock.run_quiet(threads(&job));
        assert!(running.join().unwrap().is_ok());
    });

    assert_eq!(lanes.dials(), secs(&[0]));
    let state = harness.server.lock();
    assert_eq!(state.articles().len(), 4);
    assert_eq!(state.connections, 1);
}

// Lanes from the server that first answer `refusals`, in turn, without a
// dial, and note the job's hold at each ask: an ask comes between two waits
// of a lane, or before its first.
struct Refusing<'a> {
    inner: PoolLanes<'a>,
    holds: &'a LaneHolds,
    refusals: Mutex<VecDeque<NoLane>>,
    asked: Mutex<Vec<Option<PostHoldCode>>>,
}

impl PostingLanes for Refusing<'_> {
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
        self.asked
            .lock()
            .unwrap()
            .push(self.holds.current().map(|hold| hold.code));
        match self.refusals.lock().unwrap().pop_front() {
            Some(refusal) => Err(refusal),
            None => self.inner.acquire(stop),
        }
    }

    fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool {
        self.inner.wait_for_room(error, stop)
    }
}

// The job's hold at each ask for a lane of a one-article job whose lanes
// first answer `refusals`, and after the job.
fn holds_through(refusals: Vec<NoLane>) -> (Vec<Option<PostHoldCode>>, Option<PostHold>) {
    let files = make_files(&[50_000]);
    let harness = Harness::new(Script::default(), 1);
    let mut job = job(&files, 1);
    job.check = false;
    let lanes = Refusing {
        inner: PoolLanes::new(&harness.client, ServerId(0)),
        holds: &harness.progress.holds,
        refusals: Mutex::new(refusals.into()),
        asked: Mutex::new(Vec::new()),
    };
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap().expect("the job is delivered");
    });
    let asked = lanes.asked.into_inner().unwrap();
    (asked, harness.progress.holds.current())
}

fn full(recalled: bool) -> NoLane {
    NoLane::Full {
        recalled,
        servers: vec![ServerId(0)],
    }
}

// A lane that finds the server full again and again, with nothing to wait
// on but the retry time, holds the job as connections busy from its first
// wait: every read between its retries is the same hold. The article it
// then posts clears it.
#[test]
fn a_retry_loop_on_a_full_server_reads_the_same_hold_every_time() {
    let (asked, after) = holds_through((0..4).map(|_| full(false)).collect());
    let busy = Some(PostHoldCode::ConnectionsBusy);
    assert_eq!(asked, vec![None, busy, busy, busy, busy]);
    assert_eq!(after, None, "cleared once the article is sent");
}

// A full server holds the job as connections busy whether or not an idle
// download lane was recalled for the post.
#[test]
fn a_full_server_reports_connections_busy_whether_or_not_a_download_lane_was_recalled() {
    for recalled in [true, false] {
        let (asked, _) = holds_through(vec![full(recalled)]);
        assert_eq!(
            asked,
            vec![None, Some(PostHoldCode::ConnectionsBusy)],
            "recalled: {recalled}"
        );
    }
}

// A server that gives no lane for now holds the job as busy; a route with
// no leg up, and nothing to wait on for it, as route down.
#[test]
fn every_wait_for_a_lane_reports_its_code() {
    let (asked, _) = holds_through(vec![NoLane::Busy]);
    assert_eq!(asked, vec![None, Some(PostHoldCode::ServerBusy)]);
    let (asked, _) = holds_through(vec![NoLane::RouteDown]);
    assert_eq!(asked, vec![None, Some(PostHoldCode::RouteDown)]);
}

// Lanes that wait for different reasons in turn report each in turn, and
// the job stays held from the first wait to the send.
#[test]
fn the_hold_follows_each_wait_and_clears_on_the_first_article_sent() {
    let (asked, after) = holds_through(vec![
        NoLane::RouteDown,
        full(true),
        NoLane::Busy,
        full(false),
    ]);
    assert_eq!(
        asked,
        vec![
            None,
            Some(PostHoldCode::RouteDown),
            Some(PostHoldCode::ConnectionsBusy),
            Some(PostHoldCode::ServerBusy),
            Some(PostHoldCode::ConnectionsBusy),
        ]
    );
    assert_eq!(after, None);
}
