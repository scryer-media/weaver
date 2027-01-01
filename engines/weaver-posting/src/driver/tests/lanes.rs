// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// When a post holds its lanes and when it gives them back: the job, not a
// worker, decides it has nothing to send; a lane that is open takes work
// before another is dialled. The clock moves only while every thread of the
// run waits on it, so each dial and give-back happens at a time the test
// names.

use std::collections::VecDeque;

use weaver_nntp::pool::RouteStatus;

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

// Every permit held, some by work other than the job's own lanes.
fn full(recalled: bool) -> NoLane {
    NoLane::Full {
        recalled,
        by_others: true,
        servers: vec![ServerId(0)],
    }
}

// Every permit held by the job's own lanes, opening or open.
fn full_of_own_lanes() -> NoLane {
    NoLane::Full {
        recalled: false,
        by_others: false,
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

// A server that gives no lane for now holds the job as busy; one the pool
// holds off after errors (a greeting fault among them), as backing off, as
// the job's own backoff does; a route with no leg up, and nothing to wait on
// for it, as route down.
#[test]
fn every_wait_for_a_lane_reports_its_code() {
    let (asked, _) = holds_through(vec![NoLane::Busy]);
    assert_eq!(asked, vec![None, Some(PostHoldCode::ServerBusy)]);
    let (asked, _) = holds_through(vec![NoLane::HeldOff, NoLane::HeldOff]);
    let backing_off = Some(PostHoldCode::ServerBackingOff);
    assert_eq!(asked, vec![None, backing_off, backing_off]);
    let (asked, _) = holds_through(vec![NoLane::RouteDown]);
    assert_eq!(asked, vec![None, Some(PostHoldCode::RouteDown)]);
}

// A server whose permits only the job's own lanes hold is not reported as
// connections all taken: the wait shows nothing new, and the hold the lanes
// had before stays.
#[test]
fn a_server_full_of_the_jobs_own_lanes_keeps_the_hold_it_had() {
    let (asked, after) = holds_through(vec![full_of_own_lanes(), full_of_own_lanes()]);
    assert_eq!(asked, vec![None, None, None]);
    assert_eq!(after, None);
    let (asked, after) = holds_through(vec![
        NoLane::RouteDown,
        full_of_own_lanes(),
        NoLane::Busy,
        full_of_own_lanes(),
    ]);
    let down = Some(PostHoldCode::RouteDown);
    let busy = Some(PostHoldCode::ServerBusy);
    assert_eq!(asked, vec![None, down, down, busy, busy]);
    assert_eq!(after, None, "cleared once the article is sent");
}

// The live sequence of a posting route whose tunnel went down, as the pool
// answers a posting lane at each moment: the job's own lane dialling while
// the route still counts as up; the route's probe holding its one socket and
// the server's one permit; the route with no leg up; the route back. Each
// answer is the hold the job shows, and a permit held by a download is
// connections all taken.
#[test]
fn the_pool_answers_each_moment_of_a_route_going_down_with_its_hold() {
    let runtime = runtime();
    let (download, _) = scripted_route(&runtime, vec![1]);
    let (post, post_route) = scripted_route(&runtime, vec![1]);
    // Nothing is dialled: every answer comes before a dial.
    let client = pool_client(9, 1, download, Some(post));
    let pool = client.pool();
    let lanes = PoolLanes::new(&client, ServerId(0));
    let stop = StopSignal::new();

    // The job's own lane holds the one permit, dialling.
    let own = pool.hold_post_lane_for_test(ServerId(0)).unwrap();
    assert!(matches!(
        lanes.acquire(&stop),
        Err(NoLane::Full {
            by_others: false,
            ..
        })
    ));
    // The route cools: down, whoever holds the permit.
    post_route.set_targets(vec![0]);
    assert_eq!(
        pool.route_status(ServerId(0), RouteRole::Post),
        RouteStatus::Down
    );
    assert!(matches!(lanes.acquire(&stop), Err(NoLane::RouteDown)));
    drop(own);
    assert!(matches!(lanes.acquire(&stop), Err(NoLane::RouteDown)));

    // The leg comes back for its probe, which holds the permit and socket.
    post_route.set_targets(vec![1]);
    let probe = pool
        .hold_route_probe_for_test(ServerId(0), RouteRole::Post)
        .unwrap();
    assert_eq!(
        pool.route_status(ServerId(0), RouteRole::Post),
        RouteStatus::Probing
    );
    assert!(matches!(lanes.acquire(&stop), Err(NoLane::RouteDown)));
    // The wait for the route ends when the probe gives its socket back.
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| lanes.wait_route_up(&stop));
        drop(probe);
        assert!(waiting.join().unwrap());
    });
    assert_eq!(
        pool.route_status(ServerId(0), RouteRole::Post),
        RouteStatus::Up
    );

    // A download holds the permit: connections all taken.
    let download_lane = pool.hold_download_lane_for_test(ServerId(0)).unwrap();
    assert!(matches!(
        lanes.acquire(&stop),
        Err(NoLane::Full {
            by_others: true,
            ..
        })
    ));
    assert!(pool.permit_held_by_other_work(ServerId(0)));
    drop(download_lane);
    assert!(!pool.permit_held_by_other_work(ServerId(0)));
}

// A lane asked only of the servers not backing off, whose routes are all
// down, holds the job as the route down until the server backing off may be
// dialled again, and is then dialled from it: the route's wait does not hide
// a server that could post.
#[test]
fn a_route_down_beside_a_server_backing_off_waits_for_the_backoff() {
    struct TwoServers<'a> {
        inner: PoolLanes<'a>,
        asked: Mutex<Vec<Vec<ServerId>>>,
    }
    impl PostingLanes for TwoServers<'_> {
        fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
            self.asked
                .lock()
                .unwrap()
                .push(vec![ServerId(0), ServerId(1)]);
            self.inner.acquire(stop)
        }
        fn servers(&self) -> Vec<ServerId> {
            vec![ServerId(0), ServerId(1)]
        }
        fn acquire_from(
            &self,
            servers: &[ServerId],
            stop: &StopSignal,
        ) -> Result<BlockingPostLane, NoLane> {
            self.asked.lock().unwrap().push(servers.to_vec());
            // Server 1's route is down.
            if servers == [ServerId(1)] {
                return Err(NoLane::RouteDown);
            }
            self.inner.acquire(stop)
        }
        fn wait_route_up(&self, _: &StopSignal) -> bool {
            panic!("the route's wait would miss the end of the backoff")
        }
        fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool {
            self.inner.wait_for_room(error, stop)
        }
    }
    let files = make_files(&[50_000]);
    // The first offer is lost: server 0 backs off for a second.
    let harness = Harness::new(
        Script {
            hang_offers: [1].into_iter().collect(),
            ..Script::default()
        },
        1,
    );
    let mut job = job(&files, 1);
    job.check = false;
    let lanes = TwoServers {
        inner: PoolLanes::new(&harness.client, ServerId(0)),
        asked: Mutex::new(Vec::new()),
    };
    let reads = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        let mut reads = Vec::new();
        while let Some(at) = harness.clock.wait_quiet(threads(&job)) {
            reads.push((at, harness.progress.holds.current().map(|hold| hold.code)));
            harness.clock.advance_to(at);
        }
        running.join().unwrap().expect("the job is delivered");
        reads
    });
    assert_eq!(reads, vec![(REDIAL_FIRST, Some(PostHoldCode::RouteDown))]);
    assert_eq!(
        lanes.asked.into_inner().unwrap(),
        vec![
            vec![ServerId(0), ServerId(1)],
            vec![ServerId(1)],
            vec![ServerId(0), ServerId(1)],
        ]
    );
    assert_eq!(harness.progress.holds.current(), None);
    assert_eq!(harness.server.lock().articles().len(), 1);
}

// A lane whose route reported the stream aborted under it, and then lost
// its offer, is booked as a route loss: the server does not back off, the
// job is not held for it, and the article goes again on the next lane at
// once. The same loss on a lane whose route stands backs the server off.
#[test]
fn a_lost_offer_on_a_lost_route_does_not_back_the_server_off() {
    struct LostRoutes<'a> {
        inner: PoolLanes<'a>,
        clock: &'a ManualClock,
        lost: bool,
        dials: Mutex<Vec<Duration>>,
    }
    impl PostingLanes for LostRoutes<'_> {
        fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
            let mut lane = self.inner.acquire(stop)?;
            self.dials.lock().unwrap().push(self.clock.now());
            if self.lost {
                lane.lose_route_for_test();
            }
            Ok(lane)
        }
        fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool {
            self.inner.wait_for_room(error, stop)
        }
    }
    for lost in [true, false] {
        let files = make_files(&[50_000]);
        let harness = Harness::new(
            Script {
                hang_offers: [1].into_iter().collect(),
                ..Script::default()
            },
            1,
        );
        let mut job = job(&files, 1);
        job.check = false;
        let lanes = LostRoutes {
            inner: PoolLanes::new(&harness.client, ServerId(0)),
            clock: &harness.clock,
            lost,
            dials: Mutex::new(Vec::new()),
        };
        let reads = std::thread::scope(|scope| {
            let running = scope.spawn(|| {
                let result = harness.run_on(&job, &lanes);
                harness.clock.finish();
                result
            });
            let mut reads = Vec::new();
            while let Some(at) = harness.clock.wait_quiet(threads(&job)) {
                reads.push((at, harness.progress.holds.current().map(|hold| hold.code)));
                harness.clock.advance_to(at);
            }
            running.join().unwrap().expect("the job is delivered");
            reads
        });
        let dials = lanes.dials.into_inner().unwrap();
        if lost {
            assert_eq!(reads, vec![], "nothing waited on");
            assert_eq!(dials, secs(&[0, 0]));
        } else {
            assert_eq!(
                reads,
                vec![(REDIAL_FIRST, Some(PostHoldCode::ServerBackingOff))]
            );
            assert_eq!(dials, vec![Duration::ZERO, REDIAL_FIRST]);
        }
        assert_eq!(harness.server.lock().articles().len(), 1, "lost: {lost}");
    }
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

// Lanes whose first `failures` dials fail (no connection), each ask noted
// with the clock's time.
struct DialFailing<'a> {
    inner: PoolLanes<'a>,
    clock: &'a ManualClock,
    failures: Mutex<u32>,
    asked: Mutex<Vec<Duration>>,
}

impl PostingLanes for DialFailing<'_> {
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
        self.asked.lock().unwrap().push(self.clock.now());
        let mut failures = self.failures.lock().unwrap();
        if *failures > 0 {
            *failures -= 1;
            return Err(NoLane::DialFailed {
                servers: vec![ServerId(0)],
            });
        }
        drop(failures);
        self.inner.acquire(stop)
    }

    fn wait_for_room(&self, error: &NntpError, stop: &StopSignal) -> bool {
        self.inner.wait_for_room(error, stop)
    }
}

// The asks for a lane of a one-article job whose first `failures` dials
// fail, and the job's hold at each wait.
fn through_dial_failures(failures: u32) -> (Vec<Duration>, Vec<(Duration, Option<PostHoldCode>)>) {
    let files = make_files(&[50_000]);
    let harness = Harness::new(Script::default(), 1);
    let mut job = job(&files, 1);
    job.check = false;
    let lanes = DialFailing {
        inner: PoolLanes::new(&harness.client, ServerId(0)),
        clock: &harness.clock,
        failures: Mutex::new(failures),
        asked: Mutex::new(Vec::new()),
    };
    let reads = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        let mut reads = Vec::new();
        while let Some(at) = harness.clock.wait_quiet(threads(&job)) {
            reads.push((at, harness.progress.holds.current().map(|hold| hold.code)));
            harness.clock.advance_to(at);
        }
        running.join().unwrap().expect("the job is delivered");
        reads
    });
    assert_eq!(harness.server.lock().articles().len(), 1);
    assert_eq!(harness.progress.holds.current(), None);
    (lanes.asked.into_inner().unwrap(), reads)
}

// Failed dials back the server off as lost connections do: 1, 2, 4 ... s,
// to 60 s, with one timer, and the job is held as backing off.
#[test]
fn failed_dials_back_the_server_off_doubling_to_the_cap() {
    let (asked, reads) = through_dial_failures(8);
    assert_eq!(asked, secs(&[0, 1, 3, 7, 15, 31, 63, 123, 183]));
    assert_eq!(asked, dials_after_faults(9));
    assert!(
        reads
            .iter()
            .all(|(_, hold)| *hold == Some(PostHoldCode::ServerBackingOff)),
        "{reads:?}"
    );
    assert_eq!(reads.len(), 8, "one wait per failed dial");
}

// Dials that keep failing for `UNREACHABLE_AFTER` hold the job as the
// server unreachable from then on.
#[test]
fn dials_failing_past_the_unreachable_bound_hold_the_job_as_unreachable() {
    let (asked, reads) = through_dial_failures(11);
    assert_eq!(asked, dials_after_faults(12));
    let unreachable = UNREACHABLE_AFTER;
    for (at, hold) in &reads {
        let expected = if *at <= unreachable {
            PostHoldCode::ServerBackingOff
        } else {
            PostHoldCode::ServerUnreachable
        };
        assert_eq!(*hold, Some(expected), "at {at:?}: {reads:?}");
    }
    assert!(reads.iter().any(|(at, _)| *at == unreachable));
    assert!(reads.iter().any(|(at, _)| *at > unreachable));
}

// A dial that fails, then a route with no leg up: the route's hold is shown,
// not the backoff's.
#[test]
fn a_route_down_after_a_failed_dial_shows_the_route() {
    let (asked, _) = holds_through(vec![
        NoLane::DialFailed {
            servers: vec![ServerId(0)],
        },
        NoLane::RouteDown,
    ]);
    assert_eq!(
        asked,
        vec![
            None,
            Some(PostHoldCode::ServerBackingOff),
            Some(PostHoldCode::RouteDown),
        ]
    );
}

// Lanes from a client's first two servers, in order: what `LiveLanes` does
// in the server, with a server that refuses the job answered at once.
struct TwoServers<'a> {
    client: &'a NntpClient,
}

impl PostingLanes for TwoServers<'_> {
    fn acquire(&self, stop: &StopSignal) -> Result<BlockingPostLane, NoLane> {
        self.acquire_from(&[ServerId(0), ServerId(1)], stop)
    }

    fn servers(&self) -> Vec<ServerId> {
        vec![ServerId(0), ServerId(1)]
    }

    fn stable_ids(&self) -> Vec<(ServerId, weaver_nntp::transfer::StableServerId)> {
        self.servers()
            .into_iter()
            .flat_map(|server| PoolLanes::new(self.client, server).stable_ids())
            .collect()
    }

    fn acquire_from(
        &self,
        servers: &[ServerId],
        stop: &StopSignal,
    ) -> Result<BlockingPostLane, NoLane> {
        let mut last = NoLane::Busy;
        for &server in servers {
            match PoolLanes::new(self.client, server).acquire(stop) {
                Ok(lane) => return Ok(lane),
                Err(stop @ NoLane::Stop { .. }) => return Err(stop),
                Err(other) => last = other,
            }
        }
        Err(last)
    }

    fn wait_for_room(&self, _: &NntpError, _: &StopSignal) -> bool {
        false
    }
}

// A client of two scripted servers. A server whose script asks a login is
// given its username with a wrong password, so it refuses the login.
fn two_servers(first: Script, second: Script) -> (Server, Server, NntpClient) {
    let wrong = |script: &Script| {
        script
            .login
            .as_ref()
            .map(|(name, _)| (name.clone(), "wrong-password".to_owned()))
    };
    let logins = [wrong(&first), wrong(&second)];
    let first = Server::start(first);
    let second = Server::start(second);
    let server = |port, stable_id| weaver_nntp::pool_fixtures::FixtureServer {
        port,
        stable_id,
        max_connections: 2,
        download: RouteDialer::direct_for_tests(),
        post: None,
        posting_allowed: true,
    };
    let [first_login, second_login] = logins;
    let client = weaver_nntp::pool_fixtures::pool_client_of_logins(vec![
        (server(first.port, 1), first_login),
        (server(second.port, 2), second_login),
    ]);
    (first, second, client)
}

// A server that refuses posting (440 on a live lane), or the account (at
// login), and refuses the one redial made with no lane of it left, is set
// aside: the article goes to the other server uncharged, and the refusing
// server is asked nothing more.
#[test]
fn a_refusing_server_is_set_aside_and_the_other_posts() {
    let refusing = [
        Script {
            refuse_offers: true,
            ..Script::default()
        },
        Script {
            login: Some(("user".into(), "password".into())),
            ..Script::default()
        },
    ];
    for (case, script) in refusing.into_iter().enumerate() {
        let files = make_files(&[3 * 65_536]);
        let (refuser, poster, client) = two_servers(script, Script::default());
        let harness = Harness::with(poster, client);
        let job = job(&files, 1);
        let lanes = TwoServers {
            client: &harness.client,
        };
        let posted = harness
            .run_on(&job, &lanes)
            .unwrap_or_else(|error| panic!("case {case}: {error:?}"));
        assert_eq!(posted.files.len(), 1);
        let refused = refuser.lock();
        // With no lane of the job left on it, one redial decides; the
        // pool's own wait after a refused login answers it in the account
        // case.
        assert!(
            refused.offers() <= 2,
            "case {case}: one POST and its redial's"
        );
        assert!(refused.articles().is_empty(), "case {case}");
        assert!(refused.connections <= 2, "case {case}: one redial at most");
        // The account case is refused at its one login, before any POST.
        if case == 1 {
            assert_eq!(refused.logins, vec![false], "case {case}");
            assert_eq!(refused.offers(), 0, "case {case}");
        }
        let state = harness.server.lock();
        assert_eq!(state.articles().len(), 3, "case {case}");
        assert_eq!(
            harness.progress.reposts.load(Ordering::SeqCst),
            0,
            "case {case}: nothing charged"
        );
    }
}

// Every server refusing waits out the quiet time; every server refusing
// again once tried after it holds the job: as not permitted when each
// refused posting, as the account when one refused that.
#[test]
fn every_server_refusing_twice_stops_the_job_to_be_held() {
    let refuse = || Script {
        refuse_offers: true,
        ..Script::default()
    };
    let login = || Script {
        login: Some(("user".into(), "password".into())),
        ..Script::default()
    };
    for (first, second, expected) in [
        (refuse(), refuse(), ServerRefusal::NotPermitted),
        (login(), refuse(), ServerRefusal::Account),
    ] {
        let files = make_files(&[50_000]);
        let (first, second, client) = two_servers(first, second);
        let harness = Harness::with(second, client);
        let job = job(&files, 1);
        let lanes = TwoServers {
            client: &harness.client,
        };
        let quiet = weaver_nntp::plan_timing::timing().login_refusal_cooldown;
        let result = std::thread::scope(|scope| {
            let running = scope.spawn(|| {
                let result = harness.run_on(&job, &lanes);
                harness.clock.finish();
                result
            });
            // The pool's own wait after a refused login runs on real time:
            // ended here as the run's clock moves.
            while let Some(at) = harness.clock.wait_quiet(threads(&job)) {
                harness.client.lapse_login_refusal_for_test(ServerId(0));
                harness.clock.advance_to(at);
            }
            running.join().unwrap()
        });
        match result {
            Err(PostJobError::ServersRefused { refusal, .. }) => assert_eq!(refusal, expected),
            other => panic!("the job is held: {other:?}"),
        }
        assert_eq!(
            harness.clock.now(),
            quiet,
            "tried again once, after the quiet time"
        );
        assert!(first.lock().articles().is_empty());
        assert!(harness.server.lock().articles().is_empty());
        assert_eq!(harness.progress.bytes_posted.load(Ordering::SeqCst), 0);
    }
}

// Two servers that do not share articles: each check is asked of the
// server that took the article, so every one is found where it is, and
// nothing is posted twice. The second server takes nothing until the first
// holds two offers, and the first holds them until the second has taken the
// rest, so both take articles.
#[test]
fn each_check_goes_to_the_server_that_took_the_article() {
    let files = make_files(&[8 * 65_536]);
    let (first, second, client) = two_servers(
        Script {
            gate_offers: HashSet::from([1, 2]),
            ..Script::default()
        },
        Script {
            gate_offers: HashSet::from([1, 2]),
            ..Script::default()
        },
    );
    let harness = Harness::with(first, client);
    let job = job(&files, 4);
    let lanes = TwoServers {
        client: &harness.client,
    };
    let posted = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        drop(harness.server.wait_until(|state| state.offers() == 2));
        second.open_gate();
        drop(second.wait_until(|state| state.articles().len() == 6));
        harness.server.open_gate();
        harness.clock.run_quiet(threads(&job));
        running.join().unwrap()
    })
    .expect("the job is delivered");

    let ids: HashSet<String> = nzb_ids(&posted).concat().into_iter().collect();
    assert_eq!(ids.len(), 8);
    let mut stored = HashSet::new();
    for server in [&harness.server, &second] {
        let state = server.lock();
        for (_, _, id, _, kept) in state.articles() {
            assert!(kept);
            assert!(stored.insert(id.clone()), "{id} posted once");
            assert_eq!(state.stats(&id), vec![true], "{id} checked where it is");
        }
        let asked = state
            .events
            .iter()
            .filter(|event| matches!(event, Event::Stat { .. }))
            .count();
        assert_eq!(
            asked,
            state.articles().len(),
            "no check of another's article"
        );
    }
    assert_eq!(stored, ids);
    assert_eq!(harness.server.lock().articles().len(), 2);
    assert_eq!(harness.progress.reposts.load(Ordering::SeqCst), 0);
}

// Two servers that do not share articles, and a job stopped while the
// checks of both are owed: its checkpoint names the server each article
// went to, and the resumed run asks each check of that server alone. Every
// article is found where it is, none is posted again, and each is stored
// once.
#[test]
fn a_resumed_job_asks_each_owed_check_of_the_server_that_took_the_article() {
    let files = make_files(&[8 * 65_536]);
    let (first, second, client) = two_servers(
        Script {
            gate_offers: HashSet::from([1, 2]),
            ..Script::default()
        },
        Script {
            gate_offers: HashSet::from([1, 2]),
            ..Script::default()
        },
    );
    let harness = Harness::with(first, client);
    let mut job = job(&files, 4);
    job.check_delay = Duration::from_secs(60);
    let lanes = TwoServers {
        client: &harness.client,
    };
    let saved = Mutex::new(None::<PostCheckpoint>);
    let sink = |checkpoint: PostCheckpoint| {
        *saved.lock().unwrap() = Some(checkpoint);
        Ok(())
    };
    let owing = |saved: &Mutex<Option<PostCheckpoint>>| {
        saved
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |checkpoint| checkpoint.files[0].owed.len())
    };
    // The run, its save thread included, saved once every article is taken,
    // and stopped before any check is due.
    let stopped = std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = post_files_resumable(
                on_disk(&job),
                &lanes,
                &harness.clock,
                &harness.buffer,
                &harness.progress,
                &harness.cancel,
                PostResume {
                    sink: Some(&sink),
                    interval: Duration::from_secs(1),
                    ..PostResume::NONE
                },
            );
            harness.clock.finish();
            result
        });
        // The second server takes nothing until the first holds two offers,
        // and the first holds them until the second has taken the rest, so
        // both take articles however the lanes' threads are scheduled.
        drop(harness.server.wait_until(|state| state.offers() == 2));
        second.open_gate();
        drop(second.wait_until(|state| state.articles().len() == 6));
        harness.server.open_gate();
        loop {
            let next = harness.clock.wait_quiet(threads(&job) + 1);
            if owing(&saved) == 8 {
                harness.cancel.cancel();
                break;
            }
            let next = next.expect("a save or a check is due");
            assert!(next < job.check_delay, "no check is due before the stop");
            harness.clock.advance_to(next);
        }
        running.join().unwrap()
    });
    assert!(
        matches!(stopped, Err(PostJobError::Cancelled)),
        "{stopped:?}"
    );
    let prior = saved.lock().unwrap().take().unwrap();
    let mut servers: Vec<u32> = prior.files[0]
        .owed
        .iter()
        .map(|(_, stable)| stable.0)
        .collect();
    servers.sort_unstable();
    servers.dedup();
    assert_eq!(servers, vec![1, 2], "checks owed on both servers");
    for server in [&harness.server, &second] {
        assert!(
            server
                .lock()
                .events
                .iter()
                .all(|event| !matches!(event, Event::Stat { .. }))
        );
    }
    let offers = [harness.server.lock().offers(), second.lock().offers()];

    let clock = ManualClock::default();
    let progress = PostProgress::default();
    let cancel = PostCancel::new();
    let posted = drive(
        &clock,
        threads(&job),
        || {
            post_files_resumable(
                on_disk(&job),
                &lanes,
                &clock,
                &harness.buffer,
                &progress,
                &cancel,
                PostResume {
                    prior: Some(&prior),
                    ..PostResume::NONE
                },
            )
        },
        || {},
    )
    .expect("the resumed job is delivered");

    assert_eq!(
        [harness.server.lock().offers(), second.lock().offers()],
        offers,
        "nothing is posted again"
    );
    let ids: HashSet<String> = nzb_ids(&posted).concat().into_iter().collect();
    assert_eq!(ids.len(), 8);
    let mut stored = HashSet::new();
    for (server, stable) in [(&harness.server, 1), (&second, 2)] {
        let state = server.lock();
        let own: HashSet<String> = state
            .articles()
            .into_iter()
            .map(|(_, _, id, _, kept)| {
                assert!(kept);
                id
            })
            .collect();
        let owed: HashSet<String> = prior.files[0]
            .owed
            .iter()
            .filter(|(_, owner)| owner.0 == stable)
            .map(|&(part, _)| message_id(&job, 0, part, 0))
            .collect();
        assert_eq!(own, owed, "the checkpoint names who took each");
        for id in &own {
            assert!(stored.insert(id.clone()), "{id} stored once");
            assert_eq!(state.stats(id), vec![true], "{id} asked where it is");
        }
        for event in &state.events {
            if let Event::Stat { id, .. } = event {
                assert!(
                    own.contains(id),
                    "{id} asked of a server that did not take it"
                );
            }
        }
    }
    assert_eq!(stored, ids);
    assert_eq!(progress.reposts.load(Ordering::SeqCst), 0);
    assert_eq!(progress.parts_delivered.load(Ordering::SeqCst), 8);
}

// A resumed job whose checkpoint owes checks to a server the job no longer
// posts to: those articles are delivered unchecked, as at a switch of the
// lanes, and nothing is asked or posted.
#[test]
fn a_resumed_check_owed_to_a_server_no_longer_used_is_delivered_unchecked() {
    let files = make_files(&[3 * 65_536]);
    let (first, _second, client) = two_servers(Script::default(), Script::default());
    let harness = Harness::with(first, client);
    let job = job(&files, 1);
    // Only the first server (stable id 1) is used now; the second (2) took
    // parts 0 and 2.
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let prior = PostCheckpoint {
        staging: Vec::new(),
        files: vec![FileCheckpoint {
            delivered: DeliveredParts::new(3),
            exceptions: Vec::new(),
            first_accepted: Some(1_700_000_000),
            mark: 3,
            hashes: None,
            owed: vec![
                (0, weaver_nntp::transfer::StableServerId(2)),
                (2, weaver_nntp::transfer::StableServerId(2)),
            ],
        }],
        archive: None,
    };
    let middle = message_id(&job, 0, 1, 0);
    harness
        .server
        .lock()
        .store
        .insert(middle.clone(), (Vec::new(), 0));
    let posted = drive(
        &harness.clock,
        threads(&job),
        || {
            post_files_resumable(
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
        },
        || {},
    )
    .expect("the resumed job is delivered");

    let state = harness.server.lock();
    assert_eq!(state.offers(), 0, "nothing is posted again");
    // Only the part no server was named for is asked.
    assert_eq!(state.stats(&middle), vec![true]);
    let asked = state
        .events
        .iter()
        .filter(|event| matches!(event, Event::Stat { .. }))
        .count();
    assert_eq!(asked, 1);
    assert_eq!(posted.files[0].message_ids.len(), 3);
    assert_eq!(harness.progress.parts_delivered.load(Ordering::SeqCst), 3);
}

// The checks of a server that cannot be reached wait for it, the job held as
// that server's, and are never asked of the other server, even with the one
// lane of the job open on that other server; once it answers, every article
// is found and none is posted again.
#[test]
fn checks_wait_for_their_server_and_go_nowhere_else() {
    let files = make_files(&[3 * 65_536]);
    let (first, second, client) = two_servers(
        Script {
            stat_replies: vec![""; 3],
            ..Script::default()
        },
        Script::default(),
    );
    let harness = Harness::with(first, client);
    let job = job(&files, 1);
    let lanes = TwoServers {
        client: &harness.client,
    };
    let mut holds = HoldLog::default();
    harness
        .drive_on(&job, &lanes, || holds.note(&harness.progress))
        .expect("the job is delivered");

    assert!(
        holds.seen(PostHoldCode::ServerBackingOff).is_some(),
        "{:?}",
        holds.0
    );
    let state = harness.server.lock();
    let other = second.lock();
    assert!(state.script.stat_replies.is_empty());
    assert!(
        !state.articles().is_empty(),
        "the first server took the first"
    );
    assert_eq!(state.articles().len() + other.articles().len(), 3);
    for server in [&state, &other] {
        let own: HashSet<String> = server
            .articles()
            .into_iter()
            .map(|article| article.2)
            .collect();
        for id in &own {
            assert_eq!(server.stats(id), vec![true], "{id} found where it is");
        }
        for event in &server.events {
            if let Event::Stat { id, .. } = event {
                assert!(
                    own.contains(id),
                    "{id} asked of a server that did not take it"
                );
            }
        }
    }
    assert_eq!(harness.progress.reposts.load(Ordering::SeqCst), 0);
}

// A check entry, one per article sent and not yet found, stays small.
#[test]
fn a_check_entry_is_small() {
    assert_eq!(std::mem::size_of::<super::super::ledger::Check>(), 120);
}

// A check that falls due while articles are still to be sent goes out at
// the next batch boundary, before the next article.
#[test]
fn a_due_check_goes_before_the_next_article() {
    let files = make_files(&[3 * 65_536]);
    let harness = Harness::new(
        Script {
            gate_reply: Some(1),
            ..Script::default()
        },
        1,
    );
    let job = job(&files, 1);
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
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = run.post(&[0], vec![gated_reader(&job, &files, &gate)]);
            harness.clock.finish();
            result
        });
        // The first article's reply is held while the second is shipped.
        gate.let_through(2);
        gate.wait_at(2);
        drop(harness.server.wait_until(|state| {
            state
                .events
                .iter()
                .any(|event| matches!(event, Event::Held))
        }));
        harness.server.open_gate();
        gate.let_through(3);
        harness.clock.run_quiet(threads(&job));
        assert!(running.join().unwrap().is_ok());
    });
    let first = message_id(&job, 0, 0, 0);
    let second = message_id(&job, 0, 1, 0);
    let state = harness.server.lock();
    let checked = state
        .events
        .iter()
        .position(|event| matches!(event, Event::Stat { id, .. } if *id == first))
        .expect("the first article is checked");
    let sent = state
        .events
        .iter()
        .position(|event| matches!(event, Event::Article { id, .. } if *id == second))
        .expect("the second article is sent");
    assert!(checked < sent, "{:?}", state.events);
}

// Two servers, the first taking each connection and never greeting it:
// the articles go to the second while the first's dials still wait, none
// held by a worker that waits on a dial.
#[test]
fn articles_leave_a_server_that_never_greets() {
    let files = make_files(&[8 * 65_536]);
    let (silent, poster, client) = two_servers(
        Script {
            silent_greetings: 64,
            ..Script::default()
        },
        Script::default(),
    );
    let harness = Harness::with(poster, client);
    let mut job = job(&files, 4);
    job.check = false;
    let lanes = TwoServers {
        client: &harness.client,
    };
    let parts = FileParts::new(files.files[0].size, job.article_bytes)
        .unwrap()
        .count() as usize;
    std::thread::scope(|scope| {
        let running = scope.spawn(|| {
            let result = harness.run_on(&job, &lanes);
            harness.clock.finish();
            result
        });
        // Every article is on the second server while the first still holds
        // its dials unanswered.
        drop(
            harness
                .server
                .wait_until(|state| state.articles().len() == parts),
        );
        assert!(silent.lock().events.contains(&Event::Held));
        assert!(!silent.lock().events.contains(&Event::Released));
        silent.open_gate();
        let posted = running.join().unwrap().expect("the job is delivered");
        assert_eq!(nzb_ids(&posted).concat().len(), parts);
    });
    assert!(silent.lock().articles().is_empty());
}

// One of four lanes refused once (440) while the others post: the server is
// not set aside. Its live lanes post on, the refused article goes again
// once, and the job ends with no quiet time and nothing posted twice.
#[test]
fn one_lane_refused_once_leaves_the_server_working() {
    let files = make_files(&[12 * 65_536]);
    let parts = 12;
    let harness = Harness::new(
        Script {
            refused_offers: HashSet::from([3]),
            ..Script::default()
        },
        4,
    );
    let job = job(&files, 4);
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let mut holds = HoldLog::default();
    harness
        .drive_on(&job, &lanes, || holds.note(&harness.progress))
        .expect("the job is delivered");

    let quiet = weaver_nntp::plan_timing::timing().login_refusal_cooldown;
    assert!(harness.clock.now() < quiet, "{:?}", harness.clock.now());
    assert!(
        !holds.0.iter().any(|code| matches!(
            code,
            PostHoldCode::ServerRefused | PostHoldCode::PostingNotPermitted
        )),
        "{:?}",
        holds.0
    );
    let state = harness.server.lock();
    assert_eq!(state.offers(), parts + 1, "the refused one once more");
    assert_eq!(state.articles().len(), parts, "each article once");
}

// Every lane refused (440), and the redial made once none is left refused
// too: the server is set aside for the quiet time as before, and refusing
// once more after it stops the job.
#[test]
fn every_lane_and_the_redial_refused_sets_the_server_aside() {
    let files = make_files(&[8 * 65_536]);
    let harness = Harness::new(
        Script {
            refuse_offers: true,
            ..Script::default()
        },
        4,
    );
    let job = job(&files, 4);
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    let mut holds = HoldLog::default();
    let error = harness
        .drive_on(&job, &lanes, || holds.note(&harness.progress))
        .expect_err("the job stops");
    match error {
        PostJobError::ServersRefused { refusal, .. } => {
            assert_eq!(refusal, ServerRefusal::NotPermitted);
        }
        other => panic!("the job stops refused: {other:?}"),
    }
    let quiet = weaver_nntp::plan_timing::timing().login_refusal_cooldown;
    assert_eq!(harness.clock.now(), quiet);
    assert!(
        holds.0.contains(&PostHoldCode::PostingNotPermitted),
        "{:?}",
        holds.0
    );
    assert!(harness.server.lock().articles().is_empty());
}
