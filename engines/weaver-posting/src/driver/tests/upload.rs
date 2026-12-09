// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Posting under an egress's upload policy: what the lanes send is charged
// to the egress, and a hold stops new articles without cutting one in
// flight.

use weaver_nntp::upload::{UploadChange, UploadGrant, UploadHold, UploadHoldCode, UploadPolicy};

use super::*;
use crate::holds::{PostHold, PostHoldCode};

const EGRESS: &str = "Home";

#[derive(Default)]
struct Told {
    charged: u64,
    lanes: i64,
    // Hold for the quota once this much is charged.
    soft: Option<u64>,
    zero: bool,
    // The egress's rate granted, in bytes a second; none is no limit.
    rate: Option<u64>,
}

// A revision and the wakers of the futures waiting for it to move.
#[derive(Default)]
struct Ring {
    revision: u64,
    waiting: Vec<std::task::Waker>,
}

// An egress policy whose holds the test sets, and rings.
struct TestPolicy {
    told: Mutex<Told>,
    ring: Arc<Mutex<Ring>>,
}

impl TestPolicy {
    fn new(told: Told) -> Arc<Self> {
        Arc::new(Self {
            told: Mutex::new(told),
            ring: Arc::default(),
        })
    }

    fn told(&self) -> MutexGuard<'_, Told> {
        self.told.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Change what the policy answers, and ring the lanes that wait on it.
    fn change(&self, change: impl FnOnce(&mut Told)) {
        change(&mut self.told());
        let mut ring = self.ring.lock().unwrap_or_else(PoisonError::into_inner);
        ring.revision += 1;
        for waker in ring.waiting.drain(..) {
            waker.wake();
        }
    }
}

impl UploadPolicy for TestPolicy {
    fn admit(&self, _egress: u32) -> Result<UploadGrant, UploadHold> {
        let told = self.told();
        let hold = |code| UploadHold {
            code,
            egress: EGRESS.into(),
        };
        if told.zero {
            return Err(hold(UploadHoldCode::LimitZero));
        }
        if told.soft.is_some_and(|soft| told.charged >= soft) {
            return Err(hold(UploadHoldCode::Quota));
        }
        Ok(UploadGrant {
            egress: told.rate,
            global: None,
        })
    }

    fn charge(&self, _egress: u32, bytes: u64) {
        self.told().charged += bytes;
    }

    fn lane(&self, _egress: u32, opened: bool) {
        self.told().lanes += if opened { 1 } else { -1 };
    }

    fn changes(&self) -> UploadChange {
        let ring = self.ring.clone();
        let seen = ring.lock().unwrap_or_else(PoisonError::into_inner).revision;
        Box::pin(std::future::poll_fn(move |context| {
            let mut ring = ring.lock().unwrap_or_else(PoisonError::into_inner);
            if ring.revision != seen {
                return std::task::Poll::Ready(());
            }
            ring.waiting.push(context.waker().clone());
            std::task::Poll::Pending
        }))
    }
}

// What the lanes sent beside the articles' own bytes: each POST line, each
// article's terminator and each STAT line. No HEAD is asked while every
// STAT finds its article.
fn command_bytes(state: &ServerState) -> u64 {
    let stats: u64 = state
        .events
        .iter()
        .map(|event| match event {
            Event::Stat { id, found } => {
                assert!(found, "a STAT missed: a HEAD followed it");
                format!("STAT <{id}>\r\n").len() as u64
            }
            _ => 0,
        })
        .sum();
    state.offers() as u64 * b"POST\r\n".len() as u64 + state.articles as u64 * 3 + stats
}

fn harness(policy: &Arc<TestPolicy>, script: Script) -> Harness {
    let server = Server::start(script);
    let dialer = RouteDialer::direct_for_tests();
    dialer.egress_controls.set_upload_policy(policy.clone());
    let client = pool_client(server.port, 1, dialer, None);
    Harness::with(server, client)
}

// Plan 21.5 test 4, as the driver sees it: every byte posted is charged to
// the egress once, with the POST and STAT lines and the terminators sent
// beside the articles, and the lane's place on it is given back at the end.
#[test]
fn what_the_lanes_post_is_charged_to_their_egress() {
    let policy = TestPolicy::new(Told::default());
    let files = make_files(&[40_000, 3 * 65_536]);
    let harness = harness(&policy, Script::default());
    harness.run(&job(&files, 1)).expect("the job is delivered");
    let posted = harness.progress.bytes_posted.load(Ordering::SeqCst);
    assert!(posted > 0);
    let commands = command_bytes(&harness.server.lock());
    assert!(commands > 0);
    assert_eq!(policy.told().charged, posted + commands);
    drop(harness);
    assert_eq!(policy.told().lanes, 0);
}

// Plan 21.5 test 5: the soft cap crossed by the first article holds the
// job. That article finishes; no new one starts; the hold names the egress;
// no checkpoint is written while held; a quota reset lets it go on.
#[test]
fn a_quota_crossed_mid_job_holds_new_articles_until_reset() {
    let policy = TestPolicy::new(Told {
        soft: Some(1),
        ..Told::default()
    });
    let files = make_files(&[4 * 65_536]);
    let harness = harness(&policy, Script::default());
    let mut job = job(&files, 1);
    job.check = false;
    let saves = AtomicUsize::new(0);
    let sink = |_checkpoint: PostCheckpoint| {
        saves.fetch_add(1, Ordering::SeqCst);
        Ok(())
    };
    let lanes = PoolLanes::new(&harness.client, ServerId(0));
    std::thread::scope(|scope| {
        let run = scope.spawn(|| {
            post_files_resumable(
                &job,
                &lanes,
                &harness.clock,
                &harness.buffer,
                &harness.progress,
                &harness.cancel,
                PostResume {
                    sink: Some(&sink),
                    window: 64,
                    interval: Duration::from_secs(3_600),
                    ..PostResume::NONE
                },
            )
        });
        let hold = harness.progress.holds.wait_held();
        assert_eq!(
            hold,
            PostHold {
                code: PostHoldCode::UploadQuota,
                egress: Some(EGRESS.into()),
            }
        );
        assert_eq!(harness.server.lock().articles().len(), 1);
        assert_eq!(harness.progress.parts_posted.load(Ordering::SeqCst), 1);
        let saved = saves.load(Ordering::SeqCst);
        // Rung while still over the cap: still held, nothing more sent and
        // nothing saved.
        policy.change(|_| {});
        assert_eq!(harness.progress.holds.wait_held(), hold);
        assert_eq!(harness.server.lock().articles().len(), 1);
        assert_eq!(saves.load(Ordering::SeqCst), saved);

        policy.change(|told| told.soft = None);
        run.join().unwrap().expect("the job is delivered");
    });
    assert_eq!(harness.server.lock().articles().len(), 4);
    assert_eq!(harness.progress.holds.current(), None);
    assert_eq!(
        policy.told().charged,
        harness.progress.bytes_posted.load(Ordering::SeqCst)
            + command_bytes(&harness.server.lock())
    );
}

// A hold met with a lane in hand gives the lane back: while the job is held
// no lane is open on the egress and none holds a connection of the server.
// A limits change that lifts it wakes the worker, a lane is dialled again,
// and the held article goes out once.
#[test]
fn a_held_worker_gives_its_lane_back_and_posts_once_lifted() {
    let policy = TestPolicy::new(Told {
        soft: Some(1),
        ..Told::default()
    });
    let files = make_files(&[2 * 65_536]);
    let harness = harness(&policy, Script::default());
    let mut job = job(&files, 1);
    job.check = false;
    std::thread::scope(|scope| {
        let run = scope.spawn(|| harness.run(&job));
        assert_eq!(
            harness.progress.holds.wait_held(),
            PostHold {
                code: PostHoldCode::UploadQuota,
                egress: Some(EGRESS.into()),
            }
        );
        assert_eq!(policy.told().lanes, 0);
        assert_eq!(harness.client.pool().post_lanes_held(ServerId(0)), 0);
        {
            let state = harness.server.lock();
            assert_eq!(state.articles().len(), 1);
            assert_eq!(state.connections, 1);
        }
        policy.change(|told| told.soft = None);
        run.join().unwrap().expect("the job is delivered");
    });
    let state = harness.server.lock();
    assert_eq!(state.connections, 2, "a lane is dialled again");
    let articles = state.articles();
    assert_eq!(articles.len(), 2);
    assert_ne!(articles[0].3, articles[1].3, "each part goes out once");
    assert_eq!(state.offers(), 2);
    assert_eq!(harness.progress.holds.current(), None);
}

// A stop ends an article write held to its egress's rate: the job ends at
// once, the article is not recorded, and its lane is dropped.
#[test]
fn a_cancel_ends_an_article_write_held_to_its_rate() {
    let policy = TestPolicy::new(Told {
        // A byte a second: the article's first write waits for days.
        rate: Some(1),
        ..Told::default()
    });
    let files = make_files(&[65_536]);
    let harness = harness(&policy, Script::default());
    let job = job(&files, 1);
    std::thread::scope(|scope| {
        let run = scope.spawn(|| harness.run(&job));
        drop(harness.server.wait_until(|state| state.offers() == 1));
        harness.cancel.cancel();
        assert!(matches!(run.join().unwrap(), Err(PostJobError::Cancelled)));
    });
    assert!(harness.server.lock().articles().is_empty());
    assert_eq!(harness.progress.parts_posted.load(Ordering::SeqCst), 0);
    drop(harness);
    assert_eq!(policy.told().lanes, 0);
}

// A limit of zero holds the job before its first article, and lifting it
// lets the job run.
#[test]
fn a_zero_limit_holds_until_lifted() {
    let policy = TestPolicy::new(Told {
        zero: true,
        ..Told::default()
    });
    let files = make_files(&[2 * 65_536]);
    let harness = harness(&policy, Script::default());
    let job = job(&files, 1);
    std::thread::scope(|scope| {
        let run = scope.spawn(|| harness.run(&job));
        assert_eq!(
            harness.progress.holds.wait_held(),
            PostHold {
                code: PostHoldCode::UploadLimitZero,
                egress: Some(EGRESS.into()),
            }
        );
        assert_eq!(harness.server.lock().offers(), 0);
        policy.change(|told| told.zero = false);
        run.join().unwrap().expect("the job is delivered");
    });
    assert_eq!(harness.server.lock().articles().len(), 2);
}

// A posting route with no leg up holds the job, naming no egress; when a
// leg comes back the lane dials and the job runs.
#[test]
fn a_posting_route_with_no_leg_up_holds_the_job_until_a_leg_is_back() {
    let runtime = runtime();
    let files = make_files(&[50_000]);
    let server = Server::start(Script::default());
    let (download, _) = scripted_route(&runtime, vec![1]);
    let (post, post_route) = scripted_route(&runtime, vec![0]);
    let client = pool_client(server.port, 1, download, Some(post));
    let harness = Harness::with(server, client);
    let job = job(&files, 1);
    std::thread::scope(|scope| {
        let running = scope.spawn(|| harness.run(&job));
        assert_eq!(
            harness.progress.holds.wait_held(),
            PostHold {
                code: PostHoldCode::RouteDown,
                egress: None,
            }
        );
        assert_eq!(harness.server.lock().connections, 0);
        assert_eq!(post_route.dials(), 0);
        post_route.set_targets(vec![1]);
        running.join().unwrap().expect("the job is delivered");
    });
    assert_eq!(harness.progress.holds.current(), None);
}

// A held job, waiting with no lane, stops when cancelled; its hold goes with
// it and nothing is offered.
#[test]
fn a_held_job_stops_on_cancel() {
    let policy = TestPolicy::new(Told {
        zero: true,
        ..Told::default()
    });
    let files = make_files(&[65_536]);
    let harness = harness(&policy, Script::default());
    let job = job(&files, 1);
    std::thread::scope(|scope| {
        let run = scope.spawn(|| harness.run(&job));
        harness.progress.holds.wait_held();
        assert_eq!(policy.told().lanes, 0);
        assert_eq!(harness.client.pool().post_lanes_held(ServerId(0)), 0);
        harness.cancel.cancel();
        assert!(matches!(run.join().unwrap(), Err(PostJobError::Cancelled)));
    });
    assert_eq!(harness.server.lock().offers(), 0);
    harness.progress.holds.wait_released();
    assert_eq!(harness.progress.holds.current(), None);
}
