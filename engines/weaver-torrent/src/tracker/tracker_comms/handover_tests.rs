// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! When a tracker hears a torrent whose route moved or was out, read from
//! the times it is asked at, under a paused clock.

use std::sync::Arc;
use std::time::Duration;

use futures::{FutureExt, StreamExt};
use parking_lot::Mutex;
use tokio::sync::watch;
use tokio::time::Instant;

use super::protocol::{AnnounceAsk, TrackerProtocol};
use super::tests::{ManualStats, identity, live, no_vote, op, v1_hash};
use super::{
    Announced, Leg, RETRY_DELAY_MIN, StoppedAnnounces, ToldPorts, TrackerComms, TrackerKind,
    TrackerProtocols, TrackerRequestEvent, TrackerSetup, TrackerStatus, retry_delay,
};
use crate::Identity;

const INTERVAL: Duration = Duration::from_secs(1800);
const MIN_INTERVAL: Duration = Duration::from_secs(600);
const MINUTE: Duration = Duration::from_secs(60);

type Heard = (Instant, Option<TrackerRequestEvent>, Option<u16>);

// A tracker that refuses the first announces it is sent and accepts the
// rest, with the time, event and port of each.
struct Tracker {
    kind: TrackerKind,
    refusals: Mutex<usize>,
    heard: watch::Sender<Vec<Heard>>,
}

impl Tracker {
    fn refusing(refusals: usize) -> Arc<Self> {
        Self::of(TrackerKind::Http, refusals)
    }

    fn of(kind: TrackerKind, refusals: usize) -> Arc<Self> {
        Arc::new(Self {
            kind,
            refusals: Mutex::new(refusals),
            heard: watch::channel(Vec::new()).0,
        })
    }

    // The announce after the first `count`.
    async fn after(&self, count: usize) -> Heard {
        let mut heard = self.heard.subscribe();
        heard.wait_for(|heard| heard.len() > count).await.unwrap()[count]
    }

    fn count(&self) -> usize {
        self.heard.borrow().len()
    }
}

impl TrackerProtocol for Tracker {
    fn kind(&self) -> TrackerKind {
        self.kind
    }

    fn announce<'a>(
        &'a self,
        ask: AnnounceAsk<'a>,
    ) -> futures::future::BoxFuture<'a, anyhow::Result<Announced>> {
        let event = ask.events.over(Leg::Unbound);
        let port = ask.ports.borrow().v4;
        self.heard
            .send_modify(|heard| heard.push((Instant::now(), event.flatten(), port)));
        let mut refusals = self.refusals.lock();
        if *refusals > 0 {
            *refusals -= 1;
            return futures::future::ready(Err(anyhow::anyhow!("no answer"))).boxed();
        }
        let announced = Announced {
            peers: Vec::new(),
            interval: INTERVAL,
            min_interval: MIN_INTERVAL,
            seeders: None,
            leechers: None,
            downloaded: None,
            warning: None,
            seen_as: None,
            body_len: None,
            accepted: Default::default(),
        };
        let answers = event.map(|event| (Leg::Unbound, event, Ok(announced)));
        futures::future::ready(super::merged(answers)).boxed()
    }
}

// The announces of a torrent in one session.
struct Run {
    status: TrackerStatus,
    task: tokio::task::JoinHandle<()>,
}

fn run(tracker: &Arc<Tracker>, identity: &Identity, port: u16) -> Run {
    let protocol = Arc::clone(tracker) as Arc<dyn TrackerProtocol>;
    let stats = Arc::new(ManualStats {
        stats: Mutex::new(live(0, 90, false)),
        completed: watch::channel(false).0,
    });
    let mut task = TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: v1_hash(),
        identity: identity.clone(),
        tiers: op(vec![vec!["http://tracker.test/announce".parse().unwrap()]]),
        stats: Box::new(stats),
        force_interval: None,
        listen_port: watch::channel(ToldPorts::both(Some(port))).1,
        vote: no_vote(),
        protocols: TrackerProtocols::from_rows(vec![(weaver_model::UrlScheme::Http, protocol)]),
        stopped: StoppedAnnounces::default(),
        counts: Default::default(),
    });
    Run {
        status: task.status,
        task: tokio::spawn(async move { while task.peers.next().await.is_some() {} }),
    }
}

impl Run {
    // The torrent leaves the session, to go on in another.
    async fn hand_over(self, identity: &Identity) {
        let announcing = &identity.announcing;
        let leave = announcing.leaving();
        let from = Default::default();
        assert!(
            self.status
                .hand_over(announcing, leave, identity.peer_id, from)
        );
        self.end().await;
    }

    async fn end(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

// The run has nothing to do before its next timer.
async fn idle() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

// Out for less than the tracker's interval, however often: one announce at
// the time the tracker set, no `started`.
#[tokio::test(start_paused = true)]
async fn a_route_that_flaps_brings_no_announce_forward() {
    let (tracker, identity) = (Tracker::refusing(0), identity());
    let mut now = run(&tracker, &identity, 6881);
    let (began, event, _) = tracker.after(0).await;
    assert_eq!(event, Some(TrackerRequestEvent::Started));
    idle().await;
    for _ in 0..5 {
        now.hand_over(&identity).await;
        tokio::time::advance(MINUTE).await;
        now = run(&tracker, &identity, 6881);
        idle().await;
        assert_eq!(tracker.count(), 1);
    }
    let (at, event, _) = tracker.after(1).await;
    assert_eq!((at - began, event), (INTERVAL, None));
    now.end().await;
}

// Out past the tracker's time: announced to at once, still no start.
#[tokio::test(start_paused = true)]
async fn an_outage_past_the_interval_announces_as_it_ends() {
    let (tracker, identity) = (Tracker::refusing(0), identity());
    let first = run(&tracker, &identity, 6881);
    tracker.after(0).await;
    idle().await;
    first.hand_over(&identity).await;
    tokio::time::advance(INTERVAL + MINUTE).await;
    let back = Instant::now();
    let second = run(&tracker, &identity, 6881);
    let (at, event, _) = tracker.after(1).await;
    assert_eq!((at, event), (back, None));
    second.end().await;
}

// A move whose session listens on another port tells the tracker of it at
// the time the tracker set, and once.
#[tokio::test(start_paused = true)]
async fn a_move_to_another_port_is_told_at_the_trackers_time() {
    let (tracker, identity) = (Tracker::refusing(0), identity());
    let first = run(&tracker, &identity, 6881);
    let (began, ..) = tracker.after(0).await;
    idle().await;
    first.hand_over(&identity).await;
    let second = run(&tracker, &identity, 6999);
    let (at, event, port) = tracker.after(1).await;
    assert_eq!((at - began, event, port), (INTERVAL, None, Some(6999)));
    let (next, ..) = tracker.after(2).await;
    assert_eq!(next - at, INTERVAL);
    second.end().await;
}

// A tracker that fails waits out its back-off over the change of session,
// and the next failure waits longer, as in one session.
#[tokio::test(start_paused = true)]
async fn a_failing_trackers_back_off_goes_on_over_a_move() {
    let (tracker, identity) = (Tracker::refusing(3), identity());
    let first = run(&tracker, &identity, 6881);
    let (second_try, ..) = tracker.after(1).await;
    idle().await;
    first.hand_over(&identity).await;
    let second = run(&tracker, &identity, 6881);
    let (third, event, _) = tracker.after(2).await;
    assert_eq!(third - second_try, retry_delay(2, Duration::ZERO));
    // None has accepted `started` yet.
    assert_eq!(event, Some(TrackerRequestEvent::Started));
    let (fourth, ..) = tracker.after(3).await;
    assert_eq!(fourth - third, retry_delay(3, Duration::ZERO));
    assert!(retry_delay(3, Duration::ZERO) > Duration::from_secs(RETRY_DELAY_MIN));
    second.end().await;
}

// A start is no going on: it asks at once, whatever was left to wait.
#[tokio::test(start_paused = true)]
async fn a_start_after_an_outage_waits_for_nothing() {
    let (tracker, identity) = (Tracker::refusing(0), identity());
    let first = run(&tracker, &identity, 6881);
    tracker.after(0).await;
    idle().await;
    first.hand_over(&identity).await;
    identity.announcing.forget();
    let back = Instant::now();
    let second = run(&tracker, &identity, 6881);
    let (at, event, _) = tracker.after(1).await;
    assert_eq!((at, event), (back, Some(TrackerRequestEvent::Started)));
    second.end().await;
}

// A WebSocket tracker lost the torrent with its old socket: it is asked as
// soon as its `min interval` lets it be, not at its next time.
#[tokio::test(start_paused = true)]
async fn a_websocket_tracker_is_asked_once_its_min_interval_is_past() {
    let (tracker, identity) = (Tracker::of(TrackerKind::WebSocket, 0), identity());
    let first = run(&tracker, &identity, 6881);
    let (began, ..) = tracker.after(0).await;
    idle().await;
    first.hand_over(&identity).await;
    let second = run(&tracker, &identity, 6881);
    let (at, event, _) = tracker.after(1).await;
    assert_eq!((at - began, event), (MIN_INTERVAL, None));
    second.end().await;
}

// Asked for before the torrent announces in its new session, a tracker is
// asked as it begins to.
#[tokio::test(start_paused = true)]
async fn an_announce_asked_for_before_the_run_goes_on_is_not_lost() {
    let (tracker, identity) = (Tracker::refusing(0), identity());
    let first = run(&tracker, &identity, 6881);
    tracker.after(0).await;
    idle().await;
    first.hand_over(&identity).await;
    identity.announcing.ask_now(None);
    let back = Instant::now();
    let second = run(&tracker, &identity, 6881);
    let (at, event, _) = tracker.after(1).await;
    assert_eq!((at, event), (back, None));
    second.end().await;
}
