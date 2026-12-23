// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Which trackers on I2P of one tier are announced to, read from what those
//! trackers receive.

use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use futures::future::{join_all, select_all};
use parking_lot::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use url::Url;
use weaver_tunnel::i2p::B32Host;
use weaver_tunnel::pipe::{DialedStream, InboundListener};

use super::i2p_tests::{
    Counting, Driven, OnFakeI2p, compact, hash, heard_on_i2p, start_ruled, transport,
};
use super::tests::{ManualStats, http_listener, live, op, query_param, read_announce, respond};
use super::{AnnounceTiers, StoppedAnnounces, TrackerStatus};
use crate::core::net::{ClientShape, HttpClients, HttpTarget};
use crate::i2p::I2pTransport;
use crate::i2p::fake::{FakeEndpoint, FakeI2p};
use crate::network::I2pLeg;
use crate::peer_book::Endpoint;
use crate::session::Networks;

/// A tracker on the fake network, and what it hears on.
struct OnI2p {
    url: Url,
    listener: Box<dyn InboundListener>,
    _endpoint: Arc<FakeEndpoint>,
}

/// A torrent on I2P and the trackers on I2P it may announce to.
struct Scene {
    endpoint: Arc<FakeEndpoint>,
    i2p: Arc<I2pTransport>,
    trackers: Vec<OnI2p>,
    stats: Arc<ManualStats>,
    stopped: StoppedAnnounces,
    token: CancellationToken,
}

impl Scene {
    async fn new(trackers: u8) -> Self {
        let net = FakeI2p::default();
        let endpoint = net.endpoint(7);
        let mut on_i2p = Vec::new();
        for n in 0..trackers {
            let tracker = net.endpoint(20 + n);
            on_i2p.push(OnI2p {
                url: format!("http://{}/announce", tracker.hash().unwrap().b32_host())
                    .parse()
                    .unwrap(),
                listener: tracker.listen().await.unwrap(),
                _endpoint: tracker,
            });
        }
        Self {
            i2p: transport(&endpoint),
            endpoint,
            trackers: on_i2p,
            stats: Arc::new(ManualStats {
                stats: Mutex::new(live(0, 90, false)),
                completed: tokio::sync::watch::channel(false).0,
            }),
            stopped: StoppedAnnounces::default(),
            token: CancellationToken::new(),
        }
    }

    fn urls(&self) -> Vec<Url> {
        self.trackers.iter().map(|t| t.url.clone()).collect()
    }

    /// Announces to `tier`, one tier, as a torrent `private` or not does.
    async fn start(
        &self,
        tier: Vec<Url>,
        private: bool,
        clients: Arc<dyn HttpClients>,
    ) -> (Driven, TrackerStatus) {
        self.stats.stats.lock().private = private;
        start_ruled(
            one_tier(tier, private),
            clients,
            Some(&self.i2p),
            Arc::new(Counting::default()),
            &self.stats,
            &self.stopped,
            &self.token,
        )
        .await
    }

    fn clients(&self) -> Arc<dyn HttpClients> {
        Arc::new(OnFakeI2p(Arc::clone(&self.endpoint)))
    }

    /// The next announce each tracker hears.
    async fn all_hear(&self) -> Vec<(DialedStream, String)> {
        join_all(self.trackers.iter().map(|t| heard_on_i2p(&*t.listener))).await
    }

    /// The next announce any tracker hears, and which.
    async fn one_hears(&self) -> (usize, DialedStream, String) {
        let hearing = self
            .trackers
            .iter()
            .map(|t| heard_on_i2p(&*t.listener).boxed_local());
        let ((stream, q), i, _) = select_all(hearing).await;
        (i, stream, q)
    }

    fn heard_nothing(&self, i: usize) {
        assert!(
            self.trackers[i].listener.accept().now_or_never().is_none(),
            "tracker {i} was asked"
        );
    }
}

/// `tier` alone, announced to by the rule of a torrent on I2P, `private` or
/// not.
fn one_tier(tier: Vec<Url>, private: bool) -> AnnounceTiers {
    AnnounceTiers {
        rule: Networks::of(private, true).tier_rule(),
        ..op(vec![tier])
    }
}

async fn answer(mut stream: DialedStream, body: &[u8]) {
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    stream.write_all(body).await.unwrap();
}

/// Returns once the answer of `url` has been taken in.
async fn taken_in(status: &TrackerStatus, url: &Url) {
    let mut rows = status.subscribe();
    rows.wait_for(|rows| {
        rows.iter()
            .any(|r| r.url == url.as_str() && !r.in_flight && r.last.is_some())
    })
    .await
    .unwrap();
}

const EMPTY: &[u8] = b"d8:intervali1800e5:peers0:e";

// A public torrent announces to every I2P tracker of a tier: the first
// answers with no peer, and the second's are taken. Each hears `started`
// once, `completed` as the torrent becomes a seed, and `stopped`.
#[tokio::test(start_paused = true)]
async fn a_public_torrent_announces_to_every_i2p_tracker_of_a_tier() {
    let scene = Scene::new(3).await;
    let (mut peers, status) = scene.start(scene.urls(), false, scene.clients()).await;

    let named = compact(&[hash(3)], 0);
    let bodies = [EMPTY, named.as_slice(), EMPTY];
    let heard = scene.all_hear().await;
    for (((stream, q), body), tracker) in heard.into_iter().zip(bodies).zip(&scene.trackers) {
        assert_eq!(query_param(&q, "event"), Some("started"));
        answer(stream, body).await;
        taken_in(&status, &tracker.url).await;
    }
    let peer = peers.next().await;
    assert_eq!(scene.i2p.book_endpoint(peer), Some(Endpoint::I2p(hash(3))));

    *scene.stats.stats.lock() = live(90, 0, true);
    scene.stats.completed.send_replace(true);
    for (stream, q) in scene.all_hear().await {
        assert_eq!(query_param(&q, "event"), Some("completed"));
        answer(stream, EMPTY).await;
    }
    for ((stream, q), tracker) in scene.all_hear().await.into_iter().zip(&scene.trackers) {
        // The next is each tracker's regular one: no event is sent twice.
        assert_eq!(query_param(&q, "event"), None);
        answer(stream, EMPTY).await;
        taken_in(&status, &tracker.url).await;
    }
    peers.stop().await;
    for (stream, q) in scene.all_hear().await {
        assert_eq!(query_param(&q, "event"), Some("stopped"));
        answer(stream, EMPTY).await;
    }
    scene.stopped.wait_idle().await;
    scene.token.cancel();
}

// The same tier of a private torrent: one tracker is announced to, though it
// names no peer, and the same one again an interval on. The others hear
// nothing, `stopped` included.
#[tokio::test(start_paused = true)]
async fn a_private_torrent_announces_to_one_i2p_tracker_of_a_tier() {
    let scene = Scene::new(3).await;
    let (peers, status) = scene.start(scene.urls(), true, scene.clients()).await;

    let (asked, stream, q) = scene.one_hears().await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    answer(stream, EMPTY).await;
    let answered = Instant::now();
    let (again, stream, q) = scene.one_hears().await;
    assert_eq!(again, asked);
    assert_eq!(query_param(&q, "event"), None);
    assert_eq!(answered.elapsed(), Duration::from_secs(1800));
    answer(stream, EMPTY).await;
    taken_in(&status, &scene.trackers[asked].url).await;

    peers.stop().await;
    let (told, stream, q) = scene.one_hears().await;
    assert_eq!(told, asked);
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    answer(stream, EMPTY).await;
    scene.stopped.wait_idle().await;
    for other in (0..3).filter(|i| *i != asked) {
        scene.heard_nothing(other);
    }
    scene.token.cancel();
}

/// Clearnet trackers over loopback, and trackers on the fake network.
struct Mixed {
    clearnet: Arc<dyn HttpClients>,
    i2p: Arc<FakeEndpoint>,
}

impl HttpClients for Mixed {
    fn client(
        &self,
        target: Option<HttpTarget<'_>>,
        shape: &ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        self.clearnet.client(target, shape)
    }

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::clone(&self.i2p) as Arc<dyn I2pLeg>)
    }
}

// A tier of two trackers off I2P and two on it, of a public torrent: both on
// I2P are announced to, and one of the others.
#[tokio::test]
async fn a_mixed_tier_announces_to_every_i2p_tracker_and_one_other() {
    let scene = Scene::new(2).await;
    let clearnet = [http_listener().await, http_listener().await];
    let mut tier = scene.urls();
    tier.insert(0, clearnet[0].1.clone());
    tier.push(clearnet[1].1.clone());
    let clients = Arc::new(Mixed {
        clearnet: crate::test_support::loopback(),
        i2p: Arc::clone(&scene.endpoint),
    });
    let (peers, status) = scene.start(tier, false, clients).await;

    for (stream, q) in scene.all_hear().await {
        assert_eq!(query_param(&q, "event"), Some("started"));
        answer(stream, EMPTY).await;
    }
    let hearing = clearnet
        .iter()
        .map(|(listener, _)| read_announce(listener).boxed_local());
    let ((conn, q), asked, _) = select_all(hearing).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    respond(conn, EMPTY).await;
    for tracker in &scene.trackers {
        taken_in(&status, &tracker.url).await;
    }
    taken_in(&status, &clearnet[asked].1).await;

    peers.stop().await;
    for (stream, q) in scene.all_hear().await {
        assert_eq!(query_param(&q, "event"), Some("stopped"));
        answer(stream, EMPTY).await;
    }
    let (conn, q) = read_announce(&clearnet[asked].0).await;
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    respond(conn, EMPTY).await;
    scene.stopped.wait_idle().await;
    assert!(clearnet[1 - asked].0.accept().now_or_never().is_none());
    scene.token.cancel();
}

// Each I2P tracker of a public torrent's tier is announced to at the interval
// it gave, whatever the others gave.
#[tokio::test(start_paused = true)]
async fn each_i2p_tracker_is_announced_to_at_its_own_interval() {
    let scene = Scene::new(3).await;
    let (peers, status) = scene.start(scene.urls(), false, scene.clients()).await;
    let given = [1000u64, 2500, 7000];
    let body = |i: usize| format!("d8:intervali{}e5:peers0:e", given[i]);
    let start = Instant::now();
    for (i, (stream, _)) in scene.all_hear().await.into_iter().enumerate() {
        answer(stream, body(i).as_bytes()).await;
        taken_in(&status, &scene.trackers[i].url).await;
    }
    assert_eq!(start.elapsed(), Duration::ZERO);

    let mut heard = Vec::new();
    while heard.last().is_none_or(|&(at, _)| at < 7000) {
        let (i, stream, q) = scene.one_hears().await;
        assert_eq!(query_param(&q, "event"), None);
        heard.push((start.elapsed().as_secs(), i));
        answer(stream, body(i).as_bytes()).await;
        taken_in(&status, &scene.trackers[i].url).await;
    }
    // At 5000 s both come due, in either order; so at 7000 s.
    heard.sort_unstable();
    heard.retain(|&(at, _)| at < 7000);
    assert_eq!(
        heard,
        [
            (1000, 0),
            (2000, 0),
            (2500, 1),
            (3000, 0),
            (4000, 0),
            (5000, 0),
            (5000, 1),
            (6000, 0)
        ]
    );
    peers.stop().await;
    scene.token.cancel();
}

// `stopped` goes to the trackers that answered `started`, and not to one that
// refused it.
#[tokio::test(start_paused = true)]
async fn stopped_goes_only_to_the_i2p_trackers_that_answered_started() {
    let scene = Scene::new(3).await;
    let (peers, status) = scene.start(scene.urls(), false, scene.clients()).await;
    let bodies = [EMPTY, b"d14:failure reason2:noe".as_slice(), EMPTY];
    let heard = scene.all_hear().await;
    for (((stream, q), body), tracker) in heard.into_iter().zip(bodies).zip(&scene.trackers) {
        assert_eq!(query_param(&q, "event"), Some("started"));
        answer(stream, body).await;
        taken_in(&status, &tracker.url).await;
    }
    peers.stop().await;
    for i in [0, 2] {
        let (stream, q) = heard_on_i2p(&*scene.trackers[i].listener).await;
        assert_eq!(query_param(&q, "event"), Some("stopped"));
        answer(stream, EMPTY).await;
    }
    scene.stopped.wait_idle().await;
    scene.heard_nothing(1);
    scene.token.cancel();
}

// A magnet asks one tracker of the tier until its metadata says it is not
// private: then the others hear `started`, and the first no second one.
#[tokio::test(start_paused = true)]
async fn a_magnet_found_public_announces_to_the_rest_of_the_tier() {
    let scene = Scene::new(3).await;
    let (peers, status) = scene.start(scene.urls(), true, scene.clients()).await;
    let (asked, stream, q) = scene.one_hears().await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    answer(stream, EMPTY).await;
    taken_in(&status, &scene.trackers[asked].url).await;
    for other in (0..3).filter(|i| *i != asked) {
        scene.heard_nothing(other);
    }

    let answered = Instant::now();
    status.catch_up(one_tier(scene.urls(), false));
    for _ in 0..2 {
        let (i, stream, q) = scene.one_hears().await;
        assert_ne!(i, asked);
        assert_eq!(query_param(&q, "event"), Some("started"));
        answer(stream, EMPTY).await;
        taken_in(&status, &scene.trackers[i].url).await;
    }
    assert_eq!(answered.elapsed(), Duration::ZERO);
    for (_, q) in scene.all_hear().await {
        assert_eq!(query_param(&q, "event"), None);
    }
    drop(peers);
    scene.token.cancel();
}

// An I2P tracker of a public torrent's tier that closes unanswered backs off by
// itself, and brings none of the others an announce sooner than their interval.
#[tokio::test(start_paused = true)]
async fn an_i2p_tracker_that_fails_backs_off_alone() {
    let scene = Scene::new(3).await;
    let (peers, status) = scene.start(scene.urls(), false, scene.clients()).await;
    let start = Instant::now();
    let mut heard = Vec::new();
    while heard.last().is_none_or(|&(at, _)| at < 1800) {
        let (i, stream, q) = scene.one_hears().await;
        let at = start.elapsed().as_secs();
        // The one that has yet to answer it hears `started` each time.
        let started = i == 1 || at == 0;
        assert_eq!(query_param(&q, "event"), started.then_some("started"));
        heard.push((at, i));
        match i {
            1 => drop(stream),
            _ => answer(stream, EMPTY).await,
        }
        taken_in(&status, &scene.trackers[i].url).await;
    }
    let (first, later): (Vec<_>, Vec<_>) = heard.into_iter().partition(|&(at, _)| at == 0);
    assert_eq!(first.len(), 3);
    let failing = [17, 72, 189, 394, 711, 1166, 1783].map(|at| (at, 1));
    assert_eq!(later[..failing.len()], failing);
    assert_eq!(later[failing.len()].0, 1800);
    peers.stop().await;
    scene.token.cancel();
}
