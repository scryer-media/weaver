// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Trackers on I2P, read from what such a tracker receives.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::{FutureExt, StreamExt};
use parking_lot::Mutex;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use url::Url;
use weaver_tunnel::i2p::B32Host;
use weaver_tunnel::i2p::session::Caller;

use super::protocol::{AnnounceAsk, TrackerProtocol};
use super::tests::{
    ManualStats, identity, live, next_announce, no_vote, op, query_param, reach_all, read_announce,
    respond, v1_hash,
};
use super::{
    AnnounceContribution, AnnounceContributions, AnnounceErrorKind, Announced, HttpAnnounces,
    StoppedAnnounces, ToldPorts, TrackerAnnounce, TrackerComms, TrackerCommsStats,
    TrackerCommsStatsState, TrackerKind, TrackerNet, TrackerProtocols, TrackerSetup, TrackerStatus,
};
use crate::core::net::{BoxFuture, ClientShape, HttpClients, HttpTarget, Resolved, Resolver};
use crate::i2p::I2pTransport;
use crate::i2p::fake::{FakeEndpoint, FakeI2p};
use crate::network::{DestHash, I2pLeg};
use crate::peer_book::{Endpoint, PEER_BOOK_LIMIT, PeerBook};
use crate::peer_handle::PeerHandle;
use crate::tracker::AnnounceTiers;
use crate::tracker::tracker_comms_http::{I2pPeers, TrackerRequestEvent};
use crate::tracker::tracker_comms_udp::UdpTrackerClient;

/// The id of the torrent whose tracker task the tests start: whom its
/// announces on I2P open their streams for.
const TORRENT: usize = 41;

// A tracker off I2P on a route that reaches I2P alone is not asked: the
// route cannot carry it.
#[test]
fn a_tracker_off_i2p_on_an_i2p_route_is_skipped() {
    for error in [
        anyhow::Error::new(crate::core::net::OffI2p),
        anyhow::Error::new(weaver_tunnel::i2p::http::HttpFault::OffI2p),
    ] {
        let failure = super::AnnounceError::from(&error.context("http://tracker.example/a"));
        assert_eq!(failure.kind, AnnounceErrorKind::Skipped);
    }
}

/// A route that exits on I2P: its leg opens every stream at the test's
/// tracker, and records each host it was asked for, by name or by the
/// `.b32.i2p` name of its hash, with the port. Its clients are never
/// asked for a client.
struct I2pRoute {
    tracker: SocketAddr,
    asked: weaver_tunnel::i2p::http::hosted::Asked,
    leg: Arc<weaver_tunnel::i2p::http::hosted::Hosted>,
}

impl I2pRoute {
    fn at(tracker: SocketAddr) -> Self {
        let leg = Arc::new(weaver_tunnel::i2p::http::hosted::Hosted::at(tracker));
        Self {
            tracker,
            asked: Arc::clone(&leg.asked),
            leg,
        }
    }
}

impl HttpClients for I2pRoute {
    fn client(
        &self,
        _: Option<HttpTarget<'_>>,
        _: &ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        anyhow::bail!(
            "the route reaches I2P alone, through its leg; {} has no client",
            self.tracker
        )
    }

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::clone(&self.leg) as Arc<dyn I2pLeg>)
    }
}

/// A resolver that counts the names it is asked, and finds none.
#[derive(Default)]
pub(super) struct Counting(AtomicUsize);

impl Resolver for Counting {
    fn resolve<'a>(&'a self, _: &'a str, _: u16) -> BoxFuture<'a, std::io::Result<Resolved>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err(std::io::ErrorKind::NotFound.into()) })
    }
}

/// The session's I2P transport over `endpoint`.
pub(super) fn transport(endpoint: &Arc<FakeEndpoint>) -> Arc<I2pTransport> {
    Arc::new(I2pTransport::new(
        Arc::clone(endpoint) as Arc<dyn I2pLeg>,
        Arc::new(PeerBook::new(PEER_BOOK_LIMIT)),
        None,
    ))
}

/// The tracker task of one torrent announcing to `tracker` over `clients`,
/// with `i2p`'s contribution, its names looked up by `resolver`.
async fn start(
    tracker: &Url,
    clients: Arc<dyn HttpClients>,
    i2p: Option<&Arc<I2pTransport>>,
    resolver: Arc<dyn Resolver>,
    stats: &Arc<ManualStats>,
    stopped: &StoppedAnnounces,
    token: &CancellationToken,
) -> (Driven, TrackerStatus) {
    let tiers = vec![vec![tracker.clone()]];
    start_tiers(tiers, clients, i2p, resolver, stats, stopped, token).await
}

/// [`start`], announcing to one of each of `tiers`.
async fn start_tiers(
    tiers: Vec<Vec<Url>>,
    clients: Arc<dyn HttpClients>,
    i2p: Option<&Arc<I2pTransport>>,
    resolver: Arc<dyn Resolver>,
    stats: &Arc<ManualStats>,
    stopped: &StoppedAnnounces,
    token: &CancellationToken,
) -> (Driven, TrackerStatus) {
    start_ruled(op(tiers), clients, i2p, resolver, stats, stopped, token).await
}

/// [`start`], announcing to `tiers` by their rule.
pub(super) async fn start_ruled(
    tiers: AnnounceTiers,
    clients: Arc<dyn HttpClients>,
    i2p: Option<&Arc<I2pTransport>>,
    resolver: Arc<dyn Resolver>,
    stats: &Arc<ManualStats>,
    stopped: &StoppedAnnounces,
    token: &CancellationToken,
) -> (Driven, TrackerStatus) {
    let udp_sock = crate::test_support::loopback_udp().await;
    let udp_client = UdpTrackerClient::new_with_socket(token.clone(), udp_sock, None);
    let contributions = AnnounceContributions::new(
        i2p.map(|i2p| Arc::clone(i2p) as Arc<dyn AnnounceContribution>)
            .into_iter()
            .collect(),
    );
    let task = TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: v1_hash(),
        identity: identity(),
        tiers,
        stats: Box::new(stats.clone()),
        force_interval: None,
        listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
        vote: no_vote(),
        protocols: TrackerProtocols::new(TrackerNet {
            http_clients: clients,
            reachable: reach_all(),
            udp_client: udp_client.with_resolver(resolver),
            http_announces: HttpAnnounces::default(),
            allow_idna: false,
            contributions,
            timeouts: Default::default(),
            i2p_caller: Caller::of_index(TORRENT),
        }),
        stopped: stopped.clone(),
        counts: Default::default(),
    });
    (Driven::of(task.peers), task.status)
}

/// A task's peers, taken as the torrent takes them: the stream is what runs
/// the task.
pub(super) struct Driven {
    got: tokio::sync::mpsc::UnboundedReceiver<PeerHandle>,
    run: tokio::task::JoinHandle<()>,
}

impl Driven {
    fn of(mut peers: futures::stream::BoxStream<'static, PeerHandle>) -> Self {
        let (tx, got) = tokio::sync::mpsc::unbounded_channel();
        let run = tokio::spawn(async move {
            while let Some(peer) = peers.next().await {
                let _ = tx.send(peer);
            }
        });
        Self { got, run }
    }

    pub(super) async fn next(&mut self) -> PeerHandle {
        self.got.recv().await.unwrap()
    }

    /// Ends the run, as dropping the torrent's stream does.
    pub(super) async fn stop(self) {
        self.run.abort();
        let _ = self.run.await;
    }
}

fn manual() -> Arc<ManualStats> {
    Arc::new(ManualStats {
        stats: Mutex::new(live(0, 90, false)),
        completed: tokio::sync::watch::channel(false).0,
    })
}

async fn listener() -> tokio::net::TcpListener {
    tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap()
}

/// The arguments every announce of the tests' torrent opens with.
const HEAD: &str = "info_hash=%01%01%01%01%01%01%01%01%01%01%01%01%01%01%01%01%01%01%01%01\
                    &peer_id=%02%02%02%02%02%02%02%02%02%02%02%02%02%02%02%02%02%02%02%02";

pub(super) fn hash(n: u8) -> DestHash {
    DestHash::new([n; 32])
}

/// An answer naming `hashes` compactly, with `extra` bytes after them.
pub(super) fn compact(hashes: &[DestHash], extra: usize) -> Vec<u8> {
    let mut peers = Vec::new();
    for h in hashes {
        peers.extend_from_slice(h.as_bytes());
    }
    peers.extend(std::iter::repeat_n(0xee, extra));
    let mut body = format!("d8:intervali1800e5:peers{}:", peers.len()).into_bytes();
    body.extend_from_slice(&peers);
    body.push(b'e');
    body
}

// An announce to an I2P tracker opens its stream for the torrent: the
// caller its task started with, then the one it was switched to, as a
// magnet's fetch hands its task to the torrent it became. Never the shared
// caller.
#[tokio::test]
async fn an_i2p_trackers_announce_opens_for_the_torrent() {
    let listener = listener().await;
    let route = Arc::new(I2pRoute::at(listener.local_addr().unwrap()));
    let endpoint = FakeI2p::default().endpoint(7);
    let i2p = transport(&endpoint);
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let tracker: Url = "http://tracker.i2p/announce".parse().unwrap();
    let (mut peers, status) = start(
        &tracker,
        route.clone(),
        Some(&i2p),
        Arc::new(Counting::default()),
        &stats,
        &stopped,
        &token,
    )
    .await;
    let (conn, _) = read_announce(&listener).await;
    respond(conn, compact(&[hash(3)], 0)).await;
    peers.next().await;
    assert_eq!(*route.leg.callers.lock(), [Caller::of_index(TORRENT)]);

    status
        .0
        .protocols
        .switch_i2p_caller(Caller::of_index(TORRENT + 1));
    assert!(status.reannounce(Duration::ZERO, None, true));
    let (conn, _) = read_announce(&listener).await;
    respond(conn, compact(&[hash(4)], 0)).await;
    peers.next().await;
    assert_eq!(
        *route.leg.callers.lock(),
        [Caller::of_index(TORRENT), Caller::of_index(TORRENT + 1)]
    );
    assert!(!route.leg.callers.lock().contains(&Caller::SHARED));
}

// What an I2P tracker hears for each event: the shape's own arguments with
// the port 6881, no address of ours, and our destination as `ip` last,
// unescaped, as i2psnark announces (TrackerClient.java:904-933). Its
// answer's 32-byte entries are I2P peers, entered in the peer book, a
// short one at the end left out as i2psnark leaves it
// (TrackerInfo.java:177-197). The `.i2p` name is handed to the route,
// never to a resolver, and its stream opened to HTTP's port.
#[tokio::test]
async fn an_i2p_tracker_hears_our_destination_and_port_6881_at_every_event() {
    let listener = listener().await;
    let route = Arc::new(I2pRoute::at(listener.local_addr().unwrap()));
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let i2p = transport(&endpoint);
    let resolver = Arc::new(Counting::default());
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let tracker: Url = "http://tracker.i2p/announce".parse().unwrap();
    let (mut peers, status) = start(
        &tracker,
        route.clone(),
        Some(&i2p),
        resolver.clone(),
        &stats,
        &stopped,
        &token,
    )
    .await;
    let ip = format!("ip={}.i2p", FakeEndpoint::local_at(7, 1).as_base64());
    let ip = ip.as_str();

    let (conn, q) = read_announce(&listener).await;
    assert_eq!(
        q,
        format!(
            "{HEAD}&event=started&port=6881&uploaded=0&downloaded=0&left=90&corrupt=0\
             &redundant=0&compact=1&no_peer_id=0&numwant=200&key=24301&{ip}"
        )
    );
    respond(conn, compact(&[hash(3), hash(4)], 10)).await;
    let named = [peers.next().await, peers.next().await];
    let endpoints: Vec<_> = named.iter().map(|h| i2p.book_endpoint(*h)).collect();
    assert_eq!(
        endpoints,
        [Some(Endpoint::I2p(hash(3))), Some(Endpoint::I2p(hash(4)))]
    );

    // A regular announce, brought forward. Its answer is taken in before
    // the torrent completes: one still out would put `completed` an
    // interval away.
    assert!(status.reannounce(Duration::ZERO, None, true));
    let (conn, q) = read_announce(&listener).await;
    respond(conn, compact(&[hash(6)], 0)).await;
    assert_eq!(
        i2p.book_endpoint(peers.next().await),
        Some(Endpoint::I2p(hash(6)))
    );
    assert_eq!(
        q,
        format!(
            "{HEAD}&port=6881&uploaded=0&downloaded=0&left=90&corrupt=0&redundant=0\
             &compact=1&no_peer_id=0&numwant=200&key=24301&{ip}"
        )
    );

    *stats.stats.lock() = TrackerCommsStats {
        uploaded_bytes: 7,
        ..live(90, 0, true)
    };
    stats.completed.send_replace(true);
    let (conn, q) = read_announce(&listener).await;
    assert_eq!(
        q,
        format!(
            "{HEAD}&event=completed&port=6881&uploaded=7&downloaded=90&left=0&corrupt=0\
             &redundant=0&compact=1&no_peer_id=0&numwant=200&key=24301&{ip}"
        )
    );
    // Its answer is taken in before the run ends: a tracker still waiting
    // is owed no `stopped`.
    respond(conn, compact(&[hash(5)], 0)).await;
    let named = peers.next().await;
    assert_eq!(i2p.book_endpoint(named), Some(Endpoint::I2p(hash(5))));

    *stats.stats.lock() = TrackerCommsStats {
        uploaded_bytes: 42,
        torrent_state: TrackerCommsStatsState::Paused,
        ..live(90, 0, false)
    };
    let (q, ()) = tokio::join!(next_announce(&listener), peers.stop());
    assert_eq!(
        q,
        format!(
            "{HEAD}&event=stopped&port=6881&uploaded=42&downloaded=90&left=0&corrupt=0\
             &redundant=0&compact=1&no_peer_id=0&numwant=0&key=24301&{ip}"
        )
    );
    stopped.wait_idle().await;

    assert_eq!(resolver.0.load(Ordering::SeqCst), 0, "a resolver was asked");
    let asked = route.asked.lock().clone();
    assert!(
        asked
            .iter()
            .all(|(host, port, addrs)| host == "tracker.i2p" && *port == 80 && addrs.is_empty()),
        "{asked:?}"
    );
    token.cancel();
}

// With the I2P transport in the session, an announce to a tracker not on
// I2P is the one it was without it, byte for byte.
#[tokio::test]
async fn a_tracker_off_i2p_hears_the_same_announce_with_or_without_i2p() {
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let i2p = transport(&endpoint);
    let mut heard = Vec::new();
    for with in [None, Some(&i2p)] {
        let listener = listener().await;
        let tracker: Url = format!("http://{}/announce", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let stats = manual();
        let stopped = StoppedAnnounces::default();
        let token = CancellationToken::new();
        let (peers, _status) = start(
            &tracker,
            crate::test_support::loopback(),
            with,
            Arc::new(Counting::default()),
            &stats,
            &stopped,
            &token,
        )
        .await;
        let (conn, q) = read_announce(&listener).await;
        respond(conn, compact(&[], 0)).await;
        heard.push(q);
        peers.stop().await;
        token.cancel();
    }
    assert_eq!(heard[0], heard[1]);
    assert!(query_param(&heard[0], "ip").is_none(), "{}", heard[0]);
    assert_eq!(query_param(&heard[0], "port"), Some("6881"));
}

// A link to a peer on I2P takes no MSE, so a tracker on I2P hears neither
// crypto flag under any policy, as i2psnark sends neither; a tracker off
// I2P hears them as the policy says.
#[tokio::test]
async fn an_i2p_tracker_hears_no_crypto_flag_under_any_policy() {
    use crate::EncryptionPolicy;
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let i2p = transport(&endpoint);
    for policy in [EncryptionPolicy::Prefer, EncryptionPolicy::Require] {
        for on_i2p in [true, false] {
            let listener = listener().await;
            let (tracker, route): (Url, Arc<dyn HttpClients>) = match on_i2p {
                true => (
                    "http://tracker.i2p/announce".parse().unwrap(),
                    Arc::new(I2pRoute::at(listener.local_addr().unwrap())),
                ),
                false => (
                    format!("http://{}/announce", listener.local_addr().unwrap())
                        .parse()
                        .unwrap(),
                    crate::test_support::loopback(),
                ),
            };
            let stats = manual();
            stats.stats.lock().encryption = policy;
            let stopped = StoppedAnnounces::default();
            let token = CancellationToken::new();
            let (peers, _status) = start(
                &tracker,
                route,
                Some(&i2p),
                Arc::new(Counting::default()),
                &stats,
                &stopped,
                &token,
            )
            .await;
            let (conn, q) = read_announce(&listener).await;
            respond(conn, compact(&[], 0)).await;
            let flags = (
                query_param(&q, "supportcrypto"),
                query_param(&q, "requirecrypto"),
            );
            let want = match (on_i2p, policy) {
                (true, _) => (None, None),
                (false, EncryptionPolicy::Require) => (Some("1"), Some("1")),
                (false, _) => (Some("1"), None),
            };
            assert_eq!(flags, want, "{policy:?} on I2P {on_i2p}: {q}");
            peers.stop().await;
            token.cancel();
        }
    }
}

// On a route with no I2P, nothing is sent to an I2P tracker and no name is
// looked up: the announce fails with its own reason, that the route has no
// I2P (libtorrent `no_i2p_router`, src/http_connection.cpp:160-167), apart
// from the wait for a destination, and is tried again on the backoff.
#[tokio::test]
async fn an_i2p_tracker_on_a_route_with_no_i2p_says_so_and_sends_nothing() {
    let listener = listener().await;
    let route = Arc::new(I2pRoute::at(listener.local_addr().unwrap()));
    let resolver = Arc::new(Counting::default());
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let tracker: Url = "http://tracker.i2p/announce".parse().unwrap();
    let (peers, status) = start(
        &tracker,
        route.clone(),
        None,
        resolver.clone(),
        &stats,
        &stopped,
        &token,
    )
    .await;
    let mut table = status.subscribe();
    let failed: TrackerAnnounce = table
        .wait_for(|rows| rows.iter().any(|r| r.fails > 0))
        .await
        .unwrap()[0]
        .clone();
    assert_eq!(failed.fails, 1);
    assert!(failed.next_announce.is_some());
    let error = failed.last.unwrap().result.unwrap_err();
    assert_eq!(
        (error.kind, error.message.as_str()),
        (AnnounceErrorKind::NoI2p, "the route has no I2P")
    );
    assert!(route.asked.lock().is_empty());
    assert_eq!(resolver.0.load(Ordering::SeqCst), 0);
    assert!(listener.accept().now_or_never().is_none());
    peers.stop().await;
    token.cancel();
}

// While the session has no destination, nothing is sent to an I2P tracker
// and nothing is held against it: no failure, no retry time, no request
// counted. Its `started` goes once there is a destination, with it.
#[tokio::test]
async fn an_i2p_tracker_is_announced_to_once_we_have_a_destination() {
    let listener = listener().await;
    let route = Arc::new(I2pRoute::at(listener.local_addr().unwrap()));
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    endpoint.close();
    let i2p = transport(&endpoint);
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let tracker: Url = "http://tracker.i2p/announce".parse().unwrap();
    let (peers, status) = start(
        &tracker,
        route.clone(),
        Some(&i2p),
        Arc::new(Counting::default()),
        &stats,
        &stopped,
        &token,
    )
    .await;
    let mut table = status.subscribe();
    let waiting: TrackerAnnounce = table
        .wait_for(|rows| rows.iter().any(|r| r.last.is_some()))
        .await
        .unwrap()[0]
        .clone();
    assert_eq!((waiting.fails, waiting.next_announce), (0, None));
    let error = waiting.last.unwrap().result.unwrap_err();
    assert_eq!(
        (error.kind, error.message.as_str()),
        (
            AnnounceErrorKind::AwaitsDestination,
            "waiting for an I2P destination to announce"
        )
    );
    assert!(route.asked.lock().is_empty());
    assert!(listener.accept().now_or_never().is_none());

    endpoint.open(2);
    let (conn, q) = read_announce(&listener).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    let ip = format!("{}.i2p", FakeEndpoint::local_at(7, 2).as_base64());
    assert_eq!(query_param(&q, "ip"), Some(ip.as_str()));
    respond(conn, compact(&[], 0)).await;
    peers.stop().await;
    token.cancel();
}

// Until there is a destination, an I2P tracker stands for no tier: the next
// tracker of its tier is asked.
#[tokio::test]
async fn the_next_tracker_of_the_tier_is_asked_while_we_have_no_destination() {
    let listener = listener().await;
    let clearnet: Url = format!("http://{}/announce", listener.local_addr().unwrap())
        .parse()
        .unwrap();
    let endpoint = FakeI2p::default().endpoint(7);
    endpoint.close();
    let i2p = transport(&endpoint);
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let (peers, _status) = start_tiers(
        vec![vec![
            "http://tracker.i2p/announce".parse().unwrap(),
            clearnet,
        ]],
        crate::test_support::loopback(),
        Some(&i2p),
        Arc::new(Counting::default()),
        &stats,
        &stopped,
        &token,
    )
    .await;
    let (conn, q) = read_announce(&listener).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    assert!(query_param(&q, "ip").is_none(), "{q}");
    respond(conn, compact(&[], 0)).await;
    peers.stop().await;
    token.cancel();
}

/// An I2P tracker that answers from a script, and the time of each
/// announce it was asked: no socket, so the clock can be paused. One given
/// a carrier answers only while that endpoint has a destination.
struct Scripted {
    failures: Mutex<usize>,
    asked: tokio::sync::watch::Sender<Vec<(Instant, bool)>>,
    carrier: Option<Arc<FakeEndpoint>>,
    uncarried: tokio::sync::watch::Sender<usize>,
}

impl Scripted {
    fn new(failures: usize) -> Arc<Self> {
        Self::over(None, failures)
    }

    fn carried_by(endpoint: &Arc<FakeEndpoint>) -> Arc<Self> {
        Self::over(Some(Arc::clone(endpoint)), 0)
    }

    fn over(carrier: Option<Arc<FakeEndpoint>>, failures: usize) -> Arc<Self> {
        Arc::new(Self {
            failures: Mutex::new(failures),
            asked: tokio::sync::watch::channel(Vec::new()).0,
            carrier,
            uncarried: tokio::sync::watch::channel(0).0,
        })
    }

    /// The times of the first `n` announces, once there are `n`.
    async fn asked(&self, n: usize) -> Vec<Instant> {
        let mut rx = self.asked.subscribe();
        let asked = rx.wait_for(|asked| asked.len() >= n).await.unwrap();
        asked[..n].iter().map(|&(at, _)| at).collect()
    }

    /// Whether each announce it was asked carried `started`.
    fn started(&self) -> Vec<bool> {
        self.asked.borrow().iter().map(|&(_, s)| s).collect()
    }

    /// Returns once `n` announces found no destination.
    async fn uncarried(&self, n: usize) {
        let mut rx = self.uncarried.subscribe();
        rx.wait_for(|got| *got >= n).await.unwrap();
    }
}

impl TrackerProtocol for Scripted {
    fn kind(&self) -> TrackerKind {
        TrackerKind::Http
    }

    fn announce<'a>(
        &'a self,
        ask: AnnounceAsk<'a>,
    ) -> futures::future::BoxFuture<'a, anyhow::Result<Announced>> {
        if self.carrier.as_ref().is_some_and(|c| c.hash().is_none()) {
            self.uncarried.send_modify(|n| *n += 1);
            return futures::future::ready(Err(super::Uncarried.into())).boxed();
        }
        let started = matches!(
            ask.events.over(super::Leg::Unbound),
            Some(Some(TrackerRequestEvent::Started))
        );
        self.asked
            .send_modify(|asked| asked.push((Instant::now(), started)));
        let failing = {
            let mut failures = self.failures.lock();
            let failing = *failures > 0;
            *failures = failures.saturating_sub(1);
            failing
        };
        if failing {
            return futures::future::ready(Err(anyhow::anyhow!("no answer"))).boxed();
        }
        let announced = Announced {
            peers: Vec::new(),
            interval: Duration::from_secs(1800),
            min_interval: Duration::from_secs(600),
            seeders: None,
            leechers: None,
            downloaded: None,
            warning: None,
            seen_as: None,
            body_len: None,
            accepted: Default::default(),
        };
        let leg = super::Leg::Unbound;
        let answers = ask
            .events
            .over(leg)
            .map(|event| (leg, event, Ok(announced)));
        futures::future::ready(super::merged(answers)).boxed()
    }
}

/// The task of one torrent announcing to an I2P tracker that answers from
/// `script`, with the I2P transport of `endpoint`.
fn scripted(script: &Arc<Scripted>, endpoint: &Arc<FakeEndpoint>) -> Driven {
    let i2p = transport(endpoint);
    let protocols = TrackerProtocols::from_rows(vec![(
        "http",
        Arc::clone(script) as Arc<dyn TrackerProtocol>,
    )])
    .with_contributions(AnnounceContributions::new(vec![
        i2p as Arc<dyn AnnounceContribution>,
    ]));
    let task = TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: v1_hash(),
        identity: identity(),
        tiers: op(vec![vec!["http://tracker.i2p/announce".parse().unwrap()]]),
        stats: Box::new(()),
        force_interval: None,
        listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
        vote: no_vote(),
        protocols,
        stopped: StoppedAnnounces::default(),
        counts: Default::default(),
    });
    Driven::of(task.peers)
}

/// Gives the session a new destination each time, `n` times.
async fn new_destinations(endpoint: &FakeEndpoint, first: u64, n: u64) {
    for generation in first..first + n {
        endpoint.open(generation);
        tokio::task::yield_now().await;
    }
}

// The first announce goes as the destination comes, an hour on here, and
// not at a timer's: the wait left no backoff. One `started`, and the next
// announce at the tracker's interval, however often the destination changes.
#[tokio::test(start_paused = true)]
async fn a_first_announce_goes_as_the_destination_comes() {
    let endpoint = FakeI2p::default().endpoint(7);
    endpoint.close();
    let script = Scripted::carried_by(&endpoint);
    let run = scripted(&script, &endpoint);
    script.uncarried(1).await;
    // The paused clock steps from timer to timer: a retry due within the
    // hour is made.
    tokio::time::sleep(Duration::from_secs(3600)).await;
    let opened = Instant::now();
    endpoint.open(2);
    assert_eq!(script.asked(1).await, [opened]);
    new_destinations(&endpoint, 3, 3).await;
    let asked = script.asked(2).await;
    assert_eq!(asked[1] - opened, Duration::from_secs(1800));
    assert_eq!(script.started(), [true, false]);
    assert_eq!(*script.uncarried.borrow(), 1);
    run.stop().await;
}

// A destination lost and back within the tracker's interval brings no
// announce. One away as an announce comes due holds it, and it goes as the
// destination returns, with no second `started`.
#[tokio::test(start_paused = true)]
async fn a_destination_away_as_an_announce_comes_due_holds_it_until_it_returns() {
    let endpoint = FakeI2p::default().endpoint(7);
    let script = Scripted::carried_by(&endpoint);
    let run = scripted(&script, &endpoint);
    let first = script.asked(1).await[0];
    endpoint.close();
    tokio::time::advance(Duration::from_secs(700)).await;
    endpoint.open(2);
    let second = script.asked(2).await[1];
    assert_eq!(second - first, Duration::from_secs(1800));
    endpoint.close();
    script.uncarried(1).await;
    assert_eq!(Instant::now() - second, Duration::from_secs(1800));
    tokio::time::sleep(Duration::from_secs(50)).await;
    let opened = Instant::now();
    endpoint.open(3);
    assert_eq!(script.asked(3).await[2], opened);
    assert_eq!(script.started(), [true, false, false]);
    run.stop().await;
}

// A tracker that failed waits out its backoff (17 s after one failure),
// however often the destination changes: only the want of a destination is
// ended by one coming.
#[tokio::test(start_paused = true)]
async fn a_new_destination_waits_out_a_trackers_own_failure() {
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let script = Scripted::new(1);
    let run = scripted(&script, &endpoint);
    let [failed] = script.asked(1).await[..] else {
        unreachable!()
    };
    new_destinations(&endpoint, 2, 3).await;
    let asked = script.asked(2).await;
    assert_eq!(asked[1] - failed, Duration::from_secs(17));
    run.stop().await;
}

// An accepted announce: the destination changing inside the tracker's
// `min interval` (600 s here), and on through its interval (1800 s),
// brings no announce before the tracker's own next one, at its interval,
// and one announce for each interval.
#[tokio::test(start_paused = true)]
async fn a_new_destination_waits_for_the_trackers_own_next_announce() {
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let script = Scripted::new(0);
    let run = scripted(&script, &endpoint);
    let started = script.asked(1).await[0];
    new_destinations(&endpoint, 2, 3).await;
    tokio::time::advance(Duration::from_secs(700)).await;
    new_destinations(&endpoint, 5, 3).await;
    let asked = script.asked(2).await;
    assert_eq!(asked[1] - started, Duration::from_secs(1800));
    new_destinations(&endpoint, 8, 3).await;
    let asked = script.asked(3).await;
    assert_eq!(asked[2] - asked[1], Duration::from_secs(1800));
    run.stop().await;
}

// An I2P tracker's `peers`: 32 bytes apiece, a short entry at the end left
// out; a list's entries named by destination name are counted and not
// taken, and its entries at addresses are left out.
#[test]
fn an_i2p_trackers_peers_are_whole_hashes_alone() {
    let read = |body: &[u8]| {
        crate::bencode::from_bytes::<
            crate::tracker::tracker_comms_http::TrackerResponse<'_, I2pPeers>,
        >(body)
        .unwrap()
        .peers
    };
    assert_eq!(
        read(&compact(&[hash(1), hash(2)], 31)),
        I2pPeers {
            hashes: vec![hash(1), hash(2)],
            named: 0
        }
    );
    assert_eq!(read(&compact(&[], 31)), I2pPeers::default());
    assert_eq!(
        read(b"d5:peersld2:ip10:peer.b.i2p4:porti1eed2:ip9:192.0.2.14:porti6881eeee"),
        I2pPeers {
            hashes: Vec::new(),
            named: 1
        }
    );
    // `peers6` names no I2P peer.
    let mut body = compact(&[hash(1)], 0);
    body.pop();
    body.extend_from_slice(b"6:peers618:");
    body.extend_from_slice(&[0; 18]);
    body.push(b'e');
    assert_eq!(read(&body).hashes, [hash(1)]);
}

/// tracker.thebland.i2p, a P-256 destination, from I2P's own hosts.txt.
const THEBLAND: &str = concat!(
    "gzBtMSRcMD6b36PmPCQWZhh30fYm2Ww2r4tRSref4N2T4~cnXK3DjJOuJwao2jRK4bZwX2Rkyjw849xrFMqaR3SdPe3-K61B",
    "~Kr9Uo1KLdm3~oahOWFmCaIlipPs-i3jdTT~721YUcYB09n4PGrDq5KZSOOBlLZKulJficO58QRUlDpva4OCCRrX9EUCoAav",
    "OciKpvKtnGwl6AiPFu8WnmEeGQ861vjdirjfkHWNp3gj9IjGuxJNcgyHi51BWYZM6il~LJTcbA4zuZn~qudHIx9uzUtO-t08",
    "yzSRrmfVwVVVru6-~BBX0ipADi9UGZjyB-PJEKKjizUPxSp2OCmiOlQ2iXpKs2j8yfjHJbn-eWKpIh4jfpNigy6AbDfzFivk",
    "vm8lt8CleYf-p3~SHdqIL0iEaacxi5BAU4Baj5yS818kPQP4hEEMMtq4WnKjl4IW64swXSg1wlVBTiKDJzzQGK20jySBuPxh",
    "Ebd6sfAeirzn585g5EqeV8DLqsMfe5pZBQAEAAEAAA==",
);

/// Its hash, as i2psnark's list of known trackers names it.
const THEBLAND_B32: &str = "s5ikrdyjwbcgxmqetxb3nyheizftms7euacuub2hic7defkh3xhq";

fn thebland() -> DestHash {
    let hash = weaver_tunnel::i2p::hash_of_b32_host(&format!("{THEBLAND_B32}.b32.i2p"));
    hash.unwrap()
}

fn listed(entries: &[Vec<u8>]) -> Vec<u8> {
    let mut body = b"d8:intervali1800e5:peersl".to_vec();
    for entry in entries {
        body.extend_from_slice(entry);
    }
    body.extend_from_slice(b"ee");
    body
}

fn string(bytes: &[u8]) -> Vec<u8> {
    [format!("{}:", bytes.len()).as_bytes(), bytes].concat()
}

/// A dictionary entry as a tracker writes it: `ip`, `peer id`, `port`.
fn peer_dict(ip: &str) -> Vec<u8> {
    let mut entry = b"d2:ip".to_vec();
    entry.extend(string(ip.as_bytes()));
    entry.extend_from_slice(b"7:peer id20:");
    entry.extend_from_slice(&[7; 20]);
    entry.extend_from_slice(b"4:porti6881ee");
    entry
}

// A listed answer: dictionaries whose `ip` is a whole destination, with
// `.i2p` (as i2psnark's `PeerID(Map)` and libtorrent's SAM lookup take it)
// or without (i2psnark), or a `.b32.i2p` name, and bare 32-byte hashes
// (i2psnark `TrackerInfo.getPeers`, case 2). Each is the destination's
// hash, here, for either router to dial.
#[test]
fn an_i2p_trackers_listed_peers_are_taken_by_hash() {
    let read = |body: &[u8]| {
        crate::bencode::from_bytes::<
            crate::tracker::tracker_comms_http::TrackerResponse<'_, I2pPeers>,
        >(body)
        .unwrap()
        .peers
    };
    let b32 = format!("{THEBLAND_B32}.b32.i2p");
    let dicts = listed(&[
        peer_dict(&format!("{THEBLAND}.i2p")),
        peer_dict(THEBLAND),
        peer_dict(&b32.to_ascii_uppercase()),
        peer_dict("peer.b.i2p"),
        peer_dict("192.0.2.1"),
        // Not a destination: a certificate longer than its bytes.
        peer_dict(&format!("{}AAAA", &THEBLAND[..THEBLAND.len() - 4])),
    ]);
    assert_eq!(
        read(&dicts),
        I2pPeers {
            hashes: vec![thebland(); 3],
            named: 1,
        }
    );
    let hashes = listed(&[
        string(hash(1).as_bytes()),
        string(&[2; 31]),
        b"i5e".to_vec(),
        string(hash(3).as_bytes()),
        peer_dict(THEBLAND),
    ]);
    assert_eq!(read(&hashes).hashes, [hash(1), hash(3), thebland()]);
}

// A list gives at most as many peers as the longest compact answer read.
#[test]
fn an_i2p_trackers_list_is_bounded_as_its_compact_answer_is() {
    use crate::tracker::tracker_comms_http::{MAX_I2P_PEERS, MAX_RESPONSE_LENGTH};
    assert_eq!(MAX_I2P_PEERS, MAX_RESPONSE_LENGTH / 32);
    let entries: Vec<_> = (0..=MAX_I2P_PEERS)
        .map(|_| string(hash(9).as_bytes()))
        .collect();
    let peers = crate::bencode::from_bytes::<
        crate::tracker::tracker_comms_http::TrackerResponse<'_, I2pPeers>,
    >(&listed(&entries))
    .unwrap()
    .peers;
    assert_eq!(peers.hashes.len(), MAX_I2P_PEERS);
}

// A tracker named by its whole destination is read as that destination's
// `.b32.i2p` name, from a torrent and from a magnet's `tr=`, so the base64
// is never case folded; its port, path and query stay as written.
#[test]
fn a_tracker_named_by_its_base64_destination_is_read_by_its_hash() {
    let b32 = format!("{THEBLAND_B32}.b32.i2p");
    for (raw, read) in [
        (
            format!("http://{THEBLAND}.i2p/a"),
            format!("http://{b32}/a"),
        ),
        (
            format!("http://{THEBLAND}.I2P.:8080/announce.php?passkey=Ab"),
            format!("http://{b32}:8080/announce.php?passkey=Ab"),
        ),
        (
            format!("http://{THEBLAND}/announce"),
            format!("http://{b32}/announce"),
        ),
    ] {
        assert_eq!(crate::tracker_url(&raw).unwrap().as_str(), read);
    }
    let magnet = crate::Magnet::parse(&format!(
        "magnet:?xt=urn:btih:{}&tr=http%3A%2F%2F{THEBLAND}.i2p%2Fannounce",
        "a".repeat(40)
    ))
    .unwrap();
    assert_eq!(
        crate::tracker_url(&magnet.trackers[0]).unwrap().as_str(),
        format!("http://{b32}/announce")
    );
    // Any other host is parsed as it was: a name, a hash, a short or broken
    // base64.
    for raw in [
        "http://tracker.thebland.i2p/announce".to_owned(),
        format!("http://{b32}/announce"),
        format!("http://{}.i2p/announce", &THEBLAND[..515]),
        format!("http://{}.i2p/announce", THEBLAND.replace('g', "!")),
        "http://192.0.2.1:6969/announce".to_owned(),
    ] {
        assert_eq!(
            crate::tracker_url(&raw).map(String::from),
            Url::parse(&raw).map(String::from)
        );
    }
}

// The heads of the next `answers.len()` requests made at `listener`, each
// answered with its answer in turn.
fn heads(
    listener: tokio::net::TcpListener,
    answers: Vec<String>,
) -> tokio::task::JoinHandle<Vec<String>> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::spawn(async move {
        let mut heads = Vec::new();
        for answer in answers {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                let mut byte = [0u8; 1];
                socket.read_exact(&mut byte).await.unwrap();
                head.push(byte[0]);
            }
            socket.write_all(answer.as_bytes()).await.unwrap();
            heads.push(String::from_utf8(head).unwrap());
        }
        heads
    })
}

// A tracker named by its whole destination is dialled at the destination's
// hash, and its announce names the host as written in its request line and
// `Host` header, as libtorrent names the host it read from the URL
// (src/http_connection.cpp:195-197): the tracker reads what it reads from a
// tracker named by any other name, with that host. So does a redirect to a
// URL so named.
#[tokio::test]
async fn a_tracker_named_by_its_destination_reads_that_name_as_its_host() {
    use crate::tracker::AnnounceShape;
    use crate::tracker::qbittorrent;
    use crate::tracker::tracker_comms_http::get;

    let empty = "d8:intervali1800e5:peers0:e";
    let ok = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{empty}",
        empty.len()
    );
    let b32 = format!("{THEBLAND_B32}.b32.i2p");
    let named = format!("{THEBLAND}.i2p");
    let reachable: super::Reachable = Arc::new(|_| Ok(()));
    for shape in [&qbittorrent::SHAPE, &AnnounceShape::WEAVER] {
        let listener = listener().await;
        let route = I2pRoute::at(listener.local_addr().unwrap());
        let port = 6969;
        let read = heads(listener, vec![ok.clone(), ok.clone()]);
        for host in ["short.i2p", named.as_str()] {
            let raw = format!("http://{host}:{port}/announce?passkey=Ab");
            get(
                &route,
                &Counting::default(),
                &reachable,
                &crate::tracker_url(&raw).unwrap(),
                crate::core::net::destination_host(&raw),
                crate::NamedBy::Operator,
                None,
                "info_hash=x",
                "Weaver/0.18.0",
                shape,
                false,
                super::COMPLETION_TIMEOUT,
                weaver_tunnel::i2p::session::Caller::SHARED,
            )
            .await
            .unwrap();
        }
        let heads = read.await.unwrap();
        let host_line = |head: &str| {
            head.lines()
                .find(|line| line.to_ascii_lowercase().starts_with("host: "))
                .unwrap()
                .to_owned()
        };
        assert_eq!(host_line(&heads[1])[6..], format!("{named}:{port}"));
        let mut short: Vec<String> = heads[0]
            .replace("short.i2p", &named)
            .lines()
            .map(str::to_owned)
            .collect();
        let mut long: Vec<String> = heads[1].lines().map(str::to_owned).collect();
        // The request line is the same, and so is every header.
        assert_eq!(short[0], long[0]);
        if shape.title_case {
            // libtorrent's shape places its own `Host`.
            assert_eq!(short, long);
        }
        short.sort();
        long.sort();
        assert_eq!(short, long);
        let asked: Vec<String> = route.asked.lock().iter().map(|a| a.0.clone()).collect();
        assert_eq!(asked, ["short.i2p".to_owned(), b32.clone()]);
    }

    // A redirect to the destination's URL is followed to its hash, and named
    // as written.
    let listener = listener().await;
    let route = I2pRoute::at(listener.local_addr().unwrap());
    let moved = format!(
        "HTTP/1.1 302 Found\r\nLocation: http://{named}/moved\r\nContent-Length: 0\r\n\r\n"
    );
    let read = heads(listener, vec![moved, ok.clone()]);
    get(
        &route,
        &Counting::default(),
        &reachable,
        &Url::parse("http://short.i2p/announce").unwrap(),
        None,
        crate::NamedBy::Operator,
        None,
        "info_hash=x",
        "Weaver/0.18.0",
        &qbittorrent::SHAPE,
        false,
        super::COMPLETION_TIMEOUT,
        weaver_tunnel::i2p::session::Caller::SHARED,
    )
    .await
    .unwrap();
    let heads = read.await.unwrap();
    assert!(
        heads[1].starts_with("GET /moved HTTP/1.1\r\nHost: "),
        "{}",
        heads[1]
    );
    assert!(
        heads[1].contains(&format!("\r\nHost: {named}\r\n")),
        "{}",
        heads[1]
    );
    let asked: Vec<String> = route.asked.lock().iter().map(|a| a.0.clone()).collect();
    assert_eq!(asked, ["short.i2p".to_owned(), b32]);
}

// A tracker on I2P is spoken to over plain HTTP or over UDP, never over
// TLS.
#[test]
fn an_i2p_tracker_is_spoken_to_over_http_or_udp() {
    let protocols = super::tests::inert();
    let of = |s: &str| protocols.of(&s.parse().unwrap()).is_some();
    assert!(of("http://tracker.i2p/announce"));
    assert!(!of("https://tracker.i2p/announce"));
    assert!(of("udp://tracker.i2p:6969"));
    assert!(of("https://tracker.example.org/announce"));
    assert!(of("udp://tracker.example.org:6969"));
}

// A UDP tracker on I2P that did not answer in time is counted as a
// timeout; a request that found no place to wait for a reply in time sent
// nothing, so the tracker is not counted slow: it counts as the session's
// own error, as one past the trackers kept does.
#[tokio::test]
async fn a_udp_request_with_no_place_in_time_is_no_tracker_timeout() {
    use super::{TrackerResult, counted_result};
    use crate::i2p::udp::UdpFault;

    let token = CancellationToken::new();
    let udp_sock = crate::test_support::loopback_udp().await;
    let protocols = TrackerProtocols::new(TrackerNet {
        http_clients: crate::test_support::loopback(),
        reachable: reach_all(),
        udp_client: UdpTrackerClient::new_with_socket(token.clone(), udp_sock, None),
        http_announces: HttpAnnounces::default(),
        allow_idna: false,
        contributions: Default::default(),
        timeouts: Default::default(),
        i2p_caller: Caller::of_index(TORRENT),
    });
    let udp = protocols.of(&udp_tracker(hash(9), ":6969")).unwrap();
    let counted = |fault: UdpFault| counted_result::<()>(&Err(anyhow::Error::new(fault)), &**udp);
    assert_eq!(counted(UdpFault::Unanswered), TrackerResult::Timeout);
    assert_eq!(counted(UdpFault::NoPlace), TrackerResult::Error);
    assert_eq!(counted(UdpFault::Busy), TrackerResult::Error);
    token.cancel();
}

/// The `udp://` URL of the tracker at `hash`, by its `.b32.i2p` name.
fn udp_tracker(hash: DestHash, port: &str) -> Url {
    format!(
        "udp://{}.b32.i2p{port}/announce",
        weaver_tunnel::i2p::base32_encode(hash.as_bytes())
    )
    .parse()
    .unwrap()
}

/// What an announce to a UDP tracker on I2P holds after its connection id
/// and transaction id.
fn udp_fields(downloaded: u64, left: u64, uploaded: u64, event: u32, numwant: u32) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&[1; 20]);
    bytes.extend_from_slice(&[2; 20]);
    for counter in [downloaded, left, uploaded] {
        bytes.extend_from_slice(&counter.to_be_bytes());
    }
    for word in [event, 0, 0x5eed, numwant] {
        bytes.extend_from_slice(&word.to_be_bytes());
    }
    bytes.extend_from_slice(&6880u16.to_be_bytes());
    bytes.extend_from_slice(&[2, 9]);
    bytes.extend_from_slice(b"/announce");
    bytes
}

/// Reads the next announce `datagrams` sent to `tracker` under connection
/// id `cid`: its fields after the ids, and its transaction id.
async fn udp_announce(
    datagrams: &mut crate::i2p::fake::FakeDatagrams,
    tracker: DestHash,
    cid: u64,
) -> (Vec<u8>, [u8; 4]) {
    use weaver_tunnel::i2p::session::Sender;
    let sent = datagrams.next().await;
    assert_eq!(
        (sent.to, sent.from_port, sent.to_port, sent.sender),
        (tracker, 6880, 6969, Sender::Hashed)
    );
    assert_eq!(sent.payload[..8], cid.to_be_bytes());
    assert_eq!(sent.payload[8..12], 1u32.to_be_bytes());
    (
        sent.payload[16..].to_vec(),
        sent.payload[12..16].try_into().unwrap(),
    )
}

/// A UDP tracker's answer under `tid`, naming `peers`.
fn udp_answer(tid: [u8; 4], peers: &[DestHash]) -> Vec<u8> {
    let mut reply = 1u32.to_be_bytes().to_vec();
    reply.extend_from_slice(&tid);
    for word in [1800u32, 1, 2] {
        reply.extend_from_slice(&word.to_be_bytes());
    }
    for peer in peers {
        reply.extend_from_slice(peer.as_bytes());
    }
    reply
}

// A UDP tracker on I2P is spoken to over the I2P transport's datagrams,
// as i2psnark speaks to one: a signed connect from port 6880, then hashed
// announces under its connection id, each event once, with the port 6880
// and the counters an HTTP announce gives. The 32-byte hashes it answers
// with are I2P peers. No name is looked up and the route opens nothing.
#[tokio::test(start_paused = true)]
async fn a_udp_tracker_on_i2p_hears_a_connect_and_every_event() {
    use weaver_tunnel::i2p::session::Sender;

    let route = Arc::new(I2pRoute::at(SocketAddr::from((Ipv4Addr::LOCALHOST, 9))));
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let mut datagrams = endpoint.datagrams();
    let i2p = transport(&endpoint);
    let resolver = Arc::new(Counting::default());
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let tracker = hash(9);
    let url = udp_tracker(tracker, "");
    let (mut peers, status) = start(
        &url,
        route.clone(),
        Some(&i2p),
        resolver.clone(),
        &stats,
        &stopped,
        &token,
    )
    .await;

    let connect = datagrams.next().await;
    assert_eq!(
        (
            connect.to,
            connect.from_port,
            connect.to_port,
            connect.sender
        ),
        (tracker, 6880, 6969, Sender::Signed)
    );
    let mut reply = 0u32.to_be_bytes().to_vec();
    reply.extend_from_slice(&connect.payload[12..16]);
    reply.extend_from_slice(&0xc1du64.to_be_bytes());
    reply.extend_from_slice(&3600u16.to_be_bytes());
    datagrams.reply(tracker, 6969, &reply);

    let (fields, tid) = udp_announce(&mut datagrams, tracker, 0xc1d).await;
    assert_eq!(fields, udp_fields(0, 90, 0, 2, 200));
    datagrams.reply(tracker, 6969, &udp_answer(tid, &[hash(3)]));
    assert_eq!(
        i2p.book_endpoint(peers.next().await),
        Some(Endpoint::I2p(hash(3)))
    );

    *stats.stats.lock() = TrackerCommsStats {
        uploaded_bytes: 7,
        ..live(90, 0, true)
    };
    stats.completed.send_replace(true);
    let (fields, tid) = udp_announce(&mut datagrams, tracker, 0xc1d).await;
    assert_eq!(fields, udp_fields(90, 0, 7, 1, 200));
    datagrams.reply(tracker, 6969, &udp_answer(tid, &[hash(5)]));
    assert_eq!(
        i2p.book_endpoint(peers.next().await),
        Some(Endpoint::I2p(hash(5)))
    );

    *stats.stats.lock() = TrackerCommsStats {
        uploaded_bytes: 42,
        torrent_state: TrackerCommsStatsState::Paused,
        ..live(90, 0, false)
    };
    let ((fields, tid), ()) =
        tokio::join!(udp_announce(&mut datagrams, tracker, 0xc1d), peers.stop());
    assert_eq!(fields, udp_fields(90, 0, 42, 3, 0));
    datagrams.reply(tracker, 6969, &udp_answer(tid, &[]));
    stopped.wait_idle().await;
    assert!(datagrams.try_next().is_none(), "one datagram per event");

    let counted = status.counted();
    let udp_counted: u64 = counted.announces[TrackerKind::Udp as usize]
        .iter()
        .flatten()
        .sum();
    assert_eq!(udp_counted, 3, "started, completed and stopped");
    assert_eq!(resolver.0.load(Ordering::SeqCst), 0, "a resolver was asked");
    assert!(route.asked.lock().is_empty());
    assert_eq!(endpoint.binds.load(Ordering::Relaxed), 1);
    token.cancel();
}

// A UDP tracker on I2P that gives an interval under 15 minutes hears its
// next announce 15 minutes after its answer (i2psnark's floor); one that
// gives a longer one, past i2psnark's 8 hours, is waited out.
#[tokio::test(start_paused = true)]
async fn a_udp_tracker_on_i2p_is_announced_to_no_sooner_than_15_minutes() {
    for (given, waited) in [(60u32, 15 * 60u64), (10 * 60 * 60, 10 * 60 * 60)] {
        let route = Arc::new(I2pRoute::at(SocketAddr::from((Ipv4Addr::LOCALHOST, 9))));
        let net = FakeI2p::default();
        let endpoint = net.endpoint(7);
        let mut datagrams = endpoint.datagrams();
        let i2p = transport(&endpoint);
        let stats = manual();
        let stopped = StoppedAnnounces::default();
        let token = CancellationToken::new();
        let tracker = hash(9);
        let url = udp_tracker(tracker, "");
        let (peers, _status) = start(
            &url,
            route,
            Some(&i2p),
            Arc::new(Counting::default()),
            &stats,
            &stopped,
            &token,
        )
        .await;

        let connect = datagrams.next().await;
        let mut reply = 0u32.to_be_bytes().to_vec();
        reply.extend_from_slice(&connect.payload[12..16]);
        reply.extend_from_slice(&0xc1du64.to_be_bytes());
        reply.extend_from_slice(&u16::MAX.to_be_bytes());
        datagrams.reply(tracker, 6969, &reply);

        let (fields, tid) = udp_announce(&mut datagrams, tracker, 0xc1d).await;
        assert_eq!(fields, udp_fields(0, 90, 0, 2, 200));
        let mut answer = udp_answer(tid, &[]);
        answer[8..12].copy_from_slice(&given.to_be_bytes());
        datagrams.reply(tracker, 6969, &answer);
        let answered = tokio::time::Instant::now();

        let sent = datagrams.next().await;
        assert_eq!(answered.elapsed(), Duration::from_secs(waited), "{given} s");
        assert_eq!(sent.to_port, 6969);
        drop(peers);
        token.cancel();
    }
}

/// A route whose I2P is `endpoint`: a tracker's stream opens on the fake
/// network, in memory.
pub(super) struct OnFakeI2p(pub(super) Arc<FakeEndpoint>);

impl HttpClients for OnFakeI2p {
    fn client(
        &self,
        _: Option<HttpTarget<'_>>,
        _: &ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        anyhow::bail!("the route reaches I2P alone, through its leg")
    }

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::clone(&self.0) as Arc<dyn I2pLeg>)
    }
}

/// The next announce a tracker on the fake network hears, unanswered: its
/// stream and query string.
pub(super) async fn heard_on_i2p(
    listener: &dyn weaver_tunnel::pipe::InboundListener,
) -> (weaver_tunnel::pipe::DialedStream, String) {
    use tokio::io::AsyncReadExt;
    let mut stream = listener.accept().await.unwrap().stream;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 1024];
    while !buf.array_windows::<4>().any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0, "the stream closed before the request was read");
        buf.extend_from_slice(&chunk[..n]);
    }
    let request = String::from_utf8(buf).unwrap();
    let target = request.split(' ').nth(1).unwrap();
    (stream, target.split_once('?').unwrap().1.to_owned())
}

// An HTTP tracker on I2P that gives an interval under 15 minutes hears its
// next announce 15 minutes after its answer, as a UDP tracker on I2P does
// (i2psnark, TrackerClient.java:88,963); a longer interval, or a longer
// min interval, is waited out.
#[tokio::test(start_paused = true)]
async fn an_http_tracker_on_i2p_is_announced_to_no_sooner_than_15_minutes() {
    use tokio::io::AsyncWriteExt;
    use weaver_tunnel::i2p::B32Host;
    for (given, min, waited) in [
        (60u64, None, 15 * 60u64),
        (10 * 60 * 60, None, 10 * 60 * 60),
        (60, Some(20 * 60u64), 20 * 60),
    ] {
        let net = FakeI2p::default();
        let endpoint = net.endpoint(7);
        let i2p = transport(&endpoint);
        let tracker = net.endpoint(9);
        let listener = tracker.listen().await.unwrap();
        let stats = manual();
        let stopped = StoppedAnnounces::default();
        let token = CancellationToken::new();
        let url: Url = format!("http://{}/announce", tracker.hash().unwrap().b32_host())
            .parse()
            .unwrap();
        let (peers, _status) = start(
            &url,
            Arc::new(OnFakeI2p(Arc::clone(&endpoint))),
            Some(&i2p),
            Arc::new(Counting::default()),
            &stats,
            &stopped,
            &token,
        )
        .await;

        let (mut stream, q) = heard_on_i2p(&*listener).await;
        assert_eq!(query_param(&q, "event"), Some("started"));
        let body = match min {
            Some(min) => format!("d8:intervali{given}e12:min intervali{min}e5:peers0:e"),
            None => format!("d8:intervali{given}e5:peers0:e"),
        };
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        drop(stream);
        let answered = Instant::now();

        let (_, q) = heard_on_i2p(&*listener).await;
        assert_eq!(
            answered.elapsed(),
            Duration::from_secs(waited),
            "{given} s, min {min:?}"
        );
        assert_eq!(query_param(&q, "event"), None);
        drop(peers);
        token.cancel();
    }
}

// A UDP tracker on I2P over a leg whose router sends no datagrams, as a
// SAM bridge's, fails with the router's typed cause and is shown so; no
// other route or tracker is tried in its place.
#[tokio::test(start_paused = true)]
async fn a_udp_tracker_on_a_leg_without_datagrams_fails_typed() {
    use weaver_tunnel::i2p::session::{DatagramKind, Fault, Unsupported};

    let route = Arc::new(I2pRoute::at(SocketAddr::from((Ipv4Addr::LOCALHOST, 9))));
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let i2p = transport(&endpoint);
    let resolver = Arc::new(Counting::default());
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let url = udp_tracker(hash(9), ":6969");
    let (peers, status) = start(
        &url,
        route.clone(),
        Some(&i2p),
        resolver.clone(),
        &stats,
        &stopped,
        &token,
    )
    .await;
    let mut table = status.subscribe();
    let rows = table
        .wait_for(|rows| rows.iter().any(|r| r.last.is_some()))
        .await
        .unwrap()
        .clone();
    let failed = rows[0].last.as_ref().unwrap().result.as_ref().unwrap_err();
    assert_eq!(
        failed.kind,
        AnnounceErrorKind::I2p(Fault::Unsupported(Unsupported::Datagrams(
            DatagramKind::Raw
        )))
    );
    assert_eq!(resolver.0.load(Ordering::SeqCst), 0);
    assert!(route.asked.lock().is_empty());
    peers.stop().await;
    token.cancel();
}

// A redirect does not take an announce on or off I2P.
#[tokio::test]
async fn a_redirect_on_or_off_i2p_is_refused() {
    let listener = listener().await;
    let route = I2pRoute::at(listener.local_addr().unwrap());
    let tracker: Url = "http://tracker.i2p/announce".parse().unwrap();
    let (resolver, reach) = (Counting::default(), reach_all());
    let get = crate::tracker::tracker_comms_http::get(
        &route,
        &resolver,
        &reach,
        &tracker,
        None,
        crate::core::net::NamedBy::Torrent,
        None,
        "info_hash=%01",
        "Test/1.0",
        &crate::tracker::AnnounceShape::WEAVER,
        false,
        super::COMPLETION_TIMEOUT,
        weaver_tunnel::i2p::session::Caller::SHARED,
    );
    let serve = async {
        let (conn, _) = read_announce(&listener).await;
        let mut response =
            b"HTTP/1.1 302 Found\r\nLocation: http://192.0.2.1/announce\r\nContent-Length: 0\r\n\r\n"
                .as_slice();
        while !response.is_empty() {
            conn.writable().await.unwrap();
            if let Ok(n) = conn.try_write(response) {
                response = &response[n..];
            }
        }
        conn
    };
    let (refused, _conn) = tokio::join!(get, serve);
    let refused = refused.err().expect("the redirect was followed");
    assert!(
        format!("{refused:#}").contains("on or off I2P"),
        "{refused:#}"
    );
    assert_eq!(route.asked.lock().len(), 1);
}

// i2psnark gives an I2P tracker 45 s from the send for its answer's headers
// (I2PSnarkUtil.java:95, EepGet.java:678-700), past the completion timeout
// of a tracker off I2P: a tracker that answers 40 s after the
// announce, silent until then, is taken, and the other tracker of its tier
// is not asked. The tier's order is shuffled, as BEP 12 has it, so the
// test reads which one was asked. Only the test moves the clock.
#[tokio::test(start_paused = true)]
async fn an_i2p_tracker_that_answers_after_40_s_is_taken() {
    let (mut tracker, _) = super::hold_tests::StillTracker::start();
    let route = Arc::new(I2pRoute::at(tracker.addr()));
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let i2p = transport(&endpoint);
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let (first, second): (Url, Url) = (
        "http://first.i2p/announce".parse().unwrap(),
        "http://second.i2p/announce".parse().unwrap(),
    );
    let (peers, status) = start_tiers(
        vec![vec![first.clone(), second.clone()]],
        route.clone(),
        Some(&i2p),
        Arc::new(Counting::default()),
        &stats,
        &stopped,
        &token,
    )
    .await;
    let (conn, q) = tracker.heard().await;
    assert_eq!(super::tests::query_param(&q, "event"), Some("started"));

    let asked: Vec<String> = route.asked.lock().iter().map(|a| a.0.clone()).collect();
    let [host] = asked.as_slice() else {
        panic!("one tracker of the tier is asked: {asked:?}");
    };
    let (taken, other) = match host.as_str() {
        "first.i2p" => (&first, &second),
        "second.i2p" => (&second, &first),
        _ => panic!("asked {host}"),
    };
    let row = |url: &Url| {
        status
            .announces()
            .into_iter()
            .find(|r| r.url == url.as_str())
            .unwrap()
    };

    let answered_at = Duration::from_secs(40);
    assert!(answered_at > super::RECEIVE_TIMEOUT && answered_at > super::COMPLETION_TIMEOUT);
    tokio::time::advance(answered_at).await;
    assert!(row(taken).in_flight);
    super::hold_tests::StillTracker::reply(conn);
    let mut rx = status.subscribe();
    let url = taken.as_str().to_owned();
    rx.wait_for(|rows| {
        rows.iter()
            .any(|r| r.url == url && !r.in_flight && r.last.is_some())
    })
    .await
    .unwrap();

    let answered = row(taken);
    assert!(
        answered.last.as_ref().unwrap().result.is_ok(),
        "{answered:?}"
    );
    assert_eq!(answered.fails, 0);
    let untouched = row(other);
    assert!(
        !untouched.in_flight && untouched.last.is_none(),
        "{untouched:?}"
    );
    assert_eq!(route.asked.lock().len(), 1, "the other tracker was asked");
    // The tracker goes before the run ends: its `stopped` is refused at
    // once rather than held open.
    drop(tracker);
    peers.stop().await;
    stopped.wait_idle().await;
    token.cancel();
}

// An I2P tracker that never answers is given up 45 s after its connection
// opened, not before (i2psnark's header timeout, I2PSnarkUtil.java:95).
#[tokio::test(start_paused = true)]
async fn a_silent_i2p_tracker_is_given_up_at_the_header_timeout() {
    let (mut tracker, _) = super::hold_tests::StillTracker::start();
    let route = Arc::new(I2pRoute::at(tracker.addr()));
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let i2p = transport(&endpoint);
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let url: Url = "http://silent.i2p/announce".parse().unwrap();
    let (peers, status) = start(
        &url,
        route,
        Some(&i2p),
        Arc::new(Counting::default()),
        &stats,
        &stopped,
        &token,
    )
    .await;
    let (_conn, _) = tracker.heard().await;
    let bound = crate::tracker::tracker_comms_http::I2P_HEADER_TIMEOUT;
    tokio::time::advance(bound - Duration::from_millis(1)).await;
    assert!(status.announces()[0].in_flight);
    tokio::time::advance(Duration::from_millis(1)).await;
    let mut rx = status.subscribe();
    rx.wait_for(|rows| !rows[0].in_flight && rows[0].last.is_some())
        .await
        .unwrap();
    let error = status.announces()[0]
        .last
        .clone()
        .unwrap()
        .result
        .unwrap_err();
    assert!(error.message.contains("did not answer"), "{error}");
    assert_eq!(
        error.kind,
        AnnounceErrorKind::I2pGet(weaver_tunnel::i2p::http::I2pGetEnd {
            phase: weaver_tunnel::i2p::http::I2pPhase::Head,
            cause: weaver_tunnel::i2p::http::I2pEndCause::RanOut,
        })
    );
    peers.stop().await;
    stopped.wait_idle().await;
    token.cancel();
}

// An announce on I2P is the bytes the route's client sends off it, under
// either shape: the request line and every header, in order and case, with
// only the host as written in the URL, and `connection: close` last when
// the shape sets no `Connection`, as i2psnark closes it
// (I2PSocketEepGet.java:257-260).
#[tokio::test]
async fn an_announce_on_i2p_is_byte_for_byte_the_routed_one() {
    use crate::tracker::AnnounceShape;
    use crate::tracker::qbittorrent;
    use crate::tracker::tracker_comms_http::get;

    let empty = "d8:intervali1800e5:peers0:e";
    let ok = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{empty}",
        empty.len()
    );
    let reachable: super::Reachable = Arc::new(|_| Ok(()));
    for shape in [&qbittorrent::SHAPE, &AnnounceShape::WEAVER] {
        let mut sent = Vec::new();
        for on_i2p in [true, false] {
            let listener = listener().await;
            let at = listener.local_addr().unwrap();
            let read = heads(listener, vec![ok.clone()]);
            let (raw, route): (String, Arc<dyn HttpClients>) = match on_i2p {
                true => (
                    "http://tracker.i2p:6969/announce?passkey=Ab".to_owned(),
                    Arc::new(I2pRoute::at(at)),
                ),
                false => (
                    format!("http://{at}/announce?passkey=Ab"),
                    crate::test_support::loopback(),
                ),
            };
            get(
                &*route,
                &Counting::default(),
                &reachable,
                &crate::tracker_url(&raw).unwrap(),
                None,
                crate::NamedBy::Operator,
                None,
                "info_hash=x&port=6881",
                "Weaver/0.18.0",
                shape,
                false,
                super::COMPLETION_TIMEOUT,
                weaver_tunnel::i2p::session::Caller::SHARED,
            )
            .await
            .unwrap();
            let [head] = &read.await.unwrap()[..] else {
                unreachable!()
            };
            sent.push(head.replace(&at.to_string(), "tracker.i2p:6969"));
        }
        let routed = match shape
            .headers
            .contains(&crate::tracker::shape::Header::ConnectionClose)
        {
            true => sent[1].clone(),
            false => sent[1].replace("\r\n\r\n", "\r\nconnection: close\r\n\r\n"),
        };
        assert_eq!(sent[0], routed, "{shape:?}");
    }
}

// A tracker on I2P the router does not reach is failed with the router's
// cause: no lease set, a refused lease set, an unanswered open.
#[tokio::test]
async fn an_i2p_tracker_the_router_does_not_reach_carries_its_cause() {
    use weaver_tunnel::i2p::session::{Fault, Refusal, Unreached};
    for fault in [
        Fault::Unreached(Unreached::NotFound),
        Fault::Unreached(Unreached::Refused(Refusal::Expired)),
        Fault::Unreached(Unreached::Unanswered),
    ] {
        let error = announced_through_a_leg_that_answers(fault).await;
        assert_eq!(error.kind, AnnounceErrorKind::I2p(fault), "{error}");
    }
}

// A router that is not up, a session that is not, and a full router reach
// the tracker's failure with their cause as raised, and its message names
// it.
#[tokio::test]
async fn an_i2p_tracker_whose_router_or_session_fails_carries_the_cause() {
    use weaver_tunnel::i2p::session::{
        Blocked, Fault, Lost, NoSessionCause, RouterDownCause, Table,
    };
    for fault in [
        Fault::Lost(Lost::RouterDown(RouterDownCause::Ended)),
        Fault::Lost(Lost::RouterDown(RouterDownCause::Stopped)),
        Fault::Lost(Lost::RouterDown(RouterDownCause::NotRunning)),
        Fault::Lost(Lost::RouterDown(RouterDownCause::Blocked(
            Blocked::InvalidSources,
        ))),
        Fault::Lost(Lost::RouterDown(RouterDownCause::Failed)),
        Fault::NoSession(NoSessionCause::NotOpened),
        Fault::NoSession(NoSessionCause::Ended),
        Fault::NoSession(NoSessionCause::Shut),
        Fault::Busy(Table::Address),
        Fault::Busy(Table::Sessions),
        Fault::Busy(Table::Records),
        Fault::Busy(Table::Names),
        Fault::Busy(Table::Ports),
    ] {
        let error = announced_through_a_leg_that_answers(fault).await;
        assert_eq!(error.kind, AnnounceErrorKind::I2p(fault), "{error}");
        assert!(error.message.contains(&fault.to_string()), "{error}");
    }
}

// The failure of an announce to a tracker on I2P whose leg answers every
// open with `fault`.
async fn announced_through_a_leg_that_answers(
    fault: weaver_tunnel::i2p::session::Fault,
) -> super::AnnounceError {
    let listener = listener().await;
    let route = Arc::new(I2pRoute::at(listener.local_addr().unwrap()));
    *route.leg.refuse.lock() = Some(fault);
    let net = FakeI2p::default();
    let endpoint = net.endpoint(7);
    let i2p = transport(&endpoint);
    let stats = manual();
    let stopped = StoppedAnnounces::default();
    let token = CancellationToken::new();
    let url: Url = "http://tracker.i2p/announce".parse().unwrap();
    let (peers, status) = start(
        &url,
        route.clone(),
        Some(&i2p),
        Arc::new(Counting::default()),
        &stats,
        &stopped,
        &token,
    )
    .await;
    let mut rx = status.subscribe();
    rx.wait_for(|rows| rows[0].last.is_some()).await.unwrap();
    let error = status.announces()[0]
        .last
        .clone()
        .unwrap()
        .result
        .unwrap_err();
    peers.stop().await;
    stopped.wait_idle().await;
    token.cancel();
    error
}

// The stream's open is the connect: its time counts in the 45 s from the
// start, and the headers have 45 s from the open. An open held 30 s, then
// headers 44 s later, are taken; an open never made is given up at 45 s.
#[tokio::test(start_paused = true)]
async fn an_i2p_trackers_open_is_timed_as_its_connect() {
    let bound = crate::tracker::tracker_comms_http::I2P_HEADER_TIMEOUT;
    for opens in [true, false] {
        let (mut tracker, _) = super::hold_tests::StillTracker::start();
        let route = Arc::new(I2pRoute::at(tracker.addr()));
        route.leg.hold.send_replace(true);
        let net = FakeI2p::default();
        let endpoint = net.endpoint(7);
        let i2p = transport(&endpoint);
        let stats = manual();
        let stopped = StoppedAnnounces::default();
        let token = CancellationToken::new();
        let url: Url = "http://held.i2p/announce".parse().unwrap();
        let (peers, status) = start(
            &url,
            route.clone(),
            Some(&i2p),
            Arc::new(Counting::default()),
            &stats,
            &stopped,
            &token,
        )
        .await;
        let mut asked = route.leg.opens.subscribe();
        asked.wait_for(|asked| *asked > 0).await.unwrap();
        let mut rx = status.subscribe();
        if opens {
            tokio::time::advance(Duration::from_secs(30)).await;
            route.leg.hold.send_replace(false);
            let (conn, _) = tracker.heard().await;
            tokio::time::advance(bound - Duration::from_secs(1)).await;
            assert!(status.announces()[0].in_flight);
            super::hold_tests::StillTracker::reply(conn);
            rx.wait_for(|rows| !rows[0].in_flight && rows[0].last.is_some())
                .await
                .unwrap();
            let row = status.announces()[0].clone();
            assert!(row.last.unwrap().result.is_ok());
        } else {
            tokio::time::advance(bound - Duration::from_millis(1)).await;
            assert!(status.announces()[0].in_flight);
            tokio::time::advance(Duration::from_millis(1)).await;
            rx.wait_for(|rows| !rows[0].in_flight && rows[0].last.is_some())
                .await
                .unwrap();
            let error = status.announces()[0]
                .last
                .clone()
                .unwrap()
                .result
                .unwrap_err();
            assert!(error.message.contains("did not answer"), "{error}");
            assert_eq!(
                error.kind,
                AnnounceErrorKind::I2pGet(weaver_tunnel::i2p::http::I2pGetEnd {
                    phase: weaver_tunnel::i2p::http::I2pPhase::Opening,
                    cause: weaver_tunnel::i2p::http::I2pEndCause::RanOut,
                })
            );
        }
        drop(tracker);
        route.leg.hold.send_replace(false);
        peers.stop().await;
        stopped.wait_idle().await;
        token.cancel();
    }
}

/// A route that exits on I2P through a fake endpoint, and builds no
/// client.
struct FakeRoute(Arc<FakeEndpoint>);

impl HttpClients for FakeRoute {
    fn client(
        &self,
        _: Option<HttpTarget<'_>>,
        _: &ClientShape,
    ) -> anyhow::Result<reqwest::Client> {
        anyhow::bail!("the route reaches I2P alone, through its leg")
    }

    fn i2p(&self) -> Option<Arc<dyn I2pLeg>> {
        Some(Arc::clone(&self.0) as Arc<dyn I2pLeg>)
    }
}

/// A GET of `tracker` from `ours` under `shape`, while a tracker at
/// `theirs` takes the stream, reads the request's head and answers with
/// `answer`, then holds the stream open, or drops it when `hang_up`. The
/// GET's outcome, and the head and to-port the tracker received.
async fn get_on_fake(
    ours: &Arc<FakeEndpoint>,
    theirs: &Arc<FakeEndpoint>,
    tracker: &Url,
    shape: &crate::tracker::AnnounceShape,
    answer: &[u8],
    hang_up: bool,
) -> (
    anyhow::Result<crate::tracker::tracker_comms_http::Answer>,
    Option<(String, u16)>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let route = FakeRoute(Arc::clone(ours));
    let (resolver, reach) = (Counting::default(), reach_all());
    let get = crate::tracker::tracker_comms_http::get(
        &route,
        &resolver,
        &reach,
        tracker,
        None,
        crate::core::net::NamedBy::Torrent,
        None,
        "info_hash=%01",
        "Test/1.0",
        shape,
        false,
        super::COMPLETION_TIMEOUT,
        Caller::SHARED,
    );
    let mut held = None;
    let serve = async {
        let (mut stream, port) = theirs.accept_at().await?;
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.ok()?);
        }
        stream.write_all(answer).await.ok()?;
        if !hang_up {
            held = Some(stream);
        }
        Some((String::from_utf8(head).unwrap(), port))
    };
    let (got, heard) = tokio::join!(get, serve);
    drop(held);
    (got, heard)
}

/// The end a GET on I2P that ended short of its answer was given.
fn end_of(e: &anyhow::Error) -> weaver_tunnel::i2p::http::I2pGetEnd {
    *e.downcast_ref::<weaver_tunnel::i2p::http::I2pGetEnd>()
        .unwrap_or_else(|| panic!("no end: {e:#}"))
}

// A GET to a tracker on I2P that ends short of its answer is told by the
// part it ended in and why, typed, to the tracker's row: a stream never
// opened, a request sent and never answered, a head with no length, with
// chunks or with a length and a body that stalls, each at its bound, and
// a stream closed before its head.
#[tokio::test(start_paused = true)]
async fn an_i2p_get_that_ends_short_is_told_by_the_part_it_ended_in() {
    use crate::tracker::tracker_comms_http::{I2P_HEADER_TIMEOUT, I2P_INACTIVITY_TIMEOUT};
    use weaver_tunnel::i2p::http::{Answer, Framed, Framing, I2pEndCause, I2pGetEnd, I2pPhase};
    let net = FakeI2p::default();
    let (ours, theirs) = (net.endpoint(7), net.endpoint(9));
    let tracker: Url = format!("http://{}/announce", theirs.hash().unwrap().b32_host())
        .parse()
        .unwrap();
    let body = |framing| {
        I2pPhase::Body(Framed {
            status: 200,
            framing,
        })
    };
    type Case = (&'static [u8], bool, I2pPhase, I2pEndCause, Option<Duration>);
    let cases: [Case; 5] = [
        (
            b"",
            false,
            I2pPhase::Head,
            I2pEndCause::RanOut,
            Some(I2P_HEADER_TIMEOUT),
        ),
        (
            b"HTTP/1.1 200 OK\r\n\r\nd8:",
            false,
            body(Framing::Close),
            I2pEndCause::RanOut,
            Some(I2P_INACTIVITY_TIMEOUT),
        ),
        (
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nd8:\r\n",
            false,
            body(Framing::Chunked),
            I2pEndCause::RanOut,
            Some(I2P_INACTIVITY_TIMEOUT),
        ),
        (
            b"HTTP/1.1 200 OK\r\nContent-Length: 40\r\n\r\nd8:",
            false,
            body(Framing::Length),
            I2pEndCause::RanOut,
            Some(I2P_INACTIVITY_TIMEOUT),
        ),
        (
            b"",
            true,
            I2pPhase::Head,
            I2pEndCause::Answer(Answer::Incomplete),
            None,
        ),
    ];
    for (answer, hang_up, phase, cause, bound) in cases {
        let shape = &crate::tracker::AnnounceShape::WEAVER;
        let (got, heard) = get_on_fake(&ours, &theirs, &tracker, shape, answer, hang_up).await;
        let e = got.err().expect("the GET ended short");
        assert!(heard.is_some(), "{phase:?}");
        let end = I2pGetEnd { phase, cause };
        assert_eq!(end_of(&e), end, "{e:#}");
        assert_eq!(
            super::AnnounceError::from(&e).kind,
            AnnounceErrorKind::I2pGet(end)
        );
        // A part that ran out ran out at its own bound: the head's from the
        // open, the body's from its last bytes.
        let ran_out = e
            .chain()
            .find_map(|c| c.downcast_ref::<super::Unanswered>());
        assert_eq!(ran_out.map(|u| u.0), bound, "{e:#}");
    }

    // An open the router never answers runs out at the header bound, its
    // part not told apart.
    ours.hold_connects();
    let route = FakeRoute(Arc::clone(&ours));
    let e = crate::tracker::tracker_comms_http::get(
        &route,
        &Counting::default(),
        &reach_all(),
        &tracker,
        None,
        crate::core::net::NamedBy::Torrent,
        None,
        "info_hash=%01",
        "Test/1.0",
        &crate::tracker::AnnounceShape::WEAVER,
        false,
        super::COMPLETION_TIMEOUT,
        Caller::SHARED,
    )
    .await
    .err()
    .expect("the open is never answered");
    let end = I2pGetEnd {
        phase: I2pPhase::Opening,
        cause: I2pEndCause::RanOut,
    };
    assert_eq!(end_of(&e), end, "{e:#}");
    assert_eq!(
        super::AnnounceError::from(&e).kind,
        AnnounceErrorKind::I2pGet(end)
    );
    ours.release_connects();
}

// A request the tracker never reads is still being written when the
// header bound runs out: its end is told as the request's write.
#[tokio::test(start_paused = true)]
async fn an_i2p_get_whose_request_is_never_read_runs_out_in_its_write() {
    use crate::tracker::tracker_comms_http::I2P_HEADER_TIMEOUT;
    use weaver_tunnel::i2p::http::{I2pEndCause, I2pGetEnd, I2pPhase};
    let net = FakeI2p::default();
    let (ours, theirs) = (net.endpoint(7), net.endpoint(9));
    let tracker: Url = format!("http://{}/announce", theirs.hash().unwrap().b32_host())
        .parse()
        .unwrap();
    // A request longer than the stream holds unread, within the longest
    // target a request line may carry (65,534 bytes).
    let query = format!("info_hash=%01&pad={}", "a".repeat(65_480));
    let route = FakeRoute(Arc::clone(&ours));
    let (resolver, reach) = (Counting::default(), reach_all());
    let get = crate::tracker::tracker_comms_http::get(
        &route,
        &resolver,
        &reach,
        &tracker,
        None,
        crate::core::net::NamedBy::Torrent,
        None,
        &query,
        "Test/1.0",
        &crate::tracker::AnnounceShape::WEAVER,
        false,
        super::COMPLETION_TIMEOUT,
        Caller::SHARED,
    );
    // The tracker takes the stream and reads nothing from it.
    let (got, held) = tokio::join!(get, theirs.accept_at());
    assert!(held.is_some());
    let e = got.err().expect("the GET ended short");
    let end = I2pGetEnd {
        phase: I2pPhase::Send,
        cause: I2pEndCause::RanOut,
    };
    assert_eq!(end_of(&e), end, "{e:#}");
    assert_eq!(
        super::AnnounceError::from(&e).kind,
        AnnounceErrorKind::I2pGet(end)
    );
    let ran_out = e
        .chain()
        .find_map(|c| c.downcast_ref::<super::Unanswered>());
    assert_eq!(ran_out.map(|u| u.0), Some(I2P_HEADER_TIMEOUT), "{e:#}");
}

// The line a GET on I2P that ended short logs names the tracker by its
// scheme, host and port alone, and the part it ended in.
#[tokio::test(start_paused = true)]
async fn an_i2p_get_that_ends_short_logs_the_tracker_without_its_passkey() {
    let lines = crate::tests::test_util::LogLines::default();
    let _capture = lines.capture_at("weaver_torrent=debug");
    let net = FakeI2p::default();
    let (ours, theirs) = (net.endpoint(7), net.endpoint(9));
    let host = theirs.hash().unwrap().b32_host();
    let tracker: Url = format!("http://{host}/0123passkey/announce?pk=s3cret")
        .parse()
        .unwrap();
    let shape = &crate::tracker::AnnounceShape::WEAVER;
    let (got, _) = get_on_fake(&ours, &theirs, &tracker, shape, b"", false).await;
    assert!(got.is_err());
    let text = lines.text();
    let line = text
        .lines()
        .find(|line| line.contains("ended short of its answer"))
        .unwrap_or_else(|| panic!("{text}"));
    assert!(line.contains(&format!("http://{host}:80/…")), "{line}");
    assert!(
        line.contains("phase=Head") && line.contains("cause=RanOut"),
        "{line}"
    );
    assert!(
        !line.contains("passkey") && !line.contains("s3cret"),
        "{line}"
    );
}

// A tracker on I2P is opened at the URL's port, or HTTP's when it names
// none, and hears `connection: close`, as i2psnark's announce
// (I2PSocketEepGet.java:142-144, 201, 257-260): once, in the shape's own
// place and case where the shape sets it, else last.
#[tokio::test(start_paused = true)]
async fn an_i2p_tracker_is_opened_at_its_port_and_hears_connection_close() {
    use crate::tracker::AnnounceShape;
    use crate::tracker::qbittorrent;
    let net = FakeI2p::default();
    let (ours, theirs) = (net.endpoint(7), net.endpoint(9));
    let host = theirs.hash().unwrap().b32_host();
    let empty = "d8:intervali1800e5:peers0:e";
    let ok = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{empty}",
        empty.len()
    );
    for (port, to_port) in [("", 80), (":6969", 6969), (":80", 80)] {
        let tracker: Url = format!("http://{host}{port}/announce").parse().unwrap();
        for (shape, close) in [
            (&AnnounceShape::WEAVER, "connection: close\r\n\r\n"),
            (
                &qbittorrent::SHAPE,
                "Connection: close\r\nAccept: */*\r\n\r\n",
            ),
        ] {
            let (got, heard) =
                get_on_fake(&ours, &theirs, &tracker, shape, ok.as_bytes(), false).await;
            assert_eq!(got.unwrap().body, empty.as_bytes());
            let (head, heard_port) = heard.unwrap();
            assert_eq!(heard_port, to_port, "{tracker}");
            assert!(head.ends_with(close), "{head}");
            assert_eq!(head.to_ascii_lowercase().matches("connection:").count(), 1);
        }
    }
}
