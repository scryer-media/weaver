// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A later presence of a torrent, under the same key, sends a tracker
//! its `started` only once what an earlier presence still has out to that
//! tracker has ended (see `TrackerComms::refresh_holds`).

use std::{sync::Arc, time::Duration};

use futures::{FutureExt, StreamExt};
use parking_lot::Mutex;
use tokio_util::sync::CancellationToken;
use url::Url;

use super::tests::{
    ManualStats, STARTED, due, http, http_listener, identity, list, live, no_vote, op, query_param,
    reach_all, read_announce, respond, timed_protocols, v1_hash,
};
use super::{
    StoppedAnnounces, ToldPorts, TrackerAnnounce, TrackerComms, TrackerCommsStats, TrackerSetup,
    TrackerStatus, TrackerTask, TrackerTimeouts,
};
use crate::core::hash_id::Id20;
use crate::tracker::tracker_comms_udp::UdpTrackerClient;

/// A bound no exchange here reaches.
const DAY: Duration = Duration::from_secs(86_400);

/// An answer that names no peer, with an interval no test waits out.
const EMPTY: &str = "d8:intervali1800e5:peers0:e";

/// The counters the torrent holds from the start; every run's own count
/// starts from them.
fn counted(redundant: u64) -> TrackerCommsStats {
    TrackerCommsStats {
        redundant_bytes: redundant,
        ..live(0, 90, false)
    }
}

#[tokio::test(start_paused = true)]
async fn releasing_one_hold_does_not_recheck_every_other_tracker() {
    let token = CancellationToken::new();
    let stopped = StoppedAnnounces::new(DAY);
    let tiers: Vec<_> = (0..128).map(|i| vec![http(&format!("t{i}")).url]).collect();
    let task = run(tiers.clone(), &stopped, 2, &stats(), &token).await;
    let owner = task.status.runs().pop().unwrap();
    let holds: Vec<_> = tiers
        .iter()
        .map(|tier| stopped.hold(owner.peer(), &tier[0]))
        .collect();
    owner.refresh_holds(&mut owner.list.lock());
    assert_eq!(stopped.waiting_runs(), tiers.len());
    super::upkeep_tests::CHECKS.set(0);
    for (tier, hold) in tiers.iter().zip(holds) {
        drop(hold);
        let mut list = owner.list.lock();
        owner.refresh_holds(&mut list);
        assert!(!list.entries[list.positions[&tier[0]]].held);
    }
    let visits = super::upkeep_tests::CHECKS.get();
    assert!(visits <= tiers.len() * 4, "{visits} tracker checks");
    token.cancel();
}

/// A run announcing to `tiers` under the peer id of `byte`s and the test
/// identity's key, reading `stats`. Its announces have no real-time bound:
/// one a test holds unanswered stays out until the test answers it or
/// `stopped`'s bound ends it.
async fn run(
    tiers: Vec<Vec<Url>>,
    stopped: &StoppedAnnounces,
    byte: u8,
    stats: &Arc<ManualStats>,
    token: &CancellationToken,
) -> TrackerTask {
    run_as(tiers, stopped, byte, identity().tracker_key, stats, token).await
}

/// [`run`] under the tracker key `key`.
async fn run_as(
    tiers: Vec<Vec<Url>>,
    stopped: &StoppedAnnounces,
    byte: u8,
    key: u32,
    stats: &Arc<ManualStats>,
    token: &CancellationToken,
) -> TrackerTask {
    let udp_sock = crate::test_support::loopback_udp().await;
    let udp_client = UdpTrackerClient::new_with_socket(token.clone(), udp_sock, None);
    let mut identity = identity();
    identity.peer_id = Id20::new([byte; 20]);
    identity.tracker_key = key;
    TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: v1_hash(),
        identity,
        tiers: op(tiers),
        stats: Box::new(stats.clone()),
        force_interval: None,
        listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
        vote: no_vote(),
        protocols: timed_protocols(
            crate::test_support::loopback(),
            reach_all(),
            udp_client,
            Default::default(),
            false,
            TrackerTimeouts {
                receive: DAY,
                completion: DAY,
            },
        ),
        stopped: stopped.clone(),
        counts: Default::default(),
    })
}

fn stats() -> Arc<ManualStats> {
    Arc::new(ManualStats {
        stats: Mutex::new(counted(1024)),
        completed: tokio::sync::watch::channel(false).0,
    })
}

/// Drives `task`'s run until `until` ends; the run yields no peer
/// meanwhile.
async fn driving<T>(task: &mut TrackerTask, until: impl Future<Output = T>) -> T {
    tokio::select! {
        p = task.peers.next() => panic!("the run yielded {p:?}"),
        r = until => r,
    }
}

/// The next announce `listener` hears, unanswered, while `task` runs.
async fn asked(
    task: &mut TrackerTask,
    listener: &tokio::net::TcpListener,
) -> (tokio::net::TcpStream, String) {
    driving(task, read_announce(listener)).await
}

/// The table's row for the tracker at `url`.
fn row(status: &TrackerStatus, url: &Url) -> TrackerAnnounce {
    status
        .announces()
        .into_iter()
        .find(|a| a.url == url.as_str())
        .expect("the tracker has a row")
}

/// Answers `conn` and waits, while `task` runs, until the answer is taken
/// in: its row holds it and waits for nothing.
async fn answer(task: &mut TrackerTask, url: &Url, conn: tokio::net::TcpStream) {
    respond(conn, EMPTY).await;
    taken_in(task, url).await;
}

/// Waits, while `task` runs, until the tracker at `url` has an answer in
/// its row and waits for nothing.
async fn taken_in(task: &mut TrackerTask, url: &Url) {
    let mut rx = task.status.subscribe();
    let url = url.as_str().to_owned();
    driving(
        task,
        rx.wait_for(|rows| {
            rows.iter()
                .any(|r| r.url == url && !r.in_flight && r.last.is_some())
        }),
    )
    .await
    .unwrap();
}

/// A run that `url` answered `started` and that has stopped since, its
/// `stopped` heard and not answered, the redundant counter grown by 512
/// meanwhile. Returns that `stopped`'s connection.
async fn stopped_unanswered(
    stopped: &StoppedAnnounces,
    listener: &tokio::net::TcpListener,
    url: &Url,
    stats: &Arc<ManualStats>,
    token: &CancellationToken,
) -> tokio::net::TcpStream {
    let mut first = run(vec![vec![url.clone()]], stopped, 2, stats, token).await;
    let (conn, q) = asked(&mut first, listener).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    assert_eq!(query_param(&q, "redundant"), Some("0"));
    answer(&mut first, url, conn).await;
    *stats.stats.lock() = counted(1024 + 512);
    drop(first);
    let (conn, q) = read_announce(listener).await;
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    assert_eq!(query_param(&q, "redundant"), Some("512"));
    conn
}

/// Waits, while `task` runs, until `n` runs wait on what earlier ones
/// have out: each was held at a turn, before it sent `started`.
async fn held(task: &mut TrackerTask, stopped: &StoppedAnnounces, n: usize) {
    driving(task, stopped.until(|s| s.waiting_runs() == n)).await;
}

/// Nothing more has reached `listener`.
fn heard_nothing(listener: &tokio::net::TcpListener) {
    assert!(
        listener.accept().now_or_never().is_none(),
        "the tracker heard more"
    );
}

// A presence starts while the `stopped` of the one before it waits for
// its answer: its `started` waits for that answer and goes right after
// it, counted from zero. Meanwhile the tracker's row is one not yet
// announced to: not in flight, no outcome, no failure, no time set.
#[tokio::test]
async fn a_started_waits_for_the_stopped_before_it_and_goes_once_it_is_answered() {
    let (listener, url) = http_listener().await;
    let token = CancellationToken::new();
    let stopped = StoppedAnnounces::new(DAY);
    let stats = stats();
    let held_stop = stopped_unanswered(&stopped, &listener, &url, &stats, &token).await;

    let mut again = run(vec![vec![url.clone()]], &stopped, 2, &stats, &token).await;
    held(&mut again, &stopped, 1).await;
    heard_nothing(&listener);
    let shown = row(&again.status, &url);
    assert!(!shown.in_flight);
    assert!(shown.last.is_none(), "{:?}", shown.last);
    assert_eq!(shown.next_announce, None);

    respond(held_stop, EMPTY).await;
    let (conn, q) = asked(&mut again, &listener).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    assert_eq!(query_param(&q, "redundant"), Some("0"));
    assert_eq!(query_param(&q, "downloaded"), Some("0"));
    answer(&mut again, &url, conn).await;
    assert_eq!(stopped.outstanding(), 0);

    drop(again);
    let (conn, q) = read_announce(&listener).await;
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    respond(conn, EMPTY).await;
    stopped.wait_idle().await;
    assert_eq!(stopped.outstanding(), 0);
    heard_nothing(&listener);
    token.cancel();
}

/// A tracker on loopback whose accept loop runs on the blocking pool,
/// which holds the paused clock still: time moves only when the test
/// moves it. It hands each request on, unanswered, as it is read.
pub(super) struct StillTracker {
    addr: std::net::SocketAddr,
    stop: Arc<std::sync::atomic::AtomicBool>,
    heard: tokio::sync::mpsc::UnboundedReceiver<(std::net::TcpStream, String)>,
}

impl StillTracker {
    pub(super) fn start() -> (Self, Url) {
        use std::io::Read;
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (tx, heard) = tokio::sync::mpsc::unbounded_channel();
        let stopping = stop.clone();
        tokio::task::spawn_blocking(move || {
            for conn in listener.incoming() {
                if stopping.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                let Ok(mut conn) = conn else { continue };
                let mut buf = Vec::new();
                let mut chunk = [0u8; 1024];
                while !buf.array_windows::<4>().any(|w| w == b"\r\n\r\n") {
                    match conn.read(&mut chunk) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let request = String::from_utf8_lossy(&buf).into_owned();
                let Some((_, query)) = request
                    .split(' ')
                    .nth(1)
                    .and_then(|target| target.split_once('?'))
                else {
                    continue;
                };
                let _ = tx.send((conn, query.to_owned()));
            }
        });
        let url = Url::parse(&format!("http://{addr}/announce")).unwrap();
        (Self { addr, stop, heard }, url)
    }

    /// The next request heard, unanswered, while `task` runs.
    pub(super) async fn next(&mut self, task: &mut TrackerTask) -> (std::net::TcpStream, String) {
        driving(task, self.heard.recv())
            .await
            .expect("the tracker stopped")
    }

    /// Where the tracker listens.
    pub(super) fn addr(&self) -> std::net::SocketAddr {
        self.addr
    }

    /// The next request heard, unanswered, for a run something else drives.
    pub(super) async fn heard(&mut self) -> (std::net::TcpStream, String) {
        self.heard.recv().await.expect("the tracker stopped")
    }

    /// Answers `conn` with an answer that names no peer.
    pub(super) fn reply(mut conn: std::net::TcpStream) {
        use std::io::Write;
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            EMPTY.len()
        );
        conn.write_all(head.as_bytes()).unwrap();
        conn.write_all(EMPTY.as_bytes()).unwrap();
    }
}

impl Drop for StillTracker {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        crate::test_support::knock(self.addr);
    }
}

// A `stopped` the tracker never answers holds the next `started` only
// until the stopped announces' bound ends it: the `started` goes then.
// The clock moves only as the test moves it.
#[tokio::test(start_paused = true)]
async fn a_stopped_never_answered_holds_the_next_started_until_its_bound() {
    const BOUND: Duration = Duration::from_secs(5);
    let (mut tracker, url) = StillTracker::start();
    let token = CancellationToken::new();
    let stopped = StoppedAnnounces::new(BOUND).run_end_within(Duration::ZERO);
    let stats = stats();
    let mut first = run(vec![vec![url.clone()]], &stopped, 2, &stats, &token).await;
    let (conn, q) = tracker.next(&mut first).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    StillTracker::reply(conn);
    taken_in(&mut first, &url).await;
    *stats.stats.lock() = counted(1024 + 512);
    drop(first);
    let (_held_stop, q) = tracker.heard.recv().await.unwrap();
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    assert_eq!(query_param(&q, "redundant"), Some("512"));

    let mut again = run(vec![vec![url.clone()]], &stopped, 2, &stats, &token).await;
    held(&mut again, &stopped, 1).await;
    // Short of the bound, the `stopped` is still out and the run held.
    tokio::time::advance(BOUND - Duration::from_secs(1)).await;
    assert_eq!(stopped.outstanding(), 1);
    assert_eq!(stopped.waiting_runs(), 1);
    assert!(tracker.heard.try_recv().is_err(), "the tracker heard more");

    // At the bound the `stopped` is given up, and the `started` goes.
    tokio::time::advance(Duration::from_secs(1)).await;
    let (_conn, q) = tracker.next(&mut again).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    assert_eq!(query_param(&q, "redundant"), Some("0"));
    assert_eq!(stopped.outstanding(), 0);
    drop(again);
    token.cancel();
}

// A presence under another identity, a fresh peer id and key, is another
// peer to the tracker: its `started` does not wait for the `stopped` of the
// one before it.
#[tokio::test]
async fn a_started_under_another_identity_does_not_wait() {
    let (listener, url) = http_listener().await;
    let token = CancellationToken::new();
    let stopped = StoppedAnnounces::new(DAY);
    let stats = stats();
    let held_stop = stopped_unanswered(&stopped, &listener, &url, &stats, &token).await;

    let key = identity().tracker_key + 1;
    let mut other = run_as(vec![vec![url.clone()]], &stopped, 3, key, &stats, &token).await;
    let (conn, q) = asked(&mut other, &listener).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    assert_eq!(query_param(&q, "peer_id"), Some("%03".repeat(20).as_str()));
    answer(&mut other, &url, conn).await;
    assert_eq!(stopped.waiting_runs(), 0);

    respond(held_stop, EMPTY).await;
    drop(other);
    let (conn, q) = read_announce(&listener).await;
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    respond(conn, EMPTY).await;
    stopped.wait_idle().await;
    token.cancel();
}

// A presence under another client's peer id but the same key, as a tracker
// rule naming another client leaves it, is the same peer to a tracker that
// keeps peers by key: its `started` waits for the `stopped` before it and
// goes once that is answered.
#[tokio::test]
async fn a_started_under_another_peer_id_with_the_same_key_waits() {
    let (listener, url) = http_listener().await;
    let token = CancellationToken::new();
    let stopped = StoppedAnnounces::new(DAY);
    let stats = stats();
    let held_stop = stopped_unanswered(&stopped, &listener, &url, &stats, &token).await;

    let mut renamed = run(vec![vec![url.clone()]], &stopped, 3, &stats, &token).await;
    held(&mut renamed, &stopped, 1).await;
    heard_nothing(&listener);

    respond(held_stop, EMPTY).await;
    let (conn, q) = asked(&mut renamed, &listener).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    assert_eq!(query_param(&q, "peer_id"), Some("%03".repeat(20).as_str()));
    answer(&mut renamed, &url, conn).await;
    assert_eq!(stopped.outstanding(), 0);

    drop(renamed);
    let (conn, q) = read_announce(&listener).await;
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    respond(conn, EMPTY).await;
    stopped.wait_idle().await;
    token.cancel();
}

// The session shuts down while a `started` waits for the `stopped` before
// it: the tracker is sent nothing more, though the `stopped` is answered.
#[tokio::test]
async fn at_shutdown_a_held_started_is_never_sent() {
    let (listener, url) = http_listener().await;
    let token = CancellationToken::new();
    let stopped = StoppedAnnounces::new(DAY);
    let stats = stats();
    let held_stop = stopped_unanswered(&stopped, &listener, &url, &stats, &token).await;

    let mut again = run(vec![vec![url.clone()]], &stopped, 2, &stats, &token).await;
    held(&mut again, &stopped, 1).await;
    stopped.shut_down();
    respond(held_stop, EMPTY).await;
    // The release wakes the run, which turns once and stays held.
    let turns = stopped.turns();
    driving(&mut again, stopped.until(|s| s.turns() > turns)).await;
    heard_nothing(&listener);
    assert!(!row(&again.status, &url).in_flight);

    drop(again);
    stopped.wait_idle().await;
    heard_nothing(&listener);
    assert_eq!(stopped.outstanding(), 0);
    token.cancel();
}

// An announce of any kind left waiting for its answer when a presence
// stopped holds the next presence's `started` to that tracker until it
// ends, as libtorrent's `updating` does. Here the first presence's own
// `started` was never answered, so it is owed no `stopped`.
#[tokio::test]
async fn an_announce_out_at_the_stop_holds_the_next_started() {
    let (listener, url) = http_listener().await;
    let token = CancellationToken::new();
    let stopped = StoppedAnnounces::new(DAY);
    let stats = stats();
    let mut first = run(vec![vec![url.clone()]], &stopped, 2, &stats, &token).await;
    let (out, q) = asked(&mut first, &listener).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    drop(first);

    let mut again = run(vec![vec![url.clone()]], &stopped, 2, &stats, &token).await;
    held(&mut again, &stopped, 1).await;
    heard_nothing(&listener);

    respond(out, EMPTY).await;
    let (conn, q) = asked(&mut again, &listener).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    assert_eq!(query_param(&q, "redundant"), Some("0"));
    answer(&mut again, &url, conn).await;
    assert_eq!(stopped.outstanding(), 0);
    drop(again);
    let (conn, q) = read_announce(&listener).await;
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    respond(conn, EMPTY).await;
    stopped.wait_idle().await;
    token.cancel();
}

// A held tracker is not ready yet, and not failed: it still stands for its
// tier, so the trackers after it in that tier are not tried, as libtorrent
// skips a tracker whose `updating` is set. Another tier announces at once.
#[test]
fn a_held_tracker_keeps_its_tier_and_other_tiers_announce() {
    let now = tokio::time::Instant::now();
    let port = ToldPorts::both(Some(6881));
    let stats = live(0, 90, false);
    let mut list = list(&[&["a", "b"], &["c"]], now);
    let first = list.entries.iter().position(|e| e.tier == 0).unwrap();
    let held = list.entries[first].tracker.clone();
    list.entries[first].held = true;
    list.changed(first);
    assert_eq!(
        due(&mut list, now, port, &stats),
        vec![(http("c"), STARTED)]
    );

    list.entries[first].held = false;
    list.changed(first);
    assert_eq!(due(&mut list, now, port, &stats), vec![(held, STARTED)]);
    assert!(list.entries.iter().all(|e| e.fails == 0));
}

// While one tier's tracker is held, another tier's tracker announces and
// is answered; the held one's `started` goes once the `stopped` before it
// is answered.
#[tokio::test]
async fn another_tier_announces_while_a_tracker_is_held() {
    let (a, a_url) = http_listener().await;
    let (c, c_url) = http_listener().await;
    let token = CancellationToken::new();
    let stopped = StoppedAnnounces::new(DAY);
    let stats = stats();
    let tiers = vec![vec![a_url.clone()], vec![c_url.clone()]];

    let mut first = run(tiers.clone(), &stopped, 2, &stats, &token).await;
    for (listener, url) in [(&a, &a_url), (&c, &c_url)] {
        let (conn, q) = asked(&mut first, listener).await;
        assert_eq!(query_param(&q, "event"), Some("started"));
        answer(&mut first, url, conn).await;
    }
    drop(first);
    let (held_stop, q) = read_announce(&a).await;
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    let (conn, q) = read_announce(&c).await;
    assert_eq!(query_param(&q, "event"), Some("stopped"));
    respond(conn, EMPTY).await;

    let mut again = run(tiers, &stopped, 2, &stats, &token).await;
    let (conn, q) = asked(&mut again, &c).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    answer(&mut again, &c_url, conn).await;
    held(&mut again, &stopped, 1).await;
    heard_nothing(&a);
    let shown = row(&again.status, &a_url);
    assert!(
        !shown.in_flight && shown.last.is_none() && shown.fails == 0,
        "{shown:?}"
    );

    respond(held_stop, EMPTY).await;
    let (conn, q) = asked(&mut again, &a).await;
    assert_eq!(query_param(&q, "event"), Some("started"));
    assert_eq!(query_param(&q, "redundant"), Some("0"));
    answer(&mut again, &a_url, conn).await;
    drop(again);
    for listener in [&a, &c] {
        let (conn, q) = read_announce(listener).await;
        assert_eq!(query_param(&q, "event"), Some("stopped"));
        respond(conn, EMPTY).await;
    }
    stopped.wait_idle().await;
    assert_eq!(stopped.outstanding(), 0);
    token.cancel();
}
