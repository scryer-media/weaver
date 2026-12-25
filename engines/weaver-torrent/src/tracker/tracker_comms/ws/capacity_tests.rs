// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::super::tests::{
    ManualStats, http_listener, identity, live, no_vote, op, reach_all, v1_hash,
};
use super::super::upkeep_tests::table_once;
use super::tests::{handshake, message};
use super::*;
use crate::{
    AddTorrent, AddTorrentOptions, Session, SessionOptions,
    listen::Accept,
    rtc::Fixture,
    storage::StorageFactory,
    stream_connect::{ConnectionKind, Link},
    tests::embedder_util::{MemoryStorageFactory, TestTorrent, isolated_session_opts},
    webtorrent::Signalling,
};
use tokio::sync::watch;

struct Endpoint {
    signalling: Signalling,
    room: watch::Sender<Option<usize>>,
}

impl Endpoint {
    fn new(room: Option<usize>) -> Arc<Self> {
        // Exhausting this fixture's grant must not starve other socket tests.
        let mut signalling = Signalling::default();
        signalling.budget = Arc::new(Budget::default());
        Arc::new(Self {
            signalling,
            room: watch::channel(room).0,
        })
    }
}

impl Accept for Endpoint {
    const KIND: ConnectionKind = ConnectionKind::Rtc;
    async fn accept(&self) -> anyhow::Result<Link> {
        std::future::pending().await
    }
}

impl Fixture for Endpoint {
    fn room(&self) -> Option<usize> {
        *self.room.borrow()
    }
    fn wait(&self) -> BoxFuture<'_, ()> {
        let mut room = self.room.subscribe();
        Box::pin(async move {
            room.wait_for(Option::is_some).await.unwrap();
        })
    }

    fn signal(&self) -> &Signalling {
        &self.signalling
    }
    fn watch(&self, _: ListenPort) {}
    fn offered(&self, _: Id20, _: &Url, offer: Remote) -> Option<weaver_webrtc::sdp::Description> {
        Some(weaver_webrtc::sdp::Description::local(
            [4; 24],
            [5; 32],
            Some(&offer.description),
            &[],
        ))
    }
}

async fn route(
    endpoint: Arc<Endpoint>,
    token: &CancellationToken,
) -> (tokio::net::TcpListener, Url, TrackerProtocols) {
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let protocols = TrackerProtocols::new(TrackerNet {
        i2p_caller: weaver_tunnel::i2p::session::Caller::SHARED,
        timeouts: Default::default(),
        http_clients: crate::test_support::loopback(),
        reachable: reach_all(),
        udp_client: UdpTrackerClient::new_with_socket(
            token.clone(),
            crate::test_support::loopback_udp().await,
            None,
        ),
        http_announces: Default::default(),
        allow_idna: false,
        contributions: AnnounceContributions::default().with_rtc(Ok(endpoint)),
    });
    (listener, url, protocols)
}

async fn start(
    endpoint: Arc<Endpoint>,
    stats: Arc<ManualStats>,
    token: &CancellationToken,
) -> (tokio::net::TcpListener, TrackerTask) {
    let (listener, url, protocols) = route(endpoint, token).await;
    let task = TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: v1_hash(),
        identity: identity(),
        tiers: op(vec![vec![url]]),
        stats: Box::new(stats),
        force_interval: None,
        listen_port: watch::channel(ToldPorts::both(Some(6881))).1,
        vote: no_vote(),
        protocols,
        stopped: Default::default(),
        counts: Default::default(),
    });
    (listener, task)
}

fn downloading() -> Arc<ManualStats> {
    Arc::new(ManualStats {
        stats: Mutex::new(live(0, 42, false)),
        completed: watch::channel(false).0,
    })
}

fn answer(sent: &weaver_json::Value) -> Message {
    answer_with_seeders(sent, 1)
}

fn answer_with_seeders(sent: &weaver_json::Value, seeders: u32) -> Message {
    Message::Text(
        weaver_json::json!({
            "action": "announce", "info_hash": sent["info_hash"], "interval": 120, "complete": seeders
        })
        .to_string()
        .into(),
    )
}

#[tokio::test(start_paused = true)]
async fn full_socket_stops_every_accepted_start_under_queue_pressure() {
    let _clock = crate::upnp::tests::hold_clock();
    let token = CancellationToken::new();
    let (listener, url, protocols) = route(Endpoint::new(Some(0)), &token).await;
    let stopped = StoppedAnnounces::default();
    let mut tasks = Vec::new();
    let mut accepted = HashSet::new();
    let mut stream = None;
    for i in 0..u8::try_from(MEMBERS).unwrap() {
        let hash = Id20::new([i; 20]);
        let mut task = TrackerComms::start_with_tiers(TrackerSetup {
            info_hashes: InfoHashes {
                v1: Some(hash),
                v2: None,
            },
            identity: identity(),
            tiers: op(vec![vec![url.clone()]]),
            stats: Box::new(downloading()),
            force_interval: None,
            listen_port: watch::channel(ToldPorts::both(Some(6881))).1,
            vote: no_vote(),
            protocols: protocols.clone(),
            stopped: stopped.clone(),
            counts: Default::default(),
        });
        if stream.is_none() {
            stream = Some(tokio::select! {
                _ = task.peers.next() => panic!("unexpected peer"),
                s = handshake(&listener) => s,
            });
        }
        let socket = stream.as_mut().unwrap();
        let sent = tokio::select! {
            _ = task.peers.next() => panic!("unexpected peer"),
            _ = listener.accept() => panic!("second socket before capacity"),
            m = message(socket) => m,
        };
        assert_eq!(sent["event"], "started");
        let key = char::from(i).to_string().repeat(20);
        assert_eq!(sent["info_hash"], key);
        socket.send(answer(&sent)).await.unwrap();
        let rows = table_once(&task.status, &mut task.peers, |r| r[0].last.is_some()).await;
        rows[0].last.as_ref().unwrap().result.as_ref().unwrap();
        assert!(accepted.insert(key));
        tasks.push(task);
        // One turn of the production 20 announces/s limiter.
        tokio::time::advance(actor::SEND_INTERVAL).await;
    }
    let socket = tasks[0]
        .status
        .0
        .signalling
        .active
        .lock()
        .sockets
        .values()
        .next()
        .unwrap()
        .upgrade()
        .unwrap();
    assert_eq!(socket.members.lock().len(), 250);
    let mut ordinary = Vec::new();
    for task in &tasks {
        let owner = &task.status.runs()[0];
        let (reply, rx) = oneshot::channel();
        socket
            .normal
            .try_send(Request {
                hash: owner.info_hash,
                peer: rtc_peer_id(owner.identity.peer_id),
                event: None,
                stats: owner.stats.get(),
                wanted: 0,
                owner: Arc::downgrade(owner),
                departure: None,
                reply,
            })
            .unwrap();
        ordinary.push(rx);
    }
    assert_eq!(socket.normal.capacity(), 0);
    let announcing = crate::Announcing::default();
    let leave = announcing.leaving();
    for task in tasks {
        let status = &task.status;
        assert!(status.hand_over(&announcing, leave, Id20::default(), Default::default()));
    }
    // Hold virtual time through real socket delivery. Urgent stops need
    // no pacing tick, even if the kernel takes several turns to deliver.
    let stopped_at = tokio::time::Instant::now();
    let mut stream = stream.unwrap();
    let read = async {
        while !accepted.is_empty() {
            let stop = message(&mut stream).await;
            assert_eq!(stop["event"], "stopped");
            assert!(accepted.remove(stop["info_hash"].as_str().unwrap()));
            assert_eq!(stop["numwant"], 0);
            assert!(stop.get("offers").is_none());
        }
    };
    tokio::join!(read, stopped.wait_idle());
    socket.closed.cancelled().await;
    assert_eq!(
        tokio::time::Instant::now(),
        stopped_at,
        "stops must not consume a pacing tick"
    );
    assert!(!socket.cancel.is_cancelled(), "stop deadline expired");
    for rx in ordinary {
        assert!(rx.await.is_err());
    }
    token.cancel();
}

#[tokio::test]
async fn answers_follow_the_announce_and_address_the_offering_peer() {
    let token = CancellationToken::new();
    let endpoint = Endpoint::new(Some(1));
    let (listener, TrackerTask { mut peers, status }) =
        start(endpoint, downloading(), &token).await;
    let mut stream = tokio::select! {
        _ = peers.next() => panic!("unexpected peer"),
        s = handshake(&listener) => s,
    };
    let first = message(&mut stream).await;
    assert_eq!(first["event"], "started");
    let offer = &first["offers"][0];
    let incoming = weaver_json::json!({
        "action":"announce","info_hash":first["info_hash"],"peer_id":"abcdefghijklmnopqrst",
        "offer_id":offer["offer_id"],"offer":offer["offer"]
    });
    stream
        .send(Message::Text(incoming.to_string().into()))
        .await
        .unwrap();
    stream.send(answer(&first)).await.unwrap();
    table_once(&status, &mut peers, |r| r[0].last.is_some()).await;
    let response = tokio::select! {
        _ = peers.next() => panic!("unexpected peer"),
        m = message(&mut stream) => m,
    };
    assert_eq!(response["to_peer_id"], incoming["peer_id"]);
    assert_eq!(response["peer_id"], first["peer_id"]);
    assert_eq!(response["info_hash"], first["info_hash"]);
    assert_eq!(response["offer_id"], incoming["offer_id"]);
    assert_eq!(response["left"], 42);
    assert_eq!(response["answer"]["type"], "answer");
    assert!(
        weaver_webrtc::sdp::Description::parse(response["answer"]["sdp"].as_str().unwrap(), true)
            .is_ok()
    );
    token.cancel();
}

#[derive(Clone, Copy)]
enum Failure {
    Status,
    Upgrade,
    Unreadable,
    Closed,
    Timeout,
    Budget,
}

async fn tracker_failure(case: Failure, expected: &str) {
    use super::super::tests::read_request;
    use tokio::io::AsyncWriteExt;
    let token = CancellationToken::new();
    let endpoint = Endpoint::new(Some(0));
    let (listener, TrackerTask { mut peers, status }) =
        start(endpoint.clone(), downloading(), &token).await;
    let _full = matches!(case, Failure::Budget).then(|| {
        endpoint
            .signalling
            .budget
            .reserve(Class::Signalling, 16 << 20)
            .unwrap()
    });
    let mut held = None;
    match case {
        Failure::Budget => {}
        Failure::Status | Failure::Upgrade => {
            let (mut tcp, _) = tokio::select! {
                _=peers.next()=>panic!("unexpected peer"),
                r=read_request(&listener)=>r,
            };
            let code = if matches!(case, Failure::Status) {
                "403 Forbidden"
            } else {
                "101 Switching Protocols"
            };
            tcp.write_all(format!("HTTP/1.1 {code}\r\nContent-Length: 0\r\n\r\n").as_bytes())
                .await
                .unwrap();
        }
        _ => {
            let mut stream = tokio::select! {
                _=peers.next()=>panic!("unexpected peer"),
                s=handshake(&listener)=>s,
            };
            assert_eq!(message(&mut stream).await["event"], "started");
            match case {
                Failure::Closed => stream.close(None).await.unwrap(),
                Failure::Unreadable => {
                    for _ in 0..10 {
                        stream.send(Message::Text("{".into())).await.unwrap()
                    }
                }
                Failure::Timeout => {
                    tokio::time::pause();
                    tokio::time::advance(COMPLETION_TIMEOUT).await;
                }
                _ => unreachable!(),
            }
            held = Some(stream);
        }
    }
    let rows = table_once(&status, &mut peers, |r| r[0].last.is_some()).await;
    let error = rows[0].last.as_ref().unwrap().result.as_ref().unwrap_err();
    assert!(error.message().contains(expected), "{error}");
    assert!(!error.message().contains("/announce"));
    drop(held);
    token.cancel();
}
#[tokio::test]
async fn http_status_reaches_the_row() {
    tracker_failure(Failure::Status, "403").await;
}
#[tokio::test]
async fn refused_upgrade_reaches_the_row() {
    tracker_failure(Failure::Upgrade, "upgrade").await;
}
#[tokio::test]
async fn unreadable_reply_reaches_the_row() {
    tracker_failure(Failure::Unreadable, "unreadable").await;
}
#[tokio::test]
async fn peer_close_reaches_the_row() {
    tracker_failure(Failure::Closed, "closed").await;
}
#[tokio::test]
async fn timeout_reaches_the_row() {
    tracker_failure(Failure::Timeout, "timed out").await;
}
#[tokio::test]
async fn full_budget_reaches_the_row() {
    tracker_failure(Failure::Budget, "budget").await;
}

#[tokio::test]
async fn socket_admission_preserves_signalling_progress() {
    use super::super::tests::read_request;
    let token = CancellationToken::new();
    let endpoint = Endpoint::new(Some(0));
    // 107 sockets fit in 16 MiB, but the final one would leave less
    // than the headroom required for even one fresh offer.
    let budget = endpoint.signalling.budget.clone();
    let _sockets = budget
        .reserve(Class::Signalling, 106 * SOCKET_SPACE)
        .unwrap();
    let (listener, TrackerTask { mut peers, status }) =
        start(endpoint, downloading(), &token).await;
    let rows = tokio::select! {
        _ = read_request(&listener) => panic!("admitted a socket without signalling room"),
        rows = table_once(&status, &mut peers, |r| r[0].last.is_some()) => rows,
    };
    let error = rows[0].last.as_ref().unwrap().result.as_ref().unwrap_err();
    assert!(error.message().contains("budget"), "{error}");
    let _answer = budget
        .reserve_with_headroom(Class::Signalling, OUTGOING, SOCKET_SPACE)
        .unwrap();
    let _offer = budget
        .reserve_with_headroom(Class::Signalling, 1024, SOCKET_SPACE)
        .unwrap();
    token.cancel();
}

#[tokio::test]
async fn concurrent_upgrades_cannot_spend_the_same_read_credit() {
    use super::super::tests::read_request;

    let token = CancellationToken::new();
    let endpoint = Endpoint::new(Some(0));
    // Beyond the signalling reserve, two writers fit but only one can
    // receive a frame. Hold the first socket inside the upgrade so
    // neither actor has started reading yet.
    let _held = endpoint
        .signalling
        .budget
        .reserve(
            Class::Signalling,
            (16 << 20) - 3 * SOCKET_SPACE - OUTGOING + INCOMING,
        )
        .unwrap();
    let (first, mut opening) = start(endpoint.clone(), downloading(), &token).await;
    let _pending = tokio::select! {
        _ = opening.peers.next() => panic!("unexpected peer"),
        request = read_request(&first) => request,
    };

    let (second, TrackerTask { mut peers, status }) = start(endpoint, downloading(), &token).await;
    let rows = tokio::select! {
        _ = read_request(&second) => panic!("started an upgrade without receive space"),
        rows = table_once(&status, &mut peers, |r| r[0].last.is_some()) => rows,
    };
    let error = rows[0].last.as_ref().unwrap().result.as_ref().unwrap_err();
    assert!(error.message().contains("budget"), "{error}");
    token.cancel();
}

#[tokio::test]
async fn valid_tracker_messages_reset_the_bad_message_count() {
    let token = CancellationToken::new();
    let (listener, TrackerTask { mut peers, status }) =
        start(Endpoint::new(Some(0)), downloading(), &token).await;
    let mut stream = tokio::select! {
        _ = peers.next() => panic!("unexpected peer"),
        s = handshake(&listener) => s,
    };
    let first = message(&mut stream).await;
    for _ in 0..2 {
        for _ in 0..9 {
            stream.send(Message::Text("{".into())).await.unwrap();
        }
        stream
            .send(Message::Text(r#"{"failure reason":"missing hash"}"#.into()))
            .await
            .unwrap();
    }
    stream.send(answer(&first)).await.unwrap();
    table_once(&status, &mut peers, |r| r[0].last.is_some()).await;
    assert_eq!(status.counted().unassigned_refusals, 2);
    assert_eq!(status.counted().unreadable_messages, 18);
    assert_eq!(status.announces()[0].fails, 0);
    drop(peers);
    assert_eq!(message(&mut stream).await["event"], "stopped");
    token.cancel();
}

#[tokio::test(start_paused = true)]
async fn unanswered_ping_retires_the_silent_socket() {
    use tokio::io::AsyncReadExt;
    let _clock = crate::upnp::tests::hold_clock();
    let token = CancellationToken::new();
    let endpoint = Endpoint::new(Some(0));
    let (listener, TrackerTask { mut peers, status }) =
        start(endpoint, downloading(), &token).await;
    let mut stream = tokio::select! {
        _=peers.next()=>panic!("unexpected peer"),
        s=handshake(&listener)=>s,
    };
    let first = message(&mut stream).await;
    stream.send(answer(&first)).await.unwrap();
    table_once(&status, &mut peers, |r| r[0].last.is_some()).await;
    let closed = status
        .0
        .signalling
        .active
        .lock()
        .sockets
        .values()
        .next()
        .unwrap()
        .upgrade()
        .unwrap()
        .closed
        .clone();
    tokio::time::advance(FLOOR).await;
    let mut raw = stream.into_inner();
    let mut ping = [0; 6];
    raw.read_exact(&mut ping).await.unwrap();
    assert_eq!(ping[0], 0x89);
    // Read raw bytes so the tracker never automatically sends a pong.
    tokio::time::advance(COMPLETION_TIMEOUT).await;
    assert_eq!(
        raw.read(&mut ping).await.unwrap(),
        0,
        "another ping on a dead stream"
    );
    use crate::session_stats::tracker::WebSocketEvent as Ws;
    closed.cancelled().await;
    let counts = status.counted().websocket;
    for event in [Ws::Dial, Ws::Open, Ws::Ping, Ws::Silent, Ws::Timeout] {
        assert_eq!(counts[event as usize], 1, "{event:?}");
    }
    token.cancel();
}

#[tokio::test(start_paused = true)]
async fn periodic_with_no_free_slots_still_announces() {
    full_route(false).await;
}

#[tokio::test(start_paused = true)]
async fn completion_with_no_free_slots_still_announces() {
    full_route(true).await;
}

async fn full_route(completing: bool) {
    let _clock = crate::upnp::tests::hold_clock();
    let token = CancellationToken::new();
    let endpoint = Endpoint::new(Some(1));
    let stats = downloading();
    let (listener, TrackerTask { mut peers, status }) =
        start(endpoint.clone(), stats.clone(), &token).await;
    let mut stream = tokio::select! {
        _ = peers.next() => panic!("unexpected peer"),
        s = handshake(&listener) => s,
    };
    let first = message(&mut stream).await;
    assert_eq!(first["event"], "started");
    stream.send(answer(&first)).await.unwrap();
    table_once(&status, &mut peers, |r| r[0].last.is_some()).await;

    tokio::time::advance(actor::SEND_INTERVAL).await;
    endpoint.room.send_replace(Some(0));
    if completing {
        *stats.stats.lock() = live(42, 0, true);
        stats.completed.send_replace(true);
    } else {
        assert!(status.reannounce(Duration::ZERO, None, true));
    }
    let next = tokio::select! {
        rows = table_once(&status, &mut peers, |r| r[0].fails != 0) =>
            panic!("a full route failed the announce: {rows:?}"),
        m = message(&mut stream) => m,
    };
    assert_eq!(next["event"].as_str(), completing.then_some("completed"));
    assert_eq!(next["numwant"], 0);
    assert!(next.get("offers").is_none());
    // Only the second reply carries this count. The initial idle row
    // cannot satisfy the wait while the scheduler picks up the request.
    stream.send(answer_with_seeders(&next, 13)).await.unwrap();
    let rows = table_once(&status, &mut peers, |r| {
        r[0].last
            .as_ref()
            .is_some_and(|a| a.result.as_ref().is_ok_and(|ok| ok.seeders == Some(13)))
    })
    .await;
    assert_eq!(rows[0].fails, 0);
    drop(peers);
    assert_eq!(message(&mut stream).await["event"], "stopped");
    token.cancel();
}

#[tokio::test]
async fn no_udp_waits_without_failing_and_wakes_on_return() {
    let token = CancellationToken::new();
    let endpoint = Endpoint::new(None);
    let (listener, TrackerTask { mut peers, status }) =
        start(endpoint.clone(), downloading(), &token).await;
    let rows = table_once(&status, &mut peers, |r| r[0].last.is_some()).await;
    let row = &rows[0];
    assert_eq!(row.fails, 0, "missing UDP must not trigger tracker backoff");
    assert!(!row.in_flight);
    assert!(row.next_announce.is_none());
    let reason = row.last.as_ref().unwrap().result.as_ref().unwrap_err();
    assert_eq!(reason.kind, AnnounceErrorKind::Skipped);
    assert!(reason.message().contains("UDP"));

    endpoint.room.send_replace(Some(0));
    let mut stream = tokio::select! {
        _ = peers.next() => panic!("unexpected peer"),
        s = handshake(&listener) => s,
    };
    let first = message(&mut stream).await;
    assert_eq!(first["event"], "started");
    assert_eq!(first["numwant"], 0);
    stream.send(answer(&first)).await.unwrap();
    table_once(&status, &mut peers, |r| {
        r[0].last.as_ref().is_some_and(|l| l.result.is_ok())
    })
    .await;
    drop(peers);
    assert_eq!(message(&mut stream).await["event"], "stopped");
    token.cancel();
}

#[tokio::test]
async fn offers_fit_the_torrents_remaining_peer_slots() {
    check_offer_room(false).await;
}

#[tokio::test]
async fn queued_announce_rechecks_room_after_upgrade() {
    check_offer_room(true).await;
}

async fn check_offer_room(fill_during_upgrade: bool) {
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let dir = tempfile::TempDir::new().unwrap();
    let session = Session::new_with_opts(
        dir.path().into(),
        SessionOptions {
            rtc: Some(Endpoint::new(Some(10))),
            disable_trackers: false,
            http_client: Some(crate::test_support::loopback()),
            ..isolated_session_opts(false)
        },
    )
    .await
    .unwrap();
    let torrent = TestTorrent::new("room", 2048, 1024).await.unwrap();
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent),
            Some(AddTorrentOptions {
                peer_limit: Some(2),
                storage_factory: Some(MemoryStorageFactory::default().clone_box()),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    let reserve = || {
        let live = handle.live().unwrap();
        live.reserve_rtc(crate::rtc::OfferedBy::Us).unwrap()
    };
    let _reserved = reserve();
    handle.add_trackers(op(vec![vec![url]]).tiers);
    let (conn, request) = super::super::tests::read_request(&listener).await;
    // The announce already entered the socket queue with one slot free.
    let _last = fill_during_upgrade.then(reserve);
    let mut stream = super::tests::finish_upgrade(conn, &request).await;
    let sent = message(&mut stream).await;
    assert_eq!(sent["event"], "started");
    if fill_during_upgrade {
        assert_eq!(sent["numwant"], 0);
        assert!(sent.get("offers").is_none());
    } else {
        assert_eq!(sent["numwant"], 1);
        assert_eq!(sent["offers"].as_array().unwrap().len(), 1);
    }
    stream.send(answer(&sent)).await.unwrap();
    handle
        .tracker_status()
        .unwrap()
        .subscribe()
        .wait_for(|rows| rows[0].last.is_some())
        .await
        .unwrap();
    // A peer's offer is answered with a place free or none.
    let offer = weaver_webrtc::sdp::Description::local([2; 24], [2; 32], None, &[]);
    let incoming = weaver_json::json!({
        "action": "announce", "info_hash": sent["info_hash"], "peer_id": "abcdefghijklmnopqrst",
        "offer_id": "tsrqponmlkjihgfedcba",
        "offer": {"type": "offer", "sdp": offer.encode().to_string()},
    });
    stream
        .send(Message::Text(incoming.to_string().into()))
        .await
        .unwrap();
    let reply = message(&mut stream).await;
    assert_eq!(reply["to_peer_id"], incoming["peer_id"]);
    assert_eq!(reply["offer_id"], incoming["offer_id"]);
    assert_eq!(reply["answer"]["type"], "answer");
    session.stop().await;
}
