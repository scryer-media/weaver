// SPDX-License-Identifier: GPL-3.0-or-later
use super::super::tests::{
    ManualStats, http_listener, identity, live, no_vote, op, reach_all, read_request, v1_hash,
};
use super::super::upkeep_tests::table_once;
use super::*;
use crate::rtc::{Fixture, RtcEndpoint};
use crate::{
    listen::Accept,
    stream_connect::{ConnectionKind, Link},
    webtorrent::Signalling,
};
use aws_lc_rs::digest::{SHA1_FOR_LEGACY_USE_ONLY, digest};
use base64::{Engine, engine::general_purpose::STANDARD};
use tokio::io::AsyncWriteExt;
use tokio_tungstenite::{WebSocketStream, tungstenite::protocol::Role};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct TestEndpoint(Signalling, Arc<Mutex<Option<Id20>>>);
impl Accept for TestEndpoint {
    const KIND: ConnectionKind = ConnectionKind::Rtc;
    async fn accept(&self) -> anyhow::Result<Link> {
        std::future::pending().await
    }
}
impl Fixture for TestEndpoint {
    fn room(&self) -> Option<usize> {
        Some(10)
    }
    fn check_offer(&self, hash: Id20) -> anyhow::Result<()> {
        anyhow::ensure!(*self.1.lock() != Some(hash), "fixture cannot create offer");
        Ok(())
    }
    fn signal(&self) -> &Signalling {
        &self.0
    }
    fn watch(&self, _: ListenPort) {}
}

pub(crate) async fn handshake(
    listener: &tokio::net::TcpListener,
) -> WebSocketStream<tokio::net::TcpStream> {
    handshake_request(listener).await.0
}

async fn handshake_request(
    listener: &tokio::net::TcpListener,
) -> (WebSocketStream<tokio::net::TcpStream>, String) {
    let (conn, request) = read_request(listener).await;
    (finish_upgrade(conn, &request).await, request)
}

pub(super) async fn finish_upgrade(
    mut conn: tokio::net::TcpStream,
    request: &str,
) -> WebSocketStream<tokio::net::TcpStream> {
    assert!(request.starts_with("GET /announce HTTP/1.1"));
    let nonce = request
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.eq_ignore_ascii_case("sec-websocket-key"))
        .unwrap()
        .1
        .trim();
    let accept = STANDARD.encode(digest(
        &SHA1_FOR_LEGACY_USE_ONLY,
        format!("{nonce}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
    ));
    conn.write_all(format!("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n").as_bytes()).await.unwrap();
    WebSocketStream::from_raw_socket(conn, Role::Server, None).await
}

#[tokio::test]
async fn websocket_uses_weaver_even_when_the_http_profile_is_qbittorrent() {
    use crate::tracker::qbittorrent as profile;
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let token = CancellationToken::new();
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
        contributions: AnnounceContributions::default()
            .with_rtc(Ok(Arc::new(TestEndpoint::default()))),
    });
    let stats = Arc::new(ManualStats {
        stats: Mutex::new(TrackerCommsStats {
            corrupt_bytes: 128,
            ..live(0, 32768, false)
        }),
        completed: tokio::sync::watch::channel(false).0,
    });
    let (id, hash) = profile::captured_ws_identity(identity());
    let TrackerTask { mut peers, status } = TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: InfoHashes {
            v1: Some(hash),
            v2: None,
        },
        identity: id,
        tiers: op(vec![vec![url]]),
        stats: Box::new(stats.clone()),
        force_interval: None,
        listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
        vote: no_vote(),
        protocols,
        stopped: Default::default(),
        counts: Default::default(),
    });
    let (mut stream, request) = tokio::select! {
        _=peers.next()=>panic!("unexpected peer"),
        s=handshake_request(&listener)=>s,
    };
    let start = stream.next().await.unwrap().unwrap();
    let text = start.to_text().unwrap();
    let agent = request
        .lines()
        .filter_map(|line| line.split_once(": "))
        .find(|(key, _)| key.eq_ignore_ascii_case("user-agent"))
        .unwrap()
        .1;
    assert_eq!(agent, crate::client_name_and_version());
    let start: weaver_json::Value = weaver_json::from_str(text).unwrap();
    let peer = start["peer_id"].as_str().unwrap();
    assert_eq!(
        &peer.as_bytes()[..8],
        &crate::core::peer_id::weaver_prefix(crate::version())
    );
    assert_eq!(&peer[8..], "EHw4WXxkZX1c");
    assert!(start.get("key").is_none() && start.get("corrupt").is_none());
    assert_eq!(start["event"], "started");
    assert_eq!(start["left"], 32768);
    assert_eq!(start["numwant"], 10);
    assert_eq!(start["offers"].as_array().unwrap().len(), 10);
    stream
        .send(Message::Text(
            weaver_json::json!({"action":"announce","info_hash":start["info_hash"],"interval":120})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    table_once(&status, &mut peers, |r| r[0].last.is_some()).await;
    stats.stats.lock().corrupt_bytes += 256;
    status.end_rtc_for_ssl();
    let stop = message(&mut stream).await;
    assert_eq!(stop["event"], "stopped");
    assert_eq!(stop["peer_id"], start["peer_id"]);
    assert!(stop.get("key").is_none() && stop.get("corrupt").is_none());
    assert_eq!(stop["numwant"], 0);
    assert!(stop.get("offers").is_none());
    token.cancel();
}
pub(crate) async fn message(
    stream: &mut WebSocketStream<tokio::net::TcpStream>,
) -> weaver_json::Value {
    let packet = stream.next().await.unwrap().unwrap();
    weaver_json::from_str(packet.to_text().unwrap()).unwrap()
}

#[tokio::test]
async fn websocket_events_are_acknowledged_by_the_tracker_only() {
    events(false, false).await
}

#[tokio::test]
async fn lost_socket_preserves_the_accepted_start_and_owed_completion() {
    events(true, false).await
}

#[tokio::test]
async fn stop_overtakes_unanswered_completion() {
    events(false, true).await
}

#[tokio::test(start_paused = true)]
async fn move_stops_only_the_moving_hash_and_ssl_stops_the_last_member() {
    move_tracker(Move::Shared).await;
}

#[tokio::test(start_paused = true)]
async fn move_preserves_weaver_id_and_waits_for_final_peer_counts() {
    move_tracker(Move::Draining).await;
}

#[tokio::test]
async fn lifecycle_pause_settles_a_start_already_acknowledged_by_the_actor() {
    move_tracker(Move::Pause).await;
}

#[tokio::test(start_paused = true)]
async fn lifecycle_withholding_revokes_a_queued_departure() {
    move_tracker(Move::Withheld).await;
}

#[tokio::test(start_paused = true)]
async fn lifecycle_departure_has_separate_peer_and_write_allowances() {
    move_tracker(Move::SlowDrain).await;
}

#[tokio::test(start_paused = true)]
async fn move_preserves_an_owed_completion() {
    move_tracker(Move::Owed).await;
}

#[tokio::test(start_paused = true)]
async fn move_waits_for_a_started_reply_on_the_old_stream() {
    move_tracker(Move::Pending).await;
}

#[tokio::test(start_paused = true)]
async fn move_closes_the_old_socket_when_the_stop_cannot_be_written() {
    move_tracker(Move::Blocked).await;
}

#[tokio::test(start_paused = true)]
async fn move_does_not_repeat_a_completion_answered_during_handover() {
    move_tracker(Move::Completing).await;
}

#[tokio::test(start_paused = true)]
async fn move_never_stops_a_refused_start() {
    move_tracker(Move::Refused).await;
}

#[tokio::test(start_paused = true)]
async fn unanswered_hash_retries_on_another_socket_before_sweep() {
    move_tracker(Move::Timeout).await;
}

#[tokio::test(start_paused = true)]
async fn encoding_failure_is_local_to_one_hash() {
    move_tracker(Move::Encode).await;
}

#[tokio::test]
async fn refusal_preserves_bounded_redacted_reason() {
    move_tracker(Move::Reason).await;
}

#[test]
fn tracker_privacy_classifies_refusals_without_copying_text() {
    for (raw, public) in [
        (
            "account 1234, invalid PassKey s3cret",
            "Tracker authorization failed",
        ),
        ("unregistered torrent /s3cret", "Torrent not registered"),
        (
            "too many requests from 192.0.2.1",
            "Tracker rate limit reached",
        ),
        ("s3cret\n/announce?key=private", "Tracker rejected announce"),
        ("", "Tracker rejected announce"),
    ] {
        let message = weaver_json::json!({
            "action":"announce", "failure reason":raw, "info_hash":"abcdefghijklmnopqrst",
            "interval":120, "min interval":360,
        });
        let Some(wire::Incoming::Reply(_, Err(error))) = wire::decode(&message.to_string()) else {
            panic!("missing correlated refusal")
        };
        assert_eq!(error.to_string(), public);
        assert!(error.reason.is_failure());
        assert_eq!(error.retry_interval, Duration::from_secs(360));
    }
}

#[test]
fn refusal_without_action_is_a_tracker_response() {
    assert!(matches!(
        wire::decode(r#"{"failure reason":"invalid request"}"#),
        Some(wire::Incoming::Unassigned)
    ));
    assert!(matches!(
        wire::decode(r#"{"failure reason":"retry","info_hash":"abcdefghijklmnopqrst"}"#),
        Some(wire::Incoming::Reply(_, Err(_)))
    ));
    assert!(wire::decode(r#"{"info_hash":"abcdefghijklmnopqrst","interval":120}"#).is_none());
}

#[tokio::test]
async fn offers_leave_room_for_socket_and_message() {
    let budget = Arc::new(Budget::default());
    let _pressure = budget
        .reserve(Class::Signalling, (16 << 20) - SOCKET_SPACE - 1024)
        .unwrap();
    let req = Request {
        hash: Id20::new([1; 20]),
        peer: Id20::new([2; 20]),
        event: None,
        stats: live(0, 42, false),
        wanted: 10,
        owner: Weak::new(),
        departure: None,
        reply: oneshot::channel().0,
    };
    let mut ctx = Signalling::default();
    ctx.budget = budget.clone();
    let offers = ctx
        .offers(
            req.hash,
            &"wss://tracker.invalid".parse().unwrap(),
            &weaver_webrtc::dtls::Identity::generate(1_800_000_000).unwrap(),
            req.wanted,
        )
        .unwrap();
    let (text, _) = wire::encode(&req, &offers).unwrap();
    assert_eq!(offers.len(), 1);
    assert_eq!(
        weaver_json::from_str::<weaver_json::Value>(&text).unwrap()["numwant"],
        offers.len()
    );
    let _socket = budget.reserve(Class::Signalling, SOCKET_SPACE).unwrap();
}

#[derive(Clone, Copy, PartialEq)]
enum Move {
    Pause,
    Withheld,
    SlowDrain,
    Draining,
    Timeout,
    Encode,
    Reason,
    Shared,
    Owed,
    Completing,
    Refused,
    Pending,
    Blocked,
}

async fn move_tracker(case: Move) {
    // The pause marker and refusal flood use the actor's live read pacing.
    // For handoffs, advance only the named pacing and departure timers.
    let clock = (!matches!(case, Move::Pause | Move::Reason)).then(crate::upnp::tests::hold_clock);
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let token = CancellationToken::new();
    let socket = crate::test_support::loopback_udp().await;
    let udp = UdpTrackerClient::new_with_socket(token.clone(), socket, None);
    let id = if case == Move::Draining {
        crate::tracker::qbittorrent::captured_ws_identity(identity()).0
    } else {
        identity()
    };
    let stopped = if case == Move::SlowDrain {
        StoppedAnnounces::new(Duration::from_secs(1))
    } else {
        StoppedAnnounces::default()
    };
    let refuse_offer = Arc::new(Mutex::new(None));
    let route = || {
        TrackerProtocols::new(TrackerNet {
            i2p_caller: weaver_tunnel::i2p::session::Caller::SHARED,
            timeouts: Default::default(),
            http_clients: crate::test_support::loopback(),
            reachable: reach_all(),
            udp_client: udp.clone(),
            http_announces: Default::default(),
            allow_idna: false,
            contributions: AnnounceContributions::default().with_rtc(Ok(Arc::new(TestEndpoint(
                Default::default(),
                refuse_offer.clone(),
            )))),
        })
    };
    let manual = |stats| {
        Arc::new(ManualStats {
            stats: Mutex::new(stats),
            completed: tokio::sync::watch::channel(false).0,
        })
    };
    let (waiting, mut draining) = tokio::sync::watch::channel(false);
    let ended = tokio::sync::watch::channel(false).0;
    let start = |protocols, hash, id: &Identity, stats: Arc<ManualStats>, stopped| {
        let stats: Box<dyn TorrentStatsProvider> =
            if matches!(case, Move::Draining | Move::SlowDrain) {
                Box::new(super::super::tests::EndingStats {
                    stats,
                    waiting: waiting.clone(),
                    ended: ended.clone(),
                })
            } else {
                Box::new(stats)
            };
        TrackerComms::start_with_tiers(TrackerSetup {
            info_hashes: InfoHashes {
                v1: Some(Id20::new([hash; 20])),
                v2: None,
            },
            identity: id.clone(),
            tiers: op(vec![vec![url.clone()]]),
            stats,
            force_interval: None,
            listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
            vote: no_vote(),
            protocols,
            stopped,
            counts: Default::default(),
        })
    };
    let socket_of = |task: &TrackerTask| {
        task.status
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
    };
    let old_route = route();
    let old_stats = manual(live(8, 34, false));
    let mut old = start(
        old_route.clone(),
        1,
        &id,
        old_stats.clone(),
        stopped.clone(),
    );
    let mut first = tokio::select! {
        _=old.peers.next()=>panic!("unexpected peer"),
        s=handshake(&listener)=>s,
    };
    let sent = message(&mut first).await;
    assert_eq!(sent["event"], "started");
    let ack = |msg: &weaver_json::Value| {
        Message::Text(
            weaver_json::json!({
                "action":"announce","info_hash":msg["info_hash"],"interval":120
            })
            .to_string()
            .into(),
        )
    };
    if case == Move::Reason {
        // Ten malformed packets close a socket. Unattributed refusals are
        // counted separately and cannot claim the pending started.
        for _ in 0..10 {
            first
                .send(Message::Text(r#"{"failure reason":"bad request"}"#.into()))
                .await
                .unwrap();
        }
        let refusal = weaver_json::json!({
            "action": "announce", "info_hash": sent["info_hash"],
            "failure reason": format!("invalid passkey s3cret wss://tracker.example/private?key=secret {}", "x".repeat(4096))
        });
        first
            .send(Message::Text(refusal.to_string().into()))
            .await
            .unwrap();
        table_once(&old.status, &mut old.peers, |r| {
            let Some(last) = &r[0].last else { return false };
            let reason = last.result.as_ref().unwrap_err().message();
            assert_eq!(reason, "Tracker authorization failed");
            true
        })
        .await;
        assert_eq!(old.status.counted().unassigned_refusals, 10);
        token.cancel();
        return;
    }
    if !matches!(
        case,
        Move::Pending | Move::Refused | Move::Timeout | Move::Pause | Move::Withheld
    ) {
        first.send(ack(&sent)).await.unwrap();
        table_once(&old.status, &mut old.peers, |r| r[0].last.is_some()).await;
    }
    let original = socket_of(&old);
    let other = if matches!(
        case,
        Move::Shared | Move::Timeout | Move::Encode | Move::Pause | Move::SlowDrain
    ) {
        if clock.is_some() {
            tokio::time::advance(actor::SEND_INTERVAL).await;
        }
        let mut other = start(
            old_route,
            3,
            &identity(),
            manual(live(9, 33, false)),
            if case == Move::Pause {
                StoppedAnnounces::default()
            } else {
                stopped.clone()
            },
        );
        let joined = tokio::select! {
            _=other.peers.next()=>panic!("unexpected peer"),
            _=listener.accept()=>panic!("other torrent opened a new socket"),
            msg=message(&mut first)=>msg,
        };
        assert_ne!(joined["info_hash"], sent["info_hash"]);
        first.send(ack(&joined)).await.unwrap();
        table_once(&other.status, &mut other.peers, |r| r[0].last.is_some()).await;
        Some((other, joined))
    } else {
        None
    };
    if case == Move::Pause {
        let (sibling, joined) = other.unwrap();
        // Flush a marker behind the reply without polling the scheduler.
        first.send(ack(&sent)).await.unwrap();
        first.send(Message::Ping(Default::default())).await.unwrap();
        assert!(matches!(
            first.next().await.unwrap().unwrap(),
            Message::Pong(_)
        ));
        drop(old);
        stopped.wait_idle().await;
        sibling.status.end_rtc_for_ssl();
        for hash in [&sent["info_hash"], &joined["info_hash"]] {
            let stop = message(&mut first).await;
            assert_eq!(stop["event"], "stopped");
            assert_eq!(stop["info_hash"], *hash);
        }
        token.cancel();
        return;
    }
    if matches!(case, Move::Timeout | Move::Encode) {
        let owner = old.status.runs()[0].clone();
        let (sibling, joined) = other.unwrap();
        if case == Move::Timeout {
            // Drop the timed-out future, then retry before the actor sweeps.
            let pending = std::mem::take(&mut *owner.in_flight.lock());
            assert_eq!(pending.len(), 1);
            drop(pending);
            let tracker = owner.list.lock().entries[0].tracker.clone();
            let events = Events {
                started: Legs::default(),
                after_start: None,
                unstarted: Some(Some(TrackerRequestEvent::Started)),
            };
            let stats = owner.stats.get();
            let retry = owner.announce(&tracker, events, &stats);
            tokio::pin!(retry);
            let mut fresh = tokio::select! {
                _=first.next()=>panic!("retired socket reused or closed"),
                _=&mut retry=>panic!("retry ended without new socket"),
                s=handshake(&listener)=>s,
            };
            let retried = message(&mut fresh).await;
            assert_eq!(retried["event"], "started");
            assert_eq!(retried["info_hash"], sent["info_hash"]);
            fresh.send(ack(&retried)).await.unwrap();
            retry.await.unwrap();
        } else {
            tokio::time::advance(actor::SEND_INTERVAL).await;
            *refuse_offer.lock() = Some(owner.info_hash);
            let (reply, rx) = oneshot::channel();
            original
                .normal
                .send(Request {
                    hash: owner.info_hash,
                    peer: rtc_peer_id(id.peer_id),
                    event: None,
                    stats: owner.stats.get(),
                    wanted: 1,
                    owner: Arc::downgrade(&owner),
                    departure: None,
                    reply,
                })
                .await
                .unwrap();
            tokio::select! {
                result = rx => assert!(result.is_err()),
                _ = first.next() => panic!("failed offer was sent or closed the shared socket"),
            }
        }
        sibling.status.end_rtc_for_ssl();
        let stop = message(&mut first).await;
        assert_eq!(stop["event"], "stopped");
        assert_eq!(stop["info_hash"], joined["info_hash"]);
        token.cancel();
        return;
    }
    // Hold every stop queue permit to prevent the actor from writing.
    // The real stop deadline is the only way for the handoff to finish.
    let blocked = if case == Move::Blocked {
        Some(original.stops.reserve_many(MEMBERS).await.unwrap())
    } else {
        None
    };
    if matches!(case, Move::Owed | Move::Completing) {
        *old_stats.stats.lock() = live(42, 0, true);
        if case == Move::Completing {
            tokio::time::advance(actor::SEND_INTERVAL).await;
            old_stats.completed.send_replace(true);
            let complete = tokio::select! {
                _=old.peers.next()=>panic!("unexpected peer"),
                msg=message(&mut first)=>msg,
            };
            assert_eq!(complete["event"], "completed");
        }
    }
    if case == Move::Draining {
        assert!(sent["peer_id"].as_str().unwrap().starts_with("-WV"));
        assert!(sent.get("key").is_none() && sent.get("corrupt").is_none());
    }
    let leave = id.announcing.leaving();
    let from = Default::default();
    assert!(
        old.status
            .hand_over(&id.announcing, leave, id.peer_id, from)
    );
    drop(old);
    if case == Move::Withheld {
        first.send(Message::Ping(Default::default())).await.unwrap();
        assert!(matches!(
            first.next().await.unwrap().unwrap(),
            Message::Pong(_)
        ));
        stopped.withhold();
        // A silenced route may already have closed before the ACK arrives.
        let _ = first.send(ack(&sent)).await;
        stopped.wait_idle().await;
        assert!(!matches!(first.next().await, Some(Ok(Message::Text(_)))));
        token.cancel();
        return;
    }
    if matches!(case, Move::Draining | Move::SlowDrain) {
        tokio::select! {
            ready = draining.wait_for(|waiting| *waiting) => { ready.unwrap(); }
            _ = message(&mut first) => panic!("stopped before peer accounting"),
        }
        if case == Move::SlowDrain {
            tokio::time::advance(Duration::from_millis(1500)).await;
        }
        // A peer's final block is accounted as the old run drains.
        let mut stats = old_stats.stats.lock();
        stats.downloaded_bytes += 64;
        ended.send_replace(true);
    }
    let next_stats = TrackerCommsStats {
        completed_during_run: false,
        ..old_stats.get()
    };
    let mut new = start(
        route(),
        1,
        &id,
        manual(next_stats),
        StoppedAnnounces::default(),
    );
    // Asked for: it would wait for the tracker's `min interval`.
    assert!(futures::poll!(new.peers.next()).is_pending());
    new.status.reannounce(Duration::ZERO, None, true);
    // Let the new run choose its event before the old reply is available.
    assert!(futures::poll!(new.peers.next()).is_pending());
    if matches!(
        case,
        Move::Pending | Move::Completing | Move::Blocked | Move::Refused
    ) {
        // Check the actual handoff barrier before releasing the old reply.
        // Delivery order across two independent TCP streams is unspecified.
        assert!(
            futures::poll!(Box::pin(
                id.announcing.wait_for_socket(Id20::new([1; 20]), &url)
            ))
            .is_pending()
        );
    }
    if matches!(case, Move::Pending | Move::Completing) {
        first.send(ack(&sent)).await.unwrap();
    } else if case == Move::Refused {
        let refusal = weaver_json::json!({
            "action": "announce", "info_hash": sent["info_hash"], "failure reason": "refused"
        });
        first
            .send(Message::Text(refusal.to_string().into()))
            .await
            .unwrap();
    } else if case == Move::Blocked {
        tokio::time::advance(stopped.whole()).await;
        original.closed.cancelled().await;
        drop(blocked);
    }
    if !matches!(case, Move::Blocked | Move::Refused) {
        let stop = message(&mut first).await;
        assert_eq!(stop["event"], "stopped");
        assert_eq!(stop["info_hash"], sent["info_hash"]);
        assert_eq!(stop["downloaded"], next_stats.downloaded_bytes);
        assert_eq!(stop["peer_id"], sent["peer_id"]);
        assert!(stop.get("key").is_none() && stop.get("corrupt").is_none());
        assert_eq!(stop["numwant"], 0);
    }
    let mut second = tokio::select! {
        _=new.peers.next()=>panic!("unexpected peer"),
        s=handshake(&listener)=>s,
    };
    if matches!(case, Move::Blocked | Move::Refused) {
        assert!(original.closed.is_cancelled());
        assert!(!matches!(first.next().await, Some(Ok(Message::Text(_)))));
    }
    let resumed = message(&mut second).await;
    if case == Move::Owed {
        assert_eq!(resumed["event"], "completed");
    } else if case == Move::Refused {
        assert_eq!(resumed["event"], "started");
    } else {
        assert!(resumed.get("event").is_none());
    }
    assert_eq!(resumed["peer_id"], sent["peer_id"]);
    assert!(resumed.get("key").is_none() && resumed.get("corrupt").is_none());
    assert_eq!(resumed["downloaded"], next_stats.downloaded_bytes);
    second.send(ack(&resumed)).await.unwrap();
    table_once(&new.status, &mut new.peers, |r| r[0].last.is_some()).await;
    let released = socket_of(&new).closed.clone();
    new.switch_to(
        crate::test_support::loopback(),
        tokio::sync::watch::channel(ToldPorts::both(Some(6882))).1,
    );
    let ssl_stop = message(&mut second).await;
    assert_eq!(ssl_stop["event"], "stopped");
    assert_eq!(ssl_stop["info_hash"], sent["info_hash"]);
    released.cancelled().await;
    assert_eq!(
        new.status.0.signalling.active.lock().disabled,
        Some(Unavailable::Ssl)
    );
    drop(new);
    if let Some((other, joined)) = other {
        assert!(!original.closed.is_cancelled());
        other.status.end_rtc_for_ssl();
        let last = message(&mut first).await;
        assert_eq!(last["event"], "stopped");
        assert_eq!(last["info_hash"], joined["info_hash"]);
        original.closed.cancelled().await;
        drop(other);
    }
    stopped.wait_idle().await;
    token.cancel();
}

async fn events(disconnect: bool, stop_early: bool) {
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let token = CancellationToken::new();
    let socket = crate::test_support::loopback_udp().await;
    let udp_client = UdpTrackerClient::new_with_socket(token.clone(), socket, None);
    let mut ctx = Signalling::default();
    ctx.budget = Arc::new(Budget::default());
    let endpoint = Arc::new(TestEndpoint(ctx, Default::default()));
    let protocols = TrackerProtocols::new(TrackerNet {
        i2p_caller: weaver_tunnel::i2p::session::Caller::SHARED,
        timeouts: Default::default(),
        http_clients: crate::test_support::loopback(),
        reachable: reach_all(),
        udp_client,
        http_announces: Default::default(),
        allow_idna: false,
        contributions: AnnounceContributions::default().with_rtc(Ok(endpoint.clone())),
    });

    let stats = Arc::new(ManualStats {
        stats: Mutex::new(live(0, 42, false)),
        completed: tokio::sync::watch::channel(false).0,
    });
    let stopped = StoppedAnnounces::default();
    let TrackerTask { mut peers, status } = TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: v1_hash(),
        identity: identity(),
        tiers: op(vec![vec![url]]),
        stats: Box::new(stats.clone()),
        force_interval: None,
        listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
        vote: no_vote(),
        protocols,
        stopped: stopped.clone(),
        counts: Default::default(),
    });
    let mut stream = tokio::select! {
        _=peers.next()=>panic!("unexpected peer"),
        s=handshake(&listener)=>s,
    };
    let start = message(&mut stream).await;
    assert_eq!(start["event"], "started");
    assert_eq!(start["numwant"], 10);
    assert_eq!(start["offers"].as_array().unwrap().len(), 10);
    let ack=weaver_json::json!({"action":"announce","info_hash":start["info_hash"],"interval":20,"complete":2}).to_string();
    stream
        .send(Message::Text(ack.clone().into()))
        .await
        .unwrap();
    table_once(&status, &mut peers, |r| r[0].last.is_some()).await;
    assert!(!status.runs()[0].list.lock().entries[0].can_announce(
        Instant::now(),
        false,
        ToldPorts::both(Some(6999))
    ));
    if disconnect {
        let socket = endpoint
            .0
            .hub
            .pools
            .lock()
            .values()
            .next()
            .unwrap()
            .by_hash
            .values()
            .next()
            .unwrap()
            .clone();
        stream.close(None).await.unwrap();
        socket.normal.closed().await;
        assert!(endpoint.0.hub.pools.lock().is_empty());
        // The route still owns all ten offers after the old socket exits.
        assert!(endpoint.0.budget.reserve(Class::Offer, 16384 - 9).is_none());
    }
    // Consume every remaining signalling byte after started. The same
    // socket must still send completed and stopped and process the reply.
    let _pressure = (!disconnect).then(|| {
        let budget = &endpoint.0.budget;
        let grant = budget
            .reserve(Class::Signalling, (16 << 20) - SOCKET_SPACE - 10 * 1024)
            .unwrap();
        assert!(budget.reserve(Class::Signalling, 1).is_none());
        grant
    });
    *stats.stats.lock() = live(42, 0, true);
    stats.completed.send_replace(true);
    if disconnect {
        stream = tokio::select! {
            _=peers.next()=>panic!("unexpected peer"),
            s=handshake(&listener)=>s,
        };
    }
    let complete = tokio::select! {
        _=peers.next()=>panic!("unexpected peer"),
        m=message(&mut stream)=>m,
    };
    assert_eq!(complete["event"], "completed");
    assert_eq!(complete["left"], 0);
    assert!(complete.get("offers").is_none());
    if disconnect {
        let offer = &start["offers"][0];
        let reply = weaver_json::json!({
            "action":"announce","info_hash":start["info_hash"],"peer_id":"abcdefghijklmnopqrst",
            "offer_id":offer["offer_id"],"answer":{"type":"answer",
            "sdp":offer["offer"]["sdp"].as_str().unwrap().replace("actpass","active")}
        });
        stream
            .send(Message::Text(reply.to_string().into()))
            .await
            .unwrap();
    }
    if stop_early {
        drop(peers);
        let stop = message(&mut stream).await;
        assert_eq!(stop["event"], "stopped");
        assert_eq!(stop["downloaded"], 42);
        stopped.wait_idle().await;
        token.cancel();
        return;
    }
    stream
        .send(Message::Text(
            ack.replace("\"complete\":2", "\"complete\":3").into(),
        ))
        .await
        .unwrap();
    table_once(&status, &mut peers, |r| {
        r[0].last
            .as_ref()
            .is_some_and(|s| s.result.as_ref().is_ok_and(|a| a.seeders == Some(3)))
    })
    .await;
    if disconnect {
        assert!(endpoint.0.budget.reserve(Class::Offer, 16384 - 9).is_some());
        assert!(endpoint.0.budget.reserve(Class::Offer, 16384 - 8).is_none());
        endpoint.end(status.runs()[0].info_hash);
        assert!(endpoint.0.budget.reserve(Class::Offer, 16384).is_some());
    }
    drop(peers);
    let stop = message(&mut stream).await;
    assert_eq!(stop["event"], "stopped");
    assert_eq!(stop["downloaded"], 42);
    stopped.wait_idle().await;
    token.cancel();
}

// An answer naming no offer the torrent still waits on is dropped before
// its description is read; one naming a waiting offer is read. Each carries
// 64 KiB of description that does not parse, so only a read one counts as
// an invalid description.
#[tokio::test]
async fn an_answer_to_no_waiting_offer_is_dropped_before_its_description_is_read() {
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let token = CancellationToken::new();
    let mut ctx = Signalling::default();
    ctx.budget = Arc::new(Budget::default());
    let endpoint = Arc::new(TestEndpoint(ctx, Default::default()));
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
        contributions: AnnounceContributions::default().with_rtc(Ok(endpoint.clone())),
    });
    let stats = Arc::new(ManualStats {
        stats: Mutex::new(live(0, 42, false)),
        completed: tokio::sync::watch::channel(false).0,
    });
    let counts = Arc::new(TrackerStats::default());
    let TrackerTask { mut peers, status } = TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: v1_hash(),
        identity: identity(),
        tiers: op(vec![vec![url]]),
        stats: Box::new(stats.clone()),
        force_interval: None,
        listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
        vote: no_vote(),
        protocols,
        stopped: Default::default(),
        counts: counts.clone(),
    });
    let mut stream = tokio::select! {
        _ = peers.next() => panic!("unexpected peer"),
        s = handshake(&listener) => s,
    };
    let start = message(&mut stream).await;
    let offers = start["offers"].as_array().unwrap();
    assert!(!offers.is_empty());
    let ack = weaver_json::json!({
        "action": "announce", "info_hash": start["info_hash"], "interval": 1800
    });
    stream
        .send(Message::Text(ack.to_string().into()))
        .await
        .unwrap();
    table_once(&status, &mut peers, |r| r[0].last.is_some()).await;
    let socket = endpoint
        .0
        .hub
        .pools
        .lock()
        .values()
        .next()
        .unwrap()
        .by_hash
        .values()
        .next()
        .unwrap()
        .clone();
    let sdp = "x".repeat(64 << 10);
    let answer = |offer_id: &weaver_json::Value| {
        weaver_json::json!({
            "action": "announce", "info_hash": start["info_hash"],
            "peer_id": "abcdefghijklmnopqrst", "offer_id": offer_id,
            "answer": {"type": "answer", "sdp": sdp}
        })
        .to_string()
    };
    let invalid = || {
        counts.snapshot().websocket
            [crate::session_stats::tracker::WebSocketEvent::InvalidSdp as usize]
    };
    let unmatched = answer(&"zzzzzzzzzzzzzzzzzzzz".into());
    let matched = answer(&offers[0]["offer_id"]);
    stream
        .send(Message::Text(unmatched.clone().into()))
        .await
        .unwrap();
    stream.send(Message::Text(unmatched.into())).await.unwrap();
    stream
        .send(Message::Text(matched.clone().into()))
        .await
        .unwrap();
    // The same offer answered twice: the second answer finds none waiting.
    stream.send(Message::Text(matched.into())).await.unwrap();
    // The tracker reads its messages in order and the close after them.
    stream.close(None).await.unwrap();
    socket.closed.cancelled().await;
    assert_eq!(invalid(), 1);
    token.cancel();
}

// A tracker that accepts each announce and then closes its socket sees
// the announces after each loss further apart: the 60 second floor, then
// the reconnect backoff of the losses in a row. A socket that stays open
// longer than the delay before it starts the count again.
#[tokio::test(start_paused = true)]
async fn repeated_socket_losses_back_off_until_a_socket_lasts() {
    repeated_losses(true).await
}

// A socket that fails when its connection drops counts as a loss as well.
#[tokio::test(start_paused = true)]
async fn repeated_failed_sockets_back_off_until_a_socket_lasts() {
    repeated_losses(false).await
}

async fn repeated_losses(close_frame: bool) {
    // Time moves only when the test advances it.
    let _clock = crate::upnp::tests::hold_clock();
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let token = CancellationToken::new();
    let mut ctx = Signalling::default();
    ctx.budget = Arc::new(Budget::default());
    let endpoint = Arc::new(TestEndpoint(ctx, Default::default()));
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
        contributions: AnnounceContributions::default().with_rtc(Ok(endpoint.clone())),
    });
    let stats = Arc::new(ManualStats {
        stats: Mutex::new(live(0, 42, false)),
        completed: tokio::sync::watch::channel(false).0,
    });
    let TrackerTask { mut peers, status } = TrackerComms::start_with_tiers(TrackerSetup {
        info_hashes: v1_hash(),
        identity: identity(),
        tiers: op(vec![vec![url]]),
        stats: Box::new(stats.clone()),
        force_interval: None,
        listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
        vote: no_vote(),
        protocols,
        stopped: Default::default(),
        counts: Default::default(),
    });
    let socket = || {
        endpoint
            .0
            .hub
            .pools
            .lock()
            .values()
            .next()
            .unwrap()
            .by_hash
            .values()
            .next()
            .unwrap()
            .clone()
    };
    let next_announce = || status.runs()[0].list.lock().entries[0].next_announce;
    let mut gaps = Vec::new();
    let mut reset = None;
    let mut sent = Instant::now();
    for loss in 1..=6 {
        let mut stream = tokio::select! {
            _ = peers.next() => panic!("unexpected peer"),
            s = handshake(&listener) => s,
        };
        let announce = message(&mut stream).await;
        // Each reply warns, echoing a URL with a passkey: the row keeps the
        // warning with the URL shown as scheme, host and port.
        let ack = weaver_json::json!({
            "action": "announce", "info_hash": announce["info_hash"], "interval": 1800,
            "warning message": format!("loss {loss} at wss://t.example/a?passkey=s3cret")
        });
        stream
            .send(Message::Text(ack.to_string().into()))
            .await
            .unwrap();
        let rows = table_once(&status, &mut peers, |r| !r[0].in_flight).await;
        let ok = rows[0].last.as_ref().unwrap().result.as_ref().unwrap();
        assert_eq!(
            ok.warning.as_deref(),
            Some(format!("loss {loss} at wss://t.example:443/…").as_str())
        );
        let open = socket();
        if loss == 6 {
            // The sixth socket stays open longer than the delay before it.
            tokio::time::advance(Duration::from_secs(250)).await;
        }
        if close_frame {
            stream.close(None).await.unwrap();
        } else {
            drop(stream);
        }
        // The actor reads at most one message each 10 ms.
        tokio::time::advance(Duration::from_millis(10)).await;
        let lost = Instant::now();
        open.closed.cancelled().await;
        // A dropped connection ends the socket with an error.
        assert_eq!(open.reason.get().is_some(), !close_frame);
        let in_a_row = if loss == 6 { 1 } else { loss };
        assert_eq!(endpoint.0.hub.losses_in_a_row(), [in_a_row]);
        let next = next_announce();
        if loss == 6 {
            reset = Some(next - lost);
        } else {
            gaps.push(next - sent);
        }
        tokio::time::advance(next - Instant::now()).await;
        sent = next;
    }
    // The announce after the socket that lasted still goes out.
    let mut stream = tokio::select! {
        _ = peers.next() => panic!("unexpected peer"),
        s = handshake(&listener) => s,
    };
    message(&mut stream).await;
    // Loss 1 to 3: the floor (backoff 10, 20 and 40 seconds, and a quarter
    // more at most). Loss 4 and 5: 80 and 160 seconds, and a quarter more.
    for gap in &gaps[..3] {
        assert_eq!(*gap, FLOOR, "{gaps:?}");
    }
    assert!(gaps[3] >= Duration::from_secs(80), "{gaps:?}");
    assert!(gaps[4] >= Duration::from_secs(160), "{gaps:?}");
    assert!(gaps[2] < gaps[3] && gaps[3] < gaps[4], "{gaps:?}");
    // The socket that lasted: the loss after it waits the first backoff.
    let reset = reset.unwrap();
    assert!(
        reset >= Duration::from_secs(10) && reset <= Duration::from_millis(12_500),
        "{reset:?}"
    );
    token.cancel();
}

// A socket that ends because its last registration sent `stopped` is not
// a loss: the next socket of that tracker starts the count from one.
#[tokio::test]
async fn a_socket_ended_by_the_last_stop_is_not_a_loss() {
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let token = CancellationToken::new();
    let mut ctx = Signalling::default();
    ctx.budget = Arc::new(Budget::default());
    let endpoint = Arc::new(TestEndpoint(ctx, Default::default()));
    let start = async |hash: u8| {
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
            contributions: AnnounceContributions::default().with_rtc(Ok(endpoint.clone())),
        });
        TrackerComms::start_with_tiers(TrackerSetup {
            info_hashes: InfoHashes {
                v1: Some(Id20::new([hash; 20])),
                v2: None,
            },
            identity: identity(),
            tiers: op(vec![vec![url.clone()]]),
            stats: Box::new(Arc::new(ManualStats {
                stats: Mutex::new(live(0, 42, false)),
                completed: tokio::sync::watch::channel(false).0,
            })),
            force_interval: None,
            listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
            vote: no_vote(),
            protocols,
            stopped: Default::default(),
            counts: Default::default(),
        })
    };
    let socket = || {
        endpoint
            .0
            .hub
            .pools
            .lock()
            .values()
            .next()
            .unwrap()
            .by_hash
            .values()
            .next()
            .unwrap()
            .clone()
    };
    let TrackerTask { mut peers, status } = start(1).await;
    let mut stream = tokio::select! {
        _ = peers.next() => panic!("unexpected peer"),
        s = handshake(&listener) => s,
    };
    let started = message(&mut stream).await;
    assert_eq!(started["event"], "started");
    let ack = weaver_json::json!({
        "action": "announce", "info_hash": started["info_hash"], "interval": 1800
    });
    stream
        .send(Message::Text(ack.to_string().into()))
        .await
        .unwrap();
    table_once(&status, &mut peers, |r| r[0].last.is_some()).await;
    let first = socket();
    drop(peers);
    assert_eq!(message(&mut stream).await["event"], "stopped");
    first.closed.cancelled().await;
    assert!(endpoint.0.hub.losses_in_a_row().is_empty());
    // The next socket of the tracker closes at once: its first loss.
    let TrackerTask { mut peers, .. } = start(2).await;
    let mut stream = tokio::select! {
        _ = peers.next() => panic!("unexpected peer"),
        s = handshake(&listener) => s,
    };
    assert_eq!(message(&mut stream).await["event"], "started");
    let second = socket();
    stream.close(None).await.unwrap();
    second.closed.cancelled().await;
    assert_eq!(endpoint.0.hub.losses_in_a_row(), [1]);
    token.cancel();
}

#[tokio::test]
async fn operator_trust_ends_on_a_relative_redirect() {
    if crate::core::net::local_trackers() {
        return;
    }
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let token = CancellationToken::new();
    let route = upgrade::Route {
        resolver: UdpTrackerClient::new_with_socket(
            token.clone(),
            crate::test_support::loopback_udp().await,
            None,
        ),
        clients: crate::test_support::loopback(),
        reachable: reach_all(),
        shape: identity().shape,
        allow_idna: false,
    };
    let key = Key {
        url,
        trust: NamedBy::Operator,
        agent: identity().user_agent,
        client: 1,
        resolver: 2,
        shape: 3,
        allow_idna: false,
    };
    let connect = route.connect(&key);
    tokio::pin!(connect);
    let (mut stream, _) = tokio::select! {
        incoming = read_request(&listener) => incoming,
        _ = &mut connect => panic!("original tracker was never reached"),
    };
    stream.write_all(b"HTTP/1.1 302 Found\r\nLocation: /announce2\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
    drop(stream);
    tokio::select! {
        _ = read_request(&listener) => panic!("redirect inherited operator trust"),
        result = &mut connect => assert!(matches!(result, Err(e) if e.is::<NotPublic>())),
    }
    token.cancel();
}

impl Hub {
    // The transfer test holds its clock while the tracker withholds the
    // upgrade. The actor keeps its socket grant and cannot drain the queue.
    pub(crate) async fn saturate(&self, budget: Arc<Budget>) -> impl Drop + use<> {
        struct Pressure {
            socket: Arc<Socket>,
            _stream: tokio::net::TcpStream,
            _replies: Vec<oneshot::Receiver<Result<Reply, Refused>>>,
            _udp: tokio_util::sync::DropGuard,
        }
        impl Drop for Pressure {
            fn drop(&mut self) {
                self.socket.cancel.cancel();
                if !std::thread::panicking() {
                    assert!(!self.socket.normal.is_closed());
                    assert_eq!(self.socket.normal.capacity(), 0);
                }
            }
        }

        let (listener, token, _, join) = socket_fixture(self, budget).await;
        let socket = join(0);
        let mut replies = Vec::new();
        for i in 0..u8::try_from(MEMBERS).unwrap() {
            assert!(Arc::ptr_eq(&socket, &join(i)));
            let (reply, rx) = oneshot::channel();
            socket
                .normal
                .try_send(request(i, TrackerRequestEvent::Started, reply))
                .unwrap();
            replies.push(rx);
        }
        let (stream, _) = tokio::select! {
            request = read_request(&listener) => request,
            _ = socket.closed.cancelled() => panic!("hub closed before the upgrade"),
        };
        assert_eq!(socket.normal.capacity(), 0);
        Pressure {
            socket,
            _stream: stream,
            _replies: replies,
            _udp: token.drop_guard(),
        }
    }
}

async fn socket_fixture(
    hub: &Hub,
    budget: Arc<Budget>,
) -> (
    tokio::net::TcpListener,
    CancellationToken,
    Key,
    impl Fn(u8) -> Arc<Socket> + '_,
) {
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let token = CancellationToken::new();
    let resolver = UdpTrackerClient::new_with_socket(
        token.clone(),
        crate::test_support::loopback_udp().await,
        None,
    );
    let clients = crate::test_support::loopback();
    let route = move || upgrade::Route {
        resolver: resolver.clone(),
        clients: clients.clone(),
        reachable: reach_all(),
        shape: identity().shape,
        allow_idna: false,
    };
    let key = Key {
        url,
        trust: NamedBy::Operator,
        agent: identity().user_agent,
        client: 1,
        resolver: 2,
        shape: 3,
        allow_idna: false,
    };
    let pool_key = key.clone();
    let counts: Arc<TrackerStats> = Default::default();
    let join = move |i| {
        hub.socket(
            key.clone(),
            route(),
            Id20::new([i; 20]),
            budget.clone(),
            counts.clone(),
        )
    };
    (listener, token, pool_key, join)
}

fn request(
    i: u8,
    event: TrackerRequestEvent,
    reply: oneshot::Sender<Result<Reply, Refused>>,
) -> Request {
    Request {
        hash: Id20::new([i; 20]),
        peer: Id20::new([i; 20]),
        event: Some(event),
        stats: live(0, 42, false),
        wanted: 0,
        owner: Weak::new(),
        departure: None,
        reply,
    }
}

#[tokio::test]
async fn lifecycle_session_stop_drains_a_tracker_still_upgrading() {
    let dir = tempfile::tempdir().unwrap();
    let session = crate::Session::new_with_opts(
        dir.path().into(),
        crate::SessionOptions {
            webrtc: true,
            ..crate::tests::embedder_util::isolated_session_opts(false)
        },
    )
    .await
    .unwrap();
    let endpoint = session.rtc.as_ref().unwrap().trackers();
    let (listener, token, _, join) = socket_fixture(endpoint.pool(), endpoint.budget()).await;
    let socket = join(1);
    let _upgrade = read_request(&listener).await;
    session.withhold_stopped();
    session.stop().await;
    assert!(socket.closed.is_cancelled());
    token.cancel();
}

#[tokio::test]
async fn full_socket_flushes_all_stops_before_ordinary_announces() {
    let hub = Hub::default();
    let (listener, token, key, join) = socket_fixture(&hub, Arc::new(Budget::default())).await;
    let first = join(0);
    let mut replies = vec![];
    // Queue everything before the upgrade so the ordinary queue is also
    // ready on the very first turn.
    let (tx, mut ordinary) = oneshot::channel();
    assert!(
        first
            .normal
            .try_send(request(0, TrackerRequestEvent::Completed, tx))
            .is_ok()
    );
    let members = u8::try_from(MEMBERS).unwrap();
    for i in 0..members {
        let socket = join(i);
        assert!(Arc::ptr_eq(&first, &socket));
        let (tx, rx) = oneshot::channel();
        assert!(
            socket
                .stops
                .try_send(request(i, TrackerRequestEvent::Stopped, tx))
                .is_ok()
        );
        replies.push(rx);
    }
    let mut ordinary_waiters = Vec::new();
    for i in 1..members {
        let (tx, rx) = oneshot::channel();
        first
            .normal
            .try_send(request(i, TrackerRequestEvent::Completed, tx))
            .unwrap();
        ordinary_waiters.push(rx);
    }
    assert_eq!(first.normal.capacity(), 0);
    assert_eq!(first.stops.capacity(), 0);
    assert!(first.normal.try_reserve().is_err());
    assert!(first.stops.try_reserve().is_err());
    assert!(hub.pools.lock()[&key].available.is_empty());
    let mut stream = handshake(&listener).await;
    for i in 0..members {
        let msg = message(&mut stream).await;
        assert_eq!(msg["event"], "stopped");
        assert_eq!(msg["info_hash"], char::from(i).to_string().repeat(20));
        assert_eq!(msg["numwant"], 0);
        assert!(msg.get("offers").is_none());
    }
    for rx in replies {
        assert!(rx.await.unwrap().is_ok())
    }
    first.normal.closed().await;
    for rx in ordinary_waiters {
        assert!(rx.await.is_err());
    }
    assert!(matches!(
        ordinary.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    assert!(hub.pools.lock().is_empty());

    // A second torrent keeps the stream open while the first stops and
    // resumes. An uncorrelated reply to its stop belongs to the old stream.
    let shared = join(0);
    assert!(Arc::ptr_eq(&shared, &join(1)));
    let (tx, rx) = oneshot::channel();
    assert!(
        shared
            .stops
            .try_send(request(0, TrackerRequestEvent::Stopped, tx))
            .is_ok()
    );
    let mut previous = handshake(&listener).await;
    assert_eq!(message(&mut previous).await["event"], "stopped");
    assert!(rx.await.unwrap().is_ok());
    let resumed = join(0);
    assert!(!Arc::ptr_eq(&shared, &resumed));
    assert!(Arc::ptr_eq(&shared, &join(1)));
    assert!(Arc::ptr_eq(&shared, &join(2)));
    hub.cancel.cancel();
    shared.closed.cancelled().await;
    resumed.closed.cancelled().await;
    token.cancel();
}

// Observe the actual client frames at the far end of the test route.
// The routing bridge has its own runtime. A successful write to it can
// precede delivery to the tracker, especially on the last two stops.
async fn observe_reference_stream(
    client: tokio::net::TcpStream,
    request: String,
    port: u16,
    expected: &[(char, &str, u64)],
) {
    // The offline harness publishes no container ports. Each pipe is one
    // connection to a tracker on the isolated container's own loopback.
    if let Some(id) = std::env::var_os("WEAVER_TEST_WS_CONTAINER") {
        let id = id.to_str().unwrap();
        assert!(id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()));
        let mut bridge = tokio::process::Command::new("podman")
            .args([
                "exec",
                "-i",
                id,
                "node",
                "/suite/pipe.mjs",
                &port.to_string(),
            ])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut replies = bridge.stdout.take().unwrap();
        relay_reference_stream(
            client,
            request,
            &mut replies,
            bridge.stdin.take().unwrap(),
            expected,
        )
        .await;
        // A tracker may answer stopped after the client closes. Drain its
        // final bytes so the pipe can exit without a broken stdout.
        tokio::io::copy(&mut replies, &mut tokio::io::sink())
            .await
            .unwrap();
        let status = bridge.wait().await.unwrap();
        assert!(status.success(), "tracker pipe failed: {status}");
    } else {
        let (replies, upstream) = crate::test_support::tcp((std::net::Ipv4Addr::LOCALHOST, port))
            .await
            .unwrap();
        relay_reference_stream(client, request, replies, upstream, expected).await;
    }
}

async fn relay_reference_stream(
    mut client: tokio::net::TcpStream,
    request: String,
    mut replies: impl tokio::io::AsyncRead + Unpin,
    mut upstream: impl tokio::io::AsyncWrite + Unpin,
    expected: &[(char, &str, u64)],
) {
    use tokio::io::AsyncReadExt;
    use tokio_tungstenite::tungstenite::WebSocket;

    upstream.write_all(request.as_bytes()).await.unwrap();
    let (mut input, mut output) = client.split();
    let mut frames = Vec::new();
    let relay = async {
        let mut block = [0; 4096];
        loop {
            let n = input.read(&mut block).await.unwrap();
            if n == 0 {
                break;
            }
            assert!(frames.len() + n <= 6 * OUTGOING);
            upstream.write_all(&block[..n]).await.unwrap();
            frames.extend_from_slice(&block[..n]);
        }
    };
    // Observe replies before the socket's read pacing. For these short
    // lifecycles the total is an upper bound on any one-second burst.
    let mut incoming = Vec::new();
    let responses = async {
        let mut block = [0; 4096];
        loop {
            let n = replies.read(&mut block).await.unwrap();
            assert_ne!(n, 0, "tracker ended before the client");
            assert!(incoming.len() + n <= 6 * INCOMING);
            incoming.extend_from_slice(&block[..n]);
            output.write_all(&block[..n]).await.unwrap();
        }
    };
    tokio::select! {
        () = relay => (),
        () = responses => unreachable!(),
    }
    upstream.shutdown().await.unwrap();
    let start = incoming.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    let mut received = WebSocket::from_raw_socket(
        std::io::Cursor::new(&mut incoming[start..]),
        Role::Client,
        None,
    );
    let mut sizes = Vec::new();
    loop {
        use tokio_tungstenite::tungstenite::{Error, error::ProtocolError};
        match received.read() {
            Ok(message) => sizes.push(message.len()),
            Err(Error::Protocol(ProtocolError::ResetWithoutClosingHandshake)) => break,
            Err(error) => panic!("unexpected tracker frame {error}"),
        }
    }
    assert!(!sizes.is_empty());
    assert!(sizes.iter().all(|&n| n <= INCOMING));
    let mut largest = 0;
    let mut wire = WebSocket::from_raw_socket(std::io::Cursor::new(frames), Role::Server, None);
    for &(hash, event, downloaded) in expected {
        let frame = wire.read().unwrap();
        largest = largest.max(frame.len());
        let msg: weaver_json::Value = weaver_json::from_str(frame.to_text().unwrap()).unwrap();
        assert_eq!(msg["info_hash"], hash.to_string().repeat(20));
        assert_eq!(msg["event"].as_str().unwrap_or("periodic"), event);
        assert_eq!(msg["downloaded"], downloaded);
        assert_eq!(
            msg["numwant"],
            if matches!(event, "started" | "periodic") {
                10
            } else {
                0
            }
        );
    }
    assert!(largest <= OUTGOING);
    println!("tracker replies in bytes {sizes:?}, largest announce {largest}");
    assert!(matches!(
        wire.read(),
        Err(tokio_tungstenite::tungstenite::Error::Protocol(
            tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake
        ))
    ));
}

#[tokio::test]
#[ignore = "uses a reference tracker listening on the specified loopback port"]
async fn local_reference_tracker_lifecycle() {
    let port: u16 = std::env::var("WEAVER_TEST_WS_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let (listener, mut url) = http_listener().await;
    url.set_scheme("ws").unwrap();
    let observed = tokio::spawn(async move {
        let mut streams = Vec::new();
        for events in [
            &[
                ('A', "started", 8),
                ('B', "started", 8),
                ('A', "stopped", 8),
                ('B', "completed", 42),
                ('B', "stopped", 42),
            ][..],
            &[('A', "periodic", 8)],
            &[('A', "completed", 42), ('A', "stopped", 42)],
        ] {
            let (client, request) = read_request(&listener).await;
            streams.push(tokio::spawn(observe_reference_stream(
                client, request, port, events,
            )));
        }
        for stream in streams {
            stream.await.unwrap();
        }
    });
    let token = CancellationToken::new();
    let udp = UdpTrackerClient::new_with_socket(
        token.clone(),
        crate::test_support::loopback_udp().await,
        None,
    );
    let clients = crate::test_support::loopback();
    let route = || {
        TrackerProtocols::new(TrackerNet {
            i2p_caller: weaver_tunnel::i2p::session::Caller::SHARED,
            timeouts: Default::default(),
            http_clients: clients.clone(),
            reachable: reach_all(),
            udp_client: udp.clone(),
            http_announces: Default::default(),
            allow_idna: false,
            contributions: AnnounceContributions::default()
                .with_rtc(Ok(Arc::new(TestEndpoint::default()))),
        })
    };
    let stopped = StoppedAnnounces::default();
    let start = |protocols, hash, id: &Identity| {
        let stats = Arc::new(ManualStats {
            stats: Mutex::new(live(8, 34, false)),
            completed: tokio::sync::watch::channel(false).0,
        });
        let task = TrackerComms::start_with_tiers(TrackerSetup {
            info_hashes: InfoHashes {
                v1: Some(Id20::new([hash; 20])),
                v2: None,
            },
            identity: id.clone(),
            tiers: op(vec![vec![url.clone()]]),
            stats: Box::new(stats.clone()),
            force_interval: None,
            listen_port: tokio::sync::watch::channel(ToldPorts::both(Some(6881))).1,
            vote: no_vote(),
            protocols,
            stopped: stopped.clone(),
            counts: Default::default(),
        });
        (task, stats)
    };
    async fn accepted(task: &mut TrackerTask) -> Arc<Socket> {
        let rows = table_once(&task.status, &mut task.peers, |r| r[0].last.is_some()).await;
        rows[0].last.as_ref().unwrap().result.as_ref().unwrap();
        task.status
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
    }
    let id = identity();
    let old = route();
    let (mut moving, _) = start(old.clone(), 65, &id);
    let shared = accepted(&mut moving).await;
    let (mut sibling, sibling_stats) = start(old, 66, &identity());
    assert!(Arc::ptr_eq(&shared, &accepted(&mut sibling).await));
    let leave = id.announcing.leaving();
    let from = Default::default();
    assert!(
        moving
            .status
            .hand_over(&id.announcing, leave, id.peer_id, from)
    );
    drop(moving);
    let (mut moved, stats) = start(route(), 65, &id);
    moved.status.reannounce(Duration::ZERO, None, true);
    let new = accepted(&mut moved).await;
    assert!(!Arc::ptr_eq(&shared, &new));
    assert!(!shared.closed.is_cancelled());
    new.cancel.cancel();
    new.closed.cancelled().await;
    async fn complete(task: &mut TrackerTask, stats: &ManualStats) {
        *stats.stats.lock() = live(42, 0, true);
        stats.completed.send_replace(true);
        let rows = table_once(&task.status, &mut task.peers, |r| {
            r[0].fails != 0 || task.status.runs()[0].identity.completion.is_sent()
        })
        .await;
        rows[0].last.as_ref().unwrap().result.as_ref().unwrap();
    }
    complete(&mut moved, &stats).await;
    complete(&mut sibling, &sibling_stats).await;
    assert!(!shared.closed.is_cancelled());
    drop((moved, sibling));
    stopped.wait_idle().await;
    observed.await.unwrap();
    drop(clients);
    token.cancel();
}

#[test]
fn reconnect_doubles_with_spread_and_stops_at_an_hour() {
    assert_eq!(reconnect(1, 0), Duration::from_secs(10));
    assert_eq!(reconnect(2, u16::MAX), Duration::from_secs(25));
    assert_eq!(reconnect(3, 0), Duration::from_secs(40));
    assert_eq!(reconnect(127, u16::MAX), Duration::from_secs(3600));
}

#[test]
fn socket_keys_isolate_trust_route_resolver_and_identity() {
    let base = Key {
        url: "wss://example.invalid/a?token=1".parse().unwrap(),
        trust: NamedBy::Operator,
        agent: "test".into(),
        shape: 1,
        client: 2,
        resolver: 3,
        allow_idna: false,
    };
    let different = [
        Key {
            url: "wss://example.invalid/a?token=2".parse().unwrap(),
            ..base.clone()
        },
        Key {
            trust: NamedBy::Torrent,
            ..base.clone()
        },
        Key {
            agent: "other".into(),
            ..base.clone()
        },
        Key {
            shape: 2,
            ..base.clone()
        },
        Key {
            client: 3,
            ..base.clone()
        },
        Key {
            resolver: 4,
            ..base.clone()
        },
        Key {
            allow_idna: true,
            ..base.clone()
        },
    ];
    let mut registered = Registrations::default();
    assert!(registered.permits(&base));
    registered.replaced = Some(HashMap::from([(base.url.clone(), NamedBy::Torrent)]));
    assert!(!registered.permits(&base));
    assert!(registered.permits(&different[1]));
    registered.replaced = Some(HashMap::new());
    assert!(!registered.permits(&different[1]));
    let mut keys = HashSet::from([base]);
    for key in different {
        assert!(keys.insert(key));
    }
}
