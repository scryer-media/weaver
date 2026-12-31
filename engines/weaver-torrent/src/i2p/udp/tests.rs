// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! UDP trackers on I2P, read from the datagrams such a tracker receives.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::time::Instant;

use super::*;
use crate::core::hash_id::Id20;
use crate::i2p::fake::{FakeDatagrams, FakeEndpoint, FakeI2p, SentDatagram};
use crate::tracker::tracker_comms_udp::{CONNECTION_ID_MAGIC, EVENT_STARTED};
use weaver_tunnel::i2p::session::{DatagramKind, NoSessionCause, Unsupported};

const TRACKER: DestHash = DestHash::new([9; 32]);

fn host() -> String {
    format!(
        "{}.b32.i2p",
        weaver_tunnel::i2p::base32_encode(TRACKER.as_bytes())
    )
}

fn fields(event: u32) -> AnnounceFields {
    AnnounceFields {
        info_hash: Id20::new([1; 20]),
        peer_id: Id20::new([2; 20]),
        downloaded: 3,
        left: 4,
        uploaded: 5,
        event,
        key: 6,
        num_want: 7,
        port: PORT,
        url_data: "/announce".into(),
    }
}

fn setup() -> (Arc<FakeEndpoint>, FakeDatagrams, Arc<UdpTrackers>) {
    setup_with(system_random())
}

fn setup_with(random: Random) -> (Arc<FakeEndpoint>, FakeDatagrams, Arc<UdpTrackers>) {
    let endpoint = FakeI2p::default().endpoint(7);
    let datagrams = endpoint.datagrams();
    let trackers = Arc::new(UdpTrackers::with_random(
        Arc::clone(&endpoint) as Arc<dyn I2pLeg>,
        random,
    ));
    (endpoint, datagrams, trackers)
}

// A source that gives `ids` in turn, each as its four big-endian bytes.
fn ids(ids: &[u32]) -> Random {
    let ids = Mutex::new(Vec::from(ids).into_iter());
    Arc::new(move |bytes: &mut [u8]| {
        let id = ids.lock().next().expect("an id is left");
        bytes.copy_from_slice(&id.to_be_bytes());
        Ok(())
    })
}

// An announce to the test's tracker on 6969, given 60 s.
fn announce(
    trackers: &Arc<UdpTrackers>,
    event: u32,
) -> tokio::task::JoinHandle<Result<Answer, UdpFault>> {
    let trackers = Arc::clone(trackers);
    tokio::spawn(async move {
        let deadline = Instant::now() + Duration::from_secs(60);
        trackers
            .announce(&host(), 6969, fields(event), deadline)
            .await
    })
}

fn tid(sent: &SentDatagram) -> [u8; 4] {
    sent.payload[12..16].try_into().unwrap()
}

fn connect_reply(tid: [u8; 4], id: u64, lifetime: Option<u16>) -> Vec<u8> {
    let mut reply = ACTION_CONNECT.to_be_bytes().to_vec();
    reply.extend_from_slice(&tid);
    reply.extend_from_slice(&id.to_be_bytes());
    if let Some(secs) = lifetime {
        reply.extend_from_slice(&secs.to_be_bytes());
    }
    reply
}

fn announce_reply(tid: [u8; 4], peers: &[DestHash], trailer: &[u8]) -> Vec<u8> {
    let mut reply = ACTION_ANNOUNCE.to_be_bytes().to_vec();
    reply.extend_from_slice(&tid);
    for word in [1800u32, 11, 12] {
        reply.extend_from_slice(&word.to_be_bytes());
    }
    for peer in peers {
        reply.extend_from_slice(peer.as_bytes());
    }
    reply.extend_from_slice(trailer);
    reply
}

/// What an announce with connection id `id` under `tid` holds.
fn announce_bytes(id: u64, tid: [u8; 4], event: u32) -> Vec<u8> {
    let mut bytes = id.to_be_bytes().to_vec();
    bytes.extend_from_slice(&ACTION_ANNOUNCE.to_be_bytes());
    bytes.extend_from_slice(&tid);
    bytes.extend_from_slice(&[1; 20]);
    bytes.extend_from_slice(&[2; 20]);
    for counter in [3u64, 4, 5] {
        bytes.extend_from_slice(&counter.to_be_bytes());
    }
    for word in [event, 0, 6, 7] {
        bytes.extend_from_slice(&word.to_be_bytes());
    }
    bytes.extend_from_slice(&PORT.to_be_bytes());
    bytes.extend_from_slice(&[2, 9]);
    bytes.extend_from_slice(b"/announce");
    bytes
}

// A connect, as BEP 15 writes it, goes signed from port 6880 to the URL's
// port; the announce after it goes hashed, with the connection id and
// port 6880 as its `port`. The answer's 32-byte hashes are its peers, an
// all-zero one ending them.
#[tokio::test(start_paused = true)]
async fn a_connect_is_signed_and_the_announce_after_it_hashed() {
    let (_endpoint, mut datagrams, trackers) = setup();
    let running = announce(&trackers, EVENT_STARTED);

    let connect = datagrams.next().await;
    let mut expected = CONNECTION_ID_MAGIC.to_be_bytes().to_vec();
    expected.extend_from_slice(&ACTION_CONNECT.to_be_bytes());
    expected.extend_from_slice(&tid(&connect));
    assert_eq!(
        connect,
        SentDatagram {
            to: TRACKER,
            from_port: 6880,
            to_port: 6969,
            sender: Sender::Signed,
            payload: expected,
        }
    );
    datagrams.reply(TRACKER, 6969, &connect_reply(tid(&connect), 0xc1d, None));

    let sent = datagrams.next().await;
    assert_eq!(
        sent,
        SentDatagram {
            to: TRACKER,
            from_port: 6880,
            to_port: 6969,
            sender: Sender::Hashed,
            payload: announce_bytes(0xc1d, tid(&sent), EVENT_STARTED),
        }
    );
    let (a, b) = (DestHash::new([3; 32]), DestHash::new([4; 32]));
    let trailer = [[0u8; 32].as_slice(), &[5; 32]].concat();
    datagrams.reply(
        TRACKER,
        6969,
        &announce_reply(tid(&sent), &[a, b], &trailer),
    );
    assert_eq!(
        running.await.unwrap().unwrap(),
        Answer {
            interval: 1800,
            leechers: 11,
            seeders: 12,
            peers: vec![a, b],
        }
    );
    assert_eq!(trackers.pending(), 0);
}

// A connection id is kept for the lifetime the tracker gave, and the
// announces under it go to the URL's port, not the one its replies came
// from (UDPTrackerClient.java:341,385-391); past it, the next announce
// connects again.
#[tokio::test(start_paused = true)]
async fn a_connection_id_is_kept_for_its_lifetime() {
    let (endpoint, mut datagrams, trackers) = setup();
    let running = announce(&trackers, 0);
    let connect = datagrams.next().await;
    datagrams.reply(TRACKER, 7000, &connect_reply(tid(&connect), 77, Some(120)));
    let sent = datagrams.next().await;
    assert_eq!((sent.to_port, sent.sender), (6969, Sender::Hashed));
    datagrams.reply(TRACKER, 7000, &announce_reply(tid(&sent), &[], &[]));
    running.await.unwrap().unwrap();

    tokio::time::advance(Duration::from_secs(119)).await;
    let running = announce(&trackers, 0);
    let sent = datagrams.next().await;
    assert_eq!(sent.payload[..8], 77u64.to_be_bytes());
    assert_eq!((sent.to_port, sent.sender), (6969, Sender::Hashed));
    datagrams.reply(TRACKER, 7000, &announce_reply(tid(&sent), &[], &[]));
    running.await.unwrap().unwrap();

    tokio::time::advance(Duration::from_secs(2)).await;
    let running = announce(&trackers, 0);
    let connect = datagrams.next().await;
    assert_eq!((connect.to_port, connect.sender), (6969, Sender::Signed));
    running.abort();
    assert_eq!(
        endpoint.binds.load(Ordering::Relaxed),
        1,
        "one port for all"
    );
}

// A lifetime under 60 s is taken as 60 s.
#[test]
fn a_connect_lifetime_is_never_under_60_s() {
    let reply = connect_reply([0; 4], 1, Some(5));
    assert_eq!(read_connect(&reply).unwrap(), (1, Duration::from_secs(60)));
    let reply = connect_reply([0; 4], 1, None);
    assert_eq!(read_connect(&reply).unwrap(), (1, Duration::from_secs(60)));
}

// An announce a tracker does not answer is sent again to the URL's port,
// though its connect was answered from another.
#[tokio::test(start_paused = true)]
async fn a_resent_announce_goes_to_the_url_port() {
    let (_endpoint, mut datagrams, trackers) = setup();
    let running = announce(&trackers, 0);
    let connect = datagrams.next().await;
    datagrams.reply(TRACKER, 7000, &connect_reply(tid(&connect), 4, Some(600)));
    let first = datagrams.next().await;
    let again = datagrams.next().await;
    assert_eq!(again, first);
    assert_eq!((again.to_port, again.sender), (6969, Sender::Hashed));
    running.abort();
}

// A tracker that does not answer hears the same connect, under the same
// id, every 15 s of the three quarters of the announce's 60 s it has.
#[tokio::test(start_paused = true)]
async fn a_silent_tracker_hears_the_same_request_every_15_s() {
    let (_endpoint, mut datagrams, trackers) = setup();
    let began = Instant::now();
    let running = announce(&trackers, 0);
    let first = datagrams.next().await;
    for at in [15, 30] {
        let again = datagrams.next().await;
        assert_eq!(again, first);
        assert_eq!(began.elapsed(), Duration::from_secs(at));
    }
    assert!(matches!(running.await.unwrap(), Err(UdpFault::Unanswered)));
    assert_eq!(began.elapsed(), Duration::from_secs(45));
    assert!(datagrams.try_next().is_none());
    assert_eq!(trackers.pending(), 0);
}

// A request that waits on another's connect to the same tracker says why it
// got no answer: its time ran out while that connect waited, or that
// connect failed.
#[tokio::test(start_paused = true)]
async fn a_request_waiting_on_another_connect_says_which_failed() {
    let (_endpoint, mut datagrams, trackers) = setup();
    let first = announce(&trackers, 0);
    // The first request holds the tracker's connection while its connect
    // waits for a reply.
    let _connect = datagrams.next().await;
    let short = {
        let trackers = Arc::clone(&trackers);
        tokio::spawn(async move {
            let deadline = Instant::now() + Duration::from_secs(10);
            trackers.announce(&host(), 6969, fields(0), deadline).await
        })
    };
    assert!(matches!(
        short.await.unwrap(),
        Err(UdpFault::ConnectPending)
    ));
    let waiting = announce(&trackers, 0);
    assert!(matches!(first.await.unwrap(), Err(UdpFault::Unanswered)));
    assert!(matches!(
        waiting.await.unwrap(),
        Err(UdpFault::ConnectFailed)
    ));
}

// A reply from another destination, or under an id no request waits on,
// is passed over.
#[tokio::test(start_paused = true)]
async fn a_reply_from_another_destination_is_passed_over() {
    let (_endpoint, mut datagrams, trackers) = setup();
    let running = announce(&trackers, 0);
    let connect = datagrams.next().await;
    let other = DestHash::new([8; 32]);
    datagrams.reply(other, 6969, &connect_reply(tid(&connect), 1, None));
    datagrams.reply(TRACKER, 6969, &connect_reply([0xee; 4], 1, None));
    datagrams.reply(TRACKER, 6969, &connect_reply(tid(&connect), 2, None));
    let sent = datagrams.next().await;
    assert_eq!(sent.payload[..8], 2u64.to_be_bytes());
    running.abort();
}

// An error reply is the tracker's refusal, its text redacted, and ends
// the connection id: the next announce connects again.
#[tokio::test(start_paused = true)]
async fn an_error_reply_is_a_refusal_and_ends_the_connection() {
    let (_endpoint, mut datagrams, trackers) = setup();
    let running = announce(&trackers, 0);
    let connect = datagrams.next().await;
    datagrams.reply(TRACKER, 6969, &connect_reply(tid(&connect), 3, None));
    let sent = datagrams.next().await;
    let mut error = ACTION_ERROR.to_be_bytes().to_vec();
    error.extend_from_slice(&tid(&sent));
    error.extend_from_slice(b"unregistered torrent\0");
    datagrams.reply(TRACKER, 6969, &error);
    match running.await.unwrap() {
        Err(UdpFault::Refused(text)) => assert_eq!(text.to_string(), "unregistered torrent"),
        other => panic!("{other:?}"),
    }

    let running = announce(&trackers, 0);
    let again = datagrams.next().await;
    assert_eq!(again.sender, Sender::Signed);
    running.abort();
}

// Requests past the bound wait for a place, in the order they came, and
// never past their own time: no more than the bound ever wait for a reply.
// One past it, an announce, sends its connect once a place frees. Each
// request is driven outside the task's budget, so a poll that finds no
// place means none is free, and each is awaited for its own place.
#[tokio::test(start_paused = true)]
async fn requests_past_the_bound_wait_for_a_place_in_order() {
    use tokio::task::unconstrained;

    let (_endpoint, mut datagrams, trackers) = setup();
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut held = Vec::new();
    for _ in 0..PENDING {
        held.push(trackers.shared.register(deadline).await.unwrap());
    }
    let mut first = std::pin::pin!(unconstrained(trackers.shared.register(deadline)));
    let mut second = std::pin::pin!(unconstrained(trackers.shared.register(deadline)));
    assert!(futures::poll!(first.as_mut()).is_pending());
    assert!(futures::poll!(second.as_mut()).is_pending());

    held.pop();
    assert!(futures::poll!(second.as_mut()).is_pending());
    let first = first.await.expect("the first to ask takes the first place");
    assert!(trackers.shared.pending.lock().contains_key(&first.0.tid));
    assert_eq!(trackers.pending(), PENDING);
    held.pop();
    let second = second
        .await
        .expect("the second to ask takes the next place");
    assert!(trackers.shared.pending.lock().contains_key(&second.0.tid));
    assert_eq!(trackers.pending(), PENDING);

    let soon = Instant::now() + Duration::from_secs(5);
    let mut late = std::pin::pin!(unconstrained(trackers.shared.register(soon)));
    assert!(futures::poll!(late.as_mut()).is_pending());
    tokio::time::advance(Duration::from_secs(5)).await;
    assert!(matches!(late.await, Err(UdpFault::NoPlace)));

    let host = host();
    let mut running = Box::pin(unconstrained(trackers.announce(
        &host,
        6969,
        fields(0),
        deadline,
    )));
    assert!(futures::poll!(running.as_mut()).is_pending());
    assert!(datagrams.try_next().is_none());
    drop(first);
    let connect = tokio::select! {
        connect = datagrams.next() => connect,
        ended = running.as_mut() => panic!("the announce waits for its reply: {ended:?}"),
    };
    assert_eq!(connect.sender, Sender::Signed);
    drop(running);
    drop((second, held));
    assert_eq!(trackers.pending(), 0);
}

// A leg whose router sends no datagrams, as a SAM bridge's, fails the
// announce with the router's typed cause, and sends nothing.
#[tokio::test]
async fn a_leg_without_datagrams_fails_typed() {
    let endpoint = FakeI2p::default().endpoint(7);
    let trackers = UdpTrackers::new(Arc::clone(&endpoint) as Arc<dyn I2pLeg>);
    let deadline = Instant::now() + Duration::from_secs(60);
    let fault = trackers
        .announce(&host(), 6969, fields(0), deadline)
        .await
        .unwrap_err();
    assert_eq!(
        fault.router(),
        Some(Fault::Unsupported(Unsupported::Datagrams(
            DatagramKind::Raw
        )))
    );
    assert_eq!(trackers.pending(), 0);
}

// A port that closes fails the requests waiting on it with the router's
// cause, and the next announce binds another.
#[tokio::test(start_paused = true)]
async fn a_closed_port_is_bound_again_by_the_next_announce() {
    let (endpoint, mut datagrams, trackers) = setup();
    let running = announce(&trackers, 0);
    datagrams.next().await;
    let mut fresh = endpoint.datagrams();
    drop(datagrams);
    assert!(matches!(
        running.await.unwrap(),
        Err(UdpFault::Closed(Some(Fault::NoSession(
            NoSessionCause::Ended
        ))))
    ));

    let running = announce(&trackers, 0);
    let connect = fresh.next().await;
    assert_eq!(connect.sender, Sender::Signed);
    assert_eq!(endpoint.binds.load(Ordering::Relaxed), 2);
    running.abort();
}

// Transaction ids are the source's bytes: the connect's the first drawn,
// the announce's the next.
#[tokio::test(start_paused = true)]
async fn transaction_ids_are_drawn_from_the_source() {
    let (_endpoint, mut datagrams, trackers) = setup_with(ids(&[0x0a0b_0c0d, 0x0102_0304]));
    let running = announce(&trackers, 0);
    let connect = datagrams.next().await;
    assert_eq!(tid(&connect), [0x0a, 0x0b, 0x0c, 0x0d]);
    datagrams.reply(TRACKER, 6969, &connect_reply(tid(&connect), 5, None));
    let sent = datagrams.next().await;
    assert_eq!(sent.payload, announce_bytes(5, [1, 2, 3, 4], 0));
    datagrams.reply(TRACKER, 6969, &announce_reply(tid(&sent), &[], &[]));
    running.await.unwrap().unwrap();
}

// An id a request already waits under is drawn again.
#[tokio::test]
async fn an_id_that_waits_is_drawn_again() {
    let (_endpoint, _datagrams, trackers) = setup_with(ids(&[7, 7, 8]));
    let deadline = Instant::now() + Duration::from_secs(60);
    let (first, _) = trackers.shared.register(deadline).await.unwrap();
    let (second, _) = trackers.shared.register(deadline).await.unwrap();
    assert_eq!((first.tid, second.tid), (7, 8));
}

// A source that fails sends nothing: the announce fails, typed, and no
// request is left waiting.
#[tokio::test]
async fn a_failed_source_sends_nothing() {
    let (_endpoint, mut datagrams, trackers) =
        setup_with(Arc::new(|_: &mut [u8]| Err(getrandom::Error::UNEXPECTED)));
    let deadline = Instant::now() + Duration::from_secs(60);
    let fault = trackers
        .announce(&host(), 6969, fields(0), deadline)
        .await
        .unwrap_err();
    assert!(matches!(fault, UdpFault::Random), "{fault:?}");
    assert!(datagrams.try_next().is_none());
    assert_eq!(trackers.pending(), 0);
}
