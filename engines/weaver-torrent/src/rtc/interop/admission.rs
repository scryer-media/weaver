// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

async fn limited(
    session: &Arc<Session>,
    torrent: &TestTorrent,
    storage: &MemoryStorageFactory,
    peer_limit: usize,
) -> ManagedTorrentHandle {
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.torrent.clone()),
            Some(AddTorrentOptions {
                storage_factory: Some(storage.clone_box()),
                peer_limit: Some(peer_limit),
                ..Default::default()
            }),
        )
        .await
        .unwrap()
        .into_handle()
        .unwrap();
    handle.wait_until_initialized().await.unwrap();
    handle
}

async fn contend(session_limit: usize, peer_limit: usize, ours: bool) {
    let dir = TempDir::new().unwrap();
    let session = session(&dir, &Wire::new(None), 1, Mode::Shared).await;
    session.connection_slots.set_limit(session_limit);
    let torrent = TestTorrent::new("admission", 32768, 16384).await.unwrap();
    let handle = limited(
        &session,
        &torrent,
        &MemoryStorageFactory::default(),
        peer_limit,
    )
    .await;
    let live = handle.live().unwrap();
    let endpoint = session.rtc.as_ref().unwrap();
    let hash = handle.info_hash();
    let tracker = "wss://tracker.invalid".parse().unwrap();
    endpoint
        .prepare(hash, rtc_peer_id(session.identity().peer_id))
        .await
        .unwrap();
    let pending = endpoint.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    assert_eq!(session.connection_slots.free(), session_limit);
    assert_eq!(live.peers_wanted(), peer_limit);

    // Waiting for a peer's first check leaves this setup pending.
    let incoming = |id| Remote {
        peer: Id20::new([id; 20]),
        id: Id20::new([id; 20]),
        description: Description::local([id; 24], [id; 32], None, &[]),
    };
    let answer = Remote {
        id: pending.id,
        peer: Id20::new([3; 20]),
        description: Description::local([3; 24], [3; 32], Some(&pending.description), &[]),
    };
    if ours {
        assert!(endpoint.answered(hash, &tracker, answer));
    } else {
        assert!(
            endpoint
                .receive_offer(hash, &tracker, incoming(2))
                .await
                .is_some()
        );
        assert!(!endpoint.answered(hash, &tracker, answer));
    }
    assert_eq!(
        (session.connection_slots.free(), live.peers_wanted()),
        (session_limit - 1, peer_limit - 1)
    );
    // Another peer's offer needs a slot of the session's, and no place of
    // the torrent's: its connection may displace one once it is open.
    let session_has_room = session_limit > 1;
    assert_eq!(endpoint.permits(hash, Id20::new([4; 20])), session_has_room);
    assert_eq!(
        endpoint
            .receive_offer(hash, &tracker, incoming(4))
            .await
            .is_some(),
        session_has_room
    );
    assert_eq!(live.peers_wanted(), peer_limit - 1);
    endpoint.end(hash);
    while session.connection_slots.free() != session_limit || live.peers_wanted() != peer_limit {
        tokio::task::yield_now().await;
    }
    session.stop().await;
}

#[tokio::test]
async fn setup_reserves_session_slot_before_answering() {
    contend(1, 2, false).await;
}

#[tokio::test]
async fn a_full_torrent_answers_an_offer_and_takes_no_answer_to_its_own() {
    contend(2, 1, false).await;
}

#[tokio::test]
async fn setup_reserves_both_slots_when_local_offer_is_answered() {
    contend(1, 1, true).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_open_channel_reuses_both_reservations() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(None);
    let a = session(&left, &wire, 1, Mode::Dedicated).await;
    let b = session(&right, &wire, 2, Mode::Dedicated).await;
    a.connection_slots.set_limit(1);
    b.connection_slots.set_limit(1);
    let torrent = TestTorrent::new("one_slot", 32768, 16384).await.unwrap();
    let held = MemoryStorageFactory::holding(vec![torrent.content.clone()]);
    let seed = limited(&b, &torrent, &held, 1).await;
    seed.wait_until_completed().await.unwrap();
    let storage = MemoryStorageFactory::default();
    let download = limited(&a, &torrent, &storage, 1).await;
    exchange(&a, &b, seed.info_hash(), false, None)
        .await
        .unwrap();
    download.wait_until_completed().await.unwrap();
    assert_eq!(storage.log.file_contents(0), torrent.content);
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_accept_queue_refuses_setups_before_ice_and_admitted_ones_deliver() {
    let (left, right) = (TempDir::new().unwrap(), TempDir::new().unwrap());
    let wire = Wire::new(None);
    let a = session(&left, &wire, 1, Mode::Dedicated).await;
    let b = session(&right, &wire, 2, Mode::Dedicated).await;
    let transfer = Transfer::new("accept_queue", &b, &a).await;
    let hash = transfer.seed.info_hash();
    let (offerer, answerer) = (a.rtc.as_ref().unwrap(), b.rtc.as_ref().unwrap());
    // Nothing takes these places, so one is left on each side.
    let held = [offerer.hold_accept(63), answerer.hold_accept(63)];
    assert!(held.iter().all(|places| places.len() == 63));
    exchange(&a, &b, hash, false, None).await.unwrap();
    for endpoint in [offerer, answerer] {
        assert_eq!(endpoint.capacity(), Some(0));
    }

    let tracker = "wss://tracker.invalid".parse().unwrap();
    let stranger = Id20::new([9; 20]);
    assert!(!answerer.permits(hash, stranger));
    let offer = Remote {
        peer: stranger,
        id: stranger,
        description: Description::local([9; 24], [9; 32], None, &[]),
    };
    assert!(
        answerer
            .receive_offer(hash, &tracker, offer)
            .await
            .is_none()
    );
    let ours = offerer.offers(hash, &tracker, 1).unwrap().pop().unwrap();
    let answer = Remote {
        peer: stranger,
        id: ours.id,
        description: Description::local([9; 24], [9; 32], Some(&ours.description), &[]),
    };
    assert!(!offerer.answered(hash, &tracker, answer));
    for session in [&a, &b] {
        let metrics: HashMap<_, _> = session.webrtc_metrics().into_iter().collect();
        assert_eq!(metrics["setups_started"], 1);
        assert_eq!(metrics["setup_accept_limit"], 1);
    }

    transfer.verify().await;
    for session in [&a, &b] {
        assert_eq!(channels_opened(&session.webrtc_metrics()), 1);
    }
    drop(held);
    a.stop().await;
    b.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_filtered_address_in_a_fetching_magnets_sdp_receives_no_check() {
    let dir = TempDir::new().unwrap();
    let wire = Wire::new(None);
    let session = session(&dir, &wire, 1, Mode::Shared).await;
    let blocked = SocketAddr::from(([11, 0, 0, 3], 6881));
    let allowed = SocketAddr::from(([11, 0, 0, 2], 6881));
    session.set_ip_filter(crate::IpFilter {
        blocked: Arc::new(crate::IpRanges::new(
            std::iter::once(Ipv4Addr::new(11, 0, 0, 3)..Ipv4Addr::new(11, 0, 0, 4)),
            [],
        )),
        no_privileged_ports: true,
        trackers: true,
    });
    let [mut to_blocked, mut to_allowed] = [blocked, allowed].map(|addr| {
        let (tx, rx) = mpsc::channel(64);
        wire.ports
            .lock()
            .insert(addr, Binding { tx, contacts: None });
        rx
    });

    let hash = Id20::new([7; 20]);
    let (fetching, started) = tokio::sync::oneshot::channel();
    let adding = {
        let session = session.clone();
        tokio::spawn(async move {
            session
                .add_torrent(
                    AddTorrent::from_url(format!("magnet:?xt=urn:btih:{}", hash.as_string())),
                    Some(AddTorrentOptions {
                        metadata_fetch: Some(fetching),
                        ..Default::default()
                    }),
                )
                .await
        })
    };
    started.await.unwrap();
    let endpoint = session.rtc.as_ref().unwrap();
    endpoint
        .prepare(hash, rtc_peer_id(session.identity().peer_id))
        .await
        .unwrap();
    let candidates: Vec<_> = [blocked, allowed]
        .into_iter()
        .filter_map(|addr| weaver_webrtc::sdp::Allowed::check(addr, |_| true))
        .collect();
    // The filtered address comes first, at the highest priority, so ICE
    // would check it first.
    let offer = Remote {
        peer: Id20::new([2; 20]),
        id: Id20::new([2; 20]),
        description: Description::local([2; 24], [2; 32], None, &candidates),
    };
    let tracker = "wss://tracker.invalid".parse().unwrap();
    assert!(
        endpoint
            .receive_offer(hash, &tracker, offer)
            .await
            .is_some()
    );
    let (check, _) = to_allowed.recv().await.unwrap();
    assert_eq!(check[..2], [0, 1]);
    assert!(to_blocked.try_recv().is_err());
    adding.abort();
    session.stop().await;
}

/// A magnet added to `session` whose fetch runs, and the fetch's peer list.
async fn fetching_magnet(
    session: &Arc<Session>,
    hash: Id20,
) -> (
    tokio::task::JoinHandle<Result<crate::AddTorrentResponse, crate::AddFault>>,
    Arc<crate::torrent_state::live::peers::PeerStates>,
) {
    let (fetching, started) = tokio::sync::oneshot::channel();
    let adding = {
        let session = session.clone();
        tokio::spawn(async move {
            session
                .add_torrent(
                    AddTorrent::from_url(format!("magnet:?xt=urn:btih:{}", hash.as_string())),
                    Some(AddTorrentOptions {
                        metadata_fetch: Some(fetching),
                        ..Default::default()
                    }),
                )
                .await
        })
    };
    started.await.unwrap();
    let shown = session.db.read().fetch_peers_of(hash).unwrap();
    (adding, shown.shown().await)
}

// An address the fetch of a magnet banned gets no ICE check from an offer
// naming it, as one the session's filter blocks does not: the setup goes on
// over the other address the offer names.
#[tokio::test]
async fn an_address_a_fetching_magnet_banned_receives_no_check() {
    let dir = TempDir::new().unwrap();
    let wire = Wire::new(None);
    let session = session(&dir, &wire, 1, Mode::Shared).await;
    let banned = SocketAddr::from(([11, 0, 0, 3], 6881));
    let allowed = SocketAddr::from(([11, 0, 0, 2], 6881));
    let [mut to_banned, mut to_allowed] = [banned, allowed].map(|addr| {
        let (tx, rx) = mpsc::channel(64);
        wire.ports
            .lock()
            .insert(addr, Binding { tx, contacts: None });
        rx
    });

    let hash = Id20::new([7; 20]);
    let (adding, peers) = fetching_magnet(&session, hash).await;
    peers.ban(banned.ip());
    let endpoint = session.rtc.as_ref().unwrap();
    endpoint
        .prepare(hash, rtc_peer_id(session.identity().peer_id))
        .await
        .unwrap();
    let candidates: Vec<_> = [banned, allowed]
        .into_iter()
        .filter_map(|addr| weaver_webrtc::sdp::Allowed::check(addr, |_| true))
        .collect();
    // The banned address comes first, at the highest priority, so ICE
    // would check it first.
    let offer = Remote {
        peer: Id20::new([2; 20]),
        id: Id20::new([2; 20]),
        description: Description::local([2; 24], [2; 32], None, &candidates),
    };
    let tracker = "wss://tracker.invalid".parse().unwrap();
    assert!(
        endpoint
            .receive_offer(hash, &tracker, offer)
            .await
            .is_some()
    );
    let (check, _) = to_allowed.recv().await.unwrap();
    assert_eq!(check[..2], [0, 1]);
    assert!(to_banned.try_recv().is_err());
    adding.abort();
    session.stop().await;
}

// A second offer from a peer id the fetch of a magnet is already connected
// to is refused before any setup: no answer, and no ICE check to the
// address it names.
#[tokio::test]
async fn a_fetching_magnet_refuses_an_offer_from_a_peer_id_it_holds() {
    let dir = TempDir::new().unwrap();
    let wire = Wire::new(None);
    let session = session(&dir, &wire, 1, Mode::Shared).await;
    let named = SocketAddr::from(([11, 0, 0, 2], 6881));
    let mut to_named = {
        let (tx, rx) = mpsc::channel(64);
        wire.ports
            .lock()
            .insert(named, Binding { tx, contacts: None });
        rx
    };

    let hash = Id20::new([7; 20]);
    let (adding, peers) = fetching_magnet(&session, hash).await;
    let held = Id20::new([2; 20]);
    let ours = rtc_peer_id(session.identity().peer_id);
    let _ = peers.claim_peer_id(
        SocketAddr::from(([11, 0, 0, 9], 6881)).into(),
        held,
        true,
        ours,
    );
    let endpoint = session.rtc.as_ref().unwrap();
    endpoint.prepare(hash, ours).await.unwrap();
    let candidates: Vec<_> = weaver_webrtc::sdp::Allowed::check(named, |_| true)
        .into_iter()
        .collect();
    let offer = Remote {
        peer: held,
        id: Id20::new([3; 20]),
        description: Description::local([2; 24], [2; 32], None, &candidates),
    };
    let tracker = "wss://tracker.invalid".parse().unwrap();
    assert!(
        endpoint
            .receive_offer(hash, &tracker, offer)
            .await
            .is_none()
    );
    let metrics: HashMap<_, _> = session.webrtc_metrics().into_iter().collect();
    assert_eq!(metrics["setups_started"], 0);
    assert!(to_named.try_recv().is_err());
    adding.abort();
    session.stop().await;
}
