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
    assert!(
        endpoint
            .receive_offer(hash, &tracker, incoming(4))
            .await
            .is_none()
    );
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
async fn setup_reserves_torrent_slot_before_answering() {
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
