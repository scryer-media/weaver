// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

fn ih(n: u16) -> Id20 {
    let mut bytes = [0; 20];
    bytes[..2].copy_from_slice(&n.to_be_bytes());
    Id20::new(bytes)
}

fn peer(n: u16) -> DestHash {
    let mut bytes = [0; 32];
    bytes[..2].copy_from_slice(&n.to_be_bytes());
    DestHash::new(bytes)
}

#[test]
fn announces_are_kept_renewed_and_a_seed_stays_one() {
    let now = Instant::now();
    let mut store = PeerStore::default();
    assert_eq!(store.announce(ih(1), peer(1), true, now), Stored::Added);
    assert_eq!(store.announce(ih(1), peer(1), false, now), Stored::Renewed);
    assert_eq!(store.len(), 1);
    // Still a seed: left out for an asker who wants none.
    assert!(store.peers(&ih(1), &peer(9), true, 0, now).is_empty());
    assert_eq!(store.peers(&ih(1), &peer(9), false, 0, now), vec![peer(1)]);
}

#[test]
fn replies_leave_out_the_asker_and_name_at_most_36_from_the_start_given() {
    let now = Instant::now();
    let mut store = PeerStore::default();
    for n in 0..50 {
        store.announce(ih(1), peer(n), n % 2 == 0, now);
    }
    let all = store.peers(&ih(1), &peer(0), false, 0, now);
    assert_eq!(all.len(), PEERS_PER_REPLY);
    assert!(!all.contains(&peer(0)));
    assert_eq!(all[0], peer(1));
    let rotated = store.peers(&ih(1), &peer(0), false, 45, now);
    assert_eq!(
        rotated[..5],
        [peer(45), peer(46), peer(47), peer(48), peer(49)]
    );
    assert_eq!(rotated[5], peer(1));
    let leechers = store.peers(&ih(1), &peer(0), true, 7, now);
    assert_eq!(leechers.len(), 25);
    assert!(leechers.iter().all(|p| p.as_bytes()[1] % 2 == 1));
    assert!(store.peers(&ih(2), &peer(0), false, 0, now).is_empty());
}

#[test]
fn bounds_per_info_hash_in_info_hashes_and_in_all() {
    let now = Instant::now();
    let mut store = PeerStore::default();
    for n in 0..u16::try_from(PEERS_PER_TORRENT).unwrap() {
        assert_eq!(store.announce(ih(0), peer(n), false, now), Stored::Added);
    }
    assert_eq!(store.announce(ih(0), peer(999), false, now), Stored::Full);
    assert_eq!(store.announce(ih(0), peer(0), false, now), Stored::Renewed);

    let mut store = PeerStore::default();
    for n in 0..u16::try_from(TORRENTS).unwrap() {
        assert_eq!(store.announce(ih(n), peer(0), false, now), Stored::Added);
    }
    assert_eq!(store.announce(ih(9999), peer(0), false, now), Stored::Full);
    assert_eq!(store.torrents(), TORRENTS);

    let mut store = PeerStore::default();
    for n in 0..u16::try_from(PEERS).unwrap() {
        let stored = store.announce(ih(n / 100), peer(n), false, now);
        assert_eq!(stored, Stored::Added);
    }
    assert_eq!(store.announce(ih(0), peer(9999), false, now), Stored::Full);
    assert_eq!(
        store.announce(ih(500), peer(9999), false, now),
        Stored::Full
    );
    assert_eq!(store.len(), PEERS);
}

#[test]
fn peers_expire_and_their_room_is_given_back() {
    let now = Instant::now();
    let mut store = PeerStore::default();
    for n in 0..100 {
        store.announce(ih(n), peer(n), false, now);
    }
    store.announce(ih(0), peer(500), false, now + Duration::from_secs(60));
    assert!(
        store
            .peers(&ih(1), &peer(9), false, 0, now + PEER_LIFETIME)
            .is_empty()
    );
    store.expire(now + PEER_LIFETIME);
    assert_eq!(store.len(), 1);
    assert_eq!(store.torrents(), 1);
    assert!(store.torrents.capacity() < 100);
    store.expire(now + PEER_LIFETIME + Duration::from_secs(60));
    assert_eq!(store.len(), 0);
    assert_eq!(store.torrents(), 0);
}

// A peer taken off a torrent leaves its others and the total as they were
// less one; the torrent goes with its last peer, and taking off one not
// held changes nothing.
#[test]
fn a_peer_taken_off_leaves_the_rest_and_its_torrent_goes_with_the_last() {
    let now = Instant::now();
    let mut store = PeerStore::default();
    store.announce(ih(1), peer(1), false, now);
    store.announce(ih(1), peer(2), false, now);
    store.announce(ih(2), peer(1), false, now);
    store.remove(&ih(1), &peer(1));
    assert_eq!(store.len(), 2);
    assert_eq!(store.peers(&ih(1), &peer(9), false, 0, now), vec![peer(2)]);
    store.remove(&ih(1), &peer(2));
    store.remove(&ih(3), &peer(1));
    store.remove(&ih(2), &peer(7));
    assert_eq!((store.len(), store.torrents()), (1, 1));
    assert_eq!(store.count(&ih(1)), 0);
}
