// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Bans of an address and of an endpoint, read by the setting at each look
//! (libtorrent `peer_list::ban_peer` flags one `torrent_peer`; `add_peer`
//! and `new_connection` find it by address while
//! `allow_multiple_connections_per_ip` is off, by address and port while it
//! is on).

use super::*;
use crate::torrent_state::live::peer::Close;
use crate::torrent_state::live::peers::bans::MAX_OWN_BANS;

// The connection of the peer at `addr` closes at `at` with no failure.
fn closes(peers: &PeerStates, addr: SocketAddr, at: Instant) {
    peers
        .with_peer_mut(addr.into(), "test", |peer| {
            let needed = peer.connection_closing(at, Close::Closed { failed: false }, false, peers);
            peer.take_state(peers);
            peers.settle_closed(peer, needed);
        })
        .unwrap();
    peers.settle_where_it_listens(addr.into());
}

// A peer listening at `addr` connected to us from there and said so.
fn listening(peers: &PeerStates, addr: SocketAddr) -> PeerRx {
    let rx = connected_to_us(peers, addr).unwrap();
    peers.listens_at(addr.into(), addr);
    rx
}

fn told_to_disconnect(rx: &mut PeerRx) -> bool {
    std::iter::from_fn(|| rx.try_recv().ok()).any(|r| matches!(r, WriterRequest::Disconnect(_)))
}

// The setting on: two peers at one address on two ports, and one banned by
// the endpoint of its entry. It is disconnected, not dialled again, and
// refused where it listens; a tracker naming it there again adds nothing.
// The other stays connected and is dialled again after its close. A
// connection from the banned peer's address at another source port finds
// no banned entry, as `new_connection` matches the source port, and is
// taken. The ban is saved as the endpoint, and a list founded on the save
// holds it so.
#[test]
fn with_multiple_connections_per_ip_a_ban_of_an_endpoint_leaves_the_other_port() {
    let allow = Arc::new(AtomicBool::new(true));
    let peers = make_peer_states().allowing_multiple_connections_per_ip(Arc::clone(&allow));
    let t0 = Instant::now();
    let banned = peer_addr(1);
    let other = SocketAddr::new(banned.ip(), 6882);
    let mut banned_rx = listening(&peers, banned);
    let mut other_rx = listening(&peers, other);

    assert_eq!(peers.entry_endpoint(banned.into()), Some(banned));
    peers.ban(Ban::Endpoint(banned));
    assert!(peers.is_banned(banned));
    assert!(!peers.is_banned(other));
    assert!(!peers.is_address_banned(banned.ip()));
    assert!(told_to_disconnect(&mut banned_rx));
    assert!(!told_to_disconnect(&mut other_rx));
    assert_eq!(state_of(&peers, other), Some("live"));

    closes(&peers, banned, t0);
    closes(&peers, other, t0);
    peers.add_peer(banned, PeerSourceFlag::Tracker);
    assert!(
        !peers
            .with_peer(banned.into(), Peer::sources)
            .unwrap()
            .contains(PeerSourceFlag::Tracker)
    );
    let due = t0 + MIN_RECONNECT_TIME;
    assert_eq!(peers.connect_next(due).map(|(addr, ..)| addr), Some(other));
    assert!(peers.connect_next(due + MIN_RECONNECT_TIME * 10).is_none());
    assert_eq!(state_of(&peers, banned), Some("dead"));

    assert_eq!(
        connected_to_us(&peers, banned).err(),
        Some(IncomingRefused::Banned)
    );
    let ephemeral = SocketAddr::new(banned.ip(), 50000);
    assert!(connected_to_us(&peers, ephemeral).is_ok());

    let saved = peers.resume_peers();
    assert_eq!(saved.banned, [Ban::Endpoint(banned)]);
    assert_eq!(saved.peers, [other]);
    let next = PeerStates::founded_on(
        PeerList::resumed(saved.peers.clone(), &[], saved.banned.clone()),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    )
    .allowing_multiple_connections_per_ip(allow);
    assert!(next.is_banned(banned) && !next.is_banned(other));
    assert_eq!(state_of(&next, other), Some("queued"));
    next.add_peer(banned, PeerSourceFlag::Tracker);
    assert_eq!(state_of(&next, banned), None);
    assert_eq!(next.resume_peers(), saved);
}

// A flip of the setting: an endpoint ban is read by its address while the
// setting is off, as `new_connection` and `add_peer` then find the entry
// by address, and by its endpoint again once it is on. An entry already
// listed at another port of the address stays a connect candidate under
// either, as `is_connect_candidate` reads the flag of its own entry. A ban
// of an address covers every port under either.
#[test]
fn a_flip_of_the_setting_reads_an_endpoint_ban_as_the_setting_says() {
    let allow = Arc::new(AtomicBool::new(true));
    let peers = make_peer_states().allowing_multiple_connections_per_ip(Arc::clone(&allow));
    let banned = peer_addr(1);
    let listed = SocketAddr::new(banned.ip(), 6882);
    peers.add_peer(listed, PeerSourceFlag::Tracker);
    peers.ban(Ban::Endpoint(banned));
    assert_eq!(state_of(&peers, listed), Some("queued"));
    let elsewhere = SocketAddr::new(banned.ip(), 7000);

    allow.store(false, Ordering::Relaxed);
    peers.connections_per_ip_changed();
    assert!(peers.is_banned(elsewhere));
    assert_eq!(state_of(&peers, listed), Some("queued"));
    assert_eq!(
        peers.connect_next(Instant::now()).map(|(addr, ..)| addr),
        Some(listed)
    );
    assert_eq!(
        connected_to_us(&peers, SocketAddr::new(banned.ip(), 50000)).err(),
        Some(IncomingRefused::Banned)
    );
    peers.add_peer(elsewhere, PeerSourceFlag::Tracker);
    assert_eq!(state_of(&peers, elsewhere), None);

    allow.store(true, Ordering::Relaxed);
    assert!(!peers.is_banned(elsewhere) && peers.is_banned(banned));
    assert!(connected_to_us(&peers, SocketAddr::new(banned.ip(), 50001)).is_ok());
    peers.add_peer(elsewhere, PeerSourceFlag::Tracker);
    assert_eq!(state_of(&peers, elsewhere), Some("queued"));

    let address = peer_addr(2);
    peers.ban(address.ip());
    for on in [true, false] {
        allow.store(on, Ordering::Relaxed);
        assert!(peers.is_banned(SocketAddr::new(address.ip(), 7000)), "{on}");
    }
    assert_eq!(
        peers.resume_peers().banned,
        [Ban::Endpoint(banned), Ban::Address(address.ip())]
    );
}

// An address ban takes in the endpoint bans at its address; an endpoint
// ban at a banned address adds nothing. Bans are held, and a saved list
// banned so keeps them, oldest first; its peers a ban covers by endpoint
// leave it.
#[test]
fn bans_are_held_once_and_saved_in_order() {
    let ip = peer_addr(1).ip();
    let mut bans = Bans::default();
    assert!(bans.insert(Ban::Endpoint(SocketAddr::new(ip, 2))));
    assert!(bans.insert(Ban::Endpoint(SocketAddr::new(ip, 1))));
    assert!(!bans.insert(Ban::Endpoint(SocketAddr::new(ip, 1))));
    assert_eq!(
        bans.held(),
        [
            Ban::Endpoint(SocketAddr::new(ip, 2)),
            Ban::Endpoint(SocketAddr::new(ip, 1))
        ]
    );
    assert!(bans.insert(Ban::Address(ip)));
    assert!(!bans.insert(Ban::Endpoint(SocketAddr::new(ip, 3))));
    assert_eq!(bans.held(), [Ban::Address(ip)]);

    let kept = SocketAddr::new(ip, 6882);
    let gone = SocketAddr::new(ip, 6881);
    let mut saved = ResumePeers {
        peers: vec![gone, kept],
        found: vec![gone],
        ..Default::default()
    };
    saved.ban(Ban::Endpoint(gone));
    assert_eq!(saved.peers, [kept]);
    assert!(saved.found.is_empty());
    saved.ban(Ban::Endpoint(peer_addr(0)));
    assert_eq!(
        saved.banned,
        [Ban::Endpoint(gone), Ban::Endpoint(peer_addr(0))]
    );
    saved.ban(ip);
    assert!(saved.peers.is_empty());
    assert_eq!(
        saved.banned,
        [Ban::Endpoint(peer_addr(0)), Ban::Address(ip)]
    );
}

// A ban is saved as the address or the endpoint, and a save of bare
// addresses reads as bans of every port.
#[test]
fn a_ban_is_saved_as_an_address_or_an_endpoint() {
    let bans = [
        Ban::Address("192.0.2.1".parse().unwrap()),
        Ban::Address("::1".parse().unwrap()),
        Ban::Endpoint("192.0.2.1:6881".parse().unwrap()),
        Ban::Endpoint("[::1]:6881".parse().unwrap()),
    ];
    let json = serde_json::to_string(&bans).unwrap();
    assert_eq!(json, r#"["192.0.2.1","::1","192.0.2.1:6881","[::1]:6881"]"#);
    assert_eq!(serde_json::from_str::<Vec<Ban>>(&json).unwrap(), bans);
    assert_eq!(
        serde_json::from_str::<Vec<Ban>>(r#"["10.0.0.9","2001:db8::9"]"#).unwrap(),
        [
            Ban::Address("10.0.0.9".parse().unwrap()),
            Ban::Address("2001:db8::9".parse().unwrap())
        ]
    );
    assert!(serde_json::from_str::<Vec<Ban>>(r#"["nonsense"]"#).is_err());
}

// The `n`th of a run of distinct endpoints.
fn endpoint(n: usize) -> SocketAddr {
    let n = u32::try_from(n).unwrap();
    SocketAddr::new(
        std::net::Ipv4Addr::from(0x0a00_0000 | (n >> 8)).into(),
        u16::try_from(n & 0xff).unwrap() + 1000,
    )
}

// The bans a torrent makes are held to MAX_OWN_BANS, the oldest forgotten
// first; the operator's are never forgotten for room, count toward no
// bound, and take in the torrent's own at their address.
#[test]
fn a_torrents_own_bans_are_bounded_and_the_operators_stay() {
    let mut bans = Bans::default();
    let operator: Vec<IpAddr> = (0..3)
        .map(|n| std::net::Ipv4Addr::new(192, 0, 2, n).into())
        .collect();
    assert!(bans.insert(Ban::Operator(operator[0])));
    for n in 0..MAX_OWN_BANS {
        assert!(bans.insert(Ban::Endpoint(endpoint(n))));
    }
    assert!(bans.insert(Ban::Operator(operator[1])));
    assert_eq!(bans.own_len(), MAX_OWN_BANS);

    let address: IpAddr = std::net::Ipv4Addr::new(172, 16, 0, 1).into();
    assert!(bans.insert(Ban::Address(address)));
    assert!(bans.insert(Ban::Endpoint(endpoint(MAX_OWN_BANS + 1))));
    assert!(bans.covers_address(address));
    assert_eq!(bans.own_len(), MAX_OWN_BANS);
    assert!(!bans.covers(endpoint(0), true) && !bans.covers(endpoint(1), true));
    assert!(bans.covers(endpoint(2), true));
    assert!(bans.covers(endpoint(MAX_OWN_BANS + 1), true));
    for ip in &operator[..2] {
        assert!(bans.covers_address(*ip));
    }

    // An operator's ban at an address the torrent banned takes the
    // torrent's there in, which frees their room.
    assert!(bans.insert(Ban::Operator(endpoint(2).ip())));
    assert!(bans.own_len() < MAX_OWN_BANS);
    assert!(!bans.insert(Ban::Endpoint(endpoint(2))));
    assert!(!bans.insert(Ban::Operator(operator[0])));

    let held = bans.held();
    assert_eq!(
        held[..3],
        [
            Ban::Operator(operator[0]),
            Ban::Operator(operator[1]),
            Ban::Operator(endpoint(2).ip())
        ]
    );
    assert_eq!(held.len(), 3 + bans.own_len());
    assert_eq!(
        held.last(),
        Some(&Ban::Endpoint(endpoint(MAX_OWN_BANS + 1)))
    );
}

// The operator's ban is saved marked as theirs, and reads back as theirs;
// a bare address reads as a ban the torrent made.
#[test]
fn an_operators_ban_is_saved_as_theirs() {
    let operator = Ban::Operator("192.0.2.1".parse().unwrap());
    let bans = [operator, Ban::Endpoint(endpoint(0))];
    let json = serde_json::to_string(&bans).unwrap();
    assert_eq!(json, r#"[{"operator":"192.0.2.1"},"10.0.0.0:1000"]"#);
    assert_eq!(serde_json::from_str::<Vec<Ban>>(&json).unwrap(), bans);
    assert!(serde_json::from_str::<Ban>(r#"{"operator":"no"}"#).is_err());
}

// A saved list past MAX_OWN_BANS bans of the torrent's own joins a list as
// its newest, the operator's whole.
#[test]
fn an_oversized_saved_list_joins_within_the_bound() {
    let operator = Ban::Operator("192.0.2.1".parse().unwrap());
    let over = MAX_OWN_BANS + 10;
    let mut saved: Vec<Ban> = (0..over).map(|n| Ban::Endpoint(endpoint(n))).collect();
    saved.insert(5, operator);
    let list = PeerList::resumed([], &[], saved);
    let held = list.banned.held();
    assert_eq!(held.len(), 1 + MAX_OWN_BANS);
    assert_eq!(held[0], operator);
    assert_eq!(held[1], Ban::Endpoint(endpoint(10)));
    assert_eq!(held.last(), Some(&Ban::Endpoint(endpoint(over - 1))));
}
