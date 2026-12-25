// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

mod availability;
mod bans;
mod connections;
mod moving;
mod one_entry;
mod peer_list;
mod rtc;
mod super_seed;

use std::time::Duration;

use super::*;
use crate::peer_protocol::extended::ut_pex::PexPeerInfo;
use crate::torrent_state::live::peer::{MAX_FAILCOUNT, MAX_PEX_PEERS, MIN_RECONNECT_TIME};

const TOTAL_PIECES: usize = 8;

fn full_bitfield() -> BF {
    BF::from_boxed_slice(vec![0xffu8; 1].into_boxed_slice())
}

fn empty_bitfield() -> BF {
    BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice())
}

// The port the tests' incoming connections come to.
const OUR_PORT: u16 = 6881;

fn make_peer_states() -> PeerStates {
    PeerStates::founded_on(
        PeerList::default(),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    )
}

// Returns the peer address, keeping the receiving end of the peer channel alive.
fn add_live_peer(peers: &PeerStates, addr: &str) -> (SocketAddr, PeerRx) {
    let addr: SocketAddr = addr.parse().unwrap();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    peers
        .add_incoming(
            crate::peer_handle::PeerHandle::from(addr),
            Id20::default(),
            tx,
            ConnectionKind::Tcp,
            OUR_PORT,
        )
        .unwrap();
    (addr, rx)
}

fn live_seeders(peers: &PeerStates) -> (u32, u32) {
    (
        peers.stats().live_seeders,
        peers.session_stats.snapshot().live_seeders,
    )
}

fn peer_addr(i: usize) -> SocketAddr {
    SocketAddr::from((
        [
            10,
            0,
            u8::try_from((i >> 8) & 0xff).unwrap(),
            u8::try_from(i & 0xff).unwrap(),
        ],
        6881,
    ))
}

fn state_of(peers: &PeerStates, addr: SocketAddr) -> Option<&'static str> {
    peers.with_peer(addr.into(), |peer| peer.get_state().name())
}

// Connects to `addr`, which must be due at `at`, and fails the connection
// at `at`.
fn fail_at(peers: &PeerStates, addr: SocketAddr, at: Instant) {
    peers
        .with_peer_mut(addr.into(), "test", |peer| {
            peer.connect_if_due(at, peers).expect("a due candidate");
            peers.connection_closed(peer, at, true, false);
        })
        .unwrap();
}

// `addrs`, highest BEP 40 rank first, the lowest address first among
// equal ranks, as candidates that tie on every earlier step are handed
// out.
fn by_peer_rank(peers: &PeerStates, mut addrs: Vec<SocketAddr>) -> Vec<SocketAddr> {
    addrs.sort_by_key(|addr| (Reverse(peers.connect_order.now().peer_rank(*addr)), *addr));
    addrs
}

fn reconnect_wait(failcount: u32) -> Duration {
    MIN_RECONNECT_TIME * (failcount + 1)
}

// Fails `addr` MAX_FAILCOUNT times in a row from `t0`, each attempt as soon
// as it is due; returns the time of the last failure.
fn fail_out(peers: &PeerStates, addr: SocketAddr, t0: Instant) -> Instant {
    let mut at = t0;
    for failcount in 0..MAX_FAILCOUNT {
        if failcount > 0 {
            at += reconnect_wait(failcount);
        }
        fail_at(peers, addr, at);
    }
    at
}

// Names `addr`, fails a connection to it at `at`, and lets it go: an
// erase candidate that failed once.
fn failed_once(peers: &PeerStates, addr: SocketAddr, at: Instant) {
    peers.add_peer(addr, PeerSourceFlag::Tracker);
    fail_at(peers, addr, at);
    peers
        .with_peer_mut(addr.into(), "test", |peer| peer.set_not_needed(peers))
        .unwrap();
}

// Names `addr` and lets it go before any connection: no connect
// candidate, and no erase candidate either, as it never failed.
fn never_failed(peers: &PeerStates, addr: SocketAddr) {
    peers.add_peer(addr, PeerSourceFlag::Tracker);
    peers
        .with_peer_mut(addr.into(), "test", |peer| peer.set_not_needed(peers))
        .unwrap();
}

fn connected_to_us(peers: &PeerStates, addr: SocketAddr) -> Result<PeerRx, IncomingRefused> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    peers
        .add_incoming(
            crate::peer_handle::PeerHandle::from(addr),
            Id20::default(),
            tx,
            ConnectionKind::Tcp,
            OUR_PORT,
        )
        .map(|_| rx)
}

// A xorshift stream from `seed`, for seeded runs.
fn xorshift(seed: u64) -> impl FnMut() -> u64 {
    let mut rng = seed | 1;
    move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    }
}

// A list whose session started at `start`, listening at 10.0.0.200:6881,
// the endpoint every test peer, all on 10.0.0.0/24, sees us at: BEP 40
// then hashes whole addresses, so no two of them tie.
fn peer_states_started_at(start: Instant) -> PeerStates {
    make_peer_states().ordering_connects_by(ConnectOrder::new(
        start,
        Arc::new(|| connect_order::OurEndpoints {
            addresses: [[IpAddr::from([10, 0, 0, 200]); 2]; 2],
            port: 6881,
        }),
    ))
}

// The list takes a peer only of a kind its torrent's row of the networks
// table holds: a torrent on I2P takes no peer at an IP address, named or
// connecting, and a public torrent no I2P peer.
#[test]
fn the_list_takes_only_the_kinds_its_networks_hold() {
    let public = make_peer_states();
    let on_i2p = make_peer_states().on_networks(crate::session::Networks::I2P);
    let addr = peer_addr(1);
    on_i2p.add_peer(addr, PeerSourceFlag::Tracker);
    assert!(on_i2p.with_peer(addr.into(), |_| ()).is_none());
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    assert!(
        on_i2p
            .add_incoming(
                crate::peer_handle::PeerHandle::from(addr),
                Id20::default(),
                tx,
                ConnectionKind::Tcp,
                OUR_PORT
            )
            .is_err()
    );
    assert!(on_i2p.with_peer(addr.into(), |_| ()).is_none());

    let book = Arc::new(crate::peer_book::PeerBook::new(4));
    let i2p = book.intern(i2p_endpoint(0)).unwrap();
    let public = public.in_book(book);
    public.add_peer(i2p, PeerSourceFlag::Tracker);
    assert!(public.with_peer(i2p, |_| ()).is_none());
    public.add_peer(addr, PeerSourceFlag::Tracker);
    assert!(public.with_peer(addr.into(), |_| ()).is_some());
}

fn i2p_endpoint(i: u32) -> crate::peer_book::Endpoint {
    let mut hash = [0; 32];
    hash[..4].copy_from_slice(&i.to_le_bytes());
    crate::peer_book::Endpoint::I2p(crate::peer_book::DestHash::new(hash))
}

// Each I2P peer the list takes holds its entry in the session's book, a
// paused list keeps it, and the entries leave the book as the lists that
// held them drop: N peers added and dropped leave it empty.
#[test]
fn hostless_peers_hold_their_book_entries_while_a_list_has_them() {
    const N: u32 = 300;
    let book = Arc::new(crate::peer_book::PeerBook::new(1024));
    let peers = make_peer_states()
        .on_networks(crate::session::Networks::I2P)
        .in_book(Arc::clone(&book));
    let handles: Vec<_> = (0..N)
        .map(|i| book.intern(i2p_endpoint(i)).unwrap())
        .collect();
    for &handle in &handles {
        peers.add_peer(handle, PeerSourceFlag::Tracker);
        // Named again: one entry, one hold.
        peers.add_peer(handle, PeerSourceFlag::Pex);
        assert!(peers.with_peer(handle, |_| ()).is_some());
    }
    let incoming = book.intern(i2p_endpoint(N)).unwrap();
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    assert!(
        peers
            .add_incoming(incoming, Id20::default(), tx, ConnectionKind::I2p, OUR_PORT)
            .is_ok()
    );
    assert_eq!(book.len(), N as usize + 1);

    let paused = peers.idle_list();
    drop(peers);
    // The paused list holds what it carries.
    assert_eq!(book.len(), N as usize + 1);
    drop(paused);
    assert_eq!(book.len(), 0);
}

// A list with no book, or a handle the book no longer names, takes no
// hostless peer.
#[test]
fn a_hostless_peer_the_book_does_not_name_is_not_taken() {
    let book = Arc::new(crate::peer_book::PeerBook::new(1));
    let stale = book.intern(i2p_endpoint(0)).unwrap();
    let current = book.intern(i2p_endpoint(1)).unwrap();
    let unbooked = make_peer_states().on_networks(crate::session::Networks::I2P);
    unbooked.add_peer(current, PeerSourceFlag::Tracker);
    assert!(unbooked.with_peer(current, |_| ()).is_none());

    let peers = make_peer_states()
        .on_networks(crate::session::Networks::I2P)
        .in_book(Arc::clone(&book));
    peers.add_peer(stale, PeerSourceFlag::Tracker);
    assert!(peers.with_peer(stale, |_| ()).is_none());
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    assert!(
        peers
            .add_incoming(stale, Id20::default(), tx, ConnectionKind::I2p, OUR_PORT)
            .is_err()
    );
    peers.add_peer(current, PeerSourceFlag::Tracker);
    assert!(peers.with_peer(current, |_| ()).is_some());
    // The book is full of held entries: a new endpoint is refused, and no
    // held peer is pushed out.
    assert_eq!(book.intern(i2p_endpoint(2)), None);
    assert!(book.endpoint(current).is_some());
}

// A paused list carried into a run keeps only the kinds the run's networks
// row holds, and lets the book entries of the rest go.
#[test]
fn a_carried_list_keeps_only_the_kinds_its_row_holds() {
    let book = Arc::new(crate::peer_book::PeerBook::new(8));
    let on_i2p = make_peer_states()
        .on_networks(crate::session::Networks::I2P)
        .in_book(Arc::clone(&book));
    let i2p = book.intern(i2p_endpoint(0)).unwrap();
    on_i2p.add_peer(i2p, PeerSourceFlag::Tracker);
    let public = make_peer_states();
    let addr = peer_addr(1);
    public.add_peer(addr, PeerSourceFlag::Tracker);
    let mut carried = on_i2p.idle_list();
    carried.peers.extend(public.idle_list().peers);
    drop((on_i2p, public));
    assert_eq!(book.len(), 1);

    let run = |list: PeerList, networks| {
        PeerStates::founded_on(
            list,
            Default::default(),
            u32::try_from(TOTAL_PIECES).unwrap(),
        )
        .in_book(Arc::clone(&book))
        .on_networks(networks)
    };
    let mut again = carried.peers.iter().map(Peer::idle).collect::<Vec<_>>();
    let on_ip = run(carried, crate::session::Networks::PUBLIC);
    assert!(on_ip.with_peer(addr.into(), |_| ()).is_some());
    assert!(on_ip.with_peer(i2p, |_| ()).is_none());
    drop(on_ip);
    assert_eq!(book.len(), 1, "the second copy still holds it");

    let list = PeerList {
        peers: std::mem::take(&mut again),
        ..PeerList::default()
    };
    let on_i2p = run(list, crate::session::Networks::I2P);
    assert!(on_i2p.with_peer(i2p, |_| ()).is_some());
    assert!(on_i2p.with_peer(addr.into(), |_| ()).is_none());
    drop(on_i2p);
    assert_eq!(book.len(), 0);
}
