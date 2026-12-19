// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! With one connection per address, a peer that connected to us and the
//! address it said it listens at are one entry of the list, as libtorrent's
//! peer list holds one entry per address (`peer_list::new_connection`,
//! `add_peer`, `update_peer_port`).

use super::*;
use crate::torrent_state::live::peer::Close;
use crate::type_aliases::PeerSources;

// A peer at `addr`'s address that connected to us from port 50000.
fn from(addr: SocketAddr) -> SocketAddr {
    SocketAddr::new(addr.ip(), 50000)
}

// The connection from `addr` reached us; returns its queue.
fn incoming(peers: &PeerStates, addr: SocketAddr) -> PeerRx {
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
    rx
}

// The connection of the peer at `addr` closes at `at` with no failure,
// while we are `finished` or not, as a connection's end settles it.
fn closes(peers: &PeerStates, addr: SocketAddr, at: Instant, finished: bool) {
    peers
        .with_peer_mut(addr.into(), "test", |peer| {
            let needed =
                peer.connection_closing(at, Close::Closed { failed: false }, finished, peers);
            peer.take_state(peers);
            peers.settle_closed(peer, needed);
        })
        .unwrap();
    peers.settle_where_it_listens(addr.into());
}

// The entries of the list at `addr`'s address.
fn entries_at(peers: &PeerStates, addr: SocketAddr) -> Vec<SocketAddr> {
    let mut at: Vec<SocketAddr> = peers
        .states
        .iter()
        .filter_map(|e| e.key().addr())
        .filter(|at| at.ip() == addr.ip())
        .collect();
    at.sort_unstable();
    at
}

fn sources(peers: &PeerStates, addr: SocketAddr) -> PeerSources {
    peers.with_peer(addr.into(), Peer::sources).unwrap()
}

// libtorrent `peer_list::add_peer` finds the entry by address alone: a
// source naming the address a connected peer said it listens at names that
// entry again, and makes none. Once its connection closes, the peer is
// listed where it listens, and dialled there after the wait its close
// started.
#[test]
fn a_named_listen_address_of_a_connected_peer_is_that_peer() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let listen = peer_addr(1);
    let _rx = incoming(&peers, from(listen));
    peers.listens_at(from(listen).into(), listen);

    peers.add_peer(listen, PeerSourceFlag::Tracker);
    peers.add_pex_peer(listen, 0, false);
    assert_eq!(entries_at(&peers, listen), [from(listen)]);
    let named = sources(&peers, from(listen));
    for source in [
        PeerSourceFlag::Incoming,
        PeerSourceFlag::Tracker,
        PeerSourceFlag::Pex,
    ] {
        assert!(named.contains(source), "{source:?}");
    }
    assert_eq!(peers.connect_candidates(), 0);
    assert!(peers.connect_next(t0).is_none());
    assert!(peers.lists(listen));

    closes(&peers, from(listen), t0, false);
    assert_eq!(entries_at(&peers, listen), [listen]);
    assert!(sources(&peers, listen).contains(PeerSourceFlag::Tracker));
    assert!(!peers.lists(from(listen)));
    assert_eq!(
        peers.next_candidate(t0),
        NextCandidate::At(t0 + MIN_RECONNECT_TIME)
    );
    assert_eq!(
        peers
            .connect_next(t0 + MIN_RECONNECT_TIME)
            .and_then(|(addr, ..)| addr.addr()),
        Some(listen)
    );
    assert!(peers.index.lock().listed_listening_at(listen).is_none());
}

// libtorrent `peer_list::update_peer_port`: the peer's one entry takes the
// port it said. A peer named at its listen address before it connected to
// us, and not dialled yet, is the peer that connected: the two entries are
// one once it says where it listens, with what named either, and the
// connection's counters and failures.
#[test]
fn a_peer_named_before_it_connects_is_one_entry_once_it_says_where_it_listens() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let listen = peer_addr(1);
    peers.add_peer(listen, PeerSourceFlag::Dht);
    let _rx = incoming(&peers, from(listen));
    assert_eq!(entries_at(&peers, listen), [listen, from(listen)]);

    peers.listens_at(from(listen).into(), listen);
    assert_eq!(entries_at(&peers, listen), [from(listen)]);
    let named = sources(&peers, from(listen));
    assert!(named.contains(PeerSourceFlag::Dht));
    assert!(named.contains(PeerSourceFlag::Incoming));
    assert_eq!(peers.connect_candidates(), 0);
    assert_eq!(peers.stats().queued, 0);
    assert_eq!(peers.stats().live, 1);

    closes(&peers, from(listen), t0, false);
    assert_eq!(entries_at(&peers, listen), [listen]);
    assert_eq!(peers.stats().queued, 1);
    assert_eq!(peers.stats().live, 0);
}

// One being dialled when the peer says where it listens stays: the two
// connections settle as the lower listen port says, as they did before.
#[test]
fn a_peer_being_dialled_when_it_says_where_it_listens_stays() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let listen = peer_addr(1);
    let _rx = incoming(&peers, from(listen));
    peers.add_peer(listen, PeerSourceFlag::Tracker);
    // Named before the incoming peer said where it listens: a second
    // entry, held back by the connection at its address.
    assert_eq!(entries_at(&peers, listen), [listen, from(listen)]);
    peers
        .allow_multiple_connections_per_ip
        .store(true, Ordering::Relaxed);
    let (dialled, _dialling, ..) = peers.connect_next(t0).unwrap();
    assert_eq!(dialled, crate::peer_handle::PeerHandle::from(listen));
    peers
        .allow_multiple_connections_per_ip
        .store(false, Ordering::Relaxed);

    peers.listens_at(from(listen).into(), listen);
    assert_eq!(entries_at(&peers, listen), [listen, from(listen)]);
    assert_eq!(state_of(&peers, listen), Some("connecting"));
}

// libtorrent `allow_multiple_connections_per_ip` on: `add_peer` and
// `update_peer_port` match an entry by address and port, so a peer that
// connected to us and the one named where it listens stay two, and the
// first stays where it connected from once its connection closes.
#[test]
fn with_multiple_connections_per_ip_two_entries_stay_two() {
    let peers =
        make_peer_states().allowing_multiple_connections_per_ip(Arc::new(AtomicBool::new(true)));
    let t0 = Instant::now();
    let listen = peer_addr(1);
    peers.add_peer(listen, PeerSourceFlag::Dht);
    let _rx = incoming(&peers, from(listen));
    peers.listens_at(from(listen).into(), listen);
    peers.add_peer(listen, PeerSourceFlag::Tracker);
    assert_eq!(entries_at(&peers, listen), [listen, from(listen)]);
    assert!(!sources(&peers, from(listen)).contains(PeerSourceFlag::Tracker));
    assert!(!peers.lists(SocketAddr::new(listen.ip(), 1)));

    closes(&peers, from(listen), t0, false);
    assert_eq!(entries_at(&peers, listen), [listen, from(listen)]);
    assert_eq!(state_of(&peers, from(listen)), Some("dead"));
}

// A private torrent keeps the peers a tracker or the operator named and
// those that connected to us once a tracker answers. A peer that connected
// to us and that a tracker then named where it listens is tracker-named;
// one the DHT then named there stays as it connected to us; one the DHT
// named before it connected stays as one entry; one the DHT alone named
// leaves. Each is saved once, where it listens.
#[test]
fn a_private_torrents_merged_peers_are_named_as_their_sources_say() {
    let peers = PeerStates::founded_on(
        PeerList::default().taking_trackers_alone(false),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let t0 = Instant::now();
    let tracked = peer_addr(1);
    let found_after = peer_addr(2);
    let found_before = peer_addr(3);
    let found_only = peer_addr(4);
    peers.add_peer(found_before, PeerSourceFlag::Dht);
    peers.add_peer(found_only, PeerSourceFlag::Dht);
    let mut rxs = Vec::new();
    for listen in [tracked, found_after, found_before] {
        rxs.push(incoming(&peers, from(listen)));
        peers.listens_at(from(listen).into(), listen);
    }
    peers.add_peer(tracked, PeerSourceFlag::Tracker);
    peers.add_peer(found_after, PeerSourceFlag::Dht);
    peers.add_pex_peer(found_after, 0, false);
    let named = |addr: SocketAddr| peers.with_peer(addr.into(), Peer::tracker_or_operator_named);
    let elsewhere = |addr: SocketAddr| peers.with_peer(addr.into(), Peer::found_elsewhere);
    assert_eq!(named(from(tracked)), Some(true));
    assert_eq!(elsewhere(from(found_after)), Some(false));
    assert_eq!(named(from(found_after)), Some(false));
    assert_eq!(elsewhere(from(found_before)), Some(false));
    assert_eq!(elsewhere(found_only), Some(true));

    peers.drop_untracked();
    let mut listed: Vec<SocketAddr> = peers.states.iter().filter_map(|e| e.key().addr()).collect();
    listed.sort_unstable();
    assert_eq!(
        listed,
        [from(tracked), from(found_after), from(found_before)]
    );
    let mut saved = peers.resume_peers().peers;
    saved.sort_unstable();
    assert_eq!(saved, [tracked, found_after, found_before]);

    // Their connections close: each is listed where it listens, named as
    // before, saved once.
    for listen in [tracked, found_after, found_before] {
        closes(&peers, from(listen), t0, false);
    }
    assert_eq!(named(tracked), Some(true));
    assert_eq!(elsewhere(found_after), Some(false));
    assert_eq!(elsewhere(found_before), Some(false));
    let mut saved = peers.resume_peers().peers;
    saved.sort_unstable();
    assert_eq!(saved, [tracked, found_after, found_before]);
    assert!(peers.resume_peers().found.is_empty());
}

// The merged entry keeps what its connection showed: a seed we finished
// from is let go as not needed where it listens, and not dialled; once we
// want pieces again it is a candidate there.
#[test]
fn a_seed_we_finished_from_is_not_dialled_where_it_listens() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let listen = peer_addr(1);
    let _rx = incoming(&peers, from(listen));
    peers.listens_at(from(listen).into(), listen);
    peers.add_peer(listen, PeerSourceFlag::Tracker);
    peers.update_bitfield(from(listen).into(), full_bitfield());
    peers.set_finished(true);

    closes(&peers, from(listen), t0, true);
    assert_eq!(entries_at(&peers, listen), [listen]);
    assert_eq!(state_of(&peers, listen), Some("not needed"));
    assert_eq!(peers.connect_candidates(), 0);
    assert!(peers.connect_next(t0 + MIN_RECONNECT_TIME * 10).is_none());

    peers.set_finished(false);
    assert_eq!(state_of(&peers, listen), Some("queued"));
}

// A peer that never said where it listens is never dialled: it stays where
// it connected from, no candidate.
#[test]
fn a_peer_that_gave_no_listen_port_is_never_dialled() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let listen = peer_addr(1);
    let _rx = incoming(&peers, from(listen));

    closes(&peers, from(listen), t0, false);
    assert_eq!(entries_at(&peers, listen), [from(listen)]);
    assert_eq!(state_of(&peers, from(listen)), Some("dead"));
    assert_eq!(peers.next_candidate(t0), NextCandidate::None);
}

// The per-address setting turned off while two entries stood: the closing
// peer's entry joins the one already listed where it listens, which keeps
// its place; the more failures and the later close stand, and what named
// either names it.
#[test]
fn a_closing_peer_joins_the_entry_already_where_it_listens() {
    let allow = Arc::new(AtomicBool::new(true));
    let peers = make_peer_states().allowing_multiple_connections_per_ip(Arc::clone(&allow));
    let t0 = Instant::now();
    let listen = peer_addr(1);
    peers.add_peer(listen, PeerSourceFlag::Tracker);
    fail_at(&peers, listen, t0);
    let _rx = incoming(&peers, from(listen));
    peers.listens_at(from(listen).into(), listen);
    assert_eq!(entries_at(&peers, listen), [listen, from(listen)]);

    allow.store(false, Ordering::Relaxed);
    peers.connections_per_ip_changed();
    let later = t0 + MIN_RECONNECT_TIME;
    closes(&peers, from(listen), later, false);
    assert_eq!(entries_at(&peers, listen), [listen]);
    let named = sources(&peers, listen);
    assert!(named.contains(PeerSourceFlag::Tracker));
    assert!(named.contains(PeerSourceFlag::Incoming));
    assert_eq!(peers.with_peer(listen.into(), Peer::failcount), Some(1));
    assert_eq!(
        peers.next_candidate(later),
        NextCandidate::At(later + reconnect_wait(1))
    );
    assert_eq!(peers.stats().queued, 1);
    assert!(peers.index.lock().listed_listening_at(listen).is_none());
}

// What a peer sent goes with it to where it listens: a block it sent before
// the move, against the same block read back under its new place, names it.
#[test]
fn a_moved_peers_smart_ban_records_name_it_where_it_listens() {
    use crate::core::{
        constants::CHUNK_SIZE,
        lengths::{ChunkInfo, Lengths},
    };
    use crate::piece_tracker::Senders;
    use crate::torrent_state::live::smart_ban::read_back;

    let lengths = Lengths::new(u64::from(CHUNK_SIZE) * 4, CHUNK_SIZE * 4).unwrap();
    let piece = lengths.validate_piece_index(0).unwrap();
    let peers = make_peer_states();
    let listen = peer_addr(1);
    let _rx = incoming(&peers, from(listen));
    peers.listens_at(from(listen).into(), listen);
    let filled = |byte: u8| {
        move |_, _: &ChunkInfo, buf: &mut [u8]| {
            buf.fill(byte);
            Ok(())
        }
    };
    let sent: Senders = [from(listen).into(); 4].map(Some).into_iter().collect();
    assert!(
        peers
            .piece_failed(piece, read_back(&lengths, piece, &sent, filled(0)))
            .is_empty()
    );

    closes(&peers, from(listen), Instant::now(), false);
    let sent: Senders = [listen.into(); 4].map(Some).into_iter().collect();
    assert_eq!(
        peers.piece_failed(piece, read_back(&lengths, piece, &sent, filled(1))),
        BTreeSet::from([listen.into()])
    );
}

// A pause closes every connection: the next run lists a peer that
// connected to us where it said it listens, one entry with one already
// there, and dials it at once, as the pause started no wait.
#[test]
fn a_pause_lists_a_peer_that_connected_to_us_where_it_listens() {
    let allow = Arc::new(AtomicBool::new(true));
    let peers = make_peer_states().allowing_multiple_connections_per_ip(Arc::clone(&allow));
    let t0 = Instant::now();
    let listen = peer_addr(1);
    let other = peer_addr(2);
    peers.add_peer(other, PeerSourceFlag::Tracker);
    let mut rxs = Vec::new();
    for listen in [listen, other] {
        rxs.push(incoming(&peers, from(listen)));
        peers.listens_at(from(listen).into(), listen);
    }
    let silent = peer_addr(3);
    rxs.push(incoming(&peers, from(silent)));
    allow.store(false, Ordering::Relaxed);

    let next = PeerStates::founded_on(
        peers.closed_list(t0),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let mut listed: Vec<SocketAddr> = next.states.iter().filter_map(|e| e.key().addr()).collect();
    listed.sort_unstable();
    assert_eq!(listed, [listen, other, from(silent)]);
    assert!(
        next.with_peer(other.into(), Peer::sources)
            .unwrap()
            .contains(PeerSourceFlag::Incoming)
    );
    let mut dialled = Vec::new();
    while let Some((addr, ..)) = next.connect_next(t0) {
        dialled.push(addr.addr().unwrap());
    }
    dialled.sort_unstable();
    assert_eq!(dialled, [listen, other]);
}

// The peer reached both ways: it connected to us, and we dialled it where
// it listens before it said so; `listens_at` left the dialled entry alone.
// Returns the queue of the connection that reached us and the dialled
// one's.
fn reached_both_ways(peers: &PeerStates, listen: SocketAddr, t0: Instant) -> (PeerRx, PeerRx) {
    let incoming = incoming(peers, from(listen));
    peers.add_peer(listen, PeerSourceFlag::Tracker);
    peers
        .allow_multiple_connections_per_ip
        .store(true, Ordering::Relaxed);
    let (dialled, dialling, ..) = peers.connect_next(t0).unwrap();
    assert_eq!(dialled, crate::peer_handle::PeerHandle::from(listen));
    peers
        .allow_multiple_connections_per_ip
        .store(false, Ordering::Relaxed);
    peers.listens_at(from(listen).into(), listen);
    assert_eq!(entries_at(peers, listen), [listen, from(listen)]);
    (incoming, dialling)
}

// How many times the saved list names `addr`.
fn saved(peers: &PeerStates, addr: SocketAddr) -> usize {
    peers
        .resume_peers()
        .peers
        .iter()
        .filter(|saved| **saved == addr)
        .count()
}

// libtorrent keeps one `torrent_peer` per address: the dial that fails
// leaves the one entry, the connected one, which the address's sources
// name (`peer_list::connection_closed` on the one entry).
#[test]
fn a_dial_that_fails_beside_the_connection_joins_it() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let listen = peer_addr(1);
    let _both = reached_both_ways(&peers, listen, t0);
    peers
        .with_peer_mut(listen.into(), "test", |peer| {
            let needed = peer.connection_closing(t0, Close::Closed { failed: true }, false, &peers);
            peer.take_state(&peers);
            peers.settle_closed(peer, needed);
        })
        .unwrap();
    assert_eq!(
        peers.settle_where_it_listens(listen.into()),
        Some((listen.into(), from(listen).into()))
    );
    assert_eq!(entries_at(&peers, listen), [from(listen)]);
    assert_eq!(state_of(&peers, from(listen)), Some("live"));
    assert!(sources(&peers, from(listen)).contains(PeerSourceFlag::Tracker));
    assert_eq!(saved(&peers, listen), 1);
}

// Both connections up, one is kept (libtorrent
// `bt_peer_connection::on_handshake` drops the other): whichever closes,
// what remains is one entry the saved list names once.
#[test]
fn the_connection_that_loses_joins_the_one_kept_whichever_it_is() {
    for incoming_kept in [true, false] {
        let peers = make_peer_states();
        let t0 = Instant::now();
        let listen = peer_addr(1);
        let _both = reached_both_ways(&peers, listen, t0);
        peers
            .with_peer_mut(listen.into(), "test", |peer| {
                peer.connecting_to_live(Id20::default(), &peers, ConnectionKind::Tcp)
                    .unwrap();
            })
            .unwrap();
        let (losing, kept) = if incoming_kept {
            (listen, from(listen))
        } else {
            (from(listen), listen)
        };
        closes(&peers, losing, t0, false);
        assert_eq!(entries_at(&peers, listen), [kept], "{incoming_kept}");
        assert_eq!(state_of(&peers, kept), Some("live"), "{incoming_kept}");
        assert!(
            sources(&peers, kept).contains(PeerSourceFlag::Tracker),
            "{incoming_kept}"
        );
        assert_eq!(saved(&peers, listen), 1, "{incoming_kept}");
    }
}

// libtorrent `torrent::attach_peer` takes a private torrent's incoming
// peers, and its `torrent::add_peer` refuses one the DHT, local discovery or
// peer exchange names. A private torrent saved while it owes its untracked
// peers saves an incoming peer that said where it listens there, unmarked,
// and the DHT-, LSD- and PEX-only peers beside it marked. After a restart
// the list owes the marked ones again; once a tracker answers, the incoming
// peer is dialled where it listens and none of the others is.
#[test]
fn a_private_torrents_incoming_peer_is_dialled_after_a_restart_and_its_found_peers_are_not() {
    let peers = PeerStates::founded_on(
        PeerList::default().taking_trackers_alone(false),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let t0 = Instant::now();
    let listen = peer_addr(1);
    let (dht, lsd, pex) = (peer_addr(2), peer_addr(3), peer_addr(4));
    let _rx = incoming(&peers, from(listen));
    peers.listens_at(from(listen).into(), listen);
    peers.add_peer(dht, PeerSourceFlag::Dht);
    peers.add_peer(lsd, PeerSourceFlag::Lsd);
    peers.add_pex_peer(pex, 0, false);
    assert!(peers.owes_untracked());

    let saved = peers.resume_peers();
    let sorted = |mut v: Vec<SocketAddr>| {
        v.sort_unstable();
        v
    };
    assert_eq!(sorted(saved.peers.clone()), [listen, dht, lsd, pex]);
    assert_eq!(sorted(saved.found.clone()), [dht, lsd, pex]);

    let list = PeerList::resumed(saved.peers, &saved.found, saved.banned).owing_found();
    assert!(list.owes_untracked());
    let peers = PeerStates::founded_on(
        list,
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    // A tracker answers.
    peers.drop_untracked();
    let mut dialled = Vec::new();
    while let Some((addr, ..)) = peers.connect_next(t0) {
        dialled.push(addr.addr().unwrap());
    }
    assert_eq!(dialled, [listen]);
    for found in [dht, lsd, pex] {
        assert_eq!(state_of(&peers, found), None, "{found}");
    }
    assert!(peers.resume_peers().found.is_empty());
}

// A private magnet's fetch: the DHT names a peer, which then connects to us
// from its address and says it listens where the DHT named it, so the two
// are one entry with both sources; the DHT alone names another. At the
// metadata the torrent's list keeps the merged entry, as libtorrent's
// `torrent::attach_peer` takes a private torrent's incoming peer, and drops
// the DHT-only one once a tracker has answered, at once or at the first
// answer.
#[test]
fn a_private_magnets_found_peer_that_connected_in_is_kept_at_the_metadata() {
    for answered in [true, false] {
        let fetch = make_peer_states();
        let listen = peer_addr(1);
        let found_only = peer_addr(2);
        fetch.add_peer(listen, PeerSourceFlag::Dht);
        fetch.add_peer(found_only, PeerSourceFlag::Dht);
        let _rx = incoming(&fetch, from(listen));
        fetch.listens_at(from(listen).into(), listen);
        assert_eq!(entries_at(&fetch, listen), [from(listen)]);
        let merged = sources(&fetch, from(listen));
        assert!(merged.contains(PeerSourceFlag::Dht));
        assert!(merged.contains(PeerSourceFlag::Incoming));

        let list = fetch.idle_list().taking_trackers_alone(answered);
        let peers = PeerStates::founded_on(
            list,
            Default::default(),
            u32::try_from(TOTAL_PIECES).unwrap(),
        );
        if !answered {
            assert!(peers.owes_untracked());
            peers.drop_untracked();
        }
        assert_eq!(state_of(&peers, found_only), None, "answered {answered}");
        assert!(
            state_of(&peers, from(listen)).is_some(),
            "answered {answered}"
        );
        assert_eq!(peers.resume_peers().peers, [listen], "answered {answered}");
    }
}
