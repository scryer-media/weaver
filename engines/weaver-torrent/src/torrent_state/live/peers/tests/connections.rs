// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use super::*;
use crate::session_stats::incoming::{FromAddress, PortOrder};

// Each connection's PEX message from the one shared map is one the
// map built afresh for it gives: over a seeded run of peers going live
// (connecting to us, or we to them over TCP or uTP), telling us where
// they listen, closing, leaving, their handshakes encrypted or not and
// their pieces whole or not, the shared map equals a fresh walk at
// every round and is shared by the round's connections; and every
// connection, local or not, with its own `told`, gets the peers the
// fresh map adds and drops for it, at most 50 of each, local peers
// hidden from one that is not local. Where more than 50 are new, the
// 50 sent are those the map's order gives first, as with a map built
// afresh, so the test checks they are 50 of the right ones.
#[tokio::test(start_paused = true)]
async fn each_pex_message_from_the_shared_map_is_the_one_a_fresh_map_gives() {
    use crate::torrent_state::live::pex::{MAX_SENT_PEX_PEERS, pex_diff};
    use holepunch::is_local;
    let host = |i: u64| -> SocketAddr {
        let i = u8::try_from(i % 120).unwrap();
        if i.is_multiple_of(3) {
            SocketAddr::from(([10, 2, 0, i], 6881))
        } else {
            SocketAddr::from(([203, 0, 113, i], 6881))
        }
    };
    let to: Vec<SocketAddr> = vec![
        "192.168.1.1:6881".parse().unwrap(),
        "192.168.1.2:6881".parse().unwrap(),
        "10.9.0.1:6881".parse().unwrap(),
        "198.51.100.1:6881".parse().unwrap(),
        "198.51.100.2:6881".parse().unwrap(),
        "198.51.100.3:6881".parse().unwrap(),
    ];
    let (mut capped, mut uncapped, mut hidden, mut dropped_seen) = (0, 0, 0, 0);
    for seed in 0..8u64 {
        let mut next = xorshift(0xd1b5_4a32_d192_ed03 ^ seed);
        let peers = make_peer_states();
        let mut told: Vec<HashSet<SocketAddr>> = vec![HashSet::new(); to.len()];
        let mut keep_rx = Vec::new();
        let mut keep = Vec::new();
        let mut now = Instant::now();
        // A burst first, so the first round has more than 50 to add.
        for i in 0..90 {
            if let Ok(rx) = connected_to_us(&peers, host(i)) {
                peers.with_peer_mut(host(i).into(), "test", |peer| {
                    peer.listens_at(host(i), &peers)
                });
                keep_rx.push(rx);
            }
        }
        for step in 0..600 {
            let r = next();
            let a = host(r >> 8);
            match r % 8 {
                0 => {
                    if let Ok(rx) = connected_to_us(&peers, a) {
                        keep_rx.push(rx);
                        if r & 16 != 0 {
                            peers
                                .with_peer_mut(a.into(), "test", |peer| peer.listens_at(a, &peers));
                        }
                    }
                }
                1 => {
                    peers.add_peer(a, PeerSourceFlag::Tracker);
                    if let Some((handle, rx, tx, _)) = peers.connect_next(now) {
                        let kind = if r & 16 != 0 {
                            ConnectionKind::Utp
                        } else {
                            ConnectionKind::Tcp
                        };
                        peers.with_peer_mut(handle, "test", |peer| {
                            peer.connecting_to_live(Id20::default(), &peers, kind);
                        });
                        keep.push((rx, tx));
                    }
                }
                2 => {
                    peers.with_peer_mut(a.into(), "test", |peer| {
                        if peer.connected_out().is_some() {
                            peers.connection_closed(peer, now, r & 16 != 0, false);
                        }
                    });
                }
                3 => {
                    peers.drop_peer(a.into());
                }
                4 => peers.handshake_encryption(a.into(), handshake(r & 16 != 0)),
                5 => {
                    let bitfield = if r & 16 != 0 {
                        full_bitfield()
                    } else {
                        empty_bitfield()
                    };
                    peers.update_bitfield(a.into(), bitfield);
                }
                _ => {
                    let mut shared: Option<PexListed> = None;
                    for (to, told) in to.iter().zip(&mut told) {
                        let listed = peers.pex_listed();
                        let fresh = peers.pex_listed_walked();
                        assert_eq!(*listed, fresh, "seed {seed} step {step}");
                        if let Some(shared) = &shared {
                            assert!(Arc::ptr_eq(shared, &listed), "seed {seed} step {step}");
                        }
                        shared = Some(listed.clone());

                        let before = told.clone();
                        let shown = |addr: &SocketAddr| is_local(to.ip()) || !is_local(addr.ip());
                        let may_add: HashMap<SocketAddr, u8> = fresh
                            .iter()
                            .filter(|(addr, _)| shown(addr) && !before.contains(*addr))
                            .map(|(&addr, &flags)| (addr, flags))
                            .collect();
                        let may_drop: HashSet<SocketAddr> = before
                            .iter()
                            .filter(|addr| !fresh.contains_key(*addr))
                            .copied()
                            .collect();
                        hidden += fresh.keys().filter(|addr| !shown(addr)).count();
                        let (added, dropped) = pex_diff(&listed, *to, told).unwrap_or_default();
                        assert_eq!(added.len(), may_add.len().min(MAX_SENT_PEX_PEERS));
                        assert_eq!(dropped.len(), may_drop.len().min(MAX_SENT_PEX_PEERS));
                        let added_at: HashSet<SocketAddr> = added.iter().map(|p| p.addr).collect();
                        assert_eq!(added_at.len(), added.len());
                        for p in &added {
                            assert_eq!(may_add.get(&p.addr), Some(&p.flags), "{seed} {step}");
                        }
                        for addr in &dropped {
                            assert!(may_drop.contains(addr), "seed {seed} step {step}");
                        }
                        let mut expected_told = before;
                        for addr in &dropped {
                            expected_told.remove(addr);
                        }
                        expected_told.extend(added_at);
                        assert_eq!(*told, expected_told, "seed {seed} step {step}");
                        if may_add.len() > MAX_SENT_PEX_PEERS {
                            capped += 1;
                        } else {
                            uncapped += 1;
                        }
                        dropped_seen += dropped.len();
                    }
                    now += MIN_RECONNECT_TIME;
                }
            }
        }
    }
    assert!(capped > 0, "no round had more than 50 to add");
    assert!(uncapped > 0, "no round had 50 or fewer to add");
    assert!(hidden > 0, "no round hid a local peer");
    assert!(dropped_seen > 0, "no round dropped a peer");
}

// libtorrent `torrent::get_peer_list_state`: a paused torrent's list
// holds `max_paused_peerlist_size`; those that go are the ones
// `erase_peers` forgets first.
#[tokio::test(start_paused = true)]
async fn a_paused_list_keeps_the_peers_that_rank_highest() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    // A full list: a live peer, queued peers that leave the paused
    // list room for 100 more, 150 failed once, and the rest failed out.
    let queued_from = MAX_PEERLIST_SIZE - MAX_PAUSED_PEERLIST_SIZE + 100;
    let failed_from = queued_from - 150;
    let most_failed = (0..failed_from).map(peer_addr).collect::<Vec<_>>();
    let failed = (failed_from..queued_from)
        .map(peer_addr)
        .collect::<Vec<_>>();
    let queued = (queued_from..MAX_PEERLIST_SIZE - 1)
        .map(peer_addr)
        .collect::<Vec<_>>();
    let live = peer_addr(MAX_PEERLIST_SIZE - 1);
    for &addr in &most_failed {
        peers.add_peer(addr, PeerSourceFlag::Tracker);
        fail_out(&peers, addr, t0);
    }
    for &addr in &failed {
        failed_once(&peers, addr, t0);
    }
    for &addr in &queued {
        peers.add_peer(addr, PeerSourceFlag::Tracker);
    }
    let _live_rx = connected_to_us(&peers, live).unwrap();
    assert_eq!(peers.listed(), MAX_PEERLIST_SIZE);

    let list = peers.idle_list();
    assert_eq!(list.peers.len(), MAX_PAUSED_PEERLIST_SIZE);
    let kept = list
        .peers
        .iter()
        .filter_map(|p| p.addr.addr())
        .collect::<HashSet<_>>();
    assert!(queued.iter().all(|addr| kept.contains(addr)));
    assert!(kept.contains(&live));
    assert!(most_failed.iter().all(|addr| !kept.contains(addr)));
    assert_eq!(
        failed.iter().filter(|addr| kept.contains(addr)).count(),
        MAX_PAUSED_PEERLIST_SIZE - queued.len() - 1
    );

    let next = PeerStates::founded_on(
        list,
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    assert_eq!(next.listed(), MAX_PAUSED_PEERLIST_SIZE);
}

#[test]
fn a_connected_peer_is_never_forgotten() {
    let peers = make_peer_states();
    let mut channels = Vec::new();
    for i in 0..MAX_PEERLIST_SIZE - 1 {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .add_incoming(
                crate::peer_handle::PeerHandle::from(peer_addr(i)),
                Id20::default(),
                tx,
                ConnectionKind::Tcp,
                OUR_PORT,
            )
            .unwrap();
        channels.push(rx);
    }
    let candidate = peer_addr(MAX_PEERLIST_SIZE - 1);
    peers.add_peer(candidate, PeerSourceFlag::Tracker);

    // An incoming peer holding a slot pushes out the one idle peer.
    let first = peer_addr(MAX_PEERLIST_SIZE);
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    peers
        .add_incoming(
            crate::peer_handle::PeerHandle::from(first),
            Id20::default(),
            tx,
            ConnectionKind::Tcp,
            OUR_PORT,
        )
        .unwrap();
    assert_eq!(state_of(&peers, candidate), None);
    assert_eq!(state_of(&peers, first), Some("live"));

    // Then the list holds connected peers only, and nobody gets in.
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let second = peer_addr(MAX_PEERLIST_SIZE + 1);
    assert_eq!(
        peers
            .add_incoming(
                crate::peer_handle::PeerHandle::from(second),
                Id20::default(),
                tx,
                ConnectionKind::Tcp,
                OUR_PORT
            )
            .unwrap_err(),
        IncomingRefused::ListFull
    );
    peers.add_peer(second, PeerSourceFlag::Tracker);
    assert_eq!(state_of(&peers, second), None);
    assert_eq!(peers.states.len(), MAX_PEERLIST_SIZE);
    assert_eq!(peers.stats().live as usize, MAX_PEERLIST_SIZE);
}

// libtorrent `torrent::peers_erased` tells `smart_ban_plugin::on_erase_peers`
// when entries leave the peer list, not when a connection closes; and
// `on_read_failed_block` records nothing of a peer the list does not
// know.
#[test]
fn the_smart_ban_records_of_a_peer_leave_the_list_with_it_and_outlive_its_connection() {
    use crate::core::{
        constants::CHUNK_SIZE,
        lengths::{ChunkInfo, Lengths},
    };
    use crate::piece_tracker::Senders;
    use crate::torrent_state::live::smart_ban::read_back;

    let lengths = Lengths::new(u64::from(CHUNK_SIZE) * 4, CHUNK_SIZE * 4).unwrap();
    let piece = lengths.validate_piece_index(0).unwrap();
    let peers = make_peer_states();
    let t0 = Instant::now();
    let (closed, mut closed_rx) = add_live_peer(&peers, "10.1.0.1:6881");
    let (erased, dropped, stranger) = (peer_addr(1), peer_addr(2), peer_addr(3));
    for addr in [erased, dropped] {
        peers.add_peer(addr, PeerSourceFlag::Tracker);
    }
    let senders: Senders = [closed, erased, dropped, stranger]
        .map(PeerHandle::from)
        .map(Some)
        .into_iter()
        .collect();
    let zeros = |_, _: &ChunkInfo, buf: &mut [u8]| {
        buf.fill(0);
        Ok(())
    };
    let senders_recorded = |records: Vec<SentBlock>| {
        records
            .iter()
            .map(SentBlock::sender)
            .collect::<BTreeSet<_>>()
    };

    let failed = read_back(&lengths, piece, &senders, zeros);
    assert!(peers.piece_failed(piece, failed).is_empty());

    // The connection closes: the peer stays on the list.
    peers
        .with_peer_mut(closed.into(), "test", |peer| {
            peer.take_state(&peers);
            peers.connection_closed(peer, t0, false, false);
        })
        .unwrap();
    while closed_rx.try_recv().is_ok() {}
    // One peer is dropped, another pushed out of the full list.
    peers.drop_peer(dropped.into()).unwrap();
    fail_out(&peers, erased, t0);
    for i in 4.. {
        if peers.listed() == MAX_PEERLIST_SIZE {
            break;
        }
        peers.add_peer(peer_addr(i), PeerSourceFlag::Tracker);
    }
    peers.add_peer(peer_addr(MAX_PEERLIST_SIZE + 4), PeerSourceFlag::Tracker);
    assert_eq!(state_of(&peers, erased), None);

    let failed = read_back(&lengths, piece, &senders, zeros);
    assert!(peers.piece_failed(piece, failed).is_empty());
    assert_eq!(
        senders_recorded(peers.piece_passed(piece)),
        BTreeSet::from([closed.into()])
    );
}

// libtorrent's smart-ban plugin lives with the torrent: its
// `m_block_hashes` cross `torrent::do_pause`, which only disconnects,
// and the next failure of the piece names the sender that sent other
// bytes before the pause.
#[test]
fn a_smart_ban_record_made_before_a_pause_names_its_sender_after_it() {
    use crate::core::{
        constants::CHUNK_SIZE,
        lengths::{ChunkInfo, Lengths},
    };
    use crate::piece_tracker::Senders;
    use crate::torrent_state::live::smart_ban::read_back;

    let lengths = Lengths::new(u64::from(CHUNK_SIZE) * 4, CHUNK_SIZE * 4).unwrap();
    let piece = lengths.validate_piece_index(0).unwrap();
    let peers = make_peer_states();
    let sender = peer_addr(1);
    peers.add_peer(sender, PeerSourceFlag::Tracker);
    let senders: Senders = [sender.into(); 4].map(Some).into_iter().collect();
    let filled = |byte: u8| {
        move |_, _: &ChunkInfo, buf: &mut [u8]| {
            buf.fill(byte);
            Ok(())
        }
    };
    let failed = read_back(&lengths, piece, &senders, filled(0));
    assert!(peers.piece_failed(piece, failed).is_empty());

    let next = PeerStates::founded_on(
        peers.idle_list(),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let failed = read_back(&lengths, piece, &senders, filled(1));
    assert_eq!(
        next.piece_failed(piece, failed),
        BTreeSet::from([sender.into()])
    );
}

// libtorrent `torrent::do_pause` disconnects every peer and keeps
// `torrent::m_peer_list`: the next run's list knows the banned
// addresses and each peer's trust and failures, and a peer we were
// connecting to is a connect candidate again.
#[test]
fn the_next_run_is_founded_on_the_list_a_pause_leaves() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let banned = peer_addr(1);
    peers.ban(banned.ip());
    let failed = peer_addr(2);
    peers.add_peer(failed, PeerSourceFlag::Tracker);
    fail_at(&peers, failed, t0);
    peers
        .with_peer_mut(failed.into(), "test", |p| p.piece_failed(false, &peers))
        .unwrap();
    let connecting = peer_addr(3);
    peers.add_peer(connecting, PeerSourceFlag::Tracker);
    assert_eq!(
        peers.connect_next(t0).and_then(|(addr, ..)| addr.addr()),
        Some(connecting)
    );

    let next = PeerStates::founded_on(
        peers.idle_list(),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    assert!(next.is_address_banned(banned.ip()));
    next.add_peer(banned, PeerSourceFlag::Tracker);
    assert_eq!(state_of(&next, banned), None);
    let standing = |list: &PeerStates| {
        list.with_peer(failed.into(), |p| (p.trust(), p.reconnect_at()))
            .unwrap()
    };
    assert_eq!(standing(&next), standing(&peers));
    assert!(
        next.with_peer(failed.into(), |p| p.trust().on_parole())
            .unwrap()
    );
    assert_eq!(state_of(&next, connecting), Some("queued"));
    assert_eq!(state_of(&peers, connecting), Some("connecting"));
    assert_eq!(next.stats().queued, 2);
    assert_eq!(next.stats().connecting, 0);
}

// A peer counts as connecting from the moment its dial begins until the
// dial ends, in the run's counts and the session's alike: each dial
// that fails leaves both, and a run that ends leaves none behind.
#[test]
fn a_dial_counts_as_connecting_until_it_ends() {
    let session: Arc<AggregatePeerStatsAtomic> = Default::default();
    let peers = PeerStates::founded_on(
        PeerList::default(),
        session.clone(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let t0 = Instant::now();
    let dialled = [peer_addr(1), peer_addr(2)];
    for addr in dialled {
        peers.add_peer(addr, PeerSourceFlag::Tracker);
    }
    let connecting = || (peers.stats().connecting, session.snapshot().connecting);
    assert_eq!(connecting(), (0, 0));
    for _ in dialled {
        assert!(peers.connect_next(t0).is_some());
    }
    assert_eq!(connecting(), (2, 2));

    peers
        .with_peer_mut(dialled[0].into(), "test", |peer| {
            peers.connection_closed(peer, t0, true, false);
        })
        .unwrap();
    assert_eq!(connecting(), (1, 1));

    drop(peers);
    assert_eq!(session.snapshot().connecting, 0);
}

// A pause ends the run, not the peer: a peer the pause disconnects
// starts no wait to reconnect, so the next run dials it at once, and a
// peer already idle keeps the wait it had.
#[tokio::test(start_paused = true)]
async fn a_pause_starts_no_reconnect_wait_for_the_peers_it_disconnects() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let idle = peer_addr(1);
    peers.add_peer(idle, PeerSourceFlag::Tracker);
    fail_at(&peers, idle, t0);
    let connecting = peer_addr(2);
    peers.add_peer(connecting, PeerSourceFlag::Tracker);
    assert_eq!(
        peers.connect_next(t0).and_then(|(addr, ..)| addr.addr()),
        Some(connecting)
    );
    let live = peer_addr(3);
    let _live_rx = connected_to_us(&peers, live).unwrap();
    let idle_wait = peers.with_peer(idle.into(), |p| p.reconnect_at()).unwrap();

    let paused_at = t0 + Duration::from_secs(10);
    peers.close_all(paused_at);
    let next = PeerStates::founded_on(
        peers.idle_list(),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let reconnect_at = |addr| next.with_peer(addr, |p| p.reconnect_at()).unwrap();
    assert_eq!(reconnect_at(connecting.into()), Some(paused_at));
    assert_eq!(reconnect_at(live.into()), Some(paused_at));
    assert_eq!(reconnect_at(idle.into()), idle_wait);
    assert_eq!(idle_wait, Some(t0 + MIN_RECONNECT_TIME * 2));
}

// A close the run's end made settles as the end's on either side of the
// let-go (`close_all`): before it, as a dial the cancel dropped settles
// first, or after it, before the list is taken. A failure and a close the
// peer made keep their wait, whenever they settle.
#[tokio::test(start_paused = true)]
async fn a_close_the_runs_end_made_starts_no_wait_on_either_side_of_the_let_go() {
    use crate::torrent_state::peer::Close;
    let peers = make_peer_states();
    let t0 = Instant::now();
    let (before, after, refused, closed) = (peer_addr(1), peer_addr(2), peer_addr(3), peer_addr(4));
    for addr in [before, after, refused, closed] {
        peers.add_peer(addr, PeerSourceFlag::Tracker);
    }
    let mut dials = Vec::new();
    while let Some(dial) = peers.connect_next(t0) {
        dials.push(dial);
    }
    assert_eq!(dials.len(), 4);
    let settle = |addr: SocketAddr, error: Option<crate::Error>| {
        peers
            .with_peer_mut(addr.into(), "test", |peer| {
                let close = Close::of(true, error.as_ref(), addr.into());
                let needed = peer.connection_closing(t0, close, false, &peers);
                peers.settle_closed(peer, needed);
            })
            .unwrap();
    };
    settle(before, None);
    settle(
        refused,
        Some(crate::Error::TcpConnect(
            std::io::ErrorKind::ConnectionRefused.into(),
        )),
    );
    settle(closed, Some(crate::Error::PeerDisconnected));
    peers.close_all(t0);
    settle(after, None);

    let next = PeerStates::founded_on(
        peers.idle_list(),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let wait = |addr: SocketAddr| {
        next.with_peer(addr.into(), |p| (p.reconnect_at(), p.failcount()))
            .unwrap()
    };
    assert_eq!(wait(before), (Some(t0), 0));
    assert_eq!(wait(after), (Some(t0), 0));
    assert_eq!(wait(refused), (Some(t0 + MIN_RECONNECT_TIME * 2), 1));
    assert_eq!(wait(closed), (Some(t0 + MIN_RECONNECT_TIME), 0));
}

// A pause of a finished torrent lets every peer it disconnects go
// without the wait to reconnect, seed and leecher alike. A run that
// resumes finished does not connect to the seeds.
#[tokio::test(start_paused = true)]
async fn a_pause_of_a_finished_torrent_starts_no_wait_for_its_peers() {
    let peers = make_peer_states();
    let seed = peer_addr(1);
    let leecher = peer_addr(2);
    let t0 = Instant::now();
    for addr in [seed, leecher] {
        peers.add_peer(addr, PeerSourceFlag::Tracker);
        peers
            .with_peer_mut(addr.into(), "test", |peer| {
                peer.connect_if_due(t0, &peers).unwrap();
                assert!(
                    peer.connecting_to_live(Id20::default(), &peers, ConnectionKind::Tcp)
                        .is_some()
                );
            })
            .unwrap();
    }
    peers.update_bitfield(seed.into(), full_bitfield()).unwrap();
    peers
        .update_bitfield(leecher.into(), empty_bitfield())
        .unwrap();

    let paused_at = t0 + Duration::from_secs(10);
    peers.close_all(paused_at);
    let next = PeerStates::founded_on(
        peers.idle_list(),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let reconnect_at = |addr| next.with_peer(addr, |p| p.reconnect_at()).unwrap();
    assert_eq!(reconnect_at(seed.into()), Some(paused_at));
    assert_eq!(reconnect_at(leecher.into()), Some(paused_at));

    for mut peer in next.states.iter_mut() {
        peer.value_mut().finished(true, &next);
    }
    assert_eq!(state_of(&next, seed), Some("not needed"));
    assert_eq!(state_of(&next, leecher), Some("queued"));
}

// libtorrent `peer_list::set_seed`, as the pause closes a seed's
// connection: the list the pause leaves knows the peer only uploads,
// so a finished torrent does not connect to it again
// (`is_connect_candidate`).
#[tokio::test(start_paused = true)]
async fn a_seed_live_at_the_pause_stays_upload_only() {
    let peers = make_peer_states();
    let (seed, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
    peers.update_bitfield(seed.into(), full_bitfield()).unwrap();
    assert_eq!(peers.with_peer(seed.into(), |p| p.needed(true)), Some(true));

    peers.close_all(Instant::now());
    let next = PeerStates::founded_on(
        peers.idle_list(),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    assert_eq!(next.with_peer(seed.into(), |p| p.needed(true)), Some(false));
    assert_eq!(next.with_peer(seed.into(), |p| p.needed(false)), Some(true));
}

// libtorrent `peer_list::is_connect_candidate`, `(p.seed ||
// p.upload_only) && m_finished`: a complete torrent whose list holds only
// seeds opens no connection, however a seed comes to be idle: brought
// into a new run, named again, or let go and wanted again. Once we want
// pieces again, the seeds are candidates again.
#[tokio::test(start_paused = true)]
async fn a_finished_torrent_with_only_seeds_on_its_list_opens_no_connection() {
    let peers = make_peer_states();
    let (one, two) = (peer_addr(1), peer_addr(2));
    let t0 = Instant::now();
    for seed in [one, two] {
        peers.add_peer(seed, PeerSourceFlag::Tracker);
        peers
            .with_peer_mut(seed.into(), "test", |peer| {
                peer.connect_if_due(t0, &peers).unwrap();
                assert!(
                    peer.connecting_to_live(Id20::default(), &peers, ConnectionKind::Tcp)
                        .is_some()
                );
            })
            .unwrap();
        peers.update_bitfield(seed.into(), full_bitfield()).unwrap();
    }
    peers.close_all(t0);

    let next = PeerStates::founded_on(
        peers.idle_list(),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    next.set_finished(true);
    let now = Instant::now();
    let quiet = |next: &PeerStates| {
        assert_eq!(state_of(next, one), Some("not needed"));
        assert_eq!(state_of(next, two), Some("not needed"));
        assert_eq!(next.next_candidate(now), NextCandidate::None);
        assert!(next.connect_next(now).is_none());
        assert_eq!(next.stats().connecting, 0);
    };
    quiet(&next);

    next.add_peer(one, PeerSourceFlag::Tracker);
    next.add_peer(two, PeerSourceFlag::Pex);
    quiet(&next);
    next.requeue_not_needed();
    quiet(&next);

    next.set_finished(false);
    assert_eq!(state_of(&next, one), Some("queued"));
    assert_eq!(state_of(&next, two), Some("queued"));
    assert!(next.connect_next(now).is_some());
}

fn at_port(addr: SocketAddr, port: u16) -> SocketAddr {
    SocketAddr::new(addr.ip(), port)
}

// libtorrent `peer_list::apply_ip_filter`: a refused peer with no
// connection is erased and counted out; one with a connection is asked
// to close and is erased once it has; a web seed is on no list.
#[test]
fn a_refused_peer_leaves_the_list_once_it_has_no_connection() {
    let peers = make_peer_states();
    let (idle, other) = (peer_addr(1), peer_addr(2));
    peers.add_peer(idle, PeerSourceFlag::Tracker);
    peers.add_peer(other, PeerSourceFlag::Tracker);
    let (live, mut live_rx) = add_live_peer(&peers, "10.0.0.3:50000");
    // A web seed is at no address, so the filter is never asked of it.
    let seed = PeerHandle::WebSeed(1);
    peers.admit_web_seed(seed).unwrap();
    let refused = |addr: SocketAddr| addr == idle || addr == live;
    peers.refuse(refused);
    assert_eq!(state_of(&peers, idle), None);
    assert_eq!(state_of(&peers, other), Some("queued"));
    assert_eq!(state_of(&peers, live), Some("live"));
    assert!(matches!(
        live_rx.try_recv(),
        Ok(WriterRequest::Disconnect(Ok(())))
    ));
    assert_eq!(
        peers.with_peer(seed, |peer| peer.get_state().name()),
        Some("connecting")
    );

    // Its connection closed, the refused peer goes too.
    peers
        .with_peer_mut(live.into(), "test", |peer| {
            peer.take_state(&peers);
            peers.connection_closed(peer, Instant::now(), false, false);
        })
        .unwrap();
    peers.refuse_at(live.into(), refused);
    assert_eq!(state_of(&peers, live), None);
    peers.refuse_at(other.into(), refused);
    assert_eq!(state_of(&peers, other), Some("queued"));
    assert_eq!(peers.stats().live, 0);
}

// A save marks the peers only the DHT, local discovery or PEX named, not
// one that connected in, and a peer it marked so comes back marked: it is
// no operator's word, so a private torrent's list restarted with it owes
// it. Owed, the list saves it marked again; a tracker's answer drops it,
// while a peer the operator named stays, and so do a found one a tracker
// names after the restart and one that connected in, as libtorrent's
// `torrent::attach_peer` takes a private torrent's incoming peers. A list
// restarted with no such peer owes nothing.
#[test]
fn a_save_marks_the_peers_found_elsewhere_and_a_restart_keeps_the_mark() {
    let (operator, resumed_found) = (peer_addr(1), peer_addr(2));
    let peers = PeerStates::founded_on(
        PeerList::resumed([operator, resumed_found], &[resumed_found], []),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let (tracker, dht, lsd, pex, both) = (
        peer_addr(3),
        peer_addr(4),
        peer_addr(5),
        peer_addr(6),
        peer_addr(7),
    );
    peers.add_peer(tracker, PeerSourceFlag::Tracker);
    peers.add_peer(dht, PeerSourceFlag::Dht);
    peers.add_peer(lsd, PeerSourceFlag::Lsd);
    peers.add_peer(pex, PeerSourceFlag::Pex);
    peers.add_peer(both, PeerSourceFlag::Dht);
    peers.add_peer(both, PeerSourceFlag::Tracker);
    let incoming = peer_addr(8);
    peers.add_refused_incoming(
        crate::peer_handle::PeerHandle::from(incoming),
        ConnectionKind::Utp,
    );

    let saved = peers.resume_peers();
    let sorted = |mut v: Vec<SocketAddr>| {
        v.sort_unstable();
        v
    };
    assert_eq!(
        sorted(saved.peers.clone()),
        vec![
            operator,
            resumed_found,
            tracker,
            dht,
            lsd,
            pex,
            both,
            incoming
        ]
    );
    assert_eq!(
        sorted(saved.found.clone()),
        vec![resumed_found, dht, lsd, pex]
    );

    // Restored, the found peers are still no operator's: owed, they are
    // saved again until a tracker answers, then leave, and the operator's
    // stays. One a tracker names after the restart is the tracker's, and
    // stays too.
    let tracker_named = dht;
    let list = PeerList::resumed(
        [operator, resumed_found, tracker_named],
        &[resumed_found, tracker_named],
        [],
    )
    .owing_found();
    assert!(list.owes_untracked());
    let peers = PeerStates::founded_on(
        list,
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    peers.add_refused_incoming(
        crate::peer_handle::PeerHandle::from(incoming),
        ConnectionKind::Utp,
    );
    let saved = peers.resume_peers();
    assert_eq!(sorted(saved.found), vec![resumed_found, tracker_named]);
    peers.add_peer(tracker_named, PeerSourceFlag::Tracker);
    let saved = peers.resume_peers();
    assert_eq!(
        sorted(saved.peers),
        vec![operator, resumed_found, tracker_named, incoming]
    );
    assert_eq!(sorted(saved.found), vec![resumed_found]);
    peers.drop_untracked();
    assert_eq!(state_of(&peers, resumed_found), None);
    assert_eq!(state_of(&peers, incoming), Some("queued"));
    assert_eq!(state_of(&peers, operator), Some("queued"));
    assert_eq!(state_of(&peers, tracker_named), Some("queued"));
    assert!(peers.resume_peers().found.is_empty());

    // A list restarted with no peer found elsewhere owes nothing.
    assert!(
        !PeerList::resumed([operator], &[], [])
            .owing_found()
            .owes_untracked()
    );
}

// A private torrent's list, once a tracker answers, keeps the peers a
// tracker or the operator named, whoever else named them too, and those
// that connected to us (libtorrent `torrent::attach_peer` takes a private
// torrent's incoming peers); the DHT's, local discovery's and PEX's leave,
// an idle one at once, a connected one once its connection, asked to
// close, has closed. It happens once.
#[test]
fn a_trackers_answer_drops_the_peers_no_tracker_or_operator_named() {
    let operator = peer_addr(1);
    let peers = PeerStates::founded_on(
        PeerList::resumed([operator], &[], []).taking_trackers_alone(false),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let (tracker, dht, lsd, pex, both) = (
        peer_addr(2),
        peer_addr(3),
        peer_addr(4),
        peer_addr(5),
        peer_addr(6),
    );
    peers.add_peer(tracker, PeerSourceFlag::Tracker);
    peers.add_peer(dht, PeerSourceFlag::Dht);
    peers.add_peer(lsd, PeerSourceFlag::Lsd);
    peers.add_peer(pex, PeerSourceFlag::Pex);
    peers.add_peer(both, PeerSourceFlag::Dht);
    peers.add_peer(both, PeerSourceFlag::Tracker);
    let (incoming, mut incoming_rx) = add_live_peer(&peers, "10.0.1.1:50000");
    assert!(peers.owes_untracked());

    peers.drop_untracked();
    assert!(!peers.owes_untracked());
    for gone in [dht, lsd, pex] {
        assert_eq!(state_of(&peers, gone), None, "{gone}");
    }
    for kept in [operator, tracker, both] {
        assert_eq!(state_of(&peers, kept), Some("queued"), "{kept}");
    }
    // The incoming peer stays connected, and on the list once its
    // connection closes.
    assert_eq!(state_of(&peers, incoming), Some("live"));
    assert!(incoming_rx.try_recv().is_err());
    peers
        .with_peer_mut(incoming.into(), "test", |peer| {
            peer.take_state(&peers);
            peers.connection_closed(peer, Instant::now(), false, false);
        })
        .unwrap();
    peers.untracked_closed(incoming.into());
    assert!(state_of(&peers, incoming).is_some());

    // Once only: a peer the DHT names later is not dropped by a second
    // answer.
    peers.add_peer(dht, PeerSourceFlag::Dht);
    peers.drop_untracked();
    assert_eq!(state_of(&peers, dht), Some("queued"));
    assert!(!peers.idle_list().owes_untracked());
}

// A connected peer asked to close because no tracker named it stays
// when a tracker names it before the connection has closed.
#[test]
fn a_peer_a_tracker_names_while_it_closes_stays() {
    let peers = PeerStates::founded_on(
        PeerList::default().taking_trackers_alone(false),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    let (incoming, _incoming_rx) = add_live_peer(&peers, "10.0.1.1:50000");
    peers.drop_untracked();
    peers.add_peer(incoming, PeerSourceFlag::Tracker);
    peers
        .with_peer_mut(incoming.into(), "test", |peer| {
            peer.take_state(&peers);
            peers.connection_closed(peer, Instant::now(), false, false);
        })
        .unwrap();
    peers.untracked_closed(incoming.into());
    assert!(state_of(&peers, incoming).is_some());
}

// The list a private magnet's fetch leaves: when a tracker has answered
// already, the peers neither a tracker nor the operator named leave it
// now; when none has, all stay, owed to leave at the first answer. The
// owed drop crosses a pause.
#[test]
fn a_fetched_list_takes_trackers_alone_now_or_at_the_first_answer() {
    let fetched = || {
        let peers = PeerStates::founded_on(
            PeerList::resumed([peer_addr(1)], &[], []),
            Default::default(),
            0,
        );
        peers.add_peer(peer_addr(2), PeerSourceFlag::Tracker);
        peers.add_peer(peer_addr(3), PeerSourceFlag::Dht);
        peers.add_peer(peer_addr(4), PeerSourceFlag::Lsd);
        peers.idle_list()
    };
    let mut now = fetched().taking_trackers_alone(true).addrs();
    now.sort();
    assert_eq!(now, [peer_addr(1), peer_addr(2)]);
    assert!(!fetched().taking_trackers_alone(true).owes_untracked());

    let later = fetched().taking_trackers_alone(false);
    assert_eq!(later.addrs().len(), 4);
    let paused = PeerStates::founded_on(later, Default::default(), 0).idle_list();
    assert!(paused.owes_untracked());
    let next = PeerStates::founded_on(paused, Default::default(), 0);
    next.drop_untracked();
    assert_eq!(state_of(&next, peer_addr(3)), None);
    assert_eq!(state_of(&next, peer_addr(2)), Some("queued"));
}

#[test]
fn a_banned_address_is_disconnected_and_never_admitted_again_on_any_port() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let banned = peer_addr(1);
    let (live, mut live_rx) = add_live_peer(&peers, &at_port(banned, 50000).to_string());
    peers.add_peer(banned, PeerSourceFlag::Tracker);
    let other = peer_addr(2);
    peers.add_peer(other, PeerSourceFlag::Tracker);

    peers.ban(live.ip());

    // The connection is closed; the candidate at the address is one no
    // longer; a peer at another address is untouched.
    assert!(matches!(
        live_rx.try_recv(),
        Ok(WriterRequest::Disconnect(Err(_)))
    ));
    assert_eq!(state_of(&peers, banned), Some("dead"));
    assert_eq!(state_of(&peers, other), Some("queued"));

    // The closed connection leaves the peer Dead, needed or not.
    peers
        .with_peer_mut(live.into(), "test", |peer| {
            peer.take_state(&peers);
            peers.connection_closed(peer, t0, true, false);
        })
        .unwrap();
    assert_eq!(state_of(&peers, live), Some("dead"));

    // Named again or connecting from any port, the address is turned away.
    peers.add_peer(banned, PeerSourceFlag::Tracker);
    peers.add_peer(at_port(banned, 6882), PeerSourceFlag::Tracker);
    peers.add_refused_incoming(
        crate::peer_handle::PeerHandle::from(at_port(banned, 6883)),
        ConnectionKind::Utp,
    );
    assert_eq!(state_of(&peers, banned), Some("dead"));
    assert_eq!(state_of(&peers, at_port(banned, 6882)), None);
    assert_eq!(state_of(&peers, at_port(banned, 6883)), None);
    for addr in [live, at_port(banned, 50001)] {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        assert_eq!(
            peers
                .add_incoming(
                    crate::peer_handle::PeerHandle::from(addr),
                    Id20::default(),
                    tx,
                    ConnectionKind::Tcp,
                    OUR_PORT
                )
                .unwrap_err(),
            IncomingRefused::Banned
        );
    }
    peers.requeue_not_needed();
    let much_later = t0 + Duration::from_secs(365 * 24 * 3600);
    assert_eq!(
        peers
            .connect_next(much_later)
            .and_then(|(addr, ..)| addr.addr()),
        Some(other)
    );
    assert!(peers.connect_next(much_later).is_none());
}

#[test]
fn an_incoming_peer_refused_a_slot_is_kept() {
    let peers = make_peer_states();
    let t0 = Instant::now();

    // A uTP peer connects from where it listens: it is queued to be
    // connected back.
    let utp = peer_addr(1);
    peers.add_refused_incoming(
        crate::peer_handle::PeerHandle::from(utp),
        ConnectionKind::Utp,
    );
    assert_eq!(state_of(&peers, utp), Some("queued"));
    assert_eq!(peers.next_candidate(t0), NextCandidate::Due);
    let incoming = peers.with_peer(utp.into(), |peer| {
        peer.stats
            .counters
            .incoming_connections
            .load(std::sync::atomic::Ordering::Relaxed)
    });
    assert_eq!(incoming, Some(1));

    // A known peer that connects is named again, as incoming, which
    // forgives no failure: a dropped one stays dropped.
    let known = peer_addr(2);
    peers.add_peer(known, PeerSourceFlag::Tracker);
    fail_out(&peers, known, t0);
    assert_eq!(state_of(&peers, known), Some("dead"));
    peers.add_refused_incoming(
        crate::peer_handle::PeerHandle::from(known),
        ConnectionKind::Tcp,
    );
    assert_eq!(state_of(&peers, known), Some("dead"));

    // An unknown TCP peer connects from an ephemeral port: there is no
    // address to connect back to.
    let tcp = peer_addr(3);
    peers.add_refused_incoming(
        crate::peer_handle::PeerHandle::from(tcp),
        ConnectionKind::Tcp,
    );
    assert_eq!(state_of(&peers, tcp), None);
}

// libtorrent `bt_peer_connection::on_holepunch`, `connect`: the peer is
// added or found and connected to at once (`torrent::connect_to_peer`),
// over uTP, whatever its failures, unless it is connected or banned;
// holepunch mode ends with the connection.
#[test]
fn a_holepunched_peer_is_connected_to_next_whatever_its_failures() {
    use crate::stream_connect::Transports;
    let peers = make_peer_states();
    let t0 = Instant::now();
    let fresh = peer_addr(1);
    let failed = peer_addr(2);
    peers.add_peer(fresh, PeerSourceFlag::Tracker);
    peers.add_peer(failed, PeerSourceFlag::Tracker);
    let last = fail_out(&peers, failed, t0);
    assert_eq!(state_of(&peers, failed), Some("dead"));

    peers.holepunch(failed);
    assert_eq!(state_of(&peers, failed), Some("queued"));
    assert_eq!(peers.next_candidate(last), NextCandidate::Due);
    assert_eq!(
        peers.connect_next(last).and_then(|(addr, ..)| addr.addr()),
        Some(failed)
    );
    assert_eq!(state_of(&peers, failed), Some("connecting"));

    // The holepunched connection goes over uTP alone, and fails too:
    // the peer is out again, and may be dialed over TCP once more.
    peers
        .with_peer_mut(failed.into(), "test", |peer| {
            assert!(peer.holepunched());
            assert_eq!(peer.transports(), Transports::Utp);
            peers.connection_closed(peer, last, true, false);
            assert!(!peer.holepunched());
            assert_eq!(peer.transports(), Transports::Any);
        })
        .unwrap();
    assert_eq!(state_of(&peers, failed), Some("dead"));

    // A peer we do not know joins, due now.
    let unknown = peer_addr(3);
    peers.holepunch(unknown);
    assert_eq!(state_of(&peers, unknown), Some("queued"));
    assert_eq!(
        peers.connect_next(last).and_then(|(addr, ..)| addr.addr()),
        Some(unknown)
    );

    // A connected peer, or a banned one, is left as it is.
    let (live, _rx) = add_live_peer(&peers, "10.0.1.1:6881");
    peers.holepunch(live);
    assert_eq!(state_of(&peers, live), Some("live"));
    let banned = peer_addr(4);
    peers.ban(banned.ip());
    peers.holepunch(banned);
    assert_eq!(state_of(&peers, banned), None);
}

// libtorrent `torrent_peer::supports_utp`, `confirmed_supports_utp`: a
// peer is assumed to speak uTP; a failed uTP connect ends that, unless a
// holepunch asked for the connection (peer_connection.cpp:4204-4212); a
// uTP connection confirms it (6363-6367); a PEX uTP flag or a holepunch
// sets the assumption again (peer_list.cpp `update_peer`,
// bt_peer_connection.cpp `on_holepunch`).
#[test]
fn a_peers_utp_record_follows_its_utp_dials_pex_and_holepunch() {
    use crate::peer_protocol::extended::ut_pex::PEX_UTP;
    use crate::stream_connect::Transports;
    let peers = make_peer_states();
    let addr = peer_addr(1);
    peers.add_peer(addr, PeerSourceFlag::Tracker);
    let transports = || {
        peers
            .with_peer_mut(addr.into(), "test", |peer| peer.transports())
            .unwrap()
    };
    assert_eq!(transports(), Transports::Any);

    peers.utp_dialed(addr.into(), false);
    assert_eq!(transports(), Transports::UtpFailed);
    peers.pex_flags(addr, PEX_UTP);
    assert_eq!(transports(), Transports::Any);

    peers.utp_dialed(addr.into(), true);
    assert_eq!(transports(), Transports::UtpConfirmed);
    // A later failure leaves a confirmed peer confirmed.
    peers.utp_dialed(addr.into(), false);
    assert_eq!(transports(), Transports::UtpConfirmed);

    // A holepunched connection's uTP failure keeps the assumption.
    let punched = peer_addr(2);
    peers.holepunch(punched);
    peers.utp_dialed(punched.into(), false);
    peers
        .with_peer_mut(punched.into(), "test", |peer| {
            assert_eq!(peer.transports(), Transports::Utp);
            peers.connection_closed(peer, Instant::now(), true, false);
            assert_eq!(peer.transports(), Transports::Any);
        })
        .unwrap();
}

// libtorrent `ut_pex_plugin` keeps what a connection's PEX named, the
// added less the dropped, at most `max_pex_peers` of each family;
// `torrent::find_introducer` asks a connected holepunch peer whose PEX
// named the address.
#[test]
fn the_introducer_is_a_holepunch_peer_whose_pex_named_the_address() {
    let named_by =
        |addrs: Vec<SocketAddr>| addrs.into_iter().map(|addr| PexPeerInfo { flags: 0, addr });
    let peers = make_peer_states();
    let target = peer_addr(1);
    let (named, _named_rx) = add_live_peer(&peers, "10.0.1.1:6881");
    let (speaks, _speaks_rx) = add_live_peer(&peers, "10.0.1.2:6881");
    peers.with_live_mut(named.into(), "test", |live| {
        live.pex_named(named_by(vec![target]), std::iter::empty())
    });
    assert!(peers.introducer(target).is_none());

    peers.with_live_mut(speaks.into(), "test", |live| {
        live.supports_holepunch = true;
        live.pex_named(named_by(vec![target]), std::iter::empty());
    });
    assert!(peers.introducer(target).is_some());
    peers.with_live_mut(speaks.into(), "test", |live| {
        live.pex_named(std::iter::empty(), [target].into_iter())
    });
    assert!(peers.introducer(target).is_none());

    let v4 = (0..300).map(peer_addr);
    let v6 = (0..300).map(|i| SocketAddr::from(([0x2001, 0xdb8, 0, 0, 0, 0, 0, i], 6881)));
    peers.with_live_mut(speaks.into(), "test", |live| {
        // Each family takes peers while it has room; the news is what it took.
        let news = live.pex_named(named_by(v4.chain(v6).collect()), std::iter::empty());
        assert_eq!(news.len(), 2 * MAX_PEX_PEERS);
        let again = live.pex_named(named_by(vec![peer_addr(0)]), std::iter::empty());
        assert!(again.is_empty());
        let kept = |v4| {
            (0..300)
                .filter(|&i| {
                    let addr = if v4 {
                        peer_addr(i)
                    } else {
                        SocketAddr::from((
                            [
                                0x2001,
                                0xdb8,
                                0,
                                0,
                                0,
                                0,
                                0,
                                u16::try_from(i & 0xffff).unwrap(),
                            ],
                            6881,
                        ))
                    };
                    live.was_introduced(addr)
                })
                .count()
        };
        assert_eq!((kept(true), kept(false)), (MAX_PEX_PEERS, MAX_PEX_PEERS));
    });
}

fn incoming(
    peers: &PeerStates,
    addr: SocketAddr,
    our_port: u16,
) -> Result<PeerRx, IncomingRefused> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    peers
        .add_incoming(
            crate::peer_handle::PeerHandle::from(addr),
            Id20::default(),
            tx,
            ConnectionKind::Tcp,
            our_port,
        )
        .map(|_| rx)
}

fn told_to_close(rx: &mut PeerRx) -> bool {
    matches!(rx.try_recv(), Ok(WriterRequest::Disconnect(Ok(()))))
}

// libtorrent `peer_list::new_connection`: a peer we are connecting to
// connects to us too. Both ends keep the connection made by the end
// with the lower listen port; the other is closed.
#[test]
fn a_connection_from_a_peer_we_dial_is_settled_by_listen_port() {
    let peers = make_peer_states();
    let dialed = peer_addr(1);
    peers.add_peer(dialed, PeerSourceFlag::Tracker);
    let (_, mut dialing, ..) = peers.connect_next(Instant::now()).unwrap();

    // Our port is the lower: our connection stays, theirs is refused.
    let from = at_port(dialed, 50000);
    assert_eq!(
        incoming(&peers, from, 6000).unwrap_err(),
        IncomingRefused::AlreadyActive(Already {
            held: Held::Dialling,
            ports: PortOrder::OursLower,
            from: FromAddress::Other,
        })
    );
    assert!(dialing.try_recv().is_err());

    // Theirs is the lower: their connection stays, ours is closed.
    assert!(incoming(&peers, from, 7000).is_ok());
    assert!(told_to_close(&mut dialing));
}

// A connection from the very address we are dialling is turned away
// whatever the ports, where libtorrent settles it by them: it is counted
// apart, with the ports, so how often that happens can be read.
#[test]
fn a_connection_from_the_address_we_dial_is_refused_and_says_what_stood() {
    let peers = make_peer_states();
    let dialed = peer_addr(1);
    peers.add_peer(dialed, PeerSourceFlag::Tracker);
    let (_, mut dialing, ..) = peers.connect_next(Instant::now()).unwrap();

    for (our_port, ports) in [
        (dialed.port() - 1, PortOrder::OursLower),
        (dialed.port() + 1, PortOrder::OursHigher),
        (dialed.port(), PortOrder::Equal),
    ] {
        assert_eq!(
            incoming(&peers, dialed, our_port).unwrap_err(),
            IncomingRefused::AlreadyActive(Already {
                held: Held::Dialling,
                ports,
                from: FromAddress::Same,
            })
        );
    }
    assert!(dialing.try_recv().is_err());
}

// libtorrent `peer_list::new_connection`: when a peer connected to us
// already, a second connection from its address is dropped.
#[test]
fn a_second_connection_from_an_address_that_reached_us_is_refused() {
    let peers = make_peer_states();
    let mut first = incoming(&peers, at_port(peer_addr(1), 50000), OUR_PORT).unwrap();
    assert_eq!(
        incoming(&peers, at_port(peer_addr(1), 50001), OUR_PORT).unwrap_err(),
        IncomingRefused::AlreadyActive(Already {
            held: Held::Theirs,
            ports: PortOrder::OursLower,
            from: FromAddress::Other,
        })
    );
    assert!(first.try_recv().is_err());
    assert!(incoming(&peers, at_port(peer_addr(2), 50001), OUR_PORT).is_ok());
}

// libtorrent's peer list holds one entry per address, and one with a
// connection is no connect candidate: a peer at an address a connection
// is at waits for it to close.
#[test]
fn a_peer_at_a_connected_address_is_dialed_once_the_connection_closes() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let listening = peer_addr(1);
    peers.add_peer(listening, PeerSourceFlag::Tracker);
    peers.add_peer(peer_addr(2), PeerSourceFlag::Tracker);
    let from = at_port(listening, 50000);
    let _rx = incoming(&peers, from, OUR_PORT).unwrap();
    assert_eq!(peers.connect_candidates(), 1);
    assert_eq!(
        peers.connect_next(t0).and_then(|(addr, ..)| addr.addr()),
        Some(peer_addr(2))
    );
    assert!(peers.connect_next(t0).is_none());
    assert_eq!(peers.next_candidate(t0), NextCandidate::None);

    peers
        .with_peer_mut(from.into(), "test", |peer| {
            peer.take_state(&peers);
            peers.connection_closed(peer, t0, false, false);
        })
        .unwrap();
    assert_eq!(peers.connect_candidates(), 1);
    assert_eq!(
        peers.connect_next(t0).and_then(|(addr, ..)| addr.addr()),
        Some(listening)
    );
}

// libtorrent reads `allow_multiple_connections_per_ip` into each
// `torrent::get_peer_list_state`, so turning it on lets a peer the gate
// held back be dialed at once, the connection at its address still
// open; the connect loop is woken to look again.
#[test]
fn turning_multiple_connections_per_ip_on_dials_the_held_peer_at_once() {
    use futures::FutureExt;

    let allow = Arc::new(AtomicBool::new(false));
    let peers = make_peer_states().allowing_multiple_connections_per_ip(Arc::clone(&allow));
    let t0 = Instant::now();
    let a = peer_addr(1);
    let held = at_port(a, 6882);
    peers.add_peer(a, PeerSourceFlag::Tracker);
    peers.add_peer(held, PeerSourceFlag::Tracker);
    let (first, ..) = peers.connect_next(t0).unwrap();
    assert!(
        first == crate::peer_handle::PeerHandle::from(a)
            || first == crate::peer_handle::PeerHandle::from(held)
    );
    assert!(peers.connect_next(t0).is_none());
    // Drain the wake the dial left.
    let _ = peers.candidates_changed().now_or_never();

    allow.store(true, Ordering::Relaxed);
    peers.connections_per_ip_changed();
    assert!(peers.candidates_changed().now_or_never().is_some());
    let (second, ..) = peers.connect_next(t0).unwrap();
    assert_ne!(second, first);
    assert_eq!(second.ip(), Some(a.ip()));
}

// libtorrent `allow_multiple_connections_per_ip`: when it is on, peers
// at one address each have a connection.
#[test]
fn a_list_allowing_multiple_connections_per_ip_dials_each_peer() {
    let peers =
        make_peer_states().allowing_multiple_connections_per_ip(Arc::new(AtomicBool::new(true)));
    let t0 = Instant::now();
    let a = peer_addr(1);
    peers.add_peer(a, PeerSourceFlag::Tracker);
    peers.add_peer(at_port(a, 6882), PeerSourceFlag::Tracker);
    let _rx = incoming(&peers, at_port(a, 50000), OUR_PORT).unwrap();
    assert!(incoming(&peers, at_port(a, 50001), OUR_PORT).is_ok());
    assert!(peers.connect_next(t0).is_some());
    assert!(peers.connect_next(t0).is_some());
}

// libtorrent `torrent::disconnect_peers` with `compare_disconnect_peer`:
// a peer we are not interested in goes first, then one that is no seed,
// then one on parole, then the one that sent least per second connected.
#[test]
fn turnover_closes_the_connections_worth_least_first() {
    let peers = make_peer_states();
    let now = Instant::now();
    let mut rxs = Vec::new();
    let mut addrs = Vec::new();
    for i in 1..=5 {
        let (addr, rx) = add_live_peer(&peers, &format!("10.0.0.{i}:6881"));
        addrs.push(addr);
        rxs.push(rx);
    }
    let [seed, uninteresting, fast, slow, on_parole] = addrs[..] else {
        unreachable!()
    };
    for addr in [seed, fast, slow, on_parole] {
        peers.with_live_mut(addr.into(), "test", |live| live.interest(true, now));
    }
    peers.update_bitfield(seed.into(), full_bitfield()).unwrap();
    for (addr, fetched) in [(fast, 1000), (slow, 10), (on_parole, 1000)] {
        peers.with_peer(addr.into(), |peer| {
            peer.stats
                .counters
                .fetched_bytes
                .fetch_add(fetched, Ordering::Relaxed)
        });
    }
    peers.with_peer_mut(on_parole.into(), "test", |peer| {
        peer.piece_failed(false, &peers)
    });

    let order = [uninteresting, on_parole, slow, fast, seed];
    for n in 1..=order.len() {
        peers.disconnect_lowest(n, now);
        for (addr, rx) in addrs.iter().zip(rxs.iter_mut()) {
            assert_eq!(
                told_to_close(rx),
                order[..n].contains(addr),
                "{addr} of {n}"
            );
        }
    }
}

// Bytes a tunnel asks back close TCP peers alone, those worth least first,
// exactly as many as asked: a uTP peer holds no socket of the tunnel and
// stays, however little it is worth.
#[test]
fn a_give_back_closes_the_tcp_peers_worth_least() {
    let peers = make_peer_states();
    let now = Instant::now();
    let mut tcp = Vec::new();
    for i in 1..=4 {
        tcp.push(add_live_peer(&peers, &format!("10.0.0.{i}:6881")));
    }
    let mut utp = Vec::new();
    for i in 5..=6 {
        let addr: SocketAddr = format!("10.0.0.{i}:6881").parse().unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .add_incoming(
                crate::peer_handle::PeerHandle::from(addr),
                Id20::default(),
                tx,
                ConnectionKind::Utp,
                OUR_PORT,
            )
            .unwrap();
        utp.push(rx);
    }
    // The first TCP peer is uninteresting; the rest sent 10, 1000 and 2000.
    for ((addr, _), fetched) in tcp[1..].iter().zip([10, 1000, 2000]) {
        peers.with_live_mut((*addr).into(), "test", |live| live.interest(true, now));
        peers.with_peer((*addr).into(), |peer| {
            peer.stats
                .counters
                .fetched_bytes
                .fetch_add(fetched, Ordering::Relaxed)
        });
    }

    assert_eq!(peers.disconnect_lowest_tcp(2, now, &|_| true), 2);
    let closed: Vec<bool> = tcp.iter_mut().map(|(_, rx)| told_to_close(rx)).collect();
    assert_eq!(closed, [true, true, false, false]);
    assert!(
        utp.iter_mut().all(|rx| !told_to_close(rx)),
        "a uTP peer closed"
    );
}

// A give-back closes only the TCP peers `among` takes, the asking tunnel's,
// those worth least first among them: a peer on another tunnel stays,
// however little it is worth, and fewer close than asked when the tunnel
// holds fewer.
#[test]
fn a_give_back_closes_only_the_peers_among_takes() {
    let peers = make_peer_states();
    let now = Instant::now();
    let mut tcp = Vec::new();
    for i in 1..=4 {
        tcp.push(add_live_peer(&peers, &format!("10.0.0.{i}:6881")));
    }
    // The two worth least, 10.0.0.1 and 10.0.0.2, ride another tunnel.
    for ((addr, _), fetched) in tcp[1..].iter().zip([10, 1000, 2000]) {
        peers.with_live_mut((*addr).into(), "test", |live| live.interest(true, now));
        peers.with_peer((*addr).into(), |peer| {
            peer.stats
                .counters
                .fetched_bytes
                .fetch_add(fetched, Ordering::Relaxed)
        });
    }
    let asking: Vec<SocketAddr> = tcp[2..].iter().map(|(addr, _)| *addr).collect();
    let among = |addr: SocketAddr| asking.contains(&addr);

    // Asked for three, the tunnel holds two.
    assert_eq!(peers.disconnect_lowest_tcp(3, now, &among), 2);
    let closed: Vec<bool> = tcp.iter_mut().map(|(_, rx)| told_to_close(rx)).collect();
    assert_eq!(closed, [false, false, true, true]);
}

// Of the asking tunnel's peers, the one worth least closes first.
#[test]
fn a_give_back_among_a_tunnel_closes_its_peer_worth_least_first() {
    let peers = make_peer_states();
    let now = Instant::now();
    let mut tcp = Vec::new();
    for i in 1..=3 {
        tcp.push(add_live_peer(&peers, &format!("10.0.0.{i}:6881")));
    }
    for ((addr, _), fetched) in tcp.iter().zip([10, 2000, 1000]) {
        peers.with_live_mut((*addr).into(), "test", |live| live.interest(true, now));
        peers.with_peer((*addr).into(), |peer| {
            peer.stats
                .counters
                .fetched_bytes
                .fetch_add(fetched, Ordering::Relaxed)
        });
    }
    // 10.0.0.1, worth least, rides another tunnel.
    let asking: Vec<SocketAddr> = tcp[1..].iter().map(|(addr, _)| *addr).collect();
    assert_eq!(
        peers.disconnect_lowest_tcp(1, now, &|addr| asking.contains(&addr)),
        1
    );
    let closed: Vec<bool> = tcp.iter_mut().map(|(_, rx)| told_to_close(rx)).collect();
    assert_eq!(closed, [false, false, true]);
}

/// How an outgoing connection in [`attempt_at`] ends.
#[derive(Clone, Copy)]
enum Ends {
    /// Its handshake completes, and we close it later.
    Completed,
    /// Its handshake does not complete: the peer refuses it.
    Failed,
    /// We close it before its handshake completes.
    Closed,
}

// The handshake a connection completed: RC4-encrypted when `encrypted`.
fn handshake(encrypted: bool) -> Encryption {
    if encrypted {
        Encryption::Rc4
    } else {
        Encryption::None
    }
}

// Connects to `addr`, due at `at`, where encryption is preferred: asks
// which handshake the connection tries, which ends as `ends` says, at
// `at`. Returns whether it tried the encrypted handshake.
fn attempt_at(peers: &PeerStates, addr: SocketAddr, at: Instant, ends: Ends) -> bool {
    attempt_under(peers, addr, at, ends, false)
}

// [`attempt_at`] under a policy that starts a peer with no handshake
// completed encrypted when `untried` (Prefer) and plain when not (Allow).
fn attempt_under(
    peers: &PeerStates,
    addr: SocketAddr,
    at: Instant,
    ends: Ends,
    untried: bool,
) -> bool {
    peers
        .with_peer_mut(addr.into(), "test", |peer| {
            peer.connect_if_due(at, peers).expect("a due candidate");
            let encrypted = peer.encrypt_outgoing(untried, false);
            if let Ends::Completed = ends {
                // As `PeerConnection` tells it: an encryption handshake once
                // it is done, a plain one once the peer answered.
                peer.outgoing_method_worked(encrypted);
                peer.connecting_to_live(Id20::default(), peers, ConnectionKind::Tcp);
                peer.handshake_encryption(handshake(encrypted), peers);
            }
            peers.connection_closed(peer, at, matches!(ends, Ends::Failed), false);
            encrypted
        })
        .unwrap()
}

// The peer at `addr` completed an encrypted handshake of ours before, so
// the next connection to it tries one first.
fn remembered_encrypted(peers: &PeerStates, addr: SocketAddr) {
    peers.outgoing_method_worked(addr.into(), true);
}

// When the peer is due again after a connection closed at `at`.
fn due_after(peers: &PeerStates, at: Instant) -> Instant {
    match peers.next_candidate(at) {
        NextCandidate::Due => at,
        NextCandidate::At(due) => due,
        NextCandidate::None => panic!("no candidate"),
    }
}

// libtorrent `bt_peer_connection::on_connected` and
// `peer_connection::fast_reconnect`: an encrypted handshake that fails
// leaves `pe_support` pointing at plaintext, and the next connection
// tries it at once, not held by the wait to reconnect. A plaintext one
// that fails waits as any failure does, and points back at encryption.
#[tokio::test(start_paused = true)]
async fn a_failed_encrypted_handshake_is_followed_at_once_by_a_plaintext_one() {
    let peers = make_peer_states();
    let a = peer_addr(1);
    peers.add_peer(a, PeerSourceFlag::Tracker);
    remembered_encrypted(&peers, a);
    let t0 = Instant::now();

    assert!(attempt_at(&peers, a, t0, Ends::Failed));
    assert_eq!(peers.next_candidate(t0), NextCandidate::Due);
    assert!(!attempt_at(&peers, a, t0, Ends::Failed));
    assert_eq!(
        peers.next_candidate(t0),
        NextCandidate::At(t0 + reconnect_wait(2))
    );
    assert!(attempt_at(
        &peers,
        a,
        t0 + reconnect_wait(2),
        Ends::Completed
    ));
}

// Over a link that tries the plain handshake first (an I2P stream), the
// fallback is reversed: a plain handshake that fails is followed at once by
// an encrypted one, and an encrypted one that fails waits as any failure
// does. libtorrent tries encryption first by `pe_support` over every link
// but SSL (`bt_peer_connection::on_connected`).
#[tokio::test(start_paused = true)]
async fn over_a_plain_first_link_a_failed_plain_handshake_is_followed_at_once_by_an_encrypted_one()
{
    let peers = make_peer_states();
    let a = peer_addr(1);
    peers.add_peer(a, PeerSourceFlag::Tracker);
    let t0 = Instant::now();
    let failed = |at| {
        peers
            .with_peer_mut(a.into(), "test", |peer| {
                peer.connect_if_due(at, &peers).expect("a due candidate");
                let encrypted = peer.encrypt_outgoing(false, true);
                peers.connection_closed(peer, at, true, false);
                encrypted
            })
            .unwrap()
    };

    assert!(!failed(t0));
    assert_eq!(peers.next_candidate(t0), NextCandidate::Due);
    assert!(failed(t0));
    assert_eq!(
        peers.next_candidate(t0),
        NextCandidate::At(t0 + reconnect_wait(2))
    );
}

// libtorrent `peer_list::compare_peer` puts the fewest failures first,
// then the connection that closed longest ago, a peer never connected
// to first of all. An encrypted handshake the peer closes counts no
// failure (`peer_connection::disconnect` at `normal`; see
// `crate::Error::is_failure`) and its close is dated back
// (`peer_connection::fast_reconnect`), so in a session past its first
// 180 seconds the plaintext connection that follows comes before every
// candidate that failed, behind only those never connected to, and is
// made. One the peer answers with no verification constant counts
// (`peer_error`) and goes behind every candidate that did not fail.
// Peers that tie on all that, all named by a tracker, go by BEP 40 rank.
#[tokio::test(start_paused = true)]
async fn an_encrypted_handshake_the_peer_closed_is_retried_plain_before_failed_candidates() {
    use crate::mse::MseError;
    let peers = make_peer_states();
    let t0 = Instant::now() + Duration::from_secs(3600);
    let fresh: Vec<_> = (10..13).map(peer_addr).collect();
    let failed: Vec<_> = (20..30).map(peer_addr).collect();
    let (closed, unsynced) = (peer_addr(1), peer_addr(2));
    for &addr in &failed {
        peers.add_peer(addr, PeerSourceFlag::Tracker);
        fail_at(&peers, addr, t0 - Duration::from_secs(600));
    }
    for &addr in fresh.iter().chain([&closed, &unsynced]) {
        peers.add_peer(addr, PeerSourceFlag::Tracker);
    }
    remembered_encrypted(&peers, closed);
    remembered_encrypted(&peers, unsynced);
    let ended = |addr, error: crate::Error| {
        peers
            .with_peer_mut(addr, "test", |peer| {
                peer.connect_if_due(t0, &peers).expect("a due candidate");
                assert!(peer.encrypt_outgoing(false, false));
                peers.connection_closed(peer, t0, error.is_failure(), false);
            })
            .unwrap()
    };
    ended(
        closed.into(),
        MseError::Closed {
            stage: "reading the peer's public key",
            source: None,
        }
        .into(),
    );
    ended(
        unsynced.into(),
        MseError::NotSynchronised {
            stage: "looking for the peer's verification constant",
        }
        .into(),
    );

    let mut order = Vec::new();
    while let Some((addr, ..)) = peers.connect_next(t0) {
        order.push(addr.addr().unwrap());
    }
    let expected: Vec<_> = by_peer_rank(&peers, fresh)
        .into_iter()
        .chain([closed])
        .chain(by_peer_rank(&peers, failed))
        .chain([unsynced])
        .collect();
    assert_eq!(order, expected);

    peers
        .with_peer_mut(closed.into(), "test", |peer| {
            assert!(!peer.encrypt_outgoing(false, false));
            peer.connecting_to_live(Id20::default(), &peers, ConnectionKind::Tcp);
            peer.handshake_encryption(Encryption::None, &peers);
        })
        .unwrap();
    assert_eq!(state_of(&peers, closed), Some("live"));
}

// Every candidate due at `at`, in the order the list hands them out.
fn connect_order_at(peers: &PeerStates, at: Instant) -> Vec<SocketAddr> {
    std::iter::from_fn(|| peers.connect_next(at).and_then(|(addr, ..)| addr.addr())).collect()
}

// `addrs` as candidates that tie on failures, locality, last close and
// seeding are handed out: highest source rank, then highest BEP 40 rank.
fn by_source_then_peer_rank(
    peers: &PeerStates,
    mut addrs: Vec<(SocketAddr, PeerSourceFlag)>,
) -> Vec<SocketAddr> {
    addrs.sort_by_key(|(addr, source)| {
        (
            Reverse(connect_order::source_rank((*source).into())),
            Reverse(peers.connect_order.now().peer_rank(*addr)),
            *addr,
        )
    });
    addrs.into_iter().map(|(addr, _)| addr).collect()
}

// The peers of the connect-order cases: a peer named by the DHT whose
// encrypted handshake we closed at `closed_at` (its plaintext retry is
// due at once, `peer_connection::fast_reconnect`), and never-tried
// peers named by a tracker, by PEX, and by the DHT. Returns the retry
// peer and the never-tried ones with their sources.
fn retry_among_never_tried(
    peers: &PeerStates,
    closed_at: Instant,
) -> (SocketAddr, Vec<(SocketAddr, PeerSourceFlag)>) {
    let retry = peer_addr(1);
    peers.add_peer(retry, PeerSourceFlag::Dht);
    remembered_encrypted(peers, retry);
    assert!(attempt_at(peers, retry, closed_at, Ends::Closed));
    let never_tried: Vec<_> = (10..12)
        .map(|i| (peer_addr(i), PeerSourceFlag::Tracker))
        .chain((20..22).map(|i| (peer_addr(i), PeerSourceFlag::Pex)))
        .chain((30..38).map(|i| (peer_addr(i), PeerSourceFlag::Dht)))
        .collect();
    for &(addr, source) in &never_tried {
        peers.add_peer(addr, source);
    }
    (retry, never_tried)
}

// libtorrent `peer_connection::fast_reconnect` dates the close of an
// encrypted handshake back 180 seconds, to 0 while the session is
// younger than that, which is a never-tried peer's `last_connected`:
// `peer_list::compare_peer` then ties the retry with every never-tried
// peer and goes on to source rank, then BEP 40 rank. Here the retry,
// named by the DHT, follows the tracker's peers, comes before PEX's,
// and falls among the DHT's by rank, behind some and ahead of others.
#[tokio::test(start_paused = true)]
async fn in_a_young_session_a_plain_retry_ranks_with_never_tried_peers_by_source_then_peer_rank() {
    let start = Instant::now();
    let peers = peer_states_started_at(start);
    let t0 = start + Duration::from_secs(179);
    let (retry, never_tried) = retry_among_never_tried(&peers, t0);

    let order = connect_order_at(&peers, t0);
    let mut all = never_tried.clone();
    all.push((retry, PeerSourceFlag::Dht));
    assert_eq!(order, by_source_then_peer_rank(&peers, all));

    let at = order.iter().position(|a| *a == retry).unwrap();
    let dht: Vec<_> = order[at - 1..=at + 1]
        .iter()
        .map(|a| never_tried.iter().find(|(n, _)| n == a).map(|(_, s)| *s))
        .collect();
    assert_eq!(
        dht,
        [Some(PeerSourceFlag::Dht), None, Some(PeerSourceFlag::Dht)],
        "the retry falls between two of the DHT's peers: {order:?}"
    );
    assert!(
        at > 2,
        "behind the tracker's peers and at least one DHT one"
    );
}

// Once the session is 180 seconds old the date-back leaves the retry a
// close of its own, after every never-tried peer's 0: those all go
// first, whatever named them.
#[tokio::test(start_paused = true)]
async fn in_a_session_past_180_seconds_never_tried_peers_go_before_a_plain_retry() {
    let start = Instant::now();
    let peers = peer_states_started_at(start);
    let t0 = start + Duration::from_secs(180);
    let (retry, never_tried) = retry_among_never_tried(&peers, t0);

    let order = connect_order_at(&peers, t0);
    let mut expected = by_source_then_peer_rank(&peers, never_tried);
    expected.push(retry);
    assert_eq!(order, expected);
}

// `peer_list::compare_peer` puts the fewest failures first, before
// locality, source or rank: a tracker's peer that failed once goes
// behind a never-tried peer PEX named.
#[tokio::test(start_paused = true)]
async fn fewer_failures_go_first_whatever_the_source() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let (failed, fresh) = (peer_addr(1), peer_addr(2));
    peers.add_peer(failed, PeerSourceFlag::Tracker);
    fail_at(&peers, failed, t0);
    peers.add_peer(fresh, PeerSourceFlag::Pex);

    let due = t0 + reconnect_wait(1);
    assert_eq!(connect_order_at(&peers, due), [fresh, failed]);
}

// `peer_list::compare_peer`: with failures equal, a peer on a local
// network goes first, before source rank.
#[tokio::test(start_paused = true)]
async fn a_local_peer_goes_before_a_global_one_whatever_the_source() {
    let peers = make_peer_states();
    let global: SocketAddr = "203.0.113.5:6881".parse().unwrap();
    let local = peer_addr(1);
    peers.add_peer(global, PeerSourceFlag::Tracker);
    peers.add_peer(local, PeerSourceFlag::Pex);

    assert_eq!(connect_order_at(&peers, Instant::now()), [local, global]);
}

// `peer_list::compare_peer`: while we are finished, a peer PEX flagged
// a seed (`torrent_peer::maybe_upload_only`) goes behind one it did
// not, ahead of source and BEP 40 rank; while we are not, the flag
// counts nothing. A connection to the peer clears the flag
// (`peer_list::set_connection`).
#[tokio::test(start_paused = true)]
async fn while_finished_a_peer_flagged_a_seed_goes_behind_one_not_flagged() {
    use crate::peer_protocol::extended::ut_pex::PEX_SEED;
    let t0 = Instant::now();
    let setup = |finished: bool| {
        let peers = peer_states_started_at(t0);
        let pair = by_peer_rank(&peers, vec![peer_addr(1), peer_addr(2)]);
        let (higher, lower) = (pair[0], pair[1]);
        for addr in [higher, lower] {
            peers.add_peer(addr, PeerSourceFlag::Pex);
        }
        peers.pex_flags(higher, PEX_SEED);
        peers.set_finished(finished);
        (peers, higher, lower)
    };

    let (peers, higher, lower) = setup(true);
    assert_eq!(connect_order_at(&peers, t0), [lower, higher]);

    let (peers, higher, lower) = setup(false);
    assert_eq!(connect_order_at(&peers, t0), [higher, lower]);

    // Connected once, the flag is gone: the higher rank goes first
    // again, both having closed at the same second.
    let (peers, higher, lower) = setup(true);
    for addr in [higher, lower] {
        assert!(!attempt_at(&peers, addr, t0, Ends::Completed));
    }
    let due = t0 + MIN_RECONNECT_TIME;
    assert_eq!(connect_order_at(&peers, due), [higher, lower]);
}

// libtorrent `peer_list::update_peer` sets `maybe_upload_only` only
// while there is no connection to the peer.
#[tokio::test(start_paused = true)]
async fn a_seed_flag_for_a_connected_peer_is_ignored() {
    use crate::peer_protocol::extended::ut_pex::PEX_SEED;
    let t0 = Instant::now();
    let peers = peer_states_started_at(t0);
    let pair = by_peer_rank(&peers, vec![peer_addr(1), peer_addr(2)]);
    let (higher, lower) = (pair[0], pair[1]);
    for addr in [higher, lower] {
        peers.add_peer(addr, PeerSourceFlag::Pex);
    }
    peers.set_finished(true);
    peers
        .with_peer_mut(higher.into(), "test", |peer| {
            peer.connect_if_due(t0, &peers).expect("a due candidate");
            peer.pex_flags(PEX_SEED, &peers);
            peers.connection_closed(peer, t0, false, true);
        })
        .unwrap();
    peers
        .with_peer_mut(lower.into(), "test", |peer| {
            peer.connect_if_due(t0, &peers).expect("a due candidate");
            peers.connection_closed(peer, t0, false, true);
        })
        .unwrap();

    let due = t0 + MIN_RECONNECT_TIME;
    assert_eq!(connect_order_at(&peers, due), [higher, lower]);
}

// libtorrent `torrent_peer::pe_support` starts false: a peer no PEX
// message flagged is tried plain first, and once that fails, encrypted
// (`bt_peer_connection::on_connected` flips it on every try).
#[tokio::test(start_paused = true)]
async fn a_new_peer_is_tried_plain_first_then_encrypted() {
    let peers = make_peer_states();
    let a = peer_addr(1);
    peers.add_peer(a, PeerSourceFlag::Tracker);
    let t0 = Instant::now();

    assert!(!attempt_at(&peers, a, t0, Ends::Failed));
    let t1 = due_after(&peers, t0);
    assert_eq!(t1, t0 + reconnect_wait(1), "a plain failure waits");
    assert!(attempt_at(&peers, a, t1, Ends::Failed));
    assert_eq!(due_after(&peers, t1), t1, "the plain retry follows at once");
    assert!(!attempt_at(&peers, a, t1, Ends::Completed));
}

// Under Prefer a peer with no handshake completed is tried encrypted first;
// a plain-only peer that does not complete it is tried plain at once, and
// once that completes the next connection is plain first, as under Allow.
#[tokio::test(start_paused = true)]
async fn under_prefer_a_new_peer_is_tried_encrypted_first_then_plain_at_once() {
    let peers = make_peer_states();
    let a = peer_addr(1);
    peers.add_peer(a, PeerSourceFlag::Tracker);
    let t0 = Instant::now();

    assert!(attempt_under(&peers, a, t0, Ends::Failed, true));
    assert_eq!(due_after(&peers, t0), t0, "the plain retry follows at once");
    assert!(!attempt_under(&peers, a, t0, Ends::Completed, true));
    let t1 = due_after(&peers, t0);
    assert!(t1 > t0);
    assert!(!attempt_under(&peers, a, t1, Ends::Completed, true));

    // A peer that completed an encrypted handshake stays encrypted first.
    let b = peer_addr(2);
    peers.add_peer(b, PeerSourceFlag::Tracker);
    assert!(attempt_under(&peers, b, t1, Ends::Completed, true));
    let t2 = due_after(&peers, t1);
    assert!(attempt_under(&peers, b, t2, Ends::Completed, true));
}

// libtorrent `bt_peer_connection::on_receive_impl` and
// `on_receive_handshake` set `pe_support` to the method that completed:
// the next connection tries it again.
#[tokio::test(start_paused = true)]
async fn a_peer_is_tried_again_with_the_handshake_it_last_completed() {
    let peers = make_peer_states();
    let plain = peer_addr(1);
    let t0 = Instant::now();
    peers.add_peer(plain, PeerSourceFlag::Tracker);
    assert!(!attempt_at(&peers, plain, t0, Ends::Completed));
    let t1 = due_after(&peers, t0);
    assert!(t1 > t0);
    assert!(!attempt_at(&peers, plain, t1, Ends::Completed));

    let peers = make_peer_states();
    let encrypted = peer_addr(2);
    peers.add_peer(encrypted, PeerSourceFlag::Tracker);
    assert!(!attempt_at(&peers, encrypted, t0, Ends::Failed));
    let t1 = due_after(&peers, t0);
    assert!(attempt_at(&peers, encrypted, t1, Ends::Completed));
    let t2 = due_after(&peers, t1);
    assert!(attempt_at(&peers, encrypted, t2, Ends::Completed));
}

// libtorrent `bt_peer_connection::on_receive_impl` sets `pe_support`
// back once the encryption handshake is done, before the peer answers
// ours: a connection that ends between the two is tried encrypted again.
#[tokio::test(start_paused = true)]
async fn an_encryption_handshake_that_completed_points_the_peer_back_at_it() {
    let peers = make_peer_states();
    let a = peer_addr(1);
    peers.add_peer(a, PeerSourceFlag::Tracker);
    remembered_encrypted(&peers, a);
    let t0 = Instant::now();
    peers
        .with_peer_mut(a.into(), "test", |peer| {
            peer.connect_if_due(t0, &peers).expect("a due candidate");
            assert!(peer.encrypt_outgoing(false, false));
            peer.outgoing_method_worked(true);
            peers.connection_closed(peer, t0, true, false);
        })
        .unwrap();
    let t1 = due_after(&peers, t0);
    assert!(attempt_at(&peers, a, t1, Ends::Completed));
}

// libtorrent `peer_connection::fast_reconnect` takes effect while
// `torrent_peer::fast_reconnects` is under two: a third encrypted
// handshake that does not complete waits like any other close.
#[tokio::test(start_paused = true)]
async fn only_two_connections_follow_an_encrypted_handshake_at_once() {
    let peers = make_peer_states();
    let a = peer_addr(1);
    peers.add_peer(a, PeerSourceFlag::Tracker);
    remembered_encrypted(&peers, a);
    let mut at = Instant::now();
    for at_once in [true, true, false] {
        assert!(attempt_at(&peers, a, at, Ends::Closed));
        let due = due_after(&peers, at);
        assert_eq!(due == at, at_once, "{due:?} after {at:?}");
        at = due;
        // The plaintext one in between, closed too, waits.
        assert!(!attempt_at(&peers, a, at, Ends::Closed));
        assert_eq!(due_after(&peers, at), at + MIN_RECONNECT_TIME);
        at += MIN_RECONNECT_TIME;
    }
}

// libtorrent `bt_peer_connection::on_connected` reads and flips
// `pe_support` under `pe_enabled` alone: where encryption is required
// nothing asks, so a failed connection neither toggles the peer's
// method nor is followed at once.
#[tokio::test(start_paused = true)]
async fn a_connection_that_asks_nothing_toggles_nothing() {
    let peers = make_peer_states();
    let a = peer_addr(1);
    peers.add_peer(a, PeerSourceFlag::Tracker);
    let t0 = Instant::now();
    fail_at(&peers, a, t0);
    fail_at(&peers, a, t0 + reconnect_wait(1));
    assert_eq!(
        peers.next_candidate(t0 + reconnect_wait(1)),
        NextCandidate::At(t0 + reconnect_wait(1) + reconnect_wait(2))
    );
    let tried = peers.with_peer_mut(a.into(), "test", |peer| peer.encrypt_outgoing(false, false));
    assert_eq!(tried, Some(false), "still plain first, as a new peer");
}

// libtorrent `peer_list::insert_peer` sets `pe_support` on a PEX
// `pex_encryption` flag for a peer it inserts; `update_peer` leaves a
// known peer's alone, so a peer a tracker named first stays plain first.
#[tokio::test(start_paused = true)]
async fn a_pex_encryption_flag_points_only_a_new_peer_at_encryption() {
    use crate::peer_protocol::extended::ut_pex::{PEX_ENCRYPTION, PEX_SEED};
    let peers = make_peer_states();
    let (named, unflagged, known) = (peer_addr(1), peer_addr(2), peer_addr(3));
    peers.add_peer(known, PeerSourceFlag::Tracker);
    for (addr, flags) in [
        (named, PEX_ENCRYPTION),
        (unflagged, PEX_SEED),
        (known, PEX_ENCRYPTION),
    ] {
        assert!(!peers.add_pex_peer(addr, flags, false));
    }

    let t0 = Instant::now();
    assert!(attempt_at(&peers, named, t0, Ends::Completed));
    assert!(!attempt_at(&peers, unflagged, t0, Ends::Completed));
    assert!(!attempt_at(&peers, known, t0, Ends::Completed));
}

// Where the torrent's connections are plain only, a peer PEX names as
// reached encrypted is not taken, so never dialled; one it names without
// the flag is, and a peer already known stays, flag or not.
#[tokio::test(start_paused = true)]
async fn a_plain_only_torrent_takes_no_new_peer_pex_flags_encrypted() {
    use crate::peer_protocol::extended::ut_pex::PEX_ENCRYPTION;
    let peers = make_peer_states();
    let (encrypted, plain, known) = (peer_addr(1), peer_addr(2), peer_addr(3));
    peers.add_peer(known, PeerSourceFlag::Tracker);

    assert!(peers.add_pex_peer(encrypted, PEX_ENCRYPTION, true));
    assert!(!peers.add_pex_peer(plain, 0, true));
    assert!(!peers.add_pex_peer(known, PEX_ENCRYPTION, true));

    assert_eq!(state_of(&peers, encrypted), None);
    let order = connect_order_at(&peers, Instant::now());
    assert_eq!(order.len(), 2);
    assert!(
        order.contains(&plain) && order.contains(&known),
        "{order:?}"
    );
}

// libtorrent `ut_pex_plugin::tick` flags `pex_encryption` for a peer
// whose connection is encrypted (`bt_peer_connection::supports_encryption`).
#[tokio::test(start_paused = true)]
async fn our_pex_flags_a_peer_whose_connection_is_encrypted() {
    use crate::peer_protocol::extended::ut_pex::PEX_ENCRYPTION;
    let peers = make_peer_states();
    let (encrypted, plain) = (peer_addr(1), peer_addr(2));
    let now = Instant::now();
    for (addr, encrypt) in [(encrypted, true), (plain, false)] {
        peers.add_peer(addr, PeerSourceFlag::Tracker);
        peers.with_peer_mut(addr.into(), "test", |peer| {
            peer.connect_if_due(now, &peers).expect("a due candidate");
            peer.connecting_to_live(Id20::default(), &peers, ConnectionKind::Tcp);
            peer.handshake_encryption(handshake(encrypt), &peers);
        });
    }

    let listed = peers.pex_listed();
    assert_eq!(listed[&encrypted] & PEX_ENCRYPTION, PEX_ENCRYPTION);
    assert_eq!(listed[&plain] & PEX_ENCRYPTION, 0);
}

// libtorrent `bt_peer_connection::init_bt_handshake` marks a connection
// encrypted whichever side opened it; both writes of `pe_support`
// (`on_receive_handshake`, `on_receive_impl`) are `is_outgoing()`, so a
// handshake the peer opened leaves which one ours try alone: plain first,
// as for any new peer.
#[tokio::test(start_paused = true)]
async fn a_handshake_the_peer_opened_leaves_which_one_ours_try_alone() {
    use crate::peer_protocol::extended::ut_pex::PEX_ENCRYPTION;
    let peers = make_peer_states();
    let mut ends = Vec::new();
    for (addr, encrypted, flag) in [
        ("10.0.0.1:6881", true, PEX_ENCRYPTION),
        ("10.0.0.2:6881", false, 0),
    ] {
        let (addr, rx) = add_live_peer(&peers, addr);
        ends.push(rx);
        peers.handshake_encryption(addr.into(), handshake(encrypted));
        let advertised = peers.with_live(addr.into(), |live| live.advertised_pex_flags());
        assert_eq!(advertised.unwrap() & PEX_ENCRYPTION, flag);

        peers.with_peer_mut(addr.into(), "test", |peer| {
            peers.connection_closed(peer, Instant::now(), false, false)
        });
        assert!(!peers.encrypt_outgoing(addr.into(), false, false), "{addr}");
    }
}

// libtorrent `torrent::write_resume_data`: the saved list holds the
// peers we can connect to that did not fail their last connection and
// sent no bad data, those we were connected to first; a peer at a
// banned address is saved as its ban.
#[test]
fn the_saved_peers_are_the_connectable_trusted_ones_those_connected_to_first() {
    let peers = make_peer_states();
    let t0 = Instant::now();
    let connecting = peer_addr(1);
    peers.add_peer(connecting, PeerSourceFlag::Tracker);
    let (_, _connecting_rx, _connecting_tx, _) = peers.connect_next(t0).unwrap();
    let never = peer_addr(2);
    peers.add_peer(never, PeerSourceFlag::Tracker);
    let failed = peer_addr(3);
    peers.add_peer(failed, PeerSourceFlag::Tracker);
    fail_at(&peers, failed, t0);
    let distrusted = peer_addr(4);
    peers.add_peer(distrusted, PeerSourceFlag::Tracker);
    peers
        .with_peer_mut(distrusted.into(), "test", |p| p.piece_failed(false, &peers))
        .unwrap();
    // Connected to us: we know no address to connect to it at.
    let (_, _incoming_rx) = add_live_peer(&peers, "10.0.0.5:50000");
    let banned = peer_addr(6);
    peers.add_peer(banned, PeerSourceFlag::Tracker);
    peers.ban(banned.ip());

    assert_eq!(
        peers.resume_peers(),
        ResumePeers {
            peers: vec![connecting, never],
            banned: vec![crate::Ban::Address(banned.ip())],
            found: Vec::new(),
        }
    );
    // The list a pause leaves saves the same.
    assert_eq!(
        peers.idle_list().resume_peers().banned,
        vec![crate::Ban::Address(banned.ip())]
    );
}

// libtorrent `torrent::write_resume_data`: every peer we were connected
// to is saved, and those we never were fill the list to a hundred.
#[test]
fn peers_never_connected_to_fill_the_saved_list_to_a_hundred() {
    let peers = make_peer_states();
    let connecting = peer_addr(0);
    peers.add_peer(connecting, PeerSourceFlag::Tracker);
    let (_, _rx, _tx, _) = peers.connect_next(Instant::now()).unwrap();
    for i in 1..=150 {
        peers.add_peer(peer_addr(i), PeerSourceFlag::Tracker);
    }
    let saved = peers.resume_peers().peers;
    assert_eq!(saved.len(), RESUME_PEERS);
    assert_eq!(saved[0], connecting);
    let distinct: HashSet<_> = saved.iter().collect();
    assert_eq!(distinct.len(), RESUME_PEERS);
}

// The peers never connected to that a saved list picked are picked again
// while each is still listed and still never connected to: a list that did
// not change saves the same peers, here and in the list a pause leaves. A
// pick that connected, or left the list, gives its room to another, picked
// at random; the others stay.
#[test]
fn the_peers_picked_to_save_stay_picked_while_nothing_changes() {
    let peers = make_peer_states();
    for i in 1..=150 {
        peers.add_peer(peer_addr(i), PeerSourceFlag::Tracker);
    }
    let set = |saved: &[SocketAddr]| saved.iter().copied().collect::<HashSet<_>>();
    let first = set(&peers.resume_peers().peers);
    assert_eq!(first.len(), RESUME_PEERS);
    assert_eq!(set(&peers.resume_peers().peers), first);
    assert_eq!(set(&peers.idle_list().resume_peers().peers), first);

    // One pick connects: it is saved as one we were connected to, which
    // takes the room it held, and the other picks stay.
    let connected = *first.iter().next().unwrap();
    let _connection = peers
        .with_peer_mut(connected.into(), "test", |peer| {
            peer.connect_if_due(Instant::now(), &peers)
                .expect("a due candidate")
        })
        .unwrap();
    let saved = peers.resume_peers().peers;
    assert_eq!(saved[0], connected);
    let second = set(&saved);
    assert_eq!(second, first);

    // One pick leaves the list: its room goes to a peer not picked before,
    // and every other pick stays.
    let left = *second.iter().find(|addr| **addr != connected).unwrap();
    peers.drop_peer(left.into());
    let third = set(&peers.resume_peers().peers);
    assert_eq!(third.len(), RESUME_PEERS);
    assert!(!third.contains(&left));
    let mut stayed = second.clone();
    stayed.remove(&left);
    assert!(stayed.is_subset(&third));
    assert_eq!(third.difference(&second).count(), 1);
}

// libtorrent `torrent::read_resume_data` bans each saved address with
// `peer_list::ban_peer`: the list a restart is founded on refuses a peer
// there on any port, named or connecting to us.
#[test]
fn a_saved_ban_refuses_the_peer() {
    let banned = peer_addr(1);
    let peers = PeerStates::founded_on(
        PeerList::resumed([], &[], [crate::Ban::Address(banned.ip())]),
        Default::default(),
        u32::try_from(TOTAL_PIECES).unwrap(),
    );
    assert!(peers.is_address_banned(banned.ip()));
    peers.add_peer(banned, PeerSourceFlag::ResumeData);
    assert_eq!(state_of(&peers, banned), None);
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    assert_eq!(
        peers
            .add_incoming(
                crate::peer_handle::PeerHandle::from(at_port(banned, 50000)),
                Id20::default(),
                tx,
                ConnectionKind::Tcp,
                OUR_PORT
            )
            .err(),
        Some(IncomingRefused::Banned)
    );
    assert_eq!(
        peers.resume_peers().banned,
        vec![crate::Ban::Address(banned.ip())]
    );
}

// The connect loop waits on dials to swarm peers under way: a web seed's
// connection is none of them, though it counts as connecting. A dial that
// ends, live or not, wakes the loop to look again.
#[test]
fn a_dial_that_ends_wakes_the_connect_loop_and_a_web_seed_is_no_dial() {
    use futures::FutureExt;
    let peers = make_peer_states();
    let seed = PeerHandle::WebSeed(1);
    peers.admit_web_seed(seed).unwrap();
    assert_eq!(peers.stats().connecting, 1);
    assert_eq!(peers.dialling(), 0, "a web seed is no dial");

    let addr = peer_addr(1);
    peers.add_peer(addr, PeerSourceFlag::Tracker);
    let (dialled, _rx, _tx, _) = peers.connect_next(Instant::now()).unwrap();
    assert_eq!(dialled, crate::peer_handle::PeerHandle::from(addr));
    assert_eq!(peers.dialling(), 1);
    // What woke the loop before the dial ended is taken first.
    let _ = peers.candidates_changed().now_or_never();
    assert!(peers.candidates_changed().now_or_never().is_none());

    peers
        .with_peer_mut(addr.into(), "test", |peer| {
            peer.take_state(&peers);
        })
        .unwrap();
    assert_eq!(peers.dialling(), 0);
    assert!(
        peers.candidates_changed().now_or_never().is_some(),
        "the dial's end wakes the connect loop"
    );
}

// A peer on I2P that closes our connection before its BitTorrent handshake
// counts a failure, so the next dial waits the longer reconnect time a
// failure starts; a peer at an address closing the same way does not, as
// libtorrent's `normal` close does not. A close once the handshake is in
// counts no failure on either.
#[test]
fn a_peer_on_i2p_that_closes_before_its_handshake_fails() {
    use crate::torrent_state::peer::Close;
    let i2p = crate::type_aliases::PeerHandle::I2p(crate::peer_handle::BookKey::new(0, 0));
    let ip: crate::type_aliases::PeerHandle = peer_addr(1).into();
    let before = crate::Error::PeerDisconnectedReadingHandshake;
    let after = crate::Error::PeerDisconnected;
    assert!(Close::of(false, Some(&before), i2p).failed());
    assert!(!Close::of(false, Some(&before), ip).failed());
    assert!(!Close::of(false, Some(&after), i2p).failed());
    assert!(!Close::of(false, Some(&after), ip).failed());
    // The run's end lets it go whatever the error.
    assert!(!Close::of(true, None, i2p).failed());
}

// The faults of our own I2P router and of the route to it, one of each
// kind, as a dial ends in them.
fn own_i2p_faults() -> Vec<crate::Error> {
    use weaver_tunnel::i2p::session::{
        Fault, Lost, NoSessionCause, RouterFault, SamResult, Table, Unreached,
    };
    use weaver_tunnel::pipe::{DialError, Skip, TimedOut};
    [
        Fault::Unreached(Unreached::NoTunnels),
        Fault::NotReady,
        Fault::NoSession(NoSessionCause::Ended),
        Fault::Lost(Lost::Closed),
        Fault::Busy(Table::Sessions),
        Fault::Settings,
        Fault::Random,
        Fault::DatagramTooLarge { max: 1 },
        Fault::Router(RouterFault::Sam(SamResult::I2pError)),
    ]
    .into_iter()
    .map(DialError::I2p)
    .chain([
        DialError::Skipped(Skip::LegRevoked),
        DialError::SessionBudget,
        DialError::Egress(std::io::ErrorKind::NetworkUnreachable.into()),
        DialError::Timeout {
            stage: TimedOut::Preparation { member: 1 },
        },
    ])
    .map(crate::Error::I2pConnect)
    .collect()
}

// Peers on I2P, one for each of `count`, that a tracker named.
fn i2p_peers(count: usize) -> (PeerStates, Vec<PeerHandle>) {
    let book = Arc::new(crate::peer_book::PeerBook::new(1024));
    let peers = make_peer_states()
        .on_networks(crate::session::Networks::I2P)
        .in_book(Arc::clone(&book));
    let handles: Vec<_> = (0..u32::try_from(count).unwrap())
        .map(|i| book.intern(i2p_endpoint(i)).unwrap())
        .collect();
    for &peer in &handles {
        peers.add_peer(peer, PeerSourceFlag::Tracker);
    }
    (peers, handles)
}

// A dial of `peer`, due at `at`, ends in `error` then, as a dial's end
// settles it.
fn dial_ends(peers: &PeerStates, peer: PeerHandle, at: Instant, error: &crate::Error) {
    use crate::torrent_state::peer::Close;
    peers
        .with_peer_mut(peer, "test", |entry| {
            entry.connect_if_due(at, peers).expect("a due candidate");
            let close = Close::of(false, Some(error), peer);
            let needed = entry.connection_closing(at, close, false, peers);
            entry.settle_closed(needed, peers);
        })
        .unwrap();
}

// Whether `peer` may be dialled at `at`, and its failures in a row.
fn standing_at(peers: &PeerStates, peer: PeerHandle, at: Instant) -> (bool, u32) {
    peers
        .with_peer(peer, |entry| (entry.is_due(at), entry.failcount()))
        .unwrap()
}

// A dial our own I2P router or route failed leaves the peer's failures as
// they were, and the peer waits one reconnect time like after any close.
#[tokio::test(start_paused = true)]
async fn a_fault_of_our_own_i2p_side_is_no_failure_of_the_peer() {
    let faults = own_i2p_faults();
    let (peers, handles) = i2p_peers(faults.len());
    let t0 = Instant::now();
    for (&peer, fault) in handles.iter().zip(&faults) {
        assert!(!fault.is_dial_failure(), "{fault}");
        dial_ends(&peers, peer, t0, fault);
        let due = t0 + MIN_RECONNECT_TIME;
        assert_eq!(
            standing_at(&peers, peer, due - Duration::from_millis(1)),
            (false, 0),
            "{fault}"
        );
        assert_eq!(standing_at(&peers, peer, due), (true, 0), "{fault}");
    }
}

// A dial the destination or its name failed counts, and the next waits the
// longer time.
#[tokio::test(start_paused = true)]
async fn a_fault_of_the_far_side_on_i2p_is_the_peers_failure() {
    use weaver_tunnel::i2p::session::{Fault, Missed, NameFault, Refusal, Unreached};
    use weaver_tunnel::pipe::DialError;
    let faults = [
        Fault::Unreached(Unreached::NotFound),
        Fault::Unreached(Unreached::NoReply),
        Fault::Unreached(Unreached::Refused(Refusal::Expired)),
        Fault::Unreached(Unreached::Unanswered),
        Fault::Unreached(Unreached::Session),
        Fault::Unreached(Unreached::Recently(Missed::NoReply)),
        Fault::Name(NameFault::Unknown),
    ]
    .map(|fault| crate::Error::I2pConnect(DialError::I2p(fault)));
    let (peers, handles) = i2p_peers(faults.len());
    let t0 = Instant::now();
    for (&peer, fault) in handles.iter().zip(&faults) {
        assert!(fault.is_dial_failure(), "{fault}");
        dial_ends(&peers, peer, t0, fault);
        let due = t0 + reconnect_wait(1);
        assert_eq!(
            standing_at(&peers, peer, due - Duration::from_millis(1)),
            (false, 1),
            "{fault}"
        );
        assert_eq!(standing_at(&peers, peer, due), (true, 1), "{fault}");
    }
}

// As many own-side faults in a row as failures that end a candidacy leave
// the peer a candidate; as many far-side ones end it.
#[tokio::test(start_paused = true)]
async fn our_own_i2p_faults_never_end_a_peers_candidacy() {
    use weaver_tunnel::i2p::session::{Fault, Unreached};
    use weaver_tunnel::pipe::DialError;
    let (peers, handles) = i2p_peers(2);
    let [ours, theirs] = handles[..] else {
        unreachable!("two peers")
    };
    let fault = |cause| crate::Error::I2pConnect(DialError::I2p(Fault::Unreached(cause)));
    let mut at = Instant::now();
    for _ in 0..MAX_FAILCOUNT {
        dial_ends(&peers, ours, at, &fault(Unreached::NoTunnels));
        dial_ends(&peers, theirs, at, &fault(Unreached::Unanswered));
        at += reconnect_wait(MAX_FAILCOUNT);
    }
    assert_eq!(standing_at(&peers, ours, at), (true, 0));
    assert_eq!(standing_at(&peers, theirs, at), (false, MAX_FAILCOUNT));
}
