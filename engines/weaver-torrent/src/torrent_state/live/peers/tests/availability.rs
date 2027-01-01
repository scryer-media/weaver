// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use super::*;
use crate::torrent_state::live::peer::pieces::Pieces;

#[test]
fn full_bitfield_counts_as_seeder_and_is_uncounted_on_disconnect() {
    let peers = make_peer_states();
    let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
    assert_eq!(live_seeders(&peers), (0, 0));

    peers
        .update_bitfield(addr.into(), empty_bitfield())
        .unwrap();
    assert_eq!(live_seeders(&peers), (0, 0));

    peers.update_bitfield(addr.into(), full_bitfield()).unwrap();
    assert_eq!(live_seeders(&peers), (1, 1));

    // Repeated updates must not double-count.
    peers.update_bitfield(addr.into(), full_bitfield()).unwrap();
    assert_eq!(live_seeders(&peers), (1, 1));

    peers.drop_peer(addr.into()).unwrap();
    assert_eq!(live_seeders(&peers), (0, 0));
}

#[test]
fn bitfield_completed_piece_by_piece_counts_as_seeder() {
    let peers = make_peer_states();
    let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
    peers
        .update_bitfield(addr.into(), empty_bitfield())
        .unwrap();

    for piece in 0..TOTAL_PIECES {
        peers
            .peer_has(
                addr.into(),
                self::piece(
                    u32::try_from(TOTAL_PIECES).unwrap(),
                    u32::try_from(piece).unwrap(),
                ),
            )
            .unwrap();
        let expected = u32::from(piece == TOTAL_PIECES - 1);
        assert_eq!(live_seeders(&peers), (expected, expected));
    }
}

#[test]
fn seeder_is_uncounted_when_peer_leaves_live_state() {
    let peers = make_peer_states();
    let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
    peers.update_bitfield(addr.into(), full_bitfield()).unwrap();
    assert_eq!(live_seeders(&peers), (1, 1));

    peers
        .with_peer_mut(addr.into(), "test", |peer| peer.set_not_needed(&peers))
        .unwrap();
    assert_eq!(live_seeders(&peers), (0, 0));
}

#[test]
fn seeders_are_counted_per_peer() {
    let peers = make_peer_states();
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    let (b, _rx_b) = add_live_peer(&peers, "127.0.0.2:1235");

    peers.update_bitfield(a.into(), full_bitfield()).unwrap();
    peers.update_bitfield(b.into(), empty_bitfield()).unwrap();
    assert_eq!(live_seeders(&peers), (1, 1));

    peers.update_bitfield(b.into(), full_bitfield()).unwrap();
    assert_eq!(live_seeders(&peers), (2, 2));

    peers.drop_peer(a.into()).unwrap();
    assert_eq!(live_seeders(&peers), (1, 1));
}

#[test]
fn a_steal_empties_the_victims_queue_of_the_stolen_piece() {
    use crate::core::constants::CHUNK_SIZE;
    use crate::core::lengths::Lengths;
    use crate::peer_protocol::Request;

    let lengths = Lengths::new(CHUNK_SIZE as u64 * 8, CHUNK_SIZE * 4).unwrap();
    let stolen = lengths.validate_piece_index(0).unwrap();
    let kept = lengths.validate_piece_index(1).unwrap();

    let peers = make_peer_states();
    let (victim, mut victim_rx) = add_live_peer(&peers, "127.0.0.1:1234");
    let (thief, _thief_rx) = add_live_peer(&peers, "127.0.0.2:1235");

    peers
        .with_live_mut(victim.into(), "test", |live| {
            for chunk in lengths.iter_chunk_infos(stolen).take(2) {
                assert!(live.add_inflight_request(chunk));
            }
            for chunk in lengths.iter_chunk_infos(kept).take(1) {
                assert!(live.add_inflight_request(chunk));
            }
        })
        .unwrap();

    peers.on_steal(victim.into(), thief.into(), stolen);

    let queued = peers
        .with_live(victim.into(), |live| {
            live.inflight_requests().copied().collect::<Vec<_>>()
        })
        .unwrap();
    assert!(
        queued.iter().all(|req| req.piece_index == kept),
        "{queued:?}"
    );
    assert_eq!(queued.len(), 1);

    let mut cancelled = Vec::new();
    while let Ok(msg) = victim_rx.try_recv() {
        match msg {
            WriterRequest::Message(Message::Cancel(Request { index, begin, .. })) => {
                cancelled.push((index, begin))
            }
            _ => panic!("unexpected writer request"),
        }
    }
    cancelled.sort();
    assert_eq!(cancelled, vec![(0, 0), (0, CHUNK_SIZE)]);
}

fn bitfield_of(pieces: &[usize]) -> BF {
    let mut bf = empty_bitfield();
    for &p in pieces {
        bf.set(p, true);
    }
    bf
}

fn availability(peers: &PeerStates) -> Vec<u32> {
    peers.availability.counts()
}

#[test]
fn availability_counts_every_live_peers_bitfield() {
    let peers = make_peer_states();
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    let (b, _rx_b) = add_live_peer(&peers, "127.0.0.2:1235");
    assert_eq!(availability(&peers), [0; TOTAL_PIECES]);

    peers.update_bitfield(a.into(), full_bitfield()).unwrap();
    peers
        .update_bitfield(b.into(), bitfield_of(&[0, 3]))
        .unwrap();
    assert_eq!(availability(&peers), [2, 1, 1, 2, 1, 1, 1, 1]);
}

#[test]
fn a_have_adds_the_piece_once() {
    let peers = make_peer_states();
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    peers.update_bitfield(a.into(), bitfield_of(&[0])).unwrap();

    peers
        .peer_has(a.into(), piece(u32::try_from(TOTAL_PIECES).unwrap(), 5))
        .unwrap();
    assert_eq!(availability(&peers), [1, 0, 0, 0, 0, 1, 0, 0]);

    // libtorrent incoming_have: a HAVE for a piece the peer has is ignored.
    peers
        .peer_has(a.into(), piece(u32::try_from(TOTAL_PIECES).unwrap(), 5))
        .unwrap();
    peers
        .peer_has(a.into(), piece(u32::try_from(TOTAL_PIECES).unwrap(), 0))
        .unwrap();
    assert_eq!(availability(&peers), [1, 0, 0, 0, 0, 1, 0, 0]);
}

#[test]
fn a_have_says_whether_it_told_us_anything() {
    let peers = make_peer_states();
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    let all_but_last: Vec<usize> = (0..TOTAL_PIECES - 1).collect();
    peers
        .update_bitfield(a.into(), bitfield_of(&all_but_last))
        .unwrap();

    let have = |index: usize| {
        peers.peer_has(
            a.into(),
            piece(
                u32::try_from(TOTAL_PIECES).unwrap(),
                u32::try_from(index).unwrap(),
            ),
        )
    };
    assert_eq!(have(0), Some(Have::Known));
    assert_eq!(have(TOTAL_PIECES - 1), Some(Have::Completed));
    assert_eq!(have(TOTAL_PIECES - 1), Some(Have::Known));

    let (b, _rx_b) = add_live_peer(&peers, "127.0.0.2:1235");
    peers.update_bitfield(b.into(), bitfield_of(&[])).unwrap();
    assert_eq!(
        peers.peer_has(b.into(), piece(u32::try_from(TOTAL_PIECES).unwrap(), 3)),
        Some(Have::Gained)
    );
}

#[test]
fn a_seed_counts_once_and_a_dont_have_breaks_it_into_pieces() {
    let peers = make_peer_states();
    let total = u32::try_from(TOTAL_PIECES).unwrap();
    let ranked = |peers: &PeerStates| {
        (0..total)
            .map(|i| peers.availability.ranked(piece(total, i)))
            .collect::<Vec<_>>()
    };
    let all = crate::chunk_tracker::Moved {
        pieces: Vec::new(),
        all: true,
    };
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    let (b, _rx_b) = add_live_peer(&peers, "127.0.0.2:1235");
    let (c, _rx_c) = add_live_peer(&peers, "127.0.0.3:1236");
    let (d, _rx_d) = add_live_peer(&peers, "127.0.0.4:1237");
    peers.update_bitfield(c.into(), bitfield_of(&[2])).unwrap();
    let all_but_last: Vec<usize> = (0..TOTAL_PIECES - 1).collect();
    peers
        .update_bitfield(b.into(), bitfield_of(&all_but_last))
        .unwrap();
    peers.availability.take_moved();

    // The first seed adds one to every piece's rank: the picker lays its
    // order out anew.
    peers.update_bitfield(a.into(), full_bitfield()).unwrap();
    assert_eq!(peers.availability.take_moved(), all);
    assert_eq!(availability(&peers), [2, 2, 3, 2, 2, 2, 2, 1]);
    assert_eq!(ranked(&peers), [2, 2, 3, 2, 2, 2, 2, 1]);

    // A peer that gains its last piece leaves the counts for the seed.
    assert_eq!(
        peers.peer_has(b.into(), piece(total, total - 1)),
        Some(Have::Completed)
    );
    assert_eq!(availability(&peers), [2, 2, 3, 2, 2, 2, 2, 2]);
    assert_eq!(ranked(&peers), [1, 1, 2, 1, 1, 1, 1, 1]);
    peers.availability.take_moved();

    // Another seed moves no piece.
    peers.update_bitfield(d.into(), full_bitfield()).unwrap();
    assert_eq!(peers.availability.take_moved(), Default::default());
    assert_eq!(availability(&peers), [3, 3, 4, 3, 3, 3, 3, 3]);

    // A seed's DONT_HAVE counts the pieces it keeps one by one.
    peers.peer_lost(a.into(), piece(total, 3)).unwrap();
    assert_eq!(availability(&peers), [3, 3, 4, 2, 3, 3, 3, 3]);
    assert_eq!(ranked(&peers), [2, 2, 3, 1, 2, 2, 2, 2]);
    peers.availability.take_moved();

    // Only the last seed to leave moves the order.
    peers.drop_peer(b.into()).unwrap();
    assert_eq!(peers.availability.take_moved(), Default::default());
    peers.drop_peer(d.into()).unwrap();
    assert_eq!(peers.availability.take_moved(), all);
    assert_eq!(availability(&peers), [1, 1, 2, 0, 1, 1, 1, 1]);
    assert_eq!(ranked(&peers), [1, 1, 2, 0, 1, 1, 1, 1]);
}

// A peer that names one piece as lost and had in turn: the pieces it keeps are
// never counted one by one, and every count stays right through each turn and
// when it leaves.
#[test]
fn a_piece_lost_and_had_in_turn_counts_no_other() {
    let peers = make_peer_states();
    let total = u32::try_from(TOTAL_PIECES).unwrap();
    let counted = || {
        peers
            .availability
            .counted_whole
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    let (b, _rx_b) = add_live_peer(&peers, "127.0.0.2:1235");
    peers.update_bitfield(a.into(), full_bitfield()).unwrap();
    peers.update_bitfield(b.into(), full_bitfield()).unwrap();
    let before = counted();
    for _ in 0..50 {
        peers.peer_lost(a.into(), piece(total, 3)).unwrap();
        assert_eq!(availability(&peers), [2, 2, 2, 1, 2, 2, 2, 2]);
        assert_eq!(
            peers.peer_has(a.into(), piece(total, 3)),
            Some(Have::Completed)
        );
        assert_eq!(availability(&peers), [2; TOTAL_PIECES]);
    }
    assert_eq!(counted(), before);
    peers.drop_peer(a.into()).unwrap();
    assert_eq!(availability(&peers), [1; TOTAL_PIECES]);
}

// A peer that says it has every piece and then that it lost one, over and over,
// with or without saying it has none between: no turn counts the pieces it
// keeps one by one, every count and the order the picker reads stay right, for
// a piece no one else has too, and nothing of it is left when it goes.
#[test]
fn every_piece_claimed_and_one_lost_in_turn_counts_no_other() {
    let peers = make_peer_states();
    let total = u32::try_from(TOTAL_PIECES).unwrap();
    let counted = || {
        peers
            .availability
            .counted_whole
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let ranked = || -> Vec<u32> {
        (0..total)
            .map(|i| peers.availability.ranked(piece(total, i)))
            .collect()
    };
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    let (b, _rx_b) = add_live_peer(&peers, "127.0.0.2:1235");
    peers.update_bitfield(b.into(), bitfield_of(&[2])).unwrap();
    let before = counted();
    for turn in 0..50 {
        if turn % 2 == 1 {
            peers.has_all_or_none(a.into(), false).unwrap();
            assert_eq!(availability(&peers), [0, 0, 1, 0, 0, 0, 0, 0]);
        }
        peers.has_all_or_none(a.into(), true).unwrap();
        assert_eq!(availability(&peers), [1, 1, 2, 1, 1, 1, 1, 1]);
        assert_eq!(live_seeders(&peers), (1, 1));
        peers.peer_lost(a.into(), piece(total, 2)).unwrap();
        peers.peer_lost(a.into(), piece(total, 5)).unwrap();
        assert_eq!(availability(&peers), [1, 1, 1, 1, 1, 0, 1, 1]);
        assert_eq!(ranked(), availability(&peers));
        assert_eq!(live_seeders(&peers), (0, 0));
    }
    assert_eq!(counted(), before);
    peers.drop_peer(a.into()).unwrap();
    assert_eq!(availability(&peers), [0, 0, 1, 0, 0, 0, 0, 0]);
    assert_eq!(ranked(), availability(&peers));
}

// A peer that says it has every piece, then none, over and over has no map
// built and no piece counted for it, and one that says the same again is
// known.
#[test]
fn a_claim_of_every_piece_or_none_maps_nothing() {
    let peers = make_peer_states();
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    let (b, _rx_b) = add_live_peer(&peers, "127.0.0.2:1235");
    peers.update_bitfield(b.into(), bitfield_of(&[2])).unwrap();
    let is = |claimed: Pieces<&[u8]>| {
        peers
            .with_live(a.into(), |live| live.pieces.claim() == claimed)
            .unwrap()
    };
    let counted = || {
        peers
            .availability
            .counted_whole
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let before = counted();
    assert!(is(Pieces::Untold));
    for _ in 0..50 {
        for _ in 0..2 {
            peers.has_all_or_none(a.into(), false).unwrap();
            assert!(is(Pieces::Nothing));
            assert_eq!(availability(&peers), [0, 0, 1, 0, 0, 0, 0, 0]);
            assert_eq!(live_seeders(&peers), (0, 0));
        }
        for _ in 0..2 {
            peers.has_all_or_none(a.into(), true).unwrap();
            assert!(is(Pieces::Everything));
            assert_eq!(availability(&peers), [1, 1, 2, 1, 1, 1, 1, 1]);
            assert_eq!(live_seeders(&peers), (1, 1));
        }
    }
    assert_eq!(counted(), before);
}

#[test]
fn a_second_bitfield_replaces_the_first() {
    let peers = make_peer_states();
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    peers
        .update_bitfield(a.into(), bitfield_of(&[0, 1]))
        .unwrap();

    peers
        .update_bitfield(a.into(), bitfield_of(&[1, 2]))
        .unwrap();
    assert_eq!(availability(&peers), [0, 1, 1, 0, 0, 0, 0, 0]);
}

#[test]
fn a_closed_connection_takes_its_bitfield_back_once() {
    let peers = make_peer_states();
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    let (b, _rx_b) = add_live_peer(&peers, "127.0.0.2:1235");
    peers
        .update_bitfield(a.into(), bitfield_of(&[0, 1]))
        .unwrap();
    peers.update_bitfield(b.into(), bitfield_of(&[1])).unwrap();
    peers
        .peer_has(a.into(), piece(u32::try_from(TOTAL_PIECES).unwrap(), 7))
        .unwrap();

    // As the peer's task does when the connection ends: take the live
    // state, then settle the peer.
    peers
        .with_peer_mut(a.into(), "test", |peer| {
            peer.take_state(&peers);
            peers.connection_closed(peer, Instant::now(), false, false);
        })
        .unwrap();
    assert_eq!(availability(&peers), [0, 1, 0, 0, 0, 0, 0, 0]);

    peers
        .with_peer_mut(a.into(), "test", |peer| {
            peers.connection_closed(peer, Instant::now(), false, false)
        })
        .unwrap();
    assert_eq!(availability(&peers), [0, 1, 0, 0, 0, 0, 0, 0]);
}

#[test]
fn a_peer_let_go_or_dropped_takes_its_bitfield_back() {
    let peers = make_peer_states();
    let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
    let (b, _rx_b) = add_live_peer(&peers, "127.0.0.2:1235");
    peers.update_bitfield(a.into(), full_bitfield()).unwrap();
    peers.update_bitfield(b.into(), bitfield_of(&[4])).unwrap();

    peers
        .with_peer_mut(a.into(), "test", |peer| peer.set_not_needed(&peers))
        .unwrap();
    assert_eq!(availability(&peers), [0, 0, 0, 0, 1, 0, 0, 0]);

    peers.drop_peer(b.into()).unwrap();
    assert_eq!(availability(&peers), [0; TOTAL_PIECES]);
}

fn haves_queued(rx: &mut PeerRx) -> Vec<u32> {
    let mut haves = Vec::new();
    while let Ok(msg) = rx.try_recv() {
        match msg {
            WriterRequest::Message(Message::Have(piece)) => haves.push(piece),
            _ => panic!("unexpected writer request"),
        }
    }
    haves
}

fn piece(total_pieces: u32, index: u32) -> ValidPieceIndex {
    crate::core::lengths::Lengths::new(total_pieces as u64, 1)
        .unwrap()
        .validate_piece_index(index)
        .unwrap()
}

// libtorrent `peer_connection::announce_piece` with `send_redundant_have` on,
// its default; `bt_peer_connection::write_have` leaves a piece completed
// before the bitfield is written to that bitfield.
#[test]
fn a_completed_piece_is_announced_to_every_peer_whose_connection_has_opened() {
    let peers = make_peer_states();
    let (silent, mut silent_rx) = add_live_peer(&peers, "127.0.0.1:1234");
    let (seeder, mut seeder_rx) = add_live_peer(&peers, "127.0.0.2:1235");
    let (leecher, mut leecher_rx) = add_live_peer(&peers, "127.0.0.3:1236");
    peers
        .update_bitfield(seeder.into(), full_bitfield())
        .unwrap();
    peers
        .update_bitfield(leecher.into(), empty_bitfield())
        .unwrap();
    let (opening, mut opening_rx) = add_live_peer(&peers, "127.0.0.4:1237");
    for addr in [silent, seeder, leecher] {
        assert!(!peers.first_bitfield(addr.into(), || false));
    }

    peers.announce_have(piece(u32::try_from(TOTAL_PIECES).unwrap(), 3));

    assert_eq!(haves_queued(&mut silent_rx), vec![3]);
    assert_eq!(haves_queued(&mut leecher_rx), vec![3]);
    assert_eq!(haves_queued(&mut seeder_rx), vec![3]);
    assert_eq!(haves_queued(&mut opening_rx), Vec::<u32>::new());

    assert!(!peers.first_bitfield(opening.into(), || false));
    peers.announce_have(piece(u32::try_from(TOTAL_PIECES).unwrap(), 2));
    assert_eq!(haves_queued(&mut opening_rx), vec![2]);
}

#[test]
fn a_peer_that_falls_behind_still_learns_every_completed_piece() {
    // Far more pieces than a 128-entry bounded channel holds, all completed
    // before the peer's writer reads a single one.
    const PIECES: u32 = 1000;
    let peers = make_peer_states();
    let (slow, mut slow_rx) = add_live_peer(&peers, "127.0.0.1:1234");
    peers.first_bitfield(slow.into(), || false);

    for index in 0..PIECES {
        peers.announce_have(piece(PIECES, index));
    }

    assert_eq!(haves_queued(&mut slow_rx), (0..PIECES).collect::<Vec<_>>());
}

// One connection holds each peer id: a second is refused or takes it
// as libtorrent's rule says (`bt_peer_connection::on_receive`,
// "read_peer_id"), the id is let go once the connection holding it
// closes, and our own id is held by none.
#[test]
fn a_peer_id_is_held_by_one_connection_until_it_closes() {
    let peers = make_peer_states();
    let ours = Id20::new([0x80; 20]);
    let below = Id20::new([0x10; 20]);
    let live = |addr: &str, id: Id20| {
        let addr: SocketAddr = addr.parse().unwrap();
        let (tx, rx) = PeerTx::channel();
        peers
            .add_incoming(
                crate::peer_handle::PeerHandle::from(addr),
                id,
                tx,
                ConnectionKind::Tcp,
                OUR_PORT,
            )
            .unwrap();
        (addr, rx)
    };
    let (a, _rx_a) = live("192.0.2.1:6881", below);
    let (b, _rx_b) = live("[2001:db8::1]:6881", below);
    let (c, _rx_c) = live("192.0.2.3:6881", below);

    assert_eq!(
        peers.claim_peer_id(a.into(), below, false, ours),
        PeerIdClaim::Held
    );
    assert_eq!(
        peers.claim_peer_id(a.into(), below, false, ours),
        PeerIdClaim::Held
    );
    // Incoming, from a client below our id: the newcomer goes.
    assert_eq!(
        peers.claim_peer_id(b.into(), below, false, ours),
        PeerIdClaim::Refused
    );
    // One we made, to a client below our id: the one before it goes.
    assert_eq!(
        peers.claim_peer_id(c.into(), below, true, ours),
        PeerIdClaim::TakenFrom(a.into())
    );
    // Above our id, the other way round.
    let above = Id20::new([0xf0; 20]);
    let (d, _rx_d) = live("192.0.2.4:6881", above);
    let (e, _rx_e) = live("[2001:db8::4]:6881", above);
    let (f, _rx_f) = live("192.0.2.6:6881", above);
    assert_eq!(
        peers.claim_peer_id(d.into(), above, true, ours),
        PeerIdClaim::Held
    );
    assert_eq!(
        peers.claim_peer_id(e.into(), above, true, ours),
        PeerIdClaim::Refused
    );
    assert_eq!(
        peers.claim_peer_id(f.into(), above, false, ours),
        PeerIdClaim::TakenFrom(d.into())
    );

    // The connection at `a` closes, which held no id `below` by then;
    // `c`, which held it, closes and lets it go.
    for closed in [a, c] {
        peers
            .with_peer_mut(closed.into(), "test", |peer| {
                peer.take_state(&peers);
                peers.connection_closed(peer, Instant::now(), false, false);
            })
            .unwrap();
    }
    assert_eq!(
        peers.claim_peer_id(b.into(), below, false, ours),
        PeerIdClaim::Held
    );
    assert_eq!(
        peers.peer_ids.lock().get(&above),
        Some(&PeerHandle::from(f))
    );

    // Our own id is the self connection, never held.
    assert_eq!(
        peers.claim_peer_id(b.into(), ours, false, ours),
        PeerIdClaim::Held
    );
    assert!(!peers.peer_ids.lock().contains_key(&ours));
}
