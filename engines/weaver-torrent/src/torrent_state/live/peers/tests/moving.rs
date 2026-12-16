// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! An entry moving to where its peer listens is out of the table for a
//! moment. A reader that decides from the list never sees it so: each one
//! here reads while a move is held there, and decides as it would once the
//! move is done.

use std::sync::mpsc;

use super::*;
use crate::torrent_state::live::peer::Close;

// A peer at `addr`'s address that connected to us from port 50000.
fn from(addr: SocketAddr) -> SocketAddr {
    SocketAddr::new(addr.ip(), 50000)
}

// The peer that connected to us from `from(listen)` and said it listens at
// `listen`, its connection closed at `at` while we are `finished` or not,
// settled where it connected from: the move to `listen` is still to come.
fn closed_before_its_move(peers: &PeerStates, listen: SocketAddr, at: Instant, finished: bool) {
    let _rx = connected_to_us(peers, from(listen)).unwrap();
    peers.listens_at(from(listen).into(), listen);
    if finished {
        peers.update_bitfield(from(listen).into(), full_bitfield());
        peers.set_finished(true);
    }
    peers
        .with_peer_mut(from(listen).into(), "test", |peer| {
            let needed =
                peer.connection_closing(at, Close::Closed { failed: false }, finished, peers);
            peer.take_state(peers);
            peers.settle_closed(peer, needed);
        })
        .unwrap();
}

enum Seen {
    // The reader found the move holding the admission lock.
    Waits,
    // The reader is done.
    Done,
}

struct DoneOnDrop(mpsc::Sender<Seen>);

impl Drop for DoneOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(Seen::Done);
    }
}

// Moves the entry at `from(listen)` to `listen`, holding the move with the
// entry out of the table until `read`, run then on another thread, waits for
// the lock or is done. Returns what it read.
fn read_during_the_move<R: Send>(
    peers: &PeerStates,
    listen: SocketAddr,
    read: impl FnOnce(&PeerStates) -> R + Send,
) -> R {
    let (in_move, moving) = mpsc::channel::<()>();
    let (seen, seen_by_move) = mpsc::channel::<Seen>();
    let seen_by_move = Mutex::new(seen_by_move);
    *peers.seams.in_move.lock() = Some(Arc::new(move || {
        in_move.send(()).unwrap();
        seen_by_move.lock().recv().unwrap();
    }));
    let waits = seen.clone();
    *peers.seams.reader_waits.lock() = Some(Arc::new(move || {
        let _ = waits.send(Seen::Waits);
    }));
    let read = std::thread::scope(|s| {
        let mover = s.spawn(|| peers.settle_where_it_listens(from(listen).into()));
        moving.recv().unwrap();
        let read = s
            .spawn(move || {
                // Sent however the read ends, so the move is let go.
                let _done = DoneOnDrop(seen);
                read(peers)
            })
            .join()
            .unwrap();
        assert_eq!(
            mover.join().unwrap(),
            Some((from(listen).into(), listen.into()))
        );
        read
    });
    *peers.seams.in_move.lock() = None;
    *peers.seams.reader_waits.lock() = None;
    read
}

// The saved list names the peer where it listens.
#[test]
fn resume_data_read_during_a_move_names_the_peer() {
    let peers = make_peer_states();
    let listen = peer_addr(1);
    closed_before_its_move(&peers, listen, Instant::now(), false);
    let saved = read_during_the_move(&peers, listen, |peers| peers.resume_peers().peers);
    assert_eq!(saved, [listen]);
}

// The list a pause or a fetch hands on holds the peer.
#[test]
fn the_list_taken_during_a_move_holds_the_peer() {
    let peers = make_peer_states();
    let listen = peer_addr(1);
    closed_before_its_move(&peers, listen, Instant::now(), false);
    let list = read_during_the_move(&peers, listen, PeerStates::idle_list);
    let held: Vec<SocketAddr> = list.peers.iter().filter_map(|p| p.addr.addr()).collect();
    assert_eq!(held, [listen]);
}

// A block the peer sent before the move, against the same block read back
// with other bytes during it, names the peer where it listens.
#[test]
fn a_piece_failed_during_a_move_blames_the_peer() {
    use crate::core::{
        constants::CHUNK_SIZE,
        lengths::{ChunkInfo, Lengths},
    };
    use crate::piece_tracker::Senders;
    use crate::torrent_state::live::smart_ban::read_back;

    let lengths = Lengths::new(u64::from(CHUNK_SIZE) * 4, CHUNK_SIZE * 4).unwrap();
    let piece = lengths.validate_piece_index(0).unwrap();
    let filled = |byte: u8| {
        move |_, _: &ChunkInfo, buf: &mut [u8]| {
            buf.fill(byte);
            Ok(())
        }
    };
    let peers = make_peer_states();
    let listen = peer_addr(1);
    let sent: Senders = [from(listen).into(); 4].map(Some).into_iter().collect();
    let _rx = connected_to_us(&peers, from(listen)).unwrap();
    assert!(
        peers
            .piece_failed(piece, read_back(&lengths, piece, &sent, filled(0)))
            .is_empty()
    );
    peers.listens_at(from(listen).into(), listen);
    peers
        .with_peer_mut(from(listen).into(), "test", |peer| {
            let needed = peer.connection_closing(
                Instant::now(),
                Close::Closed { failed: false },
                false,
                &peers,
            );
            peer.take_state(&peers);
            peers.settle_closed(peer, needed);
        })
        .unwrap();

    let liars = read_during_the_move(&peers, listen, |peers| {
        peers.piece_failed(piece, read_back(&lengths, piece, &sent, filled(1)))
    });
    assert_eq!(liars, BTreeSet::from([listen.into()]));
}

// A sender read during the move is found where it listens, and the penalty
// for the piece it sent reaches it there.
#[test]
fn a_sender_looked_up_during_a_move_is_found_where_it_listens() {
    let peers = make_peer_states();
    let listen = peer_addr(1);
    closed_before_its_move(&peers, listen, Instant::now(), false);
    let sender: PeerHandle = from(listen).into();
    let penalized = read_during_the_move(&peers, listen, |peers| {
        let mut penalized = false;
        peers.for_senders([sender], |_, now| {
            penalized = peers
                .with_peer_mut(now, "test", |p| p.piece_failed(false, peers))
                .is_some();
        });
        penalized
    });
    assert!(penalized);
    assert!(
        peers
            .with_peer(listen.into(), |p| p.trust().on_parole())
            .unwrap()
    );
}

// What the move did while a sender was being penalized.
enum Race {
    // It waited for the admission lock.
    Waited,
    // It took its entry out of the table.
    Moved,
}

// A move that starts once a sender is found waits until the penalty is
// made: the penalty reaches the peer, and the move takes it along.
#[test]
fn a_move_started_between_finding_a_sender_and_its_penalty_waits_for_it() {
    let peers = make_peer_states();
    let listen = peer_addr(1);
    closed_before_its_move(&peers, listen, Instant::now(), false);
    let sender: PeerHandle = from(listen).into();
    let (race, seen) = mpsc::channel::<Race>();
    let moved = race.clone();
    *peers.seams.in_move.lock() = Some(Arc::new(move || {
        let _ = moved.send(Race::Moved);
    }));
    *peers.seams.reader_waits.lock() = Some(Arc::new(move || {
        let _ = race.send(Race::Waited);
    }));
    let mover = std::thread::scope(|s| {
        let mut mover = None;
        peers.for_senders([sender], |_, now| {
            assert_eq!(now, sender);
            mover = Some(s.spawn(|| peers.settle_where_it_listens(sender)));
            match seen.recv().unwrap() {
                Race::Waited => {}
                Race::Moved => panic!("the entry moved between the lookup and the penalty"),
            }
            assert!(
                peers
                    .with_peer_mut(now, "test", |p| p.piece_failed(false, &peers))
                    .is_some()
            );
        });
        mover.unwrap().join().unwrap()
    });
    *peers.seams.in_move.lock() = None;
    *peers.seams.reader_waits.lock() = None;
    assert_eq!(mover, Some((sender, listen.into())));
    assert!(
        peers
            .with_peer(listen.into(), |p| p.trust().on_parole())
            .unwrap()
    );
}

// A seed let go while we were finished is a candidate again once we are
// not, told so during the move.
#[test]
fn not_finished_during_a_move_wants_the_seed_again() {
    let peers = make_peer_states();
    let listen = peer_addr(1);
    closed_before_its_move(&peers, listen, Instant::now(), true);
    assert_eq!(state_of(&peers, from(listen)), Some("not needed"));
    read_during_the_move(&peers, listen, |peers| peers.set_finished(false));
    assert_eq!(state_of(&peers, listen), Some("queued"));
}

// A peer let go is wanted again when that is asked during the move.
#[test]
fn peers_wanted_again_during_a_move_include_the_moving_one() {
    let peers = make_peer_states();
    let listen = peer_addr(1);
    closed_before_its_move(&peers, listen, Instant::now(), true);
    // No longer finished, as the run tells the list before it asks again;
    // set alone, so the peers are not visited here.
    peers.finished.store(false, Ordering::Relaxed);
    read_during_the_move(&peers, listen, PeerStates::requeue_not_needed);
    assert_eq!(state_of(&peers, listen), Some("queued"));
}

// Upload mode left during the move: the moving peer is due at once too.
#[test]
fn upload_mode_left_during_a_move_makes_the_moving_peer_due() {
    let peers = make_peer_states();
    let listen = peer_addr(1);
    let t0 = Instant::now();
    closed_before_its_move(&peers, listen, t0, false);
    read_during_the_move(&peers, listen, PeerStates::reconnect_after_upload_mode);
    assert_eq!(state_of(&peers, listen), Some("queued"));
    assert_eq!(peers.next_candidate(t0), NextCandidate::Due);
}
