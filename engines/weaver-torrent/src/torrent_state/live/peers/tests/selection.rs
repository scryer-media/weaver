// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! What each way of picking a piece hands out as peers claim every piece or
//! none, send bitfields, gain and lose pieces, refuse them and leave: the
//! scripted swarms below give `selection_trace.txt` line by line, and those
//! whose peers choke us too `allowed_fast_trace.txt`, every piece's count and
//! rank in it as one sum. The traces were recorded when a seed held a bitfield
//! of its own: how a peer's pieces are kept changes no count and no pick.
//!
//! The swarms are drawn from seeded generators and the clock is paused and
//! moved a millisecond a step, so a replay depends on the seeds alone. A
//! peer owns one piece at most, as the order in which several leave flight
//! follows a hash map's.

use std::fmt::Write as _;

use rand::{RngExt, SeedableRng, rngs::StdRng};

use super::*;
use crate::{
    bitv::BitV as _,
    core::{constants::CHUNK_SIZE, lengths::Lengths},
    peer_protocol::Piece,
    piece_priority::PiecePriority,
    piece_tracker::{AcquireRequest, AcquireResult, PickOptions, PieceTracker},
};

const PIECES: u32 = 29;
const CHUNKS: u32 = 2;
const PEERS: usize = 6;
const STEPS: usize = 900;
const SEEDS: [u64; 4] = [3, 11, 77, 4099];
const TRACE: &str = include_str!("selection_trace.txt");
const CHOKED_SEEDS: [u64; 3] = [5, 23, 1031];
const CHOKED_TRACE: &str = include_str!("allowed_fast_trace.txt");

struct Swarm {
    peers: PeerStates,
    tracker: PieceTracker,
    lengths: Lengths,
    rng: StdRng,
    // The connections' other ends, kept open.
    open: Vec<PeerRx>,
    out: String,
}

fn tracker(lengths: Lengths, seed: u64) -> PieceTracker {
    let have = BF::from_boxed_slice(vec![0u8; lengths.piece_bitfield_bytes()].into_boxed_slice());
    let files = vec![crate::file_info::FileInfo {
        relative_filename: "selection.dat".into(),
        offset_in_torrent: 0,
        len: lengths.total_length(),
        piece_range: 0..lengths.total_pieces(),
        attrs: Default::default(),
    }];
    let selected = crate::chunk_tracker::compute_selected_bytes(&lengths, |_| true, &files);
    let chunks = crate::chunk_tracker::ChunkTracker::new(
        have.into_dyn(),
        selected,
        lengths,
        &files,
        Default::default(),
    )
    .unwrap();
    let mut tracker = PieceTracker::with_rng(chunks, StdRng::seed_from_u64(seed));
    // Two pieces first, then a few, and some last.
    let levels: Vec<PiecePriority> = (0..lengths.total_pieces())
        .map(|piece| match piece {
            20 | 21 => PiecePriority::Critical,
            6..10 => PiecePriority::High,
            23..27 => PiecePriority::Low,
            _ => PiecePriority::Normal,
        })
        .collect();
    tracker.prioritize(
        &files,
        &[crate::piece_priority::FilePriority::Normal],
        &levels,
    );
    tracker
}

impl Swarm {
    fn new(seed: u64) -> Self {
        let length = u64::from(CHUNK_SIZE * CHUNKS) * u64::from(PIECES);
        let lengths = Lengths::new(length, CHUNK_SIZE * CHUNKS).unwrap();
        let peers = PeerStates::founded_on(PeerList::default(), Default::default(), PIECES);
        let mut swarm = Self {
            peers,
            tracker: tracker(lengths, seed),
            lengths,
            rng: StdRng::seed_from_u64(seed ^ 0x5eed),
            open: Vec::new(),
            out: String::new(),
        };
        for index in 0..PEERS {
            swarm.join(index);
        }
        swarm
    }

    fn handle(index: usize) -> PeerHandle {
        PeerHandle::from(peer_addr(index))
    }

    fn piece(&self, index: u32) -> ValidPieceIndex {
        self.lengths.validate_piece_index(index).unwrap()
    }

    fn join(&mut self, index: usize) {
        let (_, rx) = add_live_peer(&self.peers, &peer_addr(index).to_string());
        self.open.push(rx);
        let handle = Self::handle(index);
        self.peers
            .with_live_mut(handle, "test", |live| live.choked_by_peer = false)
            .unwrap();
        // The pieces of a peer are known from its first message.
        self.claims(handle, false);
    }

    // The peer says it has every piece, or none.
    fn claims(&self, handle: PeerHandle, all: bool) {
        self.peers.has_all_or_none(handle, all).unwrap();
    }

    // Asked for a block of `piece`, the peer rejects it.
    fn rejects(&self, handle: PeerHandle, piece: ValidPieceIndex) {
        let chunk = self.lengths.iter_chunk_infos(piece).next().unwrap();
        self.peers
            .with_live_mut(handle, "test", |live| {
                live.add_inflight_request(chunk);
                live.request_rejected(&chunk);
            })
            .unwrap();
    }

    fn step(&mut self) {
        let index = self.rng.random_range(0..PEERS);
        let handle = Self::handle(index);
        let at = self.rng.random_range(0..PIECES);
        let piece = self.piece(at);
        let _ = match self.rng.random_range(0..100) {
            0..8 => {
                self.claims(handle, true);
                write!(self.out, "{index} all")
            }
            8..10 => {
                self.claims(handle, false);
                write!(self.out, "{index} none")
            }
            10..16 => {
                let mut bits = crate::torrent_state::live::peer::empty_bitfield(PIECES);
                let of_eight = self.rng.random_range(0..=8);
                for at in 0..PIECES as usize {
                    bits.set(at, self.rng.random_range(0..8) < of_eight);
                }
                self.peers.update_bitfield(handle, bits).unwrap();
                write!(self.out, "{index} bitfield {of_eight}")
            }
            16..22 => {
                // Nearly everything, and then the rest of it.
                let mut bits = crate::torrent_state::live::peer::empty_bitfield(PIECES);
                bits[..PIECES as usize].fill(true);
                bits.set(at as usize, false);
                self.peers.update_bitfield(handle, bits).unwrap();
                let have = self.peers.peer_has(handle, piece).unwrap();
                write!(self.out, "{index} all but {at} {have:?}")
            }
            22..32 => {
                let have = self.peers.peer_has(handle, piece).unwrap();
                write!(self.out, "{index} have {at} {have:?}")
            }
            32..38 => {
                self.peers.peer_lost(handle, piece).unwrap();
                write!(self.out, "{index} lost {at}")
            }
            38..41 => {
                // One piece, which it rejects, is all it has.
                self.claims(handle, false);
                self.peers.peer_has(handle, piece).unwrap();
                self.rejects(handle, piece);
                write!(self.out, "{index} has and refuses {at}")
            }
            41..46 => {
                self.rejects(handle, piece);
                write!(self.out, "{index} refuses {at}")
            }
            46..50 => {
                self.tracker.release_pieces_owned_by(handle);
                self.peers.drop_peer(handle).unwrap();
                self.join(index);
                write!(self.out, "{index} anew")
            }
            50..56 => {
                let mut rng = StdRng::seed_from_u64(self.rng.random());
                let pick = self.peers.super_seed_pick(handle, &self.lengths, &mut rng);
                let pick = pick.unwrap().map(|piece| piece.get());
                write!(self.out, "{index} super-seed {pick:?}")
            }
            _ => {
                self.pick(index);
                Ok(())
            }
        };
        self.counts();
    }

    // A step in which peers choke us too, and name pieces we may ask for
    // all the same.
    fn step_choking(&mut self) {
        // A piece we have leaves what each peer allows
        // (`TorrentStateLive::update_interest_of_holders`).
        for piece in (0..PIECES).map(|at| self.piece(at)) {
            if self.tracker.chunks().is_piece_have(piece) {
                for index in 0..PEERS {
                    self.peers
                        .with_live_mut(Self::handle(index), "test", |live| {
                            live.allowed_fast_from_peer.remove(piece);
                        })
                        .unwrap();
                }
            }
        }
        let what = self.rng.random_range(0..100);
        if what >= 30 {
            return self.step();
        }
        let index = self.rng.random_range(0..PEERS);
        let at = self.rng.random_range(0..PIECES);
        let piece = self.piece(at);
        let had = self.tracker.chunks().is_piece_have(piece);
        let (chokes, allows) = self
            .peers
            .with_live_mut(Self::handle(index), "test", |live| {
                if what < 10 {
                    live.choked_by_peer = !live.choked_by_peer;
                    return (live.choked_by_peer, None);
                }
                let new = !had && live.allowed_fast_from_peer.insert(piece);
                (live.choked_by_peer, Some(new))
            })
            .unwrap();
        let _ = match allows {
            None if chokes => write!(self.out, "{index} chokes"),
            None => write!(self.out, "{index} unchokes"),
            Some(new) => write!(self.out, "{index} allows {at} {new}"),
        };
        self.counts();
    }

    fn pick(&mut self, index: usize) {
        let handle = Self::handle(index);
        let owned = (0..PIECES)
            .map(|at| self.piece(at))
            .find(|piece| self.tracker.is_owned_by(*piece, handle));
        if let Some(piece) = owned {
            return self.finish(index, piece);
        }
        let mut one_in = |n: u32| self.rng.random_range(0..n) == 0;
        let (reverse, on_parole, sequential) = (one_in(5), one_in(7), one_in(5));
        let (suggests, streams, timed) = (one_in(4), one_in(8), one_in(3));
        let mut drawn = |some: bool| -> Vec<ValidPieceIndex> {
            (0..if some { 3 } else { 0 })
                .map(|_| self.rng.random_range(0..PIECES))
                .map(|at| self.lengths.validate_piece_index(at).unwrap())
                .collect()
        };
        let (suggested, stream) = (drawn(suggests), drawn(streams));
        let Self { peers, tracker, .. } = self;
        let (picked, retried, choked) = peers
            .with_live(handle, |live| {
                let has = |p: ValidPieceIndex| live.pieces.has(p.get_usize());
                let choked = live.choked_by_peer;
                let allowed_fast = &live.allowed_fast_from_peer;
                let mut retried = None;
                loop {
                    let picked = tracker.acquire_piece(AcquireRequest {
                        peer: handle,
                        peer_avg_time: timed.then_some(Duration::from_millis(1)),
                        priority_pieces: stream.iter().copied(),
                        peer_has_piece: |p| {
                            has(p)
                                && (!choked || allowed_fast.contains(p))
                                && (!live.refuses(p) || retried == Some(p))
                        },
                        availability: |p| peers.availability.ranked(p),
                        moved: peers.availability.take_moved(),
                        num_peers: PEERS,
                        outstanding_requests: 0,
                        options: PickOptions {
                            reverse,
                            on_parole,
                            suggested: &suggested,
                            sequential,
                        },
                        can_steal: |_| true,
                    });
                    if matches!(picked, AcquireResult::NoneAvailable) && retried.is_none() {
                        retried =
                            live.refusal_to_retry(|p| has(p) && tracker.may_reserve(p, on_parole));
                        if retried.is_some() {
                            continue;
                        }
                    }
                    break (picked, retried.is_some(), choked);
                }
            })
            .unwrap();
        let _ = write!(
            self.out,
            "{index} picks{}{}{}{}{}{}{} ",
            if reverse { " reverse" } else { "" },
            if on_parole { " parole" } else { "" },
            if sequential { " sequential" } else { "" },
            if suggests { " suggested" } else { "" },
            if streams { " stream" } else { "" },
            if retried { " retried" } else { "" },
            if choked { " choked" } else { "" },
        );
        let _ = match picked {
            AcquireResult::Reserved(piece) => write!(self.out, "{}", piece.get()),
            AcquireResult::Stolen { piece, .. } => write!(self.out, "stolen {}", piece.get()),
            AcquireResult::EndGame { piece, chunk } => {
                write!(self.out, "doubled {}.{}", piece.get(), chunk.chunk_index)
            }
            AcquireResult::NoneAvailable => write!(self.out, "none"),
            AcquireResult::NoRoom => write!(self.out, "no room"),
        };
    }

    // The peer's piece gets a block, or all of them and its check, or is
    // given back.
    fn finish(&mut self, index: usize, piece: ValidPieceIndex) {
        let handle = Self::handle(index);
        let how = self.rng.random_range(0..16);
        if how >= 8 {
            let _ = write!(self.out, "{index} waits {}", piece.get());
            return;
        }
        let blocks = match how {
            0 => 0,
            1 | 2 => 1,
            _ => CHUNKS as usize,
        };
        let data = vec![0u8; CHUNK_SIZE as usize];
        let chunks: Vec<_> = self.tracker.missing_chunks(piece).take(blocks).collect();
        for chunk in chunks {
            if !self.tracker.slots().mark(&chunk, handle) {
                self.tracker.mark_chunk_downloaded(
                    &Piece::from_data(piece.get(), chunk.offset, &data[..]),
                    handle,
                );
            }
        }
        let end = if self.tracker.missing_chunks(piece).next().is_none() {
            self.tracker.take_inflight(piece);
            if how < 6 {
                self.tracker.mark_piece_hash_failed(piece);
                "failed"
            } else {
                self.tracker.mark_piece_hash_ok(piece);
                "had"
            }
        } else {
            self.tracker.release_pieces_owned_by(handle);
            "given back"
        };
        let _ = write!(self.out, "{index} {end} {}", piece.get());
    }

    // Every piece's count and rank, and what each peer has, as one sum.
    fn counts(&mut self) {
        let mut sum = 0xcbf2_9ce4_8422_2325_u64;
        let mut add = |n: u32| sum = (sum ^ u64::from(n)).wrapping_mul(0x0100_0000_01b3);
        for at in 0..PIECES {
            let piece = self.lengths.validate_piece_index(at).unwrap();
            add(self.peers.availability.get(piece));
            add(self.peers.availability.ranked(piece));
            for index in 0..PEERS {
                let has = |live: &LivePeerState| live.pieces.has(piece.get_usize());
                add(u32::from(
                    self.peers.with_live(Self::handle(index), has).unwrap(),
                ));
            }
        }
        add(self.peers.stats().live_seeders);
        let _ = writeln!(self.out, " {sum:016x}");
    }
}

// What the swarms of `seeds` do, `step` by step, is what `trace`, the file
// `name`, recorded.
async fn replay(seeds: &[u64], name: &str, trace: &str, step: impl Fn(&mut Swarm)) {
    let mut replayed = String::new();
    for seed in seeds {
        let mut swarm = Swarm::new(*seed);
        let _ = writeln!(swarm.out, "seed {seed}");
        for _ in 0..STEPS {
            tokio::time::advance(Duration::from_millis(1)).await;
            step(&mut swarm);
        }
        replayed.push_str(&swarm.out);
    }
    if std::env::var_os("WEAVER_BLESS_SELECTION").is_some() {
        let folder = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/torrent_state/live/peers/tests/"
        );
        std::fs::write(format!("{folder}{name}"), &replayed).unwrap();
        return;
    }
    for (n, (got, want)) in replayed.lines().zip(trace.lines()).enumerate() {
        assert_eq!(got, want, "line {} of {name}", n + 1);
    }
    assert_eq!(replayed.lines().count(), trace.lines().count());
}

#[tokio::test(start_paused = true)]
async fn every_way_of_picking_hands_out_what_it_did() {
    replay(&SEEDS, "selection_trace.txt", TRACE, Swarm::step).await;
}

// A peer that chokes us is asked only for what it allowed.
#[tokio::test(start_paused = true)]
async fn a_choking_peer_is_handed_the_allowed_pieces_it_was() {
    replay(
        &CHOKED_SEEDS,
        "allowed_fast_trace.txt",
        CHOKED_TRACE,
        Swarm::step_choking,
    )
    .await;
}
