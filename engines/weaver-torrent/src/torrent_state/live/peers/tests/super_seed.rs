// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashSet;

use rand::{RngExt, SeedableRng, rngs::StdRng};

use super::*;
use crate::core::lengths::{Lengths, ValidPieceIndex};

// The pieces a peer may be handed, read straight from the rule: every piece
// it lacks, each ranked by how many live peers have it, or past any count
// when a peer was handed it; those of the lowest rank, in piece order.
fn by_the_rule(
    peers: &PeerStates,
    handle: PeerHandle,
    lengths: &Lengths,
) -> Vec<ValidPieceIndex> {
    let mut handed: HashSet<ValidPieceIndex> = HashSet::new();
    peers.for_each_live(|_, _, live| handed.extend(live.super_seeded_pieces()));
    let has = peers.with_live(handle, |live| live.bitfield.clone()).unwrap();
    let rank = |piece: &ValidPieceIndex| {
        if handed.contains(piece) {
            u32::MAX
        } else {
            peers.availability.get(*piece)
        }
    };
    let lacks: Vec<ValidPieceIndex> = (0..lengths.total_pieces())
        .filter_map(|i| lengths.validate_piece_index(i))
        .filter(|piece| !has.get(piece.get_usize()).is_some_and(|b| *b))
        .collect();
    let lowest = lacks.iter().map(rank).min();
    lacks
        .into_iter()
        .filter(|piece| Some(rank(piece)) == lowest)
        .collect()
}

// Over swarms of random bitfields, some peers handed pieces, the pieces a
// peer may be handed are those the rule names, in the same order, so the
// one drawn among them is drawn alike.
#[test]
fn a_super_seed_hand_out_draws_from_the_rarest_pieces_a_peer_lacks() {
    const PIECES: u32 = 96;
    let lengths = Lengths::new(u64::from(PIECES) * 16384, 16384).unwrap();
    for seed in 0..64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let peers = PeerStates::founded_on(PeerList::default(), Default::default(), PIECES);
        let count = rng.random_range(1..24usize);
        let mut keep = Vec::new();
        let mut handles = Vec::new();
        for i in 0..count {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            let addr = peer_addr(i);
            peers
                .add_incoming(addr, Id20::default(), tx, ConnectionKind::Tcp, OUR_PORT)
                .unwrap();
            // Sparse, dense, or whole: a peer that lacks nothing too.
            let fill = rng.random_range(0..=4u32);
            let bytes: Vec<u8> = (0..PIECES / 8)
                .map(|_| {
                    (0..8).fold(0u8, |byte, bit| {
                        let set = fill == 4 || rng.random_range(0..4u32) < fill;
                        byte | (u8::from(set) << bit)
                    })
                })
                .collect();
            peers
                .update_bitfield(
                    addr.into(),
                    BF::from_boxed_slice(bytes.into_boxed_slice()),
                )
                .unwrap();
            keep.push(rx);
            handles.push(PeerHandle::from(addr));
        }
        for handle in &handles {
            if rng.random_range(0..2u32) == 0 {
                peers.super_seed(*handle, &lengths, || true);
            }
        }
        for handle in &handles {
            assert_eq!(
                peers.super_seed_candidates(*handle, &lengths).unwrap(),
                by_the_rule(&peers, *handle, &lengths),
                "seed {seed}, peer {handle:?}"
            );
        }
    }
}
