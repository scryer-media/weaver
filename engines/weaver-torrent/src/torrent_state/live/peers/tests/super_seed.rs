// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::BTreeSet;

use rand::{SeedableRng, rngs::StdRng};

use super::*;
use crate::core::lengths::Lengths;

const PIECES: u32 = 16;

// A peer at `index` that has the pieces `has` of sixteen.
fn peer_having(
    peers: &PeerStates,
    index: usize,
    has: &[u32],
    keep: &mut Vec<tokio::sync::mpsc::UnboundedReceiver<WriterRequest>>,
) -> PeerHandle {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let addr = peer_addr(index);
    peers
        .add_incoming(
            crate::peer_handle::PeerHandle::from(addr),
            Id20::default(),
            tx,
            ConnectionKind::Tcp,
            OUR_PORT,
        )
        .unwrap();
    let mut bytes = vec![0u8; (PIECES / 8) as usize];
    for &piece in has {
        bytes[(piece / 8) as usize] |= 0x80 >> (piece % 8);
    }
    peers
        .update_bitfield(addr.into(), BF::from_boxed_slice(bytes.into_boxed_slice()))
        .unwrap();
    keep.push(rx);
    PeerHandle::from(addr)
}

// Every piece but `lacks`.
fn all_but(lacks: &[u32]) -> Vec<u32> {
    (0..PIECES).filter(|piece| !lacks.contains(piece)).collect()
}

// The pieces drawn for `handle` over many draws of a fixed generator, and
// whether a draw found none.
fn drawn(peers: &PeerStates, handle: PeerHandle, lengths: &Lengths) -> (BTreeSet<u32>, bool) {
    let mut rng = StdRng::seed_from_u64(7);
    let mut pieces = BTreeSet::new();
    let mut none = false;
    for _ in 0..400 {
        match peers.super_seed_pick(handle, lengths, &mut rng).unwrap() {
            Some(piece) => {
                pieces.insert(piece.get());
            }
            None => none = true,
        }
    }
    (pieces, none)
}

// libtorrent `torrent::get_piece_to_super_seed`: a peer is handed one of the
// pieces it lacks that as few peers have as any, each of them alike, and a
// piece already handed ranks past every count while another is left. Each
// case states the pieces that may be drawn, and every one of them is.
#[test]
fn a_super_seed_hand_out_draws_alike_from_the_rarest_pieces_a_peer_lacks() {
    let lengths = Lengths::new(u64::from(PIECES) * 16384, 16384).unwrap();
    let peers = PeerStates::founded_on(PeerList::default(), Default::default(), PIECES);
    let mut keep = Vec::new();
    let a = peer_having(&peers, 0, &[0, 1], &mut keep);
    peer_having(&peers, 1, &all_but(&[5, 9, 13]), &mut keep);
    peer_having(&peers, 2, &all_but(&[5, 9, 13]), &mut keep);
    peer_having(&peers, 3, &all_but(&[9, 13]), &mut keep);
    // Pieces 9 and 13 no peer has; 5 one has.
    assert_eq!(drawn(&peers, a, &lengths), ([9, 13].into(), false));

    // A peer that lacks 9 and 13 alone is handed both: they rank past 5 for
    // the first peer now, and its own two are all it may be handed.
    let e = peer_having(&peers, 4, &all_but(&[9, 13]), &mut keep);
    peers.super_seed(e, &lengths, || true);
    assert!(peers.super_seeded(e, lengths.validate_piece_index(9).unwrap()));
    assert!(peers.super_seeded(e, lengths.validate_piece_index(13).unwrap()));
    assert_eq!(drawn(&peers, a, &lengths), ([5].into(), false));
    assert_eq!(drawn(&peers, e, &lengths), ([9, 13].into(), false));

    // A peer that lacks nothing is handed nothing.
    let whole = peer_having(&peers, 5, &all_but(&[]), &mut keep);
    assert_eq!(drawn(&peers, whole, &lengths), (BTreeSet::new(), true));
}
