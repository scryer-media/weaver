// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The pieces a peer has and will not send us now.

use std::collections::HashMap;

use crate::core::lengths::ValidPieceIndex;

/// The pieces a peer rejected a request for while it did not choke us, each
/// with its place in the order they were last rejected in. Empty, and
/// unallocated, for nearly every peer.
#[derive(Debug, Default)]
pub(super) struct RefusedPieces {
    pieces: HashMap<ValidPieceIndex, u64>,
    next: u64,
}

impl RefusedPieces {
    /// The peer rejected `piece`: it is the last rejected now.
    pub(super) fn insert(&mut self, piece: ValidPieceIndex) {
        self.pieces.insert(piece, self.next);
        self.next += 1;
    }

    /// The peer may be asked for `piece` again: whether it had refused it.
    pub(super) fn remove(&mut self, piece: ValidPieceIndex) -> bool {
        self.pieces.remove(&piece).is_some()
    }

    pub(super) fn contains(&self, piece: ValidPieceIndex) -> bool {
        self.pieces.contains_key(&piece)
    }

    pub(super) fn len(&self) -> usize {
        self.pieces.len()
    }

    /// The piece rejected longest ago of those `may` accepts, so pieces
    /// retried in turn each get theirs.
    pub(super) fn oldest(&self, may: impl Fn(ValidPieceIndex) -> bool) -> Option<ValidPieceIndex> {
        self.pieces
            .iter()
            .filter(|(piece, _)| may(**piece))
            .min_by_key(|(_, order)| **order)
            .map(|(piece, _)| *piece)
    }
}
