// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The pieces a peer lets us fetch while it chokes us.

use std::collections::HashSet;

use crate::core::lengths::ValidPieceIndex;

/// The pieces a peer named in Allowed Fast and we lack. A peer may name as
/// many as the torrent has, so none is looked for by walking them. Empty,
/// and unallocated, until the peer names one.
#[derive(Debug, Default)]
pub(crate) struct AllowedFast {
    pieces: HashSet<ValidPieceIndex>,
    // Moved by each change, so a reader that waits for one misses none that
    // leaves as many pieces as before.
    changes: u64,
}

impl AllowedFast {
    /// Whether the peer had not named `piece` yet.
    pub(crate) fn insert(&mut self, piece: ValidPieceIndex) -> bool {
        let new = self.pieces.insert(piece);
        self.changes += u64::from(new);
        new
    }

    /// Whether the peer had named `piece`.
    pub(crate) fn remove(&mut self, piece: ValidPieceIndex) -> bool {
        let named = self.pieces.remove(&piece);
        self.changes += u64::from(named);
        named
    }

    pub(crate) fn contains(&self, piece: ValidPieceIndex) -> bool {
        self.pieces.contains(&piece)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.pieces.is_empty()
    }

    pub(crate) fn changes(&self) -> u64 {
        self.changes
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.pieces.len()
    }
}
