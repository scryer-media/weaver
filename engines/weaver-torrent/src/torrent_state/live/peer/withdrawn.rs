// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! The requests to a peer we stopped waiting for and it has yet to answer.

use std::collections::{HashMap, hash_map::Entry};

use crate::core::lengths::{ChunkInfo, ValidPieceIndex};

/// The requests taken back from a peer: a count of all it has not answered,
/// and, of a peer that speaks the fast extension, which blocks they were for.
///
/// A Reject names a block, not a request. The connection keeps the requests
/// for one block in order, and at most one of them is outstanding, the
/// latest: a Reject answers a request taken back while any for its block is
/// here, and the outstanding one only once none is.
///
/// The count is approximate, as a plain peer drops requests without a word
/// (BEP 3) and one need not answer a request we cancelled.
#[derive(Debug, Default)]
pub(super) struct Withdrawn {
    unanswered: u32,
    // Empty for a plain peer, which rejects nothing, so its requests would
    // stay here for good.
    blocks: HashMap<ChunkInfo, u32>,
}

impl Withdrawn {
    /// The request for `chunk` was taken back from a peer that answers every
    /// request when `fast` holds (BEP 6).
    pub(super) fn add(&mut self, chunk: ChunkInfo, fast: bool) {
        self.unanswered = self.unanswered.saturating_add(1);
        if fast {
            *self.blocks.entry(chunk).or_default() += 1;
        }
    }

    /// The peer answered with `chunk`, for which no request is outstanding:
    /// whether it had a request taken back to answer.
    pub(super) fn answer(&mut self, chunk: ChunkInfo) -> bool {
        self.answer_block(chunk) || self.answer_any()
    }

    /// The peer answered `chunk`: whether that is a request for this very
    /// block taken back.
    pub(super) fn answer_block(&mut self, chunk: ChunkInfo) -> bool {
        let Entry::Occupied(mut requests) = self.blocks.entry(chunk) else {
            return false;
        };
        if *requests.get() > 1 {
            *requests.get_mut() -= 1;
        } else {
            requests.remove();
        }
        self.unanswered = self.unanswered.saturating_sub(1);
        true
    }

    /// Whether the peer has yet to answer a request taken back for a block
    /// of a piece `of` accepts.
    pub(super) fn any(&self, of: impl Fn(ValidPieceIndex) -> bool) -> bool {
        self.blocks.keys().any(|chunk| of(chunk.piece_index))
    }

    /// The peer answered some request taken back: whether it had any left to
    /// answer.
    pub(super) fn answer_any(&mut self) -> bool {
        let any = self.unanswered > 0;
        self.unanswered = self.unanswered.saturating_sub(1);
        any
    }
}
