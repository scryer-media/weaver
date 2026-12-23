// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The pieces of a torrent that another writer of the same files wrote over.
// A torrent that seeds files another one owns says so to its session by
// sharing one of these with whatever writes them: a piece written over is
// not served until it passed its check again, and none is while a write to
// it is under way. One that fails is not served until it is written again.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use parking_lot::Mutex;

/// The pieces of one torrent written over by another writer of its files.
#[derive(Debug, Default)]
pub struct Rewritten {
    pieces: Mutex<Pieces>,
}

#[derive(Debug, Default)]
struct Pieces {
    // Those not known to be right, each until it passes its check.
    doubted: HashMap<u32, Doubted>,
    // Told apart from every write before it.
    turn: u64,
}

#[derive(Debug, Default)]
struct Doubted {
    // The writes under way.
    writing: usize,
    // The last write to end.
    turn: u64,
    // It failed its check since then.
    failed: bool,
}

/// What stands between a piece and a peer that asks for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Doubt {
    /// Nothing: it was not written over, or passed since.
    None,
    /// It is checked first. The write it was left by, which the check's
    /// outcome names.
    Unchecked(Turn),
    /// It is being written, or failed and was not written since.
    Refused,
}

/// Which write a check of a piece looked at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Turn(u64);

/// A write over some pieces, under way until this is dropped, whether it
/// was made or given up.
#[derive(Debug)]
pub struct Rewriting {
    of: Arc<Rewritten>,
    pieces: Range<u32>,
}

impl Rewritten {
    /// A write over `pieces` begins.
    pub fn writing(self: &Arc<Self>, pieces: Range<u32>) -> Rewriting {
        let mut state = self.pieces.lock();
        for piece in pieces.clone() {
            state.doubted.entry(piece).or_default().writing += 1;
        }
        drop(state);
        Rewriting {
            of: Arc::clone(self),
            pieces,
        }
    }

    pub(crate) fn doubt(&self, piece: u32) -> Doubt {
        match self.pieces.lock().doubted.get(&piece) {
            None => Doubt::None,
            Some(doubted) if doubted.writing > 0 || doubted.failed => Doubt::Refused,
            Some(doubted) => Doubt::Unchecked(Turn(doubted.turn)),
        }
    }

    /// A check of `piece`, begun as `turn` stood, ended: what it says of the
    /// piece holds unless a write came since.
    pub(crate) fn checked(&self, piece: u32, turn: Turn, passed: bool) {
        let mut state = self.pieces.lock();
        let Some(doubted) = state
            .doubted
            .get_mut(&piece)
            .filter(|doubted| doubted.writing == 0 && doubted.turn == turn.0)
        else {
            return;
        };
        if passed {
            state.doubted.remove(&piece);
        } else {
            doubted.failed = true;
        }
    }
}

impl Drop for Rewriting {
    fn drop(&mut self) {
        let mut state = self.of.pieces.lock();
        state.turn += 1;
        let turn = state.turn;
        for piece in self.pieces.clone() {
            if let Some(doubted) = state.doubted.get_mut(&piece) {
                doubted.writing -= 1;
                doubted.turn = turn;
                doubted.failed = false;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn(of: &Rewritten, piece: u32) -> Turn {
        match of.doubt(piece) {
            Doubt::Unchecked(turn) => turn,
            other => panic!("piece {piece} is {other:?}"),
        }
    }

    #[test]
    fn a_piece_written_over_is_served_only_once_it_passed() {
        let of = Arc::new(Rewritten::default());
        assert_eq!(of.doubt(1), Doubt::None);
        let first = of.writing(1..3);
        let second = of.writing(2..3);
        assert_eq!(of.doubt(1), Doubt::Refused);
        drop(first);
        // Another write to it is still under way.
        assert_eq!(of.doubt(2), Doubt::Refused);
        drop(second);
        of.checked(1, turn(&of, 1), true);
        assert_eq!(of.doubt(1), Doubt::None);
        of.checked(2, turn(&of, 2), false);
        assert_eq!(of.doubt(2), Doubt::Refused);
        // Written again, it is checked again.
        drop(of.writing(2..3));
        of.checked(2, turn(&of, 2), true);
        assert_eq!(of.doubt(2), Doubt::None);
    }

    #[test]
    fn a_check_a_write_overtook_says_nothing_of_the_piece() {
        let of = Arc::new(Rewritten::default());
        drop(of.writing(0..1));
        let before = turn(&of, 0);
        let under_way = of.writing(0..1);
        of.checked(0, before, true);
        assert_eq!(of.doubt(0), Doubt::Refused);
        drop(under_way);
        of.checked(0, before, true);
        assert_ne!(turn(&of, 0), before);
    }
}
