// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Super-seeding (BEP 16): a seed tells each peer of two pieces only, and
//! hands it another once it reports one of them, or stays uninterested.
//!
//! Each hand-out takes the lock `super_seeding` and reads, under it,
//! whether the torrent still super-seeds (`on`), so none is made after
//! [`PeerStates::set_super_seeding`] turned it off.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use rand::{Rng, RngExt};
use tokio::time::Instant;

use crate::{
    core::lengths::{Lengths, ValidPieceIndex},
    type_aliases::PeerHandle,
};

use super::PeerStates;

/// How long a peer stays uninterested before it is handed another piece
/// (libtorrent `peer_connection::second_tick`).
const SUPER_SEED_UNINTERESTED: Duration = Duration::from_secs(10);

impl PeerStates {
    /// Turn super-seeding, read from `flag`, on or off (libtorrent
    /// `torrent::set_super_seeding`). Turned on, no peer is told anything.
    /// Turned off, each peer that holds a piece it was handed, or whose
    /// first pieces are still to be handed, is told every piece we have
    /// (libtorrent `peer_connection::superseed_piece(-1, -1)`).
    pub fn set_super_seeding(&self, flag: &AtomicBool, on: bool) {
        let _held = self.super_seeding.lock();
        if flag.swap(on, Ordering::Relaxed) == on || on {
            return;
        }
        self.for_each_live_mut(|_, peer| {
            if let Some(live) = peer.get_live_mut() {
                live.end_super_seed();
            }
        });
    }

    /// The connection to `handle` opens: whether its first bitfield shows
    /// the super-seed view, `on` read once. A peer shown it is owed every
    /// piece when super-seeding ends before its first two are handed; one
    /// shown what we have is never written it again. From here on the peer
    /// is told of each piece we complete ([`Self::announce_have`]), so what
    /// we have is read after this.
    pub fn first_bitfield(&self, handle: PeerHandle, on: impl Fn() -> bool) -> bool {
        let _held = self.super_seeding.lock();
        let on = on();
        self.with_live_mut(handle, "first_bitfield", |live| {
            live.open();
            if on {
                live.super_seed_shown();
            }
        });
        on
    }

    /// The pieces of the peer `handle` are known, from its first message:
    /// while `on`, it is handed two (libtorrent
    /// `bt_peer_connection::write_bitfield` under super-seeding).
    pub fn super_seed(&self, handle: PeerHandle, lengths: &Lengths, on: impl Fn() -> bool) {
        let _held = self.super_seeding.lock();
        self.with_live_mut(handle, "super_seed", |live| live.first_pieces_known());
        if on() {
            for _ in 0..2 {
                self.hand_super_seed(handle, None, lengths);
            }
        }
    }

    /// The peer `from` reported `piece`: when it was handed that piece, it
    /// is handed another in its place (libtorrent
    /// `peer_connection::incoming_have`, without `strict_super_seeding`).
    pub fn super_seed_have(
        &self,
        from: PeerHandle,
        piece: ValidPieceIndex,
        lengths: &Lengths,
        on: impl Fn() -> bool,
    ) {
        let _held = self.super_seeding.lock();
        if on() && self.super_seeded(from, piece) {
            self.hand_super_seed(from, Some(piece), lengths);
        }
    }

    /// At `now`, the peer `handle` is handed another piece if it has not
    /// been interested for longer than `SUPER_SEED_UNINTERESTED`: it may
    /// want that one (libtorrent `peer_connection::second_tick`).
    pub fn super_seed_tick(
        &self,
        handle: PeerHandle,
        now: Instant,
        lengths: &Lengths,
        on: impl Fn() -> bool,
    ) {
        let _held = self.super_seeding.lock();
        if !on() {
            return;
        }
        let uninterested = self.with_live(handle, |live| {
            live.uninterested_since()
                .is_some_and(|since| now.saturating_duration_since(since) > SUPER_SEED_UNINTERESTED)
        });
        if uninterested == Some(true) {
            self.hand_super_seed(handle, None, lengths);
        }
    }

    /// Whether the peer `handle` may ask for `piece`: only a piece it was
    /// handed (libtorrent `peer_connection::incoming_request`).
    pub fn super_seeded(&self, handle: PeerHandle, piece: ValidPieceIndex) -> bool {
        self.with_live(handle, |live| live.is_super_seeded(piece)) == Some(true)
    }

    // Hands `handle`, under the lock `super_seeding`, the piece
    // `super_seed_pick` draws. It replaces `replace`, or the older piece the
    // peer holds; a peer that lacks no piece holds none.
    fn hand_super_seed(
        &self,
        handle: PeerHandle,
        replace: Option<ValidPieceIndex>,
        lengths: &Lengths,
    ) {
        let Some(new) = self.super_seed_pick(handle, lengths, &mut crate::random::system()) else {
            return;
        };
        self.with_live_mut(handle, "super_seed", |live| {
            live.hand_super_seed(replace, new)
        });
    }

    // The piece `handle` is handed, drawn by `rng` alike among those it
    // lacks that as few live peers have as any; a piece handed to a peer,
    // this one too, counts as more than any peer count while another is
    // left (libtorrent `torrent::get_piece_to_super_seed`). `Some(None)` for
    // a peer that lacks no piece, `None` for one that is gone. The peer's
    // pieces are read in place: one walk counts the rarest, one draw picks
    // which of them, and a second walk stops at it.
    pub(super) fn super_seed_pick<R: Rng + ?Sized>(
        &self,
        handle: PeerHandle,
        lengths: &Lengths,
        rng: &mut R,
    ) -> Option<Option<ValidPieceIndex>> {
        let mut handed: Vec<u32> = Vec::new();
        self.for_each_live(|_, _, live| {
            handed.extend(live.super_seeded_pieces().map(|piece| piece.get()));
        });
        handed.sort_unstable();
        self.with_live(handle, |live| {
            // Each piece the peer lacks with its rank, in piece order; a
            // handed piece ranks past every peer count.
            let lacked = || {
                let mut handed = handed.iter().copied().peekable();
                (0..lengths.total_pieces())
                    .filter_map(|i| lengths.validate_piece_index(i))
                    .filter_map(move |piece| {
                        let index = piece.get();
                        while handed.next_if(|&h| h < index).is_some() {}
                        let is_handed = handed.next_if_eq(&index).is_some();
                        while handed.next_if_eq(&index).is_some() {}
                        if live.bitfield.get(piece.get_usize()).is_some_and(|b| *b) {
                            return None;
                        }
                        let rank = if is_handed {
                            u64::from(u32::MAX)
                        } else {
                            u64::from(self.availability.get(piece))
                        };
                        Some((piece, rank))
                    })
            };
            let (rarest, ties) = lacked().fold((u64::MAX, 0u32), |(rarest, ties), (_, rank)| {
                match rank.cmp(&rarest) {
                    std::cmp::Ordering::Less => (rank, 1),
                    std::cmp::Ordering::Equal => (rarest, ties + 1),
                    std::cmp::Ordering::Greater => (rarest, ties),
                }
            });
            if ties == 0 {
                return None;
            }
            let nth = rng.random_range(0..ties) as usize;
            lacked()
                .filter(|&(_, rank)| rank == rarest)
                .nth(nth)
                .map(|(piece, _)| piece)
        })
    }
}
