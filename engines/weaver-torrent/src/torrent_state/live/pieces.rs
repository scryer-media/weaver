// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::sync::atomic::Ordering;

use crate::core::lengths::ValidPieceIndex;
use tracing::{debug, info};

use crate::{
    peer_connection::Answer,
    piece_priority::{FilePriority, PiecePriority},
    type_aliases::PeerHandle,
};

use super::peer::{LivePeerState, pieces::Pieces};

use super::{FLUSH_BITV_EVERY_BYTES, TorrentStateLive};

impl TorrentStateLive {
    pub(super) fn transmit_haves(&self, index: ValidPieceIndex) {
        if self.shared.options.disable_upload() {
            return;
        }
        self.peers.announce_have(index);
    }

    /// Our interest in the peer `live` is whether it has a piece we want and
    /// lack: a selected one we do not have, or one a stream reads next; none
    /// in upload mode. The peer is told when that changes. Returns it
    /// (libtorrent `peer_connection::do_update_interest`, not interested in
    /// a torrent that only uploads).
    pub(super) fn update_interest(&self, live: &mut LivePeerState) -> bool {
        let interesting = !self.upload_mode() && {
            let g = self.lock_read("update_interest");
            g.get_chunks().is_ok_and(|chunks| {
                let has = |p: ValidPieceIndex| live.pieces.has(p.get_usize());
                let wanted = match live.pieces.claim() {
                    Pieces::Untold | Pieces::Nothing => false,
                    // A piece is wanted and lacked until the download is
                    // finished.
                    Pieces::Everything => !chunks.is_finished(),
                    Pieces::Map(bytes) => chunks.wants_any_of(bytes),
                };
                wanted
                    || self
                        .streams
                        .iter_next_pieces(&self.lengths)
                        .any(|p| has(p) && !chunks.is_piece_have(p))
            })
        };
        if live.interest(interesting, tokio::time::Instant::now()) {
            live.tx.answer(if interesting {
                Answer::Interested
            } else {
                Answer::NotInterested
            });
        }
        interesting
    }

    /// We have `piece` now: a peer we want it of may have nothing else we
    /// want (libtorrent `torrent::piece_passed` updates the interest of each
    /// interesting peer that has the piece).
    ///
    /// Every seeder has the same pieces, so the answer for one is the answer
    /// for all: once a seeder is found still interesting the rest are left
    /// as they are, and the torrent's lock is taken once for them, not once
    /// each for every piece that passes. Leaving a peer alone writes
    /// nothing, so it cannot undo what a later piece's pass tells it.
    pub(super) fn update_interest_of_holders(&self, piece: ValidPieceIndex) {
        let mut seeders_interesting = false;
        self.peers.for_each_live_mut(|_, peer| {
            let Some(live) = peer.get_live_mut() else {
                return;
            };
            // Ours now, it is no longer the peer's to offer (libtorrent
            // `peer_connection::announce_piece`).
            live.allowed_fast_from_peer.remove(piece);
            if live.is_interesting() && live.pieces.has(piece.get_usize()) {
                if live.seeder && seeders_interesting {
                    return;
                }
                let interesting = self.update_interest(live);
                if live.seeder {
                    seeders_interesting = interesting;
                }
            }
        });
    }

    /// The files' levels changed; see [`crate::chunk_tracker::ChunkTracker::prioritize`].
    pub(crate) fn prioritize(
        &self,
        files: &[FilePriority],
        pieces: &[PiecePriority],
    ) -> anyhow::Result<()> {
        let hns = {
            let mut g = self.lock_write("prioritize");
            let hns = g
                .get_pieces_mut()?
                .prioritize(&self.metadata.file_infos, files, pieces);
            self.settle_finish(g)?;
            hns
        };
        // The peers' requesters look again at what they may ask for, and
        // whether we want anything at all (libtorrent
        // `torrent::update_piece_priorities` calls `update_interest` on
        // every peer).
        self.new_pieces_notify.notify_waiters();
        // With the state lock released. A dying peer holds its shard of the peer table
        // while it asks whether the torrent is finished (on_peer_died), so touching the
        // table under the state lock is the reverse order, and the two deadlock.
        self.update_upload_only();
        if !hns.finished() {
            self.reconnect_all_not_needed_peers();
        }
        Ok(())
    }

    pub(crate) fn set_piece_priorities(
        &self,
        priorities: impl IntoIterator<Item = (ValidPieceIndex, PiecePriority)>,
    ) -> anyhow::Result<()> {
        let hns = {
            let mut g = self.lock_write("set_piece_priorities");
            let hns = g.get_pieces_mut()?.set_piece_priorities(priorities);
            self.settle_finish(g)?;
            hns
        };
        // As in prioritize().
        self.new_pieces_notify.notify_waiters();
        // Wanting a skipped piece again may make peers we let go useful. With the
        // state lock released, for the reason given in prioritize().
        self.update_upload_only();
        if !hns.finished() {
            self.reconnect_all_not_needed_peers();
        }
        Ok(())
    }

    // Peer `peer` is known to have sent bad data of `piece`, which failed
    // its hash check: whether it may be banned for that (libtorrent
    // `peer_connection::received_invalid_data`). A web seed serves none of
    // what the piece lies in from then on and has its pieces told again,
    // and may be banned only when it is left nothing to serve
    // (`web_peer_connection::received_invalid_data`); any other peer may.
    pub(super) fn received_invalid_data(&self, peer: PeerHandle, piece: ValidPieceIndex) -> bool {
        let Some(have) = self
            .shared
            .web_seeds
            .piece_failed(peer, piece, &self.web_layout)
        else {
            return true;
        };
        let nothing_left = !have.any();
        self.peers.update_bitfield(peer, have);
        nothing_left
    }

    /// `peers` sent bad data of `piece`: each loses points and goes on
    /// parole; one at the floor, or `known_bad`, the bad data known to be
    /// its, when its connection lets it go for that, is banned (libtorrent
    /// `torrent::penalize_peers`). A peer whose entry moved since it sent
    /// is penalized where it is listed now, found and penalized under one
    /// hold of the list's admission lock
    /// ([`PeerStates::for_senders`](super::peers::PeerStates::for_senders)),
    /// as libtorrent's blocks keep their `torrent_peer` across
    /// `peer_list::update_peer_port`. A peer that sent under both handles is
    /// penalized once, as libtorrent's set of `torrent_peer`s names it once.
    /// The bans are made once the lock is let go.
    pub(super) fn penalize_peers(
        &self,
        peers: impl IntoIterator<Item = PeerHandle>,
        piece: ValidPieceIndex,
        known_bad: bool,
    ) {
        let peers: Vec<PeerHandle> = peers.into_iter().collect();
        // Whether each may be banned for the bad data, read before the lock
        // is taken: a web seed is told here, under the seeds' own lock, and
        // its handle never moves; any other sender may be banned wherever it
        // is listed.
        let bannable: std::collections::HashMap<PeerHandle, bool> = if known_bad {
            let mut asked = std::collections::HashMap::new();
            for &peer in &peers {
                asked
                    .entry(peer)
                    .or_insert_with(|| self.received_invalid_data(peer, piece));
            }
            asked
        } else {
            std::collections::HashMap::new()
        };
        let mut to_ban = Vec::new();
        self.peers.for_senders(peers, |sent, now| {
            let bannable = bannable.get(&sent).copied().unwrap_or(false);
            let ban = self
                .peers
                .with_peer_mut(now, "piece_failed", |p| {
                    p.piece_failed(bannable, &self.peers)
                })
                .unwrap_or(bannable);
            if ban {
                to_ban.push(now);
            }
        });
        for peer in to_ban {
            self.ban_for_bad_data(peer);
        }
    }

    /// `peers` sent the blocks of a piece that passed its hash check: each
    /// earns a point and leaves parole (libtorrent `torrent::piece_passed`
    /// over the piece's set of `downloaders`). A peer whose entry moved
    /// since it sent is credited where it is listed now, and once, as
    /// [`Self::penalize_peers`] penalizes it.
    pub(super) fn credit_peers(&self, peers: impl IntoIterator<Item = PeerHandle>) {
        self.peers.for_senders(peers, |_, now| {
            self.peers
                .with_peer_mut(now, "piece_passed", |p| p.piece_passed(&self.peers));
        });
    }

    /// The storage is told of every piece queued again since it was last
    /// told: a piece that took room gives it back, and its blocks are
    /// written block by block from then on. Each is noted with the upload
    /// mode count it was given back at, before its storage writes the blocks
    /// it held, so a failure of those writes is read against that count.
    pub(super) fn spill_requeued(&self) {
        let requeued = match self.lock_write("requeued").get_pieces_mut() {
            Ok(pieces) => pieces.take_requeued(),
            Err(_) => return,
        };
        if requeued.is_empty() {
            return;
        }
        let epoch = self.upload_epoch();
        {
            let mut given_back = self.given_back.lock();
            for piece in &requeued {
                given_back.insert(piece.get(), epoch);
            }
        }
        for piece in requeued {
            self.files.on_piece_requeued(piece);
        }
    }

    /// The piece did not pass its hash check, or the storage refused it: it
    /// is downloaded again.
    pub(super) fn requeue_piece(&self, piece: ValidPieceIndex) -> anyhow::Result<()> {
        // A block of it a web seed kept is not used.
        self.shared.web_seeds.drop_saved_of(piece.get());
        // What it was given back at is over: fetched again, it is given back
        // anew, if at all.
        self.take_given_back(piece.get());
        // Before it is queued again, so the storage has let go of the failed
        // bytes by the time another peer is handed the piece.
        if let Err(e) = self.files.on_piece_hash_failed(piece) {
            debug!(
                ?piece,
                "file storage errored in on_piece_hash_failed(): {e:#}"
            );
        }
        self.lock_write("mark_piece_broken")
            .get_pieces_mut()?
            .mark_piece_hash_failed(piece);
        self.new_pieces_notify.notify_waiters();
        Ok(())
    }

    /// The checked piece, which the storage took, is had (libtorrent
    /// `torrent::we_have` and `file_completed_alert`). It is marked, counted
    /// for the run and into its files, and the finish settled, in one hold
    /// of the lock: whoever sees the torrent finished sees every had piece
    /// counted, in the totals and in its files. Each file it made whole is
    /// told to the storage once the lock is let go, so after the finish
    /// rings when the piece is the last.
    pub(super) fn on_piece_completed(&self, id: ValidPieceIndex) -> anyhow::Result<()> {
        // A block of it a web seed kept is not used: dropped before the
        // piece is had, so what follows from the piece, a `completed`
        // announce among it, counts the block. One kept after the piece is
        // had drops itself when it sees so; one kept in between is dropped
        // here once the piece is had.
        self.shared.web_seeds.drop_saved_of(id.get());
        let whole = self.count_piece_had(id)?;
        self.shared.web_seeds.drop_saved_of(id.get());
        for file in whole {
            self.files.on_file_completed(file);
        }
        Ok(())
    }

    /// A piece put in the storage by hand is had, as one fetched and stored
    /// is; nothing for one had already.
    #[cfg(feature = "test-support")]
    pub fn stored_by_hand(&self, piece: u32) -> anyhow::Result<()> {
        let Some(id) = self.lengths.validate_piece_index(piece) else {
            anyhow::bail!(crate::torrent_state::AskFault::NoPiece { piece });
        };
        if self
            .lock_read("stored_by_hand")
            .get_chunks()?
            .is_piece_have(id)
        {
            return Ok(());
        }
        self.on_piece_completed(id)
    }

    /// The piece marked had and counted, under the write lock, and what
    /// follows from it. Returns the files it made whole, padding left out;
    /// empty, and unallocated, when it made none.
    fn count_piece_had(&self, id: ValidPieceIndex) -> anyhow::Result<Vec<usize>> {
        let mut g = self.lock_write("on_piece_completed");
        let locked = &mut **g;
        let whole = locked
            .get_pieces_mut()?
            .piece_had(id, &self.metadata.file_infos);
        let piece_len = u64::from(self.lengths.piece_length(id));
        self.stats
            .downloaded_and_checked_bytes
            .fetch_add(piece_len, Ordering::Release);
        self.stats
            .downloaded_and_checked_pieces
            .fetch_add(1, Ordering::Release);
        self.stats
            .have_bytes
            .fetch_add(piece_len, Ordering::Relaxed);
        self.streams
            .wake_streams_on_piece_completed(id, self.metadata.lengths());

        locked.unflushed_bitv_bytes += piece_len;
        if locked.unflushed_bitv_bytes >= FLUSH_BITV_EVERY_BYTES {
            locked.try_flush_bitv(&self.shared, true)
        }

        if locked.get_chunks()?.get_selected_pieces()[id.get_usize()]
            && locked.get_chunks()?.is_finished()
            && !locked.finished
        {
            info!(id = self.shared.id, "torrent finished downloading");
        }
        self.settle_finish(g)?;
        Ok(whole)
    }
}
