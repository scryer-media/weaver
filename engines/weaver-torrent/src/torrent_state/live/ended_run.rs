// SPDX-License-Identifier: GPL-3.0-or-later

//! The write of a checked piece that ends after the run that handed the
//! piece to its storage did.

use tracing::{debug, warn};

use crate::{
    api::TorrentIdOrHash,
    chunk_tracker::HandOver,
    core::lengths::ValidPieceIndex,
    session_stats::swarm,
    torrent_state::{ManagedTorrentHandle, ManagedTorrentShared, ManagedTorrentState},
};

use super::{
    HashJob, Returned, Stored, TorrentStateLive, blocks::piece_stored, upload::BEFORE_RUN,
};

impl ManagedTorrentShared {
    // The torrent itself, while its session has it: one removed, or removed
    // and added again, is not it.
    fn in_its_session(&self) -> Option<ManagedTorrentHandle> {
        let session = self.session.upgrade()?;
        let torrent = session.get(TorrentIdOrHash::Id(self.id))?;
        std::ptr::eq(&*torrent.shared, self).then_some(torrent)
    }
}

impl TorrentStateLive {
    // Whether `piece` waits for the write it was handed over for as
    // `handed`.
    fn awaits_write(&self, piece: ValidPieceIndex, handed: HandOver) -> bool {
        self.lock_read("awaits_write")
            .get_chunks()
            .is_ok_and(|chunks| chunks.is_handed_over(piece, handed))
    }

    // `piece`, while it waits for that write, is queued again: no result of
    // the write is acted on.
    fn release_handed_over(&self, piece: ValidPieceIndex, handed: HandOver) {
        if self.awaits_write(piece, handed)
            && let Ok(pieces) = self.lock_write("release_handed_over").get_pieces_mut()
        {
            pieces.mark_piece_hash_failed(piece);
        }
    }
}

impl HashJob {
    // The storage's write of the piece ended after the run did. The piece is
    // the torrent's all the same (libtorrent `torrent::on_piece_verified`
    // drops the verdict only of a torrent aborted or deleted, or of a picker
    // since replaced): while the torrent is in its session and its pieces
    // still wait for this very hand-over, the piece is had, or fetched again,
    // in the paused torrent, or in the run it was resumed into. Of any other
    // torrent, as one removed, in error or checking its files anew, nothing
    // is changed.
    //
    // No storage turn is held while the torrent's lock is waited for: a
    // pause holds that lock while it waits for the turns.
    pub(super) fn stored_after_its_run(mut self, returned: Returned) {
        let Returned { handed, mut stored } = returned;
        let piece = self.chunk.piece_index;
        let Some(torrent) = self.state.shared.in_its_session() else {
            return;
        };
        // Whether the storage was told the piece is lost.
        let mut told = false;
        loop {
            let mut g = torrent.locked.write();
            let run = match &mut g.state {
                ManagedTorrentState::Paused(paused)
                    if paused.chunk_tracker.is_handed_over(piece, handed) =>
                {
                    let files = paused.files.clone();
                    let swarm = &self.state.session_stats.swarm;
                    if let Stored::Written(Ok(()), _) = stored {
                        let whole = paused.piece_written(
                            piece,
                            &self.senders.participants(),
                            self.state.peers.one_per_ip(),
                        );
                        drop(g);
                        swarm.piece_check(swarm::PieceCheck::Passed);
                        for file in whole {
                            files.on_file_completed(file);
                        }
                        return;
                    }
                    if told {
                        paused.chunk_tracker.mark_piece_broken_if_not_have(piece);
                        return;
                    }
                    drop(g);
                    if let Stored::Written(Err(e), _) =
                        std::mem::replace(&mut stored, Stored::Dropped)
                    {
                        warn!(
                            id = self.state.shared.id,
                            "the storage refused piece={piece}: {e:#}"
                        );
                        swarm.piece_check(swarm::PieceCheck::StorageRefused);
                    }
                    // Before it is queued again, as in a run, and with the
                    // torrent's lock let go: the storage may wait.
                    if let Err(e) = files.on_piece_hash_failed(piece) {
                        debug!(
                            ?piece,
                            "file storage errored in on_piece_hash_failed(): {e:#}"
                        );
                    }
                    told = true;
                    continue;
                }
                ManagedTorrentState::Live(run) => run.clone(),
                _ => return,
            };
            // A pause holds the torrent's lock until the torrent is paused,
            // so a run found ended here was ended by its session, or by an
            // error: the piece goes back to its queue.
            if run.ended() {
                run.release_handed_over(piece, handed);
                return;
            }
            drop(g);
            // Paused since: looked at again.
            let Some(_turn) = run.storage_turn() else {
                continue;
            };
            if !run.awaits_write(piece, handed) {
                return;
            }
            let settled = match stored {
                // The write was made before this run: its refusal says
                // nothing of the room there is now.
                Stored::Written(written, _) => piece_stored(
                    &run,
                    &self.counters,
                    &self.chunk,
                    self.time.take(),
                    self.senders,
                    BEFORE_RUN,
                    written,
                ),
                Stored::Dropped => run.requeue_piece(piece),
            };
            if let Err(e) = settled {
                debug!(?piece, "a piece written after its run: {e:#}");
            }
            return;
        }
    }
}
