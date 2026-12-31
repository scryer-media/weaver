// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::sync::Arc;

use tracing::{info, warn};

use crate::core::lengths::ValidPieceIndex;

use crate::{
    chunk_tracker::{ChunkTracker, HaveNeededSelected},
    piece_priority::{FilePriority, PiecePriority},
    type_aliases::{PeerHandle, SharedStorage},
};

use super::{
    ManagedTorrentShared, TorrentMetadata, live::peers::PeerList, streaming::TorrentStreams,
};

pub struct TorrentStatePaused {
    pub(crate) shared: Arc<ManagedTorrentShared>,
    pub(crate) metadata: Arc<TorrentMetadata>,
    pub(crate) files: SharedStorage,
    pub(crate) chunk_tracker: ChunkTracker,
    pub(crate) streams: Arc<TorrentStreams>,
    // The peer list the next run is founded on.
    pub(crate) peers: PeerList,
}

impl TorrentStatePaused {
    pub(crate) fn prioritize(&mut self, files: &[FilePriority], pieces: &[PiecePriority]) {
        self.chunk_tracker
            .prioritize(&self.metadata.file_infos, files, pieces);
    }

    pub(crate) fn set_piece_priorities(
        &mut self,
        priorities: impl IntoIterator<Item = (ValidPieceIndex, PiecePriority)>,
    ) {
        self.chunk_tracker.set_piece_priorities(priorities);
    }

    pub(crate) fn hns(&self) -> &HaveNeededSelected {
        self.chunk_tracker.get_hns()
    }

    /// The write of `piece`, handed to the storage by a run that has ended,
    /// landed: the piece is had as one of a running torrent is, and
    /// `senders`, who sent it, are credited on the peer list (libtorrent
    /// `torrent::on_piece_verified` and `piece_passed`, which ask nothing of
    /// a pause). The run counted its bytes as fetched; the bytes checked
    /// join what the torrent moved here. No peer is told and nothing is
    /// announced: the next run does both. Returns the files it made whole,
    /// for the storage to hear of once the torrent's lock is let go.
    pub(crate) fn piece_written(
        &mut self,
        piece: ValidPieceIndex,
        senders: &std::collections::BTreeSet<PeerHandle>,
        one_per_ip: bool,
    ) -> Vec<usize> {
        let was_finished = self.hns().finished();
        let whole = self
            .chunk_tracker
            .piece_had(piece, &self.metadata.file_infos);
        self.shared.moved.lock().downloaded_bytes +=
            u64::from(self.chunk_tracker.get_lengths().piece_length(piece));
        self.peers.piece_passed(senders, one_per_ip);
        self.streams
            .wake_streams_on_piece_completed(piece, self.metadata.lengths());
        let finished = !was_finished && self.hns().finished();
        if let Err(e) = self.chunk_tracker.get_have_pieces_mut().flush(!finished) {
            warn!(id = self.shared.id, "error flushing bitfield: {e:#}");
        }
        if finished {
            info!(id = self.shared.id, "torrent finished downloading");
        }
        whole
    }
}
