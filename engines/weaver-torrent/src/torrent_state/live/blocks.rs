// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use super::{hash_fetch, smart_ban};
use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use crate::buffers::ByteBuf;
use crate::core::lengths::{ChunkInfo, ValidPieceIndex};
use crate::peer_protocol::Piece;
use anyhow::Context;
use tracing::{debug, error, trace, warn};

use crate::{
    chunk_tracker::ChunkMarkingResult,
    disk::Block,
    file_ops::{Verdict, inconsistent_hashes},
    piece_tracker::Arrival,
    session_stats::{
        disk::DiskOp,
        swarm::{self, Direction},
    },
    storage::BlockRoom,
    torrent_state::stats::TorrentTotals,
    type_aliases::PeerHandle,
};

use super::peer::{
    RemoveInflightRequestResult, stats::atomic::PeerCountersAtomic as AtomicPeerCounters,
};

use super::{
    Admitted, HashJob, Landed, Marked, PeerHandler, PieceCheck, TorrentStateLive, WriteJob, Written,
};

impl PeerHandler {
    /// Checks the block the peer sent names a chunk of the torrent, counts
    /// the `moved` of its bytes that came over the connection as payload
    /// received, and takes it off the peer's requests: the block's chunk.
    pub(super) fn received_block(
        &self,
        index: u32,
        begin: u32,
        len: usize,
        moved: u64,
    ) -> anyhow::Result<ChunkInfo> {
        self.state
            .lengths
            .validate_piece_index(index)
            .with_context(|| format!("peer sent an invalid piece {index}"))?;
        // A block as it is asked for: in a torrent without v1 hashes, cut
        // at its file's end, and none of padding alone (libtorrent
        // `peer_connection::incoming_piece` against `torrent::to_req`).
        let chunk_info = match self.state.metadata.pads.received_chunk(
            &self.state.lengths,
            index,
            begin,
            len.try_into().context(BlockFault::TooLong)?,
        ) {
            Some(i) => i,
            None => {
                anyhow::bail!(BlockFault::Invalid { index, begin, len });
            }
        };

        // Peer chunk/byte counters.
        self.counters
            .fetched_bytes
            .fetch_add(moved, Ordering::Relaxed);
        self.counters.fetched_chunks.fetch_add(1, Ordering::Relaxed);
        // The block arrived whole, so it counts whether or not its peer is
        // still on the list. This one is used to calculate download speed.
        self.state.count_moved(TorrentTotals {
            fetched_bytes: moved,
            ..Default::default()
        });
        self.state
            .session_stats
            .counters
            .fetched_bytes
            .fetch_add(moved, Ordering::Relaxed);
        self.count_bytes(Direction::In, swarm::ByteKind::Payload, moved);

        // A block we had stopped waiting for, or never asked for, is data
        // all the same: whether it is written is the piece tracker's call,
        // which writes a block the piece lacks and counts one it holds as
        // redundant, and the peer is kept either way (libtorrent
        // `peer_connection::start_receive_piece` queues an unrequested
        // block as not wanted, and `incoming_piece` writes it unless the
        // picker holds it, then counting it redundant).
        self.live_mut("inflight_requests.remove", |h| {
            match h.remove_inflight_request(&chunk_info) {
                RemoveInflightRequestResult::Expected => {
                    self.swarm().block(swarm::BlockArrival::Requested);
                }
                RemoveInflightRequestResult::LateCanceled => {
                    self.swarm().block(swarm::BlockArrival::Cancelled);
                    trace!(?chunk_info, "peer sent a block after we cancelled it");
                }
                RemoveInflightRequestResult::Unexpected => {
                    self.swarm().block(swarm::BlockArrival::Unrequested);
                    debug!(
                        ?chunk_info,
                        inflight = ?h.inflight_requests_debug(),
                        "peer sent a block we did not ask for"
                    );
                }
            }
        })
        .context(BlockFault::NoPeer)?;

        Ok(chunk_info)
    }

    pub(super) async fn on_received_piece(&self, piece: Piece<ByteBuf<'_>>) -> anyhow::Result<()> {
        let moved = piece.len() as u64;
        self.on_received_piece_moved(piece, moved).await
    }

    /// A block received, `moved` of its bytes over the connection: all of
    /// a peer's, and of a web seed's those not made here as a pad file's
    /// zeros (libtorrent `web_peer_connection::incoming_zeroes` counts
    /// none of them as received).
    pub(super) async fn on_received_piece_moved(
        &self,
        piece: Piece<ByteBuf<'_>>,
        moved: u64,
    ) -> anyhow::Result<()> {
        let chunk_info = self.received_block(piece.index, piece.begin, piece.len(), moved)?;
        if self
            .state
            .files
            .writes_piece_to_memory(chunk_info.piece_index)
            && self.land_here(&piece, chunk_info).await?
        {
            return Ok(());
        }
        // Copied into a buffer of its own, for the disk threads to write,
        // and waited for: a message read in place holds its connection's
        // read buffer, so the connection reads on once the block is
        // written and, when it was its piece's last, the piece checked.
        let (first, second) = piece.data();
        let mut buf = self.state.shared.spawner.pool().take();
        let into = buf.as_mut_slice();
        into[..first.len()].copy_from_slice(first);
        into[first.len()..piece.len()].copy_from_slice(second);
        let block = Block::new(piece.index, piece.begin, piece.len(), buf);
        self.write_aside(block, chunk_info, true).await
    }

    // The connection's reads wait for room, or resume. Waiting, it gives
    // back the pieces it owns that took a block, and the room they hold, where
    // pieces are held in memory. Where every piece is written block by block,
    // a piece holds no room, so it is kept: given back, the blocks the
    // connection holds or the disk threads have queued would be neither
    // asked, being written nor received, and asked of the peer again.
    //
    // The pieces are given back under the connection's own hold of its
    // peer, so a link that replaced this one keeps its pieces.
    fn wait_for_room(&self, waiting: bool) {
        let gives_back = waiting && self.state.files.writes_to_memory();
        let released = self.live_mut("room", |live| {
            live.set_waiting_for_room(waiting);
            if !gives_back {
                return 0;
            }
            self.state
                .lock_write("room_wait")
                .get_pieces_mut()
                .map_or(0, |pieces| {
                    pieces.release_started_pieces_owned_by(self.addr)
                })
        });
        if !waiting {
            return;
        }
        self.swarm().request_event(swarm::RequestEvent::RoomWait);
        let Some(released) = released.filter(|_| gives_back) else {
            return;
        };
        debug!(released, "waiting for room");
        if released > 0 {
            self.state.spill_requeued();
            self.state.new_pieces_notify.notify_waiters();
        }
    }

    // `attempt` until it has room, None while it has not. Refused, the
    // connection stops reading until the storage rings that it has room
    // again, its requests standing and their timers stopped, and, where
    // pieces are held in memory, gives back the pieces it owns that took a
    // block, for any peer to finish: a connection that waits for room holds
    // none. Each ring is answered by a
    // look at the budget for `bytes` first, so the connections waiting on
    // one torrent go back to waiting when there is too little, and only
    // those that may fit go through the torrent's lock again. None when the
    // run ends meanwhile.
    async fn with_room<T>(&self, bytes: u64, mut attempt: impl FnMut() -> Option<T>) -> Option<T> {
        let state = &self.state;
        let mut waiting = false;
        let mut look = false;
        // Tried first with no wait set up: nearly every attempt has room,
        // and one set up takes the room signal's lock, which every
        // connection of the torrent shares, twice a block.
        if let Some(got) = attempt() {
            return Some(got);
        }
        let got = loop {
            let rung = state.room_notify.notified();
            let mut rung = std::pin::pin!(rung);
            rung.as_mut().enable();
            if !look || state.files.room_for(bytes, &state.room_notify) {
                if let Some(got) = attempt() {
                    break Some(got);
                }
                if !waiting {
                    waiting = true;
                    self.wait_for_room(true);
                }
            }
            tokio::select! {
                () = rung => look = true,
                () = state.cancellation_token.cancelled() => break None,
            }
        };
        if waiting {
            self.wait_for_room(false);
        }
        got
    }

    /// A block received into its own buffer moves to the disk threads, which
    /// write it, check its piece when it was the last, and hand the buffer
    /// back (libtorrent `peer_connection::incoming_piece` queues
    /// `disk_interface::async_write`, and the torrent takes the completion,
    /// `peer_connection::on_disk_write_complete`). A block the storage keeps
    /// in memory is copied there here.
    pub(super) async fn queue_block(&self, block: Block) -> anyhow::Result<()> {
        let chunk_info =
            self.received_block(block.index, block.begin, block.len(), block.len() as u64)?;
        if self
            .state
            .files
            .writes_piece_to_memory(chunk_info.piece_index)
            && self.land_here(&block.piece(), chunk_info).await?
        {
            return Ok(());
        }
        self.write_aside(block, chunk_info, false).await
    }

    // The block goes to the disk threads, never written on this thread,
    // whatever thread it is: a uTP connection's task runs on a thread every
    // stream of its shard shares. A block of a storage that holds pieces in
    // memory holds its own room for its write first: its piece holds none.
    // With `wait`, the connection waits until the block is written and,
    // when it was its piece's last, the piece checked. The block is being
    // written from here, before its write is queued: a piece given back
    // meanwhile keeps it, and no other copy of it is taken (libtorrent
    // `peer_connection::incoming_piece` calls `piece_picker::mark_as_writing`
    // before `disk_interface::async_write`).
    async fn write_aside(
        &self,
        mut block: Block,
        chunk_info: ChunkInfo,
        wait: bool,
    ) -> anyhow::Result<()> {
        let state = &self.state;
        if !mark_writing(state, self.addr, block.len(), &chunk_info)? {
            return Ok(());
        }
        let marked = Marked(Some((state.clone(), chunk_info)));
        let bytes = block.len() as u64;
        let room = self
            .with_room(bytes, || {
                match state.files.hold_block(bytes, &state.room_notify) {
                    BlockRoom::Free => Some(None),
                    BlockRoom::Held(room) => Some(Some(room)),
                    BlockRoom::Refused => None,
                }
            })
            .await;
        // The run ended while it waited: the block is fetched again in a
        // later run.
        let Some(room) = room else {
            return Ok(());
        };
        let pool = block.buf_mut().pool().clone();
        if self.disk.queued(pool.charge(block.buf_mut())) {
            state.shared.spawner.stats().peer_stopped();
        }
        let (ended, end) = if wait {
            let (ended, end) = tokio::sync::oneshot::channel();
            (Some(ended), Some(end))
        } else {
            (None, None)
        };
        state.shared.spawner.disk().push(WriteJob {
            state: state.clone(),
            tx: self.tx.clone(),
            addr: self.addr,
            counters: self.counters.clone(),
            chunk: chunk_info,
            block,
            room,
            marked,
            written: Written(Some(self.disk.clone())),
            ended,
            _run: state.tasks.token(),
        });
        if let Some(end) = end {
            let since = std::time::Instant::now();
            // Dropped unsent once the write, and any check, is over,
            // however it ended.
            let _ = end.await;
            state.shared.spawner.stats().check_waited(since);
        }
        Ok(())
    }

    /// The pool that counts what this connection has waiting for the disk:
    /// whole pieces where the storage holds them in memory, blocks where it
    /// writes them as they come.
    pub(super) fn waits_pool(&self) -> &crate::disk::BlockPool {
        let spawner = &self.state.shared.spawner;
        if self.state.files.writes_to_memory() {
            spawner.checks()
        } else {
            spawner.pool()
        }
    }

    /// Copies the block into the piece its storage holds in memory, on this
    /// connection's turn: a copy takes no blocking thread. When it was its
    /// piece's last, the piece is checked on the hashing thread, never here,
    /// with this connection back at its socket. False, the block unwritten,
    /// when its piece turns out to go to its files, its first block from a
    /// peer that does not own it or one of a piece given back meanwhile: it
    /// then goes to the disk threads.
    async fn land_here(
        &self,
        piece: &Piece<ByteBuf<'_>>,
        chunk_info: ChunkInfo,
    ) -> anyhow::Result<bool> {
        let state = &self.state;
        let spawner = &state.shared.spawner;
        // The piece's first block takes its room as it lands. A peer that
        // sends each piece's blocks in the order asked finishes the piece it
        // holds room for before it sends another's, so it never waits
        // holding room.
        let piece_len = u64::from(state.lengths.piece_length(chunk_info.piece_index));
        let landed = self
            .with_room(piece_len, || {
                let mut no_room = false;
                let mut moved = false;
                let landed = land_block_or_hold(
                    state,
                    self.addr,
                    piece,
                    &chunk_info,
                    &mut no_room,
                    &mut moved,
                );
                (!no_room).then_some((landed, moved))
            })
            .await;
        // The run ended while it waited: the block is fetched again in a
        // later run.
        let Some((landed, moved)) = landed else {
            return Ok(true);
        };
        if moved {
            return Ok(false);
        }
        let landed =
            landed.with_context(|| format!("error processing received chunk {chunk_info:?}"))?;
        let Some((time, senders, piece_check)) = landed else {
            return Ok(true);
        };
        // The piece is out of flight and out of the queue from here until its
        // verdict, so its check belongs to the torrent, not to this
        // connection, and goes on when the connection ends (libtorrent
        // `torrent::verify_piece` posts the hash job bound to the torrent,
        // `shared_from_this()`, and `torrent::on_piece_verified` takes its
        // verdict whatever became of the sender).
        //
        // The whole piece waits in the storage's memory for the hashing
        // thread and then for its write: it is counted until both are
        // done, and the connection stops reading with the piece that
        // leaves the count past its high mark (libtorrent
        // `peer_connection::incoming_piece`, `m_outstanding_writing_bytes`
        // against `max_queued_disk_bytes`, allows each connection one
        // block more; a whole piece more is not allowed here).
        let (charge, waiting) = spawner.checks().charge_bytes(piece_len);
        if self.disk.queued_piece(charge) {
            spawner.stats().peer_stopped();
        }
        spawner.hash().push(HashJob {
            check: piece_check,
            state: self.state.clone(),
            tx: self.tx.clone(),
            addr: self.addr,
            counters: self.counters.clone(),
            chunk: chunk_info,
            time,
            senders,
            waiting: Some(waiting),
            written: Written(Some(self.disk.clone())),
            queued: Some(spawner.check_queued()),
            ended: None,
            stored: None,
            _run: self.state.tasks.token(),
        });
        Ok(true)
    }
}

// Writes the block, and when it was the piece's last, hands back the
// piece's download time and senders for its check.
#[cfg(test)]
pub(super) fn land_block(
    state: &Arc<TorrentStateLive>,
    addr: PeerHandle,
    piece: &Piece<ByteBuf<'_>>,
    chunk_info: &ChunkInfo,
) -> Landed {
    let mut landed = Vec::with_capacity(1);
    land_blocks(state, &[(addr, piece, *chunk_info)], &mut landed);
    landed.pop().unwrap_or(Ok(None))
}

// [`land_block`] on the connection's task, into memory only: a block whose
// piece has no room is left unwritten and `no_room` set, for its connection
// to land it again once there is room, and one its storage would write to a
// file is left unwritten and `moved` set, for its connection to hand it to
// the disk threads.
fn land_block_or_hold(
    state: &Arc<TorrentStateLive>,
    addr: PeerHandle,
    piece: &Piece<ByteBuf<'_>>,
    chunk_info: &ChunkInfo,
    no_room: &mut bool,
    moved: &mut bool,
) -> Landed {
    let mut landed = Vec::with_capacity(1);
    land_blocks_or_hold(
        state,
        &[(addr, piece, *chunk_info)],
        &mut landed,
        Some(no_room),
        Some(moved),
    );
    landed.pop().unwrap_or(Ok(None))
}

// Writes a batch of blocks of one torrent, taking the torrent's lock once
// to admit them all and once to mark them all, rather than twice per block
// (libtorrent runs the completions of a disk thread's batch together on the
// network thread, `disk_io_thread::call_job_handlers`). `landed` gets one
// entry per block, in order.
#[cfg(test)]
pub(super) fn land_blocks(
    state: &Arc<TorrentStateLive>,
    blocks: &[(PeerHandle, &Piece<ByteBuf<'_>>, ChunkInfo)],
    landed: &mut Vec<Landed>,
) {
    land_blocks_or_hold(state, blocks, landed, None, None);
}

// [`land_blocks`] for blocks a connection queued for the disk threads, each
// marked as being written as its write was queued ([`mark_writing`]): they
// are written and marked, not admitted again (libtorrent
// `peer_connection::on_disk_write_complete` marks the block finished, or,
// its write failed, calls `piece_picker::write_failed`).
pub(super) fn land_queued(
    state: &Arc<TorrentStateLive>,
    blocks: &[(PeerHandle, &Piece<ByteBuf<'_>>, ChunkInfo)],
    landed: &mut Vec<Landed>,
) {
    let first = landed.len();
    landed.extend(blocks.iter().map(|_| Ok(None)));
    let landed = &mut landed[first..];
    // A run that has ended writes nothing more, and its tracker, with what
    // it marked, is gone: its blocks are fetched again in a later run.
    let Some(_turn) = state.storage_turn() else {
        return;
    };
    let admitted = Admitted {
        state,
        chunks: blocks.iter().map(|(_, _, chunk)| *chunk).collect(),
    };
    write_and_mark(
        state,
        blocks,
        (0..blocks.len()).collect(),
        landed,
        admitted,
        None,
    );
}

// [`land_blocks`]. A block whose piece the storage has no room for sets
// `no_room` when there is one, and is held by its connection. On a disk
// thread a piece a block starts is written block by block, holding no room
// of its own, its block holding the room of its write already: no storage
// refuses it there. A refusal there all the same is discarded, counted
// redundant, and fetched again.
fn land_blocks_or_hold(
    state: &Arc<TorrentStateLive>,
    blocks: &[(PeerHandle, &Piece<ByteBuf<'_>>, ChunkInfo)],
    landed: &mut Vec<Landed>,
    mut no_room: Option<&mut bool>,
    moved: Option<&mut bool>,
) {
    let first = landed.len();
    landed.extend(blocks.iter().map(|_| Ok(None)));
    let landed = &mut landed[first..];
    // A run that has ended writes nothing more: its blocks are fetched again
    // in a later run.
    let Some(_turn) = state.storage_turn() else {
        return;
    };
    // Dropped after every lock below, so a panic that unwinds through them
    // finds them free.
    let mut admitted = Admitted {
        state,
        chunks: Vec::new(),
    };
    // A block we lack is written, whoever owns its piece now. A block of a
    // piece in flight is ruled on under its piece's lock alone; one of a
    // piece no peer owns, under the torrent's lock, once for the batch. While
    // a block is being written, no one steals its piece, so that when it was
    // the last block its piece is ours to check.
    let slots = &*state.slots;
    // Asked once a piece in flight, for its first block: its owner's takes
    // the whole piece's room, any other one block's. Neither waits: a
    // refusal is an answer. A block on a disk thread holds the room of its
    // own write already, so its piece starts as one written block by block,
    // as a piece given back is: it is never dropped for want of room.
    let on_task = no_room.is_some();
    let admit = |p, owned| {
        if owned && on_task {
            state.files.reserve_piece(p, &state.room_notify)
        } else {
            state.files.reserve_unowned_piece(p, &state.room_notify)
        }
    };
    let mut cancels: Vec<(usize, Vec<PeerHandle>)> = Vec::new();
    let mut settle = |i: usize, arrival: Arrival| {
        let (_, piece, chunk_info) = &blocks[i];
        match arrival {
            Arrival::Write { cancel } => {
                admitted.chunks.push(*chunk_info);
                cancels.push((i, cancel));
            }
            Arrival::NoRoom if no_room.is_some() => {
                if let Some(no_room) = no_room.as_deref_mut() {
                    *no_room = true;
                }
            }
            Arrival::Discard | Arrival::NoRoom => {
                // A block not used counts redundant at its whole length,
                // padding in it included: see the ruling at the other
                // `add_redundant_bytes` in `mark_writing`.
                state.add_redundant_bytes(piece.len() as u64);
                state
                    .session_stats
                    .swarm
                    .wasted(swarm::Waste::Redundant, piece.len() as u64);
                debug!(
                    "{chunk_info:?} is had, arrived from another first, or has no room, ignoring"
                );
            }
        }
    };
    let mut unowned = Vec::new();
    for (i, (addr, _, chunk_info)) in blocks.iter().enumerate() {
        match slots.arrive(chunk_info, *addr, admit) {
            Some(arrival) => settle(i, arrival),
            None => unowned.push(i),
        }
    }
    if !unowned.is_empty() {
        let mut g = state.lock_write("check_steal");
        let pieces = match g.get_pieces_mut() {
            Ok(pieces) => pieces,
            Err(e) => {
                let e = Arc::new(anyhow::Error::from(e));
                for slot in landed.iter_mut() {
                    *slot = Err(BlockFault::Pieces(Arc::clone(&e)).into());
                }
                return;
            }
        };
        for i in unowned {
            let (addr, _, chunk_info) = &blocks[i];
            settle(i, pieces.admitted_block_arrived(chunk_info, *addr, admit));
        }
    }
    // In the batch's order, whichever lock admitted them.
    cancels.sort_unstable_by_key(|(i, _)| *i);
    // The block was asked of other peers too: they need not send it
    // (libtorrent `torrent::cancel_block`).
    let mut to_write = Vec::with_capacity(cancels.len());
    for (i, cancel) in cancels {
        let chunk_info = &blocks[i].2;
        for other in cancel {
            state
                .peers
                .with_live_mut(other, "cancel_duplicate", |live| {
                    live.cancel_inflight_request(chunk_info)
                });
        }
        to_write.push(i);
    }
    write_and_mark(state, blocks, to_write, landed, admitted, moved);
}

// Writes the blocks of the batch `blocks` at `to_write`, each marked as
// being written and in `admitted`, and marks those written received. A
// block whose write failed, or, landed on the runtime, one moved to the
// disk threads, is no longer being written.
fn write_and_mark(
    state: &Arc<TorrentStateLive>,
    blocks: &[(PeerHandle, &Piece<ByteBuf<'_>>, ChunkInfo)],
    to_write: Vec<usize>,
    landed: &mut [Landed],
    mut admitted: Admitted<'_>,
    mut moved: Option<&mut bool>,
) {
    let slots = &*state.slots;
    let mut written = Vec::with_capacity(to_write.len());
    for i in to_write {
        let (addr, piece, chunk_info) = &blocks[i];
        // A block whose write failed is no longer being written, and is
        // fetched again (libtorrent `peer_connection::on_disk_write_complete`
        // calls `piece_picker::write_failed`, then
        // `torrent::handle_disk_error`).
        let epoch = state.upload_epoch();
        // Landed on the runtime, a block goes to memory only: one its
        // storage would write to a file is given back unwritten, for its
        // connection to land it again where a write may wait.
        let write = match moved.as_deref_mut() {
            None => state.file_ops().write_chunk(*addr, piece, chunk_info),
            Some(moved) => match state.file_ops().write_chunk_held(*addr, piece, chunk_info) {
                Ok(true) => Ok(()),
                Ok(false) => {
                    *moved = true;
                    admitted
                        .chunks
                        .retain(|c| c.absolute_index != chunk_info.absolute_index);
                    landed[i] = unwrite(state, chunk_info, "write_moved");
                    continue;
                }
                Err(e) => Err(e),
            },
        };
        match write {
            Ok(()) => written.push(i),
            Err(e) => {
                admitted
                    .chunks
                    .retain(|c| c.absolute_index != chunk_info.absolute_index);
                landed[i] = write_failed(state, chunk_info, e, epoch);
            }
        }
    }

    // A block of a piece in flight that is not its last is marked under its
    // piece's lock alone. The rest, under the torrent's lock, once for the
    // batch: the last block of a piece takes it out of flight for its check.
    let mut last = Vec::new();
    for i in written {
        let (addr, _, chunk_info) = &blocks[i];
        if !slots.mark(chunk_info, *addr) {
            last.push(i);
        }
    }
    if last.is_empty() {
        admitted.chunks.clear();
        return;
    }
    let mut g = state.lock_write("mark_chunk_downloaded");
    let pieces = match g.get_pieces_mut() {
        Ok(pieces) => pieces,
        Err(e) => {
            let e = Arc::new(anyhow::Error::from(e));
            for i in last {
                landed[i] = Err(BlockFault::Pieces(Arc::clone(&e)).into());
            }
            return;
        }
    };
    for i in last {
        let (addr, piece, chunk_info) = &blocks[i];
        let chunk_marking_result = pieces.mark_chunk_downloaded(piece, *addr);
        trace!(?piece, chunk_marking_result=?chunk_marking_result);
        landed[i] = match chunk_marking_result {
            Some(ChunkMarkingResult::Completed) => {
                trace!("piece={} done, will write and checksum", piece.index);
                // Out of flight and the queue, so no one takes it during
                // its hash check. From here its check owns it: dropped
                // before a verdict, as by a panic in this batch, it puts
                // the piece back. Never dropped while `g` is held: the
                // slot it sits in outlives this function's locks.
                let (time, senders) = pieces.take_inflight(chunk_info.piece_index);
                let check = PieceCheck {
                    piece: chunk_info.piece_index,
                    state: Some(state.clone()),
                };
                Ok(Some((time, senders, check)))
            }
            Some(ChunkMarkingResult::PreviouslyCompleted) => {
                // TODO: we might need to send cancellations here.
                debug!("piece={} was done by someone else, ignoring", piece.index);
                Ok(None)
            }
            Some(ChunkMarkingResult::NotCompleted) => Ok(None),
            None => Err(BlockFault::NoChunk {
                piece: format!("{piece:?}"),
            }
            .into()),
        };
    }
    admitted.chunks.clear();
    drop(g);
}

// `addr`'s copy of `chunk`, `len` bytes, arrived to be queued for the disk:
// true when it is the copy written, marked as being written, the other
// peers it was asked of told they need not send it. A later copy, a block
// of padding alone or of a piece had, or one the storage has no room for,
// is not written and counts as redundant, as on a disk thread: the block
// holds the room of its own write, so its piece is admitted as one written
// block by block. False too once the run has ended: the block is fetched
// again in a later run.
fn mark_writing(
    state: &TorrentStateLive,
    addr: PeerHandle,
    len: usize,
    chunk: &ChunkInfo,
) -> anyhow::Result<bool> {
    let Some(_turn) = state.storage_turn() else {
        return Ok(false);
    };
    let admit = |p, _owned| state.files.reserve_unowned_piece(p, &state.room_notify);
    let arrival = match state.slots.arrive(chunk, addr, admit) {
        Some(arrival) => arrival,
        None => state
            .lock_write("check_steal")
            .get_pieces_mut()?
            .admitted_block_arrived(chunk, addr, admit),
    };
    match arrival {
        Arrival::Write { cancel } => {
            // The block was asked of other peers too: they need not send
            // it (libtorrent `torrent::cancel_block`).
            for other in cancel {
                state
                    .peers
                    .with_live_mut(other, "cancel_duplicate", |live| {
                        live.cancel_inflight_request(chunk)
                    });
            }
            Ok(true)
        }
        Arrival::Discard | Arrival::NoRoom => {
            // Ruled by the operator, 2026-12-15: a block not used counts
            // redundant at its whole length, padding in it that was never
            // asked for included, as libtorrent counts it
            // (`src/peer_connection.cpp`, `peer_connection::incoming_piece`:
            // `add_redundant_bytes(p.length, ...)`). This feeds what a
            // tracker is told (`redundant`, and
            // `TorrentTotals::announced_downloaded`), so `downloaded` can
            // sit below the bytes that moved, never above. Private trackers
            // credit accounts from these figures and are built against
            // libtorrent's, so they match it on purpose. It is the one
            // stated exception to "only bytes that moved are reported".
            // Changing it needs the operator's ruling and a new capture of
            // what libtorrent announces.
            state.add_redundant_bytes(len as u64);
            state
                .session_stats
                .swarm
                .wasted(swarm::Waste::Redundant, len as u64);
            debug!("{chunk:?} is had, arrived from another first, or has no room, ignoring");
            Ok(false)
        }
    }
}

impl Drop for super::Marked {
    // Dropped before its write landed, as a job a disk thread never ran
    // is: the block is no longer being written, and a later copy is taken.
    // A run that has ended has no tracker to tell.
    fn drop(&mut self) {
        if let Some((state, chunk)) = self.0.take()
            && let Some(_turn) = state.storage_turn()
            && let Err(e) = unwrite(&state, &chunk, "write_dropped")
        {
            debug!(?chunk, "a dropped write: {e:#}");
        }
    }
}

// `chunk` is no longer being written, and a later copy of it is taken: under
// its piece's lock when the piece is in flight, the torrent's otherwise.
fn unwrite(state: &TorrentStateLive, chunk: &ChunkInfo, reason: &'static str) -> Landed {
    if !state.slots.write_failed(chunk) {
        state
            .lock_write(reason)
            .get_pieces_mut()?
            .write_failed(chunk);
    }
    Ok(None)
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        if self.chunks.is_empty() {
            return;
        }
        let slots = &self.state.slots;
        let unowned: Vec<&ChunkInfo> = self
            .chunks
            .iter()
            .filter(|chunk| !slots.write_failed(chunk))
            .collect();
        if unowned.is_empty() {
            return;
        }
        if let Ok(pieces) = self.state.lock_write("write_failed").get_pieces_mut() {
            for chunk in unowned {
                pieces.write_failed(chunk);
            }
        }
    }
}

// A block whose write, made at `epoch`, failed: fetched again, and the
// disk error handled. Its piece is fetched again as if no block of it had
// arrived, its storage letting go of what it held of it first (libtorrent
// `peer_connection::on_disk_write_complete` calls `piece_picker::write_failed`
// and `async_clear_piece`, whose completion, `torrent::on_piece_fail_sync`,
// calls `piece_picker::restore_piece` naming no block).
fn write_failed(
    state: &TorrentStateLive,
    chunk_info: &ChunkInfo,
    e: anyhow::Error,
    epoch: u64,
) -> Landed {
    unwrite(state, chunk_info, "write_failed")?;
    let piece = chunk_info.piece_index;
    state.take_given_back(piece.get());
    if let Err(e) = state.files.on_piece_hash_failed(piece) {
        debug!(
            ?piece,
            "file storage errored in on_piece_hash_failed(): {e:#}"
        );
    }
    state
        .lock_write("restore_piece")
        .get_pieces_mut()?
        .restore_piece(piece);
    state.new_pieces_notify.notify_waiters();
    if state.handle_disk_error(&e, epoch) {
        return Ok(None);
    }
    error!(
        id = state.shared.id,
        "FATAL: error writing chunk to disk: {e:#}"
    );
    state.on_fatal_error(e).map(|()| None)
}

// Hashes the piece whose last block was written: where the storage holds it
// in memory, or read back from its files on one of their volume's read
// turns, as a peer's read or a seed-mode check takes one (libtorrent hashes
// a piece it does not hold by reading it on its disk threads,
// `mmap_disk_io::do_hash`).
pub(super) fn hash_landed_piece(
    state: &TorrentStateLive,
    piece_index: ValidPieceIndex,
) -> anyhow::Result<Verdict> {
    let stats = state.shared.spawner.stats();
    let from_memory = state.files.writes_piece_to_memory(piece_index);
    let call = stats.call(if from_memory {
        DiskOp::HashMemory
    } else {
        DiskOp::HashFiles
    });
    let _turn = (!from_memory).then(|| {
        crate::torrent_state::seed_mode::read_turn(&state.shared.spawner, &state.reads.load())
    });
    call.bytes(u64::from(state.lengths.piece_length(piece_index)));
    state
        .file_ops()
        .check_piece(piece_index)
        .with_context(|| format!("error checking piece={}", piece_index.get()))
}

// What follows a piece's verdict: one that passed is had once the storage
// took it; one that failed is fetched again. A passed piece its storage
// holds in memory does not come here: it is handed over to be written
// (`StoredPiece`), and comes back to `piece_stored`.
pub(super) fn settle_landed_piece(
    state: &TorrentStateLive,
    addr: PeerHandle,
    counters: &AtomicPeerCounters,
    chunk_info: &ChunkInfo,
    full_piece_download_time: Option<Duration>,
    senders: crate::piece_tracker::Senders,
    verdict: Verdict,
) -> anyhow::Result<()> {
    let index = chunk_info.piece_index.get();
    let piece_index = chunk_info.piece_index;
    let read_block = |who: PeerHandle, chunk: &ChunkInfo, buf: &mut [u8]| {
        state.file_ops().read_chunk(who, chunk, buf)
    };

    match verdict {
        Verdict::Inconsistent => {
            state
                .session_stats
                .swarm
                .piece_check(swarm::PieceCheck::Inconsistent);
            return state.on_fatal_error(inconsistent_hashes(chunk_info.piece_index));
        }
        Verdict::Passed => {
            let epoch = piece_passing(state, piece_index);
            // A storage that writes blocks as they come has nothing left
            // to write: it is told here, on this thread. One that holds the
            // piece in memory is handed it to write instead
            // (`StoredPiece`), and the piece comes back to
            // `piece_stored` once it did.
            let written = state.files.on_piece_completed(piece_index);
            return piece_stored(
                state,
                counters,
                chunk_info,
                full_piece_download_time,
                senders,
                epoch,
                written,
            );
        }
        Verdict::Failed => {
            warn!(
                id = state.shared.id,
                ?addr,
                "checksum for piece={} did not validate",
                index
            );
            // Ruled by the operator, 2026-12-15: the whole piece counts
            // as corrupt, its padding that was never asked for included,
            // as libtorrent counts it (`src/torrent.cpp`,
            // `torrent::piece_failed`: `add_failed_bytes(piece_size)`).
            // This feeds what a tracker is told (`corrupt`, and
            // `TorrentTotals::announced_downloaded`), so `downloaded` can
            // sit below the bytes that moved, never above. Private
            // trackers credit accounts from these figures and are built
            // against libtorrent's, so they match it on purpose. It is the
            // one stated exception to "only bytes that moved are
            // reported". Changing it needs the operator's ruling and a new
            // capture of what libtorrent announces.
            state.count_moved(TorrentTotals {
                failed_bytes: u64::from(state.lengths.piece_length(piece_index)),
                ..Default::default()
            });
            let checks = &state.session_stats.swarm;
            checks.piece_check(swarm::PieceCheck::Failed);
            checks.wasted(
                swarm::Waste::HashFailed,
                u64::from(state.lengths.piece_length(piece_index)),
            );
            // Before the storage lets go of the failed bytes.
            let blocks = smart_ban::read_back(&state.lengths, piece_index, &senders, read_block);
            for liar in state.peers.piece_failed(piece_index, blocks) {
                state.ban_for_bad_data(liar);
            }
            // Checked by v2, the piece has its block hashes fetched when
            // they can be asked for, however many peers sent it; once
            // they come they name the senders of its bad blocks
            // (libtorrent `torrent::piece_failed` calls
            // `verify_block_hashes`). In every torrent each sender of
            // the piece's payload is blamed now, and one that sent all
            // of it is known to be bad (libtorrent
            // `torrent::piece_failed`, `torrent::penalize_peers`).
            let v2_request = state.metadata.v2.as_ref().and_then(|v2| {
                let request = hash_fetch::block_request(
                    v2,
                    state.lengths.default_piece_length().into(),
                    piece_index.get(),
                )?;
                Some((request, v2.share(piece_index.get())?))
            });
            if let Some((request, share)) = v2_request {
                let failed = hash_fetch::failed_blocks(
                    &state.lengths,
                    piece_index,
                    share,
                    &senders,
                    read_block,
                );
                state
                    .layer_fetch
                    .verify_blocks(request, piece_index, failed);
            }
            state.penalize_peers(senders.participants(), piece_index, senders.sole_sender());
            state.requeue_piece(piece_index)?;
        }
        // No hash to check the piece against: nobody is to blame
        // (libtorrent `torrent::on_piece_verified` neither passes nor
        // fails it).
        Verdict::Unknown => {
            state
                .session_stats
                .swarm
                .piece_check(swarm::PieceCheck::Unknown);
            state.requeue_piece(piece_index)?
        }
    };
    Ok(())
}

// A piece passed its check, before its storage takes it: the fetch of its
// layer and its peers hear it, and the senders of the bad blocks it
// replaced are banned while the good bytes are still there to read back.
// The upload epoch, taken before the storage is asked, which may refuse it.
pub(super) fn piece_passing(state: &TorrentStateLive, piece_index: ValidPieceIndex) -> u64 {
    let read_block = |who: PeerHandle, chunk: &ChunkInfo, buf: &mut [u8]| {
        state.file_ops().read_chunk(who, chunk, buf)
    };
    state.layer_fetch.piece_passed(piece_index);
    let failed = state.peers.piece_passed(piece_index);
    for sender in smart_ban::senders_of_bad_blocks(&failed, read_block) {
        state.ban_for_bad_data(sender);
    }
    state.upload_epoch()
}

// A passed piece its storage took, or refused with `written`'s error.
//
// The piece is ours only once the storage has taken it (libtorrent: the
// write completes before the hash job, and only then
// `torrent::piece_passed`). One it refuses is downloaded again, and its
// senders are neither credited nor blamed: on a disk error libtorrent
// `torrent::on_piece_verified` calls neither `piece_passed` nor
// `piece_failed`. A refusal for want of room puts the torrent in upload
// mode (`torrent::handle_disk_error`), judged at `epoch`.
pub(super) fn piece_stored(
    state: &TorrentStateLive,
    counters: &AtomicPeerCounters,
    chunk_info: &ChunkInfo,
    full_piece_download_time: Option<Duration>,
    senders: crate::piece_tracker::Senders,
    epoch: u64,
    written: anyhow::Result<()>,
) -> anyhow::Result<()> {
    let index = chunk_info.piece_index.get();
    let piece_index = chunk_info.piece_index;
    if let Err(e) = written {
        warn!(
            id = state.shared.id,
            "the storage refused piece={index}: {e:#}"
        );
        state.handle_disk_error(&e, epoch);
        state
            .session_stats
            .swarm
            .piece_check(swarm::PieceCheck::StorageRefused);
        return state.requeue_piece(piece_index);
    }
    state
        .session_stats
        .swarm
        .piece_check(swarm::PieceCheck::Passed);
    state.on_piece_completed(piece_index)?;
    // Every peer that sent a block of it earns a point and leaves parole
    // (libtorrent `torrent::piece_passed`).
    state.credit_peers(senders.participants());

    let piece_len = state.lengths.piece_length(chunk_info.piece_index) as u64;
    if let Some(time) = full_piece_download_time {
        #[allow(clippy::cast_possible_truncation)]
        state
            .stats
            .total_piece_download_ms
            .fetch_add(time.as_millis() as u64, Ordering::Relaxed);

        // Per-peer piece counters.
        counters.on_piece_completed(piece_len, time);
    }

    trace!(piece = index, "successfully downloaded and verified");

    state.transmit_haves(chunk_info.piece_index);
    state.update_interest_of_holders(chunk_info.piece_index);
    Ok(())
}

/// Why a block a peer sent was not taken.
#[derive(Debug, thiserror::Error)]
enum BlockFault {
    #[error("bug")]
    TooLong,
    #[error("peer not found")]
    NoPeer,
    #[error("peer sent us an invalid piece: index={index} begin={begin} len={len}")]
    Invalid { index: u32, begin: u32, len: usize },
    #[error("{0:#}")]
    /// The torrent's pieces are gone: the one cause, for each block.
    Pieces(Arc<anyhow::Error>),
    #[error("bogus data received: {piece}, cannot map this to a chunk, dropping peer")]
    NoChunk { piece: String },
}
