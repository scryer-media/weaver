// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{
    net::SocketAddr,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use crate::buffers::ByteBuf;
use crate::core::{lengths::ChunkInfo, spawn_utils::spawn_with_cancel};
use crate::peer_protocol::{
    Handshake, MY_EXTENDED_UT_HOLEPUNCH, Message, PartialBlock,
    extended::{
        ExtendedMessage, MY_EXTENDED_I2P_DHT, MY_EXTENDED_I2P_PEX, handshake::ExtendedHandshake,
        ut_metadata::UtMetadata,
    },
};
use anyhow::Context;
use futures::FutureExt;
use tracing::{debug, debug_span, trace};

use crate::{
    disk::{Block, BlockPool},
    limits::Channel,
    peer_connection::{AnswerBacklog, PeerConnectionHandler},
    session_stats::swarm::{self, Direction, MessageKind},
    stream_connect::ConnectionKind,
    torrent_state::stats::TorrentTotals,
};

use super::peer::{LivePeerState, MAX_ALLOWED_IN_REQUEST_QUEUE};

use super::{PeerHandler, UploadReader, format_peer_client_name};

impl PeerConnectionHandler for &'_ PeerHandler {
    fn on_connected(&self, connection_time: Duration) {
        self.counters
            .outgoing_connections
            .fetch_add(1, Ordering::Relaxed);
        #[allow(clippy::cast_possible_truncation)]
        self.counters
            .total_time_connecting_ms
            .fetch_add(connection_time.as_millis() as u64, Ordering::Relaxed);
    }

    fn encrypt_outgoing(&self, untried: bool, plain_first: bool) -> bool {
        self.state
            .peers
            .encrypt_outgoing(self.addr, untried, plain_first)
    }

    fn seeding(&self) -> bool {
        self.state.peers.is_finished()
    }

    fn tcp_wants(&self) -> Option<&crate::stream_connect::TcpWants> {
        Some(&self.state.tcp_wants)
    }

    fn on_utp_dialed(&self, opened: bool) {
        self.state.peers.utp_dialed(self.addr, opened);
    }

    fn on_outgoing_method_worked(&self, encrypted: bool) {
        self.state
            .peers
            .outgoing_method_worked(self.addr, encrypted);
    }

    fn on_handshake_encryption(&self, encryption: crate::mse::Encryption) {
        if let Some(transport) = self.transport() {
            let direction = if self.incoming {
                Direction::In
            } else {
                Direction::Out
            };
            let encryption = swarm::Encryption::of(encryption);
            self.swarm().handshake(transport, direction, encryption);
        }
        self.state.peers.handshake_encryption(self.addr, encryption);
    }

    fn on_resumed_encryption(&self, encryption: crate::mse::Encryption) {
        self.state.peers.handshake_encryption(self.addr, encryption);
    }

    async fn on_received_block(&self, block: Block) -> anyhow::Result<()> {
        // As a Piece message first (see `on_received_message`).
        if !self.first_message_received.swap(true, Ordering::Relaxed) {
            self.state.peers.connection_delivered(self.addr);
            self.on_have_all_or_none(false).context("on_have_none")?;
            // Its pieces are known: none.
            self.super_seed();
        }
        self.queue_block(block).await.context("on_received_piece")
    }

    fn block_pool(&self) -> Option<BlockPool> {
        Some(self.state.shared.spawner.pool().clone())
    }

    fn expects_blocks(&self) -> bool {
        self.requests
            .get()
            .is_some_and(|outstanding| outstanding.load(Ordering::Relaxed))
    }

    fn read_watch(&self) -> Option<&crate::read_buf::IoWatch> {
        Some(&self.reads)
    }

    fn write_watch(&self) -> Option<&crate::read_buf::IoWatch> {
        Some(&self.writes)
    }

    async fn disk_room(&self) {
        if self.disk.blocked() {
            self.disk.room(self.waits_pool()).await;
            self.state.shared.spawner.stats().peer_resumed();
        }
    }

    async fn on_received_message(&self, message: Message<'_>) -> anyhow::Result<()> {
        let first = !self.first_message_received.swap(true, Ordering::Relaxed);
        if first {
            // The connection works, so the failures before it no longer count.
            self.state.peers.connection_delivered(self.addr);
            // The peer's pieces are known from its first message. One that
            // is not a bitfield, Have All or Have None means the bitfield
            // was omitted, which is the same as Have None (libtorrent
            // `peer_connection::incoming_have`, `incoming_request`,
            // `incoming_piece`). It is taken before the message is, so a
            // first HAVE lands in pieces of the torrent's size.
            if !matches!(
                &message,
                Message::Bitfield(..) | Message::HaveAll | Message::HaveNone
            ) {
                self.on_have_all_or_none(false).context("on_have_none")?;
            }
        }

        match message {
            Message::Request(request) => {
                self.on_download_request(request)
                    .context("on_download_request")?;
            }
            Message::Bitfield(b) => self.on_bitfield(b.as_ref()).context("on_bitfield")?,
            Message::HaveAll => self.on_have_all_or_none(true).context("on_have_all")?,
            Message::HaveNone => self.on_have_all_or_none(false).context("on_have_none")?,
            Message::Choke => self.on_i_am_choked().context("on_i_am_choked")?,
            Message::Reject(request) => self.on_rejected(request).context("on_rejected")?,
            Message::Unchoke => self.on_i_am_unchoked(),
            Message::Interested => self.on_peer_interested(),
            Message::AllowedFast(index) => {
                self.on_allowed_fast(index).context("on_allowed_fast")?
            }
            Message::Suggest(index) => self.on_suggest(index).context("on_suggest")?,
            Message::Piece(piece) => self
                .on_received_piece(piece)
                .await
                .context("on_received_piece")?,
            Message::KeepAlive => {
                trace!("keepalive received");
            }
            Message::Have(h) => self.on_have(h).context("on_have")?,
            Message::Port(port) => self.on_dht_port(port),
            Message::Hashes(hashes) => self.on_hashes(hashes).context("on_hashes")?,
            Message::HashReject(request) => self.on_hash_reject(request),
            Message::HashRequest(request) => {
                self.on_hash_request(request).context("on_hash_request")?
            }
            Message::NotInterested => {
                // A link another replaced leaves the choker to the other.
                if self.live(|_| ()).is_some()
                    && let Some(session) = self.state.shared.session.upgrade()
                {
                    session.choker.peer_not_interested(&self.state, self.addr);
                }
            }
            Message::Cancel(request) => self.on_upload_cancelled(request),
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(
                metadata_piece_id,
            ))) => {
                self.send_metadata_piece(metadata_piece_id)
                    .with_context(|| format!("error sending metadata piece {metadata_piece_id}"))?;
            }
            Message::Extended(ExtendedMessage::UtHolepunch(msg)) => self.on_holepunch(msg),
            Message::Extended(ExtendedMessage::UploadOnly(upload_only)) => {
                self.on_upload_only(upload_only)
            }
            Message::Extended(ExtendedMessage::DontHave(index)) => self.on_dont_have(index),
            Message::Extended(ExtendedMessage::WrongSize(id)) => {
                trace!(id, "ignoring an extended message of the wrong size");
            }
            Message::Extended(ExtendedMessage::NotAdvertised(id)) => {
                trace!(id, "ignoring an extended message we did not advertise");
            }
            // Read only on a connection we advertised it on, and acted on
            // only while the torrent looks on the I2P DHT.
            Message::Extended(ExtendedMessage::I2pDht(ports)) => self.on_i2p_dht_message(&ports),
            // Read only on a connection we advertised it on: an I2P one of
            // a torrent that speaks it.
            Message::Extended(ExtendedMessage::I2pPex(pex)) => {
                if self.state.i2p_pex.get().is_some() {
                    self.on_i2p_pex_message(&pex)?;
                } else {
                    trace!(
                        "ignoring an I2P PEX message from {}: we did not advertise it",
                        self.addr
                    );
                }
            }
            Message::Extended(ExtendedMessage::UtPex(pex)) => {
                if self.state.pex.load(Ordering::Relaxed) {
                    self.on_pex_message(pex)?;
                } else {
                    trace!(
                        "ignoring a PEX message from {}: we did not advertise it",
                        self.addr
                    );
                }
            }
            // A metadata piece or reject we did not ask for (libtorrent
            // `ut_metadata_peer_plugin::on_extended` logs an unwanted piece
            // and reads on). Its payload is not logged.
            _ => trace!("ignoring a message from {} we did not ask for", self.addr),
        };
        // A seed that has sent us data is a complete copy seen now; one that
        // has not may only say it is a seed (libtorrent
        // `peer_connection::incoming_have` and `on_receive_data`).
        if self.counters.fetched_bytes.load(Ordering::Relaxed) > 0
            && self.live(|live| live.seeder).unwrap_or(false)
        {
            self.state.seen_complete(tokio::time::Instant::now());
        }
        if first {
            // The peer's pieces are known now: its bitfield, or none.
            self.super_seed();
        }
        Ok(())
    }

    /// What we have, as libtorrent `bt_peer_connection::write_bitfield` tells
    /// it: on a fast connection Have All when we have every piece and Have
    /// None when we show none, a bitfield otherwise. With upload off, or
    /// while we super-seed, we show no piece.
    fn serialize_bitfield_message_to_buf(&self, buf: &mut [u8]) -> anyhow::Result<usize> {
        self.bitfield_to_buf(buf, self.state.super_seeding())
    }

    /// The bitfield a connection opens with. Whether it shows the
    /// super-seed view is decided once, and a peer shown it is owed every
    /// piece when super-seeding ends before its first two are handed.
    fn serialize_first_bitfield(&self, buf: &mut [u8]) -> anyhow::Result<Option<usize>> {
        let super_seed = self
            .state
            .peers
            .first_bitfield(self.addr, || self.state.super_seeding());
        if !self.shows_bitfield(super_seed) {
            return Ok(None);
        }
        self.bitfield_to_buf(buf, super_seed).map(Some)
    }

    fn on_handshake(
        &self,
        handshake: Handshake,
        ckind: ConnectionKind,
        speaks_v2: bool,
    ) -> anyhow::Result<()> {
        self.speaks_v2.store(speaks_v2, Ordering::Relaxed);
        self.transport.store(ckind as u8 + 1, Ordering::Relaxed);
        // A connection closed for its peer id is closed by us, which is no
        // failure (libtorrent disconnects with `duplicate_peer_id` at normal
        // severity).
        let supports_dht = handshake.supports_dht();
        if !self.state.set_peer_live(
            self.addr,
            self.connection,
            handshake,
            ckind,
            &self.upload,
            &self.requests,
        ) {
            return Err(crate::Error::Disconnect.into());
        }
        if supports_dht {
            self.send_dht_port();
        }
        Ok(())
    }

    async fn request_bandwidth(&self, channel: Channel, bytes: u64) -> u64 {
        let mut grant = std::pin::pin!(self.state.grant_bandwidth(channel, bytes));
        if let Some(granted) = (&mut grant).now_or_never() {
            return granted;
        }
        // While its reads wait on the limits, the peer is not held to its
        // request and piece timeouts (libtorrent `peer_connection::second_tick`
        // snubs and times out only a peer it reads, `bw_network`).
        let gate = |waiting: bool| {
            self.live_mut("download quota", |live| {
                live.set_waiting_for_download_quota(waiting)
            })
        };
        if channel == Channel::Download {
            gate(true);
        }
        let granted = grant.await;
        if channel == Channel::Download {
            gate(false);
        }
        granted
    }

    fn return_bandwidth(&self, channel: Channel, bytes: u64) {
        self.state.give_back_bandwidth(channel, bytes);
    }

    fn on_wire_messages(&self, direction: Direction, kind: MessageKind, count: u64) {
        self.state
            .session_stats
            .swarm
            .messages(direction, kind, count);
    }

    fn on_protocol_bytes(&self, channel: Channel, bytes: u64) {
        let (peer, session) = match channel {
            Channel::Download => {
                self.state.count_moved(TorrentTotals {
                    fetched_protocol_bytes: bytes,
                    ..Default::default()
                });
                (
                    &self.counters.fetched_protocol_bytes,
                    &self.state.session_stats.counters.fetched_protocol_bytes,
                )
            }
            Channel::Upload => {
                self.state.add_written_bytes(0, bytes);
                (
                    &self.counters.uploaded_protocol_bytes,
                    &self.state.session_stats.counters.uploaded_protocol_bytes,
                )
            }
        };
        for counter in [peer, session] {
            counter.fetch_add(bytes, Ordering::Relaxed);
        }
        let direction = match channel {
            Channel::Download => Direction::In,
            Channel::Upload => Direction::Out,
        };
        self.count_bytes(direction, swarm::ByteKind::Protocol, bytes);
    }

    fn on_ip_overhead(&self, bytes: u64) {
        self.counters
            .ip_overhead_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// The part of a block of the torrent that arrived is not used.
    fn on_partial_block(&self, block: PartialBlock) {
        self.state.add_cut_block(block);
    }

    fn download_wanted(&self) -> u64 {
        self.live(LivePeerState::download_wanted).unwrap_or(0)
    }

    fn on_uploaded_bytes(&self, bytes: u32) {
        self.counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.state
            .session_stats
            .counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.count_bytes(Direction::Out, swarm::ByteKind::Payload, bytes.into());
    }

    // The torrent's count moves once per write, after its stamp: whoever
    // reads the count with these bytes in it reads this stamp or a later
    // one, never an older.
    fn on_payload_written(&self, bytes: u64) {
        let state = &self.state;
        let at = u64::try_from(state.upload_origin.elapsed().as_nanos()).unwrap_or(u64::MAX - 1);
        state.last_upload.fetch_max(at + 1, Ordering::Relaxed);
        // Sequentially consistent with the watch's count of listeners, so
        // the add and a listener's arrival cannot both miss each other: a
        // listener that read the total before this add is counted by the
        // load below and rung. The add also publishes the stamp above to
        // whoever reads the total.
        state.add_written_bytes(bytes, 0);
        if state.upload_watches.load(Ordering::SeqCst) > 0 {
            state.uploaded_notify.notify_waiters();
        }
    }

    // A block cancelled or choked off while the writer held it gave its
    // room back then, and the writer's claim of it is the next word from
    // the writer: the peer may want a turn by now.
    // Taken from the peer's send buffer, on the writer's thread, without
    // the peer map.
    fn claim_upload(&self, chunk: &ChunkInfo) -> bool {
        let Some(upload) = self.upload_ledger() else {
            return false;
        };
        let (claimed, turn) = upload.claim(chunk);
        if turn {
            self.state.upload_turn(self.addr);
        }
        claimed
    }

    fn upload_done(&self, chunk: &ChunkInfo) {
        self.uploads_done(std::slice::from_ref(chunk));
    }

    // One write's blocks free their room under one hold of the send buffer.
    // The send buffer fell below its watermark: the peer's next blocks wait
    // their turn.
    fn uploads_done(&self, chunks: &[ChunkInfo]) {
        let Some(upload) = self.upload_ledger() else {
            return;
        };
        let (turn, busy) = upload.done(chunks);
        if let Some(busy) = busy {
            self.swarm().upload_busy(busy);
        }
        if turn {
            self.state.upload_turn(self.addr);
        }
    }

    // A seed-mode piece is checked on a blocking thread, and the peer's
    // writer waits for it (libtorrent `peer_connection::fill_send_buffer`
    // queues `disk_interface::async_hash` and keeps the request until
    // `on_seed_mode_hashed`).
    async fn serves(&self, chunk: &ChunkInfo) -> anyhow::Result<bool> {
        self.state.serve_seeded(chunk.piece_index).await
    }

    fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()> {
        self.state.file_ops().read_chunk(self.addr, chunk, buf)?;
        self.state
            .read_right(std::slice::from_ref(chunk))
            .map_err(|(_, error)| error)
    }

    fn read_chunks(
        &self,
        chunks: &[ChunkInfo],
        bufs: &mut [&mut [u8]],
        held: Option<&mut crate::file_ops::HeldPiece>,
    ) -> std::result::Result<(), (usize, anyhow::Error)> {
        self.state
            .file_ops()
            .read_chunks(self.addr, chunks, bufs, held)?;
        self.state.read_right(chunks)
    }

    fn read_turns(&self) -> crate::storage::ReadTurns {
        crate::storage::ReadTurns::clone(&self.state.reads.load())
    }

    fn chunk_reader(&self) -> Option<Arc<dyn crate::peer_connection::ChunkReader>> {
        Some(Arc::new(UploadReader {
            state: self.state.clone(),
            addr: self.addr,
        }))
    }

    // Only a swarm peer speaks the extension protocol: a web seed sends no
    // extended handshake. The address-bound steps below skip a swarm peer
    // with no address of its own.
    fn on_extended_handshake(&self, hs: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
        // Only a swarm peer speaks the extension protocol.
        debug_assert!(
            self.addr.network().is_some(),
            "a web seed sent an extended handshake"
        );
        if let Some(client_name) = hs.v.as_ref().and_then(format_peer_client_name) {
            self.live_mut("update peer client name", |live| {
                live.client_name = Some(client_name);
            });
        }
        self.live_mut("update peer holepunch support", |live| {
            let holepunch = self.addr.dial_addr().is_some() && hs.m.ut_holepunch.is_some();
            if live.supports_holepunch != holepunch {
                live.supports_holepunch = holepunch;
                self.state.peers.pex_changed();
            }
            live.supports_upload_only = hs.m.upload_only.is_some();
        });
        // A nonzero `upload_only` says the peer only uploads; zero or none
        // says nothing (libtorrent `bt_peer_connection::on_extended_handshake`).
        if hs.upload_only.is_some_and(|upload_only| upload_only != 0) {
            self.on_upload_only(true);
        }
        // The peer saw a complete copy `complete_ago` seconds ago; a
        // negative one says it never did (libtorrent
        // `bt_peer_connection::on_extended_handshake`, into
        // `peer_connection::set_last_seen_complete`). Its word is the
        // swarm's status, never our own sighting.
        if let Some(ago) = hs.complete_ago.and_then(|ago| u64::try_from(ago).ok())
            && let Some(at) = tokio::time::Instant::now().checked_sub(Duration::from_secs(ago))
        {
            self.live_mut("complete_ago", |live| live.last_seen_complete = Some(at));
        }

        // The peer holds at most its `reqq` requests (libtorrent
        // `bt_peer_connection::on_extended_handshake`); our own limit stays
        // the ceiling.
        if let Some(reqq) = hs.reqq.and_then(|reqq| usize::try_from(reqq).ok())
            && reqq > 0
        {
            let request_window = reqq.min(self.state.max_request_window());
            let mut flow = self.lock_flow_control("update request window");
            if flow.request_window != request_window {
                debug!(
                    reqq,
                    request_window, "updated peer request window from extended handshake"
                );
                flow.request_window = request_window;
                self.notify_request_slots_changed();
            }
        }

        // A later handshake that names ut_pex again starts no second sender;
        // once one names it 0, the writer drops what the sender queues
        // (libtorrent `ut_pex_peer_plugin`, one per connection).
        if self.state.pex.load(Ordering::Relaxed)
            && hs.m.ut_pex.is_some()
            && let Some(at) = self.addr.addr()
            && !self.pex_started.swap(true, Ordering::Relaxed)
        {
            spawn_with_cancel(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "sending_pex_to_peer",
                    peer = ?self.addr,
                ),
                format!(
                    "[{}][addr={}]sending_pex_to_peer",
                    self.state.shared.id, self.addr
                ),
                self.cancel_token.clone(),
                self.state
                    .clone()
                    .task_send_pex_to_peer(at, self.tx.clone()),
            );
        }
        // The same for i2p_pex, which only an I2P link names to the peer
        // (libtorrent v2.1.2 src/i2p_pex.cpp:182-193: a peer that names no id is
        // sent none).
        if self.state.i2p_pex.get().is_some()
            && hs.m.i2p_pex.is_some()
            && self.addr.network() == Some(crate::peer_handle::Network::I2p)
            && !self.pex_started.swap(true, Ordering::Relaxed)
        {
            spawn_with_cancel(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "sending_i2p_pex_to_peer",
                    peer = ?self.addr,
                ),
                format!(
                    "[{}][addr={}]sending_i2p_pex_to_peer",
                    self.state.shared.id, self.addr
                ),
                self.cancel_token.clone(),
                self.state
                    .clone()
                    .task_send_i2p_pex_to_peer(self.tx.clone()),
            );
        }
        // A peer that names i2p_dht is told where our node takes queries.
        if hs.m.i2p_dht.is_some() {
            self.send_i2p_dht_port();
        }
        // `yourip`, our address as the peer sees it, is the peer's vote on
        // our external address (libtorrent
        // `bt_peer_connection::on_extended_handshake`, into
        // `session_impl::set_external_address`).
        if let Some(yourip) = hs.yourip
            && let Some(ip) = self.addr.ip()
            && let Some(session) = self.state.shared.session.upgrade()
        {
            session.external_ips.cast_vote(
                yourip.0,
                crate::session::external_ip::Voter::Peer(ip),
                tokio::time::Instant::now(),
            );
        }
        // A peer that connected to us says where it listens: at the address
        // it connected from, on port `p`. Its own word on its address
        // (`ipv4`, `ipv6`) is never taken (libtorrent
        // `bt_peer_connection::on_extended_handshake`, which reads only `p`,
        // into `peer_list::update_peer_port`).
        // A peer with no host of its own is dialled where it is listed once
        // it says it accepts connections (libtorrent `torrent_peer::connectable`).
        if self.addr.is_redialable() && hs.port().is_some_and(|port| port != 0) {
            self.state
                .peers
                .told_listen_port(self.addr, self.connection);
        }
        if self.incoming
            && self.addr.is_redialable()
            && let Some(port) = hs.port().filter(|&port| port != 0)
        {
            match self.addr.ip() {
                Some(ip) => {
                    let listen = SocketAddr::new(ip, port);
                    if let Some((from, to)) = self.state.peers.listens_at(self.addr, listen) {
                        self.state.peer_moved(from, to);
                    }
                }
                None => self.state.peers.listens_at_its_handle(self.addr),
            }
        }

        Ok(())
    }

    /// A fast connection always opens with what we have (BEP 6); a plain one
    /// only when we show a piece (libtorrent
    /// `bt_peer_connection::write_bitfield`).
    fn should_send_bitfield(&self) -> bool {
        self.shows_bitfield(self.state.super_seeding())
    }

    fn update_my_extended_handshake(
        &self,
        handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        // The metadata we share, and the extension that shares it, only when
        // we share it.
        let shared = self.shared_metadata();
        handshake.metadata_size = shared.and_then(|info| info.len().try_into().ok());
        handshake.m.ut_metadata = handshake.m.ut_metadata.filter(|_| shared.is_some());
        handshake.m.ut_pex = handshake
            .m
            .ut_pex
            .filter(|_| self.state.pex.load(Ordering::Relaxed));
        // I2P peer exchange on an I2P link alone, of a torrent that speaks
        // it (libtorrent v2.1.2 src/i2p_pex.cpp:176-180, 413-422).
        handshake.m.i2p_pex = (self.state.i2p_pex.get().is_some()
            && self.addr.network() == Some(crate::peer_handle::Network::I2p))
        .then_some(MY_EXTENDED_I2P_PEX);
        // The I2P DHT's, on an I2P link of a torrent that looks on it.
        handshake.m.i2p_dht = self.i2p_dht().is_some().then_some(MY_EXTENDED_I2P_DHT);
        // The most blocks the peer may have asked us for and not been sent
        // (libtorrent `bt_peer_connection::write_extensions`).
        handshake.reqq = Some(MAX_ALLOWED_IN_REQUEST_QUEUE);
        // A data channel can neither introduce a peer nor be introduced.
        handshake.m.ut_holepunch = (self.addr.network() != Some(crate::peer_handle::Network::Rtc))
            .then_some(MY_EXTENDED_UT_HOLEPUNCH);
        // We only upload (libtorrent `bt_peer_connection::write_extensions`).
        handshake.upload_only = self.state.is_upload_only().then_some(1);
        // Seconds since we last saw a complete copy, -1 for never
        // (libtorrent `bt_peer_connection::write_extensions`).
        handshake.complete_ago = Some(
            self.state
                .complete_ago()
                .map_or(-1, |ago| i32::try_from(ago.as_secs()).unwrap_or(i32::MAX)),
        );
        // Where we listen, on a connection we made: a peer that reached us
        // knows it (libtorrent `bt_peer_connection::write_extensions`,
        // bt_peer_connection.cpp:2459-2463, the port
        // `session_impl::listen_port(ssl, local_addr)` gives: the one mapped
        // on the gateway over the connection's family, else the one we
        // listen on, whatever announce port is set). An I2P peer is told
        // none: it cannot reach a port of the host.
        if !self.incoming && self.addr.network() != Some(crate::peer_handle::Network::I2p) {
            let shared = &self.state.shared;
            let ipv6 = self.addr.ip().is_some_and(|ip| ip.to_canonical().is_ipv6());
            handshake.p = shared
                .session
                .upgrade()
                .and_then(|session| session.external_port_of(shared.ssl.is_some(), ipv6))
                .map(u32::from);
        }

        Ok(())
    }

    fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }

    fn num_pieces(&self) -> Option<u32> {
        Some(self.state.lengths.total_pieces())
    }

    fn dht_port(&self) -> Option<u16> {
        self.told_dht_port()
    }

    fn answers(&self) -> Option<&AnswerBacklog> {
        Some(self.tx.answers())
    }
}

impl PeerHandler {
    /// Whether what we have is written to the peer, `super_seed` saying
    /// whether we super-seed: a fast connection always (BEP 6), a plain one
    /// only when we show a piece (libtorrent
    /// `bt_peer_connection::write_bitfield`).
    fn shows_bitfield(&self, super_seed: bool) -> bool {
        if self.speaks_fast() {
            return true;
        }
        if self.state.torrent().options.disable_upload() {
            return false;
        }

        // A super-seed tells of no piece but those it hands out
        // (libtorrent `bt_peer_connection::write_bitfield`).
        !super_seed && self.state.get_approx_have_bytes() > 0
    }

    /// What we have, in `buf`, `super_seed` saying whether we super-seed.
    fn bitfield_to_buf(&self, buf: &mut [u8], super_seed: bool) -> anyhow::Result<usize> {
        let fast = self.speaks_fast();
        let total_pieces = self.state.lengths.total_pieces() as usize;
        let upload = !self.state.torrent().options.disable_upload();
        let g = self.state.lock_read("serialize_bitfield_message_to_buf");
        let have = g.get_chunks()?.get_have_pieces();
        let pieces = &have.as_slice()[..total_pieces];
        let msg = if fast && (!upload || pieces.not_any() || super_seed) {
            Message::HaveNone
        } else if fast && pieces.all() {
            Message::HaveAll
        } else {
            Message::Bitfield(ByteBuf(have.as_bytes()))
        };
        let len = msg.serialize(buf, &Default::default)?;
        trace!("sending: {:?}, length={}", &msg, len);
        Ok(len)
    }
}
