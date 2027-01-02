// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{
    net::SocketAddr,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use crate::buffers::{ByteBuf, ByteBufOwned};
use crate::core::{
    hash_id::{Id20, InfoHashes},
    lengths::ChunkInfo,
};
use crate::peer_protocol::{
    Handshake, HashRequest, Hashes, Message, PIECE_MESSAGE_DEFAULT_LEN, PIECE_MESSAGE_PREAMBLE_LEN,
    PartialBlock, Request, SerializeError,
    extended::{
        ExtendedMessage, PeerExtendedMessageIds,
        handshake::ExtendedHandshake,
        i2p_dht::I2pDhtPorts,
        i2p_pex::I2pPex,
        ut_holepunch::UtHolepunch,
        ut_metadata::{UtMetadata, UtMetadataData},
        ut_pex::UtPex,
    },
    max_frame_len, serialize_piece_preamble,
};
use crate::{
    Error, Result,
    disk::{Block, BlockPool},
    limits::Channel,
    meter::Meter,
    read_buf::{Incoming, ReadQuota},
    session::CheckedIncomingConnection,
    session_stats::swarm::{Direction, MessageKind},
    stream_connect::ConnectionKind,
};
use futures::TryFutureExt;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::time::timeout;
use tracing::{Instrument, debug, trace, trace_span};

use crate::mse::{Encryption, EncryptionPolicy};
use crate::peer_handle::PeerHandle;
use crate::session_stats::{Transport, disk::DiskOp};
use crate::{
    file_ops::HeldPiece,
    read_buf::ReadBuf,
    spawn_utils::BlockingSpawner,
    ssl::SslTorrent,
    storage::ReadTurns,
    stream_connect::{Guard, Link, StreamConnector, Transports, UtpSeen},
    type_aliases::BoxAsyncReadVectored,
};

/// Reads blocks to upload, from any thread.
pub trait ChunkReader: Send + Sync {
    /// Each of `chunks` read into its buffer of `bufs`, out of whole pieces
    /// held in `held` when given; on an error, the first block not read and
    /// why.
    fn read_chunks(
        &self,
        chunks: &[ChunkInfo],
        bufs: &mut [&mut [u8]],
        held: Option<&mut HeldPiece>,
    ) -> std::result::Result<(), (usize, anyhow::Error)>;
}

pub trait PeerConnectionHandler {
    fn on_connected(&self, _connection_time: Duration) {}
    /// Whether the outgoing connection, its transport just open, tries the
    /// encrypted handshake where either handshake may be tried; asked once
    /// per connection (libtorrent `bt_peer_connection::on_connected`, by
    /// `torrent_peer::pe_support`). `untried` is what a peer with no
    /// handshake completed starts with under the policy the connection is
    /// made under: plain under [`EncryptionPolicy::Allow`]
    /// (`torrent_peer::pe_support` starts false), encrypted under
    /// [`EncryptionPolicy::Prefer`], and plain under either over a link
    /// that tries the plain one first (`plain_first`), whose failed plain
    /// handshake is followed at once by an encrypted one. A handler that
    /// remembers nothing of the peer answers `untried`.
    fn encrypt_outgoing(&self, untried: bool, _plain_first: bool) -> bool {
        untried
    }
    /// Whether the torrent holds every piece it wants, so that a dial
    /// starting now takes the seeding dial order. A handler that holds no
    /// pieces of a torrent is downloading.
    fn seeding(&self) -> bool {
        false
    }
    /// Where the torrent holds its want for a TCP socket its route held for
    /// others; a handler with none has its dials hold nothing.
    fn tcp_wants(&self) -> Option<&crate::stream_connect::TcpWants> {
        None
    }
    /// The outgoing connection's dial tried uTP: it `opened` a uTP
    /// connection, or a uTP attempt failed and none opened. Told once per
    /// outgoing connection that tried uTP, before it goes on or ends.
    fn on_utp_dialed(&self, _opened: bool) {}
    /// The outgoing connection, made where encryption is preferred,
    /// completed the method it tried: the encryption handshake when
    /// `encrypted`, told once it is done, else the plain BitTorrent
    /// handshake, told once the peer answered it (libtorrent
    /// `bt_peer_connection::on_receive_impl`, `on_receive_handshake`).
    fn on_outgoing_method_worked(&self, _encrypted: bool) {}
    /// The connection, whichever side opened it, completed its handshake,
    /// as `encryption` says; told right after
    /// [`Self::on_handshake`].
    fn on_handshake_encryption(&self, _encryption: Encryption) {}
    /// The connection, carried over with its handshake done and counted
    /// where it was made, is taken up here as `encryption` says; told right
    /// after [`Self::on_handshake`] in place of
    /// [`Self::on_handshake_encryption`], so the handshake is not counted
    /// twice.
    fn on_resumed_encryption(&self, _encryption: Encryption) {}
    fn should_send_bitfield(&self) -> bool;
    fn serialize_bitfield_message_to_buf(&self, buf: &mut [u8]) -> anyhow::Result<usize>;
    /// The bitfield a connection opens with, in `buf`, and its length; none
    /// when it opens without one.
    fn serialize_first_bitfield(&self, buf: &mut [u8]) -> anyhow::Result<Option<usize>> {
        if !self.should_send_bitfield() {
            return Ok(None);
        }
        self.serialize_bitfield_message_to_buf(buf).map(Some)
    }
    /// `speaks_v2`: the peer speaks BEP 52, so it may exchange hashes.
    fn on_handshake(
        &self,
        handshake: Handshake,
        ckind: ConnectionKind,
        speaks_v2: bool,
    ) -> anyhow::Result<()>;
    /// The peer sent an extended handshake, the first or a later one (BEP
    /// 10). Its `m` holds the ids the peer names on the connection after
    /// it, every handshake so far taken together
    /// ([`PeerExtendedMessageIds::updated_by`]); its other fields are as
    /// this one sent them.
    fn on_extended_handshake(
        &self,
        extended_handshake: &ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()>;
    async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()>;
    /// A Piece message received into a block buffer of its own, from the
    /// pool [`Self::block_pool`] names. A handler that names none is never
    /// handed one.
    async fn on_received_block(&self, block: Block) -> anyhow::Result<()> {
        self.on_received_message(Message::Piece(block.piece()))
            .await
    }
    /// The pool the connection receives blocks into, when the handler takes
    /// them by [`Self::on_received_block`]; without one every Piece message
    /// is read in the connection's buffer.
    fn block_pool(&self) -> Option<BlockPool> {
        None
    }
    /// Whether blocks are requested of the peer and not yet received: a
    /// read offers block buffers only then, or while a block is part way in.
    /// Read once per message read, so it is an atomic load, not a lookup. A
    /// handler that does not say is taken to expect them.
    fn expects_blocks(&self) -> bool {
        true
    }
    /// Waits until the connection may read again, when the disk is behind
    /// the blocks the connection queued for it (libtorrent's `bw_disk`
    /// state). A handler that queues nothing never waits.
    async fn disk_room(&self) {}
    /// Where the connection's reads stand, for a handler whose second tick
    /// times them out: a read then takes no timer. A handler with none
    /// gives each read a timer of its own.
    fn read_watch(&self) -> Option<&crate::read_buf::IoWatch> {
        None
    }
    /// Where the connection's writes stand, as [`Self::read_watch`] has
    /// its reads: a write that waits then takes no timer either.
    fn write_watch(&self) -> Option<&crate::read_buf::IoWatch> {
        None
    }
    fn on_uploaded_bytes(&self, bytes: u32);
    /// One write handed the connection's writer `bytes` of block payload,
    /// each block already told to [`Self::on_uploaded_bytes`]. Told once per
    /// write that carried a block (libtorrent stamps `m_last_sent_payload`
    /// once per completed send, in `peer_connection::sent_bytes`).
    fn on_payload_written(&self, _bytes: u64) {}
    /// Waits for the limits over the connection's `channel` to grant some of
    /// the `bytes` it asks for, and returns how many they granted: one or
    /// more when `bytes` is not zero. A grant pays for bytes that cross the
    /// socket, payload and protocol alike (libtorrent
    /// `peer_connection::request_bandwidth`). A connection under no limits
    /// is granted all it asks for.
    async fn request_bandwidth(&self, _channel: Channel, bytes: u64) -> u64 {
        bytes
    }
    /// `bytes` granted that will not cross the socket: the connection ended
    /// holding them.
    fn return_bandwidth(&self, _channel: Channel, _bytes: u64) {}
    /// `bytes` that are not block payload crossed the socket on `channel`:
    /// handshakes and every message but a piece's block (libtorrent
    /// `stat::sent_bytes`, `received_bytes`, the protocol half).
    fn on_protocol_bytes(&self, _channel: Channel, _bytes: u64) {}
    /// `count` messages of `kind` crossed the connection: read whole from
    /// the peer, or framed for it.
    fn on_wire_messages(&self, _direction: Direction, _kind: MessageKind, _count: u64) {}
    /// A read or a write of the socket is taken to have cost `bytes` of IP
    /// and TCP headers, the packet's and its acknowledgement's (libtorrent
    /// `peer_connection::trancieve_ip_packet`, called for every receive and
    /// every send).
    fn on_ip_overhead(&self, _bytes: u64) {}
    /// The connection ended while the peer was sending `block`: the bytes
    /// of it that arrived are dropped. Told once, however the connection
    /// ended.
    fn on_partial_block(&self, _block: PartialBlock) {}
    /// What a read asks the download limits for besides the rest of the
    /// frame it reads: the bytes of the blocks requested of the peer and not
    /// yet received, or what the peer sends in three quarters of a second at
    /// its rate, whichever is more (libtorrent
    /// `peer_connection::wanted_transfer`). A handler that requests nothing
    /// asks for nothing more.
    fn download_wanted(&self) -> u64 {
        0
    }
    /// Takes the block `chunk` the writer was handed, to send it. False
    /// when a Cancel or a Choke dropped it first, and the block is not sent.
    /// A handler that queues no uploads has none to take.
    fn claim_upload(&self, _chunk: &ChunkInfo) -> bool {
        false
    }
    /// The block `chunk` the writer took is sent, or dropped unserved: its
    /// room in the peer's send buffer is free for the next.
    fn upload_done(&self, _chunk: &ChunkInfo) {}
    /// The blocks `chunks` one write sent: [`Self::upload_done`] for each,
    /// told together.
    fn uploads_done(&self, chunks: &[ChunkInfo]) {
        for chunk in chunks {
            self.upload_done(chunk);
        }
    }
    /// Whether the block `chunk` the writer took is read and sent. False
    /// drops it unsent and keeps the connection; an error ends it. A
    /// handler with nothing to check first serves every block.
    async fn serves(&self, _chunk: &ChunkInfo) -> anyhow::Result<bool> {
        Ok(true)
    }
    fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()>;
    /// What reads the blocks the connection uploads on another thread, for
    /// a connection on a thread that must not block. None reads them with
    /// [`Self::read_chunks`] where the connection runs.
    fn chunk_reader(&self) -> Option<Arc<dyn ChunkReader>> {
        None
    }
    /// The read turns the connection's upload reads take, asked once when
    /// it starts uploading. A handler that names no volume shares the
    /// private turns of every storage that names none.
    fn read_turns(&self) -> ReadTurns {
        ReadTurns::private()
    }
    /// Each of `chunks` read into its buffer of `bufs`, out of whole pieces
    /// held in `held` when given. On an error, the first block not read and
    /// why: the blocks before it are read whole. A handler with no faster
    /// way reads them one at a time, and holds nothing.
    fn read_chunks(
        &self,
        chunks: &[ChunkInfo],
        bufs: &mut [&mut [u8]],
        _held: Option<&mut HeldPiece>,
    ) -> std::result::Result<(), (usize, anyhow::Error)> {
        for (i, (chunk, buf)) in chunks.iter().zip(bufs.iter_mut()).enumerate() {
            self.read_chunk(chunk, buf).map_err(|e| (i, e))?;
        }
        Ok(())
    }
    fn update_my_extended_handshake(
        &self,
        _handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    fn client_name_and_version(&self) -> &str {
        crate::client_name_and_version()
    }
    /// The torrent's piece count once its metadata is known: it sets the
    /// length of a bitfield, and so of the longest frame.
    fn num_pieces(&self) -> Option<u32> {
        None
    }
    /// The UDP port of the session's DHT node, when it runs one: the
    /// handshake then sets the DHT bit (BEP 5).
    fn dht_port(&self) -> Option<u16> {
        None
    }
    /// The answers to the peer's messages queued and not yet written. While
    /// they hold [`ANSWER_BACKLOG_LIMIT`] bytes or more, nothing more is read
    /// from the peer. A handler that answers nothing has none.
    fn answers(&self) -> Option<&AnswerBacklog> {
        None
    }
    /// Whether the connection keeps the frames that tell what the peer has
    /// and wants ([`ReadBuf::keep_frames`]), for a handler it is handed
    /// over to next.
    fn keeps_frames(&self) -> bool {
        false
    }
}

/// The most bytes of answers to a peer's messages that may wait for the
/// writer before the connection stops reading from the peer. libtorrent
/// bounds none of these: a hash request is answered at once whatever its
/// send buffer holds (bt_peer_connection.cpp:1162-1233, v2.0.15), as is a
/// Reject, and `can_read` (peer_connection.cpp:6280-6301) looks at the
/// download quota and the disk, never the send buffer. Its block uploads
/// alone stop at `send_buffer_watermark` (peer_connection.cpp:5252-5297,
/// 500 KiB by default, settings_pack.cpp:280); this is that bound, for the
/// answers. Blocks are not counted: the peer's queue of them is capped
/// apart, and the writer reads each only as it sends it.
pub(crate) const ANSWER_BACKLOG_LIMIT: usize = 500 * 1024;

/// A connection's queued answers, in bytes as they go on the wire.
#[derive(Debug, Default)]
pub struct AnswerBacklog {
    bytes: std::sync::atomic::AtomicUsize,
    drained: tokio::sync::Notify,
    // The most bytes queued at once, for a test to read.
    #[cfg(test)]
    most: std::sync::atomic::AtomicUsize,
}

impl AnswerBacklog {
    /// Answers of `bytes` in all are queued for the writer.
    fn queued(&self, bytes: usize) {
        let _held = self
            .bytes
            .fetch_add(bytes, std::sync::atomic::Ordering::AcqRel);
        #[cfg(test)]
        self.most
            .fetch_max(_held + bytes, std::sync::atomic::Ordering::AcqRel);
    }

    /// Answers of `bytes` in all left the queue, written or dropped.
    fn written(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let _ = self.bytes.try_update(
            std::sync::atomic::Ordering::AcqRel,
            std::sync::atomic::Ordering::Acquire,
            |held| Some(held.saturating_sub(bytes)),
        );
        self.drained.notify_waiters();
    }

    /// The most bytes queued at once so far.
    #[cfg(test)]
    pub(crate) fn most(&self) -> usize {
        self.most.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The bytes queued now.
    pub(crate) fn held(&self) -> usize {
        self.bytes.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Returns once fewer than `limit` bytes are queued.
    async fn below(&self, limit: usize) {
        loop {
            let drained = self.drained.notified();
            tokio::pin!(drained);
            drained.as_mut().enable();
            if self.held() < limit {
                return;
            }
            drained.await;
        }
    }
}

/// A message queued because of what the peer sent, counted in its
/// connection's [`AnswerBacklog`] while it waits for the writer. What a
/// message of the peer's brings about is one of these, never one of the
/// messages [`PeerTx`] sends of our own accord.
#[derive(Debug)]
pub enum Answer {
    /// A Reject of a block request (BEP 6).
    Reject(Request),
    HashReject(HashRequest),
    Hashes(Hashes<ByteBufOwned>),
    /// A piece of the metadata, or a Reject of a request for one (BEP 9).
    Metadata(UtMetadata<ByteBufOwned>),
    Choke,
    Unchoke,
    /// A piece the peer may fetch while choked (BEP 6), on its first
    /// Interested.
    AllowedFast(u32),
    /// We want something of what the peer says it has.
    Interested,
    NotInterested,
    /// The next piece a super-seeded peer is handed, once it has the last.
    SuperSeed(u32),
    /// Our DHT node's port (BEP 5).
    Port(u16),
    /// Our I2P DHT node's ports.
    I2pDht(I2pDhtPorts),
    /// The answer to the peer's rendezvous (BEP 55).
    Holepunch(UtHolepunch),
    /// The peer at the address asked to be introduced to this one, which is
    /// told to connect to it: counted in that peer's backlog, not in this
    /// one's ([`PeerTx::introduction`]).
    Introduction {
        addr: SocketAddr,
        // Kept for its drop alone.
        _charge: Charge,
    },
}

impl Answer {
    /// The bytes the answer takes on the wire, near enough: its frame
    /// header, fixed fields and payload. None for one counted elsewhere.
    pub(crate) fn wire_len(&self) -> usize {
        match self {
            Self::Choke | Self::Unchoke | Self::Interested | Self::NotInterested => 5,
            Self::Port(_) => 7,
            Self::AllowedFast(_) | Self::SuperSeed(_) => 9,
            Self::Reject(_) => REQUEST_LEN,
            Self::Holepunch(_) => HOLEPUNCH_LEN,
            Self::I2pDht(_) => 36,
            Self::HashReject(_) => 53,
            Self::Hashes(hashes) => 53 + hashes.hashes.as_ref().len(),
            Self::Metadata(utm) => match utm.as_borrowed() {
                UtMetadata::Data(data) => 64 + data.len(),
                _ => 64,
            },
            Self::Introduction { .. } => 0,
        }
    }

    fn serialize(
        &self,
        out: &mut [u8],
        ext_msg_ids: &dyn Fn() -> PeerExtendedMessageIds,
    ) -> std::result::Result<usize, SerializeError> {
        let message = match self {
            Self::Reject(request) => Message::Reject(*request),
            Self::HashReject(request) => Message::HashReject(*request),
            Self::Hashes(hashes) => Message::Hashes(hashes.as_borrowed()),
            Self::Metadata(utm) => {
                Message::Extended(ExtendedMessage::UtMetadata(utm.as_borrowed()))
            }
            Self::Choke => Message::Choke,
            Self::Unchoke => Message::Unchoke,
            Self::AllowedFast(piece) => Message::AllowedFast(*piece),
            Self::Interested => Message::Interested,
            Self::NotInterested => Message::NotInterested,
            Self::SuperSeed(piece) => Message::Have(*piece),
            Self::Port(port) => Message::Port(*port),
            Self::I2pDht(ports) => Message::Extended(ExtendedMessage::I2pDht(*ports)),
            Self::Holepunch(message) => Message::Extended(ExtendedMessage::UtHolepunch(*message)),
            Self::Introduction { addr, .. } => {
                Message::Extended(ExtendedMessage::UtHolepunch(UtHolepunch::Connect(*addr)))
            }
        };
        message.serialize(out, ext_msg_ids)
    }
}

impl Answer {
    /// The metadata piece `data`.
    pub fn metadata(data: UtMetadataData<ByteBufOwned>) -> Self {
        Self::Metadata(UtMetadata::Data(data))
    }
}

// The longest holepunch message: its frame and extension header, its type,
// an IPv6 address and its kind, a port and an error code.
const HOLEPUNCH_LEN: usize = 6 + 2 + 16 + 2 + 4;

// A request for a block, and the Reject of one: the frame and message ids,
// the piece, the offset and the length.
const REQUEST_LEN: usize = 4 + 1 + 3 * 4;

/// What something queued takes of a connection's backlog, another's or its
/// own, given back once it is dropped: taken by the writer it waited for, or
/// left in the queue of a connection that ended.
#[derive(Debug)]
pub struct Charge {
    // Weak, so what waits in a queue holds neither that queue nor another's
    // open.
    to: Weak<Outgoing>,
    bytes: usize,
}

impl Drop for Charge {
    fn drop(&mut self) {
        if let Some(to) = self.to.upgrade() {
            to.answers.written(self.bytes);
        }
    }
}

#[derive(Debug)]
struct Outgoing {
    queue: UnboundedSender<WriterRequest>,
    answers: AnswerBacklog,
}

/// A connection's queue to its writer, with the backlog of its answers. What
/// a peer's message brings about is queued by [`Self::answer`] alone, which
/// counts it; the rest are what we send of our own accord, one method each,
/// so that nothing else can be queued uncounted. Each is false once the
/// writer is gone.
#[derive(Debug, Clone)]
pub struct PeerTx(Arc<Outgoing>);

impl PeerTx {
    /// A connection's queue, and the end its writer takes.
    pub(crate) fn channel() -> (Self, UnboundedReceiver<WriterRequest>) {
        let (queue, rx) = unbounded_channel();
        let answers = AnswerBacklog::default();
        (Self(Arc::new(Outgoing { queue, answers })), rx)
    }

    /// The answers queued and not yet written.
    pub(crate) fn answers(&self) -> &AnswerBacklog {
        &self.0.answers
    }

    /// How many hold the queue open.
    #[cfg(test)]
    pub(crate) fn holders(&self) -> usize {
        Arc::strong_count(&self.0)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.0.queue.is_closed()
    }

    pub(crate) fn same_channel(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    fn send(&self, request: WriterRequest) -> bool {
        self.0.queue.send(request).is_ok()
    }

    /// Queues `answer`, counted until it is written.
    pub(crate) fn answer(&self, answer: Answer) -> bool {
        self.0.answers.queued(answer.wire_len());
        self.send(WriterRequest::Answer(answer))
    }

    /// The answer that tells another peer to connect to this connection's,
    /// at `addr`, which asked for it: counted here until that peer's writer
    /// takes it.
    pub(crate) fn introduction(&self, addr: SocketAddr) -> Answer {
        self.0.answers.queued(HOLEPUNCH_LEN);
        Answer::Introduction {
            addr,
            _charge: Charge {
                to: Arc::downgrade(&self.0),
                bytes: HOLEPUNCH_LEN,
            },
        }
    }

    /// We ask for a block.
    pub(crate) fn request(&self, request: Request) -> bool {
        self.send(WriterRequest::Message(Message::Request(request)))
    }

    /// We take a request for a block back.
    pub(crate) fn cancel(&self, request: Request) -> bool {
        self.send(WriterRequest::Message(Message::Cancel(request)))
    }

    /// The peer's Choke or Reject took `requests` of ours back, and room was
    /// made for as many new ones, while those taken back may wait to be
    /// written still. They count as answers from now until the writer is
    /// past all that is queued: a peer that takes requests back over and
    /// over, reading none, is read no further. A request is counted nowhere
    /// else, as the peer's request window bounds those outstanding.
    pub(crate) fn requests_taken_back(&self, requests: usize) -> bool {
        if requests == 0 {
            return true;
        }
        let bytes = requests.saturating_mul(REQUEST_LEN);
        self.0.answers.queued(bytes);
        self.send(WriterRequest::TakenBack {
            _charge: Charge {
                to: Arc::downgrade(&self.0),
                bytes,
            },
        })
    }

    /// We ask for hashes.
    pub(crate) fn request_hashes(&self, request: HashRequest) -> bool {
        self.send(WriterRequest::Message(Message::HashRequest(request)))
    }

    /// We ask for a piece of the metadata.
    pub(crate) fn request_metadata(&self, piece: u32) -> bool {
        self.send(WriterRequest::Message(Message::Extended(
            ExtendedMessage::UtMetadata(UtMetadata::Request(piece)),
        )))
    }

    /// We ask to be introduced to the peer at `addr` (BEP 55).
    pub(crate) fn request_introduction(&self, addr: SocketAddr) -> bool {
        self.send(WriterRequest::Message(Message::Extended(
            ExtendedMessage::UtHolepunch(UtHolepunch::Rendezvous(addr)),
        )))
    }

    /// We completed a piece.
    pub(crate) fn have(&self, piece: u32) -> bool {
        self.send(WriterRequest::Message(Message::Have(piece)))
    }

    /// We only upload the torrent now, or no longer only do.
    pub(crate) fn upload_only(&self, enabled: bool) -> bool {
        self.send(WriterRequest::Message(Message::Extended(
            ExtendedMessage::UploadOnly(enabled),
        )))
    }

    pub(crate) fn pex(&self, message: UtPex<ByteBufOwned>) -> bool {
        self.send(WriterRequest::UtPex(message))
    }

    pub(crate) fn i2p_pex(&self, message: I2pPex<ByteBufOwned>) -> bool {
        self.send(WriterRequest::I2pPex(message))
    }

    /// A block the peer's send buffer has room for: how many wait is bounded
    /// apart, by the peer's upload ledger.
    pub(crate) fn upload(&self, chunk: ChunkInfo) -> bool {
        self.send(WriterRequest::ReadChunkRequest(chunk))
    }

    /// What we have, written again.
    pub(crate) fn bitfield(&self) -> bool {
        self.send(WriterRequest::Bitfield)
    }

    pub(crate) fn read_turns(&self, turns: ReadTurns) -> bool {
        self.send(WriterRequest::ReadTurns(turns))
    }

    pub(crate) fn hand_over(&self) -> bool {
        self.send(WriterRequest::HandOver)
    }

    pub(crate) fn disconnect(&self, why: anyhow::Result<()>) -> bool {
        self.send(WriterRequest::Disconnect(why))
    }
}

#[derive(Debug)]
pub enum WriterRequest {
    Message(Message<'static>),
    UtPex(UtPex<ByteBufOwned>),
    /// An I2P PEX message; see [`crate::peer_protocol::extended::i2p_pex`].
    I2pPex(I2pPex<ByteBufOwned>),
    /// An answer to a message of the peer's; see [`AnswerBacklog`].
    Answer(Answer),
    /// Requests queued before this were taken back by the peer; see
    /// [`PeerTx::requests_taken_back`]. Nothing is written for it.
    TakenBack {
        // Kept for its drop alone.
        _charge: Charge,
    },
    ReadChunkRequest(ChunkInfo),
    /// What we have, written again as the connection's first message is
    /// ([`PeerConnectionHandler::should_send_bitfield`],
    /// [`PeerConnectionHandler::serialize_bitfield_message_to_buf`]), as
    /// it stands when it is written: super-seeding ended for the peer
    /// (libtorrent `peer_connection::superseed_piece`).
    Bitfield,
    Disconnect(anyhow::Result<()>),
    /// The connection goes to another handler: the writer sends what it
    /// holds and stops, the reader stops at the next frame's start, and the
    /// connection's parts come back ([`HandOver`]).
    HandOver,
    /// The torrent's files moved: the connection's upload reads take these
    /// turns, of the volume they are on now, from here on.
    ReadTurns(ReadTurns),
}

#[derive(Default, Debug, Copy, Clone, Serialize, Deserialize, Eq, PartialEq)]
pub struct PeerConnectionOptions {
    #[serde(default, with = "optional_seconds")]
    pub connect_timeout: Option<Duration>,

    #[serde(default, with = "optional_seconds")]
    pub read_write_timeout: Option<Duration>,

    #[serde(default, with = "optional_seconds")]
    pub keep_alive_interval: Option<Duration>,

    /// How long the encryption handshake, and then the BitTorrent
    /// handshake, may take on a connection either way; default
    /// [`DEFAULT_HANDSHAKE_TIMEOUT`].
    #[serde(default, with = "optional_seconds")]
    pub handshake_timeout: Option<Duration>,

    /// The most chunk requests to keep outstanding per peer (default 500, and
    /// never more than the peer's reqq). A newly needed piece, such as the
    /// one at a stream's read position after a seek, is requested only after
    /// those, so a smaller window makes streams react faster to seeks.
    pub max_request_window: Option<usize>,

    /// The encryption every connection of the torrent is made and kept
    /// under, over the session's.
    #[serde(default)]
    pub encryption: Option<EncryptionPolicy>,

    /// The orders every outgoing connection of the torrent tries TCP and
    /// uTP in, while it downloads and while it seeds, over the session's.
    #[serde(default)]
    pub dial_orders: Option<crate::DialOrders>,
}

/// libtorrent `settings_pack::handshake_timeout`: a peer that has not
/// finished its handshake this long after it last sent anything is
/// dropped (`peer_connection::second_tick`).
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// libtorrent `settings_pack::peer_connect_timeout`: an outgoing connection
/// not made this long after it was started is given up
/// (`peer_connection::second_tick`, while `m_connecting`).
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

/// The read and write timeout when none is set: libtorrent
/// `settings_pack::peer_timeout`, 120 s.
pub(crate) const DEFAULT_READ_WRITE_TIMEOUT: Duration = Duration::from_secs(120);

/// A keepalive's frame: a length of zero (BEP 3).
pub(crate) const KEEPALIVE: [u8; 4] = [0; 4];

impl PeerConnectionOptions {
    /// The encryption a connection is made and kept under: these options',
    /// else the session's `session`.
    pub(crate) fn encryption_under(&self, session: EncryptionPolicy) -> EncryptionPolicy {
        self.encryption.unwrap_or(session)
    }

    /// The handshake timeout configured.
    pub(crate) fn handshake_timeout(&self) -> Duration {
        self.handshake_timeout.unwrap_or(DEFAULT_HANDSHAKE_TIMEOUT)
    }

    /// The handshake timeout of a connection over `kind`: the configured
    /// one, stretched as the kind says.
    pub(crate) fn handshake_timeout_over(&self, kind: ConnectionKind) -> Duration {
        kind.capabilities()
            .handshake_timeout(self.handshake_timeout())
    }

    /// The read and write timeout configured.
    pub(crate) fn read_write_timeout(&self) -> Duration {
        self.read_write_timeout
            .unwrap_or(DEFAULT_READ_WRITE_TIMEOUT)
    }

    /// The read and write timeout of a connection over `kind`: the
    /// configured one, stretched as the kind says.
    pub(crate) fn read_write_timeout_over(&self, kind: ConnectionKind) -> Duration {
        kind.capabilities().peer_timeout(self.read_write_timeout())
    }

    /// A keepalive goes out over `kind` once nothing has been sent for half
    /// the kind's read timeout, so a peer that times out a silent connection
    /// as we do hears from us in time (libtorrent
    /// `peer_connection::keep_alive`: `timeout() / 2`, the
    /// `settings_pack::peer_timeout`, quadrupled for an I2P peer).
    pub(crate) fn keep_alive_interval_over(&self, kind: ConnectionKind) -> Duration {
        self.keep_alive_interval
            .unwrap_or_else(|| self.read_write_timeout_over(kind) / 2)
    }
}

// A duration as whole seconds, rounded to the nearest one; `None` as none.
mod optional_seconds {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        value: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(duration) => {
                let rounded = duration.as_secs() + u64::from(duration.subsec_millis() >= 500);
                serializer.serialize_some(&rounded)
            }
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Duration>, D::Error> {
        Ok(Option::<u64>::deserialize(deserializer)?.map(Duration::from_secs))
    }
}

pub(crate) struct PeerConnection<H> {
    handler: H,
    peer: PeerHandle,
    info_hashes: InfoHashes,
    peer_id: Id20,
    options: PeerConnectionOptions,
    spawner: BlockingSpawner,
    connector: Arc<StreamConnector>,
    // What an outgoing connection may go over.
    transports: Transports,
    // An SSL torrent's: an outgoing connection is TLS under its CA.
    ssl: Option<Arc<SslTorrent>>,
    // Whom an outgoing connection is dialled for.
    caller: weaver_tunnel::i2p::session::Caller,
}

// The timers and timeouts connections set and make on this thread: a test
// on a runtime of one thread reads how many a run of one sets, whatever
// other tests' connections set at the same time.
#[cfg(test)]
thread_local! {
    static TIMERS_SET: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TIMEOUTS_MADE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn timers_set() -> usize {
    TIMERS_SET.with(std::cell::Cell::get)
}

pub(crate) fn timer_set() {
    #[cfg(test)]
    TIMERS_SET.with(|set| set.set(set.get() + 1));
}

// A timeout's timer is set when what it bounds first waits: tokio's
// `Timeout` polls it before its timer, and a timer is set on its first
// poll.
#[cfg(test)]
fn counted<T>(fut: impl std::future::Future<Output = T>) -> impl std::future::Future<Output = T> {
    let mut fut = Box::pin(fut);
    let mut waited = false;
    std::future::poll_fn(move |cx| {
        let polled = fut.as_mut().poll(cx);
        if polled.is_pending() && !std::mem::replace(&mut waited, true) {
            timer_set();
        }
        polled
    })
}

#[cfg(not(test))]
fn counted<F: std::future::Future>(fut: F) -> F {
    fut
}

// The timeouts connections make on this thread, set or not.
#[cfg(test)]
pub(crate) fn timeouts_made() -> usize {
    TIMEOUTS_MADE.with(std::cell::Cell::get)
}

pub(crate) async fn with_timeout<T>(
    step: crate::IoStep,
    timeout_value: Duration,
    fut: impl std::future::Future<Output = Result<T>>,
) -> crate::Result<T> {
    #[cfg(test)]
    TIMEOUTS_MADE.with(|made| made.set(made.get() + 1));
    match timeout(timeout_value, counted(fut)).await {
        Ok(v) => v,
        Err(_) => Err(Error::Timeout(step)),
    }
}

/// Connections run on a session's uTP threads so far, by the name its
/// threads share: incoming, outgoing, and those of either that ran on its
/// first uTP thread, the one that reads and sends on its sockets. Kept by
/// session, so tests that run at once each read their own.
#[cfg(test)]
static ON_UTP_THREADS: std::sync::Mutex<std::collections::BTreeMap<String, [usize; 3]>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// The connections [`ON_UTP_THREADS`] counted for the session whose uTP
/// threads are named `name`.
#[cfg(test)]
pub(crate) fn on_utp_threads(name: &str) -> [usize; 3] {
    ON_UTP_THREADS
        .lock()
        .unwrap()
        .get(name)
        .copied()
        .unwrap_or_default()
}

#[cfg(test)]
fn count_on_utp_thread(outgoing: bool) {
    if !weaver_utp::on_shard_thread() {
        return;
    }
    // A session's uTP threads are named `utp{session}-{index}`.
    let thread = std::thread::current();
    let Some((session, index)) = thread.name().and_then(|name| name.rsplit_once('-')) else {
        return;
    };
    let mut counts = ON_UTP_THREADS.lock().unwrap();
    let counts = counts.entry(session.to_owned()).or_default();
    counts[usize::from(outgoing)] += 1;
    if index == "0" {
        counts[2] += 1;
    }
}

// The connections carried over from a metadata fetch that a torrent took
// up on a uTP thread, by session as `ON_UTP_THREADS` counts; they were
// counted there already where they first ran, and are not counted again.
#[cfg(test)]
static RESUMED_ON_UTP_THREADS: std::sync::Mutex<std::collections::BTreeMap<String, usize>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// The connections [`RESUMED_ON_UTP_THREADS`] counted for the session whose
/// uTP threads are named `name`.
#[cfg(test)]
pub(crate) fn resumed_on_utp_threads(name: &str) -> usize {
    RESUMED_ON_UTP_THREADS
        .lock()
        .unwrap()
        .get(name)
        .copied()
        .unwrap_or_default()
}

#[cfg(test)]
fn count_resumed_on_utp_thread() {
    if !weaver_utp::on_shard_thread() {
        return;
    }
    let thread = std::thread::current();
    let Some((session, _)) = thread.name().and_then(|name| name.rsplit_once('-')) else {
        return;
    };
    *RESUMED_ON_UTP_THREADS
        .lock()
        .unwrap()
        .entry(session.to_owned())
        .or_default() += 1;
}

/// An outgoing connection open, our handshake sent and the peer's still to
/// read.
pub(crate) struct Connected {
    /// The connection, its writing half under the guard it was made under.
    pub link: Link<crate::mse::Outbound>,
    meter: Meter,
    encryption: crate::mse::Encryption,
    // The connection was made where either handshake may be tried, so the
    // method that completes is remembered.
    prefer: bool,
    write_buf: Box<[u8]>,
    greeting: Id20,
}

struct ManagePeerArgs {
    handshake_supports_extended: bool,
    speaks_v2: bool,
    /// The peer set the fast bit in its handshake (libtorrent
    /// `bt_peer_connection::m_supports_fast`).
    supports_fast: bool,
    read_buf: ReadBuf,
    write_buf: Box<[u8]>,
    read: BoxAsyncReadVectored,
    write: crate::mse::Outbound,
    meter: Meter,
    outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
    /// What the connection is, as a hand-over carries it on.
    opened: Opened,
    /// What the handler before this one handed over with the connection,
    /// when it was handed over to this one.
    resumed: Option<Resumed>,
}

/// What a connection is once its handshakes are done.
#[derive(Clone, Copy)]
struct Opened {
    kind: ConnectionKind,
    handshake: Handshake,
    encryption: crate::mse::Encryption,
    opened_by_peer: bool,
}

/// What a connection handed from one handler to the next carries besides
/// its parts ([`HandedOver`]).
#[derive(Debug, Clone, Copy)]
pub(crate) struct Resumed {
    pub speaks_v2: bool,
    /// The bytes at the front of the read buffer the handler before read
    /// already, and the next one reads again: whole frames, counted once.
    pub replayed: usize,
    /// The bytes the connection had sent when it was handed over: what it
    /// sends after, before the next handler runs it, that handler counts.
    pub sent: u64,
    /// The keepalives among those bytes.
    pub keepalives: u64,
}

/// Our handshake to a peer of the torrent `info_hashes` that `speaks_v2`,
/// offering v2 when the peer does not and the torrent has it, and the DHT
/// when `offers_dht`.
pub(crate) fn greeting(
    info_hashes: InfoHashes,
    peer_id: Id20,
    speaks_v2: bool,
    offers_dht: bool,
) -> Handshake {
    Handshake::new(info_hashes.for_peer(speaks_v2), peer_id)
        .offering_v2(!speaks_v2 && info_hashes.v2.is_some())
        .offering_dht(offers_dht)
}

/// A connection handed from one handler to the next, mid-stream: its
/// halves, the writing one with its encryption state, its read buffer with
/// the bytes read and not yet parsed, its meter, and the peer's handshake,
/// as an incoming connection carries them, and what it was before.
pub(crate) struct HandedOver {
    pub checked: CheckedIncomingConnection,
    pub resumed: Resumed,
}

/// How a connection asked to hand over ended.
pub(crate) enum HandOver {
    Kept(Box<HandedOver>),
    /// The frames kept for the next handler ran past their bound
    /// ([`crate::read_buf::FRAME_RECORD_LIMIT`]): the connection closes.
    RecordFull,
}

/// What a connection may move one way: the bytes its limits paid for, less
/// those that crossed the socket since it was made (libtorrent
/// `peer_connection::m_quota`). Bytes that crossed before anything was paid,
/// the handshakes, are a debt the next payment covers.
struct Quota<'a, H: PeerConnectionHandler> {
    handler: &'a H,
    channel: Channel,
    meter: Meter,
    paid: u64,
}

impl<'a, H: PeerConnectionHandler> Quota<'a, H> {
    fn new(handler: &'a H, channel: Channel, meter: Meter) -> Self {
        Self {
            handler,
            channel,
            meter,
            paid: 0,
        }
    }

    /// A quota of a connection handed over: the `paid` bytes that crossed
    /// under the handler before are no debt of this one, and any that
    /// crossed since are.
    fn resumed(handler: &'a H, channel: Channel, meter: Meter, paid: u64) -> Self {
        let mut quota = Self::new(handler, channel, meter);
        quota.paid = paid;
        quota
    }

    fn crossed(&self) -> u64 {
        match self.channel {
            Channel::Download => self.meter.received(),
            Channel::Upload => self.meter.sent(),
        }
    }

    /// Bytes paid for and not yet moved; below zero, the debt.
    fn held(&self) -> i128 {
        i128::from(self.paid) - i128::from(self.crossed())
    }

    /// Asks the limits for `bytes` beyond what is held.
    async fn pay(&mut self, bytes: u64) {
        let want = u64::try_from(i128::from(bytes) - self.held()).unwrap_or(0);
        self.paid += self.handler.request_bandwidth(self.channel, want).await;
    }

    /// Waits until `bytes` more may cross (libtorrent
    /// `peer_connection::setup_send` writes only what `m_quota` covers).
    async fn reserve(&mut self, bytes: u64) {
        while self.held() < i128::from(bytes) {
            self.pay(bytes).await;
        }
    }
}

// A connection that ends holding quota gives it back, so its limits are
// paid for the bytes that crossed and no more.
impl<H: PeerConnectionHandler> Drop for Quota<'_, H> {
    fn drop(&mut self) {
        if let Ok(held @ 1..) = u64::try_from(self.held()) {
            self.handler.return_bandwidth(self.channel, held);
        }
    }
}

/// What libtorrent adds to the bytes a read wants, for the headers around
/// them (`peer_connection::wanted_transfer`).
pub(crate) const WANTED_SLACK: u64 = 30;

impl<H: PeerConnectionHandler> ReadQuota for Quota<'_, H> {
    // A read waits for a byte or more of quota, and takes what is held. It
    // asks for what completes the frame, or for what the handler wants
    // besides, whichever is more (libtorrent
    // `peer_connection::wanted_transfer`): asking a frame at a time, a
    // connection under a limit would read a frame a round, and leave on its
    // socket the blocks it asked for.
    async fn admit(&mut self, need: usize, room: usize) -> usize {
        while self.held() <= 0 {
            let want = (need as u64 + WANTED_SLACK).max(self.handler.download_wanted());
            self.pay(want).await;
        }
        usize::try_from(self.held()).map_or(room, |held| held.min(room))
    }
}

/// A frame in the writer's buffer, in the order the buffer holds them: its
/// length, the block it carries if it is one, and whether that block is
/// still to be read into it.
struct Framed {
    len: usize,
    chunk: Option<ChunkInfo>,
    read: bool,
    /// What a frame other than a block is counted as once it is written.
    kind: Option<MessageKind>,
}

/// A handler's error as the connection ends in it: one of ours stays as it
/// is, so a close the handler asks for at the handshake is no failure.
fn handler_error(e: anyhow::Error) -> Error {
    e.downcast::<Error>().unwrap_or_else(Error::Anyhow)
}

/// The frame of a message serialized, or none for one the peer cannot be
/// sent: an extension message under an extension it names no id for, or
/// no longer does, is dropped and the connection kept (libtorrent sends
/// nothing to a peer whose id is 0, `bt_peer_connection::write_upload_only`).
fn addressed(serialized: std::result::Result<usize, SerializeError>) -> Result<Option<Framed>> {
    match serialized {
        Ok(len) => Ok(Some(Framed::message(len))),
        Err(e) if e.is_unaddressed() => {
            trace!("dropping a message the peer cannot be sent: {e}");
            Ok(None)
        }
        Err(e) => Err(e.into()),
    }
}

/// What a frame of what we have is: a bitfield, or under the fast extension
/// a have-all or have-none, told apart by its message id.
fn bitfield_kind(frame: &[u8]) -> MessageKind {
    match frame.get(4) {
        Some(14) => MessageKind::HaveAll,
        Some(15) => MessageKind::HaveNone,
        _ => MessageKind::Bitfield,
    }
}

impl Framed {
    fn message(len: usize) -> Self {
        Self {
            len,
            chunk: None,
            read: false,
            kind: None,
        }
    }
}

/// The block frames one write of the writer carries at most, when that many
/// are waiting: 512 KiB of payload, about libtorrent's default send buffer
/// watermark, 500 KiB, which libtorrent fills and writes whole in one writev
/// (`peer_connection::setup_send`). The writer's own buffer holds two; a
/// longer run is framed in a buffer lent for the write.
const BATCH_BLOCKS: usize = 32;
const BATCH_LEN: usize = BATCH_BLOCKS * PIECE_MESSAGE_DEFAULT_LEN;

/// A writer's batch buffer. It is made at the writer's first run of blocks
/// and kept while the writer sends such a run within every keep-alive
/// interval, so a write allocates nothing however many peers are served. A
/// writer that has sent none for a whole interval lets it go, whatever else
/// it sent meanwhile: the haves and keep-alives of an idle connection do
/// not hold it. The memory is 512 KiB for each connection that sent a run
/// of blocks within the last interval, which is what libtorrent holds for
/// each peer it uploads to (a send buffer filled to
/// `send_buffer_watermark`, 500 KiB by default).
struct BatchBuf {
    buf: Option<Box<[u8]>>,
    // The writer has a buffer, held here or lent.
    made: bool,
    stats: Arc<crate::session_stats::disk::DiskStats>,
    // When the buffer was last lent.
    lent: tokio::time::Instant,
    // How long it is kept unlent.
    kept_for: Duration,
}

impl BatchBuf {
    fn new(kept_for: Duration, stats: Arc<crate::session_stats::disk::DiskStats>) -> Self {
        Self {
            buf: None,
            made: false,
            stats,
            lent: tokio::time::Instant::now(),
            kept_for,
        }
    }

    /// The buffer, for one write: it leaves the writer while its blocks are
    /// read, and comes back with [`Self::keep`].
    fn lend(&mut self) -> Box<[u8]> {
        self.lent = tokio::time::Instant::now();
        self.buf.take().unwrap_or_else(|| {
            self.made = true;
            self.stats.batch_buffer_made();
            vec![0u8; BATCH_LEN].into_boxed_slice()
        })
    }

    fn keep(&mut self, buf: Box<[u8]>) {
        self.buf = Some(buf);
    }

    /// The writer sends something that is not a run of blocks: the buffer
    /// goes once it has not been lent for the time it is kept. The clock is
    /// read only while there is a buffer to let go.
    fn unlent(&mut self) {
        if self.buf.is_some() && self.lent.elapsed() >= self.kept_for {
            self.buf = None;
            self.let_go();
        }
    }

    fn let_go(&mut self) {
        if std::mem::take(&mut self.made) {
            self.stats.batch_buffer_let_go();
        }
    }
}

impl Drop for BatchBuf {
    fn drop(&mut self) {
        self.let_go();
    }
}

/// The payloads of `buf` at `spans`, each a start and an end, in order and
/// apart.
fn payloads_in<'a>(buf: &'a mut [u8], spans: &[(usize, usize)]) -> Vec<&'a mut [u8]> {
    let mut payloads = Vec::with_capacity(spans.len());
    let mut rest = buf;
    let mut at = 0;
    for &(start, end) in spans {
        let (_, after) = std::mem::take(&mut rest).split_at_mut(start - at);
        let (payload, after) = after.split_at_mut(end - start);
        payloads.push(payload);
        rest = after;
        at = end;
    }
    payloads
}

// The bytes an upload read of `chunks` reads.
fn read_len(chunks: &[ChunkInfo]) -> u64 {
    chunks.iter().map(|chunk| u64::from(chunk.size)).sum()
}

/// Writes `buf` once its bytes are paid for, `written` counting those the
/// socket took however it ends. The timeout runs only while the socket is
/// written, not while the quota is waited for.
async fn send<H: PeerConnectionHandler>(
    quota: &mut Quota<'_, H>,
    write: &mut crate::mse::Outbound,
    buf: &mut [u8],
    written: &mut usize,
    what: crate::read_buf::IoWait,
    timeout: crate::read_buf::IoTimeout<'_>,
) -> Result<()> {
    quota.reserve(buf.len() as u64).await;
    timeout
        .bound(
            what,
            write.write_counted(buf, written).map_err(Error::Write),
        )
        .await
}

/// The frames of one write, in their order in it. However the connection
/// ends, its writer stopping, or its task dropped, each frame the socket
/// took whole is told to the handler, once; one it took part of is not.
struct Batch<'a, H: PeerConnectionHandler> {
    handler: &'a H,
    frames: Vec<Framed>,
    /// The bytes of the frames the socket took.
    written: usize,
    /// The blocks among the frames told, kept for its room.
    sent: Vec<ChunkInfo>,
}

impl<'a, H: PeerConnectionHandler> Batch<'a, H> {
    fn new(handler: &'a H) -> Self {
        Self {
            handler,
            frames: Vec::new(),
            written: 0,
            sent: Vec::new(),
        }
    }

    /// Tells the handler of the frames written, and is empty again.
    fn count(&mut self) {
        let mut left = std::mem::take(&mut self.written);
        let mut sent_payload = 0u64;
        for framed in self.frames.drain(..) {
            let Some(after) = left.checked_sub(framed.len) else {
                break;
            };
            left = after;
            let payload = framed.chunk.map_or(0, |chunk| chunk.size as usize);
            self.handler
                .on_protocol_bytes(Channel::Upload, (framed.len - payload) as u64);
            if let Some(kind) = framed.kind {
                self.handler.on_wire_messages(Direction::Out, kind, 1);
            }
            if let Some(chunk) = framed.chunk {
                sent_payload += u64::from(chunk.size);
                self.handler.on_uploaded_bytes(chunk.size);
                self.sent.push(chunk);
            }
        }
        if !self.sent.is_empty() {
            self.handler.on_wire_messages(
                Direction::Out,
                MessageKind::Piece,
                self.sent.len() as u64,
            );
            self.handler.uploads_done(&self.sent);
            self.sent.clear();
        }
        if sent_payload > 0 {
            self.handler.on_payload_written(sent_payload);
        }
    }
}

impl<H: PeerConnectionHandler> Drop for Batch<'_, H> {
    fn drop(&mut self) {
        if self.written > 0 {
            self.count();
        }
    }
}

/// The bytes received and not yet read as a message. However the connection
/// ends, its reader or writer stopping, or its task dropped, the Piece
/// message cut short at their front is told to the handler, once (libtorrent
/// `peer_connection::disconnect`, `downloading_piece_progress`).
struct Unread<'a, H: PeerConnectionHandler> {
    handler: &'a H,
    buf: ReadBuf,
}

impl<H: PeerConnectionHandler> Drop for Unread<'_, H> {
    fn drop(&mut self) {
        if let Some(block) = self.buf.partial_block() {
            self.handler.on_partial_block(block);
        }
    }
}

impl<H: PeerConnectionHandler> PeerConnection<H> {
    pub fn new(
        peer: impl Into<PeerHandle>,
        info_hashes: InfoHashes,
        peer_id: Id20,
        handler: H,
        options: Option<PeerConnectionOptions>,
        spawner: BlockingSpawner,
        connector: Arc<StreamConnector>,
    ) -> Self {
        PeerConnection {
            handler,
            peer: peer.into(),
            info_hashes,
            peer_id,
            spawner,
            options: options.unwrap_or_default(),
            connector,
            transports: Transports::Any,
            ssl: None,
            caller: weaver_tunnel::i2p::session::Caller::SHARED,
        }
    }

    /// The outgoing connection goes over `transports`.
    pub fn over(self, transports: Transports) -> Self {
        Self { transports, ..self }
    }

    /// The outgoing connection is TLS under `ssl`'s CA when the torrent is
    /// an SSL torrent; the encryption policy is not read then.
    pub fn under(self, ssl: Option<Arc<SslTorrent>>) -> Self {
        Self { ssl, ..self }
    }

    /// The outgoing connection is dialled for `caller`.
    pub(crate) fn for_caller(self, caller: weaver_tunnel::i2p::session::Caller) -> Self {
        Self { caller, ..self }
    }

    // By the time this is called:
    // read_buf should start with valuable data. The handshake should be removed from it.
    #[cfg(test)]
    pub async fn manage_peer_incoming(
        &self,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
        incoming: CheckedIncomingConnection,
    ) -> Result<()> {
        self.manage_peer_resumed(outgoing_chan, incoming, None)
            .await
            .map(drop)
    }

    /// [`Self::manage_peer_incoming`], for a connection `resumed` from a
    /// handler before this one too: our handshake went out already and is
    /// not written again, the peer's is handed to
    /// [`PeerConnectionHandler::on_handshake`] as it came, and what the
    /// handshakes did was counted then. The connection's parts come back
    /// when it is asked to hand over ([`WriterRequest::HandOver`]).
    pub(crate) async fn manage_peer_resumed(
        &self,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
        mut incoming: CheckedIncomingConnection,
        resumed: Option<Resumed>,
    ) -> Result<HandOver> {
        #[cfg(test)]
        if resumed.is_none() {
            count_on_utp_thread(false);
        } else {
            count_resumed_on_utp_thread();
        }
        // A peer speaks v2 when it greets with the truncated v2 hash or
        // offers v2, which a torrent without v2 refuses (libtorrent
        // `bt_peer_connection::on_receive_handshake`).
        let greeted = incoming.handshake.info_hash;
        let speaks_v2 = match resumed {
            Some(resumed) => resumed.speaks_v2,
            None => self.info_hashes.is_v2(greeted) || incoming.handshake.offers_v2(),
        };
        if !self.info_hashes.answers_to(greeted) || (speaks_v2 && self.info_hashes.v2.is_none()) {
            return Err(Error::WrongInfoHash);
        }

        if incoming.handshake.peer_id == self.peer_id {
            return Err(Error::ConnectingToOurselves);
        }

        trace!(kind = ?incoming.kind, "incoming connection");

        let mut write_buf = self.frame_buf();
        if resumed.is_none() && incoming.kind != ConnectionKind::Rtc {
            let my_handshake = self.greeting(speaks_v2);
            let hlen = my_handshake.serialize_unchecked_len(&mut write_buf);
            with_timeout(
                crate::IoStep::WritingHandshake,
                self.options.handshake_timeout_over(incoming.kind),
                incoming
                    .writer
                    .write_all(&mut write_buf[..hlen])
                    .map_err(Error::WriteHandshake),
            )
            .await?;
        }

        // What the peer supports is in the peer's handshake, not in ours.
        let handshake_supports_extended = incoming.handshake.supports_extended();
        let supports_fast = incoming.handshake.supports_fast();

        self.handler
            .on_handshake(incoming.handshake, incoming.kind, speaks_v2)
            .map_err(handler_error)?;
        if resumed.is_none() {
            self.handler.on_handshake_encryption(incoming.encryption);
        } else {
            self.handler.on_resumed_encryption(incoming.encryption);
        }

        self.manage_peer(ManagePeerArgs {
            opened: Opened {
                kind: incoming.kind,
                handshake: incoming.handshake,
                encryption: incoming.encryption,
                opened_by_peer: incoming.opened_by_peer,
            },
            resumed,
            handshake_supports_extended,
            speaks_v2,
            supports_fast,
            read_buf: incoming.read_buf,
            write_buf,
            read: incoming.reader,
            write: incoming.writer,
            meter: incoming.meter,
            outgoing_chan,
        })
        .await
    }

    #[cfg(test)]
    pub async fn manage_peer_outgoing(
        &self,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
    ) -> Result<()> {
        self.run_outgoing(outgoing_chan).await.map(drop)
    }

    /// [`Self::manage_peer_outgoing`], with the connection's parts once it
    /// is asked to hand over ([`WriterRequest::HandOver`]).
    #[cfg(test)]
    pub(crate) async fn run_outgoing(
        &self,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
    ) -> Result<HandOver> {
        let connected = self.connect_outgoing().await?;
        self.run_connected(connected, outgoing_chan).await
    }

    /// Connects to the peer and sends our handshake.
    pub(crate) async fn connect_outgoing(&self) -> Result<Connected> {
        // The session's: the kind dialled and the kind that connects
        // stretch them.
        let handshake_timeout = self.options.handshake_timeout();
        let connect_timeout = self
            .options
            .connect_timeout
            .unwrap_or(DEFAULT_CONNECT_TIMEOUT);

        let mut write_buf = self.frame_buf();
        // Every peer is greeted as v1 first, which a hybrid's v2 peers
        // answer too (libtorrent `peer_connection::associated_info_hash`).
        let handshake = self.greeting(false);
        let greeting = handshake.info_hash;
        let hsz = handshake.serialize_unchecked_len(&mut write_buf);

        // Connecting includes sending our handshake: an encrypted connection
        // carries it inside the encryption handshake.
        let now = Instant::now();
        let seen = UtpSeen::default();
        let policy = self.options.encryption_under(self.connector.encryption());
        let prefer = match policy {
            EncryptionPolicy::Allow | EncryptionPolicy::Prefer => true,
            EncryptionPolicy::Disabled | EncryptionPolicy::Require => false,
        };
        let connected = self
            .connector
            .connect_link(
                self.peer,
                self.transports,
                match &self.ssl {
                    Some(ssl) => Guard::Tls(ssl),
                    None => Guard::Mse(policy),
                },
                &greeting,
                &write_buf[..hsz],
                |untried, plain_first| self.handler.encrypt_outgoing(untried, plain_first),
                connect_timeout,
                handshake_timeout,
                self.handler.tcp_wants(),
                &seen,
                Some(
                    self.options
                        .dial_orders
                        .unwrap_or_else(|| self.connector.dial_orders())
                        .pick(self.handler.seeding()),
                ),
                self.caller,
            )
            .await;
        if let Some(opened) = seen.get() {
            self.handler.on_utp_dialed(opened);
        }
        let (link, meter, encryption) = connected?;
        self.handler.on_connected(now.elapsed());
        if prefer && encryption.is_encrypted() {
            self.handler.on_outgoing_method_worked(true);
        }
        Ok(Connected {
            link,
            meter,
            encryption,
            prefer,
            write_buf,
            greeting,
        })
    }

    /// Runs a connection [`Self::connect_outgoing`] opened, from the peer's
    /// handshake on.
    pub(crate) async fn manage_connected(
        &self,
        connected: Connected,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
    ) -> Result<()> {
        self.run_connected(connected, outgoing_chan).await.map(drop)
    }

    /// [`Self::manage_connected`], with the connection's parts once it is
    /// asked to hand over ([`WriterRequest::HandOver`]).
    pub(crate) async fn run_connected(
        &self,
        connected: Connected,
        outgoing_chan: tokio::sync::mpsc::UnboundedReceiver<WriterRequest>,
    ) -> Result<HandOver> {
        let Connected {
            link:
                Link {
                    kind: ckind,
                    mut read,
                    write,
                    ..
                },
            meter,
            encryption,
            prefer,
            write_buf,
            greeting,
        } = connected;
        let handshake_timeout = self.options.handshake_timeout_over(ckind);
        #[cfg(test)]
        count_on_utp_thread(true);
        async move {
            let mut read_buf = ReadBuf::new();
            let h = read_buf
                .read_handshake(&mut read, handshake_timeout)
                .await?;
            let handshake_supports_extended = h.supports_extended();
            let supports_fast = h.supports_fast();
            trace!(supports_fast, handshake_supports_extended, "connected");
            if !self.info_hashes.accepts_answer(greeting, h.info_hash) {
                return Err(Error::WrongInfoHash);
            }
            // Only the hash it answers with says the peer speaks v2
            // (libtorrent `bt_peer_connection::on_receive_handshake`).
            let speaks_v2 = self.info_hashes.is_v2(h.info_hash);

            if h.peer_id == self.peer_id {
                return Err(Error::ConnectingToOurselves);
            }

            let opened = Opened {
                kind: ckind,
                handshake: h,
                encryption,
                opened_by_peer: false,
            };
            self.handler
                .on_handshake(h, ckind, speaks_v2)
                .map_err(handler_error)?;
            // The peer answered, so a plain handshake works with it; an
            // encrypted one was told so when it was done (libtorrent
            // `bt_peer_connection::on_receive_handshake`).
            if prefer && !encryption.is_encrypted() {
                self.handler.on_outgoing_method_worked(false);
            }
            self.handler.on_handshake_encryption(encryption);

            self.manage_peer(ManagePeerArgs {
                handshake_supports_extended,
                speaks_v2,
                supports_fast,
                read_buf,
                write_buf,
                read,
                write,
                meter,
                outgoing_chan,
                opened,
                resumed: None,
            })
            .await
        }
        .instrument(trace_span!("", kind=%ckind))
        .await
    }

    /// A buffer for the longest frame of the torrent.
    fn frame_buf(&self) -> Box<[u8]> {
        // The longest frame, and room for a block's frame behind it, so a
        // write carries more than one frame.
        vec![0u8; max_frame_len(self.handler.num_pieces()) + PIECE_MESSAGE_DEFAULT_LEN]
            .into_boxed_slice()
    }

    /// Our handshake: the hash of the protocol the peer speaks, offering
    /// v2 to a peer that does not speak it when the torrent has v2
    /// (libtorrent `bt_peer_connection::write_handshake`).
    fn greeting(&self, speaks_v2: bool) -> Handshake {
        greeting(
            self.info_hashes,
            self.peer_id,
            speaks_v2,
            self.handler.dht_port().is_some(),
        )
    }

    async fn manage_peer(&self, args: ManagePeerArgs) -> Result<HandOver> {
        let ManagePeerArgs {
            handshake_supports_extended,
            speaks_v2,
            supports_fast,
            read_buf,
            mut write_buf,
            mut read,
            mut write,
            meter,
            mut outgoing_chan,
            opened,
            resumed,
        } = args;
        let replayed = resumed.map(|resumed| resumed.replayed);
        // What the connection sent after its hand-over, before this handler
        // writes anything.
        let sent_since_handed =
            resumed.map_or(0, |resumed| meter.sent().saturating_sub(resumed.sent));
        let mut unread = Unread {
            handler: &self.handler,
            buf: read_buf,
        };
        // Blocks go into buffers of their own when the handler takes them.
        if let Some(pool) = self.handler.block_pool() {
            unread.buf.receive_blocks_into(pool);
        }
        if self.handler.keeps_frames() {
            unread.buf.keep_frames();
        }

        let link_kind = opened.kind;
        let rwtimeout = self.options.read_write_timeout_over(link_kind);
        let read_timeout = match self.handler.read_watch() {
            Some(watch) => crate::read_buf::IoTimeout::Watched(watch, rwtimeout),
            None => crate::read_buf::IoTimeout::Timer(rwtimeout),
        };
        let write_timeout = match self.handler.write_watch() {
            Some(watch) => crate::read_buf::IoTimeout::Watched(watch, rwtimeout),
            None => crate::read_buf::IoTimeout::Timer(rwtimeout),
        };

        // The handshakes, and the encryption handshake before them, crossed
        // already: protocol bytes, and a debt each quota pays first. On a
        // connection handed over they were counted by the handler before,
        // as was every byte read since but those of a frame cut short, which
        // are counted once their frame is read.
        let (mut down, mut up) = match replayed {
            None => {
                self.handler.on_protocol_bytes(
                    Channel::Download,
                    meter
                        .received()
                        .saturating_sub(unread.buf.buffered() as u64),
                );
                self.handler
                    .on_protocol_bytes(Channel::Upload, meter.sent());
                (
                    Quota::new(&self.handler, Channel::Download, meter.clone()),
                    Quota::new(&self.handler, Channel::Upload, meter.clone()),
                )
            }
            // What the connection sent after its hand-over, the keepalives
            // that held it while the torrent checked its files, is a debt of
            // the upload quota, as a new connection's handshakes are, and is
            // counted once below.
            Some(_) => (
                Quota::resumed(
                    &self.handler,
                    Channel::Download,
                    meter.clone(),
                    meter.received(),
                ),
                Quota::resumed(
                    &self.handler,
                    Channel::Upload,
                    meter.clone(),
                    resumed.map_or(0, |resumed| resumed.sent),
                ),
            ),
        };
        let mut replay_left = replayed.unwrap_or(0) as u64;
        // Asks the reader to stop at the next frame's start, once the writer
        // is asked to hand over; the reader says when it has.
        let stop = tokio::sync::Notify::new();
        let stop = &stop;
        let stopped = tokio::sync::Notify::new();
        let stopped = &stopped;

        let extended_handshake: RwLock<Option<PeerExtendedMessageIds>> = RwLock::new(None);
        let extended_handshake_ref = &extended_handshake;
        let supports_extended = handshake_supports_extended;

        if supports_extended {
            let mut my_extended = ExtendedHandshake::new();
            let version = if link_kind == ConnectionKind::Rtc {
                crate::client_name_and_version()
            } else {
                self.handler.client_name_and_version()
            };
            my_extended.v = Some(ByteBuf(version.as_bytes()));
            // Where we see the peer, when it is at an address and its kind
            // says to tell it (libtorrent 2.0 sends none to an I2P peer,
            // src/bt_peer_connection.cpp:2455-2459).
            my_extended.yourip = self
                .peer
                .ip()
                .filter(|_| link_kind.capabilities().sends_yourip)
                .map(Into::into);
            self.handler
                .update_my_extended_handshake(&mut my_extended)
                .map_err(Error::Anyhow)?;
            let earlier = unread.buf.advertised();
            unread.buf.set_advertised(my_extended.m);
            // A connection handed over sent its earlier handler's extended
            // handshake: what that one offered and this one does not is
            // withdrawn (BEP 10's later handshakes add to the one before).
            if resumed.is_some() {
                my_extended.m = my_extended.m.withdrawing(&earlier);
            }
            let my_extended = Message::Extended(ExtendedMessage::Handshake(my_extended));
            trace!("sending extended handshake");
            let esz = my_extended.serialize(&mut write_buf, &Default::default)?;
            send(
                &mut up,
                &mut write,
                &mut write_buf[..esz],
                &mut 0,
                crate::read_buf::IoWait::WritingExtendedHandshake,
                write_timeout,
            )
            .await?;
            self.handler.on_protocol_bytes(Channel::Upload, esz as u64);
            self.handler
                .on_wire_messages(Direction::Out, MessageKind::ExtendedHandshake, 1);
        }

        // A connection on a uTP thread reads the blocks it uploads on the
        // session's blocking threads, its buffer handed there and back:
        // nothing that blocks runs on a uTP thread. It has one batch out at
        // a time, so its reads run in order. Every upload read takes a read
        // turn of the torrent's volume; on one that reads whole pieces the
        // connection holds the last piece it read, and serves the blocks
        // asked of it from there.
        // A move of the torrent's files hands the connection the turns of
        // the volume they moved to (`WriterRequest::ReadTurns`), between
        // two batches, the piece it held let go.
        let mut turns = self.handler.read_turns();
        let mut held = turns.whole_pieces().then(HeldPiece::default);
        let upload_reader = if crate::spawn_utils::on_transport_thread() {
            self.handler.chunk_reader()
        } else {
            None
        };
        let transport = link_kind;
        let stats = self.spawner.stats().clone();
        let stats = &*stats;
        // The headers each read and write is taken to cost, by the peer's
        // address family; none for a peer with no address.
        let family = self.peer.addr().map(|addr| usize::from(addr.is_ipv6()));
        let written_overhead = move |bytes: usize| {
            family.map_or(0, |family| {
                crate::read_buf::ip_packets(bytes)[family] * crate::read_buf::IP_HEADER[family]
            })
        };
        // The extended handshake went out before the transport was known
        // here, in one buffer. The handshakes that open a connection, the
        // encryption's and BitTorrent's, are counted on neither side: a
        // connection counts what it reads and writes once it is open.
        if supports_extended {
            stats.sent(transport);
        }
        // The keepalives written after a hand-over, while the torrent
        // checked its files, are counted as the writer counts its own.
        if let Some(resumed) = resumed {
            if sent_since_handed > 0 {
                self.handler
                    .on_protocol_bytes(Channel::Upload, sent_since_handed);
            }
            if resumed.keepalives > 0 {
                self.handler.on_wire_messages(
                    Direction::Out,
                    MessageKind::KeepAlive,
                    resumed.keepalives,
                );
                for _ in 0..resumed.keepalives {
                    stats.sent(transport);
                }
                self.handler
                    .on_ip_overhead(written_overhead(KEEPALIVE.len()) * resumed.keepalives);
            }
        }

        let writer = async move {
            let keep_alive_interval = self.options.keep_alive_interval_over(link_kind);

            if let Some(len) = self
                .handler
                .serialize_first_bitfield(&mut write_buf)
                .map_err(Error::Anyhow)?
            {
                // Read here, as the write may encrypt the buffer in place,
                // and counted once the write is done.
                let kind = bitfield_kind(&write_buf);
                send(
                    &mut up,
                    &mut write,
                    &mut write_buf[..len],
                    &mut 0,
                    crate::read_buf::IoWait::WritingBitfield,
                    write_timeout,
                )
                .await?;
                stats.sent(transport);
                self.handler.on_protocol_bytes(Channel::Upload, len as u64);
                self.handler.on_wire_messages(Direction::Out, kind, 1);
                self.handler.on_ip_overhead(written_overhead(len));
                trace!("sent bitfield");
            }

            // The frames queued behind the first go out in the same write, as
            // many as the buffer holds: a block while the room left holds its
            // frame, any other message while it holds the longest frame. One
            // that does not fit is the first of the next write.
            let longest_frame = write_buf.len() - PIECE_MESSAGE_DEFAULT_LEN;
            let mut carried: Option<WriterRequest> = None;
            let mut batch = Batch::new(&self.handler);
            let mut batch_buf = BatchBuf::new(keep_alive_interval, self.spawner.stats().clone());
            // Asked to hand over: the reader has stopped, and what is queued
            // goes out before the writing half does.
            let mut draining = false;
            // One timer for the connection's keepalives, not one for each
            // wait: it is set again only when it goes off before a
            // keepalive is due.
            timer_set();
            let mut keep_alive = std::pin::pin!(tokio::time::sleep(keep_alive_interval));
            loop {
                let first = match carried.take() {
                    Some(req) => req,
                    None => {
                        let due = tokio::time::Instant::now().checked_add(keep_alive_interval);
                        loop {
                            tokio::select! {
                                biased;
                                msg = outgoing_chan.recv() => match msg {
                                    // Nothing is written for it, so it does
                                    // not put the keepalive off.
                                    Some(WriterRequest::TakenBack { .. }) => {}
                                    Some(msg) => break msg,
                                    None => return Err(Error::TorrentIsNotLive),
                                },
                                () = keep_alive.as_mut(), if due.is_some() => {
                                    let due = due.expect("a keepalive is due");
                                    if tokio::time::Instant::now() >= due {
                                        break WriterRequest::Message(Message::KeepAlive);
                                    }
                                    timer_set();
                                    keep_alive.as_mut().reset(due);
                                }
                            }
                        }
                    }
                };

                // The rest of the connection runs once this task has run its
                // share, not after every message.
                tokio::task::coop::consume_budget().await;

                let ext_msg_ids = &|| {
                    extended_handshake_ref
                        .read()
                        .as_ref()
                        .map_or_default(|e| *e)
                };

                // A run of blocks longer than the writer's buffer holds is
                // framed in a batch buffer, so it goes in one write.
                let mut lent = (matches!(first, WriterRequest::ReadChunkRequest(_))
                    && outgoing_chan.len() >= 2
                    && BATCH_LEN > write_buf.len())
                .then(|| batch_buf.lend());
                if lent.is_none() {
                    batch_buf.unlent();
                }
                let buf: &mut [u8] = match &mut lent {
                    Some(lent) => lent,
                    None => &mut write_buf,
                };

                let mut filled = 0;
                let mut answered = 0;
                let mut requests = 0u64;
                let mut ending = None;
                let mut handing = false;
                let mut next = Some(first);
                while let Some(req) = next.take() {
                    trace!(kind = ?req.frame_kind(), "about to send");
                    let needs = match &req {
                        WriterRequest::ReadChunkRequest(chunk) => {
                            PIECE_MESSAGE_PREAMBLE_LEN + chunk.size as usize
                        }
                        WriterRequest::Disconnect(_)
                        | WriterRequest::HandOver
                        | WriterRequest::TakenBack { .. } => 0,
                        // New turns are taken between two batches: the
                        // blocks framed before them read on the old ones.
                        WriterRequest::ReadTurns(_)
                            if batch.frames.iter().any(|framed| framed.read) =>
                        {
                            usize::MAX
                        }
                        WriterRequest::ReadTurns(_) => 0,
                        // An I2P PEX message is as long as the peers it
                        // names, at most MAX_I2P_PEX_ADDED.
                        WriterRequest::I2pPex(pex) => pex.frame_len(),
                        _ => longest_frame,
                    };
                    if filled > 0 && buf.len() - filled < needs {
                        carried = Some(req);
                        break;
                    }
                    let out = &mut buf[filled..];
                    let mut kind = req.frame_kind();
                    let request = kind == Some(MessageKind::Request);
                    let framed = match req {
                        WriterRequest::Message(msg) => addressed(msg.serialize(out, ext_msg_ids))?,
                        WriterRequest::UtPex(ut_pex) => addressed(
                            Message::Extended(ExtendedMessage::UtPex(ut_pex.as_borrowed()))
                                .serialize(out, ext_msg_ids),
                        )?,
                        WriterRequest::I2pPex(pex) => addressed(
                            Message::Extended(ExtendedMessage::I2pPex(pex.as_borrowed()))
                                .serialize(out, ext_msg_ids),
                        )?,
                        WriterRequest::Answer(answer) => {
                            answered += answer.wire_len();
                            addressed(answer.serialize(out, ext_msg_ids))?
                        }
                        // The requests before it are framed.
                        WriterRequest::TakenBack { .. } => None,
                        WriterRequest::ReadChunkRequest(chunk) => {
                            if !self.handler.claim_upload(&chunk) {
                                trace!(?chunk, "upload taken off the queue before it was sent");
                                None
                            } else if !self
                                .handler
                                .serves(&chunk)
                                .await
                                .map_err(Error::ReadChunk)?
                            {
                                // The block is refused, with a Reject on a
                                // fast connection (libtorrent
                                // `peer_connection::fill_send_buffer`, a
                                // piece we turn out not to have).
                                trace!(?chunk, "upload not served");
                                self.handler.upload_done(&chunk);
                                supports_fast
                                    .then(|| {
                                        let reject = Message::Reject(Request {
                                            index: chunk.piece_index.get(),
                                            begin: chunk.offset,
                                            length: chunk.size,
                                        });
                                        reject.serialize(out, ext_msg_ids).map(Framed::message)
                                    })
                                    .transpose()?
                            } else {
                                #[allow(unused_mut)]
                                let mut read = true;

                                #[cfg(test)]
                                {
                                    use tracing::warn;
                                    // This is poor-mans fault injection for running e2e tests.
                                    use crate::tests::test_util::TestPeerMetadata;
                                    let tpm = TestPeerMetadata::from_peer_id(self.peer_id);
                                    use rand::RngExt;
                                    if rand::rng().random_bool(tpm.disconnect_probability()) {
                                        return Err(Error::TestDisconnect);
                                    }

                                    #[allow(clippy::cast_possible_truncation)]
                                    let sleep_ms = (rand::rng().random::<f64>()
                                        * (tpm.max_random_sleep_ms as f64))
                                        as u64;
                                    if sleep_ms > 0 {
                                        tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                                    }

                                    if rand::rng().random_bool(tpm.bad_data_probability()) {
                                        warn!(
                                            "will NOT actually read the data to simulate a malicious peer that sends garbage"
                                        );
                                        out[..needs].fill(0);
                                        read = false;
                                    }
                                }

                                serialize_piece_preamble(&chunk, out);
                                Some(Framed {
                                    len: needs,
                                    chunk: Some(chunk),
                                    read,
                                    kind: None,
                                })
                            }
                        }
                        WriterRequest::Bitfield => {
                            if self.handler.should_send_bitfield() {
                                let len = self
                                    .handler
                                    .serialize_bitfield_message_to_buf(out)
                                    .map_err(Error::Anyhow)?;
                                kind = Some(bitfield_kind(out));
                                Some(Framed::message(len))
                            } else {
                                None
                            }
                        }
                        WriterRequest::ReadTurns(moved) => {
                            held = moved.whole_pieces().then(HeldPiece::default);
                            turns = moved;
                            None
                        }
                        WriterRequest::Disconnect(res) => {
                            trace!("disconnect requested, closing writer");
                            ending = Some(match res {
                                Ok(()) => Error::Disconnect,
                                Err(e) => Error::DisconnectWithSource(e),
                            });
                            break;
                        }
                        WriterRequest::HandOver => {
                            trace!("hand-over requested, stopping writer");
                            handing = true;
                            break;
                        }
                    };
                    if let Some(mut framed) = framed {
                        if framed.chunk.is_none() {
                            framed.kind = kind;
                        }
                        filled += framed.len;
                        requests += u64::from(request);
                        batch.frames.push(framed);
                    }
                    next = outgoing_chan.try_recv().ok();
                }

                // The batch's blocks are read together, on one blocking
                // thread, a run of them next to one another on disk in one
                // read. A read that fails ends the connection once the
                // frames before its block are out.
                let mut failed = None;
                if batch.frames.iter().any(|framed| framed.read) {
                    // Each block read: where its frame is in the batch and
                    // the buffer, the block, and where its payload goes.
                    let mut places = Vec::new();
                    let mut chunks = Vec::new();
                    let mut spans = Vec::new();
                    let mut at = 0;
                    for (i, framed) in batch.frames.iter().enumerate() {
                        if let (true, Some(chunk)) = (framed.read, framed.chunk) {
                            places.push((i, at));
                            chunks.push(chunk);
                            spans.push((at + PIECE_MESSAGE_PREAMBLE_LEN, at + framed.len));
                        }
                        at += framed.len;
                    }
                    let read = match &upload_reader {
                        Some(reader) => {
                            // The buffer the frames are in goes to the
                            // blocking thread and comes back filled.
                            let owned = match lent.take() {
                                Some(lent) => (lent, true),
                                None => (std::mem::take(&mut write_buf), false),
                            };
                            let reader = reader.clone();
                            let mut piece = held.take();
                            let (owned, piece, read) = self
                                .spawner
                                .read_off_shard(&turns, move |stats| {
                                    let (mut buf, was_lent) = owned;
                                    let mut payloads = payloads_in(&mut buf, &spans);
                                    let call = stats.call(DiskOp::UploadReadUtp);
                                    call.bytes(read_len(&chunks));
                                    stats.upload_read(Transport::Utp, chunks.len() as u64);
                                    let read =
                                        reader.read_chunks(&chunks, &mut payloads, piece.as_mut());
                                    drop(call);
                                    drop(payloads);
                                    ((buf, was_lent), piece, read)
                                })
                                .await
                                .ok_or(Error::TorrentIsNotLive)?;
                            held = piece;
                            match owned {
                                (buf, true) => lent = Some(buf),
                                (buf, false) => write_buf = buf,
                            }
                            read
                        }
                        None => {
                            let mut payloads = payloads_in(buf, &spans);
                            let piece = held.as_mut();
                            self.spawner
                                .block_in_place_in_turn(&turns, || {
                                    let call = stats.call(DiskOp::UploadReadTcp);
                                    call.bytes(read_len(&chunks));
                                    stats.upload_read(Transport::Tcp, chunks.len() as u64);
                                    self.handler.read_chunks(&chunks, &mut payloads, piece)
                                })
                                .await
                        }
                    };
                    if let Err((k, e)) = read {
                        let (i, at) = places[k];
                        batch.frames.truncate(i);
                        filled = at;
                        // The requests framed behind the block go out no
                        // more than it does.
                        requests = batch
                            .frames
                            .iter()
                            .filter(|framed| framed.kind == Some(MessageKind::Request))
                            .count() as u64;
                        failed = Some(Error::ReadChunk(e));
                    }
                }

                let buf: &mut [u8] = match &mut lent {
                    Some(lent) => lent,
                    None => &mut write_buf,
                };
                if filled > 0 {
                    send(
                        &mut up,
                        &mut write,
                        &mut buf[..filled],
                        &mut batch.written,
                        crate::read_buf::IoWait::Writing,
                        write_timeout,
                    )
                    .await?;
                    stats.sent(transport);
                    self.handler.on_ip_overhead(written_overhead(filled));
                    if requests > 0 {
                        stats.requests_sent(transport, requests);
                    }
                }
                if let Some(answers) = self.handler.answers() {
                    answers.written(answered);
                }
                if let Some(lent) = lent {
                    batch_buf.keep(lent);
                }

                batch.count();

                if let Some(e) = failed.or(ending) {
                    return Err(e);
                }
                // Asked to hand over, the writer first stops the reader, so
                // nothing a frame it reads queues is left behind, then writes
                // everything queued, the frames queued behind the hand-over
                // included. Then the writing half goes on, with its
                // encryption state, under the next handler.
                if handing && !draining {
                    stop.notify_one();
                    stopped.notified().await;
                    draining = true;
                }
                if draining && carried.is_none() {
                    match outgoing_chan.try_recv() {
                        Ok(req) => carried = Some(req),
                        Err(_) => return Ok::<_, Error>((write, outgoing_chan)),
                    }
                }
            }
        };

        let reading = &mut unread.buf;
        let reader = async move {
            let num_pieces = self.handler.num_pieces();
            loop {
                // A peer whose answers pile up, unread, is not read from
                // until the writer has sent enough of them. A stop comes
                // here too: the writer that asks for it sends nothing until
                // the reader has stopped.
                if let Some(answers) = self.handler.answers()
                    && answers.held() >= ANSWER_BACKLOG_LIMIT
                {
                    tokio::select! {
                        biased;
                        () = stop.notified() => {
                            stopped.notify_one();
                            return Ok::<_, Error>(read);
                        }
                        () = answers.below(ANSWER_BACKLOG_LIMIT) => {}
                    }
                }
                // A connection the disk is behind waits for it first.
                self.handler.disk_room().await;
                // What the socket reads behind the last message did: one
                // read of the socket carries many messages, and is counted
                // once.
                if let Some(reads) = reading.take_socket_reads() {
                    stats.received(transport, reads.calls);
                    if let Some(family) = family {
                        self.handler.on_ip_overhead(
                            reads.packets[family] * crate::read_buf::IP_HEADER[family],
                        );
                    }
                    if reads.growths > 0 {
                        stats.read_buffers_grew(reads.growths);
                    }
                }
                let read_before = reading.consumed();
                reading.expect_blocks(self.handler.expects_blocks());
                // A frame the handler before read already is handled again
                // here, and counted no more: replayed frames are whole, so
                // the next message is one while any is left.
                let replaying = replay_left > 0;
                // A stop comes between frames: a read cut short keeps what
                // it read in the buffer, and a message read is handled
                // whole before the next stop is looked at.
                let next = tokio::select! {
                    biased;
                    () = stop.notified() => None,
                    next = reading.read_next(&mut read, read_timeout, num_pieces, &mut down) => Some(next),
                };
                let Some(next) = next else {
                    stopped.notify_one();
                    return Ok::<_, Error>(read);
                };
                let message = match next? {
                    Incoming::Message(message) => message,
                    Incoming::Block(block) => {
                        trace!(bytes = block.len(), "received block");
                        let payload = block.len() as u64;
                        self.handler
                            .on_wire_messages(Direction::In, MessageKind::Piece, 1);
                        tokio::task::coop::consume_budget().await;
                        self.handler
                            .on_received_block(block)
                            .await
                            .map_err(Error::Anyhow)?;
                        self.handler.on_protocol_bytes(
                            Channel::Download,
                            reading.consumed() - read_before - payload,
                        );
                        continue;
                    }
                };
                trace!(kind = ?MessageKind::of(&message), "received message");
                if !replaying {
                    self.handler
                        .on_wire_messages(Direction::In, MessageKind::of(&message), 1);
                }
                let payload = match &message {
                    Message::Piece(piece) => piece.len() as u64,
                    _ => 0,
                };
                // libtorrent `bt_peer_connection::on_hash_request`, `on_hashes`
                // and `on_hash_reject` disconnect a peer that does not speak v2.
                if message.is_v2_only() && !speaks_v2 {
                    return Err(Error::HashMessageFromV1Peer);
                }
                // libtorrent `bt_peer_connection::on_suggest_piece`,
                // `on_have_all`, `on_have_none`, `on_reject_request` and
                // `on_allowed_fast` disconnect a peer that did not set the
                // fast bit.
                if message.is_fast_only() && !supports_fast {
                    return Err(Error::Anyhow(
                        FastUnasked {
                            message: format!("{message:?}"),
                        }
                        .into(),
                    ));
                }

                // The writer and the requester run once this task has run its
                // share, not after every message.
                tokio::task::coop::consume_budget().await;

                match message {
                    Message::Extended(ExtendedMessage::Handshake(mut h)) => {
                        h.m = {
                            let mut held = extended_handshake_ref.write();
                            let ids = held.unwrap_or_default().updated_by(h.m);
                            *held = Some(ids);
                            ids
                        };
                        self.handler
                            .on_extended_handshake(&h)
                            .map_err(Error::Anyhow)?;
                    }
                    message => {
                        self.handler
                            .on_received_message(message)
                            .await
                            .map_err(Error::Anyhow)?;
                    }
                }
                let used = reading.consumed() - read_before;
                if replaying {
                    replay_left = replay_left.saturating_sub(used);
                } else {
                    self.handler
                        .on_protocol_bytes(Channel::Download, used - payload);
                }
            }
        };

        let ended = {
            let mut reader = std::pin::pin!(reader);
            let mut writer = std::pin::pin!(writer);
            use std::task::Poll;
            // The reader and the writer, each with a waker of its own, so
            // what one does for the other is done in the same poll.
            let mut links = crate::link_poll::LinkPoll::<2>::new();
            // The half that ended first, Ok; the other runs on.
            let mut read_half = None;
            let mut write_half = None;
            std::future::poll_fn(|cx| {
                links.poll(cx, |turn| {
                    if read_half.is_none()
                        && let Poll::Ready(r) = turn.poll(0, reader.as_mut())
                    {
                        match r {
                            // The reader stopped for a hand-over: the writer
                            // writes what is queued and gives its half back.
                            Ok(read) => match write_half.take() {
                                Some((write, outgoing_chan)) => {
                                    drop(outgoing_chan);
                                    return Poll::Ready(Ok((read, write)));
                                }
                                None => read_half = Some(read),
                            },
                            Err(e) => {
                                if write_half.is_none() {
                                    trace!("reader finished with error: {e:#}");
                                }
                                return Poll::Ready(Err(e));
                            }
                        }
                    }
                    if write_half.is_none()
                        && let Poll::Ready(r) = turn.poll(1, writer.as_mut())
                    {
                        match r {
                            Ok((write, outgoing_chan)) => match read_half.take() {
                                Some(read) => {
                                    drop(outgoing_chan);
                                    return Poll::Ready(Ok((read, write)));
                                }
                                None => {
                                    stop.notify_one();
                                    write_half = Some((write, outgoing_chan));
                                }
                            },
                            Err(e) => {
                                trace!("writer finished with error: {e:#}");
                                return Poll::Ready(Err(e));
                            }
                        }
                    }
                    Poll::Pending
                })
            })
            .await
        };
        // Payload bytes copied on their way to a block buffer: the headers
        // a read cut short, and what followed a block a read guessed wrong.
        let (moved, received) = unread.buf.moved();
        debug!(moved, received, "connection's block bytes moved");
        let (read, write) = ended?;
        // The frames kept go back to the front of what is read, so the next
        // handler reads them as the peer sent them, a frame cut short by
        // the hand-over after them.
        let mut read_buf = std::mem::replace(&mut unread.buf, ReadBuf::new());
        let Some(kept) = read_buf.take_kept_frames() else {
            return Ok(HandOver::RecordFull);
        };
        read_buf.put_back(&kept);
        let peer = self.peer;
        let sent = meter.sent();
        let Opened {
            kind,
            handshake,
            encryption,
            opened_by_peer,
        } = opened;
        Ok(HandOver::Kept(Box::new(HandedOver {
            checked: CheckedIncomingConnection {
                opened_by_peer,
                kind,
                peer,
                reader: read,
                writer: write,
                read_buf,
                handshake,
                encryption,
                meter,
            },
            resumed: Resumed {
                speaks_v2,
                replayed: kept.len(),
                sent,
                keepalives: 0,
            },
        })))
    }
}

/// A peer that did not set the fast bit sent a fast extension message.
#[derive(Debug, thiserror::Error)]
#[error("fast extension message from a peer without it: {message}")]
struct FastUnasked {
    message: String,
}

#[cfg(test)]
mod tests {
    use crate::storage::ReadTurns;
    use std::{
        io,
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering},
        },
        time::Duration,
    };

    use tokio::{sync::mpsc, time::Instant};

    use super::{
        DEFAULT_CONNECT_TIMEOUT, DEFAULT_HANDSHAKE_TIMEOUT, PeerConnection, PeerConnectionHandler,
        PeerConnectionOptions, WriterRequest,
    };
    use crate::{
        Error,
        buffers::ByteBuf,
        core::{
            hash_id::{Id20, InfoHashes},
            lengths::ChunkInfo,
        },
        limits::Channel,
        meter::Meter,
        mse::EncryptionPolicy,
        network::{
            BoxAsyncReadVectored, BoxAsyncWrite, BoxFuture, DatagramSocket, SocketFactory,
            StreamListener,
        },
        peer_info_reader::tests::{Dialed, halves},
        peer_protocol::{Handshake, Message, Piece, extended::handshake::ExtendedHandshake},
        read_buf::ReadBuf,
        session::CheckedIncomingConnection,
        spawn_utils::BlockingSpawner,
        stream_connect::{ConnectionKind, StreamConnector, StreamConnectorArgs},
    };

    mod i2p_link;

    struct Quiet;

    impl PeerConnectionHandler for Quiet {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, _: Message<'_>) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
            Ok(())
        }
    }

    const HASH: [u8; 20] = [7; 20];

    /// A connection whose reads and writes may wait two minutes, so only
    /// the handshake timeout can end a handshake sooner.
    async fn connection(
        encryption: EncryptionPolicy,
    ) -> (
        PeerConnection<Quiet>,
        mpsc::UnboundedReceiver<(SocketAddr, tokio::io::DuplexStream)>,
    ) {
        let (tx, dialed) = mpsc::unbounded_channel();
        let connector = StreamConnector::new(StreamConnectorArgs {
            enable_tcp: true,
            encryption,
            ..StreamConnectorArgs::over(Arc::new(Dialed(tx)))
        })
        .await
        .unwrap();
        let options = PeerConnectionOptions {
            read_write_timeout: Some(Duration::from_secs(120)),
            ..Default::default()
        };
        let connection = PeerConnection::new(
            "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            InfoHashes {
                v1: Some(Id20::new(HASH)),
                v2: None,
            },
            Id20::new([1; 20]),
            Quiet,
            Some(options),
            BlockingSpawner::new(1),
            Arc::new(connector),
        );
        (connection, dialed)
    }

    // libtorrent `peer_connection::second_tick` drops a peer still in its
    // handshake `handshake_timeout` after it last heard from it, whatever
    // the peer timeout; the encryption handshake is part of it.
    #[tokio::test(start_paused = true)]
    async fn an_outgoing_handshake_unanswered_ends_at_the_handshake_timeout() {
        for (encryption, step) in [
            (EncryptionPolicy::Disabled, crate::IoStep::Reading),
            (
                EncryptionPolicy::Require,
                crate::IoStep::EncryptionHandshake,
            ),
        ] {
            let (connection, _dialed) = connection(encryption).await;
            let (_tx, rx) = mpsc::unbounded_channel();
            let start = Instant::now();
            let result = connection.manage_peer_outgoing(rx).await;
            assert!(
                matches!(result, Err(Error::Timeout(s)) if s == step),
                "{encryption:?}: {result:?}"
            );
            assert_eq!(start.elapsed(), DEFAULT_HANDSHAKE_TIMEOUT, "{encryption:?}");
        }
    }

    // libtorrent `peer_connection::keep_alive` sends a keepalive once
    // nothing has gone out for half the peer timeout.
    /// Connects that never complete.
    struct Unanswered;

    impl SocketFactory for Unanswered {
        fn i2p(&self) -> Option<Arc<dyn crate::network::I2pLeg>> {
            None
        }

        fn connect_tcp<'a>(
            &'a self,
            _addr: SocketAddr,
        ) -> BoxFuture<'a, io::Result<(BoxAsyncReadVectored, BoxAsyncWrite)>> {
            Box::pin(std::future::pending())
        }

        fn listen_tcp<'a>(
            &'a self,
            _addr: SocketAddr,
        ) -> BoxFuture<'a, io::Result<Box<dyn StreamListener>>> {
            Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
        }

        fn bind_udp<'a>(
            &'a self,
            _addr: SocketAddr,
        ) -> BoxFuture<'a, io::Result<Arc<dyn DatagramSocket>>> {
            Box::pin(async { Err(io::ErrorKind::Unsupported.into()) })
        }
    }

    // libtorrent `peer_connection::second_tick` gives up a connect
    // `peer_connect_timeout` (15 s) after it was started.
    #[tokio::test(start_paused = true)]
    async fn a_connect_unanswered_is_given_up_at_the_connect_timeout() {
        let connector = StreamConnector::new(StreamConnectorArgs {
            enable_tcp: true,
            encryption: EncryptionPolicy::Disabled,
            ..StreamConnectorArgs::over(Arc::new(Unanswered))
        })
        .await
        .unwrap();
        let (mut connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        connection.connector = Arc::new(connector);
        let (_tx, rx) = mpsc::unbounded_channel();
        let start = Instant::now();
        let result = connection.manage_peer_outgoing(rx).await;
        assert!(
            matches!(
                result,
                Err(Error::ConnectTimeout(crate::ConnectStep::Connecting))
            ),
            "{result:?}"
        );
        assert_eq!(start.elapsed(), DEFAULT_CONNECT_TIMEOUT);
    }

    /// A handler that holds every piece it wants when `0` holds.
    struct Holding(bool);

    impl PeerConnectionHandler for Holding {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, _: Message<'_>) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
            Ok(())
        }
        fn seeding(&self) -> bool {
            self.0
        }
    }

    // The dial order is picked from the torrent's state when the dial
    // starts: under TCP first while downloading and uTP first while
    // seeding, a peer that listens on both gets a uTP SYN first from a
    // seeding torrent, and TCP's connect once that is not answered; from a
    // downloading one it gets TCP's connect and no datagram.
    #[tokio::test]
    async fn a_dial_takes_the_order_of_the_torrents_state() {
        for seeding in [true, false] {
            let opts = weaver_utp::SocketOpts {
                syn_resends: std::num::NonZeroUsize::new(1),
                connect_timeout: Some(Duration::from_millis(50)),
                ..Default::default()
            };
            let ours = crate::listen::bind_utp(
                &crate::test_support::sockets(),
                (std::net::Ipv4Addr::LOCALHOST, 0).into(),
                opts,
                crate::udp_options::STREAM_WINDOW,
                None,
            )
            .await
            .unwrap();
            let connector = StreamConnector::new(StreamConnectorArgs {
                enable_tcp: true,
                utp_socket: Some(ours),
                encryption: EncryptionPolicy::Disabled,
                ..StreamConnectorArgs::over(crate::test_support::socket_factory())
            })
            .await
            .unwrap();
            connector.set_dial_orders(crate::DialOrders {
                downloading: crate::DialOrder::TcpFirst,
                seeding: crate::DialOrder::UtpFirst,
            });
            let (theirs, listener) = loop {
                let theirs = crate::test_support::loopback_udp().await;
                let port = theirs.bind_addr().port();
                // The port is free for UDP; another test may hold it for TCP.
                if let Ok(listener) =
                    tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await
                {
                    break (theirs, listener);
                }
            };
            let connection = PeerConnection::new(
                theirs.bind_addr(),
                InfoHashes {
                    v1: Some(Id20::new(HASH)),
                    v2: None,
                },
                Id20::new([1; 20]),
                Holding(seeding),
                Some(PeerConnectionOptions {
                    read_write_timeout: Some(Duration::from_secs(120)),
                    ..Default::default()
                }),
                BlockingSpawner::new(1),
                Arc::new(connector),
            );
            let (_tx, rx) = mpsc::unbounded_channel();
            let task = tokio::spawn(async move { connection.manage_peer_outgoing(rx).await });
            let mut datagram = [0u8; 1500];
            if seeding {
                let (len, _) = theirs.recv_from(&mut datagram).await.unwrap();
                // uTP's packet type is the high nibble of its first byte;
                // ST_SYN is 4 (BEP 29).
                assert!(len >= 20);
                assert_eq!(datagram[0] >> 4, 4, "a uTP SYN first");
                assert!(futures::poll!(std::pin::pin!(listener.accept())).is_pending());
                listener.accept().await.unwrap();
            } else {
                listener.accept().await.unwrap();
                assert!(
                    futures::poll!(std::pin::pin!(theirs.recv_from(&mut datagram))).is_pending(),
                    "no uTP SYN behind a TCP connect that opened"
                );
            }
            task.abort();
        }
    }

    // Requests the peer took back leave nothing to write, so the keepalive
    // goes out when it would have without them.
    #[tokio::test(start_paused = true)]
    async fn requests_taken_back_do_not_put_a_keepalive_off() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut connection, mut dialed) = connection(EncryptionPolicy::Disabled).await;
        connection.options.keep_alive_interval = Some(Duration::from_secs(30));
        let (tx, rx) = super::PeerTx::channel();
        let task = tokio::spawn(async move { connection.manage_peer_outgoing(rx).await });
        let (_, mut peer) = dialed.recv().await.unwrap();
        peer.read_exact(&mut [0; 68]).await.unwrap();
        let mut ours = [0; 68];
        let len =
            Handshake::new(Id20::new(HASH), Id20::new([2; 20])).serialize_unchecked_len(&mut ours);
        peer.write_all(&ours[..len]).await.unwrap();
        let start = Instant::now();
        // What goes out first is read, up to the first keepalive.
        loop {
            let frame = peer.read_u32().await.unwrap();
            if frame == 0 {
                break;
            }
            let mut body = vec![0; frame as usize];
            peer.read_exact(&mut body).await.unwrap();
        }
        assert_eq!(start.elapsed(), Duration::from_secs(30));

        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(tx.requests_taken_back(4));
        assert_eq!(tx.answers().held(), 4 * super::REQUEST_LEN);
        while tx.answers().held() > 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(peer.read_u32().await.unwrap(), 0);
        assert_eq!(start.elapsed(), Duration::from_secs(60));
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_keepalive_goes_out_at_half_the_read_timeout_unless_set() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        for (read_write_timeout, keep_alive_interval, expected) in [
            (Some(120), None, 60),
            (None, None, 60),
            (Some(120), Some(30), 30),
        ] {
            let (mut connection, mut dialed) = connection(EncryptionPolicy::Disabled).await;
            connection.options = PeerConnectionOptions {
                read_write_timeout: read_write_timeout.map(Duration::from_secs),
                keep_alive_interval: keep_alive_interval.map(Duration::from_secs),
                ..Default::default()
            };
            let (_tx, rx) = mpsc::unbounded_channel();
            let task = tokio::spawn(async move { connection.manage_peer_outgoing(rx).await });
            let (_, mut peer) = dialed.recv().await.unwrap();
            let mut theirs = [0; 68];
            peer.read_exact(&mut theirs).await.unwrap();
            let mut ours = [0; 68];
            let len = Handshake::new(Id20::new(HASH), Id20::new([2; 20]))
                .serialize_unchecked_len(&mut ours);
            peer.write_all(&ours[..len]).await.unwrap();
            // Whatever goes out first, the keepalive is the first empty frame.
            let start = Instant::now();
            loop {
                let frame = peer.read_u32().await.unwrap();
                if frame == 0 {
                    break;
                }
                let mut body = vec![0; frame as usize];
                peer.read_exact(&mut body).await.unwrap();
            }
            assert_eq!(
                start.elapsed(),
                Duration::from_secs(expected),
                "{read_write_timeout:?} {keep_alive_interval:?}"
            );
            // With no timeout set, the silent peer is still connected at
            // 119 s, and the read timeout of 120 s ends the connection.
            if read_write_timeout.is_none() {
                tokio::time::advance(Duration::from_secs(119) - start.elapsed()).await;
                for _ in 0..64 {
                    tokio::task::yield_now().await;
                }
                assert!(!task.is_finished(), "closed before 120 s");
                let ended = task.await.unwrap();
                assert!(
                    matches!(ended, Err(Error::Timeout(crate::IoStep::Reading))),
                    "{ended:?}"
                );
                assert_eq!(start.elapsed(), Duration::from_secs(120));
                continue;
            }
            task.abort();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_incoming_peer_that_takes_no_handshake_ends_at_the_handshake_timeout() {
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        // The peer reads nothing, so our handshake does not fit.
        let (ours, _theirs) = tokio::io::duplex(16);
        let (reader, writer) = halves(ours);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter: Default::default(),
        };
        let (_tx, rx) = mpsc::unbounded_channel();
        let start = Instant::now();
        let result = connection.manage_peer_incoming(rx, incoming).await;
        assert!(
            matches!(result, Err(Error::Timeout(crate::IoStep::WritingHandshake))),
            "{result:?}"
        );
        assert_eq!(start.elapsed(), DEFAULT_HANDSHAKE_TIMEOUT);
    }

    /// Grants at most [`Self::GRANT`] bytes a request, and keeps count of
    /// what it granted and did not have back, and what it was told crossed.
    #[derive(Default)]
    struct Ledger {
        paid: [AtomicU64; 2],
        protocol: [AtomicU64; 2],
        payload: AtomicU64,
        received: tokio::sync::watch::Sender<usize>,
    }

    impl Ledger {
        const GRANT: u64 = 5;
    }

    fn index(channel: Channel) -> usize {
        match channel {
            Channel::Download => 0,
            Channel::Upload => 1,
        }
    }

    impl PeerConnectionHandler for &Ledger {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()> {
            if let Message::Piece(piece) = &msg {
                self.payload
                    .fetch_add(piece.len() as u64, Ordering::Relaxed);
            }
            self.received.send_modify(|n| *n += 1);
            Ok(())
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
            Ok(())
        }
        async fn request_bandwidth(&self, channel: Channel, bytes: u64) -> u64 {
            let granted = bytes.min(Ledger::GRANT);
            self.paid[index(channel)].fetch_add(granted, Ordering::Relaxed);
            granted
        }
        fn return_bandwidth(&self, channel: Channel, bytes: u64) {
            self.paid[index(channel)].fetch_sub(bytes, Ordering::Relaxed);
        }
        fn on_protocol_bytes(&self, channel: Channel, bytes: u64) {
            self.protocol[index(channel)].fetch_add(bytes, Ordering::Relaxed);
        }
    }

    // Every byte that crosses the socket either way, the handshakes and each
    // message as well as a block's payload, is paid for before it crosses,
    // and once: what the limits granted is what crossed (libtorrent
    // `peer_connection::setup_receive`, `setup_send`, within `m_quota`).
    // Bytes that are not payload count as protocol bytes (`stat`).
    #[tokio::test(start_paused = true)]
    async fn every_byte_that_crosses_is_paid_for_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let ledger = Ledger::default();
        let spawner = BlockingSpawner::new(1);
        let stats = spawner.stats().clone();
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            &ledger,
            Some(connection.options),
            spawner,
            connection.connector,
        );
        let (ours, mut theirs) = tokio::io::duplex(1 << 16);
        let (reader, writer) = halves(ours);
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter: meter.clone(),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(WriterRequest::Message(Message::Have(3))).unwrap();
        let mut received = ledger.received.subscribe();
        let peer = async {
            // Ours: the handshake, the extended handshake and the have.
            let mut handshake = [0; 68];
            theirs.read_exact(&mut handshake).await.unwrap();
            loop {
                let mut body = vec![0; theirs.read_u32().await.unwrap() as usize];
                theirs.read_exact(&mut body).await.unwrap();
                if body == [4, 0, 0, 0, 3] {
                    break;
                }
            }
            // Theirs: a have, a block of 100 bytes, a have.
            let mut wire = [0; 200];
            let block = [9; 100];
            let mut len = 0;
            for msg in [
                Message::Have(1),
                Message::Piece(Piece::from_data(0, 0, &block)),
                Message::Have(2),
            ] {
                len += msg.serialize(&mut wire[len..], &Default::default).unwrap();
            }
            theirs.write_all(&wire[..len]).await.unwrap();
            received.wait_for(|n| *n == 3).await.unwrap();
            drop(tx);
        };
        let (result, ()) = tokio::join!(connection.manage_peer_incoming(rx, incoming), peer);
        assert!(matches!(result, Err(Error::TorrentIsNotLive)), "{result:?}");

        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        assert_eq!(meter.received(), 9 + 13 + 100 + 9);
        // The length of the next frame, which the reader waited for, was
        // given back when the connection ended.
        assert_eq!(load(&ledger.paid[0]), meter.received());
        assert_eq!(load(&ledger.payload), 100);
        assert_eq!(load(&ledger.protocol[0]), meter.received() - 100);
        assert!(meter.sent() > 68 + 9);
        assert_eq!(load(&ledger.paid[1]), meter.sent());
        assert_eq!(load(&ledger.protocol[1]), meter.sent());
        // Each buffer written whole once the connection is open is one
        // send: the extended handshake and the have, not the handshake.
        let sockets = stats.snapshot().sockets;
        assert_eq!(
            sockets[crate::session_stats::Transport::Tcp as usize].send_calls,
            2
        );
        assert_eq!(
            sockets[crate::session_stats::Transport::Utp as usize].send_calls,
            0
        );
    }

    /// Advertises every extension of ours but ut_pex, and keeps the
    /// extended messages it is handed.
    #[derive(Default)]
    struct WithoutPex {
        read: tokio::sync::watch::Sender<Vec<String>>,
    }

    impl PeerConnectionHandler for &WithoutPex {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        fn update_my_extended_handshake(
            &self,
            handshake: &mut ExtendedHandshake<ByteBuf>,
        ) -> anyhow::Result<()> {
            handshake.m.ut_pex = None;
            Ok(())
        }
        async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()> {
            if let Message::Extended(e) = msg {
                self.read.send_modify(|read| read.push(format!("{e:?}")));
            }
            Ok(())
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
            Ok(())
        }
    }

    // A connection reads a message under one of our ids only where it
    // advertised that id: PEX on a connection that did not advertise it is
    // handed on unread, and an id that is none of ours ends the connection
    // (libtorrent bt_peer_connection.cpp:1980-1988, ut_pex.cpp:270, v2.0.15).
    #[tokio::test(start_paused = true)]
    async fn a_connection_reads_only_the_extensions_it_advertised() {
        use crate::peer_protocol::MY_EXTENDED_UT_PEX;
        // BEP 10's message id.
        const MSGID_EXTENDED: u8 = 20;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let handler = WithoutPex::default();
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            &handler,
            Some(connection.options),
            BlockingSpawner::new(1),
            connection.connector,
        );
        let (ours, mut theirs) = tokio::io::duplex(1 << 16);
        let (reader, writer) = halves(ours);
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        let (_tx, rx) = mpsc::unbounded_channel();
        let extended = |id: u8, payload: &[u8]| {
            let mut frame = u32::try_from(2 + payload.len())
                .unwrap()
                .to_be_bytes()
                .to_vec();
            frame.extend_from_slice(&[MSGID_EXTENDED, id]);
            frame.extend_from_slice(payload);
            frame
        };
        let peer = async {
            let mut handshake = [0; 68];
            theirs.read_exact(&mut handshake).await.unwrap();
            // A PEX message no reader of PEX would take, then an id that is
            // none of ours.
            let mut frames = extended(MY_EXTENDED_UT_PEX, b"\xff");
            frames.extend(extended(10, b"d1:xi1ee"));
            theirs.write_all(&frames).await.unwrap();
        };
        let (result, ()) = tokio::join!(connection.manage_peer_incoming(rx, incoming), peer);
        assert_eq!(
            *handler.read.borrow(),
            [format!("NotAdvertised({MY_EXTENDED_UT_PEX})")]
        );
        assert!(
            matches!(
                result,
                Err(Error::Deserialize(
                    crate::peer_protocol::MessageDeserializeError::UnknownExtendedId(10)
                ))
            ),
            "{result:?}"
        );
    }

    /// Answers every Have with 512 hashes, about 16 KiB, as a peer's hash
    /// requests are answered.
    struct Answering {
        tx: super::PeerTx,
        received: AtomicU64,
    }

    impl PeerConnectionHandler for &Answering {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()> {
            if let Message::Have(index) = msg {
                self.received.fetch_add(1, Ordering::SeqCst);
                let request = crate::peer_protocol::HashRequest {
                    root: crate::core::hash_id::Id32::new([1; 32]),
                    base: 0,
                    index,
                    count: 512,
                    proof_layers: 0,
                };
                let hashes = vec![crate::core::hash_id::Id32::new([2; 32]); 512];
                let answer =
                    super::Answer::Hashes(crate::peer_protocol::Hashes::new(request, &hashes));
                self.tx.answer(answer);
            }
            Ok(())
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
            Ok(())
        }
        fn answers(&self) -> Option<&super::AnswerBacklog> {
            Some(self.tx.answers())
        }
    }

    // A peer that sends requests and reads none of the answers is read from
    // only until its answers hold ANSWER_BACKLOG_LIMIT bytes: the rest of
    // what it sent stays unread, and the connection ends at the write
    // timeout, its queue bounded.
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_reads_no_answers_is_not_read_from_past_the_backlog_limit() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (tx, rx) = super::PeerTx::channel();
        let answering = Answering {
            tx,
            received: AtomicU64::new(0),
        };
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            &answering,
            Some(connection.options),
            BlockingSpawner::new(1),
            connection.connector,
        );
        let (ours, mut theirs) = tokio::io::duplex(1 << 16);
        let (reader, writer) = halves(ours);
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        const SENT: u32 = 200;
        let peer = async {
            let mut handshake = [0; 68];
            theirs.read_exact(&mut handshake).await.unwrap();
            let mut wire = vec![0; 9 * SENT as usize];
            let mut len = 0;
            for index in 0..SENT {
                len += Message::Have(index)
                    .serialize(&mut wire[len..], &Default::default)
                    .unwrap();
            }
            theirs.write_all(&wire[..len]).await.unwrap();
            // Nothing more is read: the answers fill the stream and stop.
            theirs
        };
        let (result, _theirs) = tokio::join!(connection.manage_peer_incoming(rx, incoming), peer);
        assert!(result.is_err(), "{result:?}");

        let answer_len = 53 + 512 * 32;
        let received = usize::try_from(answering.received.load(Ordering::SeqCst)).unwrap();
        // The reader stopped once the backlog reached the limit: past the
        // answers the stream holds, at most one answer more than the limit.
        assert!(
            received < SENT as usize,
            "every request was read: {received}"
        );
        assert!(
            received >= super::ANSWER_BACKLOG_LIMIT / answer_len,
            "{received}"
        );
        assert!(
            received <= (super::ANSWER_BACKLOG_LIMIT + (1 << 16)) / answer_len + 2,
            "{received}"
        );
        assert!(answering.tx.answers().held() >= super::ANSWER_BACKLOG_LIMIT - (1 << 16));
    }

    /// Takes blocks into buffers of `pool`'s and keeps them, as queued
    /// writes are kept, and refuses the connection room for the disk once
    /// `stop_after` arrived, until `open` is rung.
    struct Stalling {
        pool: crate::disk::BlockPool,
        held: parking_lot::Mutex<Vec<crate::disk::Block>>,
        stop_after: usize,
        released: std::sync::atomic::AtomicBool,
        stopped: tokio::sync::Notify,
        open: tokio::sync::Notify,
        arrived: tokio::sync::Notify,
    }

    impl PeerConnectionHandler for &Stalling {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()> {
            anyhow::bail!("only blocks are sent: {msg:?}")
        }
        async fn on_received_block(&self, mut block: crate::disk::Block) -> anyhow::Result<()> {
            // Queued for the disk, as `queue_block` queues it.
            self.pool.charge(block.buf_mut());
            self.held.lock().push(block);
            self.arrived.notify_one();
            Ok(())
        }
        fn block_pool(&self) -> Option<crate::disk::BlockPool> {
            Some(self.pool.clone())
        }
        async fn disk_room(&self) {
            if self.held.lock().len() >= self.stop_after && !self.released.load(Ordering::SeqCst) {
                let open = self.open.notified();
                self.stopped.notify_one();
                open.await;
            }
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
            Ok(())
        }
    }

    // A connection refused room for the disk stops taking blocks at the one
    // that filled it, and holds no block buffer of its own while it waits:
    // what it read past that block stays in its read buffer. Given room, it
    // takes them all, each whole.
    #[tokio::test(start_paused = true)]
    async fn a_connection_refused_disk_room_stops_reading_and_holds_no_block_buffer() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        const SENT: usize = 40;
        const STOP_AFTER: usize = 5;
        let stalling = Stalling {
            pool: crate::disk::BlockPool::new(crate::disk::MAX_QUEUED_DISK_BYTES),
            held: Default::default(),
            stop_after: STOP_AFTER,
            released: Default::default(),
            stopped: Default::default(),
            open: Default::default(),
            arrived: Default::default(),
        };
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            &stalling,
            Some(connection.options),
            BlockingSpawner::new(1),
            connection.connector,
        );
        let (_tx, rx) = mpsc::unbounded_channel();
        // Room for the handshake and a few blocks: the rest wait at the peer.
        let (ours, mut theirs) = tokio::io::duplex(1 << 16);
        let (reader, writer) = halves(ours);
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        let data = |i: usize| -> Vec<u8> {
            (0..16384usize)
                .map(|k| (k ^ (i * 31)).to_le_bytes()[0])
                .collect()
        };
        let peer = async {
            let mut handshake = [0; 68];
            theirs.read_exact(&mut handshake).await.unwrap();
            let sending = async {
                let mut frame = vec![0u8; 13 + 16384];
                for i in 0..SENT {
                    let len = Message::Piece(Piece::from_data(
                        u32::try_from(i).unwrap(),
                        0,
                        &data(i)[..],
                    ))
                    .serialize(&mut frame, &Default::default)
                    .unwrap();
                    theirs.write_all(&frame[..len]).await.unwrap();
                }
            };
            let watching = async {
                stalling.stopped.notified().await;
                // Stopped at the block that filled the room. It reads no
                // further, so it holds at most the blocks of its last read
                // that were received and not yet handed on.
                assert_eq!(stalling.held.lock().len(), STOP_AFTER);
                assert!(
                    usize::try_from(stalling.pool.receiving()).unwrap()
                        <= crate::read_buf::MOST_SLOTS
                );
                assert_eq!(stalling.pool.in_use(), STOP_AFTER);
                stalling.released.store(true, Ordering::SeqCst);
                stalling.open.notify_one();
                while stalling.held.lock().len() < SENT {
                    stalling.arrived.notified().await;
                }
            };
            tokio::join!(sending, watching);
            theirs
        };
        let result = tokio::select! {
            r = connection.manage_peer_incoming(rx, incoming) => Some(r),
            theirs = peer => { drop(theirs); None }
        };
        assert!(result.is_none(), "{result:?}");
        let held = stalling.held.lock();
        assert_eq!(held.len(), SENT);
        for (i, block) in held.iter().enumerate() {
            assert_eq!(block.index, u32::try_from(i).unwrap());
            assert_eq!(block.data(), &data(i)[..], "block {i}");
        }
        // Every buffer taken was queued; the connection holds none.
        assert_eq!(stalling.pool.receiving(), 0);
        assert_eq!(stalling.pool.in_use(), SENT);
    }

    /// Serves every block but those of piece 0, whose check failed.
    struct Picky;

    impl PeerConnectionHandler for &Picky {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, _: Message<'_>) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn claim_upload(&self, _: &ChunkInfo) -> bool {
            true
        }
        async fn serves(&self, chunk: &ChunkInfo) -> anyhow::Result<bool> {
            Ok(chunk.piece_index.get() != 0)
        }
        fn read_chunk(&self, _: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()> {
            buf.fill(0xab);
            Ok(())
        }
    }

    // libtorrent `peer_connection::on_seed_mode_hashed`: a piece that fails
    // its seed-mode check is not sent, and the connection is not ended for
    // it. The block asked for after it is sent on the same connection. A
    // fast peer is sent a Reject for the block in its place
    // (`peer_connection::fill_send_buffer`), a plain one nothing.
    #[tokio::test(start_paused = true)]
    async fn a_block_not_served_is_dropped_and_the_connection_kept() {
        assert_eq!(serve_picky(true).await, (vec![1], vec![(0, 0, 16384)]));
        assert_eq!(serve_picky(false).await, (vec![1], vec![]));
    }

    /// Serves blocks 0 and 1 to a peer that sets the fast bit when `fast`:
    /// the pieces of the blocks sent, and the Rejects, by piece, offset and
    /// length.
    async fn serve_picky(fast: bool) -> (Vec<u32>, Vec<(u32, u32, u32)>) {
        use tokio::io::AsyncReadExt;
        const BLOCK: u32 = 16384;
        let picky = Picky;
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            &picky,
            Some(connection.options),
            BlockingSpawner::new(1),
            connection.connector,
        );
        let (ours, mut theirs) = tokio::io::duplex(1 << 18);
        let (reader, writer) = halves(ours);
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: {
                let mut handshake = Handshake::new(Id20::new(HASH), Id20::new([2; 20]));
                if !fast {
                    handshake.reserved &= !u64::from(crate::peer_protocol::FAST_BIT);
                }
                handshake
            },
            encryption: crate::mse::Encryption::None,
            meter,
        };
        let lengths = crate::core::lengths::Lengths::new(2 * BLOCK as u64, BLOCK).unwrap();
        let block = |piece| {
            lengths
                .chunk_info_from_received_data(
                    lengths.validate_piece_index(piece).unwrap(),
                    0,
                    BLOCK,
                )
                .unwrap()
        };
        let (tx, rx) = mpsc::unbounded_channel();
        tx.send(WriterRequest::ReadChunkRequest(block(0))).unwrap();
        tx.send(WriterRequest::ReadChunkRequest(block(1))).unwrap();
        tx.send(WriterRequest::Message(Message::Have(3))).unwrap();
        let peer = async {
            let mut handshake = [0; 68];
            theirs.read_exact(&mut handshake).await.unwrap();
            // The pieces of the blocks sent and the Rejects, until the have
            // after them.
            let mut sent = Vec::new();
            let mut rejects = Vec::new();
            let word =
                |body: &[u8], at: usize| u32::from_be_bytes(*body[at..at + 4].as_array().unwrap());
            loop {
                let mut body = vec![0; theirs.read_u32().await.unwrap() as usize];
                theirs.read_exact(&mut body).await.unwrap();
                if body == [4, 0, 0, 0, 3] {
                    break;
                }
                match body.first() {
                    Some(&7) => {
                        sent.push(word(&body, 1));
                        assert!(body[9..].iter().all(|byte| *byte == 0xab));
                    }
                    Some(&16) => rejects.push((word(&body, 1), word(&body, 5), word(&body, 9))),
                    _ => {}
                }
            }
            drop(tx);
            (sent, rejects)
        };
        let (result, told) = tokio::join!(connection.manage_peer_incoming(rx, incoming), peer);
        // The connection ended only when its torrent let go of it.
        assert!(matches!(result, Err(Error::TorrentIsNotLive)), "{result:?}");
        told
    }

    /// Counts the payload bytes it is told were sent, block by block and
    /// write by write.
    #[derive(Default)]
    struct Sent {
        blocks: std::sync::atomic::AtomicU64,
        writes: std::sync::atomic::AtomicU64,
    }

    impl PeerConnectionHandler for &Sent {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, _: Message<'_>) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_uploaded_bytes(&self, bytes: u32) {
            self.blocks
                .fetch_add(u64::from(bytes), std::sync::atomic::Ordering::Relaxed);
        }
        fn on_payload_written(&self, bytes: u64) {
            self.writes
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }
        fn claim_upload(&self, _: &ChunkInfo) -> bool {
            true
        }
        fn read_chunk(&self, _: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()> {
            buf.fill(0xab);
            Ok(())
        }
    }

    // A write of two blocks that ends part way through the second, as the
    // peer leaves or as our side lets the connection go: the block the
    // socket took whole is counted, once, and the other is not.
    #[tokio::test(start_paused = true)]
    async fn a_write_cut_in_its_second_block_counts_the_first() {
        for peer_leaves in [true, false] {
            let sent = Sent::default();
            cut_in_the_second_block(&sent, peer_leaves).await;
            assert_eq!(
                (
                    sent.blocks.into_inner(),
                    sent.writes.into_inner(),
                    peer_leaves
                ),
                (u64::from(BLOCK), u64::from(BLOCK), peer_leaves)
            );
        }
    }

    async fn cut_in_the_second_block(sent: &Sent, peer_leaves: bool) {
        use tokio::io::AsyncReadExt;
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            sent,
            Some(connection.options),
            BlockingSpawner::new(1),
            connection.connector,
        );
        // Room for a small part of a block, so the write waits in the second
        // while the peer has read only the start of it.
        let (ours, mut theirs) = tokio::io::duplex(1 << 10);
        let (reader, writer) = halves(ours);
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        let lengths = crate::core::lengths::Lengths::new(2 * u64::from(BLOCK), BLOCK).unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        for piece in [0, 1] {
            let piece = lengths.validate_piece_index(piece).unwrap();
            let block = lengths
                .chunk_info_from_received_data(piece, 0, BLOCK)
                .unwrap();
            tx.send(WriterRequest::ReadChunkRequest(block)).unwrap();
        }
        let mut served = std::pin::pin!(connection.manage_peer_incoming(rx, incoming));
        let peer = async {
            theirs.read_exact(&mut [0; 68]).await.unwrap();
            loop {
                let mut body = vec![0; theirs.read_u32().await.unwrap() as usize];
                theirs.read_exact(&mut body).await.unwrap();
                if body.first() == Some(&7) {
                    break;
                }
            }
            theirs.read_exact(&mut [0; 100]).await.unwrap();
        };
        tokio::select! {
            result = &mut served => panic!("ended before the cut: {result:?}"),
            () = peer => {}
        }
        if peer_leaves {
            drop(theirs);
            assert!(served.await.is_err());
        }
    }

    /// Records the blocks cut short it is told of; reads under the download
    /// `limits`, asking them for `wanted` besides the frame.
    struct Cut {
        partial: parking_lot::Mutex<Vec<crate::peer_protocol::PartialBlock>>,
        limits: crate::limits::Limits,
        wanted: u64,
        asks: tokio::sync::watch::Sender<usize>,
    }

    impl Cut {
        fn new(download: crate::limits::LimitKind, wanted: u64) -> Self {
            Self {
                partial: Default::default(),
                limits: crate::limits::Limits::new(crate::limits::LimitsConfig {
                    download_bps: download,
                    ..Default::default()
                }),
                wanted,
                asks: tokio::sync::watch::Sender::new(0),
            }
        }

        fn partial(&self) -> Vec<crate::peer_protocol::PartialBlock> {
            self.partial.lock().clone()
        }
    }

    impl PeerConnectionHandler for &Cut {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, _: Message<'_>) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
            Ok(())
        }
        async fn request_bandwidth(&self, channel: Channel, bytes: u64) -> u64 {
            if channel == Channel::Download {
                self.asks.send_modify(|n| *n += 1);
            }
            self.limits.request(channel, bytes).await
        }
        fn return_bandwidth(&self, channel: Channel, bytes: u64) {
            self.limits.give_back(channel, bytes);
        }
        fn on_partial_block(&self, block: crate::peer_protocol::PartialBlock) {
            self.partial.lock().push(block);
        }
        fn download_wanted(&self) -> u64 {
            self.wanted
        }
    }

    const BLOCK: u32 = 16384;

    /// A Piece message of block `begin / BLOCK` of piece 0, `sent` of its
    /// bytes.
    fn piece_frame(begin: u32, sent: usize) -> Vec<u8> {
        let mut frame = (9 + BLOCK).to_be_bytes().to_vec();
        frame.push(7);
        frame.extend(0u32.to_be_bytes());
        frame.extend(begin.to_be_bytes());
        frame.extend(vec![0xab; sent]);
        frame
    }

    /// An incoming connection that reads what the peer writes to `from`
    /// and writes what we send to `to`, and how many bytes it has read.
    fn incoming_over(
        from: tokio::io::DuplexStream,
        to: tokio::io::DuplexStream,
    ) -> (
        CheckedIncomingConnection,
        tokio::sync::watch::Receiver<usize>,
    ) {
        let (reader, _, taken) = crate::peer_info_reader::tests::watched_halves(from);
        let (_, writer) = halves(to);
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        (incoming, taken)
    }

    async fn connection_for(handler: &Cut) -> PeerConnection<&Cut> {
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            handler,
            Some(connection.options),
            BlockingSpawner::new(1),
            connection.connector,
        )
    }

    /// How a connection ends.
    #[derive(Debug, Clone, Copy)]
    enum Ending {
        /// The peer closes: our read meets its end.
        PeerCloses,
        /// The peer sends nothing more: the read times out.
        ReadTimesOut,
        /// The peer stops reading: our next write fails.
        WriteFails,
        /// The torrent asks the connection to close.
        Disconnected,
        /// The torrent lets go of the connection's queue.
        TorrentGone,
        /// The connection's task is dropped: a pause, a stop, the peer's
        /// requester ending, the torrent cancelled.
        Dropped,
    }

    // libtorrent `peer_connection::disconnect` counts the part of a block
    // that arrived, as `downloading_piece_progress` finds it at the front of
    // the receive buffer, as redundant, whatever ended the connection. A
    // connection that ends between messages counts nothing.
    #[tokio::test(start_paused = true)]
    async fn a_block_cut_short_is_told_once_however_the_connection_ends() {
        use tokio::io::AsyncWriteExt;
        const RECEIVED: usize = 8192;
        let cut = crate::peer_protocol::PartialBlock {
            index: 0,
            begin: BLOCK,
            len: BLOCK,
            received: u32::try_from(RECEIVED).unwrap(),
        };
        let have = {
            let mut wire = [0u8; 9];
            Message::Have(0)
                .serialize(&mut wire, &Default::default)
                .unwrap();
            wire.to_vec()
        };
        for (sent, expected) in [(piece_frame(BLOCK, RECEIVED), vec![cut]), (have, vec![])] {
            for ending in [
                Ending::PeerCloses,
                Ending::ReadTimesOut,
                Ending::WriteFails,
                Ending::Disconnected,
                Ending::TorrentGone,
                Ending::Dropped,
            ] {
                let handler = Cut::new(crate::limits::LimitKind::Unlimited, 0);
                let connection = connection_for(&handler).await;
                let (from, mut peer_writes) = tokio::io::duplex(1 << 16);
                let (to, peer_reads) = tokio::io::duplex(1 << 16);
                let (incoming, mut taken) = incoming_over(from, to);
                let (tx, rx) = mpsc::unbounded_channel();
                let mut conn = Box::pin(connection.manage_peer_incoming(rx, incoming));

                peer_writes.write_all(&sent).await.unwrap();
                tokio::select! {
                    r = &mut conn => panic!("{ending:?}: ended early: {r:?}"),
                    r = taken.wait_for(|n| *n == sent.len()) => { r.unwrap(); }
                }
                let result = match ending {
                    Ending::PeerCloses => {
                        drop(peer_writes);
                        Some(conn.await)
                    }
                    Ending::ReadTimesOut => Some(conn.await),
                    Ending::WriteFails => {
                        drop(peer_reads);
                        tx.send(WriterRequest::Message(Message::Have(1))).unwrap();
                        Some(conn.await)
                    }
                    Ending::Disconnected => {
                        tx.send(WriterRequest::Disconnect(Ok(()))).unwrap();
                        Some(conn.await)
                    }
                    Ending::TorrentGone => {
                        drop(tx);
                        Some(conn.await)
                    }
                    Ending::Dropped => {
                        drop(conn);
                        None
                    }
                };
                if let Some(result) = result {
                    let ended_as_expected = match ending {
                        Ending::PeerCloses => matches!(result, Err(Error::PeerDisconnected)),
                        Ending::ReadTimesOut => {
                            matches!(result, Err(Error::Timeout(crate::IoStep::Reading)))
                        }
                        Ending::WriteFails => matches!(result, Err(Error::Write(_))),
                        Ending::Disconnected => matches!(result, Err(Error::Disconnect)),
                        Ending::TorrentGone => matches!(result, Err(Error::TorrentIsNotLive)),
                        Ending::Dropped => unreachable!(),
                    };
                    assert!(ended_as_expected, "{ending:?}: {result:?}");
                }
                assert_eq!(handler.partial(), expected, "{ending:?}");
            }
        }
    }

    // libtorrent `peer_connection::wanted_transfer` asks the download
    // limits for the bytes of the blocks requested and not yet received, so
    // a round's grant takes off the socket every block the peer sent. Asking
    // a frame at a time, a connection under a limit takes a frame a round,
    // and a peer that sends the blocks asked for and then a cut one, and
    // stops reading, leaves the cut block on our socket when our next write
    // fails: none of it counts.
    #[tokio::test(start_paused = true)]
    async fn under_a_limit_a_round_takes_every_block_asked_for_and_a_cut_one_counts() {
        use tokio::io::AsyncWriteExt;
        const RECEIVED: usize = 8192;
        let limit = crate::limits::LimitKind::Bps(std::num::NonZeroU32::new(1 << 20).unwrap());
        let handler = Cut::new(limit, 3 * u64::from(BLOCK) + 30);
        let connection = connection_for(&handler).await;
        let (from, mut peer_writes) = tokio::io::duplex(1 << 18);
        let (to, peer_reads) = tokio::io::duplex(1 << 16);
        let (incoming, mut taken) = incoming_over(from, to);
        let (tx, rx) = mpsc::unbounded_channel();
        let mut conn = std::pin::pin!(connection.manage_peer_incoming(rx, incoming));

        // Two blocks asked for, and the third cut short.
        let mut sent = piece_frame(0, BLOCK as usize);
        sent.extend(piece_frame(BLOCK, BLOCK as usize));
        sent.extend(piece_frame(2 * BLOCK, RECEIVED));
        peer_writes.write_all(&sent).await.unwrap();
        // Until our end has read all of it, or waits on the limits a second
        // time with some of it left on the socket.
        let mut asks = handler.asks.subscribe();
        tokio::select! {
            r = &mut conn => panic!("ended early: {r:?}"),
            r = taken.wait_for(|n| *n == sent.len()) => { r.unwrap(); }
            r = asks.wait_for(|n| *n >= 2) => { r.unwrap(); }
        }
        // The peer stops reading, and our next write fails.
        drop(peer_reads);
        tx.send(WriterRequest::Message(Message::Have(1))).unwrap();
        let result = conn.await;
        assert!(matches!(result, Err(Error::Write(_))), "{result:?}");
        assert_eq!(*taken.borrow(), sent.len());
        assert_eq!(
            handler.partial(),
            vec![crate::peer_protocol::PartialBlock {
                index: 0,
                begin: 2 * BLOCK,
                len: BLOCK,
                received: u32::try_from(RECEIVED).unwrap(),
            }]
        );
    }

    #[test]
    fn timeouts_serialize_as_rounded_whole_seconds() {
        let options = PeerConnectionOptions {
            connect_timeout: Some(Duration::from_millis(1499)),
            read_write_timeout: Some(Duration::from_millis(1500)),
            keep_alive_interval: None,
            handshake_timeout: Some(Duration::from_millis(2500)),
            max_request_window: None,
            encryption: None,
            dial_orders: Some(crate::DialOrders {
                downloading: crate::DialOrder::UtpOnly,
                seeding: crate::DialOrder::UtpFirst,
            }),
        };
        assert_eq!(
            weaver_json::to_value(&options).unwrap(),
            weaver_json::json!({
                "connect_timeout": 1,
                "read_write_timeout": 2,
                "keep_alive_interval": null,
                "handshake_timeout": 3,
                "max_request_window": null,
                "encryption": null,
                "dial_orders": {"downloading": "utp_only", "seeding": "utp_first"},
            })
        );
        let parsed: PeerConnectionOptions =
            weaver_json::from_str(r#"{"connect_timeout": 3, "max_request_window": null}"#).unwrap();
        assert_eq!(
            parsed,
            PeerConnectionOptions {
                connect_timeout: Some(Duration::from_secs(3)),
                ..Default::default()
            }
        );
    }
    /// One thing the writer task told the handler, in the order told.
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Told {
        Granted(u64),
        Returned(u64),
        Protocol(u64),
        Uploaded(u32),
        Done(u32),
        Written(u64),
    }

    /// Serves every block, filled from its piece index, and logs what the
    /// writer task tells it about the upload channel.
    #[derive(Default)]
    struct Recorder {
        told: parking_lot::Mutex<Vec<Told>>,
        /// The piece whose block fails to read, if any.
        fails: Option<u32>,
        /// The turns the connection starts with, the private ones if none.
        turns: Option<ReadTurns>,
        /// Turns watched: how many of each were free at each block read.
        watched: Vec<Arc<tokio::sync::Semaphore>>,
        free: parking_lot::Mutex<Vec<Vec<usize>>>,
    }

    impl PeerConnectionHandler for &Recorder {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, _: Message<'_>) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_uploaded_bytes(&self, bytes: u32) {
            self.told.lock().push(Told::Uploaded(bytes));
        }
        fn on_payload_written(&self, bytes: u64) {
            self.told.lock().push(Told::Written(bytes));
        }
        fn claim_upload(&self, _: &ChunkInfo) -> bool {
            true
        }
        fn upload_done(&self, chunk: &ChunkInfo) {
            self.told.lock().push(Told::Done(chunk.piece_index.get()));
        }
        fn read_turns(&self) -> ReadTurns {
            self.turns.clone().unwrap_or_else(ReadTurns::private)
        }
        fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()> {
            self.free.lock().push(
                self.watched
                    .iter()
                    .map(|turns| turns.available_permits())
                    .collect(),
            );
            anyhow::ensure!(
                self.fails != Some(chunk.piece_index.get()),
                "piece {} cannot be read",
                chunk.piece_index.get()
            );
            for (k, b) in buf.iter_mut().enumerate() {
                *b = u8::try_from((k + chunk.piece_index.get() as usize) % 239).unwrap();
            }
            Ok(())
        }
        async fn request_bandwidth(&self, channel: Channel, bytes: u64) -> u64 {
            if channel == Channel::Upload {
                self.told.lock().push(Told::Granted(bytes));
            }
            bytes
        }
        fn return_bandwidth(&self, channel: Channel, bytes: u64) {
            if channel == Channel::Upload {
                self.told.lock().push(Told::Returned(bytes));
            }
        }
        fn on_protocol_bytes(&self, channel: Channel, bytes: u64) {
            if channel == Channel::Upload {
                self.told.lock().push(Told::Protocol(bytes));
            }
        }
    }

    /// Takes at most 5000 bytes a write, and is pending on every other poll.
    struct Halting {
        inner: BoxAsyncWrite,
        polls: usize,
    }

    impl tokio::io::AsyncWrite for Halting {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            let this = self.get_mut();
            this.polls += 1;
            if this.polls.is_multiple_of(2) {
                cx.waker().wake_by_ref();
                return std::task::Poll::Pending;
            }
            let n = buf.len().min(5000);
            std::pin::Pin::new(&mut this.inner).poll_write(cx, &buf[..n])
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    /// Serves two blocks and a have to a peer over a socket that writes in
    /// short pieces with Pendings between them, under RC4 or not. Returns what
    /// the handler was told, the bytes on the wire, those bytes as plain
    /// text, and what the meter counted as sent.
    async fn serve_two_blocks(rc4: bool) -> (Vec<Told>, Vec<u8>, Vec<u8>, u64) {
        serve_blocks(rc4, 2).await
    }

    /// Serves `blocks` blocks, one a piece, queued at once, and a have behind
    /// them, as [`serve_two_blocks`] does.
    async fn serve_blocks(rc4: bool, blocks: u32) -> (Vec<Told>, Vec<u8>, Vec<u8>, u64) {
        use tokio::io::AsyncReadExt;
        let recorder = Recorder::default();
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            &recorder,
            Some(connection.options),
            BlockingSpawner::new(1),
            connection.connector,
        );
        let (ours, mut theirs) = tokio::io::duplex(1 << 18);
        let (reader, writer) = halves(ours);
        let writer: BoxAsyncWrite = Box::new(Halting {
            inner: writer,
            polls: 0,
        });
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let writer = if rc4 {
            crate::mse::Outbound::rc4(writer, crate::mse::Rc4::new_discard_1024(b"key"))
        } else {
            writer.into()
        };
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer,
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter: meter.clone(),
        };
        let lengths =
            crate::core::lengths::Lengths::new(u64::from(blocks) * u64::from(BLOCK), BLOCK)
                .unwrap();
        let block = |piece| {
            lengths
                .chunk_info_from_received_data(
                    lengths.validate_piece_index(piece).unwrap(),
                    0,
                    BLOCK,
                )
                .unwrap()
        };
        let (tx, rx) = mpsc::unbounded_channel();
        for piece in 0..blocks {
            tx.send(WriterRequest::ReadChunkRequest(block(piece)))
                .unwrap();
        }
        tx.send(WriterRequest::Message(Message::Have(3))).unwrap();
        let peer = async {
            let mut cipher = rc4.then(|| crate::mse::Rc4::new_discard_1024(b"key"));
            let mut wire = Vec::new();
            let mut plain = Vec::new();
            let mut chunk = [0u8; 4096];
            // Until the have closes the stream: its five bytes end it.
            while !plain.ends_with(&[0, 0, 0, 5, 4, 0, 0, 0, 3]) {
                let n = theirs.read(&mut chunk).await.unwrap();
                assert_ne!(n, 0, "the stream ended before the have");
                wire.extend_from_slice(&chunk[..n]);
                let mut got = chunk[..n].to_vec();
                if let Some(cipher) = &mut cipher {
                    cipher.apply(&mut got);
                }
                plain.extend_from_slice(&got);
            }
            drop(tx);
            (wire, plain)
        };
        let (result, (wire, plain)) =
            tokio::join!(connection.manage_peer_incoming(rx, incoming), peer);
        assert!(matches!(result, Err(Error::TorrentIsNotLive)), "{result:?}");
        let told = recorder.told.lock().clone();
        (told, wire, plain, meter.sent())
    }

    // A writer's batch buffer is made once and lent again for every write,
    // however many writers hold one at the same time. A writer that goes on
    // sending, but no run of blocks, for the time the buffer is kept holds
    // none; one that lends it again within that time keeps it.
    #[tokio::test(start_paused = true)]
    async fn a_writer_lends_the_same_batch_buffer_for_every_write() {
        let kept_for = Duration::from_secs(60);
        let stats = Arc::new(crate::session_stats::disk::DiskStats::default());
        let batch_buffers = || stats.snapshot().batch_buffers;
        let mut writers: Vec<super::BatchBuf> = (0..64)
            .map(|_| super::BatchBuf::new(kept_for, stats.clone()))
            .collect();
        let lent: Vec<Box<[u8]>> = writers.iter_mut().map(super::BatchBuf::lend).collect();
        let made: Vec<*const u8> = lent.iter().map(|buf| buf.as_ptr()).collect();
        assert!(lent.iter().all(|buf| buf.len() == super::BATCH_LEN));
        for (writer, buf) in writers.iter_mut().zip(lent) {
            writer.keep(buf);
        }
        for _ in 0..3 {
            for (writer, made) in writers.iter_mut().zip(&made) {
                let buf = writer.lend();
                assert_eq!(buf.as_ptr(), *made);
                writer.keep(buf);
            }
        }

        // Haves go out every third of the time; the first writer also
        // sends a run of blocks with each.
        let held = |writers: &[super::BatchBuf]| writers.iter().filter(|w| w.buf.is_some()).count();
        for _ in 0..2 {
            tokio::time::advance(kept_for / 3).await;
            let buf = writers[0].lend();
            writers[0].keep(buf);
            writers[1..].iter_mut().for_each(super::BatchBuf::unlent);
            assert_eq!(held(&writers), 64);
            assert_eq!(batch_buffers(), 64);
        }
        tokio::time::advance(kept_for / 3).await;
        writers.iter_mut().for_each(super::BatchBuf::unlent);
        assert_eq!(held(&writers), 1);
        assert_eq!(writers[0].buf.as_ref().unwrap().as_ptr(), made[0]);
        // The session counts the writers that hold one, a writer that ends
        // while its buffer is lent among those that let theirs go.
        assert_eq!(batch_buffers(), 1);
        let lent = writers[0].lend();
        drop(writers);
        assert_eq!(batch_buffers(), 0);
        drop(lent);
    }

    // A run of blocks queued together goes out in writes of at most
    // BATCH_BLOCKS blocks, each paid for whole, and the have behind them
    // rides with the last.
    #[tokio::test(start_paused = true)]
    async fn a_long_run_of_blocks_goes_out_a_batch_a_write() {
        let batch = u32::try_from(super::BATCH_BLOCKS).unwrap();
        let blocks = batch + 8;
        let (told, wire, _, sent) = serve_blocks(false, blocks).await;
        assert_eq!(sent, wire.len() as u64);
        let frame = 13 + u64::from(BLOCK);
        let grants: Vec<u64> = told
            .iter()
            .filter_map(|t| match t {
                Told::Granted(n) => Some(*n),
                _ => None,
            })
            .collect();
        assert_eq!(
            grants[grants.len() - 2..],
            [u64::from(batch) * frame, 8 * frame + 9]
        );
        let done: Vec<u32> = told
            .iter()
            .filter_map(|t| match t {
                Told::Done(piece) => Some(*piece),
                _ => None,
            })
            .collect();
        assert_eq!(done, (0..blocks).collect::<Vec<_>>());
    }

    // Under RC4 the writer task encrypts each write in place before it goes
    // out; short writes and Pendings below the cipher change nothing
    // the handler is told, nor its order, and the receiver decrypts the same
    // bytes a plain peer gets as they are.
    #[tokio::test(start_paused = true)]
    async fn an_rc4_upload_is_accounted_as_a_plain_one_and_decrypts_byte_exact() {
        let (told_plain, wire_plain, plain_plain, sent_plain) = serve_two_blocks(false).await;
        let (told_rc4, wire_rc4, plain_rc4, sent_rc4) = serve_two_blocks(true).await;

        // A plain peer gets the bytes as the writer task built them.
        assert_eq!(wire_plain, plain_plain);
        assert_eq!(plain_rc4, plain_plain);
        assert_ne!(wire_rc4, plain_rc4);
        assert_eq!(told_rc4, told_plain);
        for (told, wire, sent) in [
            (&told_plain, &wire_plain, sent_plain),
            (&told_rc4, &wire_rc4, sent_rc4),
        ] {
            assert_eq!(sent, wire.len() as u64);
            let sum = |pick: fn(&Told) -> Option<u64>| told.iter().filter_map(pick).sum::<u64>();
            let granted = sum(|t| match t {
                Told::Granted(n) => Some(*n),
                _ => None,
            });
            let returned = sum(|t| match t {
                Told::Returned(n) => Some(*n),
                _ => None,
            });
            let protocol = sum(|t| match t {
                Told::Protocol(n) => Some(*n),
                _ => None,
            });
            assert_eq!(granted - returned, sent);
            assert_eq!(protocol, sent - 2 * u64::from(BLOCK));
            // Both blocks and the have queued behind them are paid for and
            // written together; then each block's protocol bytes and its
            // payload, in order, the have's, and the write's blocks done
            // together.
            let tail: Vec<_> = told
                .iter()
                .filter(|t| matches!(t, Told::Uploaded(_) | Told::Done(_)))
                .cloned()
                .collect();
            assert_eq!(
                tail,
                [
                    Told::Uploaded(BLOCK),
                    Told::Uploaded(BLOCK),
                    Told::Done(0),
                    Told::Done(1)
                ]
            );
            let done0 = told.iter().position(|t| *t == Told::Done(0)).unwrap();
            assert_eq!(
                told[done0 - 6..done0 + 2],
                [
                    Told::Granted(2 * (13 + u64::from(BLOCK)) + 9),
                    Told::Protocol(13),
                    Told::Uploaded(BLOCK),
                    Told::Protocol(13),
                    Told::Uploaded(BLOCK),
                    Told::Protocol(9),
                    Told::Done(0),
                    Told::Done(1),
                ]
            );
            // The one write that carried both blocks is told once, after
            // them, with both blocks' payload.
            let written: Vec<_> = told
                .iter()
                .filter(|t| matches!(t, Told::Written(_)))
                .cloned()
                .collect();
            assert_eq!(written, [Told::Written(2 * u64::from(BLOCK))]);
            assert_eq!(told[done0 + 2], Told::Written(2 * u64::from(BLOCK)));
        }
        // The two blocks' payloads, as the receiver sees them.
        for piece in 0..2u32 {
            let begin = plain_rc4
                .array_windows::<9>()
                .position(|w| w[..5] == [0, 0, 0x40, 9, 7] && w[5..] == piece.to_be_bytes())
                .unwrap()
                + 13;
            let payload = &plain_rc4[begin..begin + BLOCK as usize];
            assert!(
                payload
                    .iter()
                    .enumerate()
                    .all(|(k, b)| usize::from(*b) == (k + piece as usize) % 239)
            );
        }
    }

    /// Logs the length of every write handed to it.
    struct Logging {
        inner: BoxAsyncWrite,
        writes: Arc<parking_lot::Mutex<Vec<usize>>>,
    }

    impl tokio::io::AsyncWrite for Logging {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            let this = self.get_mut();
            let polled = std::pin::Pin::new(&mut this.inner).poll_write(cx, buf);
            if polled.is_ready() {
                this.writes.lock().push(buf.len());
            }
            polled
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_flush(cx)
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::pin::Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
        }
    }

    fn have_frame(piece: u32) -> Vec<u8> {
        let mut frame = vec![0, 0, 0, 5, 4];
        frame.extend_from_slice(&piece.to_be_bytes());
        frame
    }

    /// The frame of `piece`'s block as `Recorder` reads it.
    fn block_frame(piece: u32) -> Vec<u8> {
        let mut frame = (9 + BLOCK).to_be_bytes().to_vec();
        frame.push(7);
        frame.extend_from_slice(&piece.to_be_bytes());
        frame.extend_from_slice(&0u32.to_be_bytes());
        frame
            .extend((0..BLOCK as usize).map(|k| u8::try_from((k + piece as usize) % 239).unwrap()));
        frame
    }

    /// Serves `queued`, every request on the queue before the writer task
    /// starts, until the bytes on the wire end with `until` or the
    /// connection ends. Returns how it ended, the bytes on the wire, and the
    /// length of each write, the handshakes' first.
    async fn serve_queued(
        recorder: &Recorder,
        queued: Vec<WriterRequest>,
        until: &[u8],
    ) -> (crate::Result<()>, Vec<u8>, Vec<usize>) {
        serve_queued_on(recorder, queued, until, BlockingSpawner::new(1)).await
    }

    /// [`serve_queued`], the connection's disk work and counters on `spawner`.
    async fn serve_queued_on(
        recorder: &Recorder,
        queued: Vec<WriterRequest>,
        until: &[u8],
        spawner: BlockingSpawner,
    ) -> (crate::Result<()>, Vec<u8>, Vec<usize>) {
        use tokio::io::AsyncReadExt;
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            recorder,
            Some(connection.options),
            spawner,
            connection.connector,
        );
        let (ours, mut theirs) = tokio::io::duplex(1 << 18);
        let (reader, writer) = halves(ours);
        let writes = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let writer: BoxAsyncWrite = Box::new(Logging {
            inner: writer,
            writes: writes.clone(),
        });
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        let (tx, rx) = mpsc::unbounded_channel();
        for request in queued {
            tx.send(request).unwrap();
        }
        let peer = async {
            let mut wire = Vec::new();
            let mut chunk = [0u8; 4096];
            while !wire.ends_with(until) {
                let n = theirs.read(&mut chunk).await.unwrap();
                if n == 0 {
                    break;
                }
                wire.extend_from_slice(&chunk[..n]);
            }
            drop(tx);
            wire
        };
        let (result, wire) = tokio::join!(connection.manage_peer_incoming(rx, incoming), peer);
        let writes = writes.lock().clone();
        (result, wire, writes)
    }

    fn blocks_of(pieces: u32) -> impl Fn(u32) -> ChunkInfo {
        let lengths =
            crate::core::lengths::Lengths::new(u64::from(pieces) * u64::from(BLOCK), BLOCK)
                .unwrap();
        move |piece| {
            lengths
                .chunk_info_from_received_data(
                    lengths.validate_piece_index(piece).unwrap(),
                    0,
                    BLOCK,
                )
                .unwrap()
        }
    }

    // What is queued together goes out in one write, in order, as much as the
    // buffer holds: here three haves and two blocks. The have queued after
    // them does not fit behind the blocks, and is the next write.
    #[tokio::test(start_paused = true)]
    async fn messages_queued_together_go_out_in_one_write() {
        let recorder = Recorder::default();
        let block = blocks_of(5);
        let queued = vec![
            WriterRequest::Message(Message::Have(1)),
            WriterRequest::Message(Message::Have(2)),
            WriterRequest::Message(Message::Have(3)),
            WriterRequest::ReadChunkRequest(block(0)),
            WriterRequest::ReadChunkRequest(block(1)),
            WriterRequest::Message(Message::Have(4)),
        ];
        let (result, wire, writes) = serve_queued(&recorder, queued, &have_frame(4)).await;
        assert!(matches!(result, Err(Error::TorrentIsNotLive)), "{result:?}");

        let batch = [
            have_frame(1),
            have_frame(2),
            have_frame(3),
            block_frame(0),
            block_frame(1),
        ]
        .concat();
        assert!(
            writes.ends_with(&[batch.len(), have_frame(4).len()]),
            "{writes:?}"
        );
        assert!(wire.ends_with(&[batch, have_frame(4)].concat()));
        let told = recorder.told.lock().clone();
        let tail: Vec<_> = told
            .iter()
            .filter(|t| matches!(t, Told::Uploaded(_) | Told::Done(_)))
            .cloned()
            .collect();
        assert_eq!(
            tail,
            [
                Told::Uploaded(BLOCK),
                Told::Uploaded(BLOCK),
                Told::Done(0),
                Told::Done(1)
            ]
        );
    }

    // The files moved while blocks were queued: the blocks queued before
    // the move read in a turn of the volume they left, those after in one
    // of the volume they are on now, and every turn comes back.
    #[tokio::test(start_paused = true)]
    async fn blocks_queued_after_the_files_moved_read_on_the_new_volumes_turns() {
        let one = || Arc::new(tokio::sync::Semaphore::new(1));
        let (left, now) = (one(), one());
        let recorder = Recorder {
            turns: Some(ReadTurns::new(Arc::clone(&left), false)),
            watched: vec![Arc::clone(&left), Arc::clone(&now)],
            ..Recorder::default()
        };
        let block = blocks_of(5);
        let queued = vec![
            WriterRequest::ReadChunkRequest(block(0)),
            WriterRequest::ReadTurns(ReadTurns::new(Arc::clone(&now), false)),
            WriterRequest::ReadChunkRequest(block(1)),
            WriterRequest::Message(Message::Have(4)),
        ];
        let (result, wire, _) = serve_queued(&recorder, queued, &have_frame(4)).await;
        assert!(matches!(result, Err(Error::TorrentIsNotLive)), "{result:?}");
        assert!(wire.ends_with(&[block_frame(0), block_frame(1), have_frame(4)].concat()));
        assert_eq!(*recorder.free.lock(), [vec![0, 1], vec![1, 0]]);
        assert_eq!((left.available_permits(), now.available_permits()), (1, 1));
    }

    // A request framed behind a block that fails to read is not written, and
    // is not counted as sent: the one framed before the block is.
    #[tokio::test(start_paused = true)]
    async fn a_request_framed_behind_a_block_that_fails_to_read_is_not_counted_sent() {
        let recorder = Recorder {
            fails: Some(0),
            ..Recorder::default()
        };
        let block = blocks_of(5);
        let request = |index| {
            Message::Request(crate::peer_protocol::Request {
                index,
                begin: 0,
                length: BLOCK,
            })
        };
        let queued = vec![
            WriterRequest::Message(request(1)),
            WriterRequest::ReadChunkRequest(block(0)),
            WriterRequest::Message(request(2)),
        ];
        let mut sent = vec![0, 0, 0, 13, 6];
        for field in [1, 0, BLOCK] {
            sent.extend_from_slice(&field.to_be_bytes());
        }
        let spawner = BlockingSpawner::new(1);
        let (result, wire, writes) =
            serve_queued_on(&recorder, queued, &sent, spawner.clone()).await;
        assert!(matches!(result, Err(Error::ReadChunk(_))), "{result:?}");
        assert_eq!(writes.last(), Some(&sent.len()), "{writes:?}");
        assert!(wire.ends_with(&sent));

        let tcp = &spawner.disk_snapshot().sockets[crate::session_stats::Transport::Tcp as usize];
        assert_eq!((tcp.request_sends, tcp.requests_sent), (1, 1));
    }

    // A block that fails to read ends the connection once the frames queued
    // before it are out; neither it nor what was queued after it is sent or
    // done.
    #[tokio::test(start_paused = true)]
    async fn a_block_that_fails_to_read_ends_the_connection_after_the_frames_before_it() {
        let recorder = Recorder {
            fails: Some(1),
            ..Recorder::default()
        };
        let block = blocks_of(5);
        let queued = vec![
            WriterRequest::Message(Message::Have(1)),
            WriterRequest::ReadChunkRequest(block(0)),
            WriterRequest::ReadChunkRequest(block(1)),
            WriterRequest::Message(Message::Have(2)),
        ];
        let (result, wire, writes) = serve_queued(&recorder, queued, &have_frame(2)).await;
        assert!(matches!(result, Err(Error::ReadChunk(_))), "{result:?}");

        let sent = [have_frame(1), block_frame(0)].concat();
        assert_eq!(writes.last(), Some(&sent.len()), "{writes:?}");
        assert!(wire.ends_with(&sent));
        let told = recorder.told.lock().clone();
        assert!(told.contains(&Told::Done(0)));
        assert!(!told.contains(&Told::Done(1)));
    }

    /// Records the extension ids each extended handshake leaves the
    /// connection with; after the `n`th, queues a PEX message and then a
    /// Have of `n`.
    #[derive(Default)]
    struct Shook {
        seen: parking_lot::Mutex<Vec<crate::peer_protocol::extended::PeerExtendedMessageIds>>,
        tx: parking_lot::Mutex<Option<mpsc::UnboundedSender<WriterRequest>>>,
    }

    impl PeerConnectionHandler for &Shook {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, h: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            let mut seen = self.seen.lock();
            seen.push(h.m);
            let tx = self.tx.lock();
            let tx = tx.as_ref().unwrap();
            let pex = crate::peer_protocol::extended::ut_pex::UtPex::from_peers(
                std::iter::once(crate::peer_protocol::extended::ut_pex::PexPeerInfo {
                    flags: 0,
                    addr: "10.0.0.1:6881".parse().unwrap(),
                }),
                std::iter::empty(),
            );
            tx.send(WriterRequest::UtPex(pex)).unwrap();
            let n = u32::try_from(seen.len()).unwrap();
            tx.send(WriterRequest::Message(Message::Have(n))).unwrap();
            Ok(())
        }
        async fn on_received_message(&self, _: Message<'_>) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
            Ok(())
        }
    }

    // BEP 10: a later extended handshake adds or changes the ids it names,
    // an id of 0 takes one away, and an extension it does not mention keeps
    // its id. A message for an extension the peer no longer names is
    // dropped and the connection kept.
    #[tokio::test(start_paused = true)]
    async fn a_later_extended_handshake_updates_the_ids_and_unaddressed_messages_are_dropped() {
        use crate::peer_protocol::extended::{ExtendedMessage, PeerExtendedMessageIds};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let shook = Shook::default();
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            &shook,
            Some(connection.options),
            BlockingSpawner::new(1),
            connection.connector,
        );
        let (ours, mut theirs) = tokio::io::duplex(1 << 18);
        let (reader, writer) = halves(ours);
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        let (tx, rx) = mpsc::unbounded_channel();
        *shook.tx.lock() = Some(tx);

        let handshake = |m: PeerExtendedMessageIds| {
            let hs = ExtendedHandshake {
                m,
                ..Default::default()
            };
            let mut buf = [0u8; 256];
            let len = Message::Extended(ExtendedMessage::Handshake(hs))
                .serialize(&mut buf, &PeerExtendedMessageIds::default)
                .unwrap();
            buf[..len].to_vec()
        };
        let first = handshake(PeerExtendedMessageIds {
            ut_pex: Some(5),
            upload_only: Some(3),
            lt_donthave: Some(0),
            ..Default::default()
        });
        let second = handshake(PeerExtendedMessageIds {
            ut_pex: Some(0),
            ut_holepunch: Some(4),
            ..Default::default()
        });
        let peer = async {
            let mut opening = [0; 68];
            theirs.read_exact(&mut opening).await.unwrap();
            // The extended message ids of the frames after our handshake,
            // each with how many Haves came before it, and the Haves: the
            // second handshake goes once the Have after the first is in.
            let mut extended = Vec::new();
            let mut haves = Vec::new();
            let mut ours_seen = false;
            for (n, hs) in [first, second].into_iter().enumerate() {
                theirs.write_all(&hs).await.unwrap();
                while haves.len() <= n {
                    let mut body = vec![0; theirs.read_u32().await.unwrap() as usize];
                    theirs.read_exact(&mut body).await.unwrap();
                    match body.as_slice() {
                        [20, 0, ..] if !ours_seen => ours_seen = true,
                        [20, id, ..] => extended.push((haves.len(), *id)),
                        [4, have @ ..] => {
                            haves.push(u32::from_be_bytes(have.try_into().unwrap()));
                        }
                        _ => {}
                    }
                }
            }
            shook.tx.lock().take();
            (extended, haves)
        };
        let (result, (extended, haves)) =
            tokio::join!(connection.manage_peer_incoming(rx, incoming), peer);
        assert!(matches!(result, Err(Error::TorrentIsNotLive)), "{result:?}");

        // The PEX message went out under id 5 after the first handshake,
        // and not after the second.
        assert_eq!(extended, [(0, 5)]);
        assert_eq!(haves, [1, 2]);
        let seen = shook.seen.lock().clone();
        assert_eq!(
            seen,
            [
                PeerExtendedMessageIds {
                    ut_pex: Some(5),
                    upload_only: Some(3),
                    ..Default::default()
                },
                PeerExtendedMessageIds {
                    ut_holepunch: Some(4),
                    upload_only: Some(3),
                    ..Default::default()
                },
            ]
        );
    }

    /// Asked for a metadata piece, asks for the hand-over and then queues
    /// the Reject that answers the request, behind it.
    #[derive(Default)]
    struct Handing {
        tx: parking_lot::Mutex<Option<mpsc::UnboundedSender<WriterRequest>>>,
    }

    impl PeerConnectionHandler for &Handing {
        fn should_send_bitfield(&self) -> bool {
            false
        }
        fn serialize_bitfield_message_to_buf(&self, _: &mut [u8]) -> anyhow::Result<usize> {
            Ok(0)
        }
        fn on_handshake(&self, _: Handshake, _: ConnectionKind, _: bool) -> anyhow::Result<()> {
            Ok(())
        }
        fn on_extended_handshake(&self, _: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
            Ok(())
        }
        async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()> {
            use crate::peer_protocol::extended::{ExtendedMessage, ut_metadata::UtMetadata};
            if let Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(piece))) = msg
            {
                let tx = self.tx.lock();
                let tx = tx.as_ref().unwrap();
                tx.send(WriterRequest::HandOver).unwrap();
                tx.send(WriterRequest::Message(Message::Extended(
                    ExtendedMessage::UtMetadata(UtMetadata::Reject(piece)),
                )))
                .unwrap();
            }
            Ok(())
        }
        fn on_uploaded_bytes(&self, _: u32) {}
        fn read_chunk(&self, _: &ChunkInfo, _: &mut [u8]) -> anyhow::Result<()> {
            Ok(())
        }
    }

    // A hand-over stops the reader first, and writes every frame queued
    // before the writing half goes on: a Reject owed for a metadata request
    // queued behind the hand-over goes out, under the connection it was
    // owed on.
    #[tokio::test(start_paused = true)]
    async fn a_frame_queued_behind_a_hand_over_is_written_before_the_half_is_handed_over() {
        use crate::peer_protocol::extended::{
            ExtendedMessage, PeerExtendedMessageIds, ut_metadata::UtMetadata,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let handing = Handing::default();
        let (connection, _dialed) = connection(EncryptionPolicy::Disabled).await;
        let connection = PeerConnection::new(
            connection.peer,
            connection.info_hashes,
            connection.peer_id,
            &handing,
            Some(connection.options),
            BlockingSpawner::new(1),
            connection.connector,
        );
        let (ours, mut theirs) = tokio::io::duplex(1 << 18);
        let (reader, writer) = halves(ours);
        let (meter, reader, writer) = Meter::wrap(reader, writer);
        let incoming = CheckedIncomingConnection {
            opened_by_peer: true,
            kind: ConnectionKind::Tcp,
            peer: crate::peer_handle::PeerHandle::from(
                "127.0.0.1:6881".parse::<std::net::SocketAddr>().unwrap(),
            ),
            reader,
            writer: writer.into(),
            read_buf: ReadBuf::new(),
            handshake: Handshake::new(Id20::new(HASH), Id20::new([2; 20])),
            encryption: crate::mse::Encryption::None,
            meter,
        };
        let (tx, rx) = mpsc::unbounded_channel();
        *handing.tx.lock() = Some(tx);

        let peer = async {
            let mut opening = [0; 68];
            theirs.read_exact(&mut opening).await.unwrap();
            let mut buf = [0u8; 256];
            let hs = ExtendedHandshake {
                m: PeerExtendedMessageIds {
                    ut_metadata: Some(3),
                    ..Default::default()
                },
                ..Default::default()
            };
            let len = Message::Extended(ExtendedMessage::Handshake(hs))
                .serialize(&mut buf, &PeerExtendedMessageIds::default)
                .unwrap();
            theirs.write_all(&buf[..len]).await.unwrap();
            let len = Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(0)))
                .serialize(&mut buf, &PeerExtendedMessageIds::my)
                .unwrap();
            theirs.write_all(&buf[..len]).await.unwrap();
        };
        let (result, ()) = tokio::join!(connection.manage_peer_resumed(rx, incoming, None), peer);
        let handed = match result {
            Ok(super::HandOver::Kept(handed)) => handed,
            Ok(super::HandOver::RecordFull) => panic!("the record ran full"),
            Err(e) => panic!("{e:?}"),
        };
        handing.tx.lock().take();
        drop(handed);

        // Each frame we wrote, up to the close.
        let mut frames = Vec::new();
        while let Ok(len) = theirs.read_u32().await {
            let mut body = vec![0; len as usize];
            theirs.read_exact(&mut body).await.unwrap();
            frames.push(body);
        }
        let rejects: Vec<_> = frames
            .iter()
            .filter(|body| body.starts_with(&[20, 3]))
            .collect();
        assert_eq!(rejects.len(), 1, "{frames:?}");
        assert!(
            rejects[0].windows(11).any(|w| w == b"msg_typei2e"),
            "{frames:?}"
        );
    }
}
