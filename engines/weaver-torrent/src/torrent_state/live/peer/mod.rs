// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

pub mod info;
mod allowed_fast;
mod refused;
pub mod stats;
mod withdrawn;

use std::cmp::Reverse;
use std::collections::{HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use crate::core::hash_id::Id20;
use crate::core::lengths::{ChunkInfo, Lengths, ValidPieceIndex};
use crate::core::speed_estimator::SpeedEstimator;
use crate::peer_protocol::Request;
use crate::sha1w::{ISha1, Sha1};

use tokio::sync::{Notify, mpsc::UnboundedReceiver};
use tokio::time::Instant;

use crate::dht::NamedDhtPorts;
use crate::mse::Encryption;
use crate::peer_book::BookEntry;
use crate::peer_connection::{Answer, WriterRequest};
use crate::peer_handle::Candidate;
use crate::peer_protocol::extended::ut_pex::{
    PEX_ENCRYPTION, PEX_HOLEPUNCH, PEX_SEED, PEX_UTP, PexPeerInfo,
};
use crate::session_stats::incoming::Held;
use crate::stream_connect::{ConnectionKind, Transports};
use crate::type_aliases::{BF, PeerHandle, PeerSourceFlag, PeerSources};

use super::PeerStates;
use super::choker::Transfer;
use super::peers::connect_order::{
    ConnectRank, ConnectRanking, Introduction, Locality, SeedFlag, TransportRank, source_rank,
};
use super::peers::holepunch::is_local;
use super::peers::index::Indexed;
use allowed_fast::AllowedFast;
use refused::RefusedPieces;
use stats::atomic::PeerCountersAtomic;
use withdrawn::Withdrawn;

pub(crate) type InflightRequest = ChunkInfo;
pub(crate) type PeerRx = UnboundedReceiver<WriterRequest>;
pub(crate) use crate::peer_connection::PeerTx;

// libtorrent `min_reconnect_time`: the wait unit between connection attempts to one peer.
pub(crate) const MIN_RECONNECT_TIME: Duration = Duration::from_secs(60);
// libtorrent `max_failcount`: failures in a row that end a peer's candidacy.
pub(crate) const MAX_FAILCOUNT: u32 = 3;

/// How a connection's close settles on its peer
/// ([`Peer::connection_closing`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Close {
    /// The run's end let the connection go, not the peer: the next run may
    /// dial the peer at once (Weaver's departure from libtorrent, whose
    /// `peer_list::connection_closed` starts the wait for every close).
    LetGo,
    /// It closed, in an error when `failed`.
    Closed { failed: bool },
}

impl Close {
    /// How a connection that ended with `error` closes, the run `ended` or
    /// not. Once the run's end has begun, a close our side made (its task
    /// dropped as the run was cancelled, or closed by us: see
    /// [`swarm::CloseReason::Closed`]) is the end's, whether it settles
    /// before the end lets every connection go
    /// ([`super::PeerStates::close_all`]) or after. A failure, or a close
    /// the peer made, keeps what it counts whenever it settles; what counts
    /// as a failure for `peer` is [`crate::Error::fails`].
    ///
    /// [`swarm::CloseReason::Closed`]: crate::session_stats::swarm::CloseReason::Closed
    pub(crate) fn of(ended: bool, error: Option<&crate::Error>, peer: PeerHandle) -> Self {
        use crate::session_stats::swarm::CloseReason;
        if ended && CloseReason::of(error) == CloseReason::Closed {
            Self::LetGo
        } else {
            Self::Closed {
                failed: error.is_some_and(|e| e.fails(peer)),
            }
        }
    }

    /// Whether the close was a failure.
    pub(crate) fn failed(self) -> bool {
        matches!(self, Self::Closed { failed: true })
    }
}
// libtorrent `peer_connection::fast_reconnect`: the most connections to one
// peer that may follow a failed encrypted handshake at once, without the
// wait to reconnect.
const MAX_FAST_RECONNECTS: u8 = 2;
// libtorrent `peer_connection::second_tick`: each failure in a row gives the
// next connection to the peer this much longer to open.
const CONNECT_TIMEOUT_PER_FAILURE: Duration = Duration::from_secs(3);
// libtorrent `settings_pack::max_pex_peers`: the most peers of each address
// family a connection's PEX messages are remembered to have named, and so
// the most it adds to our peer list.
pub(crate) const MAX_PEX_PEERS: usize = 50;
// libtorrent `ut_pex_peer_plugin::m_last_pex`: a peer may send this many PEX
// messages in PEX_FLOOD_WINDOW, and the next ends the connection.
const PEX_FLOOD_MESSAGES: usize = 6;
const PEX_FLOOD_WINDOW: Duration = Duration::from_secs(60);

// libtorrent `settings_pack::allowed_fast_set_size`: how many pieces a peer
// may fetch while we choke it.
pub(crate) const ALLOWED_FAST_SET_SIZE: u32 = 5;

// libtorrent `settings_pack::max_suggest_pieces`: how many of a peer's
// suggestions are kept.
const MAX_SUGGEST_PIECES: usize = 16;

/// libtorrent `settings_pack::max_allowed_in_request_queue`: the most
/// blocks a peer may have asked us for and not been sent. Our extended
/// handshake advertises it as `reqq`.
pub(crate) const MAX_ALLOWED_IN_REQUEST_QUEUE: u32 = 2000;

// libtorrent `settings_pack::send_buffer_low_watermark`,
// `send_buffer_watermark` and `send_buffer_watermark_factor`: a peer's writer
// is handed blocks until what it holds unsent reaches the payload it took over
// the last second times the factor, within these bounds
// (`peer_connection::fill_send_buffer`). The values are qBittorrent's
// defaults after 5.1, on its master branch; 5.0 and 5.1 keep libtorrent's
// own, 10 KiB, 500 KiB and 50.
pub(crate) const SEND_BUFFER_LOW_WATERMARK: u64 = 128 * 1024;
const SEND_BUFFER_WATERMARK: u64 = 4 * 1024 * 1024;
const SEND_BUFFER_WATERMARK_FACTOR: u64 = 100;

/// The peer's send buffer, which its writer and the torrent share: the
/// blocks handed to the writer and not yet taken, and the payload handed and
/// not yet sent. The writer takes and settles blocks here, on its own
/// thread, without the torrent's peer map; the torrent reads it when it
/// hands blocks, each upload scheduler turn, and when the peer asks
/// (libtorrent keeps these on the peer, `m_reading_bytes` and the send
/// buffer, all on its network thread).
#[derive(Debug)]
pub(crate) struct UploadLedger(parking_lot::Mutex<Ledger>);

#[derive(Debug)]
struct Ledger {
    // The blocks handed to the writer and not yet taken by it, in the order
    // handed. The writer sends a block only by taking it from here, so a
    // Cancel or a Choke that drops it first keeps it from going out.
    handed: VecDeque<ChunkInfo>,
    // The payload handed to the writer and not yet sent, taken or not: the
    // peer's send buffer, held to its watermark (libtorrent
    // `peer_connection::m_reading_bytes` and `send_buffer_size`).
    unsent: u64,
    // The watermark and the blocks queued and not handed, as the torrent
    // last saw them; the writer decides from these whether the peer wants a
    // turn. A stale count asks for a turn that hands nothing, or waits for
    // the next request, which looks again.
    watermark: u64,
    queued: usize,
    // Whether the peer has a turn with the upload scheduler on its way.
    turn_due: bool,
    // When the writer last took a block to send.
    last_taken: Option<Instant>,
    // When the send buffer last went from empty to holding a block, while
    // it holds one: for the session's count of time spent sending.
    busy_since: Option<Instant>,
}

impl Default for UploadLedger {
    fn default() -> Self {
        UploadLedger(parking_lot::Mutex::new(Ledger {
            handed: VecDeque::new(),
            unsent: 0,
            watermark: SEND_BUFFER_LOW_WATERMARK,
            queued: 0,
            turn_due: false,
            last_taken: None,
            busy_since: None,
        }))
    }
}

impl Ledger {
    fn done(&mut self, chunk: &ChunkInfo) {
        self.unsent = self.unsent.saturating_sub(u64::from(chunk.size));
    }

    // True once, until the turn is taken, while blocks wait and the send
    // buffer is under its watermark.
    fn wants_turn(&mut self) -> bool {
        let wants = !self.turn_due && self.queued > 0 && self.unsent < self.watermark;
        self.turn_due |= wants;
        wants
    }
}

impl UploadLedger {
    /// The writer takes the handed `chunk` to send it; false when a Cancel or
    /// a Choke dropped it first. With it, whether the peer wants a turn.
    pub(crate) fn claim(&self, chunk: &ChunkInfo) -> (bool, bool) {
        let mut ledger = self.0.lock();
        let at = ledger.handed.iter().position(|handed| handed == chunk);
        let claimed = at.and_then(|at| ledger.handed.remove(at)).is_some();
        if claimed {
            ledger.last_taken = Some(Instant::now());
        }
        (claimed, ledger.wants_turn())
    }

    /// The handed `chunks` are off the writer's hands, sent or not served:
    /// their room is free (libtorrent `peer_connection::on_send_data`).
    /// Whether the peer wants a turn, and how long the send buffer held
    /// blocks when these were its last.
    pub(crate) fn done(&self, chunks: &[ChunkInfo]) -> (bool, Option<Duration>) {
        let mut ledger = self.0.lock();
        for chunk in chunks {
            ledger.done(chunk);
        }
        let busy = if ledger.unsent == 0 {
            ledger.busy_since.take().map(|since| since.elapsed())
        } else {
            None
        };
        (ledger.wants_turn(), busy)
    }
}

// libtorrent `settings_pack::request_queue_time`: the requests outstanding to
// a peer cover this long of its delivery.
const REQUEST_QUEUE_TIME: Duration = Duration::from_secs(3);
// libtorrent `min_request_queue`: the fewest requests outstanding to a peer
// that is not snubbed.
const MIN_REQUEST_QUEUE: usize = 2;
// libtorrent `peer_connection::m_desired_queue_size`'s first value: the
// requests outstanding to a peer as slow start begins.
const INITIAL_REQUEST_QUEUE: usize = 4;
// The fewest requests outstanding to a peer over I2P that is not snubbed
// (i2psnark `PeerState.MIN_PIPELINE`).
const I2P_MIN_REQUEST_QUEUE: usize = 5;
// How long a peer over I2P may go without a block, with requests
// outstanding, before it is snubbed: both its request timeout and its piece
// timeout. A stall on an I2P stream is the path (a resend backing off, a
// tunnel replaced), not the peer. i2psnark times no request out at all: it
// keeps a fixed pipeline (`PeerState.MIN_PIPELINE`, `PeerState.MAX_PIPELINE`,
// `Peer.java` sizing it from `reqq`), never snubs, resends outstanding
// requests on its 30 s check (`PeerCheckerTask`, `PeerCoordinator.CHECK_PERIOD`)
// and drops a peer only after 8 minutes without activity
// (`PeerCoordinator.MAX_INACTIVE`, `Peer.isInactive`).
const I2P_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);
// The requests outstanding to a peer over I2P cover this long of its
// delivery. i2pd's stream sender does not grow its window while its send
// buffer is empty (`libi2pd/Streaming.cpp:888`, `m_IsBufferEmpty`), so a peer
// short of our requests is held to the pace it has: the queue keeps blocks
// waiting at the peer beyond those on the path.
const I2P_REQUEST_QUEUE_TIME: Duration = Duration::from_secs(13);
// libtorrent `peer_connection::second_tick`: slow start ends once the payload
// a peer delivered in a span of this long rose by no more than
// `SLOW_START_SLACK` over the span before.
const SLOW_START_SPAN: Duration = Duration::from_secs(1);
// The same over I2P, where blocks arrive in bursts a round trip of a second
// or more apart: a single second may hold none of them.
const I2P_SLOW_START_SPAN: Duration = Duration::from_secs(5);
// How much more payload than the span before, in bytes, a span must bring for
// slow start to go on.
const SLOW_START_SLACK: u64 = 5000;

// libtorrent `settings_pack::piece_timeout`: with requests outstanding, how
// long a peer may go without sending a block or being sent a request before
// it is snubbed (`peer_connection::second_tick`), whatever its request
// timeout.
const PIECE_TIMEOUT: Duration = Duration::from_secs(20);

// How long a peer that unchokes us, that we want pieces of and that is not
// snubbed may go without a request from us: past it, one goes out beyond the
// queue we aim for. A libtorrent seed ends the connection of a peer it unchoked that has
// asked it for nothing for 60 s, once it has answered every request
// (peer_connection.cpp:5044-5066, `timed_out_no_request`), and it counts from
// when it wrote its answers, which a slow path may still be delivering. Half
// of its 60 s leaves the request time to cross such a path.
const REQUEST_CADENCE: Duration = Duration::from_secs(30);

// libtorrent `peer_connection::second_tick`: how long a seed waits on an
// interested peer it unchoked to ask for a block, or to be sent the last one
// it asked for, before it ends the connection.
pub(crate) const NO_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

// libtorrent `inactivity_timeout`: how long two peers that want nothing of
// each other stay connected while connections run short.
pub(crate) const INACTIVITY_TIMEOUT: Duration = Duration::from_secs(600);

/// Why a connection has gone idle long enough to end
/// (libtorrent `peer_connection::second_tick`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TimedOut {
    /// We seed, the peer is interested and unchoked, and it has asked for
    /// nothing and been sent nothing for [`NO_REQUEST_TIMEOUT`]
    /// (`timed_out_no_request`).
    NoRequest,
    /// Neither of us has wanted anything of the other for
    /// [`INACTIVITY_TIMEOUT`], and connections run short
    /// (`timed_out_no_interest`).
    NoInterest,
}

/// BEP 6's allowed fast set of `k` of `num_pieces` pieces for the peer at
/// `ip` on the torrent `info_hash`, in the order it is generated; every piece
/// when `k` is not less than their count (libtorrent
/// `peer_connection::send_allowed_set`).
///
/// An IPv4 address counts only its /24, as BEP 6 says, so the peers of one
/// network get one set; libtorrent hashes the whole address. An IPv6 address
/// counts whole, as libtorrent hashes it.
pub(crate) fn allowed_fast_set(ip: IpAddr, info_hash: Id20, num_pieces: u32, k: u32) -> Vec<u32> {
    if k >= num_pieces {
        return (0..num_pieces).collect();
    }
    let mut x = Vec::with_capacity(16 + 20);
    match ip.to_canonical() {
        IpAddr::V4(v4) => x.extend_from_slice(&(u32::from(v4) & 0xffff_ff00).to_be_bytes()),
        IpAddr::V6(v6) => x.extend_from_slice(&v6.octets()),
    }
    x.extend_from_slice(&info_hash.0);
    let sha1 = |data: &[u8]| {
        let mut h = Sha1::new();
        h.update(data);
        h.finish()
    };
    let mut hash = sha1(&x);
    let mut set = Vec::with_capacity(k as usize);
    // libtorrent's safety net: the loop ends even when the hashes keep
    // naming pieces already in the set.
    let mut words = 0;
    loop {
        let (hash_words, _) = hash.as_chunks::<4>();
        for &word in hash_words {
            let piece = u32::from_be_bytes(word) % num_pieces;
            if !set.contains(&piece) {
                set.push(piece);
                if set.len() == k as usize {
                    return set;
                }
            }
            words += 1;
            if words > 500 {
                return set;
            }
        }
        hash = sha1(&hash);
    }
}

/// What the pieces a peer took part in say of it, kept across its
/// connections (libtorrent `torrent_peer::trust_points`, `hashfails`,
/// `on_parole`).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Trust {
    points: i8,
    hashfails: u8,
    on_parole: bool,
}

impl Trust {
    // libtorrent `torrent_peer::trust_points` is a 4-bit field: [-7, 8].
    pub(crate) const MIN_POINTS: i8 = -7;
    pub(crate) const MAX_POINTS: i8 = 8;

    pub(crate) fn points(&self) -> i8 {
        self.points
    }

    pub(crate) fn hashfails(&self) -> u8 {
        self.hashfails
    }

    pub(crate) fn on_parole(&self) -> bool {
        self.on_parole
    }

    /// A piece the peer sent a block of passed: a point gained, up to the
    /// most, and parole ends (libtorrent `torrent::piece_passed`).
    fn piece_passed(&mut self) {
        self.on_parole = false;
        self.points = (self.points + 1).min(Self::MAX_POINTS);
    }

    /// A piece the peer sent a block of failed: two points lost, down to the
    /// least, as failing costs more than passing earns; one more hash failure;
    /// and parole (libtorrent `torrent::penalize_peers`, with
    /// `use_parole_mode` at its default, on). Returns whether the peer is to
    /// be banned: it has lost every point it can, or it is `bannable`, known
    /// to have sent the bad data and may be banned for it.
    fn piece_failed(&mut self, bannable: bool) -> bool {
        self.on_parole = true;
        self.points = self.points.saturating_sub(2).max(Self::MIN_POINTS);
        self.hashfails = self.hashfails.saturating_add(1);
        self.points <= Self::MIN_POINTS || bannable
    }
}

/// Where a peer that connected to us from `addr` listens, when its transport
/// says: uTP runs over the peer's listening UDP socket, while TCP connects from
/// an ephemeral port.
pub(crate) fn listen_address(addr: SocketAddr, kind: ConnectionKind) -> Option<SocketAddr> {
    kind.capabilities()
        .source_port_is_listen_port
        .then_some(addr)
}

/// How the availability counts a live peer's pieces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Counted {
    /// One by one.
    Pieces,
    /// Once, as a seed.
    Whole,
    /// One by one, after the peer lost a piece of a whole torrent. It stays
    /// so if the piece comes back, or a peer that names one piece as lost
    /// and had in turn would have every piece counted each time.
    Broken,
}

/// A pieces stamp no peer took before, in this run of the process; see
/// `LivePeerState::pieces_stamp`. None is 0.
pub(crate) fn next_pieces_stamp() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// A peer bitfield holding no piece, shaped as BITFIELD carries one: a bit
/// per piece, padded to whole bytes.
pub(crate) fn empty_bitfield(total_pieces: u32) -> BF {
    BF::from_boxed_slice(vec![0; total_pieces.div_ceil(8) as usize].into_boxed_slice())
}

/// The pieces a BITFIELD message says the peer has (BEP 3): one bit per
/// piece, padded to whole bytes. A payload of any other length ends the
/// connection, and the padding bits are cleared here, so no reader of a peer
/// bitfield sees a piece past the torrent's last.
pub(crate) fn ingest_bitfield(payload: &[u8], total_pieces: u32) -> anyhow::Result<BF> {
    let mut bitfield = empty_bitfield(total_pieces);
    if payload.len() != bitfield.as_raw_slice().len() {
        anyhow::bail!(
            "bitfield of {} bytes, expected {} for {total_pieces} pieces",
            payload.len(),
            bitfield.as_raw_slice().len(),
        );
    }
    bitfield.as_raw_mut_slice().copy_from_slice(payload);
    bitfield[total_pieces as usize..].fill(false);
    Ok(bitfield)
}

/// Where a connected peer stands when the torrent turns peers over; the
/// lowest is disconnected first: one we are not interested in, then one that
/// is no seed, then one on parole, then the least payload it sent per second
/// connected (libtorrent `compare_disconnect_peer` in `torrent.cpp`).
pub(crate) type DisconnectRank = (bool, bool, Reverse<bool>, u64);

/// Where a connection to a peer of `trust` stands before it has carried any
/// payload, being opened or just opened: neither of us has shown interest,
/// it is not known for a seed, and it sent nothing (libtorrent
/// `torrent::attach_peer` ranks an incoming connection as it attaches, by
/// the peer list's entry for its address).
pub(crate) fn opening_rank(trust: Trust) -> DisconnectRank {
    (false, false, Reverse(trust.on_parole()), 0)
}

#[derive(Debug)]
pub(crate) struct Peer {
    pub addr: PeerHandle,
    state: PeerState,
    // The number of the connection `state` holds, given as it was made;
    // what a connection's own cleanup checks it still names, so a link one
    // replaced clears nothing of its successor.
    connection: ConnectionNo,
    pub stats: stats::atomic::PeerStats,
    // Where the peer listens, when we know. We can connect to the peer when it
    // listens on the address it is listed under.
    pub outgoing_address: Option<SocketAddr>,
    // A peer with no host of its own (an I2P destination) listens where it
    // is listed: a source named it, or it said it accepts connections
    // (libtorrent `torrent_peer::connectable`). An address peer reads
    // `outgoing_address` instead.
    listens_at_handle: bool,
    // The hold on the session's peer book that keeps a peer with no IP
    // address named while this entry lives; None for one at an address.
    entry: Option<BookEntry>,
    // Connections that failed in a row; one that delivers data clears it.
    failcount: u32,
    // What its last connection showed: it has every piece, or said it only
    // uploads (libtorrent `torrent_peer::seed` and `upload_only`, which
    // `peer_list::set_seed` and `set_upload_only` keep past the connection).
    upload_only: bool,
    // A PEX message flagged the peer a seed while we had no connection to it
    // (libtorrent `torrent_peer::maybe_upload_only`, set in
    // `peer_list::insert_peer` and `update_peer`); a connection clears it
    // (`peer_list::set_connection`), as it soon tells us.
    maybe_upload_only: bool,
    // When its last connection closed, failed or not (libtorrent
    // `torrent_peer::last_connected`, set in `peer_list::connection_closed`).
    last_connected: Option<Instant>,
    // Whether the next connection we make to the peer tries the encrypted
    // handshake where either may be tried: unset at first, so the policy
    // the connection is made under says (plain under Allow, encrypted under
    // Prefer); encrypted when the PEX message that first named it says its
    // sender reached it so; then the method our last connection to it
    // completed, or the other one after a connection that completed neither
    // (libtorrent `torrent_peer::pe_support`).
    encrypt: Option<bool>,
    // The connections to the peer that followed a failed encrypted
    // handshake at once (libtorrent `torrent_peer::fast_reconnects`).
    fast_reconnects: u8,
    // The connection being made tries the encrypted handshake, and the
    // next follows at once if it does not complete it (libtorrent
    // `peer_connection::m_fast_reconnect`).
    fast_reconnect: bool,
    // When the choker last gave the peer the optimistic slot, on any
    // connection to it.
    pub last_optimistic_unchoke: Option<Instant>,
    // What the pieces it took part in say of it.
    trust: Trust,
    // A PEX message said the peer speaks the holepunch extension
    // (libtorrent `torrent_peer::supports_holepunch`).
    pub supports_holepunch: bool,
    // A holepunch introduced us: we connect to the peer now, whatever its
    // failures, until the connection closes (libtorrent
    // `peer_connection::set_holepunch_mode`, `torrent::connect_to_peer`).
    holepunch: bool,
    // The peer is assumed to support uTP: true from the start, false once a
    // uTP connect to it failed or opened, true again when a PEX message or a
    // holepunch says it speaks uTP (libtorrent `torrent_peer::supports_utp`).
    supports_utp: bool,
    // A uTP connect to the peer opened (libtorrent
    // `torrent_peer::confirmed_supports_utp`).
    confirmed_utp: bool,
    // Every source that named the peer.
    sources: PeerSources,
    // A restart saved the peer as found elsewhere than its trackers and the
    // operator (`ResumePeers::found`), so its resume data is no tracker's or
    // operator's word.
    resumed_found: bool,
    // Where the peer list's index holds the peer (`PeerStates::reindex`).
    indexed: Indexed,
}

impl Peer {
    /// A peer that connected to us. The peer list counts it on admission.
    pub fn new_live_for_incoming_connection(
        addr: PeerHandle,
        entry: Option<BookEntry>,
        peer_id: Id20,
        tx: PeerTx,
        connection_kind: ConnectionKind,
        connection: ConnectionNo,
    ) -> Self {
        let stats = stats::atomic::PeerStats::default();
        Self {
            addr,
            connection,
            state: PeerState::Live(Box::new(LivePeerState::new(
                peer_id,
                tx,
                connection_kind,
                &stats.counters,
                false,
            ))),
            stats,
            outgoing_address: addr
                .dial_addr()
                .and_then(|addr| listen_address(addr, connection_kind)),
            listens_at_handle: false,
            entry,
            failcount: 0,
            upload_only: false,
            maybe_upload_only: false,
            last_connected: None,
            encrypt: None,
            fast_reconnects: 0,
            fast_reconnect: false,
            last_optimistic_unchoke: None,
            trust: Trust::default(),
            supports_holepunch: false,
            holepunch: false,
            supports_utp: true,
            confirmed_utp: false,
            sources: PeerSourceFlag::Incoming.into(),
            resumed_found: false,
            indexed: Indexed::default(),
        }
    }

    /// Data channels are tracker introductions, even on the side that
    /// offered the channel and never dialled a listed peer.
    pub(crate) fn record_offer(&mut self, ours: bool) {
        self.sources = PeerSourceFlag::Tracker.into();
        if let Some(live) = self.get_live_mut() {
            live.outgoing = ours;
        }
    }

    /// A peer `sources` named, listening where it was named. The peer list
    /// counts it on admission.
    pub fn new_with_outgoing_address(addr: SocketAddr, sources: PeerSources) -> Self {
        Self::not_connected(addr.into(), Some(addr), sources)
    }

    /// A peer `sources` named at `handle`, listening there: at its address,
    /// or, with no host of its own, at the handle itself, which `entry`
    /// keeps named. None for a web seed, which no source names, and for a
    /// hostless peer with no entry.
    pub fn named(
        handle: PeerHandle,
        entry: Option<BookEntry>,
        sources: PeerSources,
    ) -> Option<Self> {
        match handle.addr() {
            Some(addr) => Some(Self::new_with_outgoing_address(addr, sources)),
            None if handle.is_listed() => Some(Self {
                listens_at_handle: true,
                entry: Some(entry?),
                ..Self::not_connected(handle, None, sources)
            }),
            None => None,
        }
    }

    /// A peer under `addr` we are not connected to, dialled at
    /// `outgoing_address` when it has one: the one place a peer's fields
    /// begin, but for an incoming connection's.
    fn not_connected(
        addr: PeerHandle,
        outgoing_address: Option<SocketAddr>,
        sources: PeerSources,
    ) -> Self {
        Self {
            addr,
            outgoing_address,
            listens_at_handle: false,
            entry: None,
            stats: Default::default(),
            state: Default::default(),
            connection: ConnectionNo::default(),
            failcount: 0,
            upload_only: false,
            maybe_upload_only: false,
            last_connected: None,
            encrypt: None,
            fast_reconnects: 0,
            fast_reconnect: false,
            last_optimistic_unchoke: None,
            trust: Trust::default(),
            supports_holepunch: false,
            holepunch: false,
            supports_utp: true,
            confirmed_utp: false,
            sources,
            resumed_found: false,
            indexed: Indexed::default(),
        }
    }

    /// A peer a holepunch introduced us to, at `addr`, as PEX names one
    /// (libtorrent `bt_peer_connection::on_holepunch` adds it with
    /// `peer_info::pex`). The peer list counts it on admission.
    pub fn new_holepunched(addr: SocketAddr) -> Self {
        Self {
            holepunch: true,
            ..Self::new_with_outgoing_address(addr, PeerSourceFlag::Pex.into())
        }
    }

    /// Web seed `handle`, which no source named and which listens nowhere
    /// we can dial, so it is never a connect candidate. The peer list
    /// counts it on admission.
    pub fn new_web_seed(handle: PeerHandle) -> Self {
        Self::not_connected(handle, None, PeerSources::default())
    }

    /// Whether the peer listens at the address it is listed under, so we
    /// can connect to it there.
    pub(crate) fn listens_where_listed(&self) -> bool {
        match self.addr.addr() {
            Some(addr) => self.outgoing_address == Some(addr),
            None => self.listens_at_handle,
        }
    }

    /// The live peer, with no host of its own, said it accepts connections:
    /// it is dialled where it is listed (libtorrent sets
    /// `torrent_peer::connectable` as the extended handshake names a port).
    pub(crate) fn listens_at_its_handle(&mut self, peers: &PeerStates) {
        if self.addr.addr().is_none() && !self.listens_at_handle {
            self.listens_at_handle = true;
            peers.pex_changed();
            peers.reindex(self);
        }
    }

    // The state of a peer we are not connected to. A banned peer is no
    // connect candidate (libtorrent `peer_list::is_connect_candidate`); a
    // holepunched one is, whatever its failures. Nor is one known to only
    // upload while the list says we are finished, however it came to be
    // idle: named again, let go, or brought into a new run.
    fn idle_state(&self, peers: &PeerStates) -> PeerState {
        if self.addr.is_redialable()
            && self.listens_where_listed()
            && (self.failcount < MAX_FAILCOUNT || self.holepunch)
            && !peers.is_entry_banned(self.addr, self.outgoing_address)
        {
            if self.holepunch || self.needed(peers.is_finished()) {
                PeerState::Queued
            } else {
                PeerState::NotNeeded
            }
        } else {
            PeerState::Dead
        }
    }

    pub(crate) fn is_connect_candidate(&self) -> bool {
        matches!(self.state, PeerState::Queued)
    }

    /// Whether we want the peer while we are `finished`: one known to only
    /// upload is no connect candidate once we only upload too (libtorrent
    /// `peer_list::is_connect_candidate`, `(p.seed || p.upload_only) &&
    /// m_finished`).
    pub(crate) fn needed(&self, finished: bool) -> bool {
        !(finished && self.upload_only)
    }

    /// Whether we are `finished` changed, or may have: the peer we are not
    /// connected to is a connect candidate or not as [`Peer::needed`] says
    /// now (libtorrent `peer_list::recalculate_connect_candidates`).
    pub(crate) fn finished(&mut self, finished: bool, peers: &PeerStates) {
        let next = match self.state {
            PeerState::Queued | PeerState::Dead if !self.needed(finished) => PeerState::NotNeeded,
            PeerState::NotNeeded if self.needed(finished) => self.idle_state(peers),
            _ => return,
        };
        self.set_state(next, peers);
    }

    /// The peer's connection closes at `closed_at` as `close` says, while
    /// we are `finished` or not; see [`Peer::closed`]. Whether the
    /// connection showed the peer only uploads is kept past it. Returns
    /// whether we still want the peer ([`Peer::needed`]).
    pub(crate) fn connection_closing(
        &mut self,
        closed_at: Instant,
        close: Close,
        finished: bool,
        peers: &PeerStates,
    ) -> bool {
        self.keep_what_it_showed();
        let needed = self.needed(finished);
        match close {
            // The run's end let it go, not the peer: the close starts no
            // wait to reconnect, so the next run may connect at once,
            // waiting only for the failures in a row the peer had.
            Close::LetGo => self.closed(closed_at, false, false),
            Close::Closed { failed } => self.closed(closed_at, failed, needed),
        }
        peers.reindex(self);
        needed
    }

    /// The connection ends at `closed_at` because the run ends, not because
    /// of the peer ([`Close::LetGo`]).
    pub(crate) fn connection_let_go(&mut self, closed_at: Instant, peers: &PeerStates) {
        self.connection_closing(closed_at, Close::LetGo, false, peers);
    }

    fn keep_what_it_showed(&mut self) {
        if let Some(live) = self.get_live() {
            self.upload_only = live.is_upload_only();
        }
    }

    /// How long a connection to the peer may take to open: `base`, and
    /// [`CONNECT_TIMEOUT_PER_FAILURE`] more for each failure in a row
    /// (libtorrent `peer_connection::second_tick`, `peer_connect_timeout +
    /// 3 * failcount`).
    pub(crate) fn connect_timeout(&self, base: Duration) -> Duration {
        base + CONNECT_TIMEOUT_PER_FAILURE * self.failcount
    }

    /// A connection to the peer, made elsewhere, is opening at `now`: it is
    /// dialled again only after the wait a close then would start.
    pub(crate) fn opening_at(&mut self, now: Instant) {
        self.last_connected = Some(now);
    }

    /// The earliest time we may connect to the peer: `(failcount + 1)`
    /// reconnect times after its last connection closed (libtorrent
    /// `peer_list::find_connect_candidates`). None when we never connected
    /// to it, or a holepunch introduced it.
    pub(crate) fn reconnect_at(&self) -> Option<Instant> {
        let wait = MIN_RECONNECT_TIME.saturating_mul(self.failcount.saturating_add(1));
        self.last_connected
            .filter(|_| !self.holepunch)
            .map(|at| at + wait)
    }

    /// Where the peer stands among connect candidates due together while we
    /// are `finished` or not; see [`ConnectRank`]. libtorrent
    /// `peer_list::compare_peer` (peer_list.cpp:89-120 in 2.1) takes every step
    /// but the first: a holepunch introduction connects at once there
    /// (`bt_peer_connection::on_holepunch` calls `torrent::connect_to_peer`),
    /// not through the candidates, so here it goes before them. A peer on
    /// I2P has no IP address, and I2P PEX carries no flags, so it is ranked
    /// by its failures, its last close and its sources.
    pub(crate) fn connect_rank(&self, order: &ConnectRanking, finished: bool) -> ConnectRank {
        let (introduction, locality, seed, transport) = match self.addr.candidate() {
            Some(Candidate::Ip(addr)) => (
                if self.holepunch {
                    Introduction::Holepunch
                } else {
                    Introduction::None
                },
                if is_local(addr.ip()) {
                    Locality::Local
                } else {
                    Locality::Remote
                },
                match (finished, self.maybe_upload_only) {
                    (false, _) => SeedFlag::DoesNotApply,
                    (true, true) => SeedFlag::Flagged,
                    (true, false) => SeedFlag::Unflagged,
                },
                TransportRank::Priority(order.peer_rank(addr)),
            ),
            Some(Candidate::I2p(_) | Candidate::Rtc(_)) | None => (
                Introduction::DoesNotApply,
                Locality::DoesNotApply,
                SeedFlag::DoesNotApply,
                TransportRank::DoesNotApply,
            ),
        };
        ConnectRank {
            introduction,
            failures: self.failcount,
            locality,
            last_close: order.session_seconds(self.last_connected),
            seed,
            source: source_rank(self.sources),
            transport,
        }
    }

    /// The connections that failed in a row.
    pub(crate) fn failcount(&self) -> u32 {
        self.failcount
    }

    /// Whether a connection to the peer has closed.
    pub(crate) fn ever_closed(&self) -> bool {
        self.last_connected.is_some()
    }

    /// Whether a holepunch introduced the peer and the connection it asked
    /// for has not closed.
    pub(crate) fn holepunched(&self) -> bool {
        self.holepunch
    }

    pub(crate) fn sources(&self) -> PeerSources {
        self.sources
    }

    /// A peer a restart saved, as its own list names it: resume data, and
    /// `found` when the save had it found elsewhere than its trackers and
    /// the operator (`ResumePeers::found`).
    pub fn resumed(addr: SocketAddr, found: bool) -> Self {
        Self {
            resumed_found: found,
            ..Self::new_with_outgoing_address(addr, PeerSourceFlag::ResumeData.into())
        }
    }

    /// Whether a tracker named the peer, or the operator did: the peers the
    /// torrent was added with, and those a restart saved that were not
    /// [found elsewhere](Self::found_elsewhere). A private torrent keeps
    /// these once its trackers answer.
    pub(crate) fn tracker_or_operator_named(&self) -> bool {
        self.sources.contains(PeerSourceFlag::Tracker)
            || (self.sources.contains(PeerSourceFlag::ResumeData) && !self.resumed_found)
    }

    /// Whether only the DHT, local discovery, peer exchange or a hand-added
    /// peer named it: no tracker, not the torrent's own list, and it never
    /// connected to us.
    pub(crate) fn found_elsewhere(&self) -> bool {
        !self.tracker_or_operator_named() && !self.sources.contains(PeerSourceFlag::Incoming)
    }

    /// What a connection to the peer may go over: uTP alone while a
    /// holepunch introduced it (libtorrent `bt_peer_connection::on_holepunch`
    /// marks it `supports_utp`, so `torrent::connect_to_peer` dials it
    /// through the uTP socket manager), and else either, with what its
    /// uTP connects showed.
    pub(crate) fn transports(&self) -> Transports {
        if self.holepunch {
            Transports::Utp
        } else if self.supports_utp {
            Transports::Any
        } else if self.confirmed_utp {
            Transports::UtpConfirmed
        } else {
            Transports::UtpFailed
        }
    }

    /// A dial to the peer tried uTP: a uTP connection `opened`, which
    /// confirms it and ends the assumption, or a uTP attempt failed, which
    /// ends the assumption unless a holepunch asked for the connection
    /// (libtorrent `peer_connection::on_connection_complete`,
    /// peer_connection.cpp:4204-4212 and 6363-6367).
    pub(crate) fn utp_dialed(&mut self, opened: bool) {
        if opened {
            self.confirmed_utp = true;
            self.supports_utp = false;
        } else if !self.holepunch {
            self.supports_utp = false;
        }
    }

    /// A holepunch introduced the peer: unless we are connected or
    /// connecting to it, we connect to it at `addr` next, whatever its
    /// failures (libtorrent `bt_peer_connection::on_holepunch`, `connect`).
    /// Returns whether it is a connect candidate now.
    pub(crate) fn holepunch(&mut self, peers: &PeerStates) -> bool {
        if matches!(self.state, PeerState::Connecting(_) | PeerState::Live(_)) {
            return false;
        }
        self.holepunch = true;
        self.supports_utp = true;
        self.outgoing_address = self.addr.dial_addr();
        self.set_state(self.idle_state(peers), peers);
        self.is_connect_candidate()
    }

    /// Whether the peer is a connect candidate we may connect to at `now`.
    pub(crate) fn is_due(&self, now: Instant) -> bool {
        self.is_connect_candidate() && self.reconnect_at().is_none_or(|at| at <= now)
    }

    /// `source` named the peer again. A tracker's naming forgives a failure,
    /// since someone else is apparently able to connect to it, and no other
    /// source is trusted for that; a peer that had run out of failures is a
    /// candidate again only once it is under them (libtorrent
    /// `peer_list::update_peer`, `is_connect_candidate`).
    pub(crate) fn rediscovered(&mut self, source: PeerSourceFlag, counters: &PeerStates) {
        self.sources.insert(source);
        if source == PeerSourceFlag::Tracker {
            self.failcount = self.failcount.saturating_sub(1);
        }
        if matches!(self.state, PeerState::Dead) {
            self.set_state(self.idle_state(counters), counters);
        }
        counters.reindex(self);
    }

    /// The connection completed its handshake and carried a message, so the
    /// failures before it no longer count.
    pub(crate) fn delivered(&mut self, peers: &PeerStates) {
        self.failcount = 0;
        peers.reindex(self);
    }

    /// Whether the connection we are making to the peer, its transport just
    /// open where either handshake may be tried, tries the encrypted one;
    /// `untried` says which a peer with no handshake completed starts with
    /// (see [`crate::EncryptionPolicy::Prefer`]). The next tries the other
    /// method unless this one completes its handshake, and follows at once
    /// when an encrypted one does not, at most [`MAX_FAST_RECONNECTS`] times
    /// (libtorrent `bt_peer_connection::on_connected`,
    /// `peer_connection::fast_reconnect`). Over a link that tries the plain
    /// handshake first (`plain_first`) the order is reversed: a plain one
    /// that does not complete is followed at once by an encrypted one.
    pub(crate) fn encrypt_outgoing(&mut self, untried: bool, plain_first: bool) -> bool {
        let encrypt = self.encrypt.unwrap_or(untried);
        self.encrypt = Some(!encrypt);
        self.fast_reconnect = encrypt != plain_first && self.fast_reconnects < MAX_FAST_RECONNECTS;
        encrypt
    }

    /// A PEX message named the peer with `flags`: one that speaks uTP or the
    /// holepunch extension is marked so (libtorrent `peer_list::insert_peer`,
    /// `update_peer`), and one flagged a seed may only upload unless we are
    /// connected to it and know better (`update_peer`). The encryption flag
    /// counts only for a peer the message added ([`Self::pex_named_new`]).
    pub(crate) fn pex_flags(&mut self, flags: u8, peers: &PeerStates) {
        if flags & PEX_SEED != 0 && self.connected_out().is_none() {
            self.maybe_upload_only = true;
        }
        if flags & PEX_UTP != 0 {
            self.supports_utp = true;
        }
        if flags & PEX_HOLEPUNCH != 0 {
            self.supports_holepunch = true;
        }
        peers.reindex(self);
    }

    /// A PEX message added the peer, new to the list, with `flags`: one its
    /// sender reached encrypted is tried encrypted first (libtorrent
    /// `peer_list::insert_peer` sets `pe_support` for a new peer only).
    pub(crate) fn pex_named_new(&mut self, flags: u8) {
        if flags & PEX_ENCRYPTION != 0 {
            self.encrypt = Some(true);
        }
    }

    /// The outgoing connection, made where encryption is preferred,
    /// completed the method it tried: the encrypted handshake when
    /// `encrypted`, which counts as soon as the encryption handshake is done
    /// (libtorrent `bt_peer_connection::on_receive_impl`), else the plain
    /// BitTorrent one once the peer answered it (`on_receive_handshake`).
    /// The next connection tries it first again. libtorrent writes
    /// `pe_support` there only under `pe_enabled`, and only outgoing.
    pub(crate) fn outgoing_method_worked(&mut self, encrypted: bool) {
        self.encrypt = Some(encrypted);
    }

    /// The peer's connection completed its handshake as `encryption` says,
    /// and our PEX says whether it was encrypted (libtorrent
    /// `bt_peer_connection::init_bt_handshake` sets `m_encrypted` either
    /// way round). A connection we made that got this far is not followed
    /// at once when it closes.
    pub(crate) fn handshake_encryption(&mut self, encryption: Encryption, peers: &PeerStates) {
        if self.connected_out() == Some(true) {
            self.fast_reconnect = false;
        }
        if let Some(live) = self.get_live_mut() {
            live.encryption = encryption;
            peers.pex_changed();
        }
    }

    /// The live peer said it listens at `listen`: our PEX messages list it
    /// there (libtorrent `peer_list::update_peer_port`).
    pub(crate) fn listens_at(&mut self, listen: SocketAddr, peers: &PeerStates) {
        if self.outgoing_address != Some(listen) {
            self.outgoing_address = Some(listen);
            peers.pex_changed();
            peers.reindex(self);
        }
    }

    /// Where the peer, with no connection, listed where it connected from
    /// and listening at another port of that address, is to be listed: there
    /// it is dialled (libtorrent `peer_list::update_peer_port` gives the one
    /// entry of the address the port the peer said).
    pub(crate) fn moves_to(&self) -> Option<PeerHandle> {
        let addr = self.addr.dial_addr()?;
        if self.connected_out().is_some() {
            return None;
        }
        self.outgoing_address
            .filter(|listen| *listen != addr && listen.ip() == addr.ip())
            .map(PeerHandle::from)
    }

    /// The peer moved to be listed at `to`, where it listens.
    pub(crate) fn listed_at(&mut self, to: PeerHandle) {
        self.addr = to;
    }

    /// `other`, an entry of the same peer listed at another port, joins this
    /// one, which stays where it is listed. Every source that named either
    /// names it, and either speaking the holepunch extension counts. Of
    /// how a connection to the peer is tried (encryption, uTP), the entry
    /// listed where the peer listens keeps its own. With a connection, this
    /// entry's failures, wait, trust and what the connection shows stand,
    /// as its close sets them. Without one, the stricter of the two stand:
    /// the more failures, the lower trust, and the later close with what it
    /// showed of whether the peer only uploads. Counters stay this entry's.
    pub(crate) fn absorb(&mut self, other: &Peer) {
        let resumed_found =
            |p: &Peer| !p.sources.contains(PeerSourceFlag::ResumeData) || p.resumed_found;
        self.resumed_found = resumed_found(self) && resumed_found(other);
        for source in other.sources.iter() {
            self.sources.insert(source);
        }
        self.supports_holepunch |= other.supports_holepunch;
        self.listens_at_handle |= other.listens_at_handle;
        if other.listens_where_listed() && !self.listens_where_listed() {
            self.encrypt = other.encrypt;
            self.fast_reconnects = other.fast_reconnects;
            self.supports_utp = other.supports_utp;
            self.confirmed_utp = other.confirmed_utp;
        }
        if self.connected_out().is_none() {
            self.failcount = self.failcount.max(other.failcount);
            if other.trust.points() < self.trust.points() {
                self.trust = other.trust;
            }
            if other.last_connected > self.last_connected {
                self.last_connected = other.last_connected;
                self.upload_only = other.upload_only;
                self.maybe_upload_only = other.maybe_upload_only;
            }
        }
    }

    /// The peer, with no connection, settles as its fields say now: still
    /// not needed when it was let go as not needed, else as
    /// [`Peer::idle_state`] says.
    pub(crate) fn settle_idle(&mut self, peers: &PeerStates) {
        match self.state {
            PeerState::Queued | PeerState::Dead => {
                self.set_state(self.idle_state(peers), peers);
            }
            PeerState::NotNeeded => peers.reindex(self),
            PeerState::Connecting(_) | PeerState::Live(_) => peers.reindex(self),
        }
    }

    /// The peer's connection closed at `closed_at`, in an error when
    /// `failed`, while we are `finished` or not (see
    /// [`Peer::connection_closing`]), and the peer settles.
    pub(crate) fn connection_closed(
        &mut self,
        closed_at: Instant,
        failed: bool,
        finished: bool,
        counters: &PeerStates,
    ) {
        let needed =
            self.connection_closing(closed_at, Close::Closed { failed }, finished, counters);
        self.settle_closed(needed, counters);
    }

    /// The peer, its connection closed, is a connect candidate again when
    /// `needed`, else not needed.
    pub(crate) fn settle_closed(&mut self, needed: bool, counters: &PeerStates) {
        let next = if needed {
            self.idle_state(counters)
        } else {
            PeerState::NotNeeded
        };
        self.set_state(next, counters);
    }

    /// What a connection's close at `closed_at` leaves on the peer, in an
    /// error when `failed`; `needed` says whether we still want the peer.
    /// Every close starts the wait to reconnect, and a failure lengthens
    /// it, but for two. An encrypted handshake that did not complete: its
    /// close is dated back by the longest wait a candidate has, so the next
    /// connection is due at once. And a peer we let go without a failure
    /// because we want nothing of it: no wait spaces connections to a peer
    /// we do not connect to, so its close is dated back by the one
    /// reconnect time a close starts, and once we want it again it waits
    /// only for the failures in a row it had. A close dated back past the
    /// session's start ranks as no close at all
    /// ([`ConnectRanking::session_seconds`]). A close too near the clock's
    /// origin to date back is no close after a failed encrypted handshake,
    /// and keeps its time otherwise. Holepunch mode ends with the
    /// connection.
    fn closed(&mut self, closed_at: Instant, failed: bool, needed: bool) {
        self.last_connected = if std::mem::take(&mut self.fast_reconnect) {
            self.fast_reconnects += 1;
            closed_at.checked_sub(MIN_RECONNECT_TIME * MAX_FAILCOUNT)
        } else if failed || needed {
            Some(closed_at)
        } else {
            closed_at
                .checked_sub(MIN_RECONNECT_TIME)
                .or(Some(closed_at))
        };
        if failed {
            self.failcount = self.failcount.saturating_add(1);
        }
        self.holepunch = false;
    }

    /// The wait since the peer's last connection closed is dropped, its
    /// failures in a row kept, when it has no connection now: the next is
    /// due at once. Whether it changed anything.
    pub(crate) fn forget_last_close(&mut self) -> bool {
        if matches!(self.state, PeerState::Connecting(_) | PeerState::Live(_)) {
            return false;
        }
        self.last_connected.take().is_some()
    }

    /// We want a peer we let go again.
    pub(crate) fn needed_again(&mut self, counters: &PeerStates) {
        if matches!(self.state, PeerState::NotNeeded) {
            self.set_state(self.idle_state(counters), counters);
        }
    }

    /// The peer's address was banned: a connection to it is closed, which
    /// leaves it Dead, and a connect candidate is one no longer
    /// (libtorrent `peer_list::ban_peer`, and the disconnect in
    /// `torrent::penalize_peers`).
    pub(crate) fn ban(&mut self, peers: &PeerStates) {
        let tx = match &self.state {
            PeerState::Connecting(tx) => tx,
            PeerState::Live(live) => &live.tx,
            PeerState::Queued => {
                self.set_state(self.idle_state(peers), peers);
                return;
            }
            PeerState::Dead | PeerState::NotNeeded => return,
        };
        tx.disconnect(Err(anyhow::anyhow!("the peer is banned")));
    }

    pub(crate) fn trust(&self) -> Trust {
        self.trust
    }

    /// [`Self::piece_passed`] for a peer on the list of no run.
    pub(crate) fn credited(&mut self) {
        self.trust.piece_passed();
    }

    /// A piece the peer sent a block of passed its hash check.
    pub(crate) fn piece_passed(&mut self, peers: &PeerStates) {
        self.trust.piece_passed();
        peers.reindex(self);
    }

    /// A piece the peer sent a block of failed its hash check; the peer is
    /// known to have sent the bad data and may be banned for that when
    /// `bannable` holds. Returns whether the peer is to be banned.
    pub(crate) fn piece_failed(&mut self, bannable: bool, peers: &PeerStates) -> bool {
        let banned = self.trust.piece_failed(bannable);
        peers.reindex(self);
        banned
    }

    /// The peer as a new run takes it from the list: where it listens, its
    /// failures, trust, holepunch and uTP support, without its connection or
    /// this run's counters. Taking the peer closes nothing: an event that
    /// closes the connection runs the one close rule first (see
    /// [`PeerStates::close_all`]); a connection that carries on into the
    /// next run, as a magnet's metadata connection does, leaves no wait to
    /// reconnect. Holepunch mode and a fast reconnect end with the
    /// connection.
    pub(crate) fn idle(&self) -> Peer {
        Peer {
            addr: self.addr,
            state: PeerState::Dead,
            connection: ConnectionNo::default(),
            stats: Default::default(),
            outgoing_address: self.outgoing_address,
            listens_at_handle: self.listens_at_handle,
            entry: self.entry.clone(),
            failcount: self.failcount,
            upload_only: self.upload_only,
            maybe_upload_only: self.maybe_upload_only,
            last_connected: self.last_connected,
            encrypt: self.encrypt,
            fast_reconnects: self.fast_reconnects,
            fast_reconnect: false,
            last_optimistic_unchoke: self.last_optimistic_unchoke,
            trust: self.trust,
            supports_holepunch: self.supports_holepunch,
            holepunch: false,
            supports_utp: self.supports_utp,
            confirmed_utp: self.confirmed_utp,
            sources: self.sources,
            resumed_found: self.resumed_found,
            indexed: Indexed::default(),
        }
    }

    /// An idle peer joins the list of a new run: a connect candidate or
    /// not, as the list says now.
    pub(crate) fn rejoin(&mut self, peers: &PeerStates) {
        peers.count_in(self.addr, &self.state);
        self.set_state(self.idle_state(peers), peers);
    }

    /// Where the peer's connection stands when the torrent turns peers over;
    /// the lowest goes first. None when it has no connection.
    pub(crate) fn disconnect_rank(&self, now: Instant) -> Option<DisconnectRank> {
        Some(match &self.state {
            PeerState::Connecting(_) => opening_rank(self.trust),
            PeerState::Live(live) => {
                let fetched = live.this_connection(&self.stats.counters).fetched;
                let seconds = now.saturating_duration_since(live.live_since).as_secs();
                (
                    live.interesting,
                    live.seeder,
                    Reverse(self.trust.on_parole()),
                    fetched / (seconds + 1),
                )
            }
            PeerState::Queued | PeerState::Dead | PeerState::NotNeeded => return None,
        })
    }

    /// Whether the peer is connected over TCP now.
    pub(crate) fn live_over_tcp(&self) -> bool {
        matches!(&self.state, PeerState::Live(live) if live.connection_kind == ConnectionKind::Tcp)
    }

    /// Asks the peer's connection, if it has one, to close. The close is no
    /// failure.
    pub(crate) fn disconnect(&self) {
        let tx = match &self.state {
            PeerState::Connecting(tx) => tx,
            PeerState::Live(live) => &live.tx,
            PeerState::Queued | PeerState::Dead | PeerState::NotNeeded => return,
        };
        tx.disconnect(Ok(()));
    }

    /// The connection the peer has, as an incoming one turned away for it
    /// is counted; None when it has none.
    pub(crate) fn held(&self) -> Option<Held> {
        match &self.state {
            PeerState::Connecting(_) => Some(Held::Dialling),
            PeerState::Live(live) if live.outgoing => Some(Held::Ours),
            PeerState::Live(_) => Some(Held::Theirs),
            PeerState::Queued | PeerState::Dead | PeerState::NotNeeded => None,
        }
    }

    /// Whether the peer's connection is a dial of ours being set up, or one
    /// that went live less than `settles` ago.
    pub(crate) fn dial_settling(&self, settles: Duration) -> bool {
        match &self.state {
            PeerState::Connecting(_) => true,
            PeerState::Live(live) => live.outgoing && live.live_since.elapsed() < settles,
            PeerState::Queued | PeerState::Dead | PeerState::NotNeeded => false,
        }
    }

    /// Whether we made the peer's connection, open or opening; None when it
    /// has none.
    pub(crate) fn connected_out(&self) -> Option<bool> {
        match &self.state {
            PeerState::Connecting(_) => Some(true),
            PeerState::Live(live) => Some(live.outgoing),
            PeerState::Queued | PeerState::Dead | PeerState::NotNeeded => None,
        }
    }
}

#[derive(Debug, Default)]
pub(crate) enum PeerState {
    #[default]
    // A connect candidate: connected once a slot is free and its reconnect
    // time has come.
    Queued,
    Connecting(PeerTx),
    Live(Box<LivePeerState>),
    // Not a connect candidate: it failed MAX_FAILCOUNT times in a row, or we do
    // not know where it listens. Kept until someone names it again or the list
    // needs the room.
    Dead,
    // Not a connect candidate while we only upload: its last connection
    // showed it only uploads too (Peer::needed). A candidate again when we
    // want pieces.
    NotNeeded,
}

impl std::fmt::Display for PeerState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

/// Which state a [`PeerState`] is, without what it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerStateKind {
    Queued,
    Connecting,
    Live,
    Dead,
    NotNeeded,
}

impl PeerStateKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Connecting => "connecting",
            Self::Live => "live",
            Self::Dead => "dead",
            Self::NotNeeded => "not needed",
        }
    }
}

impl serde::Serialize for PeerStateKind {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl PeerState {
    pub fn kind(&self) -> PeerStateKind {
        match self {
            PeerState::Queued => PeerStateKind::Queued,
            PeerState::Connecting(_) => PeerStateKind::Connecting,
            PeerState::Live(_) => PeerStateKind::Live,
            PeerState::Dead => PeerStateKind::Dead,
            PeerState::NotNeeded => PeerStateKind::NotNeeded,
        }
    }

    pub fn name(&self) -> &'static str {
        self.kind().as_str()
    }
}

/// A connection's number within its torrent, given as the connection is
/// made, before it dials or is taken; none is ever given twice in a run.
/// Every cleanup a connection makes as it ends acts only while its peer's
/// entry still holds this number, so a connection that replaced another at
/// the same handle keeps what is its own when the other ends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ConnectionNo(u64);

impl ConnectionNo {
    /// The number after `made` connections were numbered.
    pub(crate) fn after(made: u64) -> Self {
        Self(made + 1)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IncomingConnectionResult {
    #[error("peer already active")]
    AlreadyActive,
}

impl Peer {
    pub fn get_state(&self) -> &PeerState {
        &self.state
    }

    /// The number of the connection the peer has, or had last.
    pub(crate) fn connection(&self) -> ConnectionNo {
        self.connection
    }

    /// Whether the peer's connection, open or opening, is connection
    /// `connection`.
    pub(crate) fn holds(&self, connection: ConnectionNo) -> bool {
        self.connection == connection
            && matches!(&self.state, PeerState::Connecting(_) | PeerState::Live(_))
    }

    pub fn take_state(&mut self, counters: &PeerStates) -> PeerState {
        self.set_state(Default::default(), counters)
    }

    pub fn destroy(self, counters: &PeerStates) {
        counters.count_out(self.addr, &self.state);
    }

    pub fn set_state(&mut self, new: PeerState, counters: &PeerStates) -> PeerState {
        // A connection tells us soon whether the peer only uploads
        // (libtorrent `peer_list::set_connection`).
        if matches!(new, PeerState::Connecting(_) | PeerState::Live(_)) {
            self.maybe_upload_only = false;
        }
        counters.count_out(self.addr, &self.state);
        counters.count_in(self.addr, &new);
        let old = std::mem::replace(&mut self.state, new);
        counters.reindex(self);
        old
    }

    /// Where the peer list's index holds the peer.
    pub(super) fn indexed(&self) -> Indexed {
        self.indexed
    }

    /// The peer list's index holds the peer as `indexed` says.
    pub(super) fn set_indexed(&mut self, indexed: Indexed) {
        self.indexed = indexed;
    }

    pub fn get_live(&self) -> Option<&LivePeerState> {
        match &self.state {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }

    pub fn get_live_mut(&mut self) -> Option<&mut LivePeerState> {
        match &mut self.state {
            PeerState::Live(l) => Some(l),
            _ => None,
        }
    }

    /// Starts connecting to a connect candidate whose reconnect time has come.
    pub fn connect_if_due(
        &mut self,
        now: Instant,
        counters: &PeerStates,
    ) -> Option<(PeerRx, PeerTx, ConnectionNo)> {
        if !self.is_due(now) {
            return None;
        }
        let (tx, rx) = PeerTx::channel();
        let tx_2 = tx.clone();
        self.set_state(PeerState::Connecting(tx), counters);
        self.connection = counters.next_connection();
        Some((rx, tx_2, self.connection))
    }

    /// A connection we opened, `connection`, becomes the peer's one
    /// connection in one step: the one it had, if any, is returned to be
    /// closed and cleared.
    pub(crate) fn connecting(
        &mut self,
        tx: PeerTx,
        connection: ConnectionNo,
        counters: &PeerStates,
    ) -> PeerState {
        let old = self.set_state(PeerState::Connecting(tx), counters);
        self.connection = connection;
        old
    }

    pub fn incoming_connection(
        &mut self,
        peer_id: Id20,
        tx: PeerTx,
        counters: &PeerStates,
        connection_kind: ConnectionKind,
        connection: ConnectionNo,
    ) -> Result<(), IncomingConnectionResult> {
        if matches!(&self.state, PeerState::Connecting(..) | PeerState::Live(..)) {
            return Err(IncomingConnectionResult::AlreadyActive);
        }
        self.replace_with_incoming(peer_id, tx, connection_kind, connection, counters);
        Ok(())
    }

    /// The connection `connection` the peer opened to us becomes its one
    /// connection, live, in one step: the one it had, open or opening, is
    /// returned to be closed and cleared.
    pub(crate) fn replace_with_incoming(
        &mut self,
        peer_id: Id20,
        tx: PeerTx,
        connection_kind: ConnectionKind,
        connection: ConnectionNo,
        counters: &PeerStates,
    ) -> PeerState {
        let live = LivePeerState::new(peer_id, tx, connection_kind, &self.stats.counters, false);
        let old = self.set_state(PeerState::Live(Box::new(live)), counters);
        self.connection = connection;
        old
    }

    pub fn connecting_to_live(
        &mut self,
        peer_id: Id20,
        counters: &PeerStates,
        conn_kind: ConnectionKind,
    ) -> Option<&mut LivePeerState> {
        if let PeerState::Connecting(_) = &self.state {
            let tx = match self.take_state(counters) {
                PeerState::Connecting(tx) => tx,
                _ => unreachable!(),
            };
            let live = LivePeerState::new(peer_id, tx, conn_kind, &self.stats.counters, true);
            self.set_state(PeerState::Live(Box::new(live)), counters);
            self.get_live_mut()
        } else {
            None
        }
    }

    /// Lets the peer go whatever it showed of itself, as the peer list's
    /// tests do.
    #[cfg(test)]
    pub fn set_not_needed(&mut self, counters: &PeerStates) -> PeerState {
        self.set_state(PeerState::NotNeeded, counters)
    }
}

#[derive(Debug)]
pub(crate) struct LivePeerState {
    peer_id: Id20,

    pub client_name: Option<String>,

    // Whether the peer wants to download from us. Like every connection it
    // starts not interested (BEP 3); the choker records the peer's word.
    pub peer_interested: bool,
    // When the peer last said it is no longer interested; the time the
    // connection went live until it does (libtorrent
    // `m_became_uninterested`).
    became_uninterested: Instant,
    // Whether we want to download from the peer, as we last told it.
    interesting: bool,
    // Whether the peer chokes us, as it last said. Like every connection it
    // starts choked (BEP 3; libtorrent `peer_connection::m_peer_choked`).
    pub choked_by_peer: bool,
    // When we last told the peer we are no longer interested; the time the
    // connection went live until we do (libtorrent
    // `m_became_uninteresting`).
    became_uninteresting: Instant,
    // When we last queued a block the peer asked for; the time the
    // connection went live until we do. The writer's last take is in the
    // ledger (libtorrent `m_last_incoming_request`, `m_last_sent_payload`).
    last_upload: Instant,

    // When we choked the peer; None while we do not. It starts choked when
    // the connection goes live (BEP 3), and only the choker unchokes it.
    choked_at: Option<Instant>,
    // When we last unchoked the peer, the time the connection went live
    // until we do, and what we had uploaded to it by then.
    last_unchoke: Instant,
    uploaded_at_unchoke: u64,
    // What the peer had sent us and we had sent it when the choker's current
    // round began.
    round_start: Transfer,
    // When the connection went live, and what the peer had sent us and we
    // had sent it by then (libtorrent `peer_connection::m_connect`, and the
    // start of its `total_payload_download` and `total_payload_upload`).
    live_since: Instant,
    at_live: Transfer,
    // Whether the peer said it was interested at any time on this
    // connection.
    ever_interested: bool,
    // Whether we made the connection (libtorrent
    // `peer_connection::is_outgoing`).
    outgoing: bool,
    // Whether the peer named its listen port on this connection, in its
    // extended handshake (libtorrent `peer_connection::received_listen_port`,
    // set in v2.0.15 src/bt_peer_connection.cpp:2046-2053).
    told_listen_port: bool,

    // The pieces the peer has. Empty until its first message, which makes
    // them known: sized to the torrent from then on (libtorrent
    // `peer_connection::m_have_piece` with `m_bitfield_received`).
    pub bitfield: BF,

    // Whether the bitfield above covers the whole torrent, i.e. the peer is a seeder.
    // Cached so that the aggregate seeder counter can be maintained on transitions
    // instead of scanning every peer's bitfield on each stats call. Kept in sync
    // with the bitfield by PeerStates::update_seeder_flag.
    pub seeder: bool,

    // How many pieces the bitfield above holds. Kept in sync with it by
    // PeerStates, so no change to one piece counts them all.
    pub(crate) held: usize,

    // How the availability counts the pieces above.
    pub(crate) counted: Counted,

    // A number no peer's pieces stood at before, taken anew with each change
    // to the bitfield above by PeerStates::update_seeder_flag: what a reader
    // learned of the pieces holds while it reads the same.
    pub pieces_stamp: u64,

    // When the peer sends us data this is used to track if we asked for it.
    inflight_requests: HashSet<InflightRequest>,

    // Whether `inflight_requests` holds any, for the connection's reader to
    // read without the peer map: it offers block buffers only then. Kept by
    // `requests_changed` after each change to the set.
    requests_outstanding: Arc<std::sync::atomic::AtomicBool>,

    // The requests we stopped waiting for and the peer has not answered, so
    // a peer is not disconnected for answering one late, and its Reject is
    // not taken for the answer to a newer request for the block.
    withdrawn: Withdrawn,

    // The pieces the peer has and rejected a request for while it did not
    // choke us: it is not asked for them until it announces them again or
    // unchokes us, but for one at a time while nothing else can be asked of
    // it.
    refused: RefusedPieces,

    // When we began waiting for the peer's next block: the request that found
    // none outstanding, or the last requested block to arrive. Read only while
    // requests are outstanding.
    waiting_since: Instant,

    // When a block last arrived from the peer, or a request last went to it
    // (libtorrent `peer_connection::m_last_piece`). Read only while requests
    // are outstanding.
    last_piece: Instant,

    // When a request last went to the peer. Read only while requests are
    // outstanding.
    last_request: Instant,

    // The peer's reads wait on the download limits (libtorrent: the download
    // channel lacks `peer_info::bw_network`), and when they last resumed.
    waiting_for_download_quota: bool,
    // Its reads wait for room for the piece of a block it sent, which the
    // storage gives back as other pieces leave memory.
    waiting_for_room: bool,
    reads_resumed: Instant,

    // How long the peer takes to deliver a block, which sets its request timeout.
    block_time: BlockTime,

    // While the peer is in slow start; None once it is over.
    slow_start: Option<SlowStart>,

    // The peer went its request timeout without delivering a block. Until a
    // block it was asked for arrives, it may hold one request and takes no
    // piece from another peer.
    snubbed: bool,

    request_slots_changed: Arc<Notify>,

    // The blocks the peer asked us for and that are not handed to the
    // writer yet, in the order asked (libtorrent `m_requests`).
    upload_queue: VecDeque<ChunkInfo>,
    // The blocks handed to the writer, and its send buffer.
    upload: Arc<UploadLedger>,

    // The requests the peer sent that we could not serve since we last
    // choked it (libtorrent `peer_connection::m_num_invalid_requests`).
    invalid_requests: u16,

    // The writer is past what the connection opens with: the bitfield is
    // being written, or there is none to write (libtorrent
    // `bt_peer_connection::m_sent_bitfield`).
    opened: bool,

    // While we super-seed, the two pieces we last told the peer we have,
    // the newer first (libtorrent `peer_connection::m_superseed_piece`).
    super_seeded: [Option<ValidPieceIndex>; 2],
    // The peer's first message is in, so its pieces are known.
    pieces_known: bool,
    // The connection opened with the super-seed view and the peer's first
    // message is not in, so it was handed no piece yet: a super-seed hands
    // the first two once its pieces are known, where libtorrent hands them
    // with the bitfield it writes. Until then, an end to super-seeding
    // tells it every piece, as one handed a piece is told.
    first_pieces_pending: bool,

    // The peer's extended handshake names ut_holepunch (libtorrent
    // `bt_peer_connection::m_holepunch_id`).
    pub supports_holepunch: bool,

    // The peer's extended handshake names upload_only (libtorrent
    // `bt_peer_connection::m_upload_only_id`).
    pub supports_upload_only: bool,

    // The peer said it only uploads, in its extended handshake or its last
    // upload_only message (libtorrent `peer_connection::m_upload_only`).
    upload_only: bool,

    // When the peer says it last saw a complete copy, by the `complete_ago`
    // of its extended handshake (libtorrent
    // `peer_connection::m_last_seen_complete`). Only the swarm's status
    // reads it; we never pass it on.
    pub last_seen_complete: Option<Instant>,

    // The peers its PEX messages named and have not dropped since, at most
    // MAX_PEX_PEERS of each address family (libtorrent `ut_pex_plugin`'s
    // `m_peers`, `m_peers6`).
    pex_named: HashSet<SocketAddr>,

    // When its last PEX_FLOOD_MESSAGES PEX messages arrived, the oldest
    // first (libtorrent `ut_pex_peer_plugin::m_last_pex`).
    pex_arrivals: [Option<Instant>; PEX_FLOOD_MESSAGES],

    // The ports of the DHT nodes the peer named on this connection (BEP 5
    // PORT).
    dht_ports: NamedDhtPorts,

    // The main channel to send requests to peer.
    pub tx: PeerTx,

    pub connection_kind: ConnectionKind,

    // The peer set the fast bit in its handshake, as we always do, so the
    // connection speaks the fast extension (BEP 6; libtorrent
    // `bt_peer_connection::m_supports_fast`).
    pub fast: bool,

    // The pieces we let the peer fetch while we choke it, each with how many
    // blocks of it the peer asked for (libtorrent `m_accept_fast`,
    // `m_accept_fast_piece_cnt`). None until we send them, at its first
    // Interested.
    allowed_fast_to_peer: Option<Vec<(ValidPieceIndex, u32)>>,

    // The pieces the peer lets us fetch while it chokes us (libtorrent
    // `m_allowed_fast`).
    pub allowed_fast_from_peer: AllowedFast,

    // The pieces the peer suggested, the latest first (libtorrent
    // `m_suggested_pieces`).
    pub suggested: Vec<ValidPieceIndex>,

    // How the connection's handshake went (libtorrent
    // `bt_peer_connection::m_encrypted`, `m_rc4_encrypted`).
    pub encryption: Encryption,

    // The payload the peer sends us and we send it on this connection, per
    // second over the last [`RATE_WINDOW`] (libtorrent
    // `stat::download_payload_rate`, `upload_payload_rate`, the average
    // `stat_channel::second_tick` keeps).
    pub download_rate: SpeedEstimator,
    pub upload_rate: SpeedEstimator,
    // All the peer sends us on this connection, payload and protocol, per
    // second over the same window (libtorrent `stat::download_rate`, the
    // payload and protocol channels summed, stat.hpp:195-200).
    received_rate: SpeedEstimator,
}

/// How often the torrent samples each connection's payload rates.
pub(crate) const RATE_SAMPLE_INTERVAL: Duration = Duration::from_millis(100);

/// The span a connection's payload rate averages over: five seconds, as
/// libtorrent's `stat_channel` does.
pub(crate) const RATE_WINDOW: Duration = Duration::from_secs(5);

pub(crate) fn rate_estimator() -> SpeedEstimator {
    // Samples one tick apart span one tick fewer than their count.
    let samples = RATE_WINDOW.as_millis() / RATE_SAMPLE_INTERVAL.as_millis() + 1;
    SpeedEstimator::new(samples as usize)
}

/// Why a request the peer sent us is not queued.
pub(crate) enum Refused {
    /// We choke the peer, since this instant, and it may not fetch the piece.
    Choked(Instant),
    /// We choke the peer, and it asked for the blocks of a piece it may fetch
    /// three times over.
    AllowedFastSpent,
    /// The peer has [`MAX_ALLOWED_IN_REQUEST_QUEUE`] blocks queued already.
    QueueFull,
    /// The block is queued already, and goes out once.
    Queued,
}

impl LivePeerState {
    /// The peer named its listen port on this connection. Returns whether
    /// that is news.
    pub(crate) fn told_listen_port(&mut self) -> bool {
        !std::mem::replace(&mut self.told_listen_port, true)
    }

    /// Whether an I2P PEX message may name the peer of this connection: we
    /// made it, or the peer named its listen port on it (libtorrent v2.1.2
    /// src/i2p_pex.cpp:40-52, `include_peer`). A live connection is past
    /// its handshake.
    pub(crate) fn i2p_pex_lists(&self) -> bool {
        self.outgoing || self.told_listen_port
    }

    /// A connection that just went live, to a peer with `counters`; we made
    /// it when `outgoing`.
    pub fn new(
        peer_id: Id20,
        tx: PeerTx,
        connection_kind: ConnectionKind,
        counters: &PeerCountersAtomic,
        outgoing: bool,
    ) -> Self {
        let now = Instant::now();
        let transfer = Transfer::of(counters);
        LivePeerState {
            peer_id,
            client_name: None,
            peer_interested: false,
            became_uninterested: now,
            interesting: false,
            choked_by_peer: true,
            became_uninteresting: now,
            last_upload: now,
            choked_at: Some(now),
            last_unchoke: now,
            uploaded_at_unchoke: 0,
            round_start: transfer,
            live_since: now,
            at_live: transfer,
            ever_interested: false,
            outgoing,
            told_listen_port: false,
            bitfield: BF::default(),
            seeder: false,
            held: 0,
            counted: Counted::Pieces,
            pieces_stamp: next_pieces_stamp(),
            inflight_requests: Default::default(),
            requests_outstanding: Arc::default(),
            withdrawn: Withdrawn::default(),
            refused: RefusedPieces::default(),
            waiting_since: Instant::now(),
            last_piece: Instant::now(),
            last_request: now,
            waiting_for_download_quota: false,
            waiting_for_room: false,
            reads_resumed: Instant::now(),
            block_time: BlockTime::default(),
            slow_start: Some(SlowStart::new(now, slow_start_span(connection_kind))),
            snubbed: false,
            request_slots_changed: Default::default(),
            upload_queue: Default::default(),
            upload: Arc::default(),
            invalid_requests: 0,
            opened: false,
            super_seeded: [None; 2],
            pieces_known: false,
            first_pieces_pending: false,
            supports_holepunch: false,
            supports_upload_only: false,
            upload_only: false,
            last_seen_complete: None,
            pex_named: HashSet::new(),
            pex_arrivals: [None; PEX_FLOOD_MESSAGES],
            dht_ports: NamedDhtPorts::default(),
            tx,
            connection_kind,
            fast: false,
            allowed_fast_to_peer: None,
            allowed_fast_from_peer: AllowedFast::default(),
            suggested: Vec::new(),
            encryption: Encryption::None,
            download_rate: rate_estimator(),
            upload_rate: rate_estimator(),
            received_rate: rate_estimator(),
        }
    }

    /// The peer id the peer sent in its handshake.
    pub(crate) fn peer_id(&self) -> Id20 {
        self.peer_id
    }

    /// The connection's rates take what moved over it by `now`, given the
    /// peer's `counters`.
    pub(crate) fn sample_rates(&self, counters: &PeerCountersAtomic, now: std::time::Instant) {
        let moved = self.this_connection(counters);
        self.download_rate.add_snapshot(moved.fetched, None, now);
        self.upload_rate.add_snapshot(moved.uploaded, None, now);
        // The estimator takes differences, so the protocol bytes of the
        // peer's earlier connections cancel out. The headers its packets
        // are taken to have cost count too (libtorrent
        // `stat::download_rate`, stat.hpp:195 in v2.0.15: payload,
        // protocol and IP overhead).
        let relaxed = std::sync::atomic::Ordering::Relaxed;
        let protocol = counters.fetched_protocol_bytes.load(relaxed);
        let overhead = counters.ip_overhead_bytes.load(relaxed);
        self.received_rate
            .add_snapshot(moved.fetched + protocol + overhead, None, now);
    }

    /// The peer named its DHT node at `port` (BEP 5 PORT). Whether that is
    /// news ([`NamedDhtPorts::news`]).
    pub(crate) fn dht_node_named(&mut self, port: u16) -> bool {
        self.dht_ports.news(port)
    }

    /// A PEX message from the peer arrived at `now`. False when it is one
    /// more than [`PEX_FLOOD_MESSAGES`] in [`PEX_FLOOD_WINDOW`]: the peer
    /// floods us (libtorrent `ut_pex_peer_plugin::on_extended`,
    /// `too_frequent_pex`).
    pub fn pex_arrived(&mut self, now: Instant) -> bool {
        if self.pex_arrivals[0].is_some_and(|oldest| now - oldest < PEX_FLOOD_WINDOW) {
            return false;
        }
        self.pex_arrivals.rotate_left(1);
        self.pex_arrivals[PEX_FLOOD_MESSAGES - 1] = Some(now);
        true
    }

    /// A PEX message from the peer named `added` and dropped `dropped`
    /// (libtorrent `ut_pex_peer_plugin::on_extended`): the dropped go, then
    /// the added come while their family has room. Returns the added it had
    /// not named before, the ones that are news.
    pub fn pex_named(
        &mut self,
        added: impl Iterator<Item = PexPeerInfo>,
        dropped: impl Iterator<Item = SocketAddr>,
    ) -> Vec<PexPeerInfo> {
        for addr in dropped {
            self.pex_named.remove(&addr);
        }
        let mut v4 = self.pex_named.iter().filter(|a| a.is_ipv4()).count();
        let mut v6 = self.pex_named.len() - v4;
        added
            .filter(|peer| {
                let family = if peer.addr.is_ipv4() {
                    &mut v4
                } else {
                    &mut v6
                };
                let new = *family < MAX_PEX_PEERS && self.pex_named.insert(peer.addr);
                *family += usize::from(new);
                new
            })
            .collect()
    }

    /// What our PEX messages say of the peer: connected encrypted, a seed,
    /// connected over uTP, speaking the holepunch extension (libtorrent
    /// `ut_pex_plugin::tick`).
    pub fn advertised_pex_flags(&self) -> u8 {
        let mut flags = 0;
        if self.encryption.is_encrypted() {
            flags |= PEX_ENCRYPTION;
        }
        if self.seeder {
            flags |= PEX_SEED;
        }
        flags |= self.connection_kind.capabilities().pex_flag;
        if self.supports_holepunch {
            flags |= PEX_HOLEPUNCH;
        }
        flags
    }

    /// Whether the peer's PEX messages named `addr` and have not dropped it
    /// (libtorrent `ut_pex_peer_store::was_introduced_by`).
    pub fn was_introduced(&self, addr: SocketAddr) -> bool {
        self.pex_named.contains(&addr)
    }

    pub fn has_full_torrent(&self, total_pieces: usize) -> bool {
        self.held == total_pieces && self.bitfield.len() >= total_pieces
    }

    /// Whether the peer only uploads: it said so, or has every piece
    /// (libtorrent `peer_connection::upload_only`; Have All sets the
    /// bitfield, so `seeder` covers `m_have_all`).
    pub fn is_upload_only(&self) -> bool {
        self.upload_only || self.seeder
    }

    /// The peer said whether it only uploads (libtorrent
    /// `peer_connection::set_upload_only`).
    pub(crate) fn set_upload_only(&mut self, upload_only: bool) {
        self.upload_only = upload_only;
    }

    /// Whether the connection is of no use to either side: the peer only
    /// uploads, and we only upload too (`finished`) or want nothing it has
    /// (libtorrent `peer_connection::disconnect_if_redundant`).
    pub(crate) fn is_redundant(&self, finished: bool) -> bool {
        self.is_upload_only() && (finished || !self.interesting)
    }

    /// Whether we told the peer, super-seeding, that we have `piece`
    /// (libtorrent `peer_connection::super_seeded_piece`).
    pub(crate) fn is_super_seeded(&self, piece: ValidPieceIndex) -> bool {
        self.super_seeded.contains(&Some(piece))
    }

    /// The pieces we told the peer, super-seeding, that we have.
    pub(crate) fn super_seeded_pieces(&self) -> impl Iterator<Item = ValidPieceIndex> + '_ {
        self.super_seeded.iter().flatten().copied()
    }

    /// The peer's first message is in: its first pieces are handed now, if
    /// any are.
    pub(crate) fn first_pieces_known(&mut self) {
        self.pieces_known = true;
        self.first_pieces_pending = false;
    }

    /// The writer is about to read what we have for the bitfield the
    /// connection opens with: from now on the peer is told of each piece.
    pub(crate) fn open(&mut self) {
        self.opened = true;
    }

    /// Whether a HAVE tells the peer what the bitfield its connection opens
    /// with does not. Never for a web seed, which is sent neither.
    pub(crate) fn hears_haves(&self) -> bool {
        self.opened
    }

    /// The connection opened with the super-seed view: until its first
    /// pieces are handed, the peer is owed every piece when super-seeding
    /// ends.
    pub(crate) fn super_seed_shown(&mut self) {
        self.first_pieces_pending = !self.pieces_known;
    }

    /// Ends super-seeding for the peer, if it holds a piece it was handed
    /// or its first pieces are still to be handed: it holds none, and is
    /// sent what we have as a connection opens with it, every piece once
    /// super-seeding is off (libtorrent `peer_connection::superseed_piece`
    /// with no piece, which writes the bitfield again).
    pub(crate) fn end_super_seed(&mut self) {
        let pending = std::mem::replace(&mut self.first_pieces_pending, false);
        if self.super_seeded[0].is_none() && !pending {
            return;
        }
        self.super_seeded = [None; 2];
        self.tx.bitfield();
    }

    /// Tells the peer, super-seeding, that we have `new`, in place of
    /// `replace` when it holds that piece, else of the older piece it
    /// holds; with no `new`, super-seeding ends for it (libtorrent
    /// `peer_connection::superseed_piece`).
    pub(crate) fn hand_super_seed(
        &mut self,
        replace: Option<ValidPieceIndex>,
        new: Option<ValidPieceIndex>,
    ) {
        let Some(new) = new else {
            self.end_super_seed();
            return;
        };
        self.tx.answer(Answer::SuperSeed(new.get()));
        if replace.is_some() && self.super_seeded[0] == replace {
            self.super_seeded.swap(0, 1);
        }
        self.super_seeded = [Some(new), self.super_seeded[0]];
    }

    pub fn request_slots_changed(&self) -> Arc<Notify> {
        self.request_slots_changed.clone()
    }

    pub fn requested_inflight_count(&self) -> usize {
        self.inflight_requests.len()
    }

    /// What a read from the peer asks the download limits for: the bytes
    /// of the blocks requested of it and not yet received, with slack for
    /// their headers, or half again what it sends a round at its rate,
    /// whichever is more (libtorrent `peer_connection::wanted_transfer`,
    /// `m_outstanding_bytes + 30` against `download_rate * 3 / 2` over a
    /// tick). The rate is of all it sends, protocol and the headers of its
    /// packets too, so a peer that only asks us for blocks is read as fast
    /// as its requests come, not a request at a time. What is left of the
    /// frame being read is the reader's to add (`Quota::admit`; libtorrent's
    /// `packet_bytes_remaining() + 30`).
    pub fn download_wanted(&self) -> u64 {
        let outstanding: u64 = self
            .inflight_requests
            .iter()
            .map(|chunk| u64::from(chunk.size))
            .sum();
        let at_rate = u64::try_from(
            u128::from(self.received_rate.bps()) * 3 / 2 * crate::limits::ROUND.as_millis() / 1000,
        )
        .unwrap_or(u64::MAX);
        (outstanding + crate::peer_connection::WANTED_SLACK).max(at_rate)
    }

    /// Whether we asked the peer for `chunk` and wait for it still.
    pub fn has_inflight_request(&self, chunk: &ChunkInfo) -> bool {
        self.inflight_requests.contains(chunk)
    }

    /// The connection as it ends, for the session's counts.
    pub(crate) fn ending(
        &self,
        counters: &PeerCountersAtomic,
    ) -> crate::session_stats::swarm::LiveEnd {
        use crate::session_stats::swarm::{Direction, LiveEnd, PeerHad, UploadTaken};
        LiveEnd {
            transport: self.connection_kind,
            // Named for who opened it: `in` is a connection the peer made.
            direction: if self.outgoing {
                Direction::Out
            } else {
                Direction::In
            },
            had: if self.seeder {
                PeerHad::Seed
            } else if self.bitfield.any() {
                PeerHad::Partial
            } else {
                PeerHad::Nothing
            },
            took: UploadTaken::of(
                self.ever_interested,
                self.this_connection(counters).uploaded,
            ),
            lived: self.live_since.elapsed(),
        }
    }

    /// What moved over this connection, given the peer's `counters` over
    /// every connection to it (libtorrent `stat::total_payload_download`,
    /// `total_payload_upload`).
    pub(crate) fn this_connection(&self, counters: &PeerCountersAtomic) -> Transfer {
        Transfer::of(counters).since(self.at_live)
    }

    pub fn is_snubbed(&self) -> bool {
        self.snubbed
    }

    /// The peer went its request timeout without delivering a block. Its
    /// requests stay outstanding, and its slow start is over (libtorrent
    /// `peer_connection::snub_peer`).
    pub fn snub(&mut self) {
        self.snubbed = true;
        self.slow_start = None;
    }

    /// How many requests to keep outstanding to the peer, at most `max`
    /// (libtorrent `peer_connection::update_desired_queue_size`): one while
    /// it is snubbed; in slow start, one more than when it began for each
    /// block it delivered; after, the blocks it delivers in
    /// [`REQUEST_QUEUE_TIME`] at the pace it has delivered them. At least
    /// [`MIN_REQUEST_QUEUE`] while it is not snubbed.
    ///
    /// Over I2P, after slow start, the blocks it delivers in
    /// [`I2P_REQUEST_QUEUE_TIME`], and at least [`I2P_MIN_REQUEST_QUEUE`]: a
    /// sender whose buffer runs empty stops growing its stream's window
    /// (i2pd `libi2pd/Streaming.cpp:888`), so requests wait at the peer
    /// beyond those on the path.
    ///
    /// A peer may hold more: its queue may shrink under what was asked of it,
    /// and [`Self::is_owed_a_request`] goes past it.
    pub fn desired_queue_size(&self, max: usize) -> usize {
        if self.snubbed {
            return 1;
        }
        let (window, least) = if self.over_i2p() {
            (I2P_REQUEST_QUEUE_TIME, I2P_MIN_REQUEST_QUEUE)
        } else {
            (REQUEST_QUEUE_TIME, MIN_REQUEST_QUEUE)
        };
        match self.slow_start.and_then(|s| s.at(Instant::now())) {
            Some(slow_start) => slow_start.queue,
            None => self.block_time.blocks_in(window).unwrap_or(0),
        }
        .max(least)
        .min(max)
    }

    /// Whether the connection is an I2P stream, whose round trips run to
    /// seconds.
    fn over_i2p(&self) -> bool {
        match self.connection_kind {
            ConnectionKind::I2p => true,
            ConnectionKind::Tcp | ConnectionKind::Utp | ConnectionKind::Rtc => false,
        }
    }

    /// Whether the peer may hold another request, at most `max` in all: its
    /// queue is short of [`Self::desired_queue_size`], or it is owed one
    /// ([`Self::is_owed_a_request`]).
    pub fn can_hold_another_request(&self, max: usize) -> bool {
        self.requested_inflight_count() < self.desired_queue_size(max)
            || self.is_owed_a_request(max)
    }

    /// Whether the peer, its queue as long as we aim for, is to be sent one
    /// request more all the same: it unchokes us, we want pieces of it, and
    /// it was sent none for [`REQUEST_CADENCE`]. Never past `max` requests in
    /// all, and never while it is snubbed: a peer that delivers nothing takes
    /// no new piece.
    pub fn is_owed_a_request(&self, max: usize) -> bool {
        let outstanding = self.requested_inflight_count();
        !self.choked_by_peer
            && self.interesting
            && !self.snubbed
            && outstanding < max
            && self.last_request.elapsed() >= REQUEST_CADENCE
            && outstanding >= self.desired_queue_size(max)
    }

    pub fn add_inflight_request(&mut self, chunk: ChunkInfo) -> bool {
        let none_outstanding = self.inflight_requests.is_empty();
        let now = Instant::now();
        let added = self.inflight_requests.insert(chunk);
        if added {
            // A request sent restarts the piece timeout (libtorrent
            // `peer_connection::send_block_requests` sets `m_last_piece`).
            self.last_piece = now;
            self.last_request = now;
            if none_outstanding {
                // The wait for a block starts now, and the request timeout
                // with it (`m_requested`).
                self.waiting_since = now;
            }
            self.request_slots_changed.notify_waiters();
        }
        self.requests_changed();
        added
    }

    /// How long the peer may take to answer a request: over I2P a flat
    /// [`I2P_REQUEST_TIMEOUT`], otherwise the time between its blocks with
    /// four mean deviations added.
    pub fn request_timeout(&self) -> Duration {
        if self.over_i2p() {
            I2P_REQUEST_TIMEOUT
        } else {
            self.block_time.request_timeout()
        }
    }

    /// How long the peer may go without delivering a block or being sent a
    /// request: over I2P [`I2P_REQUEST_TIMEOUT`], otherwise [`PIECE_TIMEOUT`].
    fn piece_timeout(&self) -> Duration {
        if self.over_i2p() {
            I2P_REQUEST_TIMEOUT
        } else {
            PIECE_TIMEOUT
        }
    }

    /// When the requests outstanding to the peer time out: the peer has gone
    /// its request timeout without delivering a block, or its piece timeout
    /// without delivering one or being sent a request (libtorrent
    /// `peer_connection::second_tick`, which snubs on either). None while
    /// none are outstanding, and while its reads wait on the download limits:
    /// a peer is held to its timeouts only while it is read, and time spent
    /// waiting on the limits does not count against it (`second_tick` checks
    /// both only with `bw_network` set and download quota held). A wait for
    /// the storage's room is a wait of ours too, and does not count either
    /// (libtorrent stops reading a peer the disk is behind, `bw_disk`, and
    /// `second_tick` holds it to neither timeout then).
    pub fn request_deadline(&self) -> Option<Instant> {
        if self.waiting_for_download_quota || self.waiting_for_room {
            return None;
        }
        let read_from = |at: Instant| at.max(self.reads_resumed);
        (!self.inflight_requests.is_empty()).then(|| {
            (read_from(self.waiting_since) + self.request_timeout())
                .min(read_from(self.last_piece) + self.piece_timeout())
        })
    }

    /// The peer's reads wait on the download limits, or resume.
    pub fn set_waiting_for_download_quota(&mut self, waiting: bool) {
        self.waiting_for_download_quota = waiting;
        if !waiting {
            self.reads_resumed = Instant::now();
        }
        self.request_slots_changed.notify_waiters();
    }

    /// The peer's reads wait for the storage's room, or resume.
    pub fn set_waiting_for_room(&mut self, waiting: bool) {
        self.waiting_for_room = waiting;
        if !waiting {
            self.reads_resumed = Instant::now();
        }
        self.request_slots_changed.notify_waiters();
    }

    /// The peer delivered `chunk`. A block it was asked for, wanted still or
    /// cancelled late, is the block the wait was for: its time is sampled
    /// and the wait for the next starts now (libtorrent
    /// `peer_connection::incoming_piece`, `m_request_time.add_sample` and
    /// `m_requested` on both its paths). Only one still wanted, and within
    /// the request timeout, lifts a snub: a request still outstanding after
    /// a snub that is answered late leaves the peer snubbed (libtorrent
    /// `incoming_piece` unsnubs only within `request_timeout()`).
    pub fn remove_inflight_request(&mut self, chunk: &ChunkInfo) -> RemoveInflightRequestResult {
        let now = Instant::now();
        // Every block that arrives counts toward the peer's payload, and
        // grows its queue while slow start lasts (libtorrent
        // `peer_connection::incoming_piece`, before it asks whether the
        // block was requested).
        self.slow_start = self
            .slow_start
            .and_then(|s| s.at(now))
            .map(|s| s.delivered(chunk.size));
        let answer = if self.inflight_requests.remove(chunk) {
            self.requests_changed();
            RemoveInflightRequestResult::Expected
        } else {
            self.answer_to_no_request(chunk)
        };
        if matches!(answer, RemoveInflightRequestResult::Unexpected) {
            return answer;
        }
        let waited = now - self.waiting_since;
        if matches!(answer, RemoveInflightRequestResult::Expected)
            && waited < self.request_timeout()
        {
            self.snubbed = false;
        }
        self.block_time.add(waited);
        self.waiting_since = now;
        self.last_piece = now;
        self.request_slots_changed.notify_waiters();
        answer
    }

    /// The peer rejected a request for `chunk` (BEP 6). That answers the
    /// oldest request for the block it has not answered, so the outstanding
    /// one only when every one before it is. It says nothing of how fast the
    /// peer delivers.
    ///
    /// The peer will not serve the rejected piece now: the other requests
    /// for it are taken back too, and the piece is no longer one the peer
    /// lets us fetch while it chokes us, or, unchoked, one it suggests
    /// (libtorrent `peer_connection::incoming_reject_request`). A piece it
    /// rejects unchoked, and did not let us fetch choked, is one it refuses:
    /// it is not asked of it again until it announces it
    /// ([`Self::announced`]) or unchokes us ([`Self::forget_refusals`]), or
    /// nothing else can be asked of it ([`Self::refusal_to_retry`]). Choking
    /// us, it rejects whatever is pending, which says nothing of the piece.
    pub(crate) fn request_rejected(&mut self, chunk: &ChunkInfo) -> RejectedRequest {
        if self.withdrawn.answer_block(*chunk) {
            // It may be the last answer a retry waited for.
            self.request_slots_changed.notify_waiters();
            return RejectedRequest::Withdrawn;
        }
        if !self.inflight_requests.remove(chunk) {
            return if self.withdrawn.answer_any() {
                RejectedRequest::Withdrawn
            } else {
                RejectedRequest::NeverSent
            };
        }
        let piece = chunk.piece_index;
        let was_allowed = self.allowed_fast_from_peer.remove(piece);
        if !self.choked_by_peer {
            self.suggested.retain(|p| *p != piece);
            if !was_allowed {
                self.refused.insert(piece);
            }
        }
        let others = self.take_inflight_requests_for_piece(piece).len();
        self.requests_changed();
        self.request_slots_changed.notify_waiters();
        RejectedRequest::Outstanding { taken: 1 + others }
    }

    /// Whether the peer refuses `piece`.
    pub(crate) fn refuses(&self, piece: ValidPieceIndex) -> bool {
        self.refused.contains(piece)
    }

    /// The peer announced `piece`: it may be asked for it again. Whether it
    /// had refused it.
    pub(crate) fn announced(&mut self, piece: ValidPieceIndex) -> bool {
        self.refused.remove(piece)
    }

    /// The peer unchoked us, or announced all its pieces anew: it may be
    /// asked for any of them.
    pub(crate) fn forget_refusals(&mut self) {
        self.refused = RefusedPieces::default();
    }

    /// The refused piece to ask the peer for again, of those `may` accepts:
    /// the one it rejected longest ago. A peer may reject for a passing
    /// reason, a full request queue say, and be the only one with the piece.
    /// Asked only when nothing else can be asked of it, and once it answered
    /// every request for the pieces it refuses, so each round of requests
    /// waits for the answers to the last (libtorrent
    /// `peer_connection::incoming_reject_request` picks again once its
    /// request queue is empty and fewer than two requests are outstanding).
    pub(crate) fn refusal_to_retry(
        &self,
        may: impl Fn(ValidPieceIndex) -> bool,
    ) -> Option<ValidPieceIndex> {
        if !self.may_retry_refusal() {
            return None;
        }
        self.refused.oldest(may)
    }

    fn may_retry_refusal(&self) -> bool {
        self.refused.len() > 0
            && !self.choked_by_peer
            && self.inflight_requests.is_empty()
            && !self.withdrawn.any(|piece| self.refused.contains(piece))
    }

    /// What of the refusals a pick reads: how many there are, and whether
    /// one may be retried.
    pub(crate) fn refusals(&self) -> (usize, bool) {
        (self.refused.len(), self.may_retry_refusal())
    }

    /// The peer answered with `chunk`, for which no request is outstanding:
    /// late when we had stopped waiting for one, unexpected when we never
    /// sent it.
    fn answer_to_no_request(&mut self, chunk: &ChunkInfo) -> RemoveInflightRequestResult {
        // This may be any block, not only one taken back, but no more of
        // them than we took back.
        if self.withdrawn.answer(*chunk) {
            RemoveInflightRequestResult::LateCanceled
        } else {
            RemoveInflightRequestResult::Unexpected
        }
    }

    /// Stops waiting for `chunk`, which arrived from another peer it was
    /// asked of in the end game. The peer is told; a copy already on its
    /// way is let through as late (libtorrent `peer_connection::cancel_request`).
    pub fn cancel_inflight_request(&mut self, chunk: &ChunkInfo) {
        if self.inflight_requests.remove(chunk) {
            self.tx.cancel(wire_request(chunk));
            self.withdrawn.add(*chunk, self.fast);
            self.requests_changed();
            self.request_slots_changed.notify_waiters();
        }
    }

    pub fn cancel_inflight_requests_for_piece(&mut self, piece: ValidPieceIndex) {
        for request in self.take_inflight_requests_for_piece(piece) {
            self.tx.cancel(wire_request(&request));
        }
    }

    /// Stops waiting for the requests for blocks of `piece` outstanding to
    /// the peer and returns them, as [`Self::take_inflight_requests`].
    fn take_inflight_requests_for_piece(&mut self, piece: ValidPieceIndex) -> Vec<InflightRequest> {
        let taken: Vec<_> = self
            .inflight_requests
            .extract_if(|request| request.piece_index == piece)
            .collect();
        self.withdrew(&taken);
        taken
    }

    /// Stops waiting for every request outstanding to the peer and returns
    /// them. A block the peer already had on its way is let through as late.
    pub fn take_inflight_requests(&mut self) -> Vec<InflightRequest> {
        let taken: Vec<_> = self.inflight_requests.drain().collect();
        self.withdrew(&taken);
        taken
    }

    /// `taken` are outstanding no longer, and not answered.
    fn withdrew(&mut self, taken: &[InflightRequest]) {
        if taken.is_empty() {
            return;
        }
        for request in taken {
            self.withdrawn.add(*request, self.fast);
        }
        self.requests_changed();
        self.request_slots_changed.notify_waiters();
    }

    /// `inflight_requests` changed: the flag the connection's reader reads
    /// follows it.
    fn requests_changed(&self) {
        self.requests_outstanding.store(
            !self.inflight_requests.is_empty(),
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    /// Whether requests are outstanding to the peer, for its connection's
    /// reader to read without the peer map.
    pub(crate) fn requests_outstanding(&self) -> Arc<std::sync::atomic::AtomicBool> {
        self.requests_outstanding.clone()
    }

    /// Stops waiting for every request outstanding to the peer, and tells
    /// it so. A block the peer already had on its way is let through as
    /// late (libtorrent `peer_connection::cancel_all_requests`).
    pub fn cancel_all_requests(&mut self) {
        for request in self.take_inflight_requests() {
            self.tx.cancel(wire_request(&request));
        }
    }

    pub fn inflight_requests(&self) -> impl Iterator<Item = &InflightRequest> {
        self.inflight_requests.iter()
    }

    pub fn inflight_requests_debug(&self) -> impl std::fmt::Debug + '_ {
        &self.inflight_requests
    }

    /// The peer asked us for `chunk`, a block of a piece of `chunks_per_piece`
    /// blocks (libtorrent `peer_connection::incoming_request`). A block
    /// queued already stays queued once. Past [`MAX_ALLOWED_IN_REQUEST_QUEUE`]
    /// blocks queued and not yet handed to the writer, any other is refused;
    /// the blocks handed and not yet sent are not counted, so a peer may
    /// have that many more asked and unsent, at most a send watermark's
    /// worth (libtorrent likewise counts only `m_requests`). While we choke
    /// the peer only a block of a piece it may fetch is queued, until it has
    /// asked for three times the piece's blocks; any other is refused. A
    /// refused block gets a Reject on a fast connection. True when the block
    /// makes the peer to be given a turn with the upload scheduler
    /// ([`Self::wants_turn`]).
    pub fn queue_upload(
        &mut self,
        chunk: ChunkInfo,
        chunks_per_piece: u32,
    ) -> Result<bool, Refused> {
        if self.upload_queue.contains(&chunk) || self.upload.0.lock().handed.contains(&chunk) {
            return Err(Refused::Queued);
        }
        if self.upload_queue.len() >= MAX_ALLOWED_IN_REQUEST_QUEUE as usize {
            self.reject(&chunk);
            return Err(Refused::QueueFull);
        }
        let allowed = self
            .allowed_fast_to_peer
            .iter_mut()
            .flatten()
            .find(|(piece, _)| *piece == chunk.piece_index)
            .map(|(_, asked)| asked);
        match (self.choked_at, allowed) {
            (Some(_), Some(asked)) if *asked >= 3 * chunks_per_piece => {
                return Err(Refused::AllowedFastSpent);
            }
            (Some(choked_at), None) => {
                self.reject(&chunk);
                return Err(Refused::Choked(choked_at));
            }
            (_, Some(asked)) => *asked += 1,
            (None, None) => {}
        }
        self.upload_queue.push_back(chunk);
        self.last_upload = Instant::now();
        Ok(self.wants_turn())
    }

    /// What the peer's send buffer may hold unsent: the payload it took
    /// over the last [`RATE_WINDOW`], per second, times the watermark
    /// factor, within the low and high watermarks (libtorrent
    /// `peer_connection::fill_send_buffer`, which takes the last second's
    /// payload alone).
    fn send_buffer_watermark(&self) -> u64 {
        (self.upload_rate.bps() * SEND_BUFFER_WATERMARK_FACTOR / 100)
            .clamp(SEND_BUFFER_LOW_WATERMARK, SEND_BUFFER_WATERMARK)
    }

    /// Whether the writer has room under its watermark and the peer asked
    /// for a block: the upload scheduler owes the peer a turn.
    #[cfg(test)]
    pub(crate) fn ready_to_hand(&self) -> bool {
        !self.upload_queue.is_empty() && self.upload.0.lock().unsent < self.send_buffer_watermark()
    }

    /// The peer's send buffer, shared with its writer.
    pub(crate) fn upload_ledger(&self) -> Arc<UploadLedger> {
        self.upload.clone()
    }

    /// Whether the peer is to be given a turn with the upload scheduler:
    /// the writer has room under its watermark, the peer asked for a block,
    /// and it has none on its way. True once, until the turn is taken. The
    /// watermark follows the upload rate, so a peer can become ready with
    /// nothing happening to it; the next event that asks finds it so.
    pub(crate) fn wants_turn(&mut self) -> bool {
        let watermark = self.send_buffer_watermark();
        let mut ledger = self.upload.0.lock();
        ledger.watermark = watermark;
        ledger.queued = self.upload_queue.len();
        ledger.wants_turn()
    }

    /// The peer's turn with the upload scheduler: the blocks it asked for
    /// go to the writer, first asked first, until what the writer holds
    /// unsent reaches its watermark (libtorrent
    /// `peer_connection::fill_send_buffer`). How many were handed.
    pub(crate) fn hand_upload(&mut self) -> usize {
        let watermark = self.send_buffer_watermark();
        let mut ledger = self.upload.0.lock();
        ledger.turn_due = false;
        ledger.watermark = watermark;
        let was_empty = ledger.unsent == 0;
        let mut handed = 0;
        while ledger.unsent < watermark {
            let Some(chunk) = self.upload_queue.pop_front() else {
                break;
            };
            ledger.unsent += u64::from(chunk.size);
            ledger.handed.push_back(chunk);
            self.tx.upload(chunk);
            handed += 1;
        }
        // A span a Cancel or a Choke emptied is not counted: this one
        // starts over it.
        if was_empty && handed > 0 {
            ledger.busy_since = Some(Instant::now());
        }
        ledger.queued = self.upload_queue.len();
        handed
    }

    /// The handed `chunk` is off the writer's hands, sent or not served:
    /// its room in the send buffer is free (libtorrent
    /// `peer_connection::on_send_data`).
    #[cfg(test)]
    pub(crate) fn upload_done(&mut self, chunk: &ChunkInfo) {
        self.upload.0.lock().done(chunk);
    }

    /// Takes `chunk` off the blocks handed to the writer, if it is there,
    /// with its room in the send buffer.
    fn unhand(&mut self, chunk: &ChunkInfo) -> Option<ChunkInfo> {
        let mut ledger = self.upload.0.lock();
        let at = ledger.handed.iter().position(|handed| handed == chunk)?;
        let chunk = ledger.handed.remove(at)?;
        ledger.done(&chunk);
        Some(chunk)
    }

    /// The peer sent `request`, which we cannot serve: it is dropped, with a
    /// Reject on a fast connection; with `peer_chokes_us` when it chokes us.
    /// Every tenth while it is not interested and we choke it, it is told
    /// again that we do; past 300 so, while it does not choke us, it is to
    /// be disconnected: false then (libtorrent
    /// `peer_connection::incoming_request`).
    /// `reject` sends a fast peer its Reject.
    pub fn invalid_request(
        &mut self,
        request: Request,
        peer_chokes_us: bool,
        reject: impl FnOnce(Request),
    ) -> bool {
        if self.fast {
            reject(request);
        }
        self.invalid_requests = self.invalid_requests.saturating_add(1);
        if self.peer_interested || !self.is_choked() || !self.invalid_requests.is_multiple_of(10) {
            return true;
        }
        if self.invalid_requests > 300 && !peer_chokes_us {
            return false;
        }
        self.tx.answer(Answer::Choke);
        true
    }

    /// The peer suggests `piece`. The latest suggestion goes first, and the
    /// oldest is dropped past [`MAX_SUGGEST_PIECES`] (libtorrent
    /// `peer_connection::incoming_suggest`). A piece suggested again moves
    /// to the front.
    pub fn suggest(&mut self, piece: ValidPieceIndex) {
        self.suggested.retain(|p| *p != piece);
        self.suggested.truncate(MAX_SUGGEST_PIECES - 1);
        self.suggested.insert(0, piece);
    }

    /// Whether the peer may fetch `piece` while we choke it.
    fn allows_fast(&self, piece: ValidPieceIndex) -> bool {
        self.allowed_fast_to_peer
            .iter()
            .flatten()
            .any(|(allowed, _)| *allowed == piece)
    }

    /// The peer said it is interested. On a fast connection it is sent, the
    /// first time, the pieces it may fetch while we choke it: the allowed
    /// fast set less the pieces it has; none while we `super_seeding`, which
    /// shows only the pieces it hands out, nor to a peer that only uploads
    /// (libtorrent `bt_peer_connection::on_interested`,
    /// `peer_connection::send_allowed_set`). The peer at `ip` downloads the
    /// torrent `info_hash` of `lengths`.
    pub fn send_allowed_fast(
        &mut self,
        ip: IpAddr,
        info_hash: Id20,
        lengths: &Lengths,
        super_seeding: bool,
    ) {
        if !self.fast || self.allowed_fast_to_peer.is_some() {
            return;
        }
        let set: Vec<ValidPieceIndex> = if super_seeding || self.is_upload_only() {
            Vec::new()
        } else {
            allowed_fast_set(ip, info_hash, lengths.total_pieces(), ALLOWED_FAST_SET_SIZE)
                .into_iter()
                .filter_map(|piece| lengths.validate_piece_index(piece))
                .filter(|piece| self.bitfield.get(piece.get_usize()).is_none_or(|has| !*has))
                .collect()
        };
        for piece in &set {
            self.tx.answer(Answer::AllowedFast(piece.get()));
        }
        self.allowed_fast_to_peer = Some(set.into_iter().map(|piece| (piece, 0)).collect());
    }

    /// Whether we choke the peer.
    pub fn is_choked(&self) -> bool {
        self.choked_at.is_some()
    }

    /// When we last unchoked the peer; when the connection went live if we
    /// never did.
    pub fn last_unchoke(&self) -> Instant {
        self.last_unchoke
    }

    /// What we have uploaded to the peer since we last unchoked it, given
    /// that we have uploaded `uploaded` to it in all.
    pub fn uploaded_since_unchoke(&self, uploaded: u64) -> u64 {
        uploaded.saturating_sub(self.uploaded_at_unchoke)
    }

    /// Chokes the peer at `now`: a Choke goes out and every block it asked
    /// for and was not sent is dropped (BEP 3), each with a Reject on a fast
    /// connection, but for the blocks of the pieces it may fetch while choked
    /// (libtorrent `peer_connection::send_choke`). False when it was choked
    /// already.
    pub(crate) fn choke(&mut self, now: Instant) -> bool {
        if self.is_choked() {
            return false;
        }
        self.choked_at = Some(now);
        self.invalid_requests = 0;
        self.tx.answer(Answer::Choke);
        let upload = self.upload.clone();
        let mut ledger = upload.0.lock();
        let (kept, handed): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut ledger.handed)
            .into_iter()
            .partition(|chunk| self.allows_fast(chunk.piece_index));
        ledger.handed = kept;
        for chunk in &handed {
            ledger.done(chunk);
        }
        drop(ledger);
        let (kept, dropped): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut self.upload_queue)
            .into_iter()
            .partition(|chunk| self.allows_fast(chunk.piece_index));
        self.upload_queue = kept;
        for chunk in handed.into_iter().chain(dropped) {
            self.reject(&chunk);
        }
        true
    }

    /// Tells a fast peer we will not send the block `chunk`. A plain
    /// connection has no word for it (libtorrent
    /// `bt_peer_connection::write_reject_request`).
    fn reject(&self, chunk: &ChunkInfo) {
        self.reject_request(wire_request(chunk));
    }

    /// Tells a fast peer we will not answer `request`, as it named it.
    fn reject_request(&self, request: Request) {
        if self.fast {
            self.tx.answer(Answer::Reject(request));
        }
    }

    /// Unchokes the peer at `now`, when we have uploaded `uploaded` to it in
    /// all. False when it was unchoked already.
    pub(crate) fn unchoke(&mut self, now: Instant, uploaded: u64) -> bool {
        if !self.is_choked() {
            return false;
        }
        self.choked_at = None;
        self.last_unchoke = now;
        self.uploaded_at_unchoke = uploaded;
        self.tx.answer(Answer::Unchoke);
        true
    }

    /// Tells the peer again that we do not choke it.
    pub(crate) fn repeat_unchoke(&self) {
        self.tx.answer(Answer::Unchoke);
    }

    /// Ends the choker's round for the peer, whose totals are now `totals`,
    /// and starts the next. Returns what moved during the round that ended.
    pub(crate) fn end_round(&mut self, totals: Transfer) -> Transfer {
        let round = totals.since(self.round_start);
        self.round_start = totals;
        round
    }

    /// The peer cancelled its request for `chunk`. A block the writer took
    /// already stays sent; one queued or handed and not taken is dropped,
    /// with a Reject on a fast connection (libtorrent
    /// `peer_connection::incoming_cancel`).
    pub fn cancel_upload(&mut self, chunk: &ChunkInfo) {
        let handed = self.unhand(chunk);
        let queued = self.upload_queue.iter().position(|queued| queued == chunk);
        let queued = queued.and_then(|at| self.upload_queue.remove(at));
        if handed.or(queued).is_some() {
            self.reject(chunk);
        }
    }

    /// The writer takes the handed `chunk` to send it. False when a Cancel or
    /// a Choke dropped it first, and it is not sent. A block taken keeps its
    /// room in the send buffer until [it is done](Self::upload_done).
    #[cfg(test)]
    pub fn claim_upload(&mut self, chunk: &ChunkInfo) -> bool {
        self.upload.claim(chunk).0
    }

    /// The peer said at `now` whether it is interested
    /// (libtorrent `peer_connection::incoming_interested`,
    /// `incoming_not_interested`).
    pub(crate) fn peer_interest(&mut self, interested: bool, now: Instant) {
        if self.peer_interested && !interested {
            self.became_uninterested = now;
        }
        self.peer_interested = interested;
        self.ever_interested |= interested;
    }

    /// We want to download from the peer, or no longer do, at `now`. True
    /// when that changed, and the peer is to be told
    /// (libtorrent `peer_connection::send_interested`,
    /// `send_not_interested`).
    pub(crate) fn interest(&mut self, interesting: bool, now: Instant) -> bool {
        if self.interesting == interesting {
            return false;
        }
        if !interesting {
            self.became_uninteresting = now;
            // libtorrent `peer_connection::send_not_interested`.
            self.slow_start = None;
        }
        self.interesting = interesting;
        true
    }

    /// Whether we want to download from the peer, as we last told it.
    pub(crate) fn is_interesting(&self) -> bool {
        self.interesting
    }

    /// Since when the peer is not interested; None while it is.
    pub(crate) fn uninterested_since(&self) -> Option<Instant> {
        (!self.peer_interested).then_some(self.became_uninterested)
    }

    /// Whether the connection is idle enough at `now` to end, with
    /// `upload_only` when we only seed the torrent and `full` when
    /// connections run short (libtorrent `peer_connection::second_tick`).
    pub(crate) fn timed_out(
        &self,
        now: Instant,
        upload_only: bool,
        full: bool,
    ) -> Option<TimedOut> {
        let (unsent, taken) = {
            let ledger = self.upload.0.lock();
            (ledger.unsent, ledger.last_taken)
        };
        let served = self
            .last_unchoke
            .max(self.last_upload)
            .max(taken.unwrap_or(self.last_upload));
        if upload_only
            && self.peer_interested
            && !self.is_choked()
            && self.upload_queue.is_empty()
            && unsent == 0
            && now.saturating_duration_since(served) > NO_REQUEST_TIMEOUT
        {
            return Some(TimedOut::NoRequest);
        }
        let idle = |since: Instant| now.saturating_duration_since(since) > INACTIVITY_TIMEOUT;
        if full
            && !self.interesting
            && !self.peer_interested
            && idle(self.became_uninterested)
            && idle(self.became_uninteresting)
        {
            return Some(TimedOut::NoInterest);
        }
        None
    }
}

/// The request for `chunk` as it goes on the wire.
fn wire_request(chunk: &ChunkInfo) -> Request {
    Request {
        index: chunk.piece_index.get(),
        begin: chunk.offset,
        length: chunk.size,
    }
}

/// The request a Reject answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RejectedRequest {
    /// The one outstanding for the block: `taken` requests stopped being in
    /// flight, it and the others for its piece.
    Outstanding { taken: usize },
    /// One we had stopped waiting for.
    Withdrawn,
    /// None: we never asked for the block.
    NeverSent,
}

pub(crate) enum RemoveInflightRequestResult {
    Expected,
    LateCanceled,
    Unexpected,
}

/// How long the spans are that slow start compares over `kind`.
fn slow_start_span(kind: ConnectionKind) -> Duration {
    match kind {
        ConnectionKind::I2p => I2P_SLOW_START_SPAN,
        ConnectionKind::Tcp | ConnectionKind::Utp | ConnectionKind::Rtc => SLOW_START_SPAN,
    }
}

/// Slow start (libtorrent `peer_connection::m_slow_start`): the requests
/// outstanding to a peer grow by one with each block it delivers, from
/// [`INITIAL_REQUEST_QUEUE`], until a span's payload from it rises by no
/// more than [`SLOW_START_SLACK`] over the span before's. The spans are
/// the peer's own, counted from when its connection went live (libtorrent
/// `peer_connection::second_tick`): a second each, or
/// [`I2P_SLOW_START_SPAN`] over I2P.
#[derive(Debug, Clone, Copy)]
struct SlowStart {
    queue: usize,
    // How long each span is, in whole seconds.
    span: Duration,
    // When the span being counted began.
    since: Instant,
    // The payload the peer delivered in that span, and in the one before
    // (libtorrent `statistics::last_payload_downloaded`,
    // `peer_connection::m_downloaded_last_second`).
    this_span: u64,
    last_span: u64,
}

impl SlowStart {
    fn new(now: Instant, span: Duration) -> Self {
        Self {
            queue: INITIAL_REQUEST_QUEUE,
            span,
            since: now,
            this_span: 0,
            last_span: 0,
        }
    }

    /// Slow start as it stands at `now`, the spans ended since counted;
    /// None when one of them ended it: the peer had delivered payload the
    /// span before, and no more than [`SLOW_START_SLACK`] less than in it.
    fn at(self, now: Instant) -> Option<Self> {
        let mut s = self;
        while now >= s.since + s.span {
            if s.last_span > 0 && s.last_span + SLOW_START_SLACK >= s.this_span {
                return None;
            }
            if s.last_span == 0 && s.this_span == 0 {
                // No payload, nor any in the spans still to end: none of
                // them ends slow start.
                let elapsed = (now - s.since).as_secs();
                s.since += Duration::from_secs(elapsed - elapsed % s.span.as_secs());
                break;
            }
            s = Self {
                since: s.since + s.span,
                this_span: 0,
                last_span: s.this_span,
                ..s
            };
        }
        Some(s)
    }

    /// The peer delivered a block of `len` bytes: one more request for it.
    fn delivered(self, len: u32) -> Self {
        Self {
            queue: self.queue + 1,
            this_span: self.this_span + u64::from(len),
            ..self
        }
    }
}

/// How long a peer takes to deliver a block we wait on: a running mean, and
/// the mean distance of samples from it, over about the last
/// [`Self::SAMPLES`] blocks.
#[derive(Debug, Default)]
struct BlockTime {
    samples: u32,
    mean_secs: f64,
    deviation_secs: f64,
}

impl BlockTime {
    const SAMPLES: u32 = 20;
    /// The timeout before a peer's first block, and the longest one after.
    const MAX_TIMEOUT: Duration = Duration::from_secs(60);
    /// No timeout is shorter: below this, ordinary jitter would trip it.
    const MIN_TIMEOUT: Duration = Duration::from_secs(2);

    fn add(&mut self, sample: Duration) {
        let sample = sample.as_secs_f64();
        let deviation = (self.mean_secs - sample).abs();
        self.samples = (self.samples + 1).min(Self::SAMPLES);
        self.mean_secs += (sample - self.mean_secs) / f64::from(self.samples);
        if self.samples > 1 {
            self.deviation_secs += (deviation - self.deviation_secs) / f64::from(self.samples - 1);
        }
    }

    /// How long the peer may go without delivering a block it was asked for:
    /// 60 s until it has delivered one; then its mean block time with a fifth
    /// added after one block, and with four mean deviations added after more;
    /// never under 2 s or over 60 s.
    fn request_timeout(&self) -> Duration {
        let secs = match self.samples {
            0 => return Self::MAX_TIMEOUT,
            1 => self.mean_secs + self.mean_secs / 5.0,
            _ => self.mean_secs + 4.0 * self.deviation_secs,
        };
        Duration::from_secs_f64(secs).clamp(Self::MIN_TIMEOUT, Self::MAX_TIMEOUT)
    }

    /// How many blocks the peer delivers in `window` at its mean block time:
    /// its download rate over `window`, in blocks. None until it has
    /// delivered one.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    fn blocks_in(&self, window: Duration) -> Option<usize> {
        // A mean of zero is a rate past any bound: the cast saturates.
        (self.samples > 0).then(|| (window.as_secs_f64() / self.mean_secs) as usize)
    }
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, SocketAddr};
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::time::Instant;

    use super::super::peers::connect_order::{ConnectOrder, OurEndpoints};
    use super::{
        ConnectRank, INACTIVITY_TIMEOUT, Introduction, LivePeerState, Locality, NO_REQUEST_TIMEOUT,
        Peer, PeerHandle, PeerSourceFlag, PeerTx, SeedFlag, TimedOut, TransportRank, Trust,
        allowed_fast_set, stats,
    };
    use crate::{
        core::{
            hash_id::Id20,
            lengths::{ChunkInfo, Lengths},
        },
        peer_handle::BookKey,
        stream_connect::ConnectionKind,
    };

    // The flags our PEX messages give a peer, and where a peer that
    // connected to us listens, read off the kind's capabilities: for every
    // kind, seed, encryption and holepunch, what the match on uTP gave.
    #[test]
    fn the_kinds_capabilities_give_the_pex_flags_and_listen_address_the_utp_match_gave() {
        use crate::mse::Encryption;
        use crate::peer_protocol::extended::ut_pex::{
            PEX_ENCRYPTION, PEX_HOLEPUNCH, PEX_SEED, PEX_UTP,
        };

        let addr: std::net::SocketAddr = "192.0.2.7:6881".parse().unwrap();
        for &kind in ConnectionKind::ALL {
            let utp = matches!(kind, ConnectionKind::Utp);
            assert_eq!(
                super::listen_address(addr, kind),
                utp.then_some(addr),
                "{kind}"
            );
            for seeder in [false, true] {
                for encryption in [Encryption::None, Encryption::HeaderOnly, Encryption::Rc4] {
                    for holepunch in [false, true] {
                        let (tx, _rx) = PeerTx::channel();
                        let counters = stats::atomic::PeerStats::default().counters;
                        let mut live =
                            LivePeerState::new(Id20::default(), tx, kind, &counters, true);
                        live.seeder = seeder;
                        live.encryption = encryption;
                        live.supports_holepunch = holepunch;
                        let mut old = 0;
                        if encryption.is_encrypted() {
                            old |= PEX_ENCRYPTION;
                        }
                        if seeder {
                            old |= PEX_SEED;
                        }
                        if utp {
                            old |= PEX_UTP;
                        }
                        if holepunch {
                            old |= PEX_HOLEPUNCH;
                        }
                        assert_eq!(
                            live.advertised_pex_flags(),
                            old,
                            "{kind} seed {seeder} {encryption:?} holepunch {holepunch}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn the_latest_suggestion_goes_first_and_the_oldest_past_sixteen_is_dropped() {
        let lengths = Lengths::new(20 * 16384, 16384).unwrap();
        let piece = |i| lengths.validate_piece_index(i).unwrap();
        let (tx, _rx) = PeerTx::channel();
        let counters = stats::atomic::PeerStats::default().counters;
        let mut live =
            LivePeerState::new(Id20::default(), tx, ConnectionKind::Tcp, &counters, true);

        for i in 0..17 {
            live.suggest(piece(i));
        }
        let kept: Vec<_> = (1..17).rev().map(piece).collect();
        assert_eq!(live.suggested, kept);

        // Suggested again, a piece moves to the front, and none is dropped.
        live.suggest(piece(5));
        let mut moved = vec![piece(5)];
        moved.extend(kept.iter().copied().filter(|p| *p != piece(5)));
        assert_eq!(live.suggested, moved);
    }

    // libtorrent `peer_connection::request_timeout`: 60 s
    // (`settings_pack::request_timeout`) before the first block, then the
    // mean block time with a fifth, or with four mean deviations, between
    // 2 s and 60 s; and `second_tick` snubs too once no block has arrived
    // and no request gone out for 20 s (`settings_pack::piece_timeout`).
    #[tokio::test(start_paused = true)]
    async fn the_requests_time_out_at_the_request_timeout_or_twenty_seconds_without_a_block_or_request()
     {
        let lengths = Lengths::new(8 * 16384, 8 * 16384).unwrap();
        let piece = lengths.validate_piece_index(0).unwrap();
        let chunk = |i: u32| {
            lengths
                .chunk_info_from_received_data(piece, i * 16384, 16384)
                .unwrap()
        };
        let (tx, _rx) = PeerTx::channel();
        let counters = stats::atomic::PeerStats::default().counters;
        let fresh = || {
            LivePeerState::new(
                Id20::default(),
                tx.clone(),
                ConnectionKind::Tcp,
                &counters,
                true,
            )
        };
        let mut live = fresh();
        let secs = Duration::from_secs;
        assert_eq!(live.request_deadline(), None);

        // No block yet: the request timeout is a minute, the piece timeout
        // twenty seconds from the last request.
        live.add_inflight_request(chunk(0));
        let first = Instant::now();
        assert_eq!(live.request_timeout(), secs(60));
        assert_eq!(live.request_deadline(), Some(first + secs(20)));
        tokio::time::advance(secs(5)).await;
        live.add_inflight_request(chunk(1));
        assert_eq!(live.request_deadline(), Some(first + secs(25)));

        // Blocks at 10 s and then 30 s: a timeout past twenty seconds.
        tokio::time::advance(secs(5)).await;
        live.remove_inflight_request(&chunk(0));
        tokio::time::advance(secs(30)).await;
        live.add_inflight_request(chunk(2));
        live.remove_inflight_request(&chunk(1));
        let timeout = live.request_timeout();
        assert!(timeout > secs(20) && timeout <= secs(60), "{timeout:?}");
        assert_eq!(live.request_deadline(), Some(Instant::now() + secs(20)));

        // A block at once: the request timeout is the floor, under the
        // piece timeout.
        let mut live = fresh();
        live.add_inflight_request(chunk(0));
        live.remove_inflight_request(&chunk(0));
        live.add_inflight_request(chunk(1));
        assert_eq!(live.request_timeout(), secs(2));
        assert_eq!(live.request_deadline(), Some(Instant::now() + secs(2)));
    }

    // The watermark follows the upload rate, so a peer can become ready to
    // be handed more with nothing happening to it: the next word from its
    // writer finds it so and gives it its turn, once.
    #[tokio::test(start_paused = true)]
    async fn a_peer_the_rising_rate_made_ready_gets_its_turn_at_the_next_word() {
        let lengths = Lengths::new(64 * 16384, 64 * 16384).unwrap();
        let piece = lengths.validate_piece_index(0).unwrap();
        let chunk = |n: u32| {
            lengths
                .chunk_info_from_received_data(piece, n * 16384, 16384)
                .unwrap()
        };
        let (tx, _rx) = PeerTx::channel();
        let counters = stats::atomic::PeerStats::default().counters;
        let mut live =
            LivePeerState::new(Id20::default(), tx, ConnectionKind::Tcp, &counters, true);
        live.unchoke(Instant::now(), 0);
        for n in 0..32 {
            let wants = live.queue_upload(chunk(n), 64).ok().unwrap();
            assert_eq!(wants, n == 0);
        }
        let low = (super::SEND_BUFFER_LOW_WATERMARK / 16384) as usize;
        assert_eq!(live.hand_upload(), low);
        assert!(!live.wants_turn());

        // 1 MiB/s: the watermark rises to 1 MiB.
        let start = std::time::Instant::now();
        live.upload_rate.add_snapshot(0, None, start);
        live.upload_rate
            .add_snapshot(1 << 20, None, start + Duration::from_secs(1));
        assert!(live.ready_to_hand());
        assert!(live.claim_upload(&chunk(0)));
        assert!(live.wants_turn());
        assert!(!live.wants_turn());
        live.upload_done(&chunk(0));
        assert!(!live.wants_turn());
        assert_eq!(live.hand_upload(), 32 - low);
    }

    // The session's counts read a connection as it ends: who opened it,
    // what the peer held, what it took and how long it was live. The time
    // the send buffer held blocks is told when its last block is written.
    #[tokio::test(start_paused = true)]
    async fn an_ending_connection_tells_what_the_peer_held_and_took() {
        use crate::session_stats::swarm::{Direction, PeerHad, UploadTaken};
        use std::sync::atomic::Ordering;
        let secs = Duration::from_secs;

        let lengths = Lengths::new(64 * 16384, 64 * 16384).unwrap();
        let piece = lengths.validate_piece_index(0).unwrap();
        let chunk = |n: u32| {
            lengths
                .chunk_info_from_received_data(piece, n * 16384, 16384)
                .unwrap()
        };
        let (tx, _rx) = PeerTx::channel();
        let counters = stats::atomic::PeerStats::default().counters;
        // The peer was sent a block on an earlier connection: not this one's.
        counters.uploaded_bytes.store(16384, Ordering::Relaxed);
        let mut live =
            LivePeerState::new(Id20::default(), tx, ConnectionKind::Tcp, &counters, false);

        let end = live.ending(&counters);
        assert_eq!(end.direction, Direction::In);
        assert_eq!(end.had, PeerHad::Nothing);
        assert_eq!(end.took, UploadTaken::NotInterested);

        live.bitfield = super::empty_bitfield(1);
        live.peer_interest(true, Instant::now());
        live.peer_interest(false, Instant::now());
        assert_eq!(live.ending(&counters).took, UploadTaken::Unserved);
        assert_eq!(live.ending(&counters).had, PeerHad::Nothing);

        live.unchoke(Instant::now(), 0);
        for n in 0..2 {
            live.queue_upload(chunk(n), 64).ok().unwrap();
        }
        assert_eq!(live.hand_upload(), 2);
        tokio::time::advance(secs(3)).await;
        let upload = live.upload_ledger();
        assert!(upload.claim(&chunk(0)).0);
        assert_eq!(upload.done(&[chunk(0)]).1, None, "a block is still held");
        tokio::time::advance(secs(2)).await;
        assert!(upload.claim(&chunk(1)).0);
        assert_eq!(upload.done(&[chunk(1)]).1, Some(secs(5)));
        counters
            .uploaded_bytes
            .fetch_add(2 * 16384, Ordering::Relaxed);

        live.bitfield.set(0, true);
        live.seeder = true;
        let end = live.ending(&counters);
        assert_eq!(end.had, PeerHad::Seed);
        assert_eq!(end.took, UploadTaken::Blocks1To2);
        assert_eq!(end.lived, secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn an_unchoked_peer_of_a_seed_times_out_a_minute_after_it_was_last_served() {
        let lengths = Lengths::new(2 * 16384, 16384).unwrap();
        let chunk = lengths
            .chunk_info_from_received_data(lengths.validate_piece_index(0).unwrap(), 0, 16384)
            .unwrap();
        let (tx, _rx) = PeerTx::channel();
        let counters = stats::atomic::PeerStats::default().counters;
        let mut live =
            LivePeerState::new(Id20::default(), tx, ConnectionKind::Tcp, &counters, true);
        let start = Instant::now();
        let minute = start + NO_REQUEST_TIMEOUT;
        let past = |t: Instant| t + Duration::from_secs(1);

        // Not interested, or choked: never.
        assert_eq!(live.timed_out(past(minute), true, false), None);
        live.peer_interest(true, start);
        assert_eq!(live.timed_out(past(minute), true, false), None);

        // Unchoked a minute ago and asking for nothing, it times out while we
        // seed, and not while we still download.
        live.unchoke(start, 0);
        assert_eq!(live.timed_out(minute, true, false), None);
        let timed_out = Some(TimedOut::NoRequest);
        assert_eq!(live.timed_out(past(minute), true, false), timed_out);
        assert_eq!(live.timed_out(past(minute), false, false), None);

        // A block it asked for holds the connection until it is sent, and
        // the minute runs from then.
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(live.queue_upload(chunk, 1).is_ok());
        assert_eq!(live.timed_out(past(past(minute)), true, false), None);
        assert_eq!(live.hand_upload(), 1);
        assert_eq!(live.timed_out(past(past(minute)), true, false), None);
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(live.claim_upload(&chunk));
        let sent = Instant::now();
        // Taken by the writer and not yet sent, it still holds it.
        tokio::time::advance(Duration::from_secs(5)).await;
        assert_eq!(
            live.timed_out(past(sent + NO_REQUEST_TIMEOUT), true, false),
            None
        );
        live.upload_done(&chunk);
        assert_eq!(live.timed_out(sent + NO_REQUEST_TIMEOUT, true, false), None);
        assert_eq!(
            live.timed_out(past(sent + NO_REQUEST_TIMEOUT), true, false),
            timed_out
        );
    }

    #[tokio::test(start_paused = true)]
    async fn mutually_uninterested_peers_time_out_after_ten_minutes_when_slots_run_short() {
        let (tx, _rx) = PeerTx::channel();
        let counters = stats::atomic::PeerStats::default().counters;
        let mut live =
            LivePeerState::new(Id20::default(), tx, ConnectionKind::Tcp, &counters, true);
        let start = Instant::now();
        let secs = |s| start + Duration::from_secs(s);
        let ten = INACTIVITY_TIMEOUT.as_secs();
        let timed_out = Some(TimedOut::NoInterest);

        // From the start neither wants anything; ten minutes on, the
        // connection times out only while connections run short.
        assert_eq!(live.timed_out(secs(ten), false, true), None);
        assert_eq!(live.timed_out(secs(ten + 1), false, true), timed_out);
        assert_eq!(live.timed_out(secs(ten + 1), false, false), None);

        // We want something of the peer from minute one to minute two: the
        // ten minutes run from when we no longer do, and only a change is
        // told to the peer.
        assert!(live.interest(true, secs(60)));
        assert!(!live.interest(true, secs(90)));
        assert_eq!(live.timed_out(secs(ten + 1), false, true), None);
        assert!(live.interest(false, secs(120)));
        assert!(!live.interest(false, secs(150)));
        assert_eq!(live.timed_out(secs(120 + ten), false, true), None);
        assert_eq!(live.timed_out(secs(121 + ten), false, true), timed_out);

        // The peer wants something of us until minute three, and the ten
        // minutes run from when it no longer does.
        live.peer_interest(true, secs(150));
        assert_eq!(live.timed_out(secs(1000), false, true), None);
        live.peer_interest(false, secs(180));
        assert_eq!(live.timed_out(secs(180 + ten), false, true), None);
        assert_eq!(live.timed_out(secs(181 + ten), false, true), timed_out);
    }

    #[test]
    fn the_allowed_fast_set_is_bep_6s() {
        // BEP 6's own example.
        let ip: IpAddr = "80.4.4.200".parse().unwrap();
        let info_hash = Id20::new([0xaa; 20]);
        let seven = [1059, 431, 808, 1217, 287, 376, 1188];
        assert_eq!(allowed_fast_set(ip, info_hash, 1313, 7), seven);
        let mut nine = seven.to_vec();
        nine.extend([353, 508]);
        assert_eq!(allowed_fast_set(ip, info_hash, 1313, 9), nine);

        // The peers of one /24 get one set, and an IPv4-mapped address is
        // its IPv4 one.
        for same in ["80.4.4.1", "::ffff:80.4.4.200"] {
            let same: IpAddr = same.parse().unwrap();
            assert_eq!(allowed_fast_set(same, info_hash, 1313, 7), seven);
        }
        let other: IpAddr = "80.4.5.200".parse().unwrap();
        assert_ne!(allowed_fast_set(other, info_hash, 1313, 7), seven);

        // No fewer pieces than the set: every piece.
        assert_eq!(allowed_fast_set(ip, info_hash, 5, 5), [0, 1, 2, 3, 4]);
    }

    #[test]
    fn a_failed_piece_costs_two_points_and_a_passed_one_earns_one_within_bounds() {
        let mut trust = Trust::default();
        for _ in 0..20 {
            trust.piece_passed();
        }
        assert_eq!(trust.points(), Trust::MAX_POINTS);

        // From the ceiling, eight failures reach the floor and ban the peer
        // each time from then on.
        let mut banned = Vec::new();
        for _ in 0..9 {
            banned.push(trust.piece_failed(false));
        }
        assert_eq!(
            banned,
            [false, false, false, false, false, false, false, true, true]
        );
        assert_eq!(trust.points(), Trust::MIN_POINTS);
        assert_eq!(trust.hashfails(), 9);
    }

    #[test]
    fn a_new_peer_is_banned_at_its_fourth_failure_or_at_once_when_it_sent_the_whole_piece() {
        let mut trust = Trust::default();
        let banned: Vec<_> = (0..4).map(|_| trust.piece_failed(false)).collect();
        assert_eq!(banned, [false, false, false, true]);

        assert!(Trust::default().piece_failed(true));
    }

    #[test]
    fn a_failure_puts_the_peer_on_parole_until_a_piece_passes() {
        let mut trust = Trust::default();
        assert!(!trust.on_parole());
        trust.piece_failed(false);
        assert!(trust.on_parole());
        trust.piece_passed();
        assert!(!trust.on_parole());
        assert_eq!(trust.points(), -1);
    }

    #[test]
    fn hash_failures_stop_counting_at_255() {
        let mut trust = Trust::default();
        for _ in 0..300 {
            trust.piece_failed(false);
        }
        assert_eq!(trust.hashfails(), u8::MAX);
    }

    // A connection gone live now.
    fn live_now() -> LivePeerState {
        let (tx, _rx) = PeerTx::channel();
        let counters = stats::atomic::PeerStats::default().counters;
        LivePeerState::new(Id20::default(), tx, ConnectionKind::Tcp, &counters, true)
    }

    // Block `i` of a torrent of one piece of 64 blocks.
    fn block(i: u32) -> ChunkInfo {
        let lengths = Lengths::new(64 * 16384, 64 * 16384).unwrap();
        let piece = lengths.validate_piece_index(0).unwrap();
        lengths
            .chunk_info_from_received_data(piece, i * 16384, 16384)
            .unwrap()
    }

    // `live` is asked for `chunk`, which arrives `after` that.
    async fn deliver(live: &mut LivePeerState, chunk: ChunkInfo, after: Duration) {
        live.add_inflight_request(chunk);
        tokio::time::advance(after).await;
        live.remove_inflight_request(&chunk);
    }

    // libtorrent peer_connection::incoming_piece: in slow start each block
    // that arrives grows the queue by one, from four
    // (`m_desired_queue_size`); update_desired_queue_size holds it to the
    // most allowed.
    #[tokio::test(start_paused = true)]
    async fn in_slow_start_the_queue_grows_by_one_per_block() {
        let mut live = live_now();
        assert_eq!(live.desired_queue_size(500), 4);
        for i in 0..6 {
            deliver(&mut live, block(i), Duration::from_millis(100)).await;
            assert_eq!(live.desired_queue_size(500), 5 + i as usize);
        }
        assert_eq!(live.desired_queue_size(7), 7);
    }

    // libtorrent peer_connection::second_tick: slow start ends at the end of
    // a second whose payload rose by no more than 5000 bytes over the
    // second before's; update_desired_queue_size then sizes the queue to
    // what the peer delivers in request_queue_time, 3 s.
    #[tokio::test(start_paused = true)]
    async fn slow_start_ends_when_the_rate_stops_rising_and_the_queue_follows_three_seconds() {
        let mut live = live_now();
        let quarter = Duration::from_millis(250);
        // A block every quarter second: three in the first second, then four
        // in the second, a rise of a block; four again in the third.
        for i in 0..11 {
            deliver(&mut live, block(i), quarter).await;
        }
        assert_eq!(live.desired_queue_size(500), 4 + 11);
        tokio::time::advance(Duration::from_millis(249)).await;
        assert_eq!(live.desired_queue_size(500), 4 + 11);

        // The third second ends: twelve blocks in 3 s at a quarter second
        // each, and no more growth.
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(live.desired_queue_size(500), 12);
        deliver(&mut live, block(11), quarter).await;
        assert_eq!(live.desired_queue_size(500), 12);
    }

    // libtorrent peer_connection::wanted_transfer asks for half again what
    // the peer sends in a tick at `stat::download_rate`, which sums payload
    // and protocol (stat.hpp:195-200): a peer that sends only requests is
    // read at the rate they come, not a frame at a time.
    #[test]
    fn a_read_asks_for_what_the_peer_sends_protocol_too() {
        let live = live_now();
        let counters = stats::atomic::PeerStats::default().counters;
        let start = std::time::Instant::now();
        live.sample_rates(&counters, start);
        assert_eq!(live.download_wanted(), 30);

        // A megabyte of requests in a second: half again over a round of
        // half a second.
        counters
            .fetched_protocol_bytes
            .fetch_add(1_000_000, std::sync::atomic::Ordering::Relaxed);
        live.sample_rates(&counters, start + Duration::from_secs(1));
        assert_eq!(live.download_wanted(), 750_000);
    }

    // libtorrent `stat::download_rate` sums the IP overhead with payload and
    // protocol (stat.hpp:195 in v2.0.15), and `trancieve_ip_packet`
    // (stat.hpp:150) estimates it for every receive and send: a peer whose
    // requests come a small packet each is asked for the headers' worth too.
    #[test]
    fn a_read_asks_for_the_headers_of_the_peers_packets_too() {
        use crate::read_buf::{IP_HEADER, ip_packets};
        // A packet's worth or less is one packet; a byte more is two.
        assert_eq!(ip_packets(0), [1, 1]);
        assert_eq!(ip_packets(17), [1, 1]);
        assert_eq!(ip_packets(1440), [1, 1]);
        assert_eq!(ip_packets(1441), [1, 2]);
        assert_eq!(ip_packets(1460), [1, 2]);
        assert_eq!(ip_packets(1461), [2, 2]);
        assert_eq!(ip_packets(1 << 20), [719, 729]);
        assert_eq!(IP_HEADER, [40, 60]);

        let live = live_now();
        let counters = stats::atomic::PeerStats::default().counters;
        let relaxed = std::sync::atomic::Ordering::Relaxed;
        let start = std::time::Instant::now();
        live.sample_rates(&counters, start);
        // In a second, 10,000 requests of 17 bytes, a packet each over IPv4.
        counters.fetched_protocol_bytes.fetch_add(170_000, relaxed);
        counters.ip_overhead_bytes.fetch_add(400_000, relaxed);
        live.sample_rates(&counters, start + Duration::from_secs(1));
        assert_eq!(live.download_wanted(), 570_000 * 3 / 2 / 2);
    }

    // libtorrent snub_peer: a snub ends slow start and holds the queue to
    // one; incoming_piece lifts it, and the queue follows the 3 s rule.
    #[tokio::test(start_paused = true)]
    async fn a_snub_holds_the_queue_to_one_and_lifting_it_restores_the_rule() {
        let mut live = live_now();
        let quarter = Duration::from_millis(250);
        deliver(&mut live, block(0), quarter).await;
        assert_eq!(live.desired_queue_size(500), 5);

        live.add_inflight_request(block(1));
        tokio::time::advance(quarter).await;
        live.snub();
        assert_eq!(live.desired_queue_size(500), 1);
        tokio::time::advance(quarter).await;
        live.remove_inflight_request(&block(1));

        // Blocks of a quarter and half a second: 3 s holds eight.
        assert!(!live.is_snubbed());
        assert_eq!(live.desired_queue_size(500), 8);
    }

    // libtorrent send_not_interested ends slow start.
    #[tokio::test(start_paused = true)]
    async fn slow_start_ends_when_we_lose_interest() {
        let mut live = live_now();
        deliver(&mut live, block(0), Duration::from_millis(250)).await;
        live.interest(true, Instant::now());
        assert_eq!(live.desired_queue_size(500), 5);
        live.interest(false, Instant::now());
        assert_eq!(live.desired_queue_size(500), 12);
    }

    // A connection over `kind` gone live now, out of slow start.
    fn live_over(kind: ConnectionKind) -> LivePeerState {
        let (tx, _rx) = PeerTx::channel();
        let counters = stats::atomic::PeerStats::default().counters;
        let mut live = LivePeerState::new(Id20::default(), tx, kind, &counters, true);
        live.interest(true, Instant::now());
        live.interest(false, Instant::now());
        live
    }

    // A peer whose blocks arrive `latency` after they were asked for and no
    // sooner than `spacing` after the one before, kept asked for as many as
    // the desired queue for `max` allows.
    struct Path {
        latency: Duration,
        spacing: Duration,
        max: usize,
        due: std::collections::VecDeque<(Instant, ChunkInfo)>,
        last_due: Instant,
        sent: u32,
    }

    impl Path {
        fn new(latency: Duration, spacing: Duration, max: usize) -> Self {
            Self {
                latency,
                spacing,
                max,
                due: Default::default(),
                last_due: Instant::now(),
                sent: 0,
            }
        }

        // Asks for blocks up to the desired queue.
        fn top_up(&mut self, live: &mut LivePeerState) {
            while live.can_hold_another_request(self.max) {
                let chunk = wide_block(self.sent % 1024);
                self.sent += 1;
                assert!(live.add_inflight_request(chunk));
                let due = (Instant::now() + self.latency).max(self.last_due + self.spacing);
                self.last_due = due;
                self.due.push_back((due, chunk));
            }
        }

        // Tops up, then the next block arrives when due; the depth after it.
        async fn next(&mut self, live: &mut LivePeerState) -> usize {
            self.top_up(live);
            let (due, chunk) = self.due.pop_front().unwrap();
            tokio::time::advance(due - Instant::now()).await;
            live.remove_inflight_request(&chunk);
            live.desired_queue_size(self.max)
        }
    }

    // Block `i` of a torrent of one piece of 1024 blocks.
    fn wide_block(i: u32) -> ChunkInfo {
        let lengths = Lengths::new(1024 * 16384, 1024 * 16384).unwrap();
        let piece = lengths.validate_piece_index(0).unwrap();
        lengths
            .chunk_info_from_received_data(piece, i * 16384, 16384)
            .unwrap()
    }

    // Runs `path` for `blocks` blocks; after each, the depth is held to 13 s
    // of blocks at the peer's pace (or the floor of five) and to `max`. The
    // depths, oldest first.
    async fn run(path: &mut Path, live: &mut LivePeerState, blocks: usize) -> Vec<usize> {
        let mut depths = Vec::with_capacity(blocks);
        for _ in 0..blocks {
            let depth = path.next(live).await;
            let held = live
                .block_time
                .blocks_in(Duration::from_secs(13))
                .unwrap()
                .max(5)
                .min(path.max);
            assert!(depth <= held, "{depth} > {held}");
            depths.push(depth);
        }
        depths
    }

    // i2psnark PeerState.MIN_PIPELINE is 5. Over a 3.5 s path to a peer that
    // sends at once, 13 s of delivery is more than the path holds, and so the
    // queue reaches i2psnark's 12 requests (`reqq`) and stays.
    #[tokio::test(start_paused = true)]
    async fn over_i2p_the_queue_covers_a_paths_round_trip() {
        let mut live = live_over(ConnectionKind::I2p);
        assert_eq!(live.desired_queue_size(12), 5);
        let mut path = Path::new(Duration::from_millis(3500), Duration::ZERO, 12);
        let depths = run(&mut path, &mut live, 300).await;
        // The first round trips fill the path; from the fifth on the queue
        // stays full.
        assert!(depths[..50].contains(&12), "{depths:?}");
        assert!(depths[50..].iter().all(|&d| d == 12), "{depths:?}");
    }

    // A peer whose upload limits it, 20 blocks a second, behind a 3.5 s or
    // a 2 s path, with room for 500 requests: the queue grows to 13 s of
    // blocks, 260 at its pace. It holds there and never reaches 500.
    #[tokio::test(start_paused = true)]
    async fn over_i2p_a_peer_whose_upload_limits_it_holds_at_most_13_seconds_of_blocks() {
        for latency in [Duration::from_millis(3500), Duration::from_secs(2)] {
            let mut live = live_over(ConnectionKind::I2p);
            let mut path = Path::new(latency, Duration::from_millis(50), 500);
            let depths = run(&mut path, &mut live, 3000).await;
            assert!(depths.iter().all(|&d| d <= 260), "{latency:?}");
            let settled = &depths[2000..];
            let (low, high) = (
                *settled.iter().min().unwrap(),
                *settled.iter().max().unwrap(),
            );
            assert!(low >= 250 && high <= 260, "{latency:?}: {low}..{high}");
            assert_eq!(
                live.desired_queue_size(500),
                live.block_time
                    .blocks_in(Duration::from_secs(13))
                    .unwrap()
                    .min(500),
                "{latency:?}"
            );
        }
    }

    // A peer that delivers a block every half second, out of slow start, is
    // kept 13 s of blocks over I2P and 3 s over TCP. Over I2P the most
    // allowed still caps it, a snub still holds it to one, and a peer slow
    // enough still has five.
    #[tokio::test(start_paused = true)]
    async fn a_steady_peer_is_kept_13_seconds_of_blocks_over_i2p_and_3_over_tcp() {
        let half = Duration::from_millis(500);
        for (kind, queue) in [(ConnectionKind::I2p, 26), (ConnectionKind::Tcp, 6)] {
            let mut live = live_over(kind);
            for i in 0..60 {
                deliver(&mut live, block(i), half).await;
                assert_eq!(live.desired_queue_size(500), queue, "{kind:?} {i}");
            }
        }

        let mut live = live_over(ConnectionKind::I2p);
        deliver(&mut live, block(0), half).await;
        assert_eq!(live.desired_queue_size(20), 20);
        assert_eq!(live.desired_queue_size(3), 3);
        live.snub();
        assert_eq!(live.desired_queue_size(500), 1);

        let mut slow = live_over(ConnectionKind::I2p);
        deliver(&mut slow, block(0), Duration::from_secs(10)).await;
        assert_eq!(slow.desired_queue_size(500), 5);
    }

    // `blocks` blocks of `live`'s arrive together, `after` they were asked
    // for; the queue grows by one with each, from `queue`.
    async fn burst(
        live: &mut LivePeerState,
        blocks: std::ops::Range<u32>,
        after: Duration,
        queue: &mut usize,
    ) {
        for i in blocks.clone() {
            live.add_inflight_request(block(i));
        }
        tokio::time::advance(after).await;
        for i in blocks {
            live.remove_inflight_request(&block(i));
            *queue += 1;
            assert_eq!(live.desired_queue_size(500), *queue, "block {i}");
        }
    }

    // Over a round trip of 1.5 s a peer's blocks arrive together, more in
    // each burst: the seconds between bursts, empty, do not end slow start.
    // Slow start counts in spans of 5 s there, and ends with the first that
    // brings no more than the one before.
    #[tokio::test(start_paused = true)]
    async fn over_i2p_slow_start_outlasts_the_gaps_between_bursts() {
        let (tx, _rx) = PeerTx::channel();
        let counters = stats::atomic::PeerStats::default().counters;
        let mut live =
            LivePeerState::new(Id20::default(), tx, ConnectionKind::I2p, &counters, true);
        let round_trip = Duration::from_millis(1500);
        let mut queue = 4;
        // At 1.5, 3 and 4.5 s: twelve blocks in the first span.
        burst(&mut live, 0..3, round_trip, &mut queue).await;
        burst(&mut live, 3..7, round_trip, &mut queue).await;
        burst(&mut live, 7..12, round_trip, &mut queue).await;
        assert_eq!(queue, 4 + 12);
        // At 6, 7.5 and 9 s: twelve in the second, no more than the first.
        burst(&mut live, 12..16, round_trip, &mut queue).await;
        burst(&mut live, 16..20, round_trip, &mut queue).await;
        burst(&mut live, 20..24, round_trip, &mut queue).await;
        tokio::time::advance(Duration::from_millis(999)).await;
        assert_eq!(live.desired_queue_size(500), 4 + 24);

        // The second span ends at 10 s, and slow start with it: the queue is
        // 13 s of blocks.
        tokio::time::advance(Duration::from_millis(1)).await;
        let paced = live.block_time.blocks_in(Duration::from_secs(13)).unwrap();
        assert_ne!(paced, 4 + 24);
        assert_eq!(live.desired_queue_size(500), paced);
        assert!(live.slow_start.unwrap().at(Instant::now()).is_none());
    }

    // A peer over I2P at a steady 3.5 s round trip, held to i2psnark's 12
    // requests (`reqq`), delivers a block every 50 ms: the time between
    // blocks alone would time it out in about 2 s. Over I2P its request and
    // piece timeouts are 60 s, so a 2.5 s gap neither times it out nor leaves
    // it snubbed.
    #[tokio::test(start_paused = true)]
    async fn over_i2p_a_peer_is_not_timed_out_by_a_gap_shorter_than_its_round_trip() {
        let mut live = live_over(ConnectionKind::I2p);
        let mut path = Path::new(Duration::from_millis(3500), Duration::from_millis(50), 12);
        for _ in 0..100 {
            path.next(&mut live).await;
        }
        assert!(live.block_time.request_timeout() < Duration::from_millis(2500));
        assert_eq!(live.request_timeout(), Duration::from_secs(60));

        path.top_up(&mut live);
        tokio::time::advance(Duration::from_millis(2500)).await;
        assert!(live.request_deadline().unwrap() > Instant::now());
        let (_, chunk) = path.due.pop_front().unwrap();
        live.remove_inflight_request(&chunk);
        assert!(!live.is_snubbed());
        assert_eq!(live.desired_queue_size(12), 12);
    }

    // A peer over I2P that delivers a burst and then nothing for 30 s, with
    // its queue full so no request goes out, is not due: neither its request
    // timeout nor its piece timeout has run, and it keeps its depth. Silent
    // for 61 s it is due, at 60 s after its last block.
    #[tokio::test(start_paused = true)]
    async fn over_i2p_a_peer_silent_under_a_minute_is_not_timed_out() {
        let mut live = live_over(ConnectionKind::I2p);
        let mut path = Path::new(Duration::from_millis(3500), Duration::from_millis(50), 12);
        for _ in 0..100 {
            path.next(&mut live).await;
        }
        path.top_up(&mut live);
        let last_block = Instant::now();
        let depth = live.desired_queue_size(12);
        assert_eq!(depth, 12);

        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(live.request_deadline().unwrap() > Instant::now());
        assert!(!live.can_hold_another_request(12));
        assert_eq!(live.desired_queue_size(12), depth);
        assert!(!live.is_snubbed());

        tokio::time::advance(Duration::from_secs(31)).await;
        assert_eq!(
            live.request_deadline(),
            Some(last_block + Duration::from_secs(60))
        );
        assert!(live.request_deadline().unwrap() <= Instant::now());
    }

    // Off I2P the queue and the timeout follow libtorrent's rules alone:
    // the blocks delivered in 3 s, at least two, and the time between
    // blocks with four mean deviations, between 2 s and 60 s. The same
    // seeded gaps give the same queue and timeout as those rules worked
    // out beside it.
    #[tokio::test(start_paused = true)]
    async fn off_i2p_the_queue_and_timeout_follow_the_time_between_blocks_alone() {
        for kind in [
            ConnectionKind::Tcp,
            ConnectionKind::Utp,
            ConnectionKind::Rtc,
        ] {
            let mut live = live_over(kind);
            let mut expected = super::BlockTime::default();
            let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
            let mut next_gap = || {
                seed = seed
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                Duration::from_millis(20 + (seed >> 33) % 4000)
            };
            for i in 0..200 {
                let gap = next_gap();
                // Two outstanding, the oldest answered after `gap`.
                live.add_inflight_request(block(i % 64));
                live.add_inflight_request(block((i + 1) % 64));
                tokio::time::advance(gap).await;
                live.remove_inflight_request(&block(i % 64));
                live.remove_inflight_request(&block((i + 1) % 64));
                expected.add(gap);
                expected.add(Duration::ZERO);
                for max in [3, 12, 500] {
                    let depth = expected
                        .blocks_in(Duration::from_secs(3))
                        .unwrap_or(0)
                        .max(2)
                        .min(max);
                    assert_eq!(live.desired_queue_size(max), depth, "{kind:?} {i}");
                }
                assert_eq!(
                    live.request_timeout(),
                    expected.request_timeout(),
                    "{kind:?} {i}"
                );
            }
            // With a request outstanding, the deadline is the earlier of
            // the request timeout and libtorrent's 20 s piece timeout.
            live.add_inflight_request(block(0));
            let now = Instant::now();
            assert_eq!(
                live.request_deadline(),
                Some(now + expected.request_timeout().min(Duration::from_secs(20))),
                "{kind:?}"
            );
        }
    }

    fn ranked(addr: PeerHandle, facts: impl FnOnce(&mut Peer)) -> Peer {
        let mut peer = Peer::not_connected(addr, addr.dial_addr(), PeerSourceFlag::Tracker.into());
        facts(&mut peer);
        peer
    }

    fn on_i2p(index: u32) -> PeerHandle {
        PeerHandle::I2p(BookKey::new(index, 0))
    }

    // Each key of the rank decides between two peers the keys before it
    // leave equal, whatever the keys after it say.
    #[test]
    fn each_key_of_the_connect_rank_counts_before_those_after_it() {
        let start = Instant::now();
        let order = ConnectOrder::new(start, Arc::new(OurEndpoints::default)).now();
        let base = ranked(
            "203.0.113.9:6881".parse::<SocketAddr>().unwrap().into(),
            |_| (),
        );
        let base = base.connect_rank(&order, true);
        assert!(matches!(
            base,
            ConnectRank {
                introduction: Introduction::None,
                locality: Locality::Remote,
                seed: SeedFlag::Unflagged,
                transport: TransportRank::Priority(_),
                ..
            }
        ));
        // From the last key to the first, each step worse than the rank
        // before it, with every later key at its best.
        let best = ConnectRank {
            introduction: Introduction::Holepunch,
            failures: 0,
            locality: Locality::Local,
            last_close: 0,
            seed: SeedFlag::Unflagged,
            source: u8::MAX,
            transport: TransportRank::Priority(u32::MAX),
        };
        let steps = [
            best,
            ConnectRank {
                transport: TransportRank::Priority(1),
                ..best
            },
            ConnectRank { source: 32, ..best },
            ConnectRank {
                seed: SeedFlag::Flagged,
                ..best
            },
            ConnectRank {
                last_close: 1,
                ..best
            },
            ConnectRank {
                locality: Locality::Remote,
                ..best
            },
            ConnectRank {
                failures: 1,
                ..best
            },
            ConnectRank {
                introduction: Introduction::None,
                ..best
            },
        ];
        assert!(steps.is_sorted_by(|a, b| a < b));
    }

    // A key that does not apply neither prefers a peer nor holds it back.
    #[test]
    fn a_key_that_does_not_apply_stands_with_the_peers_it_says_nothing_for() {
        let plain = ConnectRank {
            introduction: Introduction::None,
            failures: 1,
            locality: Locality::Remote,
            last_close: 7,
            seed: SeedFlag::Unflagged,
            source: 32,
            transport: TransportRank::Priority(0),
        };
        let hostless = ConnectRank {
            introduction: Introduction::DoesNotApply,
            locality: Locality::DoesNotApply,
            seed: SeedFlag::DoesNotApply,
            transport: TransportRank::DoesNotApply,
            ..plain
        };
        assert_eq!(hostless, plain);
        for ahead in [
            ConnectRank {
                introduction: Introduction::Holepunch,
                ..plain
            },
            ConnectRank {
                locality: Locality::Local,
                ..plain
            },
            ConnectRank {
                transport: TransportRank::Priority(1),
                ..plain
            },
        ] {
            assert!(ahead < hostless);
        }
        let flagged = ConnectRank {
            seed: SeedFlag::Flagged,
            ..plain
        };
        assert!(hostless < flagged);
    }

    // A peer on I2P is ranked by its failures, its last close and who named
    // it, and by none of the keys an IP address or a PEX flag gives.
    #[test]
    fn a_peer_on_i2p_is_ranked_by_failures_last_close_and_source() {
        let start = Instant::now();
        let order = ConnectOrder::new(start, Arc::new(OurEndpoints::default)).now();
        let rank = |peer: &Peer| peer.connect_rank(&order, true);
        let fresh = ranked(on_i2p(0), |_| ());
        assert!(matches!(
            rank(&fresh),
            ConnectRank {
                introduction: Introduction::DoesNotApply,
                failures: 0,
                locality: Locality::DoesNotApply,
                last_close: 0,
                seed: SeedFlag::DoesNotApply,
                source: 32,
                transport: TransportRank::DoesNotApply,
            }
        ));
        let gossiped = ranked(on_i2p(1), |p| p.sources = PeerSourceFlag::Pex.into());
        let closed = ranked(on_i2p(2), |p| p.last_connected = Some(start));
        let failed = ranked(on_i2p(3), |p| p.failcount = 1);
        let order = [&fresh, &gossiped, &closed, &failed].map(rank);
        assert!(order.is_sorted_by(|a, b| a < b), "{order:?}");
    }
}
