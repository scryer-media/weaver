// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::{
    collections::{HashMap, HashSet},
    net::SocketAddr,
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    time::Duration,
};

use crate::bencode::from_bytes_limited;
use crate::buffers::{ByteBuf, ByteBufOwned};
use crate::core::{
    constants::CHUNK_SIZE,
    hash_id::{Id20, InfoHashes},
    lengths::ChunkInfo,
    torrent_metainfo::{MAX_TORRENT_TOKENS, TorrentMetaV1Info},
};
use crate::peer_protocol::{
    Handshake, Message,
    extended::{
        ExtendedMessage,
        handshake::ExtendedHandshake,
        ut_metadata::{UtMetadata, UtMetadataData},
    },
};
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;
use tracing::trace;

use crate::peer_handle::PeerHandle;
use crate::{
    connection_slots::ConnectionSlot,
    dht::{Dht, NamedDhtPorts},
    peer_connection::{
        Answer, AnswerBacklog, DEFAULT_HANDSHAKE_TIMEOUT, HandOver, HandedOver, PeerConnection,
        PeerConnectionHandler, PeerConnectionOptions, PeerTx,
    },
    session::CheckedIncomingConnection,
    session::FetchPhase,
    session_stats::swarm::{
        self, ByteKind, ClosePhase, CloseReason, Direction, MessageKind, SwarmStats, Transport,
    },
    spawn_utils::BlockingSpawner,
    stream_connect::{ConnectionKind, StreamConnector},
    torrent_state::live::peers::PeerStates,
};

mod keep_alive;
#[cfg(test)]
pub(crate) use keep_alive::keepalives_by_thread;
pub(crate) use keep_alive::{KeptWhileChecking, NotKept};

/// Metadata that passed its hash check, decoded as an info dict of at most
/// [`MAX_TORRENT_TOKENS`] tokens (libtorrent `torrent::set_metadata` reads it
/// within `settings_pack::metadata_token_limit`, torrent.cpp:7933, v2.0.15).
fn decode_info(
    buf: Bytes,
) -> Result<(TorrentMetaV1Info<ByteBufOwned>, ByteBufOwned), crate::bencode::DeserializeError> {
    from_bytes_limited::<TorrentMetaV1Info<ByteBuf>>(&buf, MAX_TORRENT_TOKENS)
        .map(|i| {
            use crate::clone_to_owned::CloneToOwned;
            i.clone_to_owned(Some(&buf))
        })
        .map_err(|e| {
            trace!("error deserializing TorrentMetaV1Info: {e:#}");
            e.into_kind()
        })
        .map(|i| (i, ByteBufOwned(buf)))
}

/// Fetches metadata from the peer at `addr`, one of `peers`, which says
/// which handshake the connection tries and hears which one completed, as
/// the torrent's own connections do (libtorrent: metadata comes over the
/// torrent's ordinary connections, so `torrent_peer::pe_support` applies).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_metainfo_from_peer(
    addr: PeerHandle,
    peers: Arc<PeerStates>,
    peer_id: Id20,
    fetch: Arc<MetadataFetch>,
    peer_connection_options: Option<PeerConnectionOptions>,
    spawner: BlockingSpawner,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
    slot: ConnectionSlot,
) -> anyhow::Result<Fetched> {
    let info_hashes = fetch.info_hashes;
    read_metainfo_over(
        addr,
        peers,
        peer_id,
        fetch,
        info_hashes,
        peer_connection_options,
        spawner,
        connector,
        client_name_and_version,
        None,
        false,
        slot,
    )
    .await
}

/// Fetches metadata over `incoming`, a connection the peer opened to us
/// and the session checked, as [`read_metainfo_from_peer`] does over one we
/// open (libtorrent: a peer that connects to a torrent with no metadata yet
/// is one of its connections, and its metadata may come over it).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_metainfo_from_incoming(
    incoming: CheckedIncomingConnection,
    peers: Arc<PeerStates>,
    peer_id: Id20,
    fetch: Arc<MetadataFetch>,
    peer_connection_options: Option<PeerConnectionOptions>,
    spawner: BlockingSpawner,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
    slot: ConnectionSlot,
) -> anyhow::Result<Fetched> {
    let info_hashes = fetch.info_hashes;
    read_metainfo_over(
        incoming.peer,
        peers,
        peer_id,
        fetch,
        info_hashes,
        peer_connection_options,
        spawner,
        connector,
        client_name_and_version,
        Some(incoming),
        false,
        slot,
    )
    .await
}

/// [`read_metainfo_from_incoming`] once `fetch` has its metadata: the
/// connection is answered with the handshakes a fetch's connection gives,
/// and kept as soon as the peer's handshake is in, as a fetch's connections
/// are kept as it ends (libtorrent: a torrent whose metadata is in takes a
/// peer that connects to it). It answers to every one of `info_hashes`,
/// the metadata's: a hybrid's magnet that named one of its hashes is
/// greeted by the other once its add's claim holds it.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn keep_incoming_after(
    incoming: CheckedIncomingConnection,
    peers: Arc<PeerStates>,
    peer_id: Id20,
    fetch: Arc<MetadataFetch>,
    info_hashes: InfoHashes,
    peer_connection_options: Option<PeerConnectionOptions>,
    spawner: BlockingSpawner,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
    slot: ConnectionSlot,
) -> anyhow::Result<Fetched> {
    read_metainfo_over(
        incoming.peer,
        peers,
        peer_id,
        fetch,
        info_hashes,
        peer_connection_options,
        spawner,
        connector,
        client_name_and_version,
        Some(incoming),
        true,
        slot,
    )
    .await
}

/// How a connection of a metadata fetch ended without an error.
pub(crate) enum Fetched<T = TorrentAndInfoBytes, P = KeptConnection> {
    /// The metadata came over it, and the connection is kept when it could
    /// be handed over.
    Metadata(T, Option<P>),
    /// The metadata came over another connection, and this one is kept.
    Kept(P),
    /// The fetch ended as the connection was still opening: it goes on, and
    /// ends as the rest of it says once its handshakes are done.
    Opening(futures::future::BoxFuture<'static, anyhow::Result<Fetched<T, P>>>),
    /// The connection could not be handed over, or the fetch ended before
    /// it began: its peer is dialled again.
    LetGo,
    /// Closed to make room for another peer while the fetch held all the
    /// connections it may ([`MetadataFetch::make_room`]): no failure.
    Evicted,
}

impl<T, P> Fetched<T, P> {
    /// The same end, its connection kept as `f` makes it.
    pub(crate) fn map_kept<Q>(self, f: impl FnOnce(P) -> Q + Send + 'static) -> Fetched<T, Q>
    where
        T: Send + 'static,
        P: Send + 'static,
        Q: Send + 'static,
    {
        match self {
            Self::Metadata(metadata, kept) => Fetched::Metadata(metadata, kept.map(f)),
            Self::Kept(kept) => Fetched::Kept(f(kept)),
            Self::Opening(opening) => Fetched::Opening(Box::pin(async move {
                opening.await.map(|fetched| fetched.map_kept(f))
            })),
            Self::LetGo => Fetched::LetGo,
            Self::Evicted => Fetched::Evicted,
        }
    }
}

/// A connection the fetch hands to the torrent once the metadata is in,
/// with its place under the session's cap, and the thread its stream runs
/// on.
pub(crate) struct KeptConnection {
    pub handed: HandedOver,
    pub slot: ConnectionSlot,
    pub home: Option<tokio::runtime::Handle>,
    // Counts the connection's end in the session's counts unless the
    // torrent takes it, which counts its end itself.
    closing: Closing,
}

impl KeptConnection {
    /// What carries the connection: as its handshake said, else the kind
    /// its peer's address is reached over.
    pub(crate) fn kind(&self) -> crate::stream_connect::ConnectionKind {
        use crate::stream_connect::ConnectionKind;
        self.closing
            .transport()
            .unwrap_or(match self.handed.checked.peer.network() {
                Some(crate::peer_handle::Network::I2p) => ConnectionKind::I2p,
                Some(crate::peer_handle::Network::Rtc) => ConnectionKind::Rtc,
                _ => ConnectionKind::Tcp,
            })
    }

    /// The connection, and what counts its end.
    pub(crate) fn into_parts(
        self,
    ) -> (
        HandedOver,
        ConnectionSlot,
        Option<tokio::runtime::Handle>,
        KeptEnd,
    ) {
        (self.handed, self.slot, self.home, KeptEnd(self.closing))
    }
}

/// Counts a kept connection's end in the session's counts as it is
/// dropped, unless the torrent took the connection, which counts its end
/// itself.
pub(crate) struct KeptEnd(Closing);

impl KeptEnd {
    /// The torrent took the connection.
    pub(crate) fn taken(mut self) {
        self.0.kept = true;
    }

    /// The torrent refused the connection, which closes as one it does not
    /// allow.
    pub(crate) fn refused(mut self) {
        self.0.reason = CloseReason::NotAllowed;
    }
}

impl std::fmt::Debug for KeptConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeptConnection")
            .field("peer", &self.handed.checked.peer)
            .field("resumed", &self.handed.resumed)
            .finish_non_exhaustive()
    }
}

/// The connection to `addr`: one we open, or `incoming`, one the peer
/// opened. Once the metadata is in, over it or another, the connection is
/// handed over whole, to be the torrent's own (libtorrent
/// `torrent::set_metadata` keeps every connection, and `torrent::init`
/// initializes each). With the metadata `in_hand` before it began, the
/// connection is handed over once the peer's handshake is in. The
/// connection answers to `info_hashes`.
#[allow(clippy::too_many_arguments)]
async fn read_metainfo_over(
    addr: PeerHandle,
    peers: Arc<PeerStates>,
    peer_id: Id20,
    fetch: Arc<MetadataFetch>,
    info_hashes: InfoHashes,
    peer_connection_options: Option<PeerConnectionOptions>,
    spawner: BlockingSpawner,
    connector: Arc<StreamConnector>,
    client_name_and_version: String,
    incoming: Option<CheckedIncomingConnection>,
    in_hand: bool,
    // Its place under the session's cap, held from its first byte.
    slot: ConnectionSlot,
) -> anyhow::Result<Fetched> {
    let (result_tx, mut result_rx) = tokio::sync::oneshot::channel::<
        Result<(TorrentMetaV1Info<ByteBufOwned>, ByteBufOwned), crate::bencode::DeserializeError>,
    >();
    let (writer_tx, writer_rx) = PeerTx::channel();
    let requests = Arc::new(Requests::new(peer_connection_options.as_ref().map_or(
        DEFAULT_HANDSHAKE_TIMEOUT,
        PeerConnectionOptions::handshake_timeout,
    )));
    let request_tx = writer_tx.clone();
    let transport = Arc::new(AtomicU8::new(0));
    let mut closing = Closing {
        swarm: fetch.swarm.clone(),
        transport: transport.clone(),
        reason: CloseReason::Closed,
        kept: false,
    };
    let standing = fetch.stand();
    let handshaken = Arc::new(Notify::new());
    let handler = Handler {
        addr,
        incoming: incoming
            .as_ref()
            .is_some_and(|checked| checked.opened_by_peer),
        peers,
        fetch: fetch.clone(),
        transport: transport.clone(),
        writer_tx,
        result_tx: Mutex::new(Some(result_tx)),
        requests: requests.clone(),
        client_name_and_version,
        dht_ports_named: Mutex::default(),
        peer_ut_metadata: AtomicBool::new(false),
        standing: standing.clone(),
        named_size: AtomicBool::new(false),
        handshaken: handshaken.clone(),
    };
    let connection = PeerConnection::new(
        addr,
        info_hashes,
        peer_id,
        handler,
        peer_connection_options,
        spawner,
        connector,
    );

    // The thread the connection's stream runs on, once a connection we
    // opened is made: the connection runs there from its handshake on, as
    // the torrent's own dials do, and is kept there. One a peer opened is
    // run on its stream's thread by the fetch that took it.
    let home = Arc::new(std::sync::OnceLock::<tokio::runtime::Handle>::new());
    let opened_home = home.clone();
    let connection_runner = async move {
        match incoming {
            Some(incoming) => {
                connection
                    .manage_peer_resumed(writer_rx, incoming, None)
                    .await
            }
            None => {
                let connected = connection.connect_outgoing().await?;
                let stream_home = connected.link.home.clone();
                if let Some(stream_home) = &stream_home {
                    let _ = opened_home.set(stream_home.clone());
                }
                let run = async move { connection.run_connected(connected, writer_rx).await };
                crate::spawn_utils::on_home_thread(stream_home.as_ref(), run)
                    .await
                    .map_err(|_| crate::Error::PeerTaskDead)?
            }
        }
    };
    let mut connection_runner = Box::pin(connection_runner);
    // The peer showed the extension bit and sent no extended handshake
    // within the bound: the fetch marks it unable.
    let silent = || {
        fetch.found_silent(&standing, addr);
    };

    let metadata = tokio::select! {
        biased;
        result = &mut result_rx => {
            let metadata = result??;
            // Every other connection of the fetch hands over too.
            fetch.finish();
            Some(metadata)
        }
        () = fetch.finished(), if !in_hand => None,
        () = handshaken.notified(), if in_hand => None,
        () = standing.evict.notified() => return Ok(Fetched::Evicted),
        whatever = &mut connection_runner => match whatever {
            Ok(_) => anyhow::bail!(FetchFault::RunnerEnded),
            Err(e) => {
                closing.reason = CloseReason::of(Some(&e));
                // The peer may hang up as soon as it sent the last piece:
                // the metadata it completed is in all the same.
                let Ok(result) = result_rx.try_recv() else {
                    return Err(e.into());
                };
                let metadata = result?;
                fetch.finish();
                return Ok(Fetched::Metadata(metadata, None));
            }
        },
        e = requests.send(&request_tx, &silent) => {
            closing.reason = CloseReason::Timeout;
            return Err(e);
        }
    };

    // A connection still opening as the fetch ends goes on, in its place
    // under the session's cap, and is handed over once its handshakes are
    // done (libtorrent `torrent::set_metadata` keeps every connection, the
    // half-open ones among them, and `torrent::init` initializes each).
    if transport.load(Ordering::Relaxed) == 0 {
        if metadata.is_some() {
            return Ok(
                metadata.map_or(Fetched::LetGo, |metadata| Fetched::Metadata(metadata, None))
            );
        }
        return Ok(Fetched::Opening(Box::pin(async move {
            tokio::select! {
                biased;
                () = handshaken.notified() => {}
                () = standing.evict.notified() => return Ok(Fetched::Evicted),
                whatever = &mut connection_runner => {
                    let e = match whatever {
                        Ok(_) => anyhow::anyhow!(FetchFault::RunnerEnded),
                        Err(e) => {
                            closing.reason = CloseReason::of(Some(&e));
                            e.into()
                        }
                    };
                    drop(closing);
                    return Err(e);
                }
            }
            hand_over(
                addr,
                request_tx,
                connection_runner,
                closing,
                slot,
                None,
                &home,
            )
            .await
        })));
    }
    hand_over(
        addr,
        request_tx,
        connection_runner,
        closing,
        slot,
        metadata,
        &home,
    )
    .await
}

// Hands the connection over once its writer has sent what it holds and its
// reader stands between frames: kept for the torrent, with its place under
// the session's cap, or let go when it cannot be. A connection we opened
// keeps `home`, the thread its stream runs on.
async fn hand_over(
    addr: PeerHandle,
    request_tx: PeerTx,
    connection_runner: impl Future<Output = crate::Result<HandOver>>,
    mut closing: Closing,
    slot: ConnectionSlot,
    metadata: Option<TorrentAndInfoBytes>,
    home: &std::sync::OnceLock<tokio::runtime::Handle>,
) -> anyhow::Result<Fetched> {
    request_tx.hand_over();
    let handed = match connection_runner.await {
        Ok(HandOver::Kept(handed)) => Some(*handed),
        Ok(HandOver::RecordFull) => {
            trace!("{addr}: the frames kept ran past their bound, closing");
            None
        }
        Err(e) => {
            closing.reason = CloseReason::of(Some(&e));
            None
        }
    };
    // A connection kept counts its end once it is let go, unless the
    // torrent takes it.
    let kept = handed.map(|handed| KeptConnection {
        handed,
        slot,
        home: home.get().cloned(),
        closing: Closing {
            swarm: closing.swarm.clone(),
            transport: closing.transport.clone(),
            reason: CloseReason::Closed,
            kept: false,
        },
    });
    closing.kept = kept.is_some();
    Ok(match (metadata, kept) {
        (Some(metadata), kept) => Fetched::Metadata(metadata, kept),
        (None, Some(kept)) => Fetched::Kept(kept),
        (None, None) => Fetched::LetGo,
    })
}

// Counts the connection's end when the fetch lets go of it, however that
// comes: with the metadata, with an error, or dropped because another peer
// answered first. An end nothing else names is a close of our own. A
// connection handed to the torrent has not ended.
struct Closing {
    swarm: Arc<SwarmStats>,
    // What carries the connection, once its handshake says: a
    // `swarm::Transport` and one, none before.
    transport: Arc<AtomicU8>,
    reason: CloseReason,
    kept: bool,
}

impl Closing {
    // What carries the connection, once its handshake said.
    fn transport(&self) -> Option<Transport> {
        let at = usize::from(self.transport.load(Ordering::Relaxed)).checked_sub(1)?;
        Transport::EVERY.get(at).copied()
    }
}

impl Drop for Closing {
    fn drop(&mut self) {
        if self.kept {
            return;
        }
        let phase = match self.transport.load(Ordering::Relaxed) {
            0 => ClosePhase::Connecting,
            _ => ClosePhase::Live,
        };
        self.swarm.closed(phase, self.reason);
    }
}

/// What a connection of the fetch showed it can give, which decides
/// whether it is closed to make room for another
/// ([`MetadataFetch::make_room`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shown {
    /// Its BitTorrent handshake is not done: it is still opening.
    Nothing,
    /// Its BitTorrent handshake, which offers the extension protocol, was
    /// done at this time, and its extended handshake has not come.
    Shaken(Instant),
    /// It speaks no extension protocol, or names no ut_metadata.
    NoUtMetadata,
    /// It names ut_metadata and no metadata_size, and has not answered.
    NoSize,
    /// It named no metadata_size and rejected a request, last at this
    /// time.
    Rejected(Instant),
    /// It named a metadata_size or sent a piece: never closed for room.
    Source,
    /// Closed for room.
    Evicted,
}

/// One connection's [`Shown`], and how it is told to close for room.
struct Standing {
    shown: Mutex<Shown>,
    evict: Notify,
    /// Where the peer is, once its extended handshake named ut_metadata:
    /// set under the fetch's `standing` hold.
    named_ut_metadata: std::sync::OnceLock<SocketAddr>,
    /// Where a peer that connected to us listens: the address it connected
    /// from, on the port its extended handshake stated. Set under the
    /// fetch's `standing` hold.
    listens_at: std::sync::OnceLock<SocketAddr>,
    /// The fetch's [`Mark`] on the connection, as a `u8`. Set and cleared
    /// under the fetch's `standing` hold.
    mark: AtomicU8,
    /// An extended handshake came. Set under the fetch's `standing` hold.
    extended: AtomicBool,
}

/// Why a connection that stays open was marked unable to serve the
/// metadata, until it shows it can ([`MetadataFetch::withdraw`]). The mark
/// is the fetch's alone: the connection is asked, kept and closed for room
/// as it would be without it.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum Mark {
    None = 0,
    /// It named no metadata_size and rejected a request: it is still
    /// fetching the metadata itself.
    Rejected = 1,
    /// It showed the extension bit and sent no extended handshake within
    /// the BitTorrent handshake's bound.
    Silent = 2,
}

impl Standing {
    /// The addresses this connection keeps able: its own and where its peer
    /// listens, once the peer named ut_metadata, and none while the fetch
    /// marks it ([`Mark`]).
    fn keeps_able(&self) -> impl Iterator<Item = SocketAddr> + '_ {
        let named = self
            .named_ut_metadata
            .get()
            .copied()
            .filter(|_| !self.marked());
        named
            .into_iter()
            .chain(named.and(self.listens_at.get().copied()))
    }

    /// The fetch marks the connection ([`Mark`]).
    fn marked(&self) -> bool {
        self.mark.load(Ordering::Relaxed) != Mark::None as u8
    }

    /// The peer names ut_metadata and no metadata_size.
    fn names_no_size(&self) {
        let mut shown = self.shown.lock();
        if matches!(
            *shown,
            Shown::Nothing | Shown::Shaken(_) | Shown::NoUtMetadata
        ) {
            *shown = Shown::NoSize;
        }
    }

    /// A peer that named no metadata_size rejected a request now. Whether
    /// it was one.
    fn rejected(&self, at: Instant) -> bool {
        let mut shown = self.shown.lock();
        let rejected = matches!(*shown, Shown::NoSize | Shown::Rejected(_));
        if rejected {
            *shown = Shown::Rejected(at);
        }
        rejected
    }

    fn show(&self, shown: Shown) {
        let mut now = self.shown.lock();
        if !matches!(*now, Shown::Source | Shown::Evicted) {
            *now = shown;
        }
    }
}

/// The largest metadata a fetch takes in (libtorrent
/// `settings_pack::max_metadata_size`, checked in
/// `ut_metadata_plugin::received_metadata`).
pub(crate) const MAX_METADATA_SIZE: u32 = 30 * 1024 * 1024;

/// The largest metadata size a peer's extended handshake may size the
/// buffer to (libtorrent `ut_metadata_plugin::metadata_size`,
/// ut_metadata.cpp:146-152, v2.0.15). Larger metadata is sized by the
/// `total_size` of the first piece that comes in.
const HANDSHAKE_METADATA_SIZE_CAP: u32 = 4 * 1024 * 1024;

/// How long a peer that rejected a metadata request is left alone
/// (libtorrent `ut_metadata_peer_plugin::on_extended`, `dont_have`).
const REJECTED_WAIT: Duration = Duration::from_secs(60);

/// The most metadata requests outstanding to one peer (libtorrent
/// `ut_metadata_peer_plugin::maybe_send_request`: `m_sent_requests.size()
/// < 2`).
const MAX_OUTSTANDING: usize = 2;

/// How long a metadata request may go unanswered before the peer's
/// connection ends (libtorrent `settings_pack::request_timeout`, the
/// longest `peer_connection::request_timeout`).
const REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// One torrent's metadata as its peers send it in. The fetch has one
/// buffer, whatever sizes its peers claim (libtorrent
/// `ut_metadata_plugin::m_metadata`).
pub(crate) struct MetadataFetch {
    pub(crate) info_hashes: InfoHashes,
    set: Arc<Mutex<PieceSet>>,
    /// The DHT the fetch looks for peers on, when it may.
    dht: Option<FetchDht>,
    /// The session's connection counts, which the fetch's connections are
    /// counted in.
    swarm: Arc<SwarmStats>,
    /// Set once the metadata is in: every connection hands over.
    finished: tokio::sync::watch::Sender<bool>,
    /// What each open connection showed it can give.
    standing: Mutex<Vec<Weak<Standing>>>,
    /// The peers found unable to serve the metadata, which decide when the
    /// fetch goes on from its trackers ([`FetchPhase::of`]). A peer is found
    /// so when its connection ends without the metadata, when it shows no
    /// extension bit or names no ut_metadata, and, with its connection
    /// open, when it named no metadata_size and rejects a request, or
    /// showed the extension bit and sent no extended handshake within the
    /// BitTorrent handshake's bound ([`Mark`]). A marked peer is unable no
    /// more once it names a metadata_size, sends a piece, or, marked for no
    /// extended handshake, sends one. libtorrent, Transmission and rqbit
    /// have no trackers-first phase for this to settle: the set is
    /// Weaver's own.
    pub(crate) unable: tokio::sync::watch::Sender<HashSet<SocketAddr>>,
}

/// The session's DHT, for a magnet whose metadata fetch may use it, and
/// where that fetch asks for peers now. Until the metadata says whether
/// the torrent is private, the fetch asks its own trackers alone, as a
/// private torrent would; it uses the DHT only once it has gone on to
/// discovery.
#[derive(Clone)]
pub(crate) struct FetchDht {
    dht: Dht,
    phase: tokio::sync::watch::Receiver<FetchPhase>,
}

impl FetchDht {
    pub(crate) fn new(dht: Dht, phase: tokio::sync::watch::Receiver<FetchPhase>) -> Self {
        Self { dht, phase }
    }
}

impl MetadataFetch {
    /// A fetch whose connections are counted nowhere a session reads.
    #[cfg(test)]
    pub(crate) fn new(info_hashes: InfoHashes, dht: Option<FetchDht>) -> Arc<Self> {
        Self::counted_in(
            info_hashes,
            dht,
            Arc::default(),
            tokio::sync::watch::Sender::default(),
        )
    }

    /// A fetch whose connections are counted in `swarm`, and that records
    /// the peers it finds unable to serve the metadata in `unable`.
    pub(crate) fn counted_in(
        info_hashes: InfoHashes,
        dht: Option<FetchDht>,
        swarm: Arc<SwarmStats>,
        unable: tokio::sync::watch::Sender<HashSet<SocketAddr>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            info_hashes,
            set: Arc::new(Mutex::new(PieceSet::new())),
            dht,
            swarm,
            finished: tokio::sync::watch::Sender::new(false),
            standing: Mutex::new(Vec::new()),
            unable,
        })
    }

    /// `addr` was found unable to serve the metadata.
    /// The fetch's bookkeeping is by address: a peer with no host of its
    /// own is never found unable.
    pub(crate) fn found_unable(&self, addr: PeerHandle) -> bool {
        let Some(addr) = addr.addr() else {
            return false;
        };
        self.unable.send_if_modified(|unable| unable.insert(addr))
    }

    /// `addr`, found unable to serve the metadata, has since shown it may:
    /// it is unable no more, and the phase is judged again while the fetch
    /// still asks its trackers alone ([`FetchPhase::of`]).
    #[cfg(test)]
    pub(crate) fn found_able(&self, addr: SocketAddr) -> bool {
        self.unable.send_if_modified(|unable| unable.remove(&addr))
    }

    /// `standing`'s connection, to `addr`, named ut_metadata: `addr` is
    /// able, and so is where its peer listens when it connected to us and
    /// stated it ([`Self::listens_at`]). Both stay so while that connection
    /// stands unmarked ([`Self::found_unable_by_failure`]). The handshake
    /// withdraws a [`Mark::Silent`], and a [`Mark::Rejected`] when it
    /// `names_size`. Decided under the same hold.
    fn names_ut_metadata(&self, standing: &Standing, addr: PeerHandle, names_size: bool) -> bool {
        let _all = self.standing.lock();
        standing.extended.store(true, Ordering::Relaxed);
        let mark = standing.mark.load(Ordering::Relaxed);
        if mark == Mark::Silent as u8 || names_size {
            standing.mark.store(Mark::None as u8, Ordering::Relaxed);
        }
        if let Some(addr) = addr.addr() {
            let _ = standing.named_ut_metadata.set(addr);
        }
        self.found_able_at(standing.keeps_able())
    }

    /// `standing`'s connection read an extended handshake that names no
    /// ut_metadata: a [`Mark::Silent`] is withdrawn, the peer being found
    /// unable for what the handshake names instead.
    fn heard_extended(&self, standing: &Standing) {
        let _all = self.standing.lock();
        standing.extended.store(true, Ordering::Relaxed);
        let _ = standing.mark.compare_exchange(
            Mark::Silent as u8,
            Mark::None as u8,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }

    /// `standing`'s peer, which connected to us, listens at `listen`: its
    /// address on the port it stated. Once it named ut_metadata, in either
    /// order, `listen` is able as its connection's own address is
    /// (libtorrent `peer_list::update_peer_port` takes the connection and
    /// the entry at `listen` for one peer), and unable while the fetch
    /// marks the connection. Decided under the same hold.
    fn listens_at(&self, standing: &Standing, listen: SocketAddr) -> bool {
        let all = self.standing.lock();
        let _ = standing.listens_at.set(listen);
        if standing.marked() {
            return self.mark_at(&all, standing, std::iter::once(listen));
        }
        self.found_able_at(standing.keeps_able())
    }

    /// `standing`'s connection, to `addr`, named no metadata_size and
    /// rejected a request: it is marked unable ([`Mark::Rejected`]).
    fn found_rejected(&self, standing: &Standing, addr: PeerHandle) -> bool {
        let all = self.standing.lock();
        standing.mark.store(Mark::Rejected as u8, Ordering::Relaxed);
        self.mark_at(&all, standing, Self::addresses_of(standing, addr))
    }

    /// `standing`'s connection, to `addr`, showed the extension bit and no
    /// extended handshake came within the bound: it is marked unable
    /// ([`Mark::Silent`]), unless one came as the bound passed.
    fn found_silent(&self, standing: &Standing, addr: PeerHandle) -> bool {
        let all = self.standing.lock();
        if standing.extended.load(Ordering::Relaxed) || standing.marked() {
            return false;
        }
        standing.mark.store(Mark::Silent as u8, Ordering::Relaxed);
        self.mark_at(&all, standing, Self::addresses_of(standing, addr))
    }

    /// `standing`'s connection, marked, sent a metadata piece: the mark is
    /// withdrawn, and what it keeps able is able again.
    fn withdraw(&self, standing: &Standing) -> bool {
        let _all = self.standing.lock();
        if !standing.marked() {
            return false;
        }
        standing.mark.store(Mark::None as u8, Ordering::Relaxed);
        self.found_able_at(standing.keeps_able())
    }

    /// The addresses of `standing`'s connection to `addr`: `addr`, and where
    /// its peer listens when it stated it.
    fn addresses_of(standing: &Standing, addr: PeerHandle) -> impl Iterator<Item = SocketAddr> {
        addr.addr()
            .into_iter()
            .chain(standing.listens_at.get().copied())
    }

    /// Each of `addrs` of the marked `standing` is unable, but one another
    /// connection keeps able, which says more of the peer. Under the hold,
    /// `all` being what it holds.
    fn mark_at(
        &self,
        all: &[Weak<Standing>],
        standing: &Standing,
        addrs: impl Iterator<Item = SocketAddr>,
    ) -> bool {
        let kept = |addr: SocketAddr| {
            all.iter().filter_map(Weak::upgrade).any(|other| {
                !std::ptr::eq(Arc::as_ptr(&other), standing)
                    && other.keeps_able().any(|kept| kept == addr)
            })
        };
        self.unable.send_if_modified(|unable| {
            addrs
                .filter(|&addr| !kept(addr))
                .fold(false, |added, addr| unable.insert(addr) | added)
        })
    }

    /// Each of `addrs` is unable no more, in one change.
    fn found_able_at(&self, addrs: impl Iterator<Item = SocketAddr>) -> bool {
        self.unable.send_if_modified(|unable| {
            addrs.fold(false, |removed, addr| unable.remove(&addr) | removed)
        })
    }

    /// A connection to `addr` ended without the metadata: `addr` is found
    /// unable, unless a connection standing now named ut_metadata and is to
    /// `addr`, or is from a peer that listens at `addr`: that says more of
    /// the peer than one that ended. One the fetch marks ([`Mark`]) keeps
    /// nothing able until its mark is withdrawn. Decided under the hold that
    /// [`Self::names_ut_metadata`] and [`Self::listens_at`] take, so they
    /// cannot cross.
    pub(crate) fn found_unable_by_failure(&self, addr: PeerHandle) -> bool {
        let Some(at) = addr.addr() else {
            return false;
        };
        let all = self.standing.lock();
        let named = all
            .iter()
            .filter_map(Weak::upgrade)
            .any(|standing| standing.keeps_able().any(|kept| kept == at));
        !named && self.found_unable(addr)
    }

    /// How many open connections show `shown`.
    #[cfg(test)]
    fn shown(&self, shown: Shown) -> usize {
        self.standing
            .lock()
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|standing| *standing.shown.lock() == shown)
            .count()
    }

    /// How many open connections finished their BitTorrent handshake and
    /// sent no extended handshake yet.
    #[cfg(test)]
    pub(crate) fn shaken(&self) -> usize {
        self.standing
            .lock()
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|standing| matches!(*standing.shown.lock(), Shown::Shaken(_)))
            .count()
    }

    /// The metadata is in: every connection of the fetch hands over.
    pub(crate) fn finish(&self) {
        self.finished.send_replace(true);
    }

    /// Ends once the metadata is in.
    pub(crate) async fn finished(&self) {
        let _ = self
            .finished
            .subscribe()
            .wait_for(|finished| *finished)
            .await;
    }

    /// A new connection's standing, nothing shown yet.
    fn stand(&self) -> Arc<Standing> {
        let standing = Arc::new(Standing {
            shown: Mutex::new(Shown::Nothing),
            evict: Notify::new(),
            named_ut_metadata: std::sync::OnceLock::new(),
            listens_at: std::sync::OnceLock::new(),
            mark: AtomicU8::new(Mark::None as u8),
            extended: AtomicBool::new(false),
        });
        let mut all = self.standing.lock();
        all.retain(|standing| standing.strong_count() > 0);
        all.push(Arc::downgrade(&standing));
        standing
    }

    /// Closes one connection to make room for a peer waiting to join while
    /// the fetch holds all the connections it may, and says whether one was
    /// closed. The first closed is one that speaks no ut_metadata; then one
    /// that named no metadata_size and rejected a request, the one longest
    /// since its reject first; then one that named no metadata_size and has
    /// not answered; then, of those whose BitTorrent handshake is done and
    /// whose extended handshake has not come, the one longest since its
    /// handshake (libtorrent `torrent::disconnect_peers`,
    /// `compare_disconnect_peer`: of peers that sent no payload, the one
    /// heard from least recently). One still opening, or that named a
    /// metadata_size or sent a piece, is never closed for this. The peer
    /// closed keeps its place on the list, no failure counted against it. Peers kept without metadata
    /// (libtorrent `ut_metadata_peer_plugin::on_extension_handshake` keeps
    /// them) do not hold the fetch's connections from those that have it.
    pub(crate) fn make_room(&self) -> bool {
        let all = self.standing.lock();
        let closed = all
            .iter()
            .filter_map(Weak::upgrade)
            .filter_map(|standing| {
                let rank = match *standing.shown.lock() {
                    Shown::NoUtMetadata => (0, None),
                    Shown::Rejected(at) => (1, Some(at)),
                    Shown::NoSize => (2, None),
                    Shown::Shaken(at) => (3, Some(at)),
                    _ => return None,
                };
                Some((rank, standing))
            })
            .min_by_key(|(rank, _)| *rank)
            .map(|(_, standing)| standing);
        drop(all);
        let Some(closed) = closed else {
            return false;
        };
        *closed.shown.lock() = Shown::Evicted;
        closed.evict.notify_one();
        true
    }

    /// The DHT the fetch's peers hear of right now: none until the fetch
    /// uses it. A torrent's live connections draw the same line, where a
    /// private torrent's peers hear of no DHT.
    fn dht(&self) -> Option<&Dht> {
        let fetch = self.dht.as_ref()?;
        (*fetch.phase.borrow() == FetchPhase::Discovery).then_some(&fetch.dht)
    }

    /// The fetch's buffer, for a peer whose extended handshake names
    /// `metadata_size`, which the buffer takes as libtorrent's
    /// `metadata_size` does: only up to [`HANDSHAKE_METADATA_SIZE_CAP`].
    fn join(&self, metadata_size: u32) -> Arc<Mutex<PieceSet>> {
        self.set.lock().claim(metadata_size);
        self.set.clone()
    }

    /// The fetch's buffer, for a peer that names ut_metadata and no
    /// metadata_size: it sizes nothing, and the peer is asked as any other
    /// is, for the first piece while the size is unknown (libtorrent
    /// `ut_metadata_peer_plugin::on_extension_handshake` marks the peer as
    /// having no metadata and still calls `maybe_send_request`).
    fn join_unsized(&self) -> Arc<Mutex<PieceSet>> {
        self.set.clone()
    }
}

/// The pieces of a torrent's metadata: how often each was asked for, and
/// the peer that sent it (libtorrent `ut_metadata_plugin::
/// m_requested_metadata`).
struct PieceSet {
    /// The metadata, empty until its size is known.
    buffer: Vec<u8>,
    /// One for each piece of the buffer; while its size is unknown, one for
    /// the first piece, which a peer is asked for to learn the size
    /// (libtorrent `metadata_request` with no pieces yet).
    pieces: Vec<MetadataPiece>,
    /// The peers filling the set, woken when every piece is missing again.
    peers: Vec<Weak<Requests>>,
}

/// libtorrent `ut_metadata_plugin::metadata_piece`.
#[derive(Clone, Default)]
struct MetadataPiece {
    /// How many requests went out for the piece since it was last missing.
    requests: u32,
    /// The requests of the peer that sent it; None while the piece is
    /// missing.
    source: Option<Weak<Requests>>,
}

/// What a received piece of metadata made of its set.
enum Recorded {
    Incomplete,
    /// Every piece is in, and they hash to the torrent.
    Complete(Vec<u8>),
    /// Every piece is in, and they do not hash to the torrent. Every piece
    /// is missing again; these are the peers that sent them.
    FailedHashCheck(Vec<Arc<Requests>>),
}

impl PieceSet {
    fn new() -> Self {
        Self {
            buffer: Vec::new(),
            pieces: vec![MetadataPiece::default()],
            peers: Vec::new(),
        }
    }

    fn size(&self) -> u32 {
        u32::try_from(self.buffer.len()).expect("metadata sizes fit in u32")
    }

    /// The buffer is `metadata_size` long from now on, every piece missing
    /// and unasked, and every peer filling it is woken to ask for them.
    fn resize(&mut self, metadata_size: u32) {
        self.buffer = vec![0u8; metadata_size as usize];
        self.pieces = vec![MetadataPiece::default(); metadata_size.div_ceil(CHUNK_SIZE) as usize];
        for peer in self.peers.iter().filter_map(Weak::upgrade) {
            peer.changed.notify_one();
        }
    }

    /// A peer's extended handshake claims `metadata_size`. A claim of at
    /// most [`HANDSHAKE_METADATA_SIZE_CAP`] sizes the buffer, as the latest
    /// claim does in libtorrent, so one false size does not hold the fetch;
    /// a new size starts the buffer over, where libtorrent keeps the pieces
    /// it counted in even when they no longer fit.
    fn claim(&mut self, metadata_size: u32) {
        if metadata_size == 0
            || metadata_size > HANDSHAKE_METADATA_SIZE_CAP
            || metadata_size == self.size()
        {
            return;
        }
        self.resize(metadata_size);
    }

    fn total_pieces(&self) -> u32 {
        u32::try_from(self.pieces.len()).expect("piece indexes fit in u32")
    }

    fn missing(&self) -> impl Iterator<Item = u32> + '_ {
        (0u32..)
            .zip(&self.pieces)
            .filter(|(_, p)| p.source.is_none())
            .map(|(piece, _)| piece)
    }

    /// `peer` fills the set from now on.
    fn join(&mut self, peer: &Arc<Requests>) {
        self.peers.retain(|p| p.strong_count() > 0);
        self.peers.push(Arc::downgrade(peer));
    }

    /// The missing piece asked for least, the first of those, which a peer
    /// with requests `outstanding` is asked for next (libtorrent
    /// `ut_metadata_plugin::metadata_request`: any peer takes the least
    /// requested piece, whoever was asked for it before).
    fn pick(&mut self, outstanding: &HashMap<u32, Instant>) -> Option<u32> {
        let piece = (0u32..)
            .zip(&self.pieces)
            .filter(|(piece, p)| p.source.is_none() && !outstanding.contains_key(piece))
            .min_by_key(|(_, p)| p.requests)
            .map(|(piece, _)| piece)?;
        self.pieces[piece as usize].requests += 1;
        Some(piece)
    }

    /// Records piece `d` as sent by `source`, and gives the whole metadata
    /// once its last piece is in and it hashes to the torrent. A piece
    /// another peer sent first is not written again. Its `total_size` sizes
    /// a buffer of no size yet, when it is at most [`MAX_METADATA_SIZE`];
    /// a piece whose `total_size` is not the buffer's is ignored
    /// (libtorrent `ut_metadata_plugin::received_metadata`,
    /// ut_metadata.cpp:537-571). Metadata that does not
    /// hash right leaves every piece missing and unasked again, wakes every
    /// peer filling the set and names the peers that sent the pieces
    /// (libtorrent `ut_metadata_plugin::received_metadata` clears every
    /// piece's request count and penalises each piece's source).
    fn record(
        &mut self,
        d: &UtMetadataData<ByteBuf>,
        source: &Arc<Requests>,
        info_hashes: &InfoHashes,
    ) -> anyhow::Result<Recorded> {
        let total_size = d.total_size();
        if self.buffer.is_empty() && total_size > 0 && total_size <= MAX_METADATA_SIZE {
            self.resize(total_size);
        }
        if total_size != self.size() {
            trace!(
                total_size,
                size = self.size(),
                "a metadata piece of another size"
            );
            return Ok(Recorded::Incomplete);
        }
        let piece = d.piece();
        match self.pieces.get(piece as usize) {
            None => anyhow::bail!(FetchFault::PastEnd { piece }),
            Some(p) if p.source.is_some() => return Ok(Recorded::Incomplete),
            Some(_) => {}
        }
        let start = piece as usize * CHUNK_SIZE as usize;
        let range = start..self.buffer.len().min(start + CHUNK_SIZE as usize);
        anyhow::ensure!(
            d.len() == range.len(),
            FetchFault::PieceLength {
                piece,
                want: range.len(),
                got: d.len(),
            }
        );
        d.copy_to_slice(&mut self.buffer[range]);
        self.pieces[piece as usize].source = Some(Arc::downgrade(source));

        if self.missing().next().is_some() {
            return Ok(Recorded::Incomplete);
        }
        if info_hashes.matches_info(&self.buffer) {
            return Ok(Recorded::Complete(std::mem::take(&mut self.buffer)));
        }
        let mut senders: Vec<Arc<Requests>> = Vec::new();
        for p in &mut self.pieces {
            p.requests = 0;
            if let Some(sender) = p.source.take().and_then(|w| w.upgrade())
                && !senders.iter().any(|s| Arc::ptr_eq(s, &sender))
            {
                senders.push(sender);
            }
        }
        for peer in self.peers.iter().filter_map(Weak::upgrade) {
            peer.changed.notify_one();
        }
        Ok(Recorded::FailedHashCheck(senders))
    }
}

/// The metadata requests of one peer, and when they may go out
/// (libtorrent `ut_metadata_peer_plugin::m_request_limit`,
/// `m_sent_requests` and `maybe_send_request`). Once its limit has passed
/// the peer is asked for the set's least requested pieces, at most
/// MAX_OUTSTANDING at a time. A peer that rejects a request, or whose
/// metadata fails its hash check, is asked again on the same connection
/// once its limit has passed; one that leaves a request unanswered for
/// REQUEST_TIMEOUT loses its connection. Its clock also says when a peer
/// that showed the extension bit is overdue with its extended handshake.
struct Requests {
    state: Mutex<RequestsState>,
    changed: Notify,
    /// How long after its BitTorrent handshake a peer that showed the
    /// extension bit has to send its extended handshake before the fetch
    /// marks it unable: the BitTorrent handshake's own bound (libtorrent
    /// `settings_pack::handshake_timeout`, [`DEFAULT_HANDSHAKE_TIMEOUT`]).
    extended_bound: Duration,
}

struct RequestsState {
    /// No request goes out before this.
    limit: Instant,
    /// Pieces requested and not yet answered, and when they were.
    sent: HashMap<u32, Instant>,
    /// The metadata the peer fills, from its extended handshake on.
    set: Option<Arc<Mutex<PieceSet>>>,
    /// When the extended handshake of a peer that showed the extension bit
    /// is overdue, until it comes.
    extended_by: Option<Instant>,
}

impl Requests {
    fn new(extended_bound: Duration) -> Self {
        Self {
            state: Mutex::new(RequestsState {
                limit: Instant::now(),
                sent: HashMap::new(),
                set: None,
                extended_by: None,
            }),
            changed: Notify::new(),
            extended_bound,
        }
    }

    /// The peer's BitTorrent handshake, showing the extension bit, ended
    /// now: its extended handshake is due within the bound.
    fn shaken(&self) {
        self.state.lock().extended_by = Some(Instant::now() + self.extended_bound);
        self.changed.notify_one();
    }

    /// The peer's extended handshake came: nothing is overdue.
    fn heard_extended(&self) {
        if self.state.lock().extended_by.take().is_some() {
            self.changed.notify_one();
        }
    }

    /// Whether the peer's extended handshake is overdue now; it is so once.
    fn extended_overdue(&self) -> bool {
        let mut state = self.state.lock();
        let overdue = state.extended_by.is_some_and(|by| Instant::now() >= by);
        if overdue {
            state.extended_by = None;
        }
        overdue
    }

    fn set(&self) -> Option<Arc<Mutex<PieceSet>>> {
        self.state.lock().set.clone()
    }

    /// The peer fills `set` from now on (libtorrent `on_extension_handshake`
    /// calls `maybe_send_request`).
    fn join(self: &Arc<Self>, set: Arc<Mutex<PieceSet>>) {
        set.lock().join(self);
        self.state.lock().set = Some(set);
        self.changed.notify_one();
    }

    /// Whether a request for `piece` was outstanding, which the peer's Data
    /// for it now answers (libtorrent `ut_metadata_peer_plugin::on_extended`:
    /// a piece not in `m_sent_requests` is unwanted, and ignored; an
    /// answered one makes room for the next request).
    fn answered(&self, piece: u32) -> bool {
        let answered = self.state.lock().sent.remove(&piece).is_some();
        self.changed.notify_one();
        answered
    }

    /// libtorrent `on_extended` with `dont_have`: no request for a minute.
    fn rejected(&self, piece: u32) {
        let mut state = self.state.lock();
        state.limit = state.limit.max(Instant::now() + REJECTED_WAIT);
        state.sent.remove(&piece);
        drop(state);
        self.changed.notify_one();
    }

    /// libtorrent `ut_metadata_plugin::received_metadata` and
    /// `failed_hash_check`: no request for 20 to 70 seconds, and five
    /// minutes more when the metadata is one piece, so that other peers
    /// are tried first.
    fn failed_hash_check(&self, total_pieces: u32) {
        let from = if total_pieces == 1 {
            Instant::now() + Duration::from_secs(5 * 60)
        } else {
            Instant::now()
        };
        let wait = 20 + rand::RngExt::random_range(&mut crate::random::system(), 0..=50);
        self.state.lock().limit = from + Duration::from_secs(wait);
        self.changed.notify_one();
    }

    /// The pieces to ask for now, outstanding from here, once there are
    /// any. An error once a request has gone unanswered for
    /// REQUEST_TIMEOUT. Calls `silent` once the peer's extended handshake
    /// is overdue.
    async fn next(&self, silent: &(dyn Fn() + Send + Sync)) -> anyhow::Result<Vec<u32>> {
        loop {
            if self.extended_overdue() {
                silent();
            }
            let wake = {
                let mut state = self.state.lock();
                let now = Instant::now();
                let oldest = state.sent.values().min().copied();
                if let Some(oldest) = oldest
                    && now >= oldest + REQUEST_TIMEOUT
                {
                    anyhow::bail!(FetchFault::Unanswered);
                }
                let mut pieces = Vec::new();
                if let Some(set) = state.set.clone()
                    && now >= state.limit
                {
                    let mut set = set.lock();
                    while state.sent.len() < MAX_OUTSTANDING
                        && let Some(piece) = set.pick(&state.sent)
                    {
                        state.sent.insert(piece, now);
                        pieces.push(piece);
                    }
                }
                if !pieces.is_empty() {
                    return Ok(pieces);
                }
                let limit = (state.set.is_some() && state.limit > now).then_some(state.limit);
                oldest
                    .map(|oldest| oldest + REQUEST_TIMEOUT)
                    .into_iter()
                    .chain(limit)
                    .chain(state.extended_by)
                    .min()
            };
            match wake {
                Some(at) => {
                    tokio::select! {
                        () = self.changed.notified() => {}
                        () = tokio::time::sleep_until(at) => {}
                    }
                }
                None => self.changed.notified().await,
            }
        }
    }

    /// Sends the peer's requests as they may go out, and calls `silent`
    /// once its extended handshake is overdue. Ends when a request times
    /// out or the connection's writer is gone.
    async fn send(&self, writer_tx: &PeerTx, silent: &(dyn Fn() + Send + Sync)) -> anyhow::Error {
        loop {
            let pieces = match self.next(silent).await {
                Ok(pieces) => pieces,
                Err(e) => return e,
            };
            for piece in pieces {
                if !writer_tx.request_metadata(piece) {
                    return anyhow::anyhow!(FetchFault::WriterGone);
                }
            }
        }
    }
}

pub type TorrentAndInfoBytes = (TorrentMetaV1Info<ByteBufOwned>, ByteBufOwned);

struct Handler {
    addr: PeerHandle,
    /// The peer opened the connection.
    incoming: bool,
    /// The list the peer is on.
    peers: Arc<PeerStates>,
    fetch: Arc<MetadataFetch>,
    /// What carries the connection, once its handshake says: a
    /// `swarm::Transport` and one, none before.
    transport: Arc<AtomicU8>,
    /// The connection's queue to its writer, and the backlog of its answers.
    writer_tx: PeerTx,
    result_tx: Mutex<
        Option<
            tokio::sync::oneshot::Sender<
                Result<TorrentAndInfoBytes, crate::bencode::DeserializeError>,
            >,
        >,
    >,
    /// The peer's requests, and the buffer it fills from its extended
    /// handshake on.
    requests: Arc<Requests>,
    client_name_and_version: String,
    /// The DHT ports the peer named (BEP 5 PORT).
    dht_ports_named: Mutex<NamedDhtPorts>,
    /// The peer named ut_metadata in its extended handshake, so a Reject
    /// can name it back.
    peer_ut_metadata: AtomicBool,
    /// What the peer showed it can give.
    standing: Arc<Standing>,
    /// The peer named a metadata_size: a later handshake changes nothing.
    named_size: AtomicBool,
    /// Told once the peer's handshake is in.
    handshaken: Arc<Notify>,
}

impl Handler {
    fn transport(&self) -> Option<Transport> {
        let at = usize::from(self.transport.load(Ordering::Relaxed)).checked_sub(1)?;
        Transport::EVERY.get(at).copied()
    }

    /// A peer named its DHT node: the DHT pings it and adds it on reply
    /// (libtorrent `peer_connection::incoming_dht_port`), once for each
    /// port the connection names, as on a live connection. Nothing goes
    /// to the DHT while the fetch does not use it. No PORT of ours goes
    /// back: libtorrent sends its own after the bitfield
    /// (`bt_peer_connection::on_dht_port`, `write_dht_port`), and a
    /// connection sends no bitfield before the metadata is in.
    fn on_dht_port(&self, port: u16) {
        let Some(dht) = self.fetch.dht() else {
            return;
        };
        let Some(ip) = self.addr.ip() else {
            return;
        };
        if self.dht_ports_named.lock().news(port) {
            dht.add_node(SocketAddr::new(ip, port));
        }
    }

    /// The peer speaks no extension protocol, or names no ut_metadata: the
    /// fetch finds it unable to serve the metadata now, as it does a peer
    /// whose connection ended, and may go on from its trackers. The
    /// connection stays open and is treated as before: libtorrent keeps
    /// such a peer connected (`bt_peer_connection::on_receive_handshake`
    /// writes no extensions to it and closes nothing;
    /// `ut_metadata_peer_plugin::on_extension_handshake` returning false
    /// only takes the extension off, `bt_peer_connection.cpp:2055`,
    /// `ut_metadata.cpp:178-186`). libtorrent has no trackers-first phase
    /// to settle, as its DHT announces a torrent with no metadata from the
    /// start (`torrent::should_announce_dht`, `torrent.cpp:750-774`): this
    /// is Weaver's own rule for that phase.
    fn cannot_serve(&self) {
        self.fetch.found_unable(self.addr);
    }
}

impl PeerConnectionHandler for Handler {
    fn should_send_bitfield(&self) -> bool {
        false
    }

    fn serialize_bitfield_message_to_buf(&self, _buf: &mut [u8]) -> anyhow::Result<usize> {
        Ok(0)
    }

    fn encrypt_outgoing(&self, untried: bool, plain_first: bool) -> bool {
        self.peers.encrypt_outgoing(self.addr, untried, plain_first)
    }

    fn on_outgoing_method_worked(&self, encrypted: bool) {
        self.peers.outgoing_method_worked(self.addr, encrypted);
    }

    fn on_handshake_encryption(&self, encryption: crate::mse::Encryption) {
        if let Some(transport) = self.transport() {
            self.fetch.swarm.handshake(
                transport,
                if self.incoming {
                    Direction::In
                } else {
                    Direction::Out
                },
                swarm::Encryption::of(encryption),
            );
        }
        self.peers.handshake_encryption(self.addr, encryption);
    }

    /// A peer that speaks no extension protocol cannot send the metadata,
    /// and stays connected: it is the torrent's once the metadata is in
    /// (libtorrent attaches no ut_metadata to it, and keeps the
    /// connection).
    fn on_handshake(
        &self,
        handshake: Handshake,
        kind: ConnectionKind,
        _speaks_v2: bool,
    ) -> anyhow::Result<()> {
        if handshake.supports_extended() {
            self.standing.show(Shown::Shaken(Instant::now()));
            self.requests.shaken();
        } else {
            self.standing.show(Shown::NoUtMetadata);
            self.cannot_serve();
        }
        self.transport.store(kind as u8 + 1, Ordering::Relaxed);
        self.handshaken.notify_one();
        Ok(())
    }

    /// The frames that tell what the peer has and wants go on to the
    /// torrent with the connection.
    fn keeps_frames(&self) -> bool {
        true
    }

    fn on_protocol_bytes(&self, channel: crate::limits::Channel, bytes: u64) {
        let direction = match channel {
            crate::limits::Channel::Download => Direction::In,
            crate::limits::Channel::Upload => Direction::Out,
        };
        if let Some(transport) = self.transport() {
            self.fetch
                .swarm
                .bytes(transport, direction, ByteKind::Protocol, bytes);
        }
    }

    fn on_wire_messages(&self, direction: Direction, kind: MessageKind, count: u64) {
        self.fetch.swarm.messages(direction, kind, count);
    }

    async fn on_received_message(&self, msg: Message<'_>) -> anyhow::Result<()> {
        trace!(peer = %self.addr, kind = ?MessageKind::of(&msg), "received message");
        // There are no file trees to exchange hashes over before the
        // metadata is in (libtorrent `bt_peer_connection::on_hash_request`:
        // `!t->valid_metadata()`).
        anyhow::ensure!(!msg.is_v2_only(), FetchFault::EarlyHash);

        let utdata = match msg {
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Data(utdata))) => utdata,
            // A Reject answers its request: the piece is not coming yet.
            // From a peer that named no metadata_size it says the peer is
            // fetching the metadata itself: the fetch marks it unable, and
            // asks it again as before.
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Reject(piece))) => {
                self.requests.rejected(piece);
                if self.standing.rejected(Instant::now()) {
                    self.fetch.found_rejected(&self.standing, self.addr);
                }
                return Ok(());
            }
            Message::Port(port) => {
                self.on_dht_port(port);
                return Ok(());
            }
            // Nothing is served before the metadata is in: a request is
            // rejected (libtorrent `ut_metadata_peer_plugin::on_extended`
            // answers `dont_have` while `!valid_metadata()`).
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(piece))) => {
                if self.peer_ut_metadata.load(Ordering::Relaxed) {
                    let reject = Answer::Metadata(UtMetadata::Reject(piece));
                    anyhow::ensure!(self.writer_tx.answer(reject), FetchFault::WriterGone);
                }
                return Ok(());
            }
            _ => return Ok(()),
        };
        // Data no request is outstanding for is unwanted, and ignored;
        // nothing is outstanding before the extended handshake.
        if !self.requests.answered(utdata.piece()) {
            trace!(piece = utdata.piece(), "unwanted metadata piece");
            return Ok(());
        }
        let Some(set) = self.requests.set() else {
            return Ok(());
        };
        self.standing.show(Shown::Source);
        // A piece shows the peer can serve: a mark is withdrawn.
        if self.standing.marked() {
            self.fetch.withdraw(&self.standing);
        }
        let recorded = set
            .lock()
            .record(&utdata, &self.requests, &self.fetch.info_hashes)?;
        let buf = match recorded {
            Recorded::Incomplete => return Ok(()),
            Recorded::FailedHashCheck(senders) => {
                trace!("{}: the metadata failed its hash check", self.addr);
                let total_pieces = set.lock().total_pieces();
                for sender in senders {
                    sender.failed_hash_check(total_pieces);
                }
                return Ok(());
            }
            Recorded::Complete(buf) => buf,
        };
        let info = decode_info(Bytes::from(buf));

        self.result_tx
            .lock()
            .take()
            .ok_or_else(|| anyhow::anyhow!(FetchFault::Consumed))?
            .send(info)
            .map_err(|_| anyhow::anyhow!(FetchFault::ConsumerGone))?;
        Ok(())
    }

    fn answers(&self) -> Option<&AnswerBacklog> {
        Some(self.writer_tx.answers())
    }

    fn on_uploaded_bytes(&self, _bytes: u32) {}

    fn read_chunk(&self, _chunk: &ChunkInfo, _buf: &mut [u8]) -> anyhow::Result<()> {
        anyhow::bail!(FetchFault::ChunkAsked)
    }

    fn on_extended_handshake(
        &self,
        extended_handshake: &ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        self.requests.heard_extended();
        // A peer fills one buffer, from the first extended handshake that
        // names ut_metadata on; a later one sizes it when it names a size
        // (libtorrent `ut_metadata_plugin::metadata_size` sizes the
        // torrent's one buffer, and a size it already has leaves it as it
        // is).
        // A peer that connected to us says where it listens: at the address
        // it connected from, on port `p`, where it is dialled once the
        // fetch lets the connection go (libtorrent
        // `bt_peer_connection::on_extended_handshake`, into
        // `peer_list::update_peer_port`).
        if self.incoming
            && self.addr.is_redialable()
            && let Some(port) = extended_handshake.port().filter(|&port| port != 0)
        {
            match self.addr.ip() {
                Some(ip) => {
                    let listen = SocketAddr::new(ip, port);
                    // A fetch holds no pieces: nothing else names the peer.
                    let _ = self.peers.listens_at(self.addr, listen);
                    // The fetch takes `listen` for this peer: able while it
                    // stands, once it names ut_metadata.
                    self.fetch.listens_at(&self.standing, listen);
                }
                // A peer with no host is dialled where it is listed.
                None => self.peers.listens_at_its_handle(self.addr),
            }
        }
        // A peer that names no ut_metadata stays connected, and is not
        // asked (libtorrent `ut_metadata_peer_plugin::on_extension_handshake`
        // returns false for it, which takes the extension off the
        // connection and keeps the connection). A later handshake may name
        // it (BEP 10).
        if extended_handshake.m.ut_metadata.is_none() {
            self.fetch.heard_extended(&self.standing);
            if self.requests.set().is_none() {
                self.standing.show(Shown::NoUtMetadata);
                self.cannot_serve();
            }
            return Ok(());
        }
        // A size the fetch takes in (libtorrent
        // `ut_metadata_plugin::metadata_size` returns for a size `<= 0` or
        // past its limit, and the peer stays).
        let size = extended_handshake
            .metadata_size
            .filter(|&size| size > 0 && size <= MAX_METADATA_SIZE);
        // One that named none in an earlier handshake may serve it now, as
        // may one marked for no extended handshake; one marked for a reject
        // once it names a size: the fetch finds it unable no more.
        self.fetch
            .names_ut_metadata(&self.standing, self.addr, size.is_some());
        self.peer_ut_metadata.store(true, Ordering::Relaxed);
        // A peer with no metadata_size, or one of zero, stays connected and
        // is asked as any other, for the first piece while the size is
        // unknown; the size comes from the `total_size` of a piece it sends
        // (libtorrent `on_extension_handshake`: `set_has_metadata(false)`,
        // then `maybe_send_request`; `ut_metadata_plugin::metadata_request`
        // and `received_metadata`). A piece keeps no time it was last asked
        // for here, so a request to such a peer holds no piece from the
        // peers that have the metadata, as libtorrent's does not
        // (`metadata_request` sets `last_request` only for those). A later
        // handshake that names a size makes it a source as any other.
        if self.named_size.load(Ordering::Relaxed) {
            trace!("repeated extended handshake");
            return Ok(());
        }
        // A size past what the fetch takes in is ignored, and the peer is
        // asked as one that named none.
        let joined = match size {
            Some(metadata_size) => {
                let joined = self.fetch.join(metadata_size);
                self.named_size.store(true, Ordering::Relaxed);
                self.standing.show(Shown::Source);
                joined
            }
            _ => {
                self.standing.names_no_size();
                self.fetch.join_unsized()
            }
        };
        if self.requests.set().is_some() {
            trace!("repeated extended handshake");
            return Ok(());
        }
        // libtorrent `maybe_send_request`: the least requested pieces, once
        // the peer's limit lets them go.
        self.requests.join(joined);
        Ok(())
    }

    fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }

    /// No peer exchange is offered before the metadata says whether the
    /// torrent is private.
    fn update_my_extended_handshake(
        &self,
        handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        handshake.m.ut_pex = None;
        Ok(())
    }

    /// The handshake offers the DHT while the fetch uses it.
    fn dht_port(&self) -> Option<u16> {
        self.fetch.dht().map(|dht| dht.listen_addr().port())
    }
}

#[cfg(test)]
pub(crate) mod tests;

/// Why a peer gave no metadata.
#[derive(Debug, thiserror::Error)]
enum FetchFault {
    #[error("connection runner completed first")]
    RunnerEnded,
    #[error("the connection's writer is gone")]
    WriterGone,
    #[error("a hash message before the metadata")]
    EarlyHash,
    #[error("oneshot is consumed")]
    Consumed,
    #[error("torrent info deserialized, but consumer closed")]
    ConsumerGone,
    #[error("the peer is not supposed to be requesting chunks")]
    ChunkAsked,
    #[error("metadata piece {piece} is past the end")]
    PastEnd { piece: u32 },
    #[error("expected length of piece {piece} to be {want}, but got {got}")]
    PieceLength { piece: u32, want: usize, got: usize },
    #[error("a metadata request went unanswered for {REQUEST_TIMEOUT:?}")]
    Unanswered,
}
