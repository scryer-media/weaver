// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

pub mod i2p_mark;
pub mod initializing;
pub mod live;
pub mod paused;
pub mod rewritten;
mod run_fault;
pub(crate) mod seed_mode;
pub mod stats;
mod streaming;
pub mod utils;

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Weak;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crate::buffers::ByteBufOwned;
use crate::core::hash_id::{Id20, Id32, InfoHashes};
use crate::core::lengths::{Lengths, ValidPieceIndex};
use crate::core::magnet::Magnet;
use crate::core::torrent_metainfo::{TorrentMetaV1Owned, TorrentVersion, WebSeed, WebSeedKind};
use crate::peer_protocol::HashRequest;
use crate::v2_hashes::V2Hashes;
use anyhow::Context;
use anyhow::bail;
use arc_swap::ArcSwapOption;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::BoxFuture;

use crate::core::spawn_utils::spawn_with_cancel;
use crate::core::torrent_metainfo::ValidatedTorrentMetaV1Info;
pub use live::*;
use parking_lot::RwLock;

use tokio::sync::Notify;
use tokio::sync::futures::Notified;
use tokio_stream::StreamExt;
use tokio_util::sync::CancellationToken;
use tracing::debug;
use tracing::debug_span;
use tracing::trace;
use tracing::warn;

use crate::Identity;
use crate::Session;
use crate::chunk_tracker::ChunkTracker;
use crate::file_info::FileInfo;
use crate::limits::{Limits, LimitsConfig};
use crate::piece_priority::{
    FilePriority, PiecePriority, file_priorities, file_to_piece_priorities,
    validate_piece_priorities, wanted_files,
};
use crate::session::TorrentId;
use crate::spawn_utils::BlockingSpawner;
use crate::storage::BoxStorageFactory;
use crate::stream_connect::StreamConnector;
use crate::torrent_state::stats::LiveStats;
use crate::type_aliases::BF;
use crate::type_aliases::FileInfos;
use crate::type_aliases::PeerStream;

use initializing::TorrentStateInitializing;

use self::paused::TorrentStatePaused;
pub use self::run_fault::RunFault;
pub use self::stats::{TorrentFault, TorrentStats, TorrentStatsState, TorrentTotals};
pub use self::streaming::FileStream;

// State machine transitions.
//
// - error -> initializing
// - initializing -> paused
// - paused -> live
// - live -> paused
//
// - initializing -> error
// - live -> error
pub enum ManagedTorrentState {
    Initializing(Arc<TorrentStateInitializing>),
    Paused(Box<TorrentStatePaused>),
    Live(Arc<TorrentStateLive>),
    Error(Arc<anyhow::Error>),

    // This is used when swapping between states, outside world should never see it.
    None,
}

impl ManagedTorrentState {
    pub fn name(&self) -> &'static str {
        match self {
            ManagedTorrentState::Initializing(_) => "initializing",
            ManagedTorrentState::Paused(_) => "paused",
            ManagedTorrentState::Live(_) => "live",
            ManagedTorrentState::Error(_) => "error",
            ManagedTorrentState::None => "<invalid: none>",
        }
    }

    fn assert_paused(self) -> TorrentStatePaused {
        match self {
            Self::Paused(paused) => *paused,
            _ => panic!("Expected paused state"),
        }
    }

    pub(crate) fn take(&mut self) -> Self {
        std::mem::replace(self, Self::None)
    }
}

pub(crate) struct ManagedTorrentLocked {
    // The torrent might not be in "paused" state technically,
    // but the intention might be for it to stay paused.
    //
    // This should change only on "unpause".
    pub(crate) paused: bool,
    pub(crate) state: ManagedTorrentState,
    // Each file's level, padding at Ignored, and whether the first and last
    // pieces of each wanted file go first: what the pieces' priorities are
    // derived from (qBittorrent `TorrentImpl::m_filePriorities` and
    // `m_hasFirstLastPiecePriority`).
    pub(crate) files: Vec<FilePriority>,
    pub(crate) first_last: bool,
    // The fetch priority of every piece: the files' rule at each change to
    // the files, with any piece set since over it (libtorrent keeps one
    // priority a piece, which a change to the file priorities rewrites
    // whole, `torrent::update_piece_priorities`).
    pub(crate) piece_priorities: Vec<PiecePriority>,
    // The announce table of the trackers of the latest live run. It outlives
    // the run, so the last outcomes stay readable while paused.
    pub(crate) trackers: Option<crate::tracker::TrackerStatus>,
}

// The live run that just ended stops announcing before the torrent's lock
// is let go, so no later start of the torrent announces ahead of its
// `stopped` (see `TrackerStatus::stop`). Called after the run's pause, which
// names what the `stopped` waits for before it reads the counters.
fn stop_announcing(g: &ManagedTorrentLocked) {
    if let Some(trackers) = &g.trackers {
        trackers.stop();
    }
}

#[derive(Default)]
pub(crate) struct ManagedTorrentOptions {
    pub force_tracker_interval: Option<Duration>,
    // The session's peer connection options with the torrent's own over
    // them; every connection of the torrent takes them whole.
    pub peer_opts: crate::peer_connection::PeerConnectionOptions,
    pub allow_overwrite: bool,
    pub output_folder: PathBuf,
    // The torrent's own rate limits. Every live run acquires through this one
    // object, so a change reaches the running peers and outlives pause/unpause.
    pub ratelimits: Limits,
    pub initial_peers: Vec<SocketAddr>,
    pub peer_limit: Option<usize>,
    /// [`AddTorrentOptions::disable_v1_hashes`](crate::AddTorrentOptions::disable_v1_hashes).
    pub disable_v1_hashes: bool,
    /// [`AddTorrentOptions::super_seeding`](crate::AddTorrentOptions::super_seeding).
    /// Every live run reads this one flag, so a change reaches the running
    /// peers and outlives pause/unpause.
    pub super_seeding: AtomicBool,
    /// [`AddTorrentOptions::sequential`](crate::AddTorrentOptions::sequential).
    /// Every live run picks through this one flag, so a change reaches the
    /// running peers and outlives pause/unpause.
    pub sequential: AtomicBool,
    /// [`AddTorrentOptions::disable_dht`](crate::AddTorrentOptions::disable_dht).
    pub disable_dht: bool,
    pub disable_webrtc: bool,
    /// [`AddTorrentOptions::disable_lsd`](crate::AddTorrentOptions::disable_lsd).
    pub disable_lsd: bool,
    /// [`AddTorrentOptions::disable_pex`](crate::AddTorrentOptions::disable_pex).
    pub disable_pex: bool,
    /// Whether the torrent is on I2P: its row of the networks table holds
    /// I2P peers alone. Set once any of its trackers is on I2P, and never
    /// cleared ([`i2p_mark::I2pMark`]).
    pub i2p: i2p_mark::I2pMark,
    /// [`AddTorrentOptions::owner_wakes_full_disk`](crate::AddTorrentOptions::owner_wakes_full_disk).
    pub owner_wakes_full_disk: bool,
    /// [`AddTorrentOptions::seed_mode`](crate::AddTorrentOptions::seed_mode),
    /// while it lasts. Every run checks through this one record, so a piece
    /// checked once is not checked again after a pause.
    pub seed: seed_mode::SeedMode,
}

impl ManagedTorrentOptions {
    pub const fn disable_upload(&self) -> bool {
        false
    }
}

// Torrent bencodee "info" + some precomputed fields based on it for frequent access.
pub struct TorrentMetadata {
    pub info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
    /// The torrent file as added, or as built from a magnet link.
    torrent_file: Bytes,
    /// `torrent_file` with the piece layers fetched from peers, once every
    /// one is held.
    torrent_file_with_layers: OnceLock<Bytes>,
    pub info_bytes: Bytes,
    /// The hashes of `info_bytes`: v1, v2 or both.
    pub info_hashes: InfoHashes,
    pub file_infos: FileInfos,
    /// The pad bytes at the end of each piece, which no peer is asked for.
    pub(crate) pads: Arc<crate::piece_pads::PadTails>,
    /// The v2 hashes of a v2 or hybrid torrent.
    pub(crate) v2: Option<V2Hashes>,
    /// The web seeds the torrent file names; none for a magnet link, whose
    /// metadata carries none.
    pub web_seeds: Vec<WebSeed>,
}

impl TorrentMetadata {
    /// `layers` are the piece layers the torrent carries, one entry per
    /// file ([`ValidatedTorrentMetaV1Info::piece_layers`]); none for a
    /// magnet link.
    pub(crate) fn new(
        info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
        torrent_bytes: Bytes,
        info_bytes: Bytes,
        layers: Vec<Option<Vec<Id32>>>,
    ) -> anyhow::Result<Self> {
        let file_infos = info
            .iter_file_details_ext()
            .map(|fd| {
                Ok::<_, anyhow::Error>(FileInfo {
                    relative_filename: fd.details.filename.to_pathbuf(),
                    offset_in_torrent: fd.offset,
                    piece_range: fd.pieces,
                    len: fd.details.len,
                    attrs: fd.details.attrs(),
                })
            })
            .collect::<anyhow::Result<Vec<FileInfo>>>()?;
        let pads = Arc::new(crate::piece_pads::PadTails::new(
            &file_infos,
            info.lengths(),
            info.version() == TorrentVersion::V2,
        ));

        Ok(Self {
            info_hashes: info.info().check_info_bytes(&info_bytes)?,
            pads,
            v2: V2Hashes::new(&info, layers),
            info,
            torrent_file: torrent_bytes,
            torrent_file_with_layers: OnceLock::new(),
            info_bytes,
            file_infos,
            web_seeds: Vec::new(),
        })
    }

    /// The torrent file: as added, and with the piece layers fetched from
    /// peers once every one is held (libtorrent `write_torrent_file`, which
    /// writes `piece layers` from the trees it holds).
    pub fn torrent_bytes(&self) -> Bytes {
        self.torrent_file_with_layers
            .get()
            .unwrap_or(&self.torrent_file)
            .clone()
    }

    /// Which hashes verify the torrent's pieces.
    pub fn version(&self) -> TorrentVersion {
        self.info.version()
    }

    /// Takes a peer's answer to the request for a run of a piece layer ([`V2Hashes::add_chunk`]); once every layer is held they go
    /// into the torrent file.
    pub(crate) fn add_layer_chunk(
        &self,
        request: &HashRequest,
        hashes: &[Id32],
    ) -> anyhow::Result<()> {
        let v2 = self.v2.as_ref().context(AskFault::NoLayers)?;
        if v2.add_chunk(request, hashes)?
            && let Some(layers) = v2.layers()
        {
            let _ = self
                .torrent_file_with_layers
                .set(with_piece_layers(&self.torrent_file, &layers)?.into());
        }
        Ok(())
    }

    /// The metadata of a torrent file, with the piece layers it carries.
    pub(crate) fn from_torrent(
        meta: TorrentMetaV1Owned,
        torrent_bytes: Bytes,
    ) -> anyhow::Result<Self> {
        let info = meta.info.data.validate()?;
        let layers = match &meta.piece_layers {
            Some(layers) => info.piece_layers(layers)?,
            None => Vec::new(),
        };
        let multi_file = info.iter_file_details().nth(1).is_some();
        let web_seeds = crate::core::torrent_metainfo::web_seeds(
            meta.url_list.as_ref(),
            meta.httpseeds.as_ref(),
            multi_file,
        );
        Ok(Self {
            web_seeds,
            ..Self::new(info, torrent_bytes, meta.info.raw_bytes.0, layers)?
        })
    }

    pub fn lengths(&self) -> &Lengths {
        self.info.lengths()
    }

    /// Whether a piece fetched now could be checked: always with v1
    /// hashes, and with v2 alone once its file's piece layer is held.
    /// libtorrent fetches such a piece anyway and holds it unverified until
    /// `hash_picker::pick_hashes` brings the layer; Weaver fetches the
    /// layer first, so a piece is never held without a verdict.
    pub(crate) fn can_verify(&self, piece: ValidPieceIndex) -> bool {
        self.info.info().has_v1_listing()
            || self
                .v2
                .as_ref()
                .is_some_and(|v2| v2.expected(piece.get()).is_some())
    }
}

/// `torrent`, a torrent file, with `layers`, each file's root and piece
/// layer, as its `piece layers`, in place of any it had.
fn with_piece_layers(torrent: &[u8], layers: &[(Id32, &[Id32])]) -> anyhow::Result<Vec<u8>> {
    use crate::bencode::{
        ByteBuf, WithRawBytes, bencode_serialize_to_writer, from_bytes, raw_value::RawValue,
    };
    use std::collections::BTreeMap;

    let top: BTreeMap<ByteBuf<'_>, WithRawBytes<serde::de::IgnoredAny, ByteBuf<'_>>> =
        from_bytes(torrent).map_err(|e| AskFault::Undecodable {
            said: e.to_string(),
        })?;
    let concatenated: Vec<Vec<u8>> = layers
        .iter()
        .map(|(_, layer)| layer.iter().flat_map(|h| h.0).collect())
        .collect();
    let by_root: BTreeMap<ByteBuf<'_>, ByteBuf<'_>> = layers
        .iter()
        .zip(&concatenated)
        .map(|((root, _), layer)| (ByteBuf(&root.0), ByteBuf(layer)))
        .collect();
    let mut piece_layers = Vec::new();
    bencode_serialize_to_writer(&by_root, &mut piece_layers)?;

    let mut out: BTreeMap<ByteBuf<'_>, RawValue<&[u8]>> = top
        .iter()
        .map(|(key, value)| (*key, RawValue(value.raw_bytes.0)))
        .collect();
    out.insert(ByteBuf(b"piece layers"), RawValue(&piece_layers));
    let mut file = Vec::new();
    bencode_serialize_to_writer(&out, &mut file)?;
    Ok(file)
}

/// Common information about torrent shared among all possible states.
///
// The reason it's not inlined into ManagedTorrent is to break the Arc cycle:
// ManagedTorrent contains the current torrent state, which in turn needs access to a bunch
// of stuff, but it shouldn't access the state.
pub struct ManagedTorrentShared {
    pub id: TorrentId,
    /// The hash the torrent is known by, `info_hashes.best()`.
    pub info_hash: Id20,
    /// Every hash the torrent answers to and announces under.
    pub info_hashes: InfoHashes,
    pub(crate) spawner: BlockingSpawner,
    /// The torrent's trackers grouped into tiers (BEP 12), in announce order,
    /// each with who named it; see [`ManagedTorrent::replace_trackers`].
    pub(crate) tracker_tiers: parking_lot::RwLock<Vec<Vec<crate::tracker::Tracker>>>,
    /// Each change starts a new DHT announce of the running torrent
    /// (libtorrent `torrent::dht_announce`).
    pub(crate) dht_announce: tokio::sync::watch::Sender<()>,
    pub peer_id: Id20,
    /// The `key` of its announces, with `peer_id` the torrent's for as long
    /// as it is kept.
    pub(crate) tracker_key: u32,
    pub span: tracing::Span,
    pub(crate) options: ManagedTorrentOptions,
    pub(crate) connector: Arc<StreamConnector>,
    pub(crate) storage_factory: BoxStorageFactory,
    pub(crate) session: Weak<Session>,

    // "dn" from magnet link
    pub(crate) magnet_name: Option<String>,

    // With `peer_id`, how the torrent names itself: the `v` of its extended
    // handshake and the User-Agent of its HTTP announces.
    pub(crate) client_name_and_version: String,
    pub(crate) user_agent: String,
    /// The `tracker id` each tracker gave, kept with the identity.
    pub(crate) tracker_ids: crate::TrackerIds,
    /// Whether a tracker was told the torrent completed, kept with the
    /// identity.
    pub(crate) completion: crate::Completion,
    /// Where its announces stood when a route move took it from its last
    /// session, kept with the identity.
    pub(crate) announcing: crate::Announcing,
    /// How the torrent's announces are written.
    pub(crate) announce_shape: &'static crate::tracker::AnnounceShape,

    /// What the most recent live run left, recorded as the run ends, so a
    /// `stopped` tracker announce made after it ended reports it.
    pub(crate) last_run: parking_lot::Mutex<Option<RunCounters>>,

    /// The most recent live run to end, named as it begins to: what a
    /// `stopped` announce of that run waits for.
    pub(crate) ending_run: parking_lot::Mutex<Option<EndingRun>>,

    /// What the torrent moved before its running run: the totals it was
    /// added with, and every run of it that ended since.
    pub(crate) moved: parking_lot::Mutex<TorrentTotals>,

    /// What the torrent had moved when its running run, or its last, began
    /// announcing. Its announces count from there (libtorrent
    /// `torrent::start_announcing` clears `m_stat`, failed and redundant
    /// bytes, torrent.cpp:10343-10353, v2.0.15). Before its first run, the
    /// totals it was added with; or, when a route move handed its announces
    /// over, where they counted from in the session it left.
    pub(crate) announced_from: parking_lot::Mutex<TorrentTotals>,
    /// How many times `announced_from` began again, each a presence of its
    /// own at the trackers. Set under the lock of `moved`.
    pub(crate) presence: std::sync::atomic::AtomicU64,
    /// A route move handed the torrent's announces over and no run of it has
    /// begun since: its first run goes on from `announced_from`, as a move is
    /// not a start.
    pub(crate) handed_over: std::sync::atomic::AtomicBool,

    /// The torrent's web seeds, kept across its runs.
    pub(crate) web_seeds: Arc<live::web_seed::WebSeeds>,

    /// How the torrent looks its names up and asks its trackers and web
    /// seeds.
    pub(crate) naming: crate::core::net::TorrentNaming,

    /// An SSL torrent's CA and our identity under it; `None` for any other
    /// torrent.
    pub(crate) ssl: Option<Arc<crate::ssl::SslTorrent>>,

    /// The gauges of the torrent's running run; none between runs.
    pub(crate) run: ArcSwapOption<RunGauges>,

    /// The connections its metadata fetch handed over, taken by its first
    /// live run; closed when the torrent does not go live once checked.
    pub(crate) fetch_connections: crate::peer_info_reader::KeptWhileChecking,

    /// The tracker task of a torrent added to run (a magnet's, from its
    /// metadata fetch), held while its files are checked until it first
    /// goes live and takes it over (see
    /// `Session::peer_source_managed_torrent`). Dropped, which sends
    /// `stopped` at once, when the torrent is removed or paused while it
    /// checks, or does not go live once checked (libtorrent `torrent::abort`
    /// calls `stop_announcing`, src/torrent.cpp:5022, v2.0.15).
    pub(crate) held_trackers: parking_lot::Mutex<Option<crate::tracker::TrackerTask>>,
}

/// `totals` with `unasked` bytes of blocks received and not used: payload
/// received, and redundant (libtorrent `peer_connection::incoming_piece`,
/// src/peer_connection.cpp:2904-2930, v2.0.15).
fn with_unasked(mut totals: TorrentTotals, unasked: u64) -> TorrentTotals {
    totals.fetched_bytes += unasked;
    totals.redundant_bytes += unasked;
    totals
}

/// What one live run of a torrent left as it ended, as its tracker
/// announces report it (see `TrackerCommsStats`).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RunCounters {
    /// What the whole torrent still lacked as the run ended
    /// (`ChunkTracker::bytes_left`).
    pub left_bytes: u64,
}

/// A live run that is ending, or has ended, as its own `stopped` announce
/// reads it, whatever run of the torrent ends after it.
#[derive(Clone)]
pub(crate) struct EndingRun {
    /// The run's tasks: once they have ended, what its closing connections
    /// dropped is in the counters.
    pub tasks: tokio_util::task::TaskTracker,
    /// What the run's `stopped` reports; None until the pause has counted
    /// it, and for good when the pause failed.
    pub counted: tokio::sync::watch::Receiver<Option<RunEnded>>,
}

/// What the `stopped` announce of a run that ended reports of it. No run
/// begun after it changes it, as libtorrent's `torrent::stop_announcing`
/// builds the request as the torrent is paused, from the stats
/// `start_announcing` clears only as the next run begins
/// (src/torrent.cpp:10815-10828 and :10797-10801, v2.1.2).
#[derive(Clone, Copy, Debug)]
pub struct RunEnded {
    /// What the whole torrent lacked as the run was paused
    /// (`ChunkTracker::bytes_left`).
    pub left_bytes: u64,
    /// What the torrent moved since the run began announcing, and what the
    /// run's closing connections have counted since it was paused.
    pub moved: TorrentTotals,
}

impl EndingRun {
    /// Once the run's tasks have ended, so every byte its connections moved
    /// is counted: what its `stopped` reports, None when its pause failed
    /// before it counted that. It takes nothing while it waits: one dropped
    /// before its end leaves the run as it was.
    pub(crate) async fn closed(&mut self) -> Option<RunEnded> {
        self.tasks.wait().await;
        self.counted
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|counted| *counted)
    }
}

impl ManagedTorrentShared {
    /// Whom the torrent's I2P opens are for: its id, given at add and
    /// kept for the run.
    pub(crate) fn caller(&self) -> weaver_tunnel::i2p::session::Caller {
        weaver_tunnel::i2p::session::Caller::of_index(self.id)
    }

    /// The check of `files` is past what was saved and reads them back.
    /// When any of them is there, nothing saved vouching for it, that is
    /// a full check to libtorrent, which stops announcing before it
    /// (`torrent::on_resume_data_checked`, src/torrent.cpp:2367-2375;
    /// `do_check_fastresume`, src/mmap_disk_io.cpp:1240-1248, v2.0.15):
    /// the tracker task held for the first run stops here, which
    /// sends `stopped` to each tracker that answered its `started`, and
    /// the run starts a new presence once checked. A route move's task
    /// goes on: a move is not a start.
    fn full_check_begins(&self, files: &crate::type_aliases::FileStorage, file_count: usize) {
        if self.held_trackers.lock().is_none() || self.handed_over.load(Ordering::Relaxed) {
            return;
        }
        // libtorrent `has_any_file`, src/storage_utils.cpp:642-669: a file
        // of any length but zero.
        let any_file = self.spawner.block_in_place(|| {
            (0..file_count).any(|file| {
                files
                    .stamp(file)
                    .ok()
                    .flatten()
                    .is_some_and(|stamp| stamp.len > 0)
            })
        });
        if any_file {
            let held = self.held_trackers.lock().take();
            drop(held);
        }
    }

    /// The torrent does not go live from its check: the connections its
    /// fetch kept close, and the tracker task it holds stops.
    pub(crate) fn not_going_live(&self) {
        self.fetch_connections.clear();
        self.take_unasked();
        drop(self.held_trackers.lock().take());
    }

    /// `late` was moved in the announces of `presence`, which ended, and is
    /// counted only now, in `moved`. A later presence counts from past it,
    /// and tells no tracker of it again.
    pub(crate) fn count_late(&self, moved: &mut TorrentTotals, late: TorrentTotals, presence: u64) {
        *moved = *moved + late;
        if self.presence.load(Ordering::Relaxed) != presence {
            let mut from = self.announced_from.lock();
            *from = *from + late;
        }
    }

    /// What the torrent moved before its running run, the blocks its kept
    /// connections received while it checked and that no run took yet
    /// among them.
    pub(crate) fn moved_before_run(&self) -> TorrentTotals {
        let moved = self.moved.lock();
        with_unasked(*moved, self.fetch_connections.unasked_bytes())
    }

    /// The blocks the connections kept while the torrent checked received
    /// are from now in what it moved before its running run: they count in
    /// the announces of the presence they arrived in, and in no later one.
    fn take_unasked(&self) {
        let mut moved = self.moved.lock();
        *moved = with_unasked(*moved, self.fetch_connections.take_unasked_bytes());
    }

    /// The most peers the torrent connects with at once (libtorrent
    /// `torrent::max_connections`).
    pub(crate) fn peer_limit(&self) -> usize {
        self.options.peer_limit.unwrap_or(128)
    }

    pub(crate) fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }

    /// The torrent's trackers grouped into tiers (BEP 12), in announce order.
    pub fn tracker_tiers(&self) -> Vec<Vec<crate::tracker::Tracker>> {
        self.tracker_tiers.read().clone()
    }

    pub fn identity(&self) -> Identity {
        Identity {
            peer_id: self.peer_id,
            tracker_key: self.tracker_key,
            version: self.client_name_and_version.clone(),
            user_agent: self.user_agent.clone(),
            tracker_ids: self.tracker_ids.clone(),
            completion: self.completion.clone(),
            announcing: self.announcing.clone(),
            shape: self.announce_shape,
        }
    }
}

pub struct ManagedTorrent {
    // Static torrent configuration that doesn't change.
    pub shared: Arc<ManagedTorrentShared>,
    // Torrent metadata. Maybe be None when the magnet is resolving (not implemented yet)
    pub metadata: ArcSwapOption<TorrentMetadata>,
    pub(crate) state_change_notify: Notify,
    pub(crate) locked: RwLock<ManagedTorrentLocked>,
}

impl ManagedTorrent {
    pub fn id(&self) -> TorrentId {
        self.shared.id
    }

    pub fn name(&self) -> Option<String> {
        if let Some(m) = &*self.metadata.load() {
            return m
                .info
                .name()
                .map(|n| n.into_owned())
                .or_else(|| self.shared.magnet_name.clone());
        }
        self.shared.magnet_name.clone()
    }

    pub fn shared(&self) -> &ManagedTorrentShared {
        &self.shared
    }

    /// The resolved on-disk folder this torrent's files are written under.
    pub fn output_folder(&self) -> &Path {
        &self.shared.options.output_folder
    }

    /// Whether its metainfo marks the torrent private (BEP 27): it takes
    /// peers from its trackers alone. Nothing else makes a torrent so; a
    /// torrent whose metadata has not arrived is not.
    pub fn is_private(&self) -> bool {
        self.with_metadata(|m| m.info.info().private)
            .unwrap_or(false)
    }

    /// The torrent's row of the networks table: what kinds of peer it may
    /// hold, and where it may look for them.
    pub(crate) fn networks(&self) -> crate::session::Networks {
        crate::session::Networks::of(self.is_private(), self.shared.options.i2p.is_set()).with_rtc(
            !self.shared.options.disable_webrtc
                && self.shared.ssl.is_none()
                && self
                    .shared
                    .session
                    .upgrade()
                    .is_some_and(|s| s.rtc.is_some()),
        )
    }

    /// Where the torrent looks for peers beside its trackers: where its
    /// row allows, unless it was added without the DHT or the local
    /// network.
    pub fn discovery(&self) -> crate::session::Discovery {
        self.networks().discovery(
            self.shared.options.disable_dht,
            self.shared.options.disable_lsd,
        )
    }

    /// Whether the torrent speaks peer exchange: its row allows it, its
    /// session runs it, and it was not added without it.
    pub fn speaks_pex(&self) -> bool {
        self.networks().speaks_pex(
            self.shared
                .session
                .upgrade()
                .is_some_and(|session| !session.disable_pex),
            self.shared.options.disable_pex,
        )
    }

    /// Whether the torrent is an SSL torrent: its metainfo names the CA its
    /// peers are issued under, and every connection it makes or takes is TLS
    /// under it.
    pub fn is_ssl(&self) -> bool {
        self.shared.ssl.is_some()
    }

    /// An SSL torrent with no identity of ours under its CA: it connects to
    /// no peer and announces nowhere until one is given.
    pub fn needs_certificate(&self) -> bool {
        self.shared
            .ssl
            .as_ref()
            .is_some_and(|ssl| !ssl.has_identity())
    }

    /// The encryption the torrent's connections are made under, over the
    /// session's; `None` is the session's.
    pub fn encryption(&self) -> Option<crate::EncryptionPolicy> {
        self.shared.options.peer_opts.encryption
    }

    /// The transport order the torrent dials peers in, over the session's;
    /// `None` is the session's.
    pub fn dial_orders(&self) -> Option<crate::DialOrders> {
        self.shared.options.peer_opts.dial_orders
    }

    pub fn with_metadata<R>(
        &self,
        mut f: impl FnMut(&Arc<TorrentMetadata>) -> R,
    ) -> anyhow::Result<R> {
        let r = self.metadata.load();
        let r = r.as_ref().context(AskFault::NotResolved)?;
        Ok(f(r))
    }

    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }

    /// The torrent's v1 and v2 hashes.
    pub fn info_hashes(&self) -> InfoHashes {
        self.shared.info_hashes
    }

    /// Which hashes verify the torrent's pieces; `None` until its metadata
    /// is known.
    pub fn version(&self) -> Option<TorrentVersion> {
        self.with_metadata(|m| m.version()).ok()
    }

    /// The link to the torrent: both its hashes, its name and its trackers
    /// in tier order (libtorrent `make_magnet_uri(torrent_handle)`).
    pub fn magnet(&self) -> Magnet {
        let trackers = self
            .shared
            .tracker_tiers()
            .iter()
            .flatten()
            .map(|t| t.url.to_string())
            .collect();
        let mut magnet = Magnet::of(self.info_hashes(), self.name(), trackers);
        magnet.web_seeds = self
            .web_seeds()
            .into_iter()
            .filter(|s| s.kind == WebSeedKind::Url)
            .map(|s| s.url)
            .collect();
        magnet
    }

    /// The torrent's web seeds, but those banned for sending bad data
    /// (libtorrent `torrent_handle::url_seeds`).
    pub fn web_seeds(&self) -> Vec<WebSeed> {
        self.shared.web_seeds.list()
    }

    /// Adds a web seed, as given; false when the torrent has it (libtorrent
    /// `torrent_handle::add_url_seed`, `add_http_seed`).
    pub fn add_web_seed(&self, seed: WebSeed) -> bool {
        self.shared.web_seeds.add(seed)
    }

    /// Removes a web seed and closes its connection; false when the torrent
    /// has no such seed (libtorrent `torrent_handle::remove_url_seed`,
    /// `remove_http_seed`).
    pub fn remove_web_seed(&self, seed: &WebSeed) -> bool {
        self.shared.web_seeds.remove(seed)
    }

    /// The files fetched at all, by index: those above `Ignored`.
    pub fn only_files(&self) -> Option<Vec<usize>> {
        Some(wanted_files(&self.locked.read().files))
    }

    /// Each file's level, by index; padding is `Ignored`.
    pub fn file_priorities(&self) -> Vec<FilePriority> {
        self.locked.read().files.clone()
    }

    /// Set the level of the given files; files not named keep theirs, and
    /// padding stays `Ignored`. Every piece's priority is derived anew from
    /// the levels, which undoes any set piece by piece (libtorrent
    /// `torrent::prioritize_files`, `update_piece_priorities`). Refused,
    /// with nothing changed, if an index names no file. A change made while
    /// the files are checked holds from the check's end.
    pub fn set_file_priorities(&self, priorities: &[(usize, FilePriority)]) -> anyhow::Result<()> {
        self.prioritize_files(|files, _| {
            let count = files.len();
            for (index, priority) in priorities.iter().copied() {
                let slot = files
                    .get_mut(index)
                    .context(AskFault::NoFile { index, count })?;
                *slot = priority;
            }
            Ok(())
        })
    }

    /// Whether the first and last pieces of each wanted file go first.
    pub fn first_last_piece_first(&self) -> bool {
        self.locked.read().first_last
    }

    /// Put the first and last ceil(1% of the file / piece length) pieces of
    /// each wanted file at the top level, or, off, back at the file's
    /// (qBittorrent `TorrentImpl::setFirstLastPiecePriority`). As
    /// [`Self::set_file_priorities`], it derives every piece anew.
    pub fn set_first_last_piece_first(&self, on: bool) -> anyhow::Result<()> {
        self.prioritize_files(|_, first_last| {
            *first_last = on;
            Ok(())
        })
    }

    /// Whether pieces are picked in order; see [`Self::set_sequential`].
    pub fn sequential(&self) -> bool {
        self.shared.options.sequential.load(Ordering::Relaxed)
    }

    /// Pick the top-level pieces first, then every other wanted piece by
    /// index, in place of rarest first (libtorrent
    /// `torrent::set_sequential_download`). The running peers take it at
    /// their next pick.
    pub fn set_sequential(&self, on: bool) {
        self.shared.options.sequential.store(on, Ordering::Relaxed);
    }

    /// Whether the torrent is set to super-seed; see
    /// [`Self::set_super_seeding`]. A check that ended short of a seed
    /// turned it off.
    pub fn super_seeding(&self) -> bool {
        self.shared.options.super_seeding.load(Ordering::Relaxed)
    }

    /// Super-seed, or stop (libtorrent `torrent::set_super_seeding`). It
    /// acts only while the torrent holds every piece. Turned on, it tells
    /// the connected peers nothing; turned off, each peer that was handed a
    /// piece is told every piece we have.
    pub fn set_super_seeding(&self, on: bool) {
        match self.live() {
            Some(live) => live.set_super_seeding(on),
            None => self
                .shared
                .options
                .super_seeding
                .store(on, Ordering::Relaxed),
        }
    }

    // The one path a change to the files takes: `change` edits the levels
    // and the first-and-last switch, every piece's priority is derived from
    // them, and the torrent's pieces take it.
    fn prioritize_files(
        &self,
        change: impl FnOnce(&mut Vec<FilePriority>, &mut bool) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let metadata = self.metadata.load();
        let metadata = metadata.as_ref().context(AskFault::NotResolved)?;
        let mut g = self.locked.write();
        let mut files = g.files.clone();
        let mut first_last = g.first_last;
        change(&mut files, &mut first_last)?;
        let files = file_priorities(&metadata.file_infos, &files);
        let pieces =
            file_to_piece_priorities(metadata.lengths(), &metadata.file_infos, &files, first_last);
        match &mut g.state {
            // Taken from here as the check ends.
            ManagedTorrentState::Initializing(_) => {}
            ManagedTorrentState::Error(_) => {}
            ManagedTorrentState::None => {}
            ManagedTorrentState::Paused(p) => p.prioritize(&files, &pieces),
            ManagedTorrentState::Live(l) => l.prioritize(&files, &pieces)?,
        };
        g.files = files;
        g.first_last = first_last;
        g.piece_priorities = pieces;
        Ok(())
    }

    pub fn with_state<R>(&self, f: impl FnOnce(&ManagedTorrentState) -> R) -> R {
        f(&self.locked.read().state)
    }

    /// The fetch priority of a piece, or None if the index is out of range or
    /// the torrent is not resolved yet.
    pub fn piece_priority(&self, piece: u32) -> Option<PiecePriority> {
        let metadata = self.metadata.load();
        metadata.as_ref()?.lengths().validate_piece_index(piece)?;
        self.locked
            .read()
            .piece_priorities
            .get(piece as usize)
            .copied()
    }

    /// Set the fetch priority of the given pieces; see [`PiecePriority`]. Pieces not
    /// named keep theirs. Refused, with nothing changed, if any index is out of range.
    /// A change made while the files are checked holds from the check's end.
    pub fn set_piece_priorities(&self, priorities: &[(u32, PiecePriority)]) -> anyhow::Result<()> {
        let metadata = self.metadata.load();
        let metadata = metadata.as_ref().context(AskFault::NotResolved)?;
        let priorities = validate_piece_priorities(metadata.lengths(), priorities)?;

        let mut g = self.locked.write();
        match &mut g.state {
            // Taken from here as the check ends.
            ManagedTorrentState::Initializing(_) => {}
            ManagedTorrentState::Error(_) => {}
            ManagedTorrentState::None => {}
            ManagedTorrentState::Paused(p) => {
                p.set_piece_priorities(priorities.iter().copied());
            }
            ManagedTorrentState::Live(l) => {
                l.set_piece_priorities(priorities.iter().copied())?;
            }
        };

        for (index, priority) in priorities {
            g.piece_priorities[index.get_usize()] = priority;
        }
        Ok(())
    }

    /// The torrent's upload and download caps; None is unlimited.
    pub fn ratelimits(&self) -> LimitsConfig {
        self.shared.options.ratelimits.get_config()
    }

    /// Change the torrent's upload and download caps (None is unlimited). Takes
    /// effect on the next acquire of every connected peer, without reconnecting,
    /// and is kept across pause/unpause. Use `Session::update_ratelimits` to also
    /// persist it.
    pub fn set_ratelimits(&self, limits: LimitsConfig) {
        self.shared.options.ratelimits.set_config(limits);
    }

    pub(crate) fn with_state_mut<R>(&self, f: impl FnOnce(&mut ManagedTorrentState) -> R) -> R {
        let mut g = self.locked.write();
        let r = f(&mut g.state);
        self.state_change_notify.notify_waiters();
        r
    }

    // The torrent's next change of state from now on. The wait is enabled
    // here, so a change between this call and its await is not missed.
    pub(crate) fn next_state_change(&self) -> Pin<Box<Notified<'_>>> {
        let mut changed = Box::pin(self.state_change_notify.notified());
        changed.as_mut().enable();
        changed
    }

    pub(crate) fn with_chunk_tracker<R>(
        &self,
        f: impl FnOnce(&ChunkTracker) -> R,
    ) -> anyhow::Result<R> {
        let g = self.locked.read();
        match &g.state {
            ManagedTorrentState::Paused(p) => Ok(f(&p.chunk_tracker)),
            ManagedTorrentState::Live(l) => Ok(f(l
                .lock_read("chunk_tracker")
                .get_chunks()
                .context("error getting chunks")?)),
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => bail!(AskFault::NoTracker),
        }
    }

    /// What the torrent has written of its data, for a later run to start
    /// from (libtorrent `torrent::write_resume_data`); None while it is
    /// checked or stopped by an error.
    pub fn checkpoint(&self) -> Option<initializing::Checkpoint> {
        match &self.locked.read().state {
            ManagedTorrentState::Paused(p) => Some(
                p.chunk_tracker
                    .checkpoint(&*p.files, p.metadata.file_infos.len()),
            ),
            ManagedTorrentState::Live(l) => l.checkpoint().ok(),
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => None,
        }
    }

    /// The peers and bans a restart is to begin with (libtorrent
    /// `torrent::write_resume_data`); None while it is stopped by an error.
    pub fn resume_peers(&self) -> Option<live::peers::ResumePeers> {
        self.with_state(|s| match s {
            ManagedTorrentState::Initializing(init) => Some(init.resume_peers()),
            ManagedTorrentState::Paused(paused) => Some(paused.peers.resume_peers()),
            ManagedTorrentState::Live(live) => Some(live.resume_peers()),
            ManagedTorrentState::Error(_) | ManagedTorrentState::None => None,
        })
    }

    /// The torrent's connections to peers, by address (libtorrent
    /// `torrent_handle::get_peer_info`); none while it is not live.
    pub fn peers(&self) -> Vec<live::peer::info::PeerInfo> {
        self.live().map_or_default(|live| live.peer_infos())
    }

    /// Hands each of `peers`, which the operator named, to the running
    /// torrent's peer list (libtorrent `torrent_handle::connect_peer`): it
    /// is dialled through the torrent's own connect path, on its route,
    /// under its filters. Returns how many were handed: none while the
    /// torrent does not run, and none for a private torrent, which takes
    /// peers from its trackers alone.
    pub fn add_operator_peers(&self, peers: &[SocketAddr]) -> usize {
        if self.is_private() {
            return 0;
        }
        let Some(live) = self.live() else {
            return 0;
        };
        for peer in peers {
            live.add_peer(*peer, crate::PeerSourceFlag::Operator);
        }
        peers.len()
    }

    /// Bans each of `ips` on the torrent's peer list: a connection to a
    /// peer at one closes now, and none is made or taken from then on,
    /// across a pause and a restart (libtorrent `torrent::ban_peer`).
    /// Returns the peers and bans its next start begins with, to be saved;
    /// None while the torrent is stopped by an error and holds no list.
    /// Refused whole, with nothing banned, when the torrent would hold more
    /// than [`live::peers::MAX_OPERATOR_BANS`] addresses the operator banned.
    pub fn try_ban_peers(
        &self,
        ips: &[std::net::IpAddr],
    ) -> Result<Option<live::peers::ResumePeers>, live::peers::TooManyBans> {
        // Under the state lock, so a pause or start moves the list with the
        // bans in it, and no other ban of the operator's comes between the
        // check and the bans.
        let mut g = self.locked.write();
        Ok(match &mut g.state {
            ManagedTorrentState::Initializing(init) => {
                init.operator_room(ips)?;
                ips.iter().for_each(|ip| init.ban_peer(*ip));
                Some(init.resume_peers())
            }
            ManagedTorrentState::Paused(paused) => {
                paused.peers.operator_room(ips)?;
                ips.iter().for_each(|ip| paused.peers.ban(*ip));
                Some(paused.peers.resume_peers())
            }
            ManagedTorrentState::Live(live) => {
                live.operator_room(ips)?;
                ips.iter().for_each(|ip| live.ban_peer(*ip));
                Some(live.resume_peers())
            }
            ManagedTorrentState::Error(_) | ManagedTorrentState::None => None,
        })
    }

    /// Whether the torrent's list has room for the operator to ban each of
    /// `ips`, as [`ManagedTorrent::try_ban_peers`] checks it, banning
    /// nothing; None while the torrent is stopped by an error and holds no
    /// list.
    pub fn operator_room(
        &self,
        ips: &[std::net::IpAddr],
    ) -> Option<Result<(), live::peers::TooManyBans>> {
        self.with_state(|s| match s {
            ManagedTorrentState::Initializing(init) => Some(init.operator_room(ips)),
            ManagedTorrentState::Paused(paused) => Some(paused.peers.operator_room(ips)),
            ManagedTorrentState::Live(live) => Some(live.operator_room(ips)),
            ManagedTorrentState::Error(_) | ManagedTorrentState::None => None,
        })
    }

    /// [`ManagedTorrent::try_ban_peers`] within the bound, for tests.
    #[cfg(test)]
    pub(crate) fn ban_peers(&self, ips: &[std::net::IpAddr]) -> Option<live::peers::ResumePeers> {
        self.try_ban_peers(ips)
            .expect("within the operator's bound")
    }

    /// Get the live state if the torrent is live.
    /// The gauges of the torrent's running run, read without its lock; none
    /// while it does not run.
    pub fn gauges(&self) -> Option<Arc<RunGauges>> {
        self.shared.run.load_full()
    }

    /// The running run, read without the torrent's lock. It is still given
    /// while a pause is ending the run, until the run holds nothing.
    pub(crate) fn running(&self) -> Option<Arc<TorrentStateLive>> {
        self.shared.run.load().as_ref()?.live.upgrade()
    }

    /// The torrent's files moved while it runs: its reads take the turns of
    /// the volume they are on now, from here on. Nothing to do for a
    /// torrent not running; its next run asks for the turns when it starts.
    pub fn files_moved(&self) {
        if let Some(live) = self.live() {
            live.files_moved();
        }
    }

    /// Keeps `kept`, a connection of its metadata fetch's that finished
    /// opening after the torrent was built, while the torrent checks its
    /// files, under the torrent's connection limit and one connection to an
    /// address (its port too when `many_per_ip`). Once a pause is asked it
    /// keeps none: libtorrent closes every connection of a torrent paused
    /// while it checks (`torrent::do_pause`, `disconnect_all`).
    pub(crate) fn keep_while_checking(
        &self,
        kept: crate::peer_info_reader::KeptConnection,
        many_per_ip: bool,
    ) -> Result<(), crate::peer_info_reader::NotKept> {
        // Held across the keep, so a pause clears what it keeps.
        let g = self.locked.read();
        let pausing = g.paused
            || matches!(&g.state, ManagedTorrentState::Initializing(init) if init.is_pause_requested());
        // Nor does a torrent keep a peer of a kind its row of the networks
        // table does not hold: one a tracker put on I2P keeps no IP peer.
        let off_network = kept
            .handed
            .checked
            .peer
            .network()
            .is_some_and(|network| !self.networks().holds(network));
        if pausing || off_network {
            return Err(crate::peer_info_reader::NotKept::NotChecking(Box::new(
                kept,
            )));
        }
        self.shared.fetch_connections.keep(
            kept,
            &self.shared.options.peer_opts,
            self.shared.peer_limit(),
            many_per_ip,
        )
    }

    /// Whether its files are being checked, or wait their turn to be, with
    /// no pause asked; or, added to run, its check is still to start.
    #[cfg(test)]
    pub(crate) fn is_checking(&self) -> bool {
        let g = self.locked.read();
        matches!(
            &g.state,
            ManagedTorrentState::Initializing(init)
                if (init.is_checking() || !g.paused) && !init.is_pause_requested()
        )
    }

    pub fn live(&self) -> Option<Arc<TorrentStateLive>> {
        let g = self.locked.read();
        match &g.state {
            ManagedTorrentState::Live(live) => Some(live.clone()),
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Paused(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => None,
        }
    }

    /// A piece put in the storage by hand is had, in a running torrent or a
    /// paused one, as one fetched and stored is; nothing for one had
    /// already, or for a torrent that counts none, as while its files are
    /// checked.
    #[cfg(feature = "test-support")]
    pub fn stored_by_hand(&self, piece: u32) -> anyhow::Result<()> {
        let mut g = self.locked.write();
        let paused = match &mut g.state {
            ManagedTorrentState::Live(live) => {
                let live = Arc::clone(live);
                drop(g);
                return live.stored_by_hand(piece);
            }
            ManagedTorrentState::Paused(paused) => paused,
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => return Ok(()),
        };
        let Some(id) = paused.metadata.lengths().validate_piece_index(piece) else {
            bail!(AskFault::NoPiece { piece });
        };
        if paused.chunk_tracker.is_piece_have(id) {
            return Ok(());
        }
        let whole = paused.piece_written(id, &Default::default(), false);
        let files = paused.files.clone();
        drop(g);
        for file in whole {
            files.on_file_completed(file);
        }
        Ok(())
    }

    fn stop_with_error(&self, error: anyhow::Error) {
        let mut g = self.locked.write();

        match g.state.take() {
            ManagedTorrentState::Live(live) => {
                if let Err(err) = live.pause() {
                    warn!(
                        id = self.shared.id,
                        "error pausing live torrent during fatal error handling: {err:#}",
                    );
                }
                stop_announcing(&g);
            }
            ManagedTorrentState::Error(e) => {
                warn!(
                    id = self.shared.id,
                    "bug: torrent already was in error state when trying to stop it. Previous error was: {e:#}",
                );
            }
            ManagedTorrentState::None => {
                warn!(
                    id = self.shared.id,
                    "bug: torrent encountered in None state during fatal error handling"
                )
            }
            ManagedTorrentState::Initializing(_) | ManagedTorrentState::Paused(_) => {}
        };

        self.state_change_notify.notify_waiters();

        g.state = ManagedTorrentState::Error(Arc::new(error))
    }

    /// start_paused: if set, the torrent will initialize (check file integrity), but will not start.
    /// It finds its peers as it goes live, from the session, which takes
    /// over the tracker task it holds (see `held_trackers`).
    pub(crate) fn start(self: &Arc<Self>, start_paused: bool) -> Result<(), RunFault> {
        fn _start<'a>(
            t: &'a Arc<ManagedTorrent>,
            start_paused: bool,
            session: Arc<Session>,
            g: Option<parking_lot::RwLockWriteGuard<'a, ManagedTorrentLocked>>,
            token: CancellationToken,
        ) -> Result<(), RunFault> {
            let mut g = g.unwrap_or_else(|| t.locked.write());

            match &g.state {
                ManagedTorrentState::Live(_) => Err(RunFault::AlreadyLive),
                ManagedTorrentState::Initializing(init) => {
                    let init = init.clone();
                    init.clear_pause_request();
                    if !init.try_start_check() {
                        return Ok(());
                    }
                    // The connections the torrent has, its fetch's, are
                    // kept for the run while the files are checked
                    // (libtorrent keeps a checking torrent's connections,
                    // `torrent::files_checked`); a peer that connects anew
                    // is refused until it is live (`torrent::attach_peer`).
                    t.shared.fetch_connections.open();

                    let t = t.clone();
                    let span = t.shared().span.clone();
                    let token = token.clone();

                    spawn_with_cancel(
                        debug_span!(parent: span.clone(), "initialize_and_start"),
                        "initialize_and_start",
                        token.clone(),
                        async move {
                            // Only hashing the files waits its turn
                            // (`TorrentStateInitializing::resume_or_check`):
                            // a torrent its resume data vouches for starts
                            // beside the others.
                            // Readers of the state see it move to checking
                            // the files as the check waits its turn.
                            let check_result = init
                                .check(&|| {
                                    t.shared.full_check_begins(
                                        &init.files,
                                        init.metadata.file_infos.len(),
                                    );
                                    t.state_change_notify.notify_waiters()
                                })
                                .await;

                            match check_result {
                                Ok(mut paused) => {
                                    // The connections the fetch kept stop
                                    // being kept alive, a write under way
                                    // done, before the live torrent takes
                                    // them.
                                    t.shared.fetch_connections.stop().await;
                                    let mut g = t.locked.write();
                                    let ManagedTorrentState::Initializing(checked) = &g.state
                                    else {
                                        debug!(
                                            "no need to start torrent anymore, as it switched state from initializing"
                                        );
                                        drop(t.shared.held_trackers.lock().take());
                                        return Ok(());
                                    };

                                    paused.peers = checked.take_peers();
                                    // The levels as they are now: they may
                                    // have changed since the check began.
                                    paused.prioritize(&g.files, &g.piece_priorities);
                                    let seed = paused.chunk_tracker.bytes_left() == 0;
                                    t.shared.completion.checked(seed, checked.is_full_check());
                                    // A check that ends short of a seed
                                    // turns super-seeding off (libtorrent
                                    // `torrent::files_checked`).
                                    if !seed {
                                        t.shared
                                            .options
                                            .super_seeding
                                            .store(false, Ordering::Relaxed);
                                    }
                                    g.state = ManagedTorrentState::Paused(Box::new(paused));
                                    t.state_change_notify.notify_waiters();
                                    // The checked torrent goes live only if it
                                    // is still asked to run: a pause or start
                                    // made during the check overrides the one
                                    // the check began with (libtorrent
                                    // torrent.cpp:9739-9746 and :2371, v2.0.15,
                                    // gate every step on `m_paused` as it is
                                    // now).
                                    //
                                    // A pause asked of the check itself
                                    // that it had no place left to stop at
                                    // (`forget_for_recheck`, come as the
                                    // check was past its saved state) is
                                    // one too: the torrent stays paused
                                    // for the one that asked, and says
                                    // nothing to a tracker or a peer.
                                    let start_paused = g.paused || init.is_pause_requested();
                                    _start(&t, start_paused, session, Some(g), token)
                                }
                                Err(err) => {
                                    if init.is_pause_requested() {
                                        // The torrent stays initializing
                                        // and checks again once started.
                                        // A check that ends otherwise
                                        // leaves the state with the
                                        // torrent it read for, so no
                                        // reader sees it end early.
                                        init.finish_check();
                                        t.shared.not_going_live();
                                        debug!("initial check paused");
                                        t.state_change_notify.notify_waiters();
                                        return Ok(());
                                    }

                                    // The files shut under the check
                                    // (`FilesShut`): what it could not
                                    // read is not missing, so it passes
                                    // nothing and starts nothing. Every
                                    // piece is forgotten, which opens the
                                    // files, and the torrent waits to be
                                    // checked by whoever changed them, or
                                    // by the next start: no tracker and no
                                    // peer hears of a torrent that has
                                    // none of its pieces.
                                    if crate::storage::FilesShut::refused_in(&err) {
                                        let mut g = t.locked.write();
                                        if let ManagedTorrentState::Initializing(now) = &g.state
                                            && Arc::ptr_eq(now, &init)
                                        {
                                            g.state = match t
                                                .checking_everything(&g, init.take_peers())
                                            {
                                                Ok(again) => {
                                                    ManagedTorrentState::Initializing(again)
                                                }
                                                Err(error) => {
                                                    ManagedTorrentState::Error(error.stopped_on())
                                                }
                                            };
                                        }
                                        drop(g);
                                        t.shared.not_going_live();
                                        debug!("check ended: the files were shut under it");
                                        t.state_change_notify.notify_waiters();
                                        return Ok(());
                                    }

                                    let err = Arc::new(err);
                                    t.shared.not_going_live();
                                    t.locked.write().state =
                                        ManagedTorrentState::Error(err.clone());
                                    t.state_change_notify.notify_waiters();
                                    Err(RunFault::Check(err))
                                }
                            }
                        },
                    );
                    Ok(())
                }
                ManagedTorrentState::Paused(_) => {
                    // The connections the metadata fetch kept go live with
                    // the torrent, or close.
                    if start_paused {
                        t.shared.not_going_live();
                        return Ok(());
                    }
                    // An SSL torrent goes live only with an identity to
                    // present; until it has one it waits here, asking no
                    // peer and no tracker.
                    if t.needs_certificate() {
                        t.shared.not_going_live();
                        return Ok(());
                    }
                    // A session that has begun to stop has paused its
                    // torrents and waits on their trackers' `stopped`: a run
                    // started now would never be stopped, and its trackers
                    // would hear `started` from a session going away.
                    if session.is_stopping() {
                        t.shared.not_going_live();
                        return Err(RunFault::SessionStopping);
                    }
                    // The run takes the peer source the session makes for
                    // it now, as it starts, over the tracker task the
                    // torrent held, if it held one.
                    let goes_on = t.shared.held_trackers.lock().is_some();
                    let peer_rx = session.peer_source_managed_torrent(t, true);
                    let paused = g.state.take().assert_paused();
                    // What the connections kept while it checked received
                    // counts in what the torrent moved. A run that starts a
                    // new presence at its trackers announces none of it:
                    // libtorrent clears the stats as it starts announcing
                    // (`torrent::start_announcing`, src/torrent.cpp:10351-10353,
                    // v2.0.15).
                    if !goes_on {
                        t.shared.take_unasked();
                    }
                    // The run's announces count from here, unless it is the
                    // first after a session handed them over: those go on.
                    if !t
                        .shared
                        .handed_over
                        .swap(false, std::sync::atomic::Ordering::Relaxed)
                    {
                        // In one hold of what the torrent moved, so a late
                        // count of the run before lands wholly before this
                        // presence or knows that it began.
                        let moved = t.shared.moved.lock();
                        *t.shared.announced_from.lock() = *moved;
                        t.shared
                            .presence
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        drop(moved);
                        t.shared.announcing.forget();
                    }
                    // One that goes on with the presence its fetch began
                    // announces it: libtorrent counts it on arrival, in the
                    // stats a magnet's announces carry on with as it goes
                    // live (`torrent::start_announcing` returns early while
                    // announcing, src/torrent.cpp:10330, v2.0.15).
                    t.shared.take_unasked();
                    let (tx, rx) = tokio::sync::oneshot::channel();
                    let live = TorrentStateLive::new(paused, tx, token.clone())?;
                    g.state = ManagedTorrentState::Live(live.clone());
                    t.state_change_notify.notify_waiters();

                    spawn_fatal_errors_receiver(t, rx, token);
                    if let Some(peer_rx) = peer_rx {
                        if let (Some(before), Some(now)) = (&g.trackers, &peer_rx.trackers) {
                            now.follow(before);
                        }
                        spawn_peer_adder(&live, peer_rx.peers);
                        if let Some(trackers) = &peer_rx.trackers
                            && live.owes_untracked()
                        {
                            spawn_untracked_drop(&live, trackers.subscribe());
                        }
                        g.trackers = peer_rx.trackers;
                        // Its task was made with the trackers as they were
                        // then (a check may have run since): an edit made
                        // meanwhile reached the last run's table, not this
                        // one. Read under the lock that `replace_trackers`
                        // reads the table under, after it saved the tiers:
                        // an edit is here, or finds this table. libtorrent
                        // keeps one list, edited while it checks, and
                        // `start_announcing` announces to it as it stands
                        // (torrent.cpp:6004, :8884, :10346, v2.0.15).
                        if let Some(trackers) = &g.trackers {
                            trackers.catch_up(
                                session.announce_tiers(t.shared.tracker_tiers(), t.networks()),
                            );
                        }
                    }
                    Ok(())
                }
                ManagedTorrentState::Error(_) => {
                    // After an error the data is no longer vouched for: check it.
                    let initializing = t.checking_everything(&g, Default::default())?;
                    g.state = ManagedTorrentState::Initializing(initializing);
                    t.state_change_notify.notify_waiters();

                    // Recurse.
                    _start(t, start_paused, session, Some(g), token)
                }
                ManagedTorrentState::None => Err(RunFault::NoState),
            }
        }

        let session = self.shared.session.upgrade().ok_or(RunFault::SessionGone)?;
        let mut g = self.locked.write();
        if !start_paused && session.is_stopping() {
            return Err(RunFault::SessionStopping);
        }
        g.paused = start_paused;
        let cancellation_token = session.cancellation_token().child_token();

        _start(self, start_paused, session, Some(g), cancellation_token)
    }

    pub fn is_paused(&self) -> bool {
        self.locked.read().paused
    }

    /// Every tracker of the latest live run and how announcing to it went.
    /// Empty when the torrent has not run with trackers yet. While paused, the
    /// last outcomes stay readable and nothing is in flight.
    pub fn tracker_announces(&self) -> Vec<crate::tracker::TrackerAnnounce> {
        self.tracker_status().map_or_default(|t| t.announces())
    }

    /// The torrent's trackers become `tiers`, each kept where, and as
    /// whoever, first named it: its next run announces to them, and a running torrent does from now on (see
    /// [`crate::tracker::TrackerStatus::replace`]). The table of its latest
    /// run lists them at once.
    pub fn replace_trackers(&self, tiers: Vec<Vec<crate::tracker::Tracker>>) {
        let tiers = crate::tracker::tidy_tiers(tiers);
        *self.shared.tracker_tiers.write() = tiers.clone();
        // A tracker on I2P puts the torrent on I2P before any tracker is
        // announced to: the table below is its I2P row's.
        if crate::AddTorrentOptions::on_i2p(&tiers) {
            self.mark_i2p();
        }
        let (Some(status), Some(session)) = (self.tracker_status(), self.shared.session.upgrade())
        else {
            return;
        };
        status.replace(session.announce_tiers(tiers, self.networks()));
    }

    /// Whether the torrent is on I2P: one of its trackers is, or was since
    /// it was added. A restore keeps it with
    /// [`AddTorrentOptions::i2p`](crate::AddTorrentOptions::i2p).
    pub fn is_i2p(&self) -> bool {
        self.shared.options.i2p.is_set()
    }

    /// Puts the torrent on I2P for good, its row of the networks table the
    /// I2P one from now. A torrent that was not ends there what it may do
    /// only off I2P, as it would never have begun it added on I2P: its
    /// connections held while it checks close, a held tracker task keeps
    /// only its trackers on I2P, and a live run moves onto the row
    /// ([`TorrentStateLive::moved_to_i2p`]). Its DHT and local discovery
    /// end with the mark ([`crate::session::Session`]'s finders watch it).
    pub(crate) fn mark_i2p(&self) {
        if !self.shared.options.i2p.set() {
            return;
        }
        debug!("a tracker on I2P put the torrent on I2P");
        if let Some(status) = self.tracker_status() {
            status.end_rtc_for_i2p();
        }
        if let Some(session) = self.shared.session.upgrade() {
            session.end_rtc(self.shared.info_hashes);
        }
        self.shared.fetch_connections.clear();
        let held = self
            .shared
            .held_trackers
            .lock()
            .as_ref()
            .map(|task| task.status.clone());
        if let (Some(session), Some(status)) = (self.shared.session.upgrade(), held) {
            status.end_rtc_for_i2p();
            status.replace(session.announce_tiers(self.shared.tracker_tiers(), self.networks()));
        }
        if let Some(live) = self.live() {
            live.moved_to_i2p();
        }
    }

    /// Adds `tiers` after the torrent's last tier, a tracker it has already
    /// left where it is, as whoever named it.
    pub fn add_trackers(&self, tiers: Vec<Vec<crate::tracker::Tracker>>) {
        let current = self.shared.tracker_tiers();
        self.replace_trackers(crate::tracker::added_tiers(&current, tiers));
    }

    /// Removes `urls` from the torrent's trackers, through
    /// `replace_trackers`.
    pub fn remove_trackers(&self, urls: &[url::Url]) {
        let current = self.shared.tracker_tiers();
        self.replace_trackers(crate::tracker::without_trackers(&current, urls));
    }

    /// Brings the next announce forward to `after` from now, to every
    /// tracker or to `tracker` alone (libtorrent
    /// `torrent_handle::force_reannounce`); see
    /// [`crate::tracker::TrackerStatus::reannounce`]. Nothing happens unless
    /// the torrent runs. False when `tracker` is not one of the torrent's.
    pub fn force_reannounce(
        &self,
        after: Duration,
        tracker: Option<&url::Url>,
        ignore_min_interval: bool,
    ) -> bool {
        let known = tracker.is_none_or(|t| {
            self.shared
                .tracker_tiers
                .read()
                .iter()
                .flatten()
                .any(|u| &u.url == t)
        });
        if known {
            let ask = |announcing: &crate::Announcing| announcing.ask_now(tracker);
            if let Some(status) = self.announcing_now(ignore_min_interval, ask) {
                status.reannounce(after, tracker, ignore_min_interval);
            }
        }
        known
    }

    // The announces of the running run, or of the task the torrent holds
    // while it checks. One whose announces are yet to begin has none: `ask`
    // has its trackers asked as they do, whatever they were left to wait,
    // if `at_once`.
    fn announcing_now(
        &self,
        at_once: bool,
        ask: impl FnOnce(&crate::Announcing),
    ) -> Option<crate::tracker::TrackerStatus> {
        // A run takes the held task, and what it goes on from, under this.
        let locked = self.locked.read();
        if let Some(status) = &locked.trackers {
            return Some(status.clone());
        }
        if let Some(held) = self.shared.held_trackers.lock().as_ref() {
            return Some(held.status.clone());
        }
        if at_once {
            ask(&self.shared.announcing);
        }
        None
    }

    /// [`Self::force_reannounce`] to each of `trackers` alone, in their
    /// order, with one pass over the torrent's trackers and one publish of
    /// its table (`TrackerStatus::reannounce_each`). Those that are not the
    /// torrent's are passed over.
    pub fn force_reannounce_each(
        &self,
        after: Duration,
        trackers: &[url::Url],
        ignore_min_interval: bool,
    ) {
        let known: Vec<url::Url> = {
            let tiers = self.shared.tracker_tiers.read();
            let listed: std::collections::HashSet<&url::Url> =
                tiers.iter().flatten().map(|u| &u.url).collect();
            trackers
                .iter()
                .filter(|t| listed.contains(t))
                .cloned()
                .collect()
        };
        if known.is_empty() {
            return;
        }
        let ask = |announcing: &crate::Announcing| {
            for tracker in &known {
                announcing.ask_now(Some(tracker));
            }
        };
        if let Some(status) = self.announcing_now(ignore_min_interval, ask) {
            status.reannounce_each(after, &known, ignore_min_interval);
        }
    }

    /// Starts a new DHT announce of the running torrent under each of its
    /// hashes (libtorrent `torrent_handle::force_dht_announce`).
    pub fn force_dht_announce(&self) {
        self.shared.dht_announce.send_replace(());
    }

    /// The announce table behind [`Self::tracker_announces`], to wait for
    /// changes with [`crate::tracker::TrackerStatus::subscribe`]. A new live run
    /// brings a new table.
    pub fn tracker_status(&self) -> Option<crate::tracker::TrackerStatus> {
        self.locked.read().trackers.clone()
    }

    /// A route move, or an outage of the route, is about to take the torrent
    /// out of this session, to be added to another under its identity. Only
    /// WebSocket trackers hear `stopped` on the old route, and none once the
    /// session withholds it. The new session continues with its
    /// counters running on and no `started` sent again to a tracker that
    /// answered one. A torrent not announcing hands nothing over: its next
    /// run is a start. One stopped since `leave` was taken (see
    /// [`crate::identity::Announcing::leaving`]) hands nothing over either:
    /// its trackers hear `stopped` as it is removed. Call it just before
    /// removing the torrent from this session.
    pub fn hand_over(&self, leave: crate::identity::Leave) {
        // WebSocket stops read the torrent's counters. Release the state
        // lock first so those reads cannot block behind a waiting writer.
        let trackers = self.tracker_status();
        let from = *self.shared.announced_from.lock();
        let handed = trackers.is_some_and(|trackers| {
            trackers.hand_over(&self.shared.announcing, leave, self.shared.peer_id, from)
        });
        if !handed {
            self.shared.announcing.forget();
        }
    }

    // A run that checks every piece and trusts nothing saved, on files
    // opened again, founded on `peers`: the restart after an error, and a
    // forced recheck.
    fn checking_everything(
        &self,
        g: &ManagedTorrentLocked,
        peers: live::peers::PeerList,
    ) -> Result<Arc<TorrentStateInitializing>, RunFault> {
        let metadata = self.metadata.load_full().ok_or(RunFault::NoMetadata)?;
        let files = self
            .shared
            .storage_factory
            .create_and_init(self.shared(), &metadata)
            .map_err(|error| RunFault::Storage(Arc::new(error)))?;
        // A check of every piece ends seed mode: from here a piece is had
        // when the check finds it (libtorrent `torrent::force_recheck` and
        // `torrent::leave_seed_mode`).
        self.shared.options.seed.leave();
        // Every piece is forgotten before anything is checked, so nothing
        // the storage saves from here vouches for one the check has not
        // found (libtorrent `torrent::force_recheck`: `set_have_all(false)`,
        // `m_add_torrent_params.reset()`).
        files
            .on_check_everything()
            .context("the storage did not forget its pieces")
            .map_err(|error| RunFault::NotForgotten(Arc::new(error)))?;
        Ok(Arc::new(TorrentStateInitializing::new(
            self.shared.clone(),
            metadata,
            Some(wanted_files(&g.files)),
            files,
            initializing::InitialCheck::Full,
            Some(g.piece_priorities.clone()),
            peers,
        )))
    }

    /// Forget every piece and check them all again, trusting no checkpoint
    /// or saved state (libtorrent `torrent::force_recheck`): the connections
    /// close, the announces stop, the peer list stays, and the files are
    /// opened again. Nothing happens while the torrent is being checked
    /// already. The check runs on the next [`Self::start`].
    pub(crate) fn recheck(&self) -> Result<(), RunFault> {
        let mut g = self.locked.write();
        if matches!(g.state, ManagedTorrentState::Initializing(_)) {
            return Ok(());
        }
        self.forget(&mut g)
    }

    // Every piece forgotten, the connections closed, and the torrent left
    // to check them all on its next start. Not for a check under way: its
    // reads would be had after this forgot them.
    fn forget(&self, g: &mut ManagedTorrentLocked) -> Result<(), RunFault> {
        let peers = match &g.state {
            ManagedTorrentState::Initializing(init) => init.take_peers(),
            ManagedTorrentState::Live(live) => {
                let peers = ended(live)?.peers;
                stop_announcing(g);
                peers
            }
            ManagedTorrentState::Paused(_) => g.state.take().assert_paused().peers,
            ManagedTorrentState::Error(_) => Default::default(),
            ManagedTorrentState::None => return Err(RunFault::NoState),
        };
        // A storage that could not forget its pieces leaves the torrent
        // in error, with the reason, for whoever reads its state: its
        // next start checks every piece (`start`). Never paused with
        // nothing to say so, and nobody to start it.
        let forgotten = match self.checking_everything(g, peers) {
            Ok(init) => {
                g.state = ManagedTorrentState::Initializing(init);
                Ok(())
            }
            Err(error) => {
                g.state = ManagedTorrentState::Error(error.clone().stopped_on());
                Err(error)
            }
        };
        self.state_change_notify.notify_waiters();
        forgotten
    }

    /// [`Self::recheck`] for files that changed under the torrent, as a
    /// move that kept a file already at the new place changes them
    /// (libtorrent `torrent::on_storage_moved` on `need_full_check`): no
    /// piece stays had, whatever the torrent was doing. A check under way
    /// read the files as they were, so it is stopped first, and what it
    /// found is forgotten with the rest; one that waited its turn or had
    /// not begun is replaced by a check of every piece. No peer stays
    /// connected, and none is served, until the check that the next
    /// [`Self::start`] runs has passed a piece.
    ///
    /// It waits only for a check that is reading to stop at its next piece,
    /// and holds no lock while it waits. A session that stops meanwhile
    /// drops the check with no word to those who wait on it: the wait ends
    /// with an error then, and nothing is forgotten.
    pub async fn forget_for_recheck(&self) -> Result<(), RunFault> {
        let stopping = self
            .shared
            .session
            .upgrade()
            .ok_or(RunFault::SessionGoneForCheck)?
            .cancellation_token()
            .clone();
        loop {
            let stopped = self.next_state_change();
            {
                let mut g = self.locked.write();
                match &g.state {
                    ManagedTorrentState::Initializing(init) if init.is_checking() => {
                        init.request_pause();
                    }
                    ManagedTorrentState::Initializing(_)
                    | ManagedTorrentState::Paused(_)
                    | ManagedTorrentState::Live(_)
                    | ManagedTorrentState::Error(_)
                    | ManagedTorrentState::None => return self.forget(&mut g),
                }
            }
            tokio::select! {
                biased;
                _ = stopped => {}
                _ = stopping.cancelled() => {
                    return Err(RunFault::CheckNotStopped);
                }
            }
        }
    }

    /// Whether the torrent is in seed mode (see
    /// [`crate::AddTorrentOptions::seed_mode`]).
    pub fn seed_mode(&self) -> bool {
        self.shared.options.seed.on()
    }

    /// The pieces that passed their check while the torrent is in seed mode,
    /// to add it with again (see [`crate::AddTorrentOptions::seed_verified`];
    /// libtorrent `torrent::verified`, saved as `verified_pieces`). None once
    /// seed mode ended.
    pub fn seed_verified(&self) -> Option<BF> {
        self.shared.options.seed.verified()
    }

    /// `f` while the torrent stays in seed mode, which it stays in until `f`
    /// returns; None once it left it. What the storage is given under it
    /// cannot cross a check of every piece. Peers' requests wait on `f`, so
    /// it reads nothing from disk.
    pub fn while_seeding<T>(&self, f: impl FnOnce() -> T) -> Option<T> {
        self.shared.options.seed.while_on(f)
    }

    /// A piece of a seed-mode torrent checked now, as a peer's request
    /// checks it before the piece is served (libtorrent
    /// `peer_connection::fill_send_buffer`), whether the torrent runs or is
    /// paused: true when it passed, now or before, and the storage heard
    /// [`crate::storage::TorrentStorage::on_piece_checked`] when it passed
    /// now. One that fails ends seed mode and every piece is checked again
    /// (libtorrent `torrent::leave_seed_mode` with `check_files`); until
    /// that check begins, every piece is answered false. None
    /// while the torrent neither runs nor is paused, or for no piece of it.
    ///
    /// Blocks its thread: it reads the piece from disk, and it waits for a
    /// blocking permit and for another's check of the piece without
    /// yielding. Call it off the async runtime, as from
    /// [`tokio::task::spawn_blocking`], never on a runtime's worker or on a
    /// uTP thread.
    pub fn check_seeded(&self, piece: u32) -> Option<anyhow::Result<bool>> {
        use seed_mode::Ask;
        crate::spawn_utils::no_block_on_utp_thread();
        let metadata = self.metadata.load();
        let piece = metadata.as_ref()?.lengths().validate_piece_index(piece)?;
        let seed = &self.shared.options.seed;
        let left = loop {
            if let Some(live) = self.live() {
                match live.check_seeded(piece) {
                    // The run was paused before the check began: the
                    // torrent is looked at again, paused or running anew.
                    // A run that ended and is still the torrent's, as at
                    // the session's end, gives its error.
                    Err(_)
                        if live.ended()
                            && !self.live().is_some_and(|now| Arc::ptr_eq(&now, &live)) =>
                    {
                        continue;
                    }
                    checked => return Some(checked),
                }
            }
            if !matches!(self.locked.read().state, ManagedTorrentState::Paused(_)) {
                return None;
            }
            match seed.ask(piece) {
                Ask::Served => return Some(Ok(true)),
                Ask::Refused => return Some(Ok(false)),
                Ask::Unchecked => {}
            }
            // One read turn of the torrent's volume for the read, as a
            // running torrent's check of the piece holds. It is waited
            // for after the torrent's state is let go, so nothing that
            // would change or read that state waits with it; the state is
            // looked at again once the turn is had.
            let turns = match &self.locked.read().state {
                ManagedTorrentState::Paused(paused) => paused.files.read_turns(),
                ManagedTorrentState::Initializing(_)
                | ManagedTorrentState::Live(_)
                | ManagedTorrentState::Error(_)
                | ManagedTorrentState::None => continue,
            };
            let _turn = seed_mode::read_turn(&self.shared.spawner, &turns);
            let g = self.locked.read();
            let ManagedTorrentState::Paused(paused) = &g.state else {
                continue;
            };
            match seed.ask(piece) {
                Ask::Served => return Some(Ok(true)),
                Ask::Refused => return Some(Ok(false)),
                Ask::Unchecked => {}
            }
            let rewritten = seed.rewritten(piece);
            let ops = crate::file_ops::FileOps::new(
                &paused.metadata,
                &*paused.files,
                self.shared.options.disable_v1_hashes,
            );
            let verdict = seed_mode::counted_read(
                &self.shared.spawner,
                u64::from(paused.metadata.lengths().piece_length(piece)),
                || ops.check_piece_whole(piece),
            );
            if matches!(verdict, Ok(crate::file_ops::Verdict::Passed)) {
                let checked = paused.files.on_piece_checked(piece);
                if let Some(turn) = rewritten {
                    seed.checked_again(piece, turn, true);
                }
                seed.checked(piece);
                return Some(checked.map(|()| seed.ask(piece) == Ask::Served));
            }
            if let Some(turn) = rewritten {
                seed.checked_again(piece, turn, false);
                return Some(Ok(false));
            }
            break seed.fail();
        };
        if left {
            warn!(
                piece = piece.get(),
                "a piece failed its check in seed mode: checking every piece"
            );
            let session = self.shared.session.upgrade()?;
            let id = self.shared.id;
            tokio::spawn(async move {
                let Some(handle) = session.get(crate::api::TorrentIdOrHash::Id(id)) else {
                    return;
                };
                if let Err(error) = session.force_recheck(&handle).await {
                    warn!(error = %error, "could not check a torrent that left seed mode");
                }
            });
        }
        Some(Ok(false))
    }

    /// A running SSL torrent left without an identity stops its run and
    /// waits for one, as it was asked to run: its connections close and its
    /// announces stop.
    pub(crate) fn wait_for_certificate(&self) -> Result<(), RunFault> {
        let mut g = self.locked.write();
        if let ManagedTorrentState::Live(live) = &g.state {
            let paused = ended(live)?;
            stop_announcing(&g);
            g.state = ManagedTorrentState::Paused(Box::new(paused));
            self.state_change_notify.notify_waiters();
        }
        Ok(())
    }

    /// Whether the torrent waits for an identity to start: an SSL torrent
    /// without one, checked and asked to run.
    pub(crate) fn waits_for_certificate(&self) -> bool {
        let g = self.locked.read();
        self.is_ssl() && !g.paused && matches!(g.state, ManagedTorrentState::Paused(_))
    }

    /// Pause the torrent if it's live.
    pub(crate) fn pause(&self) -> Result<(), RunFault> {
        let mut g = self.locked.write();
        match &g.state {
            ManagedTorrentState::Live(live) => {
                let paused = ended(live)?;
                stop_announcing(&g);
                g.state = ManagedTorrentState::Paused(Box::new(paused));
                g.paused = true;
                self.state_change_notify.notify_waiters();
                Ok(())
            }
            ManagedTorrentState::Initializing(init) => {
                let init = init.clone();
                g.paused = true;
                init.request_pause();
                // The connections kept for the run close now, and a held
                // tracker task stops, as libtorrent closes every connection
                // of a torrent paused while it checks (`torrent::do_pause`,
                // `disconnect_all`).
                self.shared.not_going_live();
                self.state_change_notify.notify_waiters();
                Ok(())
            }
            ManagedTorrentState::Paused(_) => Err(RunFault::AlreadyPaused),
            ManagedTorrentState::Error(_) => Err(RunFault::InError),
            ManagedTorrentState::None => Err(RunFault::NoState),
        }
    }

    /// `late` was moved in the session the torrent was in before this one,
    /// and counted there after the torrent was added here. It joins what the
    /// torrent moved, and the announces of a first run that goes on with
    /// those a route move handed over; no other run announces it.
    pub fn count_from_last_session(&self, late: TorrentTotals) {
        let mut moved = self.shared.moved.lock();
        self.shared.count_late(&mut moved, late, 0);
    }

    /// What the torrent has moved since it was added: its runs that ended
    /// and the one running.
    pub fn totals(&self) -> TorrentTotals {
        let g = self.locked.read();
        let moved = self.shared.moved_before_run();
        match &g.state {
            ManagedTorrentState::Live(live) => moved + TorrentTotals::from(&live.stats_snapshot()),
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Paused(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => moved,
        }
    }

    /// What the torrent has moved since its running run, or its last, began
    /// announcing. What it moved before the run and where the run counts
    /// from are read in one hold: a late count of the run before, which adds
    /// to both, is in both or in neither.
    pub(crate) fn announced_totals(&self) -> TorrentTotals {
        let g = self.locked.read();
        let (moved, from) = {
            let moved = self.shared.moved.lock();
            let unasked = self.shared.fetch_connections.unasked_bytes();
            (
                with_unasked(*moved, unasked),
                *self.shared.announced_from.lock(),
            )
        };
        let totals = match &g.state {
            ManagedTorrentState::Live(live) => moved + TorrentTotals::from(&live.stats_snapshot()),
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Paused(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => moved,
        };
        totals.since(&from)
    }

    /// The bytes held of each file of `files` alone, as [`Self::stats`]
    /// gives them in `file_progress`, copying no other file's: a file the
    /// torrent does not have reads 0. None when `file_progress` is empty.
    pub fn file_progress_of(&self, files: std::ops::Range<usize>) -> Option<Vec<u64>> {
        let of = |every: &[u64]| {
            (!every.is_empty()).then(|| {
                files
                    .map(|file| every.get(file).copied().unwrap_or(0))
                    .collect()
            })
        };
        match &self.locked.read().state {
            ManagedTorrentState::Paused(p) => of(p.chunk_tracker.per_file_have_bytes()),
            ManagedTorrentState::Live(l) => of(l
                .lock_read("file_progress")
                .get_chunks()
                .ok()?
                .per_file_have_bytes()),
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => None,
        }
    }

    /// Get stats.
    pub fn stats(&self) -> TorrentStats {
        use stats::TorrentStatsState as S;
        let mut resp = TorrentStats {
            total_bytes: self
                .metadata
                .load()
                .as_ref()
                .map_or_default(|r| r.info.lengths().total_length()),
            file_progress: Vec::new(),
            state: S::Error,
            error: None,
            progress_bytes: 0,
            uploaded_bytes: 0,
            finished: false,
            live: None,
        };

        {
            let g = self.locked.read();
            match &g.state {
                // A paused torrent whose check a pause stopped, or that was
                // paused before its check began, checks nothing: it is
                // paused, and checks again once it is resumed. libtorrent
                // holds a paused torrent in `checking_files` with no check
                // running (`torrent::should_check_files`, torrent.cpp:9740-9747,
                // v2.0.15), and qBittorrent shows it stopped
                // (`TorrentImpl::updateState`, torrentimpl.cpp:1316, which
                // shows a check only for a torrent not stopped).
                ManagedTorrentState::Initializing(i) if g.paused && !i.is_checking() => {
                    resp.state = S::Paused;
                }
                ManagedTorrentState::Initializing(i) => {
                    resp.state = S::Initializing {
                        paused: g.paused,
                        checking: i.is_reading_pieces(),
                    };
                    resp.progress_bytes = i.checked_bytes.load(Ordering::Relaxed);
                }
                ManagedTorrentState::Paused(p) => {
                    resp.state = if !g.paused && self.needs_certificate() {
                        S::NeedsCertificate
                    } else {
                        S::Paused
                    };
                    let hns = p.hns();
                    resp.total_bytes = hns.total();
                    resp.progress_bytes = hns.progress();
                    resp.finished = hns.finished();
                    resp.file_progress = p.chunk_tracker.per_file_have_bytes().to_owned();
                }
                ManagedTorrentState::Live(l) => {
                    resp.state = S::Live;
                    let live_stats = LiveStats::from(l.as_ref());
                    let hns = l.get_hns().unwrap_or_default();
                    resp.total_bytes = hns.total();
                    resp.progress_bytes = hns.progress();
                    resp.finished = hns.finished();
                    resp.uploaded_bytes = l.get_uploaded_bytes();
                    resp.file_progress = l
                        .lock_read("file_progress")
                        .get_chunks()
                        .ok()
                        .map_or_default(|c| c.per_file_have_bytes().to_owned());
                    resp.live = Some(live_stats);
                }
                ManagedTorrentState::Error(e) => {
                    resp.state = S::Error;
                    resp.error = Some(TorrentFault::Stopped(Arc::clone(e)));
                }
                ManagedTorrentState::None => {
                    resp.state = S::Error;
                    resp.error = Some(TorrentFault::NoState);
                }
            }
        }

        resp
    }

    #[inline(never)]
    pub fn wait_until_initialized(&self) -> BoxFuture<'_, Result<(), TorrentFault>> {
        async move {
            loop {
                let changed = self.next_state_change();
                let done = self.with_state(|s| match s {
                    ManagedTorrentState::Initializing(_) => Ok(false),
                    ManagedTorrentState::Error(e) => Err(TorrentFault::Stopped(e.clone())),
                    ManagedTorrentState::None => Err(TorrentFault::NoState),
                    ManagedTorrentState::Paused(_) | ManagedTorrentState::Live(_) => Ok(true),
                })?;
                if done {
                    return Ok(());
                }
                changed.await;
            }
        }
        .boxed()
    }

    /// Whether the torrent's files are checked and it stands by what the
    /// check found: it is neither initializing nor stopped by an error.
    pub fn is_checked(&self) -> bool {
        self.with_state(|state| match state {
            ManagedTorrentState::Paused(_) | ManagedTorrentState::Live(_) => true,
            ManagedTorrentState::Initializing(_)
            | ManagedTorrentState::Error(_)
            | ManagedTorrentState::None => false,
        })
    }

    /// Resolves once the torrent's check is past its saved state, reading
    /// its pieces back or waiting its turn to (true), or once the torrent is
    /// no longer initializing (false).
    pub async fn wait_until_checking_pieces(&self) -> bool {
        loop {
            let changed = self.next_state_change();
            let checking = self.with_state(|state| match state {
                ManagedTorrentState::Initializing(init) => init.is_reading_pieces().then_some(true),
                ManagedTorrentState::Paused(_)
                | ManagedTorrentState::Live(_)
                | ManagedTorrentState::Error(_)
                | ManagedTorrentState::None => Some(false),
            });
            if let Some(checking) = checking {
                return checking;
            }
            changed.await;
        }
    }

    /// Resolves once a run has every wanted piece.
    #[inline(never)]
    pub fn wait_until_completed(&self) -> BoxFuture<'_, Result<(), TorrentFault>> {
        self.wait_live(|live| async move { live.wait_until_completed().await }.boxed())
    }

    /// Resolves once a run has every piece, whichever are wanted: the
    /// torrent is a seed (libtorrent `torrent::is_seed`).
    pub(crate) fn wait_until_seed(&self) -> BoxFuture<'_, Result<(), TorrentFault>> {
        self.wait_live(|live| async move { live.wait_until_seed().await }.boxed())
    }

    /// Resolves once `wait` resolves on a run of the torrent.
    fn wait_live(
        &self,
        wait: impl Fn(Arc<TorrentStateLive>) -> BoxFuture<'static, ()> + Send + 'static,
    ) -> BoxFuture<'_, Result<(), TorrentFault>> {
        async move {
            // A run reaches the point waited for, or the state changes and
            // is read again: a paused torrent waits for the next run, a
            // failed or removed one ends the wait.
            loop {
                let changed = self.next_state_change();
                let live = self.with_state(|s| match s {
                    ManagedTorrentState::Initializing(_) | ManagedTorrentState::Paused(_) => {
                        Ok(None)
                    }
                    ManagedTorrentState::Live(l) => Ok(Some(l.clone())),
                    ManagedTorrentState::Error(e) => Err(TorrentFault::Stopped(e.clone())),
                    ManagedTorrentState::None => Err(TorrentFault::NoState),
                })?;
                match live {
                    Some(live) => tokio::select! {
                        _ = wait(live) => return Ok(()),
                        _ = changed => {}
                    },
                    None => changed.await,
                }
            }
        }
        .boxed()
    }
}

pub type ManagedTorrentHandle = Arc<ManagedTorrent>;

// `live`'s run, ended.
fn ended(live: &TorrentStateLive) -> Result<TorrentStatePaused, RunFault> {
    live.pause()
        .map_err(|error| RunFault::NotEnded(Arc::new(error)))
}

fn spawn_fatal_errors_receiver(
    state: &Arc<ManagedTorrent>,
    rx: tokio::sync::oneshot::Receiver<anyhow::Error>,
    token: CancellationToken,
) {
    let span = state.shared.span.clone();
    let id = state.shared.id;
    let state = Arc::downgrade(state);
    spawn_with_cancel::<&'static str>(
        debug_span!(parent: span, "fatal_errors_receiver"),
        "fatal_errors_receiver",
        token,
        async move {
            let e = match rx.await {
                Ok(e) => e,
                Err(_) => return Ok(()),
            };
            if let Some(state) = state.upgrade() {
                state.stop_with_error(e);
            } else {
                warn!(
                    ?id,
                    "tried to stop the torrent with error, but couldn't upgrade the arc"
                );
            }
            Ok(())
        },
    );
}

/// Hands each peer the trackers, the DHT, local service discovery and the
/// initial list find to the live run, as each comes, with who found it
/// (libtorrent `torrent::add_peer`, called from `tracker_response` and
/// `on_dht_announce_response` with their `peer_source_flags_t`). The run's
/// cancellation token ends it (`TorrentStateLive::spawn`), as does the
/// stream closing; it holds the run weakly, as libtorrent's DHT callback
/// holds the torrent (`on_dht_announce_response_disp`).
fn spawn_peer_adder(live: &Arc<TorrentStateLive>, mut peer_rx: PeerStream) {
    live.spawn(
        debug_span!(parent: live.torrent().span.clone(), "external_peer_adder"),
        format!("[{}]external_peer_adder", live.shared.id),
        {
            let live = Arc::downgrade(live);
            async move {
                while let Some((peer, source)) = peer_rx.next().await {
                    trace!(?peer, ?source, "received peer");
                    let Some(live) = live.upgrade() else {
                        return Ok(());
                    };
                    live.add_peer(peer, source);
                }
                debug!("peer_rx closed, closing peer adder");
                Ok(())
            }
        },
    );
}

/// Waits for the first tracker of `table` to answer an announce, then drops
/// the run's peers that no tracker named ([`TorrentStateLive::tracker_answered`]).
/// Ends with the run, or when the table can no longer change.
fn spawn_untracked_drop(
    live: &Arc<TorrentStateLive>,
    mut table: tokio::sync::watch::Receiver<Vec<crate::tracker::TrackerAnnounce>>,
) {
    live.spawn(
        debug_span!(parent: live.torrent().span.clone(), "untracked_drop"),
        format!("[{}]untracked_drop", live.shared.id),
        {
            let live = Arc::downgrade(live);
            async move {
                while !crate::session::a_tracker_answered(&table.borrow_and_update()) {
                    if table.changed().await.is_err() {
                        return Ok(());
                    }
                }
                if let Some(live) = live.upgrade() {
                    debug!("a tracker answered: dropping the peers no tracker named");
                    live.tracker_answered();
                }
                Ok(())
            }
        },
    );
}

/// Why a torrent did not do what it was asked.
#[derive(Debug, thiserror::Error)]
pub(crate) enum AskFault {
    #[error("a v1 torrent has no piece layers")]
    NoLayers,
    #[error("torrent is not resolved")]
    NotResolved,
    #[error("no chunk tracker, torrent neither paused nor live")]
    NoTracker,
    #[error("{said}")]
    /// The held torrent file does not decode, at what its words name.
    Undecodable { said: String },
    #[error("file {index} is out of range: the torrent has {count} files")]
    NoFile { index: usize, count: usize },
    #[error("the torrent has no piece {piece}")]
    #[cfg(feature = "test-support")]
    NoPiece { piece: u32 },
}
