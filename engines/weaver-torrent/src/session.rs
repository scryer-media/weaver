// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use ports::AnnouncePort;
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    io::Read,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use crate::Identity;
use crate::buffers::ByteBuf;
use crate::clone_to_owned::CloneToOwned;
use crate::core::{
    hash_id::InfoHashes,
    net::{HttpClients, Resolver, TorrentNaming},
    spawn_utils::spawn_with_cancel,
    torrent_metainfo::TorrentMetaV1Owned,
};
use crate::dht::{Dht, Id20};
use crate::lsd::LocalServiceDiscovery;
use crate::meter::Meter;
use crate::peer_handle::Candidate;
use crate::peer_protocol::Handshake;
use crate::ssl::SslIdentity;
use crate::torrent_state::live::{RateTick, choker::Choker};
use crate::tracker::{HttpAnnounces, ListenPort, StoppedAnnounces, UdpTrackerClient};
use crate::{
    api::TorrentIdOrHash,
    bitv_factory::BitVFactory,
    connection_slots::ConnectionSlots,
    limits::Limits,
    peer_connection::PeerConnectionOptions,
    read_buf::ReadBuf,
    session_persistence::SessionPersistenceStore,
    session_stats::SessionStats,
    spawn_utils::BlockingSpawner,
    storage::BoxStorageFactory,
    stream_connect::{ConnectionKind, StreamConnector},
    torrent_state::{ManagedTorrentHandle, TorrentMetadata, live::peers::PeerList},
    type_aliases::{BoxAsyncReadVectored, PeerStream},
};
use anyhow::Context;
use bytes::Bytes;
use futures::{StreamExt, stream::BoxStream};
use parking_lot::RwLock;
use tokio::sync::Notify;
use tokio_util::{
    sync::{CancellationToken, DropGuard},
    task::TaskTracker,
};
use tracing::{debug, info, trace};

#[cfg(test)]
use crate::{
    connection_slots::{DEFAULT_CONNECTIONS_LIMIT, DEFAULT_CONNECTIONS_SLACK},
    stream_connect::ConnectionOptions,
};

mod actions;
mod add;
mod add_fault;
mod construction;
pub(crate) mod external_ip;
mod listeners;
mod options;
mod peer_finder;
mod peer_sources;
mod ports;
mod turnover;
pub(crate) use add::selected_files;
pub use add_fault::AddFault;
pub use options::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, AfterMetadata, DhtSessionConfig,
    FetchedMetadata, IpFilter, ListOnlyResponse, MetadataHook, SessionLimits, SessionOptions,
    SessionPersistenceConfig, SharedLimits, TrackersChanged,
};
#[cfg(test)]
pub(crate) use peer_sources::announce_stats;
pub use peer_sources::{Discovery, FetchPhase, MetadataFetch};
pub(crate) use peer_sources::{Hosts, Networks, a_tracker_answered};

use external_ip::ExternalIps;
use options::AddressFilter;

/// The schemes an add's text may name what it adds by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AddScheme {
    Http,
    Https,
    Magnet,
}

impl AddScheme {
    fn of(text: &str) -> Option<Self> {
        match text.split_once(':')?.0 {
            "http" => Some(Self::Http),
            "https" => Some(Self::Https),
            "magnet" => Some(Self::Magnet),
            _ => None,
        }
    }
}

pub type TorrentId = usize;

// How long a listener rests after a failed accept before it accepts again.
const ACCEPT_BACKOFF: Duration = Duration::from_secs(10);

struct ParsedTorrentFile {
    meta: TorrentMetaV1Owned,
    torrent_bytes: Bytes,
}

fn torrent_from_bytes(bytes: Bytes) -> anyhow::Result<ParsedTorrentFile> {
    let parsed = crate::core::torrent_metainfo::torrent_from_bytes(&bytes)?;
    // Its shape alone: the values carry the trackers' and seeds' passkeys.
    trace!(
        bytes = bytes.len(),
        info_bytes = parsed.info.raw_bytes.0.len(),
        keys = ?metainfo_keys(&bytes),
        "torrent read"
    );
    Ok(ParsedTorrentFile {
        meta: parsed.clone_to_owned(Some(&bytes)),
        torrent_bytes: bytes,
    })
}

// The names of a metainfo's top-level keys, sorted.
fn metainfo_keys(bytes: &[u8]) -> Vec<String> {
    match crate::bencode::dyn_from_bytes::<ByteBuf>(bytes) {
        Ok(crate::bencode::BencodeValue::Dict(dict)) => {
            let mut keys: Vec<String> = dict.keys().map(ToString::to_string).collect();
            keys.sort();
            keys
        }
        _ => Vec::new(),
    }
}

#[derive(Default)]
pub struct SessionDatabase {
    torrents: HashMap<TorrentId, ManagedTorrentHandle>,
    /// The adds under way, each from its start until its torrent is added
    /// in its place: a magnet's while its metadata is fetched, which a peer
    /// that connects to it joins, and one whose metadata is known.
    fetching: HashMap<FetchKey, Claim>,
    next_fetch: FetchKey,
    index: TorrentIndex,
    // Rings as a torrent is added: a magnet's torrent enters the session
    // once its metadata is received.
    added: Arc<Notify>,
}

impl SessionDatabase {
    fn add_torrent(&mut self, torrent: ManagedTorrentHandle, id: TorrentId) {
        self.index.insert(
            Indexed::Torrent(id),
            torrent.info_hashes(),
            torrent.encryption(),
        );
        self.torrents.insert(id, torrent);
        self.added.notify_waiters();
    }

    fn remove_torrent(&mut self, id: TorrentId) -> Option<ManagedTorrentHandle> {
        let removed = self.torrents.remove(&id)?;
        self.index.remove(
            Indexed::Torrent(id),
            removed.info_hashes(),
            removed.encryption(),
        );
        Some(removed)
    }

    /// The torrent that answers to `hash`, one of its 20-byte ids.
    fn by_hash(&self, hash: Id20) -> Option<(TorrentId, &ManagedTorrentHandle)> {
        let Indexed::Torrent(id) = self.index.by_hash(hash)? else {
            return None;
        };
        Some((id, self.torrents.get(&id)?))
    }

    /// The torrent or the metadata fetch that answers to `hash`.
    fn target_of(&self, hash: Id20) -> Option<Target> {
        match self.index.by_hash(hash)? {
            Indexed::Torrent(id) => Some(Target::Torrent(id, self.torrents.get(&id)?.clone())),
            Indexed::Fetching(key) => Some(Target::Fetching(
                self.fetching.get(&key)?.magnet.as_ref()?.clone(),
            )),
        }
    }

    /// Claims every 20-byte id of `info_hashes` for an add, before the add
    /// does anything outside the session: an add finds the session's
    /// torrent, or another add under way, by one of them, and stops there
    /// (libtorrent `session_impl::add_torrent_impl` looks the torrent up by
    /// its hashes before it makes it, `src/session_impl.cpp:5327-5336`).
    /// A magnet's `magnet` is the fetch a peer greeting one joins; an add
    /// whose metadata is known has none, and a peer greeting it is refused
    /// until its torrent is in. Its encryption counts in what the listener
    /// accepts.
    ///
    /// Two magnets that each name one hash of a hybrid meet here once the
    /// metadata of the first gave its claim both: the one that named the v2
    /// hash goes on, as [`Self::grow_claim`] has it, whichever came first.
    fn claim(
        &mut self,
        info_hashes: InfoHashes,
        encryption: Option<crate::mse::EncryptionPolicy>,
        magnet: Option<Arc<FetchingMagnet>>,
    ) -> Registered {
        let mut hybrid = None;
        for hash in info_hashes.ids20() {
            match self.index.by_hash(hash) {
                Some(Indexed::Torrent(id)) => {
                    if let Some(handle) = self.torrents.get(&id) {
                        return Registered::Torrent(id, handle.clone());
                    }
                    return Registered::Taken;
                }
                Some(Indexed::Fetching(key)) => match self.fetching.get(&key) {
                    // Its metadata gave it this hash, which it did not name.
                    Some(held)
                        if magnet.is_some()
                            && held.magnet.is_some()
                            && !held.named.answers_to(hash) =>
                    {
                        hybrid = Some(if held.named.v2.is_some() {
                            Registered::Ended(AddEnded::Duplicate)
                        } else {
                            Registered::Held(held.over.clone())
                        });
                    }
                    _ => return Registered::Taken,
                },
                None => {}
            }
        }
        if let Some(hybrid) = hybrid {
            return hybrid;
        }
        let key = self.next_fetch;
        self.next_fetch += 1;
        self.index
            .insert(Indexed::Fetching(key), info_hashes, encryption);
        let over = CancellationToken::new();
        self.fetching.insert(
            key,
            Claim {
                _over: over.clone().drop_guard(),
                over,
                info_hashes,
                named: info_hashes,
                encryption,
                magnet,
                peers: Default::default(),
                ended: None,
            },
        );
        Registered::Fetch(key)
    }

    /// Where the fetch claimed under `key` shows its peer list.
    fn fetch_peers(&self, key: FetchKey) -> Option<Arc<FetchPeers>> {
        Some(self.fetching.get(&key)?.peers.clone())
    }

    /// Where the fetch that `hash` names shows its peer list.
    #[cfg(test)]
    pub(crate) fn fetch_peers_of(&self, hash: Id20) -> Option<Arc<FetchPeers>> {
        match self.index.by_hash(hash)? {
            Indexed::Fetching(key) => self.fetch_peers(key),
            Indexed::Torrent(_) => None,
        }
    }

    /// Whether the fetch that `hash` names, if one does, lets a WebRTC
    /// setup with `candidate` go on ([`FetchPeers::rtc_permits`]).
    fn fetch_rtc_permits(&self, hash: Id20, candidate: Candidate) -> bool {
        match self.index.by_hash(hash) {
            Some(Indexed::Fetching(key)) => self
                .fetching
                .get(&key)
                .is_none_or(|claim| claim.peers.rtc_permits(candidate)),
            _ => true,
        }
    }

    fn release_fetch(&mut self, key: FetchKey) -> Option<Claim> {
        let claim = self.fetching.remove(&key)?;
        self.index
            .remove(Indexed::Fetching(key), claim.info_hashes, claim.encryption);
        // The ids it named too, should its metadata not list one of them.
        self.index.remove_ids(Indexed::Fetching(key), claim.named);
        Some(claim)
    }

    /// Claims for the fetch `key`, which named `named`, every 20-byte id of
    /// `all`, its metadata's hashes, that it did not name: a hybrid's other
    /// hash. An id no one holds is claimed. One a torrent of the session or
    /// an add whose metadata is known holds ends this add. One another fetch
    /// holds ends the fetch that named the v1 hash, and the one that named
    /// the v2 hash goes on: the operator's ruling of 2026-12-15. The
    /// survivor keeps its one presence at its trackers: no `stopped`, no
    /// second `started`, the same peer id and key, its counters running on.
    /// That is not what either reference does: qBittorrent keeps the
    /// torrent added by its v2 hash too, but re-adds it
    /// (`SessionImpl::handleTorrentConflictAlert`, `sessionimpl.cpp:6889-6933`,
    /// then `reloadTorrent`, `sessionimpl.cpp:5890-5903`), which announces
    /// it anew under a new peer id; bare libtorrent pauses both
    /// (`torrent::set_metadata`, `torrent.cpp:8406-8436`). The ended fetch's
    /// claim is removed and its ids re-pointed in this one hold, so no third
    /// add slips in between, then its end signal fires.
    fn grow_claim(&mut self, key: FetchKey, named: InfoHashes, all: InfoHashes) -> Grown {
        let Some(claim) = self.fetching.get(&key) else {
            // Another fetch took the torrent over before this one got here.
            return Grown::Ended(AddEnded::Duplicate);
        };
        let ours = claim.info_hashes;
        let encryption = claim.encryption;
        let named_v1 = all.v1.is_some_and(|v1| named.answers_to(v1));
        let mut ended = Vec::new();
        for hash in all.ids20().filter(|hash| !ours.answers_to(*hash)) {
            match self.index.by_hash(hash) {
                None => {}
                Some(Indexed::Fetching(other)) if other == key => {}
                Some(Indexed::Fetching(other))
                    if !named_v1
                        && self
                            .fetching
                            .get(&other)
                            .is_some_and(|claim| claim.magnet.is_some()) =>
                {
                    ended.push(other);
                }
                Some(Indexed::Fetching(other)) => {
                    // This fetch named the v1 hash, or the other add's
                    // metadata is known: this one ends, and tells the one
                    // that goes on whom it ended.
                    if let Some(claim) = self.fetching.get_mut(&other) {
                        claim.ended.get_or_insert(named);
                    }
                    self.release_fetch(key);
                    return Grown::Ended(AddEnded::Duplicate);
                }
                Some(Indexed::Torrent(_)) => {
                    self.release_fetch(key);
                    return Grown::Ended(AddEnded::Duplicate);
                }
            }
        }
        let mut ended_named = None;
        for other in ended {
            if let Some(claim) = self.release_fetch(other) {
                ended_named = Some(claim.named);
                if let Some(magnet) = claim.magnet {
                    magnet.end.end(AddEnded::Duplicate);
                }
            }
        }
        self.index
            .insert_ids(Indexed::Fetching(key), all, encryption);
        if let Some(claim) = self.fetching.get_mut(&key) {
            claim.info_hashes = all;
            if ended_named.is_some() {
                claim.ended = ended_named;
            }
        }
        Grown::Claimed
    }

    /// The hashes another add named that ended so the fetch `key` goes on.
    fn ended_for(&self, key: FetchKey) -> Option<InfoHashes> {
        self.fetching.get(&key)?.ended
    }

    /// Ends the magnet's add under way that named `named`, as the session
    /// ends one: its claim is released, then its end signal fires. An add
    /// whose metadata is known, or one that named other hashes, is left.
    fn end_add(&mut self, named: InfoHashes, why: AddEnded) -> bool {
        let Some(key) = named
            .ids20()
            .find_map(|hash| match self.index.by_hash(hash) {
                Some(Indexed::Fetching(key)) => Some(key),
                _ => None,
            })
        else {
            return false;
        };
        if !self
            .fetching
            .get(&key)
            .is_some_and(|claim| claim.named == named && claim.magnet.is_some())
        {
            return false;
        }
        let Some(claim) = self.release_fetch(key) else {
            return false;
        };
        if let Some(magnet) = claim.magnet {
            magnet.end.end(why);
        }
        true
    }

    /// Whether an add under way answers to `hash`.
    #[cfg(test)]
    pub(crate) fn is_claimed(&self, hash: Id20) -> bool {
        matches!(self.index.by_hash(hash), Some(Indexed::Fetching(_)))
    }

    #[cfg(test)]
    pub(crate) fn fetching_count(&self) -> usize {
        self.fetching.len()
    }
}

/// Names a metadata fetch while it runs.
type FetchKey = u64;

/// What a 20-byte id names in the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Indexed {
    Torrent(TorrentId),
    Fetching(FetchKey),
}

/// What an incoming connection greets.
pub(crate) enum Target {
    Torrent(TorrentId, ManagedTorrentHandle),
    Fetching(Arc<FetchingMagnet>),
}

/// An add's claim on its ids ([`SessionDatabase::claim`]).
struct Claim {
    /// Every id claimed: those the add named, and a hybrid's other hash
    /// once its metadata gave it ([`SessionDatabase::grow_claim`]).
    info_hashes: InfoHashes,
    named: InfoHashes,
    encryption: Option<crate::mse::EncryptionPolicy>,
    magnet: Option<Arc<FetchingMagnet>>,
    /// The fetch's peer list, which a WebRTC setup for the magnet is
    /// checked against before it starts.
    peers: Arc<FetchPeers>,
    /// The hashes another add named that ended so this one goes on.
    ended: Option<InfoHashes>,
    /// Fires as the claim is dropped, however it ends: released, its torrent
    /// in its place, or its add dropped or panicking
    /// ([`FetchRegistration`]).
    over: CancellationToken,
    _over: DropGuard,
}

/// What a fetch's claim became once its metadata gave every hash.
enum Grown {
    Claimed,
    Ended(AddEnded),
}

/// Why the session ended an add under way, or did not begin it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AddEnded {
    /// Another add under way answers to one of the hashes this one named,
    /// so this one never began: it claimed nothing and announced nothing.
    #[error("the torrent is being added already")]
    Taken,
    /// Another torrent of the session, or another add under way, answers
    /// to one of the torrent's hashes and goes on in its place: a hybrid
    /// added once by each of its hashes.
    #[error("the torrent is added already under another of its info hashes")]
    Duplicate,
}

/// Ends an add under way, once, saying why.
#[derive(Default)]
pub(crate) struct EndSignal {
    token: CancellationToken,
    why: std::sync::OnceLock<AddEnded>,
}

impl EndSignal {
    /// Ends the add with `why`; a second end changes nothing.
    fn end(&self, why: AddEnded) {
        if self.why.set(why).is_ok() {
            self.token.cancel();
        }
    }

    /// Why the add was ended. Asked only once it was; the one reason there
    /// is stands in otherwise.
    fn why(&self) -> AddEnded {
        self.why.get().copied().unwrap_or(AddEnded::Duplicate)
    }

    /// `step`'s answer, or why the add was ended first. Ending drops
    /// `step` where it waits.
    pub(crate) async fn unless_ended<T>(
        &self,
        step: impl std::future::Future<Output = Result<T, AddFault>>,
    ) -> Result<T, AddFault> {
        tokio::select! {
            biased;
            () = self.token.cancelled() => Err(self.why().into()),
            answer = step => answer,
        }
    }
}

/// How an add claimed its ids.
enum Registered {
    Fetch(FetchKey),
    /// A torrent of the session answers to one of them.
    Torrent(TorrentId, ManagedTorrentHandle),
    /// Another add under way answers to one of them.
    Taken,
    /// The add named the v1 hash of a hybrid that the magnet which named
    /// its v2 hash is adding: it ends, for this.
    Ended(AddEnded),
    /// The add named the v2 hash of a hybrid that the magnet which named
    /// its v1 hash is adding: it goes on once that claim is over, which
    /// this says.
    Held(CancellationToken),
}

/// The most incoming connections waiting for a fetch to take them.
const FETCH_INCOMING_QUEUE: usize = 8;

/// A magnet whose metadata is being fetched, as the listener sees it: what
/// a connection greeting it is checked against, and where it is handed.
pub(crate) struct FetchingMagnet {
    pub networks: Networks,
    pub peer_id: Id20,
    /// The torrent's peer options over the session's.
    pub peer_opts: PeerConnectionOptions,
    pub incoming: tokio::sync::mpsc::Sender<IncomingForFetch>,
    /// Fires when the session ends the add, from its claim to its torrent
    /// going in: every wait of the add between races it.
    pub end: EndSignal,
}

/// Where a magnet's fetch shows its peer list, from the moment the fetch
/// makes it: its bans, and the peer ids it is connected to.
#[derive(Debug)]
pub(crate) struct FetchPeers(
    tokio::sync::watch::Sender<std::sync::Weak<crate::torrent_state::live::peers::PeerStates>>,
);

impl Default for FetchPeers {
    fn default() -> Self {
        Self(tokio::sync::watch::Sender::new(std::sync::Weak::new()))
    }
}

impl FetchPeers {
    pub(crate) fn show(&self, peers: &Arc<crate::torrent_state::live::peers::PeerStates>) {
        self.0.send_replace(Arc::downgrade(peers));
    }

    /// Whether the fetch lets a WebRTC setup with `candidate` go on
    /// ([`PeerStates::rtc_permits`]). Before the fetch makes its list,
    /// nothing is refused here.
    ///
    /// [`PeerStates::rtc_permits`]: crate::torrent_state::live::peers::PeerStates::rtc_permits
    pub(crate) fn rtc_permits(&self, candidate: Candidate) -> bool {
        self.0
            .borrow()
            .upgrade()
            .is_none_or(|peers| peers.rtc_permits(candidate))
    }

    /// The fetch's peer list, once the fetch has made it.
    #[cfg(test)]
    pub(crate) async fn shown(&self) -> Arc<crate::torrent_state::live::peers::PeerStates> {
        let mut shown = self.0.subscribe();
        loop {
            if let Some(peers) = shown.borrow_and_update().upgrade() {
                return peers;
            }
            // Self holds the sender, so the channel stays open.
            let _ = shown.changed().await;
        }
    }
}

/// A connection a peer opened to a magnet whose metadata is being fetched,
/// past the session's checks, with the slot it holds under the session's
/// cap.
pub(crate) struct IncomingForFetch {
    pub checked: CheckedIncomingConnection,
    pub slot: crate::connection_slots::ConnectionSlot,
    /// The thread a uTP stream runs on.
    pub home: Option<tokio::runtime::Handle>,
    /// The port the connection came to: the one we listen on.
    pub our_port: u16,
    pub stats: Arc<SessionStats>,
}

/// Holds a magnet's fetch registered while the fetch runs, and releases it
/// when dropped: the fetch failed, or was given up.
pub(crate) struct FetchRegistration {
    session: std::sync::Weak<Session>,
    key: Option<FetchKey>,
}

impl FetchRegistration {
    /// Releases the registration under `db`, the lock the fetched torrent
    /// is added under, so no connection finds neither.
    fn release_in(mut self, db: &mut SessionDatabase) {
        if let Some(key) = self.key.take() {
            db.release_fetch(key);
        }
    }

    /// The fetch's key, while it is registered.
    fn key(&self) -> Option<FetchKey> {
        self.key
    }

    /// Whether the claim still stands in `db`: the session ending the add
    /// removed it.
    fn stands_in(&self, db: &SessionDatabase) -> bool {
        self.key.is_some_and(|key| db.fetching.contains_key(&key))
    }
}

impl Drop for FetchRegistration {
    fn drop(&mut self) {
        if let Some(key) = self.key.take()
            && let Some(session) = self.session.upgrade()
        {
            session.db.write().release_fetch(key);
        }
    }
}

/// A magnet's metadata fetch as it stands once the metadata is in, held
/// while the add's metadata hook runs and its torrent is built
/// ([`AddTorrentOptions::metadata_hook`]). The torrent goes on with the
/// fetch's connections and its peer list (libtorrent
/// `torrent::set_metadata` keeps both).
///
/// While held, the fetch stays registered under the link's ids, so a peer
/// that connects for the magnet is taken as the fetch took one and kept
/// with the others. It holds at most the fetch's 128 connections, each with
/// its frames kept within [`crate::read_buf::FRAME_RECORD_LIMIT`], about
/// 34 MiB in all at the bound, a keepalive written through each on a live
/// connection's schedule, up to 8 connections waiting to be taken, and the
/// fetch's peer list, within its own bound. It holds them for as long as
/// it is held: no timer of its own ends it. Dropping it closes the
/// connections, with no failure counted against their peers, releases the
/// registration, and ends its tasks.
pub(crate) struct FetchHandover {
    // Dropped before the registration, so the tasks end first.
    late: Option<LateTask>,
    kept: Arc<crate::peer_info_reader::KeptWhileChecking>,
    peers: Arc<crate::torrent_state::live::peers::PeerStates>,
    registration: Option<FetchRegistration>,
}

struct LateTask {
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<crate::dht_utils::Openings>,
}

impl Drop for LateTask {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl FetchHandover {
    // What a fetch left, its connections kept alive from now under
    // `peer_opts`, and the peers that connect for the magnet taken from
    // `late` while it is registered.
    fn new(
        registration: Option<FetchRegistration>,
        kept: Vec<crate::peer_info_reader::KeptConnection>,
        list: PeerList,
        networks: Networks,
        peer_opts: &PeerConnectionOptions,
        late: Option<crate::dht_utils::LateIncoming>,
        opening: crate::dht_utils::Openings,
    ) -> Self {
        let kept = Arc::new(crate::peer_info_reader::KeptWhileChecking::alive(
            kept, peer_opts,
        ));
        // As the fetch's list did: no pieces yet, and one connection to an
        // address.
        let peers = Arc::new(
            crate::torrent_state::live::peers::PeerStates::founded_on(list, Default::default(), 0)
                .on_networks(networks)
                .allowing_multiple_connections_per_ip(Arc::new(
                    std::sync::atomic::AtomicBool::new(true),
                )),
        );
        // A peer of a connection kept that says where it listens is listed
        // there, as the fetch listed it.
        let listing = Arc::downgrade(&peers);
        kept.listened_by(Arc::new(move |from, listen| {
            if let Some(peers) = listing.upgrade() {
                let _ = peers.listens_at(from.into(), listen);
            }
        }));
        // Its connections still opening are kept as their handshakes end,
        // by the same task.
        let late = late.filter(|_| registration.is_some());
        if let Some(late) = &late {
            late.incoming.peers.show(&peers);
        }
        let late = (late.is_some() || !opening.0.is_empty()).then(|| {
            let (stop, stopped) = tokio::sync::oneshot::channel();
            LateTask {
                stop,
                task: tokio::spawn(crate::dht_utils::keep_late_incoming(
                    late,
                    peers.clone(),
                    kept.clone(),
                    stopped,
                    opening,
                )),
            }
        });
        Self {
            late,
            kept,
            peers,
            registration,
        }
    }

    // The registration, the connections and the peer list, for the
    // torrent's build. A peer that connects for the magnet is still taken
    // until [`Self::finish`], once the torrent is registered in its place.
    async fn before_build(
        &mut self,
    ) -> (
        Option<FetchRegistration>,
        Vec<crate::peer_info_reader::KeptConnection>,
        PeerList,
    ) {
        self.kept.stop().await;
        (
            self.registration.take(),
            self.kept.take(),
            self.peers.idle_list(),
        )
    }

    // The connections taken since [`Self::before_build`], those still
    // opening, and the peer list as the fetch left it, the peers that
    // connected since among it: the fetch takes no peer that connects from
    // now, and those it was taking are kept or let go first.
    async fn finish(
        mut self,
    ) -> (
        Vec<crate::peer_info_reader::KeptConnection>,
        crate::dht_utils::Openings,
        PeerList,
    ) {
        let mut opening = crate::dht_utils::Openings::default();
        if let Some(mut late) = self.late.take() {
            let (stop, _) = tokio::sync::oneshot::channel();
            let _ = std::mem::replace(&mut late.stop, stop).send(());
            if let Ok(left) = (&mut late.task).await {
                opening = left;
            }
        }
        self.kept.stop().await;
        (self.kept.take(), opening, self.peers.idle_list())
    }
}

/// Each torrent's 20-byte ids, and `HASH('req2', id)` an encryption
/// handshake names each by, so an accepted connection finds its torrent
/// in one lookup (libtorrent `torrent_list::find_obfuscated`); and how many
/// torrents set each encryption policy over the session's. A magnet whose
/// metadata is being fetched is indexed as its fetch.
#[derive(Default)]
struct TorrentIndex {
    by_hash: HashMap<Id20, Indexed>,
    /// The id and the policy its torrent sets over the session's.
    by_obfuscated: HashMap<Id20, (Id20, Indexed, Option<crate::mse::EncryptionPolicy>)>,
    /// Torrents setting `Disabled`, `Allow`, `Require` and `Prefer`.
    overrides: [usize; 4],
}

impl TorrentIndex {
    fn slot(policy: crate::mse::EncryptionPolicy) -> usize {
        match policy {
            crate::mse::EncryptionPolicy::Disabled => 0,
            crate::mse::EncryptionPolicy::Allow => 1,
            crate::mse::EncryptionPolicy::Require => 2,
            crate::mse::EncryptionPolicy::Prefer => 3,
        }
    }

    fn insert(
        &mut self,
        id: Indexed,
        hashes: InfoHashes,
        encryption: Option<crate::mse::EncryptionPolicy>,
    ) {
        self.insert_ids(id, hashes, encryption);
        if let Some(policy) = encryption {
            self.overrides[Self::slot(policy)] += 1;
        }
    }

    // The ids of `hashes` for `id`, its policy counted once already.
    fn insert_ids(
        &mut self,
        id: Indexed,
        hashes: InfoHashes,
        encryption: Option<crate::mse::EncryptionPolicy>,
    ) {
        for hash in hashes.ids20() {
            self.by_hash.insert(hash, id);
            self.by_obfuscated
                .insert(crate::mse::obfuscated_hash(&hash), (hash, id, encryption));
        }
    }

    fn remove(
        &mut self,
        id: Indexed,
        hashes: InfoHashes,
        encryption: Option<crate::mse::EncryptionPolicy>,
    ) {
        self.remove_ids(id, hashes);
        if let Some(policy) = encryption {
            let count = &mut self.overrides[Self::slot(policy)];
            *count = count.saturating_sub(1);
        }
    }

    // The ids of `hashes` that name `id`, its policy left counted.
    fn remove_ids(&mut self, id: Indexed, hashes: InfoHashes) {
        for hash in hashes.ids20() {
            if self.by_hash.get(&hash) == Some(&id) {
                self.by_hash.remove(&hash);
            }
            let obfuscated = crate::mse::obfuscated_hash(&hash);
            if self.by_obfuscated.get(&obfuscated).map(|(_, t, _)| *t) == Some(id) {
                self.by_obfuscated.remove(&obfuscated);
            }
        }
    }

    fn by_hash(&self, hash: Id20) -> Option<Indexed> {
        self.by_hash.get(&hash).copied()
    }

    /// The id an encryption handshake named by `HASH('req2', id)`, its
    /// torrent, and the torrent's policy under the session's `session`.
    fn by_obfuscated(
        &self,
        obfuscated: &Id20,
        session: crate::mse::EncryptionPolicy,
    ) -> Option<(Id20, Indexed, crate::mse::EncryptionPolicy)> {
        let (hash, id, encryption) = *self.by_obfuscated.get(obfuscated)?;
        Some((hash, id, encryption.unwrap_or(session)))
    }

    /// What an accepted connection may be taken as under the session's
    /// `session` and every torrent's policy. A torrent with none of its own
    /// keeps `session`, which already counts.
    fn incoming(&self, session: crate::mse::EncryptionPolicy) -> crate::mse::Incoming {
        use crate::mse::EncryptionPolicy::{Allow, Disabled, Prefer, Require};
        let any = |policy| self.overrides[Self::slot(policy)] > 0;
        crate::mse::Incoming {
            encrypted: session != Disabled || any(Allow) || any(Prefer) || any(Require),
            plaintext: session != Require || any(Disabled) || any(Allow) || any(Prefer),
        }
    }
}

/// The peers the DHT finds for `info_hash`, announcing `port` to the nodes
/// closest to it. The DHT search reads the port when it starts, so a new
/// port starts a new search, which announces it (libtorrent
/// `torrent::dht_announce` reads the port at each announce), and so does
/// each change of `announce` (libtorrent `torrent_handle::force_dht_announce`).
fn dht_peers(
    dht: Dht,
    info_hash: Id20,
    mut port: ListenPort,
    mut announce: tokio::sync::watch::Receiver<()>,
) -> BoxStream<'static, SocketAddr> {
    async_stream::stream! {
        loop {
            let ports = *port.borrow_and_update();
            let mut peers = dht.get_peers_announcing(info_hash, ports.v4, ports.v6);
            announce.mark_unchanged();
            loop {
                tokio::select! {
                    peer = peers.next() => match peer {
                        Some(peer) => yield peer,
                        None => return,
                    },
                    Ok(()) = port.changed() => break,
                    Ok(()) = announce.changed() => break,
                }
            }
        }
    }
    .boxed()
}

pub struct Session {
    pub(crate) rtc: Option<Arc<dyn crate::rtc::RtcEndpoint>>,
    rtc_unavailable: crate::rtc::Unavailable,
    // Core state and services
    pub(crate) db: RwLock<SessionDatabase>,
    next_id: AtomicUsize,
    pub(crate) bitv_factory: Arc<dyn BitVFactory>,
    pub(crate) spawner: BlockingSpawner,

    // Network
    // The DHT's, and every torrent's that names none of its own.
    identity: Identity,
    announce_port: Arc<AnnouncePort>,
    listen_addr: Option<SocketAddr>,
    // Whether the DHT runs over the listener's uTP socket, whose UDP port
    // `announce_port` keeps the mapping of.
    dht_on_listener: bool,
    // The port SSL torrents announce: the SSL listener's, or the port a
    // mapper got for it, while the session announces a port at all.
    ssl_port: Arc<AnnouncePort>,
    ssl_listen_addr: Option<SocketAddr>,
    // Our address as the internet sees it, one for each family.
    pub(crate) external_ips: Arc<ExternalIps>,
    // When the session started, which dates the closes its peer lists
    // order connect candidates by (libtorrent `session_impl::m_created`).
    started: tokio::time::Instant,
    dht: Option<Dht>,
    pub(crate) connector: Arc<StreamConnector>,
    pub(crate) utp_sockets: Vec<crate::network::UtpSocket>,
    // The clients every request is asked through: metainfo and the allow
    // list by their URL, trackers and web seeds each held to the address
    // its request was checked at.
    pub(crate) http_clients: Arc<dyn HttpClients>,
    // Resolves web seeds' host names, so their addresses are known before
    // they are asked: the session's resolver.
    pub(crate) resolver: Arc<dyn Resolver>,
    udp_tracker_client: UdpTrackerClient,
    disable_trackers: bool,
    stopped_announces: StoppedAnnounces,
    // `SessionOptions::tracker_receive_timeout` and
    // `tracker_completion_timeout`.
    tracker_timeouts: crate::tracker::TrackerTimeouts,
    // The turns HTTP announces take, shared with every session that shares
    // limits.
    http_announces: HttpAnnounces,
    // Rung as an announce table or a metadata fetch's phase changes.
    trackers_changed: Option<TrackersChanged>,

    // Lifecycle management
    cancellation_token: CancellationToken,
    _cancellation_token_drop_guard: DropGuard,
    // Every task the session spawns: stop() returns once they are gone.
    tasks: TaskTracker,
    // What lets the swarm reach this session: its listeners, its DHT and its
    // local discovery. stop() ends them, and waits for them, before any
    // tracker hears stopped.
    swarm: CancellationToken,
    swarm_tasks: TaskTracker,

    // Runtime settings
    output_folder: PathBuf,
    peer_opts: PeerConnectionOptions,
    default_storage_factory: Option<BoxStorageFactory>,
    persistence: Option<Arc<dyn SessionPersistenceStore>>,
    trackers: HashSet<url::Url>,

    /// Local discovery, unless disabled; it may not have joined its groups
    /// yet (see [`Session::rejoin_local_discovery`]).
    pub(crate) lsd: Option<LocalServiceDiscovery>,

    /// Each info hash a peer finder was asked for, with the finder's source,
    /// at the moment it handed the torrent a stream: a test's record of
    /// where each torrent looks.
    #[cfg(test)]
    pub(crate) handed_out: std::sync::Mutex<Vec<(Id20, crate::type_aliases::PeerSourceFlag)>>,

    // Limits and throttling
    pub(crate) concurrent_initialize_semaphore: Arc<tokio::sync::Semaphore>,
    pub(crate) connection_slots: Arc<ConnectionSlots>,
    // Read by every torrent's peer list at each judgment; changed by
    // `set_allow_multiple_connections_per_ip`.
    pub(crate) allow_multiple_connections_per_ip: Arc<AtomicBool>,
    // What every torrent's hostless peers are reached at; see
    // [`crate::peer_book`].
    pub(crate) peer_book: Arc<crate::peer_book::PeerBook>,
    // `SessionOptions::allow_idna`.
    pub(crate) allow_idna: bool,
    pub ratelimits: Limits,

    // Read wherever an address is judged, by the DHT too; changed by
    // `set_ip_filter`.
    filter: Arc<AddressFilter>,

    // Monitoring / tracing / logging
    pub(crate) stats: Arc<SessionStats>,
    root_span: Option<tracing::Span>,

    // Feature flags
    pub ipv4_only: bool,
    pub peer_limit: Option<usize>,
    // Hands out the session's upload slots to the peers of every torrent.
    pub(crate) choker: Arc<Choker>,
    // Samples the rates of the torrents that move bytes.
    pub(crate) rate_tick: Arc<RateTick>,
    pub(crate) disable_pex: bool,
    // Whether the session listens on uTP, and so connects over it.
    pub(crate) utp: bool,
    // The name its uTP threads share, when it has threads of its own.
    #[cfg(test)]
    pub(crate) utp_threads: Option<String>,
}

/// A 40 character hex string is a v1 info hash. Checking the length alone
/// also matches URLs that happen to be 40 characters long, such as
/// https://nyaa.si/download/1234567.torrent.
fn is_bare_info_hash(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

// A torrent file an add was given or fetched, read.
fn decoded(bytes: Bytes) -> Result<ParsedTorrentFile, AddFault> {
    torrent_from_bytes(bytes)
        .context("error decoding torrent")
        .map_err(AddFault::Metainfo)
}

async fn torrent_from_url(
    clients: &dyn HttpClients,
    url: &str,
) -> Result<ParsedTorrentFile, AddFault> {
    // A `.torrent` link can carry a credential in its user, path or query,
    // as a private tracker's download link does: errors name it by scheme,
    // host and port, and client errors lose their URL (SECURITY.md,
    // "Credentials stay with their scope").
    let shown = crate::tracker::redacted_tracker_url(url);
    let parsed = url::Url::parse(url)
        .with_context(|| format!("{shown} is not a URL"))
        .map_err(AddFault::Download)?;
    let mut response = crate::reply::fetch(clients, &parsed)
        .await
        .context("error downloading torrent metadata")
        .map_err(AddFault::Download)?;
    if !response.status().is_success() {
        return Err(AddFault::DownloadStatus {
            link: shown,
            status: response.status(),
        });
    }
    let limit = crate::core::torrent_metainfo::MAX_TORRENT_FILE_BYTES;
    if response
        .content_length()
        .is_some_and(|length| length > limit as u64)
    {
        return Err(AddFault::DownloadTooLarge { link: shown, limit });
    }
    let mut b = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .with_context(|| format!("error reading response body from {shown}"))
        .map_err(AddFault::Download)?
    {
        if b.len() + chunk.len() > limit {
            return Err(AddFault::DownloadTooLarge { link: shown, limit });
        }
        b.extend_from_slice(&chunk);
    }
    decoded(Bytes::from(b))
}

// The DHT is Weaver's own, whichever client the session's torrents go as:
// BEP 5's "v" is Weaver's two letters followed by its major and minor version
// as bytes.
fn dht_client_version() -> Vec<u8> {
    let (major, minor, _, _) = crate::crate_version!();
    vec![b'W', b'V', major, minor]
}

pub fn read_local_file_including_stdin(filename: &str) -> anyhow::Result<Vec<u8>> {
    let mut buf = Vec::new();
    if filename == "-" {
        std::io::stdin()
            .read_to_end(&mut buf)
            .context("error reading stdin")?;
    } else {
        std::fs::File::open(filename)
            .context("error opening")?
            .read_to_end(&mut buf)
            .context("error reading")?;
    }
    Ok(buf)
}

pub(crate) struct CheckedIncomingConnection {
    /// The remote peer connected to us or made the channel offer.
    pub opened_by_peer: bool,
    pub kind: ConnectionKind,
    pub peer: crate::peer_handle::PeerHandle,
    pub reader: BoxAsyncReadVectored,
    pub writer: crate::mse::Outbound,
    pub read_buf: ReadBuf,
    pub handshake: Handshake,
    /// How the peer's handshake went (libtorrent
    /// `bt_peer_connection::m_encrypted`, `m_rc4_encrypted`).
    pub encryption: crate::mse::Encryption,
    /// What has crossed the socket so far, the handshakes included.
    pub meter: Meter,
}

impl Session {
    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancellation_token
    }

    pub fn identity(&self) -> &Identity {
        &self.identity
    }

    /// How a torrent added with no naming of its own looks names up and
    /// asks over HTTP: the session's resolver and clients.
    pub fn naming(&self) -> TorrentNaming {
        TorrentNaming {
            resolver: self.resolver.clone(),
            http_clients: self.http_clients.clone(),
        }
    }

    pub fn get_dht(&self) -> Option<&Dht> {
        self.dht.as_ref()
    }

    /// What the I2P DHT on the session's leg counted; none while the leg
    /// carries no DHT.
    pub fn i2p_dht_counted(&self) -> Option<crate::session_stats::i2p_dht::I2pDhtSnapshot> {
        let dht = self.connector.i2p()?.dht();
        dht.carries().then(|| dht.counted())
    }

    /// Whether [`Session::stop`] has begun: from then on no torrent of the
    /// session goes live.
    pub(crate) fn is_stopping(&self) -> bool {
        self.swarm.is_cancelled()
    }

    /// Resolves once [`Session::stop`] has stopped the session's swarm: its
    /// listeners, DHT and local discovery are gone, and its DHT has written
    /// its table for the last time. Never before the stop begins. The
    /// future holds no reference to the session.
    pub fn swarm_stopped(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let swarm_tasks = self.swarm_tasks.clone();
        async move { swarm_tasks.wait().await }
    }

    /// Joins local service discovery's groups on the interfaces up now, for
    /// a caller that saw them change: again, or for the first time when no
    /// join has succeeded since the session opened, which starts its
    /// announces and its listening. Nothing to do when the session runs no
    /// local service discovery; on failure it stays as it was, on the
    /// groups joined before or on none.
    pub fn rejoin_local_discovery(&self) -> anyhow::Result<()> {
        match &self.lsd {
            Some(lsd) => lsd.join(),
            None => Ok(()),
        }
    }

    /// Starts the session's IPv6 DHT once its route has an IPv6 address
    /// libtorrent would give a node, and stops it once the route has none,
    /// for a caller that saw the interfaces change. libtorrent opens a
    /// listen socket, and a DHT node on it, for an address that appears
    /// (`on_ip_change`, session_impl.cpp:2002-2014, then 2206-2211), and
    /// deletes the node of a socket whose address went (2159-2163, v2.0.15).
    /// A stopped node keeps its table, so a returning address goes on from
    /// it. Asks the route nothing when the session is IPv4-only or runs no
    /// DHT, and changes nothing on a proxied route, whose IPv6 node a new
    /// session tries again as the route or proxy changes. What changed.
    pub fn follow_ipv6_route(&self) -> Option<Ipv6RouteChange> {
        let dht = self.dht.as_ref()?;
        if self.ipv4_only {
            return None;
        }
        let before = dht.ipv6_phase();
        if !matches!(
            before,
            crate::dht::Ipv6Phase::Waits
                | crate::dht::Ipv6Phase::Stopped
                | crate::dht::Ipv6Phase::Runs { proving: false }
        ) {
            return None;
        }
        match crate::route_interface::ipv6_dht(self.http_clients.as_ref()) {
            crate::route_interface::Ipv6Dht::Runs if !dht.runs_ipv6() => {
                dht.start_ipv6();
                dht.runs_ipv6().then_some(Ipv6RouteChange::Started)
            }
            crate::route_interface::Ipv6Dht::None if dht.runs_ipv6() => {
                dht.stop_ipv6();
                (!dht.runs_ipv6()).then_some(Ipv6RouteChange::Stopped)
            }
            _ => None,
        }
    }

    /// The limits the session holds to now.
    pub fn limits(&self) -> SessionLimits {
        SessionLimits {
            connections_limit: self.connection_slots.limit(),
            unchoke_slots_limit: self.choker.slots(),
            connection_speed: self.connection_slots.speed(),
        }
    }

    /// Hold the session to `limits` from now on.
    pub fn set_limits(&self, limits: SessionLimits) {
        self.connection_slots.set_limit(limits.connections_limit);
        self.choker.set_slots(limits.unchoke_slots_limit);
        self.connection_slots.set_speed(limits.connection_speed);
    }

    /// The encryption the session's connections are made under now, unless
    /// a torrent names its own.
    pub fn encryption(&self) -> crate::mse::EncryptionPolicy {
        self.connector.encryption()
    }

    /// Make the session's connections under `policy` from now on, and
    /// announce it from the next announce: the connections already made
    /// keep what they negotiated.
    pub fn set_encryption(&self, policy: crate::mse::EncryptionPolicy) {
        self.connector.set_encryption(policy);
    }

    /// The orders the session's outgoing connections try TCP and uTP in
    /// now, while a torrent downloads and while it seeds.
    pub fn dial_orders(&self) -> crate::DialOrders {
        self.connector.dial_orders()
    }

    /// Dial peers in `orders` from the next dial on: a dial under way keeps
    /// its plan, and a connection made keeps its transport.
    pub fn set_dial_orders(&self, orders: crate::DialOrders) {
        self.connector.set_dial_orders(orders);
    }

    /// Whether peers at one address may each hold a connection to a torrent
    /// now.
    pub fn allows_multiple_connections_per_ip(&self) -> bool {
        self.allow_multiple_connections_per_ip
            .load(Ordering::Relaxed)
    }

    /// Let peers at one address each hold a connection to a torrent, or
    /// not, from now on (libtorrent `allow_multiple_connections_per_ip`,
    /// which `apply_settings` changes with no callback: each
    /// `torrent::get_peer_list_state` reads it afresh). Every torrent's
    /// connect loop looks again, so a peer the gate held back is dialed
    /// without waiting for the connection at its address to close; the
    /// connections already made stay.
    pub fn set_allow_multiple_connections_per_ip(&self, allow: bool) {
        if self
            .allow_multiple_connections_per_ip
            .swap(allow, Ordering::Relaxed)
            == allow
        {
            return;
        }
        let torrents: Vec<_> = self.db.read().torrents.values().cloned().collect();
        for torrent in torrents {
            if let Some(live) = torrent.live() {
                live.connections_per_ip_changed();
            }
        }
    }

    /// The IP filter the session holds to now.
    pub fn ip_filter(&self) -> IpFilter {
        self.filter.held.read().clone()
    }

    /// Hold the session to `filter` from now on: every torrent's peers it
    /// refuses leave the peer list, a connection to one closing first
    /// (libtorrent `session_impl::set_ip_filter` and
    /// `update_privileged_ports`, which run `torrent::ip_filter_updated` and
    /// `privileged_port_updated` over every torrent). Trackers are held to it
    /// from their next announce, and the DHT from its next datagram: a node
    /// its table already holds stays until it fails (libtorrent v2.1.2
    /// `apply_filter_to_dht`).
    pub fn set_ip_filter(&self, filter: IpFilter) {
        {
            let mut held = self.filter.held.write();
            if *held == filter {
                return;
            }
            *held = filter;
        }
        let torrents: Vec<_> = self.db.read().torrents.values().cloned().collect();
        for torrent in torrents {
            if let Some(live) = torrent.live() {
                live.refilter();
            }
        }
    }

    /// The filter changed as its writer leaves it, before any torrent has
    /// looked at its peers again.
    #[cfg(test)]
    pub(crate) fn hold_ip_filter(&self, filter: IpFilter) {
        *self.filter.held.write() = filter;
    }

    /// Whether the session refuses a peer on `port`.
    pub(crate) fn refuses_port(&self, port: u16) -> bool {
        self.filter.held.read().refuses_port(port)
    }

    fn merge_peer_opts(&self, other: Option<PeerConnectionOptions>) -> PeerConnectionOptions {
        let other = match other {
            Some(o) => o,
            None => self.peer_opts,
        };
        PeerConnectionOptions {
            connect_timeout: other.connect_timeout.or(self.peer_opts.connect_timeout),
            read_write_timeout: other
                .read_write_timeout
                .or(self.peer_opts.read_write_timeout),
            keep_alive_interval: other
                .keep_alive_interval
                .or(self.peer_opts.keep_alive_interval),
            handshake_timeout: other.handshake_timeout.or(self.peer_opts.handshake_timeout),
            max_request_window: other
                .max_request_window
                .or(self.peer_opts.max_request_window),
            encryption: other.encryption.or(self.peer_opts.encryption),
            dial_orders: other.dial_orders.or(self.peer_opts.dial_orders),
        }
    }

    /// Spawn a task in the context of the session.
    #[track_caller]
    pub fn spawn(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    ) {
        spawn_with_cancel(
            span,
            name,
            self.cancellation_token.clone(),
            self.tasks.track_future(fut),
        );
    }

    /// Spawn a task the swarm reaches this session through; stop() ends it
    /// before the trackers hear stopped.
    fn spawn_on_swarm(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    ) {
        spawn_with_cancel(
            span,
            name,
            self.swarm.clone(),
            self.swarm_tasks.track_future(fut),
        );
    }

    #[cfg(test)]
    pub(crate) fn stopped_announces(&self) -> &StoppedAnnounces {
        &self.stopped_announces
    }

    /// From now on no tracker hears `stopped` from this session: the address
    /// it would go out from no longer carries this session's traffic.
    pub fn withhold_stopped(&self) {
        self.stopped_announces.withhold();
    }

    /// Once the connections of the last run of `torrent` to end have closed
    /// and counted what they moved, so [`ManagedTorrent::totals`] has it
    /// all: the wait its `stopped` announce makes, under the same bound,
    /// which runs from `since`: torrents that left together are waited for
    /// one after the other within one bound. At once when no run of it is
    /// ending. A run that outlasts the bound
    /// counts the rest later. The wait changes nothing, so it may be dropped
    /// at any point.
    ///
    /// [`ManagedTorrent::totals`]: crate::torrent_state::ManagedTorrent::totals
    pub async fn run_closed(&self, torrent: &ManagedTorrentHandle, since: tokio::time::Instant) {
        let ending = torrent.shared().ending_run.lock().clone();
        let Some(mut run) = ending else {
            return;
        };
        let until = since + self.stopped_announces.run_end();
        if tokio::time::timeout_at(until, run.closed()).await.is_err() {
            debug!(id = torrent.id(), "a run's connections outlast its end");
        }
    }

    pub(crate) fn rs(&self) -> Option<tracing::Id> {
        self.root_span.as_ref().and_then(|s| s.id())
    }

    /// Stop the session and all managed tasks. Each step logs as it starts,
    /// naming what it waits on. The swarm loses this session first: its
    /// listeners, DHT and local discovery are gone, and its torrents' peers
    /// dropped, before the trackers hear stopped, when they may.
    pub async fn stop(&self) {
        let listen = self.listen_addr().is_some();
        info!(
            ?listen,
            "stopping the session: closing its listeners, DHT and local discovery"
        );
        // Announces still waiting for their answers are dropped from here
        // on; the `stopped` announces below still go.
        self.stopped_announces.shut_down();
        self.swarm.cancel();
        self.swarm_tasks.close();
        self.swarm_tasks.wait().await;
        for socket in self.utp_sockets.iter().chain(self.connector.rebound_utp()) {
            if let Err(error) = socket.shutdown().await {
                debug!(%error, "error shutting down uTP socket");
            }
        }
        let torrents = self
            .db
            .read()
            .torrents
            .values()
            .cloned()
            .collect::<Vec<_>>();
        info!(
            ?listen,
            torrents = torrents.len(),
            "stopping the session: pausing its torrents"
        );
        for torrent in torrents {
            if let Err(e) = torrent.pause() {
                debug!("error pausing torrent: {e:#}");
            }
        }
        // Let the trackers hear `stopped` before the UDP tracker client goes away.
        let stopped = &self.stopped_announces;
        info!(
            ?listen,
            timeout = ?stopped.whole(),
            "stopping the session: waiting on its trackers' stopped announces"
        );
        if tokio::time::timeout(stopped.whole(), stopped.wait_idle())
            .await
            .is_err()
        {
            info!(
                ?listen,
                "stopping the session: not every tracker heard stopped in time"
            );
        }
        info!(
            ?listen,
            "stopping the session: closing its trackers and removing its port mappings"
        );
        self.cancellation_token.cancel();
        if let Some(endpoint) = &self.rtc {
            endpoint.trackers().pool().shutdown().await;
        }
        self.tasks.close();
        self.tasks.wait().await;
        info!(?listen, "the session stopped");
    }

    /// Run a callback given the currently managed torrents.
    pub fn with_torrents<R>(
        &self,
        callback: impl Fn(&mut dyn Iterator<Item = (TorrentId, &ManagedTorrentHandle)>) -> R,
    ) -> R {
        callback(&mut self.db.read().torrents.iter().map(|(id, t)| (*id, t)))
    }

    pub fn get(&self, id: TorrentIdOrHash) -> Option<ManagedTorrentHandle> {
        match id {
            TorrentIdOrHash::Id(id) => self.db.read().torrents.get(&id).cloned(),
            TorrentIdOrHash::Hash(id) => self.db.read().by_hash(id).map(|(_, t)| t.clone()),
        }
    }

    /// Ends the magnet's add under way that named `named`, with `why`, as
    /// the session ends one: its claim goes, its fetch, or its metadata
    /// hook, is dropped where it waits, and its trackers that answered a
    /// `started` hear `stopped`. The add returns `why`. False when no
    /// magnet's add that named exactly `named` is under way here.
    pub fn end_add(&self, named: InfoHashes, why: AddEnded) -> bool {
        self.db.write().end_add(named, why)
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.listen_addr
    }

    /// The session's connections that ran on its uTP threads: incoming,
    /// outgoing, and those of either on its first uTP thread.
    #[cfg(test)]
    pub(crate) fn on_utp_threads(&self) -> [usize; 3] {
        self.utp_threads
            .as_deref()
            .map_or([0; 3], crate::peer_connection::on_utp_threads)
    }

    /// The connections carried over from a metadata fetch that a torrent of
    /// the session took up on one of its uTP threads.
    #[cfg(test)]
    pub(crate) fn resumed_on_utp_threads(&self) -> usize {
        self.utp_threads
            .as_deref()
            .map_or(0, crate::peer_connection::resumed_on_utp_threads)
    }

    /// Whether the session listens on uTP as well, on the listen address.
    pub fn listens_utp(&self) -> bool {
        self.utp
    }

    /// Whether the session speaks uTP at all: it listens on uTP, or it
    /// connects out over a uTP socket of its own.
    pub fn uses_utp(&self) -> bool {
        !self.utp_sockets.is_empty() || self.connector.rebound_utp().is_some()
    }

    /// Our address as the internet sees it, IPv4 first, of each family the
    /// vote has settled on.
    pub fn external_ips(&self) -> Vec<IpAddr> {
        self.external_ips.get()
    }

    /// Our identity under an SSL torrent's CA becomes `identity`: new
    /// connections and announces present it, running ones keep theirs. A
    /// torrent that waits for one starts; one left without one stops its
    /// run and waits. Refused for a torrent that is not an SSL torrent, and
    /// for a key that is not the certificate's.
    pub fn set_ssl_identity(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        identity: Option<SslIdentity>,
    ) -> anyhow::Result<()> {
        let ssl = handle.shared().ssl.as_ref().context(NotSslTorrent)?;
        ssl.set_identity(identity)?;
        if !ssl.has_identity() {
            return Ok(handle.wait_for_certificate()?);
        }
        if handle.waits_for_certificate() {
            handle.start(false)?;
        }
        Ok(())
    }
}

pub(crate) struct ResolveMagnetResult {
    pub metadata: TorrentMetadata,
    pub peer_rx: PeerStream,
    /// The torrent's peer list, as the metadata connections left it.
    pub peers: PeerList,
    pub seen_peers: Vec<SocketAddr>,
    /// The fetch's connections, handed over to be the torrent's.
    pub kept: Vec<crate::peer_info_reader::KeptConnection>,
    /// Where peers that connect for the magnet still come while the fetch
    /// is registered, and what they are answered with.
    pub late: Option<crate::dht_utils::LateIncoming>,
    /// Its connections still opening as the metadata came in, and their
    /// peers.
    pub opening: crate::dht_utils::Openings,
    pub opening_at: Vec<crate::peer_handle::PeerHandle>,
    /// The torrent's peer options over the session's.
    pub peer_opts: PeerConnectionOptions,
}

// Ad adapter for converting stats into the format that tracker_comms accepts.
struct PeerRxTorrentInfo {
    info_hashes: InfoHashes,
    // A tracker can ask for peers before the add becomes a managed torrent.
    peer_limit: Option<usize>,
    // Weak for the reason `Session::reachable` gives.
    session: std::sync::Weak<Session>,
    // Kept once found, so the counters stay readable after the torrent is
    // removed from the session (for the `stopped` announce).
    torrent: std::sync::OnceLock<ManagedTorrentHandle>,
}

// The initial uTP connection limit when the caller left it unset.
fn session_utp_opts(
    utp: &mut weaver_utp::SocketOpts,
    connections_limit: usize,
    shards: Option<&weaver_utp::Shards>,
) {
    if utp.shards.is_none() {
        utp.shards = shards.cloned();
    }
    if utp.connections_limit.is_none() {
        utp.connections_limit = std::num::NonZeroUsize::new(connections_limit);
    }
}

// uTP threads per session: the first reads and sends on the session's uTP
// sockets and finds each datagram's stream; the streams of a kernel socket,
// and the peers on them, run on the others. The threads are the session's,
// not a torrent's or a socket's, and an idle one is parked, so the count
// does not grow with the torrents held. A tunnel's streams stay on the
// first.
pub(crate) const UTP_THREADS: usize = 2;

// The session's uTP threads, when it runs on a multi-threaded runtime:
// `UTP_THREADS`, held to the machine's cores, named apart from other
// sessions' within the 15 bytes Linux keeps of a thread's name
// (`utp{session}-{index}`). None start until a uTP socket places a task.
fn utp_shards() -> Option<weaver_utp::Shards> {
    static SESSIONS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    if tokio::runtime::Handle::current().runtime_flavor()
        != tokio::runtime::RuntimeFlavor::MultiThread
    {
        return None;
    }
    let session = SESSIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    Some(weaver_utp::Shards::new(
        &format!("utp{session}"),
        UTP_THREADS,
    ))
}

#[cfg(test)]
mod incoming_tests;
#[cfg(test)]
mod local_tests;
#[cfg(test)]
mod tests;

/// What [`Session::follow_ipv6_route`] changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ipv6RouteChange {
    /// The route has an IPv6 address that gives a DHT node: the IPv6 DHT
    /// runs.
    Started,
    /// The route's last such address went: the IPv6 DHT stopped, its table
    /// kept.
    Stopped,
}

/// An identity was given to a torrent that has no certificate of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the torrent is not an SSL torrent")]
struct NotSslTorrent;
