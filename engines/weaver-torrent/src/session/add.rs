// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use super::FetchHandover;
use super::add_fault::AddFault;
use super::options::AddTorrent;
use super::options::AddTorrentOptions;
use super::options::AddTorrentResponse;
use super::options::{FetchedMetadata, ListOnlyResponse};
use super::peer_finder::{self, PeerAsk, TrackerAsk};
use super::peer_sources::Discovery;
use super::peer_sources::FetchPhase;
use super::peer_sources::MetadataFetch;
use super::peer_sources::a_tracker_answered;
use super::peer_sources::follow_fetch;
use super::peer_sources::merge_tracker_tiers;
use super::peer_sources::metainfo_tracker_tiers;
use super::peer_sources::own_tracker_tiers;
use std::{
    borrow::Cow,
    collections::HashSet,
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    sync::Arc,
};

use crate::Identity;
use crate::bencode::bencode_serialize_to_writer;
use crate::buffers::ByteBufOwned;
use crate::core::{
    hash_id::InfoHashes,
    magnet::Magnet,
    net::NamedBy,
    torrent_metainfo::{TorrentMetaV1Info, ValidatedTorrentMetaV1Info, WebSeed, WebSeedKind},
    v2_tree::torrent_name,
};
use crate::dht::Id20;
use crate::ssl::SslTorrent;
use crate::torrent_state::live::web_seed::WebSeeds;
use crate::tracker::{Tracker, TrackerHandover, TrackerStatus, TrackerTask};
use crate::{
    FileInfos, ManagedTorrent, ManagedTorrentShared,
    dht_utils::{MetadataPeers, ReadMetainfoResult, read_metainfo_from_peer_receiver},
    limits::Limits,
    merge_streams::merge_streams,
    peer_connection::PeerConnectionOptions,
    peer_info_reader::{self, FetchDht, KeptConnection},
    piece_priority::{
        FilePriority, file_priorities, file_to_piece_priorities, validate_piece_priorities,
        wanted_files,
    },
    storage::{StorageFactoryExt, filesystem::FilesystemStorageFactory},
    torrent_state::{
        ManagedTorrentLocked, ManagedTorrentOptions, ManagedTorrentState, TorrentMetadata,
        initializing::{Checkpoint, InitialCheck, TorrentStateInitializing, normalize_checkpoint},
        live::peers::PeerList,
        seed_mode::SeedMode,
    },
    type_aliases::{BF, PeerStream},
};
use anyhow::Context;
use arc_swap::ArcSwapOption;
use bytes::Bytes;
use futures::{FutureExt, Stream, StreamExt, TryFutureExt, future::BoxFuture, stream::BoxStream};
use parking_lot::RwLock;
use serde::Serialize;
use tokio::sync::Notify;
use tracing::{Instrument, debug_span, info, trace};

use super::{
    AddEnded, AddScheme, FETCH_INCOMING_QUEUE, FetchRegistration, FetchingMagnet, Grown,
    Registered, ResolveMagnetResult, Session, decoded, is_bare_info_hash, torrent_from_url,
};

// What an add starts from, its text read once.
enum AddFrom<'a> {
    // A magnet link, or a bare info hash.
    Magnet(Cow<'a, str>),
    File(FileFrom<'a>),
}

enum FileFrom<'a> {
    Web(Cow<'a, str>),
    Bytes(Bytes),
    Unsupported(Cow<'a, str>),
}

// `//` follows the scheme.
fn names_a_host(url: &str) -> bool {
    url.split_once(':')
        .is_some_and(|(_, rest)| rest.starts_with("//"))
}

impl<'a> From<AddTorrent<'a>> for AddFrom<'a> {
    fn from(add: AddTorrent<'a>) -> Self {
        let url = match add {
            AddTorrent::Url(url) => url,
            AddTorrent::TorrentFileBytes(bytes) => return Self::File(FileFrom::Bytes(bytes)),
        };
        match AddScheme::of(&url) {
            Some(AddScheme::Magnet) => Self::Magnet(url),
            Some(AddScheme::Http | AddScheme::Https) if names_a_host(&url) => {
                Self::File(FileFrom::Web(url))
            }
            Some(AddScheme::Http | AddScheme::Https) => Self::File(FileFrom::Unsupported(url)),
            None if is_bare_info_hash(&url) => Self::Magnet(url),
            None => Self::File(FileFrom::Unsupported(url)),
        }
    }
}

// `step`, raced against the session ending a magnet's add (`ending`).
async fn unless_ended<T>(
    ending: Option<&FetchingMagnet>,
    step: impl std::future::Future<Output = Result<T, AddFault>>,
) -> Result<T, AddFault> {
    match ending {
        Some(magnet) => magnet.end.unless_ended(step).await,
        None => step.await,
    }
}

fn compute_only_files_regex<ByteBuf: AsRef<[u8]>>(
    torrent: &ValidatedTorrentMetaV1Info<ByteBuf>,
    filename_re: &str,
) -> Result<Vec<usize>, AddFault> {
    let filename_re = regex::Regex::new(filename_re).map_err(AddFault::FileRegex)?;
    let mut only_files = Vec::new();
    for (idx, fd) in torrent.iter_file_details().enumerate() {
        let full_path = fd.filename.to_pathbuf();
        if filename_re.is_match(full_path.to_str().unwrap()) {
            only_files.push(idx);
        }
    }
    if only_files.is_empty() {
        return Err(AddFault::NoFileMatches);
    }
    Ok(only_files)
}

fn compute_only_files(
    info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
    only_files: Option<Vec<usize>>,
    only_files_regex: Option<String>,
    list_only: bool,
) -> Result<Option<Vec<usize>>, AddFault> {
    match (only_files, only_files_regex) {
        (Some(_), Some(_)) => Err(AddFault::FilesNamedTwice),
        (Some(only_files), None) => {
            let total_files = info.iter_file_lengths().count();
            for id in only_files.iter().copied() {
                if id >= total_files {
                    return Err(AddFault::FileOutOfRange(id));
                }
            }
            Ok(Some(only_files))
        }
        (None, Some(filename_re)) => {
            let only_files = compute_only_files_regex(info, &filename_re)?;
            if !list_only {
                info!(files = only_files.len(), "selected files to download");
            }
            Ok(Some(only_files))
        }
        (None, None) => Ok(None),
    }
}

// Whether each of a torrent's `files` files is one `only_files` names, one
// flag a file, built in one pass so a pass over the files does not search
// the list for each. An index past the files names none.
pub(crate) fn selected_files(only_files: &[usize], files: usize) -> Vec<bool> {
    let mut selected = vec![false; files];
    for &index in only_files {
        if let Some(flag) = selected.get_mut(index) {
            *flag = true;
        }
    }
    selected
}

// Each file's level at the start: those given, one a file; or Normal for the
// files `only_files` names and Ignored for the rest; or every file Normal.
// Padding is Ignored whatever is given.
fn compute_file_priorities(
    file_infos: &FileInfos,
    given: Option<Vec<FilePriority>>,
    only_files: Option<&[usize]>,
) -> Result<Vec<FilePriority>, AddFault> {
    let levels = match (given, only_files) {
        (Some(_), Some(_)) => return Err(AddFault::LevelsAndFiles),
        (Some(given), None) => {
            if given.len() != file_infos.len() {
                return Err(AddFault::LevelCount {
                    levels: given.len(),
                    files: file_infos.len(),
                });
            }
            given
        }
        (None, Some(only_files)) => selected_files(only_files, file_infos.len())
            .into_iter()
            .map(|selected| {
                if selected {
                    FilePriority::Normal
                } else {
                    FilePriority::Ignored
                }
            })
            .collect(),
        (None, None) => vec![FilePriority::Normal; file_infos.len()],
    };
    Ok(file_priorities(file_infos, &levels))
}

pub(super) fn merge_two_optional_streams<T>(
    s1: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
    s2: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
) -> Option<BoxStream<'static, T>> {
    match (s1, s2) {
        (Some(s1), None) => Some(Box::pin(s1)),
        (None, Some(s2)) => Some(Box::pin(s2)),
        (Some(s1), Some(s2)) => Some(Box::pin(merge_streams(s1, s2))),
        (None, None) => None,
    }
}

pub(super) fn torrent_file_from_info_bytes(
    info_bytes: &[u8],
    tracker_tiers: &[Vec<Tracker>],
) -> anyhow::Result<Bytes> {
    #[derive(Serialize)]
    struct Tmp<'a> {
        announce: &'a str,
        #[serde(rename = "announce-list")]
        announce_list: Vec<Vec<&'a str>>,
        info: crate::bencode::raw_value::RawValue<&'a [u8]>,
    }

    let mut w = Vec::new();
    let v = Tmp {
        info: crate::bencode::raw_value::RawValue(info_bytes),
        announce: tracker_tiers
            .iter()
            .flatten()
            .next()
            .map(|t| t.url.as_str())
            .unwrap_or(""),
        announce_list: tracker_tiers
            .iter()
            .map(|tier| tier.iter().map(|t| t.url.as_str()).collect())
            .collect(),
    };
    bencode_serialize_to_writer(&v, &mut w)?;
    Ok(w.into())
}

struct InternalAddResult {
    info_hashes: InfoHashes,
    metadata: Option<TorrentMetadata>,
    tracker_tiers: Vec<Vec<Tracker>>,
    name: Option<String>,
    /// The torrent's own trackers, its file's or its magnet link's, put it
    /// on I2P, whatever trackers the caller gave in their place
    /// (libtorrent 2.0.15 src/torrent.cpp:314-315 reads its file's,
    /// src/magnet_uri.cpp:350-352 its link's).
    own_on_i2p: bool,
}

impl Session {
    /// Add a torrent to the session.
    #[inline(never)]
    pub fn add_torrent<'a>(
        self: &'a Arc<Self>,
        add: AddTorrent<'a>,
        opts: Option<AddTorrentOptions>,
    ) -> BoxFuture<'a, Result<AddTorrentResponse, AddFault>> {
        async move {
            let mut opts = opts.unwrap_or_default();
            let add_res = match AddFrom::from(add) {
                AddFrom::Magnet(magnet) => {
                    let magnet = Magnet::parse(&magnet)
                        .context("provided path is not a valid magnet URL")
                        .map_err(AddFault::Magnet)?;
                    // The link's peers join those the caller named
                    // (libtorrent `add_torrent_params::peers`).
                    opts.initial_peers
                        .get_or_insert_default()
                        .extend(magnet.peers.iter().copied());
                    opts.web_seeds
                        .extend(magnet.web_seeds.iter().map(|url| WebSeed {
                            url: url.clone(),
                            kind: WebSeedKind::Url,
                            named_by: NamedBy::Torrent,
                        }));
                    if let Some(so) = magnet.get_select_only() {
                        // Only overwrite opts.only_files if user didn't specify
                        // the files
                        if opts.only_files.is_none() && opts.file_priorities.is_none() {
                            opts.only_files = Some(so);
                        }
                    }

                    let own_on_i2p = AddTorrentOptions::on_i2p(
                        &magnet
                            .trackers
                            .iter()
                            .filter_map(|t| Tracker::parse(t, NamedBy::Torrent).ok())
                            .map(|t| vec![t])
                            .collect::<Vec<_>>(),
                    );
                    InternalAddResult {
                        own_on_i2p,
                        info_hashes: magnet.info_hashes(),
                        // Each tracker of a magnet link is a tier of its own.
                        tracker_tiers: merge_tracker_tiers(
                            own_tracker_tiers(&opts).unwrap_or_else(|| {
                                magnet
                                    .trackers
                                    .into_iter()
                                    .filter_map(|t| Tracker::parse(&t, NamedBy::Torrent).ok())
                                    .map(|t| vec![t])
                                    .collect()
                            }),
                            std::iter::empty(),
                            false,
                        ),
                        metadata: None,
                        name: magnet.name,
                    }
                }
                AddFrom::File(from) => {
                    let torrent = match from {
                        FileFrom::Web(url) => {
                            // Fetched as the torrent names, when it names
                            // its own way.
                            let clients = opts
                                .naming
                                .as_ref()
                                .map_or(&self.http_clients, |naming| &naming.http_clients);
                            torrent_from_url(clients.as_ref(), &url).await?
                        }
                        FileFrom::Unsupported(url) => {
                            return Err(AddFault::UnsupportedUrl(
                                crate::tracker::redacted_tracker_url(&url),
                            ));
                        }
                        FileFrom::Bytes(bytes) => decoded(bytes)?,
                    };

                    let own_tiers = metainfo_tracker_tiers(&torrent.meta);
                    let own_on_i2p = AddTorrentOptions::on_i2p(&own_tiers);
                    let tracker_tiers = merge_tracker_tiers(
                        own_tracker_tiers(&opts).unwrap_or(own_tiers),
                        opts.trackers
                            .iter()
                            .flatten()
                            .filter_map(|t| Tracker::parse(t, NamedBy::Operator).ok()),
                        torrent.meta.info.data.private,
                    );

                    InternalAddResult {
                        info_hashes: torrent.meta.info_hashes,
                        metadata: Some(
                            TorrentMetadata::from_torrent(torrent.meta, torrent.torrent_bytes)
                                .map_err(AddFault::Metadata)?,
                        ),
                        tracker_tiers,
                        name: None,
                        own_on_i2p,
                    }
                }
            };

            self.add_torrent_internal(add_res, opts).await
        }
        .instrument(debug_span!(parent: self.rs(), "add_torrent"))
        .boxed()
    }

    fn get_default_subfolder_for_torrent(
        &self,
        info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
        magnet_name: Option<&str>,
    ) -> Result<Option<PathBuf>, AddFault> {
        let files = info
            .iter_file_details()
            .map(|fd| (fd.filename.to_pathbuf(), fd.len))
            .collect::<Vec<(PathBuf, u64)>>();
        if files.len() < 2 || info.is_single_file() {
            return Ok(None);
        }

        fn check_valid(pb: &Path) -> Result<(), AddFault> {
            if pb.components().any(|x| !matches!(x, Component::Normal(_))) {
                return Err(AddFault::NameLeavesFolder);
            }
            Ok(())
        }

        if let Some(name) = info.name()
            && !name.is_empty()
        {
            let pb = PathBuf::from(name.as_ref());
            check_valid(&pb)?;
            return Ok(Some(pb));
        };
        if let Some(name) = magnet_name {
            let pb = PathBuf::from(name);
            check_valid(&pb)?;
            return Ok(Some(pb));
        }
        // Let the subfolder name be the longest filename
        let longest = files
            .iter()
            .max_by_key(|(_, l)| l)
            .and_then(|(path, _)| path.file_stem())
            .ok_or(AddFault::NoFolderName)?;
        Ok(Some(PathBuf::from(longest)))
    }

    async fn add_torrent_internal(
        self: &Arc<Self>,
        add_res: InternalAddResult,
        mut opts: AddTorrentOptions,
    ) -> Result<AddTorrentResponse, AddFault> {
        let InternalAddResult {
            info_hashes,
            metadata,
            mut tracker_tiers,
            name,
            own_on_i2p,
        } = add_res;
        // On I2P when a restore says so, or any tracker it comes with is;
        // trackers a metadata hook gives put it on I2P too, and a tracker
        // added later puts it there while it runs. Nothing takes it off.
        let rtc_enabled = self.rtc.is_some() && !opts.disable_webrtc;
        let mut on_i2p = opts.i2p || own_on_i2p || AddTorrentOptions::on_i2p(&tracker_tiers);
        let identity = opts
            .identity
            .take()
            .unwrap_or_else(|| self.identity.clone());
        let naming = opts.naming.take().unwrap_or_else(|| self.naming());
        let dht_announce = tokio::sync::watch::channel(()).0;

        let make_peer_rx = |opts: &AddTorrentOptions,
                            tiers: &[Vec<Tracker>],
                            info_hashes: InfoHashes,
                            identity: &Identity,
                            private: bool,
                            running: Option<TrackerTask>| {
            self.make_peer_rx(
                PeerAsk {
                    info_hashes,
                    ssl: None,
                    port: self.told_port(None),
                    announce: !opts.paused && !opts.list_only,
                    dht_announce: dht_announce.subscribe(),
                    initial_peers: own_peers(&opts.initial_peers, &opts.found_peers, private),
                    i2p: None,
                    holding: None,
                    trackers: TrackerAsk {
                        identity,
                        naming: naming.clone(),
                        tiers: tiers.to_vec(),
                        force_interval: opts.force_tracker_interval,
                        peer_limit: opts.peer_limit,
                        networks: AddTorrentOptions::networks(private, on_i2p)
                            .with_rtc(rtc_enabled),
                        running,
                        caller: weaver_tunnel::i2p::session::Caller::SHARED,
                    },
                },
                Discovery::added(AddTorrentOptions::networks(private, on_i2p), opts),
            )
        };

        let mut seen_peers = Vec::new();
        // The add claims its ids before anything of it reaches the network:
        // a torrent of the session, or another add under way, that answers
        // to one of them ends it here, before any tracker, DHT node or peer
        // is asked, save a hybrid's v2 add, which first waits for its v1 add
        // to end (libtorrent `session_impl::add_torrent_impl`,
        // `src/session_impl.cpp:5327-5336`, returns the torrent it finds
        // before it makes one). A magnet's claim is its fetch, which a peer
        // that connects for the magnet joins. A listing whose metadata is
        // known reaches nothing, and claims nothing.
        let mut fetch_incoming = None;
        // A magnet's end signal: the session may end the add from its claim
        // until its torrent goes in, and each wait between races it.
        let mut ending = None;
        let claiming = if metadata.is_none() {
            let peer_opts = self.merge_peer_opts(opts.peer_opts);
            let (incoming_tx, incoming_rx) = tokio::sync::mpsc::channel(FETCH_INCOMING_QUEUE);
            fetch_incoming = Some(incoming_rx);
            let magnet = Arc::new(FetchingMagnet {
                networks: AddTorrentOptions::networks(true, on_i2p).with_rtc(rtc_enabled),
                peer_id: identity.peer_id,
                peer_opts,
                incoming: incoming_tx,
                end: Default::default(),
            });
            ending = Some(magnet.clone());
            Some((peer_opts.encryption, Some(magnet)))
        } else if opts.list_only {
            None
        } else {
            Some((None, None))
        };
        // The add's claim, until its torrent is added in its place.
        let mut registration = None;
        let mut waited = false;
        while let Some((encryption, magnet)) = &claiming {
            // Its own statement: the lock is let go before the wait below.
            let claimed = self
                .db
                .write()
                .claim(info_hashes, *encryption, magnet.clone());
            match claimed {
                Registered::Fetch(key) => {
                    registration = Some(FetchRegistration {
                        session: Arc::downgrade(self),
                        key: Some(key),
                    });
                    break;
                }
                // The torrent of the add it waited for.
                Registered::Torrent(..) if waited => return Err(AddEnded::Duplicate.into()),
                Registered::Torrent(id, handle) => {
                    return Ok(AddTorrentResponse::AlreadyManaged(id, handle));
                }
                Registered::Taken => return Err(AddEnded::Taken.into()),
                Registered::Ended(why) => return Err(why.into()),
                // Waited for, not ended: the other add's hook may be
                // writing what it learned. Nothing of this add has reached
                // the network, and dropping the add drops the wait. No
                // cycle: an add waits here only while it holds no claim,
                // and only for an add that has one, which never waits here
                // again.
                Registered::Held(over) => {
                    over.cancelled().await;
                    waited = true;
                }
            }
        }
        // A magnet's fetch shows its peer list where its claim is, for the
        // WebRTC checks made before a setup for the magnet starts.
        let fetch_incoming = fetch_incoming.zip(
            registration
                .as_ref()
                .and_then(|r| self.db.read().fetch_peers(r.key?)),
        );
        let mut fetch_incoming =
            fetch_incoming.map(|(rx, peers)| crate::dht_utils::FetchIncoming { rx, peers });
        // The connections a metadata fetch kept, handed to the torrent.
        let mut fetch_connections = Vec::new();
        // What the fetch holds while its metadata hook runs and the torrent
        // is built, taking the peers that connect for the magnet until the
        // torrent is registered in its place.
        let mut held_fetch = None;
        // The fetch's connections still opening as its metadata came in,
        // the torrent's once their handshakes are done, and for a private
        // torrent the peers a tracker or the operator named, which alone
        // of those it dialled it keeps.
        let mut fetch_opening = crate::dht_utils::Openings::default();
        let mut opening_named = None;

        // The torrent's one peer list, from its first metadata connection to
        // its last connection (libtorrent `torrent::m_peer_list`, which
        // `torrent::set_metadata` keeps).
        // The peers a save found elsewhere come back marked so.
        let peer_list = PeerList::resumed(
            opts.initial_peers.iter().flatten().copied(),
            &opts.found_peers,
            opts.banned_peers.iter().copied(),
        );

        // The tracker task of this torrent's metadata fetch, for the run
        // that follows.
        let mut handover = None;
        let (metadata, peer_list) = match metadata {
            // A private torrent saved while its list still owed its
            // untracked peers (a magnet's whose trackers had not answered)
            // owes them again: they stay until a tracker answers.
            Some(metadata) if metadata.info.info().private => (metadata, peer_list.owing_found()),
            Some(metadata) => (metadata, peer_list),
            None => {
                // The DHT and local discovery, when the session runs either
                // and the torrent was not added without it.
                let sources = Discovery::added(AddTorrentOptions::networks(false, on_i2p), &opts);
                let i2p_dht = || self.connector.i2p().is_some_and(|i2p| i2p.dht().carries());
                let discovery = (sources.dht && self.dht.is_some())
                    || (sources.lsd && self.lsd.is_some())
                    || (sources.i2p_dht && on_i2p && i2p_dht());
                // A session that listens may get the metadata from a peer
                // that connects to it (libtorrent keeps such a magnet
                // waiting).
                if self.disable_trackers
                    && !discovery
                    && peer_list.is_empty()
                    && self.listen_addr.is_none()
                    && (!rtc_enabled || on_i2p)
                {
                    return Err(AddFault::NoPeerSource);
                }
                // Whether the torrent is private is known only once its
                // metadata arrives: until then it is taken to be, and asks
                // its own trackers alone, those on I2P alone for one on I2P.
                handover = {
                    let mut trackers = TrackerAsk {
                        identity: &identity,
                        naming: naming.clone(),
                        tiers: tracker_tiers.clone(),
                        force_interval: opts.force_tracker_interval,
                        peer_limit: opts.peer_limit,
                        networks: AddTorrentOptions::networks(true, on_i2p).with_rtc(rtc_enabled),
                        running: None,
                        caller: weaver_tunnel::i2p::session::Caller::SHARED,
                    };
                    self.start_trackers(info_hashes, &mut trackers, None, &self.announce_port)
                        .map(TrackerHandover::new)
                };
                let fetched = handover.as_ref().map(TrackerHandover::task);
                let table = fetched.as_ref().map(|task| task.status.clone());
                let (unable_tx, unable) = tokio::sync::watch::channel(HashSet::new());
                let (phase_tx, phase) = tokio::sync::watch::channel(FetchPhase::of(
                    &table.as_ref().map_or_default(TrackerStatus::announces),
                    &unable.borrow(),
                    discovery,
                ));
                // The nodes the fetch's peers name go to the DHT once the
                // fetch looks for peers there.
                let fetch_dht = self
                    .dht
                    .clone()
                    .filter(|_| sources.dht)
                    .map(|dht| FetchDht::new(dht, phase.clone()));
                if let Some(tx) = opts.metadata_fetch.take() {
                    let _ = tx.send(MetadataFetch {
                        trackers: table.clone(),
                        phase,
                    });
                }
                let asked_first =
                    make_peer_rx(&opts, &tracker_tiers, info_hashes, &identity, true, fetched)
                        .map(|source| source.peers);
                // The DHT and local discovery, once the trackers named no
                // peer that may still serve the metadata, each where the
                // torrent's options let it look.
                let then = {
                    let session = self.clone();
                    let dht_announce = dht_announce.subscribe();
                    let identity = identity.clone();
                    let fetched_on_i2p = on_i2p;
                    async move {
                        follow_fetch(
                            table.map(|t| t.subscribe()),
                            unable,
                            discovery,
                            phase_tx,
                            session
                                .trackers_changed
                                .clone()
                                .map(|changed| (changed, info_hashes.best())),
                        )
                        .await;
                        peer_finder::after_trackers(
                            &session,
                            info_hashes,
                            &identity,
                            dht_announce,
                            sources,
                            fetched_on_i2p,
                        )
                        .unwrap_or_else(|| futures::stream::empty().boxed())
                    }
                    .flatten_stream()
                    .boxed()
                };
                let peers = match asked_first {
                    Some(first) => merge_streams(first, then).boxed(),
                    None => then,
                };
                // Ended while it fetches, the fetch is dropped where it
                // waits, its connections with it, and the tracker task as
                // the add returns.
                let mut resolved_magnet = unless_ended(
                    ending.as_deref(),
                    self.resolve_magnet(
                        peer_info_reader::MetadataFetch::counted_in(
                            info_hashes,
                            fetch_dht,
                            self.stats.swarm.clone(),
                            unable_tx,
                        ),
                        &identity,
                        MetadataPeers {
                            list: peer_list,
                            stream: peers,
                            order: self.connect_order(),
                            networks: AddTorrentOptions::networks(true, on_i2p)
                                .with_rtc(rtc_enabled),
                            book: Arc::clone(&self.peer_book),
                            incoming: fetch_incoming.take(),
                            slots: self.connection_slots.clone(),
                        },
                        &tracker_tiers,
                        opts.peer_opts,
                    ),
                )
                .await?;

                seen_peers = resolved_magnet.seen_peers;
                // The fetch's own discovery ends with it; its trackers carry
                // on into the run.
                drop(resolved_magnet.peer_rx);
                // The peers the fetch found stay on the list it wrote
                // into, with what their connections left there. A private
                // torrent's keeps those a tracker or the operator named;
                // the others (the DHT's, local discovery's) leave once a
                // tracker has answered, now when one already has, else at
                // the first answer. While none has, they stay, so a torrent
                // whose trackers never answer still downloads.
                //
                // Its connections go on with it, but for a private
                // torrent's, only those to a peer a tracker or the operator
                // named, or that the peer opened: one to a peer only the
                // DHT, local discovery or peer exchange named closes. That
                // filter on a peer's source is Weaver's own rule for a
                // private torrent, stricter than libtorrent:
                // `torrent::attach_peer` checks no peer source, and refuses
                // a peer while the torrent checks its files
                // (`torrent_not_ready`, src/torrent.cpp:8126-8130, libtorrent 2.0.15).
                let metadata = resolved_magnet.metadata;
                if metadata.info.info().ssl_cert.is_some() {
                    // The magnet now requires TLS under its own CA. Stop
                    // signalling and close the plain fetch queue before the
                    // hook can wait, including any unfinished greetings.
                    if let Some(task) = &handover {
                        task.status().end_rtc_for_ssl();
                    }
                    self.end_rtc(metadata.info_hashes);
                    resolved_magnet.late = None;
                    resolved_magnet.opening = Default::default();
                }
                // The metadata's hashes the link did not name, a hybrid's
                // other one, are claimed before the torrent goes on under
                // them ([`SessionDatabase::grow_claim`]).
                let mut ended_add = None;
                if let Some(key) = registration.as_ref().and_then(FetchRegistration::key) {
                    let mut db = self.db.write();
                    if let Grown::Ended(why) = db.grow_claim(key, info_hashes, metadata.info_hashes)
                    {
                        return Err(why.into());
                    }
                    ended_add = db.ended_for(key);
                }
                if metadata.info.info().private {
                    opening_named = Some(resolved_magnet.peers.tracker_or_operator_named());
                }
                // The peers still opening wait to be dialled as though their
                // connection had closed now, as the torrent takes it once it
                // opens. An SSL torrent takes no plain connection: those
                // attempts are let go, and their peers are dialled under its
                // identity at once.
                let opening: &[crate::peer_handle::PeerHandle] =
                    if metadata.info.info().ssl_cert.is_some() {
                        &[]
                    } else {
                        &resolved_magnet.opening_at
                    };
                let (kept, peers) = carried_over(
                    resolved_magnet.kept,
                    resolved_magnet
                        .peers
                        .opening(opening, tokio::time::Instant::now()),
                    metadata.info.info(),
                    handover
                        .as_ref()
                        .is_some_and(|h| a_tracker_answered(&h.status().announces())),
                );
                match opts.metadata_hook.take().filter(|_| !opts.list_only) {
                    Some(hook) => {
                        let learned = FetchedMetadata {
                            file_priorities: compute_file_priorities(
                                &metadata.file_infos,
                                opts.file_priorities.clone(),
                                opts.only_files.as_deref(),
                            )?,
                            info_hashes: metadata.info_hashes,
                            info: metadata.info.clone(),
                            torrent_bytes: metadata.torrent_bytes(),
                            web_seeds: opts.web_seeds.clone(),
                            peers: peers.resume_peers(),
                            ended_add,
                        };
                        // The fetch goes on as it was while the hook runs:
                        // its connections kept alive, a peer that connects
                        // for the magnet taken. An error drops it and the
                        // tracker task, which stops the torrent there. So
                        // does the session ending the add, dropping the hook
                        // or the wait for the connections where it waits.
                        let mut held = FetchHandover::new(
                            registration.take(),
                            kept,
                            peers,
                            AddTorrentOptions::networks(metadata.info.info().private, on_i2p)
                                .with_rtc(rtc_enabled && metadata.info.info().ssl_cert.is_none()),
                            &resolved_magnet.peer_opts,
                            resolved_magnet.late,
                            resolved_magnet.opening,
                        );
                        unless_ended(ending.as_deref(), hook(learned).map_err(AddFault::of_hook))
                            .await?
                            .apply(&mut opts, &mut tracker_tiers);
                        // Trackers on I2P the hook gave put the torrent on
                        // I2P: what its fetch reached off I2P goes, as a
                        // torrent added on I2P never reached it.
                        let fetched_off_i2p = !on_i2p;
                        on_i2p |= AddTorrentOptions::on_i2p(&tracker_tiers);
                        let moved_onto_i2p = fetched_off_i2p && on_i2p;
                        if moved_onto_i2p {
                            if let Some(task) = &handover {
                                task.status().end_rtc_for_i2p();
                            }
                            self.end_rtc(metadata.info_hashes);
                            // No further connection on the old networks
                            // can be handed over, including a pending offer.
                            drop(held.late.take());
                        }
                        let (fetch_registration, kept, list) =
                            unless_ended(ending.as_deref(), async {
                                Ok(held.before_build().await)
                            })
                            .await?;
                        registration = fetch_registration;
                        let (kept, list) = carried_over(
                            kept,
                            list,
                            metadata.info.info(),
                            handover
                                .as_ref()
                                .is_some_and(|h| a_tracker_answered(&h.status().announces())),
                        );
                        if !moved_onto_i2p {
                            fetch_connections = kept;
                            // The announce table, read again as the fetch lets
                            // go, after an SSL torrent took the task.
                            held_fetch =
                                Some((held, handover.as_ref().map(|h| h.status().clone())));
                        }
                        (metadata, list)
                    }
                    None => {
                        fetch_connections = kept;
                        fetch_opening = resolved_magnet.opening;
                        (metadata, peers)
                    }
                }
            }
        };
        // A torrent that will run holds its tracker task while its files
        // are checked, and its first run takes it over as it goes live: a
        // removal or a pause meanwhile drops it, which sends `stopped` at
        // once (libtorrent `torrent::abort` calls `stop_announcing`,
        // src/torrent.cpp:5022, libtorrent 2.0.15). Its trackers hear it as the
        // torrent its metadata fetch announced: that fetch's task carries
        // on, starting from the peers it found. A plain torrent's goes on
        // under its hashes and tiers from here; an SSL torrent's as it goes
        // live, under its identity (libtorrent's torrent turns SSL as its
        // metadata arrives, torrent.cpp:1999-2008, v2.0.15, and announces
        // on). A paused or listed one lets go of it here, which sends
        // `stopped`.
        let mut held_trackers = None;
        if !opts.paused && !opts.list_only {
            let fetched = handover.take().and_then(TrackerHandover::take);
            held_trackers = if metadata.info.info().ssl_cert.is_some() {
                fetched
            } else {
                let private = metadata.info.info().private;
                fetched
                    .and_then(|task| {
                        task.take_over(
                            metadata.info_hashes,
                            self.announce_tiers(
                                tracker_tiers.clone(),
                                AddTorrentOptions::networks(private, on_i2p),
                            ),
                        )
                    })
                    .or_else(|| {
                        self.start_trackers(
                            metadata.info_hashes,
                            &mut TrackerAsk {
                                identity: &identity,
                                naming: naming.clone(),
                                tiers: tracker_tiers.clone(),
                                force_interval: opts.force_tracker_interval,
                                peer_limit: opts.peer_limit,
                                networks: AddTorrentOptions::networks(private, on_i2p)
                                    .with_rtc(rtc_enabled),
                                running: None,
                                caller: weaver_tunnel::i2p::session::Caller::SHARED,
                            },
                            None,
                            &self.told_port(None),
                        )
                    })
            };
        }

        // A magnet link names some of the hashes; the metadata has them all.
        let info_hashes = metadata.info_hashes;
        let info_hash = info_hashes.best();

        let ssl = match metadata.info.info().ssl_cert.as_ref() {
            Some(ca) => {
                let info = metadata.info.info();
                let name = torrent_name(
                    info.name_utf8
                        .as_ref()
                        .or(info.name.as_ref())
                        .map(|name| name.as_ref()),
                    // libtorrent's: SHA-1 of the info dict, v2 or not.
                    || {
                        use crate::sha1w::ISha1;
                        let mut sha1 = crate::sha1w::Sha1::new();
                        sha1.update(&metadata.info_bytes);
                        Id20::new(sha1.finish()).as_string()
                    },
                );
                let ssl = SslTorrent::new(ca.as_ref(), info_hashes, &name)
                    .context("the torrent's SSL certificate")
                    .map_err(AddFault::SslCertificate)?;
                ssl.set_identity(opts.ssl_identity.take())
                    .context("the torrent's SSL identity")
                    .map_err(AddFault::SslIdentity)?;
                Some(Arc::new(ssl))
            }
            None => None,
        };

        let only_files = compute_only_files(
            &metadata.info,
            opts.only_files,
            opts.only_files_regex,
            opts.list_only,
        )?;

        // Seed mode takes every piece as had (libtorrent `torrent::init`
        // under `seed_mode` sets every piece had without reading one).
        if opts.seed_mode {
            let pieces = metadata.info.lengths().total_pieces() as usize;
            let mut have = BF::from_boxed_slice(vec![0u8; pieces.div_ceil(8)].into_boxed_slice());
            have[..pieces].fill(true);
            opts.checkpoint = Some(Checkpoint::pieces(have));
        }
        let checkpoint = opts
            .checkpoint
            .take()
            .map(|checkpoint| normalize_checkpoint(checkpoint, metadata.info.lengths()))
            .transpose()
            .map_err(AddFault::Checkpoint)?;

        let file_priorities = compute_file_priorities(
            &metadata.file_infos,
            opts.file_priorities.take(),
            only_files.as_deref(),
        )?;
        // The files' rule first, then the pieces set one by one over it
        // (libtorrent `torrent::init`).
        let lengths = metadata.info.lengths();
        let mut piece_priorities = file_to_piece_priorities(
            lengths,
            &metadata.file_infos,
            &file_priorities,
            opts.first_last_piece_first,
        );
        for (index, priority) in
            validate_piece_priorities(lengths, &opts.piece_priorities.take().unwrap_or_default())
                .map_err(AddFault::PiecePriorities)?
        {
            piece_priorities[index.get_usize()] = priority;
        }
        let only_files = Some(wanted_files(&file_priorities));
        let networks = AddTorrentOptions::networks(metadata.info.info().private, on_i2p);

        let output_folder = match (opts.output_folder, opts.sub_folder) {
            (None, None) => self.output_folder.join(
                self.get_default_subfolder_for_torrent(&metadata.info, name.as_deref())?
                    .unwrap_or_default(),
            ),
            (Some(o), None) => PathBuf::from(o),
            (Some(_), Some(_)) => return Err(AddFault::FolderNamedTwice),
            (None, Some(s)) => self.output_folder.join(s),
        };

        if opts.list_only {
            return Ok(AddTorrentResponse::ListOnly(ListOnlyResponse {
                info_hash,
                torrent_bytes: metadata.torrent_bytes(),
                info: metadata.info,
                file_priorities,
                sequential: opts.sequential,
                first_last_piece_first: opts.first_last_piece_first,
                output_folder,
                seen_peers,
                web_seeds: opts.web_seeds,
            }));
        }

        let storage_factory = opts
            .storage_factory
            .take()
            .or_else(|| self.default_storage_factory.as_ref().map(|f| f.clone_box()))
            .unwrap_or_else(|| FilesystemStorageFactory::default().boxed());

        let id = if let Some(id) = opts.preferred_id {
            id
        } else if let Some(p) = self.persistence.as_ref() {
            p.next_id().await.map_err(AddFault::Persistence)?
        } else {
            self.next_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        };

        let _permit = self
            .spawner
            .owned_permit()
            .await
            .map_err(AddFault::SessionClosed)?;

        let (managed_torrent, metadata) = {
            let mut g = self.db.write();
            // The fetch leaves the index in the lock its torrent enters it
            // under: a peer connecting meanwhile finds one or the other.
            // One the session ended since its last wait goes no further:
            // its claim is gone already.
            if registration
                .as_ref()
                .is_some_and(|registration| !registration.stands_in(&g))
            {
                return Err(ending
                    .as_deref()
                    .map_or(AddEnded::Duplicate, |magnet| magnet.end.why())
                    .into());
            }
            if let Some(registration) = registration.take() {
                registration.release_in(&mut g);
            }
            if let Some((id, handle)) = info_hashes
                .ids20()
                .find_map(|hash| g.by_hash(hash))
                .or_else(|| g.torrents.get(&id).map(|t| (id, t)))
            {
                return Ok(AddTorrentResponse::AlreadyManaged(id, handle.clone()));
            }

            let span = debug_span!(parent: self.rs(), "torrent", id);
            let peer_opts = self.merge_peer_opts(opts.peer_opts);
            let metadata = Arc::new(metadata);
            // Where the announces of the session the torrent was handed over
            // from stood: its first run goes on from there. One
            // that joins paused starts when it is resumed.
            let handed_from = if opts.paused || opts.list_only {
                identity.announcing.forget();
                None
            } else {
                identity.announcing.take_from(identity.peer_id)
            };
            let minfo = Arc::new(ManagedTorrentShared {
                id,
                span,
                info_hash,
                info_hashes,
                tracker_tiers: parking_lot::RwLock::new(tracker_tiers),
                dht_announce,
                spawner: self.spawner.clone(),
                peer_id: identity.peer_id,
                tracker_key: identity.tracker_key,
                storage_factory,
                options: ManagedTorrentOptions {
                    force_tracker_interval: opts.force_tracker_interval,
                    peer_opts,
                    allow_overwrite: opts.overwrite,
                    output_folder,
                    ratelimits: Limits::new(opts.ratelimits),
                    initial_peers: own_peers(
                        &opts.initial_peers,
                        &opts.found_peers,
                        metadata.info.info().private,
                    ),
                    peer_limit: opts.peer_limit.or(self.peer_limit),
                    disable_v1_hashes: opts.disable_v1_hashes,
                    super_seeding: opts.super_seeding.into(),
                    sequential: opts.sequential.into(),
                    disable_dht: opts.disable_dht,
                    disable_webrtc: opts.disable_webrtc,
                    disable_lsd: opts.disable_lsd,
                    disable_pex: opts.disable_pex,
                    i2p: crate::torrent_state::i2p_mark::I2pMark::new(
                        networks.holds(crate::peer_handle::Network::I2p),
                    ),
                    owner_wakes_full_disk: opts.owner_wakes_full_disk,
                    seed: if opts.seed_mode {
                        SeedMode::over(
                            metadata.info.lengths().total_pieces(),
                            opts.seed_verified.as_ref(),
                        )
                    } else {
                        SeedMode::default()
                    }
                    .beside(opts.rewritten.clone()),
                },
                connector: self.connector.clone(),
                session: Arc::downgrade(self),
                magnet_name: name,
                client_name_and_version: identity.version.clone(),
                user_agent: identity.user_agent.clone(),
                tracker_ids: identity.tracker_ids.clone(),
                completion: identity.completion.clone(),
                announcing: identity.announcing.clone(),
                announce_shape: identity.shape,
                last_run: Default::default(),
                ending_run: Default::default(),
                moved: parking_lot::Mutex::new(opts.totals),
                announced_from: parking_lot::Mutex::new(handed_from.unwrap_or(opts.totals)),
                presence: Default::default(),
                handed_over: handed_from.is_some().into(),
                web_seeds: Arc::new(WebSeeds::of_torrent(&metadata, &opts.web_seeds)),
                naming: naming.clone(),
                ssl,
                run: Default::default(),
                fetch_connections: crate::peer_info_reader::KeptWhileChecking::keeping(
                    fetch_connections,
                    &peer_opts,
                ),
                held_trackers: parking_lot::Mutex::new(held_trackers.take()),
            });
            // A torrent that will check its files keeps the fetch's
            // connections through the check, those that finish opening
            // meanwhile among them, as libtorrent keeps the connections a
            // torrent has while it checks (`torrent::set_metadata`,
            // `torrent::files_checked`). A peer that connects to it anew is
            // refused until it is live (`torrent::attach_peer`).
            if !opts.paused {
                minfo.fetch_connections.open();
            }

            let initializing = Arc::new(TorrentStateInitializing::new(
                minfo.clone(),
                metadata.clone(),
                only_files,
                self.spawner
                    .block_in_place(|| minfo.storage_factory.create_and_init(&minfo, &metadata))
                    .map_err(AddFault::Storage)?,
                InitialCheck::From(checkpoint),
                Some(piece_priorities.clone()),
                peer_list,
            ));
            let handle = Arc::new(ManagedTorrent {
                locked: RwLock::new(ManagedTorrentLocked {
                    paused: opts.paused,
                    state: ManagedTorrentState::Initializing(initializing),
                    files: file_priorities,
                    first_last: opts.first_last_piece_first,
                    piece_priorities,
                    trackers: None,
                }),
                state_change_notify: Notify::new(),
                shared: minfo,
                metadata: ArcSwapOption::new(Some(metadata.clone())),
            });
            // A peer of a connection held through the check that says where
            // it listens is listed there, as the torrent's own connection
            // lists it once live.
            handle
                .shared
                .fetch_connections
                .speaks_pex(handle.speaks_pex());
            let torrent = Arc::downgrade(&handle);
            handle
                .shared
                .fetch_connections
                .listened_by(Arc::new(move |from, listen| {
                    let Some(torrent) = torrent.upgrade() else {
                        return;
                    };
                    torrent.with_state(|state| {
                        if let ManagedTorrentState::Initializing(init) = state {
                            init.peer_listens_at(from, listen);
                        }
                    });
                }));

            g.add_torrent(handle.clone(), id);
            (handle, metadata)
        };

        // The peers that connected for the magnet while the hook ran and
        // the torrent was built go on with it; one that connects from now
        // finds the torrent. An SSL torrent's took none of them.
        // Those still opening go on to be the torrent's as their handshakes
        // end (libtorrent `torrent::set_metadata` keeps every connection,
        // the half-open ones among them). The peers the fetch listed since
        // the build join the torrent's list as its own did, filtered as they
        // were; the torrent has not started, so its list is the one its
        // first run is founded on.
        if let Some((held, status)) = held_fetch.take() {
            let (late, opening, list) = held.finish().await;
            fetch_opening = opening;
            let (late, list) = carried_over(
                late,
                list,
                metadata.info.info(),
                status
                    .as_ref()
                    .is_some_and(|s| a_tracker_answered(&s.announces())),
            );
            managed_torrent.with_state(|state| {
                if let ManagedTorrentState::Initializing(init) = state {
                    init.join_peers(list);
                }
            });
            self.take_fetch_connections(&managed_torrent, late);
        }
        if metadata.info.info().ssl_cert.is_none() && !fetch_opening.0.is_empty() {
            self.spawn_opening(&managed_torrent, fetch_opening, opening_named);
        }

        if let Some(p) = self.persistence.as_ref()
            && let Err(e) = p.store(id, &managed_torrent).await
        {
            self.db.write().remove_torrent(id);
            drop(managed_torrent.shared.held_trackers.lock().take());
            return Err(AddFault::Persistence(e));
        }

        let _e = managed_torrent.shared.span.clone().entered();

        managed_torrent
            .start(opts.paused)
            .map_err(AddFault::Start)?;

        info!(id, "added torrent");

        Ok(AddTorrentResponse::Added(id, managed_torrent))
    }

    // Connections the fetch took after the torrent's build: kept while it
    // checks, or taken by it live.
    fn take_fetch_connections(
        &self,
        managed_torrent: &crate::torrent_state::ManagedTorrentHandle,
        connections: Vec<KeptConnection>,
    ) {
        let many_per_ip = self
            .allow_multiple_connections_per_ip
            .load(std::sync::atomic::Ordering::Relaxed);
        for kept in connections {
            use crate::peer_info_reader::NotKept;
            if let Err(NotKept::NotChecking(kept)) =
                managed_torrent.keep_while_checking(kept, many_per_ip)
                && let Some(live) = managed_torrent.live()
            {
                live.admit_fetch_connections(vec![*kept]);
            }
        }
    }

    // The fetch's connections still opening, each the torrent's once its
    // handshakes are done; for a private torrent only one to a peer in
    // `named`. Each holds its place under the session's cap until then, and
    // one the torrent no longer wants, or that fails, closes.
    fn spawn_opening(
        self: &Arc<Self>,
        managed_torrent: &crate::torrent_state::ManagedTorrentHandle,
        opening: crate::dht_utils::Openings,
        named: Option<std::collections::HashSet<crate::peer_handle::PeerHandle>>,
    ) {
        let session = Arc::downgrade(self);
        let torrent = Arc::downgrade(managed_torrent);
        let mut opening: futures::stream::FuturesUnordered<_> = opening.0.into_iter().collect();
        let span = managed_torrent.shared.span.clone();
        tokio::spawn(
            async move {
                while let Some((addr, answer)) = opening.next().await {
                    let kept = match answer {
                        Ok(
                            peer_info_reader::Fetched::Kept(kept)
                            | peer_info_reader::Fetched::Metadata(_, Some(kept)),
                        ) => kept,
                        Ok(peer_info_reader::Fetched::Opening(rest)) => {
                            opening.push(Box::pin(async move { (addr, rest.await) }));
                            continue;
                        }
                        Ok(_) => continue,
                        Err(e) => {
                            trace!(%addr, "a connection opening for the fetch failed: {e:#}");
                            continue;
                        }
                    };
                    if named.as_ref().is_some_and(|named| {
                        !kept.handed.checked.opened_by_peer && !named.contains(&addr)
                    }) {
                        continue;
                    }
                    let (Some(session), Some(torrent)) = (session.upgrade(), torrent.upgrade())
                    else {
                        return;
                    };
                    session.take_fetch_connections(&torrent, vec![kept]);
                }
            }
            .instrument(span),
        );
    }

    async fn resolve_magnet(
        self: &Arc<Self>,
        fetch: Arc<peer_info_reader::MetadataFetch>,
        identity: &Identity,
        peers: MetadataPeers<PeerStream>,
        tracker_tiers: &[Vec<Tracker>],
        peer_opts: Option<PeerConnectionOptions>,
    ) -> Result<ResolveMagnetResult, AddFault> {
        let peer_opts = self.merge_peer_opts(peer_opts);
        let late_fetch = fetch.clone();
        match read_metainfo_from_peer_receiver(
            identity.peer_id,
            fetch,
            peers,
            Some(peer_opts),
            self.connector.clone(),
            identity.version.clone(),
        )
        .await
        {
            ReadMetainfoResult::Found {
                info,
                info_bytes,
                rx,
                seen,
                peers,
                kept,
                opening,
                opening_at,
                incoming,
            } => {
                trace!("received torrent metadata");
                let info = info
                    .validate()
                    .map_err(|error| AddFault::Metadata(error.into()))?;
                let file = torrent_file_from_info_bytes(info_bytes.as_ref(), tracker_tiers)
                    .map_err(AddFault::Metadata)?;
                let metadata = TorrentMetadata::new(info, file, info_bytes.0, Vec::new())
                    .map_err(AddFault::Metadata)?;
                let info_hashes = metadata.info_hashes;
                Ok(ResolveMagnetResult {
                    metadata,
                    peer_rx: rx,
                    peers,
                    seen_peers: seen.into_iter().collect(),
                    kept,
                    opening,
                    opening_at,
                    late: incoming.map(|incoming| crate::dht_utils::LateIncoming {
                        incoming,
                        peer_id: identity.peer_id,
                        fetch: late_fetch,
                        info_hashes,
                        peer_opts,
                        connector: self.connector.clone(),
                        client_name_and_version: identity.version.clone(),
                    }),
                    peer_opts,
                })
            }
            ReadMetainfoResult::ChannelClosed { .. } => Err(AddFault::PeersEnded),
        }
    }
}

/// The connections and the peer list a metadata fetch left, as the run of
/// `info` takes them. The peers the fetch found stay on the list it wrote
/// into, with what their connections left there. A private torrent's keeps
/// those a tracker or the operator named; the others (the DHT's, local
/// discovery's) leave once a tracker has answered, now when one already
/// has (`answered`), else at the first answer. While none has, they stay, so
/// a torrent whose trackers never answer still downloads.
///
/// Its connections go on with it, but for a private torrent's, only those
/// to a peer a tracker or the operator named, or that the peer opened: one
/// to a peer only the DHT, local discovery or peer exchange named closes.
/// That filter on a peer's source is Weaver's own rule for a private
/// torrent, stricter than libtorrent: `torrent::attach_peer` checks no peer
/// source, and refuses a peer while the torrent checks its files
/// (`torrent_not_ready`, src/torrent.cpp:8126-8130, libtorrent 2.0.15). An SSL
/// torrent's connections are made under its identity,
/// which the fetch's were not: none goes on.
fn carried_over(
    mut kept: Vec<KeptConnection>,
    peers: PeerList,
    info: &TorrentMetaV1Info<ByteBufOwned>,
    answered: bool,
) -> (Vec<KeptConnection>, PeerList) {
    if info.ssl_cert.is_some() {
        kept.clear();
    } else if info.private {
        let named = peers.tracker_or_operator_named();
        kept.retain(|kept| {
            kept.handed.checked.opened_by_peer || named.contains(&kept.handed.checked.peer)
        });
    }
    let peers = if info.private {
        peers.taking_trackers_alone(answered)
    } else {
        peers
    };
    (kept, peers)
}

/// The peers a torrent's own list hands each of its runs: those it was
/// added with, but for a private torrent, not those a save found elsewhere
/// than its trackers. Its peer list holds those while it owes them, and
/// once they leave, handing them out again would bring them back as the
/// operator's. A public torrent's list keeps every peer it was added
/// with.
fn own_peers(
    initial: &Option<Vec<SocketAddr>>,
    found: &[SocketAddr],
    private: bool,
) -> Vec<SocketAddr> {
    let peers = initial.iter().flatten().copied();
    if private && !found.is_empty() {
        let found: std::collections::HashSet<_> = found.iter().collect();
        peers.filter(|addr| !found.contains(addr)).collect()
    } else {
        peers.collect()
    }
}

#[cfg(test)]
mod tests {
    use super::selected_files;

    // A private magnet whose tracker answered: a peer its fetch listed that
    // no tracker or the operator named is not on the torrent's list, neither
    // from the list the torrent was built on nor from the fetch's later one,
    // filtered as the build's was before it joins. A named peer is on it
    // once.
    #[test]
    fn a_private_magnets_late_peers_join_filtered_as_its_own() {
        use crate::{
            buffers::ByteBufOwned, core::torrent_metainfo::TorrentMetaV1Info,
            torrent_state::live::peers::PeerList,
        };
        let info = TorrentMetaV1Info::<ByteBufOwned> {
            private: true,
            ..Default::default()
        };
        let named: std::net::SocketAddr = "127.0.0.1:6881".parse().unwrap();
        let found: std::net::SocketAddr = "127.0.0.2:6881".parse().unwrap();
        let late_found: std::net::SocketAddr = "127.0.0.3:6881".parse().unwrap();
        let (_, mut list) = super::carried_over(
            Vec::new(),
            PeerList::resumed([named, found], &[found], []),
            &info,
            true,
        );
        let (_, late) = super::carried_over(
            Vec::new(),
            PeerList::resumed([named, found, late_found], &[found, late_found], []),
            &info,
            true,
        );
        list.join(late);
        assert_eq!(list.addrs(), vec![named]);
    }

    // The flags built once say what searching the list for each file said,
    // over seeded lists with repeats, gaps and indexes past the files.
    #[test]
    fn selected_files_say_what_searching_the_list_says() {
        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rng
        };
        for _ in 0..500 {
            let files = usize::try_from(next() % 64).unwrap();
            let named = usize::try_from(next() % 80).unwrap();
            let only: Vec<usize> = (0..named)
                .map(|_| usize::try_from(next() % 80).unwrap())
                .collect();
            let searched: Vec<bool> = (0..files).map(|i| only.contains(&i)).collect();
            assert_eq!(
                selected_files(&only, files),
                searched,
                "{only:?} of {files}"
            );
        }
    }
}
