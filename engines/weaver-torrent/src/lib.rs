// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

//!
//! This crate provides everything necessary to download [torrents](https://en.wikipedia.org/wiki/BitTorrent).
//!
//! # Overview
//! The main type to start off with is [`Session`].
//!
//! It also proved useful to use the [`Api`] when building the rqbit desktop app, as it provides
//! a facade that works with simple serializable types.
//!

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]
#![warn(clippy::cast_possible_truncation)]

// The e2e carveout lets a torrent make the session announce to local
// addresses. It builds only with debug assertions on (the dev and e2e
// profiles), so no release binary has it on by default: a release build
// allows the same only for a run started with `WEAVER_E2E_LOCAL_TRACKERS=1`
// (`core::net::local_trackers`).
#[cfg(all(feature = "e2e-local-trackers", not(debug_assertions)))]
compile_error!(
    "`e2e-local-trackers` is for e2e builds only (--profile e2e or a dev build); \
     it never builds without debug assertions, so no release binary carries it"
);

macro_rules! aframe {
    ($e:expr) => {{ $e }};
}

#[macro_use]
mod stat_gen;

pub mod analysis;
pub mod api;
mod api_error;
pub mod bencode;
mod bitv;
mod bitv_factory;
pub mod buffers;
mod chunk_tracker;
pub mod clone_to_owned;
mod connection_slots;
pub mod core;
pub mod create;
pub mod dht;
mod dht_utils;
mod disk;
mod error;
pub mod file_info;
mod file_ops;
mod i2p;
mod identity;
mod ip_ranges;
pub mod limits;
mod link_poll;
mod listen;
pub mod lsd;
mod merge_streams;
mod meter;
mod mse;
pub mod natpmp;
pub mod network;
mod off_shard;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "no transport holds a peer without an address yet")
)]
mod peer_book;
mod peer_connection;
mod peer_handle;
mod peer_info_reader;
pub mod peer_protocol;
mod piece_pads;
mod piece_priority;
mod piece_tracker;
mod port_mapper;
mod random;
mod read_buf;
mod reply;
pub mod route_interface;
mod rtc;
mod session;
mod session_persistence;
pub mod session_stats;
pub mod sha1w;
pub mod spawn_utils;
mod ssl;

pub mod storage;
mod stream_connect;
mod torrent_state;
pub mod tracker;
mod type_aliases;
mod udp_options;
pub mod upnp;
mod v2_hashes;
mod vectored_traits;
mod webtorrent;

pub use error::{ConnectStep, DialErrors, Error, IoStep, Result};

pub use crate::core::spawn_utils::spawn as librqbit_spawn;
pub use crate::tracker::{
    AnnounceError, AnnounceErrorKind, AnnounceOk, AnnouncedPeer, LastAnnounce, TrackerAnnounce,
    TrackerStatus, Unannounced,
};
// Tracker edits name trackers by URL.
pub use api::Api;
pub use api_error::{ApiError, WithStatus, WithStatusError};
pub use create::{
    CreateTorrentOptions, CreatedTorrent, SourceReads, TorrentFormat, TorrentMeta, create_torrent,
};
pub use i2p::dht::saved::{
    I2pDhtNodeStore, Loaded as I2pDhtLoaded, MAX_SAVED_NODES as I2P_DHT_MAX_SAVED_NODES,
    NodeStoreFault as I2pDhtNodeStoreFault, NodesDelta as I2pDhtNodesDelta,
    SAVED_FOR as I2P_DHT_SAVED_FOR, SavedId as I2pDhtSavedId, SavedNode as I2pDhtSavedNode,
};
pub use ip_ranges::IpRanges;
pub use listen::{ListenFailed, ListenerMode, ListenerOptions};
pub use mse::{Encryption, EncryptionPolicy, MseError};
pub use network::{SocketFactory, StreamListener};
pub use peer_connection::PeerConnectionOptions;
pub use piece_priority::{FilePriority, PiecePriority};
pub use session::{
    AddEnded, AddFault, AddTorrent, AddTorrentOptions, AddTorrentResponse, AfterMetadata,
    DhtSessionConfig, Discovery, FetchPhase, FetchedMetadata, IpFilter, Ipv6RouteChange,
    ListOnlyResponse, MetadataFetch, MetadataHook, SUPPORTED_SCHEMES, Session, SessionLimits,
    SessionOptions, SessionPersistenceConfig, SharedLimits, TrackersChanged,
};
pub use ssl::{SslIdentity, SslIdentityFault};
pub use stream_connect::{
    ByKind, Capabilities, ConnectionKind, ConnectionOptions, DialOrder, DialOrders, Names,
};
pub use torrent_state::{
    ManagedTorrent, ManagedTorrentShared, ManagedTorrentState, RunFault, TorrentFault,
    TorrentMetadata, TorrentStats, TorrentStatsState, TorrentTotals,
    initializing::Checkpoint,
    live::RunGauges,
    live::UploadWatch,
    live::peer::info::{PeerAddress, PeerFlags, PeerInfo},
    live::peers::{Ban, MAX_OPERATOR_BANS, MAX_OWN_BANS, ResumePeers, TooManyBans, operator_room},
    rewritten::{Rewriting, Rewritten},
};
pub use type_aliases::{BF, FileInfos, PeerSourceFlag, PeerSources};
pub use url::{ParseError as UrlError, Url};

pub use crate::buffers::*;
pub use crate::clone_to_owned::CloneToOwned;
pub use crate::core::magnet::*;
pub use crate::core::net::{
    ClientShape, ClientTls, ClientUse, Egress, HttpClients, HttpTarget, Ipv6Source, Ipv6Sources,
    NamedBy, NoClients, TorrentNaming, tracker_url,
};
pub use crate::core::peer_id::*;
pub use crate::core::torrent_metainfo::*;
pub use crate::identity::{Announcing, Completion, Identity, Leave, TrackerIds};

#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;

/// The cargo version of librqbit.
pub const fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

pub const fn client_name_and_version() -> &'static str {
    concat!("Weaver/", env!("CARGO_PKG_VERSION"))
}
