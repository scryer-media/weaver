// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Web seeds: HTTP servers that hold a torrent's data, by its files' paths
//! (BEP 19, `url-list`) or by piece (BEP 17, `httpseeds`). A connection to
//! one is a peer that has the pieces of every file the server serves and
//! never chokes: the request path asks it for blocks as it asks any peer,
//! and it answers each request with a PIECE (libtorrent
//! `web_peer_connection`, `torrent::maybe_connect_web_seeds`).

use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::{IpAddr, SocketAddr},
    num::IntErrorKind,
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use bytes::{Bytes, BytesMut};
use futures::{StreamExt, stream::FuturesUnordered};
use parking_lot::Mutex;
use rand::seq::SliceRandom;
use reqwest::{StatusCode, Url, header};

use crate::reply::Reply;
use tokio::{
    sync::{Notify, mpsc},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::{
    buffers::ByteBuf,
    core::{
        hash_id::Id20,
        lengths::{Lengths, ValidPieceIndex},
        magnet::Escaped,
        net::{
            ClientShape, HttpClients, HttpTarget, NamedBy, NoI2p, Resolved, Resolver, is_i2p_name,
            is_idna, is_public, tracker_url,
        },
        torrent_metainfo::{WebSeed, WebSeedKind, escape_path},
    },
    peer_connection::{PeerConnectionHandler, WriterRequest},
    peer_protocol::PartialBlock,
    peer_protocol::{Handshake, Message, Piece, Request},
    session::Hosts,
    session_stats::web_seed::{WebSeedResult, WebSeedStats},
    stream_connect::ConnectionKind,
    torrent_state::TorrentMetadata,
    torrent_state::live::peers::holepunch::is_local,
    tracker::redacted_tracker_url,
    type_aliases::{BF, PeerHandle},
};

use super::peer::{PeerRx, empty_bitfield};

/// How many web seeds a torrent connects to at once (libtorrent
/// `settings_pack::max_web_seed_connections`).
pub(crate) const MAX_WEB_SEED_CONNECTIONS: usize = 3;
/// How long a web seed waits after a failed connection, and after an error
/// status without `Retry-After` (libtorrent `urlseed_wait_retry`).
pub(crate) const URLSEED_WAIT_RETRY: Duration = Duration::from_secs(30);
/// How long a web seed may take to answer a request or send the next part
/// of a body (libtorrent `urlseed_timeout`).
const URLSEED_TIMEOUT: Duration = Duration::from_secs(20);
/// The most bytes one HTTP request asks for (libtorrent
/// `urlseed_max_request_bytes`).
const URLSEED_MAX_REQUEST_BYTES: u64 = 16 * 1024 * 1024;
/// The most HTTP requests outstanding to one web seed (libtorrent
/// `urlseed_pipeline_size`).
const URLSEED_PIPELINE_SIZE: usize = 5;
/// How long a BEP 17 seed that answered 503 with no usable wait is left.
const HTTPSEED_DEFAULT_RETRY: Duration = Duration::from_secs(60);
/// The longest wait a seed may ask for, in seconds: libtorrent holds it in
/// a `seconds32` (`http_parser::header_duration`).
const MAX_RETRY_WAIT_SECS: u64 = i32::MAX as u64;
/// The most of a BEP 17 503 body read. The body is a count of seconds, so
/// anything longer is not one; the cap keeps a seed from making us hold
/// whatever it sends.
const MAX_UNAVAILABLE_BODY: usize = 64 * 1024;
/// Blocks read and not yet handed to the torrent, per connection.
const BLOCKS_BUFFERED: usize = 64;
/// How long a seed whose host name did not resolve is left (libtorrent
/// `settings_pack::web_seed_name_lookup_retry`).
const WEB_SEED_NAME_LOOKUP_RETRY: Duration = Duration::from_secs(1800);
/// The most redirects one request follows (libtorrent `http_connection`
/// `m_redirects`).
const MAX_REDIRECTS: usize = 5;

/// How often the torrent tries its web seeds (libtorrent
/// `torrent::second_tick` calls `maybe_connect_web_seeds`).
pub(crate) const WEB_SEED_TICK: Duration = Duration::from_secs(1);

/// A torrent's web seeds, kept for its whole life (libtorrent
/// `torrent::m_web_seeds`).
#[derive(Default)]
pub(crate) struct WebSeeds {
    inner: Mutex<Inner>,
    // Wakes the connect loop: a seed was added, or a connection ended.
    changed: Notify,
}

#[derive(Default)]
struct Inner {
    seeds: Vec<Entry>,
    // The URL and kind of each of `seeds`, so a seed is found in one
    // lookup, not a pass over them.
    known: HashSet<(String, WebSeedKind)>,
    next_id: u32,
    // The seeds holding a kept block, by the block's piece.
    saved: HashMap<u32, Vec<u32>>,
}

impl Inner {
    // Keeps `saved` for seed `id`: the block it kept before, or `saved`
    // itself when the seed is gone, disabled or banned, for the caller to
    // drop once the lock is let go.
    fn put_saved(&mut self, id: u32, saved: SavedBlock) -> Option<SavedBlock> {
        let piece = saved.request.index;
        let Some(entry) = self
            .seeds
            .iter_mut()
            .find(|e| e.id == id && !e.disabled && !e.banned)
        else {
            return Some(saved);
        };
        let old = entry.saved.replace(saved);
        if let Some(old) = &old {
            unindex(&mut self.saved, old.request.index, id);
        }
        self.saved.entry(piece).or_default().push(id);
        old
    }

    // Seed `id`'s kept block, taken, when it is the block `r` asks for.
    fn take_saved(&mut self, id: u32, r: &Request) -> Option<SavedBlock> {
        let at = self.seeds.iter().position(|e| e.id == id)?;
        let kept = self.seeds[at].saved.as_ref()?;
        if !same_request(&kept.request, r) {
            return None;
        }
        self.take_saved_at(at)
    }

    fn take_saved_at(&mut self, at: usize) -> Option<SavedBlock> {
        let entry = &mut self.seeds[at];
        let saved = entry.saved.take()?;
        unindex(&mut self.saved, saved.request.index, entry.id);
        Some(saved)
    }
}

// Seed `id` holds no kept block of `piece`.
fn unindex(saved: &mut HashMap<u32, Vec<u32>>, piece: u32, id: u32) {
    if let Some(ids) = saved.get_mut(&piece) {
        ids.retain(|i| *i != id);
        if ids.is_empty() {
            saved.remove(&piece);
        }
    }
}

fn same_request(a: &Request, b: &Request) -> bool {
    (a.index, a.begin, a.length) == (b.index, b.begin, b.length)
}

/// What counts the bytes of a kept block that came over HTTP as received
/// and not used, when the block is dropped unused.
pub(crate) type Waste = Box<dyn FnOnce(PartialBlock) + Send>;

/// A block part read when a connection to a BEP 19 seed ended, kept for
/// the seed's next connection, which asks the server only for the rest of
/// it (libtorrent `web_seed_t::restart_request` and `restart_piece`, kept
/// by `web_peer_connection::disconnect`, used by `write_request`). Its bytes
/// are the start of the block; the zeros of a pad file made here may be
/// among them, and count as nothing received. Dropped unused, the bytes
/// that came over HTTP count as received and not used, as a block cut
/// short does.
pub(crate) struct SavedBlock {
    request: Request,
    data: Bytes,
    // How many of `data` came over HTTP.
    moved: u32,
    waste: Option<Waste>,
}

impl Drop for SavedBlock {
    // A kept block dropped unused (its piece finished elsewhere, a pause,
    // the seed disabled) counts its HTTP bytes as redundant, so `downloaded`
    // leaves them out. libtorrent counts them in `downloaded` when they
    // arrive and never takes them back out. Weaver does not follow it here
    // on purpose: it never reports a discarded byte as downloaded. Ruled to
    // stay so by the operator, 2026-12-15.
    fn drop(&mut self) {
        if let Some(waste) = self.waste.take()
            && self.moved > 0
        {
            waste(PartialBlock {
                index: self.request.index,
                begin: self.request.begin,
                len: self.request.length,
                received: self.moved,
            });
        }
    }
}

impl std::fmt::Debug for SavedBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SavedBlock")
            .field("request", &self.request)
            .field("held", &self.data.len())
            .field("moved", &self.moved)
            .finish()
    }
}

struct Entry {
    id: u32,
    seed: WebSeed,
    // Not connected to before this (libtorrent `web_seed_t::retry`).
    retry: Option<Instant>,
    // Never connected to again (libtorrent `web_seed_t::disabled`).
    disabled: bool,
    // Banned for sending bad data; not listed (`peer_info.banned`).
    banned: bool,
    // What the seed does not serve.
    lacks: Lacks,
    // Where the server moved a file (libtorrent `web_seed_t::redirects`).
    redirects: HashMap<usize, Redirect>,
    // Ends the open connection to the seed.
    connection: Option<CancellationToken>,
    // The block part read when the last connection ended, at most one.
    saved: Option<SavedBlock>,
}

/// What a seed does not serve, kept across its connections: the files the
/// server answered an error status for or sent a bad copy of (the bits
/// cleared in libtorrent `web_seed_t::have_files`), and the pieces spanning
/// several files it sent bad data for (libtorrent
/// `web_peer_connection::received_invalid_data`).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Lacks {
    files: HashSet<usize>,
    pieces: HashSet<u32>,
}

/// Where a server moved a file.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Redirect {
    url: String,
    // Who it is asked for as: a server at a public address moved it, or the
    // seed came with the torrent, and it is asked for at public addresses
    // only.
    named_by: NamedBy,
}

/// A web seed the connect loop may connect to now.
#[derive(Debug)]
pub(crate) struct Due {
    pub id: u32,
    /// Where the seed is, when its host is an IP address.
    pub endpoint: Option<SocketAddr>,
}

impl WebSeeds {
    /// The seeds of a torrent, in random order (libtorrent `torrent::torrent`
    /// shuffles them), each once.
    pub fn new(seeds: impl IntoIterator<Item = WebSeed>) -> Self {
        let mut seeds: Vec<WebSeed> = seeds.into_iter().collect();
        seeds.shuffle(&mut crate::random::system());
        let registry = Self::default();
        for seed in seeds {
            registry.add(seed);
        }
        registry
    }

    /// The seeds of a torrent: those its metainfo names, then those it was
    /// added with, which get the trailing slash of a multi-file torrent's
    /// URL as `url-list` ones do (libtorrent `torrent::torrent`).
    pub fn of_torrent(metadata: &TorrentMetadata, added: &[WebSeed]) -> Self {
        let multi_file = metadata.file_infos.len() > 1;
        let added = added.iter().cloned().map(|mut seed| {
            if seed.kind == WebSeedKind::Url && multi_file && !seed.url.ends_with('/') {
                seed.url.push('/');
            }
            seed
        });
        Self::new(metadata.web_seeds.iter().cloned().chain(added))
    }

    /// The seeds, but those banned for bad data (libtorrent
    /// `torrent::web_seeds`).
    pub fn list(&self) -> Vec<WebSeed> {
        let g = self.inner.lock();
        g.seeds
            .iter()
            .filter(|e| !e.banned)
            .map(|e| e.seed.clone())
            .collect()
    }

    /// Adds `seed`, unless one of its URL and kind is there, whoever named
    /// it; returns whether it was added.
    pub fn add(&self, seed: WebSeed) -> bool {
        let mut g = self.inner.lock();
        if !g.known.insert(seed_key(&seed)) {
            return false;
        }
        let id = g.next_id;
        g.next_id += 1;
        g.seeds.push(Entry {
            id,
            seed,
            retry: None,
            disabled: false,
            banned: false,
            lacks: Lacks::default(),
            redirects: HashMap::new(),
            connection: None,
            saved: None,
        });
        drop(g);
        self.changed.notify_one();
        true
    }

    /// Removes the seed of `seed`'s URL and kind and ends its connection;
    /// returns whether it was there.
    pub fn remove(&self, seed: &WebSeed) -> bool {
        let mut g = self.inner.lock();
        if !g.known.contains(&seed_key(seed)) {
            return false;
        }
        let Some(at) = g.seeds.iter().position(|e| same_seed(&e.seed, seed)) else {
            return false;
        };
        let saved = remove_at(&mut g, at);
        drop(g);
        drop(saved);
        true
    }

    /// Drops every block kept of `piece`, which was had or failed: none of
    /// them is used.
    pub fn drop_saved_of(&self, piece: u32) {
        let dropped: Vec<SavedBlock> = {
            let mut g = self.inner.lock();
            let g = &mut *g;
            let Some(ids) = g.saved.remove(&piece) else {
                return;
            };
            ids.into_iter()
                .filter_map(|id| g.seeds.iter_mut().find(|e| e.id == id)?.saved.take())
                .collect()
        };
        drop(dropped);
    }

    /// Drops every block kept: the torrent's run ends, and the next begins
    /// with none.
    pub fn drop_all_saved(&self) {
        let dropped: Vec<SavedBlock> = {
            let mut g = self.inner.lock();
            if g.saved.is_empty() {
                return;
            }
            g.saved.clear();
            g.seeds.iter_mut().filter_map(|e| e.saved.take()).collect()
        };
        drop(dropped);
    }

    /// How many seeds keep a block.
    #[cfg(test)]
    pub fn saved_count(&self) -> usize {
        self.inner
            .lock()
            .seeds
            .iter()
            .filter(|e| e.saved.is_some())
            .count()
    }

    /// Ends every connection to a seed (libtorrent `torrent::finished`
    /// disconnects the upload-only peers, which every web seed is).
    pub fn disconnect_all(&self) {
        for entry in self.inner.lock().seeds.iter() {
            if let Some(c) = &entry.connection {
                c.cancel();
            }
        }
    }

    /// Whether the torrent has no web seed on a host `hosts` reaches, none
    /// at all among them.
    pub fn none_reached(&self, hosts: Hosts) -> bool {
        !self
            .inner
            .lock()
            .seeds
            .iter()
            .any(|e| reached(hosts, &e.seed.url))
    }

    /// The torrent reaches only `hosts` from now: every connection open to
    /// a seed on another host ends at once, and the connect loop is woken
    /// to fill their places. What they delivered stays.
    pub fn reach_only(&self, hosts: Hosts) {
        for entry in self.inner.lock().seeds.iter() {
            if let Some(c) = &entry.connection
                && !reached(hosts, &entry.seed.url)
            {
                c.cancel();
            }
        }
        self.changed.notify_one();
    }

    /// Returns once a seed may have become due.
    pub async fn changed(&self) {
        self.changed.notified().await
    }

    /// The seeds to connect to at `now`. At most MAX_WEB_SEED_CONNECTIONS
    /// seeds count, connected ones among them: those not disabled, not
    /// waiting to retry and with a piece to give, which `interesting` tells
    /// from what a seed lacks. A seed on a host the torrent does not reach
    /// (`hosts`, its row of the networks table) is passed over: it is not
    /// disabled, counts no place, and stays listed. Of those, a seed whose URL can never be
    /// fetched is removed or disabled, as is one banned for bad data
    /// ([`Self::ban`]) (libtorrent
    /// `torrent::maybe_connect_web_seeds`, `connect_to_url_seed`,
    /// `connect_web_seed`).
    pub fn due(
        &self,
        now: Instant,
        interesting: impl Fn(&Lacks) -> bool,
        allow_idna: bool,
        hosts: Hosts,
    ) -> Vec<Due> {
        let mut g = self.inner.lock();
        let mut limit = MAX_WEB_SEED_CONNECTIONS;
        let mut due = Vec::new();
        // The seeds removed, in order, taken out in one pass at the end.
        let mut removed = Vec::new();
        // The blocks kept by seeds disabled or removed, dropped once the
        // lock is let go.
        let mut dropped = Vec::new();
        let mut at = 0;
        while at < g.seeds.len() && limit > 0 {
            let entry = &mut g.seeds[at];
            if entry.disabled
                || entry.retry.is_some_and(|r| r > now)
                || !reached(hosts, &entry.seed.url)
                || !interesting(&entry.lacks)
            {
                at += 1;
                continue;
            }
            limit -= 1;
            if entry.connection.is_some() {
                at += 1;
                continue;
            }
            // A seed's URL can carry a passkey: a log names only its
            // scheme, host and port.
            match check_url(&entry.seed.url, entry.banned, allow_idna) {
                Ok(endpoint) => {
                    due.push(Due {
                        id: entry.id,
                        endpoint,
                    });
                    at += 1;
                }
                Err(Refused::Disabled(why)) => {
                    debug!(
                        url = redacted_tracker_url(&entry.seed.url),
                        why = why.as_str(),
                        "web seed disabled"
                    );
                    entry.disabled = true;
                    dropped.extend(g.take_saved_at(at));
                    at += 1;
                }
                Err(Refused::Removed(why)) => {
                    debug!(
                        url = redacted_tracker_url(&entry.seed.url),
                        why = why.as_str(),
                        "web seed removed"
                    );
                    removed.push(at);
                    at += 1;
                }
            }
        }
        dropped.extend(remove_each(&mut g, &removed));
        drop(g);
        drop(dropped);
        due
    }

    /// Opens the connection to seed `id`; None when it is gone, connected,
    /// or banned since it was found due.
    pub fn link(self: &Arc<Self>, id: u32) -> Option<SeedLink> {
        let mut g = self.inner.lock();
        let entry = g.seeds.iter_mut().find(|e| e.id == id)?;
        if entry.connection.is_some() || entry.banned {
            return None;
        }
        let cancel = CancellationToken::new();
        entry.connection = Some(cancel.clone());
        Some(SeedLink {
            seeds: self.clone(),
            id,
            seed: entry.seed.clone(),
            cancel,
        })
    }

    /// Seed `handle` sent the whole of `piece`, which failed its hash
    /// check: it serves no more of what the piece lies in (see
    /// [`Layout::failed`]). The pieces it serves now; None when `handle`
    /// is no seed's.
    pub fn piece_failed(
        &self,
        handle: PeerHandle,
        piece: ValidPieceIndex,
        layout: &Layout,
    ) -> Option<BF> {
        let mut g = self.inner.lock();
        let entry = g
            .seeds
            .iter_mut()
            .find(|e| PeerHandle::WebSeed(e.id) == handle)?;
        layout.failed(piece, &mut entry.lacks);
        debug!(
            url = redacted_tracker_url(&entry.seed.url),
            piece = piece.get(),
            "web seed sent a bad piece"
        );
        Some(layout.bitfield(&entry.lacks))
    }

    /// Seed `handle` is banned for sending bad data: it is not listed and
    /// not connected to again (libtorrent `peer_info.banned`, which
    /// `torrent::maybe_connect_web_seeds` reads), and a connection to it
    /// that is open, or opening, ends. Returns whether `handle` is a seed's
    /// that was not banned before.
    pub fn ban(&self, handle: PeerHandle) -> bool {
        let mut g = self.inner.lock();
        let Some(at) = g
            .seeds
            .iter()
            .position(|e| PeerHandle::WebSeed(e.id) == handle)
        else {
            return false;
        };
        let saved = g.take_saved_at(at);
        let entry = &mut g.seeds[at];
        if let Some(c) = &entry.connection {
            c.cancel();
        }
        let banned = !std::mem::replace(&mut entry.banned, true);
        drop(g);
        drop(saved);
        banned
    }

    /// Seed `handle` is banned for sending bad data.
    #[cfg(test)]
    pub fn is_banned(&self, handle: PeerHandle) -> bool {
        self.inner
            .lock()
            .seeds
            .iter()
            .any(|e| e.banned && PeerHandle::WebSeed(e.id) == handle)
    }

    fn with_entry<R>(&self, id: u32, f: impl FnOnce(&mut Entry) -> R) -> Option<R> {
        self.inner
            .lock()
            .seeds
            .iter_mut()
            .find(|e| e.id == id)
            .map(f)
    }
}

// Whether a seed at `url` is on a host `hosts` reaches. A URL that does
// not parse is left to `check_url`, which removes it.
fn reached(hosts: Hosts, url: &str) -> bool {
    tracker_url(url).map_or(true, |url| hosts.reaches(&url))
}

// A seed is its URL and kind, whoever named it.
fn same_seed(a: &WebSeed, b: &WebSeed) -> bool {
    (&a.url, a.kind) == (&b.url, b.kind)
}

// What `known` holds of a seed.
fn seed_key(seed: &WebSeed) -> (String, WebSeedKind) {
    (seed.url.clone(), seed.kind)
}

// Removes the seed at `at`; the block it kept, for the caller to drop once
// the lock is let go.
fn remove_at(g: &mut Inner, at: usize) -> Option<SavedBlock> {
    let saved = g.take_saved_at(at);
    let entry = g.seeds.remove(at);
    g.known.remove(&seed_key(&entry.seed));
    if let Some(c) = entry.connection {
        c.cancel();
    }
    saved
}

// `remove_at` of each seed at `at`, in ascending order, in one pass: the
// seeds left keep their order.
fn remove_each(g: &mut Inner, at: &[usize]) -> Vec<SavedBlock> {
    let mut dropped = Vec::new();
    if at.is_empty() {
        return dropped;
    }
    let Inner {
        seeds,
        known,
        saved,
        ..
    } = g;
    let mut gone = at.iter().copied().peekable();
    let mut index = 0;
    seeds.retain_mut(|entry| {
        let removed = gone.next_if_eq(&index).is_some();
        index += 1;
        if removed {
            known.remove(&seed_key(&entry.seed));
            if let Some(c) = entry.connection.take() {
                c.cancel();
            }
            if let Some(kept) = entry.saved.take() {
                unindex(saved, kept.request.index, entry.id);
                dropped.push(kept);
            }
        }
        !removed
    });
    dropped
}

/// What is wrong with a web seed's URL, or the seed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unasked {
    Unparsed,
    Idna,
    Banned,
    NotHttp,
    NoHost,
    PortZero,
}

impl Unasked {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Unparsed => "the URL does not parse",
            Self::Idna => "an internationalized host name",
            Self::Banned => "banned",
            Self::NotHttp => "not http or https",
            Self::NoHost => "no host",
            Self::PortZero => "port 0",
        }
    }
}

enum Refused {
    Disabled(Unasked),
    Removed(Unasked),
}

/// Whether a seed at `url` may be connected to, and where it is when its
/// host is an IP address (libtorrent `torrent::connect_to_url_seed`,
/// `connect_web_seed`). A host with an internationalized label is refused
/// unless `allow_idna`.
fn check_url(url: &str, banned: bool, allow_idna: bool) -> Result<Option<SocketAddr>, Refused> {
    let Ok(parsed) = tracker_url(url) else {
        return Err(Refused::Removed(Unasked::Unparsed));
    };
    let host = parsed.host_str().unwrap_or_default();
    if !allow_idna && is_idna(host) {
        return Err(Refused::Disabled(Unasked::Idna));
    }
    if banned {
        return Err(Refused::Disabled(Unasked::Banned));
    }
    if !weaver_model::UrlScheme::of(parsed.scheme()).is_http() {
        return Err(Refused::Disabled(Unasked::NotHttp));
    }
    if host.is_empty() {
        return Err(Refused::Removed(Unasked::NoHost));
    }
    let port = parsed.port_or_known_default().unwrap_or(0);
    if port == 0 {
        return Err(Refused::Removed(Unasked::PortZero));
    }
    let ip = match parsed.host() {
        Some(url::Host::Ipv4(ip)) => IpAddr::V4(ip),
        Some(url::Host::Ipv6(ip)) => IpAddr::V6(ip),
        _ => return Ok(None),
    };
    Ok(Some(SocketAddr::new(ip, port)))
}

/// Why a request may not go to where its URL's host resolved.
#[derive(Debug, PartialEq, Eq)]
enum Unreachable {
    /// No address is one the target may be asked at (see
    /// [`NamedBy::may_ask`]).
    Refused,
    /// The session's IP filter blocks the address.
    Blocked(IpAddr),
}

/// The one address a request for `target`, whose host resolved to `addrs`
/// at `port`, goes to: the first its naming lets it be asked at, which the
/// IP filter `allowed` must let through.
fn endpoint(
    addrs: &[IpAddr],
    port: u16,
    target: &Target,
    allowed: &dyn Fn(SocketAddr) -> bool,
) -> Result<IpAddr, Unreachable> {
    let Some(&addr) = addrs.iter().find(|a| target.named_by.may_ask(**a)) else {
        return Err(Unreachable::Refused);
    };
    if !allowed(SocketAddr::new(addr, port)) {
        return Err(Unreachable::Blocked(addr));
    }
    Ok(addr)
}

/// The open connection to one web seed. Dropping it lets the seed be
/// connected to again.
pub(crate) struct SeedLink {
    seeds: Arc<WebSeeds>,
    id: u32,
    seed: WebSeed,
    cancel: CancellationToken,
}

impl Drop for SeedLink {
    fn drop(&mut self) {
        self.seeds.with_entry(self.id, |e| e.connection = None);
        self.seeds.changed.notify_one();
    }
}

impl SeedLink {
    /// The seed's entry in the peer table.
    pub fn handle(&self) -> PeerHandle {
        PeerHandle::WebSeed(self.id)
    }

    fn lacks(&self) -> Lacks {
        self.seeds
            .with_entry(self.id, |e| e.lacks.clone())
            .unwrap_or_default()
    }

    fn redirect(&self, file: usize) -> Option<Redirect> {
        self.seeds
            .with_entry(self.id, |e| e.redirects.get(&file).cloned())
            .flatten()
    }

    /// The server asked to be left for `retry_after`, or the default wait
    /// when it did not say (libtorrent `torrent::retry_web_seed`).
    fn retry_after(&self, retry_after: Option<Duration>) {
        let at = Instant::now() + retry_after.unwrap_or(URLSEED_WAIT_RETRY);
        self.seeds.with_entry(self.id, |e| {
            if !e.disabled {
                e.retry = Some(at);
            }
        });
    }

    /// The connection failed: the seed waits at least URLSEED_WAIT_RETRY
    /// (libtorrent `web_peer_connection::disconnect`).
    pub fn failed(&self) {
        let at = Instant::now() + URLSEED_WAIT_RETRY;
        self.seeds.with_entry(self.id, |e| {
            e.retry = Some(e.retry.map_or(at, |r| r.max(at)));
        });
    }

    fn disable(&self) {
        let mut g = self.seeds.inner.lock();
        let Some(at) = g.seeds.iter().position(|e| e.id == self.id) else {
            return;
        };
        g.seeds[at].disabled = true;
        let saved = g.take_saved_at(at);
        drop(g);
        drop(saved);
    }

    fn remove(&self) {
        let mut g = self.seeds.inner.lock();
        let saved = g
            .seeds
            .iter()
            .position(|e| e.id == self.id)
            .and_then(|at| remove_at(&mut g, at));
        drop(g);
        drop(saved);
    }

    // The block the seed kept, by its request.
    fn saved_request(&self) -> Option<Request> {
        let g = self.seeds.inner.lock();
        let entry = g.seeds.iter().find(|e| e.id == self.id)?;
        entry.saved.as_ref().map(|s| s.request)
    }

    // The block the seed kept, taken, when it is the one `r` asks for.
    fn take_saved(&self, r: &Request) -> Option<SavedBlock> {
        self.seeds.inner.lock().take_saved(self.id, r)
    }

    // Keeps `saved` for the seed's next connection; the block kept before,
    // or `saved` when the seed keeps none, for the caller to drop.
    fn save(&self, saved: SavedBlock) -> Option<SavedBlock> {
        self.seeds.inner.lock().put_saved(self.id, saved)
    }

    fn file_missing(&self, file: usize) {
        self.seeds
            .with_entry(self.id, |e| e.lacks.files.insert(file));
    }

    fn redirected(&self, file: usize, to: Redirect) {
        self.seeds
            .with_entry(self.id, |e| e.redirects.insert(file, to));
    }
}

/// One file of the torrent, as a web seed serves it.
#[derive(Debug, Clone)]
pub(crate) struct LayoutFile {
    offset: u64,
    len: u64,
    pad: bool,
    // The file's path in the torrent, escaped for a URL: the torrent's name,
    // then the file's path in a multi-file torrent (libtorrent
    // `escape_file_path`, `file_storage::file_path`).
    path: String,
}

/// What a web seed's requests are built from.
#[derive(Debug, Clone)]
pub(crate) struct Layout {
    info_hash: Id20,
    lengths: Lengths,
    files: Vec<LayoutFile>,
}

impl Layout {
    pub fn new(metadata: &TorrentMetadata, info_hash: Id20) -> Self {
        let info = &metadata.info;
        let name = info.name().unwrap_or_default().into_owned();
        let files = info
            .iter_file_details()
            .zip(metadata.file_infos.iter())
            .map(|(details, fi)| {
                let mut path: Vec<String> = details.filename.to_vec();
                if !info.is_single_file() {
                    path.insert(0, name.clone());
                }
                LayoutFile {
                    offset: fi.offset_in_torrent,
                    len: fi.len,
                    pad: fi.attrs.padding,
                    path: escape_path(path.join("/").as_bytes()),
                }
            })
            .collect();
        Self {
            info_hash,
            lengths: *info.lengths(),
            files,
        }
    }

    /// The pieces a seed that lacks `lacks` has: every piece but those of a
    /// file it lacks that is no padding, and those it lacks itself
    /// (libtorrent `web_peer_connection::on_connected`,
    /// `received_invalid_data`).
    pub fn bitfield(&self, lacks: &Lacks) -> BF {
        let piece_len = u64::from(self.lengths.default_piece_length());
        let mut have = empty_bitfield(self.lengths.total_pieces());
        have[..self.lengths.total_pieces() as usize].fill(true);
        for (i, f) in self.files.iter().enumerate() {
            if f.pad || f.len == 0 || !lacks.files.contains(&i) {
                continue;
            }
            let first = f.offset / piece_len;
            let last = (f.offset + f.len - 1) / piece_len;
            #[allow(clippy::cast_possible_truncation)]
            have[first as usize..=last as usize].fill(false);
        }
        for &piece in &lacks.pieces {
            have.set(piece as usize, false);
        }
        have
    }

    /// A seed that sent the whole of `piece`, which failed its hash check,
    /// holds another copy of the piece's file than the torrent's when the
    /// piece lies in one file, and lacks the file from then on; a piece
    /// spanning several, it lacks alone (libtorrent
    /// `web_peer_connection::received_invalid_data`). A pad file counts for
    /// none: its zeros are not asked of the seed.
    fn failed(&self, piece: ValidPieceIndex, lacks: &mut Lacks) {
        let slices = self.slices(
            self.lengths.piece_offset(piece),
            u64::from(self.lengths.piece_length(piece)),
        );
        let mut files = slices.iter().filter(|s| !self.files[s.file].pad);
        match (files.next(), files.next()) {
            (Some(only), None) => lacks.files.insert(only.file),
            _ => lacks.pieces.insert(piece.get()),
        };
    }

    fn single_file(&self) -> bool {
        self.files.len() == 1
    }

    // Where request `r` starts in the torrent.
    fn offset_of(&self, r: &Request) -> u64 {
        u64::from(r.index) * u64::from(self.lengths.default_piece_length()) + u64::from(r.begin)
    }

    // The parts of `len` bytes at `offset` of the torrent in each file, in
    // order (libtorrent `file_storage::map_block`). The files lie end to end
    // in torrent order, so the first is found by a binary search and only
    // the files the bytes reach are looked at.
    fn slices(&self, offset: u64, len: u64) -> Vec<Slice> {
        let end = offset + len;
        let first = self.files.partition_point(|f| f.offset + f.len <= offset);
        self.files[first..]
            .iter()
            .enumerate()
            .map(|(i, f)| (first + i, f))
            .take_while(|(_, f)| f.offset < end)
            .filter(|(_, f)| f.len > 0 && f.offset + f.len > offset)
            .map(|(file, f)| {
                let start = offset.max(f.offset);
                let stop = end.min(f.offset + f.len);
                Slice {
                    file,
                    offset: start - f.offset,
                    len: stop - start,
                }
            })
            .collect()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Slice {
    file: usize,
    offset: u64,
    len: u64,
}

/// Requests for contiguous bytes of the torrent, fetched with one HTTP
/// request per file they span.
#[derive(Debug)]
struct Run {
    offset: u64,
    len: u64,
    requests: VecDeque<Request>,
    // The first block's part read on a connection before.
    saved: Option<SavedBlock>,
}

/// Where one request goes, and what the hosts it may be asked of are held
/// to.
struct Target {
    url: Url,
    // Who it is asked for as: the seed's naming, or held to public
    // addresses once a server at one moved it here.
    named_by: NamedBy,
    // The file moved here, when it did.
    moved: Option<usize>,
    // Whether the URL carries a query of its own: the seed's, or the one a
    // move pointed at, not the one added to ask a BEP 17 seed.
    query: bool,
}

/// Where a request goes: the address its host was checked at, none when the
/// network resolves the name where it exits or the host is on I2P, and
/// what reaches the host there and nowhere else.
struct Reached {
    addr: Option<IpAddr>,
    via: Via,
}

enum Via {
    /// A client held to the host.
    Client(reqwest::Client),
    /// The route's I2P leg, which opens a stream to the host on I2P.
    I2p(Arc<dyn weaver_tunnel::i2p::I2pLeg>),
}

/// What a web seed's connection tells the torrent beyond what a peer's
/// connection does.
pub(crate) trait WebSeedHandler: PeerConnectionHandler {
    /// A block the seed sent, `moved` of its bytes over HTTP, the rest the
    /// zeros of a pad file made here, which count as nothing received
    /// (libtorrent `web_peer_connection::incoming_zeroes`).
    async fn on_web_seed_block(&self, piece: Piece<ByteBuf<'_>>, moved: u32) -> anyhow::Result<()> {
        let _ = moved;
        self.on_received_message(Message::Piece(piece)).await
    }

    /// What counts a block part read and kept for the seed's next
    /// connection, if it is dropped unused; none when no block is kept, as
    /// when the torrent's run is ending.
    fn keeps_cut(&self) -> Option<Waste> {
        None
    }

    /// Whether a block of `piece` kept now stays kept: the run goes on, and
    /// the piece is not had.
    fn still_kept(&self, piece: u32) -> bool {
        let _ = piece;
        false
    }
}

/// A block read whole: its request, its bytes, and how many of them came
/// over HTTP.
struct Fetched {
    request: Request,
    data: Bytes,
    moved: u32,
}

/// A block part read when its fetch ended: the block, and the bytes of it
/// read.
struct Cut {
    block: PartialBlock,
    data: Bytes,
}

/// What a connection hands back to the torrent as it ends: the bytes it
/// read and never delivered, each block's as a block cut short, which the
/// torrent counts as received and not used (libtorrent counts a web seed's
/// body as it arrives, `web_peer_connection::incoming_payload`, and what is
/// dropped as redundant, `torrent::add_redundant_bytes`). A BEP 19 seed
/// keeps one block part read for its next connection instead
/// (`web_peer_connection::disconnect`); a BEP 17 seed keeps none, as
/// libtorrent's `http_seed_connection::disconnect` keeps none.
struct Undelivered<'a, H: WebSeedHandler> {
    handler: &'a H,
    // The blocks read whole and not yet delivered.
    rx: mpsc::Receiver<Fetched>,
    // The blocks part read when their fetch ended.
    cut: &'a Mutex<Vec<Cut>>,
    // The seed, when it keeps a block part read.
    keep: Option<&'a SeedLink>,
    // The block the seed kept, while this connection has not asked for it.
    unused: Option<Request>,
}

impl<H: WebSeedHandler> Drop for Undelivered<'_, H> {
    fn drop(&mut self) {
        while let Ok(f) = self.rx.try_recv() {
            if f.moved == 0 {
                continue;
            }
            self.handler.on_partial_block(PartialBlock {
                index: f.request.index,
                begin: f.request.begin,
                len: f.request.length,
                received: f.moved,
            });
        }
        let mut cuts = std::mem::take(&mut *self.cut.lock());
        let Some(link) = self.keep else {
            for cut in cuts {
                self.handler.on_partial_block(cut.block);
            }
            return;
        };
        // A kept block the connection never asked for is not used.
        if let Some(r) = self.unused.take() {
            drop(link.take_saved(&r));
        }
        // The one with the most bytes over HTTP is kept: libtorrent's
        // connection reads one block at a time and keeps that one; this one
        // reads several at once.
        let kept = cuts
            .iter()
            .enumerate()
            .filter(|(_, c)| c.block.received > 0 && c.data.len() < c.block.len as usize)
            .max_by_key(|(_, c)| c.block.received)
            .map(|(at, _)| at)
            .map(|at| cuts.swap_remove(at));
        for cut in cuts {
            self.handler.on_partial_block(cut.block);
        }
        let Some(cut) = kept else {
            return;
        };
        let Some(waste) = self.handler.keeps_cut() else {
            self.handler.on_partial_block(cut.block);
            return;
        };
        let request = Request {
            index: cut.block.index,
            begin: cut.block.begin,
            length: cut.block.len,
        };
        // A block kept before is replaced, and not used: its bytes count
        // as redundant (libtorrent `web_peer_connection::disconnect`).
        drop(link.save(SavedBlock {
            request,
            data: cut.data,
            moved: cut.block.received,
            waste: Some(waste),
        }));
        // Looked at once it is kept: the run's end and the piece had each
        // drop the blocks kept, and one kept after that drops itself here.
        if !self.handler.still_kept(request.index) {
            drop(link.take_saved(&request));
        }
    }
}

/// A connection to one web seed.
pub(crate) struct WebSeedConnection<'a> {
    // Builds a client for each address a request is checked at.
    clients: Arc<dyn HttpClients>,
    // Resolves the seeds' host names, so their addresses are known before
    // they are asked.
    resolver: Arc<dyn Resolver>,
    // The session's IP filter: whether a connection may go to an address.
    allowed: &'a (dyn Fn(SocketAddr) -> bool + Send + Sync),
    layout: &'a Layout,
    link: &'a SeedLink,
    // The client the torrent names itself as: every request's User-Agent.
    user_agent: &'a str,
    // Whether a host with an internationalized label may be asked.
    allow_idna: bool,
    // The hosts the torrent reaches now, read on every hop: its row of the
    // networks table moves onto I2P when the torrent is put there.
    hosts: &'a (dyn Fn() -> Hosts + Send + Sync),
    // The session's web seed counts.
    counts: Arc<WebSeedStats>,
    // Whom its requests on I2P open their streams for.
    caller: weaver_tunnel::i2p::session::Caller,
    // The clients built for this connection, by host, port and address, so
    // its requests to one address share their connections.
    pinned: Mutex<PinnedClients>,
}

// The most clients one connection keeps: four times what one request reaches
// at most, its own host and MAX_REDIRECTS more. A server that moves each
// request to a host of its own has the connection hold no more than these; a
// client let go is built again when its address is asked again.
const PINNED_CLIENTS: usize = 4 * (1 + MAX_REDIRECTS);

type PinnedTo = (String, u16, Option<IpAddr>);

// The clients kept, the one used last at the end.
#[derive(Default)]
struct PinnedClients(Vec<(PinnedTo, reqwest::Client)>);

impl PinnedClients {
    fn get(&mut self, key: &PinnedTo) -> Option<reqwest::Client> {
        let at = self.0.iter().position(|(kept, _)| kept == key)?;
        let used = self.0.remove(at);
        let client = used.1.clone();
        self.0.push(used);
        Some(client)
    }

    fn insert(&mut self, key: PinnedTo, client: reqwest::Client) {
        self.0.retain(|(kept, _)| *kept != key);
        if self.0.len() >= PINNED_CLIENTS {
            self.0.remove(0);
        }
        self.0.push((key, client));
    }

    #[cfg(test)]
    fn keys(&self) -> impl Iterator<Item = &PinnedTo> {
        self.0.iter().map(|(key, _)| key)
    }
}

// The hosts of a torrent not on I2P.
fn off_i2p() -> Hosts {
    Hosts::Ip
}

impl<'a> WebSeedConnection<'a> {
    pub fn new(
        clients: Arc<dyn HttpClients>,
        resolver: Arc<dyn Resolver>,
        allowed: &'a (dyn Fn(SocketAddr) -> bool + Send + Sync),
        layout: &'a Layout,
        link: &'a SeedLink,
        user_agent: &'a str,
    ) -> Self {
        Self {
            clients,
            resolver,
            allowed,
            layout,
            link,
            user_agent,
            allow_idna: false,
            hosts: &off_i2p,
            counts: Arc::default(),
            caller: weaver_tunnel::i2p::session::Caller::SHARED,
            pinned: Mutex::default(),
        }
    }

    /// Opens its requests on I2P for `caller`: the torrent's own.
    pub fn for_caller(mut self, caller: weaver_tunnel::i2p::session::Caller) -> Self {
        self.caller = caller;
        self
    }

    /// Counts the connection's requests in `counts`.
    pub fn counting(mut self, counts: Arc<WebSeedStats>) -> Self {
        self.counts = counts;
        self
    }

    /// Reaches only the hosts `hosts` names at each hop; hosts off I2P
    /// until it is given.
    pub fn reaching(mut self, hosts: &'a (dyn Fn() -> Hosts + Send + Sync)) -> Self {
        self.hosts = hosts;
        self
    }

    /// Lets the connection ask hosts with an internationalized label, on
    /// the first hop and on every redirect.
    pub fn allowing_idna(mut self, allow: bool) -> Self {
        self.allow_idna = allow;
        self
    }

    /// Runs the connection: tells `handler` the seed has the pieces of the
    /// files it serves and does not choke, then fetches what `rx` asks for
    /// and hands each block back as a PIECE, until the torrent closes the
    /// connection or the seed fails.
    pub async fn run<H: WebSeedHandler>(&self, handler: H, mut rx: PeerRx) -> crate::Result<()> {
        let anyhow = crate::Error::Anyhow;
        // A seed banned once its connection was opening is told nothing.
        if self.link.cancel.is_cancelled() {
            return Ok(());
        }
        handler.on_connected(Duration::ZERO);
        handler
            .on_handshake(
                Handshake::new(self.layout.info_hash, Id20::new(crate::random::draw())),
                ConnectionKind::Tcp,
                false,
            )
            .map_err(anyhow)?;
        let have = self.layout.bitfield(&self.link.lacks());
        handler
            .on_received_message(Message::Bitfield(ByteBuf(have.as_raw_slice())))
            .await
            .map_err(anyhow)?;
        let keep = (self.link.seed.kind == WebSeedKind::Url).then_some(self.link);
        let saved = keep.and_then(SeedLink::saved_request);
        if let Some(r) = saved {
            // The piece of the block kept is suggested, so it is likely
            // asked for first, and finished (libtorrent
            // `web_peer_connection::on_connected`).
            handler
                .on_received_message(Message::Suggest(r.index))
                .await
                .map_err(anyhow)?;
        }
        handler
            .on_received_message(Message::Unchoke)
            .await
            .map_err(anyhow)?;

        let (blocks_tx, blocks_rx) = mpsc::channel::<Fetched>(BLOCKS_BUFFERED);
        // Declared before the fetches, so it is dropped after them, and
        // hands back what each one read and did not deliver.
        let cut = Mutex::new(Vec::new());
        let mut undelivered = Undelivered {
            handler: &handler,
            rx: blocks_rx,
            cut: &cut,
            keep,
            unused: saved,
        };
        let mut queue: VecDeque<Request> = VecDeque::new();
        let mut fetches = FuturesUnordered::new();
        let deliver = async |f: Fetched| {
            let r = f.request;
            handler
                .on_web_seed_block(Piece::from_data(r.index, r.begin, &f.data), f.moved)
                .await
                .map_err(anyhow)
        };
        loop {
            while fetches.len() < URLSEED_PIPELINE_SIZE {
                let Some(run) = self.take_run(&mut queue, &mut undelivered.unused) else {
                    break;
                };
                fetches.push(self.fetch(run, blocks_tx.clone(), &cut, &handler));
            }
            tokio::select! {
                biased;
                _ = self.link.cancel.cancelled() => return Ok(()),
                Some(block) = undelivered.rx.recv() => deliver(block).await?,
                msg = rx.recv() => {
                    // Every message queued, so the requests that follow
                    // each other are fetched together.
                    let mut msg = Some(msg.ok_or(crate::Error::PeerTaskDead)?);
                    while let Some(m) = msg {
                        match m {
                            WriterRequest::Message(Message::Request(r)) => queue.push_back(r),
                            WriterRequest::Message(Message::Cancel(c)) => queue.retain(|r| {
                                (r.index, r.begin, r.length) != (c.index, c.begin, c.length)
                            }),
                            WriterRequest::Disconnect(res) => return res.map_err(anyhow),
                            // A web seed hears nothing else: it downloads
                            // nothing, and speaks no extension.
                            _ => {}
                        }
                        msg = rx.try_recv().ok();
                    }
                }
                Some(fetched) = fetches.next(), if !fetches.is_empty() => {
                    if let Err(e) = fetched {
                        // The blocks read before the failure are good.
                        while let Ok(block) = undelivered.rx.try_recv() {
                            deliver(block).await?;
                        }
                        return Err(anyhow(e));
                    }
                }
            }
        }
    }

    // The next requests to fetch at once: those at the front of the queue
    // that follow each other in the torrent, up to URLSEED_MAX_REQUEST_BYTES,
    // in one piece for a BEP 17 seed, which is asked by piece (libtorrent
    // `request_large_blocks`, `merge_block_requests`).
    // A run begins at the block the seed kept, `unused` until it is asked
    // for, and takes it.
    fn take_run(&self, queue: &mut VecDeque<Request>, unused: &mut Option<Request>) -> Option<Run> {
        let first = queue.pop_front()?;
        let saved = match unused {
            Some(r) if same_request(r, &first) => {
                *unused = None;
                self.link.take_saved(&first)
            }
            _ => None,
        };
        let mut run = Run {
            offset: self.layout.offset_of(&first),
            len: u64::from(first.length),
            requests: VecDeque::from([first]),
            saved,
        };
        while let Some(next) = queue.front() {
            let follows = self.layout.offset_of(next) == run.offset + run.len
                && run.len + u64::from(next.length) <= URLSEED_MAX_REQUEST_BYTES
                && (self.link.seed.kind == WebSeedKind::Url || next.index == first.index)
                && !unused.as_ref().is_some_and(|r| same_request(r, next));
            if !follows {
                break;
            }
            run.len += u64::from(next.length);
            run.requests.push_back(queue.pop_front()?);
        }
        Some(run)
    }

    async fn fetch<H: WebSeedHandler>(
        &self,
        mut run: Run,
        out: mpsc::Sender<Fetched>,
        cut: &Mutex<Vec<Cut>>,
        handler: &H,
    ) -> anyhow::Result<()> {
        let first = *run.requests.front().context(SeedFault::EmptyRun)?;
        let saved = run.saved.take();
        let mut blocks = Blocks {
            requests: run.requests,
            buf: BytesMut::new(),
            made: Vec::new(),
            out,
            cut,
            handler,
        };
        match self.link.seed.kind {
            WebSeedKind::Url => {
                if let Some(saved) = saved {
                    let held = saved.data.len() as u64;
                    let rest = (run.offset + held, run.len - held);
                    if self.fetch_rest(saved, rest, &mut blocks).await? {
                        return Ok(());
                    }
                }
                let slices = self.layout.slices(run.offset, run.len);
                self.fetch_slices(slices, &mut blocks).await?;
            }
            WebSeedKind::Http => self.fetch_piece(first, run.len, &mut blocks).await?,
        }
        Ok(())
    }

    // The bytes of each slice in turn.
    async fn fetch_slices<H: WebSeedHandler>(
        &self,
        slices: Vec<Slice>,
        blocks: &mut Blocks<'_, H>,
    ) -> anyhow::Result<()> {
        for slice in slices {
            if self.layout.files[slice.file].pad {
                // A pad file's zeros are made here, not asked of the seed
                // (libtorrent `web_peer_connection::handle_padfile`).
                #[allow(clippy::cast_possible_truncation)]
                blocks.push_made(slice.len as usize).await?;
            } else {
                self.fetch_slice(&slice, blocks).await?;
            }
        }
        Ok(())
    }

    // The rest of a run whose first block is `saved` in part: `rest`, the
    // offset of its first missing byte and its length. The server is asked
    // for the rest alone, and the saved bytes go before what it sends
    // (libtorrent `web_peer_connection::write_request`). Returns false, the
    // saved bytes dropped unused and nothing read, when the server answers
    // the first range asked with anything but a 206 of exactly it: the run
    // is then fetched whole.
    async fn fetch_rest<H: WebSeedHandler>(
        &self,
        saved: SavedBlock,
        (offset, len): (u64, u64),
        blocks: &mut Blocks<'_, H>,
    ) -> anyhow::Result<bool> {
        let mut slices = self.layout.slices(offset, len);
        if slices.is_empty() {
            return Ok(false);
        }
        let first = slices.remove(0);
        if self.layout.files[first.file].pad {
            blocks.resume(saved);
            #[allow(clippy::cast_possible_truncation)]
            blocks.push_made(first.len as usize).await?;
        } else {
            let Some((response, url)) = self.ask_slice(&first, true).await? else {
                return Ok(false);
            };
            blocks.resume(saved);
            self.read_body(response, &url, first.len, blocks).await?;
        }
        self.fetch_slices(slices, blocks).await?;
        Ok(true)
    }

    // The URL of `file` (libtorrent `web_peer_connection::write_request`):
    // where the server moved it, the seed's URL itself in a torrent of one
    // file whose URL names it, the file's path under the URL otherwise.
    fn file_target(&self, file: usize) -> anyhow::Result<Target> {
        if let Some(to) = self.link.redirect(file) {
            let url = tracker_url(&to.url).context("bad web seed URL")?;
            return Ok(Target {
                query: url.query().is_some(),
                url,
                named_by: to.named_by,
                moved: Some(file),
            });
        }
        let url = &self.link.seed.url;
        let url = if self.layout.single_file() && !url.ends_with('/') {
            url.clone()
        } else {
            let slash = if url.ends_with('/') { "" } else { "/" };
            format!("{url}{slash}{}", self.layout.files[file].path)
        };
        self.seed_target(url)
    }

    // `url`, built on the seed's own URL.
    fn seed_target(&self, url: String) -> anyhow::Result<Target> {
        Ok(Target {
            url: tracker_url(&url).context("bad web seed URL")?,
            named_by: self.link.seed.named_by,
            moved: None,
            query: self.link.seed.url.contains('?'),
        })
    }

    // Where `target` is asked: the one address of its host its URL may be
    // asked at, and a client held to it. A seed that may not be asked there
    // is disabled; a file moved where it may not be asked is lost to the
    // seed. A name that does not resolve leaves the seed for
    // WEB_SEED_NAME_LOOKUP_RETRY. A name the session's network resolves
    // where it exits has no address here to check: only the name is
    // judged (see NamedBy::may_ask_by_name), as an address is, and its
    // client hands the name on.
    async fn reach(&self, target: &Target) -> anyhow::Result<Reached> {
        let url = &target.url;
        // Checked on every hop, before the name is looked up: a host the
        // torrent does not reach is never looked up, dialled or sent a
        // byte. A redirect on or off I2P, one saved before the torrent was
        // put on I2P among them, loses the seed the file it moved; the seed
        // itself, left off when it is due, is only let go.
        if !(self.hosts)().reaches(url) {
            if let Some(file) = target.moved {
                self.link.file_missing(file);
            }
            return Err(SeedRefusal::Unreached.at(url));
        }
        if !self.allow_idna && url.host_str().is_some_and(is_idna) {
            match target.moved {
                Some(file) => self.link.file_missing(file),
                None => self.link.disable(),
            }
            return Err(SeedRefusal::Idna.at(url));
        }
        // A host on I2P is the router's to find, on the route's I2P leg.
        if url.host_str().is_some_and(is_i2p_name) {
            let leg = self.clients.i2p().ok_or(NoI2p)?;
            return Ok(Reached {
                addr: None,
                via: Via::I2p(leg),
            });
        }
        let port = url.port_or_known_default().unwrap_or(0);
        let (host, addrs) = match url.host() {
            Some(url::Host::Ipv4(ip)) => (ip.to_string(), Some(vec![IpAddr::V4(ip)])),
            Some(url::Host::Ipv6(ip)) => (ip.to_string(), Some(vec![IpAddr::V6(ip)])),
            Some(url::Host::Domain(name)) => {
                let found = tokio::time::timeout(
                    URLSEED_TIMEOUT,
                    crate::core::net::look_up(&*self.resolver, name, port),
                )
                .await
                .map_err(|_| SeedRefusal::LookupTimeout.at(url))
                .and_then(|r| r.with_context(|| format!("{}: the name lookup failed", shown(url))))
                .and_then(|resolved| match resolved {
                    Resolved::Addresses(found) => {
                        if found.is_empty() {
                            return Err(SeedRefusal::NoAddress.at(url));
                        }
                        Ok(Some(found.iter().map(SocketAddr::ip).collect()))
                    }
                    Resolved::AtExit => Ok(None),
                });
                match found {
                    Ok(found) => (name.to_owned(), found),
                    Err(e) => {
                        self.counts.waits();
                        self.link.retry_after(Some(WEB_SEED_NAME_LOOKUP_RETRY));
                        return Err(e);
                    }
                }
            }
            None => return Err(SeedRefusal::NoHost.at(url)),
        };
        let addr = match addrs.map(|addrs| endpoint(&addrs, port, target, self.allowed)) {
            None if !target.named_by.may_ask_by_name(&host) => {
                match target.moved {
                    Some(file) => self.link.file_missing(file),
                    None => self.link.disable(),
                }
                return Err(SeedRefusal::LocalName.at(url));
            }
            None => None,
            Some(Ok(addr)) => Some(addr),
            Some(Err(Unreachable::Blocked(addr))) => {
                return Err(SeedRefusal::Blocked { addr }.at(url));
            }
            Some(Err(Unreachable::Refused)) => {
                match target.moved {
                    Some(file) => self.link.file_missing(file),
                    None => self.link.disable(),
                }
                return Err(SeedRefusal::NoAddressAllowed.at(url));
            }
        };
        // A server on the local network is not asked with a query string of
        // the URL's own, on any hop, whoever named the seed; an address the
        // network resolves at its exit is not known, and not judged
        // (libtorrent `ssrf_mitigation`, src/torrent.cpp:6860-6886 at
        // v2.0.15).
        if target.query && addr.is_some_and(is_local) {
            match target.moved {
                Some(file) => self.link.file_missing(file),
                None => self.link.disable(),
            }
            return Err(SeedFault::LocalQuery { url: shown(url) }.into());
        }
        let key = (host, port, addr);
        if let Some(client) = self.pinned.lock().get(&key) {
            return Ok(Reached {
                addr,
                via: Via::Client(client),
            });
        }
        let client = self
            .clients
            .client(
                Some(HttpTarget {
                    host: &key.0,
                    port,
                    addrs: addr.as_slice(),
                }),
                &ClientShape::FETCH.for_torrent(self.layout.info_hash),
            )
            .with_context(|| format!("{}: building its client", shown(url)))?;
        self.pinned.lock().insert(key, client.clone());
        Ok(Reached {
            addr,
            via: Via::Client(client),
        })
    }

    // Asks for `target`, its bytes in `range` when set, and follows where
    // it moves: each redirect is a target of its own, held to public
    // addresses when a server at one moved it, and reached as the first was,
    // at most MAX_REDIRECTS of them. `file` is what moves; with none, the
    // seed itself. The answer, and the target that gave it.
    async fn get(
        &self,
        mut target: Target,
        range: Option<(u64, u64)>,
        file: Option<usize>,
    ) -> anyhow::Result<(Reply, Target)> {
        for _ in 0..=MAX_REDIRECTS {
            let reached = self.reach(&target).await?;
            let response = self
                .send(&reached.via, &target.url, range)
                .await
                .inspect_err(|e| self.counts.requested(unanswered(e)))?;
            let status = response.status();
            self.counts.requested(answered(status));
            if !status.is_redirection() {
                return Ok((response, target));
            }
            let Some(to) = response
                .headers()
                .get(header::LOCATION)
                .and_then(|l| l.to_str().ok())
                .and_then(|l| crate::core::net::redirect_url(&target.url, None, l).ok())
                .map(|(to, _)| to)
            else {
                self.link.disable();
                return Err(SeedRefusal::NoLocation { status }.at(&target.url));
            };
            target = Target {
                query: to.query().is_some(),
                url: to,
                // The operator's trust stays with a server known to be on the
                // local network. One at a public address, or whose name was
                // resolved where the network exits, is at none this can
                // vouch for: what it names is held as the torrent's own.
                named_by: match reached.addr {
                    Some(addr) if !is_public(addr) => target.named_by,
                    Some(_) | None => NamedBy::Torrent,
                },
                moved: file,
            };
        }
        Err(SeedRefusal::TooManyRedirects.at(&target.url))
    }

    // BEP 19: the slice's bytes of its file, by range (libtorrent
    // `web_peer_connection::write_request`, `on_receive`).
    async fn fetch_slice<H: WebSeedHandler>(
        &self,
        slice: &Slice,
        blocks: &mut Blocks<'_, H>,
    ) -> anyhow::Result<()> {
        let (response, url) = self
            .ask_slice(slice, false)
            .await?
            .context(SeedFault::RefusedUnasked)?;
        self.read_body(response, &url, slice.len, blocks).await
    }

    // Asks for the slice's bytes: the answer whose body is them. With
    // `exact`, none when the answer is not a 206 naming the slice's range.
    async fn ask_slice(&self, slice: &Slice, exact: bool) -> anyhow::Result<Option<(Reply, Url)>> {
        let asked = self.file_target(slice.file)?;
        let first_url = asked.url.clone();
        let last = slice.offset + slice.len - 1;
        let (response, target) = self
            .get(asked, Some((slice.offset, last)), Some(slice.file))
            .await?;
        let url = target.url;
        let status = response.status();
        if !is_ok_status(status) {
            // The server lacks the file, or cannot serve it now.
            self.link.file_missing(slice.file);
            self.counts.waits();
            self.link.retry_after(retry_after(&response));
            return Err(SeedRefusal::Status { status }.at(&url));
        }
        if url != first_url {
            // The file moved: it is asked for where it went from now on.
            self.link.redirected(
                slice.file,
                Redirect {
                    url: url.to_string(),
                    named_by: target.named_by,
                },
            );
        }
        let asked_range = (slice.offset, slice.offset + slice.len);
        if exact
            && (status != StatusCode::PARTIAL_CONTENT
                || content_range(&response) != Some(asked_range))
        {
            debug!(
                url = shown(&url),
                %status,
                "the rest of a block part read is not answered as asked: the block is fetched whole"
            );
            return Ok(None);
        }
        let range = if status == StatusCode::PARTIAL_CONTENT {
            content_range(&response)
        } else {
            content_length(&response).map(|len| (0, len))
        };
        let Some((start, end)) = range else {
            self.link.disable();
            return Err(SeedRefusal::NoRange { status }.at(&url));
        };
        if (start, end) != asked_range {
            return Err(SeedRefusal::AnotherRange {
                start,
                end,
                from: slice.offset,
                to: slice.offset + slice.len,
            }
            .at(&url));
        }
        Ok(Some((response, url)))
    }

    // BEP 17: the run's bytes of its piece, by `piece` and `ranges`. A
    // moved seed is held to what a moved file is; the seed itself is what
    // is lost.
    async fn fetch_piece<H: WebSeedHandler>(
        &self,
        first: Request,
        len: u64,
        blocks: &mut Blocks<'_, H>,
    ) -> anyhow::Result<()> {
        let piece = self
            .layout
            .lengths
            .validate_piece_index(first.index)
            .context(SeedFault::PastLastPiece)?;
        let url = &self.link.seed.url;
        let sep = if url.contains('?') { '&' } else { '?' };
        let mut url = format!(
            "{url}{sep}info_hash={}&piece={}",
            Escaped(&self.layout.info_hash.0),
            first.index
        );
        if first.begin > 0 || len != u64::from(self.layout.lengths.piece_length(piece)) {
            let begin = u64::from(first.begin);
            url += &format!("&ranges={begin}-{}", begin + len - 1);
        }
        let (response, target) = self.get(self.seed_target(url)?, None, None).await?;
        let url = target.url;
        let status = response.status();
        if status == StatusCode::SERVICE_UNAVAILABLE {
            // The body is how many seconds to wait.
            let body =
                tokio::time::timeout(URLSEED_TIMEOUT, read_capped(response, MAX_UNAVAILABLE_BODY))
                    .await
                    .context("timed out")?
                    .unwrap_or_default();
            let wait = std::str::from_utf8(&body)
                .ok()
                .and_then(wait_seconds)
                .unwrap_or(HTTPSEED_DEFAULT_RETRY);
            self.counts.waits();
            self.link.retry_after(Some(wait));
            return Err(SeedRefusal::Status { status }.at(&url));
        }
        if status != StatusCode::OK {
            self.link.remove();
            return Err(SeedRefusal::Status { status }.at(&url));
        }
        self.read_body(response, &url, len, blocks).await
    }

    // A GET of `url` by `via`, for the bytes in `range` when set.
    async fn send(&self, via: &Via, url: &Url, range: Option<(u64, u64)>) -> anyhow::Result<Reply> {
        let mut headers = header::HeaderMap::new();
        if let Some((first, last)) = range {
            headers.insert(
                header::RANGE,
                header::HeaderValue::from_str(&format!("bytes={first}-{last}"))?,
            );
        }
        // Ranges of the bytes as stored, not of a compressed body.
        headers.insert(
            header::ACCEPT_ENCODING,
            header::HeaderValue::from_static("identity"),
        );
        headers.insert(
            header::USER_AGENT,
            header::HeaderValue::from_str(self.user_agent)?,
        );
        let sent = async {
            Ok::<_, anyhow::Error>(match via {
                Via::Client(client) => Reply::Routed(
                    client
                        .get(url.clone())
                        .headers(headers)
                        .send()
                        .await
                        .map_err(reqwest::Error::without_url)?,
                ),
                Via::I2p(leg) => Reply::I2p(
                    crate::i2p::reply::get(&**leg, url, headers, false, None, self.caller).await?,
                ),
            })
        };
        tokio::time::timeout(URLSEED_TIMEOUT, sent)
            .await
            .context("timed out")?
            .context("request failed")
    }

    // Reads exactly `len` bytes of body into `blocks`.
    async fn read_body<H: WebSeedHandler>(
        &self,
        mut response: Reply,
        url: &Url,
        len: u64,
        blocks: &mut Blocks<'_, H>,
    ) -> anyhow::Result<()> {
        let mut left = len;
        loop {
            let chunk = tokio::time::timeout(URLSEED_TIMEOUT, response.chunk())
                .await
                .context("timed out")?
                .with_context(|| format!("{}: reading the body", shown(url)))?;
            let Some(chunk) = chunk else {
                break;
            };
            if chunk.len() as u64 > left {
                return Err(SeedRefusal::LongBody.at(url));
            }
            left -= chunk.len() as u64;
            self.counts.received(chunk.len());
            blocks.charge(chunk.len() as u64).await;
            blocks.push(&chunk).await?;
        }
        if left > 0 {
            return Err(SeedRefusal::ShortBody { left }.at(url));
        }
        Ok(())
    }
}

// `url` as a log or an error shows it: its scheme, host and port. A web
// seed's user, path and query can carry a credential (SECURITY.md,
// "Credentials stay with their scope"), and a server's redirect can add
// one.
fn shown(url: &Url) -> String {
    redacted_tracker_url(url.as_str())
}

// How a request that got a status is counted.
fn answered(status: StatusCode) -> WebSeedResult {
    match status.as_u16() {
        200 | 206 => WebSeedResult::Ok,
        300..=399 => WebSeedResult::Redirect,
        503 => WebSeedResult::Unavailable,
        _ => WebSeedResult::Rejected,
    }
}

// How a request that got none is counted.
fn unanswered(error: &anyhow::Error) -> WebSeedResult {
    if error.is::<tokio::time::error::Elapsed>() {
        WebSeedResult::Timeout
    } else {
        WebSeedResult::Failed
    }
}

// libtorrent `aux::is_ok_status`.
fn is_ok_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 200 | 206 | 300..=399)
}

fn retry_after(response: &Reply) -> Option<Duration> {
    wait_seconds(response.headers().get(header::RETRY_AFTER)?.to_str().ok()?)
}

// libtorrent `http_parser::header_duration`: seconds, none unless above 0,
// at most what a `seconds32` holds.
fn wait_seconds(text: &str) -> Option<Duration> {
    let secs = match text.trim().parse::<u64>() {
        Ok(secs) => secs,
        Err(e) if *e.kind() == IntErrorKind::PosOverflow => u64::MAX,
        Err(_) => return None,
    };
    (secs > 0).then(|| Duration::from_secs(secs.min(MAX_RETRY_WAIT_SECS)))
}

/// The body, refused once it passes `cap` bytes.
async fn read_capped(mut response: Reply, cap: usize) -> anyhow::Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > cap - body.len() {
            anyhow::bail!(SeedFault::BodyOverCap { cap });
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

// The range a 206 answers, end exclusive: `bytes first-last/length`.
fn content_range(response: &Reply) -> Option<(u64, u64)> {
    let value = response
        .headers()
        .get(header::CONTENT_RANGE)?
        .to_str()
        .ok()?;
    let (range, _) = value.strip_prefix("bytes ")?.split_once('/')?;
    let (first, last) = range.split_once('-')?;
    let (first, last) = (
        first.trim().parse::<u64>().ok()?,
        last.trim().parse::<u64>().ok()?,
    );
    (last >= first).then_some((first, last + 1))
}

fn content_length(response: &Reply) -> Option<u64> {
    response
        .headers()
        .get(header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

/// Cuts the bytes of a run into its requests' blocks as they arrive. A
/// block part read when the fetch ends is handed back as cut short, with
/// the bytes of it that came over HTTP.
struct Blocks<'a, H> {
    requests: VecDeque<Request>,
    buf: BytesMut,
    // The runs of `buf` made here, as pad files' zeros, by their offsets in
    // it: a run holds one per pad file it spans.
    made: Vec<(usize, usize)>,
    out: mpsc::Sender<Fetched>,
    cut: &'a Mutex<Vec<Cut>>,
    // What the bytes read are charged to: the torrent's download limit and
    // the session's.
    handler: &'a H,
}

impl<H: WebSeedHandler> Blocks<'_, H> {
    // `bytes` of body read off the connection are paid for with the
    // download limits, the torrent's and the session's, before the next
    // read: a web seed is held to them as a peer is (libtorrent
    // `web_peer_connection` is a `peer_connection`, whose
    // `setup_receive` reads within the quota it asks for). Pad files'
    // zeros, made here, cross nothing and are charged nothing. Only the
    // body is charged: the HTTP status line and headers are not, where
    // libtorrent charges every byte off the socket. Ruled to stay so by the
    // operator, 2026-12-15.
    async fn charge(&self, bytes: u64) {
        let mut owed = bytes;
        while owed > 0 {
            let granted = self
                .handler
                .request_bandwidth(crate::limits::Channel::Download, owed)
                .await;
            if granted == 0 {
                return;
            }
            owed = owed.saturating_sub(granted);
        }
    }
}

impl<H> Blocks<'_, H> {
    // The first block begins with `saved`, its part read on a connection
    // before: those bytes are the block's now, and count as moved once,
    // when it is delivered (libtorrent `write_request` hands them on with
    // `incoming_piece_fragment`).
    fn resume(&mut self, mut saved: SavedBlock) {
        saved.waste = None;
        let start = self.buf.len();
        let made = saved.data.len() - saved.moved as usize;
        self.buf.extend_from_slice(&saved.data);
        if made > 0 {
            self.made.push((start, start + made));
        }
    }

    // Bytes that came over HTTP.
    async fn push(&mut self, data: &[u8]) -> anyhow::Result<()> {
        self.buf.extend_from_slice(data);
        self.deliver().await
    }

    // `len` zeros of a pad file, made here.
    async fn push_made(&mut self, len: usize) -> anyhow::Result<()> {
        let start = self.buf.len();
        self.buf.resize(start + len, 0);
        self.made.push((start, start + len));
        self.deliver().await
    }

    async fn deliver(&mut self) -> anyhow::Result<()> {
        while let Some(r) = self.requests.front()
            && self.buf.len() >= r.length as usize
        {
            // Room first, so a block is never held outside `buf` while the
            // fetch waits.
            let permit = self
                .out
                .reserve()
                .await
                .map_err(|_| SeedFault::ConnectionClosed)?;
            let len = r.length as usize;
            let made = take_made(&mut self.made, len);
            let data = self.buf.split_to(len).freeze();
            let request = self.requests.pop_front().context(SeedFault::NoRequest)?;
            #[allow(clippy::cast_possible_truncation)]
            let moved = (len - made) as u32;
            permit.send(Fetched {
                request,
                data,
                moved,
            });
        }
        Ok(())
    }
}

// How many of the first `n` bytes of a buffer whose runs `made` were made
// here are such bytes; those are taken out of `made`, which then counts
// from the `n`th byte.
fn take_made(made: &mut Vec<(usize, usize)>, n: usize) -> usize {
    let mut count = 0;
    made.retain_mut(|(start, end)| {
        count += (*end).min(n).saturating_sub(*start);
        *start = start.saturating_sub(n);
        *end = end.saturating_sub(n);
        end > start
    });
    count
}

impl<H> Drop for Blocks<'_, H> {
    fn drop(&mut self) {
        let Some(r) = self.requests.front().copied() else {
            return;
        };
        // Less than the block: whole blocks are taken as they fill.
        let held = self.buf.len().min(r.length as usize);
        let made = take_made(&mut self.made, held);
        #[allow(clippy::cast_possible_truncation)]
        let received = (held - made) as u32;
        if received > 0 {
            let data = self.buf.split_to(held).freeze();
            self.cut.lock().push(Cut {
                block: PartialBlock {
                    index: r.index,
                    begin: r.begin,
                    len: r.length,
                    received,
                },
                data,
            });
        }
    }
}

#[cfg(test)]
mod tests;

/// Why a fetch from a web seed gave up.
#[derive(Debug, thiserror::Error)]
enum SeedFault {
    /// What was refused at a URL, which is shown without its credentials.
    #[error("{url}: {why}")]
    At { url: String, why: SeedRefusal },
    #[error("SSRF mitigation: {url}: a query to a local address")]
    LocalQuery { url: String },
    #[error("the body is longer than {cap} bytes")]
    BodyOverCap { cap: usize },
    #[error("the connection closed")]
    ConnectionClosed,
    #[error("bug: no request")]
    NoRequest,
    #[error("bug: an empty run")]
    EmptyRun,
    #[error("bug: an answer refused unasked")]
    RefusedUnasked,
    #[error("request past the last piece")]
    PastLastPiece,
}

/// Why a web seed's URL is not asked, or its answer is not taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
enum SeedRefusal {
    #[error("a host the torrent does not reach")]
    Unreached,
    #[error("an internationalized host name")]
    Idna,
    #[error("the name lookup timed out")]
    LookupTimeout,
    #[error("no host")]
    NoHost,
    #[error("the IP filter blocks {addr}")]
    Blocked { addr: IpAddr },
    #[error("no address it may be asked at")]
    NoAddressAllowed,
    #[error("the body is longer than the range")]
    LongBody,
    #[error("the body ended {left} bytes short")]
    ShortBody { left: u64 },
    #[error("{status}")]
    Status { status: StatusCode },
    #[error("{status} names no range")]
    NoRange { status: StatusCode },
    #[error("a local name it may not be asked by")]
    LocalName,
    #[error("{status} without a location")]
    NoLocation { status: StatusCode },
    #[error("more than {MAX_REDIRECTS} redirects")]
    TooManyRedirects,
    #[error("range {start}..{end} answers {from}..{to}")]
    AnotherRange {
        start: u64,
        end: u64,
        from: u64,
        to: u64,
    },
    #[error("the name has no address")]
    NoAddress,
}

impl SeedRefusal {
    fn at(self, url: &Url) -> anyhow::Error {
        SeedFault::At {
            url: shown(url),
            why: self,
        }
        .into()
    }
}
