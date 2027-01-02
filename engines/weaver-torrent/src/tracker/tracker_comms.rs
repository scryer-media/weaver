// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver
//
// Derived from rqbit (https://github.com/ikatson/rqbit), Copyright 2021 Igor Katson,
// licensed under the Apache License 2.0 (see LICENSE-APACHE). Modified by the
// Weaver authors from 2026-10-20 onward.

use std::collections::HashMap;
use std::collections::HashSet;
use std::net::IpAddr;
use std::net::SocketAddr;
use std::net::SocketAddrV4;
use std::net::SocketAddrV6;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;

use anyhow::Context;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::stream::FuturesUnordered;
use parking_lot::Mutex;
use rand::seq::SliceRandom;
use tokio::time::Instant;
use tracing::Instrument;
use tracing::debug;
use tracing::debug_span;
use tracing::trace;
use tracing::trace_span;
use url::Url;

use crate::Identity;
use crate::core::hash_id::{Id20, InfoHashes};
use crate::core::net::{Egress, HttpClients, NamedBy, Resolved, Resolver, is_idna, is_public};
use crate::peer_handle::PeerHandle;
use crate::session_stats::tracker::{AnnounceEvent, TrackerKind, TrackerResult, TrackerStats};
use crate::torrent_state::{RunEnded, TorrentTotals};
use crate::tracker::shape::AnnounceShape;
use crate::tracker::tracker_comms_http;
use crate::tracker::tracker_comms_http::Family;
use crate::tracker::tracker_comms_http::TrackerRequestEvent;
use crate::tracker::tracker_comms_udp;
use crate::tracker::tracker_comms_udp::UdpTrackerClient;
use crate::tracker::{AnnounceTiers, TierRule, Tracker};

mod peer;
mod protocol;
mod schedule;
mod ws;
pub(crate) use peer::TrackerPeer;
pub(crate) use protocol::{
    AnnounceArgs, AnnounceContribution, AnnounceContributions, announces_over, on_i2p,
};
use protocol::{AnnounceAsk, CallerSlot, HttpClientsSlot, TrackerProtocol, Turn};
pub use protocol::{TrackerNet, TrackerProtocols};
pub(crate) use ws::Hub;
#[cfg(test)]
pub(crate) use ws::tests::{handshake as ws_handshake, message as ws_message};

pub struct TrackerComms {
    info_hash: Id20,
    identity: Identity,
    stats: Arc<dyn TorrentStatsProvider>,
    force_tracker_interval: Option<Duration>,
    tx: Sender,
    /// The port peers reach this session on, read when each announce goes
    /// out (see [`announced_port`]). Switched only under the list's lock
    /// (see [`TrackerTask::switch_to`]).
    announce_port: Mutex<ListenPort>,
    /// Where an accepted announce's `external ip` goes.
    vote: ExternalIpVote,
    // The trackers under this hash and what announcing to them has done.
    list: Mutex<TrackerList>,
    // The corrupt and redundant bytes the torrent had counted when each
    // HTTP tracker was last sent `started` over each leg: its announces
    // over that leg report what grew since.
    started_at: Mutex<protocol::StartedAt>,
    status: TrackerStatus,
    // Wakes the announce loop when the list changed under it: trackers
    // replaced or an announce forced.
    poke: tokio::sync::Notify,
    /// Bounds the `stopped` announces this hash sends.
    stopped: StoppedAnnounces,
    /// Hands the task an announce loop for another hash the torrent goes by
    /// (see [`TrackerTask::take_over`]).
    grow: tokio::sync::mpsc::UnboundedSender<Arc<TrackerComms>>,
    /// Where the session counts its announces.
    counts: Arc<TrackerStats>,
    /// The announces waiting for their answers. The run drives them; when
    /// it stops they are left to finish within the stop's bound (see
    /// [`StopOnDrop`]).
    in_flight: Mutex<FuturesUnordered<InFlightAnnounce>>,
    /// Names this hash's run as the one that last wrote every row of the
    /// table (see [`RowIndex::writer`]).
    run: u64,
    /// Held until the run stops (see [`Self::stop`]); whoever takes it
    /// stops the run, once.
    running: Mutex<Option<RunningGuard>>,
}

/// A run id no other run of the process has had.
fn next_run() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// An announce of the run, abortable when its tracker is removed: the
/// tracker it went to and the peers its answer named.
type InFlightAnnounce =
    BoxFuture<'static, Result<(SupportedTracker, Vec<PeerHandle>), futures::future::Aborted>>;

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrackerCommsStatsState {
    #[default]
    None,
    Initializing,
    Paused,
    Live,
}

/// What an announce reports of the torrent (BEP 3). Its byte counts are
/// those since the run began announcing (libtorrent
/// `torrent::start_announcing`); an HTTP announce reports the corrupt and
/// redundant bytes as they grew since that tracker last heard `started`.
#[derive(Default, Clone, Copy, Debug)]
pub struct TrackerCommsStats {
    /// Payload bytes sent to peers since the run began announcing.
    pub uploaded_bytes: u64,
    /// Payload bytes received from peers, less the corrupt and redundant
    /// bytes (see `TorrentTotals::announced_downloaded`).
    pub downloaded_bytes: u64,
    /// Bytes of the pieces downloaded that failed their hash check.
    pub corrupt_bytes: u64,
    /// Bytes of the blocks received and not used: a copy of a block already
    /// had, or one no longer asked of the peer.
    pub redundant_bytes: u64,
    /// Bytes of the whole torrent not yet had, whichever files are selected,
    /// so 0 only for a seed. None while the torrent's size is unknown (a
    /// magnet still resolving its metadata).
    pub left_bytes: Option<u64>,
    /// Every wanted piece is had (libtorrent `torrent::is_finished`): a
    /// seed, or a torrent whose selected files are done.
    pub finished: bool,
    /// The metainfo marks the torrent private.
    pub private: bool,
    pub torrent_state: TrackerCommsStatsState,
    /// The torrent lacked a piece when its current run began, whichever
    /// pieces were wanted then, and is a seed now: its trackers are due at
    /// once (libtorrent `torrent::completed`). Whether one is owed
    /// `completed` (BEP 3) is the torrent's [`crate::Completion`], which
    /// outlasts the run.
    pub completed_during_run: bool,
    /// The encryption the torrent's peer connections are made under, which
    /// an HTTP announce tells the tracker.
    pub encryption: crate::EncryptionPolicy,
}

impl TrackerCommsStats {
    /// The torrent moved `moved` since its run began announcing.
    pub(crate) fn count(&mut self, moved: &TorrentTotals) {
        self.uploaded_bytes = moved.uploaded_bytes;
        self.downloaded_bytes = moved.announced_downloaded();
        self.corrupt_bytes = moved.failed_bytes;
        self.redundant_bytes = moved.redundant_bytes;
    }

    /// The figures are those of the run that ended as `ended`.
    pub(crate) fn of_ended(&mut self, ended: RunEnded) {
        self.count(&ended.moved);
        self.left_bytes = Some(ended.left_bytes);
    }

    /// `left` as announced. An unknown size is announced as one block still
    /// to come, so the announce never reads as a seed's.
    pub fn announced_left(&self) -> u64 {
        const UNKNOWN_LEFT: u64 = 16 * 1024;
        self.left_bytes.unwrap_or(UNKNOWN_LEFT)
    }

    pub fn is_completed(&self) -> bool {
        self.left_bytes == Some(0)
    }
}

pub trait TorrentStatsProvider: Send + Sync {
    fn get(&self) -> TrackerCommsStats;

    /// Additional peer connections the torrent can take now. Only a
    /// WebSocket tracker needs this to size its list of offers.
    fn peers_wanted(&self) -> usize {
        usize::MAX
    }

    /// Whether the torrent takes a peer's offer now. A full torrent does:
    /// the connection may displace one that ranks lower. Only a WebSocket
    /// tracker asks this.
    fn takes_offers(&self) -> bool {
        self.peers_wanted() > 0
    }

    /// Resolves once the torrent is a seed, at once if it already is. Lets
    /// the tracker task send `completed` without waiting out the
    /// announce interval. The default never resolves, so `completed` goes out
    /// with the next regular announce.
    fn wait_until_completed(&self) -> BoxFuture<'_, ()> {
        futures::future::pending().boxed()
    }

    /// What the run that just ended reports with `stopped`, once every
    /// connection of it has closed and counted what it dropped (libtorrent
    /// `torrent::do_pause` disconnects every peer before
    /// `stop_announcing`), counted from where that run began whatever run
    /// begins meanwhile. Asked as the run's announcing stops. The default
    /// reads [`Self::get`] at once.
    fn run_ended(&self) -> BoxFuture<'static, TrackerCommsStats> {
        futures::future::ready(self.get()).boxed()
    }

    /// What the run [`Self::run_ended`] reports on has counted so far, None
    /// in it until its pause has counted that. Asked with it.
    fn ending_counts(&self) -> Option<tokio::sync::watch::Receiver<Option<RunEnded>>> {
        None
    }
}

/// [`TorrentStatsProvider::run_ended`] of the run `stats` is of, asked now
/// and waited for until `until`. A run that outlasts it reports its own
/// counters as they are then, and what it lacked as it was paused.
pub(crate) fn run_ended_by(
    stats: &Arc<dyn TorrentStatsProvider>,
    until: Instant,
) -> BoxFuture<'static, TrackerCommsStats> {
    let counts = stats.ending_counts();
    let ended = stats.run_ended();
    let stats = stats.clone();
    async move {
        if let Ok(ended) = tokio::time::timeout_at(until, ended).await {
            return ended;
        }
        let mut so_far = stats.get();
        // Read after the counters, which wait for a pause under way.
        if let Some(ended) = counts.and_then(|counts| *counts.borrow()) {
            so_far.of_ended(ended);
        }
        so_far
    }
    .boxed()
}

impl TorrentStatsProvider for () {
    fn get(&self) -> TrackerCommsStats {
        Default::default()
    }
}

type Sender = tokio::sync::mpsc::Sender<PeerHandle>;

/// The ports peers reach this session on, one for each address family,
/// None when it accepts no connections. They can change while a torrent
/// runs (a gateway mapping that lands after start), so each announce reads
/// them as it goes out (libtorrent `session_impl::queue_tracker_request`
/// sets `req.listen_port` per request, from the listen socket it goes out
/// of).
pub type ListenPort = tokio::sync::watch::Receiver<ToldPorts>;

/// The port told over each address family.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ToldPorts {
    pub v4: Option<u16>,
    pub v6: Option<u16>,
}

impl ToldPorts {
    /// `port` over both families.
    pub const fn both(port: Option<u16>) -> Self {
        Self { v4: port, v6: port }
    }

    /// The port told over IPv6, or over IPv4.
    pub const fn of(self, ipv6: bool) -> Option<u16> {
        if ipv6 { self.v6 } else { self.v4 }
    }

    /// The port told to `ip`, an IPv4 address written as IPv6 included in
    /// IPv4.
    pub fn to(self, ip: IpAddr) -> Option<u16> {
        self.of(ip.to_canonical().is_ipv6())
    }
}

/// Takes the vote of a tracker that accepted an announce: the address it
/// says we are at (`external ip`), then the tracker's own address, the one
/// the answer came from (libtorrent `torrent::tracker_response` hands both
/// to `session_impl::set_external_address` as `source_tracker`).
pub type ExternalIpVote = Arc<dyn Fn(IpAddr, IpAddr) + Send + Sync>;

/// Why the session may not reach an address. The family is judged first, so
/// a refusal of every address names the last rule any of them met.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Unreachable {
    /// Of a family the session does not connect over (libtorrent
    /// `errors::announce_skipped`).
    Family,
    /// Blocked by the IP filter (libtorrent `errors::banned_by_ip_filter`).
    Filtered,
}

impl std::fmt::Display for Unreachable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Unreachable::Family => "of a family the session does not connect over",
            Unreachable::Filtered => "banned by the IP filter",
        })
    }
}

impl std::error::Error for Unreachable {}

/// No address of a tracker is one it may be asked at, as it came with the
/// torrent (see [`NamedBy::may_ask`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotPublic;

impl std::fmt::Display for NotPublic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("not public")
    }
}

impl std::error::Error for NotPublic {}

/// The addresses the session may reach (the session's `may_reach`): every
/// address a tracker is asked at, on every hop, passes it.
pub type Reachable = Arc<dyn Fn(IpAddr) -> Result<(), Unreachable> + Send + Sync>;

/// The addresses of `found` the session may reach that a tracker
/// `named_by` may be asked at, in the order found; the others are dropped
/// before any is connected to. With none left the tracker is refused for
/// the last rule they met, its naming judged last, and nothing is counted:
/// the failed announce is the record.
pub(crate) fn only_reachable<A>(
    found: Vec<A>,
    ip: impl Fn(&A) -> IpAddr,
    reachable: &Reachable,
    named_by: NamedBy,
) -> anyhow::Result<Vec<A>> {
    let (mut unreachable, mut not_public) = (None, false);
    let kept: Vec<A> = found
        .into_iter()
        .filter(|a| {
            let ip = ip(a);
            match reachable(ip) {
                Err(why) => unreachable = unreachable.max(Some(why)),
                Ok(()) if !named_by.may_announce_to(ip) => not_public = true,
                Ok(()) => return true,
            }
            false
        })
        .collect();
    let why = match (kept.is_empty(), not_public, unreachable) {
        (true, true, _) => anyhow::Error::new(NotPublic),
        (true, false, Some(why)) => anyhow::Error::new(why),
        _ => return Ok(kept),
    };
    Err(why.context("no address of the tracker may be reached"))
}

/// A tracker of a scheme the session announces over, the protocol it is
/// spoken to over, and who named it. A tracker is its URL: the same URL
/// named again is the same tracker.
#[derive(Clone)]
struct SupportedTracker {
    url: Url,
    protocol: Arc<dyn TrackerProtocol>,
    named_by: NamedBy,
    /// The host its URL names when that is a whole I2P destination
    /// ([`Tracker::host`]).
    host: Option<String>,
    not_used: Option<crate::rtc::Unavailable>,
    stands: Stands,
}

/// What a tracker counts for in its tier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stands {
    /// One of the trackers its tier takes one of.
    ForTier,
    /// Announced to whatever the others of its tier do, and they whatever it
    /// does, as a tracker alone in its tier is.
    Alone,
}

impl Stands {
    /// What `tracker` counts for in a tier announced to by `rule`.
    fn under(rule: TierRule, tracker: &Url) -> Self {
        match (rule, protocol::on_i2p(tracker)) {
            (TierRule::EveryI2p, true) => Self::Alone,
            (TierRule::EveryI2p, false) | (TierRule::OnePerTier, _) => Self::ForTier,
        }
    }
}

impl PartialEq for SupportedTracker {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(test)]
        upkeep_tests::COMPARISONS.update(|n| n + 1);
        self.url == other.url
    }
}

impl Eq for SupportedTracker {}

impl std::hash::Hash for SupportedTracker {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.url.hash(state)
    }
}

impl SupportedTracker {
    fn url(&self) -> &Url {
        &self.url
    }

    /// The tracker, spoken to over the protocol `protocols` has for its
    /// scheme; None when it has none. It stands for its tier.
    fn new(
        Tracker {
            url,
            named_by,
            host,
        }: Tracker,
        protocols: &TrackerProtocols,
    ) -> Option<Self> {
        let Some(protocol) = protocols.of(&url) else {
            debug!(
                "unsupported tracker URL: {}",
                redacted_tracker_url(url.as_str())
            );
            return None;
        };
        Some(Self {
            protocol: protocol.clone(),
            not_used: protocols.not_used(&url),
            url,
            named_by,
            host,
            stands: Stands::ForTier,
        })
    }
}

impl std::fmt::Debug for SupportedTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&redacted_tracker_url(self.url().as_str()))
    }
}

/// A tracker as logs and read-only views show it: its scheme, host and
/// port, its URL read by [`tracker_url`]. Its user, path and query, where a
/// private tracker puts the passkey, are left out.
pub fn redacted_tracker_url(url: &str) -> String {
    let Ok(url) = crate::core::net::tracker_url(url) else {
        return "…".to_owned();
    };
    let (scheme, host) = (url.scheme(), url.host_str().unwrap_or_default());
    match url.port_or_known_default() {
        Some(port) => format!("{scheme}://{host}:{port}/…"),
        None => format!("{scheme}://{host}/…"),
    }
}

/// `text` a tracker sent (a failure reason, a warning, a UDP error) with
/// every URL in it shown as [`redacted_tracker_url`] shows one: a tracker
/// that echoes its announce URL echoes the passkey in it. A URL runs from
/// its scheme to the next space, quote or angle bracket.
pub fn redacted_tracker_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find("://") {
        let start = rest[..at]
            .char_indices()
            .rfind(|&(_, c)| !(c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')))
            .map_or(0, |(before, c)| before + c.len_utf8());
        let end = rest[at..]
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>'))
            .map_or(rest.len(), |after| at + after);
        out.push_str(&rest[..start]);
        if start == at {
            // No scheme before it: not a URL, kept as it came.
            out.push_str(&rest[at..end]);
        } else {
            out.push_str(&redacted_tracker_url(&rest[start..end]));
        }
        rest = &rest[end..];
    }
    out.push_str(rest);
    out
}

/// `text` the tracker at `url` sent, as it is kept: read by
/// [`redacted_tracker_text`], and every secret part of `url` it says back
/// bare, as in "unknown passkey …", taken out as well.
pub(crate) fn tracker_words(url: &Url, text: &str) -> String {
    let mut words = redacted_tracker_text(text);
    for part in secret_parts(url) {
        if words.contains(&part) {
            words = words.replace(&part, "…");
        }
    }
    words
}

/// The shortest path segment taken for a secret.
const SECRET_SEGMENT: usize = 8;

/// The shortest user, password or query value taken for a secret. A shorter
/// one is no passkey, and replacing it would cut into the tracker's own
/// words: a `1` out of `retry in 10 minutes`.
const SECRET_VALUE: usize = 4;

/// The path segment that names the announce endpoint, never a secret.
const ANNOUNCE_SEGMENT: &str = "announce";

/// The parts of a tracker's `url` that may be its passkey: its user and
/// password and each query value, one of a pair with no name among them, of
/// [`SECRET_VALUE`] characters or more, and each path segment of
/// [`SECRET_SEGMENT`] characters or more but [`ANNOUNCE_SEGMENT`], as the
/// URL spells it and as it reads decoded. The longest come first, so none
/// is left over from a shorter one inside it.
fn secret_parts(url: &Url) -> Vec<String> {
    let long = |least: usize| move |part: &&str| part.chars().count() >= least;
    let segments = url
        .path()
        .split('/')
        .filter(long(SECRET_SEGMENT))
        .filter(|segment| *segment != ANNOUNCE_SEGMENT);
    let values = url
        .query()
        .into_iter()
        .flat_map(|query| query.split('&'))
        .map(|pair| pair.split_once('=').map_or(pair, |(_, value)| value));
    let mut parts: Vec<String> = [url.username(), url.password().unwrap_or_default()]
        .into_iter()
        .chain(values)
        .filter(long(SECRET_VALUE))
        .chain(segments)
        .flat_map(|part| {
            let decoded = percent_encoding::percent_decode_str(part).decode_utf8_lossy();
            [part.to_owned(), decoded.into_owned()]
        })
        .collect();
    parts.sort_unstable_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    parts.dedup();
    parts
}

/// `e` without the URL an HTTP client error names, which carries the
/// tracker's passkey. Every tracker request's error passes through it
/// before it is logged or kept as the tracker's message.
fn without_url(e: anyhow::Error) -> anyhow::Error {
    match e.downcast::<reqwest::Error>() {
        Ok(e) => e.without_url().into(),
        Err(e) => e,
    }
}

/// The way one announce to a tracker leaves: held to IPv4, held to IPv6, or
/// held to no family, as when a proxy dials the tracker. A tracker hears
/// each as a peer of its own, so each keeps whether it answered `started`
/// (libtorrent keeps one `announce_endpoint` per listen socket, each with
/// its own `start_sent`, torrent.cpp:2993-3035 `refresh_endpoint_list`,
/// 3605-3606, v2.0.15).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Leg {
    V4,
    V6,
    Unbound,
}

impl Leg {
    /// The leg of an HTTP announce held to `family`, or to none.
    fn of_route(family: Option<Family>) -> Self {
        match family {
            Some(Family::V4) => Self::V4,
            Some(Family::V6) => Self::V6,
            None => Self::Unbound,
        }
    }

    /// The leg of a datagram to `addr`.
    fn of_addr(addr: SocketAddr) -> Self {
        Self::of_route(Some(Family::of(addr.ip())))
    }

    const fn bit(self) -> u8 {
        match self {
            Self::V4 => 1,
            Self::V6 => 2,
            Self::Unbound => 4,
        }
    }

    const ALL: [Leg; 3] = [Leg::V4, Leg::V6, Leg::Unbound];
}

/// A set of [`Leg`]s.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Legs(u8);

impl Legs {
    fn has(self, leg: Leg) -> bool {
        self.0 & leg.bit() != 0
    }

    fn add(&mut self, leg: Leg) {
        self.0 |= leg.bit();
    }

    fn any(self) -> bool {
        self.0 != 0
    }

    fn iter(self) -> impl Iterator<Item = Leg> {
        Leg::ALL.into_iter().filter(move |leg| self.has(*leg))
    }
}

impl std::ops::BitOrAssign for Legs {
    fn bitor_assign(&mut self, other: Self) {
        self.0 |= other.0;
    }
}

impl FromIterator<Leg> for Legs {
    fn from_iter<I: IntoIterator<Item = Leg>>(legs: I) -> Self {
        let mut set = Self::default();
        for leg in legs {
            set.add(leg);
        }
        set
    }
}

/// Trackers that answered `started`, each with the legs that answered it.
type StartedTrackers = Vec<(SupportedTracker, Legs)>;

/// The events one announce to a tracker carries, leg by leg (libtorrent
/// picks the event of each endpoint from its own `start_sent`,
/// torrent.cpp:3323-3331, v2.0.15).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Events {
    /// The legs that answered `started`.
    started: Legs,
    /// The event over a leg that answered `started`.
    after_start: Option<TrackerRequestEvent>,
    /// The event over any other leg; None passes that leg over, as
    /// `stopped` passes over a leg that never answered `started`
    /// (torrent.cpp:3279-3282, v2.0.15).
    unstarted: Option<Option<TrackerRequestEvent>>,
}

impl Events {
    /// `stopped`, over the legs of `started` alone.
    fn stopped(started: Legs) -> Self {
        Self {
            started,
            after_start: Some(TrackerRequestEvent::Stopped),
            unstarted: None,
        }
    }

    /// The event over `leg`, or None when it is passed over.
    fn over(&self, leg: Leg) -> Option<Option<TrackerRequestEvent>> {
        match self.started.has(leg) {
            true => Some(self.after_start),
            false => self.unstarted,
        }
    }

    /// Some leg carries an event.
    fn any(&self) -> bool {
        self.after_start.is_some() || self.unstarted.flatten().is_some()
    }

    /// The event the announce is counted under: that of the legs that
    /// answered `started` when there are any, else that of the others.
    fn counted_as(&self) -> AnnounceEvent {
        let event = match self.started.any() {
            true => self.after_start,
            false => self.unstarted.flatten(),
        };
        match event {
            None => AnnounceEvent::Periodic,
            Some(TrackerRequestEvent::Started) => AnnounceEvent::Started,
            Some(TrackerRequestEvent::Completed) => AnnounceEvent::Completed,
            Some(TrackerRequestEvent::Stopped) => AnnounceEvent::Stopped,
            Some(TrackerRequestEvent::Paused) => AnnounceEvent::Paused,
        }
    }
}

/// What a tracker accepted of one announce: the legs it answered `started`
/// over, and whether it answered `completed` over any.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Accepted {
    started: Legs,
    completed: bool,
}

impl Accepted {
    /// `leg` carried `event`, and the tracker accepted it.
    fn take(&mut self, leg: Leg, event: Option<TrackerRequestEvent>) {
        match event {
            Some(TrackerRequestEvent::Started) => self.started.add(leg),
            Some(TrackerRequestEvent::Completed) => self.completed = true,
            Some(TrackerRequestEvent::Stopped | TrackerRequestEvent::Paused) | None => {}
        }
    }
}

/// One tracker as one hash of the torrent announces to it, and how that has
/// gone (libtorrent `announce_infohash`, with the tier of its
/// `announce_entry`). Its intervals and failures are the tracker's, shared
/// by its legs, which announce together.
#[derive(Clone, Debug)]
struct Entry {
    tracker: SupportedTracker,
    tier: usize,
    /// Failures in a row since it last accepted an announce, at most 127.
    fails: u8,
    /// No regular announce goes to it before this.
    next_announce: Instant,
    /// No announce goes to it before this but one owed `completed` (the
    /// tracker's `min interval`).
    min_announce: Instant,
    /// An announce to it is waiting for its answer.
    updating: bool,
    /// Its `started` waits for what an earlier presence of the torrent
    /// still has out to it (see [`TrackerComms::refresh_holds`]): not
    /// ready yet, as an entry waiting for its answer is not, and no failure.
    held: bool,
    /// No UDP socket for this WebSocket tracker. The route wakes the run
    /// on recovery, with the same event still due and no retry timer.
    waiting_udp: bool,
    /// No announce to this I2P tracker can go out: the session has no
    /// destination to announce. The run is woken once it has one, with the
    /// same event still due and no failure counted; until then the next
    /// tracker of its tier is asked.
    uncarried: bool,
    /// The listen ports our last announce to it carried; one that differs
    /// from the current ports is due at once (libtorrent
    /// `session_impl::reopen_listen_sockets` forces every tracker's request
    /// when the listen port changes).
    port: ToldPorts,
    /// The listen ports it was told before the session changed: its news is
    /// one that is neither these nor `port`.
    told_before: Option<ToldPorts>,
    /// The legs over which it answered `started`.
    start_sent: Legs,
    complete_sent: bool,
    /// The torrent became a seed while an announce to it was out, and that
    /// tracker has accepted none since: once it does it is due at once, for
    /// the `completed` it is owed (see [`TrackerList::on_success`]).
    completed_meanwhile: bool,
}

impl Entry {
    fn new(tracker: SupportedTracker, tier: usize, now: Instant) -> Self {
        Self {
            tracker,
            tier,
            fails: 0,
            next_announce: now,
            min_announce: now,
            updating: false,
            held: false,
            waiting_udp: false,
            uncarried: false,
            port: ToldPorts::default(),
            told_before: None,
            start_sent: Legs::default(),
            complete_sent: false,
            completed_meanwhile: false,
        }
    }

    /// A tracker that has not failed since it last answered, or has never
    /// been asked (libtorrent `announce_infohash::is_working`).
    fn is_working(&self) -> bool {
        self.fails == 0
    }

    /// libtorrent `announce_infohash::can_announce`, with no fail limit: due,
    /// past its `min interval` unless it is owed `completed`, and not
    /// waiting for an answer, its own or an earlier presence's (`held`). A
    /// second of slack takes trackers due together.
    fn can_announce(&self, now: Instant, seed: bool, port: ToldPorts) -> bool {
        self.tracker.not_used.is_none()
            && !self.waits()
            && self.ready_at(seed, port) <= schedule::Ready::At(now)
    }

    fn ready_at(&self, seed: bool, port: ToldPorts) -> schedule::Ready {
        // WebSocket announces carry no listen port. A TCP port change
        // must not bypass this tracker's minimum interval or backoff.
        if self.port != port
            && self.told_before != Some(port)
            && self.tracker.protocol.kind() != TrackerKind::WebSocket
        {
            return schedule::Ready::Immediately;
        }
        let at = self.next_announce - Duration::from_secs(1);
        schedule::Ready::At(if seed && !self.complete_sent {
            at
        } else {
            at.max(self.min_announce)
        })
    }

    /// Waiting for an answer, to its own announce or to what an earlier
    /// presence still has out to it, or for a transport to carry one.
    fn waits(&self) -> bool {
        #[cfg(test)]
        upkeep_tests::CHECKS.update(|n| n + 1);
        self.updating || self.held || self.waiting_udp || self.uncarried
    }
}

/// The trackers one hash of a torrent announces to, tier by tier, and what
/// announcing to them has done (libtorrent `tracker_list`).
///
/// One tracker of each tier is announced to, the first in it that works
/// (libtorrent `settings_pack::announce_to_all_tiers` on, as qBittorrent
/// sets it by default, and `announce_to_all_trackers` off). A tracker that
/// fails backs off and moves to the end of its tier, so the next one in the
/// tier is tried at once.
///
/// A public torrent's trackers on I2P stand alone ([`Stands::Alone`]): each
/// is announced to at its own interval and back-off, and the rule above is
/// for the others of its tier. i2psnark announces to every tracker of a
/// torrent that is not private (TrackerClient.java:331-343). A private
/// torrent, and a magnet until its metadata says it is not one, announces to
/// one of each tier on I2P too ([`TierRule`]).
struct TrackerList {
    /// Stable slots until replacement. The schedule owns the tier order.
    entries: Vec<Entry>,
    positions: HashMap<Url, usize>,
    schedule: schedule::Schedule,
    replaced: bool,
    waiting_udp: HashSet<usize>,
    /// The slots of the entries [`Entry::uncarried`].
    uncarried: HashSet<usize>,
    /// Whether a tracker accepted `completed`, the torrent's across its
    /// runs and hashes (libtorrent `torrent::m_complete_sent`).
    completion: crate::Completion,
    /// Trackers forced one at a time, announced to on the next turn when
    /// they may be, whatever the walk would pick (libtorrent
    /// `torrent::announce_tracker_now`).
    forced: indexmap::IndexSet<SupportedTracker>,
    /// The run announces until it stops (libtorrent
    /// `torrent::m_announcing`); after that no tracker is due again.
    announcing: bool,
    /// A route move took the torrent to another session, where these
    /// announces go on: it stops with no `stopped`.
    handed_over: bool,
    /// How the torrent's announces are written.
    shape: &'static AnnounceShape,
    /// A tracker's failures or next announce changed since the list last
    /// wrote every row of the table, other than by an answer written
    /// since: the next write writes every row.
    unpublished: bool,
    /// New holds use an ordered cursor. The last release of an old
    /// hold queues just its slot, without waking unrelated trackers.
    holds_seen: u64,
    released: HashSet<usize>,
}

impl TrackerList {
    /// A tracker named twice is kept where it is first named (libtorrent
    /// `tracker_list::add_tracker`).
    fn new(
        tiers: &[Vec<SupportedTracker>],
        now: Instant,
        shape: &'static AnnounceShape,
        completion: crate::Completion,
    ) -> Self {
        let mut entries: Vec<Entry> = Vec::new();
        let mut named = HashSet::new();
        for (tier, trackers) in tiers.iter().enumerate() {
            for tracker in trackers {
                if !named.insert(tracker) {
                    continue;
                }
                entries.push(Entry::new(tracker.clone(), tier, now));
            }
        }
        Self {
            positions: entries
                .iter()
                .enumerate()
                .map(|(i, e)| (e.tracker.url.clone(), i))
                .collect(),
            schedule: schedule::Schedule::new(&entries),
            replaced: false,
            waiting_udp: HashSet::new(),
            uncarried: HashSet::new(),
            entries,
            completion,
            forced: Default::default(),
            announcing: true,
            handed_over: false,
            shape,
            unpublished: false,
            holds_seen: 0,
            released: HashSet::new(),
        }
    }

    /// The announces go on from a session a route move, or an outage, took
    /// the torrent from. Each tracker that answered `started` there is sent
    /// no other over the legs it answered over, and none is asked before it
    /// would have been there: a session whose ports are now `port` tells
    /// them at its next announce, as every new address. A WebSocket tracker
    /// forgot the torrent with its old socket, so it is asked once its
    /// `min interval` and its back-off are past.
    fn going_on(mut self, going: &crate::identity::GoingOn, port: ToldPorts) -> Self {
        let mut legs: HashMap<&Url, Legs> = HashMap::new();
        for (url, leg) in going.started.keys() {
            legs.entry(url).or_default().add(*leg);
        }
        for entry in &mut self.entries {
            if let Some(legs) = legs.get(&entry.tracker.url) {
                entry.start_sent |= *legs;
            }
            if let Some(waits) = going.waits.get(&entry.tracker.url) {
                let socket = entry.tracker.protocol.kind() == TrackerKind::WebSocket;
                entry.fails = waits.fails;
                entry.min_announce = waits.min_announce;
                entry.next_announce = match socket && waits.fails == 0 {
                    true => waits.min_announce,
                    false => waits.next_announce,
                };
                entry.port = port;
                entry.told_before = Some(waits.told);
            }
        }
        self.reschedule();
        self
    }

    /// What a tracker leaves to the run that goes on elsewhere. The session
    /// ends with its announce out, whose answer never comes: it failed.
    fn waits(&self, entry: &Entry, now: Instant) -> crate::identity::Waits {
        let mut fails = entry.fails;
        let mut next_announce = entry.next_announce;
        if entry.updating {
            fails = fails.saturating_add(1).min(127);
            next_announce = now + entry.tracker.protocol.retry(fails, Duration::ZERO);
        }
        crate::identity::Waits {
            fails,
            next_announce,
            min_announce: entry.min_announce,
            told: entry.port,
        }
    }

    /// The trackers become `tiers`, in the order given, a tracker named
    /// twice kept where first named (libtorrent `tracker_list::replace`). A
    /// tracker kept keeps what announcing to it has done, so it is not sent
    /// `started` again nor let off its back-off; libtorrent starts every
    /// entry afresh. A tracker that is gone is forgotten; those of them that
    /// accepted `started` are returned, with the legs that accepted it.
    // Each tracker is looked up once in sets built for the pass, so a pass
    // costs the trackers named and kept, not their product.
    fn replace(&mut self, tiers: &[Vec<SupportedTracker>], now: Instant) -> StartedTrackers {
        let old_order: Vec<_> = self.schedule.order().collect();
        let old = std::mem::take(&mut self.entries);
        let at = std::mem::take(&mut self.positions);
        let mut old: Vec<Option<Entry>> = old.into_iter().map(Some).collect();
        let mut named = HashSet::new();
        for (tier, trackers) in tiers.iter().enumerate() {
            for tracker in trackers {
                if !named.insert(tracker) {
                    continue;
                }
                let entry = match at.get(&tracker.url).and_then(|&i| old[i].take()) {
                    Some(kept) => Entry {
                        tracker: tracker.clone(),
                        tier,
                        ..kept
                    },
                    None => Entry::new(tracker.clone(), tier, now),
                };
                self.entries.push(entry);
            }
        }
        self.forced.retain(|t| named.contains(t));
        self.reindex();
        self.replaced = true;
        self.holds_seen = 0;
        self.released.clear();
        for (i, entry) in self.entries.iter().enumerate() {
            if entry.held {
                self.released.insert(i);
            }
        }
        old_order
            .into_iter()
            .filter_map(|i| old[i].take())
            .filter(|e| e.start_sent.any())
            .map(|e| (e.tracker, e.start_sent))
            .collect()
    }

    /// Brings the next announce forward to `at` (libtorrent
    /// `trigger_announce`): every tracker, or `tracker` alone, is due a
    /// second after `at`, or once its `min interval` is past unless
    /// `ignore_min_interval`, which lifts it. A tracker named alone is
    /// announced to on its own as soon as it may be (libtorrent
    /// `torrent::force_tracker_request` with an index); the others are
    /// reached by the walk. A tracker waiting for an answer is not asked
    /// twice, and the answer's intervals overwrite the force, which is then
    /// dropped, as libtorrent's `tracker_response` overwrites what
    /// `trigger_announce` wrote. False when there is no such tracker.
    fn force(
        &mut self,
        at: Instant,
        tracker: Option<&SupportedTracker>,
        ignore_min_interval: bool,
    ) -> bool {
        let range = match tracker {
            Some(t) => {
                let Some(i) = self.position(t) else {
                    return false;
                };
                i..i + 1
            }
            None => 0..self.entries.len(),
        };
        let mut found = false;
        for i in range {
            let entry = &mut self.entries[i];
            if entry.tracker.not_used.is_some() {
                continue;
            }
            entry.next_announce = if ignore_min_interval {
                entry.min_announce = at;
                at
            } else {
                at.max(entry.min_announce)
            } + Duration::from_secs(1);
            self.changed(i);
            found = true;
        }
        if found && let Some(t) = tracker {
            self.forced.insert(t.clone());
        }
        found
    }

    fn force_each(
        &mut self,
        at: Instant,
        trackers: &[SupportedTracker],
        ignore_min_interval: bool,
    ) {
        for t in trackers {
            self.force(at, Some(t), ignore_min_interval);
        }
    }

    /// The walk of libtorrent `torrent::announce_with_tracker` with
    /// `announce_to_all_tiers` and not `announce_to_all_trackers`, as
    /// qBittorrent sets them: over the `considered` trackers in list order,
    /// in each tier every failing one that `may_announce`, then the first
    /// working one if it may. The trackers after it in its tier wait; the
    /// next tier is walked the same way. One that stands alone is picked if
    /// it may, and settles no tier.
    fn walk(
        &self,
        considered: impl Fn(&Entry) -> bool,
        may_announce: impl Fn(&Entry) -> bool,
    ) -> Vec<usize> {
        let mut picked = Vec::new();
        // The tier whose working tracker the walk has reached.
        let mut settled = None;
        for i in self.schedule.order() {
            let entry = &self.entries[i];
            let for_tier = match entry.tracker.stands {
                Stands::ForTier => true,
                Stands::Alone => false,
            };
            if !considered(entry) || (for_tier && settled == Some(entry.tier)) {
                continue;
            }
            if may_announce(entry) {
                picked.push(i);
            }
            if for_tier && entry.is_working() && !entry.uncarried {
                settled = Some(entry.tier);
            }
        }
        picked
    }

    /// The regular announces due at `now`, each with its events, marked as
    /// waiting for their answers; `port` is the listen ports they carry.
    fn start_due(
        &mut self,
        now: Instant,
        port: ToldPorts,
        stats: &TrackerCommsStats,
    ) -> Vec<(SupportedTracker, Events)> {
        let seed = stats.completed_during_run || self.owes_completed(stats);
        // A tracker forced alone goes now if it may, else the walk and the
        // timer reach it (libtorrent `torrent::announce_tracker_now`); one
        // waiting for an answer is not asked twice.
        let forced = std::mem::take(&mut self.forced);
        let mut picked: Vec<_> = forced
            .iter()
            .filter_map(|t| self.position(t))
            .filter(|&i| self.entries[i].can_announce(now, seed, port))
            .collect();
        let regular = self
            .schedule
            .due(&self.entries, schedule::Context { seed, port }, now);
        picked.extend(
            regular
                .into_iter()
                .filter(|&i| !forced.contains(&self.entries[i].tracker)),
        );
        picked
            .into_iter()
            .map(|i| {
                let event = self.event(&self.entries[i], stats);
                let entry = &mut self.entries[i];
                entry.updating = true;
                entry.port = port;
                entry.told_before = None;
                let tracker = entry.tracker.clone();
                self.changed(i);
                (tracker, event)
            })
            .collect()
    }

    /// The torrent is a seed and no tracker has accepted `completed` from it
    /// (libtorrent `!m_complete_sent && is_seed()`, torrent.cpp:3327-3329,
    /// v2.0.15): a run that began as a seed after a pause or a move still
    /// owes the `completed` no tracker answered before it.
    fn owes_completed(&self, stats: &TrackerCommsStats) -> bool {
        stats.is_completed() && !self.completion.is_sent()
    }

    /// The events a regular announce to `entry` carries (libtorrent
    /// `torrent::announce_with_tracker`, torrent.cpp:3323-3333, v2.0.15),
    /// over each leg: `started` until that leg accepts one, then
    /// `completed` while the torrent owes one, and `paused` while it has
    /// every piece it wants and is not a seed. A shape that says `paused`
    /// first says it in place of `started` too.
    fn event(&self, entry: &Entry, stats: &TrackerCommsStats) -> Events {
        let paused =
            stats.finished && !stats.is_completed() && entry.tracker.protocol.supports_paused();
        let paused_first = paused && self.shape.paused_first;
        let after_start = if paused_first {
            Some(TrackerRequestEvent::Paused)
        } else if self.owes_completed(stats) && !entry.complete_sent {
            Some(TrackerRequestEvent::Completed)
        } else if paused {
            Some(TrackerRequestEvent::Paused)
        } else {
            None
        };
        let unstarted = match paused_first {
            true => TrackerRequestEvent::Paused,
            false => TrackerRequestEvent::Started,
        };
        Events {
            started: entry.start_sent,
            after_start,
            unstarted: Some(Some(unstarted)),
        }
    }

    /// When the next regular announce may come due, None while every
    /// tracker it could go to waits for an answer (libtorrent
    /// `torrent::update_tracker_timer`). As in the walk, each tier counts up
    /// to its first working tracker, or the one waiting for an answer, and
    /// each tracker that stands alone counts by itself. A
    /// held tracker waits as one waiting for its answer does: its release
    /// wakes the run, no timer. None once the run has stopped announcing.
    fn next_due(&self) -> Option<Instant> {
        if !self.announcing {
            return None;
        }
        self.schedule.next()
    }

    fn position(&self, tracker: &SupportedTracker) -> Option<usize> {
        self.positions.get(&tracker.url).copied()
    }

    fn reindex(&mut self) {
        self.positions = self
            .entries
            .iter()
            .enumerate()
            .map(|(i, e)| (e.tracker.url.clone(), i))
            .collect();
        self.schedule = schedule::Schedule::new(&self.entries);
        self.waiting_udp = self
            .entries
            .iter()
            .enumerate()
            .filter_map(|(i, e)| e.waiting_udp.then_some(i))
            .collect();
        self.uncarried = self
            .entries
            .iter()
            .enumerate()
            .filter_map(|(i, e)| e.uncarried.then_some(i))
            .collect();
    }

    fn reschedule(&mut self) {
        self.schedule
            .rebuild(&self.entries, schedule::Context::default());
    }

    fn changed(&mut self, i: usize) {
        self.schedule.update(&self.entries, i, false);
    }

    /// `tracker` accepted an announce, `accepted` over the legs it says
    /// (libtorrent `torrent::tracker_response`, torrent.cpp:3605-3619,
    /// v2.0.15: `started` marks the endpoint that sent it, `completed` the
    /// whole torrent).
    ///
    /// Departs from libtorrent 2.1.2 where the torrent became a seed while
    /// this announce was out: `tracker_list::completed` (tracker_list.cpp:181)
    /// makes the tracker due at once, but `torrent::tracker_response`
    /// (torrent.cpp:3892) then writes the answer's interval over that, so the
    /// tracker hears `completed` an interval late, or never if the torrent is
    /// removed first. Here a tracker still owed `completed` is due straight
    /// after the answer, once.
    fn on_success(
        &mut self,
        tracker: &SupportedTracker,
        accepted: Accepted,
        now: Instant,
        delay: &ReannounceDelay,
    ) -> Option<usize> {
        let i = self.position(tracker)?;
        let entry = &mut self.entries[i];
        entry.updating = false;
        entry.fails = 0;
        entry.next_announce = now + delay.regular;
        entry.min_announce = now + delay.floor;
        entry.start_sent |= accepted.started;
        if accepted.completed {
            entry.complete_sent = true;
            self.completion.sent();
        }
        let completed_meanwhile = std::mem::take(&mut entry.completed_meanwhile);
        if completed_meanwhile && !self.completion.is_sent() {
            entry.next_announce = now;
            entry.min_announce = now;
        }
        self.changed(i);
        Some(i)
    }

    /// An announce to `tracker` failed: it backs off (libtorrent
    /// `announce_infohash::failed`) and goes to the end of its tier
    /// (`tracker_list::deprioritize_tracker`). Where it now is in the list.
    fn on_failure(
        &mut self,
        tracker: &SupportedTracker,
        now: Instant,
        retry_interval: Duration,
    ) -> Option<usize> {
        let i = self.position(tracker)?;
        let entry = &mut self.entries[i];
        entry.updating = false;
        entry.fails = entry.fails.saturating_add(1).min(127);
        entry.next_announce = now + tracker.protocol.retry(entry.fails, retry_interval);
        self.schedule.update(&self.entries, i, true);
        Some(i)
    }

    /// No announce to `tracker` went out, for want of a destination: it
    /// waits for one, its failures, times and events as they were. Where it
    /// is in the list.
    fn on_uncarried(&mut self, tracker: &SupportedTracker) -> Option<usize> {
        let i = self.position(tracker)?;
        let entry = &mut self.entries[i];
        entry.updating = false;
        entry.uncarried = true;
        self.uncarried.insert(i);
        self.changed(i);
        Some(i)
    }

    /// The session has a destination: the trackers that waited for one are
    /// due as they were.
    fn carried(&mut self) {
        for i in std::mem::take(&mut self.uncarried) {
            self.entries[i].uncarried = false;
            self.changed(i);
        }
        self.unpublished = true;
    }

    /// The torrent became a seed: every tracker not yet told is due at once
    /// (libtorrent `tracker_list::completed`), one waiting for an answer once
    /// it is answered (see [`Self::on_success`]).
    fn completed(&mut self, now: Instant) {
        for entry in self.entries.iter_mut().filter(|e| !e.complete_sent) {
            entry.next_announce = now;
            entry.min_announce = now;
            entry.completed_meanwhile = entry.updating;
        }
        self.schedule
            .rebuild(&self.entries, schedule::Context::default());
        self.unpublished = true;
    }

    /// The failures and next announce the table shows for `entry`, `now`
    /// being `at` on the wall clock.
    fn row_value(&self, entry: &Entry, now: Instant, at: SystemTime) -> (u8, Option<SystemTime>) {
        let asked = entry.start_sent.any() || entry.fails > 0;
        let waits = entry.waiting_udp || entry.uncarried;
        let next = (self.announcing && asked && !waits && entry.tracker.not_used.is_none())
            .then(|| wall(entry.next_announce.max(entry.min_announce), now, at));
        (entry.fails, next)
    }

    /// The run stops announcing (libtorrent `torrent::stop_announcing`): no
    /// tracker is due again, and the trackers owed `stopped` are the walk
    /// over those that accepted `started`, each of them due, less any whose
    /// last announce still waits for its answer
    /// (`announce_infohash::can_announce` with `updating`, as
    /// `torrent::announce_with_tracker` asks it for `stopped` too,
    /// torrent.cpp:3308, v2.0.15). A working tracker passed over still
    /// stands for its tier; every one that stands alone is owed its own. A
    /// run whose announces a route move handed over
    /// owes none: the session it went to announces on. Each tracker owed
    /// one comes with the legs that answered `started`, the only ones it is
    /// sent over (torrent.cpp:3279-3282, v2.0.15).
    ///
    /// The trackers passed over because their announce waits are returned
    /// apart, as [`Stopping::waiting`]: each is owed `stopped` after all if
    /// that announce is cut, as at the session's shutdown, since the
    /// announce that would have told it more never comes. Every tracker
    /// with an announce of any kind waiting is returned as
    /// [`Stopping::out`] too.
    fn stop(&mut self) -> Stopping {
        self.announcing = false;
        let mut stopping = Stopping::default();
        if self.handed_over {
            return stopping;
        }
        // A shared WebSocket stays open for its other members. Every hash
        // registered on it needs an explicit stop, including one with a
        // periodic request in flight. Its urgent queue takes precedence.
        for i in self.schedule.order() {
            let entry = &self.entries[i];
            if !entry.tracker.protocol.stop_each_registration() {
                continue;
            }
            if entry.start_sent.any() {
                stopping
                    .owed
                    .push((entry.tracker.clone(), entry.start_sent));
            } else if entry.updating {
                // The actor may already have accepted the start on the wire,
                // even when the scheduler has yet to collect its answer.
                stopping.pending_starts.push(entry.tracker.url.clone());
            }
        }
        for i in self.walk(|e| e.start_sent.any(), |_| true) {
            let entry = &self.entries[i];
            if entry.tracker.protocol.stop_each_registration() {
                continue;
            }
            let owed = (entry.tracker.clone(), entry.start_sent);
            match entry.updating {
                true => stopping.waiting.push(owed),
                false => stopping.owed.push(owed),
            }
        }
        stopping.out = self
            .entries
            .iter()
            .filter(|e| e.updating)
            .map(|e| e.tracker.clone())
            .collect();
        stopping
    }
}

/// The trackers a run's stop owes `stopped` (see [`TrackerList::stop`]).
#[derive(Debug, Default)]
struct Stopping {
    /// A WebSocket start whose outcome belongs to its original actor.
    pending_starts: Vec<Url>,
    /// Sent `stopped` now.
    owed: StartedTrackers,
    /// Accepted `started`, and their last announce still waits for its
    /// answer: sent `stopped` only if that announce is cut.
    waiting: StartedTrackers,
    /// Every tracker an announce of the run, of any kind, still waits on:
    /// a later presence's `started` to it waits for that announce to end.
    out: Vec<SupportedTracker>,
}

// Owns the announces in flight, so they are dropped, their
// connections with them, as soon as the session shuts down.
// Gives back the trackers of `waiting` they leave owed a
// `stopped`: none unless the shutdown cut them. Each tracker's
// hold goes as its announce ends, the rest with this.
async fn finish_announces(
    mut in_flight: FuturesUnordered<InFlightAnnounce>,
    mut waiting: StartedTrackers,
    mut out_holds: HashMap<Url, Hold>,
    shutting_down: tokio_util::sync::CancellationToken,
    whole: Duration,
) -> StartedTrackers {
    let all = async {
        while let Some(answered) = in_flight.next().await {
            if let Ok((tracker, _)) = answered {
                drop(out_holds.remove(&tracker.url));
            }
        }
    };
    tokio::select! {
        biased;
        () = shutting_down.cancelled() => {
            debug!("the session shut down: the announces in flight are dropped");
            drop(in_flight);
            // Only a cut needs this list. The per-URL holds already record
            // which announces have yet to finish.
            waiting.retain(|(owed, _)| out_holds.contains_key(&owed.url));
            return waiting;
        }
        finished = tokio::time::timeout(whole, all) => {
            if finished.is_err() {
                debug!(
                    ?whole,
                    "an announce in flight at the stop did not finish in time"
                );
            }
        }
    }
    Vec::new()
}

/// Whether the torrent may yet become a seed during this run, so its
/// trackers may yet be owed `completed`. A torrent live and complete
/// without completing during this run was a seed from the start.
fn may_complete(stats: &TrackerCommsStats) -> bool {
    stats.completed_during_run
        || !(stats.torrent_state == TrackerCommsStatsState::Live && stats.is_completed())
}

/// The shortest and longest wait before a failing tracker is tried again
/// (libtorrent `announce_entry.cpp` `tracker_retry_delay_min`,
/// `tracker_retry_delay_max`), in seconds, and how steeply the wait grows
/// between them (`settings_pack::tracker_backoff`, a percentage).
const RETRY_DELAY_MIN: u64 = 5;
const RETRY_DELAY_MAX: u64 = 60 * 60;
const TRACKER_BACKOFF: u64 = 250;

/// How long a tracker waits after its `fails`-th failure in a row
/// (libtorrent `announce_infohash::failed`): 5 s plus 5 s × fails² × 250 %,
/// so 17, 55, 117, 205 … s up to an hour, and never sooner than the
/// `retry_interval` the failed answer gave.
fn retry_delay(fails: u8, retry_interval: Duration) -> Duration {
    let fails = u64::from(fails);
    let backoff = RETRY_DELAY_MIN + fails * fails * RETRY_DELAY_MIN * TRACKER_BACKOFF / 100;
    retry_interval.max(Duration::from_secs(backoff.min(RETRY_DELAY_MAX)))
}

/// No announce was sent: the tracker is on I2P and the session has no
/// destination yet. The tracker did not fail, so no failure is counted and
/// no backoff runs: the announce goes once there is a destination (see
/// [`Entry::uncarried`]). Weaver's own: libtorrent 2.0.15 counts a failure
/// (src/http_tracker_connection.cpp:175-179) and backs off.
#[derive(Debug)]
struct Uncarried;

impl std::fmt::Display for Uncarried {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("waiting for an I2P destination to announce")
    }
}

impl std::error::Error for Uncarried {}

/// An HTTP tracker answered the announce without accepting it: a `failure
/// reason`, or an answer that does not parse. libtorrent tries it again no
/// sooner than the answer's interval, raised to the minimum announce
/// interval (`http_tracker_connection::on_response`, passed on by
/// `tracker_connection::fail_impl`); a transport failure gives none.
#[derive(Debug)]
struct Refused {
    reason: RefusedReason,
    retry_interval: Duration,
}

/// Why an answered announce was not accepted.
#[derive(Debug)]
enum RefusedReason {
    /// The tracker's `failure reason` (libtorrent
    /// `errors::tracker_failure`), in its own words, redacted
    /// ([`tracker_words`]).
    Said(String),
    /// A WebSocket tracker's `failure reason`, read into what it is about.
    Socket(ws::Refusal),
    /// The answer does not parse.
    Unreadable(crate::bencode::DeserializeError),
}

impl RefusedReason {
    /// The tracker gave a `failure reason`, rather than an answer that does
    /// not parse.
    const fn is_failure(&self) -> bool {
        match self {
            Self::Said(_) | Self::Socket(_) => true,
            Self::Unreadable(_) => false,
        }
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.reason {
            RefusedReason::Said(words) => {
                write!(f, "tracker returned failure. Failure reason: {words}")
            }
            RefusedReason::Socket(refusal) => refusal.fmt(f),
            RefusedReason::Unreadable(kind) => {
                write!(f, "error deserializing the tracker's answer: {kind}")
            }
        }
    }
}

impl std::error::Error for Refused {}

impl Refused {
    fn error(reason: RefusedReason, interval: Option<Duration>) -> anyhow::Error {
        let interval = interval.unwrap_or(tracker_comms_http::DEFAULT_INTERVAL);
        anyhow::Error::new(Self {
            reason,
            retry_interval: interval.max(MIN_ANNOUNCE_INTERVAL),
        })
    }

    /// The least wait before the tracker that gave `error` is tried again:
    /// a refusal's interval, else none.
    fn retry_interval(error: &anyhow::Error) -> Duration {
        error
            .downcast_ref::<Self>()
            .map_or(Duration::ZERO, |r| r.retry_interval)
    }
}

/// The answer of the HTTP tracker at `url` to an announce: its accepted
/// response, or why it refused.
fn read_answer<'a>(
    url: &Url,
    bytes: &'a [u8],
) -> anyhow::Result<tracker_comms_http::TrackerResponse<'a>> {
    read_answer_as(url, bytes)
}

/// [`read_answer`], its `peers` read as `P`.
fn read_answer_as<'a, P: serde::Deserialize<'a> + Default>(
    url: &Url,
    bytes: &'a [u8],
) -> anyhow::Result<tracker_comms_http::TrackerResponse<'a, P>> {
    if let Ok((error, _)) =
        crate::bencode::from_bytes_with_rest::<tracker_comms_http::TrackerError>(bytes)
    {
        return Err(Refused::error(
            RefusedReason::Said(tracker_words(url, &error.failure_reason.to_string())),
            error.interval,
        ));
    }
    crate::bencode::from_bytes_with_rest::<tracker_comms_http::TrackerResponse<'a, P>>(bytes)
        .map(|(response, _)| response)
        .map_err(|e| Refused::error(RefusedReason::Unreadable(e.into_kind()), None))
}

/// How long an announce may take from start to finish, whatever
/// the transport (libtorrent `settings_pack::tracker_completion_timeout`,
/// 30 s at src/settings_pack.cpp:229; the bound of an HTTP announce at
/// src/http_tracker_connection.cpp:225-227,251 and of a UDP one at
/// src/udp_tracker_connection.cpp:121-124).
pub(crate) const COMPLETION_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a UDP tracker may take to send each reply (libtorrent
/// `settings_pack::tracker_receive_timeout`, 10 s at
/// src/settings_pack.cpp:230). libtorrent applies it to UDP trackers only
/// (src/udp_tracker_connection.cpp:121-124,168-171): an HTTP announce is
/// bounded by its completion timeout alone.
pub(crate) const RECEIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// How many times over a request to a UDP tracker on I2P may take
/// (libtorrent `http_connection::get`, src/http_connection.cpp:280-282:
/// "quadruple the timeout for i2p destinations"). An HTTP tracker on I2P
/// times each part of its GET as i2psnark does (see
/// [`tracker_comms_http::Phases`]).
const I2P_TIMEOUT_FACTOR: u32 = 4;

/// The `min interval` of a UDP tracker, which sends none (libtorrent
/// `udp_tracker_connection::on_announce_response`).
const UDP_MIN_INTERVAL: Duration = Duration::from_secs(60);

/// The shortest re-announce interval a tracker may ask for, a guard against
/// hammering a misconfigured one (libtorrent
/// `settings_pack::min_announce_interval`).
const MIN_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(300);

/// How long a session's announces may take: how long a UDP tracker may take
/// to send each reply, and how long an announce may take from start to
/// finish.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TrackerTimeouts {
    /// [`RECEIVE_TIMEOUT`] by default; UDP trackers only.
    pub(crate) receive: Duration,
    /// [`COMPLETION_TIMEOUT`] by default.
    pub(crate) completion: Duration,
}

impl Default for TrackerTimeouts {
    fn default() -> Self {
        Self {
            receive: RECEIVE_TIMEOUT,
            completion: COMPLETION_TIMEOUT,
        }
    }
}

/// How long a request to `tracker` may take: `completion`,
/// [`I2P_TIMEOUT_FACTOR`] times over for a tracker on I2P. Each request has
/// its own, counted from when it is sent, so the trackers of a tier asked
/// together fail together only when each has run out its own.
fn completion_timeout(tracker: &Url, completion: Duration) -> Duration {
    match protocol::on_i2p(tracker) {
        true => completion * I2P_TIMEOUT_FACTOR,
        false => completion,
    }
}

/// Runs one request to a tracker, failing it after `timeout`.
async fn within_completion_timeout<T>(
    timeout: Duration,
    request: impl std::future::Future<Output = anyhow::Result<T>>,
) -> anyhow::Result<T> {
    tokio::time::timeout(timeout, request)
        .await
        .map_err(|_| anyhow::Error::new(Unanswered(timeout)))?
}

/// A request to a tracker that was given up after the bound it was given.
#[derive(Debug)]
pub(crate) struct Unanswered(pub(crate) Duration);

impl std::fmt::Display for Unanswered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the tracker did not answer within {:?}", self.0)
    }
}

impl std::error::Error for Unanswered {}

/// What a request to a tracker over `protocol` is counted as having ended
/// in.
fn counted_result<T>(result: &anyhow::Result<T>, protocol: &dyn TrackerProtocol) -> TrackerResult {
    let Err(e) = result else {
        return TrackerResult::Ok;
    };
    for cause in e.chain() {
        if cause.is::<Unanswered>() || cause.is::<tokio::time::error::Elapsed>() {
            return TrackerResult::Timeout;
        }
        if let Some(refused) = cause.downcast_ref::<Refused>() {
            return match refused.reason.is_failure() {
                true => TrackerResult::Refused,
                false => TrackerResult::BadReply,
            };
        }
        if let Some(counted) = protocol.classify(cause) {
            return counted;
        }
        if cause.downcast_ref::<Unreachable>() == Some(&Unreachable::Family) {
            return TrackerResult::Skipped;
        }
    }
    TrackerResult::Error
}

/// How long to wait before the next announce.
#[derive(Debug, PartialEq, Eq)]
struct ReannounceDelay {
    /// No announce other than `stopped` goes out before this (the tracker's
    /// `min interval`).
    floor: Duration,
    /// The regular re-announce delay, never below `floor`.
    regular: Duration,
}

impl ReannounceDelay {
    /// `interval` is the tracker's, raised to [`MIN_ANNOUNCE_INTERVAL`]
    /// (libtorrent `http_tracker_connection::on_response`,
    /// `udp_tracker_connection::on_announce_response`); a `forced` interval
    /// is the session's own and replaces it as given. `floor` is the
    /// tracker's min interval.
    #[cfg(test)]
    fn new(interval: Duration, floor: Duration, forced: Option<Duration>) -> Self {
        Self::for_protocol(interval, floor, forced, MIN_ANNOUNCE_INTERVAL)
    }

    fn for_protocol(
        interval: Duration,
        floor: Duration,
        forced: Option<Duration>,
        minimum: Duration,
    ) -> Self {
        Self {
            floor,
            regular: forced.unwrap_or(interval.max(minimum)).max(floor),
        }
    }
}

/// A successful announce.
struct Announced {
    peers: Vec<TrackerPeer>,
    interval: Duration,
    min_interval: Duration,
    seeders: Option<u32>,
    leechers: Option<u32>,
    downloaded: Option<u32>,
    warning: Option<String>,
    /// Our address as the tracker saw it, and the tracker's address the
    /// answer came from: its vote (see [`ExternalIpVote`]).
    seen_as: Option<(IpAddr, IpAddr)>,
    /// The length of an HTTP answer's body, in bytes.
    body_len: Option<usize>,
    /// The events of it the tracker accepted, leg by leg.
    accepted: Accepted,
}

/// What a tracker answered to an announce it accepted (libtorrent
/// `torrent::tracker_response` keeps these on the announce entry).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AnnounceOk {
    pub interval: Duration,
    /// The least time between two announces: the tracker's, else the
    /// protocol's default.
    pub min_interval: Duration,
    /// Peers with the whole torrent, as the tracker counts them.
    pub seeders: Option<u32>,
    /// Peers still downloading, as the tracker counts them.
    pub leechers: Option<u32>,
    /// Downloads the tracker has seen finish (`downloaded`).
    pub downloaded: Option<u32>,
    /// The peers the answer named, each of its kind.
    pub peers: Vec<AnnouncedPeer>,
    /// The tracker's `warning message` (libtorrent `announce_entry::message`).
    pub warning: Option<String>,
}

/// A peer a tracker's answer named.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AnnouncedPeer {
    /// A peer at an IP address.
    Addr(SocketAddr),
    /// A peer on I2P. Its destination is not given out.
    I2p,
}

impl AnnouncedPeer {
    /// Its address, for one that has one.
    pub fn addr(self) -> Option<SocketAddr> {
        match self {
            Self::Addr(addr) => Some(addr),
            Self::I2p => None,
        }
    }
}

impl From<SocketAddr> for AnnouncedPeer {
    fn from(addr: SocketAddr) -> Self {
        Self::Addr(addr)
    }
}

/// Why an announce was not accepted, as libtorrent tells them apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnnounceErrorKind {
    /// The tracker gave a `failure reason` (libtorrent
    /// `errors::tracker_failure`).
    Refused,
    /// No address of the tracker is of a family the session connects over
    /// (libtorrent `errors::announce_skipped`), one off I2P on a route that
    /// reaches I2P alone, or a WebSocket tracker waiting for a UDP socket on
    /// the route.
    Skipped,
    /// The tracker is on I2P and the route's I2P has no destination yet:
    /// nothing was sent, and it is asked once there is one.
    AwaitsDestination,
    /// The tracker came with the torrent, or was moved to, and no address
    /// of it is public, so it was not asked ([`NotPublic`]).
    NotPublic,
    /// Anything else: no answer, an answer that does not parse, a filtered
    /// address.
    Failed,
    /// The tracker is on I2P and the session's route has no I2P, so it is
    /// never asked (libtorrent `errors::no_i2p_router`).
    NoI2p,
    /// The tracker is on I2P, and the route's router opened no stream to
    /// it, for this cause.
    I2p(weaver_tunnel::i2p::session::Fault),
    /// The tracker is on I2P, and its GET ended short of its answer in
    /// this part, for this cause: a bound ran out, the route below the
    /// router failed, or the answer or its stream did. What the router
    /// answered is [`Self::I2p`].
    I2pGet(weaver_tunnel::i2p::http::I2pGetEnd),
}

impl AnnounceErrorKind {
    /// Whether the tracker failed the announce or cannot be asked, rather
    /// than waits to be asked.
    pub(crate) const fn is_failure(self) -> bool {
        match self {
            Self::AwaitsDestination => false,
            Self::Refused
            | Self::Skipped
            | Self::NotPublic
            | Self::Failed
            | Self::NoI2p
            | Self::I2p(_)
            | Self::I2pGet(_) => true,
        }
    }
}

/// An announce that was not accepted: how it failed, and the error it ended
/// in, whose causes keep their types. Its words are that error's, and the
/// only text of the tracker's own among them is redacted
/// ([`RefusedReason`]). The error is shared, so this copies; two are the same
/// when their kinds and words are.
#[derive(Clone)]
pub struct AnnounceError {
    pub kind: AnnounceErrorKind,
    cause: Arc<anyhow::Error>,
}

impl AnnounceError {
    pub fn new(kind: AnnounceErrorKind, cause: impl Into<anyhow::Error>) -> Self {
        Self {
            kind,
            cause: Arc::new(cause.into()),
        }
    }

    /// The error and each of its causes, as the operator reads them.
    pub fn message(&self) -> String {
        self.to_string()
    }
}

impl std::fmt::Display for AnnounceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:#}", self.cause)
    }
}

// The words alone: what an error holds beside them is not for a log.
impl std::fmt::Debug for AnnounceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnnounceError")
            .field("kind", &self.kind)
            .field("message", &self.message())
            .finish()
    }
}

impl PartialEq for AnnounceError {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind && self.message() == other.message()
    }
}

impl Eq for AnnounceError {}

impl From<anyhow::Error> for AnnounceError {
    fn from(e: anyhow::Error) -> Self {
        Self::new(AnnounceErrorKind::of(&e), e)
    }
}

impl AnnounceErrorKind {
    /// How the announce that ended in `e` failed, read off its causes.
    fn of(e: &anyhow::Error) -> Self {
        let refused = e.chain().find_map(|c| c.downcast_ref::<Refused>());
        let http = e
            .chain()
            .find_map(|c| c.downcast_ref::<weaver_tunnel::i2p::http::HttpFault>());
        let skipped = e.chain().any(|c| {
            c.downcast_ref::<Unreachable>() == Some(&Unreachable::Family)
                || c.is::<crate::core::net::OffI2p>()
        }) || matches!(http, Some(weaver_tunnel::i2p::http::HttpFault::OffI2p));
        let no_i2p = e.chain().any(|c| c.is::<crate::core::net::NoI2p>());
        let uncarried = e.chain().any(|c| c.is::<Uncarried>());
        // The reason may be context on the refusal: read off the error too.
        let not_public = e.is::<NotPublic>() || e.chain().any(|c| c.is::<NotPublic>());
        let udp = e
            .chain()
            .find_map(|c| c.downcast_ref::<crate::i2p::udp::UdpFault>())
            .and_then(crate::i2p::udp::UdpFault::router);
        if let Some(fault) = http
            .and_then(weaver_tunnel::i2p::http::HttpFault::router)
            .or(udp)
        {
            return Self::I2p(fault);
        }
        // The end is context on the fault: read off the error, not its chain.
        if let Some(end) = e.downcast_ref::<weaver_tunnel::i2p::http::I2pGetEnd>() {
            return Self::I2pGet(*end);
        }
        match (refused, skipped) {
            _ if no_i2p => Self::NoI2p,
            _ if uncarried => Self::AwaitsDestination,
            (Some(r), _) if r.reason.is_failure() => Self::Refused,
            (_, true) => Self::Skipped,
            _ if not_public => Self::NotPublic,
            _ => Self::Failed,
        }
    }
}

/// The outcome of the most recent announce to a tracker, `stopped`
/// included.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LastAnnounce {
    /// When the announce finished.
    pub at: SystemTime,
    pub result: Result<AnnounceOk, AnnounceError>,
}

/// Why a tracker is listed but not used by a run.
pub use crate::rtc::Unavailable as TrackerUnused;

/// One tracker of a torrent and how announcing to it is going.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct TrackerAnnounce {
    /// The announce URL.
    pub url: String,
    /// An announce to this tracker is waiting for its answer.
    pub in_flight: bool,
    /// None until the tracker has been announced to.
    pub last: Option<LastAnnounce>,
    /// Failures in a row since it last accepted an announce (libtorrent
    /// `announce_infohash::fails`).
    pub fails: u8,
    /// When it is next due, once an announce to it has ended or one was
    /// forced (libtorrent `announce_infohash::next_announce`); None again
    /// once the run has stopped announcing.
    pub next_announce: Option<SystemTime>,
    /// Why the session never announces to it; None for a tracker it does.
    /// No request or failed announce is recorded merely because a transport
    /// is disabled.
    pub unannounced: Option<Unannounced>,
}

/// Why a tracker the table lists is never announced to, resolved or
/// dialled.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unannounced {
    /// The session speaks no protocol for its URL: a scheme it has none
    /// for, or a tracker on I2P over anything but HTTP or UDP. libtorrent 2.1
    /// keeps such a tracker in the list and fails it with
    /// `errors::unsupported_url_protocol` before any lookup
    /// (udp_tracker_connection.cpp:76-87).
    UnsupportedProtocol,
    /// A WebSocket tracker this run does not use, because WebRTC is not
    /// available to it for this cause.
    Rtc(TrackerUnused),
}

impl Unannounced {
    /// Whether the session speaks no protocol for the tracker, so that it
    /// is listed after the trackers it announces to.
    fn unsupported(self) -> bool {
        match self {
            Self::UnsupportedProtocol => true,
            Self::Rtc(_) => false,
        }
    }
}

impl TrackerAnnounce {
    pub(crate) fn is_websocket(&self) -> bool {
        self.url
            .split_once(':')
            .is_some_and(|(scheme, _)| protocol::websocket(weaver_model::UrlScheme::of(scheme)))
    }
}

impl std::fmt::Debug for TrackerAnnounce {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&redacted_tracker_url(&self.url))
    }
}

struct StatusShared {
    signalling: ws::Credentials,
    announces: tokio::sync::watch::Sender<Vec<TrackerAnnounce>>,
    /// The protocols trackers are spoken to over, by scheme.
    protocols: TrackerProtocols,
    /// What the session counts of its trackers, which the tests read here.
    #[cfg(test)]
    counts: Arc<TrackerStats>,
    /// Whether an announce loop waits with no announce in flight: false from
    /// the top of each of its turns, which reads the torrent, until it waits
    /// again. A test waits for it before it holds what a turn reads.
    #[cfg(test)]
    waiting: tokio::sync::watch::Sender<bool>,
    /// The announce loops of the tracker task, one per hash, while it runs.
    runs: Mutex<Vec<std::sync::Weak<TrackerComms>>>,
    /// Where each tracker's row is. Locked only while the table is, after
    /// it.
    rows: Mutex<RowIndex>,
}

/// The row of each tracker in the table, rebuilt only when the table's
/// trackers are replaced, and the run whose list the rows' failures and
/// next announces show.
#[derive(Debug, Default)]
struct RowIndex {
    /// The first row of each URL.
    at: HashMap<String, usize>,
    /// The run that last wrote every row; none since the trackers were
    /// replaced. While it is the run writing, and its list has changed
    /// since only by answers it wrote, every row but the answered one
    /// already shows what its list holds.
    writer: u64,
}

impl RowIndex {
    fn of(rows: &[TrackerAnnounce]) -> Self {
        let mut at = HashMap::with_capacity(rows.len());
        for (i, row) in rows.iter().enumerate() {
            at.entry(row.url.clone()).or_insert(i);
        }
        Self { at, writer: 0 }
    }
}

/// One entry per tracker of `tiers` that the session can announce to over
/// one of `protocols`, in order, a tracker named twice kept where first
/// named, each standing in its tier as the tiers' rule says.
fn supported_tiers(
    AnnounceTiers { tiers, rule }: AnnounceTiers,
    protocols: &TrackerProtocols,
) -> Vec<Vec<SupportedTracker>> {
    tiers
        .into_iter()
        .map(|urls| {
            urls.into_iter()
                .filter_map(|url| SupportedTracker::new(url, protocols))
                .map(|tracker| SupportedTracker {
                    stands: Stands::under(rule, &tracker.url),
                    ..tracker
                })
                .collect()
        })
        .filter(|tier: &Vec<SupportedTracker>| !tier.is_empty())
        .collect()
}

fn unique<'a>(trackers: impl IntoIterator<Item = &'a SupportedTracker>) -> Vec<SupportedTracker> {
    let mut seen = HashSet::new();
    trackers
        .into_iter()
        .filter(|tracker| seen.insert(*tracker))
        .cloned()
        .collect()
}

/// The table's rows for `trackers`, in their order: a tracker that has a
/// row in `rows` keeps the first of them, and one that has none gets a new
/// row. The rows are looked up in an index built once.
fn replaced_rows(
    rows: &[TrackerAnnounce],
    trackers: &[SupportedTracker],
    unsupported: &[String],
) -> Vec<TrackerAnnounce> {
    let index = RowIndex::of(rows);
    trackers
        .iter()
        .map(|t| {
            let url = t.url().as_str();
            let mut row = match index.at.get(url) {
                Some(&i) => rows[i].clone(),
                None => TrackerAnnounce {
                    url: url.to_owned(),
                    ..Default::default()
                },
            };
            row.unannounced = t.not_used.map(Unannounced::Rtc);
            row
        })
        .chain(unsupported.iter().map(String::as_str).map(unsupported_row))
        .collect()
}

/// The row of a tracker the session never announces to.
fn unsupported_row(url: &str) -> TrackerAnnounce {
    TrackerAnnounce {
        url: url.to_owned(),
        unannounced: Some(Unannounced::UnsupportedProtocol),
        ..Default::default()
    }
}

/// The URLs of `tiers` the session speaks no protocol for, each once, in
/// the order first named. They are listed after the trackers it announces
/// to, and never reach an announce list.
fn unsupported(tiers: &[Vec<Tracker>], protocols: &TrackerProtocols) -> Vec<String> {
    let mut seen = HashSet::new();
    tiers
        .iter()
        .flatten()
        .filter(|t| protocols.of(&t.url).is_none())
        .map(|t| t.url.to_string())
        .filter(|url| seen.insert(url.clone()))
        .collect()
}

/// `instant` on the wall clock.
fn wall(instant: Instant, now: Instant, at: SystemTime) -> SystemTime {
    match instant.checked_duration_since(now) {
        Some(ahead) => at + ahead,
        None => at - now.duration_since(instant),
    }
}

/// The announce table of one [`TrackerComms`]: one entry per tracker it was
/// started with, in the order given, from the start. Clones share the
/// table, which stays readable after the tracker task ends.
#[derive(Clone)]
pub struct TrackerStatus(Arc<StatusShared>);

impl std::fmt::Debug for TrackerStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("TrackerStatus")
            .field(&*self.0.announces.borrow())
            .finish()
    }
}

impl TrackerStatus {
    /// What fires once the WebSocket that holds `hash`'s registration on
    /// `tracker` has ended and its rows have been rescheduled.
    #[cfg(test)]
    pub(crate) fn ws_socket_closed(
        &self,
        hash: crate::core::hash_id::Id20,
        tracker: &Url,
    ) -> Option<tokio_util::sync::CancellationToken> {
        self.0.signalling.socket_closed(hash, tracker)
    }

    pub(crate) fn end_rtc_for_ssl(&self) {
        self.end_rtc(&self.runs(), crate::rtc::Unavailable::Ssl);
    }

    pub(crate) fn end_rtc_for_i2p(&self) {
        self.end_rtc(&self.runs(), crate::rtc::Unavailable::I2p);
    }

    // The hub owns the departure of existing registrations. Keep the
    // accepted legs intact for a handover, but stop scheduling this route.
    fn end_rtc(&self, runs: &[Arc<TrackerComms>], reason: crate::rtc::Unavailable) {
        self.0.signalling.end(runs, reason);
        let reason = self.0.signalling.disabled().unwrap_or(reason);
        for run in runs {
            let mut list = run.list.lock();
            for entry in &mut list.entries {
                if entry.tracker.protocol.kind() == TrackerKind::WebSocket {
                    entry.tracker.not_used = Some(reason);
                    entry.waiting_udp = false;
                }
            }
            list.waiting_udp.clear();
            list.reschedule();
            drop(list);
            run.poke.notify_one();
        }
        self.0.announces.send_if_modified(|rows| {
            let mut changed = false;
            for row in rows {
                if row.is_websocket() {
                    let unused = Some(Unannounced::Rtc(reason));
                    if row.unannounced != unused {
                        row.unannounced = unused;
                        row.next_announce = None;
                        changed = true;
                    }
                }
            }
            changed
        });
    }

    fn tiers(&self, tiers: AnnounceTiers) -> Vec<Vec<SupportedTracker>> {
        let mut tiers = supported_tiers(tiers, &self.0.protocols);
        if let Some(reason) = self.0.signalling.disabled() {
            for tracker in tiers.iter_mut().flatten() {
                if tracker.protocol.kind() == TrackerKind::WebSocket {
                    tracker.not_used = Some(reason);
                }
            }
        }
        tiers
    }

    fn new<'a>(
        trackers: impl IntoIterator<Item = &'a SupportedTracker>,
        unsupported: &[String],
        protocols: TrackerProtocols,
        counts: Arc<TrackerStats>,
    ) -> Self {
        let announces: Vec<TrackerAnnounce> = unique(trackers)
            .iter()
            .map(|t| TrackerAnnounce {
                url: t.url().to_string(),
                unannounced: t.not_used.map(Unannounced::Rtc),
                ..Default::default()
            })
            .chain(unsupported.iter().map(String::as_str).map(unsupported_row))
            .collect();
        #[cfg(not(test))]
        let _ = counts;
        let rows = Mutex::new(RowIndex::of(&announces));
        Self(Arc::new(StatusShared {
            signalling: Default::default(),
            rows,
            announces: tokio::sync::watch::channel(announces).0,
            protocols,
            #[cfg(test)]
            counts,
            #[cfg(test)]
            waiting: tokio::sync::watch::channel(false).0,
            runs: Default::default(),
        }))
    }

    /// What the session has counted of its trackers.
    #[cfg(test)]
    fn counted(&self) -> crate::session_stats::tracker::TrackerSnapshot {
        self.0.counts.snapshot()
    }

    /// A route move takes the torrent to another session, where its
    /// announces go on. Only WebSocket registrations leave the old route.
    /// The trackers that answered each hash's `started`, leg by leg, and
    /// when each may be asked again, are kept in `announcing` for `peer_id`,
    /// whose announces counted from `from`. Nothing is handed over when no hash
    /// announces any more, or when the torrent was stopped since `leave`.
    pub(crate) fn hand_over(
        &self,
        announcing: &crate::identity::Announcing,
        leave: crate::identity::Leave,
        peer_id: Id20,
        from: crate::TorrentTotals,
    ) -> bool {
        let runs = self.runs();
        let handed = announcing.hand_over(leave, peer_id, from, || Self::take_going(&runs));
        if handed {
            self.end_rtc(&runs, crate::rtc::Unavailable::Moved);
        }
        handed
    }

    // The announces of `runs` end here, to go on elsewhere: what each hash's
    // trackers answered and when each may be asked again, or None when no
    // hash announces any more.
    fn take_going(runs: &[Arc<TrackerComms>]) -> Option<crate::identity::Going> {
        let mut going = crate::identity::Going::default();
        let now = Instant::now();
        let mut announcing = false;
        for comms in runs {
            let mut list = comms.list.lock();
            if !list.announcing {
                continue;
            }
            announcing = true;
            list.handed_over = true;
            let started_at = comms.started_at.lock();
            for entry in &list.entries {
                going.waits.insert(
                    (comms.info_hash, entry.tracker.url.clone()),
                    list.waits(entry, now),
                );
                for leg in entry.start_sent.iter() {
                    let url = entry.tracker.url.clone();
                    let at = started_at
                        .get(&(url.clone(), leg))
                        .copied()
                        .unwrap_or_default();
                    going.started.insert((comms.info_hash, url, leg), at);
                }
            }
        }
        announcing.then_some(going)
    }

    /// Every hash's run stops announcing now (see [`TrackerComms::stop`]),
    /// as the torrent pauses, is checked again or is removed: libtorrent
    /// `torrent::do_pause` calls `stop_announcing` before it returns
    /// (torrent.cpp:9921, v2.0.15). So the holds a `stopped` makes are in
    /// place before any later start of the torrent, however late the run's
    /// task ends. A run that a route move handed over sends nothing. Outside
    /// a runtime the runs stop as their task ends, as before.
    pub(crate) fn stop(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        for comms in self.runs() {
            comms.stop();
        }
    }

    /// The trackers become `tiers`, each with who named it: the table lists
    /// them in order, a tracker kept keeping its row, and a
    /// running task announces to them from now on. An announce waiting on a
    /// tracker that is gone is abandoned.
    pub fn replace(&self, tiers: AnnounceTiers) {
        let unsupported = unsupported(&tiers.tiers, &self.0.protocols);
        self.replace_tiers(&self.tiers(tiers), &unsupported);
    }

    /// [`Self::replace`], made only when `tiers` name other trackers than
    /// the task holds, or one in another tier, by someone else or
    /// under another rule: a list
    /// that holds them already keeps its shuffled order. For a run begun
    /// with the trackers as they stood when its task was made, which an edit
    /// since may have changed.
    pub(crate) fn catch_up(&self, tiers: AnnounceTiers) {
        let unsupported = unsupported(&tiers.tiers, &self.0.protocols);
        let tiers = self.tiers(tiers);
        let mut wanted = HashMap::new();
        for (tier, trackers) in tiers.iter().enumerate() {
            for tracker in trackers {
                wanted
                    .entry(tracker.url())
                    .or_insert((tier, tracker.named_by, tracker.stands));
            }
        }
        let held = self.runs().iter().all(|comms| {
            let list = comms.list.lock();
            list.entries.len() == wanted.len()
                && list.entries.iter().all(|e| {
                    wanted.get(e.tracker.url())
                        == Some(&(e.tier, e.tracker.named_by, e.tracker.stands))
                })
        });
        let listed = self
            .0
            .announces
            .borrow()
            .iter()
            .filter(|row| row.unannounced.is_some_and(Unannounced::unsupported))
            .map(|row| &row.url)
            .eq(&unsupported);
        if !held || !listed {
            self.replace_tiers(&tiers, &unsupported);
        }
    }

    /// [`Self::replace`], with each running hash and the trackers gone from
    /// it that accepted `started`, with the legs that accepted it.
    fn replace_tiers(
        &self,
        tiers: &[Vec<SupportedTracker>],
        unsupported: &[String],
    ) -> Vec<(Arc<TrackerComms>, StartedTrackers)> {
        let trackers = unique(tiers.iter().flatten());
        self.0.signalling.replace(&trackers, self.0.protocols.rtc());
        self.0.announces.send_modify(|announces| {
            *announces = replaced_rows(announces, &trackers, unsupported);
            *self.0.rows.lock() = RowIndex::of(announces);
        });
        self.runs()
            .into_iter()
            .map(|comms| {
                let gone = comms.list.lock().replace(tiers, Instant::now());
                comms.publish(Instant::now(), SystemTime::now());
                comms.poke.notify_one();
                (comms, gone)
            })
            .collect()
    }

    /// [`Self::reannounce`] to each of `trackers` alone, in their order, with
    /// one pass over each table and one publish: what calling it for each
    /// in turn does. Those that are not the torrent's are passed over.
    pub fn reannounce_each(&self, after: Duration, trackers: &[Url], ignore_min_interval: bool) {
        let protocols = &self.0.protocols;
        let known: HashSet<String> = self
            .0
            .announces
            .borrow()
            .iter()
            .filter(|a| a.unannounced.is_none())
            .map(|a| a.url.clone())
            .collect();
        let trackers: Vec<SupportedTracker> = trackers
            .iter()
            .filter_map(|url| SupportedTracker::new(Tracker::torrent(url.clone()), protocols))
            .filter(|t| known.contains(t.url().as_str()))
            .collect();
        if trackers.is_empty() {
            return;
        }
        for comms in self.runs() {
            let at = Instant::now() + after;
            comms
                .list
                .lock()
                .force_each(at, &trackers, ignore_min_interval);
            comms.publish(Instant::now(), SystemTime::now());
            comms.poke.notify_one();
        }
    }

    /// Brings the next announce forward to `after` from now, to every
    /// tracker or to `tracker` alone (libtorrent
    /// `torrent_handle::force_reannounce`, `torrent::force_tracker_request`
    /// and `force_tracker_request_url`). `ignore_min_interval` lifts the
    /// trackers' `min interval`. An announce already waiting for its answer
    /// is not sent again. Nothing happens unless the task runs (libtorrent
    /// returns while the torrent is paused). False when `tracker` is not
    /// one of the torrent's.
    pub fn reannounce(
        &self,
        after: Duration,
        tracker: Option<&Url>,
        ignore_min_interval: bool,
    ) -> bool {
        // A tracker is its URL, whoever named it.
        let protocols = &self.0.protocols;
        let tracker = match tracker
            .map(|url| SupportedTracker::new(Tracker::torrent(url.clone()), protocols))
        {
            Some(None) => return false,
            Some(Some(t)) => Some(t),
            None => None,
        };
        let known = tracker.as_ref().is_none_or(|t| {
            let url = t.url().as_str();
            self.0
                .announces
                .borrow()
                .iter()
                .any(|a| a.url == url && a.unannounced.is_none())
        });
        if known {
            for comms in self.runs() {
                let at = Instant::now() + after;
                comms
                    .list
                    .lock()
                    .force(at, tracker.as_ref(), ignore_min_interval);
                comms.publish(Instant::now(), SystemTime::now());
                comms.poke.notify_one();
            }
        }
        known
    }

    /// The table of a run that follows `before`'s: each tracker both list
    /// keeps the last answer `before` had from it, until this run has one
    /// of its own. A resumed torrent's
    /// trackers read as they last answered while `started` is on its way.
    pub(crate) fn follow(&self, before: &TrackerStatus) {
        let mut previous: HashMap<_, _> = before
            .announces()
            .into_iter()
            .filter_map(|row| Some((row.url, row.last?)))
            .collect();
        self.0.announces.send_if_modified(|rows| {
            let mut modified = false;
            for row in rows
                .iter_mut()
                .filter(|row| row.last.is_none() && row.unannounced.is_none())
            {
                if let Some(last) = previous.remove(&row.url) {
                    row.last = Some(last);
                    modified = true;
                }
            }
            modified
        });
    }

    /// No announce under any hash waits for its answer. A row of the table
    /// is a tracker's under every hash, so this reads each hash's list.
    #[cfg(test)]
    pub(crate) fn none_in_flight(&self) -> bool {
        self.runs()
            .iter()
            .all(|comms| comms.list.lock().entries.iter().all(|e| !e.updating))
    }

    fn runs(&self) -> Vec<Arc<TrackerComms>> {
        let mut runs = self.0.runs.lock();
        runs.retain(|run| run.strong_count() > 0);
        runs.iter().filter_map(std::sync::Weak::upgrade).collect()
    }

    /// A snapshot of the table.
    pub fn announces(&self) -> Vec<TrackerAnnounce> {
        self.0.announces.borrow().clone()
    }

    /// Resolves once an announce loop waits with no announce in flight.
    #[cfg(test)]
    pub(crate) async fn loop_waits(&self) {
        let mut waiting = self.0.waiting.subscribe();
        let _ = waiting.wait_for(|waits| *waits).await;
    }

    /// Sees every change to the table.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<Vec<TrackerAnnounce>> {
        self.0.announces.subscribe()
    }

    /// Marks an announce to `tracker` as sent; the returned guard records how
    /// it ended.
    fn begin(&self, tracker: &SupportedTracker) -> InFlight<'_> {
        let url = tracker.url().to_string();
        self.0.announces.send_modify(|announces| {
            if let Some(&i) = self.0.rows.lock().at.get(&url) {
                announces[i].in_flight = true;
            }
        });
        InFlight {
            status: self,
            url,
            ended: false,
        }
    }
}

/// An announce waiting for its answer. One that ends is written to the
/// table by [`TrackerComms::publish_ended`], in the same write as the
/// tracker's failures; dropping it before then ends the announce with no
/// outcome (the tracker task was dropped, or the tracker removed).
struct InFlight<'a> {
    status: &'a TrackerStatus,
    url: String,
    ended: bool,
}

impl InFlight<'_> {
    /// The table already shows how the announce ended.
    fn ended(mut self) {
        self.ended = true;
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if self.ended {
            return;
        }
        self.status.0.announces.send_modify(|announces| {
            let row = self.status.0.rows.lock().at.get(&self.url).copied();
            if let Some(a) = row.map(|i| &mut announces[i]) {
                a.in_flight = false;
            }
        });
    }
}

/// A started tracker task: the peers it finds, and its announce table.
pub struct TrackerTask {
    /// Dropping it ends the task and sends `stopped`.
    pub(crate) peers: BoxStream<'static, PeerHandle>,
    pub status: TrackerStatus,
}

impl TrackerTask {
    /// The task, taken over by the run that follows the one that started it
    /// (a magnet's metadata fetch, then its download): it announces to
    /// `tiers` under every one of `info_hashes` from now on, and keeps what the trackers heard from it,
    /// `started`, their intervals and their tracker ids, so they hear one
    /// torrent. A tracker the run leaves out that accepted `started` is sent
    /// `stopped`, as dropping the task would send it. A hash the task did
    /// not announce under is announced under from now on, as one more hash
    /// of the same torrent. A task that announced under none of
    /// `info_hashes` was another torrent's: it is dropped, which sends
    /// `stopped`, and `None` is returned.
    pub(crate) fn take_over(self, info_hashes: InfoHashes, tiers: AnnounceTiers) -> Option<Self> {
        let runs = self.status.runs();
        if !runs
            .iter()
            .any(|comms| info_hashes.answers_to(comms.info_hash))
        {
            return None;
        }
        let unsupported = unsupported(&tiers.tiers, &self.status.0.protocols);
        let tiers = self.status.tiers(tiers);
        for (comms, gone) in self.status.replace_tiers(&tiers, &unsupported) {
            comms.send_stopped(
                Stopping {
                    owed: gone,
                    ..Default::default()
                },
                FuturesUnordered::new(),
                comms.stopped.register(),
            );
        }
        if let Some(first) = runs.first() {
            for info_hash in info_hashes.ids20() {
                if runs.iter().all(|comms| comms.info_hash != info_hash) {
                    first.grow(info_hash, &tiers);
                }
            }
        }
        Some(self)
    }

    /// Its HTTP announces on I2P open their streams for `caller` from the
    /// next one on: the torrent's own once it runs under its id.
    pub(crate) fn switch_caller(&self, caller: weaver_tunnel::i2p::session::Caller) {
        self.status.0.protocols.switch_i2p_caller(caller);
    }

    /// From now on the task's HTTP trackers are asked over `http_clients`,
    /// and its announces carry the ports `port` holds, as an SSL torrent's
    /// own task would: a magnet's fetch, taken over by the SSL torrent it
    /// turned out to be. WebSocket registrations stop. The next HTTP announce
    /// carries the new port (libtorrent sets `m_ssl_torrent` as the
    /// metadata arrives, torrent.cpp:1999-2008, and each later announce
    /// reads it, torrent.cpp:3471, v2.0.15).
    pub(crate) fn switch_to(&self, http_clients: Arc<dyn HttpClients>, port: ListenPort) {
        self.status.end_rtc_for_ssl();
        self.status.0.protocols.switch_http_clients(http_clients);
        for comms in self.status.runs() {
            comms.switch_port(port.clone());
        }
    }
}

/// The HTTP announces that may be out at once, across every torrent
/// (libtorrent `settings_pack::max_concurrent_http_announces`,
/// settings_pack.cpp:388).
pub const MAX_CONCURRENT_HTTP_ANNOUNCES: usize = 50;

/// Holds the HTTP announces out at once to a limit, across every torrent
/// that shares it. An announce past the limit waits its turn: one that
/// carries an event (`started`, `completed`, `stopped`) ahead of every
/// plain re-announce, each kind in the order it came (libtorrent
/// `tracker_manager::queue_request` and `remove_request`,
/// tracker_manager.cpp:237-263 and 300-325, puts a high priority request
/// at the front of its one queue). The wait is not part of the announce's
/// own time limit, as libtorrent starts a queued request's timer only when
/// it is started.
///
/// Clones share their state: create one per session, or one for every
/// session that shares limits.
#[derive(Clone)]
pub struct HttpAnnounces(Arc<Mutex<HttpQueue>>);

type Waiter = tokio::sync::oneshot::Sender<HttpAnnounceSlot>;

struct HttpQueue {
    limit: usize,
    out: usize,
    events: std::collections::VecDeque<Waiter>,
    plain: std::collections::VecDeque<Waiter>,
}

impl Default for HttpAnnounces {
    fn default() -> Self {
        Self::new(MAX_CONCURRENT_HTTP_ANNOUNCES)
    }
}

impl HttpAnnounces {
    /// At most `limit` HTTP announces out at once, at least one.
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(Mutex::new(HttpQueue {
            limit: limit.max(1),
            out: 0,
            events: Default::default(),
            plain: Default::default(),
        })))
    }

    /// A turn to announce, held until dropped; `event` puts the wait ahead
    /// of every plain re-announce's.
    async fn take(&self, event: bool) -> HttpAnnounceSlot {
        let rx = {
            let mut queue = self.0.lock();
            if queue.out < queue.limit {
                queue.out += 1;
                return HttpAnnounceSlot(Some(self.clone()));
            }
            let (tx, rx) = tokio::sync::oneshot::channel();
            match event {
                true => queue.events.push_back(tx),
                false => queue.plain.push_back(tx),
            }
            rx
        };
        // A waiter's sender stays queued until a turn is sent through it,
        // and the queue lives in `self`.
        rx.await.expect("the queue hands every waiter a turn")
    }

    /// A turn given back: handed to the first waiter still waiting, or
    /// counted free.
    fn give_back(&self) {
        let mut queue = self.0.lock();
        let queue = &mut *queue;
        while let Some(next) = queue.events.pop_front().or_else(|| queue.plain.pop_front()) {
            match next.send(HttpAnnounceSlot(Some(self.clone()))) {
                Ok(()) => return,
                // A waiter that gave up dropped its receiver: the turn comes
                // back unspent and goes to the next.
                Err(mut unspent) => unspent.0 = None,
            }
        }
        queue.out -= 1;
    }

    #[cfg(test)]
    fn out(&self) -> usize {
        self.0.lock().out
    }
}

/// One HTTP announce's turn, handed on once dropped. A turn sent to a
/// waiter that goes away before taking it is dropped with it, so handed on
/// too.
struct HttpAnnounceSlot(Option<HttpAnnounces>);

impl Drop for HttpAnnounceSlot {
    fn drop(&mut self) {
        if let Some(announces) = self.0.take() {
            announces.give_back();
        }
    }
}

/// Bounds the `stopped` announce (BEP 3) a tracker task sends when its peer
/// stream is dropped, and lets a shutdown wait for those announces.
///
/// Clones share their state: create one per session and hand a clone to every
/// [`TrackerComms::start_with_tiers`] call.
#[derive(Clone)]
pub struct StoppedAnnounces {
    timeout: Duration,
    // How long a `stopped` announce waits for its run's connections to
    // close and count what they cut, before its own `timeout` starts.
    run_end: Duration,
    // Set once the address these announces would leave from may no longer
    // carry them: from then on they take no time, so none is sent.
    withheld: tokio_util::sync::CancellationToken,
    // Cancelled once the session that shares these settings shuts down:
    // from then on an announce still waiting for its answer when its run
    // stops is dropped, not waited for.
    shutting_down: tokio_util::sync::CancellationToken,
    running: Arc<tokio::sync::watch::Sender<usize>>,
    // What the runs that stopped still have out to each tracker, as the
    // tracker knows the peer: a later presence's `started` there waits.
    outstanding: Arc<Mutex<Outstanding>>,
}

/// A torrent as a tracker tells its peers apart: the hash it announces
/// under and its key. The key is what a tracker keeps a peer by when its
/// peer id or address changes, so a presence under another client's peer id
/// but the same key is the same peer to it. An identity drawn afresh draws
/// both.
type PeerOf = (Id20, u32);

/// The announces stopped runs still have out, by peer, then by tracker as
/// announced to. An entry lives while a [`Hold`] on it does, at most the
/// stop's bound, so nothing accumulates.
#[derive(Default)]
struct Outstanding {
    by_peer: HashMap<PeerOf, HashMap<Url, Out>>,
    // Retain only live registrations, ordered by first hold.
    serial: u64,
    active: HashMap<PeerOf, std::collections::BTreeMap<u64, Url>>,
    /// Bumped at each change, and at each turn of a run that holds or
    /// is held, for the tests to wait on.
    #[cfg(test)]
    seen: tokio::sync::watch::Sender<u64>,
    /// The turns of runs that hold or are held.
    #[cfg(test)]
    turns: u64,
}

/// The announces out to one tracker for one peer, and the runs whose
/// `started` waits for them.
#[derive(Default)]
struct Out {
    holds: usize,
    serial: u64,
    waiting: HashMap<u64, std::sync::Weak<TrackerComms>>,
}

impl Outstanding {
    /// Whether `tracker` has an announce out for `peer`; if so, `run` is
    /// woken once it has none.
    fn wait(&mut self, peer: PeerOf, tracker: &Url, run: &Arc<TrackerComms>) -> bool {
        let Some(out) = self
            .by_peer
            .get_mut(&peer)
            .and_then(|by| by.get_mut(tracker))
        else {
            return false;
        };
        if out.waiting.insert(run.run, Arc::downgrade(run)).is_none() {
            self.changed();
        }
        true
    }

    #[cfg(test)]
    fn changed(&self) {
        self.seen.send_modify(|seen| *seen += 1);
    }

    #[cfg(not(test))]
    fn changed(&self) {}
}

/// One announce a stopped run has out to a tracker: dropping it, however
/// the announce ended, wakes the runs waiting on the tracker once it has
/// none left out.
struct Hold {
    outstanding: Arc<Mutex<Outstanding>>,
    peer: PeerOf,
    tracker: Url,
}

impl Drop for Hold {
    fn drop(&mut self) {
        let woken = {
            let mut outstanding = self.outstanding.lock();
            let Some(by) = outstanding.by_peer.get_mut(&self.peer) else {
                return;
            };
            let Some(out) = by.get_mut(&self.tracker) else {
                return;
            };
            out.holds -= 1;
            if out.holds > 0 {
                return;
            }
            let Some(out) = by.remove(&self.tracker) else {
                return;
            };
            let woken = out.waiting.into_values();
            if by.is_empty() {
                outstanding.by_peer.remove(&self.peer);
            }
            if let Some(active) = outstanding.active.get_mut(&self.peer) {
                active.remove(&out.serial);
                if active.is_empty() {
                    outstanding.active.remove(&self.peer);
                }
            }
            outstanding.changed();
            woken
        };
        // Never acquire a run lock under the outstanding lock.
        for run in woken {
            if let Some(run) = run.upgrade() {
                let mut list = run.list.lock();
                if let Some(&i) = list.positions.get(&self.tracker) {
                    list.released.insert(i);
                }
                drop(list);
                run.poke.notify_one();
            }
        }
    }
}

impl Default for StoppedAnnounces {
    fn default() -> Self {
        Self::new(Self::DEFAULT_TIMEOUT)
    }
}

impl StoppedAnnounces {
    /// How long a `stopped` announce may take by default (libtorrent
    /// `settings_pack::stop_tracker_timeout`).
    pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

    /// How long a `stopped` announce waits by default for its run's
    /// connections to close. They close as soon as the run is cancelled;
    /// this only bounds one that does not, and the announce then goes with
    /// the counters as they are and its own bound whole.
    pub const RUN_END_TIMEOUT: Duration = Duration::from_secs(2);

    /// `timeout` bounds each `stopped` announce; zero sends none.
    pub fn new(timeout: Duration) -> Self {
        Self {
            timeout,
            run_end: Self::RUN_END_TIMEOUT,
            withheld: Default::default(),
            shutting_down: Default::default(),
            running: Arc::new(tokio::sync::watch::channel(0).0),
            outstanding: Default::default(),
        }
    }

    /// The bound on each `stopped` announce; zero once withheld.
    pub fn timeout(&self) -> Duration {
        if self.withheld.is_cancelled() {
            return Duration::ZERO;
        }
        self.timeout
    }

    /// `run_end` bounds the wait for a run's connections to close before
    /// its `stopped` announce, apart from the announce's own bound.
    pub fn run_end_within(mut self, run_end: Duration) -> Self {
        self.run_end = run_end;
        self
    }

    /// The bound on the wait for a run's connections to close.
    pub(crate) fn run_end(&self) -> Duration {
        self.run_end
    }

    /// The most a `stopped` announce takes from its run's end: the wait for
    /// the run's connections, then the announce; zero once withheld.
    pub fn whole(&self) -> Duration {
        match self.timeout() {
            Duration::ZERO => Duration::ZERO,
            timeout => self.run_end + timeout,
        }
    }

    /// Sends no `stopped` announce from now on, through any clone.
    pub fn withhold(&self) {
        self.withheld.cancel();
    }

    /// The session is shutting down, through any clone: every announce
    /// still waiting for its answer when its run stops, or already left to
    /// finish by a run that stopped before, is dropped at once. The
    /// `stopped` announces still go, within their bound. libtorrent's
    /// `tracker_manager::abort_all_requests` at `session_impl::abort` cuts
    /// every request but a `stopped` (tracker_manager.cpp:520-527).
    pub fn shut_down(&self) {
        self.shutting_down.cancel();
    }

    fn is_shutting_down(&self) -> bool {
        self.shutting_down.is_cancelled()
    }

    /// Resolves once every tracker task started with these settings has ended
    /// and its `stopped` announce has finished or timed out.
    pub async fn wait_idle(&self) {
        let mut rx = self.running.subscribe();
        // The sender lives in `self`, so this can't fail.
        let _ = rx.wait_for(|running| *running == 0).await;
    }

    fn register(&self) -> RunningGuard {
        self.running.send_modify(|r| *r += 1);
        RunningGuard(self.running.clone())
    }

    /// One announce out to `tracker` for `peer`, until the hold is dropped.
    fn hold(&self, peer: PeerOf, tracker: &Url) -> Hold {
        let mut outstanding = self.outstanding.lock();
        outstanding.serial += 1;
        let serial = outstanding.serial;
        let out = outstanding
            .by_peer
            .entry(peer)
            .or_default()
            .entry(tracker.clone())
            .or_default();
        out.holds += 1;
        if out.holds == 1 {
            out.serial = serial;
            outstanding
                .active
                .entry(peer)
                .or_default()
                .insert(serial, tracker.clone());
        }
        outstanding.changed();
        Hold {
            outstanding: self.outstanding.clone(),
            peer,
            tracker: tracker.clone(),
        }
    }

    // The tracker tasks and `stopped` announces that hold these settings.
    #[cfg(test)]
    fn running(&self) -> usize {
        *self.running.borrow()
    }

    // The peers with an announce still out from a stopped run.
    #[cfg(test)]
    pub(crate) fn outstanding(&self) -> usize {
        self.outstanding.lock().by_peer.len()
    }

    // The runs waiting on those announces.
    #[cfg(test)]
    pub(crate) fn waiting_runs(&self) -> usize {
        let outstanding = self.outstanding.lock();
        let by_tracker = outstanding.by_peer.values().flat_map(|by| by.values());
        by_tracker.map(|out| out.waiting.len()).sum()
    }

    // The turns of runs that hold or are held so far.
    #[cfg(test)]
    pub(crate) fn turns(&self) -> u64 {
        self.outstanding.lock().turns
    }

    // Waits until `holds` is true of these announces.
    #[cfg(test)]
    pub(crate) async fn until(&self, holds: impl Fn(&Self) -> bool) {
        let mut seen = self.outstanding.lock().seen.subscribe();
        while !holds(self) {
            // The sender lives in `self`, so this can't fail.
            let _ = seen.changed().await;
        }
    }
}

struct RunningGuard(Arc<tokio::sync::watch::Sender<usize>>);

impl Drop for RunningGuard {
    fn drop(&mut self) {
        self.0.send_modify(|r| *r -= 1);
    }
}

/// Lives inside the peer stream, and stops the run (see
/// [`TrackerComms::stop`]) when the stream is dropped, unless the torrent
/// stopped it already.
struct StopOnDrop(Arc<TrackerComms>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.stop();
    }
}

#[derive(Clone, Copy, Debug)]
enum UdpTrackerResolveResult {
    One(SocketAddr),
    Two(SocketAddrV4, SocketAddrV6),
}

/// Where a UDP tracker at `host`, named by `named_by`, is asked: of the
/// addresses `resolver` finds that it may be asked at and the session may
/// reach (see [`only_reachable`]), the first IPv4 and the first IPv6. A
/// `udp://` URL keeps its host as written, so a host that reads as an
/// address is that address and is not looked up. A datagram goes to an
/// address, so a name the session's network resolves where it exits cannot
/// be asked over UDP.
async fn udp_tracker_to_socket_addrs(
    host: url::Host<&str>,
    port: u16,
    resolver: &dyn Resolver,
    reachable: &Reachable,
    named_by: NamedBy,
) -> anyhow::Result<UdpTrackerResolveResult> {
    let found: Vec<SocketAddr> = match host {
        url::Host::Domain(name)
            if let Ok(ip) = name
                .trim_start_matches('[')
                .trim_end_matches(']')
                .parse::<IpAddr>() =>
        {
            vec![(ip, port).into()]
        }
        url::Host::Domain(name) => match crate::core::net::look_up(resolver, name, port)
            .await
            .with_context(|| format!("error looking up hostname {name}"))?
        {
            Resolved::Addresses(found) => found,
            Resolved::AtExit => {
                anyhow::bail!(UrlFault::NamedAtExit {
                    name: name.to_owned()
                })
            }
        },
        url::Host::Ipv4(addr) => vec![(addr, port).into()],
        url::Host::Ipv6(addr) => vec![(addr, port).into()],
    };
    let mut v4: Option<SocketAddrV4> = None;
    let mut v6: Option<SocketAddrV6> = None;
    for addr in only_reachable(found, SocketAddr::ip, reachable, named_by)? {
        match (v4, v6, addr) {
            (None, _, SocketAddr::V4(addr)) => v4 = Some(addr),
            (_, None, SocketAddr::V6(addr)) => v6 = Some(addr),
            _ => continue,
        }
    }
    let res = match (v4, v6) {
        (Some(v4), Some(v6)) => UdpTrackerResolveResult::Two(v4, v6),
        (Some(v4), None) => UdpTrackerResolveResult::One(v4.into()),
        (None, Some(v6)) => UdpTrackerResolveResult::One(v6.into()),
        _ => anyhow::bail!(UrlFault::NoAddress {
            host: host.to_owned()
        }),
    };
    trace!(?res, "resolved");
    Ok(res)
}

/// The `port` of an announce: the port peers reach this session on, or 1
/// for a session that accepts no connections, as libtorrent announces it
/// (`src/session_impl.cpp`, `make_announce_port`: "announce port=1 instead
/// of port=0, when there is no listen port", 1.2.5). A tracker may refuse
/// port 0, and an announce it refuses brings no peers.
fn announced_port(listen_port: Option<u16>) -> u16 {
    listen_port.unwrap_or(1)
}

/// How many peers an announce asks for: none with `stopped`, since the run
/// is over, otherwise libtorrent's default.
fn numwant(event: Option<TrackerRequestEvent>) -> u32 {
    match event {
        Some(TrackerRequestEvent::Stopped) => 0,
        Some(
            TrackerRequestEvent::Started
            | TrackerRequestEvent::Completed
            | TrackerRequestEvent::Paused,
        )
        | None => 200,
    }
}

fn saturating_u32(n: u64) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

/// One announce's answers, one per leg with the event it carried, as one:
/// the first accepted answer with the peers of every other accepted one,
/// and what each accepting leg accepted; the first refusal when no leg's
/// answer was accepted.
fn merged(
    answers: impl IntoIterator<Item = (Leg, Option<TrackerRequestEvent>, anyhow::Result<Announced>)>,
) -> anyhow::Result<Announced> {
    let (mut announced, mut error) = (None::<Announced>, None);
    let mut accepted = Accepted::default();
    for (leg, event, answer) in answers {
        match answer {
            Ok(more) => {
                accepted.take(leg, event);
                match &mut announced {
                    Some(announced) => announced.peers.extend(more.peers),
                    None => announced = Some(more),
                }
            }
            Err(e) => {
                error.get_or_insert(e);
            }
        }
    }
    match (announced, error) {
        (Some(mut announced), _) => {
            announced.accepted = accepted;
            Ok(announced)
        }
        (None, Some(error)) => Err(error),
        (None, None) => anyhow::bail!(UrlFault::NotAsked),
    }
}

/// What a torrent's tracker task is started with (see
/// [`TrackerComms::start_with_tiers`]).
pub struct TrackerSetup {
    pub info_hashes: InfoHashes,
    pub identity: Identity,
    pub tiers: AnnounceTiers,
    pub stats: Box<dyn TorrentStatsProvider>,
    pub force_interval: Option<Duration>,
    /// The ports peers reach this session on, read as each announce goes
    /// out.
    pub listen_port: ListenPort,
    /// Takes the address an accepted answer says is ours.
    pub vote: ExternalIpVote,
    /// The protocols the trackers are spoken to over, by scheme.
    pub protocols: TrackerProtocols,
    pub stopped: StoppedAnnounces,
    /// Where the session counts its announces.
    pub counts: Arc<TrackerStats>,
}

impl TrackerComms {
    /// Announce to the trackers of a multitracker torrent (BEP 12): one
    /// tracker of each tier at a time, the first in it that works, the
    /// trackers of each tier in random order, and every tracker on I2P where
    /// the tiers' rule says so (see `TrackerList`). A failing tracker
    /// is tried again after a delay that grows with each failure
    /// (`retry_delay`).
    ///
    /// Each tracker is sent `started`, then `completed` once the torrent is
    /// a seed while no tracker has accepted one (see
    /// [`crate::Completion`]), and `stopped` when the returned stream is
    /// dropped. `stopped` is bounded
    /// and tracked by `stopped`. Each announce, `stopped` included, is
    /// recorded in the returned [`TrackerStatus`]. `listen_port` is the port peers reach this
    /// session on, None when it accepts no connections; when it changes, each
    /// tier announces it as soon as its tracker's `min interval` allows.
    /// An announce names none of our addresses, and the tracker takes the one
    /// it was reached from, except a private torrent's HTTP announce in a
    /// shape that lists them (qBittorrent's), which names the public
    /// addresses it leaves from as `ipv4` and `ipv6`.
    /// `vote` takes the address an accepted answer says is
    /// ours.
    /// A tracker, HTTP or UDP, every hop, is asked only
    /// at the addresses its protocols' `reachable` lets through (see
    /// [`TrackerNet`]), and only at public ones
    /// unless the operator named it (see [`NamedBy::may_ask`]).
    ///
    /// Each of `info_hashes.ids20()` is announced on its own, with its own
    /// events and failover: a hybrid under v1 and the truncated v2, a v2
    /// torrent under the truncated v2: one announce per protocol version.
    ///
    /// The task runs with no tracker at all, so trackers given later through
    /// [`TrackerStatus::replace`] are announced to.
    pub fn start_with_tiers(setup: TrackerSetup) -> TrackerTask {
        let TrackerSetup {
            info_hashes,
            identity,
            tiers,
            stats,
            force_interval,
            listen_port,
            vote,
            protocols,
            stopped,
            counts,
        } = setup;
        let unsupported = unsupported(&tiers.tiers, &protocols);
        let mut tiers = supported_tiers(tiers, &protocols);
        for trackers in &mut tiers {
            trackers.shuffle(&mut crate::random::system());
        }
        tracing::trace!(?tiers);

        let status = TrackerStatus::new(
            tiers.iter().flatten(),
            &unsupported,
            protocols,
            counts.clone(),
        );

        let (tx, mut rx) = tokio::sync::mpsc::channel::<PeerHandle>(16);
        let (grow, mut grown) = tokio::sync::mpsc::unbounded_channel::<Arc<TrackerComms>>();

        let stats: Arc<dyn TorrentStatsProvider> = stats.into();
        let comms = info_hashes
            .ids20()
            .map(|info_hash| {
                // What a route move handed over under this hash goes on here.
                let going = identity.announcing.take_going(identity.peer_id, info_hash);
                let port = *listen_port.borrow();
                Arc::new(Self {
                    info_hash,
                    identity: identity.clone(),
                    stats: stats.clone(),
                    force_tracker_interval: force_interval,
                    tx: tx.clone(),
                    announce_port: Mutex::new(listen_port.clone()),
                    vote: vote.clone(),
                    list: Mutex::new(
                        TrackerList::new(
                            &tiers,
                            Instant::now(),
                            identity.shape,
                            identity.completion.clone(),
                        )
                        .going_on(&going, port),
                    ),
                    started_at: Mutex::new(going.started),
                    status: status.clone(),
                    poke: tokio::sync::Notify::new(),
                    stopped: stopped.clone(),
                    grow: grow.clone(),
                    counts: counts.clone(),
                    in_flight: Default::default(),
                    run: next_run(),
                    running: Mutex::new(Some(stopped.register())),
                })
            })
            .collect::<Vec<_>>();
        drop(tx);
        drop(grow);
        *status.0.runs.lock() = comms.iter().map(Arc::downgrade).collect();
        let stop_on_drop = comms.iter().cloned().map(StopOnDrop).collect::<Vec<_>>();

        let s = async_stream::stream! {
            use futures::StreamExt;
            let mut stop_on_drop = stop_on_drop;
            let mut futures = FuturesUnordered::new();
            for comms in comms {
                futures.push(comms.running());
            }
            while !(futures.is_empty()) {
                tokio::select! {
                    addr = rx.recv() => {
                        if let Some(addr) = addr {
                            yield addr;
                        }
                    }
                    Some(comms) = grown.recv() => {
                        stop_on_drop.push(StopOnDrop(comms.clone()));
                        futures.push(comms.running());
                    }
                    e = futures.next(), if !futures.is_empty() => {
                        if let Some((info_hash, Err(e))) = e {
                            weaver_log_throttle::debug_throttled!(
                                every = std::time::Duration::from_secs(60),
                                per = info_hash,
                                ?info_hash,
                                error = %redacted_tracker_text(&format!("{e:#}")),
                                "tracker task failed"
                            );
                        }
                    }
                }
            }
            drop(stop_on_drop);
        };

        TrackerTask {
            peers: s.boxed(),
            status,
        }
    }

    /// [`Self::run`] in its own span, owning its hash.
    fn running(self: Arc<Self>) -> impl std::future::Future<Output = (Id20, anyhow::Result<()>)> {
        let span = debug_span!(parent: None, "tracker", info_hash = ?self.info_hash);
        async move { (self.info_hash, self.run().await) }.instrument(span)
    }

    /// Its announces carry the ports `port` holds from now on. A tracker
    /// that heard the ports announced until now is not due for it: it hears
    /// the new ones at its next announce.
    fn switch_port(&self, port: ListenPort) {
        let mut list = self.list.lock();
        let mut shared = self.announce_port.lock();
        let (before, now) = (*shared.borrow(), *port.borrow());
        for entry in &mut list.entries {
            if entry.port == before {
                entry.port = now;
            }
        }
        list.reschedule();
        *shared = port;
        drop((shared, list));
        self.poke.notify_one();
    }

    /// How its trackers tell this peer apart from others.
    fn peer(&self) -> PeerOf {
        (self.info_hash, self.identity.tracker_key)
    }

    /// Holds each tracker not yet sent `started` while an earlier presence
    /// of this peer (same hash and key, under any peer id: a tracker rule
    /// that names another client keeps the key) still has an announce out
    /// to it: the `stopped` its stop sent, or any announce left waiting for
    /// its answer then. A held tracker is not ready, as one waiting for its
    /// answer is not: it is no failure, it still stands for its tier, so the
    /// trackers after it in the tier wait as they would, and the other
    /// tiers announce as ever. The run is woken as the last of them ends,
    /// and the `started` goes at once.
    ///
    /// libtorrent keeps one `announce_infohash` per tracker for the torrent
    /// across its presences: `start_announcing` resets its `start_sent`
    /// (torrent.cpp:10346, `announce_entry.cpp:231-236`) but not its
    /// `updating`, which the `stopped` set as it was queued
    /// (torrent.cpp:3381), and `can_announce` refuses while it is set
    /// (`announce_entry.cpp:263-266`, asked at torrent.cpp:3308, v2.0.15).
    /// So its `started` waits for the `stopped`, and is then due only after
    /// the interval of the `stopped`'s answer (torrent.cpp:3616). Here it
    /// waits the same, then goes at once: the answer's interval is not
    /// taken on, and a `stopped` that failed is no failure of this run's.
    /// A torrent removed and added again under the same identity waits
    /// too, which libtorrent, whose new torrent starts afresh, does not:
    /// Weaver's own, by the operator's ruling of 2026-12-17. Once the
    /// session shuts down a held tracker stays held: it is sent nothing
    /// more.
    fn refresh_holds(self: &Arc<Self>, list: &mut TrackerList) {
        let shutting_down = self.stopped.is_shutting_down();
        let mut outstanding = self.stopped.outstanding.lock();
        let peer = self.peer();
        if list.released.is_empty() && !outstanding.by_peer.contains_key(&peer) {
            return;
        }
        let mut changed = std::mem::take(&mut list.released);
        if let Some(active) = outstanding.active.get(&peer) {
            use std::ops::Bound::{Excluded, Unbounded};
            for (_, url) in active.range((Excluded(list.holds_seen), Unbounded)) {
                if let Some(&i) = list.positions.get(url) {
                    changed.insert(i);
                }
            }
        }
        list.holds_seen = outstanding.serial;
        for i in changed {
            let entry = &mut list.entries[i];
            let held = !entry.start_sent.any()
                && ((entry.held && shutting_down)
                    || outstanding.wait(peer, &entry.tracker.url, self));
            if entry.held != held {
                entry.held = held;
                list.changed(i);
            }
        }
        #[cfg(test)]
        {
            outstanding.turns += 1;
            outstanding.changed();
        }
    }

    /// Announces under `info_hash` too, to `tiers`, as one more hash of this
    /// torrent: the same key, identity, counters and peer stream, in the
    /// same task, stopped with it.
    fn grow(&self, info_hash: Id20, tiers: &[Vec<SupportedTracker>]) {
        let going = self
            .identity
            .announcing
            .take_going(self.identity.peer_id, info_hash);
        let port = *self.announce_port.lock().borrow();
        let comms = Arc::new(Self {
            info_hash,
            identity: self.identity.clone(),
            stats: self.stats.clone(),
            force_tracker_interval: self.force_tracker_interval,
            tx: self.tx.clone(),
            announce_port: Mutex::new(self.announce_port.lock().clone()),
            vote: self.vote.clone(),
            list: Mutex::new(
                TrackerList::new(
                    tiers,
                    Instant::now(),
                    self.identity.shape,
                    self.identity.completion.clone(),
                )
                .going_on(&going, port),
            ),
            started_at: Mutex::new(going.started),
            status: self.status.clone(),
            poke: tokio::sync::Notify::new(),
            stopped: self.stopped.clone(),
            grow: self.grow.clone(),
            counts: self.counts.clone(),
            in_flight: Default::default(),
            run: next_run(),
            running: Mutex::new(Some(self.stopped.register())),
        });
        if self.grow.send(comms.clone()).is_err() {
            return;
        }
        self.status.0.runs.lock().push(Arc::downgrade(&comms));
    }

    /// The run stops announcing, once, whoever asks first: the torrent as it
    /// pauses, is checked again or is removed (see [`TrackerStatus::stop`]),
    /// or the drop of its peer stream. Every tracker that accepted `started`
    /// is sent `stopped` with the final counters, each recorded in the table
    /// as any announce is, unless the stopped announces may take no time at
    /// all: then none is sent (libtorrent `torrent::announce_with_tracker`
    /// with `stop_tracker_timeout <= 0`). From here the run sends nothing
    /// more, whenever its task ends.
    ///
    /// An announce still waiting for its answer is not cut off: it finishes,
    /// and is recorded, within the same bound, as libtorrent's
    /// `torrent::stop_announcing` leaves a request already sent to finish
    /// (torrent.cpp:10363-10385, v2.0.15; only `session_impl::abort` and
    /// `pause`, through `tracker_manager::abort_all_requests`, abort one).
    /// So a `completed` on its way when the run stops still reaches its
    /// tracker. A run whose announces a route move handed over, or one with
    /// no time left for its stop, abandons them, as does one stopped while
    /// its session shuts down (see [`StoppedAnnounces::shut_down`]).
    fn stop(self: &Arc<Self>) {
        let Some(running) = self.running.lock().take() else {
            return;
        };
        let (mut stopping, handed_over) = {
            let mut list = self.list.lock();
            (list.stop(), list.handed_over)
        };
        // Wait for any synchronous poll to finish publishing its endpoint
        // claim before revoking it. Later polls observe announcing = false.
        let in_flight = std::mem::take(&mut *self.in_flight.lock());
        if handed_over {
            self.status.0.signalling.run_stopped.notify_one();
        } else if let Some(endpoint) = self.status.0.protocols.rtc() {
            endpoint.finish(self.info_hash);
        }
        self.publish(Instant::now(), SystemTime::now());
        // Stopped while its session shuts down: the announces in flight are
        // cut now, so the trackers they leave are owed `stopped`.
        let in_flight = match handed_over || self.stopped.is_shutting_down() {
            true => {
                let waiting = std::mem::take(&mut stopping.waiting);
                stopping.owed.extend(waiting);
                FuturesUnordered::new()
            }
            false => in_flight,
        };
        self.send_stopped(stopping, in_flight, running);
    }

    /// Sends `stopped` to the trackers `stopping` owes it now, over the legs
    /// of each that accepted `started`, with the counters as they are once
    /// the run's connections closed, each recorded in the table as any
    /// announce is, within the stopped announces' bound; none when that
    /// bound is zero. The wait for the connections has its own bound, so a
    /// run slow to end still leaves the announces theirs whole. The run's
    /// announces `in_flight` finish meanwhile, within the same bound whole,
    /// and are abandoned past it or when it is zero. Should the session shut
    /// down first, they are dropped then, and each tracker of
    /// [`Stopping::waiting`] whose announce had not finished is sent
    /// `stopped`, within the same bound, beside the others. Each send reads
    /// the bound as it starts, so none goes once the announces are withheld,
    /// however late. `running` is held until they all end.
    ///
    /// Before anything is sent, each tracker owed `stopped` and each the
    /// run still has an announce out to is held for this peer (see
    /// [`Self::refresh_holds`]), so no later start can miss it. Each hold
    /// goes as its announce ends, however it ends: answered, failed, timed
    /// out at its bound, withheld, or dropped by the shutdown.
    fn send_stopped(
        self: &Arc<Self>,
        stopping: Stopping,
        in_flight: FuturesUnordered<InFlightAnnounce>,
        running: RunningGuard,
    ) {
        let Stopping {
            pending_starts,
            owed: trackers,
            waiting,
            out,
        } = stopping;
        let timeout = self.stopped.timeout();
        if timeout.is_zero()
            || (trackers.is_empty() && pending_starts.is_empty() && in_flight.is_empty())
        {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            debug!("no runtime to send the stopped announce on");
            return;
        };
        let peer = self.peer();
        let owed_holds: HashMap<Url, Hold> = trackers
            .iter()
            .map(|(tracker, _)| (tracker.url.clone(), self.stopped.hold(peer, &tracker.url)))
            .collect();
        let out_holds: HashMap<Url, Hold> = match in_flight.is_empty() {
            true => HashMap::new(),
            false => out
                .iter()
                .map(|tracker| (tracker.url.clone(), self.stopped.hold(peer, &tracker.url)))
                .collect(),
        };
        let comms = self.clone();
        let run_end = self.stopped.run_end;
        let whole = run_end + timeout;
        // A pending start uses the original socket's departure machinery:
        // only that stream knows whether it received an acknowledgement.
        let ended = (!trackers.is_empty() || !pending_starts.is_empty())
            .then(|| run_ended_by(&self.stats, Instant::now() + run_end).shared());
        if let Some(ended) = &ended {
            for url in pending_starts {
                self.status
                    .0
                    .signalling
                    .settle_start(self, url, ended.clone());
            }
        }
        let shutting_down = self.stopped.shutting_down.clone();
        let span = debug_span!(parent: None, "tracker_stopped", info_hash = ?comms.info_hash);
        runtime.spawn(
            async move {
                let _running = running;
                let answers = finish_announces(in_flight, waiting, out_holds, shutting_down, whole);
                let stopped = async {
                    let Some(ended) = ended else {
                        return;
                    };
                    comms.stopped_to(trackers, ended.await, owed_holds).await;
                };
                // The trackers the shutdown cut hear `stopped` as soon as it
                // does, beside the ones owed it already, so neither waits on
                // the other and both end within the bound the shutdown waits.
                let cut = async {
                    let cut = answers.await;
                    if !cut.is_empty() {
                        // The session's connections close with it; the
                        // counters go as they stand.
                        comms
                            .stopped_to(cut, comms.stats.get(), HashMap::new())
                            .await;
                    }
                };
                tokio::join!(stopped, cut);
            }
            .instrument(span),
        );
    }

    /// Sends `stopped` to each of `trackers` with `stats`, recorded, within
    /// the stopped announces' bound as it is now; none once they are
    /// withheld, which may have happened since the run stopped. The hold
    /// on each tracker in `holds` goes as its `stopped` ends.
    async fn stopped_to(
        self: &Arc<Self>,
        trackers: StartedTrackers,
        stats: TrackerCommsStats,
        mut holds: HashMap<Url, Hold>,
    ) {
        let timeout = self.stopped.timeout();
        if timeout.is_zero() {
            debug!("the stopped announces are withheld: none is sent");
            return;
        }
        // A WebSocket tracker drops a registration with its socket. With
        // that socket gone nothing is owed there: the stop is settled
        // without a send, and its hold goes now.
        let trackers: Vec<_> = trackers
            .into_iter()
            .filter(|(tracker, _)| {
                let ended = tracker.protocol.kind() == TrackerKind::WebSocket
                    && !self
                        .status
                        .0
                        .signalling
                        .registered_on(self.info_hash, &tracker.url);
                if ended {
                    holds.remove(&tracker.url);
                }
                !ended
            })
            .collect();
        let announces = trackers.into_iter().map(|(tracker, started)| {
            let hold = holds.remove(&tracker.url);
            async move {
                self.announce_recorded(tracker, Events::stopped(started), stats)
                    .await;
                drop(hold);
            }
        });
        if tokio::time::timeout(timeout, futures::future::join_all(announces))
            .await
            .is_err()
        {
            debug!(?timeout, "stopped announce timed out");
        }
    }

    /// Writes each tracker's failures and next announce to the table, `now`
    /// being `at` on the wall clock.
    fn publish(&self, now: Instant, at: SystemTime) {
        self.publish_answered(now, at, None);
    }

    /// [`Self::publish`] after the announce to `answered` ended, which the
    /// list holds at the index given: only its row is written when the
    /// others already show what the list holds.
    fn publish_answered(
        &self,
        now: Instant,
        at: SystemTime,
        answered: Option<(&SupportedTracker, usize)>,
    ) {
        let mut list = self.list.lock();
        self.status.0.announces.send_if_modified(|announces| {
            let mut index = self.status.0.rows.lock();
            write_answered(
                announces, &mut index, self.run, &mut list, answered, now, at,
            )
        });
    }

    /// The announce to `tracker`, which the list holds at `at_list`, ended
    /// with `last`: its outcome, its row no longer in flight, and the
    /// failures and next announce [`Self::publish_answered`] writes go to
    /// the table in one write, so no reader sees one without the others.
    fn publish_ended(
        &self,
        now: Instant,
        at: SystemTime,
        tracker: &SupportedTracker,
        at_list: Option<usize>,
        last: LastAnnounce,
    ) {
        let mut list = self.list.lock();
        self.status.0.announces.send_if_modified(|announces| {
            let mut index = self.status.0.rows.lock();
            let answered = at_list.map(|i| (tracker, i));
            let modified = write_answered(
                announces, &mut index, self.run, &mut list, answered, now, at,
            );
            let Some(&row) = index.at.get(tracker.url().as_str()) else {
                return modified;
            };
            let row = &mut announces[row];
            row.in_flight = false;
            row.last = Some(last);
            true
        });
    }

    /// Announces under this hash until dropped: whatever the tracker list
    /// says is due, then waits for an answer, for the next tracker to come
    /// due, or for the torrent to become a seed.
    async fn run(self: &Arc<Self>) -> anyhow::Result<()> {
        // The torrent became a seed during this run and the list was told
        // (libtorrent `torrent::completed`, once per transition).
        let mut completion_seen = false;
        // The announces carry the port as they go out; a tracker that heard
        // another is announced to again (see `Entry::port`).
        let mut port = self.announce_port.lock().clone();
        // Ends the announce to a tracker that has been removed.
        let mut aborts: HashMap<SupportedTracker, futures::future::AbortHandle> = HashMap::new();
        loop {
            #[cfg(test)]
            self.status.0.waiting.send_replace(false);
            let stats = self.stats.get();
            // Read under the list's lock, which a switch of the port takes
            // too: the list and the port it is due by are one. The announces
            // join those in flight under it too, so a stop (which takes it
            // first) finds every one the list marks as waiting.
            {
                let mut list = self.list.lock();
                if std::mem::take(&mut list.replaced) {
                    aborts.retain(|tracker, abort| {
                        let kept = list.position(tracker).is_some();
                        if !kept {
                            abort.abort();
                        }
                        kept && !abort.is_aborted()
                    });
                }
                let shared = self.announce_port.lock();
                if !shared.same_channel(&port) {
                    port = shared.clone();
                }
                drop(shared);
                let current = *port.borrow_and_update();
                // A stopped run sends nothing more, though its task may run
                // on until its peer stream is dropped.
                let due = match list.announcing {
                    false => Vec::new(),
                    true => {
                        self.refresh_holds(&mut list);
                        list.start_due(Instant::now(), current, &stats)
                    }
                };
                for (tracker, events) in due {
                    // Owned, so that it may outlive the run (see `stop`).
                    let comms = self.clone();
                    let announced = tracker.clone();
                    let (announce, abort) = futures::future::abortable(
                        async move { comms.announce_recorded(announced, events, stats).await }
                            .in_current_span(),
                    );
                    aborts.insert(tracker, abort);
                    self.in_flight.lock().push(announce.boxed());
                }
            }
            let answered = futures::future::poll_fn(|cx| self.in_flight.lock().poll_next_unpin(cx));
            #[cfg(test)]
            self.status
                .0
                .waiting
                .send_replace(self.in_flight.lock().is_empty());
            let contributions = self.status.0.protocols.contributions();
            let (next_due, waiting_udp, uncarried) = {
                let list = self.list.lock();
                let endpoint = self
                    .status
                    .0
                    .protocols
                    .rtc()
                    .filter(|_| !list.waiting_udp.is_empty());
                (list.next_due(), endpoint, !list.uncarried.is_empty())
            };
            let next_due = async {
                match next_due {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                Some(answer) = answered => {
                    if let Ok((tracker, peers)) = answer {
                        aborts.remove(&tracker);
                        for peer in peers {
                            self.tx.send(peer).await.context("peer stream closed")?;
                        }
                    }
                }
                _ = next_due => {}
                _ = async {
                    if let Some(endpoint) = waiting_udp {
                        endpoint.wait_for_udp().await;
                    }
                }, if waiting_udp.is_some() => {
                    let mut list = self.list.lock();
                    for i in std::mem::take(&mut list.waiting_udp) {
                        list.entries[i].waiting_udp = false;
                        list.changed(i);
                    }
                }
                () = contributions.i2p_ready(), if uncarried => self.list.lock().carried(),
                _ = self.poke.notified() => {}
                Ok(()) = port.changed() => {
                    trace!("announce port changed, announcing early");
                }
                _ = self.stats.wait_until_completed(), if !completion_seen && may_complete(&stats) => {
                    completion_seen = true;
                    if self.stats.get().completed_during_run {
                        trace!("torrent completed, announcing early");
                        self.list.lock().completed(Instant::now());
                    }
                }
            }
        }
    }

    /// An announce, its outcome told to the list and recorded in the status
    /// table, and the address an accepted answer says is ours handed to the
    /// vote; the peers it found.
    async fn announce_recorded(
        self: &Arc<Self>,
        tracker: SupportedTracker,
        mut events: Events,
        stats: TrackerCommsStats,
    ) -> (SupportedTracker, Vec<PeerHandle>) {
        if tracker.protocol.kind() == TrackerKind::WebSocket {
            // A reply on the departing stream may have settled an event
            // after this run took its snapshot. Wait outside the request timer.
            let started = self
                .identity
                .announcing
                .wait_for_socket(self.info_hash, &tracker.url)
                .await;
            if started && !events.started.has(Leg::Unbound) {
                events.started.add(Leg::Unbound);
                let mut list = self.list.lock();
                if let Some(i) = list.position(&tracker) {
                    list.entries[i].start_sent.add(Leg::Unbound);
                }
            }
            if events.after_start == Some(TrackerRequestEvent::Completed)
                && self.identity.completion.is_sent()
            {
                events.after_start = None;
            }
        }
        let contributions = self.status.0.protocols.contributions();
        let in_flight = self.status.begin(&tracker);
        let result = self.announce(&tracker, events, &stats).await;
        let (now, at) = (Instant::now(), SystemTime::now());
        let (result, peers, at_list) = match result {
            Ok(announced) => {
                let delay = ReannounceDelay::for_protocol(
                    announced.interval,
                    announced.min_interval,
                    self.force_tracker_interval,
                    tracker.protocol.minimum(),
                );
                debug!(
                    ?tracker,
                    ?events,
                    accepted = ?announced.accepted,
                    peers = announced.peers.len(),
                    peers6 = announced.peers.iter().filter(|p| p.addr().is_some_and(|a| a.is_ipv6())).count(),
                    seeders = ?announced.seeders,
                    leechers = ?announced.leechers,
                    interval = ?announced.interval,
                    min_interval = ?announced.min_interval,
                    external_ip = announced.seen_as.is_some(),
                    body_len = ?announced.body_len,
                    ?delay,
                    "tracker answered"
                );
                let at_list =
                    self.list
                        .lock()
                        .on_success(&tracker, announced.accepted, now, &delay);
                if let Some((ours, by)) = announced.seen_as {
                    (self.vote)(ours, by);
                }
                let ok = AnnounceOk {
                    interval: announced.interval,
                    min_interval: announced.min_interval,
                    seeders: announced.seeders,
                    leechers: announced.leechers,
                    downloaded: announced.downloaded,
                    peers: announced
                        .peers
                        .iter()
                        .filter_map(|peer| peer.announced())
                        .collect(),
                    warning: announced.warning,
                };
                // The one place a tracker's peers become the session's.
                let peers = announced
                    .peers
                    .into_iter()
                    .filter_map(|peer| contributions.handle(peer))
                    .collect();
                (Ok(ok), peers, at_list)
            }
            Err(e) if waiting_for_udp(&e) => {
                // No request went out. Leave start and completion owed and
                // take a fresh counter snapshot when the socket returns.
                let mut list = self.list.lock();
                let position = list.position(&tracker);
                if let Some(i) = position {
                    list.entries[i].updating = false;
                    list.entries[i].waiting_udp = true;
                    list.waiting_udp.insert(i);
                    list.changed(i);
                }
                let skipped = AnnounceError::new(AnnounceErrorKind::Skipped, e);
                (Err(skipped), Vec::new(), position)
            }
            Err(e) if e.is::<Uncarried>() => {
                debug!(?tracker, "{e}");
                let position = self.list.lock().on_uncarried(&tracker);
                (Err(AnnounceError::from(e)), Vec::new(), position)
            }
            Err(e) => {
                debug!(?tracker, "error calling tracker: {e:#}");
                let retry_interval = Refused::retry_interval(&e);
                let at_list = self.list.lock().on_failure(&tracker, now, retry_interval);
                (Err(AnnounceError::from(e)), Vec::new(), at_list)
            }
        };
        self.publish_ended(now, at, &tracker, at_list, LastAnnounce { at, result });
        in_flight.ended();
        (tracker, peers)
    }

    async fn announce(
        self: &Arc<Self>,
        tracker: &SupportedTracker,
        events: Events,
        stats: &TrackerCommsStats,
    ) -> anyhow::Result<Announced> {
        let protocol = &*tracker.protocol;
        // An announce that waits for a turn waits first, outside its time
        // limit.
        let _turn = futures::future::OptionFuture::from(protocol.gate(events.any())).await;
        let asked = Instant::now();
        let ports = self.announce_port.lock().clone();
        let completion = self.status.0.protocols.timeouts().completion;
        let announce = protocol.announce(AnnounceAsk {
            owner: self,
            tracker,
            info_hash: self.info_hash,
            identity: &self.identity,
            events,
            stats,
            ports: &ports,
            started_at: &self.started_at,
            completion,
        });
        let result = match protocol.times_its_parts() {
            true => announce.await,
            false => {
                within_completion_timeout(completion_timeout(tracker.url(), completion), announce)
                    .await
            }
        }
        .map_err(|error| {
            if protocol.kind() == TrackerKind::WebSocket && error.is::<Unanswered>() {
                ws::CloseReason::Timeout.into()
            } else {
                error
            }
        });
        if result
            .as_ref()
            .is_err_and(|error| error.is::<crate::rtc::Unavailable>() || error.is::<Uncarried>())
        {
            return result.map_err(without_url);
        }
        self.counts.announced(
            protocol.kind(),
            events.counted_as(),
            counted_result(&result, protocol),
            asked.elapsed(),
            result.as_ref().map_or(0, |announced| announced.peers.len()),
        );
        // A tracker on I2P, over HTTP or UDP, is announced to no sooner
        // than i2psnark announces to one.
        let on_i2p = protocol::on_i2p(tracker.url());
        result
            .map(|mut announced| {
                if on_i2p {
                    announced.interval = announced.interval.max(crate::i2p::TRACKER_MIN_INTERVAL);
                }
                announced
            })
            .map_err(without_url)
    }
}

/// A route without a UDP socket, or without its WebRTC driver, sent no
/// request to count or retry.
fn waiting_for_udp(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<crate::rtc::Unavailable>(),
        Some(crate::rtc::Unavailable::NoUdp | crate::rtc::Unavailable::NoDriver)
    )
}

/// HTTP(S) trackers (BEP 3).
struct HttpTracker {
    clients: HttpClientsSlot,
    /// Whom its announces on I2P open their streams for.
    caller: CallerSlot,
    /// The session's UDP tracker client, whose resolver looks up an HTTP
    /// tracker's name too: one path for every tracker name.
    names: UdpTrackerClient,
    reachable: Reachable,
    /// The turns its announces wait for, shared across the session.
    announces: HttpAnnounces,
    /// Whether a tracker whose host has an internationalized label may be
    /// asked.
    allow_idna: bool,
    /// What the session's peer transports add to each announce.
    contributions: AnnounceContributions,
}

impl TrackerProtocol for HttpTracker {
    fn kind(&self) -> TrackerKind {
        TrackerKind::Http
    }

    fn gate(&self, event: bool) -> Option<BoxFuture<'_, Turn>> {
        Some(async move { Box::new(self.announces.take(event).await) as Turn }.boxed())
    }

    fn announce<'a>(&'a self, ask: AnnounceAsk<'a>) -> BoxFuture<'a, anyhow::Result<Announced>> {
        let span = trace_span!("http_tracker", tracker = ?ask.tracker);
        self.announce_http(ask).instrument(span).boxed()
    }

    fn times_its_parts(&self) -> bool {
        true
    }
}

impl HttpTracker {
    fn new(net: &TrackerNet, clients: HttpClientsSlot, caller: CallerSlot) -> Self {
        Self {
            clients,
            caller,
            names: net.udp_client.clone(),
            reachable: net.reachable.clone(),
            announces: net.http_announces.clone(),
            allow_idna: net.allow_idna,
            contributions: net.contributions.clone(),
        }
    }

    async fn announce_http(&self, ask: AnnounceAsk<'_>) -> anyhow::Result<Announced> {
        let AnnounceAsk {
            tracker,
            identity,
            events,
            stats,
            completion,
            ..
        } = ask;
        let tracker_url = &tracker.url;
        // A tracker on I2P is asked over the route's I2P alone, by its name,
        // and its announce names our destination, not an address.
        let i2p = protocol::on_i2p(tracker_url);
        if i2p && !self.contributions.reaches(tracker_url) {
            return Err(crate::core::net::NoI2p.into());
        }
        if i2p && !self.contributions.may_announce(tracker_url) {
            return Err(Uncarried.into());
        }
        let trackerid = identity.tracker_ids.get(tracker_url);
        // One set of clients for the whole announce, as it began, and one
        // caller.
        let clients = self.clients.read().clone();
        let caller = *self.caller.read();
        let routes = match i2p {
            true => vec![(None, None)],
            // The lookup that finds the routes is held to the bound of the
            // GET's own (see [`tracker_comms_http::Phases`]).
            false => tokio::time::timeout(completion * 2, self.http_routes(&*clients, tracker_url))
                .await
                .map_err(|_| Unanswered(completion * 2))?,
        };
        // libtorrent lists a private torrent's own public addresses, those
        // its announces leave from; through a proxy it knows none, and to a
        // tracker on I2P it lists none (src/http_tracker_connection.cpp:
        // 198-215).
        let own_addrs: Vec<IpAddr> = routes
            .iter()
            .filter_map(|(_, from)| *from)
            .filter(|ip| stats.private && is_public(*ip))
            .collect();
        // Each route is a leg, with the event of its own; one the events
        // pass over is not announced over.
        let legs: Vec<(Option<Family>, Leg, Option<TrackerRequestEvent>)> = routes
            .iter()
            .filter_map(|(family, _)| {
                let leg = Leg::of_route(*family);
                Some((*family, leg, events.over(leg)?))
            })
            .collect();
        // The port, event and counts since `started` are set for each leg
        // below.
        let mut request = tracker_comms_http::TrackerRequest {
            info_hash: &ask.info_hash,
            peer_id: &identity.peer_id,
            port: 0,
            uploaded: stats.uploaded_bytes,
            downloaded: stats.downloaded_bytes,
            left: stats.announced_left(),
            corrupt: 0,
            redundant: 0,
            compact: true,
            no_peer_id: false,
            event: None,
            numwant: 0,
            key: Some(identity.tracker_key),
            trackerid: trackerid.as_deref(),
            // A link to a peer on I2P takes no MSE, so an announce to a
            // tracker on I2P claims none: i2psnark sends neither crypto flag
            // (TrackerClient.java:904-933).
            encryption: match i2p {
                true => crate::EncryptionPolicy::Disabled,
                false => stats.encryption,
            },
            own_addrs: &own_addrs,
        };
        // Each route's announce carries the port of its family, as each of
        // libtorrent's listen sockets announces its own; one held to no
        // family carries the IPv4 one, libtorrent's first listen socket's.
        let ports = *ask.ports.borrow();
        let mut queries = Vec::with_capacity(legs.len());
        for (family, leg, event) in &legs {
            request.port = match i2p {
                // A destination is dialled whole, so the port names
                // nothing; trackers may ignore it and should not require it
                // (the I2P BitTorrent specification, "Announces").
                true => I2P_PORT,
                false => announced_port(ports.of(*family == Some(Family::V6))),
            };
            request.event = *event;
            request.numwant = numwant(*event);
            (request.corrupt, request.redundant) = ask.since_started(*leg, *event);
            let mut query = request.as_querystring(identity.shape);
            self.contributions
                .http_query(tracker_url, identity.shape, &mut query);
            queries.push(query);
        }

        // One announce per leg, at once; the peers of every answer are
        // kept, the rest of the first, as UDP's two families are.
        let answers =
            futures::future::join_all(legs.iter().zip(&queries).map(|((family, _, _), query)| {
                tracker_comms_http::get(
                    &*clients,
                    self.names.resolver(),
                    &self.reachable,
                    tracker_url,
                    tracker.host.as_deref(),
                    tracker.named_by,
                    *family,
                    query,
                    &identity.user_agent,
                    identity.shape,
                    self.allow_idna,
                    completion,
                    caller,
                )
            }))
            .await;
        let answers = legs.iter().zip(answers).map(|((_, leg, event), answer)| {
            let answer =
                answer.and_then(|answer| read_http_announce(identity, tracker_url, &answer, i2p));
            (*leg, *event, answer)
        });
        merged(answers)
    }

    /// The announces an HTTP tracker at `url` is sent: one per family the
    /// session routes to the tracker by itself, held to that family, with
    /// the address it leaves from, as libtorrent announces once from each
    /// listen socket that can route to the tracker. One held to no family,
    /// from no known address, when a proxy dials the tracker (libtorrent's
    /// one proxy socket), the name is resolved where the leg exits, or no
    /// family routes, so the GET fails in its own words.
    async fn http_routes(
        &self,
        clients: &dyn HttpClients,
        url: &Url,
    ) -> Vec<(Option<Family>, Option<IpAddr>)> {
        let one = vec![(None, None)];
        // A name the GET refuses is not looked up here either.
        if !self.allow_idna && url.host_str().is_some_and(is_idna) {
            return one;
        }
        let Ok((_, found)) = tracker_comms_http::addresses(url, self.names.resolver()).await else {
            return one;
        };
        let port = url.port_or_known_default().unwrap_or(0);
        let mut routes = Vec::new();
        for family in [Family::V4, Family::V6] {
            let Some(ip) = found.iter().find(|ip| Family::of(**ip) == family) else {
                continue;
            };
            match clients.egress(SocketAddr::new(*ip, port)) {
                Egress::Proxied => return one,
                Egress::NoRoute => {}
                Egress::From(from) => routes.push((Some(family), Some(from))),
            }
        }
        if routes.is_empty() { one } else { routes }
    }
}

/// The port an announce to a tracker on I2P carries: 6881, the one
/// i2psnark sends (TrackerClient.java:92, 912) and the specification names
/// for older trackers.
const I2P_PORT: u16 = 6881;

/// An HTTP tracker's answer to an announce, read; the tracker id it gives
/// is kept in `identity`. The peers of a tracker on I2P (`i2p`) are read
/// as I2P peers alone (see [`tracker_comms_http::I2pPeers`]), and what it
/// says our address is goes to no vote.
fn read_http_announce(
    identity: &Identity,
    tracker_url: &Url,
    answer: &tracker_comms_http::Answer,
    i2p: bool,
) -> anyhow::Result<Announced> {
    if !i2p {
        let response = read_answer(tracker_url, &answer.body)?;
        let peers = response.iter_peers().map(TrackerPeer::Addr).collect();
        let seen_as = response.external_ip().zip(answer.from);
        return Ok(announced(
            identity,
            tracker_url,
            answer,
            &response,
            peers,
            seen_as,
        ));
    }
    let response = read_answer_as::<tracker_comms_http::I2pPeers>(tracker_url, &answer.body)?;
    if response.peers.named != 0 {
        debug!(
            named = response.peers.named,
            "an I2P tracker named peers by destination name, which are not taken"
        );
    }
    let peers = response
        .peers
        .hashes
        .iter()
        .copied()
        .map(TrackerPeer::I2p)
        .collect();
    Ok(announced(
        identity,
        tracker_url,
        answer,
        &response,
        peers,
        None,
    ))
}

/// An accepted `response` to `answer`, naming `peers`; its tracker id is
/// kept in `identity`.
fn announced<P>(
    identity: &Identity,
    tracker_url: &Url,
    answer: &tracker_comms_http::Answer,
    response: &tracker_comms_http::TrackerResponse<'_, P>,
    peers: Vec<TrackerPeer>,
    seen_as: Option<(IpAddr, IpAddr)>,
) -> Announced {
    if let Some(id) = &response.tracker_id {
        identity.tracker_ids.set(tracker_url, id.as_ref());
    }
    Announced {
        peers,
        interval: response.interval,
        min_interval: response.min_interval,
        seeders: response.complete.map(saturating_u32),
        leechers: response.incomplete.map(saturating_u32),
        downloaded: response.downloaded.map(saturating_u32),
        warning: response
            .warning_message
            .as_ref()
            .map(|m| tracker_words(tracker_url, &String::from_utf8_lossy(m.as_ref()))),
        seen_as,
        body_len: Some(answer.body.len()),
        accepted: Accepted::default(),
    }
}

/// UDP trackers (BEP 15), and those on I2P (proposal 160) over the I2P
/// transport's datagrams.
struct UdpTracker {
    client: UdpTrackerClient,
    reachable: Reachable,
    /// How long the tracker may take to send each reply.
    receive: Duration,
    contributions: AnnounceContributions,
}

impl TrackerProtocol for UdpTracker {
    fn kind(&self) -> TrackerKind {
        TrackerKind::Udp
    }

    fn announce<'a>(&'a self, ask: AnnounceAsk<'a>) -> BoxFuture<'a, anyhow::Result<Announced>> {
        let span = trace_span!("udp_tracker", tracker = ?ask.tracker);
        self.announce_udp(ask).instrument(span).boxed()
    }

    fn classify(&self, cause: &(dyn std::error::Error + 'static)) -> Option<TrackerResult> {
        use crate::i2p::udp::UdpFault;
        if let Some(fault) = cause.downcast_ref::<UdpFault>() {
            return match fault {
                UdpFault::Refused(_) => Some(TrackerResult::Refused),
                UdpFault::Unparsed => Some(TrackerResult::BadReply),
                // The tracker gave no answer in time, to this request or to
                // the connect it waited on; one whose connect failed got
                // none either.
                UdpFault::Unanswered | UdpFault::ConnectPending | UdpFault::ConnectFailed => {
                    Some(TrackerResult::Timeout)
                }
                // Nothing was sent: the tracker was not slow, the session's
                // own requests were at their bound, as with `Busy`.
                UdpFault::Bind(_)
                | UdpFault::Send(_)
                | UdpFault::Closed(_)
                | UdpFault::Busy
                | UdpFault::NoPlace
                | UdpFault::Unwritten(_)
                | UdpFault::Random => None,
            };
        }
        use tracker_comms_udp::UdpTrackerFault as Fault;
        match cause.downcast_ref::<Fault>()? {
            Fault::Refused(_) => Some(TrackerResult::Refused),
            Fault::Unparsed => Some(TrackerResult::BadReply),
            Fault::Unanswered => Some(TrackerResult::Timeout),
            // Counted as any other error: nothing was sent, the socket
            // failed, or the reply was another request's kind.
            Fault::Random
            | Fault::Busy
            | Fault::Oversized
            | Fault::Send(_)
            | Fault::Closed
            | Fault::OtherAction => None,
        }
    }
}

impl UdpTracker {
    fn new(net: &TrackerNet) -> Self {
        Self {
            client: net.udp_client.clone(),
            reachable: net.reachable.clone(),
            receive: net.timeouts.receive,
            contributions: net.contributions.clone(),
        }
    }

    async fn announce_udp(&self, ask: AnnounceAsk<'_>) -> anyhow::Result<Announced> {
        let (tracker, events) = (ask.tracker, ask.events);
        let url = &tracker.url;
        // A tracker on I2P is asked over the route's I2P alone, by its
        // name, never looked up or dialled off it.
        if protocol::on_i2p(url) {
            if !self.contributions.reaches(url) {
                return Err(crate::core::net::NoI2p.into());
            }
            if !self.contributions.may_announce(url) {
                return Err(Uncarried.into());
            }
            let udp = self.contributions.udp(url).ok_or(crate::core::net::NoI2p)?;
            // One leg, held to no family, as an HTTP tracker on I2P has.
            let answers = match events.over(Leg::Unbound) {
                Some(event) => vec![(
                    Leg::Unbound,
                    event,
                    self.announce_i2p(&ask, udp, event).await,
                )],
                None => Vec::new(),
            };
            return merged(answers);
        }
        let (host, port) = (
            url.host().context(UrlFault::NoHost)?,
            url.port().context(UrlFault::NoPort)?,
        );
        let addrs = udp_tracker_to_socket_addrs(
            host.clone(),
            port,
            self.client.resolver(),
            &self.reachable,
            tracker.named_by,
        )
        .instrument(trace_span!("resolve", ?host))
        .await?;

        let addrs: Vec<SocketAddr> = match addrs {
            UdpTrackerResolveResult::One(addr) => vec![addr],
            UdpTrackerResolveResult::Two(v4, v6) => vec![v4.into(), v6.into()],
        };
        // Each address is a leg, with the event of its own, all at once;
        // one the events pass over is not announced over.
        let legs: Vec<(SocketAddr, Leg, Option<TrackerRequestEvent>)> = addrs
            .into_iter()
            .filter_map(|addr| {
                let leg = Leg::of_addr(addr);
                Some((addr, leg, events.over(leg)?))
            })
            .collect();
        let answers = futures::future::join_all(legs.iter().map(|(addr, _, event)| {
            self.announce_udp_addr(&ask, *addr, *event)
                .instrument(trace_span!("udp request", ?addr))
        }))
        .await;
        merged(
            legs.iter()
                .zip(answers)
                .map(|((_, leg, event), answer)| (*leg, *event, answer)),
        )
    }

    async fn announce_i2p(
        &self,
        ask: &AnnounceAsk<'_>,
        udp: &crate::i2p::udp::UdpTrackers,
        event: Option<TrackerRequestEvent>,
    ) -> anyhow::Result<Announced> {
        use crate::i2p::udp;
        use tracker_comms_udp::*;

        let url = &ask.tracker.url;
        let host = url.host_str().context(UrlFault::NoHost)?;
        let port = url.port().unwrap_or(udp::DEFAULT_TRACKER_PORT);
        let (identity, stats) = (ask.identity, ask.stats);
        let request = AnnounceFields {
            info_hash: ask.info_hash,
            peer_id: identity.peer_id,
            downloaded: stats.downloaded_bytes,
            left: stats.announced_left(),
            uploaded: stats.uploaded_bytes,
            event: udp_event(event),
            key: identity.tracker_key,
            num_want: numwant(event),
            port: udp::PORT,
            url_data: url_data(url),
        };
        let deadline = tokio::time::Instant::now() + completion_timeout(url, ask.completion);
        let answer = udp
            .announce(host, port, request, deadline)
            .await
            .map_err(|fault| fault.said_by(url))?;
        trace!(len = answer.peers.len(), "received announce response");
        Ok(Announced {
            peers: answer.peers.into_iter().map(TrackerPeer::I2p).collect(),
            interval: Duration::from_secs(answer.interval.into()),
            min_interval: UDP_MIN_INTERVAL,
            seeders: Some(answer.seeders),
            leechers: Some(answer.leechers),
            downloaded: None,
            warning: None,
            seen_as: None,
            body_len: None,
            accepted: Accepted::default(),
        })
    }

    async fn announce_udp_addr(
        &self,
        ask: &AnnounceAsk<'_>,
        addr: SocketAddr,
        event: Option<TrackerRequestEvent>,
    ) -> anyhow::Result<Announced> {
        use tracker_comms_udp::*;

        let (identity, stats) = (ask.identity, ask.stats);
        let request = AnnounceFields {
            info_hash: ask.info_hash,
            peer_id: identity.peer_id,
            downloaded: stats.downloaded_bytes,
            left: stats.announced_left(),
            uploaded: stats.uploaded_bytes,
            event: udp_event(event),
            key: identity.tracker_key,
            num_want: numwant(event),
            port: announced_port(ask.ports.borrow().to(addr.ip())),
            url_data: url_data(&ask.tracker.url),
        };

        let answer = self.client.announce(addr, request, self.receive).await;
        match answer.map_err(|fault| fault.said_by(&ask.tracker.url)) {
            Ok(response) => {
                trace!(len = response.addrs.len(), "received announce response");
                Ok(Announced {
                    peers: response.addrs.into_iter().map(TrackerPeer::Addr).collect(),
                    // UDP trackers (BEP 15) send only an interval; libtorrent
                    // takes 60 s as the min interval
                    // (`udp_tracker_connection::on_announce_response`).
                    interval: Duration::from_secs(response.interval.into()),
                    min_interval: UDP_MIN_INTERVAL,
                    seeders: Some(response.seeders),
                    leechers: Some(response.leechers),
                    downloaded: None,
                    warning: None,
                    // A UDP answer (BEP 15) names no address of ours.
                    seen_as: None,
                    body_len: None,
                    accepted: Accepted::default(),
                })
            }
            Err(e) => {
                debug!(?addr, "error reading announce response: {e:#}");
                Err(e.into())
            }
        }
    }
}

/// Writes what `list` holds to the table after the announce to `answered`
/// ended, for the run `run`: that tracker's row alone when every other row
/// already shows what the list holds (the run wrote every row last, and the
/// list changed since only by answers written), else every row, as
/// [`write_rows`] does. `answered` is passed over unless the list still
/// holds it at the index given. Says whether a row changed.
fn write_answered(
    rows: &mut [TrackerAnnounce],
    index: &mut RowIndex,
    run: u64,
    list: &mut TrackerList,
    answered: Option<(&SupportedTracker, usize)>,
    now: Instant,
    at: SystemTime,
) -> bool {
    let one = answered
        .filter(|&(tracker, i)| list.entries.get(i).is_some_and(|e| &e.tracker == tracker))
        .filter(|_| index.writer == run && !list.unpublished);
    if let Some((tracker, i)) = one {
        let Some(&row) = index.at.get(tracker.url().as_str()) else {
            return false;
        };
        let value = list.row_value(&list.entries[i], now, at);
        let row = &mut rows[row];
        if (row.fails, row.next_announce) == value {
            return false;
        }
        (row.fails, row.next_announce) = value;
        return true;
    }
    index.writer = run;
    list.unpublished = false;
    let list = &*list;
    write_rows(
        rows,
        &list.entries,
        |entry| entry.tracker.url().as_str(),
        |entry| list.row_value(entry, now, at),
    )
}

/// Writes each entry's failures and next announce to the first row of its
/// URL, in the entries' order; an entry with no row is passed over. Says
/// whether a row changed.
fn write_rows<'a, E>(
    rows: &mut [TrackerAnnounce],
    entries: &'a [E],
    url: impl Fn(&'a E) -> &'a str,
    value: impl Fn(&'a E) -> (u8, Option<SystemTime>),
) -> bool {
    // The first row of each entry's URL, found in one pass over the rows.
    let mut first: HashMap<&str, Option<usize>> = entries.iter().map(|e| (url(e), None)).collect();
    for (i, row) in rows.iter().enumerate() {
        if let Some(at @ None) = first.get_mut(row.url.as_str()) {
            *at = Some(i);
        }
    }
    let mut modified = false;
    for entry in entries {
        let Some(&Some(i)) = first.get(url(entry)) else {
            continue;
        };
        let row = &mut rows[i];
        let value = value(entry);
        if (row.fails, row.next_announce) != value {
            (row.fails, row.next_announce) = value;
            modified = true;
        }
    }
    modified
}

#[cfg(test)]
mod availability_tests;
#[cfg(test)]
mod hold_tests;
#[cfg(test)]
mod i2p_every_tests;
#[cfg(test)]
mod i2p_tests;
#[cfg(test)]
mod reach_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod upkeep_tests;

#[cfg(test)]
mod handover_tests;

/// Why a tracker's URL gave no one to ask.
#[derive(Debug, thiserror::Error)]
enum UrlFault {
    #[error("missing host")]
    NoHost,
    #[error("missing port")]
    NoPort,
    #[error("the tracker was not announced to")]
    NotAsked,
    #[error("{name} is resolved where the leg exits, and UDP needs its address")]
    NamedAtExit { name: String },
    #[error("zero addresses returned looking up {host}")]
    NoAddress { host: url::Host<String> },
}
