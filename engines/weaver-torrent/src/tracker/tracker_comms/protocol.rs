// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! How a tracker is spoken to. Each protocol is one [`TrackerProtocol`], and
//! one table, [`TrackerProtocols`], maps a URL scheme to the protocol that
//! speaks it. The tracker task asks a tracker's protocol;
//! they never ask which protocol it is. A new protocol is one impl and one
//! row of [`TrackerProtocols::new`].

use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::{Mutex, RwLock};
use url::Url;
use weaver_model::UrlScheme;
use weaver_tunnel::i2p::session::Caller;

use crate::Identity;
use crate::core::hash_id::Id20;
use crate::core::net::HttpClients;
use crate::peer_handle::PeerHandle;
use crate::session_stats::tracker::{TrackerKind, TrackerResult};
use crate::tracker::shape::AnnounceShape;
use crate::tracker::tracker_comms_http::TrackerRequestEvent;
use crate::tracker::tracker_comms_udp::UdpTrackerClient;

use super::{
    Announced, Events, HttpAnnounces, HttpTracker, Leg, ListenPort, Reachable, SupportedTracker,
    TrackerCommsStats, TrackerPeer, TrackerTimeouts, UdpTracker,
};

/// A turn an announce holds while it is out, handed on once dropped.
pub(super) type Turn = Box<dyn Send>;

/// One protocol trackers are spoken to over.
pub(super) trait TrackerProtocol: Send + Sync {
    /// What its requests are counted under.
    fn kind(&self) -> TrackerKind;
    fn minimum(&self) -> std::time::Duration {
        super::MIN_ANNOUNCE_INTERVAL
    }
    fn retry(&self, fails: u8, interval: std::time::Duration) -> std::time::Duration {
        super::retry_delay(fails, interval)
    }
    fn supports_paused(&self) -> bool {
        true
    }
    /// Each accepted registration on a shared stream needs its own stop.
    fn stop_each_registration(&self) -> bool {
        false
    }

    /// The turn an announce waits for before it goes out, outside its time
    /// limit; None when it waits for none. `event` is whether the announce
    /// carries an event.
    fn gate(&self, _event: bool) -> Option<BoxFuture<'_, Turn>> {
        None
    }

    /// One announce, over every leg its events name, as one answer.
    fn announce<'a>(&'a self, ask: AnnounceAsk<'a>) -> BoxFuture<'a, anyhow::Result<Announced>>;

    /// Whether its announces bound each of their own parts; when not, an
    /// announce is bound whole by its completion timeout.
    fn times_its_parts(&self) -> bool {
        false
    }

    /// What a cause of a failed request is counted as, when it is one of
    /// this protocol's own; None leaves it to the causes every protocol
    /// shares.
    fn classify(&self, _cause: &(dyn std::error::Error + 'static)) -> Option<TrackerResult> {
        None
    }
}

/// The corrupt and redundant bytes counted when each tracker last heard
/// `started` over each leg.
pub(super) type StartedAt = std::collections::HashMap<(Url, Leg), (u64, u64)>;

/// What an announce is sent with.
pub(super) struct AnnounceAsk<'a> {
    pub owner: &'a Arc<super::TrackerComms>,
    pub tracker: &'a SupportedTracker,
    pub info_hash: Id20,
    pub identity: &'a Identity,
    pub events: Events,
    pub stats: &'a TrackerCommsStats,
    /// The ports peers reach the session on, read as the announce goes out.
    pub ports: &'a ListenPort,
    /// The corrupt and redundant bytes counted when each tracker last heard
    /// `started` over each leg.
    pub started_at: &'a Mutex<StartedAt>,
    /// The session's completion timeout for an announce.
    pub completion: std::time::Duration,
}

impl AnnounceAsk<'_> {
    /// The corrupt and redundant bytes counted since the tracker last heard
    /// `started` over `leg`; an announce that is `started` begins the count
    /// again. A leg that heard no `started` from this run hears none
    /// counted.
    pub fn since_started(&self, leg: Leg, event: Option<TrackerRequestEvent>) -> (u64, u64) {
        let now = (self.stats.corrupt_bytes, self.stats.redundant_bytes);
        let mut started_at = self.started_at.lock();
        let key = (self.tracker.url.clone(), leg);
        if event == Some(TrackerRequestEvent::Started) {
            started_at.insert(key.clone(), now);
        }
        let (corrupt, redundant) = started_at.get(&key).copied().unwrap_or(now);
        (
            now.0.saturating_sub(corrupt),
            now.1.saturating_sub(redundant),
        )
    }
}

/// What a torrent's trackers are reached through.
pub struct TrackerNet {
    pub http_clients: Arc<dyn HttpClients>,
    /// Every address a tracker is asked at, on every hop, passes it.
    pub reachable: Reachable,
    /// Speaks to UDP trackers, and its resolver looks up the name of every
    /// tracker, HTTP or UDP.
    pub udp_client: UdpTrackerClient,
    /// The turns HTTP announces wait for, shared across the session.
    pub http_announces: HttpAnnounces,
    /// Whether an HTTP tracker whose host has an internationalized label may
    /// be asked.
    pub allow_idna: bool,
    /// What the session's peer transports add to its announces.
    pub(crate) contributions: AnnounceContributions,
    /// How long its announces may take.
    pub(crate) timeouts: TrackerTimeouts,
    /// Whom its HTTP announces on I2P open their streams for: the torrent
    /// once it runs under its id, [`Caller::SHARED`] before.
    pub(crate) i2p_caller: Caller,
}

/// What a peer transport adds to an announce: an I2P transport its
/// destination to an I2P tracker (libtorrent 2.0 adds
/// `&ip=<destination>.i2p`, src/http_tracker_connection.cpp:173-183), a
/// WebTorrent transport its offers to a WebSocket tracker. A protocol asks
/// each contribution for what it carries; one that adds nothing leaves the
/// announce byte for byte as it was.
pub(crate) trait AnnounceContribution: Send + Sync {
    /// Whether an announce to `tracker`, one only a transport reaches (see
    /// [`AnnounceContributions::may_announce`]), may go out over this one
    /// now.
    fn carries(&self, _tracker: &Url) -> bool {
        false
    }

    /// Whether this transport is the one that reaches `tracker`, whether
    /// or not it [`carries`](Self::carries) an announce to it now.
    fn takes(&self, _tracker: &Url) -> bool {
        false
    }

    /// The arguments it adds to an HTTP announce to `tracker`, after the
    /// shape's own.
    fn http_args(&self, _tracker: &Url, _args: &mut AnnounceArgs<'_>) {}

    /// The handle of `peer`, a peer of its own kind a tracker named; None
    /// for any other, and for one it does not take.
    fn handle(&self, _peer: TrackerPeer) -> Option<PeerHandle> {
        None
    }

    /// What speaks to the UDP trackers it [`takes`](Self::takes), over its
    /// datagrams.
    fn udp(&self) -> Option<&crate::i2p::udp::UdpTrackers> {
        None
    }

    /// Ready once it has a destination to announce to I2P trackers, at once
    /// while it has one; never for a transport that has none to have.
    fn i2p_ready(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
}

/// The query of an HTTP announce, which a contribution adds arguments to,
/// each escaped as the announce's shape escapes its own.
pub(crate) struct AnnounceArgs<'a> {
    shape: &'a AnnounceShape,
    query: &'a mut String,
}

impl AnnounceArgs<'_> {
    /// `name=value` added as given, unescaped.
    pub fn push_raw(&mut self, name: &str, value: &str) {
        self.shape.push_raw(self.query, name, value);
    }

    /// `name=value` added, `value` escaped.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "no transport adds to an announce yet")
    )]
    pub fn push(&mut self, name: &str, value: &[u8]) {
        self.shape.push_arg(self.query, name, value);
    }
}

/// The contributions of the session's peer transports, in order. None by
/// default: TCP and uTP add nothing to an announce.
#[derive(Clone)]
pub(crate) struct AnnounceContributions(Arc<[Arc<dyn AnnounceContribution>]>, crate::rtc::Access);

impl Default for AnnounceContributions {
    fn default() -> Self {
        Self::new(Vec::new())
    }
}

impl AnnounceContributions {
    const DEFAULT_RTC: crate::rtc::Access = Err(crate::rtc::Unavailable::Disabled);

    pub fn new(contributions: Vec<Arc<dyn AnnounceContribution>>) -> Self {
        Self(contributions.into(), Self::DEFAULT_RTC)
    }

    pub(crate) fn with_rtc(mut self, endpoint: crate::rtc::Access) -> Self {
        self.1 = endpoint;
        self
    }

    /// Whether an announce to `tracker` may go out now. A tracker whose host
    /// is on I2P is reached only over the I2P transport, and only while it
    /// has a destination to announce (see [`Self::i2p_ready`]); any other
    /// tracker may.
    pub(crate) fn may_announce(&self, tracker: &Url) -> bool {
        !on_i2p(tracker) || self.0.iter().any(|c| c.carries(tracker))
    }

    /// Whether any transport reaches `tracker`: false for a tracker on I2P
    /// when the session's route has no I2P, so no announce to it ever goes
    /// out (libtorrent `no_i2p_router`, src/http_connection.cpp:160-167 at
    /// v2.0.15).
    pub(crate) fn reaches(&self, tracker: &Url) -> bool {
        !on_i2p(tracker) || self.0.iter().any(|c| c.takes(tracker))
    }

    /// Ready once a transport has a destination to announce to I2P
    /// trackers.
    pub(super) async fn i2p_ready(&self) {
        let mut ready: futures::stream::FuturesUnordered<_> =
            self.0.iter().map(|c| c.i2p_ready()).collect();
        if futures::StreamExt::next(&mut ready).await.is_none() {
            // No transport reaches I2P.
            std::future::pending::<()>().await;
        }
    }

    /// The handle of `peer`, a peer a tracker named: one at an address as
    /// the session names it, one of a transport's kind as that transport
    /// takes it; None when no transport takes it.
    pub(crate) fn handle(&self, peer: TrackerPeer) -> Option<PeerHandle> {
        match peer.addr() {
            Some(addr) => Some(PeerHandle::from(addr)),
            None => self.0.iter().find_map(|c| c.handle(peer)),
        }
    }

    /// What speaks to `tracker`, a UDP tracker a transport takes, over
    /// that transport's datagrams.
    pub(crate) fn udp(&self, tracker: &Url) -> Option<&crate::i2p::udp::UdpTrackers> {
        self.0
            .iter()
            .filter(|c| c.takes(tracker))
            .find_map(|c| c.udp())
    }

    /// The arguments each adds to an HTTP announce to `tracker`, onto its
    /// `query`, written in `shape`.
    pub(crate) fn http_query(&self, tracker: &Url, shape: &AnnounceShape, query: &mut String) {
        for contribution in self.0.iter() {
            contribution.http_args(tracker, &mut AnnounceArgs { shape, query });
        }
    }
}

/// The HTTP clients HTTP trackers are asked over, which the task may
/// switch (see [`super::TrackerTask::switch_to`]).
pub(super) type HttpClientsSlot = Arc<RwLock<Arc<dyn HttpClients>>>;

/// Whom HTTP announces on I2P open their streams for, which the task may
/// switch (see [`super::TrackerTask::switch_caller`]).
pub(super) type CallerSlot = Arc<RwLock<Caller>>;

/// A protocol of the table, by what speaks it.
#[derive(Clone, Copy)]
enum Spoken {
    Http,
    Udp,
    WebSocket,
}

/// The schemes the session announces over, each with the protocol that
/// speaks it: the one list [`TrackerProtocols::new`] and a torrent's
/// analysis ([`crate::analysis::Scheme::announces`]) read.
const SCHEMES: [(UrlScheme, Spoken); 5] = [
    (UrlScheme::Http, Spoken::Http),
    (UrlScheme::Https, Spoken::Http),
    (UrlScheme::Udp, Spoken::Udp),
    (UrlScheme::Ws, Spoken::WebSocket),
    (UrlScheme::Wss, Spoken::WebSocket),
];

pub(super) fn websocket(scheme: UrlScheme) -> bool {
    SCHEMES
        .iter()
        .any(|(name, spoken)| *name == scheme && matches!(spoken, Spoken::WebSocket))
}

impl crate::tracker::Tracker {
    pub(crate) fn is_websocket(&self) -> bool {
        websocket(UrlScheme::of(self.url.scheme()))
    }
}

/// Analysis without a live route uses the default transport setting.
pub(crate) fn announces_over(scheme: UrlScheme) -> bool {
    SCHEMES.iter().any(|(named, spoken)| {
        *named == scheme
            && (!matches!(spoken, Spoken::WebSocket) || AnnounceContributions::DEFAULT_RTC.is_ok())
    })
}

/// The protocols a torrent's trackers are spoken to over, by URL scheme.
/// Clones share the protocols.
#[derive(Clone)]
pub struct TrackerProtocols {
    rows: Arc<[(UrlScheme, Arc<dyn TrackerProtocol>)]>,
    /// What its HTTP trackers are asked over, when it speaks HTTP.
    http_clients: Option<HttpClientsSlot>,
    /// Whom its HTTP announces on I2P are for, when it speaks HTTP.
    i2p_caller: Option<CallerSlot>,
    /// What the session's peer transports add to its announces, and how
    /// they take the peers of their kinds that trackers name.
    contributions: AnnounceContributions,
    /// How long its announces may take.
    timeouts: TrackerTimeouts,
}

/// Whether `tracker`'s host is on I2P (libtorrent 2.0.15 `is_i2p_url`).
pub(crate) fn on_i2p(tracker: &Url) -> bool {
    tracker
        .host_str()
        .is_some_and(crate::core::net::is_i2p_name)
}

impl TrackerProtocols {
    /// Keep WebSocket rows visible even when the torrent has no eligible endpoint.
    pub fn new(net: TrackerNet) -> Self {
        let clients: HttpClientsSlot = Arc::new(RwLock::new(net.http_clients.clone()));
        let caller: CallerSlot = Arc::new(RwLock::new(net.i2p_caller));
        let http: Arc<dyn TrackerProtocol> =
            Arc::new(HttpTracker::new(&net, clients.clone(), caller.clone()));
        let udp: Arc<dyn TrackerProtocol> = Arc::new(UdpTracker::new(&net));
        let ws: Arc<dyn TrackerProtocol> = Arc::new(super::ws::WsProtocol::new(
            &net,
            clients.clone(),
            net.contributions.1.clone(),
        ));
        let rows = SCHEMES
            .iter()
            .map(|&(scheme, spoken)| {
                let protocol = match spoken {
                    Spoken::Http => http.clone(),
                    Spoken::Udp => udp.clone(),
                    Spoken::WebSocket => ws.clone(),
                };
                (scheme, protocol)
            })
            .collect();
        Self {
            http_clients: Some(clients),
            i2p_caller: Some(caller),
            contributions: net.contributions,
            timeouts: net.timeouts,
            ..Self::from_rows(rows)
        }
    }

    pub(super) fn from_rows(rows: Vec<(UrlScheme, Arc<dyn TrackerProtocol>)>) -> Self {
        Self {
            rows: rows.into(),
            http_clients: None,
            i2p_caller: None,
            contributions: Default::default(),
            timeouts: TrackerTimeouts::default(),
        }
    }

    /// How long its announces may take.
    pub(super) fn timeouts(&self) -> TrackerTimeouts {
        self.timeouts
    }

    /// Its table with `contributions` in place of none.
    #[cfg(test)]
    pub(super) fn with_contributions(self, contributions: AnnounceContributions) -> Self {
        Self {
            contributions,
            ..self
        }
    }

    /// What the session's peer transports add to its announces.
    pub(super) fn contributions(&self) -> &AnnounceContributions {
        &self.contributions
    }

    /// The route endpoint that wakes WebSocket trackers when UDP returns.
    pub(super) fn rtc(&self) -> Option<&dyn crate::rtc::RtcEndpoint> {
        self.contributions.1.as_deref().ok()
    }

    /// Keep the row, with its reason, without making it a candidate.
    /// A route temporarily without UDP still has an endpoint and can wake.
    pub(super) fn not_used(&self, url: &Url) -> Option<crate::rtc::Unavailable> {
        if !websocket(UrlScheme::of(url.scheme())) {
            return None;
        }
        if on_i2p(url) {
            return Some(crate::rtc::Unavailable::I2p);
        }
        self.contributions.1.as_ref().err().copied()
    }

    /// Its HTTP trackers are asked over `clients` from the next request on.
    pub(super) fn switch_http_clients(&self, clients: Arc<dyn HttpClients>) {
        if let Some(slot) = &self.http_clients {
            *slot.write() = clients;
        }
    }

    /// Its HTTP announces on I2P are for `caller` from the next one on.
    pub(super) fn switch_i2p_caller(&self, caller: Caller) {
        if let Some(slot) = &self.i2p_caller {
            *slot.write() = caller;
        }
    }

    /// The protocol `tracker` is spoken to over, None when the session
    /// speaks none for its scheme. A tracker on I2P is spoken to over plain
    /// HTTP or over UDP (proposal 160, as i2psnark speaks it), never TLS. A
    /// WebSocket tracker on I2P keeps its row, which [`Self::not_used`]
    /// marks as never used.
    pub(super) fn of(&self, tracker: &Url) -> Option<&Arc<dyn TrackerProtocol>> {
        let scheme = UrlScheme::of(tracker.scheme());
        if on_i2p(tracker) && scheme == UrlScheme::Https {
            return None;
        }
        self.rows
            .iter()
            .find(|(named, _)| *named == scheme)
            .map(|(_, protocol)| protocol)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // A transport that adds an argument to every HTTP announce.
    struct Adds;

    impl AnnounceContribution for Adds {
        fn http_args(&self, _: &Url, args: &mut AnnounceArgs<'_>) {
            args.push("ip", b"a b.i2p");
        }
    }

    // The table and the analysis read one list: every scheme the analysis
    // says is announced to has a row, and none other.
    #[test]
    fn the_table_and_the_analysis_read_one_scheme_list() {
        use crate::analysis::Scheme;
        for scheme in [
            Scheme::Http,
            Scheme::Https,
            Scheme::Udp,
            Scheme::Ws,
            Scheme::Wss,
            Scheme::Other,
            Scheme::Invalid,
        ] {
            assert_eq!(
                scheme.announces(),
                announces_over(UrlScheme::of(scheme.as_str())),
                "{scheme:?}"
            );
        }
        assert_eq!(
            SCHEMES.map(|(scheme, _)| scheme.as_str()),
            ["http", "https", "udp", "ws", "wss"]
        );
    }

    // With no transport that adds to it, an announce's query is the shape's
    // own, byte for byte; one that adds goes after it, escaped as the shape
    // escapes.
    #[test]
    fn contributions_follow_the_shapes_query_and_none_leave_it_as_it_was() {
        let url: Url = "http://tracker.test/announce".parse().unwrap();
        let shape = &AnnounceShape::WEAVER;
        let mut query = "info_hash=%01&port=6881".to_owned();
        AnnounceContributions::default().http_query(&url, shape, &mut query);
        assert_eq!(query, "info_hash=%01&port=6881");
        AnnounceContributions::new(vec![Arc::new(Adds)]).http_query(&url, shape, &mut query);
        assert_eq!(query, "info_hash=%01&port=6881&ip=a%20b.i2p");
    }
}
