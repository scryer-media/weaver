// SPDX-License-Identifier: GPL-3.0-or-later
//! WebSocket tracker announces use the same event state as UDP and HTTP.
use super::*;
use crate::core::peer_id::rtc_peer_id;
use crate::rtc::{Access, Unavailable};
use futures::SinkExt;
use std::sync::Weak;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use weaver_webrtc::budget::{Budget, Class, Grant};
mod actor;
mod pool;
pub(crate) use pool::Hub;
use pool::Socket;

#[cfg(test)]
mod capacity_tests;
#[cfg(test)]
pub(super) mod tests;
mod upgrade;
mod wire;
use crate::webtorrent::{INCOMING, OUTGOING, Remote, SOCKET_SPACE};
pub(super) use wire::Refusal;
const MEMBERS: usize = 250;
const FLOOR: Duration = Duration::from_secs(60);

fn reconnect(fails: u8, spread: u16) -> Duration {
    let base = 10_000u64 << fails.saturating_sub(1).min(9);
    let jitter = base * u64::from(spread) / (4 * u64::from(u16::MAX));
    Duration::from_millis((base + jitter).min(3_600_000))
}

fn backoff(fails: u8) -> Duration {
    reconnect(fails, u16::from_ne_bytes(random().unwrap_or_default()))
}

fn random<const N: usize>() -> anyhow::Result<[u8; N]> {
    let mut out = [0; N];
    aws_lc_rs::rand::fill(&mut out).map_err(|_| anyhow::anyhow!(AnnounceEnd::NoRandomness))?;
    Ok(out)
}
/// Membership of one torrent on one route, across shared tracker sockets.
#[derive(Default)]
pub(super) struct Credentials {
    active: Mutex<Registrations>,
    pub(super) run_stopped: tokio::sync::Notify,
}
#[derive(Default)]
struct Registrations {
    disabled: Option<Unavailable>,
    sockets: HashMap<(Id20, Url), Weak<Socket>>,
    // Before the first edit, the original tracker list is authoritative.
    replaced: Option<HashMap<Url, NamedBy>>,
}
impl Registrations {
    /// The socket that holds `hash`'s registration on `tracker`, while it
    /// is open or opening.
    fn live(&self, hash: Id20, tracker: &Url) -> Option<Arc<Socket>> {
        let socket = self.sockets.get(&(hash, tracker.clone()))?.upgrade()?;
        (!socket.closed.is_cancelled() && socket.members.lock().contains(&hash)).then_some(socket)
    }

    fn permits(&self, key: &Key) -> bool {
        self.disabled.is_none()
            && self
                .replaced
                .as_ref()
                .is_none_or(|urls| urls.get(&key.url) == Some(&key.trust))
    }
}
impl Credentials {
    pub(super) fn disabled(&self) -> Option<Unavailable> {
        self.active.lock().disabled
    }

    /// Whether `hash`'s registration on `tracker` is still held by a socket
    /// that is open or opening: a `stopped` is owed only there.
    pub(super) fn registered_on(&self, hash: Id20, tracker: &Url) -> bool {
        self.active.lock().live(hash, tracker).is_some()
    }

    /// What fires when the socket holding `hash`'s registration on
    /// `tracker` has ended and its rows have been rescheduled.
    #[cfg(test)]
    pub(super) fn socket_closed(&self, hash: Id20, tracker: &Url) -> Option<CancellationToken> {
        Some(self.active.lock().live(hash, tracker)?.closed.clone())
    }

    pub(super) fn settle_start(
        &self,
        owner: &Arc<TrackerComms>,
        url: Url,
        stats: impl Future<Output = TrackerCommsStats> + Send + 'static,
    ) {
        let socket = self.active.lock().sockets.remove(&(owner.info_hash, url));
        if let Some(socket) = socket.and_then(|weak| weak.upgrade()) {
            let hold = owner.stopped.hold(owner.peer(), &socket.key.url);
            socket.leave(owner.clone(), stats, Some(hold));
        }
    }

    // Freeze membership before extracting the sockets. Never go through
    // the pool to leave a registration: a move must use its original stream.
    pub(super) fn end(&self, runs: &[Arc<TrackerComms>], reason: Unavailable) {
        let sockets = {
            let mut active = self.active.lock();
            if active.disabled.is_some() {
                return;
            }
            active.disabled = Some(reason);
            std::mem::take(&mut active.sockets)
        };
        for run in runs {
            if let Some(endpoint) = run.status.0.protocols.rtc() {
                endpoint.end(run.info_hash);
            }
        }
        let Some(first) = runs.first() else { return };
        if sockets.is_empty() {
            return;
        }
        // A handover precedes removal. Only once the run stops has pause
        // named its closing peer tasks for run_ended(). Share one snapshot
        // across hashes and trackers, inside the existing departure deadline.
        let stats = if reason == Unavailable::Moved {
            let run = first.clone();
            let until = Instant::now() + run.stopped.run_end;
            async move {
                let stopped = run.status.0.signalling.run_stopped.notified();
                match tokio::time::timeout_at(until, stopped).await {
                    Ok(()) => run_ended_by(&run.stats, until).await,
                    Err(_) => run.stats.get(),
                }
            }
            .boxed()
        } else {
            futures::future::ready(first.stats.get()).boxed()
        }
        .shared();
        let by_hash: HashMap<_, _> = runs.iter().map(|run| (run.info_hash, run)).collect();
        let exits = sockets
            .into_iter()
            .filter_map(|(key, weak)| {
                let owner = *by_hash.get(&key.0)?;
                let socket = weak.upgrade()?;
                if !socket.members.lock().contains(&key.0) {
                    return None;
                }
                Some((key, socket.leave(owner.clone(), stats.clone(), None)))
            })
            .collect::<Vec<_>>();
        first.identity.announcing.closing_sockets(exits.into_iter());
    }

    pub(super) fn replace(
        &self,
        trackers: &[SupportedTracker],
        endpoint: Option<&dyn crate::rtc::RtcEndpoint>,
    ) {
        let urls: HashMap<_, _> = trackers
            .iter()
            .filter(|t| t.protocol.kind() == TrackerKind::WebSocket)
            .map(|t| (t.url.clone(), t.named_by))
            .collect();
        let mut active = self.active.lock();
        active.sockets.retain(|(hash, url), weak| {
            let keep = urls
                .get(url)
                .is_some_and(|trust| weak.upgrade().is_none_or(|s| s.key.trust == *trust));
            if !keep && let Some(endpoint) = endpoint {
                if urls.is_empty() {
                    endpoint.end(*hash);
                } else {
                    endpoint.trackers().forget(*hash, url);
                }
            }
            keep
        });
        active.replaced = Some(urls);
    }
}
pub(super) struct WsProtocol {
    clients: HttpClientsSlot,
    endpoint: Access,
    names: UdpTrackerClient,
    reachable: Reachable,
    allow_idna: bool,
}
impl WsProtocol {
    pub(super) fn new(net: &TrackerNet, clients: HttpClientsSlot, endpoint: Access) -> Self {
        Self {
            clients,
            endpoint,
            names: net.udp_client.clone(),
            reachable: net.reachable.clone(),
            allow_idna: net.allow_idna,
        }
    }
    async fn send(&self, ask: AnnounceAsk<'_>) -> anyhow::Result<Announced> {
        let credentials = &ask.owner.status.0.signalling;
        if let Some(reason) = credentials.active.lock().disabled {
            return Err(reason.into());
        }
        let endpoint = self.endpoint.as_ref().map_err(|e| *e)?;
        let event = ask
            .events
            .over(Leg::Unbound)
            .context(AnnounceEnd::NeverStarted)?;
        let peer = rtc_peer_id(ask.identity.peer_id);
        if event != Some(TrackerRequestEvent::Stopped) {
            if !ask.owner.list.lock().announcing {
                return Err(Unavailable::Moved.into());
            }
            endpoint.prepare(ask.info_hash, peer).await?;
            if !ask.owner.list.lock().announcing {
                return Err(Unavailable::Moved.into());
            }
            if let Some(reason) = credentials.active.lock().disabled {
                endpoint.end(ask.info_hash);
                return Err(reason.into());
            }
        }
        let wanted = match event {
            Some(TrackerRequestEvent::Stopped) => 0,
            Some(TrackerRequestEvent::Completed) => {
                endpoint.ready()?;
                0
            }
            Some(TrackerRequestEvent::Started | TrackerRequestEvent::Paused) | None => {
                endpoint.ready()?.min(10)
            }
        };
        let ctx = endpoint.trackers();
        let route = upgrade::Route {
            clients: self.clients.read().clone(),
            resolver: self.names.clone(),
            shape: &AnnounceShape::WEAVER,
            reachable: self.reachable.clone(),
            allow_idna: self.allow_idna,
        };
        let key = Key::of(&route, &ask);
        let (tx, rx) = oneshot::channel();
        let stopping = event == Some(TrackerRequestEvent::Stopped);
        let request = Request {
            hash: ask.info_hash,
            peer,
            event,
            stats: *ask.stats,
            wanted,
            owner: Arc::downgrade(ask.owner),
            departure: None,
            reply: tx,
        };
        let socket = {
            let mut active = credentials.active.lock();
            if let Some(reason) = active.disabled {
                return Err(reason.into());
            }
            let registered = active.permits(&key);
            anyhow::ensure!(registered || stopping, AnnounceEnd::Removed);
            if stopping {
                // A registration ends with its socket: a stop goes only on
                // the socket that still holds it, and never dials one.
                active
                    .live(ask.info_hash, &ask.tracker.url)
                    .context(AnnounceEnd::SocketEnded)?
            } else {
                let socket = ctx.pool().socket(
                    key,
                    route,
                    ask.info_hash,
                    ctx.budget(),
                    ask.owner.counts.clone(),
                );
                if registered {
                    active.sockets.insert(
                        (ask.info_hash, ask.tracker.url.clone()),
                        Arc::downgrade(&socket),
                    );
                }
                socket
            }
        };
        let reply = socket.dispatch(request, rx).await?;
        let mut accepted = Accepted::default();
        accepted.take(Leg::Unbound, event);
        Ok(Announced {
            peers: vec![],
            interval: Duration::from_secs(reply.interval.into())
                .min(tracker_comms_http::MAX_INTERVAL),
            min_interval: Duration::from_secs(reply.minimum.into())
                .clamp(FLOOR, tracker_comms_http::MAX_INTERVAL),
            seeders: reply.seeders,
            leechers: reply.leechers,
            downloaded: None,
            warning: reply
                .warning
                .as_deref()
                .map(|words| tracker_words(&ask.tracker.url, words)),
            seen_as: None,
            body_len: None,
            accepted,
        })
    }
}
impl TrackerProtocol for WsProtocol {
    fn kind(&self) -> TrackerKind {
        TrackerKind::WebSocket
    }
    fn classify(&self, cause: &(dyn std::error::Error + 'static)) -> Option<TrackerResult> {
        Some(match cause.downcast_ref::<CloseReason>()? {
            CloseReason::Timeout => TrackerResult::Timeout,
            CloseReason::Unreadable => TrackerResult::BadReply,
            CloseReason::Upgrade | CloseReason::Http(_) => TrackerResult::Refused,
            CloseReason::Closed
            | CloseReason::Reach
            | CloseReason::Connect
            | CloseReason::Budget => TrackerResult::Error,
        })
    }
    fn supports_paused(&self) -> bool {
        false
    }
    fn stop_each_registration(&self) -> bool {
        true
    }
    fn minimum(&self) -> Duration {
        FLOOR
    }
    fn retry(&self, fails: u8, interval: Duration) -> Duration {
        backoff(fails).max(FLOOR).max(interval)
    }
    fn announce<'a>(&'a self, ask: AnnounceAsk<'a>) -> BoxFuture<'a, anyhow::Result<Announced>> {
        self.send(ask).boxed()
    }
}
// Each session owns a separate hub. Live sockets retain both Arcs, so
// allocation identities cannot be recycled while a key is registered.
#[derive(Clone, Hash, PartialEq, Eq)]
struct Key {
    url: Url,
    trust: NamedBy,
    agent: String,
    shape: usize,
    client: usize,
    resolver: usize,
    allow_idna: bool,
}
impl Key {
    fn of(route: &upgrade::Route, ask: &AnnounceAsk<'_>) -> Self {
        Self {
            url: ask.tracker.url.clone(),
            trust: ask.tracker.named_by,
            agent: crate::client_name_and_version().to_owned(),
            shape: std::ptr::from_ref(route.shape) as usize,
            client: Arc::as_ptr(&route.clients) as *const () as usize,
            resolver: std::ptr::from_ref(route.resolver.resolver()) as *const () as usize,
            allow_idna: route.allow_idna,
        }
    }
}
struct Request {
    hash: Id20,
    peer: Id20,
    event: Option<TrackerRequestEvent>,
    stats: TrackerCommsStats,
    wanted: usize,
    owner: Weak<TrackerComms>,
    departure: Option<Arc<crate::identity::SocketExit>>,
    reply: oneshot::Sender<Result<Reply, Refused>>,
}
#[derive(Default)]
struct Reply {
    interval: u32,
    minimum: u32,
    seeders: Option<u32>,
    leechers: Option<u32>,
    // The tracker's `warning message`.
    warning: Option<String>,
}
// Never carry a request, URL, response body or transport error into a
// tracker row. Only the HTTP status and the failed operation are public.
#[derive(Clone, Copy, Debug, thiserror::Error)]
pub(super) enum CloseReason {
    #[error("WebSocket tracker closed the connection")]
    Closed,
    #[error("WebSocket tracker timed out")]
    Timeout,
    #[error("WebSocket tracker sent an unreadable reply")]
    Unreadable,
    #[error("WebSocket tracker refused upgrade (HTTP {0})")]
    Http(u16),
    #[error("WebSocket tracker refused upgrade")]
    Upgrade,
    #[error("WebSocket tracker route or DNS lookup failed")]
    Reach,
    #[error("WebSocket tracker connection or TLS negotiation failed")]
    Connect,
    #[error("WebSocket tracker signalling budget full")]
    Budget,
}

impl CloseReason {
    fn from_error(error: &anyhow::Error) -> Self {
        if let Some(reason) = error.downcast_ref::<Self>() {
            *reason
        } else if error.is::<tokio::time::error::Elapsed>() {
            Self::Timeout
        } else if let Some(e) = error.downcast_ref::<reqwest::Error>() {
            if e.is_timeout() {
                Self::Timeout
            } else {
                Self::Connect
            }
        } else if matches!(
            error.downcast_ref::<tokio_tungstenite::tungstenite::Error>(),
            Some(
                tokio_tungstenite::tungstenite::Error::Capacity(_)
                    | tokio_tungstenite::tungstenite::Error::Utf8(_)
            )
        ) {
            Self::Unreadable
        } else {
            Self::Closed
        }
    }
}

struct OutgoingAnswer {
    hash: Id20,
    to: Id20,
    offer_id: Id20,
    description: weaver_webrtc::sdp::Description,
    _space: Grant,
}

/// Why an announce did not go out over a WebSocket tracker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum AnnounceEnd {
    #[error("signalling randomness unavailable")]
    NoRandomness,
    #[error("tracker was never started")]
    NeverStarted,
    #[error("tracker removed")]
    Removed,
    #[error("WebSocket tracker registration ended with its socket")]
    SocketEnded,
    #[error("torrent ended")]
    TorrentEnded,
    #[error("endpoint unavailable")]
    NoEndpoint,
    #[error("registration ended")]
    RegistrationEnded,
    #[error("announce too large")]
    TooLarge,
}
