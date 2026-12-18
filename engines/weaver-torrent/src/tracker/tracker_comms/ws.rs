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
use weaver_webrtc::{
    budget::{Budget, Class},
    dtls::Identity as Certificate,
};
#[cfg(test)]
mod capacity_tests;
#[cfg(test)]
pub(super) mod tests;
mod upgrade;
mod wire;
use crate::webtorrent::{INCOMING, OUTGOING, READ_SPACE, Remote, SOCKET_SPACE, Space};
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
    aws_lc_rs::rand::fill(&mut out)
        .map_err(|_| anyhow::anyhow!("signalling randomness unavailable"))?;
    Ok(out)
}
/// Owned by one torrent on one route. Tracker sockets can be shared, keys cannot.
#[derive(Default)]
pub(super) struct Credentials {
    certificate: tokio::sync::Mutex<Option<Certificate>>,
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
                let final_counts = async {
                    run.status.0.signalling.run_stopped.notified().await;
                    run.stats.run_ended().await
                };
                tokio::time::timeout_at(until, final_counts)
                    .await
                    .unwrap_or_else(|_| run.stats.get())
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
                Some((key, socket.leave(owner.clone(), stats.clone())))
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
                .is_some_and(|trust| weak.upgrade().is_none_or(|s| s.trust == *trust));
            if !keep && let Some(endpoint) = endpoint {
                if urls.is_empty() {
                    endpoint.end(*hash);
                } else {
                    endpoint.signalling().end(*hash, Some(url));
                }
            }
            keep
        });
        active.replaced = Some(urls);
    }

    async fn current(&self) -> anyhow::Result<Certificate> {
        let mut cert = self.certificate.lock().await;
        let time = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)?
            .as_secs() as i64;
        if let Some(c) = cert.as_ref()
            && !c.needs_rotation(time)
        {
            return Ok(c.clone());
        }
        let fresh = tokio::task::spawn_blocking(move || Certificate::generate(time))
            .await?
            .map_err(|_| anyhow::anyhow!("certificate creation failed"))?;
        *cert = Some(fresh.clone());
        Ok(fresh)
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
            .context("tracker was never started")?;
        let peer = rtc_peer_id(ask.identity.peer_id);
        if event != Some(TrackerRequestEvent::Stopped) {
            endpoint.prepare(ask.info_hash, peer).await?;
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
            _ => endpoint
                .ready()?
                .min(10)
                .min(ask.owner.stats.peers_wanted()),
        };
        let ctx = endpoint.signalling();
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
        let cert = if matches!(event, None | Some(TrackerRequestEvent::Started)) {
            Some(credentials.current().await?)
        } else {
            None
        };
        let request = Request {
            hash: ask.info_hash,
            peer,
            event,
            stats: *ask.stats,
            cert,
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
            anyhow::ensure!(registered || stopping, "tracker removed");
            let socket = ctx.hub.socket(
                key,
                route,
                ask.info_hash,
                ctx.budget.clone(),
                ask.owner.counts.clone(),
            );
            if registered {
                active.sockets.insert(
                    (ask.info_hash, ask.tracker.url.clone()),
                    Arc::downgrade(&socket),
                );
            }
            socket
        };
        let queue = if stopping {
            &socket.stops
        } else {
            &socket.normal
        };
        queue.send(request).await.map_err(|_| socket.failure())?;
        // Mark cancellation synchronously. A retry can arrive before the
        // actor next polls the socket, even before it sees the first request.
        let mut waiting = AwaitingReply {
            socket: (!stopping).then_some(&socket),
            hash: ask.info_hash,
        };
        let reply = rx.await;
        waiting.socket = None;
        let reply = reply.map_err(|_| socket.failure())??;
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
            warning: None,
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
            _ => TrackerResult::Error,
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
    cert: Option<Certificate>,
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
}
#[derive(Default)]
pub(crate) struct Hub {
    pools: Arc<Mutex<HashMap<Key, Pool>>>,
    cancel: tokio_util::sync::CancellationToken,
}
impl Drop for Hub {
    fn drop(&mut self) {
        self.cancel.cancel()
    }
}
#[derive(Default)]
struct Pool {
    by_hash: HashMap<Id20, Arc<Socket>>,
    available: std::collections::BTreeMap<u64, Arc<Socket>>,
    next: u64,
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

struct Socket {
    reason: std::sync::OnceLock<CloseReason>,
    number: u64,
    trust: NamedBy,
    cancel: CancellationToken,
    closed: CancellationToken,
    stops: mpsc::Sender<Request>,
    normal: mpsc::Sender<Request>,
    members: Mutex<HashSet<Id20>>,
    // Replies carry no request id. A late reply from a previous run of a
    // hash must never satisfy its next started on this stream. The lifetime
    // total of active and retired memberships is bounded by MEMBERS.
    retired: Mutex<HashSet<Id20>>,
    reap: tokio::sync::Notify,
}

struct AwaitingReply<'a> {
    socket: Option<&'a Socket>,
    hash: Id20,
}
impl Drop for AwaitingReply<'_> {
    fn drop(&mut self) {
        if let Some(socket) = self.socket {
            socket.retired.lock().insert(self.hash);
            socket.reap.notify_one();
        }
    }
}
type Pools = Weak<Mutex<HashMap<Key, Pool>>>;
impl Hub {
    /// A lost UDP route invalidates the registrations on every old stream.
    /// Drain before cancelling so a concurrent rebind gets a fresh socket.
    pub(crate) fn route_lost(&self) {
        let pools = std::mem::take(&mut *self.pools.lock());
        for pool in pools.into_values() {
            for socket in pool.by_hash.into_values() {
                socket.cancel.cancel();
            }
        }
    }

    fn socket(
        &self,
        key: Key,
        route: upgrade::Route,
        hash: Id20,
        budget: Arc<Budget>,
        counts: Arc<TrackerStats>,
    ) -> Arc<Socket> {
        let mut pools = self.pools.lock();
        let pool = pools.entry(key.clone()).or_default();
        if let Some(s) = pool.by_hash.get(&hash)
            && !s.retired.lock().contains(&hash)
        {
            return s.clone();
        }
        let available = pool
            .available
            .values()
            .next()
            .filter(|s| !s.retired.lock().contains(&hash));
        let socket = match available {
            Some(s) => s.clone(),
            None => {
                let (stops, urgent) = mpsc::channel(MEMBERS);
                let (normal, regular) = mpsc::channel(MEMBERS);
                pool.next += 1;
                let s = Arc::new(Socket {
                    reason: Default::default(),
                    number: pool.next,
                    trust: key.trust,
                    cancel: self.cancel.child_token(),
                    closed: CancellationToken::new(),
                    stops,
                    normal,
                    members: Default::default(),
                    retired: Default::default(),
                    reap: Default::default(),
                });
                pool.available.insert(s.number, s.clone());
                let weak = Arc::downgrade(&self.pools);
                let cancel = s.cancel.clone();
                let closed = s.closed.clone().drop_guard();
                let task_socket = s.clone();
                tokio::spawn(async move {
                    let _closed = closed;
                    let mut actor = Actor {
                        key,
                        route,
                        budget,
                        counts,
                        weak,
                        socket: task_socket,
                        urgent,
                        regular,
                        rows: HashMap::new(),
                        answers: Default::default(),
                        preparing: Default::default(),
                    };
                    let result = tokio::select! {biased; _=cancel.cancelled()=>Ok(()), result=actor.run()=>result};
                    if let Err(error) = result {
                        let reason = CloseReason::from_error(&error);
                        let _ = actor.socket.reason.set(reason);
                        tracing::debug!(%reason, "WebSocket tracker connection ended");
                    }
                    actor.retire();
                });
                s
            }
        };
        pool.by_hash.insert(hash, socket.clone());
        let mut members = socket.members.lock();
        members.insert(hash);
        if members.len() + socket.retired.lock().len() >= MEMBERS {
            pool.available.remove(&socket.number);
        }
        drop(members);
        socket
    }
}

impl Socket {
    fn failure(&self) -> CloseReason {
        self.reason.get().copied().unwrap_or(CloseReason::Closed)
    }
    fn leave(
        self: Arc<Self>,
        owner: Arc<TrackerComms>,
        stats: impl std::future::Future<Output = TrackerCommsStats> + Send + 'static,
    ) -> Arc<crate::identity::SocketExit> {
        let bound = owner.stopped.timeout();
        let runtime = tokio::runtime::Handle::try_current()
            .ok()
            .filter(|_| !bound.is_zero());
        let Some(runtime) = runtime else {
            self.cancel.cancel();
            return Arc::new(crate::identity::SocketExit {
                done: self.closed.clone(),
                ..Default::default()
            });
        };
        let deadline = Instant::now() + bound;
        let exit = Arc::new(crate::identity::SocketExit::default());
        let (reply, written) = oneshot::channel();
        let running = owner.stopped.register();
        let done = exit.done.clone();
        let departing = exit.clone();
        let run = owner.clone();
        let mut request = Box::pin(stats.map(move |stats| Request {
            hash: run.info_hash,
            peer: rtc_peer_id(run.identity.peer_id),
            event: Some(TrackerRequestEvent::Stopped),
            stats,
            wanted: 0,
            cert: None,
            owner: Arc::downgrade(&run),
            departure: Some(departing),
            reply,
        }));
        // Queue ready stops immediately. Waiting for peer counters never
        // occupies the shared socket or blocks another torrent's stop.
        let queued = request
            .as_mut()
            .now_or_never()
            .map(|r| self.stops.try_send(r));
        runtime.spawn(async move {
            // Pin the old endpoint until the stop is flushed or its actor exits.
            let _running = running;
            let write = async {
                let pending = match queued {
                    None => Some(request.await),
                    Some(Err(err)) => Some(err.into_inner()),
                    Some(Ok(())) => None,
                };
                if let Some(request) = pending {
                    if owner.stopped.timeout().is_zero() || Instant::now() >= deadline {
                        return None;
                    }
                    self.stops.send(request).await.ok()?;
                }
                written.await.ok()?.ok()
            };
            if !matches!(tokio::time::timeout_at(deadline, write).await, Ok(Some(_))) {
                self.cancel.cancel();
                self.closed.cancelled().await;
            }
            done.cancel();
            drop(owner);
        });
        exit
    }
}

struct Row {
    peer: Id20,
    started: bool,
    event: Option<TrackerRequestEvent>,
    departure: Option<Request>,
    owner: Weak<TrackerComms>,
    pending: Option<oneshot::Sender<Result<Reply, Refused>>>,
    sent: Instant,
}
struct OutgoingAnswer {
    hash: Id20,
    to: Id20,
    offer_id: Id20,
    description: weaver_webrtc::sdp::Description,
    _space: Space,
}

struct Actor {
    key: Key,
    route: upgrade::Route,
    budget: Arc<Budget>,
    counts: Arc<TrackerStats>,
    weak: Pools,
    socket: Arc<Socket>,
    urgent: mpsc::Receiver<Request>,
    regular: mpsc::Receiver<Request>,
    rows: HashMap<Id20, Row>,
    answers: std::collections::VecDeque<OutgoingAnswer>,
    preparing: futures::stream::FuturesUnordered<BoxFuture<'static, Option<OutgoingAnswer>>>,
}
impl Actor {
    fn remove(&mut self, hash: Id20) -> bool {
        self.rows.remove(&hash);
        let Some(pools) = self.weak.upgrade() else {
            return true;
        };
        let mut all = pools.lock();
        let Some(pool) = all.get_mut(&self.key) else {
            return true;
        };
        if pool
            .by_hash
            .get(&hash)
            .is_some_and(|s| Arc::ptr_eq(s, &self.socket))
        {
            pool.by_hash.remove(&hash);
        }
        let mut members = self.socket.members.lock();
        members.remove(&hash);
        if members.is_empty() {
            if pool
                .available
                .get(&self.socket.number)
                .is_some_and(|s| Arc::ptr_eq(s, &self.socket))
            {
                pool.available.remove(&self.socket.number);
            }
            if pool.by_hash.is_empty() {
                all.remove(&self.key);
            }
            return true;
        }
        self.socket.retired.lock().insert(hash);
        false
    }
    fn retire(&mut self) {
        if let Some(pools) = self.weak.upgrade() {
            let mut all = pools.lock();
            if let Some(pool) = all.get_mut(&self.key) {
                for hash in self.socket.members.lock().drain() {
                    if pool
                        .by_hash
                        .get(&hash)
                        .is_some_and(|s| Arc::ptr_eq(s, &self.socket))
                    {
                        pool.by_hash.remove(&hash);
                    }
                }
                if pool
                    .available
                    .get(&self.socket.number)
                    .is_some_and(|s| Arc::ptr_eq(s, &self.socket))
                {
                    pool.available.remove(&self.socket.number);
                }
                if pool.by_hash.is_empty() {
                    all.remove(&self.key);
                }
            }
        }
        // A lost socket does not acknowledge anything. Wake the original
        // announcer, preserving its accepted events, floor and backoff.
        for row in self.rows.values() {
            if row.pending.is_none()
                && let Some(owner) = row.owner.upgrade()
            {
                let mut list = owner.list.lock();
                if let Some(entry) = list
                    .entries
                    .iter_mut()
                    .find(|e| e.tracker.url == self.key.url)
                    && entry.fails == 0
                {
                    entry.next_announce = entry
                        .next_announce
                        .min((row.sent + FLOOR).max(Instant::now() + backoff(1)));
                    owner.poke.notify_one();
                }
            }
        }
    }

    fn announce_text(&self, req: &Request) -> anyhow::Result<(String, usize)> {
        if req.wanted == 0 {
            return wire::encode(req, &[]);
        }
        let owner = req.owner.upgrade().context("torrent ended")?;
        let endpoint = owner
            .status
            .0
            .protocols
            .rtc()
            .context("endpoint unavailable")?;
        let cert = req.cert.as_ref().context("missing offer certificate")?;
        let offers = {
            let list = owner.list.lock();
            let active = owner.status.0.signalling.active.lock();
            anyhow::ensure!(
                list.announcing && active.permits(&self.key),
                "registration ended"
            );
            endpoint.offers(req.hash, &self.key.url, cert, req.wanted)?
        };
        let encoded = wire::encode(req, &offers);
        let used = encoded.as_ref().map_or(0, |(_, used)| *used);
        for unused in &offers[used..] {
            endpoint
                .signalling()
                .take(req.hash, &self.key.url, unused.id);
        }
        encoded
    }

    async fn send(&mut self, req: Request, stream: &mut upgrade::Stream) -> anyhow::Result<bool> {
        let now = Instant::now();
        let hash = req.hash;
        let stop = req.event == Some(TrackerRequestEvent::Stopped);
        // A stop can overtake a queued periodic announce. Never let that
        // stale request recreate the registration or remove its successor.
        if !self.socket.members.lock().contains(&hash) {
            if req.departure.is_some() {
                let _ = req.reply.send(Ok(Reply::default()));
            }
            return Ok(false);
        }
        if let Some(exit) = &req.departure {
            // Keep reading replies and servicing the other hashes while this
            // hash waits. The departing owner can already have dropped its
            // original reply receiver.
            if let Some(row) = self.rows.get_mut(&hash) {
                if row.pending.is_some() {
                    row.departure = Some(req);
                    return Ok(false);
                }
                if row.started {
                    exit.started
                        .store(true, std::sync::atomic::Ordering::Release);
                }
            }
            if !exit.started.load(std::sync::atomic::Ordering::Acquire) {
                let last = self.remove(hash);
                let _ = req.reply.send(Ok(Reply::default()));
                return Ok(last);
            }
        }
        if req.reply.is_closed()
            || (!stop
                && req.owner.upgrade().is_none_or(|owner| {
                    let active = owner.list.lock().announcing;
                    !active || !Self::registered(&owner, &self.key)
                }))
        {
            return Ok((stop || !self.rows.contains_key(&hash)) && self.remove(hash));
        }
        if let Some(row) = self.rows.get(&hash)
            && (row.peer != req.peer || (!stop && row.pending.is_some()))
        {
            // An ambiguous request cannot take down unrelated members.
            return Ok(false);
        }
        let Ok((text, used)) = self.announce_text(&req) else {
            // Nothing went on the wire. Keep an existing registration so
            // its next announce or stop still uses the same connection.
            return Ok(!self.rows.contains_key(&hash) && self.remove(hash));
        };
        tokio::time::timeout(COMPLETION_TIMEOUT, stream.send(Message::Text(text.into()))).await??;
        if used > 0
            && let Some(owner) = req.owner.upgrade()
            && let Some(rtc) = owner.status.0.protocols.rtc()
        {
            rtc.signalling()
                .offers_sent
                .fetch_add(used as u64, std::sync::atomic::Ordering::Relaxed);
        }
        if stop {
            let last = self.remove(hash);
            let _ = req.reply.send(Ok(Reply::default()));
            return Ok(last);
        }
        let row = self.rows.entry(hash).or_insert_with(|| Row {
            peer: req.peer,
            started: req.event != Some(TrackerRequestEvent::Started),
            event: req.event,
            departure: None,
            owner: req.owner.clone(),
            sent: now,
            pending: None,
        });
        row.sent = now;
        row.event = req.event;
        row.owner = req.owner;
        row.pending = Some(req.reply);
        Ok(false)
    }
    fn registered(owner: &TrackerComms, key: &Key) -> bool {
        owner.status.0.signalling.active.lock().permits(key)
    }

    fn deliver(&mut self, msg: wire::Incoming) -> Option<Request> {
        match msg {
            wire::Incoming::Reply(hash, reply) => {
                if let Some(row) = self.rows.get_mut(&hash)
                    && let Some(tx) = row.pending.take()
                {
                    if reply.is_ok() {
                        match row.event {
                            Some(TrackerRequestEvent::Started) => row.started = true,
                            Some(TrackerRequestEvent::Completed) => {
                                if let Some(owner) = row.owner.upgrade() {
                                    owner.identity.completion.sent();
                                }
                            }
                            _ => {}
                        }
                    }
                    let _ = tx.send(reply);
                    return row.departure.take();
                }
            }
            wire::Incoming::Signal {
                hash,
                peer,
                offer_id,
                answer,
                sdp,
            } => {
                let row = self.rows.get_mut(&hash)?;
                if peer == row.peer {
                    return None;
                }
                let owner = row.owner.upgrade()?;
                let active = owner.list.lock().announcing;
                if !active || !Self::registered(&owner, &self.key) {
                    return None;
                }
                let endpoint = owner.status.0.protocols.rtc()?;
                if !answer
                    && (self.answers.len() + self.preparing.len() >= MEMBERS
                        || !endpoint.permits(hash, peer)
                        || !endpoint.capacity().is_some_and(|room| room > 0)
                        || owner.stats.peers_wanted() == 0)
                {
                    return None;
                }
                let description = weaver_webrtc::sdp::Description::parse(&sdp, answer).ok()?;
                let signal = Remote {
                    peer,
                    id: offer_id,
                    description,
                };
                if answer {
                    endpoint.answered(hash, &self.key.url, signal);
                } else {
                    let space = self.budget.reserve_with_headroom(
                        Class::Signalling,
                        OUTGOING,
                        INCOMING + SOCKET_SPACE,
                    )?;
                    let to = signal.peer;
                    let key = self.key.clone();
                    self.preparing.push(
                        async move {
                            if !Self::registered(&owner, &key) {
                                return None;
                            }
                            let endpoint = owner.status.0.protocols.rtc()?;
                            let description =
                                endpoint.receive_offer(hash, &key.url, signal).await?;
                            Some(OutgoingAnswer {
                                hash,
                                to,
                                offer_id,
                                description,
                                _space: Space(Some(space)),
                            })
                        }
                        .boxed(),
                    );
                }
            }
            wire::Incoming::Unassigned => self.counts.unassigned_refusal(),
        }
        None
    }
    fn next_answer(&mut self) -> Option<(String, Arc<TrackerComms>)> {
        // A row is installed only after our first announce was flushed.
        // Revalidate here since a stop can overtake the queued answer.
        while let Some(reply) = self.answers.pop_front() {
            let Some(row) = self.rows.get(&reply.hash) else {
                continue;
            };
            let Some(owner) = row.owner.upgrade() else {
                continue;
            };
            if row.departure.is_none()
                && owner.list.lock().announcing
                && Self::registered(&owner, &self.key)
                && owner
                    .status
                    .0
                    .protocols
                    .rtc()
                    .is_some_and(|rtc| rtc.ready().is_ok())
                && let Some(text) = wire::answer(
                    reply.hash,
                    row.peer,
                    &reply,
                    owner.stats.get().announced_left(),
                )
            {
                return Some((text, owner));
            }
        }
        None
    }
    fn sweep(&mut self, _now: Instant) -> bool {
        let mut gone = vec![];
        for (&hash, row) in &mut self.rows {
            let owner = row.owner.upgrade();
            // A departing hash has its own deadline and may still be owed
            // the reply to an announce the old run no longer drives.
            if row.departure.is_some()
                || owner
                    .as_ref()
                    .is_some_and(|owner| owner.status.0.signalling.active.lock().disabled.is_some())
            {
                continue;
            }
            // Retired hashes cannot rejoin this stream, so a delayed reply
            // cannot be mistaken for the next run's acknowledgement.
            if self.socket.retired.lock().contains(&hash)
                || row.pending.as_ref().is_some_and(oneshot::Sender::is_closed)
                || owner.is_none_or(|owner| !Self::registered(&owner, &self.key))
            {
                gone.push(hash)
            }
        }
        gone.into_iter().any(|hash| self.remove(hash))
    }
    async fn run(&mut self) -> anyhow::Result<()> {
        // Reserve writes for the socket's lifetime, including urgent stops.
        let _space = Space(Some(
            self.budget
                .reserve_with_headroom(Class::Signalling, SOCKET_SPACE, INCOMING)
                .ok_or(CloseReason::Budget)?,
        ));
        let mut reading = None;
        let (mut stream, _client) =
            tokio::time::timeout(COMPLETION_TIMEOUT, self.route.connect(&self.key))
                .await?
                .map_err(|error| {
                    if error.is::<CloseReason>() || error.is::<reqwest::Error>() {
                        CloseReason::from_error(&error)
                    } else {
                        CloseReason::Reach
                    }
                })?;
        let mut send_at = Instant::now();
        let mut ping = send_at + FLOOR;
        let mut awaiting_pong = false;
        let mut sweep = send_at + COMPLETION_TIMEOUT;
        let mut read_at = send_at;
        let mut bad = 0;
        let mut prefer_answer = true;
        loop {
            // A cancelled next() can leave a partial frame in the codec.
            // Retain its credit until the complete message has been handled.
            if reading.is_none() {
                reading = self
                    .budget
                    .reserve(Class::Signalling, INCOMING)
                    .map(|g| Space(Some(g)));
            }
            tokio::select! {
                biased;
                Some(req) = self.urgent.recv() => {
                    if self.send(req, &mut stream).await? { break }
                }
                _ = self.socket.reap.notified() => {
                    if self.sweep(Instant::now()) { break }
                }
                _ = tokio::time::sleep_until(sweep) => {
                    if self.sweep(Instant::now()) { break }
                    sweep = Instant::now() + COMPLETION_TIMEOUT;
                }
                _ = tokio::time::sleep_until(ping) => {
                    if awaiting_pong {
                        return Err(CloseReason::Timeout.into());
                    }
                    let write = stream.send(Message::Ping(Default::default()));
                    tokio::time::timeout(COMPLETION_TIMEOUT, write).await??;
                    awaiting_pong = true;
                    ping = Instant::now() + COMPLETION_TIMEOUT;
                }
                _ = tokio::time::sleep_until(send_at), if !self.answers.is_empty() && (prefer_answer || self.regular.is_empty()) => {
                    if let Some((text,owner)) = self.next_answer() {
                        tokio::time::timeout(COMPLETION_TIMEOUT, stream.send(Message::Text(text.into()))).await??;
                        send_at = Instant::now() + Duration::from_millis(50);
                        if let Some(rtc) = owner.status.0.protocols.rtc() {
                            rtc.signalling().answers_sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        prefer_answer = false;
                    }
                }
                Some(answer)=self.preparing.next(), if !self.preparing.is_empty()=>{
                    if let Some(answer)=answer {self.answers.push_back(answer);}
                }
                Some(req) = async {
                    if send_at > Instant::now() { tokio::time::sleep_until(send_at).await }
                    self.regular.recv().await
                } => {
                    if self.send(req, &mut stream).await? { break }
                    prefer_answer = true;
                    send_at = Instant::now() + Duration::from_millis(50);
                }
                _ = READ_SPACE.notified(), if reading.is_none() => continue,
                packet = async {
                    if read_at > Instant::now() { tokio::time::sleep_until(read_at).await }
                    stream.next().await
                }, if reading.is_some() => {
                    let _message = reading.take();
                    let Some(packet) = packet else { break };
                    awaiting_pong = false;
                    ping = Instant::now() + FLOOR;
                    read_at = Instant::now() + Duration::from_millis(10);
                    let msg = match packet.inspect_err(|error| {
                        use tokio_tungstenite::tungstenite::Error;
                        if matches!(error, Error::Capacity(_) | Error::Utf8(_)) {
                            self.counts.unreadable_message();
                        }
                    })? {
                        Message::Text(text) => wire::decode(&text),
                        Message::Binary(data) => std::str::from_utf8(&data).ok().and_then(wire::decode),
                        Message::Ping(_) => {
                            tokio::time::timeout(COMPLETION_TIMEOUT, stream.flush()).await??;
                            continue
                        }
                        Message::Close(_) => break,
                        _ => continue,
                    };
                    if let Some(msg) = msg {
                        bad = 0;
                        if let Some(stop) = self.deliver(msg)
                            && self.send(stop, &mut stream).await? { break }
                    } else {
                        self.counts.unreadable_message();
                        bad += 1;
                        if bad >= 10 { return Err(CloseReason::Unreadable.into()) }
                    }
                }
            }
        }
        Ok(())
    }
}
