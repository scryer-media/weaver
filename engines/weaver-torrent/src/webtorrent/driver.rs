// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One lazy driver per route. Only the driver's runtime runs connection
//! setup, cryptography and transport timers. Its peers share that runtime.
use super::{
    LocalOffer, Remote, Signalling,
    addresses::RouteAddresses,
    channel::Channel,
    port::{Destination, Packet, Port, Shared},
};
use crate::{
    Session,
    core::hash_id::Id20,
    listen::Accept,
    network::{Resolver, SocketFactory},
    rtc::{Offer, RtcEndpoint, Unavailable},
    stream_connect::{ConnectionKind, Link},
    tracker::ListenPort,
};
use futures::future::BoxFuture;
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, LazyLock, OnceLock, Weak,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime},
};
use tokio::{
    runtime::Handle,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;
use url::Url;
use weaver_webrtc::{
    connection::{Connection, Reason, Setup, State},
    dtls::Identity,
    ice::SentOffer,
    sctp::Reason as Sctp,
    sdp::{Allowed, Description},
};

thread_local! {
    static DRIVER: std::cell::Cell<bool> = const {std::cell::Cell::new(false)};
}
pub(crate) fn on_driver_thread() -> bool {
    DRIVER.get()
}
static SETUPS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(256)));
const STATES: [&str; 5] = [
    "connections_checking",
    "connections_securing",
    "connections_opening",
    "connections_open",
    "connections_closing",
];
const ENDS: [&str; 10] = [
    "ended_budget",
    "ended_consent",
    "ended_setup_timeout",
    "ended_role",
    "ended_local_identity",
    "ended_link_mtu",
    "ended_dtls",
    "ended_sctp",
    "ended_peer_closed",
    "ended_shutdown",
];
// Keep the last setup stage through Closing, including an abort before
// the data channel opened. A successful admission is never a setup loss.
#[derive(Clone, Copy, Debug)]
enum Stage {
    NoCandidate,
    Ice,
    Dtls,
    Opening,
    Open,
}

const TIMEOUTS: [&str; 4] = [
    "setup_timeout_no_candidate",
    "setup_timeout_ice",
    "setup_timeout_dtls",
    "setup_timeout_opening",
];
const SCTP_ENDS: [&str; 8] = [
    "sctp_invalid_config",
    "sctp_timeout",
    "sctp_retransmissions",
    "sctp_channel",
    "sctp_text",
    "sctp_protocol",
    "sctp_peer_abort",
    "sctp_shutdown",
];

#[derive(Default)]
pub(super) struct Metrics {
    states: [AtomicU64; 5],
    ended: [AtomicU64; ENDS.len()],
    timeouts: [AtomicU64; TIMEOUTS.len()],
    sctp: [AtomicU64; SCTP_ENDS.len()],
    user_abort: AtomicU64,
    before_open: AtomicU64,
    after_open: AtomicU64,
    dropped: AtomicU64,
    resends: AtomicU64,
    moves: AtomicU64,
    answered: AtomicU64,
}
impl Metrics {
    pub fn drop_packet(&self) {
        self.dropped.fetch_add(1, Relaxed);
    }
    fn ended(&self, reason: Reason, stage: Stage) {
        let idx = match reason {
            Reason::Budget => 0,
            Reason::Consent => 1,
            Reason::SetupTimeout => {
                let phase = match stage {
                    Stage::NoCandidate => 0,
                    Stage::Ice => 1,
                    Stage::Dtls => 2,
                    Stage::Opening | Stage::Open => 3,
                };
                self.timeouts[phase].fetch_add(1, Relaxed);
                2
            }
            Reason::Role => 3,
            Reason::LocalIdentity => 4,
            Reason::LinkMtu => 5,
            Reason::Dtls(_) => 6,
            Reason::Sctp(cause) => {
                let kind = match cause {
                    Sctp::InvalidConfig => 0,
                    Sctp::Timeout => 1,
                    Sctp::Retransmissions => 2,
                    Sctp::Channel => 3,
                    Sctp::Text => 4,
                    Sctp::Protocol => 5,
                    Sctp::PeerAbort => 6,
                    Sctp::PeerUserAbort => {
                        self.user_abort.fetch_add(1, Relaxed);
                        6
                    }
                    Sctp::Shutdown => 7,
                };
                self.sctp[kind].fetch_add(1, Relaxed);
                if matches!(stage, Stage::Open) {
                    self.after_open.fetch_add(1, Relaxed);
                } else {
                    self.before_open.fetch_add(1, Relaxed);
                }
                7
            }
            Reason::PeerClosed => 8,
            Reason::Shutdown => 9,
        };
        self.ended[idx].fetch_add(1, Relaxed);
    }
}
struct Torrent {
    id: Id20,
    stop: CancellationToken,
    slots: Arc<Semaphore>,
    cert: Mutex<Option<Identity>>,
}
#[derive(Default)]
struct Active {
    torrents: HashMap<Id20, Arc<Torrent>>,
    run: Option<Arc<Run>>,
}
pub(crate) struct Endpoint {
    session: OnceLock<Weak<Session>>,
    shared: Option<Shared>,
    factory: Arc<dyn SocketFactory>,
    server: Arc<str>,
    forwarded: Option<u16>,
    mappings: OnceLock<ListenPort>,
    signal: Arc<Signalling>,
    metrics: Arc<Metrics>,
    active: Arc<Mutex<Active>>,
    starting: tokio::sync::Mutex<()>,
    accept: mpsc::Sender<Link>,
    links: tokio::sync::Mutex<mpsc::Receiver<Link>>,
}
impl Endpoint {
    pub fn new(
        factory: Arc<dyn SocketFactory>,
        shared: Option<Shared>,
        server: String,
        forwarded: Option<u16>,
    ) -> Arc<Self> {
        let (accept, links) = mpsc::channel(64);
        Arc::new(Self {
            factory,
            shared,
            server: server.into(),
            forwarded,
            accept,
            links: tokio::sync::Mutex::new(links),
            session: OnceLock::new(),
            mappings: OnceLock::new(),
            signal: Default::default(),
            metrics: Default::default(),
            active: Default::default(),
            starting: Default::default(),
        })
    }
    pub fn attach(&self, session: &Arc<Session>) {
        let _ = self.session.set(Arc::downgrade(session));
    }

    async fn activate(&self, hash: Id20, id: Id20) -> Result<(), Unavailable> {
        let _guard = self.starting.lock().await;
        let session = self
            .session
            .get()
            .and_then(Weak::upgrade)
            .ok_or(Unavailable::Moved)?;
        if session.cancellation_token().is_cancelled() || !session.rtc_claimed(hash) {
            return Err(Unavailable::Moved);
        }
        let torrent = {
            let mut active = self.active.lock();
            let torrent = active
                .torrents
                .entry(hash)
                .or_insert_with(|| {
                    Arc::new(Torrent {
                        id,
                        stop: CancellationToken::new(),
                        slots: Arc::new(Semaphore::new(10)),
                        cert: Default::default(),
                    })
                })
                .clone();
            if active.run.as_ref().is_some_and(|r| !r.stop.is_cancelled()) {
                return Ok(());
            }
            active.run = None;
            torrent
        };
        let bind = session
            .listen_addr()
            .unwrap_or_else(|| crate::dht::dht_listen_addr(None, None, session.ipv4_only));
        let socket = match &self.shared {
            Some(s) => s.socket.clone(),
            None => self
                .factory
                .bind_udp(bind)
                .await
                .map_err(|_| Unavailable::NoUdp)?,
        };
        let mut mappings = self.mappings.get().cloned().ok_or(Unavailable::NoUdp)?;
        mappings.borrow_and_update();
        let sources = RouteAddresses::new(
            socket.bind_addr(),
            Some(mappings.clone()),
            self.forwarded,
            Some(session.external_ips.clone()),
            self.shared
                .as_ref()
                .filter(|s| s.dht)
                .and_then(|_| session.get_dht()),
            Some(session.http_clients.clone()),
        );
        let stop = session.cancellation_token().child_token();
        let (tx, rx) = oneshot::channel();
        let thread_stop = stop.clone();
        let guard = stop.clone().drop_guard();
        std::thread::Builder::new()
            .name("webrtc".into())
            .spawn(move || {
                DRIVER.set(true);
                let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                else {
                    return;
                };
                if tx.send(runtime.handle().clone()).is_ok() {
                    runtime.block_on(thread_stop.cancelled());
                }
            })
            .map_err(|_| Unavailable::NoUdp)?;
        let handle = rx.await.map_err(|_| Unavailable::NoUdp)?;
        let run = Arc::new(Run {
            active: Arc::downgrade(&self.active),
            session: Arc::downgrade(&session),
            stop: stop.clone(),
            server: self.server.clone(),
            resolver: session.resolver.clone(),
            signal: self.signal.clone(),
            metrics: self.metrics.clone(),
            handle,
            accept: self.accept.clone(),
            main: OnceLock::new(),
            extras: Default::default(),
            factory: self.factory.clone(),
            bind,
        });
        let mut active = self.active.lock();
        if torrent.stop.is_cancelled() {
            return Err(Unavailable::Moved);
        }
        guard.disarm();
        {
            let _enter = run.handle.enter();
            let port = Port::open(socket, self.shared.as_ref(), sources, &run);
            let _ = run.main.set(port.clone());
            let owner = Arc::downgrade(&run);
            tokio::spawn(async move {
                while mappings.changed().await.is_ok() {
                    let Some(run) = owner.upgrade() else { break };
                    run.invalidate(false);
                }
            });
        }
        active.run = Some(run);
        Ok(())
    }

    fn work(&self, hash: Id20, peer: Id20) -> Option<(Arc<Run>, Arc<Torrent>, Slots)> {
        let active = self.active.lock();
        let torrent = active.torrents.get(&hash)?.clone();
        let run = active.run.clone()?;
        let slots = (
            torrent.slots.clone().try_acquire_owned().ok()?,
            SETUPS.clone().try_acquire_owned().ok()?,
        );
        drop(active);
        if run.stop.is_cancelled()
            || peer == torrent.id
            || !run.session.upgrade()?.rtc_permits(hash, Some(peer), None)
        {
            return None;
        }
        Some((run, torrent, slots))
    }
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        if let Some(run) = self.active.lock().run.take() {
            run.stop.cancel()
        }
    }
}
impl Accept for Endpoint {
    const KIND: ConnectionKind = ConnectionKind::Rtc;
    async fn accept(&self) -> anyhow::Result<Link> {
        self.links
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| anyhow::anyhow!("WebRTC route closed"))
    }
}
impl RtcEndpoint for Endpoint {
    fn signalling(&self) -> &Signalling {
        &self.signal
    }
    fn prepare(&self, hash: Id20, peer: Id20) -> BoxFuture<'_, Result<(), Unavailable>> {
        Box::pin(self.activate(hash, peer))
    }
    fn watch_udp(&self, ports: ListenPort) {
        let _ = self.mappings.set(ports);
    }
    fn capacity(&self) -> Option<usize> {
        let active = self.active.lock();
        active
            .run
            .as_ref()
            .filter(|r| !r.stop.is_cancelled())
            .map(|_| SETUPS.available_permits().min(self.accept.capacity()))
    }
    fn wait_for_udp(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            // The routed factory can recover without a session rebuild.
            if self.capacity().is_none() {
                tokio::time::sleep(Duration::from_secs(30)).await
            }
        })
    }
    fn permits(&self, hash: Id20, peer: Id20) -> bool {
        let room = self
            .active
            .lock()
            .torrents
            .get(&hash)
            .is_some_and(|t| t.id != peer && t.slots.available_permits() > 0);
        room && SETUPS.available_permits() > 0
            && self
                .session
                .get()
                .and_then(Weak::upgrade)
                .is_some_and(|s| s.rtc_permits(hash, Some(peer), None))
    }
    fn offers(
        &self,
        hash: Id20,
        tracker: &Url,
        cert: &Identity,
        wanted: usize,
    ) -> anyhow::Result<Vec<LocalOffer>> {
        let active = self.active.lock();
        let torrent = active.torrents.get(&hash).ok_or(Unavailable::Moved)?;
        let run = active
            .run
            .as_ref()
            .filter(|r| !r.stop.is_cancelled())
            .ok_or(Unavailable::NoUdp)?;
        *torrent.cert.lock() = Some(cert.clone());
        let candidates = run.primary().sources.candidates();
        self.signal.offers_with(
            hash,
            tracker,
            cert,
            wanted.min(torrent.slots.available_permits()),
            &candidates,
        )
    }
    fn receive_offer<'a>(
        &'a self,
        hash: Id20,
        _tracker: &'a Url,
        offer: Remote,
    ) -> BoxFuture<'a, Option<Description>> {
        Box::pin(async move {
            let (run, torrent, slots) = self.work(hash, offer.peer)?;
            let (tx, rx) = oneshot::channel();
            let handle = run.handle.clone();
            handle.spawn(run.connect(hash, torrent, slots, offer, Handshake::Answer(tx)));
            rx.await.ok()
        })
    }
    fn answered(&self, hash: Id20, tracker: &Url, answer: Remote) -> bool {
        let Some((sent, cert)) = self.signal.take(hash, tracker, answer.id) else {
            return false;
        };
        let Some((run, torrent, slots)) = self.work(hash, answer.peer) else {
            return false;
        };
        self.metrics.answered.fetch_add(1, Relaxed);
        let handle = run.handle.clone();
        handle.spawn(run.connect(hash, torrent, slots, answer, Handshake::Offered(sent, cert)));
        true
    }
    fn end(&self, hash: Id20) {
        let mut active = self.active.lock();
        if let Some(t) = active.torrents.remove(&hash) {
            t.stop.cancel()
        }
        self.signal.end(hash, None);
        if active.torrents.is_empty()
            && let Some(run) = active.run.take()
        {
            run.stop.cancel()
        }
    }
    fn metrics(&self) -> Vec<(&'static str, u64)> {
        let m = &self.metrics;
        let mut out = vec![
            ("offers_sent", self.signal.offers_sent.load(Relaxed)),
            ("answers_sent", self.signal.answers_sent.load(Relaxed)),
            ("offers_expired", self.signal.expires()),
            ("offers_answered", m.answered.load(Relaxed)),
            ("packets_dropped", m.dropped.load(Relaxed)),
            ("resends", m.resends.load(Relaxed)),
            ("peer_address_changes", m.moves.load(Relaxed)),
        ];
        out.extend(
            STATES
                .into_iter()
                .zip(m.states.each_ref().map(|v| v.load(Relaxed))),
        );
        out.extend(
            ENDS.into_iter()
                .zip(m.ended.each_ref().map(|v| v.load(Relaxed))),
        );
        out.extend(
            TIMEOUTS
                .into_iter()
                .zip(m.timeouts.each_ref().map(|v| v.load(Relaxed))),
        );
        out.extend(
            SCTP_ENDS
                .into_iter()
                .zip(m.sctp.each_ref().map(|v| v.load(Relaxed))),
        );
        // Cause 12 is a subset of peer aborts. Keep both original totals.
        out.push(("sctp_peer_user_abort", m.user_abort.load(Relaxed)));
        out.push(("sctp_before_open", m.before_open.load(Relaxed)));
        out.push(("sctp_after_open", m.after_open.load(Relaxed)));
        let counts = self
            .active
            .lock()
            .run
            .as_ref()
            .map(|r| r.primary().sources.source_counts())
            .unwrap_or_default();
        out.extend(
            [
                "address_route",
                "address_mapping",
                "address_dht",
                "address_stun",
            ]
            .into_iter()
            .zip(counts),
        );
        out
    }
}
type Slots = (OwnedSemaphorePermit, OwnedSemaphorePermit);
enum Handshake {
    Answer(oneshot::Sender<Description>),
    Offered(SentOffer, Identity),
}
pub(super) struct Run {
    active: Weak<Mutex<Active>>,
    pub stop: CancellationToken,
    pub session: Weak<Session>,
    pub resolver: Arc<dyn Resolver>,
    pub server: Arc<str>,
    pub signal: Arc<Signalling>,
    pub metrics: Arc<Metrics>,
    pub main: OnceLock<Arc<Port>>,
    extras: tokio::sync::Mutex<Vec<Weak<Port>>>,
    factory: Arc<dyn SocketFactory>,
    bind: SocketAddr,
    handle: Handle,
    accept: mpsc::Sender<Link>,
}

impl Run {
    /// Serialize against publishing a replacement route and against issuing
    /// offers. An old reader cannot revoke a new reader's credentials.
    pub fn invalidate(self: &Arc<Self>, lost: bool) {
        let Some(active) = self.active.upgrade() else {
            return;
        };
        let active = active.lock();
        if !active
            .run
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, self))
        {
            return;
        }
        self.primary().sources.reset();
        self.signal.invalidate();
        if lost {
            self.signal.hub.route_lost();
            self.stop.cancel();
        }
    }
    fn primary(&self) -> &Arc<Port> {
        self.main.get().expect("driver published before port")
    }
    fn permitted(&self, hash: Id20, addr: SocketAddr) -> bool {
        self.session
            .upgrade()
            .is_some_and(|s| s.rtc_permits(hash, None, Some(addr)))
    }
    async fn port(
        self: &Arc<Self>,
        hash: Id20,
        id: Id20,
        peer: Id20,
        ours: bool,
        addresses: &[SocketAddr],
    ) -> Option<Arc<Port>> {
        let main = self.primary();
        {
            let routes = main.routes.lock();
            let mut crowded = false;
            for addr in addresses {
                let Some(other) = routes.addresses.get(addr) else {
                    continue;
                };
                if other.hash == hash && other.peer == peer {
                    if other.ours == ours || (id > peer) != ours {
                        return None;
                    }
                    other.stop.cancel();
                } else {
                    crowded = true
                }
            }
            if !crowded {
                return Some(main.clone());
            }
            if ours {
                return None;
            }
        }
        let mut extras = self.extras.lock().await;
        extras.retain(|p| p.strong_count() > 0);
        for port in extras.iter().filter_map(Weak::upgrade) {
            let free = {
                let routes = port.routes.lock();
                addresses.iter().all(|a| !routes.addresses.contains_key(a))
            };
            if free {
                return Some(port);
            }
        }
        if extras.len() >= 4 {
            return None;
        }
        let socket = self
            .factory
            .bind_udp(SocketAddr::new(self.bind.ip(), 0))
            .await
            .ok()?;
        let sources = RouteAddresses::new(
            socket.bind_addr(),
            None,
            None,
            None,
            None,
            Some(self.session.upgrade()?.http_clients.clone()),
        );
        let extra = Port::open(socket, None, sources, self);
        extras.push(Arc::downgrade(&extra));
        Some(extra)
    }
    async fn connect(
        self: Arc<Self>,
        hash: Id20,
        torrent: Arc<Torrent>,
        slots: Slots,
        remote: Remote,
        handshake: Handshake,
    ) {
        let ours = matches!(&handshake, Handshake::Offered(..));
        let peer = remote.peer;
        let permit = |a| self.permitted(hash, a);
        let addresses: Vec<_> = remote
            .description
            .candidates
            .iter()
            .filter_map(|c| Allowed::check(c.address, permit))
            .map(Allowed::addr)
            .collect();
        let port = tokio::select! {
            biased;
            _=torrent.stop.cancelled()=>return,
            p=self.port(hash,torrent.id,peer,ours,&addresses)=> match p{Some(p)=>p,None=>return},
        };
        let cert = match &handshake {
            Handshake::Offered(_, cert) => cert.clone(),
            Handshake::Answer(_) => {
                let mut cached = torrent.cert.lock();
                if cached.is_none() {
                    let Ok(time) = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) else {
                        return;
                    };
                    *cached = Identity::generate(time.as_secs() as i64).ok();
                }
                let Some(cert) = cached.clone() else { return };
                cert
            }
        };
        let mut entropy = [0; 32];
        if aws_lc_rs::rand::fill(&mut entropy).is_err() {
            return;
        }
        let setup = Setup {
            identity: &cert,
            budget: self.signal.budget.clone(),
            entropy,
            now: Instant::now(),
        };
        let built = match handshake {
            Handshake::Offered(sent, _) => {
                let user = sent.description.ufrag().to_owned();
                Connection::offered(sent, remote.description, setup, permit)
                    .map(|c| (c, user, None))
            }
            Handshake::Answer(tx) => Connection::answer(
                remote.description,
                &port.sources.candidates(),
                setup,
                permit,
            )
            .map(|(c, answer)| (c, answer.ufrag().to_owned(), Some((tx, answer)))),
        };
        let (mut core, user, answer) = match built {
            Ok(v) => v,
            Err(reason) => {
                self.metrics.ended(reason, Stage::NoCandidate);
                return;
            }
        };
        core.set_link_mtu(port.socket.link_mtu());
        let (tx, rx) = mpsc::channel(64);
        let dest = Destination {
            hash,
            peer,
            ours,
            stop: torrent.stop.child_token(),
            tx,
        };
        {
            let mut routes = port.routes.lock();
            if routes.users.contains_key(&user)
                || addresses.iter().any(|addr| {
                    routes
                        .addresses
                        .get(addr)
                        .is_some_and(|p| !p.stop.is_cancelled())
                })
            {
                return;
            }
            for addr in &addresses {
                routes.addresses.insert(*addr, dest.clone());
            }
            routes.users.insert(user.clone(), dest.clone());
        }
        let mut peer = Peer {
            port,
            user,
            dest,
            addresses,
            channel: Channel::new(core),
            metrics: self.metrics.clone(),
            state: None,
            stage: Stage::NoCandidate,
            slots: Some(slots),
            marked: None,
            reason: Reason::Shutdown,
            last: Default::default(),
        };
        if let Some((tx, answer)) = answer
            && tx.send(answer).is_err()
        {
            return;
        }
        tokio::select! {
            biased;
            _=peer.dest.stop.clone().cancelled_owned()=>{},
            _=self.stop.cancelled()=>{},
            _=peer.drive(&self,rx)=>{},
        }
    }
}
struct Peer {
    port: Arc<Port>,
    user: String,
    dest: Destination,
    addresses: Vec<SocketAddr>,
    channel: Arc<Channel>,
    metrics: Arc<Metrics>,
    state: Option<usize>,
    stage: Stage,
    slots: Option<Slots>,
    marked: Option<SocketAddr>,
    reason: Reason,
    last: weaver_webrtc::connection::Counters,
}

impl Peer {
    fn account(&mut self) {
        let totals = self.channel.core.lock().counters();
        self.metrics.dropped.fetch_add(
            totals
                .dropped_packets
                .saturating_sub(self.last.dropped_packets),
            Relaxed,
        );
        self.metrics.resends.fetch_add(
            totals
                .retransmissions
                .saturating_sub(self.last.retransmissions),
            Relaxed,
        );
        self.metrics.moves.fetch_add(
            totals
                .address_changes
                .saturating_sub(self.last.address_changes),
            Relaxed,
        );
        self.last = totals;
    }
    // Reserve a peer-reflexive path only after ICE accepts it. A forged
    // request must never displace another peer from the same socket.
    fn claim(&mut self, addr: SocketAddr) -> bool {
        let mut routes = self.port.routes.lock();
        if let Some(other) = routes.addresses.get(&addr) {
            return other.tx.same_channel(&self.dest.tx);
        }
        if self.addresses.len() >= 16 {
            return false;
        }
        self.addresses.push(addr);
        routes.addresses.insert(addr, self.dest.clone());
        true
    }

    fn observe(&mut self, run: &Run) -> bool {
        self.account();
        let (state, addr) = {
            let c = self.channel.core.lock();
            (c.state(), c.remote())
        };
        let idx = match state {
            State::Checking => 0,
            State::Securing => 1,
            State::Opening => 2,
            State::Open => 3,
            State::Closing => 4,
            State::Closed(reason) => {
                self.reason = reason;
                return false;
            }
        };
        if self.slots.is_some() {
            self.stage = match state {
                State::Checking if self.addresses.is_empty() => Stage::NoCandidate,
                State::Checking => Stage::Ice,
                State::Securing => Stage::Dtls,
                State::Opening => Stage::Opening,
                State::Open => Stage::Open,
                State::Closing | State::Closed(_) => self.stage,
            };
        }
        if self.state != Some(idx) {
            if let Some(old) = self.state.replace(idx) {
                self.metrics.states[old].fetch_sub(1, Relaxed);
            }
            self.metrics.states[idx].fetch_add(1, Relaxed);
        }
        if let Some(addr) = addr {
            if !self.claim(addr) {
                return false;
            }
            if state == State::Open {
                if self.marked != Some(addr) {
                    if let Some(old) = self.marked.replace(addr) {
                        self.port.mark(old, false)
                    }
                    self.port.mark(addr, true);
                }
                if self.slots.take().is_some() {
                    self.channel.core.lock().admitted();
                    let link = self.channel.link(
                        addr,
                        Offer {
                            hash: self.dest.hash,
                            ours: self.dest.ours,
                        },
                    );
                    if run.accept.try_send(link).is_err() {
                        return false;
                    }
                }
            }
        }
        true
    }

    async fn drive(&mut self, run: &Run, mut rx: mpsc::Receiver<Packet>) {
        let mut buf = Vec::with_capacity(1500);
        let mut closing = false;
        loop {
            if self.dest.stop.is_cancelled() || run.stop.is_cancelled() {
                break;
            }
            let mut full = true;
            for _ in 0..64 {
                buf.clear();
                let next = {
                    let mut core = self.channel.core.lock();
                    let now = Instant::now();
                    core.check(&mut buf, now)
                        .or_else(|| core.transmit(&mut buf, now))
                };
                let Some(target) = next else {
                    full = false;
                    break;
                };
                let addr = target.addr();
                if !run.permitted(self.dest.hash, addr) || !self.claim(addr) {
                    return;
                }
                if self.port.socket.send_to(&buf, addr).await.is_err() {
                    return;
                }
            }
            if !self.observe(run) {
                break;
            }
            self.channel.wake();
            if full {
                tokio::task::yield_now().await;
                continue;
            }
            let deadline = self.channel.core.lock().deadline();
            tokio::select! {
                _=self.port.closed()=>break,
                _=self.channel.shutdown.cancelled(),if !closing=>{
                    closing=true;
                    self.channel.core.lock().close(Instant::now());
                }
                _=self.channel.changed.notified()=>{},
                _=async {match deadline{Some(d)=>tokio::time::sleep_until(d.into()).await,None=>std::future::pending().await}}=>{
                    self.channel.core.lock().timeout(Instant::now());
                },
                Some(mut packet)=rx.recv()=>{
                    if let Some(addr)=Allowed::check(packet.from,|a|run.permitted(self.dest.hash,a)){
                        self.channel.core.lock().receive(&mut packet.bytes,addr,Instant::now());
                    }else{self.metrics.drop_packet()}
                }
            }
        }
    }
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.account();
        self.channel.shutdown.cancel();
        self.channel.wake();
        if let Some(old) = self.state {
            self.metrics.states[old].fetch_sub(1, Relaxed);
        }
        self.metrics.ended(self.reason, self.stage);
        if let Some(addr) = self.marked {
            self.port.mark(addr, false)
        }
        let mut routes = self.port.routes.lock();
        routes.users.remove(&self.user);
        for addr in &self.addresses {
            if routes
                .addresses
                .get(addr)
                .is_some_and(|p| p.tx.same_channel(&self.dest.tx))
            {
                routes.addresses.remove(addr);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_failures_report_the_stage_and_sctp_reason() {
        let endpoint = Endpoint::new(
            crate::test_support::socket_factory(),
            None,
            String::new(),
            None,
        );
        let metrics = &endpoint.metrics;
        metrics.ended(Reason::SetupTimeout, Stage::Ice);
        metrics.ended(Reason::Sctp(Sctp::Channel), Stage::Opening);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Open);
        metrics.ended(Reason::Sctp(Sctp::PeerUserAbort), Stage::Open);
        let report: HashMap<_, _> = endpoint.metrics().into_iter().collect();
        for (name, count) in [
            ("ended_setup_timeout", 1),
            ("ended_sctp", 3),
            ("setup_timeout_ice", 1),
            ("setup_timeout_dtls", 0),
            ("sctp_before_open", 1),
            ("sctp_after_open", 2),
            ("sctp_channel", 1),
            ("sctp_peer_abort", 2),
            ("sctp_peer_user_abort", 1),
            ("sctp_protocol", 0),
        ] {
            assert_eq!(report.get(name), Some(&count), "{name}");
        }
    }
}
