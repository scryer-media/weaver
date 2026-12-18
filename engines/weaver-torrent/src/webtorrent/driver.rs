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
use futures::future::{BoxFuture, FutureExt, Shared as SharedFuture};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc, LazyLock, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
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
    ice::{IceProgress, SentOffer},
    sctp::Reason as Sctp,
    sdp::{Allowed, Description},
};

mod identity;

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
#[derive(Clone, Copy)]
enum Exit {
    PortUnavailable,
    AddressConflict,
    Refused,
    Send,
    Admission,
    AnswerLost,
    Revoked,
}
const EXITS: [&str; 7] = [
    "ended_port_unavailable",
    "ended_address_conflict",
    "ended_refused",
    "ended_send",
    "ended_admission",
    "ended_answer_lost",
    "ended_revoked",
];
// Keep the last setup stage through Closing, including an abort before
// the data channel opened. A successful admission is never a setup loss.
#[derive(Clone, Copy, Debug)]
enum Stage {
    NoCandidate,
    Ice,
    IceWithInput,
    Dtls,
    Opening,
    Open,
    Checked,
}

const TIMEOUTS: [&str; 4] = [
    "setup_timeout_no_candidate",
    "setup_timeout_ice",
    "setup_timeout_dtls",
    "setup_timeout_opening",
];
const ICE_TIMEOUTS: [&str; 4] = [
    "setup_timeout_ice_no_binding",
    "setup_timeout_ice_error_only",
    "setup_timeout_ice_request_only",
    "setup_timeout_ice_no_nomination",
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
    exits: [AtomicU64; EXITS.len()],
    timeouts: [AtomicU64; TIMEOUTS.len()],
    sctp: [AtomicU64; SCTP_ENDS.len()],
    user_abort: AtomicU64,
    abort_stage: [AtomicU64; 3],
    ice_input: [AtomicU64; 2],
    ice_progress: [AtomicU64; ICE_TIMEOUTS.len()],
    before_open: AtomicU64,
    after_open: AtomicU64,
    dropped: AtomicU64,
    resends: AtomicU64,
    moves: AtomicU64,
    answered: AtomicU64,
    #[cfg(test)]
    unparks: AtomicU64,
}
impl Metrics {
    fn exit(&self, reason: Exit) {
        self.exits[reason as usize].fetch_add(1, Relaxed);
    }
    pub fn drop_packet(&self) {
        self.dropped.fetch_add(1, Relaxed);
    }
    fn setup_timeout(&self, stage: Stage, progress: IceProgress) {
        self.ended(Reason::SetupTimeout, stage);
        let idx = match (stage, progress) {
            (Stage::IceWithInput, IceProgress::NoBinding) => 0,
            (Stage::IceWithInput, IceProgress::ErrorOnly) => 1,
            (Stage::IceWithInput, IceProgress::RequestOnly) => 2,
            // DTLS and SCTP can advance on a valid pair before nomination.
            // Count this across phases without changing the phase totals.
            (_, IceProgress::Valid) => 3,
            _ => return,
        };
        self.ice_progress[idx].fetch_add(1, Relaxed);
    }
    fn ended(&self, reason: Reason, stage: Stage) {
        let idx = match reason {
            Reason::Budget => 0,
            Reason::Consent => 1,
            Reason::SetupTimeout => {
                let phase = match stage {
                    Stage::NoCandidate => 0,
                    Stage::Ice | Stage::IceWithInput => {
                        let input = usize::from(matches!(stage, Stage::IceWithInput));
                        self.ice_input[input].fetch_add(1, Relaxed);
                        1
                    }
                    Stage::Dtls => 2,
                    Stage::Opening | Stage::Open | Stage::Checked => 3,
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
                if matches!(cause, Sctp::PeerAbort | Sctp::PeerUserAbort) {
                    let phase = match stage {
                        Stage::Open => 1,
                        Stage::Checked => 2,
                        _ => 0,
                    };
                    self.abort_stage[phase].fetch_add(1, Relaxed);
                }
                if matches!(stage, Stage::Open | Stage::Checked) {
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
    finish: CancellationToken,
    peers: tokio_util::task::TaskTracker,
    slots: Arc<Semaphore>,
    cert: Arc<identity::Certificate>,
}
#[derive(Default)]
struct Active {
    torrents: HashMap<Id20, Arc<Torrent>>,
    closing: HashMap<Id20, Arc<Torrent>>,
    run: Option<Arc<Run>>,
}

impl Active {
    fn revoke(&mut self, hash: Id20) {
        if let Some(t) = self
            .torrents
            .remove(&hash)
            .or_else(|| self.closing.remove(&hash))
        {
            t.stop.cancel();
        }
        if self.torrents.is_empty()
            && self.closing.is_empty()
            && let Some(run) = self.run.take()
        {
            run.stop.cancel();
        }
    }
}
type BindRetry = SharedFuture<BoxFuture<'static, ()>>;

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
    starting: tokio::sync::Mutex<Option<BindRetry>>,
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
        // Bind failures are shared by the entire route. A new torrent or
        // another tracker must neither bypass the wait nor restart its timer.
        let mut retry = self.starting.lock().await;
        if retry
            .as_ref()
            .is_some_and(|wait| wait.clone().now_or_never().is_none())
        {
            return Err(Unavailable::NoUdp);
        }
        let result = self.start(hash, id).await;
        *retry = (result == Err(Unavailable::NoUdp))
            .then(|| tokio::time::sleep(Duration::from_secs(30)).boxed().shared());
        result
    }

    async fn start(&self, hash: Id20, id: Id20) -> Result<(), Unavailable> {
        let session = self
            .session
            .get()
            .and_then(Weak::upgrade)
            .ok_or(Unavailable::Moved)?;
        if session.cancellation_token().is_cancelled() || !session.rtc_claimed(hash) {
            return Err(Unavailable::Moved);
        }
        let hashes = session.rtc_hashes(hash).ok_or(Unavailable::Moved)?;
        let torrent = {
            let mut active = self.active.lock();
            if let Some(previous) = active.closing.remove(&hash) {
                previous.stop.cancel();
            }
            // Each hash has its own tracker lifecycle. A hybrid only has
            // one setup allowance and one identity across its two hashes.
            let sibling = hashes
                .ids20()
                .find_map(|h| active.torrents.get(&h).cloned());
            let torrent = active
                .torrents
                .entry(hash)
                .or_insert_with(|| {
                    Arc::new(Torrent {
                        id,
                        stop: CancellationToken::new(),
                        finish: CancellationToken::new(),
                        peers: Default::default(),
                        slots: sibling
                            .as_ref()
                            .map(|t| t.slots.clone())
                            .unwrap_or_else(|| Arc::new(Semaphore::new(10))),
                        cert: sibling.map(|t| t.cert.clone()).unwrap_or_default(),
                    })
                })
                .clone();
            if active.run.as_ref().is_some_and(|r| !r.stop.is_cancelled()) {
                return Ok(());
            }
            active.run = None;
            // The old runtime no longer has tasks to retire these.
            active.closing.clear();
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
        #[cfg(test)]
        let metrics = self.metrics.clone();
        std::thread::Builder::new()
            .name("webrtc".into())
            .spawn(move || {
                DRIVER.set(true);
                let mut builder = tokio::runtime::Builder::new_current_thread();
                #[cfg(test)]
                builder.on_thread_unpark(move || {
                    metrics.unparks.fetch_add(1, Relaxed);
                });
                let Ok(runtime) = builder.enable_all().build() else {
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
            handle: handle.clone(),
            accept: self.accept.clone(),
            main: OnceLock::new(),
            extras: Default::default(),
            binding: Default::default(),
            packets: Turns::new(&handle, 256),
            handshakes: Turns::handshakes(&handle),
            factory: self.factory.clone(),
            bind,
        });
        let mut active = self.active.lock();
        if torrent.stop.is_cancelled() || torrent.finish.is_cancelled() {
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
        drop(active);
        if run.stop.is_cancelled() || peer == torrent.id {
            return None;
        }
        let slots = Slots {
            _torrent: torrent.slots.clone().try_acquire_owned().ok()?,
            _process: SETUPS.clone().try_acquire_owned().ok()?,
            reservation: run.session.upgrade()?.reserve_rtc(hash, Some(peer))?,
        };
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
    fn trackers(&self) -> crate::webtorrent::TrackerAccess<'_> {
        self.signal.trackers()
    }
    #[cfg(test)]
    fn signalling(&self) -> &Signalling {
        &self.signal
    }
    fn prepare(&self, hash: Id20, peer: Id20) -> BoxFuture<'_, Result<(), Unavailable>> {
        Box::pin(async move {
            self.activate(hash, peer).await?;
            let torrent = self
                .active
                .lock()
                .torrents
                .get(&hash)
                .cloned()
                .ok_or(Unavailable::Moved)?;
            torrent.cert.current().await.ok_or(Unavailable::Identity)?;
            Ok(())
        })
    }
    fn watch_udp(&self, ports: ListenPort) {
        let _ = self.mappings.set(ports);
    }
    fn capacity(&self) -> Option<usize> {
        let active = self.active.lock();
        // A driver retained solely for a closing exchange has no accepting
        // torrent. Its teardown must not affect the reported capacity.
        if active.torrents.is_empty() {
            return None;
        }
        active
            .run
            .as_ref()
            .filter(|r| !r.stop.is_cancelled())
            .map(|_| SETUPS.available_permits().min(self.accept.capacity()))
    }
    fn wait_for_udp(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let retry = self.starting.lock().await.clone();
            if let Some(wait) = retry {
                wait.await;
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
    fn offers(&self, hash: Id20, tracker: &Url, wanted: usize) -> anyhow::Result<Vec<LocalOffer>> {
        let hashes = self
            .session
            .get()
            .and_then(Weak::upgrade)
            .and_then(|s| s.rtc_hashes(hash))
            .ok_or(Unavailable::Moved)?;
        let active = self.active.lock();
        let torrent = active.torrents.get(&hash).ok_or(Unavailable::Moved)?;
        let run = active
            .run
            .as_ref()
            .filter(|r| !r.stop.is_cancelled())
            .ok_or(Unavailable::NoUdp)?;
        let cert = torrent.cert.prepared().ok_or(Unavailable::Identity)?;
        let candidates = run.primary().sources.candidates();
        self.signal.offers_with(
            hash,
            hashes.ids20(),
            tracker,
            &cert,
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
        active.revoke(hash);
        self.signal.end(hash, None);
    }
    fn finish(&self, hash: Id20) {
        let mut active = self.active.lock();
        self.signal.end(hash, None);
        let Some(torrent) = active.torrents.remove(&hash) else {
            return;
        };
        torrent.finish.cancel();
        torrent.peers.close();
        active.closing.insert(hash, torrent.clone());
        let Some(run) = active
            .run
            .as_ref()
            .filter(|r| !r.stop.is_cancelled() && !torrent.peers.is_empty())
        else {
            active.revoke(hash);
            return;
        };
        // Keep the driver alive only for the core's bounded closing exchange.
        // Revoke and restart both preempt it. A late completion cannot stop
        // the new generation of this hash.
        let owner = Arc::downgrade(&self.active);
        run.handle.spawn(async move {
            torrent.peers.wait().await;
            let Some(owner) = owner.upgrade() else { return };
            let mut active = owner.lock();
            if active
                .closing
                .get(&hash)
                .is_some_and(|t| Arc::ptr_eq(t, &torrent))
            {
                active.revoke(hash);
            }
        });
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
        #[cfg(test)]
        out.push(("driver_unparks", m.unparks.load(Relaxed)));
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
            EXITS
                .into_iter()
                .zip(m.exits.each_ref().map(|v| v.load(Relaxed))),
        );
        out.extend(
            TIMEOUTS
                .into_iter()
                .zip(m.timeouts.each_ref().map(|v| v.load(Relaxed))),
        );
        out.extend(
            ICE_TIMEOUTS
                .into_iter()
                .zip(m.ice_progress.each_ref().map(|v| v.load(Relaxed))),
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
        out.extend([
            ("setup_timeout_ice_silent", m.ice_input[0].load(Relaxed)),
            ("setup_timeout_ice_with_input", m.ice_input[1].load(Relaxed)),
            (
                "sctp_peer_abort_before_open",
                m.abort_stage[0].load(Relaxed),
            ),
            (
                "sctp_peer_abort_before_bt_check",
                m.abort_stage[1].load(Relaxed),
            ),
            (
                "sctp_peer_abort_after_bt_check",
                m.abort_stage[2].load(Relaxed),
            ),
        ]);
        let counts = self
            .active
            .lock()
            .run
            .as_ref()
            .filter(|r| !r.stop.is_cancelled())
            .map(|r| {
                let mut counts = r.primary().sources.source_counts();
                for port in r.extras.lock().iter().filter_map(Weak::upgrade) {
                    for (n, value) in counts.iter_mut().zip(port.sources.source_counts()) {
                        *n += value;
                    }
                }
                counts
            })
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
struct Slots {
    _torrent: OwnedSemaphorePermit,
    _process: OwnedSemaphorePermit,
    reservation: crate::rtc::Reservation,
}
enum Handshake {
    Answer(oneshot::Sender<Description>),
    Offered(SentOffer, Identity),
}
// All sockets of a route run on one thread. Replenish only after yielding
// that thread, and only for permits actually consumed. Waiting peers are
// queued in FIFO order by the semaphore. An idle driver has no timer.
pub(super) struct Turns {
    room: Semaphore,
    spent: std::sync::atomic::AtomicUsize,
    busy: tokio::sync::Notify,
}
impl Turns {
    fn handshakes(handle: &Handle) -> Arc<Self> {
        // A single DTLS datagram can finish a whole flight: verify a
        // signature, generate an ephemeral key, agree a secret and sign.
        // Reserve all four operations before handing it to the core.
        Self::new(handle, 1)
    }

    fn new(handle: &Handle, limit: usize) -> Arc<Self> {
        let turns = Arc::new(Self {
            room: Semaphore::new(limit),
            spent: Default::default(),
            busy: Default::default(),
        });
        let worker = turns.clone();
        handle.spawn(async move {
            loop {
                worker.busy.notified().await;
                tokio::task::yield_now().await;
                worker.room.add_permits(worker.spent.swap(0, Relaxed));
            }
        });
        turns
    }
    pub async fn take(&self) {
        self.room
            .acquire()
            .await
            .expect("driver owns the gate")
            .forget();
        self.used();
    }
    fn try_take(&self) -> bool {
        let Ok(permit) = self.room.try_acquire() else {
            return false;
        };
        permit.forget();
        self.used();
        true
    }
    fn used(&self) {
        if self.spent.fetch_add(1, Relaxed) == 0 {
            self.busy.notify_one();
        }
    }
}

pub(super) struct Run {
    pub packets: Arc<Turns>,
    handshakes: Arc<Turns>,
    active: Weak<Mutex<Active>>,
    pub stop: CancellationToken,
    pub session: Weak<Session>,
    pub resolver: Arc<dyn Resolver>,
    pub server: Arc<str>,
    pub signal: Arc<Signalling>,
    pub metrics: Arc<Metrics>,
    pub main: OnceLock<Arc<Port>>,
    extras: Mutex<Vec<Weak<Port>>>,
    binding: tokio::sync::Mutex<()>,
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
        let _binding = self.binding.lock().await;
        {
            let mut extras = self.extras.lock();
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
        self.extras.lock().push(Arc::downgrade(&extra));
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
        let _peer = torrent.peers.token();
        let ours = matches!(&handshake, Handshake::Offered(..));
        let peer = remote.peer;
        let permit = |a| self.permitted(hash, a);
        let mut addresses: Vec<_> = remote
            .description
            .candidates
            .iter()
            .filter_map(|c| Allowed::check(c.address, permit))
            .map(Allowed::addr)
            .collect();
        let port = tokio::select! {
            biased;
            _=torrent.stop.cancelled()=>return self.metrics.exit(Exit::Revoked),
            _=torrent.finish.cancelled()=>return self.metrics.ended(Reason::Shutdown, Stage::NoCandidate),
            p=self.port(hash,torrent.id,peer,ours,&addresses)=> match p{Some(p)=>p,None=>return self.metrics.exit(Exit::PortUnavailable)},
        };
        // Port acquisition can suspend. Charge identity work when the port
        // is ready so concurrent binds cannot spend an earlier turn's quota.
        self.handshakes.take().await;
        if torrent.stop.is_cancelled() || self.stop.is_cancelled() {
            return self.metrics.exit(Exit::Revoked);
        }
        if torrent.finish.is_cancelled() {
            return self.metrics.ended(Reason::Shutdown, Stage::NoCandidate);
        }
        let cert = match &handshake {
            Handshake::Offered(_, cert) => cert.clone(),
            Handshake::Answer(_) => {
                let Some(cert) = torrent.cert.current().await else {
                    return self
                        .metrics
                        .ended(Reason::LocalIdentity, Stage::NoCandidate);
                };
                cert
            }
        };
        let mut entropy = [0; 32];
        if aws_lc_rs::rand::fill(&mut entropy).is_err() {
            return self
                .metrics
                .ended(Reason::LocalIdentity, Stage::NoCandidate);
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
        // Early authenticated checks may have taken an SDP candidate's slot.
        addresses.retain(|addr| core.has_candidate(*addr));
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
                return self.metrics.exit(Exit::AddressConflict);
            }
            for addr in &addresses {
                port.checking(*addr, true);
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
            checked: None,
            slots: Some(slots),
            marked: None,
            reason: Err(Exit::Revoked),
            last: Default::default(),
        };
        if let Some((tx, answer)) = answer
            && tx.send(answer).is_err()
        {
            peer.reason = Err(Exit::AnswerLost);
            return;
        }
        let stopped = peer.dest.stop.clone().cancelled_owned();
        #[cfg(test)]
        let tap = peer.port.clone();
        let drive = peer.drive(&self, rx, &torrent.finish);
        #[cfg(test)]
        let drive = measure_polls(tap, drive);
        tokio::select! {
            biased;
            _=stopped=>{},
            _=self.stop.cancelled()=>{},
            _=drive=>{},
        }
    }
}

// A driver thread polls one peer at a time. Count the actual encrypted
// datagrams handed to its core before that peer gives the thread back.
#[cfg(test)]
thread_local! {
    static RECEIVED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
async fn measure_polls(port: Arc<Port>, drive: impl Future<Output = ()>) {
    tokio::pin!(drive);
    std::future::poll_fn(|cx| {
        RECEIVED.set(0);
        let progress = drive.as_mut().poll(cx);
        port.record_peer_poll(RECEIVED.get());
        progress
    })
    .await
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
    checked: Option<Arc<AtomicBool>>,
    slots: Option<Slots>,
    marked: Option<SocketAddr>,
    reason: Result<Reason, Exit>,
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
        let core = self.channel.core.lock();
        routes.reserve(
            addr,
            &self.dest,
            &mut self.addresses,
            |a| core.has_candidate(a),
            |a, add| self.port.checking(a, add),
        )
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
                if self
                    .checked
                    .as_ref()
                    .is_some_and(|passed| passed.load(Relaxed))
                {
                    self.stage = Stage::Checked;
                }
                self.reason = Ok(reason);
                return false;
            }
        };
        if self.slots.is_some() {
            self.stage = match state {
                State::Checking if self.addresses.is_empty() => Stage::NoCandidate,
                State::Checking if matches!(self.stage, Stage::IceWithInput) => self.stage,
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
                self.reason = Err(Exit::AddressConflict);
                return false;
            }
            if state == State::Open {
                if self.marked != Some(addr) {
                    if let Some(old) = self.marked.replace(addr) {
                        self.port.mark(old, false)
                    }
                    self.port.mark(addr, true);
                }
                if let Some(slots) = self.slots.take() {
                    self.channel.core.lock().admitted();
                    let link = self.channel.link(
                        addr,
                        Offer {
                            hash: self.dest.hash,
                            ours: self.dest.ours,
                            reservation: Box::new(slots.reservation),
                            checked: self.checked.get_or_insert_default().clone(),
                        },
                    );
                    if run.accept.try_send(link).is_err() {
                        self.reason = Err(Exit::Admission);
                        return false;
                    }
                }
            }
        }
        true
    }

    async fn drive(
        &mut self,
        run: &Run,
        mut rx: mpsc::Receiver<Packet>,
        finish: &CancellationToken,
    ) {
        let mut buf = Vec::with_capacity(1500);
        let mut closing = false;
        loop {
            run.packets.take().await;
            if self.dest.stop.is_cancelled() || run.stop.is_cancelled() {
                break;
            }
            if !closing && (finish.is_cancelled() || self.channel.shutdown.is_cancelled()) {
                if self.slots.is_some() {
                    self.reason = Ok(Reason::Shutdown);
                    break;
                }
                closing = true;
                self.channel.shutdown.cancel();
                self.channel.core.lock().close(Instant::now());
            }
            // A paused or removed torrent no longer has a live peer
            // table. Its close may use only its last admitted path.
            let hash = self.dest.hash;
            let permitted = |addr: SocketAddr, admitted: Option<SocketAddr>| {
                if closing && finish.is_cancelled() {
                    admitted == Some(addr)
                        && run.session.upgrade().is_some_and(|s| {
                            s.may_reach(addr.ip()).is_ok() && !s.refuses_port(addr.port())
                        })
                } else {
                    run.permitted(hash, addr)
                }
            };
            let mut full = true;
            {
                let port = self.port.clone();
                let mut batch = (port.batch_size > 1).then(|| port.batch.lock());
                if let Some(bytes) = &mut batch {
                    bytes.clear();
                }
                let mut parts = arrayvec::ArrayVec::<_, 16>::new();
                for n in 0..64 {
                    if n != 0 && !run.packets.try_take() {
                        break;
                    }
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
                    if self.dest.stop.is_cancelled() || run.stop.is_cancelled() {
                        return;
                    }
                    if !permitted(addr, self.marked) {
                        self.reason = Err(Exit::Refused);
                        return;
                    }
                    if !self.claim(addr) {
                        self.reason = Err(Exit::AddressConflict);
                        return;
                    }
                    if let Some(bytes) = &mut batch {
                        bytes.extend_from_slice(&buf);
                        parts.push((buf.len(), addr));
                        if parts.len() == port.batch_size {
                            break;
                        }
                    } else if port.send(&buf, addr).is_err() {
                        self.reason = Err(Exit::Send);
                        return;
                    }
                }
                if let Some(bytes) = batch
                    && !parts.is_empty()
                    && !self.dest.stop.is_cancelled()
                    && !run.stop.is_cancelled()
                    && port.send_batch(&bytes, &parts).is_err()
                {
                    self.reason = Err(Exit::Send);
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
                _=finish.cancelled(),if !closing=>{},
                _=self.channel.shutdown.cancelled(),if !closing=>{},
                _=self.channel.changed.notified()=>{},
                _=async {match deadline{Some(d)=>tokio::time::sleep_until(d.into()).await,None=>std::future::pending().await}}=>{
                    self.channel.core.lock().timeout(Instant::now());
                },
                Some(mut packet)=rx.recv()=>{
                    if let Some(addr)=Allowed::check(packet.from,|a|permitted(a, self.marked)){
                        // Charge every potential DTLS handshake record before
                        // parsing it, including malformed or replayed ones.
                        if self.slots.is_some() && matches!(packet.bytes[0], 20..=26) {
                            run.handshakes.take().await;
                        }
                        // Input means a datagram reached this setup. It does
                        // not imply authentication or a successful ICE check.
                        if matches!(self.stage, Stage::Ice) {
                            self.stage = Stage::IceWithInput;
                        }
                        #[cfg(test)]
                        if packet.bytes[0] == 23 {
                            RECEIVED.set(RECEIVED.get() + 1);
                        }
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
        match self.reason {
            Ok(Reason::SetupTimeout) => {
                if let Some(progress) = self.channel.core.lock().timeout_ice() {
                    self.metrics.setup_timeout(self.stage, progress);
                } else {
                    self.metrics.ended(Reason::SetupTimeout, self.stage);
                }
            }
            Ok(reason) => self.metrics.ended(reason, self.stage),
            Err(exit) => self.metrics.exit(exit),
        }
        if let Some(addr) = self.marked {
            self.port.mark(addr, false)
        }
        let mut routes = self.port.routes.lock();
        routes.users.remove(&self.user);
        for addr in &self.addresses {
            self.port.checking(*addr, false);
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

    #[tokio::test]
    async fn handshake_work_yields_without_consuming_the_packet_allowance() {
        let handshake = Turns::handshakes(&Handle::current());
        let packets = Turns::new(&Handle::current(), 256);
        handshake.take().await;
        let next = handshake.take();
        tokio::pin!(next);
        assert!(futures::poll!(&mut next).is_pending());
        assert!(futures::poll!(Box::pin(packets.take())).is_ready());
        next.await;
    }

    #[test]
    fn connection_failures_report_the_stage_and_sctp_reason() {
        let endpoint = Endpoint::new(
            crate::test_support::socket_factory(),
            None,
            String::new(),
            None,
        );
        let metrics = &endpoint.metrics;
        metrics.setup_timeout(Stage::Ice, IceProgress::NoBinding);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::NoBinding);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::ErrorOnly);
        metrics.setup_timeout(Stage::IceWithInput, IceProgress::RequestOnly);
        metrics.setup_timeout(Stage::Dtls, IceProgress::Valid);
        metrics.setup_timeout(Stage::Opening, IceProgress::Valid);
        metrics.setup_timeout(Stage::Opening, IceProgress::Nominated);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Opening);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Checked);
        metrics.ended(Reason::Sctp(Sctp::Channel), Stage::Opening);
        metrics.ended(Reason::Sctp(Sctp::PeerAbort), Stage::Open);
        metrics.ended(Reason::Sctp(Sctp::PeerUserAbort), Stage::Open);
        let report: HashMap<_, _> = endpoint.metrics().into_iter().collect();
        for (name, count) in [
            ("ended_setup_timeout", 7),
            ("ended_sctp", 5),
            ("setup_timeout_ice", 4),
            ("setup_timeout_ice_silent", 1),
            ("setup_timeout_ice_with_input", 3),
            ("setup_timeout_ice_no_binding", 1),
            ("setup_timeout_ice_error_only", 1),
            ("setup_timeout_ice_request_only", 1),
            ("setup_timeout_ice_no_nomination", 2),
            ("setup_timeout_dtls", 1),
            ("setup_timeout_opening", 2),
            ("sctp_before_open", 2),
            ("sctp_after_open", 3),
            ("sctp_channel", 1),
            ("sctp_peer_abort", 4),
            ("sctp_peer_abort_before_open", 1),
            ("sctp_peer_abort_before_bt_check", 2),
            ("sctp_peer_abort_after_bt_check", 1),
            ("sctp_peer_user_abort", 1),
            ("sctp_protocol", 0),
        ] {
            assert_eq!(report.get(name), Some(&count), "{name}");
        }
    }
}
