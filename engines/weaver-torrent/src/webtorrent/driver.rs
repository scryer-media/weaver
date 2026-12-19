// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One lazy driver per route. Only the driver's runtime runs connection
//! setup, cryptography and transport timers. Its peers share that runtime.
use super::{
    LocalOffer, Remote, Signalling,
    addresses::{RouteAddresses, StunServer},
    channel::Channel,
    port::{Destination, Packet, Port, Shared},
};
use crate::{
    Session,
    core::hash_id::Id20,
    listen::Accept,
    network::SocketFactory,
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
        Arc, OnceLock, Weak,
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
mod metrics;
mod peer;
pub(super) use metrics::Metrics;

thread_local! {
    static DRIVER: std::cell::Cell<bool> = const {std::cell::Cell::new(false)};
}
pub(crate) fn on_driver_thread() -> bool {
    DRIVER.get()
}

struct Torrent {
    id: Id20,
    stop: CancellationToken,
    finish: CancellationToken,
    peers: tokio_util::task::TaskTracker,
    slots: Arc<Semaphore>,
    cert: Arc<identity::Certificate>,
    open: Arc<OpenChannels>,
}
/// The open channels of a torrent, counted by the peer id the tracker
/// named for the peer at the far end. That id names the client. The id in
/// its BitTorrent handshake need not: libtorrent sends a new one on each
/// connection (`torrent::create_peer_connection`) and keeps one WebRTC
/// peer per address (`peer_list::add_rtc_peer`), so it drops a second
/// channel unread. No setup starts with a peer that holds a channel.
#[derive(Default)]
pub(super) struct OpenChannels(Mutex<HashMap<Id20, u32>>);
impl OpenChannels {
    fn holds(&self, peer: Id20) -> bool {
        self.0.lock().contains_key(&peer)
    }
    pub(super) fn opened(self: &Arc<Self>, peer: Id20) -> OpenChannel {
        *self.0.lock().entry(peer).or_default() += 1;
        OpenChannel(self.clone(), peer)
    }
}
/// One open channel's place in [`OpenChannels`], given up when it drops.
pub(super) struct OpenChannel(Arc<OpenChannels>, Id20);
impl Drop for OpenChannel {
    fn drop(&mut self) {
        let mut open = self.0.0.lock();
        if let std::collections::hash_map::Entry::Occupied(mut at) = open.entry(self.1) {
            *at.get_mut() -= 1;
            if *at.get() == 0 {
                at.remove();
            }
        }
    }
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
    #[cfg(test)]
    pub fn new(
        factory: Arc<dyn SocketFactory>,
        shared: Option<Shared>,
        server: String,
        forwarded: Option<u16>,
    ) -> Arc<Self> {
        Self::with_resources(factory, shared, server, forwarded, &super::PROCESS)
    }

    pub fn with_resources(
        factory: Arc<dyn SocketFactory>,
        shared: Option<Shared>,
        server: String,
        forwarded: Option<u16>,
        resources: &super::Resources,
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
            signal: Arc::new(Signalling::with_resources(resources)),
            metrics: Default::default(),
            active: Default::default(),
            starting: Default::default(),
        })
    }
    pub fn attach(&self, session: &Arc<Session>) {
        let _ = self.session.set(Arc::downgrade(session));
    }

    // Publish this generation before the first await. A pause can then
    // revoke it even while a sibling torrent is still opening the route.
    fn claim(&self, hash: Id20, id: Id20) -> Result<(Arc<Session>, Arc<Torrent>), Unavailable> {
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
            active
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
                        open: sibling.as_ref().map(|t| t.open.clone()).unwrap_or_default(),
                        cert: sibling.map(|t| t.cert.clone()).unwrap_or_default(),
                    })
                })
                .clone()
        };
        Ok((session, torrent))
    }

    async fn activate(&self, session: Arc<Session>, torrent: &Torrent) -> Result<(), Unavailable> {
        // Bind failures are shared by the entire route. A new torrent or
        // another tracker must neither bypass the wait nor restart its timer.
        let mut retry = self.starting.lock().await;
        if retry
            .as_ref()
            .is_some_and(|wait| wait.clone().now_or_never().is_none())
        {
            return Err(Unavailable::NoUdp);
        }
        {
            let mut active = self.active.lock();
            if active.run.as_ref().is_some_and(|r| !r.stop.is_cancelled()) {
                return Ok(());
            }
            active.run = None;
            // The old runtime no longer has tasks to retire these.
            active.closing.clear();
        }
        let result = self.start(session, torrent).await;
        let counter = if result.is_ok() {
            &self.metrics.events.driver_starts
        } else {
            &self.metrics.events.driver_start_failures
        };
        counter.fetch_add(1, Relaxed);
        *retry = (result == Err(Unavailable::NoUdp))
            .then(|| tokio::time::sleep(Duration::from_secs(30)).boxed().shared());
        result
    }

    async fn start(&self, session: Arc<Session>, torrent: &Torrent) -> Result<(), Unavailable> {
        let bind = session
            .listen_addr()
            .unwrap_or_else(|| crate::dht::dht_listen_addr(None, None, session.ipv4_only));
        let socket = match &self.shared {
            Some(s) if s.closed() => return Err(Unavailable::NoUdp),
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
            stun: Arc::new(StunServer::new(
                session.resolver.clone(),
                self.server.clone(),
            )),
            signal: self.signal.clone(),
            metrics: self.metrics.clone(),
            handle: handle.clone(),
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
        if self
            .shared
            .as_ref()
            .is_some_and(|shared| !shared.register(&run))
        {
            return Err(Unavailable::NoUdp);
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
        let events = &self.metrics.events;
        if torrent.open.holds(peer) {
            events.setup_peer_limit.fetch_add(1, Relaxed);
            return None;
        }
        let Ok(local) = torrent.slots.clone().try_acquire_owned() else {
            events.setup_torrent_limit.fetch_add(1, Relaxed);
            return None;
        };
        let Ok(process) = self.signal.setups.clone().try_acquire_owned() else {
            self.signal.setup_denials.fetch_add(1, Relaxed);
            events.setup_process_limit.fetch_add(1, Relaxed);
            return None;
        };
        // The opened channel's place in the accept queue is held from here
        // through ICE and DTLS. A setup never opens without one.
        let Ok(accept) = self.accept.clone().try_reserve_owned() else {
            events.setup_accept_limit.fetch_add(1, Relaxed);
            return None;
        };
        let Some(reservation) = run.session.upgrade()?.reserve_rtc(hash, Some(peer)) else {
            events.setup_peer_limit.fetch_add(1, Relaxed);
            return None;
        };
        let slots = Slots {
            _torrent: local,
            _process: process,
            accept,
            reservation,
        };
        events.setups_started.fetch_add(1, Relaxed);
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
            let (session, torrent) = self.claim(hash, peer)?;
            let shutdown = session.cancellation_token().clone();
            tokio::select! {
                biased;
                () = torrent.finish.cancelled() => Err(Unavailable::Moved),
                () = torrent.stop.cancelled() => Err(Unavailable::Moved),
                () = shutdown.cancelled() => Err(Unavailable::Moved),
                result = async {
                    self.activate(session, &torrent).await?;
                    torrent.cert.current().await.ok_or(Unavailable::Identity)?;
                    Ok(())
                } => result,
            }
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
            .map(|_| {
                self.signal
                    .setups
                    .available_permits()
                    .min(self.accept.capacity())
            })
    }
    fn wait_for_udp(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            if self.shared.as_ref().is_some_and(Shared::closed) {
                return std::future::pending().await;
            }
            let retry = self.starting.lock().await.clone();
            if let Some(wait) = retry {
                wait.await;
            }
        })
    }
    fn permits(&self, hash: Id20, peer: Id20) -> bool {
        let room = self.active.lock().torrents.get(&hash).is_some_and(|t| {
            t.id != peer && !t.open.holds(peer) && t.slots.available_permits() > 0
        });
        room && self.signal.setups.available_permits() > 0
            && self.accept.capacity() > 0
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
            self.metrics.events.offers_received.fetch_add(1, Relaxed);
            let (run, torrent, slots) = self.work(hash, offer.peer)?;
            let (tx, rx) = oneshot::channel();
            let handle = run.handle.clone();
            handle.spawn(run.connect(hash, torrent, slots, offer, Handshake::Answer(tx)));
            rx.await.ok()
        })
    }
    fn answered(&self, hash: Id20, tracker: &Url, answer: Remote) -> bool {
        let Some((sent, cert)) = self.signal.take(hash, tracker, answer.id) else {
            self.metrics.events.answers_unmatched.fetch_add(1, Relaxed);
            return false;
        };
        let Some((run, torrent, slots)) = self.work(hash, answer.peer) else {
            return false;
        };
        self.metrics.answered.fetch_add(1, Relaxed);
        let handle = run.handle.clone();
        handle.spawn(run.connect(
            hash,
            torrent,
            slots,
            answer,
            Handshake::Offered(Box::new(sent), cert),
        ));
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

    fn metrics(&self) -> Vec<(crate::session_stats::webrtc::WebRtcMetric, u64)> {
        self.snapshot()
    }
    #[cfg(test)]
    fn hold_accept(&self, places: usize) -> Vec<mpsc::OwnedPermit<Link>> {
        (0..places)
            .map_while(|_| self.accept.clone().try_reserve_owned().ok())
            .collect()
    }
}
struct Slots {
    _torrent: OwnedSemaphorePermit,
    _process: OwnedSemaphorePermit,
    accept: mpsc::OwnedPermit<Link>,
    reservation: crate::rtc::Reservation,
}
enum Handshake {
    Answer(oneshot::Sender<Description>),
    Offered(Box<SentOffer>, Identity),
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
    pub stun: Arc<StunServer>,
    pub signal: Arc<Signalling>,
    pub metrics: Arc<Metrics>,
    pub main: OnceLock<Arc<Port>>,
    extras: Mutex<Vec<Weak<Port>>>,
    binding: tokio::sync::Mutex<()>,
    factory: Arc<dyn SocketFactory>,
    bind: SocketAddr,
    handle: Handle,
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
            if !self.stop.is_cancelled() {
                self.metrics.events.route_losses.fetch_add(1, Relaxed);
            }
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
}
