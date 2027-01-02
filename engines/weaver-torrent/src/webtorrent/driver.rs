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
    peer_handle::{Candidate, TrackerPeerId},
    rtc::{Offer, OfferedBy, RtcEndpoint, Unavailable},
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
    engaged: Arc<PeerIds>,
}
/// The setups and open channels of a torrent, counted by the peer id the
/// tracker named for the peer at the far end. That id names the client.
/// The id in its BitTorrent handshake need not: libtorrent sends a new one
/// on each connection (`torrent::create_peer_connection`) and keeps one
/// WebRTC peer per address (`peer_list::add_rtc_peer`), so it drops a
/// second channel unread. No setup starts with a peer that has a setup
/// running or holds a channel.
///
/// A peer whose setup failed is skipped for a while: 120 seconds after the
/// first failure, doubling with each further one in a row, up to 30 minutes.
/// A setup failed when the remote never answered it, or when the remote
/// closed the open channel before the BitTorrent handshake completed. Both
/// count in one streak per peer id. A completed handshake forgets it.
#[derive(Default)]
pub(super) struct PeerIds(Mutex<Engagements>);
#[derive(Default)]
struct Engagements {
    running: HashMap<Id20, u32>,
    failed: HashMap<Id20, Failure>,
    // The route's counters: `failed_peers` moves with `failed`.
    metrics: Arc<Metrics>,
}
struct Failure {
    until: Instant,
    streak: u32,
}
const FAILED_FIRST: Duration = Duration::from_secs(120);
const FAILED_MOST: Duration = Duration::from_secs(30 * 60);
const FAILED_PEERS: usize = 256;

/// Why a setup with a peer id does not start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// A setup or an open channel already has this peer id.
    Engaged,
    /// The peer's last setups failed and it is skipped for now.
    Failed,
}
/// How a channel counted in [`PeerIds`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Ending {
    /// The BitTorrent handshake completed on the channel.
    Handshake,
    /// The remote never answered the setup, or closed the open channel
    /// before the handshake.
    Failed,
    /// Anything else: a local end, a revoke, or a remote that was heard and
    /// then timed out.
    Other,
}
impl PeerIds {
    fn new(metrics: Arc<Metrics>) -> Self {
        Self(Mutex::new(Engagements {
            running: HashMap::new(),
            failed: HashMap::new(),
            metrics,
        }))
    }
    fn refusal(&self, peer: Id20, now: Instant) -> Option<Refusal> {
        self.0.lock().refusal(peer, now)
    }
    /// Count a setup with `peer` from now until the returned place drops.
    pub(super) fn engage(self: &Arc<Self>, peer: Id20, now: Instant) -> Result<Engaged, Refusal> {
        let mut ids = self.0.lock();
        if let Some(refusal) = ids.refusal(peer, now) {
            return Err(refusal);
        }
        *ids.running.entry(peer).or_default() += 1;
        Ok(Engaged {
            ids: self.clone(),
            peer,
            ending: Ending::Other,
        })
    }
}
impl Engagements {
    fn refusal(&self, peer: Id20, now: Instant) -> Option<Refusal> {
        if self.running.contains_key(&peer) {
            Some(Refusal::Engaged)
        } else if self.failed.get(&peer).is_some_and(|c| c.until > now) {
            Some(Refusal::Failed)
        } else {
            None
        }
    }
    // Moves the route's count of remembered peers by the change `change`
    // makes to the memory.
    fn remembering(&mut self, change: impl FnOnce(&mut HashMap<Id20, Failure>)) {
        let before = self.failed.len();
        change(&mut self.failed);
        let after = self.failed.len();
        let gauge = &self.metrics.failed_peers;
        if after > before {
            gauge.fetch_add((after - before) as u64, Relaxed);
        } else if before > after {
            gauge.fetch_sub((before - after) as u64, Relaxed);
        }
    }
    fn forget(&mut self, peer: Id20) {
        self.remembering(|failed| {
            failed.remove(&peer);
        });
    }
    fn record_failure(&mut self, peer: Id20, now: Instant) {
        self.metrics
            .events
            .setup_failures_remembered
            .fetch_add(1, Relaxed);
        self.remembering(|failed| remember(failed, peer, now));
    }
}
impl Drop for Engagements {
    fn drop(&mut self) {
        self.remembering(HashMap::clear);
    }
}
fn remember(failed: &mut HashMap<Id20, Failure>, peer: Id20, now: Instant) {
    if !failed.contains_key(&peer) && failed.len() >= FAILED_PEERS {
        failed.retain(|_, c| c.until > now);
        if failed.len() >= FAILED_PEERS
            && let Some(soonest) = failed
                .iter()
                .min_by_key(|(_, c)| c.until)
                .map(|(id, _)| *id)
        {
            failed.remove(&soonest);
        }
    }
    let entry = failed.entry(peer).or_insert(Failure {
        until: now,
        streak: 0,
    });
    let delay = FAILED_FIRST
        .saturating_mul(1 << entry.streak.min(16))
        .min(FAILED_MOST);
    entry.streak = entry.streak.saturating_add(1);
    entry.until = now + delay;
}
/// One setup's place in [`PeerIds`], given up when it drops. The ending
/// set on it is recorded in the same step.
pub(super) struct Engaged {
    ids: Arc<PeerIds>,
    peer: Id20,
    ending: Ending,
}
impl Engaged {
    pub(super) fn ended(&mut self, ending: Ending) {
        self.ending = ending;
    }
}
impl Drop for Engaged {
    fn drop(&mut self) {
        let mut ids = self.ids.0.lock();
        if let std::collections::hash_map::Entry::Occupied(mut at) = ids.running.entry(self.peer) {
            *at.get_mut() -= 1;
            if *at.get() == 0 {
                at.remove();
            }
        }
        match self.ending {
            Ending::Handshake => ids.forget(self.peer),
            Ending::Failed => ids.record_failure(self.peer, Instant::now()),
            Ending::Other => {}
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

/// The kernel buffer behind the receive windows a socket's peers are given,
/// so a burst inside those windows waits there and is not dropped.
fn receive_buffer(session: &Session) -> usize {
    crate::udp_options::receive_buffer_for(session.connection_slots.limit())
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

    /// Reads the torrent's memory of peer ids, also after it is finished.
    #[cfg(test)]
    pub(crate) fn memory(&self, hash: Id20) -> Option<impl Fn(Id20) -> Option<Refusal> + use<>> {
        let torrent = self.active.lock().torrents.get(&hash)?.clone();
        Some(move |peer| torrent.engaged.refusal(peer, Instant::now()))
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
                        engaged: sibling
                            .as_ref()
                            .map(|t| t.engaged.clone())
                            .unwrap_or_else(|| Arc::new(PeerIds::new(self.metrics.clone()))),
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
        *retry = matches!(result, Err(Unavailable::NoUdp | Unavailable::NoDriver))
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
                .bind_buffered_udp(bind, receive_buffer(&session))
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
                let runtime = match builder.enable_all().build() {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = tx.send(Err(error));
                        return;
                    }
                };
                if tx.send(Ok(runtime.handle().clone())).is_ok() {
                    runtime.block_on(thread_stop.cancelled());
                }
            })
            .map_err(|error| {
                weaver_log_throttle::warn_throttled!(
                    every = std::time::Duration::from_secs(60),
                    %error,
                    "WebRTC driver thread could not start"
                );
                Unavailable::NoDriver
            })?;
        let handle = match rx.await {
            Ok(Ok(handle)) => handle,
            Ok(Err(error)) => {
                weaver_log_throttle::warn_throttled!(
                    every = std::time::Duration::from_secs(60),
                    %error,
                    "WebRTC driver runtime could not be built"
                );
                return Err(Unavailable::NoDriver);
            }
            // The thread ends before it answers only when it panics.
            Err(_) => {
                weaver_log_throttle::warn_throttled!(
                    every = std::time::Duration::from_secs(60),
                    "WebRTC driver thread ended before it started"
                );
                return Err(Unavailable::NoDriver);
            }
        };
        let run = Arc::new(Run {
            active: Arc::downgrade(&self.active),
            session: Arc::downgrade(&session),
            stop: stop.clone(),
            stun: Arc::new(StunServer::new(session.resolver.clone(), &self.server)),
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
        tracing::info!(
            parent: session.rs(),
            bind = %bind,
            shares_utp_socket = self.shared.is_some(),
            stun = %self.server,
            "WebRTC endpoint started"
        );
        active.run = Some(run);
        Ok(())
    }

    fn work(
        &self,
        hash: Id20,
        peer: Id20,
        offered_by: OfferedBy,
    ) -> Option<(Arc<Run>, Arc<Torrent>, Slots)> {
        let active = self.active.lock();
        let torrent = active.torrents.get(&hash)?.clone();
        let run = active.run.clone()?;
        drop(active);
        if run.stop.is_cancelled() || peer == torrent.id {
            return None;
        }
        let refusals = &self.metrics.refusals;
        let engaged = match torrent.engaged.engage(peer, Instant::now()) {
            Ok(engaged) => engaged,
            Err(refusal) => {
                match refusal {
                    Refusal::Engaged => &refusals.peer_limit,
                    Refusal::Failed => &refusals.peer_failed,
                }
                .fetch_add(1, Relaxed);
                return None;
            }
        };
        let Ok(local) = torrent.slots.clone().try_acquire_owned() else {
            refusals.torrent_limit.fetch_add(1, Relaxed);
            return None;
        };
        let Ok(process) = self.signal.setups.clone().try_acquire_owned() else {
            self.signal.setup_denials.fetch_add(1, Relaxed);
            refusals.process_limit.fetch_add(1, Relaxed);
            return None;
        };
        // The opened channel's place in the accept queue is held from here
        // through ICE and DTLS. A setup never opens without one.
        let Ok(accept) = self.accept.clone().try_reserve_owned() else {
            refusals.accept_limit.fetch_add(1, Relaxed);
            return None;
        };
        let Some(reservation) =
            run.session
                .upgrade()?
                .reserve_rtc(hash, TrackerPeerId(peer), offered_by)
        else {
            refusals.peer_limit.fetch_add(1, Relaxed);
            return None;
        };
        let slots = Slots {
            engaged,
            _torrent: local,
            _process: process,
            accept,
            reservation,
        };
        self.metrics.events.setups_started.fetch_add(1, Relaxed);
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
            .ok_or_else(|| RouteClosed.into())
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
        let now = Instant::now();
        let room = self.active.lock().torrents.get(&hash).is_some_and(|t| {
            t.id != peer
                && t.engaged.refusal(peer, now).is_none()
                && t.slots.available_permits() > 0
        });
        room && self.signal.setups.available_permits() > 0
            && self.accept.capacity() > 0
            && self
                .session
                .get()
                .and_then(Weak::upgrade)
                .is_some_and(|s| s.rtc_permits(hash, Candidate::Rtc(TrackerPeerId(peer))))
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
            let (run, torrent, slots) = self.work(hash, offer.peer, OfferedBy::Peer)?;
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
        let Some((run, torrent, slots)) = self.work(hash, answer.peer, OfferedBy::Us) else {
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
    fn refusal(&self, hash: Id20, peer: Id20) -> Option<Refusal> {
        let torrent = self.active.lock().torrents.get(&hash)?.clone();
        torrent.engaged.refusal(peer, Instant::now())
    }
    #[cfg(test)]
    fn hold_accept(&self, places: usize) -> Vec<mpsc::OwnedPermit<Link>> {
        (0..places)
            .map_while(|_| self.accept.clone().try_reserve_owned().ok())
            .collect()
    }
}
struct Slots {
    engaged: Engaged,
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
            .is_some_and(|s| s.rtc_permits(hash, Candidate::Ip(addr)))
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
        let ask = receive_buffer(self.session.upgrade()?.as_ref());
        let socket = self
            .factory
            .bind_buffered_udp(SocketAddr::new(self.bind.ip(), 0), ask)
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

/// The WebRTC route ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("WebRTC route closed")]
struct RouteClosed;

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
    fn a_peer_with_a_setup_running_is_refused_until_it_ends() {
        let ids = Arc::new(PeerIds::default());
        let (peer, other) = (Id20::new([1; 20]), Id20::new([2; 20]));
        let now = Instant::now();
        let first = ids.engage(peer, now).unwrap();
        assert_eq!(ids.engage(peer, now).err(), Some(Refusal::Engaged));
        assert_eq!(ids.refusal(peer, now), Some(Refusal::Engaged));
        let _other = ids.engage(other, now).unwrap();
        drop(first);
        assert_eq!(ids.refusal(peer, now), None);
        ids.engage(peer, now).unwrap();
    }

    #[test]
    fn a_peer_whose_setups_fail_waits_and_the_wait_doubles() {
        let ids = PeerIds::default();
        let peer = Id20::new([1; 20]);
        let start = Instant::now();
        let mut at = start;
        for wait in [120, 240, 480, 960, 1800, 1800] {
            ids.0.lock().record_failure(peer, at);
            let until = at + Duration::from_secs(wait);
            assert_eq!(
                ids.refusal(peer, until - Duration::from_millis(1)),
                Some(Refusal::Failed),
                "{wait}"
            );
            assert_eq!(ids.refusal(peer, until), None, "{wait}");
            at = until;
        }
        assert_eq!(ids.refusal(Id20::new([2; 20]), start), None);
    }

    #[test]
    fn a_completed_handshake_forgets_the_peer() {
        let ids = Arc::new(PeerIds::default());
        let peer = Id20::new([1; 20]);
        let now = Instant::now();
        let mut setup = ids.engage(peer, now).unwrap();
        setup.ended(Ending::Failed);
        drop(setup);
        assert_eq!(ids.0.lock().failed[&peer].streak, 1);
        let later = ids.0.lock().failed[&peer].until;
        let mut setup = ids.engage(peer, later).unwrap();
        setup.ended(Ending::Handshake);
        drop(setup);
        assert!(ids.0.lock().failed.is_empty());
        let mut setup = ids.engage(peer, later).unwrap();
        setup.ended(Ending::Other);
        drop(setup);
        assert!(ids.0.lock().failed.is_empty());
    }

    // The route counts the peer ids its torrents remember, through each
    // failure, a handshake that forgets one, an eviction at the cap and the
    // end of a torrent's memory.
    #[test]
    fn the_route_counts_the_peers_it_remembers() {
        let metrics = Arc::new(Metrics::default());
        let remembered = || metrics.failed_peers.load(Relaxed);
        let recorded = || metrics.events.setup_failures_remembered.load(Relaxed);
        let ids = Arc::new(PeerIds::new(metrics.clone()));
        let other = Arc::new(PeerIds::new(metrics.clone()));
        let now = Instant::now();
        let end = |ids: &Arc<PeerIds>, peer: u8, at, ending| {
            let mut setup = ids.engage(Id20::new([peer; 20]), at).unwrap();
            setup.ended(ending);
        };
        end(&ids, 1, now, Ending::Failed);
        end(&other, 1, now, Ending::Failed);
        end(&ids, 2, now, Ending::Failed);
        assert_eq!((remembered(), recorded()), (3, 3));
        let later = ids.0.lock().failed[&Id20::new([1; 20])].until;
        end(&ids, 1, later, Ending::Failed);
        assert_eq!((remembered(), recorded()), (3, 4));
        end(&ids, 1, later + FAILED_MOST, Ending::Handshake);
        end(&ids, 3, now, Ending::Other);
        assert_eq!((remembered(), recorded()), (2, 4));
        for n in 0..300u16 {
            let mut peer = [0; 20];
            peer[..2].copy_from_slice(&n.to_be_bytes());
            ids.0.lock().record_failure(Id20::new(peer), now);
        }
        assert_eq!(remembered(), FAILED_PEERS as u64 + 1);
        drop(ids);
        assert_eq!(remembered(), 1);
        drop(other);
        assert_eq!(remembered(), 0);
    }

    #[test]
    fn the_memory_keeps_256_peers_and_drops_expired_ones_first() {
        let ids = PeerIds::default();
        let start = Instant::now();
        let id = |n: u16| {
            let mut bytes = [0; 20];
            bytes[..2].copy_from_slice(&n.to_be_bytes());
            Id20::new(bytes)
        };
        // Peer 0 closes twice and is skipped longest. Peer 1 expires first.
        ids.0.lock().record_failure(id(0), start);
        ids.0.lock().record_failure(id(0), start);
        for n in 1..256 {
            ids.0
                .lock()
                .record_failure(id(n), start + Duration::from_secs(u64::from(n)));
        }
        // Peers 1 and 2 have expired by then.
        let late = start + Duration::from_secs(122);
        let mut memory = ids.0.lock();
        memory.record_failure(id(256), late);
        assert_eq!(memory.failed.len(), 255, "the expired entries went");
        assert!(!memory.failed.contains_key(&id(1)));
        assert!(!memory.failed.contains_key(&id(2)));
        memory.record_failure(id(257), late);
        assert_eq!(memory.failed.len(), 256);
        memory.record_failure(id(258), late);
        assert_eq!(memory.failed.len(), 256);
        assert!(
            !memory.failed.contains_key(&id(3)),
            "the one that expires soonest went next"
        );
        for n in [0, 4, 255, 256, 257, 258] {
            assert!(memory.failed.contains_key(&id(n)), "{n}");
        }
    }
}
