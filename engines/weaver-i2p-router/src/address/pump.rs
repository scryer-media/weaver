// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Each destination is polled by the router. The driver exchanges signed
//! records and encrypted messages with it. No byte streams cross between
//! destinations. A closed driver or generation change drops all streams.

use super::{
    datagrams::{self, Outgoing, Ports},
    records::{Keys, Validated},
    sessions::{Crypto, Delivery},
    *,
};
use crate::{
    Env,
    events::DatagramLoss,
    streaming::{Dispatch, Outbound, Streams},
    tunnels::TunnelId,
    worker::Workers,
};
use std::{
    collections::{HashMap, VecDeque},
    sync::atomic::{AtomicU64, Ordering::Relaxed},
    time::{Duration, Instant},
};
use weaver_i2p_proto::{lease::Lease, streaming::Local};

#[cfg(test)]
mod tests;

pub(super) enum Out {
    Lookup(DestHash),
    Store(u64, Option<Bytes>),
    Packet(Delivery, Charge),
}

pub(super) enum Input {
    Lookup(DestHash, Result<Box<Validated>>),
    Packet(crate::tunnels::Standard, Charge),
}

// The transport must install paths even while a full output queue
// prevents the pump from reading packets. Only the latest set matters.
#[derive(Clone)]
enum LeaseState {
    Idle,
    Renew(u64, Vec<Lease>),
    Published,
}

// A pressure update can hide a path without changing its authenticated
// grant. Publish both together so the first packet observes the limit.
#[derive(Clone, Default)]
pub(super) struct Offer {
    pub attached: Arc<[TunnelId]>,
    pub ids: Vec<TunnelId>,
    pub grants: Vec<(TunnelId, u64)>,
}

pub(super) struct Port {
    pub owner: DestHash,
    // The driver can still own queued output after the pump has exited.
    _charge: Arc<Charge>,
    pub outbound: watch::Sender<Arc<Offer>>,
    received_cells: Arc<AtomicU64>,
    leases: watch::Sender<LeaseState>,
    revision: u64,
    pub input: mpsc::Sender<Input>,
    pub out: mpsc::Receiver<Out>,
    #[cfg(any(test, feature = "test-support"))]
    pub listening: watch::Receiver<bool>,
}

impl Port {
    pub(super) fn received_bytes(&self) -> u64 {
        self.received_cells.load(Relaxed).saturating_mul(1024)
    }

    pub(super) fn renew(&mut self, leases: Vec<Lease>) -> Result<()> {
        let revision = self.revision.checked_add(1).ok_or(Error::Down)?;
        self.leases
            .send(LeaseState::Renew(revision, leases))
            .map_err(|_| Error::Down)?;
        self.revision = revision;
        Ok(())
    }

    pub(super) fn revision(&self) -> u64 {
        self.revision
    }

    pub(super) fn published(&self) -> Result<()> {
        self.leases
            .send(LeaseState::Published)
            .map_err(|_| Error::Down)
    }
}

type Segment = (Outbound, Option<Dispatch>);
type Segments = std::vec::IntoIter<Segment>;
const CRYPTO_SCRATCH: usize = crate::budget::WORKER_SCRATCH;
// Pump mailboxes and one blocked seal, lookup retry metadata, and the
// driver's retained per-hop FIFO slots. Wire bytes have separate permits.
pub(super) const PUMP_BYTES: usize = 64 * 1024
    + 2 * (64 + MAX_QUANTITY as usize * size_of::<TunnelId>())
    + PENDING * (2048 + FIFO_SLACK * size_of::<transport::Outgoing>());

struct Sealed {
    ready: Vec<Out>,
    blocked: Option<Delivery>,
    tail: Segments,
}

#[derive(Default)]
struct Refresh {
    reply: bool,
    items: Vec<Outbound>,
    datagrams: Vec<Outgoing>,
}

pub(super) struct Pump<E> {
    route: Route,
    counts: Arc<crate::driver::metrics::AddressBytes>,
    received_cells: Arc<AtomicU64>,
    workers: Arc<Workers>,
    env: Option<E>,
    // Transfer ownership on each worker handoff without copying the
    // session indices and key material through the job and reply queues.
    crypto: Option<Box<Crypto>>,
    streams: Streams,
    ports: Ports,
    // Signs Datagram2 sends. Streams keep their own.
    signer: Arc<Local>,
    #[cfg(any(test, feature = "test-support"))]
    loopback: bool,
    outbound: watch::Receiver<Arc<Offer>>,
    attached: Arc<[TunnelId]>,
    endpoint: Endpoint,
    incoming: Option<mpsc::Sender<(DestHash, Opened)>>,
    listening: watch::Sender<bool>,
    waiting: HashMap<DestHash, Vec<Dial>>,
    refresh: HashMap<DestHash, Refresh>,
    deferred: usize,
    queued: usize,
    connecting: HashMap<u32, (Opened, Dial)>,
    wake: Option<Instant>,
    leases: watch::Receiver<LeaseState>,
    renewal: Option<Instant>,
    reply: Option<oneshot::Sender<Result<Bytes>>>,
    output: mpsc::Sender<Out>,
    input: mpsc::Receiver<Input>,
    buffered: VecDeque<Input>,
    _charge: Arc<Charge>,
}

struct Dial {
    until: Instant,
    port: u16,
    reply: oneshot::Sender<Result<Opened>>,
}

fn seconds(env: &impl Env) -> Result<u32> {
    env.wall_seconds().ok_or(Error::Down)
}

#[cfg(test)]
use std::time::UNIX_EPOCH;

async fn timer(deadline: Option<Instant>, now: Instant) {
    match deadline {
        Some(at) => tokio::time::sleep(at.saturating_duration_since(now)).await,
        None => std::future::pending().await,
    }
}

impl<E: Env + Sync> Pump<E> {
    pub(super) async fn start(
        open: Open,
        mut env: E,
        handle: &RouterHandle,
        workers: Arc<Workers>,
        counts: Arc<crate::driver::metrics::AddressBytes>,
    ) -> Result<(Self, Port)> {
        handle.route.check()?;
        let generation = handle.route.generation;
        let budget = handle.budget.clone();
        let Ok(charge) = budget.charge(Class::Control, PUMP_BYTES) else {
            let _ = open.reply.send(Err(Error::Busy));
            return Err(Error::Busy);
        };
        let work = workers.clone();
        let mut owner = open.endpoint.owner.clone();
        let job = workers.run_wait(generation, 16384, move || {
            // The address claims its share before the stream table is
            // sized from it.
            let crypto = Crypto::new(Keys::generate(&mut env)?, budget.clone())?;
            let keys = &crypto.keys;
            let streams = Streams::new(
                keys.destination.clone(),
                keys.signing.clone(),
                budget.clone(),
                work,
                generation,
                budget.streams_per_address(),
            )
            .map_err(|_| Error::Busy)?;
            let signer =
                Local::new(keys.destination.clone(), &keys.signing).map_err(|_| Error::Busy)?;
            Ok::<_, Error>((env, crypto, streams, signer))
        });
        let result = tokio::select! {
            _=owner.changed()=>return Err(Error::Unreachable),
            result=job=>result.map_err(|_| Error::Down)?.value,
        };
        let (env, crypto, mut streams, signer) = match result {
            Ok(ready) => ready,
            Err(error) => {
                let _ = open.reply.send(Err(error));
                return Err(error);
            }
        };
        streams.count_into(counts.clone());
        handle.route.check()?;
        let (input, rx) = mpsc::channel(PENDING);
        let (output, out) = mpsc::channel(PENDING);
        let (leases, updates) = watch::channel(LeaseState::Idle);
        let (paths, outbound) = watch::channel(Arc::new(Offer::default()));
        let received_cells = Arc::new(AtomicU64::new(0));
        let (listening, _status) = watch::channel(false);
        let owner = crypto.keys.hash;
        let charge = Arc::new(charge);
        Ok((
            Self {
                route: handle.route.clone(),
                counts,
                received_cells: received_cells.clone(),
                workers,
                env: Some(env),
                crypto: Some(Box::new(crypto)),
                streams,
                ports: Ports::default(),
                signer: Arc::new(signer),
                #[cfg(any(test, feature = "test-support"))]
                loopback: false,
                outbound,
                attached: Arc::default(),
                endpoint: open.endpoint,
                incoming: None,
                listening,
                waiting: HashMap::new(),
                refresh: HashMap::new(),
                deferred: 0,
                wake: None,
                leases: updates,
                renewal: None,
                queued: 0,
                connecting: HashMap::new(),
                reply: Some(open.reply),
                output,
                input: rx,
                buffered: VecDeque::new(),
                _charge: charge.clone(),
            },
            Port {
                owner,
                _charge: charge,
                outbound: paths,
                received_cells,
                leases,
                revision: 0,
                input,
                out,
                #[cfg(any(test, feature = "test-support"))]
                listening: _status,
            },
        ))
    }

    async fn work<T: Send + 'static>(
        &mut self,
        job: impl FnOnce(&mut Crypto, &mut E, u32) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let mut env = self.env.take().ok_or(Error::Down)?;
        let mut crypto = self.crypto.take().ok_or(Error::Down)?;
        let done = self
            .workers
            .run_wait(self.route.generation, CRYPTO_SCRATCH, move || {
                // A lease may expire while waiting for a worker.
                let result = seconds(&env).and_then(|now| job(&mut crypto, &mut env, now));
                crypto.events.flush(&env);
                (env, crypto, result)
            })
            .await
            .map_err(|_| Error::Down)?;
        self.route.check()?;
        let (env, crypto, result) = done.value;
        self.env = Some(env);
        self.crypto = Some(crypto);
        result
    }

    fn dial(&mut self, destination: Bytes, dial: Dial) {
        if dial.reply.is_closed() {
            return;
        }
        match self
            .streams
            .open(self.env.as_mut().unwrap(), destination, 0, dial.port)
        {
            Ok((id, stream)) => {
                self.connecting.insert(id, (stream, dial));
            }
            Err(_) => {
                let _ = dial.reply.send(Err(Error::Busy));
            }
        }
    }

    fn expire_dials(&mut self, now: Instant) {
        if self.wake.is_none_or(|at| now < at) {
            return;
        }
        let mut next = None;
        let mut expired = |dial: &Dial| {
            if dial.until <= now || dial.reply.is_closed() {
                return true;
            }
            next = Some(next.map_or(dial.until, |at: Instant| at.min(dial.until)));
            false
        };
        self.waiting.retain(|_, dials| {
            for dial in dials.extract_if(.., |dial| expired(dial)) {
                self.queued -= 1;
                let _ = dial.reply.send(Err(Error::Open(Unreached::NoReply)));
            }
            !dials.is_empty()
        });
        for (id, (_, dial)) in self.connecting.extract_if(|_, (_, dial)| expired(dial)) {
            self.streams.abandon(id);
            let _ = dial.reply.send(Err(Error::Open(Unreached::Unanswered)));
        }
        self.wake = next;
    }

    // Ready once a caller has dropped its side of a dial. At most PENDING
    // dials are queued or connecting, so each poll costs a bounded scan.
    fn poll_gone(
        waiting: &mut HashMap<DestHash, Vec<Dial>>,
        connecting: &mut HashMap<u32, (Opened, Dial)>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        let mut dials = waiting
            .values_mut()
            .flatten()
            .chain(connecting.values_mut().map(|(_, dial)| dial));
        if dials.any(|dial| dial.reply.poll_closed(cx).is_ready()) {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    }

    // A caller that gave up bounds its dial: free the dial now, and reset
    // a stream whose SYN went out, rather than wait for DIAL_TIMEOUT.
    fn drop_gone(&mut self) {
        self.waiting.retain(|_, dials| {
            let before = dials.len();
            dials.retain(|dial| !dial.reply.is_closed());
            self.queued -= before - dials.len();
            !dials.is_empty()
        });
        for (id, _) in self
            .connecting
            .extract_if(|_, (_, dial)| dial.reply.is_closed())
        {
            self.streams.abandon(id);
        }
    }

    fn finish(&mut self) {
        // A peer's sessions are pinned while it has a live stream. The
        // changes wait in the streams while a worker holds the sessions.
        if let Some(crypto) = self.crypto.as_mut() {
            while let Some((peer, liveness)) = self.streams.peer_changes() {
                match liveness {
                    crate::streaming::Liveness::First => crypto.pin(peer),
                    crate::streaming::Liveness::Last => crypto.unpin(peer),
                }
            }
        }
        while let Some(id) = self.streams.completed() {
            if let Some((stream, dial)) = self.connecting.remove(&id) {
                if !self.streams.is_established(id).unwrap_or(false) {
                    let _ = dial.reply.send(Err(Error::Open(Unreached::Unanswered)));
                } else if let Err(Ok(stream)) = dial.reply.send(Ok(stream)) {
                    // The caller left before the answer: never keep the
                    // peer's stream open with no reader.
                    drop(stream);
                    self.streams.abandon(id);
                }
            }
        }
        if let Some(incoming) = &self.incoming {
            while let Ok(slot) = incoming.try_reserve() {
                let Some(peer) = self.streams.accept() else {
                    break;
                };
                slot.send(peer);
            }
        }
    }

    fn close_listener(&mut self) {
        self.streams.close_listener();
        self.incoming = None;
        self.listening.send_replace(false);
    }

    async fn command(&mut self, cmd: Command, now: u32) -> Result<()> {
        match cmd {
            Command::Listen { incoming, reply } => {
                if self.incoming.as_ref().is_some_and(mpsc::Sender::is_closed) {
                    self.close_listener()
                }
                let result = self.streams.listen(0).map_err(|_| Error::Listener);
                if result.is_ok() {
                    self.incoming = Some(incoming);
                    self.listening.send_replace(true);
                }
                let _ = reply.send(result);
            }
            Command::Connect { peer, port, reply } => {
                if reply.is_closed() {
                    return Ok(());
                }
                if self.queued + self.connecting.len() + self.refresh.len() >= PENDING {
                    let _ = reply.send(Err(Error::Busy));
                    return Ok(());
                }
                let until = self.env.as_ref().unwrap().now() + DIAL_TIMEOUT;
                self.wake = Some(self.wake.map_or(until, |at| at.min(until)));
                let dial = Dial { port, reply, until };
                if let Some(record) = self.crypto.as_mut().unwrap().cache.get(peer, now) {
                    let dest = record.destination.clone();
                    self.crypto.as_mut().unwrap().cache.protect(peer);
                    self.dial(dest, dial);
                } else {
                    let waiting = self.waiting.entry(peer).or_default();
                    if waiting.is_empty() && !self.refresh.contains_key(&peer) {
                        self.output
                            .send(Out::Lookup(peer))
                            .await
                            .map_err(|_| Error::Down)?
                    }
                    waiting.push(dial);
                    self.queued += 1;
                }
            }
            Command::BindDatagrams {
                port,
                incoming,
                reply,
            } => {
                let crypto = self.crypto.as_mut().unwrap();
                let _ = reply.send(self.ports.bind(port, incoming, &mut crypto.events));
            }
            Command::SendDatagram(item) => {
                let crypto = self.crypto.as_mut().unwrap();
                if self.ports.sends_from(item.from_port, &mut crypto.events) {
                    self.send_datagram(item).await?;
                } else {
                    self.ports.lost(DatagramLoss::Unbound);
                }
                self.report_datagrams();
            }
        }
        Ok(())
    }

    fn report_datagrams(&mut self) {
        let now = self.env.as_ref().unwrap().now();
        let crypto = self.crypto.as_mut().unwrap();
        self.ports.report(now, &mut crypto.events);
    }

    // Like an unpaced stream packet, a datagram to a destination without
    // a lease set waits for one lookup; it is never resent.
    async fn send_datagram(&mut self, item: Outgoing) -> Result<()> {
        let peer = item.peer;
        let now = seconds(self.env.as_ref().unwrap())?;
        if self.crypto.as_mut().unwrap().cache.get(peer, now).is_none() {
            if self.deferred < PENDING && self.request_refresh(peer).await? {
                self.refresh.get_mut(&peer).unwrap().datagrams.push(item);
                self.deferred += 1;
            } else {
                self.ports.lost(DatagramLoss::Busy);
            }
            return Ok(());
        }
        let signer = self.signer.clone();
        let result = self
            .work(move |crypto, env, now| {
                let data = item.seal(&signer).map_err(|_| Error::Settings)?;
                crypto.send_turn(env, peer, Some(&data), now, 0)
            })
            .await;
        match result {
            Ok(packet) => {
                self.ports.sent();
                self.enqueue(packet).await
            }
            Err(Error::Down) => Err(Error::Down),
            Err(_) => {
                self.ports.lost(DatagramLoss::Unreachable);
                Ok(())
            }
        }
    }

    // The output batch can observe a new attachment before the idle
    // watch branch runs. Apply retirements before admitting any packet.
    fn observe_paths(&mut self, notified: bool) -> Arc<Offer> {
        let offer = self.outbound.borrow_and_update();
        if notified || offer.has_changed() {
            if !Arc::ptr_eq(&self.attached, &offer.attached) {
                self.streams.attached(&offer.attached);
                self.attached = offer.attached.clone();
            }
            self.streams.paths_changed();
        }
        offer.clone()
    }

    async fn next_stream(&mut self) -> Result<Option<Segment>> {
        let outbound = self.observe_paths(false);
        let cache = &self.crypto.as_ref().unwrap().cache;
        let env = self.env.as_ref().unwrap();
        #[cfg(any(test, feature = "test-support"))]
        if self.loopback {
            return self
                .streams
                .output(env)
                .await
                .map(|item| item.map(|item| (item, None)))
                .map_err(|_| Error::Busy);
        }
        self.streams
            .output_routed(
                env,
                |n| self.counts.stream_resend(n),
                &outbound.ids,
                &outbound.grants,
                seconds(env)?,
                |peer| cache.leases(peer),
            )
            .await
            .map_err(|_| Error::Busy)
    }

    async fn request_refresh(&mut self, peer: DestHash) -> Result<bool> {
        if self.refresh.contains_key(&peer) {
            return Ok(true);
        }
        if self.queued + self.connecting.len() + self.refresh.len() >= PENDING {
            return Ok(false);
        }
        if !self.waiting.contains_key(&peer) {
            self.output
                .send(Out::Lookup(peer))
                .await
                .map_err(|_| Error::Down)?;
        }
        self.refresh.insert(peer, Refresh::default());
        Ok(true)
    }

    async fn transmit(&mut self, peer: DestHash, data: Option<Outbound>) -> Result<()> {
        self.transmit_on(peer, data, None).await
    }

    async fn transmit_on(
        &mut self,
        peer: DestHash,
        data: Option<Outbound>,
        dispatch: Option<Dispatch>,
    ) -> Result<()> {
        let now = seconds(self.env.as_ref().unwrap())?;
        if self.crypto.as_mut().unwrap().cache.get(peer, now).is_none() {
            // Dropping a paced dispatch returns it to its stream for a new
            // path. Only unpaced control traffic can wait here for a lease.
            if !self.request_refresh(peer).await? || dispatch.is_some() {
                return Ok(());
            }
            let refresh = self.refresh.get_mut(&peer).unwrap();
            match data {
                Some(item) if self.deferred < PENDING => {
                    refresh.items.push(item);
                    self.deferred += 1;
                }
                None => refresh.reply = true,
                _ => {}
            }
            return Ok(());
        }
        let result = self
            .work(move |crypto, env, now| Self::seal(crypto, env, now, peer, data, dispatch))
            .await;
        match result {
            Ok(packet) => self.enqueue(packet).await,
            Err(Error::Down) => Err(Error::Down),
            Err(_) => Ok(()), // Stream retransmission handles dropped packets.
        }
    }

    fn seal(
        crypto: &mut Crypto,
        env: &mut E,
        now: u32,
        peer: DestHash,
        data: Option<Outbound>,
        dispatch: Option<Dispatch>,
    ) -> Result<Delivery> {
        if let Some(token) = &dispatch
            && (token.cancelled()
                || token.path.lease.expires <= now
                || !crypto.cache.leases(peer).contains(&token.path.lease))
        {
            return Err(Error::Unreachable);
        }
        // A paced packet carries its path. An unpaced resend moves on to
        // the next lease and tunnel.
        let turn = match (&dispatch, &data) {
            (None, Some(item)) => item.turn,
            _ => 0,
        };
        let mut packet = crypto.send_turn(
            env,
            peer,
            data.as_ref().map(|item| item.data.as_ref()),
            now,
            turn,
        )?;
        if let Some(token) = dispatch {
            packet.via = Some(token.path.via);
            packet.gateway = token.path.lease;
            packet.receipt = Some(token.receipt);
        }
        Ok(packet)
    }

    async fn enqueue(&mut self, packet: Delivery) -> Result<()> {
        let charge = self
            .crypto
            .as_ref()
            .unwrap()
            .budget
            .wait_address_packet(packet.wire.len())
            .await
            .map_err(|_| Error::Busy)?;
        self.output
            .send(Out::Packet(packet, charge))
            .await
            .map_err(|_| Error::Down)
    }

    // Amortize worker handoffs across already-admitted messages. Never wait
    // for another message to fill the batch or bypass the stream pacer.
    async fn send_turn(&mut self) -> Result<bool> {
        use futures::FutureExt;
        let first = self.next_stream().await?;
        self.finish();
        let Some(first) = first else { return Ok(false) };
        let limit = self.output.capacity().clamp(1, 8);
        let mut items = Vec::with_capacity(limit);
        items.push(first);
        let mut more = true;
        while items.len() < limit {
            // A pending signature or budget wait leaves the stream ready.
            let Some(next) = self.next_stream().now_or_never() else {
                break;
            };
            self.finish();
            let Some(item) = next? else {
                more = false;
                break;
            };
            items.push(item);
        }
        self.send_batch(items).await?;
        Ok(more)
    }

    fn seal_prefix(
        crypto: &mut Crypto,
        env: &mut E,
        now: u32,
        mut tail: Segments,
        inline: bool,
    ) -> Result<Sealed> {
        let mut ready = Vec::with_capacity(tail.len());
        let mut blocked = None;
        while let Some((item, _)) = tail.as_slice().first() {
            // Check every segment. Even two adjacent messages to the same
            // destination may straddle a ratchet boundary.
            if inline {
                if !crypto.can_seal_inline(item.peer, now) {
                    break;
                }
            } else if crypto.cache.get(item.peer, now).is_none() {
                break;
            }
            let (item, path) = tail.next().unwrap();
            let packet = match Self::seal(crypto, env, now, item.peer, Some(item), path) {
                Ok(packet) => packet,
                Err(Error::Down) => return Err(Error::Down),
                Err(_) => continue,
            };
            let Ok(charge) = crypto.budget.address_packet(packet.wire.len()) else {
                blocked = Some(packet);
                break;
            };
            ready.push(Out::Packet(packet, charge));
        }
        Ok(Sealed {
            ready,
            blocked,
            tail,
        })
    }

    async fn publish_batch(&mut self, batch: Sealed) -> Result<Segments> {
        for out in batch.ready {
            self.output.send(out).await.map_err(|_| Error::Down)?;
        }
        // Publish charged packets before waiting for space.
        if let Some(packet) = batch.blocked {
            self.enqueue(packet).await?;
        }
        Ok(batch.tail)
    }

    async fn send_batch(&mut self, items: Vec<Segment>) -> Result<()> {
        // At most eight segments per batch, so a linear dedup is bounded.
        let mut peers = Vec::with_capacity(items.len());
        for (item, _) in &items {
            if !peers.contains(&item.peer) {
                peers.push(item.peer);
            }
        }
        self.send_segments(items).await?;
        let now = seconds(self.env.as_ref().unwrap())?;
        for peer in peers {
            self.renew(peer, now).await?;
        }
        Ok(())
    }

    // Only a destination being sent to is looked up ahead of its last
    // lease's end, so an idle one costs nothing.
    async fn renew(&mut self, peer: DestHash, now: u32) -> Result<()> {
        let (lookup, kept) = self.crypto.as_mut().unwrap().cache.renew(peer, now);
        if kept {
            self.streams.leases_changed(peer);
        }
        if lookup {
            self.request_refresh(peer).await?;
        }
        Ok(())
    }

    async fn send_segments(&mut self, items: Vec<Segment>) -> Result<()> {
        let mut rest = items.into_iter();
        let crypto = self.crypto.as_mut().unwrap();
        if let Ok(scratch) = crypto.budget.charge(Class::Control, CRYPTO_SCRATCH) {
            let env = self.env.as_mut().unwrap();
            let now = seconds(env)?;
            let len = rest.len();
            let batch = Self::seal_prefix(crypto, env, now, rest, true);
            crypto.events.flush(env);
            let batch = batch?;
            drop(scratch);
            let advanced = batch.tail.len() < len;
            rest = self.publish_batch(batch).await?;
            if advanced {
                // Return to the owner after at most one bounded pump batch.
                tokio::task::yield_now().await;
            }
        }
        if rest.len() > 1 {
            let batch = self
                .work(move |crypto, env, now| Self::seal_prefix(crypto, env, now, rest, false))
                .await?;
            rest = self.publish_batch(batch).await?;
        }
        // A missed lease takes the normal lookup path in original order.
        for (item, path) in rest {
            self.transmit_on(item.peer, Some(item), path).await?;
        }
        Ok(())
    }

    async fn apply_leases(&mut self) -> Result<()> {
        let state = self.leases.borrow_and_update().clone();
        self.renewal = None;
        match state {
            LeaseState::Idle => {}
            LeaseState::Renew(revision, leases) => {
                let requested = self.env.as_ref().unwrap().now();
                let result = self
                    .work(move |crypto, _, now| {
                        Ok(crypto.publish(&leases, now).map(|()| crypto.local.clone()))
                    })
                    .await?;
                if matches!(result, Err(Error::Busy)) {
                    // Retry the latest watch value when the signing clock
                    // catches up, even if several sets arrived in the meantime.
                    self.renewal = Some(requested + Duration::from_secs(1));
                } else if !self.leases.has_changed().map_err(|_| Error::Down)? {
                    // Never substitute the previous signed record on failure.
                    self.output
                        .send(Out::Store(revision, result.ok()))
                        .await
                        .map_err(|_| Error::Down)?;
                }
            }
            LeaseState::Published => {
                if let Some(reply) = self.reply.take() {
                    let crypto = self.crypto.as_ref().unwrap();
                    if crypto.local.is_empty() {
                        return Err(Error::Down);
                    }
                    reply
                        .send(Ok(crypto.keys.destination.clone()))
                        .map_err(|_| Error::Down)?;
                }
            }
        }
        Ok(())
    }

    async fn event(&mut self, event: Input) -> Result<()> {
        match event {
            Input::Lookup(peer, wire) => {
                let dials = self.waiting.remove(&peer).unwrap_or_default();
                let deferred = self.refresh.remove(&peer);
                self.deferred -= deferred
                    .as_ref()
                    .map_or(0, |r| r.items.len() + r.datagrams.len());
                if dials.is_empty() && deferred.is_none() {
                    return Ok(());
                };
                self.queued -= dials.len();
                let now = seconds(self.env.as_ref().unwrap())?;
                let result = wire.and_then(|record| {
                    self.crypto
                        .as_mut()
                        .unwrap()
                        .cache
                        .accept(peer, *record, now)
                });
                if matches!(result, Err(Error::Down)) {
                    return Err(Error::Down);
                }
                if result.is_ok() {
                    let crypto = self.crypto.as_mut().unwrap();
                    crypto.events.emit(crate::events::Event::Lease(
                        crate::events::LeaseSet::PeerUpdated {
                            source: crate::events::LeaseSource::Lookup,
                        },
                    ));
                    crypto.events.flush(self.env.as_ref().unwrap());
                    self.streams.leases_changed(peer);
                    if let Some(refresh) = deferred {
                        if refresh.reply && refresh.items.is_empty() {
                            self.transmit(peer, None).await?;
                        }
                        for item in refresh.items {
                            self.transmit(peer, Some(item)).await?;
                        }
                        for item in refresh.datagrams {
                            self.send_datagram(item).await?;
                        }
                        self.report_datagrams();
                    }
                } else if let Some(refresh) = deferred
                    && !refresh.datagrams.is_empty()
                {
                    for _ in &refresh.datagrams {
                        self.ports.lost(DatagramLoss::Unreachable);
                    }
                    self.report_datagrams();
                }
                for dial in dials {
                    match &result {
                        Ok(dest) => self.dial(dest.clone(), dial),
                        Err(e) => {
                            let _ = dial.reply.send(Err(*e));
                        }
                    }
                }
            }
            Input::Packet(wire, charge) => {
                // Drain only the ready prefix. Keep the original charge for
                // every input and stop at a control or session reply boundary.
                let mut queue = std::mem::take(&mut self.buffered);
                queue.push_front(Input::Packet(wire, charge));
                while queue.len() < 8 && matches!(queue.back(), Some(Input::Packet(..))) {
                    let Ok(event) = self.input.try_recv() else {
                        break;
                    };
                    queue.push_back(event);
                }
                let (frames, tail) = self
                    .work(move |crypto, _, now| {
                        let mut frames = Vec::with_capacity(queue.len());
                        while let Some(Input::Packet(wire, _)) = queue.front() {
                            let bytes = wire.len();
                            // Keep large or multi-clove decodes on their own
                            // pass within the usual worker scratch allowance.
                            if !frames.is_empty() && bytes > 4096 {
                                break;
                            }
                            let Some(Input::Packet(wire, charge)) = queue.pop_front() else {
                                unreachable!()
                            };
                            let mut received = match crypto.receive(wire.message(), now) {
                                Ok(received) => received,
                                Err(dropped) => {
                                    frames.push((bytes, Err(dropped)));
                                    if dropped.error == Error::Down {
                                        break;
                                    }
                                    continue;
                                }
                            };
                            // In the usual single-clove case, authenticate and
                            // decompress on this worker pass. A signed close or
                            // reset may still require the previous stream key.
                            let datagrams = datagrams::split(&mut received.data);
                            let decoded = match received.data.as_slice() {
                                [data] => crate::streaming::Decoded::standalone(
                                    data,
                                    received.peer,
                                    crypto.keys.hash,
                                    now,
                                ),
                                _ => None,
                            };
                            if decoded.is_some() {
                                received.data.clear();
                            }
                            let stop = received.reply || decoded.is_none() || bytes > 4096;
                            frames.push((bytes, Ok((received, decoded, datagrams, charge))));
                            if stop {
                                break;
                            }
                        }
                        Ok((frames, queue))
                    })
                    .await?;
                self.buffered = tail;
                for (bytes, result) in frames {
                    let (received, decoded, datagrams, charge) = match result {
                        Ok(item) => item,
                        Err(dropped) => {
                            self.counts.unclassified.discarded(dropped.reason, bytes);
                            if dropped.error == Error::Down {
                                return Err(dropped.error);
                            }
                            continue;
                        }
                    };
                    self.counts.streams.received(bytes);
                    // Estimate inbound demand only after authentication,
                    // including the padding of the final tunnel cell.
                    let cells = bytes.div_ceil(weaver_i2p_proto::tunnel::MAX_FRAGMENTS_BYTES);
                    self.received_cells.fetch_add(cells as u64, Relaxed);
                    if received.learned {
                        self.streams.leases_changed(received.peer);
                    }
                    if let Some(frame) = decoded {
                        let _ =
                            self.streams
                                .decoded(self.env.as_mut().unwrap(), received.peer, frame);
                    }
                    for data in received.data {
                        let _ = self
                            .streams
                            .input(self.env.as_mut().unwrap(), received.peer, data)
                            .await;
                    }
                    if !datagrams.is_empty() {
                        let crypto = self.crypto.as_mut().unwrap();
                        for item in datagrams {
                            match item {
                                datagrams::Inbound::Raw(envelope) => self.ports.deliver(
                                    received.peer,
                                    envelope,
                                    &crypto.budget,
                                    &mut crypto.events,
                                ),
                                datagrams::Inbound::Lost(loss) => self.ports.lost(loss),
                            }
                        }
                        self.report_datagrams();
                    }
                    drop(charge);
                    self.finish();
                    if received.reply {
                        if let Some((item, path)) = self.next_stream().await? {
                            let (peer, matched) = (item.peer, item.peer == received.peer);
                            self.transmit_on(peer, Some(item), path).await?;
                            let now = seconds(self.env.as_ref().unwrap())?;
                            self.renew(peer, now).await?;
                            if matched {
                                return Ok(());
                            }
                        }
                        self.transmit(received.peer, None).await?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn drive(&mut self) -> Result<()> {
        let ready = self.streams.ready();
        loop {
            self.route.check()?;
            let instant = self.env.as_ref().unwrap().now();
            let renewal_due = match self.renewal {
                Some(at) => at <= instant,
                None => self.leases.has_changed().map_err(|_| Error::Down)?,
            };
            if renewal_due {
                self.apply_leases().await?;
                continue;
            }
            self.expire_dials(instant);
            self.finish();
            if self.send_turn().await? {
                ready.notify_one();
            }
            // Do this outside the opportunistic, cancellable batch poll.
            while let Some(peer) = self.streams.take_lookup() {
                self.request_refresh(peer).await?;
            }
            let env = self.env.as_ref().unwrap();
            let now = seconds(env)?;
            let instant = env.now();
            let crypto = self.crypto.as_mut().unwrap();
            crypto.expire(now);
            crypto.events.flush(env);
            if let Some(peer) = crypto.due_update(now) {
                self.transmit(peer, None).await?;
                continue;
            }
            let deadline = crypto
                .deadline()
                .and_then(|at| {
                    instant.checked_add(Duration::from_secs(u64::from(at.saturating_sub(now))))
                })
                .into_iter()
                .chain(self.streams.next_deadline())
                .chain(self.renewal)
                .chain(self.wake)
                .min();
            tokio::select! {
                changed=self.leases.changed(), if self.renewal.is_none()=>{
                    changed.map_err(|_| Error::Down)?;
                    self.apply_leases().await?;
                },
                event=async {
                    match self.buffered.pop_front() {
                        Some(event) => Some(event),
                        None => self.input.recv().await,
                    }
                }=>self.event(event.ok_or(Error::Down)?).await?,
                cmd=self.endpoint.commands.recv()=>self.command(cmd.ok_or(Error::Down)?,now).await?,
                changed=self.outbound.changed()=>{
                    changed.map_err(|_| Error::Down)?;
                    self.observe_paths(true);
                },
                _=ready.notified()=>{},
                _=async {
                    if let Some(tx)=&self.incoming {
                        let _=tx.reserve().await;
                    }
                }, if self.streams.awaiting_accept() && self.incoming.is_some()=>{},
                _=std::future::poll_fn(|cx| Self::poll_gone(&mut self.waiting, &mut self.connecting, cx)), if self.queued + self.connecting.len() > 0=>self.drop_gone(),
                _=timer(deadline,instant)=>{},
                _=async{if let Some(tx)=&self.incoming{tx.closed().await}else{std::future::pending().await}}=>self.close_listener(),
            }
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn run_loopback(mut self) {
        self.loopback = true;
        self.run().await;
    }

    pub(super) async fn run(mut self) {
        let route = self.route.clone();
        let output = self.output.clone();
        let mut owner = self.endpoint.owner.clone();
        tokio::select! {biased;_=route.revoked()=>{},_=owner.changed()=>{},_=output.closed()=>{},_=self.drive()=>{}}
        self.streams.revoke();
    }
}
