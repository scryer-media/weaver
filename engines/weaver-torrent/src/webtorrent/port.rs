// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Packet classification is synchronous on the shared reader. Identity,
//! permissions, STUN and all crypto stay on the route's driver.
use super::{Signalling, addresses::RouteAddresses, driver::Metrics};
use crate::{
    Session,
    core::hash_id::Id20,
    core::net::{datagram_retry_wait, is_closed_socket_error, is_datagram_error},
    network::{BoxFuture, DatagramSocket, DatagramTap, DhtTap},
};
use parking_lot::Mutex;
use std::{
    collections::{HashMap, hash_map::RandomState},
    hash::BuildHasher,
    io,
    net::SocketAddr,
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    task::{Context, Poll},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use weaver_webrtc::{
    budget::{Budget, Class, Grant},
    sdp::Allowed,
    stun,
};

// A shared socket has one reader. Keep its batches under the same lock
// that attaches the route, so a replacement also retires the old buffers.
#[derive(Default)]
struct Tap(Mutex<Option<(Arc<Ingress>, Batches)>>);
impl Tap {
    fn attach(&self, gate: &Arc<Ingress>) {
        self.0.lock().replace((gate.clone(), Batches::default()));
    }

    fn detach(&self, gate: &Arc<Ingress>) {
        self.0.lock().take_if(|(live, _)| Arc::ptr_eq(live, gate));
    }
}
impl DatagramTap for Tap {
    fn take(&self, head: &[u8], tail: &[u8], from: SocketAddr) {
        if let Some((gate, batches)) = self.0.lock().as_mut() {
            gate.take(batches, head, tail, from)
        }
    }
}
pub(crate) struct Shared {
    pub socket: Arc<dyn DatagramSocket>,
    tap: Arc<Tap>,
    reader: Option<Arc<DhtOwner>>,
    pub dht: bool,
}
impl Shared {
    pub fn new(socket: Arc<dyn DatagramSocket>, classifier: &DhtTap, dht: bool) -> Self {
        let tap = Arc::new(Tap::default());
        assert!(classifier.rtc.set(tap.clone()).is_ok());
        Self {
            socket,
            tap,
            dht,
            reader: None,
        }
    }

    pub fn over_dht(socket: Arc<dyn DatagramSocket>) -> (Self, Arc<dyn DatagramSocket>) {
        let classifier = DhtTap::default();
        let mut shared = Self::new(socket.clone(), &classifier, true);
        let reader = Arc::new(DhtOwner(Mutex::new(Some(Weak::new()))));
        shared.reader = Some(reader.clone());
        (shared, Arc::new(DhtReader(socket, classifier, reader)))
    }

    // Register under the active-run lock. A permanently closed reader must
    // not be reused by a later activation on the same session.
    pub(super) fn register(&self, run: &Arc<super::driver::Run>) -> bool {
        let Some(reader) = &self.reader else {
            return true;
        };
        let mut current = reader.0.lock();
        let Some(owner) = current.as_mut() else {
            return false;
        };
        *owner = Arc::downgrade(run);
        true
    }

    pub(super) fn closed(&self) -> bool {
        self.reader
            .as_ref()
            .is_some_and(|reader| reader.0.lock().is_none())
    }
}

struct DhtOwner(Mutex<Option<Weak<super::driver::Run>>>);
impl DhtOwner {
    fn close(&self) {
        let owner = self.0.lock().take();
        if let Some(run) = owner.and_then(|run| run.upgrade()) {
            run.invalidate(true);
        }
    }
}

struct DhtReader(Arc<dyn DatagramSocket>, DhtTap, Arc<DhtOwner>);
impl DatagramSocket for DhtReader {
    fn bind_addr(&self) -> SocketAddr {
        self.0.bind_addr()
    }
    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
        Box::pin(async move {
            loop {
                let (n, addr) = self.0.recv_from(buf).await.inspect_err(|error| {
                    if is_closed_socket_error(error) {
                        self.2.close();
                    }
                })?;
                if !self.1.take_rtc(&buf[..n], &[], addr) {
                    return Ok((n, addr));
                }
            }
        })
    }
    fn send_to<'a>(&'a self, buf: &'a [u8], to: SocketAddr) -> BoxFuture<'a, io::Result<usize>> {
        self.0.send_to(buf, to)
    }
    fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        to: SocketAddr,
    ) -> Poll<io::Result<usize>> {
        self.0.poll_send_to(cx, buf, to)
    }
    fn link_mtu(&self) -> Option<u16> {
        self.0.link_mtu()
    }
}

pub(super) struct Packet {
    pub from: SocketAddr,
    pub bytes: bytes::BytesMut,
    _space: Arc<Grant>,
}

// The socket reader slices eight datagrams out of one allocation. The
// charge stays with all outstanding slices, even after replacing the slab.
struct Slab {
    bytes: bytes::BytesMut,
    space: Arc<Grant>,
}
impl Slab {
    fn take(&mut self) -> Option<(bytes::BytesMut, Arc<Grant>)> {
        if !self.bytes.try_reclaim(1500) {
            return None;
        }
        let tail = self.bytes.split_off(1500);
        Some((std::mem::replace(&mut self.bytes, tail), self.space.clone()))
    }
}

// The driver returns slices by dropping them. Keep one exhausted slab
// around while filling its successor, so the reader can reclaim it once
// all eight slices are back. Never wait for a slow consumer.
#[derive(Default)]
struct Batches {
    current: Option<Slab>,
    previous: Option<Slab>,
}

// Scope the probe to the task opening a test port. Its reader and driver
// then update only that port's counters, even in parallel test runs.
#[cfg(test)]
tokio::task_local! {
    static SAMPLE: Arc<IngressSample>;
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct IngressSample {
    pub(crate) encrypted: AtomicUsize,
    pub(crate) largest: AtomicUsize,
    pub(crate) regular: AtomicUsize,
    pub(crate) setup: AtomicUsize,
    pub(crate) strangers: AtomicUsize,
    pub(crate) peer: AtomicUsize,
    pub(crate) per_poll: AtomicUsize,
}

#[cfg(test)]
impl Shared {
    pub(crate) async fn measure_ingress(open: impl Future<Output = ()>) -> Arc<IngressSample> {
        let sample = Arc::new(IngressSample::default());
        SAMPLE.scope(sample.clone(), open).await;
        sample
    }
}

struct Ingress {
    #[cfg(test)]
    sample: Option<Arc<IngressSample>>,
    budget: Arc<Budget>,
    key: RandomState,
    known: Box<[AtomicUsize; 4096]>,
    checking: Box<[AtomicUsize; 4096]>,
    setup: mpsc::Sender<Packet>,
    regular: mpsc::Sender<Packet>,
    strangers: mpsc::Sender<Packet>,
    metrics: Arc<Metrics>,
}
impl Ingress {
    fn buffer(
        &self,
        batches: &mut Batches,
        known: bool,
        len: usize,
    ) -> Option<(bytes::BytesMut, Arc<Grant>)> {
        let headroom = self.budget.maximum(Class::Packet) / 8;
        if known {
            if let Some(buf) = batches.current.as_mut().and_then(Slab::take) {
                return Some(buf);
            }
            std::mem::swap(&mut batches.current, &mut batches.previous);
            if let Some(buf) = batches.current.as_mut().and_then(Slab::take) {
                return Some(buf);
            }
            batches.current = None;
            if let Some(grant) =
                self.budget
                    .reserve_with_headroom(Class::Packet, 8 * (1500 + 64), headroom)
            {
                return batches
                    .current
                    .insert(Slab {
                        bytes: bytes::BytesMut::with_capacity(8 * 1500),
                        space: Arc::new(grant),
                    })
                    .take();
            }
        }
        let grant = self.budget.reserve_with_headroom(
            Class::Packet,
            len + 64,
            if known { 0 } else { headroom },
        )?;
        Some((bytes::BytesMut::with_capacity(len), Arc::new(grant)))
    }
    fn index(&self, addr: SocketAddr) -> usize {
        let [lo, hi, ..] = self.key.hash_one(addr).to_le_bytes();
        usize::from(u16::from_le_bytes([lo, hi])) % self.known.len()
    }
    fn take(&self, batches: &mut Batches, head: &[u8], tail: &[u8], from: SocketAddr) {
        let len = head.len() + tail.len();
        if !(1..=1500).contains(&len) {
            return;
        }
        let from = SocketAddr::new(from.ip().to_canonical(), from.port());
        self.metrics.received.fetch_add(1, Relaxed);
        self.metrics.received_bytes.fetch_add(len as u64, Relaxed);
        let index = self.index(from);
        let known = self.known[index].load(Relaxed) > 0;
        let q = if known {
            &self.regular
        } else if self.checking[index].load(Relaxed) > 0 {
            &self.setup
        } else {
            &self.strangers
        };
        let Ok(place) = q.try_reserve() else {
            let drops = &self.metrics.drops;
            let reason = if known {
                &drops.regular_queue
            } else if q.same_channel(&self.setup) {
                &drops.setup_queue
            } else {
                &drops.unknown_queue
            };
            self.metrics.drop_packet(reason);
            return;
        };
        let Some((mut bytes, space)) = self.buffer(batches, known, len) else {
            self.metrics.drop_packet(&self.metrics.drops.packet_budget);
            return;
        };
        bytes.extend_from_slice(head);
        bytes.extend_from_slice(tail);
        #[cfg(test)]
        if let Some(sample) = &self.sample {
            let peak = if known {
                &sample.regular
            } else if q.same_channel(&self.setup) {
                &sample.setup
            } else {
                &sample.strangers
            };
            // Includes the slot just reserved by the socket reader.
            peak.fetch_max(q.max_capacity() - q.capacity(), Relaxed);
            if bytes[0] == 23 {
                sample.encrypted.fetch_add(1, Relaxed);
                sample.largest.fetch_max(len, Relaxed);
            }
        }
        place.send(Packet {
            from,
            bytes,
            _space: space,
        });
    }
}

#[derive(Clone)]
pub(super) struct Destination {
    pub hash: Id20,
    pub peer: Id20,
    pub ours: bool,
    pub stop: CancellationToken,
    pub tx: mpsc::Sender<Packet>,
}

#[derive(Default)]
pub(super) struct Routes {
    pub addresses: HashMap<SocketAddr, Destination>,
    pub users: HashMap<String, Destination>,
}

impl Routes {
    // Only ICE may retire a reservation. Never remove one a different
    // peer has since taken, even during simultaneous connection setup.
    pub fn reserve(
        &mut self,
        addr: SocketAddr,
        dest: &Destination,
        held: &mut Vec<SocketAddr>,
        retained: impl Fn(SocketAddr) -> bool,
        mark: impl Fn(SocketAddr, bool),
    ) -> bool {
        if self.addresses.contains_key(&addr) || !retained(addr) {
            return false;
        }
        held.retain(|a| {
            if retained(*a) {
                return true;
            }
            mark(*a, false);
            if self
                .addresses
                .get(a)
                .is_some_and(|p| p.tx.same_channel(&dest.tx))
            {
                self.addresses.remove(a);
            }
            false
        });
        if held.len() >= 16 {
            return false;
        }
        held.push(addr);
        mark(addr, true);
        self.addresses.insert(addr, dest.clone());
        true
    }
}
pub(super) struct Port {
    pub socket: Arc<dyn DatagramSocket>,
    pub batch: Mutex<Vec<u8>>,
    pub batch_size: usize,
    pub sources: Arc<RouteAddresses>,
    pub routes: Mutex<Routes>,
    gate: Arc<Ingress>,
    tap: Option<Arc<Tap>>,
    stop: CancellationToken,
}

#[cfg(test)]
impl Port {
    pub(super) fn record_peer_poll(&self, packets: usize) {
        if let Some(sample) = &self.gate.sample {
            sample.per_poll.fetch_max(packets, Relaxed);
        }
    }
}

impl Drop for Port {
    fn drop(&mut self) {
        if let Some(tap) = &self.tap {
            tap.detach(&self.gate);
        }
        self.stop.cancel();
    }
}

impl Port {
    pub fn mark(&self, addr: SocketAddr, add: bool) {
        let count = &self.gate.known[self.gate.index(addr)];
        Self::adjust(count, add);
    }

    pub fn checking(&self, addr: SocketAddr, add: bool) {
        Self::adjust(&self.gate.checking[self.gate.index(addr)], add);
    }

    fn adjust(count: &AtomicUsize, add: bool) {
        if add {
            count.fetch_add(1, Relaxed);
        } else {
            count.fetch_sub(1, Relaxed);
        }
    }

    pub(super) fn queue_depths(&self) -> [u64; 3] {
        [&self.gate.regular, &self.gate.setup, &self.gate.strangers]
            .map(|queue| (queue.max_capacity() - queue.capacity()) as u64)
    }

    pub fn open(
        socket: Arc<dyn DatagramSocket>,
        shared: Option<&Shared>,
        sources: Arc<RouteAddresses>,
        run: &Arc<super::driver::Run>,
    ) -> Arc<Self> {
        let (regular, mut rx) = mpsc::channel(4096);
        let (setup, mut connecting) = mpsc::channel(256);
        let (strangers, mut low) = mpsc::channel(256);
        let gate = Arc::new(Ingress {
            #[cfg(test)]
            sample: SAMPLE.try_with(Arc::clone).ok(),
            budget: run.signal.budget.clone(),
            setup,
            checking: Box::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            key: RandomState::new(),
            known: Box::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            regular,
            strangers,
            metrics: run.metrics.clone(),
        });
        let stop = run.stop.child_token();
        let port = Arc::new(Self {
            socket: socket.clone(),
            batch: Mutex::default(),
            // A shared socket's single poll_send_ready waker belongs to
            // its uTP/DHT owner. Use independent send futures there.
            batch_size: if shared.is_some() {
                1
            } else {
                socket.send_many_most().clamp(1, 16)
            },
            sources: sources.clone(),
            routes: Mutex::default(),
            gate: gate.clone(),
            tap: shared.map(|s| s.tap.clone()),
            stop: stop.clone(),
        });
        if let Some(shared) = shared {
            shared.tap.attach(&gate);
        } else {
            let reader = socket.clone();
            let cancelled = stop.clone();
            let owner = Arc::downgrade(run);
            let primary = run.main.get().is_none();
            tokio::spawn(async move {
                let mut buf = [0; 1501];
                let mut batches = Batches::default();
                let mut failures = 0u32;
                loop {
                    let msg = tokio::select! {
                        biased;
                        () = cancelled.cancelled() => break,
                        msg = reader.recv_from(&mut buf) => msg,
                    };
                    match msg {
                        Ok((n, addr)) => {
                            failures = 0;
                            // Classified as on a socket shared with uTP.
                            if crate::network::is_rtc(&buf[..n], &[]) {
                                gate.take(&mut batches, &buf[..n], &[], addr);
                            }
                        }
                        Err(error) if is_datagram_error(&error) => {
                            gate.metrics.drop_packet(&gate.metrics.drops.read_error)
                        }
                        Err(error) if is_closed_socket_error(&error) => {
                            if primary {
                                if let Some(run) = owner.upgrade() {
                                    run.invalidate(true);
                                }
                            } else {
                                cancelled.cancel();
                            }
                            break;
                        }
                        Err(_) => {
                            failures = failures.saturating_add(1);
                            let wait =
                                datagram_retry_wait(failures, std::time::Duration::from_secs(5));
                            tokio::select! {
                                () = cancelled.cancelled() => break,
                                () = tokio::time::sleep(wait) => {}
                            }
                        }
                    }
                }
            });
        }
        let weak = Arc::downgrade(&port);
        let session = run.session.clone();
        let signal = run.signal.clone();
        let turns = run.packets.clone();
        let done = stop.clone();
        tokio::spawn(async move {
            loop {
                let packet = tokio::select! {
                    biased;
                    _=done.cancelled()=>break,
                    Some(p)=rx.recv()=>p,
                    Some(p)=connecting.recv()=>p,
                    Some(p)=low.recv()=>p,
                    else=>break,
                };
                turns.take().await;
                if done.is_cancelled() {
                    break;
                }
                let Some(port) = weak.upgrade() else { break };
                if !port.dispatch(packet, &signal, &session).await {
                    port.gate
                        .metrics
                        .drop_packet(&port.gate.metrics.drops.dispatch)
                }
            }
        });
        let stun = run.stun.clone();
        let metrics = run.metrics.clone();
        tokio::spawn(async move {
            tokio::select! {
                _=stop.cancelled()=>{},
                _=sources.run(&stun,&*socket, &metrics)=>{},
            }
        });
        port
    }

    pub fn closed(&self) -> impl Future<Output = ()> + '_ {
        self.stop.cancelled()
    }

    // Consent, data and early replies use the same routed socket and
    // traffic class. Treat backpressure as datagram loss, so neither a
    // peer timer nor the entire dispatch loop waits for writability.
    pub fn send(&self, bytes: &[u8], addr: SocketAddr) -> io::Result<()> {
        let metrics = &self.gate.metrics;
        match try_send(self.socket.send_to(bytes, addr)) {
            Some(Ok(n)) if n == bytes.len() => metrics.sent(1, n, 0),
            Some(Err(e)) if e.kind() != io::ErrorKind::WouldBlock => {
                metrics.events.send_errors.fetch_add(1, Relaxed);
                return Err(e);
            }
            _ => metrics.sent(0, 0, 1),
        }
        Ok(())
    }

    pub fn send_batch(&self, bytes: &[u8], parts: &[(usize, SocketAddr)]) -> io::Result<()> {
        let metrics = &self.gate.metrics;
        let lost = unsent(&*self.socket, bytes, parts).inspect_err(|_| {
            metrics.events.send_errors.fetch_add(1, Relaxed);
        })?;
        metrics.sent_batch(parts, bytes.len(), lost);
        Ok(())
    }

    async fn dispatch(&self, p: Packet, signal: &Signalling, session: &Weak<Session>) -> bool {
        let from = p.from;
        if p.bytes[0] == 1 && self.sources.receive(from, &p.bytes, &self.gate.metrics) {
            return true;
        }
        let user = stun::local_user(&p.bytes);
        let target = {
            let routes = self.routes.lock();
            match user {
                Some(u) => routes.users.get(u),
                None => routes.addresses.get(&from),
            }
            .cloned()
        };
        if let Some(target) = target {
            #[cfg(test)]
            if let Some(sample) = &self.gate.sample {
                // The peer consumes on this same driver thread. Count the
                // current datagram only if there is room to enqueue it.
                let capacity = target.tx.max_capacity();
                let depth = capacity - target.tx.capacity();
                sample.peer.fetch_max((depth + 1).min(capacity), Relaxed);
            }
            if !enqueue(&target.tx, p).await {
                self.gate
                    .metrics
                    .drop_packet(&self.gate.metrics.drops.peer_queue);
            }
            return true;
        }
        let Some(user) = user else { return false };
        let Some(hash) = signal.early_hash(user) else {
            return false;
        };
        let Some(addr) = Allowed::check(from, |addr| {
            session
                .upgrade()
                .is_some_and(|s| s.rtc_permits(hash, None, Some(addr)))
        }) else {
            return false;
        };
        let mut reply = Vec::new();
        if signal.early(user, &p.bytes, addr, &mut reply) && !reply.is_empty() {
            return self.send(&reply, from).is_ok();
        }
        false
    }
}

async fn enqueue(tx: &mpsc::Sender<Packet>, packet: Packet) -> bool {
    // The dispatcher and the peer share a driver thread. One dispatch
    // turn can fill the peer's entire queue before the peer runs. Give it
    // one turn, but never await capacity on behalf of a stalled peer.
    // The runtime wakes yielded tasks newest first. A peer that yielded
    // after its last batch is still behind this task when the first yield
    // returns, and has run when the second one does.
    for _ in 0..2 {
        if tx.capacity() != 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    tx.try_send(packet).is_ok()
}

// Each datagram has already spent a driver packet permit. Poll once
// without Tokio's additional cooperative yield, which a nonblocking
// sender would mistake for socket backpressure and discard the packet.
fn try_send<F: Future>(send: F) -> Option<F::Output> {
    use futures::FutureExt;
    tokio::task::unconstrained(send).now_or_never()
}

// How many of `parts` from the first one call for a run can send: all to
// one address, each as long as the first but the last, which may be shorter.
fn run(parts: &[(usize, SocketAddr)], most: usize) -> usize {
    let (segment, to) = parts[0];
    let mut count = 1;
    for &(len, addr) in parts.iter().take(most).skip(1) {
        if addr != to || len > segment {
            break;
        }
        count += 1;
        if len < segment {
            break;
        }
    }
    count
}

fn unsent(
    socket: &dyn DatagramSocket,
    mut bytes: &[u8],
    mut parts: &[(usize, SocketAddr)],
) -> io::Result<usize> {
    let whole = parts.len();
    let most = socket.send_run_most();
    let length = |parts: &[(usize, SocketAddr)]| parts.iter().map(|(len, _)| *len).sum::<usize>();
    while !parts.is_empty() {
        let mut count = run(parts, most);
        if count > 1 {
            let (segment, to) = parts[0];
            let datagrams = &bytes[..length(&parts[..count])];
            let send = std::future::poll_fn(|cx| socket.poll_send_run(cx, datagrams, segment, to));
            match try_send(send) {
                // Fewer than asked is all one call takes, not a full socket.
                Some(Ok(n)) if n > 0 => {
                    bytes = &bytes[length(&parts[..n])..];
                    parts = &parts[n..];
                    continue;
                }
                // It failed as a whole. One by one, the first names why.
                Some(Err(e)) if e.kind() != io::ErrorKind::WouldBlock => {}
                _ => break,
            }
        } else {
            while count < parts.len() && run(&parts[count..], most) == 1 {
                count += 1;
            }
        }
        let send = std::future::poll_fn(|cx| socket.poll_send_many(cx, bytes, &parts[..count]));
        match try_send(send) {
            Some(Ok(n)) if n == count => {
                bytes = &bytes[length(&parts[..n])..];
                parts = &parts[n..];
            }
            Some(Ok(n)) => return Ok(parts.len() - n.min(count)),
            Some(Err(e)) if e.kind() != io::ErrorKind::WouldBlock && parts.len() == whole => {
                return Err(e);
            }
            _ => break,
        }
    }
    Ok(parts.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn writable_socket_survives_task_budget_exhaustion() {
        let socket = crate::test_support::loopback_udp().await;
        let sink = crate::test_support::loopback_udp().await;
        let addr = sink.bind_addr();
        socket.send_to(&[1], addr).await.unwrap();
        let mut buf = [0; 2];
        sink.recv_from(&mut buf).await.unwrap();
        let (single, unsent_count) = tokio::spawn(async move {
            while tokio::task::coop::has_budget_remaining() {
                tokio::task::consume_budget().await;
            }
            let single = try_send(socket.send_to(&[2], addr));
            let batch = unsent(&*socket, &[2, 3], &[(2, addr)]).unwrap();
            (single, batch)
        })
        .await
        .unwrap();
        assert!(matches!(single, Some(Ok(1))));
        assert_eq!(unsent_count, 0);
        let mut received = Vec::new();
        for _ in 0..2 {
            let (len, _) = sink.recv_from(&mut buf).await.unwrap();
            received.push(buf[..len].to_vec());
        }
        received.sort();
        assert_eq!(received, [vec![2], vec![2, 3]]);
    }

    #[tokio::test]
    async fn full_peer_gets_one_turn_before_loss_without_blocking_dispatch() {
        let from = SocketAddr::from(([11, 0, 1, 1], 5001));
        let (gate, mut input) = known_ingress(from);
        let (tx, mut rx) = mpsc::channel(1);
        let mut batches = Batches::default();
        let mut packet = |i| {
            gate.take(&mut batches, &[23, i], &[], from);
            input.try_recv().unwrap()
        };
        assert!(enqueue(&tx, packet(1)).await);
        let next = enqueue(&tx, packet(2));
        tokio::pin!(next);
        assert!(futures::poll!(&mut next).is_pending());
        assert_eq!(rx.try_recv().unwrap().bytes[1], 1);
        assert!(next.await);
        let blocked = enqueue(&tx, packet(3));
        tokio::pin!(blocked);
        assert!(futures::poll!(&mut blocked).is_pending());
        assert!(futures::poll!(&mut blocked).is_pending());
        assert_eq!(futures::poll!(&mut blocked), Poll::Ready(false));
        assert_eq!(rx.try_recv().unwrap().bytes[1], 2);
        assert!(rx.is_empty());
    }

    // A sending peer yields after each batch. The dispatcher that then
    // fills its queue in the same round must still let it run.
    #[tokio::test]
    async fn a_peer_that_yields_between_batches_loses_no_packet() {
        let from = SocketAddr::from(([11, 0, 1, 1], 5001));
        let (gate, mut input) = known_ingress(from);
        let (tx, mut rx) = mpsc::channel::<Packet>(4);
        let peer = tokio::spawn(async move {
            let mut taken: Vec<u8> = Vec::new();
            loop {
                match rx.try_recv() {
                    Ok(packet) => taken.push(packet.bytes[1]),
                    Err(mpsc::error::TryRecvError::Empty) => tokio::task::yield_now().await,
                    Err(mpsc::error::TryRecvError::Disconnected) => return taken,
                }
            }
        });
        let dispatcher = tokio::spawn(async move {
            let mut batches = Batches::default();
            for i in 0..64 {
                gate.take(&mut batches, &[23, i], &[], from);
                let packet = input.try_recv().unwrap();
                assert!(enqueue(&tx, packet).await, "packet {i}");
            }
        });
        dispatcher.await.unwrap();
        assert_eq!(peer.await.unwrap(), (0..64).collect::<Vec<_>>());
    }

    #[test]
    fn partial_batch_and_pending_socket_count_only_unsent_datagrams() {
        struct Socket(AtomicUsize);
        impl DatagramSocket for Socket {
            fn bind_addr(&self) -> SocketAddr {
                ([11, 0, 1, 1], 5000).into()
            }
            fn recv_from<'a>(
                &'a self,
                _: &'a mut [u8],
            ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
                unreachable!()
            }
            fn send_to<'a>(
                &'a self,
                _: &'a [u8],
                _: SocketAddr,
            ) -> BoxFuture<'a, io::Result<usize>> {
                unreachable!()
            }
            fn poll_send_to(
                &self,
                _: &mut Context<'_>,
                _: &[u8],
                _: SocketAddr,
            ) -> Poll<io::Result<usize>> {
                unreachable!()
            }
            fn poll_send_many(
                &self,
                _: &mut Context<'_>,
                bytes: &[u8],
                parts: &[(usize, SocketAddr)],
            ) -> Poll<io::Result<usize>> {
                assert_eq!(bytes, [1, 2, 3]);
                assert_eq!(parts, [(2, self.bind_addr()), (1, self.bind_addr())]);
                match self.0.fetch_add(1, Relaxed) {
                    0 => Poll::Ready(Ok(1)),
                    1 => Poll::Pending,
                    _ => panic!("retried a datagram"),
                }
            }
        }
        let socket = Socket(AtomicUsize::new(0));
        let parts = [(2, socket.bind_addr()), (1, socket.bind_addr())];
        assert_eq!(unsent(&socket, &[1, 2, 3], &parts).unwrap(), 1);
        assert_eq!(unsent(&socket, &[1, 2, 3], &parts).unwrap(), 2);
    }

    // What each call to a socket was given: a run's segment, or none, and
    // the datagrams it took.
    struct Calls {
        runs: io::Result<usize>,
        made: Mutex<Vec<(Option<usize>, Vec<Vec<u8>>)>>,
    }

    impl DatagramSocket for Calls {
        fn bind_addr(&self) -> SocketAddr {
            ([127, 0, 0, 1], 1).into()
        }
        fn recv_from<'a>(
            &'a self,
            _: &'a mut [u8],
        ) -> BoxFuture<'a, io::Result<(usize, SocketAddr)>> {
            unreachable!()
        }
        fn send_to<'a>(&'a self, _: &'a [u8], _: SocketAddr) -> BoxFuture<'a, io::Result<usize>> {
            unreachable!()
        }
        fn poll_send_to(
            &self,
            _: &mut Context<'_>,
            _: &[u8],
            _: SocketAddr,
        ) -> Poll<io::Result<usize>> {
            unreachable!()
        }
        fn send_run_most(&self) -> usize {
            64
        }
        fn poll_send_run(
            &self,
            _: &mut Context<'_>,
            bytes: &[u8],
            segment: usize,
            _: SocketAddr,
        ) -> Poll<io::Result<usize>> {
            let all: Vec<_> = bytes.chunks(segment).map(<[u8]>::to_vec).collect();
            Poll::Ready(match &self.runs {
                Ok(most) => {
                    let taken = all.len().min(*most);
                    self.made
                        .lock()
                        .push((Some(segment), all[..taken].to_vec()));
                    Ok(taken)
                }
                Err(error) => Err(error.kind().into()),
            })
        }
        fn poll_send_many(
            &self,
            _: &mut Context<'_>,
            mut bytes: &[u8],
            parts: &[(usize, SocketAddr)],
        ) -> Poll<io::Result<usize>> {
            let mut all = Vec::new();
            for &(len, _) in parts {
                let (datagram, rest) = bytes.split_at(len);
                all.push(datagram.to_vec());
                bytes = rest;
            }
            self.made.lock().push((None, all));
            Poll::Ready(Ok(parts.len()))
        }
    }

    #[test]
    fn datagrams_of_one_length_to_one_address_leave_as_a_run() {
        let [one, two] = [1, 2].map(|port| SocketAddr::from(([11, 0, 1, 1], port)));
        // Two runs, the second ended by a longer datagram, and singles.
        let parts = [
            (3, one),
            (3, one),
            (3, one),
            (2, one),
            (4, one),
            (4, one),
            (5, one),
            (4, two),
            (1, one),
            (5, two),
        ];
        let datagrams: Vec<_> = (0u8..)
            .zip(parts)
            .map(|(i, (len, _))| vec![i; len])
            .collect();
        let bytes = datagrams.concat();
        let sent = |runs, lengths: &[(Option<usize>, usize)]| {
            let socket = Calls {
                runs,
                made: Mutex::default(),
            };
            assert_eq!(unsent(&socket, &bytes, &parts).unwrap(), 0);
            let made = socket.made.into_inner();
            let calls: Vec<_> = made.iter().map(|(run, sent)| (*run, sent.len())).collect();
            assert_eq!(calls, lengths);
            let all: Vec<_> = made.into_iter().flat_map(|(_, sent)| sent).collect();
            assert_eq!(all, datagrams);
        };
        sent(Ok(64), &[(Some(3), 4), (Some(4), 2), (None, 4)]);
        // A socket may take fewer in one call than it was given.
        sent(
            Ok(2),
            &[(Some(3), 2), (Some(3), 2), (Some(4), 2), (None, 4)],
        );
        // A device that takes no run still sends every datagram.
        sent(
            Err(io::ErrorKind::InvalidInput.into()),
            &[(None, 4), (None, 2), (None, 4)],
        );
    }

    #[test]
    fn full_checklist_retires_only_the_ice_eviction_and_keeps_the_selected_path() {
        let address = |port| SocketAddr::from(([11, 0, 1, 1], port));
        let dest = Destination {
            hash: Id20::new([1; 20]),
            peer: Id20::new([2; 20]),
            ours: true,
            stop: CancellationToken::new(),
            tx: mpsc::channel(1).0,
        };
        let mut routes = Routes::default();
        let mut held = Vec::new();
        for port in 5001..=5016 {
            assert!(routes.reserve(address(port), &dest, &mut held, |_| true, |_, _| {}));
        }
        for port in 5017..=5050 {
            let new = address(port);
            let retired = address(port - 1);
            assert!(!routes.reserve(new, &dest, &mut held, |a| a != new, |_, _| {}));
            assert!(routes.reserve(new, &dest, &mut held, |a| a != retired, |_, _| {}));
            assert!(routes.addresses.contains_key(&address(5001)));
            assert!(!routes.addresses.contains_key(&retired));
            assert!(routes.addresses.contains_key(&new));
            assert_eq!(routes.addresses.len(), 16);
        }
    }

    fn known_ingress(from: SocketAddr) -> (Arc<Ingress>, mpsc::Receiver<Packet>) {
        let (regular, high) = mpsc::channel(16);
        let gate = Arc::new(Ingress {
            sample: None,
            budget: Default::default(),
            setup: mpsc::channel(1).0,
            checking: Box::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            key: RandomState::new(),
            known: Box::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            regular,
            strangers: mpsc::channel(1).0,
            metrics: Default::default(),
        });
        gate.known[gate.index(from)].store(1, Relaxed);
        (gate, high)
    }

    #[test]
    fn replacing_a_reader_releases_its_batches_and_late_detach_keeps_the_new_route() {
        let from = SocketAddr::from(([11, 0, 1, 1], 5001));
        let (old, mut first) = known_ingress(from);
        let (new, mut next) = known_ingress(from);
        let tap = Tap::default();
        tap.attach(&old);
        tap.take(&[23], &[], from);
        let held = first.try_recv().unwrap();
        tap.attach(&new);
        tap.detach(&old);
        assert!(old.budget.reserve(Class::Packet, 8 << 20).is_none());
        drop(held);
        assert!(old.budget.reserve(Class::Packet, 8 << 20).is_some());
        tap.take(&[23], &[1], from);
        assert_eq!(next.try_recv().unwrap().bytes[..], [23, 1]);
        tap.detach(&new);
        assert!(new.budget.reserve(Class::Packet, 8 << 20).is_some());
        tap.take(&[23], &[2], from);
        assert!(next.is_empty() && first.is_empty());
    }

    #[test]
    fn shared_reader_reclaims_a_whole_batch_with_the_next_still_in_flight() {
        let from = SocketAddr::from(([11, 0, 1, 1], 5001));
        let (gate, mut high) = known_ingress(from);
        let tap = Tap::default();
        tap.attach(&gate);
        let burst = |start| {
            for seq in start..start + 8 {
                tap.take(&[23, seq], &[seq; 1498], from);
            }
        };
        let mut receive = |start| {
            std::array::from_fn::<_, 8, _>(|i| {
                let packet = high.try_recv().unwrap();
                let seq = start + u8::try_from(i).unwrap();
                assert_eq!(packet.from, from);
                assert_eq!(packet.bytes[0], 23);
                assert_eq!(packet.bytes[1..], [seq; 1499]);
                packet
            })
        };
        burst(0);
        burst(8);
        let first = receive(0);
        let charge = Arc::downgrade(&first[0]._space);
        drop(first);
        burst(16);
        let second = receive(8);
        let third = receive(16);
        let reclaimed = charge.upgrade().expect("the first batch was recycled");
        assert!(third.iter().all(|p| Arc::ptr_eq(&p._space, &reclaimed)));
        assert!(!Arc::ptr_eq(&second[0]._space, &reclaimed));
    }

    #[test]
    fn a_small_packet_pool_still_admits_ice_with_headroom_for_known_peers() {
        let (mut gate, _) = known_ingress(SocketAddr::from(([11, 0, 1, 1], 5001)));
        let gate = Arc::get_mut(&mut gate).unwrap();
        gate.budget = Arc::new(Budget::with_limits(1 << 20, 8 << 20, 2 << 20, 2 << 20));
        let mut batches = Batches::default();
        assert!(gate.buffer(&mut batches, false, 1500).is_some());
        let _held = gate.budget.reserve(Class::Packet, 7 << 17).unwrap();
        assert!(gate.buffer(&mut batches, false, 1500).is_none());
        assert!(gate.buffer(&mut batches, true, 1500).is_some());
    }

    #[test]
    fn stranger_burst_cannot_take_the_last_known_packet_or_its_budget() {
        let (regular, mut high) = mpsc::channel(1);
        let (setup, mut connecting) = mpsc::channel(1);
        let (strangers, mut low) = mpsc::channel(256);
        let budget = Arc::new(Budget::default());
        let mut batches = Batches::default();
        let gate = Ingress {
            sample: None,
            budget: budget.clone(),
            setup,
            checking: Box::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            key: RandomState::new(),
            known: Box::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            regular,
            strangers,
            metrics: Default::default(),
        };
        let from = SocketAddr::from(([11, 0, 1, 1], 5001));
        for _ in 0..4096 {
            gate.take(&mut batches, &[22; 16], &[0; 1484], from)
        }
        assert_eq!(low.len(), 256);
        gate.checking[gate.index(from)].fetch_add(1, Relaxed);
        gate.take(&mut batches, &[22; 16], &[], from);
        assert_eq!(connecting.try_recv().unwrap().bytes.len(), 16);
        assert!(high.is_empty());
        let remaining = (8 << 20) - 256 * (1500 + 64);
        let held = budget.reserve(Class::Packet, remaining - 1564).unwrap();
        gate.known[gate.index(from)].fetch_add(1, Relaxed);
        gate.take(&mut batches, &[23; 16], &[1; 1484], from);
        assert!(budget.reserve(Class::Packet, 1).is_none());
        let packet = high.try_recv().unwrap();
        assert_eq!(packet.bytes[16], 1);
        assert_eq!(packet.bytes.len(), 1500);
        drop((held, packet));
        while low.try_recv().is_ok() {}
        assert!(budget.reserve(Class::Packet, 8 << 20).is_some());
        // Eight slices and then a full reclaim, with only one slab charged.
        for _ in 0..16 {
            gate.take(&mut batches, &[23; 16], &[1; 1484], from);
            assert_eq!(high.try_recv().unwrap().bytes.len(), 1500);
            assert!(
                budget
                    .reserve(Class::Packet, (8 << 20) - 8 * 1564)
                    .is_some()
            );
        }
    }
}
