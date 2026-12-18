// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Packet classification is synchronous on the shared reader. Identity,
//! permissions, STUN and all crypto stay on the route's driver.
use super::{Signalling, addresses::RouteAddresses, driver::Metrics};
use crate::{
    Session,
    core::hash_id::Id20,
    network::{BoxFuture, DatagramSocket, DatagramTap, DhtTap},
};
use parking_lot::{Mutex, RwLock};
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

#[derive(Default)]
struct Tap(RwLock<Weak<Ingress>>);
impl DatagramTap for Tap {
    fn take(&self, head: &[u8], tail: &[u8], from: SocketAddr) {
        if let Some(gate) = self.0.read().upgrade() {
            gate.take(head, tail, from)
        }
    }
}
pub(crate) struct Shared {
    pub socket: Arc<dyn DatagramSocket>,
    tap: Arc<Tap>,
    pub dht: bool,
}
impl Shared {
    pub fn new(socket: Arc<dyn DatagramSocket>, classifier: &DhtTap, dht: bool) -> Self {
        let tap = Arc::new(Tap::default());
        assert!(classifier.rtc.set(tap.clone()).is_ok());
        Self { socket, tap, dht }
    }

    pub fn over_dht(socket: Arc<dyn DatagramSocket>) -> (Self, Arc<dyn DatagramSocket>) {
        let classifier = DhtTap::default();
        let shared = Self::new(socket.clone(), &classifier, true);
        (shared, Arc::new(DhtReader(socket, classifier)))
    }
}
struct DhtReader(Arc<dyn DatagramSocket>, DhtTap);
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
                let (n, addr) = self.0.recv_from(buf).await?;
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
    pub bytes: Box<[u8]>,
    _space: Grant,
}
struct Ingress {
    budget: Arc<Budget>,
    key: RandomState,
    known: Box<[AtomicUsize; 4096]>,
    regular: mpsc::Sender<Packet>,
    strangers: mpsc::Sender<Packet>,
    metrics: Arc<Metrics>,
}
impl Ingress {
    fn bucket(&self, addr: SocketAddr) -> &AtomicUsize {
        let [lo, hi, ..] = self.key.hash_one(addr).to_le_bytes();
        &self.known[usize::from(u16::from_le_bytes([lo, hi])) % self.known.len()]
    }
    fn take(&self, head: &[u8], tail: &[u8], from: SocketAddr) {
        let len = head.len() + tail.len();
        if !(1..=1500).contains(&len) {
            return;
        }
        let from = SocketAddr::new(from.ip().to_canonical(), from.port());
        let known = self.bucket(from).load(Relaxed) > 0;
        let q = if known {
            &self.regular
        } else {
            &self.strangers
        };
        let Ok(place) = q.try_reserve() else {
            self.metrics.drop_packet();
            return;
        };
        let Some(space) = self.budget.reserve_with_headroom(
            Class::Packet,
            len + 64,
            if known { 0 } else { 1 << 20 },
        ) else {
            self.metrics.drop_packet();
            return;
        };
        let mut bytes = Vec::with_capacity(len);
        bytes.extend_from_slice(head);
        bytes.extend_from_slice(tail);
        place.send(Packet {
            from,
            bytes: bytes.into_boxed_slice(),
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
pub(super) struct Port {
    pub socket: Arc<dyn DatagramSocket>,
    pub sources: Arc<RouteAddresses>,
    pub routes: Mutex<Routes>,
    gate: Arc<Ingress>,
    stop: CancellationToken,
}

impl Drop for Port {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

impl Port {
    pub fn mark(&self, addr: SocketAddr, add: bool) {
        let count = self.gate.bucket(addr);
        if add {
            count.fetch_add(1, Relaxed);
        } else {
            count.fetch_sub(1, Relaxed);
        }
    }

    pub fn open(
        socket: Arc<dyn DatagramSocket>,
        shared: Option<&Shared>,
        sources: Arc<RouteAddresses>,
        run: &Arc<super::driver::Run>,
    ) -> Arc<Self> {
        let (regular, mut rx) = mpsc::channel(4096);
        let (strangers, mut low) = mpsc::channel(256);
        let gate = Arc::new(Ingress {
            budget: run.signal.budget.clone(),
            key: RandomState::new(),
            known: Box::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            regular,
            strangers,
            metrics: run.metrics.clone(),
        });
        let stop = run.stop.child_token();
        let port = Arc::new(Self {
            socket: socket.clone(),
            sources: sources.clone(),
            routes: Mutex::default(),
            gate: gate.clone(),
            stop: stop.clone(),
        });
        if let Some(shared) = shared {
            *shared.tap.0.write() = Arc::downgrade(&gate);
        } else {
            let reader = socket.clone();
            let cancelled = stop.clone();
            let owner = Arc::downgrade(run);
            let primary = run.main.get().is_none();
            tokio::spawn(async move {
                let mut buf = [0; 1501];
                loop {
                    tokio::select! {
                        biased;
                        _=cancelled.cancelled()=>break,
                        msg=reader.recv_from(&mut buf)=>match msg {
                            Ok((n,addr)) if n>0 && n<=1500 && matches!(buf[0],0|1|20..=26)=>gate.take(&buf[..n],&[],addr),
                            Ok(_)=>{},
                            Err(_)=>{
                                if primary {
                                    if let Some(run)=owner.upgrade(){run.invalidate(true)}
                                } else {cancelled.cancel()}
                                break
                            },
                        }
                    }
                }
            });
        }
        let weak = Arc::downgrade(&port);
        let session = run.session.clone();
        let signal = run.signal.clone();
        let done = stop.clone();
        tokio::spawn(async move {
            loop {
                let packet = tokio::select! {
                    biased;
                    _=done.cancelled()=>break,
                    Some(p)=rx.recv()=>p,
                    Some(p)=low.recv()=>p,
                    else=>break,
                };
                let Some(port) = weak.upgrade() else { break };
                if !port.dispatch(packet, &signal, &session).await {
                    port.gate.metrics.drop_packet()
                }
            }
        });
        let resolver = run.resolver.clone();
        let server = run.server.clone();
        tokio::spawn(async move {
            tokio::select! {
                _=stop.cancelled()=>{},
                _=sources.run(&*resolver,&server,&*socket)=>{},
            }
        });
        port
    }

    pub fn closed(&self) -> impl Future<Output = ()> + '_ {
        self.stop.cancelled()
    }

    async fn dispatch(&self, p: Packet, signal: &Signalling, session: &Weak<Session>) -> bool {
        let from = p.from;
        if p.bytes[0] == 1 && self.sources.receive(from, &p.bytes) {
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
            return target.tx.try_send(p).is_ok();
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
            return self.socket.send_to(&reply, from).await.is_ok();
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stranger_burst_cannot_take_the_last_known_packet_or_its_budget() {
        let (regular, mut high) = mpsc::channel(1);
        let (strangers, mut low) = mpsc::channel(256);
        let budget = Arc::new(Budget::default());
        let gate = Ingress {
            budget: budget.clone(),
            key: RandomState::new(),
            known: Box::new(std::array::from_fn(|_| AtomicUsize::new(0))),
            regular,
            strangers,
            metrics: Default::default(),
        };
        let from = SocketAddr::from(([11, 0, 1, 1], 5001));
        for _ in 0..4096 {
            gate.take(&[22; 16], &[0; 1484], from)
        }
        assert_eq!(low.len(), 256);
        assert!(high.is_empty());
        let remaining = (8 << 20) - 256 * (1500 + 64);
        let held = budget.reserve(Class::Packet, remaining - 1564).unwrap();
        gate.bucket(from).fetch_add(1, Relaxed);
        gate.take(&[23; 16], &[1; 1484], from);
        assert!(budget.reserve(Class::Packet, 1).is_none());
        let packet = high.try_recv().unwrap();
        assert_eq!(packet.bytes[16], 1);
        assert_eq!(packet.bytes.len(), 1500);
        drop((held, packet));
        while low.try_recv().is_ok() {}
        assert!(budget.reserve(Class::Packet, 8 << 20).is_some());
    }
}
