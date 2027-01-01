// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! An isolated network for router tests. Each node owns one address for
//! the life of the simulation. Only advancing the clock moves time.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::poll_fn,
    io::{self, ErrorKind},
    net::SocketAddr,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant, SystemTime},
};

use tokio::sync::watch;

use crate::{
    AcceptError, BoxFuture, Capabilities, Datagrams, Env, Family, FamilyCaps, Generation, Listener,
    MayOpen, Outgoing, Received, RouteFault, RouteKey, Routed, RouterNet, Stream,
};

mod tcp;
mod tests;

const BACKLOG: usize = 32;
const INBOX: usize = 128;

#[derive(Clone)]
pub(crate) struct Simulation(Arc<Mutex<World>>);

struct World {
    now: Instant,
    wall: SystemTime,
    nodes: BTreeMap<SocketAddr, Node>,
    sequence: u64,
    /// Every event emitted, oldest first.
    events: Vec<crate::events::Event>,
}

struct Node {
    caps: watch::Sender<Capabilities>,
    only: Option<SocketAddr>,
    refused: Counts,
    listener: Option<Backlog>,
    udp: Option<Inbox>,
    next_packet: Option<Duration>,
    /// Outgoing datagrams still to be delivered twice.
    twice: usize,
    /// Stream writes still to be delivered twice, shared with every
    /// stream this node holds.
    echo: Arc<AtomicUsize>,
}

#[derive(Default, Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) struct Counts {
    pub(crate) tcp: usize,
    pub(crate) udp: usize,
}

#[derive(Default)]
struct Backlog {
    queue: VecDeque<(Stream, SocketAddr)>,
    waiter: Option<Waker>,
}

#[derive(Default)]
struct Inbox {
    queue: BTreeMap<(Instant, u64), Packet>,
    waiter: Option<Waker>,
    // Outbound-only sockets admit replies until the socket closes or
    // the peer is evicted. Keep at most INBOX peers, in contact order.
    peers: BTreeSet<SocketAddr>,
    order: VecDeque<SocketAddr>,
}

impl Inbox {
    fn contacted(&mut self, peer: SocketAddr) {
        if self.peers.insert(peer) {
            if self.order.len() == INBOX {
                self.peers.remove(&self.order.pop_front().unwrap());
            }
            self.order.push_back(peer);
        }
    }

    fn ready(&self, now: Instant) -> bool {
        self.queue
            .first_key_value()
            .is_some_and(|((at, _), _)| *at <= now)
    }
}

struct Packet {
    from: SocketAddr,
    payload: Box<[u8]>,
}

impl Simulation {
    pub(crate) fn new(wall: SystemTime) -> Self {
        Self(Arc::new(Mutex::new(World {
            // Instant has no epoch constructor. Only differences from
            // this origin are observable by a simulated router.
            now: Instant::now(),
            wall,
            nodes: BTreeMap::new(),
            sequence: 0,
            events: Vec::new(),
        })))
    }

    fn world(&self) -> MutexGuard<'_, World> {
        self.0.lock().unwrap()
    }

    /// Takes the events emitted since the last call.
    pub(crate) fn events(&self) -> Vec<crate::events::Event> {
        std::mem::take(&mut self.world().events)
    }

    pub(crate) fn env(&self, seed: u64) -> SimEnv {
        SimEnv {
            sim: self.clone(),
            seed,
        }
    }

    pub(crate) fn advance(&self, by: Duration) {
        let mut world = self.world();
        world.now += by;
        world.wall += by;
        let now = world.now;
        let mut wake = Vec::new();
        for node in world.nodes.values_mut() {
            if let Some(udp) = &mut node.udp
                && udp.ready(now)
            {
                wake.extend(udp.waiter.take());
            }
        }
        drop(world);
        for waiter in wake {
            waiter.wake();
        }
    }

    /// Steps the wall clock alone, as an operator or a time daemon may.
    /// The monotonic clock is untouched.
    pub(crate) fn set_wall(&self, wall: SystemTime) {
        self.world().wall = wall;
    }

    pub(crate) fn router(&self, addr: SocketAddr, key: RouteKey, caps: FamilyCaps) -> SimNet {
        assert_ne!(addr.port(), 0);
        let node = Node {
            caps: watch::Sender::new(capabilities(addr, Generation(1), Some((key, caps)))),
            only: None,
            refused: Counts::default(),
            listener: None,
            udp: None,
            next_packet: Some(Duration::ZERO),
            twice: 0,
            echo: Arc::default(),
        };
        assert!(self.world().nodes.insert(addr, node).is_none());
        SimNet {
            sim: self.clone(),
            addr,
        }
    }
}

pub(crate) struct SimEnv {
    sim: Simulation,
    seed: u64,
}

impl SimEnv {
    /// Takes the events emitted in this simulation since the last call.
    pub(crate) fn events(&self) -> Vec<crate::events::Event> {
        self.sim.events()
    }

    /// An environment that draws what this one will draw next.
    pub(crate) fn fork(&self) -> SimEnv {
        SimEnv {
            sim: self.sim.clone(),
            seed: self.seed,
        }
    }
}

impl Env for SimEnv {
    fn now(&self) -> Instant {
        self.sim.world().now
    }

    fn wall(&self) -> SystemTime {
        self.sim.world().wall
    }

    fn fill(&mut self, bytes: &mut [u8]) {
        // SplitMix64 for reproducible test inputs only.
        for chunk in bytes.chunks_mut(8) {
            self.seed = self.seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^= z >> 31;
            chunk.copy_from_slice(&z.to_le_bytes()[..chunk.len()]);
        }
    }

    fn emit(&self, event: &crate::events::Event) {
        self.sim.world().events.push(*event);
    }
}

/// A simulated environment whose random source has failed: every draw
/// yields zeros and reports the failure.
pub(crate) struct Failed(pub SimEnv);

impl Env for Failed {
    fn now(&self) -> Instant {
        self.0.now()
    }

    fn wall(&self) -> SystemTime {
        self.0.wall()
    }

    fn fill(&mut self, bytes: &mut [u8]) {
        bytes.fill(0);
    }

    fn random_failed(&self) -> bool {
        true
    }
}

fn capabilities(
    addr: SocketAddr,
    generation: Generation,
    route: Option<(RouteKey, FamilyCaps)>,
) -> Capabilities {
    let (route, caps) = route.unzip();
    if let Some((inbound, _)) = caps.as_ref().and_then(|caps| caps.inbound) {
        assert_eq!(inbound, addr);
    }
    let (ipv4, ipv6) = match addr {
        SocketAddr::V4(_) => (caps, None),
        SocketAddr::V6(_) => (None, caps),
    };
    Capabilities {
        generation,
        route,
        ipv4,
        ipv6,
    }
}

#[derive(Clone)]
pub(crate) struct SimNet {
    sim: Simulation,
    addr: SocketAddr,
}

impl SimNet {
    /// Allow one destination on this simulated route. The check precedes
    /// any lookup of the peer, including for every member of a UDP batch.
    pub(crate) fn allow_only(&self, destination: SocketAddr) {
        self.sim.world().nodes.get_mut(&self.addr).unwrap().only = Some(destination);
    }

    pub(crate) fn refused(&self) -> Counts {
        self.sim.world().nodes[&self.addr].refused
    }

    pub(crate) fn queued(&self) -> Counts {
        let world = self.sim.world();
        let node = &world.nodes[&self.addr];
        Counts {
            tcp: node.listener.as_ref().map_or(0, |l| l.queue.len()),
            udp: node.udp.as_ref().map_or(0, |u| u.queue.len()),
        }
    }

    pub(crate) fn bindings(&self) -> Counts {
        let world = self.sim.world();
        let node = &world.nodes[&self.addr];
        Counts {
            tcp: usize::from(node.listener.is_some()),
            udp: usize::from(node.udp.is_some()),
        }
    }

    /// Set the fate of the next outgoing datagram. None loses it.
    /// Delaying one packet lets subsequent ones overtake it.
    pub(crate) fn next_packet(&self, delay: Option<Duration>) {
        self.sim
            .world()
            .nodes
            .get_mut(&self.addr)
            .unwrap()
            .next_packet = delay;
    }

    /// Deliver each of the next `count` outgoing datagrams twice, the
    /// copy right behind the original.
    pub(crate) fn duplicate_datagrams(&self, count: usize) {
        self.sim.world().nodes.get_mut(&self.addr).unwrap().twice = count;
    }

    /// Deliver each of the next `count` writes on this node's streams
    /// twice, as an on-path copy would. TCP itself never does.
    pub(crate) fn duplicate_writes(&self, count: usize) {
        let world = self.sim.world();
        world.nodes[&self.addr].echo.store(count, Ordering::Relaxed);
    }

    pub(crate) fn change(&self, route: Option<(RouteKey, FamilyCaps)>) {
        let mut world = self.sim.world();
        let node = world.nodes.get_mut(&self.addr).unwrap();
        let current = node.caps.borrow().clone();
        let mut next = capabilities(self.addr, current.generation, route);
        if next == current {
            return;
        }
        next.generation.0 += 1;
        let listener = node.listener.take();
        let udp = node.udp.take();
        node.next_packet = Some(Duration::ZERO);
        node.caps.send_replace(next);
        // Remove old work at the other end too. Reopening at the same
        // address must never resurrect a queued dial or delayed packet.
        for peer in world.nodes.values_mut() {
            if let Some(accept) = &mut peer.listener {
                accept.queue.retain(|(_, from)| *from != self.addr);
            }
            if let Some(udp) = &mut peer.udp {
                udp.queue.retain(|_, packet| packet.from != self.addr);
            }
        }
        drop(world);
        if let Some(waiter) = listener.and_then(|pending| pending.waiter) {
            waiter.wake();
        }
        if let Some(waiter) = udp.and_then(|pending| pending.waiter) {
            waiter.wake();
        }
    }

    fn current(&self, world: &World, generation: Generation) -> io::Result<FamilyCaps> {
        let caps = world.nodes[&self.addr].caps.borrow();
        if caps.generation != generation {
            return Err(ErrorKind::ConnectionAborted.into());
        }
        caps.family(Family::of(&self.addr))
            .cloned()
            .ok_or_else(|| ErrorKind::NetworkDown.into())
    }

    fn route(&self, world: &World, generation: Generation) -> Result<FamilyCaps, RouteFault> {
        self.current(world, generation)
            .map_err(|_| RouteFault::Down)
    }

    fn generation(&self) -> Generation {
        self.sim.world().nodes[&self.addr].caps.borrow().generation
    }

    fn socket(&self, generation: Generation, kind: Kind) -> Socket {
        Socket {
            net: self.clone(),
            generation,
            kind,
        }
    }
}

impl RouterNet for SimNet {
    fn bound_port(&self) -> Option<u16> {
        let world = self.sim.world();
        let node = &world.nodes[&self.addr];
        (node.listener.is_some() || node.udp.is_some()).then(|| self.addr.port())
    }

    fn capabilities(&self) -> watch::Receiver<Capabilities> {
        self.sim.world().nodes[&self.addr].caps.subscribe()
    }

    fn connect(&self, to: SocketAddr) -> BoxFuture<'_, Result<Routed<Stream>, RouteFault>> {
        let generation = self.generation();
        Box::pin(async move {
            let mut world = self.sim.world();
            self.route(&world, generation)?;
            if Family::of(&to) != Family::of(&self.addr) {
                return Err(RouteFault::Refused);
            }
            let node = world.nodes.get_mut(&self.addr).unwrap();
            if node.only.is_some_and(|allowed| allowed != to) {
                node.refused.tcp += 1;
                return Err(RouteFault::Refused);
            }
            let source = node.caps.subscribe();
            let node_echo = node.echo.clone();
            let peer = world.nodes.get_mut(&to).ok_or(RouteFault::PeerRefused)?;
            let listener = peer.listener.as_mut().ok_or(RouteFault::PeerRefused)?;
            if listener.queue.len() == BACKLOG {
                return Err(RouteFault::PeerRefused);
            }
            let echo = (node_echo, peer.echo.clone());
            let (value, incoming) = tcp::pair(source, peer.caps.subscribe(), echo);
            listener.queue.push_back((incoming, self.addr));
            let waiter = listener.waiter.take();
            drop(world);
            if let Some(waiter) = waiter {
                waiter.wake();
            }
            Ok(Routed { generation, value })
        })
    }

    fn listen(&self) -> BoxFuture<'_, MayOpen<dyn Listener>> {
        let generation = self.generation();
        Box::pin(async move {
            let mut world = self.sim.world();
            if self.route(&world, generation)?.inbound.is_none() {
                return Ok(None);
            }
            let node = world.nodes.get_mut(&self.addr).unwrap();
            if node.listener.is_some() {
                return Err(RouteFault::InUse);
            }
            node.listener = Some(Backlog::default());
            Ok(Some(Routed {
                generation,
                value: Box::new(self.socket(generation, Kind::Tcp)) as Box<dyn Listener>,
            }))
        })
    }

    fn udp(&self, family: Family) -> BoxFuture<'_, MayOpen<dyn Datagrams>> {
        let generation = self.generation();
        Box::pin(async move {
            let mut world = self.sim.world();
            let caps = self.route(&world, generation)?;
            if Family::of(&self.addr) != family || caps.udp_payload_max.is_none() {
                return Ok(None);
            }
            let node = world.nodes.get_mut(&self.addr).unwrap();
            if node.udp.is_some() {
                return Err(RouteFault::InUse);
            }
            node.udp = Some(Inbox::default());
            Ok(Some(Routed {
                generation,
                value: Box::new(self.socket(generation, Kind::Udp)) as Box<dyn Datagrams>,
            }))
        })
    }
}

enum Kind {
    Tcp,
    Udp,
}

struct Socket {
    net: SimNet,
    generation: Generation,
    kind: Kind,
}

impl Drop for Socket {
    fn drop(&mut self) {
        let mut world = self.net.sim.world();
        let node = world.nodes.get_mut(&self.net.addr).unwrap();
        if node.caps.borrow().generation == self.generation {
            match self.kind {
                Kind::Tcp => node.listener = None,
                Kind::Udp => node.udp = None,
            }
        }
    }
}

impl Listener for Socket {
    fn accept(&self) -> BoxFuture<'_, Result<(Stream, SocketAddr), AcceptError>> {
        Box::pin(poll_fn(|cx| {
            let mut world = self.net.sim.world();
            // A listener on a past generation is closed.
            self.net
                .current(&world, self.generation)
                .map_err(AcceptError::Final)?;
            let node = world.nodes.get_mut(&self.net.addr).unwrap();
            let pending = node.listener.as_mut().unwrap();
            if let Some(link) = pending.queue.pop_front() {
                return Poll::Ready(Ok(link));
            }
            pending.waiter = Some(cx.waker().clone());
            Poll::Pending
        }))
    }
}

impl Datagrams for Socket {
    fn poll_send(
        &self,
        _: &mut Context<'_>,
        batch: &[Outgoing<'_>],
    ) -> Poll<std::result::Result<usize, crate::SendError>> {
        let mut world = self.net.sim.world();
        let caps = self.net.current(&world, self.generation)?;
        if batch.is_empty() {
            return Poll::Ready(Err(ErrorKind::InvalidInput.into()));
        }
        let from = self.net.addr;
        let mut wake = Vec::new();
        for packet in batch {
            let source = world.nodes.get_mut(&from).unwrap();
            if source.only.is_some_and(|allowed| allowed != packet.to) {
                source.refused.udp += 1;
                continue;
            }
            let Some(delay) = source.next_packet.replace(Duration::ZERO) else {
                continue;
            };
            let family = Family::of(&packet.to);
            if family != Family::of(&from)
                || packet.payload.len() > caps.udp_payload_max.unwrap() as usize
            {
                continue;
            }
            if caps.inbound.is_none() {
                source.udp.as_mut().unwrap().contacted(packet.to);
            }
            let copies = if source.twice > 0 {
                source.twice -= 1;
                2
            } else {
                1
            };
            let at = world.now + delay;
            let first = world.sequence + 1;
            world.sequence += copies;
            let Some(peer) = world.nodes.get_mut(&packet.to) else {
                continue;
            };
            let Some(udp) = &mut peer.udp else {
                continue;
            };
            let route = peer.caps.borrow();
            let target = route.family(family).unwrap();
            if packet.payload.len() > target.udp_payload_max.unwrap() as usize
                || (target.inbound.is_none() && !udp.peers.contains(&from))
            {
                continue;
            }
            for sequence in first..first + copies {
                if udp.queue.len() == INBOX {
                    break;
                }
                udp.queue.insert(
                    (at, sequence),
                    Packet {
                        from,
                        payload: packet.payload.into(),
                    },
                );
            }
            if delay.is_zero() {
                wake.extend(udp.waiter.take());
            }
        }
        drop(world);
        for waiter in wake {
            waiter.wake();
        }
        Poll::Ready(Ok(batch.len()))
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        into: &mut [&mut [u8]],
        received: &mut [Received],
    ) -> Poll<io::Result<usize>> {
        let mut world = self.net.sim.world();
        self.net.current(&world, self.generation)?;
        let limit = into.len().min(received.len());
        if limit == 0 {
            return Poll::Ready(Err(ErrorKind::InvalidInput.into()));
        }
        let now = world.now;
        let node = world.nodes.get_mut(&self.net.addr).unwrap();
        let udp = node.udp.as_mut().unwrap();
        let mut count = 0;
        while count < limit && udp.ready(now) {
            let (_, packet) = udp.queue.pop_first().unwrap();
            let len = packet.payload.len();
            if len > into[count].len() {
                continue;
            }
            into[count][..len].copy_from_slice(&packet.payload);
            received[count] = Received {
                len,
                from: packet.from,
            };
            count += 1;
        }
        if count == 0 {
            udp.waiter = Some(cx.waker().clone());
            return Poll::Pending;
        }
        Poll::Ready(Ok(count))
    }
}
