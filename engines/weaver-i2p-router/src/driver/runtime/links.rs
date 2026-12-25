// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::sync::Mutex;
use tokio::sync::Notify;

#[cfg(test)]
thread_local! {
    pub(super) static QUEUE_LOCKS: std::cell::Cell<(u64, u64)> = const { std::cell::Cell::new((0, 0)) };
}

struct Frame {
    bytes: Bytes,
    _charge: Charge,
}
struct Queues {
    scheduled: bool,
    lanes: [VecDeque<Frame>; Priority::ORDER.len()],
    storage: [Option<Charge>; Priority::ORDER.len()],
    budget: Budget,
    _charge: Charge,
}
impl Queues {
    fn new(budget: Budget) -> Result<Self> {
        Ok(Self {
            scheduled: false,
            lanes: Default::default(),
            storage: Default::default(),
            _charge: budget.charge(
                Class::Links,
                1024 + size_of::<VecDeque<Frame>>() + size_of::<Option<Charge>>(),
            )?,
            budget,
        })
    }

    fn reserve(
        &mut self,
        priority: Priority,
        bytes: usize,
    ) -> std::result::Result<Charge, tunnels::Error> {
        let i = priority.link_lane();
        let lane = &mut self.lanes[i];
        if lane.len() >= priority.link_capacity() {
            return Err(tunnels::Error::Full);
        }
        let class = if priority.relayed() {
            Class::Relay
        } else {
            Class::Links
        };
        let frame = self.budget.charge(class, bytes)?;
        if lane.len() == lane.capacity() {
            // Growth can hold both allocations. The backing survives dequeue
            // and batch rollback, so its reservation belongs to the lane.
            let target = (2 * lane.len()).clamp(4, priority.link_capacity());
            let storage = self.budget.charge(class, target * size_of::<Frame>())?;
            lane.try_reserve_exact(target - lane.len())
                .map_err(|_| tunnels::Error::Full)?;
            self.storage[i] = Some(storage);
        }
        Ok(frame)
    }
}
type Session = (Family, u64);
type Ready = Arc<Mutex<VecDeque<Session>>>;
#[derive(Clone)]
pub(super) struct Port {
    peer: RouterHash,
    generation: Generation,
    priority: Priority,
    queues: Arc<Mutex<Queues>>,
    wake: Arc<Notify>,
    pub udp: Option<(Family, u64)>,
    ready: Option<Ready>,
}
impl Priority {
    fn link_lane(self) -> usize {
        self as usize
    }

    fn link_capacity(self) -> usize {
        match self {
            Self::Control => 16,
            Self::Own => 96,
            Self::Build => 8,
            Self::Transit => 32,
        }
    }
}
impl Port {
    pub(super) fn new(
        active: &Active<'_>,
        peer: RouterHash,
        udp: Option<(Family, u64)>,
    ) -> Result<Self> {
        let queues = Queues::new(active.owner.budget.clone())?;
        Ok(Self {
            peer,
            generation: active.generation,
            priority: Priority::Control,
            udp,
            ready: None,
            wake: Arc::default(),
            queues: Arc::new(Mutex::new(queues)),
        })
    }
    pub(super) fn for_class(&self, priority: Priority) -> Self {
        Self {
            priority,
            ..self.clone()
        }
    }
    fn locked(&self) -> std::sync::LockResult<std::sync::MutexGuard<'_, Queues>> {
        #[cfg(test)]
        {
            let lock = self.queues.try_lock();
            let busy = matches!(lock, Err(std::sync::TryLockError::WouldBlock));
            let (attempts, blocked) = QUEUE_LOCKS.get();
            QUEUE_LOCKS.set((attempts + 1, blocked + u64::from(busy)));
            if let Ok(guard) = lock {
                return Ok(guard);
            }
        }
        self.queues.lock()
    }
    pub(super) fn available(&self, priority: Priority) -> bool {
        self.locked()
            .is_ok_and(|q| q.lanes[priority.link_lane()].len() < priority.link_capacity())
    }
    #[cfg(test)]
    pub(super) fn empty(&self) -> bool {
        self.queues
            .lock()
            .unwrap()
            .lanes
            .iter()
            .all(VecDeque::is_empty)
    }
    /// Takes the next message queued for the link.
    #[cfg(test)]
    pub(super) fn sent(&self) -> Option<Bytes> {
        self.pop().map(|(_, frame)| frame.bytes)
    }
    fn pop(&self) -> Option<(usize, Frame)> {
        let mut q = self.locked().ok()?;
        q.lanes
            .iter_mut()
            .enumerate()
            .find_map(|(i, l)| l.pop_front().map(|f| (i, f)))
    }
    pub(super) fn queue_tcp(&self, link: &mut Link, now: Instant) -> Result<bool> {
        let mut queues = self.locked().map_err(|_| Error::Route)?;
        let Some((index, queue)) = queues
            .lanes
            .iter_mut()
            .enumerate()
            .find(|(_, q)| !q.is_empty())
        else {
            return Ok(false);
        };
        // A sealed frame cannot be preempted. Recheck local demand after
        // each transit message, including on a rate-limited socket.
        let priority = Priority::ORDER[index];
        let limit = if priority.relayed() { 1 } else { 16 };
        let mut payloads = [const { Bytes::new() }; 16];
        let first = queue.pop_front().ok_or(Error::Route)?;
        let mut charge = first._charge;
        let mut size = first.bytes.len() + 3;
        payloads[0] = first.bytes;
        let mut count = 1;
        while count < limit
            && let Some(frame) = queue.front()
        {
            size += frame.bytes.len() + 3;
            if size > 32768 {
                break;
            }
            let frame = queue.pop_front().ok_or(Error::Route)?;
            payloads[count] = frame.bytes;
            charge.merge(frame._charge)?;
            count += 1;
        }
        drop(queues);
        let mut blocks = [Block::I2np(&[]); 16];
        for (block, bytes) in blocks.iter_mut().zip(&payloads[..count]) {
            *block = Block::I2np(bytes);
        }
        let transit = priority.relayed().then_some((now, priority));
        link.queue_reserved(&blocks[..count], Some(charge), transit)?;
        self.wake.notify_one();
        Ok(link.writing())
    }
}
impl tunnels::sealed::Authenticated for Port {}
impl Transport for Port {
    fn enqueue_tunneled(
        &mut self,
        env: &mut impl Env,
        packets: &mut tunnels::Packets<'_>,
    ) -> std::result::Result<(), tunnels::Error> {
        self.batch(env, packets).map_err(|_| tunnels::Error::Full)
    }

    fn generation(&self) -> Generation {
        self.generation
    }
    fn peer(&self) -> RouterHash {
        self.peer
    }
    fn enqueue(&mut self, _: &impl Env, wire: Vec<u8>) -> std::result::Result<(), tunnels::Error> {
        self.push(wire.capacity(), wire.into())
    }
    fn enqueue_shared(
        &mut self,
        _: &impl Env,
        wire: &Bytes,
    ) -> std::result::Result<(), tunnels::Error> {
        self.push(wire.len(), wire.clone())
    }
}
impl Port {
    fn push(&self, capacity: usize, wire: Bytes) -> std::result::Result<(), tunnels::Error> {
        let mut q = self.locked().map_err(|_| tunnels::Error::Full)?;
        let i = self.priority.link_lane();
        // The original wire overlaps its encoded copy at handoff. Reserve
        // both before committing a local batch. Transit remains expendable.
        let encoded = match self.udp {
            None => wire.len() + 32,
            Some(_) if !self.priority.relayed() => udp::data::send_bytes(wire.len()),
            Some(_) => 0,
        };
        let charge = q.reserve(self.priority, capacity + 128 + encoded)?;
        if let Some(ready) = &self.ready
            && let Some(session) = self.udp
            && !q.scheduled
        {
            ready
                .lock()
                .map_err(|_| tunnels::Error::Full)?
                .push_back(session);
            q.scheduled = true;
        }
        q.lanes[i].push_back(Frame {
            bytes: wire,
            _charge: charge,
        });
        self.wake.notify_one();
        Ok(())
    }
}

pub(super) enum Event {
    Build(Option<Box<crate::relay::Checked>>),
    Open(
        Option<RouterHash>,
        Box<std::result::Result<Link, tcp::Error>>,
    ),
    Read(RouterHash, Box<Socket>, Option<Input>),
    Closed(RouterHash, crate::events::LinkError),
    Verified(usize, Option<(Verified, Charge)>),
    Lookup(RouterHash, usize, Option<lookup::Checked<lookup::Direct>>),
    Seed(std::result::Result<crate::Routed<bootstrap::Batch>, bootstrap::Error>),
}
type Input = (weaver_i2p_proto::frame::Opened, Charge);
pub(super) struct Socket {
    link: Link,
    port: Port,
    pub(super) backlog: address::transport::Backlog,
    pub(super) last: Instant,
    ping: Instant,
    write_deadline: Option<Instant>,
}

impl Socket {
    /// The next frame, or why the link ended.
    async fn turn(
        &mut self,
        env: &impl Env,
    ) -> std::result::Result<Option<Input>, crate::events::LinkError> {
        use crate::events::{LinkError, Termination};
        loop {
            let deadline = self.last + Duration::from_secs(180);
            let writing = self.link.writing();
            let wake = self.write_deadline.unwrap_or(self.ping).min(deadline);
            if writing && env.now() >= wake {
                return Err(LinkError::Expired);
            }
            if env.now() >= deadline {
                return Err(LinkError::Idle);
            }
            let paused = !self.backlog.is_empty();
            tokio::select! {
                _ = self.backlog.drain(), if paused => continue,
                result = async {
                    if paused {
                        self.link.flush(env).await.map(|()| None)
                    } else {
                        self.link.progress_frame(env).await
                    }
                }, if !paused || writing => {
                    let frame = result.map_err(|e| LinkError::of_tcp(&e))?;
                    match &frame {
                        Some((body, _)) if body.terminated() => {
                            return Err(LinkError::Terminated(
                                body.termination().unwrap_or(Termination::Normal),
                            ));
                        }
                        None => self.write_deadline = None,
                        _ => {}
                    }
                    return Ok(frame)
                }
                _=self.port.wake.notified(),if !writing=>{},
                _=wait(env.now(),Some(wake))=>{if writing {return Err(LinkError::Expired);}}
            }
            if self
                .port
                .queue_tcp(&mut self.link, env.now())
                .map_err(|_| LinkError::Route(crate::RouteFault::Down))?
            {
                self.last = env.now();
            } else if env.now() >= self.ping {
                if let Err(error) = self.link.queue(&[Block::DateTime(
                    (tcp::wall(env).map_err(|_| LinkError::Date)? / 1000) as u32,
                )]) {
                    if matches!(error, tcp::Error::Budget(_)) {
                        self.ping = env.now() + Duration::from_secs(15);
                        continue;
                    }
                    return Err(LinkError::of_tcp(&error));
                }
            } else {
                continue;
            }
            self.ping = env.now() + Duration::from_secs(75);
            self.write_deadline = Some(env.now() + Duration::from_secs(30));
        }
    }
}

/// Retain the high-water reservation while the backing buckets survive.
/// Include the previous half-size table during a rehash, since the two
/// session maps and their vectors can grow on different insertions.
#[derive(Default)]
struct Index {
    buckets: usize,
    storage: Option<Charge>,
}
impl Index {
    fn reserve<T>(&mut self, budget: &Budget, count: usize) -> Result<()> {
        if count > self.buckets / 8 * 7 {
            let buckets = (count * 8).div_ceil(7).max(8).next_power_of_two();
            let delta = buckets - self.buckets;
            let bytes = (delta + delta / 2) * (size_of::<T>() + 1);
            if let Some(storage) = &mut self.storage {
                storage.merge(budget.charge(Class::Links, bytes)?)?;
            } else {
                self.storage = Some(budget.charge(Class::Links, bytes + 128)?);
            }
            self.buckets = buckets;
        }
        Ok(())
    }
}

/// The routers we hold a link to, each with the port its traffic leaves
/// on. Keyed by hash, and dense by position so a uniform draw of linked
/// routers costs the draw, not a walk of every link.
pub(super) struct Held<V> {
    map: HashMap<RouterHash, (V, usize)>,
    order: Vec<RouterHash>,
}

impl<V> Default for Held<V> {
    fn default() -> Self {
        Self {
            map: HashMap::new(),
            order: Vec::new(),
        }
    }
}

impl<V> Held<V> {
    pub fn len(&self) -> usize {
        self.order.len()
    }
    pub fn contains_key(&self, hash: &RouterHash) -> bool {
        self.map.contains_key(hash)
    }
    pub fn get(&self, hash: &RouterHash) -> Option<&V> {
        self.map.get(hash).map(|(port, _)| port)
    }
    pub fn insert(&mut self, hash: RouterHash, port: V) -> Option<V> {
        match self.map.get_mut(&hash) {
            Some((held, _)) => Some(std::mem::replace(held, port)),
            None => {
                self.map.insert(hash, (port, self.order.len()));
                self.order.push(hash);
                None
            }
        }
    }
    /// Keeps the port already held for `hash`, if any.
    pub fn insert_absent(&mut self, hash: RouterHash, port: V) {
        if !self.map.contains_key(&hash) {
            self.insert(hash, port);
        }
    }
    pub fn remove(&mut self, hash: &RouterHash) -> Option<V> {
        let (port, at) = self.map.remove(hash)?;
        self.order.swap_remove(at);
        if let Some(moved) = self.order.get(at) {
            self.map.get_mut(moved).expect("held link").1 = at;
        }
        Some(port)
    }
    /// Up to `SAMPLE` distinct linked routers drawn uniformly, by Floyd's
    /// sampling: one fill of random bytes whatever the number of links.
    pub fn sample(&self, env: &mut impl Env) -> Vec<RouterHash> {
        const SAMPLE: usize = 128;
        let len = self.order.len();
        let n = SAMPLE.min(len);
        let mut bytes = [0u8; SAMPLE * 8];
        env.fill(&mut bytes[..n * 8]);
        let mut draws = bytes.as_chunks::<8>().0.iter();
        let mut picked = std::collections::HashSet::with_capacity(n);
        let mut out = Vec::with_capacity(n);
        for end in len - n..len {
            let draw = u64::from_be_bytes(*draws.next().expect("one draw per pick"));
            let at = ((u128::from(draw) * (end as u128 + 1)) >> 64) as usize;
            let at = if picked.insert(at) {
                at
            } else {
                picked.insert(end);
                end
            };
            out.push(self.order[at]);
        }
        out
    }
}

impl<V> std::ops::Index<&RouterHash> for Held<V> {
    type Output = V;
    fn index(&self, hash: &RouterHash) -> &V {
        self.get(hash).expect("held link")
    }
}

#[derive(Default)]
pub(super) struct Links {
    pub ports: Held<Port>,
    pub jobs: FuturesUnordered<crate::BoxFuture<'static, Event>>,
    pub connecting: HashMap<RouterHash, Dial>,
    pub pending: HashMap<(Family, u64), RouterHash>,
    udp: HashMap<Session, (Port, usize)>,
    by_peer: HashMap<(Family, RouterHash), u64>,
    sessions: [Vec<u64>; 2],
    ready: Ready,
    pub attempts: HashMap<RouterHash, (Instant, u8)>,
    port_index: Index,
    session_index: Index,
    attempt_index: Index,
    pub inbound: usize,
    pub checks: usize,
    pub builds: usize,
    // Routers whose first dial failed, with the transport still to try.
    pub fallback: VecDeque<(RouterHash, crate::directory::Transport)>,
}

/// An outbound dial in progress.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Dial {
    pub since: Instant,
    // No other transport is left to try after this one.
    pub last: bool,
    // Made after the other transport failed.
    pub fallback: bool,
}

impl Dial {
    fn attempt(self) -> crate::events::Attempt {
        if self.fallback {
            crate::events::Attempt::Fallback
        } else {
            crate::events::Attempt::First
        }
    }
    /// The dial ended on `transport`.
    pub(super) fn ended(
        self,
        transport: crate::directory::Transport,
        result: crate::events::Dial,
        env: &impl Env,
    ) {
        let ms = env.now().saturating_duration_since(self.since).as_millis();
        env.emit(&crate::events::Event::Link(crate::events::Link::Dialed {
            transport,
            attempt: self.attempt(),
            ms: u32::try_from(ms).unwrap_or(u32::MAX),
            result,
        }));
    }
}

impl Links {
    pub fn resume<E: Env + Sync>(&self, mut socket: Box<Socket>, env: E) {
        self.jobs.push(Box::pin(async move {
            let peer = socket.link.peer();
            match socket.turn(&env).await {
                Ok(items) => Event::Read(peer, socket, items),
                Err(reason) => Event::Closed(peer, reason),
            }
        }))
    }
    pub fn accept<E: Env + Sync>(
        &mut self,
        tcp: Arc<Tcp>,
        stream: crate::Stream,
        addr: std::net::SocketAddr,
        mut env: E,
    ) {
        self.inbound += 1;
        self.jobs.push(Box::pin(async move {
            let entropy = Entropy::draw(&mut env);
            let result = match tcp.admit_socket(&env, stream, addr) {
                Ok(handshake) => handshake.establish(&env, entropy).await,
                Err(e) => Err(e),
            };
            Event::Open(None, Box::new(result))
        }))
    }
    pub fn verify(&mut self, a: &Active<'_>, peer: RouterHash, wire: &[u8], ms: u64) {
        let bytes = wire.len();
        let directory = &a.tcp.shared.metrics.direct_directory;
        directory.received(bytes);
        if a.directory
            .get(&peer)
            .is_some_and(|ri| ri.wire().as_ref() == wire)
        {
            return;
        }
        if self.checks >= 8 || bytes > crate::ROUTER_INFO_MAX {
            directory.discarded(bytes);
            a.tcp.shared.metrics.discard(wire.len());
            return;
        }
        let Ok(scratch) = a.owner.budget.charge(Class::Control, 8192) else {
            directory.discarded(bytes);
            a.tcp.shared.metrics.discard(wire.len());
            return;
        };
        let Ok(proof) = a.owner.budget.charge(Class::Control, bytes + 32) else {
            directory.discarded(bytes);
            a.tcp.shared.metrics.discard(bytes);
            return;
        };
        let wire = Bytes::copy_from_slice(wire);
        self.checks += 1;
        let tcp = a.tcp.clone();
        self.jobs.push(Box::pin(async move {
            let value = tcp
                .workers
                .run_reserved(tcp.shared.route.generation, scratch, move || {
                    Verified::parse(wire, ms)
                        .ok()
                        .filter(|v| v.hash() == peer)
                        .map(|v| (v, proof))
                })
                .await;
            let verified = value.ok().and_then(|v| tcp.shared.route.take(v).ok()?);
            Event::Verified(bytes, verified)
        }));
    }
    pub fn install<E: Env + Sync>(
        &mut self,
        a: &mut Active<'_>,
        mut link: Link,
        env: E,
    ) -> Result<()> {
        let peer = link.peer();
        if self.ports.contains_key(&peer) {
            return Ok(());
        }
        if let Some((record, _charge)) = link.confirmed_record.take()
            && crate::directory::fresh(record.published_ms(), tcp::wall(&env)?)
        {
            let _ = a.directory.direct(record);
        }
        let port = Port::new(a, peer, None)?;
        self.port_index
            .reserve::<(RouterHash, Port)>(&a.owner.budget, self.ports.len() + 1)?;
        self.ports.insert(peer, port.clone());
        let last = env.now();
        self.resume(
            Box::new(Socket {
                link,
                port,
                backlog: Default::default(),
                last,
                ping: last + Duration::from_secs(75),
                write_deadline: None,
            }),
            env,
        );
        Ok(())
    }
    pub fn failed(&mut self, budget: &Budget, peer: RouterHash, now: Instant) {
        if self.attempts.len() >= 4096 {
            self.attempts.retain(|_, (until, _)| *until > now);
            if self.attempts.len() >= 4096 {
                return;
            }
        }
        if !self.attempts.contains_key(&peer)
            && self
                .attempt_index
                .reserve::<(RouterHash, (Instant, u8))>(budget, self.attempts.len() + 1)
                .is_err()
        {
            return;
        }
        let entry = self.attempts.entry(peer).or_insert((now, 0));
        entry.1 = entry.1.saturating_add(1).min(8);
        entry.0 = now + Duration::from_secs(2 << entry.1);
    }
    /// Ends a dial to `peer` that `tried` did not complete. A first dial
    /// moves on to the other transport. True when no transport is left
    /// and the router is to be backed off, which is also the case for a
    /// dial whose entry has already aged out. A router with a link up,
    /// such as one that connected in while the dial ran, is not backed
    /// off and needs no other transport.
    pub fn dial_failed(
        &mut self,
        peer: RouterHash,
        tried: crate::directory::Transport,
        reason: crate::events::LinkError,
        env: &impl Env,
    ) -> bool {
        let dial = self.connecting.remove(&peer);
        if let Some(dial) = dial {
            dial.ended(tried, crate::events::Dial::Failed(reason), env);
        }
        if self.ports.contains_key(&peer) {
            return false;
        }
        match dial {
            Some(Dial { last: false, .. }) => {
                self.fallback.push_back((peer, tried.other()));
                false
            }
            Some(Dial { last: true, .. }) | None => true,
        }
    }
    /// A dial to `peer` on `transport` made its link.
    pub fn dial_worked(
        &self,
        peer: &RouterHash,
        transport: crate::directory::Transport,
        env: &impl Env,
    ) {
        if let Some(dial) = self.connecting.get(peer) {
            dial.ended(transport, crate::events::Dial::Linked, env);
        }
    }
    /// Starts a dial to `peer` on `transport`.
    pub fn dialing(
        &mut self,
        peer: RouterHash,
        dial: Dial,
        transport: crate::directory::Transport,
        env: &impl Env,
    ) {
        self.connecting.insert(peer, dial);
        env.emit(&crate::events::Event::Link(crate::events::Link::Dialing {
            transport,
            attempt: dial.attempt(),
        }));
    }
    /// A dial to `peer` has run for `wait` without making its link.
    pub fn overdue(&self, peer: &RouterHash, wait: Duration, now: Instant) -> bool {
        self.connecting
            .get(peer)
            .is_some_and(|dial| now.saturating_duration_since(dial.since) >= wait)
    }
    pub fn banned(&self, peer: RouterHash, now: Instant) -> bool {
        self.attempts
            .get(&peer)
            .is_some_and(|(until, _)| *until > now)
    }
}

impl Port {
    /// Commit every fragment of one message together. Backpressure leaves
    /// the address's original message intact for another turn.
    pub(super) fn batch(
        &self,
        env: &mut impl Env,
        packets: &mut tunnels::Packets<'_>,
    ) -> Result<()> {
        let mut port = self.for_class(Priority::Own);
        let own = Priority::Own.link_lane();
        let start = port.locked().map_err(|_| Error::Route)?.lanes[own].len();
        while !packets.is_empty() {
            if let Err(error) = packets.queue_next(env, &mut port) {
                port.locked().map_err(|_| Error::Route)?.lanes[own].truncate(start);
                return Err(error.into());
            }
        }
        Ok(())
    }
}

impl Links {
    pub fn install_udp(
        &mut self,
        a: &Active<'_>,
        family: Family,
        id: u64,
        hash: RouterHash,
    ) -> Result<()> {
        let mut port = Port::new(a, hash, Some((family, id)))?;
        self.port_index
            .reserve::<(RouterHash, Port)>(&a.owner.budget, self.ports.len() + 1)?;
        // Both session maps, two family vectors, and the ready queue.
        type Slot = (
            (Session, (Port, usize)),
            ((Family, RouterHash), u64),
            [u64; 2],
            Session,
            u8,
        );
        self.session_index
            .reserve::<Slot>(&a.owner.budget, self.udp.len() + 1)?;
        port.ready = Some(self.ready.clone());
        let sessions = &mut self.sessions[usize::from(family == Family::V6)];
        self.udp
            .insert((family, id), (port.clone(), sessions.len()));
        sessions.push(id);
        self.by_peer.insert((family, hash), id);
        self.ports.insert_absent(hash, port);
        Ok(())
    }
    pub fn other(&self, family: Family, id: u64, sample: u32) -> Option<RouterHash> {
        let sessions = &self.sessions[usize::from(family == Family::V6)];
        let skip = self.udp.get(&(family, id))?.1;
        if sessions.len() < 2 {
            return None;
        }
        let index = ((u64::from(sample) * (sessions.len() - 1) as u64) >> 32) as usize;
        let other = sessions[index + usize::from(index >= skip)];
        Some(self.udp[&(family, other)].0.peer)
    }
    pub fn udp_port(&self, session: Session) -> Option<Port> {
        self.udp.get(&session).map(|(port, _)| port.clone())
    }
    /// The hub can take `session`'s frames again. A session is in the
    /// ready queue at most once: one already scheduled is left as it is.
    pub fn writable(&self, session: Session) {
        if let Some((port, _)) = self.udp.get(&session)
            && let Ok(mut q) = port.locked()
            && !q.scheduled
            && q.lanes.iter().any(|lane| !lane.is_empty())
            && let Ok(mut ready) = self.ready.lock()
        {
            q.scheduled = true;
            ready.push_back(session);
        }
    }
    pub fn closed(&mut self, hash: RouterHash, session: Option<Session>) {
        if !self
            .ports
            .get(&hash)
            .is_some_and(|port| port.udp == session)
        {
            return;
        }
        self.ports.remove(&hash);
        for family in [Family::V4, Family::V6] {
            if let Some(id) = self.by_peer.get(&(family, hash))
                && let Some(port) = self.udp_port((family, *id))
            {
                self.ports.insert(hash, port);
                break;
            }
        }
    }
    pub fn ended(&mut self, family: Family, id: u64) -> Option<RouterHash> {
        let (port, index) = self.udp.remove(&(family, id))?;
        let sessions = &mut self.sessions[usize::from(family == Family::V6)];
        sessions.swap_remove(index);
        if let Some(&moved) = sessions.get(index) {
            self.udp.get_mut(&(family, moved)).unwrap().1 = index;
        }
        self.by_peer.remove(&(family, port.peer));
        self.closed(port.peer, Some((family, id)));
        Some(port.peer)
    }
    pub fn retire_family(&mut self, family: Family) {
        let index = usize::from(family == Family::V6);
        while let Some(&id) = self.sessions[index].last() {
            self.ended(family, id).expect("indexed UDP session");
        }
        self.ready
            .lock()
            .expect("UDP ready queue")
            .retain(|&(side, _)| side != family);
        self.pending.retain(|&(side, _), peer| {
            if side != family {
                return true;
            }
            if self.connecting.remove(peer).is_some_and(|dial| !dial.last) {
                self.fallback
                    .push_back((*peer, crate::directory::Transport::Ntcp2));
            }
            false
        });
    }
    pub fn drain(
        &self,
        env: &impl Env,
        hubs: &mut [Option<network::Network>; 2],
        turn: &mut Turn,
    ) -> Option<Instant> {
        let mut ready = self.ready.lock().ok()?;
        while turn.left > 0 && env.now() < turn.until {
            let Some((family, id)) = ready.pop_front() else {
                break;
            };
            turn.left -= 1;
            let Some((port, _)) = self.udp.get(&(family, id)) else {
                continue;
            };
            let Some(net) = &mut hubs[usize::from(family == Family::V6)] else {
                continue;
            };
            let Ok(link) = net.hub.writable(id) else {
                continue;
            };
            let Some((i, mut frame)) = port.pop() else {
                port.locked().ok()?.scheduled = false;
                continue;
            };
            let priority = Priority::ORDER[i];
            let reserved = (!priority.relayed()).then_some(&mut frame._charge);
            match link.queue_frame(env, &frame.bytes, priority, reserved) {
                Ok(()) => {}
                Err(udp::Error::Data(udp::data::Error::Full)) if !priority.relayed() => {
                    // Out of the queue until the hub calls it writable.
                    let mut q = port.locked().ok()?;
                    q.lanes[i].push_front(frame);
                    q.scheduled = false;
                    drop(q);
                    net.hub.wait_writable(id);
                    continue;
                }
                // A full relayed queue drops the frame like any other failure.
                Err(
                    udp::Error::Data(_)
                    | udp::Error::Socket
                    | udp::Error::Send
                    | udp::Error::Route(_)
                    | udp::Error::Address
                    | udp::Error::Endpoint(_)
                    | udp::Error::Packet
                    | udp::Error::Full
                    | udp::Error::Handshake
                    | udp::Error::Negotiation(_)
                    | udp::Error::Closed(_)
                    | udp::Error::Expired
                    | udp::Error::Idle
                    | udp::Error::Replaced
                    | udp::Error::Worker
                    | udp::Error::Shutdown
                    | udp::Error::Budget(_),
                ) => net.hub.discard(frame.bytes.len()),
            }
            let mut q = port.locked().ok()?;
            q.scheduled = q.lanes.iter().any(|q| !q.is_empty());
            if q.scheduled {
                ready.push_back((family, id))
            }
        }
        (!ready.is_empty()).then(|| env.now())
    }
}

#[test]
fn udp_handoff_under_pressure_keeps_local_data_until_ack() {
    use udp::data::{Data, Fragments};
    use weaver_i2p_proto::ssu2::packet;

    let now = Instant::now();
    let mut payload = vec![0x51; 2404];
    payload[..4].copy_from_slice(&2400u32.to_be_bytes());
    let wire: Bytes = Message {
        kind: MessageType::Data,
        id: 1,
        expiration_ms: 120_000,
        payload: &payload,
    }
    .encode(Header::Short, 65535)
    .unwrap()
    .into();
    for priority in [Priority::Own, Priority::Control] {
        let class = Class::Links;
        let budget = Budget::configured(64).unwrap();
        let port = Port {
            peer: RouterHash::new([1; 32]),
            generation: Generation(1),
            priority,
            queues: Arc::new(Mutex::new(Queues::new(budget.clone()).unwrap())),
            wake: Arc::default(),
            udp: Some((Family::V4, 1)),
            ready: None,
        };
        let fragments = Fragments::default();
        let mut tx = Data::new(budget.clone(), 1232, 0, &fragments).unwrap();
        let mut rx = Data::new(Budget::new(64).unwrap(), 1232, 0, &fragments).unwrap();
        port.push(wire.len(), wire.clone()).unwrap();
        let full = budget.general_limit(class);
        let pressure = budget.charge(class, full - budget.used(class)).unwrap();
        assert!(port.push(wire.len(), wire.clone()).is_err());
        let (_, mut frame) = port.pop().unwrap();
        assert!(port.empty());
        tx.queue_frame(&frame.bytes, priority, now, 0, Some(&mut frame._charge))
            .unwrap();
        assert_eq!(budget.used(class), full);
        drop(frame);
        let retained = full - wire.len() - 128;
        assert_eq!(budget.used(class), retained);

        let mut received = Vec::new();
        while let Some(out) = tx.output(now, 0).unwrap() {
            let blocks = packet::blocks(&out.payload).unwrap();
            received.extend(rx.input(out.number, true, &blocks, now, 0).unwrap());
        }
        assert_eq!(received.len(), 1);
        assert_eq!(received[0].bytes, wire);
        assert_eq!(budget.used(class), retained);
        let ack = rx.output(now, 0).unwrap().unwrap();
        let blocks = packet::blocks(&ack.payload).unwrap();
        tx.input(ack.number, false, &blocks, now, 0).unwrap();
        assert_eq!(
            budget.used(class),
            retained - udp::data::send_bytes(wire.len())
        );
        drop((tx, port, pressure));
        assert_eq!(budget.used(class), 0);
    }
}

// However often the hub calls a session writable, it sits in the ready
// queue once, and only with frames to send.
#[test]
fn a_writable_session_is_queued_once() {
    let budget = Budget::configured(64).unwrap();
    let mut links = Links::default();
    let session = (Family::V4, 1);
    let port = Port {
        peer: RouterHash::new([1; 32]),
        generation: Generation(1),
        priority: Priority::Own,
        queues: Arc::new(Mutex::new(Queues::new(budget.clone()).unwrap())),
        wake: Arc::default(),
        udp: Some(session),
        ready: Some(links.ready.clone()),
    };
    links.udp.insert(session, (port.clone(), 0));
    let queued = |links: &Links| links.ready.lock().unwrap().len();
    links.writable(session);
    assert_eq!(queued(&links), 0);
    let wire = Bytes::from_static(b"frame");
    port.push(wire.len(), wire.clone()).unwrap();
    assert_eq!(queued(&links), 1);
    links.writable(session);
    links.writable(session);
    assert_eq!(queued(&links), 1);
    // Out of the queue while the hub had no room: queued again once.
    links.ready.lock().unwrap().clear();
    port.locked().unwrap().scheduled = false;
    links.writable(session);
    links.writable(session);
    assert_eq!(queued(&links), 1);
}

#[test]
fn link_indices_grow_on_demand_and_release_with_the_driver() {
    let budget = Budget::new(64).unwrap();
    let mut links = Links::default();
    let class = Class::Links;
    let now = Instant::now();
    assert_eq!(budget.used(class), 0);
    for id in 1..=7 {
        links.failed(&budget, RouterHash::new([id; 32]), now);
    }
    let retained = budget.used(class);
    assert!(retained > 0);
    let pressure = budget
        .charge(class, budget.general_limit(class) - retained)
        .unwrap();
    let peer = RouterHash::new([8; 32]);
    links.failed(&budget, peer, now);
    assert_eq!(links.attempts.len(), 7);
    drop(pressure);
    links.failed(&budget, peer, now);
    assert!(links.banned(peer, now));
    let peak = budget.used(class);
    assert!(peak > retained);
    links.attempts.clear();
    assert_eq!(budget.used(class), peak);
    drop(links);
    assert_eq!(budget.used(class), 0);
}

#[test]
fn link_growth_charges_both_allocations_and_retains_storage_after_drain() {
    let budget = Budget::new(64).unwrap();
    let mut queues = Queues::new(budget.clone()).unwrap();
    for (priority, class) in [
        (Priority::Own, Class::Links),
        (Priority::Build, Class::Relay),
        (Priority::Transit, Class::Relay),
    ] {
        let i = priority.link_lane();
        let base = budget.used(class);
        for _ in 0..4 {
            let charge = queues.reserve(priority, 128).unwrap();
            queues.lanes[i].push_back(Frame {
                bytes: Bytes::new(),
                _charge: charge,
            });
        }
        let before = budget.used(class);
        let slot = size_of::<Frame>();
        let pressure = budget
            .charge(
                class,
                budget.general_limit(class) - before - 128 - 8 * slot + 1,
            )
            .unwrap();
        assert!(queues.reserve(priority, 128).is_err());
        assert_eq!(queues.lanes[i].capacity(), 4);
        drop(pressure);
        assert_eq!(budget.used(class), before);
        drop(queues.reserve(priority, 128).unwrap());
        queues.lanes[i].clear();
        assert_eq!(queues.lanes[i].capacity(), 8);
        assert_eq!(budget.used(class), base + 8 * slot);
    }
    drop(queues);
    assert_eq!(budget.used(Class::Links), 0);
    assert_eq!(budget.used(Class::Relay), 0);
}

#[cfg(test)]
mod held_tests {
    use super::Held;
    use crate::{RouterHash, sim::Simulation};

    #[test]
    fn a_draw_of_linked_routers_reaches_every_link_and_survives_removal() {
        let mut env = Simulation::new(std::time::SystemTime::UNIX_EPOCH).env(7);
        let mut held = Held::default();
        for n in 0..300u16 {
            let mut hash = [0; 32];
            hash[..2].copy_from_slice(&n.to_be_bytes());
            assert!(held.insert(RouterHash::new(hash), n).is_none());
        }
        // Removal keeps every position and value consistent.
        for n in (0..300u16).step_by(3) {
            let mut hash = [0; 32];
            hash[..2].copy_from_slice(&n.to_be_bytes());
            assert_eq!(held.remove(&RouterHash::new(hash)), Some(n));
        }
        assert_eq!(held.len(), 200);
        let mut seen = std::collections::HashSet::new();
        for _ in 0..200 {
            let draw = held.sample(&mut env);
            assert_eq!(draw.len(), 128);
            let distinct: std::collections::HashSet<_> = draw.iter().collect();
            assert_eq!(distinct.len(), 128);
            for hash in draw {
                let n = u16::from_be_bytes([hash.as_bytes()[0], hash.as_bytes()[1]]);
                assert_eq!(held[&hash], n);
                assert_ne!(n % 3, 0);
                seen.insert(hash);
            }
        }
        // Past 128 links, every link can be drawn, not only the first 128.
        assert_eq!(seen.len(), 200);
    }
}
