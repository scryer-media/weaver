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
    lanes: [VecDeque<Frame>; 3],
    budget: Budget,
    _charge: Charge,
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
        match self {
            Self::Control => 0,
            Self::Own => 1,
            Self::Transit => 2,
        }
    }

    fn link_capacity(self) -> usize {
        match self {
            Self::Control => 16,
            Self::Own => 96,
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
        let budget = active.owner.budget.clone();
        let charge = budget.charge(Class::Links, 1024)?;
        Ok(Self {
            peer,
            generation: active.generation,
            priority: Priority::Control,
            udp,
            ready: None,
            wake: Arc::default(),
            queues: Arc::new(Mutex::new(Queues {
                scheduled: false,
                lanes: Default::default(),
                budget,
                _charge: charge,
            })),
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
        let limit = if index == Priority::Transit.link_lane() {
            1
        } else {
            16
        };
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
        let transit = (index == Priority::Transit.link_lane()).then_some(now);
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
        let mut q = self.locked().map_err(|_| tunnels::Error::Full)?;
        let i = self.priority.link_lane();
        if q.lanes[i].len() >= self.priority.link_capacity() {
            return Err(tunnels::Error::Full);
        }
        let encoded = if self.udp.is_none() {
            wire.len() + 32
        } else {
            0
        };
        let class = if self.priority == Priority::Transit {
            Class::Relay
        } else {
            Class::Links
        };
        let charge = q.budget.charge(class, wire.capacity() + 128 + encoded)?;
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
            bytes: wire.into(),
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
    Closed(RouterHash),
    Verified(usize, Option<Verified>),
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
    async fn turn(&mut self, env: &impl Env) -> Result<Option<Input>> {
        loop {
            let deadline = self.last + Duration::from_secs(180);
            let writing = self.link.writing();
            let wake = self.write_deadline.unwrap_or(self.ping).min(deadline);
            if writing && env.now() >= wake {
                return Err(tcp::Error::Expired.into());
            }
            if env.now() >= deadline {
                return Err(tcp::Error::Expired.into());
            }
            let paused = !self.backlog.is_empty();
            tokio::select! {
                _ = self.backlog.drain(), if paused => continue,
                result = async {
                    if paused {
                        self.link.flush(env).await.map(|()| None)
                    } else {
                        self.link.progress_frame(env, true).await
                    }
                }, if !paused || writing => {
                    let frame = result?;
                    match &frame {
                        Some((body, _)) if body.terminated() => return Err(tcp::Error::Closed.into()),
                        None => self.write_deadline = None,
                        _ => {}
                    }
                    return Ok(frame)
                }
                _=self.port.wake.notified(),if !writing=>{},
                _=wait(env.now(),Some(wake))=>{if writing {return Err(tcp::Error::Expired.into());}}
            }
            if self.port.queue_tcp(&mut self.link, env.now())? {
                self.last = env.now();
            } else if env.now() >= self.ping {
                if let Err(error) = self
                    .link
                    .queue(&[Block::DateTime((tcp::wall(env)? / 1000) as u32)])
                {
                    if matches!(error, tcp::Error::Budget(_)) {
                        self.ping = env.now() + Duration::from_secs(15);
                        continue;
                    }
                    return Err(error.into());
                }
            } else {
                continue;
            }
            self.ping = env.now() + Duration::from_secs(75);
            self.write_deadline = Some(env.now() + Duration::from_secs(30));
        }
    }
}

#[derive(Default)]
pub(super) struct Links {
    pub ports: HashMap<RouterHash, Port>,
    pub jobs: FuturesUnordered<crate::BoxFuture<'static, Event>>,
    pub connecting: HashMap<RouterHash, Instant>,
    pub pending: HashMap<(Family, u64), RouterHash>,
    udp: HashMap<Session, (Port, usize)>,
    by_peer: HashMap<(Family, RouterHash), u64>,
    sessions: [Vec<u64>; 2],
    ready: Ready,
    pub attempts: HashMap<RouterHash, (Instant, u8)>,
    pub inbound: usize,
    pub checks: usize,
    pub builds: usize,
    pub fallback: VecDeque<RouterHash>,
}

impl Links {
    pub fn resume<E: Env + Sync>(&self, mut socket: Box<Socket>, env: E) {
        self.jobs.push(Box::pin(async move {
            let peer = socket.link.peer();
            match socket.turn(&env).await {
                Ok(items) => Event::Read(peer, socket, items),
                Err(_) => Event::Closed(peer),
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
        if self.checks >= 8 {
            directory.discarded(bytes);
            a.tcp.shared.metrics.discard(wire.len());
            return;
        }
        let Ok(scratch) = a.owner.budget.charge(Class::Control, 8192) else {
            directory.discarded(bytes);
            a.tcp.shared.metrics.discard(wire.len());
            return;
        };
        let wire = Bytes::copy_from_slice(wire);
        self.checks += 1;
        let tcp = a.tcp.clone();
        self.jobs.push(Box::pin(async move {
            let value = tcp
                .workers
                .run_reserved(tcp.shared.route.generation, scratch, move || {
                    Verified::parse(wire, ms).ok().filter(|v| v.hash() == peer)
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
        if let Some(record) = link.confirmed_record.take()
            && crate::directory::fresh(record.published_ms(), tcp::wall(&env)?)
        {
            let _ = a.directory.direct(record);
        }
        let port = Port::new(a, peer, None)?;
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
    pub fn failed(&mut self, peer: RouterHash, now: Instant) {
        if self.attempts.len() >= 4096 {
            self.attempts.retain(|_, (until, _)| *until > now);
            if self.attempts.len() >= 4096 {
                return;
            }
        }
        let entry = self.attempts.entry(peer).or_insert((now, 0));
        entry.1 = entry.1.saturating_add(1).min(8);
        entry.0 = now + Duration::from_secs(2 << entry.1);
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
        port.ready = Some(self.ready.clone());
        let sessions = &mut self.sessions[usize::from(family == Family::V6)];
        self.udp
            .insert((family, id), (port.clone(), sessions.len()));
        sessions.push(id);
        self.by_peer.insert((family, hash), id);
        self.ports.entry(hash).or_insert(port);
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
    pub fn writable(&self, session: Session) {
        if self.udp.contains_key(&session)
            && let Ok(mut ready) = self.ready.lock()
        {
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
            if self.connecting.remove(peer).is_some() {
                self.fallback.push_back(*peer);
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
            let Some((i, frame)) = port.pop() else {
                port.locked().ok()?.scheduled = false;
                continue;
            };
            let transit = i == Priority::Transit.link_lane();
            match link.queue_frame(env, &frame.bytes, transit) {
                Ok(()) => {}
                Err(udp::Error::Data(udp::data::Error::Full)) if !transit => {
                    port.locked().ok()?.lanes[i].push_front(frame);
                    net.hub.wait_writable(id);
                    continue;
                }
                Err(_) => net.hub.discard(frame.bytes.len()),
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
