// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::sync::Mutex;
use tokio::sync::Notify;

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
#[derive(Clone)]
pub(super) struct Port {
    peer: RouterHash,
    generation: Generation,
    priority: Priority,
    queues: Arc<Mutex<Queues>>,
    wake: Arc<Notify>,
    pub udp: Option<(Family, u64)>,
    ready: Option<Arc<Mutex<VecDeque<RouterHash>>>>,
}
fn lane(p: Priority) -> usize {
    match p {
        Priority::Control => 0,
        Priority::Own => 1,
        Priority::Transit => 2,
    }
}
impl Port {
    fn new(active: &Active<'_>, peer: RouterHash, udp: Option<(Family, u64)>) -> Result<Self> {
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
    pub(super) fn available(&self, priority: Priority) -> bool {
        self.queues
            .lock()
            .is_ok_and(|q| q.lanes[lane(priority)].len() < [16, 96, 32][lane(priority)])
    }
    fn pop(&self) -> Option<(usize, Frame)> {
        let mut q = self.queues.lock().ok()?;
        q.lanes
            .iter_mut()
            .enumerate()
            .find_map(|(i, l)| l.pop_front().map(|f| (i, f)))
    }
}
impl tunnels::sealed::Authenticated for Port {}
impl Transport for Port {
    fn generation(&self) -> Generation {
        self.generation
    }
    fn peer(&self) -> RouterHash {
        self.peer
    }
    fn enqueue(&mut self, _: &impl Env, wire: Vec<u8>) -> std::result::Result<(), tunnels::Error> {
        let mut q = self.queues.lock().map_err(|_| tunnels::Error::Full)?;
        let i = lane(self.priority);
        if q.lanes[i].len() >= [16, 96, 32][i] {
            return Err(tunnels::Error::Full);
        }
        let encoded = if self.udp.is_none() {
            wire.len() + 32
        } else {
            0
        };
        let charge = q
            .budget
            .charge(Class::Links, wire.capacity() + 128 + encoded)?;
        if let Some(ready) = &self.ready
            && !q.scheduled
        {
            ready
                .lock()
                .map_err(|_| tunnels::Error::Full)?
                .push_back(self.peer);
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
    Open(
        Option<RouterHash>,
        Box<std::result::Result<Link, tcp::Error>>,
    ),
    Read(RouterHash, Box<Socket>, Vec<Input>),
    Closed(RouterHash),
    Verified(Option<Verified>),
    Lookup(RouterHash, Option<lookup::Checked<lookup::Direct>>),
    Seed(std::result::Result<crate::Routed<bootstrap::Batch>, bootstrap::Error>),
}
pub(super) enum Input {
    Record(Bytes, Charge),
    Data(Bytes, Charge),
}
pub(super) struct Socket {
    link: Link,
    port: Port,
    last: Instant,
    ping: Instant,
}

impl Socket {
    async fn turn(&mut self, env: &impl Env) -> Result<Vec<Input>> {
        let budget = self
            .port
            .queues
            .lock()
            .map_err(|_| Error::Route)?
            .budget
            .clone();
        let deadline = self.last + Duration::from_secs(180);
        loop {
            if env.now() >= deadline {
                return Err(tcp::Error::Expired.into());
            }
            tokio::select! {
                result=self.link.receive(env,|blocks|{
                    let mut items=Vec::new();
                    for block in blocks {
                        let (bytes,record)=match block{
                            Block::I2np(w)=>(w,false),
                            Block::RouterInfo{record,..} if record.len()<=crate::ROUTER_INFO_MAX=>(record,true),
                            Block::Termination{..}=>return Err(Error::Link(tcp::Error::Closed)),
                            _=>continue,
                        };
                        let Ok(charge)=budget.charge(Class::Links,bytes.len()+96) else {break};
                        let wire=Bytes::copy_from_slice(bytes);
                        items.push(if record {Input::Record(wire,charge)} else {Input::Data(wire,charge)});
                    }
                    Ok(items)
                })=>{
                    let items=result??;
                    if !items.is_empty(){self.last=env.now();}
                    return Ok(items)
                }
                _=self.port.wake.notified()=>{},
                _=wait(env.now(),Some(self.ping.min(deadline)))=>{}
            }
            if let Some((_, frame)) = self.port.pop() {
                self.link
                    .queue_reserved(&[Block::I2np(&frame.bytes)], Some(frame._charge))?;
                self.last = env.now();
                self.port.wake.notify_one();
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
            tokio::time::timeout(Duration::from_secs(30), self.link.flush(env))
                .await
                .map_err(|_| tcp::Error::Expired)??;
            return Ok(Vec::new());
        }
    }
}

#[derive(Default)]
pub(super) struct Links {
    pub ports: HashMap<RouterHash, Port>,
    pub jobs: FuturesUnordered<crate::BoxFuture<'static, Event>>,
    pub connecting: HashMap<RouterHash, Instant>,
    pub pending: HashMap<(Family, u64), RouterHash>,
    pub active_udp: HashMap<(Family, u64), RouterHash>,
    ready: Arc<Mutex<VecDeque<RouterHash>>>,
    pub attempts: HashMap<RouterHash, (Instant, u8)>,
    pub inbound: usize,
    pub checks: usize,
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
    pub fn verify(&mut self, a: &Active<'_>, peer: RouterHash, wire: Bytes, ms: u64) {
        if self.checks >= 8 {
            return;
        }
        self.checks += 1;
        let tcp = a.tcp.clone();
        self.jobs.push(Box::pin(async move {
            let value = tcp
                .workers
                .run(tcp.shared.route.generation, 8192, move || {
                    let record = Verified::parse(wire, ms).map_err(|_| tcp::Error::Signature)?;
                    if record.hash() != peer {
                        return Err(tcp::Error::Identity);
                    }
                    Ok(record)
                })
                .await;
            Event::Verified(value.and_then(|v| tcp.shared.route.take(v)).ok())
        }));
    }
    pub fn install<E: Env + Sync>(&mut self, a: &Active<'_>, mut link: Link, env: E) -> Result<()> {
        let peer = link.peer();
        if self.ports.contains_key(&peer) {
            return Ok(());
        }
        if let Some(record) = link.confirmed_record.take() {
            self.verify(a, peer, record, tcp::wall(&env)?);
        }
        let port = Port::new(a, peer, None)?;
        self.ports.insert(peer, port.clone());
        let last = env.now();
        self.resume(
            Box::new(Socket {
                link,
                port,
                last,
                ping: last + Duration::from_secs(75),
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
        let start = port.queues.lock().map_err(|_| Error::Route)?.lanes[1].len();
        while !packets.is_empty() {
            if let Err(error) = packets.queue_next(env, &mut port) {
                port.queues.lock().map_err(|_| Error::Route)?.lanes[1].truncate(start);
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
        self.active_udp.insert((family, id), hash);
        if !self.ports.contains_key(&hash) {
            let mut port = Port::new(a, hash, Some((family, id)))?;
            port.ready = Some(self.ready.clone());
            self.ports.insert(hash, port);
        }
        Ok(())
    }
    pub fn drain(
        &self,
        env: &impl Env,
        hubs: &mut [Option<network::Network>; 2],
    ) -> Option<Instant> {
        let mut ready = self.ready.lock().ok()?;
        let mut blocked = Vec::new();
        for _ in 0..64 {
            let Some(peer) = ready.pop_front() else { break };
            let Some(port) = self.ports.get(&peer) else {
                continue;
            };
            let Some((family, id)) = port.udp else {
                continue;
            };
            let Some(net) = &mut hubs[usize::from(family == Family::V6)] else {
                continue;
            };
            let Ok(link) = net.hub.writable(id) else {
                blocked.push(peer);
                continue;
            };
            let Some((i, frame)) = port.pop() else {
                port.queues.lock().ok()?.scheduled = false;
                continue;
            };
            if link.queue(env, frame.bytes.clone()).is_err() {
                port.queues.lock().ok()?.lanes[i].push_front(frame);
                blocked.push(peer);
                continue;
            }
            let mut q = port.queues.lock().ok()?;
            q.scheduled = q.lanes.iter().any(|q| !q.is_empty());
            if q.scheduled {
                ready.push_back(peer)
            }
        }
        let immediate = !ready.is_empty();
        ready.extend(blocked);
        (!ready.is_empty()).then(|| {
            if immediate {
                env.now()
            } else {
                env.now() + Duration::from_millis(50)
            }
        })
    }
}
