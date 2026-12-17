// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{record::Endpoint, *};
use crate::{RouterHash, directory::Verified, tcp::worker::Workers};
use bytes::Bytes;
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    time::Instant,
};
use weaver_i2p_proto::{
    noise::X25519,
    ssu2::{
        handshake::{self as hs, Ids, Target},
        packet::{self, Block},
    },
};
use zeroize::Zeroizing;

mod establish;

fn wall(env: &impl Env) -> Result<u64> {
    tcp::wall(env).map_err(|_| Error::Expired)
}
fn random<const N: usize>(env: &mut impl Env) -> [u8; N] {
    let mut v = [0; N];
    env.fill(&mut v);
    v
}
fn packet_error(_: packet::Error) -> Error {
    Error::Packet
}

pub enum Event {
    Connected { id: u64, inbound: Option<Verified> },
    Messages { id: u64, batch: Vec<data::Inbound> },
    Control { id: u64, payload: Bytes },
    Probe { from: SocketAddr, wire: Bytes },
    Ended { id: u64, reason: Error },
}

pub struct Link {
    slot: Option<tokio::sync::OwnedSemaphorePermit>,
    live: Option<crate::driver::metrics::Live>,
    pub(super) shared: Arc<Shared>,
    ids: Ids,
    endpoint: Endpoint,
    tx: packet::Data,
    rx: packet::Data,
    data: data::Data,
    observed: Option<SocketAddr>,
    // Only remember the final authenticated handshake datagram while
    // the first ACK may still need repeating.
    confirmed: Option<Bytes>,
    due: Option<Instant>,
    _charge: Charge,
}

impl Link {
    pub fn generation(&self) -> Generation {
        self.shared.route.generation
    }
    pub fn peer(&self) -> RouterHash {
        RouterHash::new(self.endpoint.target.hash)
    }
    pub fn remote(&self) -> SocketAddr {
        self.endpoint.addr
    }
    pub fn observed(&self) -> Option<SocketAddr> {
        self.observed
    }
    pub fn version(&self) -> u8 {
        self.endpoint.target.version
    }
    pub fn limit(&self) -> Limit {
        self.endpoint.limit
    }
    pub fn queue(&mut self, env: &impl Env, bytes: Bytes) -> Result<()> {
        self.shared.route.check().map_err(|_| Error::Route)?;
        self.data.queue(bytes, env.now(), wall(env)?)?;
        Ok(())
    }
    fn seal(&self, item: data::Output) -> Result<Bytes> {
        let wire = self
            .tx
            .seal_payload(self.ids.remote, item.number, item.immediate, &item.payload)
            .map_err(packet_error)?;
        if wire.len() > self.limit().bytes() {
            return Err(Error::Packet);
        }
        if item.resent {
            self.shared.metrics.resend(1);
        }
        Ok(Bytes::from(wire))
    }
}

struct Flight {
    ids: Ids,
    state: Stage,
    wire: Vec<Bytes>,
    deadline: Instant,
    due: Instant,
    backoff: Duration,
    _charge: (Charge, tokio::sync::OwnedSemaphorePermit),
}

enum Stage {
    Token(Endpoint),
    Created(Endpoint, Box<hs::Initiator>, u64),
    Confirmed(u8, Box<hs::Confirming>),
    Ack(Box<Link>),
}

struct Local {
    target: Target,
    secret: Arc<X25519>,
    signed: Bytes,
    workers: Arc<Workers>,
}

type Wire = (SocketAddr, Bytes);

/// All sessions of one family share one socket. Only ready sessions and
/// the earliest deadline are touched on a driver turn.
pub struct Hub {
    socket: Socket,
    core: Core,
    local: Local,
    inbox: VecDeque<Wire>,
    verifying: Option<u64>,
    _charge: Charge,
}

struct Core {
    shared: Arc<Shared>,
    limit: Limit,
    max: usize,
    links: HashMap<u64, Link>,
    peers: HashMap<RouterHash, u64>,
    ready: BTreeSet<u64>,
    timers: BTreeSet<(Instant, u64)>,
    flights: HashMap<SocketAddr, Flight>,
    pending: HashMap<u64, SocketAddr>,
    retry: BTreeSet<(Instant, SocketAddr)>,
    out: VecDeque<Wire>,
    events: VecDeque<Event>,
    admission: establish::Admission,
    accept: bool,
    probes: bool,
}

impl Hub {
    pub(crate) async fn open(
        tcp: &Tcp,
        family: Family,
        max: u16,
        signed: Bytes,
        keys: (X25519, [u8; 32]),
    ) -> Result<Option<Self>> {
        if !(8..=4000).contains(&max) {
            return Err(Error::Full);
        }
        let Some(socket) = Socket::open(tcp, family).await? else {
            return Ok(None);
        };
        let shared = tcp.shared.clone();
        let max = usize::from(max);
        let charge = shared
            .budget
            .charge(Class::Control, 512 * 1024 + max * 256)?;
        let limit = socket.limit();
        let target = Target {
            static_key: keys.0.public_key().map_err(|_| Error::Handshake)?,
            intro: keys.1,
            network: crate::NETWORK,
            hash: *tcp.hash().as_bytes(),
            version: limit.version(b"4,3"),
        };
        let local = Local {
            target,
            secret: Arc::new(keys.0),
            signed,
            workers: tcp.workers.clone(),
        };
        let core = Core {
            shared,
            limit,
            max,
            links: HashMap::new(),
            peers: HashMap::new(),
            ready: BTreeSet::new(),
            timers: BTreeSet::new(),
            flights: HashMap::new(),
            pending: HashMap::new(),
            retry: BTreeSet::new(),
            out: VecDeque::new(),
            events: VecDeque::new(),
            admission: Default::default(),
            accept: false,
            probes: false,
        };
        Ok(Some(Self {
            socket,
            core,
            local,
            inbox: VecDeque::new(),
            verifying: None,
            _charge: charge,
        }))
    }
    pub(crate) fn family(&self) -> Family {
        self.core.limit.family
    }
    pub fn generation(&self) -> Generation {
        self.socket.generation()
    }
    pub(super) fn check_route(&self) -> Result<()> {
        self.core.shared.route.check().map_err(|_| Error::Route)
    }
    pub fn discarded_bytes(&self) -> u64 {
        self.socket.discarded_bytes()
    }
    pub(crate) fn refresh(&mut self, signed: Bytes) {
        self.local.signed = signed;
    }
    pub fn allow_incoming(&mut self, enabled: bool) {
        self.core.accept = enabled
            && self
                .core
                .shared
                .route
                .caps
                .borrow()
                .family(self.core.limit.family)
                .is_some_and(|c| c.inbound.is_some());
        if !self.core.accept {
            self.core.close_listener();
        }
    }
    pub fn allow_probes(&mut self, enabled: bool) {
        self.core.probes = enabled
    }
    pub fn id(&self, peer: RouterHash) -> Option<u64> {
        self.core.peers.get(&peer).copied()
    }
    pub fn link(&self, id: u64) -> Result<&Link> {
        self.core.shared.route.check().map_err(|_| Error::Route)?;
        self.core.links.get(&id).ok_or(Error::Handshake)
    }
    pub fn writable(&mut self, id: u64) -> Result<&mut Link> {
        self.core.shared.route.check().map_err(|_| Error::Route)?;
        let link = self.core.links.get_mut(&id).ok_or(Error::Handshake)?;
        self.core.ready.insert(id);
        Ok(link)
    }
    pub fn control(&mut self, env: &impl Env, id: u64, blocks: &[Block<'_>]) -> Result<()> {
        if self.core.out.len() >= BATCH {
            return Err(Error::Full);
        }
        let link = self.writable(id)?;
        let item = link.data.control(blocks, env.now())?;
        let wire = (link.remote(), link.seal(item)?);
        self.core.out.push_back(wire);
        Ok(())
    }
    pub fn probe(&mut self, to: SocketAddr, wire: Bytes) -> Result<()> {
        if self.core.out.len() >= BATCH {
            return Err(Error::Full);
        }
        if !(40..=self.core.limit.bytes()).contains(&wire.len())
            || Family::of(&to) != self.core.limit.family
            || to.port() == 0
        {
            return Err(Error::Address);
        }
        self.core.out.push_back((to, wire));
        Ok(())
    }

    pub async fn flush(&mut self, env: &impl Env) -> Result<()> {
        self.core.shared.route.check().map_err(|_| Error::Route)?;
        loop {
            self.core.drain(env.now(), wall(env)?)?;
            if self.core.out.is_empty() {
                return Ok(());
            }
            let batch: Vec<_> = self
                .core
                .out
                .iter()
                .take(BATCH)
                .map(|(to, bytes)| Outgoing {
                    to: *to,
                    payload: bytes,
                })
                .collect();
            let n = self.socket.send(env, &batch).await?;
            self.core.out.drain(..n);
        }
    }

    /// A single owner polls this alongside its application requests.
    /// The output prefix stays queued until the provider accepts it.
    pub async fn next(&mut self, env: &mut impl Env) -> Result<Event> {
        // A cancelled verification dropped the one-shot Noise state.
        // Tell its owner instead of leaving the dial pending indefinitely.
        if let Some(id) = self.verifying.take() {
            self.core.events.push_back(Event::Ended {
                id,
                reason: Error::Handshake,
            });
        }
        loop {
            self.flush(env).await?;
            if let Some(event) = self.core.events.pop_front() {
                return Ok(event);
            }
            if let Some((from, wire)) = self.inbox.pop_front() {
                self.process(env, from, wire).await?;
                continue;
            }
            let core = &mut self.core;
            let deadline = core
                .timers
                .first()
                .map(|x| x.0)
                .into_iter()
                .chain(core.retry.first().map(|x| x.0))
                .min();
            let wait = async {
                if let Some(due) = deadline {
                    tokio::time::sleep(due.saturating_duration_since(env.now())).await
                } else {
                    std::future::pending::<()>().await
                }
            };
            let inbox = &mut self.inbox;
            let intro = &self.local.target.intro;
            let receive = self.socket.receive(env, |addr, wire| {
                let Ok(id) = packet::destination(wire, intro) else {
                    return false;
                };
                let now = env.now();
                if core.links.contains_key(&id) {
                    let Ok(ms) = wall(env) else { return false };
                    return core.input(id, addr, wire, now, ms);
                }
                let pending = core.flights.get(&addr).is_some_and(|f| match &f.state {
                    Stage::Token(peer) | Stage::Created(peer, ..) => {
                        packet::destination(wire, &peer.target.intro) == Ok(f.ids.local)
                    }
                    Stage::Ack(_) | Stage::Confirmed(..) => id == f.ids.local,
                });
                let fresh = !core.flights.contains_key(&addr)
                    && (core.accept || core.probes || core.admission.granted(addr, now))
                    && core.admission.allow(now)
                    && ((core.probes && id >> 32 == u64::from(id as u32))
                        || hs::Initial::parse(wire, &self.local.target).is_ok());
                if pending || fresh {
                    inbox.push_back((addr, Bytes::copy_from_slice(wire)));
                    return true;
                }
                false
            });
            tokio::select! {r=receive=>{r?;},_=wait=>{}}
        }
    }
}

impl Core {
    fn remove(&mut self, id: u64, reason: Error) {
        if let Some(link) = self.links.remove(&id) {
            self.peers.remove(&link.peer());
            self.ready.remove(&id);
            if let Some(due) = link.due {
                self.timers.remove(&(due, id));
            }
            self.events.push_back(Event::Ended { id, reason });
        }
    }
    fn input(&mut self, id: u64, from: SocketAddr, wire: &mut [u8], now: Instant, ms: u64) -> bool {
        let Some(link) = self.links.get_mut(&id) else {
            return false;
        };
        if link.remote() != from {
            return false;
        }
        if link.confirmed.as_deref() == Some(wire) {
            link.data.confirmed(now);
            self.ready.insert(id);
            return true;
        }
        let Ok(msg) = link.rx.open(wire) else {
            return false;
        };
        if msg.dest != id {
            return false;
        }
        let Ok(batch) = link
            .data
            .input(msg.number, msg.immediate, &msg.blocks, now, ms)
        else {
            return false;
        };
        link.confirmed = None;
        self.ready.insert(id);
        if !batch.is_empty() {
            self.events.push_back(Event::Messages { id, batch });
        }
        self.controls(id, &msg.blocks, msg.payload, now);
        true
    }
    fn controls(&mut self, id: u64, blocks: &[Block<'_>], payload: &[u8], now: Instant) {
        let Some(link) = self.links.get_mut(&id) else {
            return;
        };
        let from = link.remote();
        let mut control = false;
        for block in blocks {
            match *block {
                Block::Termination { reason, .. } => {
                    self.remove(id, Error::Closed(reason));
                    return;
                }
                Block::PathChallenge(bytes) if self.out.len() < BATCH => {
                    if let Ok(response) = link.data.control(&[Block::PathResponse(bytes)], now)
                        && let Ok(wire) = link.seal(response)
                    {
                        self.out.push_back((from, wire));
                    }
                }
                Block::RelayRequest(_)
                | Block::RelayIntro { .. }
                | Block::RelayResponse(_)
                | Block::PeerTest(_)
                | Block::RelayTagRequest
                | Block::RelayTag(_)
                | Block::RouterInfo { .. } => control = true,
                _ => {}
            }
        }
        if control {
            self.events.push_back(Event::Control {
                id,
                payload: Bytes::copy_from_slice(payload),
            });
        }
    }
    fn drain(&mut self, now: Instant, ms: u64) -> Result<()> {
        self.due_flights(now);
        while let Some(&(due, id)) = self.timers.first() {
            if due > now {
                break;
            }
            self.timers.pop_first();
            self.ready.insert(id);
        }
        while self.out.len() < BATCH {
            let Some(id) = self.ready.pop_first() else {
                break;
            };
            let Some(link) = self.links.get_mut(&id) else {
                continue;
            };
            if let Some(due) = link.due.take() {
                self.timers.remove(&(due, id));
            }
            match link.data.output(now, ms) {
                Ok(Some(item)) => {
                    self.out.push_back((link.remote(), link.seal(item)?));
                    self.ready.insert(id);
                }
                Ok(None) => {
                    if let Some(due) = link.data.next_deadline() {
                        self.timers.insert((due, id));
                        link.due = Some(due);
                    }
                }
                Err(e) => self.remove(id, e.into()),
            }
        }
        Ok(())
    }
}
