// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::{record::Endpoint, *};
use crate::{
    RouterHash,
    budget::{Room, Shrink, Storage},
    directory::Verified,
    worker::Workers,
};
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
mod tokens;
use crate::timers;
#[cfg(test)]
pub(super) use tokens::{PREFIX_PER_SECOND, PREFIXES, TOKEN_CHECKS_PER_SECOND};

const IDLE: Duration = Duration::from_secs(165);
/// A New Token is sent at installation and again before the last one
/// can expire, since a session can outlive a token.
const REISSUE: Duration = Duration::from_secs(25 * 60);

fn wall(env: &impl Env) -> Result<u64> {
    env.wall_millis().ok_or(Error::Expired)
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
    Writable { id: u64 },
    Connected { id: u64, inbound: Option<Verified> },
    Messages { id: u64, batch: Vec<data::Inbound> },
    Control { id: u64, payload: Bytes },
    Probe { from: SocketAddr, wire: Bytes },
    Ended { id: u64, reason: Error },
}

struct Path {
    candidate: SocketAddr,
    /// The link's limit before validation lowered it to the minimum.
    restore: Limit,
    challenge: [u8; 16],
    next: Instant,
    wait: Duration,
    expires: Instant,
}

pub struct Link {
    slot: Option<Slot>,
    idle: Instant,
    path: Option<Path>,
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
    confirmed: Option<(Bytes, Charge)>,
    timer: Option<u32>,
    ready: Option<u32>,
    blocked: bool,
    // When the peer is next sent a New Token for its endpoint.
    token_at: Instant,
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
        self.queue_frame(env, &bytes, crate::relay::Priority::Own, None)
    }
    pub(crate) fn queue_frame(
        &mut self,
        env: &impl Env,
        bytes: &[u8],
        priority: crate::relay::Priority,
        reserved: Option<&mut Charge>,
    ) -> Result<()> {
        self.shared.route.check()?;
        self.data
            .queue_frame(bytes, priority, env.now(), wall(env)?, reserved)?;
        Ok(())
    }
    // A new source is considered only after AEAD and packet replay checks.
    // Ordinary traffic stays on the verified path until the challenge is
    // echoed. Keep only one candidate and never extend its deadline.
    fn validate_path(
        &mut self,
        env: &mut impl Env,
        from: SocketAddr,
        blocks: &[Block<'_>],
        now: Instant,
    ) {
        if self.path.as_ref().is_some_and(|p| p.expires <= now) {
            self.end_path();
        }
        if let Some(path) = &self.path
            && blocks
                .iter()
                .any(|b| matches!(b,Block::PathResponse(x) if *x==path.challenge))
        {
            if self.remote().ip() != path.candidate.ip() {
                self.data.changed_ip();
            }
            self.endpoint.addr = path.candidate;
            self.end_path();
            return;
        }
        if self.remote() == from {
            self.end_path();
            return;
        }
        let rto = self.data.probing();
        if self.path.is_none() {
            let Ok(limit) = self.limit().peer(1280) else {
                return;
            };
            if self.data.reduce_limit(limit.bytes()).is_err() {
                return;
            }
            let restore = std::mem::replace(&mut self.endpoint.limit, limit);
            self.path = Some(Path {
                candidate: from,
                restore,
                challenge: random(env),
                next: now,
                wait: rto,
                expires: now + rto * 7,
            });
        }
    }
    /// Runs at the minimum datagram size for good, the size path
    /// validation uses, even after a validation in progress ends.
    fn lower_to_minimum(&mut self) {
        let Ok(limit) = self.limit().peer(1280) else {
            return;
        };
        if self.data.reduce_limit(limit.bytes()).is_err() {
            return;
        }
        self.endpoint.limit = limit;
        if let Some(path) = &mut self.path {
            path.restore = limit;
        }
    }
    /// Ends a path attempt, validated or not. Either way the link now
    /// runs on a proven path, so the limit it had before returns.
    fn end_path(&mut self) {
        let Some(path) = self.path.take() else {
            return;
        };
        if self.data.restore_limit(path.restore.bytes()).is_ok() {
            self.endpoint.limit = path.restore;
        }
    }
    fn challenge(&mut self, now: Instant) -> Result<Option<Wire>> {
        let Some(path) = self.path.as_mut() else {
            return Ok(None);
        };
        if now >= path.expires {
            self.end_path();
            return Ok(None);
        }
        if path.next > now {
            return Ok(None);
        }
        path.next = path.expires.min(now + path.wait);
        path.wait *= 2;
        let candidate = path.candidate;
        let packet = self.data.control(
            &[
                Block::PathChallenge(&path.challenge),
                Block::Address(candidate),
            ],
            now,
        )?;
        Ok(Some((candidate, self.seal(packet)?)))
    }

    fn seal(&self, item: data::Output) -> Result<Bytes> {
        let wire = self
            .tx
            .seal_payload(self.ids.remote, item.number, item.immediate, &item.payload)
            .map_err(packet_error)?;
        if wire.len() > self.limit().bytes() {
            return Err(Error::Packet);
        }
        self.shared
            .metrics
            .framed_udp(wire.len() - item.payload.len());
        if item.resent {
            self.shared.metrics.resend(1, wire.len());
        }
        Ok(Bytes::from(wire))
    }
}

/// What one link or flight holds in the hub's maps, timers and ready
/// rounds, charged with its slot.
const LINK_INDEX_BYTES: usize = 256;

struct Slot {
    _total: tokio::sync::OwnedSemaphorePermit,
    _index: Charge,
    inbound: Option<(
        tokio::sync::OwnedSemaphorePermit,
        tokio::sync::OwnedSemaphorePermit,
    )>,
}

struct Flight {
    ids: Ids,
    state: Stage,
    wire: Vec<Bytes>,
    deadline: Instant,
    due: Instant,
    backoff: Duration,
    _charge: (Charge, Slot),
}

impl Flight {
    fn wakeup(&self) -> Instant {
        if matches!(self.state, Stage::Working(_)) {
            self.deadline
        } else {
            self.due
        }
    }
}

enum Stage {
    Working(VecDeque<Bytes>),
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

/// One datagram waiting for the socket. `link` names the link whose
/// current address it goes to, so a refusal as too large for its path
/// lowers that link alone. Handshake, probe and other-path datagrams name
/// none.
pub(super) struct Datagram {
    pub to: SocketAddr,
    pub link: Option<u64>,
    pub bytes: Bytes,
}

impl Datagram {
    fn of(link: &Link, id: u64, to: SocketAddr, bytes: Bytes) -> Self {
        Self {
            to,
            link: (to == link.remote()).then_some(id),
            bytes,
        }
    }
    pub(super) fn handshake(to: SocketAddr, bytes: Bytes) -> Self {
        Self {
            to,
            link: None,
            bytes,
        }
    }
    fn outgoing(&self) -> Outgoing<'_> {
        Outgoing {
            to: self.to,
            payload: &self.bytes,
        }
    }
}

// The room each of the hub's link and flight maps holds.
#[derive(Default)]
struct Rooms {
    links: Room,
    peers: Room,
    flights: Room,
    pending: Room,
}

/// All sessions of one family share one socket. Only ready sessions and
/// the earliest deadline are touched on a driver turn.
pub struct Hub {
    socket: Socket,
    core: Core,
    local: Local,
    inbox: VecDeque<Wire>,
    jobs: HashMap<SocketAddr, establish::Job>,
    jobs_room: Room,
    _charge: Charge,
    // What the admission tables, held tokens and queues hold, settled
    // each turn.
    storage: Storage,
    // When the next held token stops being usable.
    held_until: Option<Instant>,
}

struct Core {
    shared: Arc<Shared>,
    limit: Limit,
    max: usize,
    inbound_slots: Arc<tokio::sync::Semaphore>,
    inbound_flights: usize,
    // Empty buckets can survive a busy period. Retain only the index
    // once the link and its reservation have gone away.
    links: HashMap<u64, Box<Link>>,
    peers: HashMap<RouterHash, u64>,
    ready: ReadyLinks,
    timers: timers::Timers,
    flights: HashMap<SocketAddr, Flight>,
    pending: HashMap<u64, SocketAddr>,
    rooms: Rooms,
    retry: BTreeSet<(Instant, SocketAddr)>,
    out: VecDeque<Datagram>,
    events: VecDeque<Event>,
    admission: establish::Admission,
    held: tokens::Held,
    accept: bool,
    probes: bool,
    // The class could not cover what the hub held at its last turn: no
    // new handshake begins until it can.
    short: bool,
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
        let charge = shared.budget.charge(Class::Control, super::HUB_BYTES)?;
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
            inbound_slots: Arc::new(tokio::sync::Semaphore::new(max / 2)),
            inbound_flights: 0,
            links: HashMap::new(),
            peers: HashMap::new(),
            ready: ReadyLinks::new(max),
            timers: timers::Timers::bounded(max),
            flights: HashMap::new(),
            pending: HashMap::new(),
            rooms: Rooms::default(),
            retry: BTreeSet::new(),
            out: VecDeque::new(),
            events: VecDeque::new(),
            admission: Default::default(),
            held: Default::default(),
            accept: false,
            probes: false,
            short: false,
        };
        Ok(Some(Self {
            socket,
            core,
            local,
            inbox: VecDeque::new(),
            jobs: HashMap::new(),
            jobs_room: Room::default(),
            _charge: charge,
            storage: Storage::default(),
            held_until: None,
        }))
    }
    pub(crate) fn family(&self) -> Family {
        self.core.limit.family
    }
    pub fn generation(&self) -> Generation {
        self.socket.generation()
    }
    pub(super) fn check_route(&self) -> Result<()> {
        self.core.shared.route.check()?;
        self.socket.socket.as_ref().map(|_| ()).ok_or(Error::Socket)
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
            self.jobs
                .retain(|addr, _| self.core.flights.contains_key(addr));
        }
    }
    pub fn allow_probes(&mut self, enabled: bool) {
        self.core.probes = enabled
    }
    pub(crate) fn wait_writable(&mut self, id: u64) {
        if let Some(link) = self.core.links.get_mut(&id) {
            link.blocked = true;
        }
    }
    pub(crate) fn discard(&self, bytes: usize) {
        self.core.shared.metrics.discard(bytes);
    }
    /// Our published endpoint changed. Tokens peers issued to the old
    /// one are no longer valid.
    #[cfg(test)]
    pub(super) fn grants(&self) -> usize {
        self.core.admission.grants()
    }
    /// Moves due output into the queue and lists, per queued datagram,
    /// its address and the link it names.
    #[cfg(test)]
    pub(super) fn queued(&mut self, env: &mut impl Env) -> Vec<(SocketAddr, Option<u64>)> {
        self.core.drain(env).unwrap();
        self.core.out.iter().map(|d| (d.to, d.link)).collect()
    }
    /// New Tokens this router holds for its next sessions.
    #[cfg(test)]
    pub(super) fn held(&self) -> usize {
        self.core.held.len()
    }
    pub(crate) fn address_changed(&mut self) {
        self.core.held.clear();
    }
    pub(crate) fn reject(&mut self, env: &impl Env, id: u64) {
        self.core.remove(id, Error::Full, env.now());
    }
    /// Ends every link for router shutdown: each peer is sent a
    /// Termination with reason "router shutdown" before this returns.
    pub async fn shutdown(&mut self, env: &impl Env) -> Result<()> {
        self.check_route()?;
        let now = env.now();
        let ids: Vec<u64> = self.core.links.keys().copied().collect();
        for id in ids {
            self.core.remove(id, Error::Shutdown, now);
        }
        while !self.core.out.is_empty() {
            let batch: Vec<_> = self
                .core
                .out
                .iter()
                .take(BATCH)
                .map(Datagram::outgoing)
                .collect();
            let n = self.socket.send(env, &batch).await?;
            self.core.out.drain(..n);
        }
        Ok(())
    }
    pub fn next_deadline(&self) -> Option<Instant> {
        self.core
            .timers
            .first()
            .map(|x| x.0)
            .into_iter()
            .chain(self.core.retry.first().map(|x| x.0))
            .chain(self.core.admission.next_expiry())
            .chain(self.held_until)
            .min()
    }

    /// Heap bytes the admission tables, held tokens and queues hold, and
    /// the room the link and flight maps keep past their entries. The
    /// entries are charged with each slot and flight.
    fn held_bytes(&self) -> usize {
        let payloads = self.inbox.iter().map(|(_, wire)| wire.len()).sum::<usize>()
            + self.core.out.iter().map(|d| d.bytes.len()).sum::<usize>();
        self.core.admission.bytes()
            + self.core.held.bytes()
            + self.inbox.capacity() * size_of::<Wire>()
            + self.core.out.capacity() * size_of::<Datagram>()
            + self.core.events.capacity() * size_of::<Event>()
            + payloads
            + self.spare_index_bytes()
    }

    // The room the maps keep once links and flights end, until a map using
    // a quarter or less of it shrinks.
    fn spare_index_bytes(&self) -> usize {
        let (core, rooms) = (&self.core, &self.core.rooms);
        rooms.links.spare::<(u64, Box<Link>)>(core.links.len())
            + rooms.peers.spare::<(RouterHash, u64)>(core.peers.len())
            + rooms
                .flights
                .spare::<(SocketAddr, Flight)>(core.flights.len())
            + rooms.pending.spare::<(u64, SocketAddr)>(core.pending.len())
            + self
                .jobs_room
                .spare::<(SocketAddr, establish::Job)>(self.jobs.len())
    }

    /// Forgets what expired, gives spare room back to the host, and
    /// settles the hub's charge to what it holds. While the class cannot
    /// cover it, no new handshake begins.
    fn upkeep(&mut self, env: &impl Env, now: Instant) {
        let core = &mut self.core;
        core.admission.expire(now);
        match establish::seconds(env) {
            Ok(sec) => {
                core.held.expire(sec);
                self.held_until = core
                    .held
                    .next_expiry()
                    .map(|until| now + Duration::from_secs(u64::from(until.saturating_sub(sec))));
            }
            Err(_) => self.held_until = None,
        }
        core.rooms.links.shrink(&mut core.links);
        core.rooms.peers.shrink(&mut core.peers);
        core.rooms.flights.shrink(&mut core.flights);
        core.rooms.pending.shrink(&mut core.pending);
        core.out.shrink();
        core.events.shrink();
        self.inbox.shrink();
        self.jobs_room.shrink(&mut self.jobs);
        let want = self.held_bytes();
        let budget = &self.core.shared.budget;
        self.core.short = self.storage.settle(budget, Class::Control, want).is_err();
    }

    pub fn id(&self, peer: RouterHash) -> Option<u64> {
        self.core.peers.get(&peer).copied()
    }
    pub fn link(&self, id: u64) -> Result<&Link> {
        self.check_route()?;
        self.core
            .links
            .get(&id)
            .map(Box::as_ref)
            .ok_or(Error::Handshake)
    }
    pub fn writable(&mut self, id: u64) -> Result<&mut Link> {
        self.check_route()?;
        let link = self.core.links.get_mut(&id).ok_or(Error::Handshake)?;
        self.core.ready.insert(&mut link.ready, id);
        Ok(link)
    }
    pub fn control(&mut self, env: &impl Env, id: u64, blocks: &[Block<'_>]) -> Result<()> {
        if self.core.out.len() >= BATCH {
            return Err(Error::Full);
        }
        let link = self.writable(id)?;
        let item = link.data.control(blocks, env.now())?;
        let wire = Datagram::of(link, id, link.remote(), link.seal(item)?);
        self.core.out.push_back(wire);
        Ok(())
    }
    pub fn probe(&mut self, to: SocketAddr, wire: Bytes) -> Result<()> {
        self.check_route()?;
        if self.core.out.len() >= BATCH {
            return Err(Error::Full);
        }
        if !(40..=self.core.limit.bytes()).contains(&wire.len())
            || Family::of(&to) != self.core.limit.family
            || to.port() == 0
        {
            return Err(Error::Address);
        }
        self.core.out.push_back(Datagram::handshake(to, wire));
        Ok(())
    }

    pub async fn flush(&mut self, env: &mut impl Env) -> Result<()> {
        self.check_route()?;
        loop {
            self.core.drain(env)?;
            self.jobs
                .retain(|addr, _| self.core.flights.contains_key(addr));
            if self.core.out.is_empty() {
                // An introduced dial's first datagram is produced by a
                // worker. An explicit flush includes that write, but never
                // waits for an inbound handshake or for a peer response.
                if let Some(deadline) = self
                    .core
                    .flights
                    .values()
                    .filter(|f| f._charge.1.inbound.is_none() && f.wire.is_empty())
                    .map(|f| f.deadline)
                    .min()
                {
                    tokio::select! {
                        (addr,result)=establish::completion(&mut self.jobs)=>self.complete(env,addr,result)?,
                        _=tokio::time::sleep(deadline.saturating_duration_since(env.now()))=>{}
                    }
                    continue;
                }
                return Ok(());
            }
            let batch: Vec<_> = self
                .core
                .out
                .iter()
                .take(BATCH)
                .map(Datagram::outgoing)
                .collect();
            let n = self.socket.send(env, &batch).await?;
            self.lower_oversized();
            self.core.out.drain(..n);
        }
    }

    /// A link whose datagram the OS refused as too large for its path
    /// runs at the minimum from then on.
    fn lower_oversized(&mut self) {
        let Some(at) = self.socket.take_oversized() else {
            return;
        };
        if let Some(id) = self.core.out.get(at).and_then(|d| d.link)
            && let Some(link) = self.core.links.get_mut(&id)
        {
            link.lower_to_minimum();
        }
    }

    /// The hub owns all partial transcripts, including work waiting for
    /// queue space. Cancelling this wait cannot consume a handshake result.
    pub async fn next(&mut self, env: &mut impl Env) -> Result<Event> {
        let mut turns = 0;
        loop {
            if turns == 8 {
                tokio::task::yield_now().await;
                turns = 0;
            }
            turns += 1;
            self.check_route()?;
            let now = env.now();
            self.core.admission.minter.rotate(env, now);
            self.upkeep(env, now);
            for _ in 0..4 {
                if !self.core.events.is_empty() {
                    break;
                }
                let Some((from, wire)) = self.inbox.pop_front() else {
                    break;
                };
                self.process(env, from, wire)?;
            }
            self.core.drain(env)?;
            self.jobs
                .retain(|addr, _| self.core.flights.contains_key(addr));
            let deadline = self.next_deadline();
            let wait = async {
                if let Some(due) = deadline {
                    tokio::time::sleep(due.saturating_duration_since(env.now())).await
                } else {
                    std::future::pending::<()>().await
                }
            };
            let batch: Vec<_> = self
                .core
                .out
                .iter()
                .take(BATCH)
                .map(Datagram::outgoing)
                .collect();
            let read = self.core.events.is_empty() && self.inbox.is_empty();
            let action = tokio::select! {
                biased;
                (addr, done) = establish::completion(&mut self.jobs), if self.core.events.is_empty() => {
                    self.complete(env, addr, done)?;
                    continue;
                }
                io = self.socket.drive(env, &batch, read), if read || !batch.is_empty() => match io {
                    Err(error @ (Error::Send | Error::Socket)) => {
                        while let Some(datagram) = self.core.out.pop_front() {
                            self.discard(datagram.bytes.len());
                        }
                        return Err(error);
                    }
                    other => other?,
                },
                _ = std::future::ready(()), if !read => {
                    if let Some(event) = self.core.event() { return Ok(event); }
                    continue;
                }
                _ = wait, if batch.len() < BATCH => continue,
            };
            let count = match action {
                Ready::Sent(sent) => {
                    self.lower_oversized();
                    self.core.out.drain(..sent);
                    if let Some(event) = self.core.event() {
                        return Ok(event);
                    }
                    continue;
                }
                Ready::Received(count) => count,
            };
            let (core, inbox, target) = (&mut self.core, &mut self.inbox, &self.local.target);
            self.socket.deliver(count, env.now(), |addr, wire, gates| {
                admit(core, inbox, target, env, addr, wire, gates)
            });
        }
    }
}

/// Chooses the meter for one received datagram and queues handshake
/// input for the hub, or None to drop it.
fn admit(
    core: &mut Core,
    inbox: &mut VecDeque<Wire>,
    target: &Target,
    env: &mut impl Env,
    addr: SocketAddr,
    wire: &mut [u8],
    gates: &Gates<'_>,
) -> Option<Gate> {
    let Ok(id) = packet::destination(wire, &target.intro) else {
        return None;
    };
    let now = env.now();
    // A datagram for an established session is recognised
    // first and only ever charged to the session meter.
    if core.links.contains_key(&id) {
        if !gates.open(Gate::Session) {
            return None;
        }
        let Ok(ms) = wall(env) else { return None };
        return core
            .input(id, addr, wire, now, ms, env)
            .then_some(Gate::Session);
    }
    // A source that proved its address spends its own lane,
    // so spoofed Token Requests cannot hold back a newcomer
    // with a token or a handshake already admitted. A flight
    // exists only for our own connection or for a request
    // whose token checked, and the identifier it is matched
    // on is never sent in the clear.
    let pending = core.flights.get(&addr).is_some_and(|f| match &f.state {
        Stage::Token(peer) | Stage::Created(peer, ..) => {
            packet::destination(wire, &peer.target.intro) == Ok(f.ids.local)
        }
        Stage::Working(_) | Stage::Ack(_) | Stage::Confirmed(..) => id == f.ids.local,
    });
    // A datagram that offers a token spends its prefix's share of token
    // checks before the token is checked, so tokens that fail cost each
    // prefix a bounded number of checks and never spend another prefix's
    // share or the token lane. One whose token does not check is then
    // metered as tokenless. A spoofer inside a prefix can spend its share,
    // so past the share, or for a prefix that cannot be counted, the check
    // draws on one allowance shared by all prefixes: a valid token is
    // still admitted, and one that fails there is dropped. Past that
    // allowance the datagram is dropped unchecked.
    let offered = (!pending && !core.flights.contains_key(&addr))
        .then(|| hs::offered_token(wire, target))
        .flatten();
    let lane = match offered {
        Some((ids, token)) => {
            let a = &mut core.admission;
            let own = match a.checks.take(addr.ip(), now) {
                tokens::Share::Allowed => true,
                tokens::Share::Spent | tokens::Share::Unrecorded => {
                    if !a.shared_checks.allow(now) {
                        return None;
                    }
                    false
                }
            };
            if a.issued(addr, ids, token, core.accept, now) {
                Gate::Token
            } else if own {
                Gate::Handshake
            } else {
                return None;
            }
        }
        None if pending => Gate::Token,
        None => Gate::Handshake,
    };
    // Tokenless input spends its prefix's share of the handshake lane, so
    // sources past their share are dropped before they are parsed or
    // charged, and cannot use up the lane for a prefix that sent nothing.
    // Only admitted datagrams are counted.
    let shared = matches!(lane, Gate::Handshake);
    if !gates.open(lane) || (shared && !core.admission.handshakes.room(addr.ip(), now)) {
        return None;
    }
    let fresh = !core.short
        && !core.flights.contains_key(&addr)
        && (core.accept || core.probes || core.admission.granted(addr, now))
        && ((core.probes
            && id >> 32 == u64::from(id as u32)
            && core.admission.probes.allow(addr, now))
            || hs::Initial::parse(wire, target).is_ok());
    if pending || fresh {
        if shared {
            core.admission.handshakes.allow(addr.ip(), now);
        }
        inbox.push_back((addr, Bytes::copy_from_slice(wire)));
        return Some(lane);
    }
    None
}

// IDs at or behind the cursor belong to the next round. Preserve the
// sorted circular order across batches, with one slot per ready link.
struct ReadyLinks {
    rounds: timers::Timers<u64>,
    cursor: (u64, u64),
}

impl ReadyLinks {
    fn new(limit: usize) -> Self {
        Self {
            rounds: timers::Timers::bounded(limit),
            cursor: (0, 0),
        }
    }

    fn insert(&mut self, slot: &mut Option<u32>, id: u64) {
        if slot.is_none() {
            let round = self.cursor.0 + u64::from(id <= self.cursor.1);
            self.rounds.set(slot, round, id);
        }
    }

    fn next(&mut self) -> Option<u64> {
        self.cursor = self.rounds.first()?;
        Some(self.cursor.1)
    }
}

#[cfg(test)]
fn next_ready(ready: &mut BTreeSet<u64>, last: &mut u64) -> Option<u64> {
    use std::ops::Bound::{Excluded, Unbounded};
    let id = *ready
        .range((Excluded(*last), Unbounded))
        .next()
        .or_else(|| ready.first())?;
    ready.remove(&id);
    *last = id;
    Some(id)
}

impl Core {
    fn event(&mut self) -> Option<Event> {
        // A later packet in the same receive batch may have closed a
        // link. Its owner must see Ended before trying to use it again.
        while let Some(event) = self.events.pop_front() {
            match event {
                Event::Connected { id, .. }
                | Event::Messages { id, .. }
                | Event::Control { id, .. }
                    if !self.links.contains_key(&id) =>
                {
                    continue;
                }
                _ => return Some(event),
            }
        }
        None
    }

    /// The peer is told with a Termination unless the link ended by its
    /// own "termination received" or the route is gone.
    fn remove(&mut self, id: u64, reason: Error, now: Instant) {
        if let Some(mut link) = self.links.remove(&id) {
            if let Some(code) = reason.termination()
                && self.shared.route.check().is_ok()
                && let Ok(item) = link.data.terminate(code, now)
                && let Ok(wire) = link.seal(item)
            {
                self.out
                    .push_back(Datagram::of(&link, id, link.remote(), wire));
            }
            self.peers.remove(&link.peer());
            self.ready.rounds.release(link.ready);
            self.timers.release(link.timer);
            self.events.push_back(Event::Ended { id, reason });
        }
    }
    fn input(
        &mut self,
        id: u64,
        from: SocketAddr,
        wire: &mut [u8],
        now: Instant,
        ms: u64,
        env: &mut impl Env,
    ) -> bool {
        let Some(link) = self.links.get_mut(&id) else {
            return false;
        };
        if link.remote() == from
            && link
                .confirmed
                .as_ref()
                .is_some_and(|(saved, _)| saved.as_ref() == wire)
        {
            link.data.confirmed(now);
            self.ready.insert(&mut link.ready, id);
            return true;
        }
        let Ok(msg) = link.rx.open(wire) else {
            return false;
        };
        if msg.dest != id {
            return false;
        }
        let Ok(data::Input { batch, ended }) =
            link.data
                .input(msg.number, msg.immediate, &msg.blocks, now, ms)
        else {
            return false;
        };
        link.confirmed = None;
        link.validate_path(env, from, &msg.blocks, now);
        link.idle = now + IDLE;
        if std::mem::take(&mut link.blocked) {
            self.events.push_back(Event::Writable { id });
        }
        self.ready.insert(&mut link.ready, id);
        if !batch.is_empty() {
            self.events.push_back(Event::Messages { id, batch });
        }
        self.controls(id, from, &msg.blocks, msg.payload, now, ms);
        if let Some(reason) = ended {
            self.remove(id, reason.into(), now);
        }
        true
    }
    fn controls(
        &mut self,
        id: u64,
        from: SocketAddr,
        blocks: &[Block<'_>],
        payload: &[u8],
        now: Instant,
        ms: u64,
    ) {
        let Some(link) = self.links.get_mut(&id) else {
            return;
        };
        let mut control = false;
        let mut echoed = false;
        for block in blocks {
            match *block {
                Block::Termination { reason, .. } => {
                    self.remove(id, Error::Closed(reason), now);
                    return;
                }
                Block::PathChallenge(bytes) if !echoed && self.out.len() < BATCH => {
                    echoed = true;
                    if let Ok(response) = link.data.control(&[Block::PathResponse(bytes)], now)
                        && let Ok(wire) = link.seal(response)
                    {
                        self.out.push_back(Datagram::of(link, id, from, wire));
                    }
                }
                Block::NewToken { expires, token } if from == link.remote() => {
                    self.held
                        .insert(link.peer(), from, token, expires, (ms / 1000) as u32);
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
        if control && from == link.remote() {
            self.events.push_back(Event::Control {
                id,
                payload: Bytes::copy_from_slice(payload),
            });
        }
    }
    fn drain(&mut self, env: &mut impl Env) -> Result<()> {
        let (now, ms) = (env.now(), wall(env)?);
        self.due_flights(now);
        while let Some(id) = self.timers.fire(now) {
            let Some(link) = self.links.get_mut(&id) else {
                continue;
            };
            if std::mem::take(&mut link.blocked) {
                self.events.push_back(Event::Writable { id });
            }
            self.ready.insert(&mut link.ready, id);
        }
        while self.out.len() < BATCH {
            let Some(id) = self.ready.next() else {
                break;
            };
            let link = self.links.get_mut(&id).ok_or(Error::Handshake)?;
            self.ready.rounds.release(link.ready.take());
            self.timers.cancel(link.timer);
            if now >= link.idle {
                self.remove(id, Error::Idle, now);
                continue;
            }
            if now >= link.token_at {
                // A random token, stored with the address it was issued to.
                let token = u64::from_be_bytes(random(env)).max(1);
                let expires = u32::try_from(ms / 1000)
                    .ok()
                    .and_then(|sec| sec.checked_add(establish::SESSION_TOKEN_TTL.as_secs() as u32))
                    .ok_or(Error::Expired)?;
                self.admission.sessions.insert(
                    link.remote(),
                    token,
                    now + establish::SESSION_TOKEN_TTL,
                    now,
                );
                link.token_at = now + REISSUE;
                let sent = link
                    .data
                    .control(&[Block::NewToken { expires, token }], now)
                    .map_err(Error::from)
                    .and_then(|item| link.seal(item));
                match sent {
                    Ok(wire) => {
                        self.out
                            .push_back(Datagram::of(link, id, link.remote(), wire));
                        self.ready.insert(&mut link.ready, id);
                    }
                    Err(error) => self.remove(id, error, now),
                }
                continue;
            }
            match link.challenge(now) {
                Ok(Some((to, wire))) => {
                    self.out.push_back(Datagram::of(link, id, to, wire));
                    self.ready.insert(&mut link.ready, id);
                    continue;
                }
                Ok(None) => {}
                Err(error) => {
                    self.remove(id, error, now);
                    continue;
                }
            }
            match link.data.output_with(now, ms, |bytes, priority| {
                let admitted = link.shared.transit.admit(now, bytes, priority);
                if !admitted {
                    link.shared.metrics.discard(bytes);
                }
                admitted
            }) {
                Ok(Some(item)) => match link.seal(item) {
                    Ok(wire) => {
                        self.out
                            .push_back(Datagram::of(link, id, link.remote(), wire));
                        self.ready.insert(&mut link.ready, id);
                    }
                    Err(reason) => self.remove(id, reason, now),
                },
                Ok(None) => {
                    let due = link
                        .data
                        .next_deadline()
                        .map_or(link.idle, |t| t.min(link.idle));
                    let due = link.path.as_ref().map_or(due, |p| due.min(p.next));
                    let due = due.min(link.token_at);
                    self.timers.set(&mut link.timer, due, id);
                }
                Err(e) => self.remove(id, e.into(), now),
            }
        }
        Ok(())
    }
}

#[test]
fn retained_udp_indices_fit_inside_the_control_reservation() {
    for max in [128, 4000] {
        let ready = ReadyLinks::new(max);
        let timers = timers::Timers::<Instant, u64>::new(max);
        let bytes = ready.rounds.heap_bytes() + timers.heap_bytes();
        let slots = (max * 8).div_ceil(7).next_power_of_two();
        let indices = slots * (size_of::<(u64, Box<Link>)>() + size_of::<(RouterHash, u64)>() + 2);
        eprintln!(
            "links={max} retained_indices={} link_bytes={}",
            bytes + indices,
            size_of::<Link>()
        );
        assert!(bytes + indices <= max * 256);
    }
}

#[test]
fn a_busy_session_cannot_take_the_next_sessions_turn() {
    let mut ready = BTreeSet::from([0, 1, 42, u64::MAX]);
    let mut last = u64::MAX;
    let mut slots = HashMap::new();
    let mut queue = ReadyLinks::new(4);
    queue.cursor.1 = last;
    for &id in &ready {
        queue.insert(slots.entry(id).or_default(), id);
    }
    for expected in [0, 1, 42, u64::MAX, 0, 1, 42, u64::MAX] {
        assert_eq!(next_ready(&mut ready, &mut last), Some(expected));
        assert_eq!(queue.next(), Some(expected));
        queue.rounds.release(slots.remove(&expected).unwrap());
        queue.insert(slots.entry(expected).or_default(), expected);
        assert!(ready.insert(expected));
    }
}

#[test]
fn ready_rounds_preserve_order_under_interleaved_wakes_and_removals() {
    let mut ready = BTreeSet::new();
    let mut last = 0;
    let mut slots = [None; 256];
    let mut queue = ReadyLinks::new(slots.len());
    let mut seed = 42u64;
    for _ in 0..65_536 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let id = (seed >> 32) & 255;
        match seed >> 61 {
            0 | 1 => {
                let next = next_ready(&mut ready, &mut last);
                assert_eq!(queue.next(), next);
                if let Some(id) = next {
                    queue.rounds.release(slots[id as usize].take());
                }
            }
            2 => {
                ready.remove(&id);
                queue.rounds.release(slots[id as usize].take());
            }
            _ => {
                ready.insert(id);
                queue.insert(&mut slots[id as usize], id);
            }
        }
    }
}

#[test]
#[ignore = "manual deadline index measurement"]
fn deadline_index_profile() {
    // Mirror Core's exact (deadline, session) index and rotating ready set.
    // The seeded trace cancels half the entries and fires every remaining
    // deadline, including simultaneous expirations.
    let origin = Instant::now();
    for (links, ordered) in [(128u64, true), (128, false), (4000, true), (4000, false)] {
        let mut timers = timers::Timers::new(links as usize);
        let mut slots = vec![None; links as usize];
        let mut reference = BTreeSet::new();
        let mut ready = BTreeSet::new();
        let mut queue = ReadyLinks::new(links as usize);
        let mut handles = vec![None; links as usize];
        let now = origin + Duration::from_secs(1);
        let mut cursor = 0;
        let mut actions = 0;
        let mut fired = 0;
        let start = Instant::now();
        for round in 0..(262_144 / links) {
            let due = |id: u64| {
                let slot = (id.wrapping_mul(31) + round) % 64;
                origin + Duration::from_millis(10 + slot)
            };
            for id in 0..links {
                if ordered {
                    assert!(reference.insert((due(id), id)));
                } else {
                    timers.set(&mut slots[id as usize], due(id), id);
                }
                actions += 1;
            }
            for id in (0..links).step_by(2) {
                if ordered {
                    assert!(reference.remove(&(due(id), id)));
                } else {
                    timers.cancel(slots[id as usize]);
                }
                actions += 1;
            }
            while let Some(id) = if ordered {
                reference.pop_first().map(|(_, id)| id)
            } else {
                timers.fire(now)
            } {
                if ordered {
                    assert!(ready.insert(id));
                } else {
                    queue.insert(&mut handles[id as usize], id);
                }
                actions += 1;
            }
            while let Some(id) = if ordered {
                next_ready(&mut ready, &mut cursor)
            } else {
                queue.next()
            } {
                if !ordered {
                    queue.rounds.release(handles[id as usize].take());
                }
                assert_eq!(id % 2, 1);
                fired += 1;
            }
        }
        let elapsed = start.elapsed();
        assert_eq!(actions, fired * 4);
        let index = if ordered { "ordered" } else { "slots" };
        eprintln!(
            "index={index} links={links} timer_operations={actions} ready_turns={fired} elapsed={elapsed:?}"
        );
        if !ordered {
            eprintln!(
                "slot_index_bytes={}",
                timers.heap_bytes() + queue.rounds.heap_bytes()
            );
        }
    }
}
