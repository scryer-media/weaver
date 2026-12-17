// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::{collections::HashSet, net::IpAddr, pin::Pin};

const SECOND: Duration = Duration::from_secs(1);
const TIMEOUT: Duration = Duration::from_secs(15);
const TOKEN_TTL: Duration = Duration::from_secs(30);

fn worker_error(error: tcp::Error) -> Error {
    match error {
        tcp::Error::Route => Error::Route,
        tcp::Error::Busy => Error::Full,
        tcp::Error::Budget(error) => Error::Budget(error),
        _ => Error::Worker,
    }
}

pub(super) enum Done {
    Send(Stage, Vec<Bytes>),
    Confirm(Endpoint, hs::Secrets, Vec<Vec<u8>>, Option<SocketAddr>),
    More(u8, Box<hs::Confirming>),
    Inbound(Box<(Verified, Endpoint, hs::Confirmed, Bytes)>),
}

type Waiting = Pin<Box<dyn Future<Output = Result<Done>> + Send>>;

// The queue reservation is Send but need not be Sync. Only the owner
// polls it through get_mut(), so this never acquires a lock.
pub(super) struct Job(std::sync::Mutex<Waiting>);

pub(super) async fn completion(jobs: &mut HashMap<SocketAddr, Job>) -> (SocketAddr, Result<Done>) {
    use std::task::Poll;
    poll_fn(|cx| {
        for (&addr, job) in jobs.iter_mut() {
            if let Poll::Ready(done) = job.0.get_mut().unwrap().as_mut().poll(cx) {
                return Poll::Ready((addr, done));
            }
        }
        Poll::Pending
    })
    .await
}

type Token = (u64, Instant, Option<(Ids, u64)>);

#[derive(Default)]
pub(super) struct Admission {
    tokens: HashMap<SocketAddr, VecDeque<Token>>,
    expiry: VecDeque<(Instant, SocketAddr)>,
    seen: HashSet<[u8; 32]>,
    replay: VecDeque<(Instant, [u8; 32])>,
    rate: Rate,
    challenges: Rate,
    retries: Rate,
    pub(super) probes: Rate,
}

#[derive(Default)]
pub(super) struct Rate(VecDeque<(Instant, IpAddr)>);

impl Admission {
    pub(super) fn granted(&self, from: SocketAddr, now: Instant) -> bool {
        self.tokens
            .get(&from)
            .is_some_and(|v| v.iter().any(|(_, t, _)| *t > now))
    }
}

impl Rate {
    pub(super) fn allow(&mut self, from: SocketAddr, now: Instant) -> bool {
        while self.0.front().is_some_and(|&(t, _)| t <= now) {
            self.0.pop_front();
        }
        if self.0.len() >= 16 || self.0.iter().filter(|(_, ip)| *ip == from.ip()).count() >= 4 {
            return false;
        }
        self.0.push_back((now + SECOND, from.ip()));
        true
    }
}

impl Admission {
    fn remember(&mut self, x: [u8; 32], now: Instant) -> Result<()> {
        while self.replay.front().is_some_and(|(t, _)| *t <= now) {
            let (_, key) = self.replay.pop_front().unwrap();
            self.seen.remove(&key);
        }
        if self.replay.len() >= 4096 || !self.seen.insert(x) {
            return Err(Error::Handshake);
        }
        self.replay.push_back((now + Duration::from_secs(242), x));
        Ok(())
    }
}

fn encode(blocks: &[Block<'_>]) -> Result<Vec<u8>> {
    packet::encode(blocks).map_err(packet_error)
}

impl Core {
    pub(super) fn close_listener(&mut self) {
        self.admission.tokens.retain(|_, entries| {
            entries.retain(|(_, _, challenge)| challenge.is_none());
            !entries.is_empty()
        });
        let cancel: Vec<_> = self
            .flights
            .iter()
            .filter_map(|(&addr, f)| f._charge.1.inbound.is_some().then_some(addr))
            .collect();
        for addr in cancel {
            self.take(addr);
        }
    }
    fn capacity(&self, id: u64, addr: SocketAddr, inbound: bool) -> Result<(Charge, Slot)> {
        if self.events.len() >= BATCH
            || self.links.len() + self.flights.len() >= self.max
            || self.flights.len() >= 32
            || (inbound && self.inbound_flights >= 16)
            || self.links.contains_key(&id)
            || self.pending.contains_key(&id)
            || self.flights.contains_key(&addr)
        {
            return Err(Error::Full);
        }
        let inbound = if inbound {
            Some((
                self.shared
                    .udp_inbound
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| Error::Full)?,
                self.inbound_slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| Error::Full)?,
            ))
        } else {
            None
        };
        let total = self
            .shared
            .udp_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Full)?;
        let slot = Slot {
            _total: total,
            inbound,
        };
        Ok((self.shared.budget.handshake(32 * 1024,slot.inbound.is_some())?, slot))
    }
    fn schedule(&mut self, addr: SocketAddr, f: Flight) {
        self.inbound_flights += usize::from(f._charge.1.inbound.is_some());
        self.retry.insert((f.wakeup(), addr));
        self.pending.insert(f.ids.local, addr);
        self.flights.insert(addr, f);
    }
    fn take(&mut self, addr: SocketAddr) -> Option<Flight> {
        let f = self.flights.remove(&addr)?;
        self.inbound_flights -= usize::from(f._charge.1.inbound.is_some());
        self.pending.remove(&f.ids.local);
        self.retry.remove(&(f.wakeup(), addr));
        Some(f)
    }
    pub(super) fn due_flights(&mut self, now: Instant) {
        while let Some(&(when, addr)) = self.retry.first() {
            if when > now || self.out.len() >= BATCH {
                break;
            }
            let mut f = self.take(addr).unwrap();
            if f.deadline <= now {
                self.events.push_back(Event::Ended {
                    id: f.ids.local,
                    reason: Error::Expired,
                });
                continue;
            }
            if f.backoff > SECOND {
                self.shared.metrics.resend(f.wire.len());
            }
            self.out.extend(f.wire.iter().cloned().map(|w| (addr, w)));
            f.due = (now + f.backoff).min(f.deadline);
            f.backoff *= 2;
            self.schedule(addr, f);
        }
    }
    fn install(&mut self, mut link: Link, inbound: Option<Verified>) -> Result<()> {
        let id = link.ids.local;
        if let Some(old) = self.peers.get(&link.peer()).copied() {
            // Only an authenticated new inbound session can replace a
            // previous endpoint for this hash.
            if inbound.is_none() {
                return Err(Error::Full);
            }
            self.remove(old, Error::Replaced);
        }
        link.live = Some(self.shared.metrics.udp.open());
        self.peers.insert(link.peer(), id);
        self.links.insert(id, link);
        self.ready.insert(id);
        self.events.push_back(Event::Connected { id, inbound });
        Ok(())
    }
}

impl Hub {
    pub fn grant(&mut self, env: &impl Env, from: SocketAddr, token: u64) -> Result<()> {
        self.reserve(env, from, token, None)
    }
    fn reserve(
        &mut self,
        env: &impl Env,
        from: SocketAddr,
        token: u64,
        challenge: Option<(Ids, u64)>,
    ) -> Result<()> {
        self.check_route()?;
        if token == 0 || from.port() == 0 || Family::of(&from) != self.core.limit.family {
            return Err(Error::Address);
        }
        let now = env.now();
        let a = &mut self.core.admission;
        while a.expiry.front().is_some_and(|(t, _)| *t <= now) {
            let (t, addr) = a.expiry.pop_front().unwrap();
            if let Some(entries) = a.tokens.get_mut(&addr) {
                entries.retain(|x| x.1 > t);
                if entries.is_empty() {
                    a.tokens.remove(&addr);
                }
            }
        }
        if a.expiry.len() >= 512 {
            return Err(Error::Full);
        }
        let entries = a.tokens.entry(from).or_default();
        if challenge.is_none() {
            entries.retain(|x| x.2.is_some());
        }
        if entries.len() == 4 {
            let old = entries
                .iter()
                .position(|x| x.2.is_some())
                .ok_or(Error::Full)?;
            entries.remove(old);
        }
        entries.push_back((token, now + TOKEN_TTL, challenge));
        a.expiry.push_back((now + TOKEN_TTL, from));
        Ok(())
    }

    pub(in crate::udp) async fn worker<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let route = &self.core.shared.route;
        let result = route
            .guard(
                self.local
                    .workers
                    .run(route.generation, 32768, move || Ok(work())),
            )
            .await
            .map_err(worker_error)?;
        route.take(result).map_err(worker_error)?
    }

    pub async fn connect(
        &mut self,
        env: &mut impl Env,
        peer: &Verified,
        introduced: Option<(SocketAddr, u64)>,
    ) -> Result<u64> {
        self.core.shared.route.check().map_err(|_| Error::Route)?;
        let endpoint = record::endpoint(peer, self.core.limit, introduced.map(|x| x.0))?;
        if self.local.target.hash == endpoint.target.hash || self.id(peer.hash()).is_some() {
            return Err(Error::Address);
        }
        let ids = Ids {
            local: u64::from_be_bytes(random(env)),
            remote: u64::from_be_bytes(random(env)),
        };
        let charge = self.core.capacity(ids.local, endpoint.addr, false)?;
        let now = env.now();
        let mut flight = Flight {
            ids,
            state: Stage::Working(VecDeque::new()),
            wire: Vec::new(),
            due: now,
            deadline: now + TIMEOUT,
            backoff: SECOND,
            _charge: charge,
        };
        if let Some((_, token)) = introduced {
            if token == 0 {
                return Err(Error::Handshake);
            }
            self.submit(
                endpoint.addr,
                flight,
                Self::request(env, endpoint, ids, token)?,
            );
        } else {
            let payload = encode(&[Block::DateTime(seconds(env)?), Block::Padding(&[0; 32])])?;
            let wire = hs::token_request(
                &endpoint.target,
                ids,
                u32::from_be_bytes(random(env)),
                &payload,
            )?;
            flight.state = Stage::Token(endpoint);
            flight.wire.push(wire.into());
            self.core.schedule(endpoint.addr, flight);
        }
        Ok(ids.local)
    }

    fn request<E: Env>(
        env: &mut E,
        peer: Endpoint,
        ids: Ids,
        token: u64,
    ) -> Result<impl FnOnce() -> Result<Done> + Send + 'static + use<E>> {
        let payload = encode(&[Block::DateTime(seconds(env)?), Block::Padding(&[])])?;
        let ephemeral = Zeroizing::new(random(env));
        let n = u32::from_be_bytes(random(env));
        Ok(move || {
            let (state, wire) =
                hs::Initiator::request(&peer.target, ids, n, token, &ephemeral, &payload)?;
            if wire.len() > peer.limit.bytes() {
                return Err(Error::Packet);
            }
            Ok(Done::Send(
                Stage::Created(peer, Box::new(state), token),
                vec![wire.into()],
            ))
        })
    }

    fn make_link(
        &self,
        peer: Endpoint,
        ids: Ids,
        keys: hs::Secrets,
        opening: bool,
        now: Instant,
    ) -> Result<Link> {
        let shared = self.core.shared.clone();
        let mut data = data::Data::new(
            shared.budget.clone(),
            peer.limit.bytes(),
            u32::from(opening),
            0,
        )?;
        data.bind(&shared.udp_fragments);
        let charge = shared.budget.charge(Class::Links, 4096)?;
        Ok(Link {
            idle: now + IDLE,
            path: None,
            slot: None,
            live: None,
            shared,
            ids,
            endpoint: peer,
            tx: packet::Data::new(&peer.target.intro, &keys.send_header, &keys.send_key)
                .map_err(packet_error)?,
            rx: packet::Data::new(&self.local.target.intro, &keys.recv_header, &keys.recv_key)
                .map_err(packet_error)?,
            data,
            observed: None,
            confirmed: None,
            due: None,
            _charge: charge,
        })
    }

    pub(super) fn process(
        &mut self,
        env: &mut impl Env,
        addr: SocketAddr,
        wire: Bytes,
    ) -> Result<()> {
        let Some(f) = self.core.take(addr) else {
            let result = self.incoming(env, addr, wire);
            return if matches!(result, Err(Error::Route)) {
                result
            } else {
                Ok(())
            };
        };
        let id = f.ids.local;
        if let Err(reason) = self.advance(env, addr, wire, f) {
            self.core.events.push_back(Event::Ended { id, reason });
        }
        Ok(())
    }

    fn advance(
        &mut self,
        env: &mut impl Env,
        addr: SocketAddr,
        wire: Bytes,
        mut f: Flight,
    ) -> Result<()> {
        let now = env.now();
        if now >= f.deadline {
            return Err(Error::Expired);
        }
        let ms = wall(env)?;
        let ids = f.ids;
        match std::mem::replace(&mut f.state, Stage::Working(VecDeque::new())) {
            Stage::Working(mut buffered) => {
                if buffered.len() < 15 {
                    buffered.push_back(wire);
                }
                f.state = Stage::Working(buffered);
                self.core.schedule(addr, f);
            }
            Stage::Token(peer) => {
                let (token, _) = match hs::read_retry(&peer.target, ids, &wire, ms / 1000) {
                    Ok(reply) => reply,
                    Err(reason @ hs::Error::Rejected(_)) => return Err(reason.into()),
                    Err(_) => {
                        f.state = Stage::Token(peer);
                        self.core.schedule(addr, f);
                        return Ok(());
                    }
                };
                self.submit(addr, f, Self::request(env, peer, ids, token)?);
            }
            Stage::Created(peer, state, previous) => {
                if let Ok((token, _)) = hs::read_retry(&peer.target, ids, &wire, ms / 1000) {
                    if token != previous && self.core.admission.retries.allow(addr, now) {
                        self.submit(addr, f, Self::request(env, peer, ids, token)?);
                    } else {
                        f.state = Stage::Created(peer, state, previous);
                        self.core.schedule(addr, f);
                    }
                    return Ok(());
                }
                let secret = self.local.secret.clone();
                let signed = self.local.signed.clone();
                self.submit(addr, f, move || {
                    let (created, body) = state.created(&wire, ms / 1000)?;
                    let observed = packet::blocks(&body)
                        .map_err(packet_error)?
                        .iter()
                        .find_map(|b| match b {
                            Block::Address(a) => Some(*a),
                            _ => None,
                        });
                    let payload = encode(&[Block::RouterInfo {
                        flags: 0,
                        fragment: 1,
                        data: &signed,
                    }])?;
                    let (keys, wires) = created.confirm(&secret, &payload, peer.limit.bytes())?;
                    Ok(Done::Confirm(peer, keys, wires, observed))
                });
            }
            Stage::Ack(mut link) => {
                let mut packet = wire.to_vec();
                let Ok(msg) = link.rx.open(&mut packet) else {
                    f.state = Stage::Ack(link);
                    self.core.schedule(addr, f);
                    return Ok(());
                };
                if msg.dest != ids.local {
                    return Err(Error::Packet);
                }
                let batch = link
                    .data
                    .input(msg.number, msg.immediate, &msg.blocks, now, ms)?;
                for block in &msg.blocks {
                    if let Block::Termination { reason, .. } = *block {
                        return Err(Error::Closed(reason));
                    }
                }
                link.slot = Some(f._charge.1);
                self.core.install(*link, None)?;
                self.core
                    .controls(ids.local, addr, &msg.blocks, msg.payload, now);
                if !batch.is_empty() {
                    self.core.events.push_back(Event::Messages {
                        id: ids.local,
                        batch,
                    });
                }
            }
            Stage::Confirmed(version, mut state) => {
                let route = self.core.limit;
                self.submit(addr, f, move || {
                    let confirmed = match state.push(&wire) {
                        Ok(Some(done)) => done,
                        Ok(None) | Err(hs::Error::Header) => return Ok(Done::More(version, state)),
                        Err(e) => return Err(e.into()),
                    };
                    let blocks = packet::blocks(&confirmed.payload).map_err(packet_error)?;
                    let first = *blocks.first().ok_or(Error::Packet)?;
                    let (ri, mut peer) =
                        record::bind(first, addr, route, confirmed.peer_static, ms)?;
                    peer.target.version = version;
                    Ok(Done::Inbound(Box::new((ri, peer, confirmed, wire))))
                });
            }
        }
        Ok(())
    }

    fn submit(
        &mut self,
        addr: SocketAddr,
        f: Flight,
        work: impl FnOnce() -> Result<Done> + Send + 'static,
    ) {
        let workers = self.local.workers.clone();
        let shared = self.core.shared.clone();
        let wait: Waiting = Box::pin(async move {
            let route = &shared.route;
            let done = route
                .guard(workers.run_wait(route.generation, 32768, move || Ok(work())))
                .await
                .map_err(worker_error)?;
            route.take(done).map_err(worker_error)?
        });
        self.jobs.insert(addr, Job(std::sync::Mutex::new(wait)));
        self.core.schedule(addr, f);
    }

    pub(super) fn complete(
        &mut self,
        env: &impl Env,
        addr: SocketAddr,
        result: Result<Done>,
    ) -> Result<()> {
        self.jobs.remove(&addr);
        self.check_route()?;
        let Some(f) = self.core.take(addr) else {
            return Ok(());
        };
        let id = f.ids.local;
        if let Err(reason) = self.finish(env, addr, f, result) {
            self.core.events.push_back(Event::Ended { id, reason });
        }
        Ok(())
    }

    fn finish(
        &mut self,
        env: &impl Env,
        addr: SocketAddr,
        mut f: Flight,
        result: Result<Done>,
    ) -> Result<()> {
        let now = env.now();
        if now >= f.deadline {
            return Err(Error::Expired);
        }
        let ids = f.ids;
        let Stage::Working(buffered) = f.state else {
            return Err(Error::Handshake);
        };
        let sent = match result? {
            Done::More(version, state) => {
                f.state = Stage::Confirmed(version, state);
                for packet in buffered.into_iter().rev() {
                    self.inbox.push_front((addr, packet));
                }
                self.core.schedule(addr, f);
                return Ok(());
            }
            Done::Send(state, bytes) => {
                f.state = state;
                bytes
            }
            Done::Confirm(peer, keys, wires, observed) => {
                let mut link = self.make_link(peer, ids, keys, true, now)?;
                link.observed = observed;
                f.state = Stage::Ack(Box::new(link));
                wires.into_iter().map(Bytes::from).collect()
            }
            Done::Inbound(payload) => {
                let (ri, peer, confirmed, wire) = *payload;
                if peer.target.hash == self.local.target.hash {
                    return Err(Error::Handshake);
                }
                let mut link = self.make_link(peer, ids, confirmed.secrets, false, now)?;
                let blocks = packet::blocks(&confirmed.payload).map_err(packet_error)?;
                let batch = link.data.input(0, true, &blocks, now, wall(env)?)?;
                link.confirmed = Some(wire);
                link.slot = Some(f._charge.1);
                self.core.install(link, Some(ri))?;
                self.core
                    .controls(ids.local, addr, &blocks[1..], &confirmed.payload, now);
                if !batch.is_empty() {
                    self.core.events.push_back(Event::Messages {
                        id: ids.local,
                        batch,
                    });
                }
                return Ok(());
            }
        };
        f.wire = sent;
        f.due = now;
        f.backoff = SECOND;
        self.core.schedule(addr, f);
        Ok(())
    }

    fn incoming(&mut self, env: &mut impl Env, addr: SocketAddr, wire: Bytes) -> Result<()> {
        let now = env.now();
        let sec = seconds(env)?;
        let Ok(initial) = hs::Initial::parse(&wire, &self.local.target) else {
            if self.core.probes {
                self.core
                    .events
                    .push_back(Event::Probe { from: addr, wire });
            }
            return Ok(());
        };
        let ids = initial.ids();
        let version = initial.version();
        let cache = self
            .core
            .admission
            .tokens
            .get(&addr)
            .into_iter()
            .flatten()
            .copied()
            .filter(|x| x.1 > now);
        let token = cache
            .clone()
            .find(|&(t, _, challenge)| {
                t == initial.token() && challenge.is_none_or(|(expected, _)| ids == expected)
            })
            .map(|x| x.0);
        let n = u32::from_be_bytes(random(env));
        let body = encode(&[Block::DateTime(sec), Block::Address(addr)])?;
        let (Some(x), Some(token)) = (initial.ephemeral(), token) else {
            if !self.core.accept {
                return Ok(());
            }
            if initial.ephemeral().is_none() {
                initial.token_request(u64::from(sec))?;
            }
            if !self.core.admission.challenges.allow(addr, now) {
                return Err(Error::Full);
            }
            let challenge = Some((ids, initial.token()));
            let token = match cache.into_iter().find(|x| x.2 == challenge) {
                Some((t, _, _)) => t,
                None => {
                    let t = u64::from_be_bytes(random(env));
                    self.reserve(env, addr, t, challenge)?;
                    t
                }
            };
            let retry = initial.retry(n, token, &body)?;
            self.probe(addr, retry.into())?;
            return Ok(());
        };
        let charge = self.core.capacity(ids.local, addr, true)?;
        if !self.core.admission.rate.allow(addr, now) {
            return Err(Error::Full);
        }
        self.core.admission.remember(x, now)?;
        if let Some(tokens) = self.core.admission.tokens.get_mut(&addr) {
            tokens.retain(|entry| entry.0 != token);
        }
        let secret = self.local.secret.clone();
        let ephemeral = Zeroizing::new(random(env));
        self.submit(
            addr,
            Flight {
                ids,
                state: Stage::Working(VecDeque::new()),
                wire: Vec::new(),
                deadline: now + TIMEOUT,
                due: now,
                backoff: SECOND,
                _charge: charge,
            },
            move || {
                let (reply, _) = initial.accept(&secret, token, u64::from(sec))?;
                let (state, created) = reply.created(n, &ephemeral, &body)?;
                Ok(Done::Send(
                    Stage::Confirmed(version, Box::new(state)),
                    vec![created.into()],
                ))
            },
        );
        Ok(())
    }
}

fn seconds(env: &impl Env) -> Result<u32> {
    (wall(env)? / 1000).try_into().map_err(|_| Error::Expired)
}
