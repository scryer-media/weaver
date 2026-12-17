// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use std::collections::HashSet;

const SECOND: Duration = Duration::from_secs(1);
const TIMEOUT: Duration = Duration::from_secs(15);
const TOKEN_TTL: Duration = Duration::from_secs(30);

type Token = (u64, Instant, Option<(Ids, u64)>);

#[derive(Default)]
pub(super) struct Admission {
    tokens: HashMap<SocketAddr, Token>,
    expiry: VecDeque<(Instant, SocketAddr)>,
    seen: HashSet<[u8; 32]>,
    replay: VecDeque<(Instant, [u8; 32])>,
    rate: VecDeque<Instant>,
}

impl Admission {
    pub(super) fn granted(&self, from: SocketAddr, now: Instant) -> bool {
        self.tokens.get(&from).is_some_and(|(_, t, _)| *t > now)
    }
    pub(super) fn allow(&mut self, now: Instant) -> bool {
        while self.rate.front().is_some_and(|&t| t <= now) {
            self.rate.pop_front();
        }
        if self.rate.len() >= 16 {
            return false;
        }
        self.rate.push_back(now + SECOND);
        true
    }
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
        self.admission
            .tokens
            .retain(|_, (_, _, challenge)| challenge.is_none());
        let cancel: Vec<_> = self
            .flights
            .iter()
            .filter_map(|(&addr, f)| matches!(f.state, Stage::Confirmed(..)).then_some(addr))
            .collect();
        for addr in cancel {
            self.take(addr);
        }
    }
    fn capacity(
        &self,
        id: u64,
        addr: SocketAddr,
    ) -> Result<(Charge, tokio::sync::OwnedSemaphorePermit)> {
        if self.events.len() >= BATCH
            || self.links.len() + self.flights.len() >= self.max
            || self.flights.len() >= 32
            || self.links.contains_key(&id)
            || self.pending.contains_key(&id)
            || self.flights.contains_key(&addr)
        {
            return Err(Error::Full);
        }
        let slot = self
            .shared
            .udp_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Full)?;
        Ok((self.shared.budget.charge(Class::Control, 32 * 1024)?, slot))
    }
    fn schedule(&mut self, addr: SocketAddr, f: Flight) {
        self.retry.insert((f.due, addr));
        self.pending.insert(f.ids.local, addr);
        self.flights.insert(addr, f);
    }
    fn take(&mut self, addr: SocketAddr) -> Option<Flight> {
        let f = self.flights.remove(&addr)?;
        self.pending.remove(&f.ids.local);
        self.retry.remove(&(f.due, addr));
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
        if self.peers.contains_key(&link.peer()) {
            return Err(Error::Full);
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
            if a.tokens.get(&addr).is_some_and(|x| x.1 == t) {
                a.tokens.remove(&addr);
            }
        }
        if a.expiry.len() >= 512 {
            return Err(Error::Full);
        }
        a.tokens.insert(from, (token, now + TOKEN_TTL, challenge));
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
            .map_err(|_| Error::Route)?;
        route.take(result).map_err(|_| Error::Route)?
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
        let charge = self.core.capacity(ids.local, endpoint.addr)?;
        let now = env.now();
        let (state, wire) = if let Some((_, token)) = introduced {
            if token == 0 {
                return Err(Error::Handshake);
            }
            self.request(env, endpoint, ids, token).await?
        } else {
            let payload = encode(&[Block::DateTime(seconds(env)?), Block::Padding(&[0; 32])])?;
            let wire = hs::token_request(
                &endpoint.target,
                ids,
                u32::from_be_bytes(random(env)),
                &payload,
            )?;
            (Stage::Token(endpoint), wire)
        };
        self.core.schedule(
            endpoint.addr,
            Flight {
                ids,
                state,
                wire: vec![wire.into()],
                due: now,
                deadline: now + TIMEOUT,
                backoff: SECOND,
                _charge: charge,
            },
        );
        Ok(ids.local)
    }

    async fn request(
        &self,
        env: &mut impl Env,
        peer: Endpoint,
        ids: Ids,
        token: u64,
    ) -> Result<(Stage, Vec<u8>)> {
        let payload = encode(&[Block::DateTime(seconds(env)?), Block::Padding(&[])])?;
        let ephemeral = Zeroizing::new(random(env));
        let n = u32::from_be_bytes(random(env));
        self.worker(move || {
            let (state, wire) =
                hs::Initiator::request(&peer.target, ids, n, token, &ephemeral, &payload)?;
            if wire.len() > peer.limit.bytes() {
                return Err(Error::Packet);
            }
            Ok((Stage::Created(peer, Box::new(state), token), wire))
        })
        .await
    }

    fn make_link(
        &self,
        peer: Endpoint,
        ids: Ids,
        keys: hs::Secrets,
        opening: bool,
    ) -> Result<Link> {
        let shared = self.core.shared.clone();
        let data = data::Data::new(
            shared.budget.clone(),
            peer.limit.bytes(),
            u32::from(opening),
            0,
        )?;
        let charge = shared.budget.charge(Class::Links, 4096)?;
        Ok(Link {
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

    pub(super) async fn process(
        &mut self,
        env: &mut impl Env,
        addr: SocketAddr,
        wire: Bytes,
    ) -> Result<()> {
        let Some(f) = self.core.take(addr) else {
            let result = self.incoming(env, addr, wire).await;
            return if matches!(result, Err(Error::Route)) {
                result
            } else {
                Ok(())
            };
        };
        let id = f.ids.local;
        self.verifying = Some(id);
        if let Err(reason) = self.advance(env, addr, wire, f).await {
            self.core.events.push_back(Event::Ended { id, reason });
        }
        self.verifying = None;
        Ok(())
    }

    async fn advance(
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
        let sent = match f.state {
            Stage::Token(peer) => {
                let (token, _) = match hs::read_retry(&peer.target, ids, &wire, ms / 1000) {
                    Ok(reply) => reply,
                    Err(reason @ hs::Error::Rejected(_)) => return Err(reason.into()),
                    Err(_) => {
                        self.core.schedule(addr, f);
                        return Ok(());
                    }
                };
                let (state, packet) = self.request(env, peer, ids, token).await?;
                f.state = state;
                vec![packet.into()]
            }
            Stage::Created(peer, state, previous) => {
                if let Ok((token, _)) = hs::read_retry(&peer.target, ids, &wire, ms / 1000) {
                    f.state = Stage::Created(peer, state, previous);
                    if token != previous && self.core.admission.allow(now) {
                        let (state, packet) = self.request(env, peer, ids, token).await?;
                        f.state = state;
                        f.wire = vec![packet.into()];
                        f.due = now;
                        f.backoff = SECOND;
                    }
                    self.core.schedule(addr, f);
                    return Ok(());
                }
                let secret = self.local.secret.clone();
                let signed = self.local.signed.clone();
                let (keys, wires, observed) = self
                    .worker(move || {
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
                        let (keys, wires) =
                            created.confirm(&secret, &payload, peer.limit.bytes())?;
                        Ok((keys, wires, observed))
                    })
                    .await?;
                let mut link = self.make_link(peer, ids, keys, true)?;
                link.observed = observed;
                f.state = Stage::Ack(Box::new(link));
                wires.into_iter().map(Bytes::from).collect()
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
                self.core.controls(ids.local, &msg.blocks, msg.payload, now);
                if !batch.is_empty() {
                    self.core.events.push_back(Event::Messages {
                        id: ids.local,
                        batch,
                    });
                }
                return Ok(());
            }
            Stage::Confirmed(version, mut state) => {
                let fragment = wire.clone();
                let (state, result) = self
                    .worker(move || {
                        let result = state.push(&fragment);
                        Ok((state, result))
                    })
                    .await?;
                let confirmed = match result {
                    Ok(Some(done)) => done,
                    Ok(None) | Err(hs::Error::Header) => {
                        f.state = Stage::Confirmed(version, state);
                        self.core.schedule(addr, f);
                        return Ok(());
                    }
                    Err(e) => return Err(e.into()),
                };
                let route = self.core.limit;
                let (ri, mut peer, confirmed) = self
                    .worker(move || {
                        let first = packet::blocks(&confirmed.payload).map_err(packet_error)?[0];
                        let (ri, peer) =
                            record::bind(first, addr, route, confirmed.peer_static, ms)?;
                        Ok((ri, peer, confirmed))
                    })
                    .await?;
                if peer.target.hash == self.local.target.hash {
                    return Err(Error::Handshake);
                }
                peer.target.version = version;
                let mut link = self.make_link(peer, ids, confirmed.secrets, false)?;
                let blocks = packet::blocks(&confirmed.payload).map_err(packet_error)?;
                let batch = link.data.input(0, true, &blocks, now, ms)?;
                link.confirmed = Some(wire);
                link.slot = Some(f._charge.1);
                self.core.install(link, Some(ri))?;
                self.core
                    .controls(ids.local, &blocks[1..], &confirmed.payload, now);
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

    async fn incoming(&mut self, env: &mut impl Env, addr: SocketAddr, wire: Bytes) -> Result<()> {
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
            .copied()
            .filter(|x| x.1 > now);
        let token = cache
            .filter(|&(t, _, challenge)| {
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
            let challenge = Some((ids, initial.token()));
            let token = match cache {
                Some((t, _, previous)) if previous == challenge => t,
                Some(_) => return Ok(()),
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
        let charge = self.core.capacity(ids.local, addr)?;
        self.core.admission.remember(x, now)?;
        self.core.admission.tokens.remove(&addr);
        let secret = self.local.secret.clone();
        let ephemeral = Zeroizing::new(random(env));
        let (state, created) = self
            .worker(move || {
                let (reply, _) = initial.accept(&secret, token, u64::from(sec))?;
                Ok(reply.created(n, &ephemeral, &body)?)
            })
            .await?;
        self.core.schedule(
            addr,
            Flight {
                ids,
                state: Stage::Confirmed(version, Box::new(state)),
                wire: vec![created.into()],
                deadline: now + TIMEOUT,
                due: now,
                backoff: SECOND,
                _charge: charge,
            },
        );
        Ok(())
    }
}

fn seconds(env: &impl Env) -> Result<u32> {
    (wall(env)? / 1000).try_into().map_err(|_| Error::Expired)
}
