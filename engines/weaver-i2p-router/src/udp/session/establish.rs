// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;
use crate::budget::{Shrink, table_bytes};
use aws_lc_rs::hmac;
use std::{collections::HashSet, net::IpAddr, pin::Pin};

const SECOND: Duration = Duration::from_secs(1);
const TIMEOUT: Duration = Duration::from_secs(15);
const TOKEN_TTL: Duration = Duration::from_secs(30);
const PER_SECOND: usize = 16;
const PER_IP: usize = 4;
const FRESH_IPS: usize = 4;
const PREFIX_SLOTS: usize = 2;
const REPLAY_SECONDS: usize = 242;
const REPLAY_CAP: usize = 4096;
// The timestamp admits up to 120 seconds of skew in either direction.
// Each sliding second contributes at most 16 keys, so all 3,872 fit,
// with no eviction of an unexpired key even at continuous saturation.
const _: () = assert!(PER_SECOND * REPLAY_SECONDS <= REPLAY_CAP);

fn worker_error(error: tcp::Error) -> Error {
    match error {
        tcp::Error::Route(fault) => Error::Route(fault),
        tcp::Error::Busy => Error::Full,
        tcp::Error::Budget(error) => Error::Budget(error),
        tcp::Error::Limits
        | tcp::Error::Address
        | tcp::Error::Signature
        | tcp::Error::Identity
        | tcp::Error::Network
        | tcp::Error::Date
        | tcp::Error::Replay
        | tcp::Error::EarlyData
        | tcp::Error::Worker
        | tcp::Error::Closed
        | tcp::Error::Expired
        | tcp::Error::Io(_)
        | tcp::Error::Handshake(_)
        | tcp::Error::Frame(_) => Error::Worker,
    }
}

pub(super) enum Done {
    Send(Stage, Vec<Bytes>),
    /// Back to `Stage` with nothing sent and the resend timer unchanged.
    Wait(Stage),
    /// The link's keys, the Session Confirmed datagrams, the address the
    /// peer saw, and a New Token the peer gave in Session Created.
    Confirm(
        Endpoint,
        hs::Secrets,
        Vec<Vec<u8>>,
        Option<SocketAddr>,
        Option<(u32, u64)>,
    ),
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

/// Tokens granted for expected relay and peer test connections.
const GRANTS: usize = 512;
/// New Tokens issued to linked peers for their next session.
pub(super) const SESSION_TOKENS: usize = 1024;
/// How long a New Token is accepted.
pub(super) const SESSION_TOKEN_TTL: Duration = Duration::from_secs(52 * 60);

// The smallest request answered with a Retry, as `incoming` checks it.
const _: () = assert!(tokens::SMALLEST_RETRY == 48 + 7 + 9);

pub(super) struct Admission {
    // A token granted for one expected relay or peer test connection.
    grants: tokens::Issued,
    pub(super) sessions: tokens::Issued,
    seen: HashSet<[u8; 32]>,
    replay: VecDeque<(Instant, [u8; 32])>,
    rate: Rate,
    challenges: Rate,
    shares: Shares,
    retries: Rate,
    pub(super) probes: Rate,
    pub(super) minter: tokens::Minter,
    prefixes: tokens::Retries,
    pub(super) checks: tokens::TokenChecks,
    pub(super) shared_checks: tokens::SharedTokenChecks,
    pub(super) handshakes: tokens::Handshakes,
}

impl Default for Admission {
    fn default() -> Self {
        Self {
            grants: tokens::Issued::new(GRANTS),
            sessions: tokens::Issued::new(SESSION_TOKENS),
            seen: HashSet::default(),
            replay: VecDeque::default(),
            rate: Rate::default(),
            challenges: Rate::default(),
            shares: Shares::default(),
            retries: Rate::default(),
            probes: Rate::default(),
            minter: tokens::Minter::default(),
            prefixes: tokens::Retries::default(),
            checks: tokens::TokenChecks::default(),
            shared_checks: tokens::SharedTokenChecks::default(),
            handshakes: tokens::Handshakes::default(),
        }
    }
}

#[derive(Default)]
pub(super) struct Rate(VecDeque<(Instant, IpAddr)>);

// The last two key-agreement slots for Retry-token Session Requests are
// independent, one use per sliding second. Rotate the assignment so a
// fixed set of early arrivals cannot reliably claim both. Ports and IPv6
// interface IDs cannot pick a slot.
#[derive(Default)]
struct Shares {
    key: Option<(Instant, hmac::Key)>,
    until: [Option<Instant>; PREFIX_SLOTS],
}

impl Shares {
    fn claim(&mut self, env: &mut impl Env, ip: IpAddr, now: Instant) -> bool {
        if self.key.as_ref().is_none_or(|(end, _)| *end <= now) {
            let secret = Zeroizing::new(random::<32>(env));
            self.key = Some((now + SECOND, hmac::Key::new(hmac::HMAC_SHA256, &*secret)));
        }
        let (_, key) = self.key.as_ref().unwrap();
        let tag = match ip {
            IpAddr::V4(v4) => hmac::sign(key, &v4.octets()[..3]),
            IpAddr::V6(v6) => hmac::sign(key, &v6.octets()[..8]),
        };
        let slot = &mut self.until[usize::from(tag.as_ref()[0]) % PREFIX_SLOTS];
        if slot.is_some_and(|until| until > now) {
            return false;
        }
        *slot = Some(now + SECOND);
        true
    }
}

impl Admission {
    /// Endpoints holding a granted token. Retry tokens are never stored.
    #[cfg(test)]
    pub(super) fn grants(&self) -> usize {
        self.grants.len()
    }
    pub(super) fn granted(&self, from: SocketAddr, now: Instant) -> bool {
        self.grants.live(from, now)
    }
}

impl Rate {
    fn bytes(&self) -> usize {
        self.0.capacity() * size_of::<(Instant, IpAddr)>()
    }

    fn expire(&mut self, now: Instant) {
        while self.0.front().is_some_and(|&(t, _)| t <= now) {
            self.0.pop_front();
        }
        self.0.shrink();
    }

    fn next_expiry(&self) -> Option<Instant> {
        self.0.front().map(|&(t, _)| t)
    }

    pub(super) fn allow(&mut self, from: SocketAddr, now: Instant) -> bool {
        self.admit(from, now, |_, _, _| true)
    }

    fn admit(
        &mut self,
        from: SocketAddr,
        now: Instant,
        eligible: impl FnOnce(IpAddr, usize, usize) -> bool,
    ) -> bool {
        while self.0.front().is_some_and(|&(t, _)| t <= now) {
            self.0.pop_front();
        }
        if self.0.len() >= PER_SECOND {
            return false;
        }
        let ip = from.ip().to_canonical();
        let used = self.0.iter().filter(|(_, seen)| *seen == ip).count();
        if used >= PER_IP || !eligible(ip, used, self.0.len()) {
            return false;
        }
        self.0.push_back((now + SECOND, ip));
        true
    }
}

impl Admission {
    /// Whether `token` from `from` is one this router issued and would
    /// accept now: a grant at any time, a New Token or an unspent Retry
    /// token only while accepting. MACs and lookups; nothing is recorded.
    pub(super) fn issued(
        &mut self,
        from: SocketAddr,
        ids: Ids,
        token: u64,
        accept: bool,
        now: Instant,
    ) -> bool {
        self.grants.matches(from, token, now)
            || (accept
                && (self.sessions.matches(from, token, now)
                    || self.minter.check(from, ids, token, now).is_some()))
    }

    fn challenge(&mut self, env: &mut impl Env, from: SocketAddr, now: Instant) -> bool {
        self.challenges.admit(from, now, |ip, used, total| {
            if total >= PER_SECOND - FRESH_IPS && used != 0 {
                return false;
            }
            total < PER_SECOND - PREFIX_SLOTS || self.shares.claim(env, ip, now)
        })
    }

    fn forget_replays(&mut self, now: Instant) {
        while self.replay.front().is_some_and(|(t, _)| *t <= now) {
            let (_, key) = self.replay.pop_front().unwrap();
            self.seen.remove(&key);
        }
    }

    /// Heap bytes the tables and queues hold.
    pub(super) fn bytes(&self) -> usize {
        self.grants.bytes()
            + self.sessions.bytes()
            + table_bytes::<[u8; 32]>(self.seen.capacity())
            + self.replay.capacity() * size_of::<(Instant, [u8; 32])>()
            + [&self.rate, &self.challenges, &self.retries, &self.probes]
                .into_iter()
                .map(Rate::bytes)
                .sum::<usize>()
            + self.minter.bytes()
            + self.prefixes.bytes()
            + self.checks.bytes()
            + self.handshakes.bytes()
    }

    /// Forgets what expired by `now` and gives back spare room.
    pub(super) fn expire(&mut self, now: Instant) {
        self.grants.expire(now);
        self.sessions.expire(now);
        self.forget_replays(now);
        self.seen.shrink();
        self.replay.shrink();
        for rate in [
            &mut self.rate,
            &mut self.challenges,
            &mut self.retries,
            &mut self.probes,
        ] {
            rate.expire(now);
        }
        self.minter.expire(now);
        self.prefixes.expire(now);
        self.checks.expire(now);
        self.handshakes.expire(now);
    }

    /// When something held next expires.
    pub(super) fn next_expiry(&self) -> Option<Instant> {
        [
            self.grants.next_expiry(),
            self.sessions.next_expiry(),
            self.replay.front().map(|&(t, _)| t),
            self.rate.next_expiry(),
            self.challenges.next_expiry(),
            self.retries.next_expiry(),
            self.probes.next_expiry(),
            self.minter.next_release(),
            self.prefixes.next_expiry(),
            self.checks.next_expiry(),
            self.handshakes.next_expiry(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    fn remember(&mut self, from: SocketAddr, x: [u8; 32], now: Instant) -> Result<()> {
        if !self.rate.allow(from, now) {
            return Err(Error::Full);
        }
        self.forget_replays(now);
        if self.replay.len() >= REPLAY_CAP || !self.seen.insert(x) {
            return Err(Error::Handshake);
        }
        self.replay
            .push_back((now + Duration::from_secs(REPLAY_SECONDS as u64), x));
        Ok(())
    }
}

/// Which issued token admitted a Session Request.
#[derive(Clone, Copy)]
enum Used {
    Grant,
    Session,
    /// A Retry token, with the bucket it was minted in.
    Retry(u32),
}

fn encode(blocks: &[Block<'_>]) -> Result<Vec<u8>> {
    packet::encode(blocks).map_err(packet_error)
}

impl Core {
    pub(super) fn close_listener(&mut self) {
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
        if self.short
            || self.events.len() >= BATCH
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
            _index: self
                .shared
                .budget
                .charge(Class::Control, super::LINK_INDEX_BYTES)?,
            inbound,
        };
        Ok((self.shared.budget.handshake(32 * 1024)?, slot))
    }
    fn schedule(&mut self, addr: SocketAddr, f: Flight) {
        self.inbound_flights += usize::from(f._charge.1.inbound.is_some());
        self.retry.insert((f.wakeup(), addr));
        self.pending.insert(f.ids.local, addr);
        self.rooms.pending.grown(&self.pending);
        self.flights.insert(addr, f);
        self.rooms.flights.grown(&self.flights);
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
                self.shared
                    .metrics
                    .resend_handshake(f.wire.len(), f.wire.iter().map(Bytes::len).sum());
            }
            self.out
                .extend(f.wire.iter().cloned().map(|w| Datagram::handshake(addr, w)));
            f.due = (now + f.backoff).min(f.deadline);
            f.backoff *= 2;
            self.schedule(addr, f);
        }
    }
    fn install(&mut self, mut link: Link, inbound: Option<Verified>, now: Instant) -> Result<()> {
        let id = link.ids.local;
        if let Some(old) = self.peers.get(&link.peer()).copied() {
            // Only an authenticated new inbound session can replace a
            // previous endpoint for this hash.
            if inbound.is_none() {
                return Err(Error::Full);
            }
            self.remove(old, Error::Replaced, now);
        }
        link.live = Some(self.shared.metrics.udp.open());
        self.peers.insert(link.peer(), id);
        self.rooms.peers.grown(&self.peers);
        self.ready.insert(&mut link.ready, id);
        self.links.insert(id, Box::new(link));
        self.rooms.links.grown(&self.links);
        self.events.push_back(Event::Connected { id, inbound });
        Ok(())
    }
}

impl Hub {
    /// Expect one connection from `from` with `token`, for a relay or a
    /// peer test. It is accepted even while the listener is closed.
    pub fn grant(&mut self, env: &impl Env, from: SocketAddr, token: u64) -> Result<()> {
        self.check_route()?;
        if token == 0 || from.port() == 0 || Family::of(&from) != self.core.limit.family {
            return Err(Error::Address);
        }
        let now = env.now();
        let grants = &mut self.core.admission.grants;
        if !grants.room(from, now) {
            return Err(Error::Full);
        }
        // A new grant for an endpoint replaces the one before it.
        grants.insert(from, token, now + TOKEN_TTL, now);
        Ok(())
    }

    pub(in super::super) async fn worker<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let route = &self.core.shared.route;
        route
            .guard_job(self.local.workers.run(route.generation, 32768, work))
            .await
            .map_err(worker_error)?
    }

    pub async fn connect(
        &mut self,
        env: &mut impl Env,
        peer: &Verified,
        introduced: Option<(SocketAddr, u64)>,
    ) -> Result<u64> {
        self.start_connect(env, peer, introduced)
    }

    pub(crate) fn start_connect(
        &mut self,
        env: &mut impl Env,
        peer: &Verified,
        introduced: Option<(SocketAddr, u64)>,
    ) -> Result<u64> {
        self.check_route()?;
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
        let held = match introduced {
            Some((_, 0)) => return Err(Error::Handshake),
            Some((_, token)) => Some(token),
            // A token the peer sent in an earlier session skips the
            // Token Request round trip. If the peer no longer accepts it,
            // its Retry restarts the handshake with a fresh one.
            None => self
                .core
                .held
                .take(peer.hash(), endpoint.addr, seconds(env)?),
        };
        if let Some(token) = held {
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
        let charge = shared
            .budget
            .charge(Class::Links, 4096.max(size_of::<Link>() + 128))?;
        // TCP-only routes and rejected UDP handshakes need no fragment
        // table. Both address families share the first admitted index.
        if shared.udp_fragments.get().is_none() {
            let fragments = data::Fragments::shared(&shared.budget)?;
            let _ = shared.udp_fragments.set(fragments);
        }
        data.bind(
            shared
                .udp_fragments
                .get()
                .expect("initialized fragment index"),
        );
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
            timer: None,
            ready: None,
            blocked: false,
            token_at: now,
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
            return if matches!(result, Err(Error::Route(_))) {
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
                    // Only an authenticated SessionCreated advances or ends
                    // the handshake. Anything else from that endpoint leaves
                    // it waiting, under its own deadline and resends.
                    let Some((created, body)) = state.created(&wire, ms / 1000)? else {
                        return Ok(Done::Wait(Stage::Created(peer, state, previous)));
                    };
                    let blocks = packet::blocks(&body).map_err(packet_error)?;
                    let observed = blocks.iter().find_map(|b| match b {
                        Block::Address(a) => Some(*a),
                        _ => None,
                    });
                    // Some peers send their New Token here rather than after
                    // Session Confirmed.
                    let token = blocks.iter().find_map(|b| match b {
                        Block::NewToken { expires, token } => Some((*expires, *token)),
                        _ => None,
                    });
                    let payload = encode(&[Block::RouterInfo {
                        flags: 0,
                        fragment: 1,
                        data: &signed,
                    }])?;
                    let (keys, wires) = created.confirm(&secret, &payload, peer.limit.bytes())?;
                    Ok(Done::Confirm(peer, keys, wires, observed, token))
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
                let data::Input { batch, ended } =
                    link.data
                        .input(msg.number, msg.immediate, &msg.blocks, now, ms)?;
                if let Some(reason) = ended {
                    return Err(reason.into());
                }
                for block in &msg.blocks {
                    if let Block::Termination { reason, .. } = *block {
                        return Err(Error::Closed(reason));
                    }
                }
                link.slot = Some(f._charge.1);
                self.core.install(*link, None, now)?;
                self.core
                    .controls(ids.local, addr, &msg.blocks, msg.payload, now, ms);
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
            route
                .guard_job(workers.run_wait(route.generation, 32768, work))
                .await
                .map_err(worker_error)?
        });
        self.jobs.insert(addr, Job(std::sync::Mutex::new(wait)));
        self.jobs_room.grown(&self.jobs);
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
            Done::Wait(state) => {
                f.state = state;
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
            Done::Confirm(peer, keys, wires, observed, token) => {
                let mut link = self.make_link(peer, ids, keys, true, now)?;
                link.observed = observed;
                if let Some((expires, token)) = token {
                    self.core
                        .held
                        .insert(link.peer(), addr, token, expires, seconds(env)?);
                }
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
                let ms = wall(env)?;
                let data::Input { batch, ended } = link.data.input(0, true, &blocks, now, ms)?;
                if let Some(reason) = ended {
                    return Err(reason.into());
                }
                // The flight is released at installation. Keep the replay
                // datagram charged until authenticated traffic confirms ACK.
                let retained = link.shared.budget.charge(Class::Links, wire.len() + 32)?;
                link.confirmed = Some((wire, retained));
                link.slot = Some(f._charge.1);
                self.core.install(link, Some(ri), now)?;
                self.core
                    .controls(ids.local, addr, &blocks[1..], &confirmed.payload, now, ms);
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
        // New input grows the admission tables, which the class cannot
        // cover now.
        if self.core.short {
            return Ok(());
        }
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
        self.core.admission.minter.rotate(env, now);
        // A granted token is accepted even while the listener is closed.
        // One this router issued, in a Retry or a New Token block, only
        // while it is open.
        // Each is used once and only from the address it was issued to.
        let offered = initial.token();
        let a = &mut self.core.admission;
        let used = if a.grants.matches(addr, offered, now) {
            Some(Used::Grant)
        } else if !self.core.accept {
            None
        } else if a.sessions.matches(addr, offered, now) {
            Some(Used::Session)
        } else {
            a.minter.check(addr, ids, offered, now).map(Used::Retry)
        };
        // A Retry token is spent once it matches, whatever happens to the
        // request after: one refused by the challenge or capacity needs a
        // new Retry, so one recorded token never buys more than one key
        // agreement attempt. One accepted past a full spent set is not
        // recorded; its attempts are still each charged to the challenge
        // shares and the address's handshake rate. The token is bound to
        // the request's connection IDs, so the host's next attempt, under
        // new IDs, is minted a new one in the same bucket.
        if let (Some(_), Some(Used::Retry(bucket))) = (initial.ephemeral(), used) {
            self.core.admission.minter.spend(bucket, offered);
        }
        let n = u32::from_be_bytes(random(env));
        let body = encode(&[Block::DateTime(sec), Block::Address(addr)])?;
        let (Some(x), Some(used)) = (initial.ephemeral(), used) else {
            if !self.core.accept {
                return Ok(());
            }
            if initial.ephemeral().is_none() {
                initial.token_request(u64::from(sec))?;
            }
            // A Retry has a 32-byte long header and a 16-byte tag.
            // Do not issue tokens or reflect more bytes than arrived.
            if wire.len() < 48 + body.len() {
                return Err(Error::Packet);
            }
            // A Retry costs a header decrypt, an AEAD check and a MAC,
            // keeps no state and reflects no more than arrived, so only
            // the handshake meter and the victim's prefix count bound it.
            if !self.core.admission.prefixes.allow(addr.ip(), now) {
                return Err(Error::Full);
            }
            let (token, _) = self
                .core
                .admission
                .minter
                .mint(addr, ids, now)
                .ok_or(Error::Full)?;
            let retry = initial.retry(n, token, &body)?;
            // Never an amplifier: the answer is no larger than what asked.
            if retry.len() > wire.len() {
                return Err(Error::Packet);
            }
            self.probe(addr, retry.into())?;
            return Ok(());
        };
        // Key agreement for a source that proved its address with a Retry
        // token keeps the pending-handshake shares: a few addresses cannot
        // claim every slot. Granted and New Tokens name a known peer.
        if matches!(used, Used::Retry(_)) && !self.core.admission.challenge(env, addr, now) {
            return Err(Error::Full);
        }
        let charge = self.core.capacity(ids.local, addr, true)?;
        self.core.admission.remember(addr, x, now)?;
        let token = offered;
        let a = &mut self.core.admission;
        match used {
            Used::Grant => a.grants.remove(addr),
            Used::Session => a.sessions.remove(addr),
            Used::Retry(_) => {}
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

#[cfg(test)]
impl Hub {
    /// The Retry token this router sends `addr` now, for a request whose
    /// connection IDs, as this router reads them, are `ids`.
    pub(in super::super) fn retry_token(
        &mut self,
        env: &mut impl Env,
        addr: SocketAddr,
        ids: Ids,
    ) -> u64 {
        let now = env.now();
        self.core.admission.minter.rotate(env, now);
        self.core.admission.minter.mint(addr, ids, now).unwrap().0
    }

    /// Runs the upkeep each turn of `next` begins with.
    pub(in super::super) fn upkeep_now(&mut self, env: &impl Env) {
        self.upkeep(env, env.now());
    }

    /// What the hub's tables and queues are charged.
    pub(in super::super) fn storage(&self) -> usize {
        self.storage.bytes()
    }

    /// Whether no new handshake begins for want of Control bytes.
    pub(in super::super) fn short(&self) -> bool {
        self.core.short
    }

    /// Keeps the pending ids below `len` of `made`, as when the rest of
    /// `made` flights ended.
    pub(in super::super) fn pend(&mut self, made: u64, len: u64) {
        let addr = SocketAddr::from(([10, 0, 0, 1], 1));
        for id in 0..made {
            self.core.pending.insert(id, addr);
            self.core.rooms.pending.grown(&self.core.pending);
        }
        for id in len..made {
            self.core.pending.remove(&id);
        }
    }

    /// Counts one Retry towards `ip`'s prefix, as a spoofed source would.
    pub(in super::super) fn track_prefix(&mut self, ip: IpAddr, now: Instant) {
        self.core.admission.prefixes.allow(ip, now);
    }

    /// Handles one datagram from `from` as the socket would.
    pub(in super::super) fn receive_one(
        &mut self,
        env: &mut impl Env,
        from: SocketAddr,
        wire: Bytes,
    ) -> Result<()> {
        self.process(env, from, wire)
    }

    /// Datagrams waiting to be sent.
    pub(in super::super) fn outgoing(&self) -> usize {
        self.core.out.len()
    }

    /// The New Token this router last issued to `addr`.
    pub(in super::super) fn session_token(&self, addr: SocketAddr) -> Option<u64> {
        self.core.admission.sessions.get(addr)
    }

    /// Whether one datagram from `from` began key agreement. The flight
    /// it began is dropped, so the next datagram from `from` is new.
    pub(in super::super) fn admits(
        &mut self,
        env: &mut impl Env,
        from: SocketAddr,
        wire: Bytes,
    ) -> bool {
        let _ = self.process(env, from, wire);
        let admitted = self.jobs.remove(&from).is_some();
        self.core.take(from);
        admitted
    }

    /// Receives one batch through the gates `next` uses and handles the
    /// handshake input they admitted, without polling any job.
    pub(in super::super) async fn receive_gated(&mut self, env: &mut impl Env) {
        let Ready::Received(count) = self.socket.drive(env, &[], true).await.unwrap() else {
            unreachable!("only reading");
        };
        let (core, inbox, target) = (&mut self.core, &mut self.inbox, &self.local.target);
        self.socket.deliver(count, env.now(), |addr, wire, gates| {
            super::admit(core, inbox, target, env, addr, wire, gates)
        });
        while let Some((from, wire)) = self.inbox.pop_front() {
            let _ = self.process(env, from, wire);
        }
    }

    /// The meters of handshake input before and after a source proved
    /// its address, for this socket's family.
    pub(in super::super) fn lanes(&self) -> (&tcp::Meter, &tcp::Meter) {
        let family = usize::from(self.core.limit.family == Family::V6);
        (
            &self.core.shared.udp_handshake[family],
            &self.core.shared.udp_token[family],
        )
    }

    /// Whether a datagram from `from` began key agreement.
    pub(in super::super) fn agreeing(&self, from: SocketAddr) -> bool {
        self.jobs.contains_key(&from)
    }

    /// Stop after admission, before polling the verification job.
    pub(in super::super) async fn admit_one(&mut self, env: &mut impl Env, source: SocketAddr) {
        let mut packet = None;
        self.socket
            .receive(env, |addr, wire, _| {
                assert_eq!(addr, source);
                assert!(packet.replace(Bytes::copy_from_slice(wire)).is_none());
                Some(Gate::Handshake)
            })
            .await
            .unwrap();
        self.process(env, source, packet.unwrap()).unwrap();
        assert!(self.jobs.contains_key(&source));
    }
}

pub(super) fn seconds(env: &impl Env) -> Result<u32> {
    env.wall_seconds().ok_or(Error::Expired)
}

#[test]
fn rotating_challenge_shares_admit_a_late_network_under_sustained_pressure() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(7);
    let start = env.now();
    let mut admission = Admission::default();
    let sender = |network| SocketAddr::from(([192, 0, network, 1], 14000));
    let mut admitted = 0;
    for epoch in 0..128 {
        let now = start + Duration::from_secs(epoch);
        for network in 1..=16 {
            admission.challenge(&mut env, sender(network), now);
        }
        if admission.challenge(&mut env, sender(17), now) {
            admitted += 1;
        }
        assert!((15..=PER_SECOND).contains(&admission.challenges.0.len()));
        assert!(!admission.challenge(&mut env, sender(1), now));
    }
    assert!(admitted > 0 && admitted < 128);
}

#[test]
fn challenge_shares_group_prefixes_until_the_window_expires() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(3);
    let start = env.now();
    for family in [Family::V4, Family::V6] {
        let source = |host: u8| match family {
            Family::V4 => SocketAddr::from(([192, 0, 2, host], 14000)),
            Family::V6 => {
                SocketAddr::from(([0x2001, 0xdb8, 1, 2, 3, 0, 0, u16::from(host)], 14000))
            }
        };
        let mut a = Admission::default();
        for host in 1..=15 {
            assert!(a.challenge(&mut env, source(host), start));
        }
        assert!(!a.challenge(&mut env, source(16), start + Duration::from_millis(999)));
        assert!(a.challenge(&mut env, source(16), start + SECOND));
    }
}

#[test]
fn sustained_admission_never_evicts_a_live_replay_key_or_fills_the_cache() {
    let start = crate::sim::Simulation::new(std::time::UNIX_EPOCH)
        .env(1)
        .now();
    let source = |i: usize| SocketAddr::from(([192, 0, 2, 1 + i as u8], 14000));
    let key = |i: usize| {
        let mut x = [0; 32];
        x[..4].copy_from_slice(&(i as u32).to_be_bytes());
        x
    };
    let mut a = Admission::default();
    for second in 0..2 * REPLAY_SECONDS {
        let now = start + Duration::from_secs(second as u64);
        for i in 0..PER_SECOND {
            a.remember(source(i), key(second * PER_SECOND + i), now)
                .unwrap();
        }
        assert!(matches!(
            a.remember(source(PER_SECOND), key(0), now),
            Err(Error::Full)
        ));
        let windows = (second + 1).min(REPLAY_SECONDS);
        assert_eq!(a.seen.len(), windows * PER_SECOND);
        assert_eq!(a.replay.len(), a.seen.len());
        assert!(a.seen.contains(&key((second + 1 - windows) * PER_SECOND)));
    }
    let now = start + Duration::from_secs(2 * REPLAY_SECONDS as u64);
    let last = key(2 * REPLAY_SECONDS * PER_SECOND - 1);
    assert!(matches!(
        a.remember(source(1), last, now),
        Err(Error::Handshake)
    ));
    a.remember(source(1), key(REPLAY_SECONDS * PER_SECOND), now)
        .unwrap();
}
