// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One tag space per destination. A new sender has to prove control of
//! a static key in its signed LeaseSet before it can reach the stream layer.

use super::{
    Error, Result,
    records::{Cache, Keys},
};
use crate::{
    DestHash, Env,
    budget::{Budget, Charge, Class},
};
use bytes::Bytes;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use weaver_i2p_proto::{
    i2np::{Header, Message, MessageType},
    lease::{self, Key, Lease},
    noise::{MlKem, X25519},
    ratchet::{
        self, Ephemeral, Initiator, Responder, Session, Suite, TagChange,
        payload::{self, Block},
    },
};

const MAX_SESSIONS: usize = 256;
const MAX_REPLAYS: usize = 1024;
const SESSION_RESERVE: usize = ratchet::SESSION_BYTES + ratchet::MAX_TAGS * 128;

pub(super) struct Crypto {
    pub keys: Keys,
    pub cache: Cache,
    pub local: Bytes,
    revision: u64,
    pub(super) budget: Budget,
    tags: HashMap<[u8; 8], DestHash>,
    peers: HashMap<DestHash, State>,
    timers: BTreeSet<(u32, DestHash)>,
    retirement: BTreeSet<(u32, DestHash)>,
    previous: HashMap<DestHash, (u32, u16)>,
    recent: HashSet<[u8; 32]>,
    replay_expiry: VecDeque<(u32, [u8; 32])>,
    _charge: Charge,
}

struct State {
    phase: Phase,
    remote: Key,
    until: u32,
    sent: u64,
    _charge: Charge,
}

enum Phase {
    Opening(Box<Initiator>),
    Answering(Box<Responder>),
    Active(Box<Session>),
}

pub(super) struct Received {
    pub peer: DestHash,
    pub data: Vec<Bytes>,
    pub reply: bool,
}

pub(super) struct Delivery {
    pub gateway: Lease,
    pub wire: Bytes,
}

pub(super) fn draw(env: &mut impl Env) -> u32 {
    let mut bytes = [0; 4];
    env.fill(&mut bytes);
    u32::from_be_bytes(bytes).max(1)
}

fn suite(key: Key) -> Result<Suite> {
    match key.kem {
        None => Ok(Suite::Classic),
        Some(MlKem::MlKem768) => Ok(Suite::MlKem768),
        _ => Err(Error::Unreachable),
    }
}

impl Keys {
    fn secret(&self, key: Key) -> &X25519 {
        if key.kem.is_none() {
            &self.classic
        } else {
            &self.hybrid
        }
    }
}

impl From<ratchet::Error> for Error {
    fn from(_: ratchet::Error) -> Self {
        Self::Unreachable
    }
}
impl From<lease::Error> for Error {
    fn from(_: lease::Error) -> Self {
        Self::Unreachable
    }
}

impl Crypto {
    pub fn new(keys: Keys, budget: Budget) -> Result<Self> {
        let charge = budget
            .charge(Class::Sessions, 192 * 1024)
            .map_err(|_| Error::Busy)?;
        Ok(Self {
            keys,
            cache: Cache::default(),
            local: Bytes::new(),
            revision: 0,
            budget,
            tags: HashMap::new(),
            peers: HashMap::new(),
            timers: BTreeSet::new(),
            recent: HashSet::new(),
            retirement: BTreeSet::new(),
            previous: HashMap::new(),
            replay_expiry: VecDeque::new(),
            _charge: charge,
        })
    }

    pub fn publish(&mut self, leases: &[Lease], now: u32) -> Result<()> {
        self.local = self.keys.sign(leases, now)?;
        self.revision = self.revision.wrapping_add(1);
        Ok(())
    }

    fn remove(&mut self, peer: DestHash) {
        if let Some((at, _)) = self.previous.remove(&peer) {
            self.retirement.remove(&(at, peer));
        }
        if let Some(state) = self.peers.remove(&peer) {
            self.timers.remove(&(state.until, peer));
            match state.phase {
                Phase::Opening(init) => {
                    for tag in init.tags() {
                        self.tags.remove(&tag);
                    }
                }
                Phase::Active(active) => {
                    for tag in active.tags() {
                        self.tags.remove(&tag);
                    }
                }
                Phase::Answering(_) => {}
            }
        }
    }

    pub fn deadline(&self) -> Option<u32> {
        [
            self.timers.first().map(|v| v.0),
            self.retirement.first().map(|v| v.0),
            self.replay_expiry.front().map(|v| v.0),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    pub fn expire(&mut self, now: u32) {
        while let Some(&(until, peer)) = self.timers.first() {
            if until > now {
                break;
            }
            self.remove(peer);
        }
        while let Some(&(until, peer)) = self.retirement.first() {
            if until > now {
                break;
            }
            self.retirement.pop_first();
            if let Some(State {
                phase: Phase::Active(session),
                ..
            }) = self.peers.get_mut(&peer)
            {
                session.retire_previous();
                if self.update(peer, None).is_err() {
                    self.remove(peer)
                }
            }
        }
        while let Some(&(until, key)) = self.replay_expiry.front() {
            if until > now {
                break;
            }
            self.replay_expiry.pop_front();
            self.recent.remove(&key);
        }
    }

    fn install(&mut self, peer: DestHash, state: State) -> Result<()> {
        if self.peers.len() >= MAX_SESSIONS && !self.peers.contains_key(&peer) {
            return Err(Error::Busy);
        }
        let tags: Vec<_> = match &state.phase {
            Phase::Opening(init) => init.tags().collect(),
            Phase::Active(session) => session.tags().collect(),
            Phase::Answering(_) => Vec::new(),
        };
        if tags.iter().any(|tag| self.tags.contains_key(tag)) {
            return Err(Error::Unreachable);
        }
        self.remove(peer);
        for tag in tags {
            self.tags.insert(tag, peer);
        }
        self.timers.insert((state.until, peer));
        self.peers.insert(peer, state);
        Ok(())
    }

    fn reserve(&self, bytes: usize) -> Result<Charge> {
        self.budget
            .charge(Class::Sessions, bytes)
            .map_err(|_| Error::Busy)
    }

    fn update(&mut self, peer: DestHash, now: Option<u32>) -> Result<()> {
        let state = self.peers.get_mut(&peer).ok_or(Error::Unreachable)?;
        let Phase::Active(session) = &mut state.phase else {
            return Err(Error::Unreachable);
        };
        let mut conflict = false;
        for change in session.changes() {
            match change {
                TagChange::Add(tag) => {
                    if self.tags.get(&tag).is_some_and(|p| *p != peer) {
                        conflict = true;
                        break;
                    }
                    self.tags.insert(tag, peer);
                }
                TagChange::Remove(tag) => {
                    self.tags.remove(&tag);
                }
                TagChange::Reset => self.tags.retain(|_, p| *p != peer),
            }
        }
        if conflict {
            self.tags.retain(|_, p| *p != peer);
            self.peers.remove(&peer);
            self.timers.retain(|(_, p)| *p != peer);
            return Err(Error::Unreachable);
        }
        let Some(now) = now else { return Ok(()) };
        let generation = session.receive_generation();
        if generation != 0
            && self
                .previous
                .get(&peer)
                .is_none_or(|&(_, g)| g != generation)
        {
            let at = now.saturating_add(180);
            if let Some((old, _)) = self.previous.insert(peer, (at, generation)) {
                self.retirement.remove(&(old, peer));
            }
            self.retirement.insert((at, peer));
        }
        self.timers.remove(&(state.until, peer));
        state.until = now.saturating_add(600);
        self.timers.insert((state.until, peer));
        Ok(())
    }

    pub fn send(
        &mut self,
        env: &mut impl Env,
        peer: DestHash,
        data: Option<&[u8]>,
        now: u32,
    ) -> Result<Delivery> {
        self.expire(now);
        let target = self.cache.get(peer, now).ok_or(Error::Unreachable)?;
        let gateway = target.gateway(now, draw(env))?;
        let remote = target.key()?;
        if self
            .peers
            .get(&peer)
            .is_some_and(|state| !target.keys.contains(&state.remote))
        {
            self.remove(peer)
        }
        let state = self.peers.get(&peer);
        let active = state.is_some_and(|s| matches!(s.phase, Phase::Active(_)));
        let answering = state.is_some_and(|s| matches!(s.phase, Phase::Answering(_)));
        let expiry = (u64::from(now) + 60) * 1000;
        let mut blocks = Vec::with_capacity(5);
        if !active {
            blocks.push(Block::DateTime(now));
        }
        let store;
        if !active || state.is_some_and(|s| s.sent != self.revision) {
            store = lease::store(&self.local, None, draw(env), expiry)?;
            blocks.push(Block::Clove(
                Message::parse(Header::Standard, &store, 8192).map_err(|_| Error::Unreachable)?,
            ));
            if active {
                blocks.push(Block::AckRequest)
            }
        }
        if let Some(data) = data {
            blocks.push(Block::Destination(
                peer,
                Message {
                    kind: MessageType::Data,
                    id: draw(env),
                    expiration_ms: expiry,
                    payload: data,
                },
            ));
        }
        let padding = [0; 31];
        blocks.push(Block::Padding(&padding[..(draw(env) & 31) as usize]));
        let payload = payload::encode(&blocks)?;
        let encrypted = if active {
            let state = self.peers.get_mut(&peer).unwrap();
            let Phase::Active(session) = &mut state.phase else {
                unreachable!()
            };
            let wire = session
                .prepare(|b| env.fill(b))
                .and_then(|()| session.seal(&payload));
            if wire.is_ok() {
                state.sent = self.revision;
            }
            self.update(peer, wire.is_ok().then_some(now))?;
            wire?
        } else {
            let ephemeral = Ephemeral::generate(|b| env.fill(b))?;
            if answering {
                let charge = self.reserve(SESSION_RESERVE)?;
                let state = self.peers.remove(&peer).unwrap();
                self.timers.remove(&(state.until, peer));
                let Phase::Answering(responder) = state.phase else {
                    unreachable!()
                };
                let (session, wire) = responder.reply(ephemeral, &payload)?;
                self.install(
                    peer,
                    State {
                        phase: Phase::Active(Box::new(session)),
                        remote: state.remote,
                        until: now.saturating_add(600),
                        sent: self.revision,
                        _charge: charge,
                    },
                )?;
                wire
            } else {
                let charge = self.reserve(ratchet::HANDSHAKE_BYTES + 2048)?;
                let (init, wire) = Initiator::start(
                    suite(remote)?,
                    self.keys.secret(remote),
                    &remote.public,
                    ephemeral,
                    &payload,
                )?;
                self.install(
                    peer,
                    State {
                        phase: Phase::Opening(Box::new(init)),
                        remote,
                        until: now.saturating_add(60),
                        sent: self.revision,
                        _charge: charge,
                    },
                )?;
                wire
            }
        };
        let mut body = Vec::with_capacity(4 + encrypted.len());
        body.extend_from_slice(&(encrypted.len() as u32).to_be_bytes());
        body.extend_from_slice(&encrypted);
        let wire = Message {
            kind: MessageType::Garlic,
            id: draw(env),
            expiration_ms: expiry,
            payload: &body,
        }
        .encode(Header::Standard, 65535)
        .map_err(|_| Error::Unreachable)?;
        Ok(Delivery {
            gateway,
            wire: wire.into(),
        })
    }
}

impl Crypto {
    fn tagged(
        &mut self,
        peer: DestHash,
        tag: [u8; 8],
        wire: &[u8],
        now: u32,
    ) -> Result<zeroize::Zeroizing<Vec<u8>>> {
        let state = self.peers.get_mut(&peer).ok_or(Error::Unreachable)?;
        match &mut state.phase {
            Phase::Opening(init) => {
                let charge = self
                    .budget
                    .charge(Class::Sessions, SESSION_RESERVE)
                    .map_err(|_| Error::Busy)?;
                let (active, plain) = init.finish(self.keys.secret(state.remote), wire)?;
                let remote = state.remote;
                let sent = state.sent;
                self.tags.remove(&tag);
                self.install(
                    peer,
                    State {
                        remote,
                        phase: Phase::Active(Box::new(active)),
                        until: now.saturating_add(600),
                        sent,
                        _charge: charge,
                    },
                )?;
                Ok(plain)
            }
            Phase::Active(session) => {
                let plain = session.open(wire);
                self.update(peer, plain.is_ok().then_some(now))?;
                Ok(plain?)
            }
            _ => Err(Error::Unreachable),
        }
    }

    pub fn receive(&mut self, outer: Message<'_>, now: u32) -> Result<Received> {
        self.expire(now);
        let ms = u64::from(now) * 1000;
        if outer.kind != MessageType::Garlic || outer.expiration_ms <= ms {
            return Err(Error::Unreachable);
        }
        let (len, wire) = outer
            .payload
            .split_first_chunk::<4>()
            .ok_or(Error::Unreachable)?;
        if u32::from_be_bytes(*len) as usize != wire.len() {
            return Err(Error::Unreachable);
        }
        let tag = *wire.first_chunk::<8>().ok_or(Error::Unreachable)?;
        let known = self.tags.get(&tag).copied();
        let mut opening = None;
        let plain = if let Some(peer) = known {
            self.tagged(peer, tag, wire, now)?
        } else {
            let key = ratchet::replay_key(wire)?;
            if self.recent.contains(&key) || self.recent.len() >= MAX_REPLAYS {
                return Err(Error::Unreachable);
            }
            let ((responder, plain), kem) =
                Responder::accept(Suite::MlKem768, &self.keys.hybrid, wire, u64::from(now))
                    .map(|r| (r, Some(MlKem::MlKem768)))
                    .or_else(|_| {
                        Responder::accept(Suite::Classic, &self.keys.classic, wire, u64::from(now))
                            .map(|r| (r, None))
                    })?;
            self.recent.insert(key);
            self.replay_expiry.push_back((now.saturating_add(421), key));
            let remote = Key {
                public: responder.peer(),
                kem,
            };
            opening = Some((responder, remote));
            plain
        };
        let blocks = payload::decode(&plain)?;
        let mut data = Vec::new();
        let mut record = None;
        let mut reply = opening.is_some();
        let mut terminated = false;
        for block in &blocks {
            let msg = match block {
                Block::Clove(msg) => msg,
                Block::Destination(owner, msg) if *owner == self.keys.hash => msg,
                Block::Destination(..) => return Err(Error::Unreachable),
                Block::AckRequest => {
                    reply = true;
                    continue;
                }
                Block::Termination(_) => {
                    terminated = true;
                    continue;
                }
                _ => continue,
            };
            if msg.expiration_ms <= ms {
                return Err(Error::Unreachable);
            }
            match msg.kind {
                MessageType::DatabaseStore if record.is_none() => {
                    record = Some(lease::decode_store(msg)?.verify(now)?)
                }
                MessageType::Data if msg.payload.len() <= weaver_i2p_proto::streaming::MAX_DATA => {
                    data.push(Bytes::copy_from_slice(msg.payload))
                }
                MessageType::DeliveryStatus => {}
                _ => return Err(Error::Unreachable),
            }
        }
        let peer = known
            .or_else(|| record.as_ref().map(|r| r.hash()))
            .ok_or(Error::Unreachable)?;
        if peer == self.keys.hash {
            return Err(Error::Unreachable);
        }
        if let Some(record) = record {
            let remote = opening
                .as_ref()
                .map(|(_, key)| *key)
                .or_else(|| self.peers.get(&peer).map(|s| s.remote))
                .ok_or(Error::Unreachable)?;
            if record.hash() != peer || !record.keys().any(|k| k == remote) {
                return Err(Error::Unreachable);
            }
            self.cache.insert(&self.budget, &record, now)?;
        }
        if let Some((responder, remote)) = opening {
            let destination = self.cache.get(peer, now).ok_or(Error::Unreachable)?;
            if !destination.keys.contains(&remote) {
                return Err(Error::Unreachable);
            }
            let charge = self.reserve(ratchet::HANDSHAKE_BYTES)?;
            self.install(
                peer,
                State {
                    phase: Phase::Answering(Box::new(responder)),
                    remote,
                    until: now.saturating_add(60),
                    sent: 0,
                    _charge: charge,
                },
            )?;
        }
        if let Some(State {
            phase: Phase::Active(s),
            ..
        }) = self.peers.get(&peer)
        {
            reply |= s.needs_reply();
        }
        if terminated {
            self.remove(peer);
            reply = false;
        }
        Ok(Received { peer, data, reply })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{RouterHash, sim::Simulation};
    use std::time::UNIX_EPOCH;
    const NOW: u32 = 1800000000;

    fn party(env: &mut impl Env, n: u8) -> Crypto {
        let mut crypto =
            Crypto::new(Keys::generate(env).unwrap(), Budget::new(64).unwrap()).unwrap();
        crypto
            .publish(
                &[Lease {
                    gateway: RouterHash::new([n; 32]),
                    tunnel: u32::from(n),
                    expires: NOW + 600,
                }],
                NOW,
            )
            .unwrap();
        crypto
    }

    fn parse(delivery: &Delivery) -> Message<'_> {
        Message::parse(Header::Standard, &delivery.wire, 65535).unwrap()
    }

    #[test]
    fn authenticated_hybrid_session_reorders_and_rejects_replay() {
        let mut env = Simulation::new(UNIX_EPOCH).env(17);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let mut c = party(&mut env, 3);
        let (alice, bob) = (a.keys.hash, b.keys.hash);
        let record = lease::LeaseSet::parse(&b.local)
            .unwrap()
            .verify(NOW)
            .unwrap();
        a.cache.insert(&a.budget, &record, NOW).unwrap();
        let open = a
            .send(&mut env, bob, Some(b"\0\0\0\x05start"), NOW)
            .unwrap();
        assert_eq!(open.gateway.tunnel, 2);
        assert!(a.peers[&bob].remote.kem == Some(MlKem::MlKem768));
        assert!(c.receive(parse(&open), NOW).is_err());
        let got = b.receive(parse(&open), NOW).unwrap();
        assert!(got.reply);
        assert_eq!(got.peer, alice);
        assert_eq!(got.data[0].as_ref(), b"\0\0\0\x05start");
        assert!(b.receive(parse(&open), NOW).is_err());
        let back = b
            .send(&mut env, alice, Some(b"\0\0\0\x05reply"), NOW)
            .unwrap();
        let got = a.receive(parse(&back), NOW).unwrap();
        assert_eq!(got.data[0].as_ref(), b"\0\0\0\x05reply");
        let x = a.send(&mut env, bob, Some(b"\0\0\0\x03one"), NOW).unwrap();
        let y = a.send(&mut env, bob, Some(b"\0\0\0\x03two"), NOW).unwrap();
        assert_eq!(
            b.receive(parse(&y), NOW).unwrap().data[0].as_ref(),
            b"\0\0\0\x03two"
        );
        assert_eq!(
            b.receive(parse(&x), NOW).unwrap().data[0].as_ref(),
            b"\0\0\0\x03one"
        );
        assert!(b.receive(parse(&x), NOW).is_err());
        b.expire(NOW + 600);
        assert!(b.peers.is_empty() && b.tags.is_empty());
        assert!(b.cache.get(alice, NOW + 600).is_none());
    }

    #[test]
    fn new_session_static_must_match_signed_record() {
        let mut env = Simulation::new(UNIX_EPOCH).env(42);
        let mut a = party(&mut env, 1);
        let mut b = party(&mut env, 2);
        let c = party(&mut env, 3);
        let record = lease::LeaseSet::parse(&b.local)
            .unwrap()
            .verify(NOW)
            .unwrap();
        a.cache.insert(&a.budget, &record, NOW).unwrap();
        a.local = c.local;
        let open = a
            .send(&mut env, b.keys.hash, Some(b"\0\0\0\x07invalid"), NOW)
            .unwrap();
        assert!(b.receive(parse(&open), NOW).is_err());
        assert!(b.peers.is_empty());
        assert!(b.cache.get(c.keys.hash, NOW).is_none());
    }
}
