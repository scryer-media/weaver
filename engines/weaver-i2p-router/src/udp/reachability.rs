// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Generation-scoped SSU2 introductions and peer tests, one controller per
//! address family. Run signature operations on a worker. Dispatch actions
//! only through the same generation's hub, which checks the route and admits
//! datagram destinations through the socket provider. A successful test
//! never changes the address that the provider allows us to publish.

mod dispatch;
mod relay;
mod test_flow;
pub use relay::RelayTarget;

use crate::{
    Env, Family, Generation, NETWORK, RouterHash,
    budget::{Budget, Charge, Class},
};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant, UNIX_EPOCH};
use weaver_i2p_proto::ssu2::packet::{
    self, Block, PeerTest, PeerTestCode, PeerTestMessage, RelayCode, RelayRequest, RelayResponse,
};
use zeroize::Zeroizing;

const SKEW: u32 = 120;
const MAX_PENDING: usize = 32;
const MAX_RECENT: usize = 512;
const LIFETIME: Duration = Duration::from_secs(30);
const REPLAY: Duration = Duration::from_secs(2 * SKEW as u64 + 1);
const TAG_LIFETIME: Duration = Duration::from_secs(80 * 60);
const MAX_ISSUED: usize = 100;
const MAX_LEARNED: usize = 20;
const PUNCH_INTERVAL: Duration = Duration::from_secs(5);
const MAX_PUNCHES: usize = 20;
// A first agreeing test waits this long for a second through another relay.
const VOTE_LIFETIME: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, thiserror::Error, Eq, PartialEq)]
pub enum Error {
    #[error("retired UDP route")]
    Route,
    #[error("invalid UDP endpoint or peer")]
    Address,
    #[error(transparent)]
    Endpoint(#[from] crate::udp::Unusable),
    #[error("invalid SSU2 reachability message")]
    Packet,
    #[error("bad introduction or peer-test signature")]
    Signature,
    #[error("stale introduction or test")]
    Expired,
    #[error("unexpected or replayed operation")]
    Unexpected,
    #[error("reachability limit reached")]
    Full,
    #[error("reachability memory exhausted")]
    Budget(#[from] crate::budget::Error),
}

type Result<T> = std::result::Result<T, Error>;

impl From<packet::Error> for Error {
    fn from(value: packet::Error) -> Self {
        match value {
            packet::Error::Signature => Self::Signature,
            packet::Error::Size
            | packet::Error::Header
            | packet::Error::Crypto
            | packet::Error::Block
            | packet::Error::Order
            | packet::Error::Ack
            | packet::Error::Address => Self::Packet,
        }
    }
}

/// From a verified RouterInfo for this family. A hidden destination can
/// advertise an introduction key and relay tags without an endpoint.
#[derive(Clone, Copy)]
pub struct Peer {
    pub hash: RouterHash,
    pub public: [u8; 32],
    pub intro: [u8; 32],
    pub endpoint: Option<SocketAddr>,
    /// The directory admission sequence of this record. None for a record
    /// that arrived in the packet naming it. Only a record admitted before
    /// a test began can vouch for that test's result.
    pub admitted: Option<u64>,
}

/// The remote address is the authenticated, path-validated socket endpoint.
#[derive(Clone, Copy)]
pub struct Session {
    pub peer: Peer,
    pub remote: SocketAddr,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Status {
    Unknown,
    Reachable,
    Firewalled,
    Symmetric,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Introducer {
    pub router: RouterHash,
    pub tag: u32,
    pub expires: u32,
}

pub enum Action {
    /// Send the optional signed router record before the block.
    Control {
        to: RouterHash,
        block: Block<'static>,
        record: Option<RouterHash>,
    },
    Probe {
        to: SocketAddr,
        packet: Vec<u8>,
    },
    /// Register a source-bound one-use token before sending a hole punch.
    Grant {
        from: SocketAddr,
        token: u64,
    },
    Connect {
        target: RouterHash,
        to: SocketAddr,
        token: u64,
    },
    Status(Status),
}

impl Action {
    fn send(to: RouterHash, block: Block<'static>) -> Self {
        Self::Control {
            to,
            block,
            record: None,
        }
    }

    fn probe(
        env: &mut impl Env,
        peer: Peer,
        to: SocketAddr,
        version: u8,
        blocks: &[Block<'_>],
    ) -> Result<Self> {
        let number = u32::from_be_bytes(random(env));
        let token = u64::from_be_bytes(random(env));
        let packet = packet::seal_probe(&peer.intro, NETWORK, version, number, token, blocks)?;
        Ok(Self::Probe { to, packet })
    }
}

fn random<const N: usize>(env: &mut impl Env) -> [u8; N] {
    let mut bytes = [0; N];
    env.fill(&mut bytes);
    bytes
}

#[derive(Clone, Copy)]
struct Clock {
    now: Instant,
    wall: u32,
}

impl Clock {
    fn fresh(self, timestamp: u32) -> Result<()> {
        if self.wall.abs_diff(timestamp) > SKEW {
            Err(Error::Expired)
        } else {
            Ok(())
        }
    }
}

#[derive(Clone, Copy)]
enum Role {
    Request(test_flow::Trial),
    ForwardTest {
        initiator: RouterHash,
        helper: Peer,
        observed: SocketAddr,
    },
    Answer {
        initiator: Peer,
        request: PeerTest,
        agreement: PeerTest,
    },
    Dial {
        introducer: Peer,
        target: Peer,
    },
    ForwardRelay {
        initiator: RouterHash,
        target: Peer,
    },
}

#[derive(Clone, Copy)]
struct Pending {
    until: Instant,
    role: Role,
}

impl Role {
    fn involves(self, peer: RouterHash) -> bool {
        match self {
            Self::Request(trial) => trial.involves(peer),
            Self::ForwardTest {
                initiator, helper, ..
            } => initiator == peer || helper.hash == peer,
            Self::Answer { initiator, .. } => initiator.hash == peer,
            Self::Dial { introducer, target } => introducer.hash == peer || target.hash == peer,
            Self::ForwardRelay { initiator, target } => initiator == peer || target.hash == peer,
        }
    }
}

pub struct Controller {
    generation: Generation,
    family: Family,
    local: RouterHash,
    seed: Zeroizing<[u8; 32]>,
    intro: Zeroizing<[u8; 32]>,
    status: Status,
    confirmed: Option<SocketAddr>,
    vote: Option<test_flow::Vote>,
    vouched: Option<RouterHash>,
    issued: HashMap<u32, (Peer, Instant)>,
    learned: HashMap<RouterHash, (Introducer, Instant)>,
    requested: HashMap<RouterHash, Instant>,
    pending: HashMap<u32, Pending>,
    recent: HashSet<u32>,
    expiry: VecDeque<(Instant, u32)>,
    punches: HashMap<IpAddr, Instant>,
    _charge: Charge,
}

impl Controller {
    pub fn new(
        budget: &Budget,
        generation: Generation,
        family: Family,
        local: RouterHash,
        seed: &[u8; 32],
        intro: &[u8; 32],
    ) -> Result<Self> {
        // Includes full table capacities, hash-table slack, and transient
        // control packet decoding. Queueing returned actions is the hub's cost.
        let charge = budget.charge(Class::Control, 192 * 1024)?;
        Ok(Self {
            generation,
            family,
            local,
            seed: Zeroizing::new(*seed),
            intro: Zeroizing::new(*intro),
            status: Status::Unknown,
            confirmed: None,
            vote: None,
            vouched: None,
            issued: HashMap::new(),
            learned: HashMap::new(),
            requested: HashMap::new(),
            pending: HashMap::new(),
            recent: HashSet::new(),
            expiry: VecDeque::new(),
            punches: HashMap::new(),
            _charge: charge,
        })
    }

    pub fn status(&self) -> Status {
        self.status
    }

    pub(crate) fn take_confirmed(&mut self) -> Option<SocketAddr> {
        self.confirmed.take()
    }

    /// The third party whose record the last `session` block accepted:
    /// the initiator of an answered introduction or test, or the helper of
    /// an agreed test. A refused block vouches for no one.
    pub(crate) fn take_vouched(&mut self) -> Option<RouterHash> {
        self.vouched.take()
    }

    fn clock(&self, env: &impl Env, generation: Generation) -> Result<Clock> {
        if generation != self.generation {
            return Err(Error::Route);
        }
        let wall = env
            .wall()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Error::Expired)?
            .as_secs();
        Ok(Clock {
            now: env.now(),
            wall: u32::try_from(wall).map_err(|_| Error::Expired)?,
        })
    }

    fn endpoint(&self, addr: SocketAddr) -> Result<()> {
        if Family::of(&addr) != self.family
            || addr.port() == 0
            || addr.ip().is_unspecified()
            || addr.ip().is_multicast()
        {
            return Err(Error::Address);
        }
        Ok(())
    }

    fn distinct(&self, peer: Peer, other: RouterHash) -> Result<()> {
        if peer.hash == self.local
            || peer.hash == other
            || peer.intro == [0; 32]
            || peer.public == [0; 32]
        {
            return Err(Error::Address);
        }
        Ok(())
    }

    fn established(&self, session: Session) -> Result<()> {
        self.endpoint(session.remote)?;
        self.distinct(session.peer, self.local)
    }

    fn prune_recent(&mut self, now: Instant) {
        while self.expiry.front().is_some_and(|&(end, _)| now >= end) {
            let (_, nonce) = self.expiry.pop_front().unwrap();
            self.recent.remove(&nonce);
        }
    }

    fn fresh_nonce(&mut self, now: Instant, nonce: u32) -> Result<()> {
        self.prune_recent(now);
        if self.recent.contains(&nonce) || self.pending.contains_key(&nonce) {
            return Err(Error::Unexpected);
        }
        if self.recent.len() >= MAX_RECENT || self.pending.len() >= MAX_PENDING {
            return Err(Error::Full);
        }
        Ok(())
    }

    fn remember(&mut self, now: Instant, nonce: u32, role: Option<Role>) {
        self.recent.insert(nonce);
        self.expiry.push_back((now + REPLAY, nonce));
        if let Some(role) = role {
            self.pending.insert(
                nonce,
                Pending {
                    until: now + LIFETIME,
                    role,
                },
            );
        }
    }

    fn role(&self, now: Instant, nonce: u32) -> Result<Role> {
        let entry = self.pending.get(&nonce).ok_or(Error::Unexpected)?;
        if entry.until <= now {
            return Err(Error::Expired);
        }
        Ok(entry.role)
    }

    // A peer can make up multiple identities. Bound third-party sends by
    // destination IPv4 address or IPv6 /64, and by total, on a sliding window.
    fn punch(&mut self, now: Instant, to: SocketAddr) -> Result<()> {
        self.endpoint(to)?;
        // An authenticated peer may use a privileged port for its own
        // session. Never punch a hole there on a third party's behalf.
        if to.port() < 1024 {
            return Err(Error::Address);
        }
        let key = match to.ip() {
            IpAddr::V4(ip) => IpAddr::V4(ip),
            IpAddr::V6(ip) => IpAddr::V6((u128::from(ip) & (u128::MAX << 64)).into()),
        };
        self.punches.retain(|_, until| *until > now);
        if self.punches.len() >= MAX_PUNCHES || self.punches.contains_key(&key) {
            return Err(Error::Full);
        }
        self.punches.insert(key, now + PUNCH_INTERVAL);
        Ok(())
    }

    /// Request a tag on an established data session. A peer cannot add
    /// itself to the local router record with an unsolicited tag.
    pub fn request_tag(
        &mut self,
        env: &impl Env,
        generation: Generation,
        via: Session,
    ) -> Result<Action> {
        let clock = self.clock(env, generation)?;
        self.established(via)?;
        self.requested.retain(|_, until| *until > clock.now);
        if self.requested.len() >= MAX_LEARNED || self.requested.contains_key(&via.peer.hash) {
            return Err(Error::Full);
        }
        self.requested.insert(via.peer.hash, clock.now + LIFETIME);
        Ok(Action::send(via.peer.hash, Block::RelayTagRequest))
    }

    /// Only pass control blocks from accepted, non-replayed data packets.
    /// For message 1, other is an established helper. For messages 2 and 4
    /// and RelayIntro, supply the verified, previously unconnected third party.
    /// The optional local endpoint must come from this route's provider.
    pub fn session(
        &mut self,
        env: &mut impl Env,
        generation: Generation,
        from: Session,
        block: Block<'_>,
        other: Option<Peer>,
        local_address: Option<SocketAddr>,
    ) -> Result<Vec<Action>> {
        self.vouched = None;
        let clock = self.clock(env, generation)?;
        self.established(from)?;
        match block {
            Block::RelayTagRequest => {
                let tag = self.issue_tag(env, generation, from.peer)?;
                Ok(vec![Action::send(from.peer.hash, Block::RelayTag(tag))])
            }
            Block::RelayTag(tag) => {
                if self
                    .requested
                    .get(&from.peer.hash)
                    .is_none_or(|until| *until <= clock.now)
                {
                    return Err(Error::Unexpected);
                }
                self.learn_tag(env, generation, from.peer, tag)?;
                self.requested.remove(&from.peer.hash);
                Ok(Vec::new())
            }
            Block::RelayRequest(request) => match self.forward_request(clock, from, request) {
                Err(error @ (Error::Full | Error::Signature)) => {
                    let code = if error == Error::Full {
                        RelayCode::BobLimit
                    } else {
                        RelayCode::BobSignature
                    };
                    self.reject_relay(clock, from.peer.hash, self.local, request.nonce, code)
                }
                other => other,
            },
            Block::RelayIntro { initiator, request } => {
                let Some(peer) = other.filter(|peer| peer.hash == initiator) else {
                    clock.fresh(request.timestamp)?;
                    self.fresh_nonce(clock.now, request.nonce)?;
                    return self.reject_relay(
                        clock,
                        from.peer.hash,
                        from.peer.hash,
                        request.nonce,
                        RelayCode::CharlieAliceUnknown,
                    );
                };
                let error = match self.answer_request(
                    env,
                    clock,
                    from.peer,
                    peer,
                    request,
                    local_address,
                ) {
                    Ok(actions) => {
                        self.vouched = Some(initiator);
                        return Ok(actions);
                    }
                    Err(error) => error,
                };
                let code = match error {
                    Error::Address | Error::Endpoint(_) => RelayCode::CharlieUnsupportedAddress,
                    Error::Full => RelayCode::CharlieLimit,
                    Error::Signature => RelayCode::CharlieSignature,
                    Error::Route
                    | Error::Packet
                    | Error::Expired
                    | Error::Unexpected
                    | Error::Budget(_) => return Err(error),
                };
                self.reject_relay(clock, from.peer.hash, from.peer.hash, request.nonce, code)
            }
            Block::RelayResponse(response) => {
                self.response(clock, Some(from.peer.hash), None, response)
            }
            Block::PeerTest(test) => self.peer_test(env, clock, from, test, other),
            _ => Err(Error::Packet),
        }
    }

    /// Introduction keys are public. Check an outstanding nonce before
    /// spending work on AEAD or signatures, then match the full operation.
    pub fn probe(
        &mut self,
        env: &mut impl Env,
        generation: Generation,
        from: SocketAddr,
        packet: &mut [u8],
    ) -> Result<Vec<Action>> {
        let clock = self.clock(env, generation)?;
        self.endpoint(from)?;
        let id = packet::destination(packet, &self.intro)?;
        if id >> 32 != u64::from(id as u32) {
            return Err(Error::Unexpected);
        }
        let n = id as u32;
        if !self.pending.contains_key(&n) && !self.pending.contains_key(&!n) {
            return Err(Error::Unexpected);
        }
        let opened = packet::open_probe(&self.intro, NETWORK, packet)?;
        let mut address = None;
        for block in opened.blocks {
            match block {
                Block::DateTime(time) => clock.fresh(time)?,
                Block::Address(addr) => address = Some(addr),
                Block::RelayResponse(response) => {
                    return self.response(clock, None, Some(from), response);
                }
                Block::PeerTest(test) => return self.test_probe(env, clock, from, address, test),
                _ => {}
            }
        }
        Err(Error::Packet)
    }

    pub fn disconnect(&mut self, peer: RouterHash) {
        self.learned.remove(&peer);
        self.requested.remove(&peer);
        self.issued.retain(|_, (target, _)| target.hash != peer);
        self.pending.retain(|_, p| !p.role.involves(peer));
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.pending
            .values()
            .map(|p| match p.role {
                Role::Request(test) => test.deadline().unwrap_or(p.until).min(p.until),
                _ => p.until,
            })
            .chain(self.learned.values().map(|v| v.1))
            .chain(self.issued.values().map(|v| v.1))
            .chain(self.requested.values().copied())
            .min()
    }

    pub fn tick(&mut self, env: &mut impl Env, generation: Generation) -> Result<Vec<Action>> {
        let clock = self.clock(env, generation)?;
        self.prune_recent(clock.now);
        self.issued.retain(|_, v| v.1 > clock.now);
        self.learned.retain(|_, v| v.1 > clock.now);
        self.requested.retain(|_, until| *until > clock.now);
        self.pending.retain(|_, p| p.until > clock.now);
        let mut actions = Vec::new();
        for p in self.pending.values_mut() {
            if let Role::Request(trial) = &mut p.role
                && trial.deadline().is_some_and(|at| at <= clock.now)
            {
                actions.push(trial.send_six(env, clock)?);
            }
        }
        Ok(actions)
    }
}

#[cfg(test)]
mod tests;
