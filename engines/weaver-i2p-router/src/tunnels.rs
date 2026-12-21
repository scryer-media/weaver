// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Creator-side short tunnels. Each circuit is owned by the router or one
//! destination. Only an authenticated build reply can install its layers.

mod data;
mod reassembly;
pub(crate) mod replay;
pub mod select;
#[cfg(test)]
mod tests;
pub use data::Packets;
pub(crate) use data::{FRAME_BYTES, Incoming, MAX_FRAGMENTS, QUEUED_FRAME_BYTES, Standard};

use crate::{
    DestHash, Env, Generation, RouterHash,
    budget::{Budget, Charge, Class, Shrink, Storage, grown_table, table_bytes},
    directory::{Verified, version},
    recovery,
    relay::data::replay::Allowance,
    tcp::Link,
};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    num::NonZeroU32,
    time::{Duration, Instant},
};
use weaver_i2p_proto::{
    build::{self, Direction, Hop, Request},
    frame::Block,
    i2np::{Header, Message, MessageType},
    tunnel::{self, Delivery, Layer},
};
use zeroize::Zeroizing;

pub(crate) const LIFETIME: Duration = Duration::from_secs(600);
/// The version this router publishes, and the oldest a hop may run.
/// Both are read from here so the two cannot drift apart.
pub(crate) const ROUTER_VERSION: &str = "0.9.71";
pub(crate) const MIN_ROUTER_VERSION: [u16; 3] = [0, 9, 62];
// Match i2pd's creation window. A lost reply must leave time for a
// fresh path and publication within the address opening deadline.
const BUILD_LIMIT: Duration = Duration::from_secs(30);
const MAX_PENDING: usize = 32;
// What one active or pending path holds in the indices, with a distinct
// owner and hash table slack.
const PATH_BYTES: usize = 512 + 128;
// Paths are charged this many at a time as builds are admitted.
const PATH_STEP: usize = 64;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("tunnel time outside the protocol range")]
    Clock,
    #[error("invalid tunnel path")]
    Path,
    #[error("no matching live tunnel")]
    Unknown,
    #[error("tunnel belongs to a different route or address")]
    Scope,
    #[error("tunnel capacity exhausted")]
    Full,
    #[error("tunnel expired")]
    Expired,
    #[error("unexpected tunnel delivery")]
    Delivery,
    #[error("invalid tunnel fragment")]
    Fragment,
    #[error("tunnel message too long")]
    TooLong,
    #[error("invalid tunnel message")]
    Message,
    #[error("tunnel message past its expiry")]
    Stale,
    #[error("repeated tunnel message")]
    Replay,
    #[error("random identifier unavailable")]
    Random,
    #[error("tunnel build failed ({0:?})")]
    Build(build::Error),
    #[error(transparent)]
    Codec(#[from] tunnel::Error),
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
    #[error(transparent)]
    Link(#[from] crate::tcp::Error),
    #[error(transparent)]
    Datagram(#[from] crate::udp::Error),
}

type Result<T> = std::result::Result<T, Error>;

/// Inbound tunnels of one owner given an index label; the rest share one.
pub(crate) const SLOTS: u8 = 16;

pub(crate) mod sealed {
    pub trait Authenticated {}
}

/// A tunnel never chooses or opens a socket. Both transports carry the
/// same short I2NP header, with independent backpressure.
pub trait Transport: sealed::Authenticated {
    fn generation(&self) -> Generation;
    fn peer(&self) -> RouterHash;
    fn enqueue(&mut self, env: &impl Env, wire: Vec<u8>) -> Result<()>;
    /// A retryable relay item remains owned by the queue until admission.
    fn enqueue_shared(&mut self, env: &impl Env, wire: &bytes::Bytes) -> Result<()> {
        self.enqueue(env, wire.to_vec())
    }
    fn enqueue_tunneled(&mut self, env: &mut impl Env, packets: &mut Packets<'_>) -> Result<()>
    where
        Self: Sized,
    {
        while !packets.is_empty() {
            packets.queue_next(env, self)?;
        }
        Ok(())
    }
}
impl sealed::Authenticated for Link {}
impl Transport for Link {
    fn generation(&self) -> Generation {
        self.generation()
    }
    fn peer(&self) -> RouterHash {
        self.peer()
    }
    fn enqueue(&mut self, _: &impl Env, wire: Vec<u8>) -> Result<()> {
        Ok(self.queue(&[Block::I2np(&wire)])?)
    }
    fn enqueue_shared(&mut self, _: &impl Env, wire: &bytes::Bytes) -> Result<()> {
        Ok(self.queue(&[Block::I2np(wire)])?)
    }
}
impl sealed::Authenticated for crate::udp::Link {}
impl Transport for crate::udp::Link {
    fn generation(&self) -> Generation {
        self.generation()
    }
    fn peer(&self) -> RouterHash {
        self.peer()
    }
    fn enqueue(&mut self, env: &impl Env, wire: Vec<u8>) -> Result<()> {
        Ok(self.queue(env, wire.into())?)
    }
    fn enqueue_shared(&mut self, env: &impl Env, wire: &bytes::Bytes) -> Result<()> {
        Ok(self.queue(env, wire.clone())?)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TunnelId(NonZeroU32);

impl TunnelId {
    #[cfg(test)]
    pub(crate) fn fixture(id: u32) -> Self {
        Self(NonZeroU32::new(id).unwrap())
    }
    pub fn get(self) -> NonZeroU32 {
        self.0
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
pub enum Owner {
    Router,
    Address(DestHash),
}

/// The carrier of an inbound request is independent of the return path
/// of an outbound request. Only the latter authenticates a tunneled reply.
#[derive(Clone, Copy)]
pub(crate) enum BuildRoute {
    Bootstrap,
    Inbound(TunnelId),
    Outbound(TunnelId),
    #[cfg(test)]
    Fixture,
}

#[derive(Clone, Copy)]
pub struct Gateway {
    pub router: RouterHash,
    pub tunnel: TunnelId,
}

struct Path {
    owner: Owner,
    grant: Option<u64>,
    gateway: Gateway,
    hops: Vec<RouterHash>,
    inbound: bool,
    until: Instant,
    layers: Vec<Layer>,
    /// Keys this inbound tunnel recorded this second at the endpoint
    /// filter.
    recorded: Allowance,
    /// The lowest index free among its owner's inbound tunnels when it
    /// was installed. A label, never an identifier.
    slot: u8,
    _charge: Charge,
}

struct Pending {
    path: Path,
    request: Request,
    via: Option<TunnelId>,
    expires: Instant,
    _charge: Charge,
}

/// Creator-side counts for this pool's lifetime. Each build call contributes
/// one attempt, pending until success, timeout, peer rejection or another
/// error (including explicit cancellation). Expiring a live path only
/// changes the active counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub attempted: u64,
    pub success: u64,
    pub timeout: u64,
    pub rejected: u64,
    pub other_errors: u64,
    /// Timeouts and authenticated refusals since the last success.
    /// Local errors and cancellations leave this count unchanged.
    pub consecutive_failures: u64,
    pub inbound: usize,
    pub outbound: usize,
    pub pending: usize,
}

impl Snapshot {
    fn failed(&mut self, error: &Error) {
        let outcome = match error {
            // Only the local monotonic deadline establishes timeout.
            // The reply's own expiration is supplied by the peer.
            Error::Expired => &mut self.timeout,
            Error::Build(build::Error::Rejected { .. }) => &mut self.rejected,
            Error::Build(
                build::Error::InvalidPath
                | build::Error::InvalidReply
                | build::Error::Expired
                | build::Error::Crypto,
            )
            | Error::Clock
            | Error::Path
            | Error::Unknown
            | Error::Scope
            | Error::Full
            | Error::Delivery
            | Error::Fragment
            | Error::TooLong
            | Error::Message
            | Error::Stale
            | Error::Replay
            | Error::Random
            | Error::Codec(_)
            | Error::Budget(_)
            | Error::Link(_)
            | Error::Datagram(_) => {
                self.other_errors = self.other_errors.saturating_add(1);
                return;
            }
        };
        *outcome = outcome.saturating_add(1);
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
    }
}

#[derive(Default)]
struct Directions {
    inbound: usize,
    outbound: usize,
    /// Inbound slot indexes in use, one bit each.
    slots: u16,
}

pub struct Pool {
    local: RouterHash,
    generation: Generation,
    limit: usize,
    budget: Budget,
    active: HashMap<TunnelId, Path>,
    owners: HashMap<Owner, Directions>,
    stats: Snapshot,
    pub(crate) upkeep: crate::driver::metrics::Totals,
    pub(crate) maintenance: crate::driver::metrics::Totals,
    transit: HashSet<TunnelId>,
    pending: HashMap<TunnelId, Pending>,
    replies: HashMap<u32, TunnelId>,
    tags: HashMap<[u8; 8], TunnelId>,
    timers: BTreeSet<(Instant, TunnelId)>,
    // The pending builds' reply and tag tables, as they hold.
    indices: Storage,
    // The paths' indices, in steps of PATH_STEP up to the limit. Grown at
    // admission; given back down to twice the use, and the maps shrunk,
    // once a quarter or less of it is used, and wholly with no path.
    paths: Option<Charge>,
    fragments: reassembly::Reassembly,
    output_drops: crate::driver::metrics::Drops,
}

fn wall(env: &impl Env) -> Result<u64> {
    env.wall_millis().ok_or(Error::Clock)
}

#[cfg(test)]
use std::time::UNIX_EPOCH;

fn random(env: &mut impl Env, free: impl Fn(u32) -> bool) -> Result<NonZeroU32> {
    for _ in 0..16 {
        let mut bytes = [0; 4];
        env.fill(&mut bytes);
        if let Some(n) = NonZeroU32::new(u32::from_be_bytes(bytes))
            && free(n.get())
        {
            return Ok(n);
        }
    }
    Err(Error::Random)
}

impl Pool {
    pub fn new(
        local: RouterHash,
        generation: Generation,
        budget: Budget,
        limit: usize,
    ) -> Result<Self> {
        if !(1..=4096).contains(&limit) {
            return Err(Error::Full);
        }
        // The indices are charged as builds are admitted. The last path
        // removal prunes its owner entry.
        Ok(Self {
            local,
            generation,
            limit,
            budget,
            active: HashMap::new(),
            owners: HashMap::new(),
            stats: Snapshot::default(),
            upkeep: Default::default(),
            maintenance: Default::default(),
            transit: HashSet::new(),
            pending: HashMap::new(),
            replies: HashMap::new(),
            tags: HashMap::new(),
            timers: BTreeSet::new(),
            indices: Storage::default(),
            paths: None,
            fragments: Default::default(),
            output_drops: Default::default(),
        })
    }

    pub(crate) fn reserve_transit(
        &mut self,
        local: RouterHash,
        generation: Generation,
        id: u32,
    ) -> bool {
        let Some(n) = NonZeroU32::new(id) else {
            return false;
        };
        let id = TunnelId(n);
        self.local == local
            && self.generation == generation
            && !self.active.contains_key(&id)
            && !self.pending.contains_key(&id)
            && self.transit.insert(id)
    }
    pub(crate) fn release_transit(&mut self, id: u32) {
        if let Some(n) = NonZeroU32::new(id) {
            self.transit.remove(&TunnelId(n));
            self.transit.shrink();
        }
    }

    pub fn active_count(&self) -> usize {
        self.active.len()
    }

    pub(crate) fn pending(&self, id: TunnelId) -> bool {
        self.pending.contains_key(&id)
    }

    /// Constant-time view as of the last expiry pass.
    pub fn snapshot(&self) -> Snapshot {
        self.stats
    }

    /// Both directions must be active for the same owner. As with the
    /// snapshot, run expire at the driver's current time before reading.
    pub fn ready(&self, owner: Owner) -> bool {
        self.owners
            .get(&owner)
            .is_some_and(|counts| counts.inbound != 0 && counts.outbound != 0)
    }

    pub fn dropped_messages(&self) -> u64 {
        self.drops().total()
    }
    /// Messages dropped inbound and outbound, by reason.
    pub fn drops(&self) -> crate::driver::metrics::Drops {
        self.fragments.drops.merged(&self.output_drops)
    }
    /// Inbound messages that expired before they were whole, by the type
    /// of their first fragment and by inbound tunnel index.
    pub fn fragment_expiries(&self) -> crate::driver::metrics::FragmentExpiries {
        self.fragments.expiries
    }
    pub(crate) fn discard_output(&mut self, reason: crate::driver::metrics::DropReason) {
        self.output_drops.add(reason);
    }
    pub fn next_expiry(&self) -> Option<Instant> {
        self.timers
            .first()
            .map(|pair| pair.0)
            .into_iter()
            .chain(self.fragments.next_expiry())
            .min()
    }
    pub fn expire(&mut self, now: Instant) {
        self.expire_observed(now, |_| {}, |_| {});
    }

    /// `ended` hears of each built tunnel that reached its end, by
    /// whether it was inbound.
    pub(crate) fn expire_observed(
        &mut self,
        now: Instant,
        mut changed: impl FnMut(Owner),
        mut ended: impl FnMut(bool),
    ) {
        self.fragments.expire(now);
        while let Some(&(when, id)) = self.timers.first() {
            if when > now {
                break;
            }
            if let Some(path) = self
                .active
                .get(&id)
                .or_else(|| self.pending.get(&id).map(|p| &p.path))
            {
                changed(path.owner);
            }
            if let Some(path) = self.active.get(&id) {
                ended(path.inbound);
            }
            self.retire(id, true);
        }
    }

    fn take(&mut self, id: TunnelId) -> Option<Pending> {
        let p = self.pending.remove(&id)?;
        self.stats.pending = self.pending.len();
        self.replies.remove(&p.request.reply_id());
        if let Some(tag) = p.request.garlic_tag() {
            self.tags.remove(&tag);
        }
        self.timers.remove(&(p.expires, id));
        self.shrink_paths();
        self.replies.shrink();
        self.tags.shrink();
        // Giving back is never refused.
        let _ = self.settle_indices(0);
        Some(p)
    }

    // Charges the reply and tag tables for `more` builds beyond those they
    // hold, or gives back what they no longer hold.
    fn settle_indices(&mut self, more: usize) -> Result<()> {
        let room = |len: usize, capacity: usize| {
            if len + more > capacity {
                grown_table(capacity)
            } else {
                capacity
            }
        };
        let want =
            table_bytes::<(u32, TunnelId)>(room(self.replies.len(), self.replies.capacity()))
                + table_bytes::<([u8; 8], TunnelId)>(room(self.tags.len(), self.tags.capacity()));
        Ok(self.indices.settle(&self.budget, Class::Control, want)?)
    }

    // Charge the indices for one more path.
    fn room_for_path(&mut self) -> Result<()> {
        let need = self.pending.len() + self.active.len() + 1;
        let have = self.paths.as_ref().map_or(0, Charge::bytes) / PATH_BYTES;
        if need <= have {
            return Ok(());
        }
        // A whole step when the class has it, else the one path.
        let step = need.next_multiple_of(PATH_STEP).min(self.limit.max(need)) - have;
        let paths = if self.budget.free(Class::Control) >= step * PATH_BYTES {
            step
        } else {
            need - have
        };
        let more = self.budget.charge(Class::Control, paths * PATH_BYTES)?;
        match &mut self.paths {
            Some(paths) => paths.merge(more)?,
            None => self.paths = Some(more),
        }
        Ok(())
    }

    fn shrink_paths(&mut self) {
        let used = self.pending.len() + self.active.len();
        let have = self.paths.as_ref().map_or(0, Charge::bytes) / PATH_BYTES;
        if used == 0 && have > 0 {
            self.paths = None;
            self.active.shrink_to(0);
            self.owners.shrink_to(0);
            self.pending.shrink_to(0);
            return;
        }
        if have < 4 * PATH_STEP || used * 4 > have {
            return;
        }
        let keep = (2 * used).next_multiple_of(PATH_STEP).max(PATH_STEP);
        if let Some(paths) = &mut self.paths {
            drop(paths.take((have - keep) * PATH_BYTES));
        }
        self.active.shrink_to(keep);
        self.owners.shrink_to(keep);
        self.pending.shrink_to(MAX_PENDING.min(keep));
    }

    fn install(&mut self, id: TunnelId, mut path: Path) {
        let counts = self.owners.entry(path.owner).or_default();
        if path.inbound {
            path.slot = counts.slots.trailing_ones() as u8;
            if path.slot < SLOTS {
                counts.slots |= 1 << path.slot;
            }
            counts.inbound += 1;
            self.stats.inbound += 1;
        } else {
            counts.outbound += 1;
            self.stats.outbound += 1;
        }
        self.timers.insert((path.until, id));
        self.active.insert(id, path);
    }

    pub fn remove(&mut self, id: TunnelId) {
        self.retire(id, false);
    }

    fn retire(&mut self, id: TunnelId, expired: bool) {
        if let Some(path) = self.active.remove(&id) {
            let counts = self.owners.get_mut(&path.owner).expect("active owner");
            if path.inbound {
                if path.slot < SLOTS {
                    counts.slots &= !(1 << path.slot);
                }
                counts.inbound -= 1;
                self.stats.inbound -= 1;
            } else {
                counts.outbound -= 1;
                self.stats.outbound -= 1;
            }
            if counts.inbound == 0 && counts.outbound == 0 {
                self.owners.remove(&path.owner);
            }
            self.timers.remove(&(path.until, id));
            self.fragments.remove(id);
            self.shrink_paths();
        } else if self.take(id).is_some() {
            if expired {
                self.stats.failed(&Error::Expired);
            } else {
                self.stats.other_errors = self.stats.other_errors.saturating_add(1);
            }
        }
    }

    fn path(&self, id: TunnelId, owner: Owner, inbound: bool, now: Instant) -> Result<&Path> {
        let path = self.active.get(&id).ok_or(Error::Unknown)?;
        if path.until <= now {
            return Err(Error::Expired);
        }
        if path.owner != owner || path.inbound != inbound {
            return Err(Error::Scope);
        }
        Ok(path)
    }

    pub fn gateway(&self, id: TunnelId, owner: Owner, now: Instant) -> Result<Gateway> {
        Ok(self.path(id, owner, true, now)?.gateway)
    }

    pub(crate) fn participants(
        &self,
        id: TunnelId,
        owner: Owner,
        inbound: bool,
        now: Instant,
    ) -> Result<&[RouterHash]> {
        Ok(&self.path(id, owner, inbound, now)?.hops)
    }

    /// Lowest authenticated grant in bytes per second, scoped to this path.
    pub(crate) fn bandwidth(
        &self,
        id: TunnelId,
        owner: Owner,
        inbound: bool,
        now: Instant,
    ) -> Result<Option<u64>> {
        Ok(self.path(id, owner, inbound, now)?.grant)
    }

    pub(crate) fn details(
        &self,
        id: TunnelId,
        owner: Owner,
        inbound: bool,
        now: Instant,
    ) -> Result<(Gateway, Instant, usize)> {
        let path = self.path(id, owner, inbound, now)?;
        Ok((path.gateway, path.until, path.layers.len()))
    }

    // Single-link fixtures establish their tunnels without a router driver.
    #[cfg(test)]
    pub(crate) fn build(
        &mut self,
        env: &mut impl Env,
        owner: Owner,
        peers: &[&Verified],
        via: Option<TunnelId>,
        link: &mut impl Transport,
    ) -> Result<TunnelId> {
        let route = via.map_or(BuildRoute::Fixture, BuildRoute::Outbound);
        self.build_routed(env, owner, peers, route, link, 0)
    }

    pub(crate) fn build_routed(
        &mut self,
        env: &mut impl Env,
        owner: Owner,
        peers: &[&Verified],
        route: BuildRoute,
        link: &mut impl Transport,
        demand: u32,
    ) -> Result<TunnelId> {
        self.stats.attempted = self.stats.attempted.saturating_add(1);
        let result = self.start(env, owner, peers, route, link, demand);
        if result.is_err() {
            self.stats.other_errors = self.stats.other_errors.saturating_add(1);
        }
        result
    }

    fn start(
        &mut self,
        env: &mut impl Env,
        owner: Owner,
        peers: &[&Verified],
        route: BuildRoute,
        link: &mut impl Transport,
        demand: u32,
    ) -> Result<TunnelId> {
        let now = env.now();
        // Only driver maintenance can notify every affected owner. Leave
        // timers that came due during this turn armed for its next pass.
        if self.generation != link.generation() {
            return Err(Error::Scope);
        }
        if self.pending.len() >= MAX_PENDING || self.pending.len() + self.active.len() >= self.limit
        {
            return Err(Error::Full);
        }
        if !select::diverse(peers) {
            return Err(Error::Path);
        }
        let carrier = match route {
            BuildRoute::Bootstrap
                if owner != Owner::Router
                    || self.owners.get(&owner).is_some_and(|d| d.outbound > 0) =>
            {
                return Err(Error::Scope);
            }
            BuildRoute::Inbound(id) => {
                let path = self.active.get(&id).ok_or(Error::Unknown)?;
                if path.until <= now {
                    return Err(Error::Expired);
                }
                if path.owner != owner && path.owner != Owner::Router || path.inbound {
                    return Err(Error::Scope);
                }
                if path.gateway.router != link.peer() || link.peer() == peers[0].hash() {
                    return Err(Error::Path);
                }
                Some((path.owner, id))
            }
            _ if link.peer() != peers[0].hash() => return Err(Error::Path),
            _ => None,
        };
        self.room_for_path()?;
        self.settle_indices(1)?;
        let work = self.budget.charge(Class::Control, 32768)?;
        let state = self.budget.charge(
            Class::Control,
            1024 + peers.len() * (std::mem::size_of::<Layer>() + 512),
        )?;
        let mut seen = HashSet::new();
        let mut hops = Vec::with_capacity(peers.len());
        let ms = wall(env)?;
        for peer in peers {
            if peer.hash() == self.local || !seen.insert(peer.hash()) || !eligible(peer, ms) {
                return Err(Error::Path);
            }
            hops.push(Hop {
                hash: peer.hash(),
                receive_id: random(env, |_| true)?.get(),
                public_key: *peer.view().encryption_key(),
            });
        }
        let id = TunnelId(random(env, |n| {
            let t = TunnelId(NonZeroU32::new(n).unwrap());
            !self.active.contains_key(&t)
                && !self.pending.contains_key(&t)
                && !self.transit.contains(&t)
        })?);
        let via = match route {
            BuildRoute::Outbound(id) => Some(id),
            _ => None,
        };
        let direction = match via {
            Some(tunnel) => {
                let reply = self.gateway(tunnel, owner, now)?;
                Direction::Outbound {
                    gateway: reply.router,
                    tunnel_id: reply.tunnel.0.get(),
                }
            }
            None => Direction::Inbound {
                local: self.local,
                receive_id: id.0.get(),
            },
        };
        let reply = random(env, |r| !self.replies.contains_key(&r))?.get();
        let size = match hops.len() {
            1..=3 => 4,
            4 => 5,
            _ => 8,
        };
        let mut entropy = Zeroizing::new([0; build::ENTROPY_LEN]);
        env.fill(&mut entropy[..]);
        let (request, payload) = Request::create_with_bandwidth(
            &hops,
            direction,
            ms / 1000,
            reply,
            size,
            &entropy,
            demand,
        )
        .map_err(Error::Build)?;
        let tag = request.garlic_tag();
        if tag.is_some_and(|t| self.tags.contains_key(&t)) {
            return Err(Error::Random);
        }

        let message = Message {
            kind: MessageType::ShortTunnelBuild,
            id: random(env, |_| true)?.get(),
            expiration_ms: ms.checked_add(60_000).ok_or(Error::Clock)?,
            payload: &payload,
        };
        let wire = if let Some((_, id)) = carrier {
            // Only the gateway may inspect the build. When it is also
            // the outbound endpoint, deliver the short build locally.
            if self.active[&id].hops.last() == Some(&hops[0].hash) {
                message.encode(Header::Standard, 2048)
            } else {
                let mut secret = Zeroizing::new([0; 32]);
                env.fill(&mut secret[..]);
                let body = build::wrap_inbound(&message, &hops[0].public_key, &secret, ms / 1000)
                    .map_err(Error::Build)?;
                Message {
                    kind: MessageType::Garlic,
                    id: random(env, |_| true)?.get(),
                    expiration_ms: message.expiration_ms,
                    payload: &body,
                }
                .encode(Header::Standard, 2048)
            }
        } else {
            message.encode(Header::Short, 2048)
        }
        .map_err(|_| Error::Message)?;
        let gateway = Gateway {
            router: hops[0].hash,
            tunnel: TunnelId(NonZeroU32::new(hops[0].receive_id).unwrap()),
        };
        let path = Path {
            owner,
            grant: None,
            gateway,
            hops: hops.iter().map(|hop| hop.hash).collect(),
            inbound: via.is_none(),
            until: now.checked_add(LIFETIME).ok_or(Error::Clock)?,
            layers: Vec::new(),
            recorded: Allowance::default(),
            slot: SLOTS,
            _charge: state,
        };
        let expires = now.checked_add(BUILD_LIMIT).ok_or(Error::Clock)?;
        let bytes = wire.len();
        let sent = if let Some((scope, outbound)) = carrier {
            let delivery = Delivery::Router(gateway.router);
            self.packets(scope, outbound, now, delivery, &wire)
                .and_then(|mut packets| link.enqueue_tunneled(env, &mut packets))
        } else {
            link.enqueue(env, wire)
        };
        sent.inspect_err(|_| self.upkeep.discarded(bytes))?;
        self.upkeep.queued(bytes);
        self.timers.insert((expires, id));
        if let Some(t) = tag {
            self.tags.insert(t, id);
        }
        self.replies.insert(reply, id);
        self.pending.insert(
            id,
            Pending {
                path,
                request,
                via,
                expires,
                _charge: work,
            },
        );
        self.stats.pending = self.pending.len();
        Ok(id)
    }

    pub fn finish(
        &mut self,
        env: &impl Env,
        link: &impl Transport,
        via: Option<TunnelId>,
        reply: &Message<'_>,
    ) -> Result<TunnelId> {
        self.finish_observed(env, link, via, reply, |_, _, _| {})
    }

    pub(crate) fn finish_observed(
        &mut self,
        env: &impl Env,
        link: &impl Transport,
        via: Option<TunnelId>,
        reply: &Message<'_>,
        finished: impl FnOnce(Owner, TunnelId, Option<recovery::Replies>),
    ) -> Result<TunnelId> {
        if link.generation() != self.generation {
            return Err(Error::Scope);
        }
        let id = match reply.kind {
            MessageType::ShortTunnelBuild | MessageType::OutboundTunnelBuildReply => {
                self.replies.get(&reply.id)
            }
            MessageType::Garlic => self.tags.get(
                reply
                    .payload
                    .get(4..12)
                    .ok_or(Error::Message)?
                    .first_chunk::<8>()
                    .unwrap(),
            ),
            _ => None,
        }
        .copied()
        .ok_or(Error::Unknown)?;
        let pending = self.pending.get(&id).ok_or(Error::Unknown)?;
        if pending.via != via {
            return Err(Error::Scope);
        }
        let now = env.now();
        let response = match via {
            None => &pending.path,
            Some(back) => self.path(back, pending.path.owner, true, now)?,
        };
        if response.hops.last() != Some(&link.peer()) {
            return Err(Error::Scope);
        }
        // Only a scoped reply that consumes a pending entry can complete
        // an attempt. An unmatched or duplicate reply changes no counter.
        let pending = self.take(id).ok_or(Error::Unknown)?;
        let header = if via.is_some() {
            Header::Standard
        } else {
            Header::Short
        };
        self.upkeep.received(header.size() + reply.payload.len());
        let owner = pending.path.owner;
        let mut refused = None;
        let result = pending.authenticate(env, now, reply, |_, replies| refused = Some(replies));
        finished(owner, id, refused);
        let path = result.inspect_err(|error| {
            self.stats.failed(error);
            // An authenticated refusal is a valid response.
            if !matches!(error, Error::Build(build::Error::Rejected { .. })) {
                self.upkeep.discarded(header.size() + reply.payload.len());
            }
        })?;
        self.install(id, path);
        self.stats.success = self.stats.success.saturating_add(1);
        self.stats.consecutive_failures = 0;
        Ok(id)
    }
}

impl Pending {
    fn authenticate(
        mut self,
        env: &impl Env,
        now: Instant,
        reply: &Message<'_>,
        refused: impl FnOnce(Owner, recovery::Replies),
    ) -> Result<Path> {
        if self.expires <= now {
            return Err(Error::Expired);
        }
        let mut codes = build::Replies::default();
        let (keys, grant) = self
            .request
            .finish_with_replies(reply, wall(env)?, &mut codes)
            .inspect_err(|error| {
                // The protocol authenticates every reply slot before
                // attributing a refusal to an individual participant.
                // Every hop's reply counts, agreeing ones included.
                if let build::Error::Rejected { .. } = error {
                    refused(
                        self.path.owner,
                        recovery::Replies::of(&self.path.hops, &codes),
                    );
                }
            })
            .map_err(Error::Build)?;
        self.path.grant = grant.map(|kb| u64::from(kb) * 1000);
        for k in keys.iter().rev() {
            self.path.layers.push(Layer::new(&k.layer_key, &k.iv_key)?);
        }
        Ok(self.path)
    }
}

fn eligible(peer: &Verified, now_ms: u64) -> bool {
    crate::directory::fresh(peer.published_ms(), now_ms) && hop_capable(peer)
}

/// What a hop needs of its record whatever its age: capacity flags that
/// let it take part, and a recent enough version. Read once, when the
/// directory admits it.
pub(crate) fn hop_capable(peer: &Verified) -> bool {
    let ri = peer.view();
    let props = ri.options();
    props
        .get(b"caps")
        .is_some_and(|flags| !flags.iter().any(|c| matches!(c, b'H' | b'U' | b'G')))
        && props
            .get(b"router.version")
            .and_then(version)
            .is_some_and(|v| v >= MIN_ROUTER_VERSION)
}
