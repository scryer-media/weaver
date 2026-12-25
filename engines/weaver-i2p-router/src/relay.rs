// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A single generation's transit tunnels and outgoing messages.
mod build;
pub(crate) use build::Checked;
pub(crate) mod data;
mod queue;
#[cfg(test)]
mod tests;

/// The enabled relay's transit index; its entries are charged with each
/// transit.
pub(crate) const INDEX_BYTES: usize = 128;

use crate::{
    Capabilities, Env, Family, RouterHash,
    budget::{Budget, Charge, Class, Shrink, Storage, ordered_bytes},
    driver::metrics::Discard,
    tcp::{self, Limits, Shared, Tcp},
    tunnels::{Pool, Transport},
    udp::Limit,
    worker::Workers,
};
use bytes::Bytes;
pub use queue::Priority;
use queue::{Bucket, Queues};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use weaver_i2p_proto::{
    build::participate::Role,
    i2np::{self, Header, Message, MessageType},
    noise::X25519,
};

/// The early queue limit protects memory and CPU. This shared limit also
/// sees actual encrypted frame lengths, fragmentation, and SSU2 retries.
pub(crate) struct WireLimit(std::sync::Mutex<Bucket>);

impl WireLimit {
    pub(crate) fn new(now: Instant) -> Self {
        Self(std::sync::Mutex::new(Bucket::new(now, None)))
    }
    pub(crate) fn apply(&self, now: Instant, rate: Option<u64>) {
        if let Ok(mut bucket) = self.0.lock() {
            bucket.apply(now, rate);
        }
    }
    pub(crate) fn admit(&self, now: Instant, bytes: usize, priority: Priority) -> bool {
        self.0.lock().is_ok_and(|mut bucket| match priority {
            Priority::Build => bucket.admit_build(now, bytes),
            Priority::Transit => bucket.admit(now, bytes),
            Priority::Control | Priority::Own => true,
        })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("relay requires an inbound address and a usable datagram route")]
    Route,
    #[error("invalid relay limits")]
    Limits,
    #[error("relay capacity exhausted")]
    Full,
    #[error("relay peer mismatch")]
    Peer,
    #[error("invalid transit message")]
    Invalid,
    #[error("duplicate tunnel request")]
    Duplicate,
    #[error("relay stopped")]
    Stopped,
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
    #[error(transparent)]
    Link(#[from] tcp::Error),
    #[error(transparent)]
    Transit(#[from] data::Error),
}

impl From<crate::RouteFault> for Error {
    fn from(fault: crate::RouteFault) -> Self {
        Self::Link(tcp::Error::Route(fault))
    }
}

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Default, Clone, Copy)]
pub struct Counters {
    pub accepted: u64,
    pub refused: u64,
    pub dropped: u64,
    pub received: u64,
    pub sent: u64,
    #[cfg(test)]
    pub(crate) endpoint_bytes: u64,
    #[cfg(test)]
    pub(crate) gateway_bytes: u64,
    #[cfg(test)]
    pub(crate) expired: u64,
}

const LIFE: Duration = Duration::from_secs(600);
const REFRESH: Duration = Duration::from_secs(39 * 60);
const MAX_TUNNELS: u16 = 25_000;
// Tunnel build options use decimal KB/s. Operator limits are in KiB/s.
const BUILD_KB: u64 = 1000;
const TRANSIT_BYTES: usize = 1536 + size_of::<data::Hop>();
/// Each transit's share of the table, of the tunnel pool's reserved ids
/// and its expiry entry, with room for spare buckets and rehashing.
/// Charged with the transit, so the indexes grow with the tunnels held;
/// the tables shrink as they leave.
const TRANSIT_INDEX: usize =
    4 * (size_of::<(u32, Box<Transit>)>() + 1) + 4 * (size_of::<crate::tunnels::TunnelId>() + 1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Options {
    pub family: Family,
    pub share_percent: u8,
    pub max_tunnels: u16,
    pub stop_after: Duration,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            family: Family::V4,
            share_percent: 80,
            max_tunnels: 1000,
            stop_after: LIFE,
        }
    }
}
impl Options {
    pub(crate) fn validate(self) -> Result<()> {
        if !(10..=90).contains(&self.share_percent)
            || self.max_tunnels > MAX_TUNNELS
            || self.stop_after > LIFE
        {
            return Err(Error::Limits);
        }
        Ok(())
    }
    pub(crate) fn endpoint(self, caps: &Capabilities) -> Result<SocketAddr> {
        self.validate()?;
        let family = caps.family(self.family).ok_or(Error::Route)?;
        let (addr, _) = family.inbound.ok_or(Error::Route)?;
        if caps.route.is_none()
            || Family::of(&addr) != self.family
            || addr.port() == 0
            || family
                .udp_payload_max
                .and_then(|n| Limit::route(self.family, n))
                .is_none()
        {
            return Err(Error::Route);
        }
        Ok(addr)
    }
    fn share(self, limit: Option<u32>) -> Option<u64> {
        limit.map(|k| u64::from(k) * 1024 * u64::from(self.share_percent) / 100)
    }
    fn capacity(self, limits: Limits) -> Option<u64> {
        let cap = limits
            .inbound_kib
            .into_iter()
            .chain(limits.outbound_kib)
            .min();
        self.share(cap)
    }
    fn available(self, limits: Limits) -> u32 {
        self.capacity(limits)
            .map_or(u32::MAX, |n| (n / BUILD_KB) as u32)
    }
    pub(crate) fn tier(self, limits: Limits) -> u8 {
        if self.max_tunnels < 20 {
            return b'L';
        }
        match self.capacity(limits).map_or(u64::MAX, |n| n / 1024) {
            0..12 => b'K',
            12..=48 => b'L',
            49..=64 => b'M',
            65..=128 => b'N',
            129..=256 => b'O',
            257..=2000 => b'P',
            _ => b'X',
        }
    }
}
struct Transit {
    from: RouterHash,
    until: Instant,
    hop: data::Hop,
    limit: Bucket,
    _charge: Charge,
}
pub struct Relay {
    shared: Arc<Shared>,
    workers: Arc<Workers>,
    local: RouterHash,
    key: Arc<X25519>,
    policy: Option<Options>,
    available: u32,
    table: HashMap<u32, Box<Transit>>,
    expiry: BTreeSet<(Instant, u32)>,
    previous: BTreeMap<RouterHash, usize>,
    duplicate: data::replay::Filter,
    starts: VecDeque<(Instant, RouterHash)>,
    starting: BTreeMap<RouterHash, usize>,
    // Control bytes of `starts` and `starting`, as they hold.
    start_bytes: Storage,
    _index: Option<Charge>,
    data: Option<data::Data>,
    input: Bucket,
    queues: Queues,
    stats: Counters,
    shutdown: Option<Instant>,
    publish: Option<Instant>,
    pending: [Option<(RouterHash, u32)>; 3],
}

impl Relay {
    pub(crate) fn new(
        tcp: &Tcp,
        key: X25519,
        policy: Option<Options>,
        limits: Limits,
        now: Instant,
    ) -> Result<Self> {
        let shared = tcp.shared.clone();
        let budget = shared.budget.clone();
        let data = if let Some(p) = policy {
            p.endpoint(&shared.route.caps.borrow())?;
            let bytes = p.share(
                limits
                    .inbound_kib
                    .into_iter()
                    .chain(limits.outbound_kib)
                    .min(),
            );
            Some(data::Data::new(budget.clone(), tcp.hash(), bytes)?)
        } else {
            None
        };
        let duplicate = data::replay::Filter::builds(
            &budget,
            if policy.is_some() {
                Class::Relay
            } else {
                Class::Control
            },
            build::STARTS as u64,
        )?;
        // Only the enabled relay keeps a transit index.
        let index = if policy.is_some() {
            Some(budget.charge(Class::Relay, INDEX_BYTES)?)
        } else {
            None
        };
        let outbound = policy.and_then(|p| p.share(limits.outbound_kib));
        shared.transit.apply(now, outbound);
        let queues = Queues::new(
            budget,
            Bucket::new(now, outbound),
            shared.metrics.transit.clone(),
        );
        Ok(Self {
            local: tcp.hash(),
            shared,
            workers: tcp.workers.clone(),
            key: Arc::new(key),
            policy,
            available: policy.map_or(0, |p| p.available(limits)),
            table: HashMap::new(),
            expiry: BTreeSet::new(),
            previous: BTreeMap::new(),
            duplicate,
            starts: VecDeque::new(),
            starting: BTreeMap::new(),
            start_bytes: Storage::default(),
            _index: index,
            data,
            input: Bucket::new(now, policy.and_then(|p| p.share(limits.inbound_kib))),
            queues,
            stats: Default::default(),
            shutdown: None,
            publish: policy.map(|_| now),
            pending: [None; 3],
        })
    }
    pub(crate) fn apply(&mut self, now: Instant, policy: Options, limits: Limits, republish: bool) {
        self.policy = Some(policy);
        self.available = policy.available(limits);
        self.input.apply(now, policy.share(limits.inbound_kib));
        self.shared
            .transit
            .apply(now, policy.share(limits.outbound_kib));
        self.queues
            .output
            .apply(now, policy.share(limits.outbound_kib));
        if republish {
            self.publish = Some(now);
        }
    }

    pub fn counters(&self) -> Counters {
        self.stats
    }
    pub fn active(&self) -> usize {
        self.table.len()
    }
    /// Ignore acknowledgements for the old record while either transport
    /// is unavailable. A new reachability proof schedules a fresh record.
    pub(crate) fn set_reachable(&mut self, reachable: bool, now: Instant) {
        self.pending.fill(None);
        self.publish = (reachable && !self.draining() && self.policy.is_some()).then_some(now);
    }

    pub fn publication_due(&self, now: Instant) -> bool {
        self.publish.is_some_and(|at| at <= now)
    }
    pub fn next_deadline(&self) -> Option<Instant> {
        [
            self.expiry.first().map(|v| v.0),
            self.data.as_ref().and_then(|d| d.next_deadline()),
            self.duplicate.next_release(),
            self.publish,
            self.shutdown,
            self.queues.deadline(),
        ]
        .into_iter()
        .flatten()
        .min()
    }
    pub fn begin_stop(&mut self, now: Instant) {
        self.publish = None;
        self.pending.fill(None);
        self.shutdown
            .get_or_insert(now + self.policy.map_or(Duration::ZERO, |p| p.stop_after));
    }
    pub(crate) fn draining(&self) -> bool {
        self.shutdown.is_some()
    }
    pub fn stopped(&self) -> bool {
        self.shutdown.is_some() && self.table.is_empty()
    }
    pub fn tick(&mut self, pool: &mut Pool, now: Instant) {
        let force = self.shutdown.is_some_and(|d| d <= now) || self.shared.route.check().is_err();
        if force {
            self.publish = None;
            self.shutdown = Some(now);
        }
        while let Some(&(at, id)) = self.expiry.first() {
            if at > now && !force {
                break;
            }
            self.expiry.pop_first();
            // An emptied tree still holds its root node.
            if self.expiry.is_empty() {
                self.expiry = BTreeSet::new();
            }
            if let Some(tunnel) = self.table.remove(&id) {
                #[cfg(test)]
                if !force && at <= now {
                    self.stats.expired += 1;
                }
                decrement(&mut self.previous, tunnel.from);
            }
            pool.release_transit(id);
            if let Some(data) = &mut self.data {
                self.stats.dropped += data.remove(id) as u64;
            }
        }
        self.end_starts(now);
        self.queues.expire(now, &mut self.stats);
        self.duplicate.release(now);
        if let Some(d) = &mut self.data {
            self.stats.dropped += d.expire(now) as u64;
        }
        if self.table.is_empty() {
            self.stats.dropped += self.queues.clear_transit() as u64;
        }
        // Hand back what departed tunnels left of the table, as their
        // charges were.
        if self.table.len() * 4 <= self.table.capacity() {
            self.table.shrink_to(self.table.len() * 2);
        }
    }
    pub fn enqueue(
        &mut self,
        env: &impl Env,
        peer: RouterHash,
        control: bool,
        bytes: Bytes,
    ) -> Result<()> {
        self.shared.route.check()?;
        let msg = Message::parse(Header::Short, &bytes, 65535).map_err(|_| Error::Invalid)?;
        let ttl = msg.expiration_ms.saturating_sub(tcp::wall(env)?);
        if ttl == 0 {
            return Err(Error::Invalid);
        }
        self.queues.expire(env.now(), &mut self.stats);
        self.queues.push(
            env.now(),
            if control {
                Priority::Control
            } else {
                Priority::Own
            },
            peer,
            bytes,
            Duration::from_millis(ttl),
        )
    }
    pub fn next(&mut self, now: Instant) -> Option<(Priority, RouterHash)> {
        self.queues.first(now, &mut self.stats)
    }
    /// Select a ready peer in priority order, rotating within a priority.
    /// A busy peer remains queued until its link can accept another frame.
    pub fn next_ready(
        &mut self,
        now: Instant,
        mut ready: impl FnMut(RouterHash) -> bool,
    ) -> Option<(Priority, RouterHash)> {
        self.next_lane(now, |_, hash| ready(hash))
    }
    pub(crate) fn next_lane(
        &mut self,
        now: Instant,
        ready: impl FnMut(Priority, RouterHash) -> bool,
    ) -> Option<(Priority, RouterHash)> {
        self.queues.ready(now, &mut self.stats, ready)
    }
    pub fn send(&mut self, env: &impl Env, link: &mut impl Transport) -> Result<bool> {
        self.send_lane(env, link, None)
    }
    pub(crate) fn send_lane(
        &mut self,
        env: &impl Env,
        link: &mut impl Transport,
        priority: Option<Priority>,
    ) -> Result<bool> {
        self.shared.route.check()?;
        if link.generation() != self.shared.route.generation {
            return Err(Error::Route);
        }
        self.queues.send(env, &mut self.stats, link, priority)
    }
    pub async fn forward(
        &mut self,
        env: &mut impl Env,
        pool: &mut Pool,
        link: &impl Transport,
        message: &Message<'_>,
    ) -> Result<()> {
        for wire in self.forward_data(env, link, message)? {
            let nested = Message::parse(Header::Short, &wire, 4352).map_err(|_| Error::Invalid)?;
            self.build(env, pool, link, &nested, true).await?;
        }
        Ok(())
    }
    pub(crate) fn forward_data(
        &mut self,
        env: &mut impl Env,
        link: &impl Transport,
        message: &Message<'_>,
    ) -> Result<Vec<Bytes>> {
        self.shared.route.check()?;
        if link.generation() != self.shared.route.generation {
            return Err(Error::Route);
        }
        let now = env.now();
        let n = message.payload.len() + Header::Short.size();
        let known = message
            .payload
            .first_chunk::<4>()
            .is_some_and(|id| self.table.contains_key(&u32::from_be_bytes(*id)));
        let metrics = &self.shared.metrics;
        if !self.input.admit(now, n + 64) {
            if known {
                metrics.transit.discarded(n);
            } else {
                metrics.unclassified.discarded(Discard::Busy, n);
            }
            self.stats.dropped += 1;
            return Ok(Vec::new());
        }
        if known {
            metrics.transit.received(n);
        } else {
            metrics.unclassified.received(n);
        }
        self.stats.received += n as u64;
        self.process(env, link.peer(), message).inspect_err(|_| {
            if known {
                self.shared.metrics.transit.discarded(n);
            } else {
                self.shared
                    .metrics
                    .unclassified
                    .discarded(Discard::UnknownTunnel, n);
            }
        })
    }
    fn process(
        &mut self,
        env: &mut impl Env,
        from: RouterHash,
        message: &Message<'_>,
    ) -> Result<Vec<Bytes>> {
        let now = env.now();
        let id = u32::from_be_bytes(*message.payload.first_chunk().ok_or(Error::Invalid)?);
        let entry = self.table.get_mut(&id).ok_or(Error::Invalid)?;
        if self.shutdown.is_some_and(|t| t <= now) || entry.until <= now {
            return Err(Error::Stopped);
        }
        if entry.hop.role != Role::Gateway && from != entry.from {
            return Err(Error::Peer);
        }
        let mut builds = Vec::new();
        let data = self.data.as_mut().ok_or(Error::Stopped)?;
        let result = data.process_limited(env, &entry.hop, message, &mut entry.limit);
        self.stats.dropped += data.take_evictions();
        let batch = match result {
            Err(data::Error::Full | data::Error::Budget(_)) => {
                self.shared
                    .metrics
                    .transit
                    .discarded(message.payload.len() + Header::Short.size());
                self.stats.dropped += 1;
                return Ok(builds);
            }
            other => other?,
        };
        let ms = tcp::wall(env)?;
        #[cfg(test)]
        match entry.hop.role {
            Role::Endpoint => self.stats.endpoint_bytes += message.payload.len() as u64,
            Role::Gateway => self.stats.gateway_bytes += message.payload.len() as u64,
            _ => {}
        }
        for item in batch {
            if item.to == self.local {
                // A local reply tunnel may be reached only via its gateway.
                let nested =
                    Message::parse(Header::Short, &item.wire, 65535).map_err(|_| Error::Invalid)?;
                if from == self.local {
                    return Err(Error::Invalid);
                }
                if matches!(
                    nested.kind,
                    MessageType::ShortTunnelBuild
                        | MessageType::VariableTunnelBuild
                        | MessageType::TunnelBuild
                        | MessageType::Garlic
                ) {
                    builds.push(item.wire);
                    continue;
                }
                if nested.kind != MessageType::TunnelGateway {
                    return Err(Error::Invalid);
                }
                self.process(env, self.local, &nested)?;
            } else {
                let msg =
                    Message::parse(Header::Short, &item.wire, 65535).map_err(|_| Error::Invalid)?;
                let ttl = i2np::deadline_ms(msg.expiration_ms)
                    .saturating_add(1)
                    .saturating_sub(ms);
                let bytes = item.wire.len();
                if ttl == 0
                    || self
                        .queues
                        .push(
                            now,
                            Priority::Transit,
                            item.to,
                            item.wire,
                            Duration::from_millis(ttl),
                        )
                        .is_err()
                {
                    self.shared.metrics.transit.discarded(bytes);
                    self.stats.dropped += 1;
                }
            }
        }
        Ok(builds)
    }
}

fn decrement(counts: &mut BTreeMap<RouterHash, usize>, peer: RouterHash) {
    if let Some(count) = counts.get_mut(&peer) {
        *count -= 1;
        if *count == 0 {
            counts.remove(&peer);
            // An emptied tree still holds its root node.
            if counts.is_empty() {
                *counts = BTreeMap::new();
            }
        }
    }
}

impl Relay {
    pub(crate) fn retry_publication(&mut self, now: Instant) {
        if self.publication_due(now) {
            self.publish = Some(now + Duration::from_secs(1));
            self.pending.fill(None);
        }
    }

    /// Floodfills acknowledge nonzero tokens directly to this router.
    /// Never use an address owner or address directory for publication.
    #[cfg(test)]
    pub(crate) async fn publish(
        &mut self,
        env: &mut impl Env,
        signed: Bytes,
        targets: &[RouterHash],
    ) -> Result<usize> {
        if !self.publication_due(env.now()) {
            return Ok(0);
        }
        self.retry_publication(env.now());
        if targets.iter().take(3).all(|target| *target == self.local) {
            return Ok(0);
        }
        let route = &self.shared.route;
        route.check()?;
        let gzip = route
            .guard_job(self.workers.run(route.generation, 65536, move || {
                weaver_i2p_proto::ssu2::packet::gzip_record(&signed)
                    .map_err(|_| tcp::Error::Signature)
            }))
            .await??;
        self.publish_compressed(env, gzip, targets)
    }

    pub(crate) fn publish_compressed(
        &mut self,
        env: &mut impl Env,
        gzip: Vec<u8>,
        targets: &[RouterHash],
    ) -> Result<usize> {
        self.shared.route.check()?;
        if self.draining() {
            return Err(Error::Stopped);
        }
        let now = env.now();
        let ms = tcp::wall(env)?;
        let mut queued = 0;
        let mut failure = None;
        for &target in targets.iter().take(3) {
            if target == self.local
                || self
                    .pending
                    .iter()
                    .flatten()
                    .any(|(peer, _)| *peer == target)
            {
                continue;
            }
            let mut rng = [0; 8];
            env.fill(&mut rng);
            let mut body = Vec::with_capacity(gzip.len() + 75);
            body.extend_from_slice(self.local.as_bytes());
            body.push(0);
            let token = u32::from_be_bytes(*rng.first_chunk().unwrap()).max(1);
            body.extend_from_slice(&token.to_be_bytes());
            body.extend_from_slice(&[0; 4]);
            body.extend_from_slice(self.local.as_bytes());
            body.extend_from_slice(&(gzip.len() as u16).to_be_bytes());
            body.extend_from_slice(&gzip);
            let wire = Message {
                kind: MessageType::DatabaseStore,
                id: u32::from_be_bytes(*rng.last_chunk().unwrap()),
                expiration_ms: ms.saturating_add(30_000),
                payload: &body,
            }
            .encode(Header::Short, 8192)
            .map_err(|_| Error::Invalid)?;
            let bytes = wire.len();
            match self
                .enqueue(env, target, true, wire.into())
                .inspect_err(|_| self.shared.metrics.direct_directory.discarded(bytes))
            {
                Ok(()) => self.shared.metrics.direct_directory.queued(bytes),
                Err(error @ (Error::Full | Error::Budget(_))) => {
                    failure = Some(error);
                    continue;
                }
                Err(error) => return Err(error),
            }
            self.pending[queued] = Some((target, token));
            queued += 1;
        }
        if queued > 0 {
            self.publish = Some(now + Duration::from_secs(10));
        } else if let Some(error) = failure {
            return Err(error);
        }
        Ok(queued)
    }

    /// Retry on the short deadline until a selected floodfill confirms
    /// this exact publication on the authenticated route.
    pub fn acknowledge(
        &mut self,
        env: &impl Env,
        link: &impl Transport,
        message: &Message<'_>,
    ) -> Result<bool> {
        self.shared.route.check()?;
        if link.generation() != self.shared.route.generation {
            return Err(Error::Route);
        }
        let now = env.now();
        if message.kind != MessageType::DeliveryStatus
            || message.payload.len() != 12
            || i2np::expired(message.expiration_ms, tcp::wall(env)?)
            || self.publish.is_none_or(|due| now >= due)
        {
            return Ok(false);
        }
        let token = u32::from_be_bytes(*message.payload.first_chunk().unwrap());
        if !self.pending.contains(&Some((link.peer(), token))) {
            return Ok(false);
        }
        self.pending.fill(None);
        self.shared
            .metrics
            .direct_directory
            .received(Header::Short.size() + message.payload.len());
        self.publish = Some(now + REFRESH);
        Ok(true)
    }
}
