// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Only records obtained in the router's own name can enter the persistent
//! directory. A destination owns a separate, non-persistent set of records.

use crate::{
    Delta, DestHash, Generation, NETWORK, ROUTER_INFO_MAX, RouterHash, RouterInfoBytes,
    StoredRouter, UnixSeconds,
    budget::{Budget, Charge, Class},
};
use bytes::Bytes;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use weaver_i2p_proto::{record::RouterInfo, routing};

pub mod lookup;

/// The oldest record kept, and the oldest loaded from our own store.
pub const MAX_AGE_SECS: u64 = 30 * 86400;
/// The oldest record accepted from any other source.
pub const NETWORK_AGE_SECS: u64 = 27 * 3600;
const ROUTERS: usize = routing::MAX_PEERS;
/// i2pd's `NETDB_MIN_ROUTERS` and `NETDB_MIN_FLOODFILLS`: the window never
/// leaves fewer routers or floodfills than these to select from.
const WINDOW_ROUTERS: usize = 90;
const WINDOW_FLOODFILLS: usize = 5;
/// i2pd's `NETDB_MIN_EXPIRATION_TIMEOUT`, and the uptime before the window
/// narrows (`SSU2_TO_INTRODUCER_SESSION_DURATION`).
const WINDOW_MIN_SECS: u64 = 90 * 60;
const WINDOW_UPTIME_SECS: u64 = 3600;
/// How often the window is worked out again, as i2pd's netDb pass.
const WINDOW_EVERY_MS: u64 = 60_000;
const ADDRESS_ROUTERS: usize = 256;
const FORMAT: u32 = 1;

/// The oldest version a floodfill is asked to store or look up a record
/// under, as i2pd and Java I2P both require.
pub(crate) const MIN_FLOODFILL_VERSION: [u16; 3] = [0, 9, 62];

pub(crate) fn fresh(published_ms: u64, now_ms: u64) -> bool {
    !weaver_i2p_proto::record::too_new(published_ms, now_ms)
        && now_ms.saturating_sub(published_ms) <= MAX_AGE_SECS * 1000
}

/// The transports of a record, as i2pd reads them (`RouterInfo.cpp:369-424`):
/// what it can dial (`supported`), what others can reach it on, directly or
/// through SSU2 introducers (`reachable`), and what it publishes an address
/// for (`published`). An address counts only with the keys a dialer needs:
/// NTCP2 with its static key, SSU2 version 2 with its static and intro keys.
/// Worked out once at admission, so a draw compares bits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Transports {
    pub supported: u8,
    pub reachable: u8,
    pub published: u8,
}

impl Transports {
    pub const NTCP2_V4: u8 = 1;
    pub const NTCP2_V6: u8 = 2;
    pub const SSU2_V4: u8 = 4;
    pub const SSU2_V6: u8 = 8;
    pub const V4: u8 = Self::NTCP2_V4 | Self::SSU2_V4;
    pub const V6: u8 = Self::NTCP2_V6 | Self::SSU2_V6;
    /// No constraint: a directory with no route does not know our own.
    pub const ANY: Self = Self {
        supported: 15,
        reachable: 15,
        published: 15,
    };

    fn of(ri: &weaver_i2p_proto::record::VerifiedRouterInfo<'_>, now_ms: u64) -> Self {
        use crate::tcp::record::number;
        use std::net::IpAddr;
        let mut t = Self {
            supported: 0,
            reachable: 0,
            published: 0,
        };
        for address in ri.addresses() {
            let opts = address.options;
            let ssu2 = match address.transport {
                b"SSU2" => true,
                b"NTCP2" => false,
                _ => continue,
            };
            let v2 = opts
                .get(b"v")
                .is_some_and(|v| v.split(|&c| c == b',').any(|x| x == b"2"));
            if opts.get(b"s").is_none() || ssu2 && (!v2 || opts.get(b"i").is_none()) {
                continue;
            }
            let (v4, v6) = if ssu2 {
                (Self::SSU2_V4, Self::SSU2_V6)
            } else {
                (Self::NTCP2_V4, Self::NTCP2_V6)
            };
            let host = opts
                .get(b"host")
                .and_then(|h| number::<IpAddr>(h).ok())
                .filter(|ip| !ip.is_unspecified());
            let port = opts
                .get(b"port")
                .and_then(|p| number::<u16>(p).ok())
                .is_some_and(|p| p != 0);
            let caps = opts.get(b"caps").unwrap_or_default();
            let family = |ip: IpAddr| if ip.is_ipv4() { v4 } else { v6 };
            match host {
                Some(ip) if port => {
                    t.supported |= family(ip);
                    t.published |= family(ip);
                }
                _ => {
                    let mut bits = 0;
                    if caps.contains(&b'4') {
                        bits |= v4;
                    }
                    if caps.contains(&b'6') {
                        bits |= v6;
                    }
                    if let Some(ip) = host {
                        bits |= family(ip);
                    }
                    // An NTCP2 address without host or caps is most likely
                    // IPv4, as i2pd takes it.
                    if bits == 0 && !ssu2 {
                        bits = v4;
                    }
                    t.supported |= bits;
                    if ssu2 && introduced(opts, now_ms / 1000) {
                        t.reachable |= bits;
                    }
                }
            }
        }
        t.reachable |= t.published;
        t
    }

    /// Our own transports on the route: TCP on each family it carries, UDP
    /// where it fits, published where others can reach us.
    pub(crate) fn local(caps: &crate::Capabilities) -> Self {
        let mut t = Self {
            supported: 0,
            reachable: 0,
            published: 0,
        };
        for (family, v4) in [(crate::Family::V4, true), (crate::Family::V6, false)] {
            let Some(c) = caps.family(family) else {
                continue;
            };
            let (tcp, udp) = if v4 {
                (Self::NTCP2_V4, Self::SSU2_V4)
            } else {
                (Self::NTCP2_V6, Self::SSU2_V6)
            };
            let bits = tcp | if c.udp_payload_max.is_some() { udp } else { 0 };
            t.supported |= bits;
            if c.inbound.is_some() {
                t.published |= bits;
            }
        }
        t.reachable = t.published;
        t
    }

    /// i2pd's `IsReachableFrom`: `other` can open a link to this router.
    pub(crate) fn reachable_from(self, other: Self) -> bool {
        self.reachable & other.supported != 0
    }

    /// i2pd's `IsNAT2NATOnly`: neither side publishes an address the
    /// other can dial.
    pub(crate) fn nat_to_nat(self, other: Self) -> bool {
        self.published & other.supported == 0 && other.published & self.supported == 0
    }

    /// The two adjacent hops `from` then `to` can carry a tunnel's traffic.
    pub(crate) fn link(from: Self, to: Self) -> bool {
        to.reachable_from(from) && !to.nat_to_nat(from)
    }

    /// i2pd's `IsEligibleFloodfill`: a floodfill publishes an IPv4 address,
    /// or is reachable on IPv4 and publishes an IPv6 one, so that routers
    /// on either family can store to it and ask it.
    fn floodfill(self) -> bool {
        self.published & Self::V4 != 0
            || self.reachable & Self::V4 != 0 && self.published & Self::V6 != 0
    }
}

/// An SSU2 address names an introducer that has not expired.
fn introduced(opts: weaver_i2p_proto::record::Mapping<'_>, now: u64) -> bool {
    (0..3u8).any(|n| {
        let key = [b'i', b'h', b'0' + n];
        let exp = [b'i', b'e', b'x', b'p', b'0' + n];
        opts.get(&key).is_some()
            && opts
                .get(&exp)
                .and_then(|e| crate::tcp::record::number::<u64>(e).ok())
                .is_none_or(|e| e > now)
    })
}

/// The first three numbers of a dotted version.
pub(crate) fn version(text: &[u8]) -> Option<[u16; 3]> {
    let mut parts = std::str::from_utf8(text).ok()?.split('.');
    let mut numbers = [0u16; 3];
    for component in &mut numbers {
        *component = parts.next()?.parse().ok()?;
    }
    Some(numbers)
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Link(#[from] crate::tcp::Error),
    #[error("directory budget exhausted")]
    Budget(#[from] crate::budget::Error),
    #[error("malformed router record or invalid signature")]
    Record,
    #[error("wrong network")]
    Network,
    #[error("record outside the freshness window")]
    Date,
    #[error("directory capacity reached")]
    Full,
    #[error("invalid directory selection")]
    Selection,
    #[error("reply does not belong to a pending request")]
    Unsolicited,
    #[error("the route changed")]
    Route,
    #[error("verification queue unavailable")]
    Worker,
}

type Result<T> = std::result::Result<T, Error>;

/// No borrowed subranges of the archive or inbound frame survive admission.
pub struct Verified {
    hash: RouterHash,
    published_ms: u64,
    floodfill: bool,
    low_bandwidth: bool,
    severe_congestion: bool,
    moderate_congestion: bool,
    transports: Transports,
    // Published within NETWORK_AGE_SECS of verification.
    recent: bool,
    info: weaver_i2p_proto::record::SignedRecord,
}

impl Verified {
    /// Share the immutable wire proof with an in-flight dial. Keep this
    /// private to the router so address directories cannot export records.
    pub(crate) fn for_dial(&self) -> Self {
        Self {
            hash: self.hash,
            published_ms: self.published_ms,
            floodfill: self.floodfill,
            low_bandwidth: self.low_bandwidth,
            severe_congestion: self.severe_congestion,
            moderate_congestion: self.moderate_congestion,
            transports: self.transports,
            recent: self.recent,
            info: self.info.clone(),
        }
    }

    /// Call on a verification worker. Signature and metadata are checked
    /// together once, before the record can influence a lookup.
    pub fn parse(wire: Bytes, now_ms: u64) -> Result<Self> {
        let ri = RouterInfo::parse(&wire, ROUTER_INFO_MAX)
            .and_then(RouterInfo::verify)
            .map_err(|_| Error::Record)?;
        Self::from_checked(ri, now_ms)
    }

    pub(crate) fn from_checked(
        ri: weaver_i2p_proto::record::VerifiedRouterInfo<'_>,
        now_ms: u64,
    ) -> Result<Self> {
        let props = ri.options();
        if props.get(b"netId") != Some(NETWORK.to_string().as_bytes()) {
            return Err(Error::Network);
        }
        let published_ms = ri.published_ms();
        if !fresh(published_ms, now_ms) {
            return Err(Error::Date);
        }
        let caps = props.get(b"caps").unwrap_or_default();
        // Decided once here, so store, lookup and verify all skip a
        // floodfill too old to hold the records they send. A DSA signing
        // key never reaches this point: RouterInfo::parse refuses it.
        let current = props
            .get(b"router.version")
            .and_then(version)
            .is_some_and(|v| v >= MIN_FLOODFILL_VERSION);
        let transports = Transports::of(&ri, now_ms);
        let floodfill = caps.contains(&b'f')
            && !caps.contains(&b'H')
            && !caps.contains(&b'U')
            && current
            && transports.floodfill();
        Ok(Self {
            hash: ri.hash(),
            published_ms,
            floodfill,
            low_bandwidth: caps.contains(&b'K'),
            severe_congestion: caps.contains(&b'E'),
            moderate_congestion: caps.contains(&b'D'),
            transports,
            recent: now_ms.saturating_sub(published_ms) <= NETWORK_AGE_SECS * 1000,
            info: ri.retain(),
        })
    }

    /// Avoid reparsing signed records for every peer in a bounded draw.
    /// As i2pd's `IsHighCongestion`: a D router is congested for a client
    /// tunnel only, an E router while its record is under 15 minutes old.
    pub(crate) fn constrained(&self, now_ms: u64, client: bool) -> bool {
        self.low_bandwidth
            || client && self.moderate_congestion
            || self.severe_congestion && now_ms.saturating_sub(self.published_ms) < 15 * 60 * 1000
    }

    pub fn hash(&self) -> RouterHash {
        self.hash
    }
    pub fn published_ms(&self) -> u64 {
        self.published_ms
    }
    pub fn is_floodfill(&self) -> bool {
        self.floodfill
    }
    pub(crate) fn transports(&self) -> Transports {
        self.transports
    }
    /// Published within NETWORK_AGE_SECS when it was verified.
    pub(crate) fn recent(&self) -> bool {
        self.recent
    }
    pub fn wire(&self) -> &Bytes {
        self.info.wire()
    }
    pub(crate) fn view(&self) -> weaver_i2p_proto::record::VerifiedRouterInfo<'_> {
        self.info.view()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    Bootstrap,
    Direct,
    RouterLookup,
    Restored,
    Address(DestHash),
}

/// The transport a dial to a router uses.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Transport {
    Ntcp2,
    Ssu2,
}

impl Transport {
    pub(crate) fn other(self) -> Self {
        match self {
            Self::Ntcp2 => Self::Ssu2,
            Self::Ssu2 => Self::Ntcp2,
        }
    }
}

struct Entry {
    record: Verified,
    source: Source,
    floodfill_index: Option<usize>,
    direct_floodfill: bool,
    // Published within NETWORK_AGE_SECS, as of the last age sweep.
    current: bool,
    // The index in the current floodfill list, for a current floodfill.
    current_index: Option<usize>,
    // Admission order, in memory only. A newer record of the same router
    // keeps the order of the first; an evicted router is admitted afresh.
    admitted: u64,
    // The transport the last outbound link to this router came up on, in
    // memory only. A newer record of the same router keeps it.
    worked: Option<Transport>,
    position: usize,
    persisted: bool,
    // None occupies one of the maximum-size slots charged with the indices.
    bytes: Option<Arc<Charge>>,
}

struct Records {
    // Reserve metadata separately from variable-length payloads. This also
    // accounts for capacity retained by the indices after eviction.
    _indices: Charge,
    budget: Budget,
    limit: usize,
    slots: usize,
    occupied: BTreeSet<(u64, RouterHash)>,
    rows: HashMap<RouterHash, Entry>,
    oldest: BTreeSet<(u64, RouterHash)>,
    // The first direct_floodfills entries are dialable on this generation.
    floodfills: Vec<RouterHash>,
    route: Option<crate::Capabilities>,
    direct_floodfills: usize,
    // The records published within NETWORK_AGE_SECS. Records leave as
    // they age past it, oldest first, so the sweep never scans.
    current: BTreeSet<(u64, RouterHash)>,
    // The current floodfills, ordered as floodfills: the first
    // current_direct entries are dialable on this generation.
    current_floodfills: Vec<RouterHash>,
    current_direct: usize,
    peers: Vec<RouterHash>,
    removed: HashSet<RouterHash>,
    dirty: HashSet<RouterHash>,
    lookup: lookup::State,
    // The admission sequence the next new router receives.
    admissions: u64,
    // The first age sweep, taken as the router's start.
    started_ms: Option<u64>,
    window: Window,
}

/// The records hop and floodfill selection draw from: published since a
/// cutoff that narrows as the directory grows, as i2pd's netDb expiry
/// (`NetDb.cpp:682-770`). Until an hour of uptime, or with 90 routers or
/// fewer, it is NETWORK_AGE_SECS. It never leaves fewer than 90 routers
/// or 5 floodfills: the cutoff stops at the 90th newest router and the 5th
/// newest floodfill. Stored records stay for the full MAX_AGE_SECS, so a
/// restart can still seed from them.
#[derive(Clone, Copy, Default)]
struct Window {
    hops_ms: u64,
    floodfills_ms: u64,
    due_ms: u64,
}

impl Records {
    fn new(budget: Budget, limit: usize, route: Option<crate::Capabilities>) -> Result<Self> {
        // Expiry must leave enough room to import a fresh working set
        // even if address directories have consumed every spare byte.
        let slots = if route.is_some() && budget.has_reseed_reserve() {
            limit.min(crate::driver::MIN_KNOWN)
        } else {
            0
        };
        let indices = budget.charge(
            Class::Directory,
            limit * 576 + slots * (ROUTER_INFO_MAX + 32),
        )?;
        Ok(Self {
            _indices: indices,
            budget,
            limit,
            slots,
            occupied: BTreeSet::new(),
            rows: HashMap::new(),
            oldest: BTreeSet::new(),
            floodfills: Vec::new(),
            lookup: lookup::State::new(route.is_some()),
            route,
            direct_floodfills: 0,
            current: BTreeSet::new(),
            current_floodfills: Vec::new(),
            current_direct: 0,
            peers: Vec::with_capacity(limit),
            removed: HashSet::new(),
            dirty: HashSet::new(),
            admissions: 0,
            started_ms: None,
            window: Window::default(),
        })
    }

    fn reindex(&mut self, list: List, moved: impl IntoIterator<Item = (RouterHash, usize)>) {
        for (hash, i) in moved {
            let entry = self.rows.get_mut(&hash).expect("indexed peer");
            match list {
                List::All => entry.floodfill_index = Some(i),
                List::Current => entry.current_index = Some(i),
            }
        }
    }

    fn list(&mut self, list: List) -> (&mut Vec<RouterHash>, &mut usize) {
        match list {
            List::All => (&mut self.floodfills, &mut self.direct_floodfills),
            List::Current => (&mut self.current_floodfills, &mut self.current_direct),
        }
    }

    // Adds a floodfill whose own row is not yet present, keeping the
    // dialable ones first, and returns its index.
    fn add_floodfill(&mut self, list: List, hash: RouterHash, direct: bool) -> usize {
        let (hashes, front) = self.list(list);
        let last = hashes.len();
        hashes.push(hash);
        if !direct {
            return last;
        }
        let i = *front;
        *front += 1;
        hashes.swap(i, last);
        let moved = (i != last).then(|| (hashes[last], last));
        self.reindex(list, moved);
        i
    }

    // Removes the floodfill at `i` after its own row has left.
    fn remove_floodfill(&mut self, list: List, mut i: usize, direct: bool) {
        let (hashes, front) = self.list(list);
        let mut moved = [None, None];
        if direct {
            *front -= 1;
            if *front != i {
                hashes.swap(*front, i);
                moved[0] = Some((hashes[i], i));
            }
            i = *front;
        }
        hashes.swap_remove(i);
        moved[1] = hashes.get(i).map(|&hash| (hash, i));
        self.reindex(list, moved.into_iter().flatten());
    }

    // Works out the selection window, at most once a minute. Bounded: the
    // 90 newest rows and one pass over the floodfills.
    fn narrow(&mut self, now_ms: u64) {
        let started = *self.started_ms.get_or_insert(now_ms);
        if now_ms < self.window.due_ms {
            return;
        }
        let total = self.rows.len() as u64;
        let span = if total > WINDOW_ROUTERS as u64
            && now_ms.saturating_sub(started) > WINDOW_UPTIME_SECS * 1000
        {
            WINDOW_MIN_SECS + (NETWORK_AGE_SECS - WINDOW_MIN_SECS) * WINDOW_ROUTERS as u64 / total
        } else {
            NETWORK_AGE_SECS
        };
        let cutoff = now_ms.saturating_sub(span * 1000);
        let routers = self
            .oldest
            .iter()
            .rev()
            .nth(WINDOW_ROUTERS - 1)
            .map_or(0, |&(date, _)| date);
        let mut newest = [0u64; WINDOW_FLOODFILLS];
        for hash in &self.floodfills {
            let date = self.rows[hash].record.published_ms;
            if date > newest[WINDOW_FLOODFILLS - 1] {
                newest[WINDOW_FLOODFILLS - 1] = date;
                newest.sort_unstable_by(|a, b| b.cmp(a));
            }
        }
        self.window = Window {
            hops_ms: cutoff.min(routers),
            floodfills_ms: cutoff.min(newest[WINDOW_FLOODFILLS - 1]),
            due_ms: now_ms.saturating_add(WINDOW_EVERY_MS),
        };
    }

    // Demotes the records that aged past NETWORK_AGE_SECS, oldest first.
    fn age(&mut self, now_ms: u64) {
        self.narrow(now_ms);
        let cutoff = now_ms.saturating_sub(NETWORK_AGE_SECS * 1000);
        while let Some(&(date, id)) = self.current.first() {
            if date >= cutoff {
                break;
            }
            self.current.pop_first();
            let entry = self.rows.get_mut(&id).expect("current row");
            entry.current = false;
            let direct = entry.direct_floodfill;
            if let Some(i) = entry.current_index.take() {
                self.remove_floodfill(List::Current, i, direct);
            }
        }
    }

    // The nearest floodfills, current ones before any older one. The
    // older ones only fill what the current ones cannot.
    fn closest(
        &self,
        target: &[u8; 32],
        seconds: u64,
        count: usize,
        direct: bool,
    ) -> Result<Vec<RouterHash>> {
        let (current, all) = if direct {
            (
                &self.current_floodfills[..self.current_direct],
                &self.floodfills[..self.direct_floodfills],
            )
        } else {
            (&self.current_floodfills[..], &self.floodfills[..])
        };
        // Inside the window first, then the rest of the current ones, then
        // the older ones, each by distance.
        let cutoff = self.window.floodfills_ms;
        let windowed: Vec<RouterHash>;
        let first = if current
            .iter()
            .any(|hash| self.rows[hash].record.published_ms < cutoff)
        {
            windowed = current
                .iter()
                .copied()
                .filter(|hash| self.rows[hash].record.published_ms >= cutoff)
                .collect();
            &windowed[..]
        } else {
            current
        };
        let mut peers =
            routing::closest(target, seconds, first, count).map_err(|_| Error::Selection)?;
        for (more, seen) in [(current, first.len()), (all, current.len())] {
            if peers.len() >= count || more.len() <= seen {
                continue;
            }
            let more =
                routing::closest(target, seconds, more, count).map_err(|_| Error::Selection)?;
            let room = count - peers.len();
            let fresh: Vec<_> = more
                .into_iter()
                .filter(|hash| !peers.contains(hash))
                .take(room)
                .collect();
            peers.extend(fresh);
        }
        Ok(peers)
    }

    fn remove(&mut self, hash: RouterHash) -> bool {
        let Some(entry) = self.rows.remove(&hash) else {
            return false;
        };
        self.oldest.remove(&(entry.record.published_ms, hash));
        if entry.bytes.is_none() {
            self.occupied.remove(&(entry.record.published_ms, hash));
        }
        self.peers.swap_remove(entry.position);
        if let Some(moved) = self.peers.get(entry.position) {
            self.rows.get_mut(moved).expect("peer index").position = entry.position;
        }
        if let Some(i) = entry.floodfill_index {
            self.remove_floodfill(List::All, i, entry.direct_floodfill);
        }
        if entry.current {
            self.current.remove(&(entry.record.published_ms, hash));
        }
        if let Some(i) = entry.current_index {
            self.remove_floodfill(List::Current, i, entry.direct_floodfill);
        }
        self.dirty.remove(&hash);
        if entry.persisted {
            self.removed.insert(hash);
        }
        true
    }

    fn insert(&mut self, record: Verified, source: Source) -> Result<bool> {
        // A peer must hand over a current record. A reseed and our own
        // store hold records by nature older than a day: their age was
        // judged once, at verification.
        let from_peer = match source {
            Source::Direct | Source::RouterLookup | Source::Address(_) => true,
            Source::Bootstrap | Source::Restored => false,
        };
        if from_peer && !record.recent {
            return Err(Error::Date);
        }
        let hash = record.hash;
        let age_key = (record.published_ms, hash);
        if self
            .rows
            .get(&hash)
            .is_some_and(|old| old.record.published_ms >= record.published_ms)
        {
            return Ok(false);
        }
        let replacing = self.rows.contains_key(&hash);
        let admitted = self.rows.get(&hash).map(|old| old.admitted);
        let worked = self.rows.get(&hash).and_then(|old| old.worked);
        let reuse_slot = self.rows.get(&hash).is_some_and(|old| old.bytes.is_none());
        // Check transport compatibility once on admission. The route is
        // generation-scoped, and selection never needs to parse the records.
        let direct_floodfill = record.floodfill
            && self.route.as_ref().is_none_or(|caps| {
                crate::tcp::record::dialable(&record, caps) || crate::udp::dialable(&record, caps)
            });
        let bytes = record.wire().len() + 32;
        // Eviction is local to this owner. Pressure in one destination
        // cannot evict another destination's peers.
        let charge = loop {
            let mut pressured = false;
            if self.rows.len() < self.limit || replacing {
                if reuse_slot || self.occupied.len() < self.slots {
                    break None;
                }
                match self.budget.charge(Class::Directory, bytes) {
                    Ok(c) => break Some(Arc::new(c)),
                    Err(error) if self.rows.is_empty() => return Err(error.into()),
                    Err(_) => pressured = true,
                }
            }
            // A newer incompatible record cannot evict the sole way back
            // into the network. A signed update of that identity still wins.
            let protect = self.route.is_some() && !direct_floodfill && self.direct_floodfills == 1;
            let victim = |index: &BTreeSet<(u64, RouterHash)>| {
                index
                    .iter()
                    .take(2)
                    .copied()
                    .find(|&(_, id)| !protect || id == hash || !self.rows[&id].direct_floodfill)
            };
            let Some((mut date, mut id)) = victim(&self.oldest) else {
                return Ok(false);
            };
            // Test the eligible victim, which may follow a protected peer.
            // A pinned row cannot release bytes, so rotate a working slot.
            if pressured
                && self.rows[&id]
                    .bytes
                    .as_ref()
                    .is_some_and(|c| Arc::strong_count(c) > 1)
            {
                let Some(next) = victim(&self.occupied) else {
                    return Ok(false);
                };
                (date, id) = next;
            }
            let first_direct =
                self.route.is_some() && direct_floodfill && self.direct_floodfills == 0;
            if !first_direct && (date, id) >= age_key {
                return Ok(false);
            }
            self.remove(id);
        };
        self.remove(hash);
        if charge.is_none() {
            self.occupied.insert(age_key);
        }
        let persisted = self.removed.remove(&hash) || source == Source::Restored;
        let dirty = !matches!(source, Source::Restored | Source::Address(_));
        if dirty {
            self.dirty.insert(hash);
        }
        let floodfill_index = record
            .floodfill
            .then(|| self.add_floodfill(List::All, hash, direct_floodfill));
        // Judged at verification; the next age sweep demotes it if it has
        // aged since.
        let current = record.recent;
        let current_index = (current && record.floodfill)
            .then(|| self.add_floodfill(List::Current, hash, direct_floodfill));
        if current {
            self.current.insert(age_key);
        }
        self.oldest.insert(age_key);
        self.peers.push(hash);
        let admitted = admitted.unwrap_or_else(|| {
            self.admissions += 1;
            self.admissions - 1
        });
        self.rows.insert(
            hash,
            Entry {
                admitted,
                worked,
                position: self.peers.len() - 1,
                record,
                source,
                persisted,
                floodfill_index,
                direct_floodfill,
                current,
                current_index,
                bytes: charge,
            },
        );
        Ok(true)
    }

    fn expire(&mut self, now_ms: u64) {
        self.lookup.expire(now_ms);
        let cutoff = now_ms.saturating_sub(MAX_AGE_SECS * 1000);
        while let Some(&(date, id)) = self.oldest.first() {
            if date >= cutoff {
                break;
            }
            self.remove(id);
        }
        self.age(now_ms);
    }
}

#[derive(Clone, Copy)]
enum List {
    All,
    Current,
}

/// Persistable router records. There is deliberately no generic public
/// insert operation taking an arbitrary source.
pub struct Directory(Records);

impl Directory {
    pub(crate) fn at(&self, i: usize) -> &Verified {
        &self.0.rows[&self.0.peers[i]].record
    }
    pub fn new(budget: Budget) -> Result<Self> {
        Ok(Self(Records::new(budget, ROUTERS, None)?))
    }
    pub(crate) fn routed(budget: Budget, caps: crate::Capabilities) -> Result<Self> {
        Ok(Self(Records::new(budget, ROUTERS, Some(caps))?))
    }
    pub(crate) fn has_direct_floodfill(&self) -> bool {
        self.0.direct_floodfills != 0
    }
    /// A floodfill dialable on this route and published within
    /// NETWORK_AGE_SECS, as of the last age sweep.
    pub(crate) fn has_current_direct_floodfill(&self) -> bool {
        self.0.current_direct != 0
    }
    pub fn len(&self) -> usize {
        self.0.rows.len()
    }
    /// The routers published within NETWORK_AGE_SECS, as of the last age
    /// sweep.
    pub fn current(&self) -> usize {
        self.0.current.len()
    }
    /// The floodfills among `current`.
    pub(crate) fn current_floodfills(&self) -> usize {
        self.0.current_floodfills.len()
    }
    /// The oldest publication date hop selection draws from.
    pub(crate) fn hop_cutoff(&self) -> u64 {
        self.0.window.hops_ms
    }
    /// Demotes the records that aged past NETWORK_AGE_SECS. Nothing is
    /// removed or written.
    pub(crate) fn age(&mut self, now_ms: u64) {
        self.0.age(now_ms)
    }
    pub fn iter(&self) -> impl Iterator<Item = &Verified> {
        self.0.rows.values().map(|entry| &entry.record)
    }
    pub fn is_empty(&self) -> bool {
        self.0.rows.is_empty()
    }
    pub fn contains(&self, hash: &RouterHash) -> bool {
        self.0.rows.contains_key(hash)
    }
    pub fn get(&self, hash: &RouterHash) -> Option<&Verified> {
        self.0.rows.get(hash).map(|e| &e.record)
    }
    pub fn source(&self, hash: &RouterHash) -> Option<Source> {
        self.0.rows.get(hash).map(|e| e.source)
    }
    /// The admission sequence the next new router will receive. Every
    /// router present now has a lower one.
    pub(crate) fn sequence(&self) -> u64 {
        self.0.admissions
    }
    /// The admission sequence of a present router.
    pub(crate) fn admitted(&self, hash: &RouterHash) -> Option<u64> {
        self.0.rows.get(hash).map(|e| e.admitted)
    }
    /// The transport the last outbound link to a present router came up on.
    pub(crate) fn worked(&self, hash: &RouterHash) -> Option<Transport> {
        self.0.rows.get(hash).and_then(|e| e.worked)
    }
    /// Remembers the transport an outbound link to a present router came
    /// up on. Nothing is written to the store.
    pub(crate) fn link_worked(&mut self, hash: &RouterHash, transport: Transport) {
        if let Some(entry) = self.0.rows.get_mut(hash) {
            entry.worked = Some(transport);
        }
    }
    pub fn direct(&mut self, record: Verified) -> Result<bool> {
        self.0.insert(record, Source::Direct)
    }
    pub fn bootstrap(&mut self, record: Verified) -> Result<bool> {
        self.0.insert(record, Source::Bootstrap)
    }
    pub(crate) fn restore(&mut self, record: Verified) -> Result<()> {
        self.0.insert(record, Source::Restored).map(|_| ())
    }

    pub fn closest(
        &mut self,
        target: &[u8; 32],
        now: UnixSeconds,
        count: usize,
    ) -> Result<Vec<RouterHash>> {
        self.0.expire(now.0.saturating_mul(1000));
        self.0.closest(target, now.0, count, false)
    }
    /// Our own transports on the route, or no constraint without one.
    pub(crate) fn local_transports(&self) -> Transports {
        self.0
            .route
            .as_ref()
            .map_or(Transports::ANY, Transports::local)
    }
    pub(crate) fn exploration_peers(
        &mut self,
        target: &[u8; 32],
        now: UnixSeconds,
        count: usize,
        connected: impl Fn(&RouterHash) -> bool,
    ) -> Result<Vec<RouterHash>> {
        let mut peers = self.closest(target, now, count)?;
        peers.retain(|hash| self.0.rows[hash].direct_floodfill || connected(hash));
        if !peers.is_empty() || !self.has_direct_floodfill() {
            return Ok(peers);
        }
        // The nearest floodfills can all be unreachable on this route.
        self.0.closest(target, now.0, count, true)
    }
    pub fn expire(&mut self, now_ms: u64) {
        self.0.expire(now_ms)
    }
    pub(crate) fn change_counts(&self) -> (usize, usize) {
        (self.0.dirty.len(), self.0.removed.len())
    }
    // An evicted record can still be referenced by a background write.
    // Slot-backed records are covered by the checkpoint reservation.
    pub(crate) fn checkpoint_wires(&self) -> Vec<Arc<Charge>> {
        let mut held = Vec::with_capacity(self.0.dirty.len());
        for hash in &self.0.dirty {
            if let Some(charge) = &self.0.rows[hash].bytes {
                held.push(charge.clone());
            }
        }
        held
    }
    pub(crate) fn changes(&self) -> Delta {
        let routers = self
            .0
            .dirty
            .iter()
            .map(|&hash| {
                let record = &self.0.rows[&hash].record;
                let info = RouterInfoBytes::new(record.wire().clone()).expect("verified length");
                StoredRouter {
                    hash,
                    published_at: UnixSeconds(record.published_ms / 1000),
                    format_version: FORMAT,
                    info,
                }
            })
            .collect();
        Delta {
            routers,
            routers_removed: self.0.removed.iter().copied().collect(),
            ..Delta::default()
        }
    }
    pub(crate) fn saved(&mut self) {
        for hash in self.0.dirty.drain() {
            self.0.rows.get_mut(&hash).expect("dirty row").persisted = true;
        }
        self.0.removed.clear();
        self.0.window = Window::default();
    }
    pub(crate) fn retry(&mut self, written: Vec<RouterHash>, removed: Vec<RouterHash>) {
        let rows = &self.0.rows;
        self.0
            .dirty
            .extend(written.into_iter().filter(|h| rows.contains_key(h)));
        for hash in removed {
            if let Some(row) = self.0.rows.get_mut(&hash) {
                // A failed deletion may have left the original durable.
                // If its replacement is evicted it still owes a tombstone.
                row.persisted = true;
            } else {
                self.0.removed.insert(hash);
            }
        }
    }
    pub(crate) fn clear(&mut self) {
        self.0.rows.clear();
        self.0.occupied.clear();
        self.0.oldest.clear();
        self.0.floodfills.clear();
        self.0.direct_floodfills = 0;
        self.0.current.clear();
        self.0.current_floodfills.clear();
        self.0.current_direct = 0;
        self.0.peers.clear();
        self.0.dirty.clear();
        self.0.lookup.clear();
        self.0.removed.clear();
    }
}

/// Created and dropped with one address. It cannot export a store delta
/// or promote anything it learns to the router directory.
pub struct AddressDirectory {
    owner: DestHash,
    records: Records,
    generation: Generation,
}

impl AddressDirectory {
    pub fn new(owner: DestHash, generation: Generation, budget: Budget) -> Result<Self> {
        Ok(Self {
            owner,
            generation,
            records: Records::new(budget, ADDRESS_ROUTERS, None)?,
        })
    }
    pub fn contains(&self, hash: &RouterHash) -> bool {
        self.records.rows.contains_key(hash)
    }
    #[cfg(test)]
    pub fn source(&self, hash: &RouterHash) -> Option<Source> {
        self.records.rows.get(hash).map(|e| e.source)
    }
}

#[cfg(test)]
pub(crate) mod tests;
