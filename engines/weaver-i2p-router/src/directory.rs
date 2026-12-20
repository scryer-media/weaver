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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use weaver_i2p_proto::{record::RouterInfo, routing};

use crate::recovery::{Decline, History, Outcome, Profile, Standing};

pub(crate) mod bits;
pub mod lookup;
mod silence;
#[cfg(test)]
pub(crate) use silence::SILENT_FOR;
mod wheel;

use bits::Bits;
use wheel::{Keys, Wheel};

/// The oldest record kept, and the oldest loaded from our own store.
pub const MAX_AGE_SECS: u64 = 30 * 86400;
/// The oldest record accepted from any other source.
pub const NETWORK_AGE_SECS: u64 = 27 * 3600;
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
pub(crate) use crate::events::Transport;

/// Where a record came from, without the destination an address
/// directory's records all share: one byte a router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Bootstrap,
    Direct,
    RouterLookup,
    Restored,
    Address,
}

impl Kind {
    fn of(source: Source) -> Self {
        match source {
            Source::Bootstrap => Self::Bootstrap,
            Source::Direct => Self::Direct,
            Source::RouterLookup => Self::RouterLookup,
            Source::Restored => Self::Restored,
            Source::Address(_) => Self::Address,
        }
    }
}

/// A router's slot and the generation it had. A freed slot is reused with
/// its generation moved on, so a handle kept across an await never names
/// the router that took the slot after.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Slot {
    index: u32,
    generation: u32,
}

/// A hop-capable router's standing for selection, from its profile.
/// Every router that can be a hop is in exactly one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tier {
    /// The fastest eighth of the routers with a profile that are not
    /// failing, at most [`FAST_MOST`].
    Fast,
    /// The upper half by how often it agreed to builds: at or above the
    /// median router with a profile.
    Good,
    /// No profile, or one at or below the median.
    Unknown,
    /// Failed more builds than it agreed to.
    Failing,
}

/// The most routers in the fast tier.
pub(crate) const FAST_MOST: usize = 2_000;

/// What sorts a profile into a tier, worked out with the selection window.
#[derive(Clone, Copy)]
struct Thresholds {
    // Agreements per 65,536 results of the median router with a profile.
    median: u32,
    // The slowest response the fast tier admits.
    fast_ms: Option<u32>,
}

impl Default for Thresholds {
    fn default() -> Self {
        Self {
            median: u32::MAX,
            fast_ms: None,
        }
    }
}

fn agreed(profile: &Profile) -> u32 {
    let results = u64::from(profile.successes) + u64::from(profile.failures);
    (u64::from(profile.successes) * 65_536 / results.max(1)) as u32
}

impl Thresholds {
    fn tier(&self, profile: Option<Profile>) -> Tier {
        let Some(p) = profile.filter(|p| p.successes > 0 || p.failures > 0) else {
            return Tier::Unknown;
        };
        if p.failures > p.successes {
            Tier::Failing
        } else if self
            .fast_ms
            .is_some_and(|fast| p.last_response_ms.is_some_and(|ms| ms <= fast))
        {
            Tier::Fast
        } else if agreed(&p) >= self.median {
            Tier::Good
        } else {
            Tier::Unknown
        }
    }
}

/// Row flags.
const DIRECT_FLOODFILL: u8 = 1;
// Published within NETWORK_AGE_SECS, as of the last age sweep.
const CURRENT: u8 = 2;
const PERSISTED: u8 = 4;
const FLOODFILL: u8 = 8;

/// The full records held in memory at most, by default. A record past it
/// that the store holds is dropped from memory and read back by key when
/// it is next used.
pub(crate) const CACHE_ROUTERS: usize = 5_000;
// The records waiting to be read back at most, and the slots the clock
// hand looks at for one eviction.
const WANTED: usize = 64;
const SWEEP: usize = 64;

/// A full record held in memory, for the router in `slot`.
struct Held {
    slot: u32,
    record: Verified,
    // None occupies one of the maximum-size slots charged with the indices.
    bytes: Option<Arc<Charge>>,
    // Used since the clock hand last passed.
    referenced: AtomicBool,
}

// No record held.
const NOT_HELD: u32 = u32::MAX;

/// One router a slot, one column a field. A removed router's slot is
/// reused; a free slot holds no record and no charge. An occupied slot
/// holds its record only while it is cached, in `cache`.
#[derive(Default)]
struct Columns {
    hash: Vec<RouterHash>,
    // The slot's place in `cache`, or NOT_HELD.
    held: Vec<u32>,
    cache: Vec<Held>,
    // The bytes charged for the records in `cache`.
    cached_bytes: usize,
    generation: Vec<u32>,
    published_ms: Vec<u64>,
    // Admission order, in memory only. A newer record of the same router
    // keeps the order of the first; an evicted router is admitted afresh.
    admitted: Vec<u64>,
    // The slot's place in `Records::live`.
    position: Vec<u32>,
    flags: Vec<u8>,
    kind: Vec<Kind>,
    // The transport the last outbound link to this router came up on, in
    // memory only. A newer record of the same router keeps it.
    worked: Vec<Option<Transport>>,
    // None for a router that cannot be a hop.
    tier: Vec<Option<Tier>>,
    // Free slots, lowest reused first, so live slots pack low and a free
    // top of the range can be given back. A bit a slot, within the u32
    // a row is charged for it.
    free: Bits,
    // The generation a slot first opened past the columns' end takes:
    // above every generation a slot given back had, so a handle to a
    // given-back slot never names the router that opens it later.
    floor: u32,
}

/// What a router costs in the columns and indices, excluding its record:
/// the columns, the hash map entry with its control byte and load factor,
/// its place in `live`, and an entry in each age index and floodfill set
/// it can be in.
// Rows are charged this many at a time as the directory grows.
const ROW_STEP: usize = 512;

pub(crate) const ROW_BYTES: usize = size_of::<RouterHash>()
    + 3 * size_of::<u64>()
    + 4 * size_of::<u32>()
    + 2 * Wheel::SLOT_BYTES
    + 4
    + crate::recovery::ENTRY_BYTES
    + size_of::<Option<Tier>>()
    + (size_of::<(RouterHash, u32)>() + 1) * 8 / 7
    + 3 * 48
    // Its place in each floodfill list, and its tier bit with the counts.
    + 4 * 4
    + 1;

impl Columns {
    fn open(&mut self, hash: RouterHash) -> u32 {
        if let Some(index) = self.free.select(0) {
            self.free.remove(index);
            self.hash[index as usize] = hash;
            return index;
        }
        let index = self.hash.len() as u32;
        self.hash.push(hash);
        self.held.push(NOT_HELD);
        self.generation.push(self.floor);
        self.published_ms.push(0);
        self.admitted.push(0);
        self.position.push(0);
        self.flags.push(0);
        self.kind.push(Kind::Restored);
        self.worked.push(None);
        self.tier.push(None);
        index
    }

    fn close(&mut self, index: u32) {
        let i = index as usize;
        self.release(index);
        self.generation[i] = self.generation[i].wrapping_add(1);
        self.flags[i] = 0;
        self.worked[i] = None;
        self.free.insert(index);
    }

    fn has_free(&self) -> bool {
        self.free.len() > 0
    }

    /// Gives back the free slots at the top of the range, and the
    /// columns' memory past the slots left. Returns the slots left.
    fn truncate(&mut self) -> usize {
        let mut len = self.hash.len();
        while let Some(top) = self
            .free
            .len()
            .checked_sub(1)
            .and_then(|k| self.free.select(k))
            && top as usize + 1 == len
        {
            self.free.remove(top);
            len -= 1;
            self.floor = self.floor.max(self.generation[len].wrapping_add(1));
        }
        if len < self.hash.len() {
            macro_rules! cut {
                ($($column:ident),*) => {$(
                    self.$column.truncate(len);
                    self.$column.shrink_to(len);
                )*};
            }
            cut!(
                hash,
                held,
                generation,
                published_ms,
                admitted,
                position,
                flags,
                kind,
                worked,
                tier
            );
            self.free.truncate(len);
        }
        len
    }

    fn keys(&self) -> Keys<'_> {
        Keys {
            published: &self.published_ms,
            hash: &self.hash,
        }
    }

    fn held(&self, index: u32) -> Option<&Held> {
        self.cache.get(self.held[index as usize] as usize)
    }

    fn hold(&mut self, index: u32, record: Verified, bytes: Option<Arc<Charge>>) {
        self.release(index);
        self.cached_bytes += bytes.as_ref().map_or(0, |c| c.bytes());
        self.held[index as usize] = self.cache.len() as u32;
        self.cache.push(Held {
            slot: index,
            record,
            bytes,
            referenced: AtomicBool::new(true),
        });
    }

    // Drops the slot's record from memory, if held.
    fn release(&mut self, index: u32) {
        let at = std::mem::replace(&mut self.held[index as usize], NOT_HELD);
        if at == NOT_HELD {
            return;
        }
        let held = self.cache.swap_remove(at as usize);
        self.cached_bytes -= held.bytes.as_ref().map_or(0, |c| c.bytes());
        if let Some(moved) = self.cache.get(at as usize) {
            self.held[moved.slot as usize] = at;
        }
    }

    // A record that cannot have been evicted: changed since the last
    // checkpoint, slot-backed, or held by an address directory.
    fn record(&self, index: u32) -> &Verified {
        &self.held(index).expect("pinned record").record
    }

    fn bytes(&self, index: u32) -> Option<&Arc<Charge>> {
        self.held(index)?.bytes.as_ref()
    }

    fn has(&self, index: u32, flag: u8) -> bool {
        self.flags[index as usize] & flag != 0
    }

    fn set(&mut self, index: u32, flag: u8, on: bool) {
        let flags = &mut self.flags[index as usize];
        if on {
            *flags |= flag;
        } else {
            *flags &= !flag;
        }
    }
}

struct Records {
    // The reseed's records and rows, reserved apart from variable-length
    // payloads.
    _indices: Charge,
    // The rows' columns and indices, charged as slots are first opened, in
    // steps of ROW_STEP, and given back with the free top of the slot
    // range once a quarter or fewer are in use.
    rows: Option<Charge>,
    // Recovery's share of the same rows, for the router's own directory.
    recovery_rows: Option<Charge>,
    budget: Budget,
    limit: usize,
    reserved: usize,
    silence: silence::Silence,
    occupied: BTreeSet<(u64, RouterHash)>,
    slots: HashMap<RouterHash, u32>,
    columns: Columns,
    // The destination an address directory's records are learned for.
    owner: Option<DestHash>,
    // Every router by published time, oldest first.
    oldest: Wheel,
    // Every floodfill, and the current ones, each ordered by hash.
    floodfills: [Floodfills; 2],
    // The hop-capable routers of each tier, by slot.
    tiers: [Bits; 4],
    thresholds: Thresholds,
    route: Option<crate::Capabilities>,
    // The records published within NETWORK_AGE_SECS. Records leave as
    // they age past it, oldest first, so the sweep never scans.
    current: Wheel,
    // The occupied slots, densely, for a uniform draw.
    live: Vec<u32>,
    removed: HashSet<RouterHash>,
    dirty: HashSet<RouterHash>,
    // The most full records, and the most bytes charged for them, held
    // before evicting, and where the clock hand stands in the cache.
    cache_limit: usize,
    cache_bytes: usize,
    hand: usize,
    // Present routers whose records are wanted back from the store.
    wanted: Mutex<Vec<Slot>>,
    // The changes the last checkpoint took; the rest wait for the next.
    taken: Vec<RouterHash>,
    taken_removed: Vec<RouterHash>,
    // The most of each a checkpoint takes: CHECKPOINT_ROUTERS.
    checkpoint: usize,
    lookup: lookup::State,
    // The admission sequence the next new router receives.
    admissions: u64,
    // The first age sweep, taken as the router's start.
    started_ms: Option<u64>,
    window: Window,
    // The profile of each router selection has built through.
    history: History,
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

// The record cache takes what the rows leave of the class, less room for
// the record being admitted, which is charged before the cache evicts for
// it. An address's own directory is bounded by its records instead.
fn cache_bytes(budget: &Budget, limit: usize, reserved: usize, owner: Option<DestHash>) -> usize {
    if owner.is_some() {
        return usize::MAX;
    }
    let fixed = limit * ROW_BYTES + reserved * (ROUTER_INFO_MAX + 32);
    (budget.general_limit(Class::Directory)).saturating_sub(fixed + ROUTER_INFO_MAX + 32)
}

fn cache_limit(limit: usize, owner: Option<DestHash>) -> usize {
    if owner.is_some() {
        limit
    } else {
        limit.min(CACHE_ROUTERS)
    }
}

impl Records {
    fn new(
        budget: Budget,
        limit: usize,
        route: Option<crate::Capabilities>,
        owner: Option<DestHash>,
    ) -> Result<Self> {
        // Expiry must leave enough room to import a fresh working set
        // even if address directories have consumed every spare byte.
        let reserved = if route.is_some() && budget.has_reseed_reserve() {
            limit.min(crate::driver::MIN_KNOWN)
        } else {
            0
        };
        let cache_bytes = cache_bytes(&budget, limit, reserved, owner);
        // The reseed's rows are held from the start, so a reseed into a
        // full class still finds them.
        let indices = budget.charge(
            Class::Directory,
            reserved * (ROUTER_INFO_MAX + 32 + ROW_BYTES),
        )?;
        // Only the router's own directory keeps profiles, and recovery's
        // share of its rows, the reseed's from the start.
        let (history, recovery_rows) = match owner {
            None => (
                History::charged(budget.clone()),
                Some(budget.charge(Class::Control, reserved * crate::recovery::ROUTER_BYTES)?),
            ),
            Some(_) => (History::default(), None),
        };
        Ok(Self {
            _indices: indices,
            rows: None,
            recovery_rows,
            budget,
            limit,
            reserved,
            silence: silence::Silence::default(),
            occupied: BTreeSet::new(),
            slots: HashMap::new(),
            columns: Columns::default(),
            owner,
            oldest: Wheel::default(),
            floodfills: Default::default(),
            tiers: Default::default(),
            thresholds: Thresholds::default(),
            lookup: lookup::State::new(route.is_some()),
            route,
            current: Wheel::default(),
            live: Vec::new(),
            removed: HashSet::new(),
            dirty: HashSet::new(),
            taken: Vec::new(),
            taken_removed: Vec::new(),
            checkpoint: CHECKPOINT_ROUTERS,
            cache_limit: cache_limit(limit, owner),
            cache_bytes,
            hand: 0,
            wanted: Mutex::new(Vec::new()),
            admissions: 0,
            started_ms: None,
            window: Window::default(),
            history,
        })
    }

    fn get(&self, hash: &RouterHash) -> Option<&Verified> {
        self.cached(*self.slots.get(hash)?)
    }

    /// Charge the row a new router takes, unless a freed slot holds it.
    /// The reseed's rows, and recovery's share of them, are charged from
    /// the start.
    fn room_for_row(&mut self) -> std::result::Result<(), crate::budget::Error> {
        let need = self.columns.hash.len() + 1;
        let have = self.reserved + self.rows.as_ref().map_or(0, Charge::bytes) / ROW_BYTES;
        if self.columns.has_free() || need <= have {
            return Ok(());
        }
        let per_router = if self.owner.is_none() {
            crate::recovery::ROUTER_BYTES
        } else {
            0
        };
        let covered = self
            .recovery_rows
            .as_ref()
            .map_or(0, |c| c.bytes() / per_router.max(1));
        let take = |rows: usize| -> std::result::Result<(Charge, Charge), crate::budget::Error> {
            // Recovery's share follows the rows charged.
            let beyond = if need > covered {
                (have + rows).saturating_sub(covered)
            } else {
                0
            };
            let control = self.budget.charge(Class::Control, beyond * per_router)?;
            Ok((
                self.budget.charge(Class::Directory, rows * ROW_BYTES)?,
                control,
            ))
        };
        // A whole step when the class has it, else the one row, so a
        // short class counts no refusal for the step.
        let step = need.next_multiple_of(ROW_STEP).min(self.limit.max(need)) - have;
        let rows = if self.budget.free(Class::Directory) >= step * ROW_BYTES
            && self.budget.free(Class::Control) >= step * per_router
        {
            step
        } else {
            need - have
        };
        let (more, control) = take(rows)?;
        for (held, more) in [(&mut self.rows, more), (&mut self.recovery_rows, control)] {
            match held {
                Some(held) => held.merge(more)?,
                None => *held = Some(more),
            }
        }
        Ok(())
    }

    // The record of an occupied slot. An evicted one is asked back from
    // the store, and is there from a later turn.
    fn cached(&self, index: u32) -> Option<&Verified> {
        match self.columns.held(index) {
            Some(held) => {
                held.referenced.store(true, Ordering::Relaxed);
                Some(&held.record)
            }
            None => {
                self.want(index);
                None
            }
        }
    }

    fn want(&self, index: u32) {
        let slot = Slot {
            index,
            generation: self.columns.generation[index as usize],
        };
        let mut wanted = self.wanted.lock().unwrap_or_else(|e| e.into_inner());
        if wanted.len() < WANTED && !wanted.contains(&slot) {
            wanted.push(slot);
        }
    }

    // A record can leave memory once the store holds this version of it,
    // no checkpoint is writing it, and its bytes were charged on their own.
    fn evictable(&self, held: &Held) -> bool {
        let i = held.slot as usize;
        self.columns.has(held.slot, PERSISTED)
            && self.columns.kind[i] != Kind::Address
            && !self.dirty.contains(&self.columns.hash[i])
            && held
                .bytes
                .as_ref()
                .is_some_and(|c| Arc::strong_count(c) == 1)
    }

    // Drops cached records past the cache limit or its bytes, least
    // recently used first by the clock. Each eviction looks at most SWEEP
    // slots, so the work is constant; a cache of only pinned records stays
    // over the limit, and the budget still bounds it.
    fn evict(&mut self) {
        while self.columns.cache.len() > self.cache_limit
            || self.columns.cached_bytes > self.cache_bytes
        {
            // The first evictable record the hand passed, taken when every
            // one in the sweep was used since the last pass: admissions
            // arrive used, and the cache must not fall behind them.
            let mut passed = None;
            let mut victim = None;
            for _ in 0..SWEEP {
                let len = self.columns.cache.len();
                self.hand %= len;
                let held = &self.columns.cache[self.hand];
                let slot = held.slot;
                if !self.evictable(held) {
                    self.hand += 1;
                    continue;
                }
                if held.referenced.swap(false, Ordering::Relaxed) {
                    passed.get_or_insert(slot);
                    self.hand += 1;
                    continue;
                }
                victim = Some(slot);
                break;
            }
            // The last record takes the freed place, and the hand looks at
            // it next.
            match victim.or(passed) {
                Some(slot) => self.columns.release(slot),
                None => return,
            }
        }
    }

    // A record read back from the store for a slot that wanted it.
    fn loaded(&mut self, slot: Slot, record: Verified) {
        let i = slot.index as usize;
        let c = &self.columns;
        if c.generation.get(i) != Some(&slot.generation)
            || c.held(slot.index).is_some()
            || c.hash[i] != record.hash
            || c.published_ms[i] != record.published_ms
            || !self.slots.contains_key(&record.hash)
        {
            return;
        }
        let Ok(charge) = self
            .budget
            .charge(Class::Directory, record.wire().len() + 32)
        else {
            return;
        };
        self.columns
            .hold(slot.index, record, Some(Arc::new(charge)));
        self.evict();
    }

    fn take_wanted(&self, most: usize) -> Vec<(Slot, RouterHash)> {
        let mut wanted = self.wanted.lock().unwrap_or_else(|e| e.into_inner());
        let take = wanted.len().min(most);
        wanted
            .drain(..take)
            .filter(|slot| {
                let i = slot.index as usize;
                self.columns.generation.get(i) == Some(&slot.generation)
                    && self.columns.held(slot.index).is_none()
            })
            .map(|slot| (slot, self.columns.hash[slot.index as usize]))
            .collect()
    }

    fn source(&self, hash: &RouterHash) -> Option<Source> {
        let kind = self.columns.kind[*self.slots.get(hash)? as usize];
        Some(match kind {
            Kind::Bootstrap => Source::Bootstrap,
            Kind::Direct => Source::Direct,
            Kind::RouterLookup => Source::RouterLookup,
            Kind::Restored => Source::Restored,
            Kind::Address => Source::Address(self.owner?),
        })
    }

    fn direct_floodfill(&self, hash: &RouterHash) -> bool {
        self.slots
            .get(hash)
            .is_some_and(|&s| self.columns.has(s, DIRECT_FLOODFILL))
    }

    fn add_floodfill(&mut self, list: List, slot: u32, direct: bool) {
        self.floodfills[list as usize].insert(&self.columns.hash, slot, direct);
    }

    fn remove_floodfill(&mut self, list: List, slot: u32) {
        self.floodfills[list as usize].remove(&self.columns.hash, slot);
    }

    fn set_tier(&mut self, slot: u32, tier: Option<Tier>) {
        let old = std::mem::replace(&mut self.columns.tier[slot as usize], tier);
        if let Some(old) = old {
            self.tiers[old as usize].remove(slot);
        }
        if let Some(tier) = tier {
            self.tiers[tier as usize].insert(slot);
        }
    }

    // Sorts the router in `slot` again from its profile, if it can be a hop.
    fn rank(&mut self, slot: u32, now: UnixSeconds) {
        if self.columns.tier[slot as usize].is_some() {
            let tier = self.thresholds.tier(self.history.get(slot, now));
            self.set_tier(slot, Some(tier));
        }
    }

    // Works out the median and the fast cutoff over the routers with a
    // profile, then sorts each of them again. Bounded: at most the
    // profiles kept, and one pass over the three profiled tiers.
    fn retier(&mut self, now: UnixSeconds) {
        let mut rates = Vec::new();
        let mut speeds = Vec::new();
        for slot in self.history.profiled() {
            if let Some(p) = self.history.get(slot, now)
                && (p.successes > 0 || p.failures > 0)
                && p.failures <= p.successes
            {
                rates.push(agreed(&p));
                speeds.extend(p.last_response_ms);
            }
        }
        let median = match rates.len() {
            0 => u32::MAX,
            n => *rates.select_nth_unstable((n - 1) / 2).1,
        };
        let fast = (rates.len() / 8).min(FAST_MOST).min(speeds.len());
        let fast_ms = (fast > 0).then(|| *speeds.select_nth_unstable(fast - 1).1);
        self.thresholds = Thresholds { median, fast_ms };
        let lapsed: Vec<u32> = [Tier::Fast, Tier::Good, Tier::Failing]
            .into_iter()
            .flat_map(|t| self.tiers[t as usize].iter())
            .collect();
        let profiled: Vec<u32> = self.history.profiled().collect();
        for slot in lapsed.into_iter().chain(profiled) {
            self.rank(slot, now);
        }
    }

    // Works out the selection window, at most once a minute. Bounded: the
    // 90 newest rows and one pass over the floodfills.
    fn narrow(&mut self, now_ms: u64) {
        let started = *self.started_ms.get_or_insert(now_ms);
        if now_ms < self.window.due_ms {
            return;
        }
        let total = self.slots.len() as u64;
        let span = if total > WINDOW_ROUTERS as u64
            && now_ms.saturating_sub(started) > WINDOW_UPTIME_SECS * 1000
        {
            WINDOW_MIN_SECS + (NETWORK_AGE_SECS - WINDOW_MIN_SECS) * WINDOW_ROUTERS as u64 / total
        } else {
            NETWORK_AGE_SECS
        };
        let cutoff = now_ms.saturating_sub(span * 1000);
        let routers = (self.oldest)
            .nth_newest(self.columns.keys(), WINDOW_ROUTERS - 1)
            .unwrap_or(0);
        let mut newest = [0u64; WINDOW_FLOODFILLS];
        for &slot in &self.floodfills[List::All as usize].any {
            let date = self.columns.published_ms[slot as usize];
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
        self.retier(UnixSeconds(now_ms / 1000));
    }

    // Demotes the records that aged past NETWORK_AGE_SECS, oldest first.
    fn age(&mut self, now_ms: u64) {
        self.narrow(now_ms);
        let cutoff = now_ms.saturating_sub(NETWORK_AGE_SECS * 1000);
        while let Some(slot) = self.current.oldest(self.columns.keys()) {
            if self.columns.published_ms[slot as usize] >= cutoff {
                break;
            }
            self.current.remove(self.columns.keys(), slot);
            self.columns.set(slot, CURRENT, false);
            if self.columns.has(slot, FLOODFILL) {
                self.remove_floodfill(List::Current, slot);
            }
        }
    }

    // The nearest floodfills, current ones before any older one. The
    // older ones only fill what the current ones cannot. Inside the
    // window first, then the rest of the current ones, then the older
    // ones, each by distance. Each pass walks its index nearest first and
    // stops once it has what it needs or has seen its whole index.
    fn closest(
        &self,
        target: &[u8; 32],
        seconds: u64,
        count: usize,
        direct: bool,
    ) -> Result<Vec<RouterHash>> {
        let [all, current] = &self.floodfills;
        if count > routing::MAX_RESULTS || all.any.len() > self.limit {
            return Err(Error::Selection);
        }
        let key = routing::routing_key(target, seconds).map_err(|_| Error::Selection)?;
        let (current, all) = if direct {
            (&current.direct, &all.direct)
        } else {
            (&current.any, &all.any)
        };
        let cutoff = self.window.floodfills_ms;
        let windowed = |slot: u32| self.columns.published_ms[slot as usize] >= cutoff;
        let mut peers = Vec::with_capacity(count);
        // The window holds at most the current floodfills; its size is
        // known once a pass has walked all of them.
        let mut seen = 0;
        // One pass: the floodfill set it walks, and which members it keeps.
        type Pass<'a> = (&'a [u32], &'a dyn Fn(u32) -> bool);
        let passes: [Pass; 3] = [(current, &windowed), (current, &|_| true), (all, &|_| true)];
        for (index, keep) in passes {
            if peers.len() >= count || index.len() <= seen {
                continue;
            }
            let mut members = 0;
            nearest(index, &self.columns.hash, &key, |slot| {
                if !keep(slot) {
                    return true;
                }
                members += 1;
                let hash = self.columns.hash[slot as usize];
                if !peers.contains(&hash) {
                    peers.push(hash);
                }
                peers.len() < count
            });
            seen = members;
        }
        Ok(peers)
    }

    fn remove(&mut self, hash: RouterHash) -> bool {
        let Some(slot) = self.slots.remove(&hash) else {
            return false;
        };
        let current = self.columns.has(slot, CURRENT);
        let persisted = self.columns.has(slot, PERSISTED);
        let floodfill = self.columns.has(slot, FLOODFILL);
        let published_ms = self.columns.published_ms[slot as usize];
        let position = self.columns.position[slot as usize] as usize;
        self.history.forget(slot, hash);
        self.set_tier(slot, None);
        if floodfill {
            self.remove_floodfill(List::All, slot);
            if current {
                self.remove_floodfill(List::Current, slot);
            }
        }
        self.oldest.remove(self.columns.keys(), slot);
        if current {
            self.current.remove(self.columns.keys(), slot);
        }
        self.columns.close(slot);
        self.occupied.remove(&(published_ms, hash));
        self.live.swap_remove(position);
        if let Some(&moved) = self.live.get(position) {
            self.columns.position[moved as usize] = position as u32;
        }
        self.dirty.remove(&hash);
        if persisted {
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
        let old = self.slots.get(&hash).copied();
        if old.is_some_and(|s| self.columns.published_ms[s as usize] >= record.published_ms) {
            return Ok(false);
        }
        let replacing = old.is_some();
        let admitted = old.map(|s| self.columns.admitted[s as usize]);
        let worked = old.and_then(|s| self.columns.worked[s as usize]);
        let reuse_slot = old.is_some_and(|s| {
            self.occupied
                .contains(&(self.columns.published_ms[s as usize], hash))
        });
        // Check transport compatibility once on admission. The route is
        // generation-scoped, and selection never needs to parse the records.
        let direct_floodfill = record.floodfill
            && self.route.as_ref().is_none_or(|caps| {
                crate::tcp::record::dialable(&record, caps) || crate::udp::dialable(&record, caps)
            });
        let bytes = record.wire().len() + 32;
        // The router's profile and tier, moved to the slot its newer record
        // takes.
        let mut carried = None;
        let tier = old.and_then(|s| self.columns.tier[s as usize]);
        // Eviction is local to this owner. Pressure in one destination
        // cannot evict another destination's peers.
        let charge = loop {
            let mut pressured = false;
            let row = if replacing || self.slots.len() >= self.limit {
                Ok(())
            } else {
                self.room_for_row()
            };
            if let Err(error) = row {
                if self.slots.is_empty() {
                    return Err(error.into());
                }
                pressured = true;
            } else if self.slots.len() < self.limit || replacing {
                if reuse_slot || self.occupied.len() < self.reserved {
                    break None;
                }
                match self.budget.charge(Class::Directory, bytes) {
                    Ok(c) => break Some(Arc::new(c)),
                    Err(error) if self.slots.is_empty() => return Err(error.into()),
                    Err(_) => pressured = true,
                }
            }
            // A newer incompatible record cannot evict the sole way back
            // into the network. A signed update of that identity still wins.
            let protect = self.route.is_some()
                && !direct_floodfill
                && self.floodfills[List::All as usize].direct.len() == 1;
            let keys = self.columns.keys();
            let oldest = (self.oldest.oldest_two(keys))
                .map(|s| s.map(|s| (keys.published[s as usize], keys.hash[s as usize])));
            let mut ordered = self.occupied.iter().copied();
            let occupied = [ordered.next(), ordered.next()];
            let victim = |two: [Option<(u64, RouterHash)>; 2]| {
                (two.into_iter().flatten())
                    .find(|&(_, id)| !protect || id == hash || !self.direct_floodfill(&id))
            };
            let Some((mut date, mut id)) = victim(oldest) else {
                return Ok(false);
            };
            // Test the eligible victim, which may follow a protected peer.
            // A pinned row cannot release bytes, so rotate a working slot.
            if pressured
                && self
                    .columns
                    .bytes(self.slots[&id])
                    .is_some_and(|c| Arc::strong_count(c) > 1)
            {
                let Some(next) = victim(occupied) else {
                    return Ok(false);
                };
                (date, id) = next;
            }
            let first_direct = self.route.is_some()
                && direct_floodfill
                && self.floodfills[List::All as usize].direct.is_empty();
            if !first_direct && (date, id) >= age_key {
                return Ok(false);
            }
            if id == hash {
                carried = self.history.detach(self.slots[&id]);
            }
            self.remove(id);
        };
        if let Some(&slot) = self.slots.get(&hash) {
            carried = self.history.detach(slot);
        }
        self.remove(hash);
        if charge.is_none() {
            self.occupied.insert(age_key);
        }
        let persisted = self.removed.remove(&hash) || source == Source::Restored;
        let dirty = !matches!(source, Source::Restored | Source::Address(_));
        if dirty {
            self.dirty.insert(hash);
        }
        // Judged at verification; the next age sweep demotes it if it has
        // aged since.
        let current = record.recent;
        let hop = crate::tunnels::hop_capable(&record);
        let admitted = admitted.unwrap_or_else(|| {
            self.admissions += 1;
            self.admissions - 1
        });
        let slot = self.columns.open(hash);
        let i = slot as usize;
        self.live.push(slot);
        let c = &mut self.columns;
        c.position[i] = (self.live.len() - 1) as u32;
        c.published_ms[i] = record.published_ms;
        self.oldest.insert(c.keys(), slot);
        if current {
            self.current.insert(c.keys(), slot);
        }
        c.admitted[i] = admitted;
        c.worked[i] = worked;
        c.kind[i] = Kind::of(source);
        c.hold(slot, record, charge);
        c.flags[i] = 0;
        c.set(slot, FLOODFILL, c.record(slot).floodfill);
        c.set(slot, DIRECT_FLOODFILL, direct_floodfill);
        c.set(slot, CURRENT, current);
        c.set(slot, PERSISTED, persisted);
        self.slots.insert(hash, slot);
        if c.record(slot).floodfill {
            self.add_floodfill(List::All, slot, direct_floodfill);
            if current {
                self.add_floodfill(List::Current, slot, direct_floodfill);
            }
        }
        if let Some(carried) = carried {
            self.history.attach(slot, carried);
        }
        self.set_tier(slot, hop.then(|| tier.unwrap_or(Tier::Unknown)));
        self.evict();
        Ok(true)
    }

    fn expire(&mut self, now_ms: u64) {
        self.lookup.expire(now_ms);
        let cutoff = now_ms.saturating_sub(MAX_AGE_SECS * 1000);
        while let Some(slot) = self.oldest.oldest(self.columns.keys()) {
            if self.columns.published_ms[slot as usize] >= cutoff {
                break;
            }
            self.remove(self.columns.hash[slot as usize]);
        }
        self.age(now_ms);
        self.give_back_rows();
    }

    /// With a quarter or fewer of the charged rows in use, gives back the
    /// free slots at the top of the range, their columns and indices, and
    /// the charge past the rows left rounded up to a step. Tiers, wheels,
    /// floodfill lists and history hold live slots only, so nothing
    /// refers to a slot given back. Live slots scattered high keep the
    /// range: slots never move.
    fn give_back_rows(&mut self) {
        let charged = self.rows.as_ref().map_or(0, Charge::bytes) / ROW_BYTES;
        if charged == 0 || self.slots.len() * 4 > self.reserved + charged {
            return;
        }
        let len = self.columns.truncate();
        self.history.truncate(len);
        for tier in &mut self.tiers {
            tier.truncate(len);
        }
        self.oldest.truncate(len);
        self.current.truncate(len);
        self.live.shrink_to(len);
        self.slots.shrink_to(len);
        let keep = len.next_multiple_of(ROW_STEP).saturating_sub(self.reserved);
        if let Some(rows) = &mut self.rows
            && keep < charged
        {
            drop(rows.take((charged - keep) * ROW_BYTES));
        }
        if let Some(recovery) = &mut self.recovery_rows {
            let want = (self.reserved + keep) * crate::recovery::ROUTER_BYTES;
            if recovery.bytes() > want {
                drop(recovery.take(recovery.bytes() - want));
            }
        }
    }
}

#[derive(Clone, Copy)]
enum List {
    All = 0,
    Current = 1,
}

/// Floodfill slots ordered by their routers' hashes, and the ones dialable
/// on this generation. Four bytes a floodfill in each list it is in.
#[derive(Default)]
struct Floodfills {
    any: Vec<u32>,
    direct: Vec<u32>,
}

fn place(
    list: &[u32],
    hashes: &[RouterHash],
    hash: &RouterHash,
) -> std::result::Result<usize, usize> {
    list.binary_search_by(|&s| hashes[s as usize].cmp(hash))
}

impl Floodfills {
    fn insert(&mut self, hashes: &[RouterHash], slot: u32, direct: bool) {
        let hash = &hashes[slot as usize];
        if let Err(at) = place(&self.any, hashes, hash) {
            self.any.insert(at, slot);
        }
        if direct && let Err(at) = place(&self.direct, hashes, hash) {
            self.direct.insert(at, slot);
        }
    }
    fn remove(&mut self, hashes: &[RouterHash], slot: u32) {
        let hash = &hashes[slot as usize];
        for list in [&mut self.any, &mut self.direct] {
            if let Ok(at) = place(list, hashes, hash) {
                list.remove(at);
            }
        }
    }
}

/// Visits `index` nearest `key` first by XOR distance, until `visit`
/// returns false. A hash-sorted list holds each subtree of the binary
/// trie over the hash bits as one contiguous run, so the walk descends
/// toward the key's bit at each level, finding each run's ends by binary
/// search: about log2 of the list's length probes per level, never a pass
/// over the whole list.
fn nearest(
    index: &[u32],
    hashes: &[RouterHash],
    key: &[u8; 32],
    mut visit: impl FnMut(u32) -> bool,
) {
    let hash = |s: &u32| hashes[*s as usize].as_bytes();
    // (the run's start and end in `index`, its depth in bits)
    let mut stack: Vec<(usize, usize, u16)> = Vec::with_capacity(64);
    stack.push((0, index.len(), 0));
    while let Some((start, end, depth)) = stack.pop() {
        match end - start {
            0 => continue,
            1 => {
                if !visit(index[start]) {
                    return;
                }
                continue;
            }
            _ => {}
        }
        // Two distinct hashes differ below this depth, so it is under 256.
        let bit = usize::from(depth);
        let (byte, mask) = (bit / 8, 0x80 >> (bit % 8));
        let run = &index[start..end];
        let split = start + run.partition_point(|s| hash(s)[byte] & mask == 0);
        let (low, high) = ((start, split, depth + 1), (split, end, depth + 1));
        let (near, far) = if key[byte] & mask != 0 {
            (high, low)
        } else {
            (low, high)
        };
        stack.push(far);
        stack.push(near);
    }
}

/// The routers a checkpoint writes and the tombstones it deletes, at
/// most: a larger change set is written over several checkpoints, so the
/// checkpoint's memory does not grow with the directory's limit.
pub(crate) use crate::CHECKPOINT_ROUTERS;

/// The routers a directory built outside a router holds, and the fewest
/// and most a router's directory may hold.
pub const DEFAULT_ROUTERS: u32 = 5_000;
pub const MAX_ROUTERS: u32 = crate::MAX_ROUTERS as u32;
pub const MIN_ROUTERS: u32 = 500;

/// The reseed's slot-backed rows at their largest. The record cache always
/// leaves them room.
pub(crate) const RESEED_BYTES: usize = crate::driver::MIN_KNOWN * (ROUTER_INFO_MAX + 32);

/// The routers a router's directory holds on `budget`. By default half the
/// class's general bytes go to rows, in whole thousands, and the rest to
/// the record cache. An explicit count wins, giving the cache what its rows
/// leave, and is refused (None) when that is less than the reseed's rows.
/// Either way recovery's control charge for the count must fit the control
/// class; the default steps down by thousands until it does.
pub(crate) fn routers_for(budget: &Budget, explicit: Option<u32>) -> Option<usize> {
    let general = budget.general_limit(Class::Directory);
    let control = budget.general_limit(Class::Control);
    let fits_control = |n| crate::recovery::control_bytes(n) <= control;
    match explicit {
        Some(n) => {
            let n = n as usize;
            (n * ROW_BYTES <= general.saturating_sub(RESEED_BYTES) && fits_control(n)).then_some(n)
        }
        None => {
            let rows = (general / 2 / ROW_BYTES / 1000 * 1000)
                .clamp(MIN_ROUTERS as usize, MAX_ROUTERS as usize);
            let most = (MIN_ROUTERS as usize..=rows)
                .rev()
                .step_by(1000)
                .find(|&n| fits_control(n));
            most.or_else(|| fits_control(MIN_ROUTERS as usize).then_some(MIN_ROUTERS as usize))
        }
    }
}

/// Persistable router records. There is deliberately no generic public
/// insert operation taking an arbitrary source.
pub struct Directory(Records);

impl Directory {
    pub fn new(budget: Budget) -> Result<Self> {
        Self::with_limit(budget, DEFAULT_ROUTERS as usize)
    }
    pub(crate) fn with_limit(budget: Budget, limit: usize) -> Result<Self> {
        Ok(Self(Records::new(budget, limit, None, None)?))
    }
    /// A directory for a route, holding at most `limit` routers.
    pub(crate) fn for_route(
        budget: Budget,
        caps: crate::Capabilities,
        limit: usize,
    ) -> Result<Self> {
        Ok(Self(Records::new(budget, limit, Some(caps), None)?))
    }
    #[cfg(test)]
    pub(crate) fn routed(budget: Budget, caps: crate::Capabilities) -> Result<Self> {
        Self::for_route(budget, caps, DEFAULT_ROUTERS as usize)
    }
    /// The most routers it holds.
    pub(crate) fn limit(&self) -> usize {
        self.0.limit
    }
    /// Follows a new ceiling: at most `limit` routers, and a record cache
    /// sized from what the class now holds. Rows already held stay; past
    /// a lowered limit a new router takes a replaced row until expiry
    /// brings the count under it, and the cache evicts by its own rule.
    pub(crate) fn set_limit(&mut self, limit: usize) {
        let records = &mut self.0;
        records.limit = limit;
        records.cache_limit = cache_limit(limit, records.owner);
        records.cache_bytes = cache_bytes(&records.budget, limit, records.reserved, records.owner);
    }
    pub(crate) fn has_direct_floodfill(&self) -> bool {
        !self.0.floodfills[List::All as usize].direct.is_empty()
    }
    /// A floodfill dialable on this route and published within
    /// NETWORK_AGE_SECS, as of the last age sweep.
    pub(crate) fn has_current_direct_floodfill(&self) -> bool {
        !self.0.floodfills[List::Current as usize].direct.is_empty()
    }
    pub fn len(&self) -> usize {
        self.0.slots.len()
    }
    /// The routers published within NETWORK_AGE_SECS, as of the last age
    /// sweep.
    pub fn current(&self) -> usize {
        self.0.current.len()
    }
    /// The floodfills among `current`.
    pub(crate) fn current_floodfills(&self) -> usize {
        self.0.floodfills[List::Current as usize].any.len()
    }
    /// Every known floodfill, current or not.
    pub fn floodfills(&self) -> usize {
        self.0.floodfills[List::All as usize].any.len()
    }
    /// The oldest publication date hop selection draws from.
    pub(crate) fn hop_cutoff(&self) -> u64 {
        self.0.window.hops_ms
    }
    /// The oldest publication date a floodfill lookup prefers.
    pub(crate) fn floodfill_cutoff(&self) -> u64 {
        self.0.window.floodfills_ms
    }
    /// Demotes the records that aged past NETWORK_AGE_SECS. Nothing is
    /// removed or written.
    pub(crate) fn age(&mut self, now_ms: u64) {
        self.0.age(now_ms)
    }
    /// The records in memory. Evicted ones are not asked back.
    pub fn iter(&self) -> impl Iterator<Item = &Verified> {
        self.0
            .live
            .iter()
            .filter_map(|&s| self.0.columns.held(s).map(|h| &h.record))
    }
    /// The hop-capable routers of a tier, by slot.
    pub(crate) fn tier(&self, tier: Tier) -> &Bits {
        &self.0.tiers[tier as usize]
    }
    /// The record of the router in `slot`, if it is held in memory. One
    /// that is not is asked back from the store.
    pub(crate) fn at_slot(&self, slot: u32) -> Option<&Verified> {
        self.0.cached(slot)
    }
    /// Puts a hop-capable router in `tier` until its profile next changes.
    #[cfg(test)]
    pub(crate) fn put_in_tier(&mut self, hash: &RouterHash, tier: Tier) {
        let slot = self.0.slots[hash];
        self.0.set_tier(slot, Some(tier));
    }
    /// The bytes charged for rows past the reseed's, which the directory
    /// keeps at the most it has held.
    /// The slots the columns hold room for, and the router's slot.
    #[cfg(test)]
    pub(crate) fn row_capacity(&self) -> usize {
        self.0.columns.hash.capacity()
    }
    #[cfg(test)]
    pub(crate) fn slot_of(&self, hash: &RouterHash) -> Option<u32> {
        self.0.slots.get(hash).copied()
    }
    #[cfg(test)]
    pub(crate) fn row_bytes(&self) -> usize {
        self.0.rows.as_ref().map_or(0, Charge::bytes)
    }
    /// The full records held in memory.
    #[cfg(test)]
    pub(crate) fn cached(&self) -> usize {
        self.0.columns.cache.len()
    }
    /// The bytes charged for the full records held in memory, and the
    /// most held before evicting.
    #[cfg(test)]
    pub(crate) fn cached_bytes(&self) -> (usize, usize) {
        (self.0.columns.cached_bytes, self.0.cache_bytes)
    }
    #[cfg(test)]
    pub(crate) fn set_cache_limit(&mut self, limit: usize) {
        self.0.cache_limit = limit;
        self.0.evict();
    }
    /// Up to `most` present routers whose records are wanted back from the
    /// store, with the slot each must still hold when its record arrives.
    pub(crate) fn take_wanted(&self, most: usize) -> Vec<(Slot, RouterHash)> {
        self.0.take_wanted(most)
    }
    /// A record read back from the store. It is kept only if the slot still
    /// holds the same version of the same router.
    pub(crate) fn loaded(&mut self, slot: Slot, record: Verified) {
        self.0.loaded(slot, record)
    }
    pub fn is_empty(&self) -> bool {
        self.0.slots.is_empty()
    }
    pub fn contains(&self, hash: &RouterHash) -> bool {
        self.0.slots.contains_key(hash)
    }
    pub fn get(&self, hash: &RouterHash) -> Option<&Verified> {
        self.0.get(hash)
    }
    pub fn source(&self, hash: &RouterHash) -> Option<Source> {
        self.0.source(hash)
    }
    /// The admission sequence the next new router will receive. Every
    /// router present now has a lower one.
    pub(crate) fn sequence(&self) -> u64 {
        self.0.admissions
    }
    /// The admission sequence of a present router.
    pub(crate) fn admitted(&self, hash: &RouterHash) -> Option<u64> {
        let slot = *self.0.slots.get(hash)?;
        Some(self.0.columns.admitted[slot as usize])
    }
    /// The transport the last outbound link to a present router came up on.
    pub(crate) fn worked(&self, hash: &RouterHash) -> Option<Transport> {
        let slot = *self.0.slots.get(hash)?;
        self.0.columns.worked[slot as usize]
    }
    /// Remembers the transport an outbound link to a present router came
    /// up on. Nothing is written to the store.
    pub(crate) fn link_worked(&mut self, hash: &RouterHash, transport: Transport) {
        if let Some(&slot) = self.0.slots.get(hash) {
            self.0.columns.worked[slot as usize] = Some(transport);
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
    /// A lookup query to `hash` lapsed unanswered at `now`.
    pub(crate) fn silent(&mut self, hash: RouterHash, now: Instant) {
        let records = &mut self.0;
        (records.silence).silent(&records.budget, records.limit, hash, now);
    }
    /// `hash` answered a lookup query.
    pub(crate) fn heard(&mut self, hash: &RouterHash) {
        self.0.silence.heard(hash);
    }
    /// Whether a lookup asks `hash` after the floodfills with no recent
    /// silence.
    pub(crate) fn demoted(&self, hash: &RouterHash, now: Instant) -> bool {
        self.0.silence.demoted(hash, now)
    }
    /// Whether `hash`'s record was published over three hours before
    /// `now`, so a lookup asks it after fresher floodfills, as Java
    /// (FloodfillPeerSelector.java:264). A router not held is not stale.
    pub(crate) fn stale(&self, hash: &RouterHash, now: UnixSeconds) -> bool {
        const STALE_MS: u64 = 3 * 60 * 60 * 1000;
        self.0.slots.get(hash).is_some_and(|&slot| {
            let published = self.0.columns.published_ms[slot as usize];
            now.0.saturating_mul(1000).saturating_sub(published) > STALE_MS
        })
    }
    pub(crate) fn prune_silence(&mut self, now: Instant) {
        self.0.silence.prune(now);
    }
    #[cfg(test)]
    pub(crate) fn silence_held(&self) -> (usize, usize) {
        self.0.silence.held()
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
        peers.retain(|hash| self.0.direct_floodfill(hash) || connected(hash));
        if !peers.is_empty() || !self.has_direct_floodfill() {
            return Ok(peers);
        }
        // The nearest floodfills can all be unreachable on this route.
        self.0.closest(target, now.0, count, true)
    }
    /// The current floodfill nearest `target` among the `linked` ones. The
    /// walk is in distance order and stops at the first.
    pub(crate) fn nearest_linked(
        &self,
        target: &[u8; 32],
        now: UnixSeconds,
        linked: impl Fn(&RouterHash) -> bool,
    ) -> Option<RouterHash> {
        let records = &self.0;
        let key = routing::routing_key(target, now.0).ok()?;
        let mut found = None;
        nearest(
            &records.floodfills[List::Current as usize].any,
            &records.columns.hash,
            &key,
            |slot| {
                let hash = records.columns.hash[slot as usize];
                if linked(&hash) {
                    found = Some(hash);
                }
                found.is_none()
            },
        );
        found
    }
    pub fn expire(&mut self, now_ms: u64) {
        self.0.expire(now_ms)
    }
    /// The decayed profile of a present router, if selection built
    /// through it within the profile's age.
    pub fn profile(&self, hash: &RouterHash, now: UnixSeconds) -> Option<Profile> {
        self.0.history.get(*self.0.slots.get(hash)?, now)
    }
    /// The router's profile, and whether selection leaves it out at `at`.
    pub fn standing(&self, hash: &RouterHash, now: UnixSeconds, at: Instant) -> Standing {
        self.0
            .slots
            .get(hash)
            .map_or_else(Standing::default, |&s| self.0.history.standing(s, now, at))
    }
    /// Records what one tunnel build says about one of its hops. A router
    /// not in this directory gets no profile.
    pub(crate) fn observe(&mut self, hash: &RouterHash, now: UnixSeconds, outcome: Outcome) {
        if let Some(&slot) = self.0.slots.get(hash) {
            self.0.history.observe(slot, now, outcome);
            self.0.history.expire(&self.0.columns.hash, now);
            self.0.rank(slot, now);
        }
    }
    /// Leaves a router that refused a build out of selection for a while,
    /// by the refusal's class. True when the router went on leave.
    pub(crate) fn decline(&mut self, hash: &RouterHash, at: Instant, class: Decline) -> bool {
        self.0
            .slots
            .get(hash)
            .is_some_and(|&s| self.0.history.decline(s, at, class))
    }
    /// Forget the leaves that have run out by `at`.
    pub(crate) fn end_leaves(&mut self, at: Instant) {
        self.0.history.end_leaves(at)
    }
    /// Routers on leave as of the last [`Self::end_leaves`].
    pub(crate) fn on_leave(&self) -> usize {
        self.0.history.on_leave()
    }
    /// A stored profile. One for a router this directory does not hold is
    /// deleted at the next checkpoint.
    pub(crate) fn restore_profile(&mut self, row: crate::StoredHistory, now: UnixSeconds) {
        match self.0.slots.get(&row.hash) {
            Some(&slot) => {
                self.0.history.restore(slot, row, now);
            }
            None => self.0.history.forget_row(row.hash),
        }
    }
    /// Forgets the profiles past their age or past the most kept.
    pub(crate) fn expire_profiles(&mut self, now: UnixSeconds) {
        self.0.history.expire(&self.0.columns.hash, now)
    }
    /// The profiles and profile tombstones the next checkpoint writes.
    pub(crate) fn profile_counts(&self) -> (usize, usize) {
        self.0.history.change_counts()
    }
    /// Adds the changed profiles and their tombstones to `delta`.
    pub(crate) fn profile_changes(&self, delta: &mut Delta) {
        self.0.history.changes(&self.0.columns.hash, delta)
    }
    /// The profile changes [`Self::profile_changes`] took were handed to
    /// the writer.
    pub(crate) fn profiles_saved(&mut self) {
        self.0.history.saved()
    }
    pub(crate) fn retry_profiles(&mut self, written: Vec<RouterHash>, removed: Vec<RouterHash>) {
        let slots = &self.0.slots;
        let written: Vec<u32> = written
            .iter()
            .filter_map(|h| slots.get(h).copied())
            .collect();
        self.0.history.retry(written, removed)
    }
    /// Forgets every profile. The store's rows go with the next prune.
    pub(crate) fn clear_profiles(&mut self) {
        self.0.history = History::default();
    }
    /// The routers and tombstones the next checkpoint writes, each at most
    /// [`CHECKPOINT_ROUTERS`].
    pub(crate) fn change_counts(&self) -> (usize, usize) {
        (
            self.0.dirty.len().min(self.0.checkpoint),
            self.0.removed.len().min(self.0.checkpoint),
        )
    }
    // An evicted record can still be referenced by a background write.
    // Slot-backed records are covered by the checkpoint reservation.
    pub(crate) fn checkpoint_wires(&self) -> Vec<Arc<Charge>> {
        let mut held = Vec::with_capacity(self.0.taken.len());
        for hash in &self.0.taken {
            if let Some(&slot) = self.0.slots.get(hash)
                && let Some(charge) = self.0.columns.bytes(slot)
            {
                held.push(charge.clone());
            }
        }
        held
    }
    /// The next checkpoint's changes: at most [`CHECKPOINT_ROUTERS`]
    /// records and tombstones. [`Self::saved`] clears only these.
    pub(crate) fn changes(&mut self) -> Delta {
        self.0.taken.clear();
        self.0
            .taken
            .extend(self.0.dirty.iter().take(self.0.checkpoint).copied());
        let routers = self
            .0
            .taken
            .iter()
            .map(|&hash| {
                let record = self.0.columns.record(self.0.slots[&hash]);
                let info = RouterInfoBytes::new(record.wire().clone()).expect("verified length");
                StoredRouter {
                    hash,
                    published_at: UnixSeconds(record.published_ms / 1000),
                    format_version: FORMAT,
                    info,
                }
            })
            .collect();
        self.0.taken_removed.clear();
        self.0
            .taken_removed
            .extend(self.0.removed.iter().take(self.0.checkpoint).copied());
        Delta {
            routers,
            routers_removed: self.0.taken_removed.clone(),
            ..Delta::default()
        }
    }
    /// The changes [`Self::changes`] last took were handed to the writer.
    pub(crate) fn saved(&mut self) {
        for hash in self.0.taken.drain(..) {
            if self.0.dirty.remove(&hash) {
                let slot = self.0.slots[&hash];
                self.0.columns.set(slot, PERSISTED, true);
            }
        }
        for hash in self.0.taken_removed.drain(..) {
            self.0.removed.remove(&hash);
        }
        // What was written may now leave memory.
        self.0.evict();
        self.0.window = Window::default();
    }
    pub(crate) fn retry(&mut self, written: Vec<RouterHash>, removed: Vec<RouterHash>) {
        // A record is pinned while its write is in flight, so one still
        // present is still in memory to be written again.
        let (slots, columns) = (&self.0.slots, &self.0.columns);
        self.0.dirty.extend(
            written
                .into_iter()
                .filter(|h| slots.get(h).is_some_and(|&s| columns.held(s).is_some())),
        );
        for hash in removed {
            if let Some(&slot) = self.0.slots.get(&hash) {
                // A failed deletion may have left the original durable.
                // If its replacement is evicted it still owes a tombstone.
                self.0.columns.set(slot, PERSISTED, true);
            } else {
                self.0.removed.insert(hash);
            }
        }
    }
    pub(crate) fn clear(&mut self) {
        self.0.slots.clear();
        self.0.columns = Columns::default();
        self.0.hand = 0;
        self.0
            .wanted
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.0.occupied.clear();
        self.0.oldest.clear();
        self.0.floodfills = Default::default();
        self.0.tiers = Default::default();
        self.0.thresholds = Thresholds::default();
        self.0.current.clear();
        self.0.live.clear();
        self.0.dirty.clear();
        self.0.taken.clear();
        self.0.taken_removed.clear();
        self.0.lookup.clear();
        self.0.removed.clear();
        self.0.history = History::default();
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
            records: Records::new(budget, ADDRESS_ROUTERS, None, Some(owner))?,
        })
    }
    pub fn contains(&self, hash: &RouterHash) -> bool {
        self.records.slots.contains_key(hash)
    }
    #[cfg(test)]
    pub fn source(&self, hash: &RouterHash) -> Option<Source> {
        self.records.source(hash)
    }
}

#[cfg(test)]
pub(crate) mod tests;
