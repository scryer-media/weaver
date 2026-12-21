// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A signed peer record is retained only in the destination that got it.
//! Cache the verified fields so neither packet delivery nor stream creation
//! has to reparse or verify the wire image.

use super::{Error, Refusal, Result, Unreached};
use crate::{
    DestHash, Env,
    budget::{Budget, Charge, Class, Shrink, Storage, table_bytes},
};
use bytes::Bytes;
use std::collections::{BTreeSet, HashMap, HashSet};
use weaver_i2p_proto::{
    lease::{self, Key, Lease},
    noise::{MlKem, X25519},
};
use zeroize::Zeroizing;

pub(super) struct Keys {
    pub signing: Zeroizing<[u8; 32]>,
    pub destination: Bytes,
    pub hash: DestHash,
    pub classic: X25519,
    pub hybrid: X25519,
}

impl Keys {
    pub fn generate(env: &mut impl Env) -> Result<Self> {
        let mut signing = Zeroizing::new([0; 32]);
        let mut padding = [0; 352];
        env.fill(&mut signing[..]);
        env.fill(&mut padding);
        let mut secrets = Zeroizing::new([[0; 32]; 2]);
        for secret in secrets.iter_mut() {
            env.fill(secret);
        }
        // A destination from a failed draw is never built or published.
        if env.random_failed() {
            return Err(Error::Random);
        }
        let destination = Bytes::copy_from_slice(
            &lease::destination(&signing, &padding).map_err(|_| Error::Down)?,
        );
        let hash = crate::names::destination(&destination)?;
        let classic = X25519::new(&secrets[0]).map_err(|_| Error::Down)?;
        let hybrid = X25519::new(&secrets[1]).map_err(|_| Error::Down)?;
        Ok(Self {
            signing,
            destination,
            hash,
            classic,
            hybrid,
        })
    }

    pub fn sign(&self, leases: &[Lease], now: u32) -> Result<Bytes> {
        self.sign_for(leases, now, MlKem::MlKem768)
    }

    pub fn sign_for(&self, leases: &[Lease], now: u32, kem: MlKem) -> Result<Bytes> {
        lease::Local {
            destination: &self.destination,
            published: now,
            // Only the default suite is published. A peer using a different
            // suite gets a signed binding inside its encrypted session.
            unpublished: kem != MlKem::MlKem768,
            classic: self.classic.public_key().map_err(|_| Error::Down)?,
            hybrid: Key {
                kem: Some(kem),
                public: self.hybrid.public_key().map_err(|_| Error::Down)?,
            },
            leases,
        }
        .sign(&self.signing)
        .map(Bytes::from)
        .map_err(|_| Error::Unreachable)
    }
}

/// An authenticated address record. Only these fields cross the worker
/// boundary. The router directory never receives a copy. Until its row is
/// charged in the cache, it holds the charge for the record's wire bytes,
/// which its fields do not pass.
pub(super) struct Validated {
    target: DestHash,
    row: Row,
    _wire: Charge,
}

/// What checking a lease set of `len` wire bytes holds on its worker: its
/// signed bytes, copied once behind their type byte, and the signature
/// arithmetic. The row it keeps is charged with its wire bytes.
pub(crate) const fn verify_scratch(len: usize) -> usize {
    1 + len + weaver_i2p_proto::signature::DSA_SCRATCH
}

impl Validated {
    pub fn verify(
        target: DestHash,
        wire: &[u8],
        now: u32,
        charge: Charge,
    ) -> std::result::Result<Self, Refusal> {
        let refusal = |error| match error {
            lease::Error::Keys => Refusal::Keys,
            lease::Error::Expired => Refusal::Expired,
            lease::Error::Size
            | lease::Error::Truncated
            | lease::Error::TrailingData
            | lease::Error::Destination
            | lease::Error::Flags
            | lease::Error::Options
            | lease::Error::Leases
            | lease::Error::Time
            | lease::Error::Signature
            | lease::Error::Message
            | lease::Error::WrongHash
            | lease::Error::Reply
            | lease::Error::Unpublished
            | lease::Error::Crypto => Refusal::Invalid,
        };
        let verified = lease::LeaseSet::parse(wire)
            .and_then(|record| record.verify(now))
            .map_err(refusal)?;
        if verified.hash() != target || verified.unpublished() {
            return Err(Refusal::Invalid);
        }
        let expires = Peer::expiry(&verified, now).map_err(|_| Refusal::Expired)?;
        Ok(Self {
            target,
            row: Row::of(&verified, expires),
            _wire: charge,
        })
    }
}

/// What a peer record keeps of its lease set.
struct Row {
    destination: Bytes,
    keys: Box<[Key]>,
    preferred: Key,
    leases: Box<[Lease]>,
    published: u32,
    expires: u32,
}

impl Row {
    fn of(record: &lease::Verified<'_>, expires: u32) -> Self {
        Self {
            destination: Bytes::copy_from_slice(record.destination()),
            keys: record.keys().collect(),
            preferred: record.preferred(),
            leases: record.leases().collect(),
            published: record.published(),
            expires,
        }
    }

    // The bytes the row holds in the cache.
    fn held(&self) -> usize {
        held(self.destination.len(), self.keys.len(), self.leases.len())
    }
}

// The bytes a row holds with a destination of `destination` bytes, and
// `keys` keys and `leases` leases.
fn held(destination: usize, keys: usize, leases: usize) -> usize {
    ROW_BYTES + destination + keys * size_of::<Key>() + leases * size_of::<Lease>()
}

/// How long before its last lease ends a destination in use is looked up
/// again, and how long past that end its newest leases stay usable while
/// the lookup runs. i2pd's `LEASE_ENDDATE_THRESHOLD` (51 s) for both. A
/// stream leaves a lease at the same lead.
pub(super) const LEAD: u32 = crate::streaming::LEASE_LEAD;
pub(super) const GRACE: u32 = 51;
/// The least time between two such lookups for one destination.
pub(super) const REFRESH_SPACING: u32 = 30;

pub(super) struct Peer {
    pub destination: Bytes,
    pub keys: Box<[Key]>,
    pub preferred: Key,
    pub published: u32,
    pub expires: u32,
    leases: Box<[Lease]>,
    used: u64,
    // When the row leaves: `expires`, or with the grace once kept.
    due: u32,
    pub local: bool,
    // In use near its end: the leases carry the grace, and the row lives
    // until `expires + GRACE`.
    kept: bool,
    // The earliest time another refresh may be asked for.
    asked: u32,
    charge: Charge,
}

impl Peer {
    fn expiry(record: &lease::Verified<'_>, now: u32) -> Result<u32> {
        let expires = record
            .leases()
            .map(|lease| lease.expires)
            .max()
            .ok_or(Error::Unreachable)?
            .min(record.expires());
        if expires <= now {
            return Err(Error::Unreachable);
        }
        Ok(expires)
    }

    // A row is charged what it holds: a charge reused from a larger row
    // gives back the rest.
    fn from_row(row: Row, local: bool, mut charge: Charge) -> Self {
        if let Some(spare) = charge.bytes().checked_sub(row.held())
            && let Ok(spare) = charge.take(spare)
        {
            drop(spare);
        }
        Self {
            destination: row.destination,
            keys: row.keys,
            preferred: row.preferred,
            leases: row.leases,
            published: row.published,
            expires: row.expires,
            used: 0,
            due: row.expires,
            local,
            kept: false,
            asked: 0,
            charge,
        }
    }

    // The bytes a row for `record` holds.
    fn held(record: &lease::Verified<'_>) -> usize {
        held(
            record.destination().len(),
            record.keys().count(),
            record.leases().count(),
        )
    }

    fn rank(&self) -> (bool, u64) {
        (self.local, self.used)
    }

    /// The lease `draw` picks, or for a resend the one `turn` places after
    /// it, in lease set order. See `pick`.
    pub fn gateway(&self, now: u32, draw: u32, turn: u8) -> Result<Lease> {
        pick(&self.leases, now, draw, turn).ok_or(Error::Unreachable)
    }
}

/// Only leases with more than `LEAD` left are picked: one that close to
/// its end may lose its tunnel before the packet arrives, and i2pd moves
/// a stream off it then. With none, the live lease that ends last.
fn pick(leases: &[Lease], now: u32, draw: u32, turn: u8) -> Option<Lease> {
    let fresh = |l: &&Lease| l.expires > now.saturating_add(LEAD);
    let count = leases.iter().filter(fresh).count();
    if count == 0 {
        return leases
            .iter()
            .filter(|l| l.expires > now)
            .max_by_key(|l| l.expires)
            .copied();
    }
    let first = ((u64::from(draw) * count as u64) >> 32) as usize;
    leases
        .iter()
        .filter(fresh)
        .nth((first + usize::from(turn)) % count)
        .copied()
}

// Public destination, up to eight keys, sixteen leases and table backing:
// the most a row holds, by which an address's row limit is read.
pub(crate) const PEER_BYTES: usize = 2304;
// A row without its destination, keys and leases: the row, its table
// entry with the table's spare eighth, and its two index entries with
// their share of the tree nodes.
const ROW_BYTES: usize = (size_of::<Peer>() + size_of::<DestHash>()) * 8 / 7
    + 2 * (size_of::<((bool, u64), DestHash)>() + 24);

/// The peer records one address holds, at most the limit read from its
/// share at each admission; a smaller limit only refuses room. A row whose
/// peer has a live stream is pinned: it leaves at its expiry, never for
/// room. The others leave for room unsolicited first, then least
/// recently used.
pub(super) struct Cache {
    rows: HashMap<DestHash, Peer>,
    peak: usize,
    // Unpinned rows by eviction rank.
    order: BTreeSet<((bool, u64), DestHash)>,
    expiry: BTreeSet<(u32, DestHash)>,
    pinned: HashSet<DestHash>,
    // The Directory bytes the pinned set's table holds.
    pins: Storage,
    tick: u64,
}

impl Cache {
    pub fn new() -> Self {
        Self {
            rows: HashMap::new(),
            peak: 0,
            order: BTreeSet::new(),
            expiry: BTreeSet::new(),
            pinned: HashSet::new(),
            pins: Storage::default(),
            tick: 0,
        }
    }

    fn remove(&mut self, hash: DestHash) -> Option<Charge> {
        let peer = self.rows.remove(&hash)?;
        self.order.remove(&(peer.rank(), hash));
        self.expiry.remove(&(peer.due, hash));
        Some(peer.charge)
    }

    /// Whether the peer has a live stream.
    pub fn pinned(&self, hash: &DestHash) -> bool {
        self.pinned.contains(hash)
    }

    /// The peer has a live stream: its row leaves the eviction order.
    /// False when it was pinned already.
    pub fn pin(&mut self, budget: &Budget, hash: DestHash) -> bool {
        if !self.pinned.insert(hash) {
            return false;
        }
        self.settle_pins(budget);
        if let Some(peer) = self.rows.get(&hash) {
            self.order.remove(&(peer.rank(), hash));
        }
        true
    }

    /// The peer's last live stream ended. False when it was not pinned.
    pub fn unpin(&mut self, budget: &Budget, hash: DestHash) -> bool {
        if !self.pinned.remove(&hash) {
            return false;
        }
        self.pinned.shrink();
        self.settle_pins(budget);
        if let Some(peer) = self.rows.get(&hash) {
            self.order.insert((peer.rank(), hash));
        }
        true
    }

    // Charge the pinned set's table. A pin is never refused for want of
    // bytes: a refused charge stays as it was until the set changes again.
    fn settle_pins(&mut self, budget: &Budget) {
        let want = table_bytes::<DestHash>(self.pinned.capacity());
        let _ = self.pins.settle(budget, Class::Directory, want);
    }

    pub fn deadline(&self) -> Option<u32> {
        self.expiry.first().map(|&(at, _)| at)
    }

    pub fn expire(&mut self, now: u32) {
        while let Some(&(at, key)) = self.expiry.first()
            && at <= now
        {
            drop(self.remove(key));
        }
        // Reclaim the backing once a third of the cache has expired, even
        // if those expiries were spread over many different deadlines.
        if self.peak != 0 && self.rows.len() * 3 <= self.peak * 2 {
            self.rows.shrink_to_fit();
            self.peak = self.rows.len();
        }
    }

    pub fn leases(&self, hash: DestHash) -> &[Lease] {
        self.rows.get(&hash).map_or(&[], |peer| &*peer.leases)
    }

    pub fn get(&mut self, hash: DestHash, now: u32) -> Option<&Peer> {
        self.expire(now);
        let peer = self.rows.get_mut(&hash)?;
        let ranked = self.order.remove(&(peer.rank(), hash));
        self.tick = self.tick.wrapping_add(1);
        peer.used = self.tick;
        if ranked {
            self.order.insert((peer.rank(), hash));
        }
        Some(peer)
    }

    pub fn protect(&mut self, hash: DestHash) {
        if let Some(peer) = self.rows.get_mut(&hash)
            && !peer.local
        {
            let ranked = self.order.remove(&(peer.rank(), hash));
            peer.local = true;
            if ranked {
                self.order.insert((peer.rank(), hash));
            }
        }
    }

    /// For a destination being sent to: whether its lease set should be
    /// looked up now, because its last lease ends within `LEAD` and no
    /// refresh was asked for in the last `REFRESH_SPACING`. The first time,
    /// its leases and its row are kept `GRACE` past their end, so sending
    /// goes on while the lookup runs. Returns `(lookup, kept)`, where `kept`
    /// says the leases changed.
    pub fn renew(&mut self, hash: DestHash, now: u32) -> (bool, bool) {
        let Some(peer) = self.rows.get_mut(&hash) else {
            return (false, false);
        };
        if now.saturating_add(LEAD) < peer.expires || now < peer.asked {
            return (false, false);
        }
        peer.asked = now.saturating_add(REFRESH_SPACING);
        if peer.kept {
            return (true, false);
        }
        peer.kept = true;
        for lease in &mut peer.leases {
            lease.expires = lease.expires.saturating_add(GRACE);
        }
        self.expiry.remove(&(peer.due, hash));
        peer.due = peer.expires.saturating_add(GRACE);
        self.expiry.insert((peer.due, hash));
        (true, true)
    }

    pub fn accept(
        &mut self,
        budget: &Budget,
        expected: DestHash,
        record: Validated,
        now: u32,
    ) -> Result<Bytes> {
        if expected != record.target {
            return Err(Error::Open(Unreached::Refused(Refusal::Invalid)));
        }
        if record.row.expires <= now {
            return Err(Error::Open(Unreached::Refused(Refusal::Expired)));
        }
        if let Some(old) = self.get(expected, now)
            && old.published >= record.row.published
        {
            let dest = old.destination.clone();
            self.protect(expected);
            return Ok(dest);
        }
        let charge = self.charge(budget, expected, record.row.held(), true)?;
        let destination = record.row.destination.clone();
        self.install(expected, Peer::from_row(record.row, true, charge));
        Ok(destination)
    }

    #[cfg(test)]
    pub fn insert(
        &mut self,
        budget: &Budget,
        record: &lease::Verified<'_>,
        now: u32,
    ) -> Result<()> {
        self.learn(budget, record, now, true)
    }

    pub fn learn(
        &mut self,
        budget: &Budget,
        record: &lease::Verified<'_>,
        now: u32,
        mut local: bool,
    ) -> Result<()> {
        let hash = record.hash();
        let expires = Peer::expiry(record, now)?;
        if let Some(old) = self.get(hash, now) {
            local |= old.local;
            if old.published >= record.published() {
                if local && !old.local {
                    self.protect(hash);
                }
                return Ok(());
            }
        }
        let charge = self.charge(budget, hash, Peer::held(record), local)?;
        self.install(
            hash,
            Peer::from_row(Row::of(record, expires), local, charge),
        );
        Ok(())
    }

    // The charge for `hash`'s new row of `need` bytes, within the
    // address's limit read now. Its old row's charge is used, topped up
    // from the class when short, so a competing destination cannot take the
    // released space in between; unpinned rows other than `hash` end for
    // room (a row not this address's own only for one that is not either).
    // The old row goes only once the charge is in hand, so a refusal keeps
    // it.
    fn charge(
        &mut self,
        budget: &Budget,
        hash: DestHash,
        need: usize,
        local: bool,
    ) -> Result<Charge> {
        let limit = budget.lease_rows_per_address();
        let held = self.rows.get(&hash).map_or(0, |peer| peer.charge.bytes());
        let short = need.saturating_sub(held);
        let mut more = None;
        while short != 0 && more.is_none() {
            let others = self.rows.len() - usize::from(self.rows.contains_key(&hash));
            if others < limit
                && let Ok(charge) = budget.charge(Class::Directory, short)
            {
                more = Some(charge);
                break;
            }
            let oldest = self.order.iter().copied().find(|&(_, peer)| peer != hash);
            match oldest {
                Some(((protected, _), oldest)) if local || !protected => {
                    more = self.remove(oldest).filter(|charge| charge.bytes() >= short);
                }
                Some(_) | None => return Err(Error::Records),
            }
        }
        if let Some(peer) = self.rows.get_mut(&hash)
            && let Some(more) = more.take()
        {
            peer.charge.merge(more).map_err(|_| Error::Records)?;
        }
        match self.remove(hash) {
            Some(old) => Ok(old),
            None => more.ok_or(Error::Records),
        }
    }

    fn install(&mut self, hash: DestHash, mut peer: Peer) {
        self.tick = self.tick.wrapping_add(1);
        peer.used = self.tick;
        peer.due = peer.expires;
        if !self.pinned.contains(&hash) {
            self.order.insert((peer.rank(), hash));
        }
        self.expiry.insert((peer.due, hash));
        self.rows.insert(hash, peer);
        self.peak = self.peak.max(self.rows.len());
    }
}

#[test]
fn a_destination_from_a_failed_draw_is_never_built() {
    let env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(74);
    let mut failed = crate::sim::Failed(env);
    assert!(matches!(Keys::generate(&mut failed), Err(Error::Random)));
}

#[test]
fn indexed_cache_preserves_eviction_and_expiry_order_at_capacity() {
    use std::collections::BTreeSet;
    const N: usize = 512;
    let mut cache = Cache::new();
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(73);
    let keys = Keys::generate(&mut env).unwrap();
    let now = 1_800_000_000;
    let wire = keys
        .sign(
            &[Lease {
                gateway: crate::RouterHash::new([2; 32]),
                tunnel: 5,
                expires: now + 600,
            }],
            now,
        )
        .unwrap();
    let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
    let each = Peer::held(&record);
    let budget = Budget::new(64).unwrap();
    let mut order = BTreeSet::new();
    let mut expiry = BTreeSet::new();
    for round in 0..3u32 {
        let hash = |i: u32| {
            let mut key = [0; 32];
            key[..4].copy_from_slice(&(i + round * 512).to_be_bytes());
            DestHash::new(key)
        };
        for i in 0..N as u32 {
            let charge = budget.charge(Class::Directory, PEER_BYTES).unwrap();
            let end = now + 1 + i % 29;
            let local = i % 5 == 0;
            cache.install(
                hash(i),
                Peer::from_row(Row::of(&record, end), local, charge),
            );
            order.insert((local, cache.tick, hash(i)));
            expiry.insert((end, hash(i)));
        }
        for i in 0..N as u32 {
            let key = hash((i * 31) % 512);
            let row = &cache.rows[&key];
            order.remove(&(row.local, row.used, key));
            let local = cache.get(key, now).unwrap().local || i % 7 == 0;
            if local {
                cache.protect(key);
            }
            order.insert((local, cache.tick, key));
            assert!(cache.order.first().copied() == order.first().map(|&(l, t, h)| ((l, t), h)));
        }
        let full = cache.rows.capacity();
        while let Some(&(at, key)) = expiry.first() {
            assert!(cache.expiry.first().copied() == Some((at, key)));
            while let Some(&(due, key)) = expiry.first()
                && due == at
            {
                expiry.pop_first();
                let row = &cache.rows[&key];
                assert!(order.remove(&(row.local, row.used, key)));
            }
            cache.expire(at);
            assert_eq!(cache.rows.len(), expiry.len());
            assert_eq!(
                budget.used(crate::budget::Class::Directory),
                expiry.len() * each
            );
            if expiry.len() <= N / 4 {
                assert!(cache.rows.capacity() < full);
            }
            assert!(cache.order.first().copied() == order.first().map(|&(l, t, h)| ((l, t), h)));
        }
        assert!(cache.rows.is_empty());
        assert_eq!(cache.rows.capacity(), 0);
        assert_eq!(cache.deadline(), None);
        assert_eq!(budget.used(crate::budget::Class::Directory), 0);
    }
}

// An address holds no Directory bytes for rows it has not learned: each
// row is charged from the class as it is learned, and a full class lets
// none in.
#[test]
fn an_address_charges_each_row_from_the_class_as_it_learns_it() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(74);
    let now = 1_800_000_000;
    let records: Vec<_> = (0..5)
        .map(|_| {
            Keys::generate(&mut env)
                .unwrap()
                .sign(
                    &[Lease {
                        gateway: crate::RouterHash::new([2; 32]),
                        tunnel: 5,
                        expires: now + 600,
                    }],
                    now,
                )
                .unwrap()
        })
        .collect();
    let budget = Budget::configured(64).unwrap();
    // The router directory charges general bytes until it is refused.
    let mut router = Vec::new();
    let mut size = 1 << 20;
    while size > 0 {
        match budget.charge(Class::Directory, size) {
            Ok(charge) => router.push(charge),
            Err(_) => size /= 2,
        }
    }
    let record = |i: usize| {
        lease::LeaseSet::parse(&records[i])
            .unwrap()
            .verify(now)
            .unwrap()
    };
    let mut cache = Cache::new();
    assert!(matches!(
        cache.learn(&budget, &record(0), now, false),
        Err(Error::Records)
    ));
    drop(router);
    for i in 0..5 {
        let before = budget.used(Class::Directory);
        cache.learn(&budget, &record(i), now, false).unwrap();
        assert_eq!(
            budget.used(Class::Directory) - before,
            Peer::held(&record(i))
        );
    }
    assert_eq!(cache.rows.len(), 5);
    cache.expire(now + 600);
    assert_eq!(budget.used(Class::Directory), 0);
}

#[cfg(test)]
#[test]
fn a_lease_within_51_s_of_its_end_is_picked_only_when_no_other_is_live() {
    use weaver_i2p_proto::RouterHash;
    let lease = |tunnel, expires| Lease {
        gateway: RouterHash::new([tunnel as u8; 32]),
        tunnel,
        expires,
    };
    let now = 1_000;
    let leases = [lease(1, now + 51), lease(2, now + 52), lease(3, now + 600)];
    let picked = |turn| pick(&leases, now, 0, turn).unwrap().tunnel;
    assert_eq!([picked(0), picked(1), picked(2)], [2, 3, 2]);
    let ending = [lease(1, now + 40), lease(2, now + 10), lease(3, now)];
    for turn in 0..3 {
        assert_eq!(pick(&ending, now, u32::MAX, turn).unwrap().tunnel, 1);
    }
    assert!(pick(&[lease(1, now)], now, 0, 0).is_none());
}

#[cfg(test)]
fn signed(env: &mut impl Env, now: u32, leases: u32) -> Bytes {
    let leases: Vec<_> = (0..leases)
        .map(|tunnel| Lease {
            gateway: crate::RouterHash::new([2 + tunnel as u8; 32]),
            tunnel: 5 + tunnel,
            expires: now + 600,
        })
        .collect();
    Keys::generate(env).unwrap().sign(&leases, now).unwrap()
}

// The row count is the address's share of the Directory bytes. At the
// limit a new record displaces the oldest row without a live stream; with
// every row pinned it is refused, and every pinned row stays.
#[test]
fn an_address_holds_its_share_of_peer_records_and_keeps_pinned_ones() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(75);
    let now = 1_800_000_000;
    let budget = Budget::configured(64).unwrap();
    let address = budget.address();
    let limit = budget.lease_rows_per_address();
    assert_eq!(
        limit,
        budget.general_limit(Class::Directory) / 2 / PEER_BYTES
    );
    let mut cache = Cache::new();
    let mut held = Vec::new();
    for _ in 0..limit {
        let wire = signed(&mut env, now, 1);
        let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
        cache.learn(&budget, &record, now, true).unwrap();
        held.push(record.hash());
    }
    assert_eq!(cache.rows.len(), limit);
    // One past the limit displaces the least recently used row.
    let wire = signed(&mut env, now, 1);
    let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
    cache.learn(&budget, &record, now, true).unwrap();
    assert!(cache.get(held[0], now).is_none());
    held[0] = record.hash();
    for &peer in &held {
        assert!(cache.pin(&budget, peer));
    }
    let used = budget.used(Class::Directory);
    let wire = signed(&mut env, now, 1);
    let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
    assert!(matches!(
        cache.learn(&budget, &record, now, true),
        Err(Error::Records)
    ));
    assert_eq!(budget.used(Class::Directory), used);
    assert_eq!(cache.rows.len(), limit);
    assert!(held.iter().all(|&peer| cache.get(peer, now).is_some()));
    // At its last stream's end a row may leave for room again.
    assert!(cache.unpin(&budget, held[1]));
    cache.learn(&budget, &record, now, true).unwrap();
    assert!(cache.get(held[1], now).is_none());
    // A pinned row still leaves when its leases end.
    cache.expire(now + 600);
    assert!(cache.rows.is_empty());
    drop(address);
}

// The pinned set's table is charged to Directory as it grows, and given
// back as its peers' last streams end.
#[test]
fn the_pinned_set_is_charged_and_given_back() {
    let budget = Budget::configured(64).unwrap();
    let idle = budget.used(Class::Directory);
    let mut cache = Cache::new();
    let peers: Vec<DestHash> = (0..=255).map(|n| DestHash::new([n; 32])).collect();
    for &peer in &peers {
        assert!(cache.pin(&budget, peer));
    }
    let held = table_bytes::<DestHash>(cache.pinned.capacity());
    assert!(held > 0);
    assert_eq!(cache.pins.bytes(), held);
    assert_eq!(budget.used(Class::Directory), idle + held);
    for &peer in &peers {
        assert!(cache.unpin(&budget, peer));
    }
    assert_eq!(cache.pinned.capacity(), 0);
    assert_eq!(cache.pins.bytes(), 0);
    assert_eq!(budget.used(Class::Directory), idle);
}

// A row is charged what it holds, not the largest record's charge.
#[test]
fn a_peer_record_is_charged_what_it_holds() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(76);
    let now = 1_800_000_000;
    let budget = Budget::configured(64).unwrap();
    let mut cache = Cache::new();
    let before = budget.used(Class::Directory);
    let wire = signed(&mut env, now, 2);
    let record = lease::LeaseSet::parse(&wire).unwrap().verify(now).unwrap();
    cache.learn(&budget, &record, now, false).unwrap();
    let row = budget.used(Class::Directory) - before;
    assert_eq!(row, Peer::held(&record));
    assert!(row * 2 < PEER_BYTES);
    // A validated lookup reply holds its wire bytes' charge until its row
    // is charged what it holds, in the cache.
    let wire = signed(&mut env, now, 2);
    let target = lease::LeaseSet::parse(&wire)
        .unwrap()
        .verify(now)
        .unwrap()
        .hash();
    let charge = budget.charge(Class::Directory, wire.len()).unwrap();
    let validated = Validated::verify(target, &wire, now, charge).unwrap();
    assert_eq!(validated.row.held(), row);
    let before = budget.used(Class::Directory);
    let mut cache = Cache::new();
    cache.accept(&budget, target, validated, now).unwrap();
    assert_eq!(budget.used(Class::Directory), before - wire.len() + row);
}

// A newer record that cannot be charged leaves the row it would replace,
// pinned or not, as it was.
#[test]
fn a_refused_replacement_keeps_the_row_it_would_replace() {
    let mut env = crate::sim::Simulation::new(std::time::UNIX_EPOCH).env(77);
    let now = 1_800_000_000;
    let budget = Budget::new(64).unwrap();
    let keys = Keys::generate(&mut env).unwrap();
    let leases = |count: u32, expires| -> Vec<Lease> {
        (0..count)
            .map(|tunnel| Lease {
                gateway: crate::RouterHash::new([2 + tunnel as u8; 32]),
                tunnel: 5 + tunnel,
                expires,
            })
            .collect()
    };
    for pinned in [false, true] {
        let mut cache = Cache::new();
        let old = keys.sign(&leases(1, now + 600), now).unwrap();
        let old = lease::LeaseSet::parse(&old).unwrap().verify(now).unwrap();
        let hash = old.hash();
        cache.learn(&budget, &old, now, true).unwrap();
        if pinned {
            assert!(cache.pin(&budget, hash));
        }
        let newer = keys.sign(&leases(8, now + 700), now + 1).unwrap();
        let newer = lease::LeaseSet::parse(&newer).unwrap().verify(now).unwrap();
        assert!(Peer::held(&newer) > Peer::held(&old));
        let free = budget.general_limit(Class::Directory) - budget.used(Class::Directory);
        let fill = budget.charge(Class::Directory, free).unwrap();
        let used = budget.used(Class::Directory);
        assert!(matches!(
            cache.learn(&budget, &newer, now, true),
            Err(Error::Records)
        ));
        assert_eq!(budget.used(Class::Directory), used);
        let row = cache.get(hash, now).unwrap();
        assert_eq!((row.published, row.expires), (now, now + 600));
        assert_eq!(cache.pinned(&hash), pinned);
        drop(fill);
        cache.learn(&budget, &newer, now, true).unwrap();
        let row = cache.get(hash, now).unwrap();
        assert_eq!((row.published, row.expires), (now + 1, now + 700));
        assert_eq!(cache.rows.len(), 1);
        assert_eq!(
            budget.used(Class::Directory),
            Peer::held(&newer) + cache.pins.bytes()
        );
    }
}
