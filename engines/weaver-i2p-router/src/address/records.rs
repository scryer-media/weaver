// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A signed peer record is retained only in the destination that got it.
//! Cache the verified fields so neither packet delivery nor stream creation
//! has to reparse or verify the wire image.

use super::{Error, Result};
use crate::{
    DestHash, Env,
    budget::{Budget, Charge, Class},
    timers::Timers,
};
use bytes::Bytes;
use std::collections::HashMap;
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
        let destination = Bytes::copy_from_slice(
            &lease::destination(&signing, &padding).map_err(|_| Error::Down)?,
        );
        let hash = crate::names::destination(&destination)?;
        let mut secret = Zeroizing::new([0; 32]);
        env.fill(&mut secret[..]);
        let classic = X25519::new(&secret).map_err(|_| Error::Down)?;
        env.fill(&mut secret[..]);
        let hybrid = X25519::new(&secret).map_err(|_| Error::Down)?;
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

/// A charged, authenticated address record. Only these fields cross the
/// worker boundary. The router directory never receives a copy.
pub(super) struct Validated {
    target: DestHash,
    peer: Peer,
}

impl Validated {
    pub fn verify(target: DestHash, wire: &[u8], now: u32, charge: Charge) -> Result<Self> {
        let verified = lease::LeaseSet::parse(wire)?.verify(now)?;
        if verified.hash() != target || verified.unpublished() {
            return Err(Error::Unreachable);
        }
        let peer = Peer::from_record(&verified, Peer::expiry(&verified, now)?, true, charge);
        Ok(Self { target, peer })
    }
}

pub(super) struct Peer {
    pub destination: Bytes,
    pub keys: Vec<Key>,
    pub preferred: Key,
    pub published: u32,
    pub expires: u32,
    leases: Vec<Lease>,
    used: u64,
    recency: Option<u32>,
    deadline: Option<u32>,
    pub local: bool,
    _charge: Charge,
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

    fn from_record(
        record: &lease::Verified<'_>,
        expires: u32,
        local: bool,
        charge: Charge,
    ) -> Self {
        Self {
            destination: Bytes::copy_from_slice(record.destination()),
            keys: record.keys().collect(),
            preferred: record.preferred(),
            leases: record.leases().collect(),
            published: record.published(),
            expires,
            used: 0,
            recency: None,
            deadline: None,
            local,
            _charge: charge,
        }
    }

    pub fn gateway(&self, now: u32, draw: u32) -> Result<Lease> {
        let count = self.leases.iter().filter(|l| l.expires > now).count();
        self.leases
            .iter()
            .filter(|l| l.expires > now)
            .nth(((u64::from(draw) * count as u64) >> 32) as usize)
            .copied()
            .ok_or(Error::Unreachable)
    }
}

const CAPACITY: usize = 512;
pub(super) const CACHE_INDICES: usize = 64 * 1024;

pub(super) struct Cache {
    rows: HashMap<DestHash, Peer>,
    order: Timers<(bool, u64), DestHash>,
    expiry: Timers<u32, DestHash>,
    tick: u64,
}

impl Default for Cache {
    fn default() -> Self {
        Self {
            rows: HashMap::new(),
            order: Timers::new(CAPACITY),
            expiry: Timers::new(CAPACITY),
            tick: 0,
        }
    }
}

impl Cache {
    fn remove(&mut self, hash: DestHash) {
        if let Some(peer) = self.rows.remove(&hash) {
            self.order.release(peer.recency);
            self.expiry.release(peer.deadline);
        }
    }

    pub fn leases(&self, hash: DestHash) -> &[Lease] {
        self.rows
            .get(&hash)
            .map_or(&[], |peer| peer.leases.as_slice())
    }

    pub fn get(&mut self, hash: DestHash, now: u32) -> Option<&Peer> {
        while let Some(key) = self.expiry.fire(now) {
            self.remove(key);
        }
        let peer = self.rows.get_mut(&hash)?;
        self.order.cancel(peer.recency);
        self.tick = self.tick.wrapping_add(1);
        peer.used = self.tick;
        self.order
            .set(&mut peer.recency, (peer.local, peer.used), hash);
        Some(peer)
    }

    pub fn protect(&mut self, hash: DestHash) {
        if let Some(peer) = self.rows.get_mut(&hash)
            && !peer.local
        {
            self.order.cancel(peer.recency);
            peer.local = true;
            self.order.set(&mut peer.recency, (true, peer.used), hash);
        }
    }

    pub fn accept(&mut self, expected: DestHash, record: Validated, now: u32) -> Result<Bytes> {
        if expected != record.target || record.peer.expires <= now {
            return Err(Error::Unreachable);
        }
        if let Some(old) = self.get(expected, now)
            && old.published >= record.peer.published
        {
            let dest = old.destination.clone();
            self.protect(expected);
            return Ok(dest);
        }
        self.remove(expected);
        if self.rows.len() >= CAPACITY
            && let Some((_, oldest)) = self.order.first()
        {
            self.remove(oldest);
        }
        let destination = record.peer.destination.clone();
        self.install(expected, record.peer);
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
        self.remove(hash);
        let charge = loop {
            if self.rows.len() < CAPACITY
                && let Ok(charge) = budget.charge(Class::Directory, 2304)
            {
                break charge;
            }
            let Some(((protected, _), oldest)) = self.order.first() else {
                return Err(Error::Busy);
            };
            if protected && !local {
                return Err(Error::Busy);
            }
            self.remove(oldest);
        };
        self.install(hash, Peer::from_record(record, expires, local, charge));
        Ok(())
    }

    fn install(&mut self, hash: DestHash, mut peer: Peer) {
        self.tick = self.tick.wrapping_add(1);
        peer.used = self.tick;
        self.order
            .set(&mut peer.recency, (peer.local, peer.used), hash);
        self.expiry.set(&mut peer.deadline, peer.expires, hash);
        self.rows.insert(hash, peer);
    }
}

#[test]
fn indexed_cache_preserves_eviction_and_expiry_order_at_capacity() {
    use std::collections::BTreeSet;
    let mut cache = Cache::default();
    assert!(cache.order.heap_bytes() + cache.expiry.heap_bytes() <= CACHE_INDICES);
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
    let budget = Budget::new(64).unwrap();
    let mut order = BTreeSet::new();
    let mut expiry = BTreeSet::new();
    for round in 0..3u32 {
        let hash = |i: u32| {
            let mut key = [0; 32];
            key[..4].copy_from_slice(&(i + round * 512).to_be_bytes());
            DestHash::new(key)
        };
        for i in 0..CAPACITY as u32 {
            let charge = budget.charge(Class::Directory, 2304).unwrap();
            let end = now + 1 + i % 29;
            let local = i % 5 == 0;
            cache.install(hash(i), Peer::from_record(&record, end, local, charge));
            order.insert((local, cache.tick, hash(i)));
            expiry.insert((end, hash(i)));
        }
        for i in 0..CAPACITY as u32 {
            let key = hash((i * 31) % 512);
            let row = &cache.rows[&key];
            order.remove(&(row.local, row.used, key));
            let local = cache.get(key, now).unwrap().local || i % 7 == 0;
            if local {
                cache.protect(key);
            }
            order.insert((local, cache.tick, key));
            assert!(cache.order.first() == order.first().map(|&(l, t, h)| ((l, t), h)));
        }
        while let Some((at, key)) = expiry.pop_first() {
            assert!(cache.expiry.first() == Some((at, key)));
            let row = &cache.rows[&key];
            assert!(order.remove(&(row.local, row.used, key)));
            cache.remove(key);
            assert!(cache.order.first() == order.first().map(|&(l, t, h)| ((l, t), h)));
        }
        assert!(cache.rows.is_empty());
        assert_eq!(budget.used(Class::Directory), 0);
    }
}
