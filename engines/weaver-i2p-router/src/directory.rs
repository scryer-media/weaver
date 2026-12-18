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
use weaver_i2p_proto::{record::RouterInfo, routing};

pub mod lookup;

pub const MAX_AGE_SECS: u64 = 30 * 86400;
const ROUTERS: usize = routing::MAX_PEERS;
const ADDRESS_ROUTERS: usize = 256;
const FORMAT: u32 = 1;

pub(crate) fn fresh(published_ms: u64, now_ms: u64) -> bool {
    !weaver_i2p_proto::record::too_new(published_ms, now_ms)
        && now_ms.saturating_sub(published_ms) <= MAX_AGE_SECS * 1000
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
    info: weaver_i2p_proto::record::SignedRecord,
}

impl Verified {
    /// Call on a verification worker. Signature and metadata are checked
    /// together once, before the record can influence a lookup.
    pub fn parse(wire: Bytes, now_ms: u64) -> Result<Self> {
        let ri = RouterInfo::parse(&wire, ROUTER_INFO_MAX)
            .and_then(RouterInfo::verify)
            .map_err(|_| Error::Record)?;
        Self::from_checked(ri, now_ms)
    }

    pub(super) fn from_checked(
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
        let floodfill = props
            .get(b"caps")
            .is_some_and(|caps| caps.contains(&b'f') && !caps.contains(&b'H'));
        Ok(Self {
            hash: ri.hash(),
            published_ms,
            floodfill,
            info: ri.retain(),
        })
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

struct Entry {
    record: Verified,
    source: Source,
    floodfill_index: Option<usize>,
    position: usize,
    persisted: bool,
    _bytes: Charge,
}

struct Records {
    // Reserve metadata separately from variable-length payloads. This also
    // accounts for capacity retained by the indices after eviction.
    _indices: Charge,
    budget: Budget,
    limit: usize,
    rows: HashMap<RouterHash, Entry>,
    oldest: BTreeSet<(u64, RouterHash)>,
    floodfills: Vec<RouterHash>,
    peers: Vec<RouterHash>,
    removed: HashSet<RouterHash>,
    dirty: HashSet<RouterHash>,
    lookup: lookup::State,
}

impl Records {
    fn new(budget: Budget, limit: usize) -> Result<Self> {
        let indices = budget.charge(Class::Directory, limit * 576)?;
        Ok(Self {
            _indices: indices,
            budget,
            limit,
            rows: HashMap::new(),
            oldest: BTreeSet::new(),
            floodfills: Vec::new(),
            peers: Vec::with_capacity(limit),
            removed: HashSet::new(),
            dirty: HashSet::new(),
            lookup: lookup::State::new(),
        })
    }

    fn remove(&mut self, hash: RouterHash) -> bool {
        let Some(entry) = self.rows.remove(&hash) else {
            return false;
        };
        self.oldest.remove(&(entry.record.published_ms, hash));
        self.peers.swap_remove(entry.position);
        if let Some(moved) = self.peers.get(entry.position) {
            self.rows.get_mut(moved).expect("peer index").position = entry.position;
        }
        if let Some(i) = entry.floodfill_index {
            self.floodfills.swap_remove(i);
            if let Some(moved) = self.floodfills.get(i) {
                self.rows
                    .get_mut(moved)
                    .expect("indexed peer")
                    .floodfill_index = Some(i);
            }
        }
        self.dirty.remove(&hash);
        if entry.persisted {
            self.removed.insert(hash);
        }
        true
    }

    fn insert(&mut self, record: Verified, source: Source) -> Result<bool> {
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
        let bytes = record.wire().len() + 32;
        // Eviction is local to this owner. Pressure in one destination
        // cannot evict another destination's peers.
        let charge = loop {
            let oldest = self.oldest.first().copied();
            if self.rows.len() < self.limit || replacing {
                match self.budget.charge(Class::Directory, bytes) {
                    Ok(c) => break c,
                    Err(error) if oldest.is_none() => return Err(error.into()),
                    Err(_) => {}
                }
            }
            let Some((date, id)) = oldest else {
                return Err(Error::Full);
            };
            if (date, id) >= age_key {
                return Ok(false);
            }
            self.remove(id);
        };
        self.remove(hash);
        let persisted = self.removed.remove(&hash) || source == Source::Restored;
        let dirty = !matches!(source, Source::Restored | Source::Address(_));
        if dirty {
            self.dirty.insert(hash);
        }
        let floodfill_index = record.floodfill.then(|| {
            self.floodfills.push(hash);
            self.floodfills.len() - 1
        });
        self.oldest.insert(age_key);
        self.peers.push(hash);
        self.rows.insert(
            hash,
            Entry {
                position: self.peers.len() - 1,
                record,
                source,
                persisted,
                floodfill_index,
                _bytes: charge,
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
    }
}

/// Persistable router records. There is deliberately no generic public
/// insert operation taking an arbitrary source.
pub struct Directory(Records);

impl Directory {
    pub(crate) fn at(&self, i: usize) -> &Verified {
        &self.0.rows[&self.0.peers[i]].record
    }
    pub fn new(budget: Budget) -> Result<Self> {
        Ok(Self(Records::new(budget, ROUTERS)?))
    }
    pub fn len(&self) -> usize {
        self.0.rows.len()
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
        routing::closest(target, now.0, &self.0.floodfills, count).map_err(|_| Error::Selection)
    }
    pub fn expire(&mut self, now_ms: u64) {
        self.0.expire(now_ms)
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
    }
    pub(crate) fn retry(&mut self, written: Vec<RouterHash>, removed: Vec<RouterHash>) {
        let rows = &self.0.rows;
        self.0
            .dirty
            .extend(written.into_iter().filter(|h| rows.contains_key(h)));
        self.0
            .removed
            .extend(removed.into_iter().filter(|h| !rows.contains_key(h)));
    }
    pub(crate) fn clear(&mut self) {
        self.0.rows.clear();
        self.0.oldest.clear();
        self.0.floodfills.clear();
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
            records: Records::new(budget, ADDRESS_ROUTERS)?,
        })
    }
    pub fn owner(&self) -> DestHash {
        self.owner
    }
    pub fn generation(&self) -> Generation {
        self.generation
    }
    pub fn contains(&self, hash: &RouterHash) -> bool {
        self.records.rows.contains_key(hash)
    }
    pub fn source(&self, hash: &RouterHash) -> Option<Source> {
        self.records.rows.get(hash).map(|e| e.source)
    }
}

#[cfg(test)]
mod tests;
