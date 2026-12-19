// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Reassembly is session-local. Fragments have an ordinal but no byte
//! offset. Admit at most one immutable value for each ordinal and join
//! only after every position up to the declared last one has arrived.

use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use super::*;
use crate::driver::metrics::{Ssu2Discard, Ssu2Discards};

// Even eight maximum-size messages occupy less than a fifth of the
// smallest reassembly pool, including fragment storage and ordinals.
const INCOMPLETE: usize = 8;
const RECENT: usize = 512;
const TTL: Duration = Duration::from_secs(10);

type Key = (Instant, u64, u32);
type Counts = [AtomicU64; Ssu2Discard::ALL.len()];

/// The store, and the discards of every session that shares it.
#[derive(Clone)]
pub(crate) struct Fragments(Arc<Mutex<Store>>, Arc<Counts>);

impl Default for Fragments {
    fn default() -> Self {
        // A standalone link already reserves its local indices.
        Self::new(Some(INCOMPLETE), false)
    }
}

impl Fragments {
    pub(crate) fn shared(budget: &Budget) -> std::result::Result<Self, crate::budget::Error> {
        // The reassembly permit bounds the number of simultaneous slots,
        // under the ceiling of the moment. The timer and hash table grow
        // with the assemblies held, and are charged with them, so they
        // compete with the buffers they index.
        let _ = budget;
        Ok(Self::new(None, true))
    }

    // `limit` bounds a standalone link's slots; the shared store's are
    // bounded by its class.
    fn new(limit: Option<usize>, charged: bool) -> Self {
        let counts = Arc::new(Counts::default());
        Self(
            Arc::new(Mutex::new(Store {
                rows: HashMap::new(),
                timers: limit
                    .map_or_else(crate::timers::Timers::lazy, crate::timers::Timers::bounded),
                serial: 0,
                counts: counts.clone(),
                charged,
                index: None,
            })),
            counts,
        )
    }

    /// The bytes charged for the shared indices.
    #[cfg(test)]
    pub(crate) fn index_bytes(&self) -> usize {
        let store = self.0.lock().unwrap();
        store.index.as_ref().map_or(0, Charge::bytes)
    }

    pub(crate) fn discards(&self) -> Ssu2Discards {
        Ssu2Discards::from(std::array::from_fn(|i| self.1[i].load(Ordering::Relaxed)))
    }
}

fn count(counts: &Counts, reason: Ssu2Discard) {
    counts[reason as usize].fetch_add(1, Ordering::Relaxed);
}

struct Store {
    serial: u64,
    rows: HashMap<Key, Box<Assembly>>,
    timers: crate::timers::Timers<Instant, (u64, u32)>,
    counts: Arc<Counts>,
    // Whether the indices are charged here; a standalone link's are not.
    charged: bool,
    // The timer and hash table, INDEX_BYTES an assembly in steps of
    // INDEX_STEP up to the limit. Given back down to twice the use, with
    // the table shrunk, at a quarter or less, and wholly when empty.
    index: Option<Charge>,
}

const INDEX_BYTES: usize = 160;

// The assemblies the class holds at once, each with its index entry.
fn limit(budget: &Budget) -> usize {
    budget.limit(Class::Reassembly) / (size_of::<Assembly>() + 256 + INDEX_BYTES)
}
const INDEX_STEP: usize = 64;

struct Assembly {
    timer: Option<u32>,
    evictions: Arc<AtomicU64>,
    final_index: Option<u8>,
    mask: u64,
    size: usize,
    parts: [Option<Owned>; 64],
    _charge: Charge,
}

struct Owned {
    bytes: Vec<u8>,
    _charge: Charge,
}

impl AsRef<[u8]> for Owned {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[derive(Default)]
pub(super) struct Assembler {
    fragments: Fragments,
    partial: HashMap<u32, Key>,
    /// The keys of `partial`, in deadline order.
    order: BTreeSet<Key>,
    evictions: Arc<AtomicU64>,
    recent: HashSet<u32>,
    delivered: VecDeque<(Instant, u32)>,
    dropped: u64,
}

impl Drop for Assembler {
    fn drop(&mut self) {
        if self.partial.is_empty() {
            return;
        }
        let mut store = self.fragments.0.lock().unwrap();
        for key in self.partial.values() {
            store.remove(key);
        }
    }
}

impl Assembler {
    pub(super) fn shared(&mut self, fragments: &Fragments) {
        debug_assert!(self.partial.is_empty());
        self.fragments = fragments.clone();
    }

    pub(super) fn discarded(&self) -> u64 {
        self.dropped
            .saturating_add(self.evictions.load(Ordering::Relaxed))
    }

    pub fn due(&self) -> Option<Instant> {
        self.order.first().map(|key| key.0)
    }

    fn unlink(&mut self, id: u32) -> Option<Key> {
        let key = self.partial.remove(&id)?;
        self.order.remove(&key);
        Some(key)
    }

    fn remove(&mut self, id: u32) -> Option<Box<Assembly>> {
        let key = self.unlink(id)?;
        self.fragments.0.lock().unwrap().remove(&key)
    }

    fn discard(&mut self, reason: Ssu2Discard) {
        self.dropped = self.dropped.saturating_add(1);
        count(&self.fragments.1, reason);
    }

    fn evict(&mut self, id: u32, reason: Ssu2Discard) {
        self.remove(id);
        self.discard(reason);
    }

    pub fn expire(&mut self, now: Instant) {
        while let Some(&(until, _, id)) = self.order.first() {
            if until > now {
                break;
            }
            if self.remove(id).is_some() {
                self.discard(Ssu2Discard::Expired);
            }
        }
        while let Some(&(until, id)) = self.delivered.front() {
            if until > now {
                break;
            }
            self.delivered.pop_front();
            self.recent.remove(&id);
        }
    }
}

impl Store {
    fn remove(&mut self, key: &Key) -> Option<Box<Assembly>> {
        let row = self.rows.remove(key)?;
        self.timers.release(row.timer);
        self.shrink_index();
        Some(row)
    }

    // Whether one more assembly needs index bytes the class does not have.
    fn index_short(&self, budget: &Budget) -> bool {
        let need = self.rows.len() + 1;
        let have = self.index.as_ref().map_or(0, Charge::bytes) / INDEX_BYTES;
        self.charged && need > have && budget.free(Class::Reassembly) < (need - have) * INDEX_BYTES
    }

    fn grow_index(&mut self, budget: &Budget) -> std::result::Result<(), crate::budget::Error> {
        let need = self.rows.len() + 1;
        let have = self.index.as_ref().map_or(0, Charge::bytes) / INDEX_BYTES;
        if !self.charged || need <= have {
            return Ok(());
        }
        // A whole step when the class has it, else the one entry.
        let step = need
            .next_multiple_of(INDEX_STEP)
            .min(limit(budget).max(need))
            - have;
        let entries = if budget.free(Class::Reassembly) >= step * INDEX_BYTES {
            step
        } else {
            need - have
        };
        let more = budget.charge(Class::Reassembly, entries * INDEX_BYTES)?;
        match &mut self.index {
            Some(index) => index.merge(more),
            None => {
                self.index = Some(more);
                Ok(())
            }
        }
    }

    fn shrink_index(&mut self) {
        let used = self.rows.len();
        let have = self.index.as_ref().map_or(0, Charge::bytes) / INDEX_BYTES;
        if used == 0 {
            if have > 0 {
                self.index = None;
                self.rows.shrink_to(0);
            }
            return;
        }
        if have < 4 * INDEX_STEP || used * 4 > have {
            return;
        }
        let keep = (2 * used).next_multiple_of(INDEX_STEP);
        if let Some(index) = &mut self.index {
            drop(index.take((have - keep) * INDEX_BYTES));
        }
        self.rows.shrink_to(keep);
    }

    fn charge(&mut self, budget: &Budget, size: usize, active: Option<Key>) -> Result<Charge> {
        loop {
            match budget.charge(Class::Reassembly, size) {
                Ok(charge) => return Ok(charge),
                Err(e) => {
                    let Some((end, (serial, id))) = self.timers.first() else {
                        return Err(e.into());
                    };
                    let oldest = (end, serial, id);
                    if Some(oldest) == active {
                        return Err(e.into());
                    }
                    self.remove(&oldest)
                        .unwrap()
                        .evictions
                        .fetch_add(1, Ordering::Relaxed);
                    count(&self.counts, Ssu2Discard::Memory);
                }
            }
        }
    }

    fn start(
        &mut self,
        budget: &Budget,
        id: u32,
        now: Instant,
        evictions: Arc<AtomicU64>,
    ) -> Result<Key> {
        // With the class short, the oldest assembly makes room, as for its
        // buffers, before a charge that would be refused.
        while self.index_short(budget)
            && let Some((end, (serial, id))) = self.timers.first()
        {
            self.remove(&(end, serial, id))
                .unwrap()
                .evictions
                .fetch_add(1, Ordering::Relaxed);
            count(&self.counts, Ssu2Discard::Memory);
        }
        self.grow_index(budget)?;
        let charge = self.charge(budget, size_of::<Assembly>() + 256, None)?;
        let key = (now + TTL, self.serial, id);
        self.serial += 1;
        let mut timer = None;
        self.timers.set(&mut timer, key.0, (key.1, key.2));
        self.rows.insert(
            key,
            Box::new(Assembly {
                timer,
                evictions,
                final_index: None,
                mask: 0,
                size: 0,
                parts: std::array::from_fn(|_| None),
                _charge: charge,
            }),
        );
        Ok(key)
    }
}

impl Assembler {
    fn fragment(
        &mut self,
        budget: &Budget,
        id: u32,
        index: u8,
        last: bool,
        data: &[u8],
        now: Instant,
    ) -> Result<Option<Owned>> {
        if index >= 64 || data.is_empty() || data.len() > MAX_UDP {
            return Err(Error::Block);
        }
        // Shared by both families. Only fragmented traffic visits this
        // index. Global eviction releases the bytes immediately and leaves
        // at most INCOMPLETE small keys for the owner to unlink.
        let fragments = self.fragments.clone();
        let mut store = fragments.0.lock().unwrap();
        while let Some(&key) = self.order.first()
            && !store.rows.contains_key(&key)
        {
            self.unlink(key.2);
        }
        let key = if let Some(&key) = self.partial.get(&id) {
            key
        } else {
            if self.partial.len() == INCOMPLETE {
                let oldest = *self.order.first().unwrap();
                self.unlink(oldest.2);
                store.remove(&oldest);
                self.discard(Ssu2Discard::Displaced);
            }
            let key = store.start(budget, id, now, self.evictions.clone())?;
            self.partial.insert(id, key);
            self.order.insert(key);
            key
        };
        let current = &store.rows[&key];
        if let Some(held) = &current.parts[index as usize] {
            if held.bytes != data || (current.final_index == Some(index)) != last {
                return Err(Error::Block);
            }
            return Ok(None);
        }
        let bit = 1u64 << index;
        if current.size + data.len() > MAX_MESSAGE
            || current.final_index.is_some_and(|end| last || index > end)
            || (last && current.mask > bit)
        {
            return Err(Error::Block);
        }
        let charge = store.charge(budget, data.len() + 32, Some(key))?;
        let current = store.rows.get_mut(&key).unwrap();
        current.parts[index as usize] = Some(Owned {
            bytes: data.to_vec(),
            _charge: charge,
        });
        current.mask |= bit;
        current.size += data.len();
        if last {
            current.final_index = Some(index);
        }
        if current
            .final_index
            .is_none_or(|end| current.mask != u64::MAX >> (63 - end))
        {
            return Ok(None);
        }
        let complete = store.remove(&key).unwrap();
        self.unlink(id);
        let charge = store.charge(budget, complete.size + 128, None)?;
        drop(store);
        let mut bytes = Vec::with_capacity(complete.size);
        for part in complete.parts.into_iter().flatten() {
            bytes.extend_from_slice(&part.bytes);
        }
        Ok(Some(Owned {
            bytes,
            _charge: charge,
        }))
    }

    pub fn accept(
        &mut self,
        budget: &Budget,
        block: Block<'_>,
        now: Instant,
        wall_ms: u64,
    ) -> Option<Inbound> {
        let id = match block {
            Block::I2np(data) | Block::First(data) if data.len() > Header::Short.size() => {
                u32::from_be_bytes(data[1..5].try_into().unwrap())
            }
            Block::Follow {
                id,
                number: 1..=127,
                ..
            } => id,
            _ => {
                self.discard(Ssu2Discard::Invalid);
                return None;
            }
        };
        if self.recent.contains(&id) {
            return None;
        }
        let result = match block {
            Block::I2np(data) => budget
                .charge(Class::Links, data.len() + 128)
                .map(|charge| {
                    Some(Owned {
                        bytes: data.to_vec(),
                        _charge: charge,
                    })
                })
                .map_err(Error::from),
            Block::First(data) => self.fragment(budget, id, 0, false, data, now),
            Block::Follow {
                number, last, data, ..
            } => self.fragment(budget, id, number, last, data, now),
            _ => unreachable!(),
        };
        let owned = match result {
            Ok(None) => return None,
            Ok(Some(owned)) if message(&owned.bytes, wall_ms).is_ok() => owned,
            Ok(Some(_)) => {
                self.evict(id, Ssu2Discard::Invalid);
                return None;
            }
            Err(error) => {
                self.evict(id, discard_reason(&error));
                return None;
            }
        };
        self.remove(id);
        if self.delivered.len() == RECENT {
            let (_, old) = self.delivered.pop_front().unwrap();
            self.recent.remove(&old);
        }
        self.recent.insert(id);
        self.delivered
            .push_back((now + Duration::from_millis(MAX_LIFETIME_MS), id));
        Some(Inbound {
            bytes: Bytes::from_owner(owned),
        })
    }
}

/// Why a fragment's message was dropped when adding the fragment failed.
fn discard_reason(error: &Error) -> Ssu2Discard {
    match error {
        Error::Budget(_) | Error::Full => Ssu2Discard::Memory,
        Error::Limit
        | Error::Exhausted
        | Error::Replay
        | Error::Block
        | Error::Message
        | Error::Timeout => Ssu2Discard::Invalid,
    }
}

#[test]
fn shared_eviction_matches_ordered_deadlines_with_ties_and_reused_slots() {
    use std::collections::BTreeSet;
    let budget = Budget::new(64).unwrap();
    let fragments = Fragments::shared(&budget).unwrap();
    let mut store = fragments.0.lock().unwrap();
    let counter = Arc::<AtomicU64>::default();
    let mut reference = BTreeSet::new();
    let now = Instant::now();
    let limit = limit(&budget);
    for round in 0..3 {
        for n in 0..limit {
            let at = now + Duration::from_millis(((n * 23 + round) % 19) as u64);
            let key = store
                .start(&budget, (n % 11) as u32, at, counter.clone())
                .unwrap();
            assert!(reference.insert(key));
            assert_eq!(
                store.timers.first(),
                reference.first().map(|&(t, s, i)| (t, (s, i)))
            );
        }
        let retained = store.timers.heap_bytes()
            + store.rows.capacity().next_power_of_two() * (size_of::<(Key, Box<Assembly>)>() + 1);
        assert!(retained <= store.index.as_ref().map_or(0, Charge::bytes));
        while let Some((at, serial, id)) = reference.pop_first() {
            assert_eq!(store.timers.first(), Some((at, (serial, id))));
            assert!(store.remove(&(at, serial, id)).is_some());
        }
        assert!(store.timers.first().is_none());
        assert_eq!(budget.used(Class::Reassembly), 0);
        // With nothing held, the indices hold nothing.
        assert_eq!(store.timers.heap_bytes(), 0);
        assert_eq!(store.rows.capacity(), 0);
    }
}

#[test]
fn session_partials_leave_in_deadline_order_and_count_why() {
    let budget = Budget::new(64).unwrap();
    let fragments = Fragments::shared(&budget).unwrap();
    let mut a = Assembler::default();
    a.shared(&fragments);
    let now = Instant::now();
    let first = |id: u32| {
        let mut data = vec![0u8; 16];
        data[1..5].copy_from_slice(&id.to_be_bytes());
        data
    };
    for n in 0..=INCOMPLETE as u32 {
        let data = first(n + 1);
        let at = now + Duration::from_millis(u64::from(n));
        assert!(a.accept(&budget, Block::First(&data), at, 0).is_none());
        assert_eq!(a.order.len(), a.partial.len());
        assert_eq!(a.order.first(), a.partial.values().min());
    }
    // The ninth displaced the oldest.
    assert_eq!(fragments.discards().get(Ssu2Discard::Displaced), 1);
    let next = now + Duration::from_millis(1) + TTL;
    assert_eq!(a.due(), Some(next));
    a.expire(next);
    assert_eq!(fragments.discards().get(Ssu2Discard::Expired), 1);
    assert_eq!(a.order.first(), a.partial.values().min());
    a.expire(now + Duration::from_secs(60));
    assert!(a.order.is_empty() && a.partial.is_empty());
    assert_eq!(
        fragments.discards().get(Ssu2Discard::Expired),
        INCOMPLETE as u64
    );
    assert_eq!(a.discarded(), INCOMPLETE as u64 + 1);
    let unnumbered = Block::Follow {
        id: 1,
        number: 0,
        last: false,
        data: &[1],
    };
    assert!(a.accept(&budget, unnumbered, now, 0).is_none());
    assert_eq!(fragments.discards().get(Ssu2Discard::Invalid), 1);
}
