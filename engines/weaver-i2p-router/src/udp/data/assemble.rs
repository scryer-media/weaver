// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Reassembly is session-local. Fragments have an ordinal but no byte
//! offset. Admit at most one immutable value for each ordinal and join
//! only after every position up to the declared last one has arrived.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use super::*;

// Even eight maximum-size messages occupy less than a fifth of the
// smallest reassembly pool, including fragment storage and ordinals.
const INCOMPLETE: usize = 8;
const RECENT: usize = 512;
const TTL: Duration = Duration::from_secs(10);

type Key = (Instant, u64, u32);

#[derive(Clone)]
pub(crate) struct Fragments(Arc<Mutex<Store>>);

impl Default for Fragments {
    fn default() -> Self {
        // A standalone link already reserves its local indices.
        Self::new(INCOMPLETE, None)
    }
}

impl Fragments {
    pub(crate) fn shared(budget: &Budget) -> std::result::Result<Self, crate::budget::Error> {
        // The reassembly permit bounds the number of simultaneous slots.
        // Reserve both the timer and the retained hash table high water.
        let limit = budget.limit(Class::Reassembly) / (size_of::<Assembly>() + 256);
        let charge = budget.charge(Class::Links, limit * 160)?;
        Ok(Self::new(limit, Some(charge)))
    }

    fn new(limit: usize, charge: Option<Charge>) -> Self {
        Self(Arc::new(Mutex::new(Store {
            rows: HashMap::new(),
            timers: crate::timers::Timers::new(limit),
            serial: 0,
            _indices: charge,
        })))
    }
}

struct Store {
    serial: u64,
    rows: HashMap<Key, Box<Assembly>>,
    timers: crate::timers::Timers<Instant, (u64, u32)>,
    _indices: Option<Charge>,
}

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
        self.partial.values().min().map(|key| key.0)
    }

    fn remove(&mut self, id: u32) -> Option<Box<Assembly>> {
        let key = self.partial.remove(&id)?;
        self.fragments.0.lock().unwrap().remove(&key)
    }

    fn evict(&mut self, id: u32) {
        self.remove(id);
        self.dropped = self.dropped.saturating_add(1);
    }

    pub fn expire(&mut self, now: Instant) {
        while let Some(&(until, _, id)) = self.partial.values().min() {
            if until > now {
                break;
            }
            if self.remove(id).is_some() {
                self.dropped = self.dropped.saturating_add(1);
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
        Some(row)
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
        let mut store = self.fragments.0.lock().unwrap();
        while let Some(&key) = self.partial.values().min()
            && !store.rows.contains_key(&key)
        {
            self.partial.remove(&key.2);
        }
        let key = if let Some(&key) = self.partial.get(&id) {
            key
        } else {
            if self.partial.len() == INCOMPLETE {
                let oldest = *self.partial.values().min().unwrap();
                self.partial.remove(&oldest.2);
                store.remove(&oldest);
                self.dropped = self.dropped.saturating_add(1);
            }
            let key = store.start(budget, id, now, self.evictions.clone())?;
            self.partial.insert(id, key);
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
        self.partial.remove(&id);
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
                self.dropped = self.dropped.saturating_add(1);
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
            _ => {
                self.evict(id);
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

#[test]
fn shared_eviction_matches_ordered_deadlines_with_ties_and_reused_slots() {
    use std::collections::BTreeSet;
    let budget = Budget::new(64).unwrap();
    let fragments = Fragments::shared(&budget).unwrap();
    let mut store = fragments.0.lock().unwrap();
    let counter = Arc::<AtomicU64>::default();
    let mut reference = BTreeSet::new();
    let now = Instant::now();
    let limit = budget.limit(Class::Reassembly) / (size_of::<Assembly>() + 256);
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
        assert!(retained <= budget.used(Class::Links));
        while let Some((at, serial, id)) = reference.pop_first() {
            assert_eq!(store.timers.first(), Some((at, (serial, id))));
            assert!(store.remove(&(at, serial, id)).is_some());
        }
        assert!(store.timers.first().is_none());
        assert_eq!(budget.used(Class::Reassembly), 0);
    }
}
