// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! A short-lived endpoint assembly is identified by its receiving tunnel
//! and fragment ID. Only first arrival sets the deadline. The expiry list
//! and per-tunnel index keep cleanup independent of other tunnels.

use super::*;
use std::{collections::HashMap, time::Duration};

const PER_TUNNEL: usize = 32;
const TTL: Duration = Duration::from_secs(30);

type Key = (u32, u32);

struct Piece {
    data: Box<[u8]>,
    _permit: Charge,
}

struct Assembly {
    until: Instant,
    prev: Option<Key>,
    next: Option<Key>,
    delivery: Option<Delivery>,
    size: usize,
    mask: u64,
    last: Option<u8>,
    pieces: [Option<Piece>; 64],
    _permit: Charge,
}

pub(super) struct Table {
    entries: HashMap<Key, Box<Assembly>>,
    tunnels: HashMap<u32, Vec<u32>>,
    head: Option<Key>,
    tail: Option<Key>,
    limit: usize,
    retained: usize,
    pub(super) evictions: u64,
    _permit: Charge,
}

impl Table {
    pub(super) fn new(budget: &Budget) -> Result<Self> {
        // The two maps keep their high-water capacity after traffic stops.
        // Account for both up front, separately from live fragment buffers.
        let limit = (budget.limit(Class::Relay) / 8192).min(4096);
        let permit = budget.charge(Class::Relay, limit * 256)?;
        Ok(Self {
            entries: HashMap::with_capacity(limit),
            tunnels: HashMap::with_capacity(limit),
            head: None,
            tail: None,
            limit,
            retained: 0,
            evictions: 0,
            _permit: permit,
        })
    }

    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.head.map(|k| self.entries[&k].until)
    }

    pub(super) fn expire(&mut self, now: Instant) -> usize {
        let mut dropped = 0;
        while let Some(key) = self.head {
            if self.entries[&key].until > now {
                break;
            }
            self.take(key);
            dropped += 1;
        }
        dropped
    }

    pub(super) fn remove(&mut self, tunnel: u32) -> usize {
        let mut dropped = 0;
        while let Some(&id) = self.tunnels.get(&tunnel).and_then(|ids| ids.last()) {
            self.take((tunnel, id));
            dropped += 1;
        }
        dropped
    }

    fn take(&mut self, key: Key) -> Box<Assembly> {
        let entry = self.entries.remove(&key).expect("indexed assembly");
        self.retained -=
            size_of::<Assembly>() + 192 + entry.size + 32 * entry.mask.count_ones() as usize;
        if let Some(prev) = entry.prev {
            self.entries.get_mut(&prev).unwrap().next = entry.next;
        } else {
            self.head = entry.next;
        }
        if let Some(next) = entry.next {
            self.entries.get_mut(&next).unwrap().prev = entry.prev;
        } else {
            self.tail = entry.prev;
        }
        let ids = self.tunnels.get_mut(&key.0).unwrap();
        let index = ids.iter().position(|&id| id == key.1).unwrap();
        ids.swap_remove(index);
        if ids.is_empty() {
            self.tunnels.remove(&key.0);
        }
        entry
    }

    fn evict(&mut self, active: Option<Key>) -> bool {
        let Some(mut key) = self.head else {
            return false;
        };
        if active == Some(key) {
            let Some(next) = self.entries[&key].next else {
                return false;
            };
            key = next;
        }
        self.take(key);
        self.evictions += 1;
        true
    }

    fn charge(&mut self, budget: &Budget, bytes: usize, active: Option<Key>) -> Result<Charge> {
        // Leave space for tunnel admission and forwarding even when every
        // incomplete message has a missing tail. Protect the active entry.
        while self.retained + bytes > budget.limit(Class::Relay) / 4 {
            if !self.evict(active) {
                return Err(Error::Full);
            }
        }
        loop {
            match budget.charge(Class::Relay, bytes) {
                Ok(charge) => return Ok(charge),
                Err(error) => {
                    if !self.evict(active) {
                        return Err(error.into());
                    }
                }
            }
        }
    }

    fn begin(
        &mut self,
        budget: &Budget,
        key: Key,
        now: Instant,
        piece_size: usize,
    ) -> Result<Charge> {
        if self
            .tunnels
            .get(&key.0)
            .is_some_and(|ids| ids.len() >= PER_TUNNEL)
        {
            return Err(Error::Full);
        }
        if self.entries.len() >= self.limit && !self.evict(None) {
            return Err(Error::Full);
        }
        let metadata = size_of::<Assembly>() + 192;
        let permit = self.charge(budget, metadata, None)?;
        let piece = self.charge(budget, piece_size, None)?;
        while self.retained + metadata + piece_size > budget.limit(Class::Relay) / 4 {
            if !self.evict(None) {
                return Err(Error::Full);
            }
        }
        let entry = Box::new(Assembly {
            until: now.checked_add(TTL).ok_or(Error::Expired)?,
            prev: self.tail,
            next: None,
            delivery: None,
            size: 0,
            mask: 0,
            last: None,
            pieces: std::array::from_fn(|_| None),
            _permit: permit,
        });
        if let Some(tail) = self.tail {
            self.entries.get_mut(&tail).unwrap().next = Some(key);
        } else {
            self.head = Some(key);
        }
        self.tail = Some(key);
        self.tunnels.entry(key.0).or_default().push(key.1);
        self.entries.insert(key, entry);
        self.retained += metadata;
        Ok(piece)
    }

    pub(super) fn accept(
        &mut self,
        budget: &Budget,
        tunnel: u32,
        now: Instant,
        fragment: Fragment<'_>,
    ) -> Result<Option<(Delivery, Owned)>> {
        fragment.wire_len()?;
        let (id, number, last, delivery, bytes) = match fragment {
            Fragment::First {
                id: Some(id),
                delivery,
                data,
            } => (id, 0, false, Some(delivery), data),
            Fragment::Follow {
                id,
                number,
                last,
                data,
            } => (id, number, last, None, data),
            _ => return Err(Error::Fragment),
        };
        let key = (tunnel, id);
        let index = usize::from(number);
        let bit = 1u64 << number;
        let permit = if let Some(part) = self.entries.get(&key) {
            if part.until <= now {
                self.take(key);
                return Err(Error::Expired);
            }
            if let Some(old) = &part.pieces[index] {
                if old.data.as_ref() == bytes
                    && (part.last == Some(number)) == last
                    && (number != 0 || delivery == part.delivery)
                {
                    return Ok(None);
                }
                self.take(key);
                return Err(Error::Fragment);
            }
            if part.last.is_some_and(|end| last || number > end)
                || (last && part.mask > bit)
                || part.size + bytes.len() > MAX_STANDARD
            {
                self.take(key);
                return Err(Error::Fragment);
            }
            self.charge(budget, bytes.len() + 32, Some(key))?
        } else {
            self.begin(budget, key, now, bytes.len() + 32)?
        };
        self.retained += bytes.len() + 32;
        let part = self.entries.get_mut(&key).unwrap();
        part.delivery = delivery.or(part.delivery);
        part.size += bytes.len();
        part.mask |= bit;
        part.pieces[index] = Some(Piece {
            data: bytes.into(),
            _permit: permit,
        });
        if last {
            part.last = Some(number);
        }
        if part
            .last
            .is_none_or(|end| part.mask != u64::MAX >> (63 - end))
        {
            return Ok(None);
        }
        let joined = self.take(key);
        let permit = self.charge(budget, joined.size, None)?;
        let mut wire = Vec::with_capacity(joined.size);
        for piece in joined.pieces.into_iter().flatten() {
            wire.extend_from_slice(&piece.data);
        }
        if wire.get(1..5) != Some(&id.to_be_bytes()) {
            return Err(Error::Fragment);
        }
        Ok(Some((
            joined.delivery.ok_or(Error::Fragment)?,
            Owned {
                bytes: wire,
                _permit: permit,
            },
        )))
    }
}
