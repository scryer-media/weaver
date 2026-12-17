// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Reassembly is session-local. Fragments have an ordinal but no byte
//! offset. Admit at most one immutable value for each ordinal and join
//! only after every position up to the declared last one has arrived.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

use super::*;

const INCOMPLETE: usize = 64;
const RECENT: usize = 512;
const TTL: Duration = Duration::from_secs(10);

type Key = (Instant, u64, u32);

struct Assembly {
    key: Key,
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
    partial: HashMap<u32, Box<Assembly>>,
    order: BTreeSet<Key>,
    serial: u64,
    recent: HashSet<u32>,
    delivered: VecDeque<(Instant, u32)>,
    pub dropped: u64,
}

impl Assembler {
    pub fn due(&self) -> Option<Instant> {
        self.order.first().map(|key| key.0)
    }

    fn remove(&mut self, id: u32) -> Option<Box<Assembly>> {
        let assembly = self.partial.remove(&id)?;
        self.order.remove(&assembly.key);
        Some(assembly)
    }

    fn evict(&mut self, id: u32) {
        self.remove(id);
        self.dropped = self.dropped.saturating_add(1);
    }

    pub fn expire(&mut self, now: Instant) {
        while let Some(&(until, _, id)) = self.order.first() {
            if until > now {
                break;
            }
            self.evict(id);
        }
        while let Some(&(until, id)) = self.delivered.front() {
            if until > now {
                break;
            }
            self.delivered.pop_front();
            self.recent.remove(&id);
        }
    }

    fn charge(&mut self, budget: &Budget, size: usize, active: u32) -> Result<Charge> {
        loop {
            match budget.charge(Class::Reassembly, size) {
                Ok(charge) => return Ok(charge),
                Err(e) => {
                    let Some(&(_, _, oldest)) = self.order.first() else {
                        return Err(e.into());
                    };
                    if oldest == active {
                        return Err(e.into());
                    }
                    self.evict(oldest);
                }
            }
        }
    }

    fn start(&mut self, budget: &Budget, id: u32, now: Instant) -> Result<()> {
        if self.partial.len() == INCOMPLETE {
            self.evict(self.order.first().unwrap().2);
        }
        let charge = self.charge(budget, size_of::<Assembly>() + 256, id)?;
        let key = (now + TTL, self.serial, id);
        self.serial += 1;
        self.order.insert(key);
        self.partial.insert(
            id,
            Box::new(Assembly {
                key,
                final_index: None,
                mask: 0,
                size: 0,
                parts: std::array::from_fn(|_| None),
                _charge: charge,
            }),
        );
        Ok(())
    }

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
        if !self.partial.contains_key(&id) {
            self.start(budget, id, now)?;
        }
        let current = &self.partial[&id];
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
        let charge = self.charge(budget, data.len() + 32, id)?;
        let current = self.partial.get_mut(&id).unwrap();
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
        let complete = self.remove(id).unwrap();
        let charge = self.charge(budget, complete.size + 128, id)?;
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
