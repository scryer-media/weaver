// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Fragments are keyed within one inbound tunnel. The linked expiry order
//! prevents a late duplicate from extending the lifetime of a message.

use super::*;
use crate::driver::metrics::{DropReason, Drops, FirstFragment, FragmentExpiries};
use weaver_i2p_proto::tunnel::Fragment;

const MAX_PARTIAL: usize = 32;
const MAX_BYTES: usize = 65535;
// i2pd's I2NP_MESSAGE_EXPIRATION_TIMEOUT for a partial message.
const AGE: Duration = Duration::from_secs(8);
type Key = (TunnelId, u32);

/// A single fragment borrows the authenticated tunnel packet. A joined
/// message carries its reservation into the address pump.
pub(super) struct Complete<'a> {
    pub wire: std::borrow::Cow<'a, [u8]>,
    pub charge: Option<Charge>,
}

#[derive(Default)]
pub(super) struct Reassembly {
    entries: HashMap<Key, Box<Partial>>,
    tunnels: HashMap<TunnelId, std::collections::VecDeque<u32>>,
    head: Option<Key>,
    tail: Option<Key>,
    pub drops: Drops,
    pub expiries: FragmentExpiries,
}

struct Partial {
    prev: Option<Key>,
    next: Option<Key>,
    until: Instant,
    slot: u8,
    mask: u64,
    last: Option<u8>,
    size: usize,
    parts: [Option<(Box<[u8]>, Charge)>; 64],
    _charge: Charge,
}

impl Reassembly {
    /// The room the partial-message and per-tunnel tables hold.
    #[cfg(test)]
    pub fn room(&self) -> (usize, usize) {
        (self.entries.capacity(), self.tunnels.capacity())
    }

    pub fn next_expiry(&self) -> Option<Instant> {
        self.head.map(|id| self.entries[&id].until)
    }

    pub fn remove(&mut self, tunnel: TunnelId) {
        while let Some(ids) = self.tunnels.get(&tunnel) {
            self.evict((tunnel, ids[0]), DropReason::TunnelClosed);
        }
    }

    fn unlink(&mut self, id: Key) -> Partial {
        let part = self.entries.remove(&id).expect("linked fragment");
        let ids = self.tunnels.get_mut(&id.0).unwrap();
        if ids.front() == Some(&id.1) {
            ids.pop_front();
        } else {
            ids.retain(|&n| n != id.1);
        }
        if ids.is_empty() {
            self.tunnels.remove(&id.0);
        }
        // Each partial's charge covers its slots up to four times over;
        // the tables give back their room after a peak.
        self.entries.shrink();
        self.tunnels.shrink();
        if let Some(prev) = part.prev {
            self.entries.get_mut(&prev).unwrap().next = part.next;
        } else {
            self.head = part.next
        }
        if let Some(next) = part.next {
            self.entries.get_mut(&next).unwrap().prev = part.prev;
        } else {
            self.tail = part.prev
        }
        *part
    }
    fn evict(&mut self, id: Key, reason: DropReason) {
        self.unlink(id);
        self.drops.add(reason);
    }
    pub fn expire(&mut self, now: Instant) {
        while let Some(id) = self.head {
            let partial = &self.entries[&id];
            if partial.until > now {
                break;
            }
            let first = partial.parts[0]
                .as_ref()
                .map_or(FirstFragment::Missing, |(data, _)| {
                    FirstFragment::of(data.first().copied())
                });
            self.expiries.add(first, partial.slot);
            self.evict(id, DropReason::FragmentExpired);
        }
    }
    fn charge(&mut self, budget: &Budget, bytes: usize, except: Option<Key>) -> Result<Charge> {
        loop {
            match budget.charge(Class::Reassembly, bytes) {
                Ok(charge) => return Ok(charge),
                Err(error) => match self.head {
                    Some(id) if Some(id) != except => self.evict(id, DropReason::FragmentMemory),
                    _ => return Err(error.into()),
                },
            }
        }
    }

    fn create(&mut self, budget: &Budget, id: Key, slot: u8, now: Instant) -> Result<()> {
        if let Some(ids) = self.tunnels.get(&id.0)
            && ids.len() >= MAX_PARTIAL
        {
            self.evict((id.0, ids[0]), DropReason::FragmentTunnelLimit);
        }
        let charge = self.charge(budget, std::mem::size_of::<Partial>() + 384, None)?;
        let until = now.checked_add(AGE).ok_or(Error::Clock)?;
        self.tunnels.entry(id.0).or_default().push_back(id.1);
        self.entries.insert(
            id,
            Box::new(Partial {
                prev: self.tail,
                next: None,
                until,
                slot,
                mask: 0,
                last: None,
                size: 0,
                parts: std::array::from_fn(|_| None),
                _charge: charge,
            }),
        );
        if let Some(prev) = self.tail {
            self.entries.get_mut(&prev).unwrap().next = Some(id)
        } else {
            self.head = Some(id)
        }
        self.tail = Some(id);
        Ok(())
    }

    #[cfg(test)]
    pub fn accept(
        &mut self,
        budget: &Budget,
        tunnel: TunnelId,
        now: Instant,
        fragment: Fragment<'_>,
        deliver: &mut impl FnMut(&[u8]),
    ) -> Result<()> {
        if let Some(item) = self.assemble(budget, tunnel, 0, now, fragment)? {
            deliver(&item.wire);
        }
        Ok(())
    }

    pub fn assemble<'a>(
        &mut self,
        budget: &Budget,
        tunnel: TunnelId,
        slot: u8,
        now: Instant,
        fragment: Fragment<'a>,
    ) -> Result<Option<Complete<'a>>> {
        self.expire(now);
        let (id, n, last, bytes) = match fragment {
            Fragment::First {
                delivery: Delivery::Local,
                id: None,
                data,
            } => {
                return Ok(Some(Complete {
                    wire: data.into(),
                    charge: None,
                }));
            }
            Fragment::First {
                delivery: Delivery::Local,
                id: Some(id),
                data,
            } => (id, 0, false, data),
            // Our inbound endpoint must never act as a forwarding service.
            Fragment::First { .. } => return Err(Error::Delivery),
            Fragment::Follow { number: 0, .. } => return Err(Error::Fragment),
            Fragment::Follow {
                id,
                number,
                last,
                data,
            } => (id, number, last, data),
        };
        let id = (tunnel, id);
        if n >= 64 || bytes.is_empty() {
            return Err(Error::Fragment);
        }
        if !self.entries.contains_key(&id) {
            self.create(budget, id, slot, now)?;
        }
        let partial = &self.entries[&id];
        let bit = 1u64 << n;
        if partial.mask & bit != 0 {
            let same = partial.parts[usize::from(n)]
                .as_ref()
                .is_some_and(|(buf, _)| buf.as_ref() == bytes);
            if same && (partial.last == Some(n)) == last {
                return Ok(None);
            }
            self.evict(id, DropReason::FragmentInvalid);
            return Err(Error::Fragment);
        }
        if partial.last.is_some_and(|end| n > end || last)
            || (last && partial.mask >= bit)
            || partial.size + bytes.len() > MAX_BYTES
        {
            self.evict(id, DropReason::FragmentInvalid);
            return Err(Error::Fragment);
        }

        let charge = match self.charge(budget, bytes.len() + 32, Some(id)) {
            Ok(c) => c,
            Err(e) => {
                self.evict(id, DropReason::FragmentMemory);
                return Err(e);
            }
        };
        let partial = self.entries.get_mut(&id).unwrap();
        partial.parts[usize::from(n)] = Some((bytes.into(), charge));
        partial.mask |= bit;
        partial.size += bytes.len();
        if last {
            partial.last = Some(n)
        }
        if let Some(end) = partial.last
            && partial.mask == u64::MAX >> (63 - end)
        {
            let complete = self.unlink(id);
            let charge = self
                .charge(budget, complete.size, None)
                .inspect_err(|_| self.drops.add(DropReason::FragmentMemory))?;
            let mut wire = Vec::with_capacity(complete.size);
            for (part, _) in complete.parts.into_iter().flatten() {
                wire.extend_from_slice(&part)
            }
            return Ok(Some(Complete {
                wire: wire.into(),
                charge: Some(charge),
            }));
        }
        Ok(None)
    }
}
