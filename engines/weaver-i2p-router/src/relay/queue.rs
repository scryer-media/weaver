// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

/// One quarter second of accumulation, with room for a single tunnel
/// packet even at the smallest configured share. Refill in byte-nanoseconds.
pub(super) struct Bucket {
    rate: Option<u64>,
    last: Instant,
    credit: i128,
    burst: i128,
}
impl Bucket {
    pub fn new(now: Instant, rate: Option<u64>) -> Self {
        let burst = i128::from((rate.unwrap_or(0) / 4).max(1500)) * 1_000_000_000;
        Self {
            rate,
            last: now,
            credit: burst,
            burst,
        }
    }
    pub fn apply(&mut self, now: Instant, rate: Option<u64>) {
        if self.rate == rate {
            return;
        }
        let mut updated = Self::new(now, rate);
        if self.rate.is_some() && rate.is_some() {
            self.admit(now, 0);
            updated.credit = self.credit.min(updated.burst);
        }
        *self = updated;
    }
    pub fn admit(&mut self, now: Instant, bytes: usize) -> bool {
        self.debit(now, bytes, 0)
    }

    /// A 4352-byte build fits in four SSU2 datagrams. Only builds may
    /// spend this larger burst. Both classes repay the same debt.
    pub(super) fn admit_build(&mut self, now: Instant, bytes: usize) -> bool {
        let burst = 4 * weaver_i2p_proto::ssu2::packet::MAX_PACKET;
        self.debit(now, bytes, burst)
    }

    fn debit(&mut self, now: Instant, bytes: usize, burst_bytes: usize) -> bool {
        let Some(rate) = self.rate else { return true };
        let added = now
            .saturating_duration_since(self.last)
            .as_nanos()
            .saturating_mul(u128::from(rate))
            .min(i128::MAX as u128) as i128;
        self.last = self.last.max(now);
        self.credit = self.credit.saturating_add(added).min(self.burst);
        let amount = bytes as i128 * 1_000_000_000;
        let floor = (self.burst - burst_bytes as i128 * 1_000_000_000).min(0);
        if self.credit - amount < floor {
            return false;
        }
        self.credit -= amount;
        true
    }

    /// A gateway must forward all fragments of a message or none. If the
    /// burst is smaller than one complete message, spend the full bucket
    /// and repay the excess before refilling it. At most 64 packets accrue.
    pub(super) fn admit_gateway(&mut self, now: Instant, packets: usize) -> bool {
        let bytes = packets * 1024;
        self.debit(now, bytes, bytes)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Priority {
    Control,
    Own,
    Build,
    Transit,
}

impl Priority {
    pub(crate) const ORDER: [Self; 4] = [Self::Control, Self::Own, Self::Build, Self::Transit];

    pub(crate) fn relayed(self) -> bool {
        matches!(self, Self::Build | Self::Transit)
    }
}

const LIFE_SPAN: Duration = Duration::from_secs(10);
const CONTROL: usize = 0;
const OWN: usize = 1;
const BUILD: usize = 2;
const TRANSIT: usize = 3;
const ORDER: [Priority; 4] = Priority::ORDER;

struct Item {
    bytes: Bytes,
    _charge: Charge,
    expires: Instant,
}

#[derive(Default)]
struct Lane {
    // Sequence numbers preserve FIFO for each peer. Index every deadline
    // separately so a short-lived message can expire behind an older one.
    peers: std::collections::BTreeMap<RouterHash, std::collections::BTreeMap<u64, Item>>,
    deadlines: BTreeSet<(Instant, RouterHash, u64)>,
    cursor: Option<RouterHash>,
    serial: u64,
}

impl Lane {
    fn remove(&mut self, peer: RouterHash, id: u64) -> usize {
        let items = self.peers.get_mut(&peer).unwrap();
        let item = items.remove(&id).unwrap();
        self.deadlines.remove(&(item.expires, peer, id));
        if items.is_empty() {
            self.peers.remove(&peer);
        }
        item.bytes.len()
    }

    fn select(&mut self, ready: &mut impl FnMut(RouterHash) -> bool) -> Option<RouterHash> {
        use std::ops::Bound::{Excluded, Unbounded};
        let start = self.cursor.map_or(Unbounded, Excluded);
        let end = self.cursor.map_or(Unbounded, std::ops::Bound::Included);
        let (&peer, _) = self
            .peers
            .range((start, Unbounded))
            .chain(self.peers.range((Unbounded, end)))
            .take(self.peers.len())
            .find(|(peer, _)| ready(**peer))?;
        self.cursor = Some(peer);
        Some(peer)
    }
}

pub(super) struct Queues {
    lists: [Lane; 4],
    budget: Budget,
    pub(super) output: Bucket,
    transit: Arc<crate::driver::metrics::Totals>,
    hint: usize,
}

impl Queues {
    pub fn new(
        budget: Budget,
        output: Bucket,
        transit: Arc<crate::driver::metrics::Totals>,
    ) -> Self {
        Self {
            lists: Default::default(),
            budget,
            output,
            transit,
            hint: 0,
        }
    }

    pub fn push(
        &mut self,
        now: Instant,
        kind: Priority,
        to: RouterHash,
        bytes: Bytes,
        ttl: Duration,
    ) -> Result<()> {
        let lane = match kind {
            Priority::Control => CONTROL,
            Priority::Own => OWN,
            Priority::Build => BUILD,
            Priority::Transit => TRANSIT,
        };
        self.insert(now, lane, to, bytes, ttl.min(LIFE_SPAN))
    }

    pub fn build(&mut self, now: Instant, to: RouterHash, bytes: Bytes) -> Result<()> {
        let len = bytes.len();
        self.insert(now, BUILD, to, bytes, LIFE_SPAN)
            .inspect_err(|_| self.transit.discarded(len))
    }

    fn insert(
        &mut self,
        now: Instant,
        lane: usize,
        to: RouterHash,
        bytes: Bytes,
        ttl: Duration,
    ) -> Result<()> {
        // Forwarded requests never consume the local control queue.
        let (class, limit, per_peer) = match lane {
            CONTROL => (Class::Control, 64, 16),
            OWN => (Class::Links, 256, 128),
            BUILD => (Class::Control, 64, 8),
            _ => (Class::Relay, 256, 64),
        };
        let q = &mut self.lists[lane];
        if q.deadlines.len() >= limit
            || bytes.len() > 65535
            || q.peers
                .get(&to)
                .is_some_and(|items| items.len() >= per_peer)
        {
            return Err(Error::Full);
        }
        // Include the peer tree's first node even for a single queued item.
        let charge = self.budget.charge(class, bytes.len() + 1536)?;
        // Reserve the build share before the relay installs a hop. A
        // busy link may retry the queued forward without paying twice.
        if lane == BUILD && !self.output.admit_build(now, bytes.len() + 64) {
            return Err(Error::Full);
        }
        let expires = now + ttl;
        if matches!(lane, BUILD | TRANSIT) {
            self.transit.queued(bytes.len());
        }
        let serial = q.serial;
        q.serial = q.serial.wrapping_add(1);
        q.peers.entry(to).or_default().insert(
            serial,
            Item {
                bytes,
                expires,
                _charge: charge,
            },
        );
        q.deadlines.insert((expires, to, serial));
        Ok(())
    }

    pub fn clear_transit(&mut self) -> usize {
        let queue = &mut self.lists[TRANSIT];
        let n = queue.deadlines.len();
        if n > 0 {
            let bytes = queue
                .peers
                .values()
                .flat_map(|q| q.values())
                .map(|item| item.bytes.len())
                .sum();
            self.transit.discarded(bytes);
            *queue = Lane::default();
        }
        n
    }
    pub fn congested(&self) -> bool {
        self.lists[TRANSIT].deadlines.len() >= 192 || self.lists[BUILD].deadlines.len() >= 48
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.lists
            .iter()
            .filter_map(|q| q.deadlines.first().map(|e| e.0))
            .min()
    }
    pub fn expire(&mut self, now: Instant, stats: &mut Counters) {
        for (lane, q) in self.lists.iter_mut().enumerate() {
            while let Some(&(expiry, peer, id)) = q.deadlines.first() {
                if expiry > now {
                    break;
                }
                let bytes = q.remove(peer, id);
                if lane >= BUILD {
                    self.transit.discarded(bytes);
                    stats.dropped += 1;
                }
            }
        }
    }

    pub fn first(&mut self, now: Instant, stats: &mut Counters) -> Option<(Priority, RouterHash)> {
        self.expire(now, stats);
        // An unconsumed connection hint must not monopolize later polls.
        for offset in 0..ORDER.len() {
            let lane = (self.hint + offset) % ORDER.len();
            if let Some(peer) = self.lists[lane].select(&mut |_| true) {
                self.hint = (lane + 1) % ORDER.len();
                return Some((ORDER[lane], peer));
            }
        }
        None
    }
    pub fn ready(
        &mut self,
        now: Instant,
        stats: &mut Counters,
        mut ready: impl FnMut(Priority, RouterHash) -> bool,
    ) -> Option<(Priority, RouterHash)> {
        self.expire(now, stats);
        self.lists.iter_mut().zip(ORDER).find_map(|(lane, p)| {
            lane.select(&mut |peer| ready(p, peer))
                .map(|peer| (p, peer))
        })
    }

    pub fn send(
        &mut self,
        env: &impl Env,
        stats: &mut Counters,
        link: &mut impl Transport,
        selected: Option<Priority>,
    ) -> Result<bool> {
        let now = env.now();
        self.expire(now, stats);
        let peer = link.peer();
        for (lane, q) in self.lists.iter_mut().enumerate() {
            if selected.is_some_and(|p| p != ORDER[lane]) {
                continue;
            }
            let Some((&id, item)) = q.peers.get(&peer).and_then(|items| items.first_key_value())
            else {
                continue;
            };
            let len = item.bytes.len();
            if lane == TRANSIT {
                if !self.output.admit(now, len + 64)
                    || link.enqueue_shared(env, &item.bytes).is_err()
                {
                    self.transit.discarded(len);
                    stats.dropped += 1;
                } else {
                    stats.sent += len as u64;
                }
            } else {
                link.enqueue_shared(env, &item.bytes)
                    .map_err(|_| Error::Full)?;
            }
            q.remove(peer, id);
            self.hint = 0;
            return Ok(true);
        }
        Ok(false)
    }
}
