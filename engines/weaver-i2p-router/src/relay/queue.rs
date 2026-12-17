// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

/// One quarter second of accumulation, with room for a single tunnel
/// packet even at the smallest configured share. Refill in byte-nanoseconds.
pub(super) struct Bucket {
    rate: Option<u64>,
    last: Instant,
    credit: u128,
    burst: u128,
}
impl Bucket {
    pub fn new(now: Instant, rate: Option<u64>) -> Self {
        let burst = u128::from((rate.unwrap_or(0) / 4).max(1500)) * 1_000_000_000;
        Self {
            rate,
            last: now,
            credit: burst,
            burst,
        }
    }
    pub fn admit(&mut self, now: Instant, bytes: usize) -> bool {
        let Some(rate) = self.rate else { return true };
        let added = now
            .saturating_duration_since(self.last)
            .as_nanos()
            .saturating_mul(u128::from(rate));
        self.last = now;
        self.credit = self.credit.saturating_add(added).min(self.burst);
        let amount = bytes as u128 * 1_000_000_000;
        if amount > self.credit {
            return false;
        }
        self.credit -= amount;
        true
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Priority {
    Control,
    Own,
    Transit,
}

struct Item {
    to: RouterHash,
    bytes: Bytes,
    expires: Instant,
    _charge: Charge,
}

pub(super) struct Queues {
    lists: [VecDeque<Item>; 3],
    budget: Budget,
    output: Bucket,
}
impl Queues {
    pub fn new(budget: Budget, output: Bucket) -> Self {
        Self {
            lists: Default::default(),
            budget,
            output,
        }
    }
    pub fn push(
        &mut self,
        now: Instant,
        kind: Priority,
        to: RouterHash,
        bytes: Bytes,
    ) -> Result<()> {
        let queue = &mut self.lists[kind as usize];
        let (class, limit) = match kind {
            Priority::Control => (Class::Control, 64),
            Priority::Own => (Class::Links, 256),
            Priority::Transit => (Class::Relay, 256),
        };
        if queue.len() >= limit || bytes.len() > 65535 {
            return Err(Error::Full);
        }
        let charge = self.budget.charge(class, bytes.len() + 128)?;
        queue.push_back(Item {
            to,
            bytes,
            expires: now + Duration::from_secs(10),
            _charge: charge,
        });
        Ok(())
    }
    pub fn clear_transit(&mut self) -> usize {
        let queue = &mut self.lists[Priority::Transit as usize];
        let n = queue.len();
        queue.clear();
        n
    }
    pub fn congested(&self) -> bool {
        self.lists[2].len() >= 192 || self.lists[0].len() >= 48
    }
    pub fn first(&mut self, now: Instant, stats: &mut Counters) -> Option<(Priority, RouterHash)> {
        for p in [Priority::Control, Priority::Own, Priority::Transit] {
            let q = &mut self.lists[p as usize];
            while q.front().is_some_and(|v| v.expires <= now) {
                q.pop_front();
                if p == Priority::Transit {
                    stats.dropped += 1;
                }
            }
            if let Some(next) = q.front() {
                return Some((p, next.to));
            }
        }
        None
    }
    pub fn send(
        &mut self,
        env: &impl Env,
        stats: &mut Counters,
        link: &mut impl Transport,
    ) -> Result<bool> {
        let now = env.now();
        let Some((priority, peer)) = self.first(now, stats) else {
            return Ok(false);
        };
        if peer != link.peer() {
            return Err(Error::Peer);
        }
        let queue = &mut self.lists[priority as usize];
        let item = queue.front().unwrap();
        let len = item.bytes.len();
        if priority == Priority::Transit {
            // Relayed frames never wait for capacity, including on a busy
            // link. Account for the link envelope before admitting one.
            if !self.output.admit(now, len + 64) || link.enqueue(env, item.bytes.to_vec()).is_err()
            {
                stats.dropped += 1;
            } else {
                stats.sent += len as u64;
            }
        } else {
            link.enqueue(env, item.bytes.to_vec())
                .map_err(|_| Error::Full)?;
        }
        queue.pop_front();
        Ok(true)
    }
}
