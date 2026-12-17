// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Independent pools. A permit follows an allocation across cancellation
//! and background verification until the last owner drops it.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Class {
    Control,
    Links,
    Streams,
    Sessions,
    Reassembly,
    Directory,
    Relay,
}

impl Class {
    pub const ALL: [Self; 7] = [
        Self::Control,
        Self::Links,
        Self::Streams,
        Self::Sessions,
        Self::Reassembly,
        Self::Directory,
        Self::Relay,
    ];
}

const SHARES: [usize; Class::ALL.len()] = [10, 25, 30, 10, 5, 10, 10];

/// Byte counts for issued permits, excluding queued waiters. A refusal
/// counts an unsuccessful request, including one retried after eviction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Usage {
    pub class: Class,
    pub used: usize,
    pub limit: usize,
    pub high_water: usize,
    pub refusals: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub classes: [Usage; Class::ALL.len()],
}

impl Snapshot {
    pub fn get(&self, class: Class) -> Usage {
        self.classes[class as usize]
    }
}

struct Pool {
    limit: usize,
    permits: Arc<Semaphore>,
    issued: AtomicUsize,
    high_water: AtomicUsize,
    refusals: AtomicU64,
}

impl Pool {
    fn issued(self: &Arc<Self>, permit: OwnedSemaphorePermit) -> Charge {
        let bytes = permit.num_permits();
        let used = self.issued.fetch_add(bytes, Relaxed) + bytes;
        self.high_water.fetch_max(used, Relaxed);
        Charge {
            pool: self.clone(),
            permit,
        }
    }

    fn refused(&self, class: Class) -> Error {
        self.refusals.fetch_add(1, Relaxed);
        Error::Exhausted(class)
    }
}

#[derive(Clone)]
pub struct Budget {
    pools: [Arc<Pool>; Class::ALL.len()],
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("invalid router memory limit")]
    InvalidLimit,
    #[error("router memory exhausted in {0:?}")]
    Exhausted(Class),
}

#[must_use]
pub struct Charge {
    pool: Arc<Pool>,
    permit: OwnedSemaphorePermit,
}

impl Drop for Charge {
    fn drop(&mut self) {
        // Subtract before the semaphore hands the capacity to a waiter.
        self.pool
            .issued
            .fetch_sub(self.permit.num_permits(), Relaxed);
    }
}

impl Budget {
    pub fn new(mib: u32) -> Result<Self, Error> {
        if !(64..=4096).contains(&mib) {
            return Err(Error::InvalidLimit);
        }
        let limits = SHARES.map(|pct| (u64::from(mib) * 1024 * 1024 * pct as u64 / 100) as usize);
        if limits.iter().any(|&n| n > Semaphore::MAX_PERMITS) {
            return Err(Error::InvalidLimit);
        }
        Ok(Self {
            pools: limits.map(|limit| {
                Arc::new(Pool {
                    limit,
                    permits: Arc::new(Semaphore::new(limit)),
                    issued: AtomicUsize::new(0),
                    high_water: AtomicUsize::new(0),
                    refusals: AtomicU64::new(0),
                })
            }),
        })
    }

    /// Unavailable capacity, including reservations for pending waiters.
    pub fn used(&self, class: Class) -> usize {
        let pool = &self.pools[class as usize];
        pool.limit - pool.permits.available_permits()
    }

    pub fn limit(&self, class: Class) -> usize {
        self.pools[class as usize].limit
    }

    /// Sample each class independently, in Class::ALL order. Peaks and
    /// refusal counts persist for the shared budget's lifetime.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            classes: Class::ALL.map(|class| {
                let pool = &self.pools[class as usize];
                let used = pool.issued.load(Relaxed);
                Usage {
                    class,
                    used,
                    limit: pool.limit,
                    high_water: pool.high_water.load(Relaxed).max(used),
                    refusals: pool.refusals.load(Relaxed),
                }
            }),
        }
    }

    /// Leave room for active sessions, inbound replies and the other
    /// direction of establishment even at the smallest memory setting.
    pub(crate) fn handshake(&self, bytes: usize, inbound: bool) -> Result<Charge, Error> {
        let class = Class::Control;
        let pool = &self.pools[class as usize];
        let reserve = if inbound { 1024 * 1024 } else { 512 * 1024 };
        let mut permits = pool
            .permits
            .clone()
            .try_acquire_many_owned((bytes + reserve) as u32)
            .map_err(|_| pool.refused(class))?;
        let part = permits.split(bytes).ok_or_else(|| pool.refused(class))?;
        Ok(pool.issued(part))
    }

    pub fn charge(&self, class: Class, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        if bytes > pool.limit {
            return Err(pool.refused(class));
        }
        pool.permits
            .clone()
            .try_acquire_many_owned(bytes as u32)
            .map(|permit| pool.issued(permit))
            .map_err(|_| pool.refused(class))
    }

    pub async fn wait(&self, class: Class, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        if bytes > pool.limit {
            return Err(pool.refused(class));
        }
        pool.permits
            .clone()
            .acquire_many_owned(bytes as u32)
            .await
            .map(|permit| pool.issued(permit))
            .map_err(|_| pool.refused(class))
    }
}

#[cfg(test)]
mod tests;
