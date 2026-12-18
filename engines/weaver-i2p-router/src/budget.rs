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

/// Each class has its own semaphore. The configured floors redistribute
/// bytes only at small budgets, well below the 32-bit permit ceiling.
pub const MAX_MEMORY_MIB: u32 = memory_ceiling(Semaphore::MAX_PERMITS as u64);

pub fn valid_memory_mib(mib: u32) -> bool {
    (64..=MAX_MEMORY_MIB).contains(&mib)
}

const fn memory_ceiling(permits: u64) -> u32 {
    let mut ceiling = 4096;
    let mut i = 0;
    while i < SHARES.len() {
        let units = SHARES[i] as u64 * 1024 * 1024;
        if ceiling * units / 100 > permits {
            // The allocator rounds the class size down to whole bytes.
            ceiling = ((permits + 1) * 100 - 1) / units;
        }
        i += 1;
    }
    ceiling as u32
}

/// Enough to seal one address batch even if its packets hold all general control bytes.
pub(crate) const WORKER_SCRATCH: usize = 128 * 1024;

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
    general: usize,
    permits: Arc<Semaphore>,
    reseed: Option<Arc<Semaphore>>,
    // Control reserves worker scratch. Directory reserves direct lookups.
    progress: Option<Arc<Semaphore>>,
    checkpoint: Option<Arc<Semaphore>>,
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

impl Charge {
    /// Combine reservations for a sealed frame without releasing capacity
    /// to waiters. Reserved and general permits may share a pool.
    pub(crate) fn merge(&mut self, mut other: Self) -> Result<(), Error> {
        if !Arc::ptr_eq(self.permit.semaphore(), other.permit.semaphore()) {
            return Err(Error::InvalidLimit);
        }
        let bytes = other.permit.num_permits();
        self.permit
            .merge(other.permit.split(bytes).ok_or(Error::InvalidLimit)?);
        Ok(())
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        // Subtract before the semaphore hands the capacity to a waiter.
        let bytes = self.permit.num_permits();
        if bytes != 0 {
            self.pool.issued.fetch_sub(bytes, Relaxed);
        }
    }
}

impl Budget {
    pub fn new(mib: u32) -> Result<Self, Error> {
        Self::allocate(mib, [0; Class::ALL.len()])
    }

    pub(crate) fn configured(mib: u32) -> Result<Self, Error> {
        let mut reserve = [0; Class::ALL.len()];
        reserve[Class::Control as usize] = crate::bootstrap::CONTROL_BYTES;
        reserve[Class::Directory as usize] = crate::bootstrap::DIRECTORY_BYTES;
        Self::allocate(mib, reserve)
    }

    fn allocate(mib: u32, reserve: [usize; Class::ALL.len()]) -> Result<Self, Error> {
        if !valid_memory_mib(mib) {
            return Err(Error::InvalidLimit);
        }
        let mut limits =
            SHARES.map(|pct| (u64::from(mib) * 1024 * 1024 * pct as u64 / 100) as usize);
        // At maximum settings, recovery, TCP, two UDP hubs and controllers,
        // tunnel indices and the hidden build filter need just under 9 MiB.
        // Leave 6 MiB for pending addresses and stream control. Workers
        // and the single checkpoint have dedicated space. Directory indices
        // and imported wire records must still fit during a reseed.
        let mut extra = 0;
        for (class, floor) in [
            (
                Class::Control,
                15 * 1024 * 1024 + WORKER_SCRATCH + crate::recovery::CHECKPOINT_BYTES,
            ),
            (Class::Directory, 6 * 1024 * 1024),
        ] {
            let i = class as usize;
            if reserve[i] != 0 {
                let needed = (floor + reserve[i]).saturating_sub(limits[i]);
                limits[i] += needed;
                extra += needed;
            }
        }
        // Fund only the shortfall from elastic packet buffers.
        limits[Class::Links as usize] -= extra / 2;
        limits[Class::Streams as usize] -= extra - extra / 2;
        if limits.iter().any(|&n| n > Semaphore::MAX_PERMITS) {
            return Err(Error::InvalidLimit);
        }
        Ok(Self {
            pools: std::array::from_fn(|i| {
                let limit = limits[i];
                let progress = match Class::ALL[i] {
                    Class::Control if reserve[i] != 0 => WORKER_SCRATCH,
                    Class::Directory if reserve[i] != 0 => crate::directory::lookup::DIRECT_BYTES,
                    _ => 0,
                };
                let checkpoint = if Class::ALL[i] == Class::Control && reserve[i] != 0 {
                    crate::recovery::CHECKPOINT_BYTES
                } else {
                    0
                };
                let general = limit - reserve[i] - progress - checkpoint;
                Arc::new(Pool {
                    limit,
                    general,
                    permits: Arc::new(Semaphore::new(general)),
                    reseed: (reserve[i] != 0).then(|| Arc::new(Semaphore::new(reserve[i]))),
                    progress: (progress != 0).then(|| Arc::new(Semaphore::new(progress))),
                    checkpoint: (checkpoint != 0).then(|| Arc::new(Semaphore::new(checkpoint))),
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
        pool.limit
            - pool.permits.available_permits()
            - pool.reseed.as_ref().map_or(0, |p| p.available_permits())
            - pool.progress.as_ref().map_or(0, |p| p.available_permits())
            - pool
                .checkpoint
                .as_ref()
                .map_or(0, |p| p.available_permits())
    }

    /// Total class capacity, including any private reservations.
    pub fn limit(&self, class: Class) -> usize {
        self.pools[class as usize].limit
    }

    #[cfg(test)]
    pub(crate) fn general_limit(&self, class: Class) -> usize {
        self.pools[class as usize].general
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

    pub(crate) fn has_reseed_reserve(&self) -> bool {
        self.pools[Class::Directory as usize].reseed.is_some()
    }

    pub(crate) fn checkpoint(&self, bytes: usize) -> Result<Charge, Error> {
        let class = Class::Control;
        let pool = &self.pools[class as usize];
        let Some(reserve) = &pool.checkpoint else {
            return self.charge(class, bytes);
        };
        let count = u32::try_from(bytes).map_err(|_| pool.refused(class))?;
        reserve
            .clone()
            .try_acquire_many_owned(count)
            .map(|permit| pool.issued(permit))
            .map_err(|_| pool.refused(class))
    }

    /// Prefer general bytes. When both pools are busy, join both FIFO
    /// queues and release the unused reservation as soon as either wins.
    pub(crate) async fn worker_scratch(&self, bytes: usize) -> Result<Charge, Error> {
        let class = Class::Control;
        let pool = &self.pools[class as usize];
        if bytes <= WORKER_SCRATCH
            && let Some(progress) = &pool.progress
        {
            tokio::select! {
                biased;
                charge = self.wait(class, bytes) => charge,
                permit = progress.clone().acquire_many_owned(bytes as u32) => {
                    permit.map(|p| pool.issued(p)).map_err(|_| pool.refused(class))
                }
            }
        } else {
            self.wait(class, bytes).await
        }
    }

    pub(crate) fn direct_lookup(&self, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[Class::Directory as usize];
        if let Some(permits) = &pool.progress
            && let Ok(count) = u32::try_from(bytes)
            && let Ok(permit) = permits.clone().try_acquire_many_owned(count)
        {
            return Ok(pool.issued(permit));
        }
        self.charge(Class::Directory, bytes)
    }

    pub(crate) fn reseed(&self, class: Class, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        let Some(permits) = &pool.reseed else {
            return self.charge(class, bytes);
        };
        if bytes > permits.available_permits() {
            return Err(pool.refused(class));
        }
        permits
            .clone()
            .try_acquire_many_owned(bytes as u32)
            .map(|permit| pool.issued(permit))
            .map_err(|_| pool.refused(class))
    }

    pub fn charge(&self, class: Class, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        if bytes > pool.general {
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
        if bytes > pool.general {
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
