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
// A destination keeps the sealed packet until the next link accepts its
// own frame. Neither side may consume the other's last credit.
pub(crate) const ADDRESS_PACKETS: usize = 1024 * 1024;
/// Directory bytes each address holds back for its own peer records, so
/// the router directory cannot leave it unable to learn any.
pub(crate) const ADDRESS_DIRECTORY: usize = 16 * 1024;
/// Streams bytes an address plans per stream when it sizes its stream
/// table: what an idle stream holds as its destination's only stream.
/// What a stream buffers is charged as it is held.
pub(crate) const STREAM_BYTES: usize = crate::streaming::IDLE_STREAM_BYTES;
/// Pending dials may hold this fraction of the general Control bytes, so
/// the other Control users leave them room and the table's limit, not a
/// failed charge, is what refuses a dial. Nothing is reserved for them.
const DIAL_SHARE: usize = 16;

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
    // A private subpool keeps its parent reservation until the last
    // packet leaves the driver, even if its destination has closed.
    _backing: Option<Charge>,
    limit: usize,
    general: usize,
    permits: Arc<Semaphore>,
    reseed: Option<Arc<Semaphore>>,
    // Worker scratch, address packets, direct lookups or new destinations.
    progress: Option<Arc<Semaphore>>,
    checkpoint: Option<Arc<Semaphore>>,
    // Address directory floors, outside the general bytes the router
    // directory charges.
    floors: Option<Arc<Semaphore>>,
    issued: AtomicUsize,
    high_water: AtomicUsize,
    refusals: AtomicU64,
}

impl Pool {
    fn new(limit: usize, reseed: usize, progress: usize, checkpoint: usize, floors: usize) -> Self {
        let general = limit - reseed - progress - checkpoint - floors;
        Self {
            _backing: None,
            limit,
            general,
            permits: Arc::new(Semaphore::new(general)),
            reseed: (reseed != 0).then(|| Arc::new(Semaphore::new(reseed))),
            progress: (progress != 0).then(|| Arc::new(Semaphore::new(progress))),
            checkpoint: (checkpoint != 0).then(|| Arc::new(Semaphore::new(checkpoint))),
            floors: (floors != 0).then(|| Arc::new(Semaphore::new(floors))),
            issued: AtomicUsize::new(0),
            high_water: AtomicUsize::new(0),
            refusals: AtomicU64::new(0),
        }
    }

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
    local_packets: Option<Arc<Pool>>,
    local_directory: Option<Arc<Pool>>,
    addresses: Arc<AtomicUsize>,
}

/// One admitted address's claim on the shared session remainder. The
/// claim ends when the address drops it.
pub(crate) struct Address(Arc<AtomicUsize>);

impl Drop for Address {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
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
    /// The bytes this charge holds.
    pub(crate) fn bytes(&self) -> usize {
        self.permit.num_permits()
    }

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

impl Charge {
    /// Move `bytes` of this reservation into a new one without releasing
    /// them to waiters.
    pub(crate) fn take(&mut self, bytes: usize) -> Result<Self, Error> {
        let permit = self.permit.split(bytes).ok_or(Error::InvalidLimit)?;
        Ok(Self {
            pool: self.pool.clone(),
            permit,
        })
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
        // Leave 6 MiB for pending addresses and stream control. Workers,
        // the single checkpoint and the own-endpoint TunnelData filter have
        // dedicated space. Directory indices
        // and imported wire records must still fit during a reseed.
        let mut extra = 0;
        for (class, floor) in [
            (
                Class::Control,
                15 * 1024 * 1024
                    + WORKER_SCRATCH
                    + crate::recovery::CHECKPOINT_BYTES
                    + crate::relay::data::replay::ENDPOINT_BYTES,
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
            local_packets: None,
            local_directory: None,
            addresses: Arc::new(AtomicUsize::new(0)),
            pools: std::array::from_fn(|i| {
                let limit = limits[i];
                let progress = match Class::ALL[i] {
                    Class::Control if reserve[i] != 0 => WORKER_SCRATCH,
                    Class::Links if reserve[Class::Control as usize] != 0 => ADDRESS_PACKETS,
                    Class::Directory if reserve[i] != 0 => crate::directory::lookup::DIRECT_BYTES,
                    // A busy destination can open additional ratchets only from
                    // the shared remainder. Protect the first ratchet and base
                    // state of four destinations per 64 MiB (up to 64).
                    Class::Sessions if reserve[Class::Control as usize] != 0 => {
                        protected(mib) * crate::address::DESTINATION_RESERVE
                    }
                    _ => 0,
                };
                // The same destinations keep a directory floor each.
                let floors = match Class::ALL[i] {
                    Class::Directory if reserve[i] != 0 => protected(mib) * ADDRESS_DIRECTORY,
                    _ => 0,
                };
                let checkpoint = if Class::ALL[i] == Class::Control && reserve[i] != 0 {
                    crate::recovery::CHECKPOINT_BYTES
                } else {
                    0
                };
                Arc::new(Pool::new(limit, reserve[i], progress, checkpoint, floors))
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
            - pool.floors.as_ref().map_or(0, |p| p.available_permits())
    }

    /// Total class capacity, including any private reservations.
    pub fn limit(&self, class: Class) -> usize {
        self.pools[class as usize].limit
    }

    /// Bytes of the class's general capacity no charge holds; the private
    /// reservations are not among them.
    pub(crate) fn free(&self, class: Class) -> usize {
        self.pools[class as usize].permits.available_permits()
    }

    /// Class capacity outside its private reservations.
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

    pub(crate) fn address(&self) -> Address {
        self.addresses.fetch_add(1, Relaxed);
        Address(self.addresses.clone())
    }

    /// An even share of the general Sessions bytes among the addresses
    /// holding a claim.
    pub(crate) fn session_share_bytes(&self) -> usize {
        self.share(Class::Sessions, 1)
    }

    /// The peer records one address may hold: its even share, at their
    /// largest, of the half of the general Directory bytes the router's
    /// own rows leave by default, and always at least one.
    pub(crate) fn lease_rows_per_address(&self) -> usize {
        self.share(Class::Directory, 2 * crate::address::PEER_BYTES)
            .max(1)
    }

    /// The dials one address may hold pending: its even share of the
    /// dials' part of the general Control bytes, at `DIAL_BYTES` each, and
    /// always at least one.
    pub(crate) fn dials_per_address(&self) -> usize {
        self.share(Class::Control, DIAL_SHARE * crate::address::DIAL_BYTES)
            .max(1)
    }

    /// The datagrams one address may hold, waiting to be sent or read:
    /// its even share of the general Streams bytes at the largest
    /// payload, and always at least one.
    pub(crate) fn datagrams_per_address(&self) -> usize {
        self.share(Class::Streams, crate::address::MAX_PAYLOAD)
            .max(1)
    }

    /// The streams one address may hold: its even share of the general
    /// Streams bytes, at `STREAM_BYTES` each, and always at least one.
    pub(crate) fn streams_per_address(&self) -> usize {
        self.share(Class::Streams, STREAM_BYTES).max(1)
    }

    fn share(&self, class: Class, each: usize) -> usize {
        let addresses = self.addresses.load(Relaxed).max(1);
        self.pools[class as usize].general / each / addresses
    }

    /// A destination without a path can pin its whole queue. Give each
    /// admitted destination room for a maximum garlic packet of its own.
    pub(crate) fn for_destination(mut self) -> Result<Self, Error> {
        if self.pools[Class::Links as usize].progress.is_some() {
            const LOCAL: usize = 16 * 1024;
            let mut pool = Pool::new(LOCAL, 0, 0, 0, 0);
            pool._backing = Some(self.charge(Class::Links, LOCAL)?);
            self.local_packets = Some(Arc::new(pool));
        }
        Ok(self)
    }

    /// Take an address's directory floor: from the reserved floors while
    /// they last, then from the general bytes.
    pub(crate) fn with_address_directory(mut self) -> Result<Self, Error> {
        let class = Class::Directory;
        let pool = &self.pools[class as usize];
        let backing = match pool.floors.as_ref().map(|floors| {
            floors
                .clone()
                .try_acquire_many_owned(ADDRESS_DIRECTORY as u32)
        }) {
            Some(Ok(permit)) => pool.issued(permit),
            _ => self.charge(class, ADDRESS_DIRECTORY)?,
        };
        let mut local = Pool::new(ADDRESS_DIRECTORY, 0, 0, 0, 0);
        local._backing = Some(backing);
        self.local_directory = Some(Arc::new(local));
        Ok(self)
    }

    /// A peer record learned by one address: general bytes first, then
    /// that address's own floor.
    pub(crate) fn address_record(&self, bytes: usize) -> Result<Charge, Error> {
        let class = Class::Directory;
        let pool = &self.pools[class as usize];
        let count = u32::try_from(bytes).map_err(|_| pool.refused(class))?;
        if bytes <= pool.general
            && let Ok(permit) = pool.permits.clone().try_acquire_many_owned(count)
        {
            return Ok(pool.issued(permit));
        }
        if let Some(local) = &self.local_directory
            && let Ok(permit) = local.permits.clone().try_acquire_many_owned(count)
        {
            return Ok(local.issued(permit));
        }
        Err(pool.refused(class))
    }

    pub(crate) fn address_packet(&self, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[Class::Links as usize];
        let Some(queue) = &pool.progress else {
            return self.charge(Class::Links, bytes);
        };
        let count = u32::try_from(bytes).map_err(|_| pool.refused(Class::Links))?;
        if let Ok(permit) = queue.clone().try_acquire_many_owned(count) {
            return Ok(pool.issued(permit));
        }
        if let Some(local) = &self.local_packets
            && let Ok(permit) = local.permits.clone().try_acquire_many_owned(count)
        {
            return Ok(local.issued(permit));
        }
        Err(pool.refused(Class::Links))
    }

    pub(crate) async fn wait_address_packet(&self, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[Class::Links as usize];
        let Some(queue) = &pool.progress else {
            return self.wait(Class::Links, bytes).await;
        };
        if bytes > ADDRESS_PACKETS {
            return Err(pool.refused(Class::Links));
        }
        let shared = queue.clone().acquire_many_owned(bytes as u32);
        if let Some(local) = &self.local_packets && bytes <= local.limit {
            tokio::select! {
                biased;
                p = shared => p.map(|p| pool.issued(p)),
                p = local.permits.clone().acquire_many_owned(bytes as u32) => p.map(|p| local.issued(p)),
            }
        } else {
            shared.await.map(|p| pool.issued(p))
        }.map_err(|_| pool.refused(Class::Links))
    }

    pub(crate) fn direct_lookup(&self, bytes: usize) -> Result<Charge, Error> {
        self.progress(Class::Directory, bytes)
    }

    pub(crate) fn destination(&self, bytes: usize) -> Result<Charge, Error> {
        self.progress(Class::Sessions, bytes)
    }

    fn progress(&self, class: Class, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        if let Some(permits) = &pool.progress
            && let Ok(count) = u32::try_from(bytes)
            && let Ok(permit) = permits.clone().try_acquire_many_owned(count)
        {
            return Ok(pool.issued(permit));
        }
        self.charge(class, bytes)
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

    /// Transfer part of a general reservation without releasing it to
    /// waiters or counting the same bytes twice in the high water mark.
    pub(crate) fn split(
        &self,
        class: Class,
        from: &mut Charge,
        bytes: usize,
    ) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        if !Arc::ptr_eq(&pool.permits, from.permit.semaphore()) {
            return Err(Error::InvalidLimit);
        }
        let permit = from.permit.split(bytes).ok_or(Error::InvalidLimit)?;
        Ok(Charge {
            pool: pool.clone(),
            permit,
        })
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

/// Destinations whose admission and directory floor are held back, four
/// per 64 MiB up to 64.
fn protected(mib: u32) -> usize {
    (mib as usize / 64 * 4).min(64)
}

#[cfg(test)]
mod tests;
