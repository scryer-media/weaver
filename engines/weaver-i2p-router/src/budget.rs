// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Independent pools. A permit follows an allocation across cancellation
//! and background verification until the last owner drops it.

use std::sync::Arc;
use std::sync::atomic::{
    AtomicU64, AtomicUsize,
    Ordering::{Relaxed, SeqCst},
    fence,
};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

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

const SHARES: [usize; Class::ALL.len()] = [5, 15, 30, 20, 5, 15, 10];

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

/// What one address batch's seal holds while it runs. Control keeps this
/// much for it when the router is configured: with the general bytes
/// taken, a seal still runs, so admitted stream control packets go out
/// and give their bytes back.
pub(crate) const WORKER_SCRATCH: usize = 128 * 1024;
/// Links bytes an address packet leaves free: the frames of one largest
/// packet queued on its link, and the one being sealed.
pub(crate) const PACKET_FRAMES: usize = crate::tunnels::MAX_FRAGMENTS
    * crate::tunnels::QUEUED_FRAME_BYTES
    + crate::tunnels::FRAME_BYTES;
/// Streams bytes an address plans per stream when it sizes its stream
/// table: what an idle stream holds as its destination's only stream.
/// What a stream buffers is charged as it is held.
pub(crate) const STREAM_BYTES: usize = crate::streaming::IDLE_STREAM_BYTES;
/// Pending dials may hold this fraction of the general Control bytes, so
/// the other Control users leave them room and the table's limit, not a
/// failed charge, is what refuses a dial. Nothing is reserved for them.
const DIAL_SHARE: usize = 16;
/// Directory bytes a lease-set lookup holds while it is out.
pub(crate) const LOOKUP_BYTES: usize = 2048;
/// Lookups out at once may hold this fraction of the general Directory
/// bytes, so the address's lease rows keep the rest and the window binds
/// before the dials' session promises do. Nothing is reserved for them.
const LOOKUP_SHARE: usize = 32;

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

/// One semaphore of a pool and the bytes it is sized for. A ceiling
/// lowered past what is held leaves a debt: bytes that leave a charge
/// against this semaphore pay it before any return to it, so new work is
/// refused until use falls below the new size, and nothing held is taken.
struct Part {
    sem: Arc<Semaphore>,
    size: AtomicUsize,
    debt: AtomicUsize,
}

impl Part {
    fn new(size: usize) -> Self {
        Self {
            sem: Arc::new(Semaphore::new(size)),
            size: AtomicUsize::new(size),
            debt: AtomicUsize::new(0),
        }
    }

    fn reserve(size: usize) -> Option<Self> {
        (size != 0).then(|| Self::new(size))
    }

    // Bytes held or owed: what the semaphore is sized for, past what it
    // has free.
    fn used(&self) -> usize {
        (self.size.load(Relaxed) + self.debt.load(Relaxed))
            .saturating_sub(self.sem.available_permits())
    }

    fn resize(&self, size: usize) {
        let old = self.size.swap(size, Relaxed);
        if size >= old {
            let mut add = size - old;
            let _ = self.debt.try_update(Relaxed, Relaxed, |debt| {
                let paid = debt.min(size - old);
                add = size - old - paid;
                Some(debt - paid)
            });
            self.sem.add_permits(add);
        } else {
            let cut = old - size;
            let forgotten = self.sem.forget_permits(cut);
            self.debt.fetch_add(cut - forgotten, Relaxed);
        }
    }

    // The part of `bytes` leaving a charge that pays this part's debt.
    fn pay(&self, bytes: usize) -> usize {
        let mut paid = 0;
        let _ = self.debt.try_update(Relaxed, Relaxed, |debt| {
            paid = debt.min(bytes);
            (paid != 0).then_some(debt - paid)
        });
        paid
    }
}

impl std::ops::Deref for Part {
    type Target = Arc<Semaphore>;
    fn deref(&self) -> &Self::Target {
        &self.sem
    }
}

impl Part {
    fn owned(&self) -> Arc<Semaphore> {
        self.sem.clone()
    }
}

struct Pool {
    limit: AtomicUsize,
    general: AtomicUsize,
    permits: Part,
    // The reseed's and progress parts are shares of the class's limit,
    // not memory: nothing is allocated or counted used until a reseed,
    // worker or direct lookup draws on one, and what it draws returns
    // when that work ends. They are kept apart from the general bytes so
    // a router whose general bytes are all taken can still reseed and
    // look a router up, which is how it gets out of that state
    // (`bootstrap::tests::reseed_survives_full_general_pools_and_waiting_workers`,
    // `directory::lookup::tests::routed_recovery_and_verified_lookup_survive_full_destination_and_reseed_pools`).
    reseed: Option<Part>,
    // Worker scratch or direct lookups.
    progress: Option<Part>,
    issued: AtomicUsize,
    high_water: AtomicUsize,
    refusals: AtomicU64,
    // Wakes callers that wait for general bytes, which no semaphore queue
    // may hold for them while they wait.
    released: Arc<Notify>,
    waiting: AtomicUsize,
    // Callers of `Budget::wait`, served one at a time in arrival order: only
    // the first waits on `released`, so a release wakes one of them.
    turn: tokio::sync::Mutex<()>,
}

impl Pool {
    fn new(limit: usize, reseed: usize, progress: usize) -> Self {
        let general = limit - reseed - progress;
        Self {
            limit: AtomicUsize::new(limit),
            general: AtomicUsize::new(general),
            permits: Part::new(general),
            reseed: Part::reserve(reseed),
            progress: Part::reserve(progress),
            issued: AtomicUsize::new(0),
            high_water: AtomicUsize::new(0),
            refusals: AtomicU64::new(0),
            released: Arc::new(Notify::new()),
            waiting: AtomicUsize::new(0),
            turn: tokio::sync::Mutex::new(()),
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

    fn general(&self) -> usize {
        self.general.load(Relaxed)
    }

    fn parts(&self) -> impl Iterator<Item = &Part> {
        [&self.reseed, &self.progress]
            .into_iter()
            .flatten()
            .chain([&self.permits])
    }

    // Sizes every part from `layout`, in Layout order, and the limit.
    fn resize(&self, layout: Layout) {
        let [limit, reseed, progress] = layout;
        for (part, size) in [(&self.reseed, reseed), (&self.progress, progress)] {
            if let Some(part) = part {
                part.resize(size);
            }
        }
        let general = limit - reseed - progress;
        self.general.store(general, Relaxed);
        self.permits.resize(general);
        self.limit.store(limit, Relaxed);
        // A raised ceiling may fit a waiter; a lowered one may refuse it.
        self.released.notify_waiters();
    }
}

/// A class's limit, then its reseed and progress reservations.
type Layout = [usize; 3];

#[derive(Clone)]
pub struct Budget {
    pools: [Arc<Pool>; Class::ALL.len()],
    // The reservations it was configured with, which a new ceiling keeps.
    reserve: [usize; Class::ALL.len()],
    addresses: Arc<AtomicUsize>,
}

// Counts a caller waiting on a pool's releases until it stops waiting.
struct Waiting<'a>(&'a AtomicUsize);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

/// Resolves at the next release in a class, or a new ceiling, for work held
/// back until bytes return. It counts as waiting from when it is made, so
/// a caller that tries again after making it misses no release.
pub(crate) struct Released {
    notified: std::pin::Pin<Box<tokio::sync::futures::OwnedNotified>>,
    pool: Arc<Pool>,
}

impl Future for Released {
    type Output = ();
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<()> {
        self.notified.as_mut().poll(cx)
    }
}

impl Drop for Released {
    fn drop(&mut self) {
        self.pool.waiting.fetch_sub(1, SeqCst);
    }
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

/// A charge settled to what a structure holds: more is charged as it
/// grows, the difference given back as it shrinks.
#[derive(Default)]
pub(crate) struct Storage(Option<Charge>);

impl Storage {
    pub(crate) fn bytes(&self) -> usize {
        self.0.as_ref().map_or(0, Charge::bytes)
    }

    /// Charges or gives back the difference to `want`. A refused charge
    /// leaves the charge as it was.
    pub(crate) fn settle(
        &mut self,
        budget: &Budget,
        class: Class,
        want: usize,
    ) -> Result<(), Error> {
        let have = self.bytes();
        if want > have {
            let more = budget.charge(class, want - have)?;
            match &mut self.0 {
                Some(charge) => charge.merge(more)?,
                None => self.0 = Some(more),
            }
        } else if want == 0 {
            self.0 = None;
        } else if let Some(charge) = &mut self.0
            && want < have
        {
            drop(charge.take(have - want)?);
        }
        Ok(())
    }
}

/// Heap bytes a hash table with room for `capacity` entries of `T`
/// holds: a bucket and a control byte each, and one trailing group.
pub(crate) const fn table_bytes<T>(capacity: usize) -> usize {
    let buckets = match capacity {
        0 => return 0,
        1..8 => capacity + 1,
        _ => capacity / 7 * 8,
    };
    buckets * (size_of::<T>() + 1) + 16
}

/// The room a hash map holds. Removals can leave tombstones that `capacity`
/// does not count, so the room is read after each insert, where a table
/// that grew has none, and kept until the map is shrunk.
#[derive(Default)]
pub(crate) struct Room(usize);

impl Room {
    /// Call after each insert into `map`.
    pub(crate) fn grown<K, V>(&mut self, map: &std::collections::HashMap<K, V>) {
        self.0 = self.0.max(map.capacity());
    }

    /// Gives the map's room back once it uses a quarter or less of it.
    pub(crate) fn shrink<K: Eq + std::hash::Hash, V>(
        &mut self,
        map: &mut std::collections::HashMap<K, V>,
    ) {
        if map.len() * 4 <= self.0 {
            map.shrink_to_fit();
            self.0 = map.capacity();
        }
    }

    /// The room `map` holds after one more insert at most: its room now, or
    /// what it grows to when it has none left.
    pub(crate) fn after_insert<K, V>(&self, map: &std::collections::HashMap<K, V>) -> usize {
        let room = self.0.max(map.capacity());
        if map.len() < map.capacity() {
            room
        } else {
            room.max(grown_table(map.capacity()))
        }
    }

    /// The room the map holds now.
    pub(crate) const fn held(&self) -> usize {
        self.0
    }

    /// Heap bytes the room holds past what `len` entries of `T` need.
    pub(crate) const fn spare<T>(&self, len: usize) -> usize {
        table_bytes::<T>(self.0).saturating_sub(table_bytes::<T>(len))
    }
}

/// The capacity a full hash table grows to on its next insert: twice the
/// buckets.
pub(crate) const fn grown_table(capacity: usize) -> usize {
    match capacity {
        0 => 3,
        1..8 => 7,
        _ => capacity * 2,
    }
}

/// Gives a collection's spare room back once it uses a quarter or less.
pub(crate) trait Shrink {
    fn shrink(&mut self);
}

impl<K: Eq + std::hash::Hash, V> Shrink for std::collections::HashMap<K, V> {
    fn shrink(&mut self) {
        if self.len() * 4 <= self.capacity() {
            self.shrink_to_fit();
        }
    }
}

impl<T: Eq + std::hash::Hash> Shrink for std::collections::HashSet<T> {
    fn shrink(&mut self) {
        if self.len() * 4 <= self.capacity() {
            self.shrink_to_fit();
        }
    }
}

impl<T> Shrink for std::collections::VecDeque<T> {
    fn shrink(&mut self) {
        if self.len() * 4 <= self.capacity() {
            self.shrink_to_fit();
        }
    }
}

/// At most the heap bytes an ordered set of `len` entries of `T` holds:
/// every node at least five entries full, each with room for eleven and
/// twelve child links.
pub(crate) const fn ordered_bytes<T>(len: usize) -> usize {
    len.div_ceil(5) * (11 * size_of::<T>() + 12 * size_of::<usize>() + 16)
}

impl Drop for Charge {
    fn drop(&mut self) {
        // Subtract before the semaphore hands the capacity to a waiter.
        let bytes = self.permit.num_permits();
        if bytes != 0 {
            self.pool.issued.fetch_sub(bytes, Relaxed);
            // Bytes owed under a lowered ceiling leave the semaphore.
            let semaphore = self.permit.semaphore();
            if let Some(part) = self.pool.parts().find(|p| Arc::ptr_eq(p, semaphore)) {
                let paid = part.pay(bytes);
                if paid != 0
                    && let Some(owed) = self.permit.split(paid)
                {
                    owed.forget();
                }
            }
            // Release, then look for waiters: a caller that began waiting
            // after the look tries after the release, and finds the bytes.
            drop(self.permit.split(self.permit.num_permits()));
            fence(SeqCst);
            if self.pool.waiting.load(SeqCst) != 0 {
                self.pool.released.notify_waiters();
            }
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
        let layout = layout(mib, reserve)?;
        Ok(Self {
            addresses: Arc::new(AtomicUsize::new(0)),
            reserve,
            pools: std::array::from_fn(|i| {
                let [limit, reseed, progress] = layout[i];
                Arc::new(Pool::new(limit, reseed, progress))
            }),
        })
    }

    /// Moves the ceiling to `mib` at once, laid out as at the start.
    /// Raised, every class widens and its waiters are served. Lowered,
    /// nothing held is taken back: a class above its new size refuses new
    /// work until enough is released, and reaches it as use falls.
    pub fn set_ceiling(&self, mib: u32) -> Result<(), Error> {
        let layout = layout(mib, self.reserve)?;
        for (pool, layout) in self.pools.iter().zip(layout) {
            pool.resize(layout);
        }
        Ok(())
    }

    /// Unavailable capacity, including bytes held past a lowered ceiling
    /// and what a worker waiting on the progress part has been handed.
    pub fn used(&self, class: Class) -> usize {
        self.pools[class as usize].parts().map(Part::used).sum()
    }

    /// Total class capacity, including any private reservations.
    pub fn limit(&self, class: Class) -> usize {
        self.pools[class as usize].limit.load(Relaxed)
    }

    /// Bytes of the class's general capacity no charge holds; the private
    /// reservations are not among them.
    pub(crate) fn free(&self, class: Class) -> usize {
        self.pools[class as usize].permits.available_permits()
    }

    /// Class capacity outside its private reservations.
    pub(crate) fn general_limit(&self, class: Class) -> usize {
        self.pools[class as usize].general()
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
                    limit: pool.limit.load(Relaxed),
                    high_water: pool.high_water.load(Relaxed).max(used),
                    refusals: pool.refusals.load(Relaxed),
                }
            }),
        }
    }

    /// Begin a handshake that holds `bytes`, while what is left free still
    /// covers the worker steps of handshakes already begun. Nothing is
    /// held for them.
    pub(crate) fn handshake(&self, bytes: usize) -> Result<Charge, Error> {
        self.headroom(Class::Control, bytes, crate::worker::STEPS_BYTES)
    }

    // Charge `bytes` only while `headroom` more stays free. Nothing is held
    // for the headroom; it bounds what this caller may take of the class.
    fn headroom(&self, class: Class, bytes: usize, headroom: usize) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        self.try_headroom(class, bytes, headroom)
            .ok_or_else(|| pool.refused(class))
    }

    fn try_headroom(&self, class: Class, bytes: usize, headroom: usize) -> Option<Charge> {
        let pool = &self.pools[class as usize];
        let count = u32::try_from(bytes + headroom).ok()?;
        let mut permits = pool.permits.owned().try_acquire_many_owned(count).ok()?;
        Some(pool.issued(permits.split(bytes)?))
    }

    /// Waits for the next release in `class`. Make it before trying again.
    pub(crate) fn released(&self, class: Class) -> Released {
        let pool = self.pools[class as usize].clone();
        pool.waiting.fetch_add(1, SeqCst);
        // Pairs with the fence in `Charge::drop`, as in `wait_headroom`.
        fence(SeqCst);
        let mut notified = Box::pin(pool.released.clone().notified_owned());
        notified.as_mut().enable();
        Released { notified, pool }
    }

    pub(crate) fn has_reseed_reserve(&self) -> bool {
        self.pools[Class::Directory as usize].reseed.is_some()
    }

    /// Prefer general bytes. When both pools are busy, wait on both and
    /// release the unused reservation as soon as either wins. The progress
    /// part keeps a FIFO queue that holds bytes as they return: only worker
    /// scratch draws on Control's, and no caller keeps a headroom in it.
    pub(crate) async fn worker_scratch(&self, bytes: usize) -> Result<Charge, Error> {
        let class = Class::Control;
        let pool = &self.pools[class as usize];
        if bytes <= WORKER_SCRATCH
            && let Some(progress) = &pool.progress
        {
            tokio::select! {
                biased;
                charge = self.wait(class, bytes) => charge,
                permit = progress.owned().acquire_many_owned(bytes as u32) => {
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

    /// The lease-set lookups one address may have out at once: its even
    /// share of the lookups' part of the general Directory bytes, at
    /// `LOOKUP_BYTES` each, and always at least one.
    pub(crate) fn lookups_per_address(&self) -> usize {
        self.share(Class::Directory, LOOKUP_SHARE * LOOKUP_BYTES)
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
        self.pools[class as usize].general() / each / addresses
    }

    /// An address packet is charged only while the frames of one more
    /// largest packet stay free, so a sealed packet can always reach its
    /// link: a packet keeps its bytes until its frames are queued.
    pub(crate) fn address_packet(&self, bytes: usize) -> Result<Charge, Error> {
        self.headroom(Class::Links, bytes, PACKET_FRAMES)
    }

    /// Waits until `address_packet` can charge. The wait holds nothing:
    /// a semaphore queue would hand it the headroom as bytes come back.
    pub(crate) async fn wait_address_packet(&self, bytes: usize) -> Result<Charge, Error> {
        self.wait_headroom(Class::Links, bytes, PACKET_FRAMES).await
    }

    // Waits until `headroom` can charge, holding nothing meanwhile. Each
    // release and each new ceiling wakes the callers here to try again; one
    // that does not fit then waits for the next. A semaphore queue would
    // instead hold the bytes as they come back, below any headroom other
    // callers keep, so the work that would release more could not charge.
    async fn wait_headroom(
        &self,
        class: Class,
        bytes: usize,
        headroom: usize,
    ) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        pool.waiting.fetch_add(1, SeqCst);
        let _waiting = Waiting(&pool.waiting);
        // Pairs with the fence in `Charge::drop`: either that release finds
        // this waiter, or the first try below finds its bytes.
        fence(SeqCst);
        loop {
            let released = pool.released.notified();
            let mut released = std::pin::pin!(released);
            released.as_mut().enable();
            // A lowered ceiling may leave the wait unable ever to fit.
            if bytes + headroom > pool.general() {
                return Err(pool.refused(class));
            }
            if let Some(charge) = self.try_headroom(class, bytes, headroom) {
                return Ok(charge);
            }
            released.await;
        }
    }

    pub(crate) fn direct_lookup(&self, bytes: usize) -> Result<Charge, Error> {
        self.progress(Class::Directory, bytes)
    }

    fn progress(&self, class: Class, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        if let Some(permits) = &pool.progress
            && let Ok(count) = u32::try_from(bytes)
            && let Ok(permit) = permits.owned().try_acquire_many_owned(count)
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
            .owned()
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
        if bytes > pool.general() {
            return Err(pool.refused(class));
        }
        pool.permits
            .owned()
            .try_acquire_many_owned(bytes as u32)
            .map(|permit| pool.issued(permit))
            .map_err(|_| pool.refused(class))
    }

    /// Waits until `bytes` can be charged, holding nothing while it waits.
    /// Waiters are served in arrival order; a caller that charges without
    /// waiting may take bytes that come back before the first waiter fits.
    pub async fn wait(&self, class: Class, bytes: usize) -> Result<Charge, Error> {
        let pool = &self.pools[class as usize];
        if bytes > pool.general() {
            return Err(pool.refused(class));
        }
        let _turn = pool.turn.lock().await;
        self.wait_headroom(class, bytes, 0).await
    }
}

/// What Control is sized at before any share when the router is
/// configured: at maximum settings, recovery, TCP, two UDP hubs and
/// controllers, tunnel indices and the hidden build filter can hold just
/// under 9 MiB, and 6 MiB are left for pending addresses and stream
/// control; beside them, one address batch's seal, the single checkpoint
/// and the own-endpoint TunnelData filter at their largest. Only the seal
/// is held (`WORKER_SCRATCH`); the checkpoint and the filter are charged
/// from the general bytes as they allocate.
const CONTROL_FLOOR: usize = 15 * 1024 * 1024
    + WORKER_SCRATCH
    + crate::recovery::CHECKPOINT_BYTES
    + crate::relay::data::replay::ENDPOINT_BYTES;
/// What Directory holds back before any share when the router is
/// configured: its indices and imported wire records must still fit
/// during a reseed.
const DIRECTORY_FLOOR: usize = 6 * 1024 * 1024;

const _: () = {
    let mut sum = 0;
    let mut i = 0;
    while i < SHARES.len() {
        sum += SHARES[i];
        i += 1;
    }
    assert!(sum == 100);
};

/// Each class's limit and reservations at `mib`. A configured router's
/// Control and Directory floors and reserves come off the top; what is
/// left is split by `SHARES` across every class, those two included.
fn layout(
    mib: u32,
    reserve: [usize; Class::ALL.len()],
) -> Result<[Layout; Class::ALL.len()], Error> {
    if !valid_memory_mib(mib) {
        return Err(Error::InvalidLimit);
    }
    let fixed: [usize; Class::ALL.len()] = std::array::from_fn(|i| match Class::ALL[i] {
        Class::Control if reserve[i] != 0 => CONTROL_FLOOR + reserve[i],
        Class::Directory if reserve[i] != 0 => DIRECTORY_FLOOR + reserve[i],
        Class::Control
        | Class::Links
        | Class::Streams
        | Class::Sessions
        | Class::Reassembly
        | Class::Directory
        | Class::Relay => 0,
    });
    let total = u64::from(mib) * 1024 * 1024;
    let remainder = total
        .checked_sub(fixed.iter().map(|&n| n as u64).sum())
        .ok_or(Error::InvalidLimit)?;
    let mut layouts = [[0; 3]; Class::ALL.len()];
    for (i, class) in Class::ALL.into_iter().enumerate() {
        let limit = fixed[i] as u64 + remainder * SHARES[i] as u64 / 100;
        if limit > Semaphore::MAX_PERMITS as u64 {
            return Err(Error::InvalidLimit);
        }
        let limit = limit as usize;
        let progress = match class {
            Class::Control if reserve[i] != 0 => WORKER_SCRATCH,
            Class::Directory if reserve[i] != 0 => crate::directory::lookup::DIRECT_BYTES,
            Class::Control
            | Class::Links
            | Class::Streams
            | Class::Sessions
            | Class::Reassembly
            | Class::Directory
            | Class::Relay => 0,
        };
        // Every reservation lies inside the class; the rest is general.
        if reserve[i] + progress > limit {
            return Err(Error::InvalidLimit);
        }
        layouts[i] = [limit, reserve[i], progress];
    }
    Ok(layouts)
}

#[cfg(test)]
mod tests;
