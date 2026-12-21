// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One recovery coordinator per router. All starts, including operator
//! resets, and all saves use the same writer gate. A successful start
//! supersedes earlier runs, even when the saved route hasn't changed.

use std::{
    collections::BTreeSet,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use tokio::sync::{Mutex, watch};
use weaver_i2p_proto::noise::X25519;

use crate::{
    Capabilities, Env, Family, Generation, HISTORY_PAGE, Identity, IdentityError, Page, Prune,
    ROUTER_INFO_MAX, RouterHash, RouterStore, StoreFault, UnixSeconds,
    budget::{Budget, Charge, Class, Storage, ordered_bytes},
    directory::{self, Directory, MAX_AGE_SECS, Verified},
    worker::Workers,
};

mod history;
mod identity;
#[cfg(test)]
pub(crate) fn relay_identity(env: &mut impl Env, caps: &Capabilities) -> (Bytes, X25519, X25519) {
    let ms = wall(env).unwrap();
    let addr = caps.ipv4.as_ref().unwrap().inbound.unwrap().0;
    let id = identity::prepare(
        None,
        env,
        caps.route.unwrap(),
        Some(addr),
        UnixSeconds(ms / 1000),
    )
    .unwrap();
    (
        identity::reachable(&id, ms, caps, b'O').unwrap(),
        identity::static_key(&id).unwrap(),
        identity::encryption_key(&id).unwrap(),
    )
}
#[cfg(test)]
pub(crate) fn test_identity(
    env: &mut impl Env,
    caps: &Capabilities,
) -> (Bytes, X25519, (X25519, [u8; 32])) {
    let ms = wall(env).unwrap();
    let id =
        identity::prepare(None, env, caps.route.unwrap(), None, UnixSeconds(ms / 1000)).unwrap();
    (
        identity::sign(&id, ms, b"4", Some(caps)).unwrap(),
        identity::static_key(&id).unwrap(),
        identity::udp_keys(&id).unwrap(),
    )
}
#[cfg(test)]
pub(crate) mod tests;
pub use history::{Decline, Outcome, Profile, Replies, Standing, UNIT};
pub(crate) use history::{ENTRY_BYTES, History};

pub(crate) use crate::ROUTER_PAGE as PAGE;
const SAVE_INTERVAL: Duration = Duration::from_secs(600);
const PAGE_BYTES: usize = PAGE * (ROUTER_INFO_MAX + 256);
// The store may fetch one extra row to detect the next page.
const _: () = assert!((HISTORY_PAGE + 1) * (crate::HistoryBytes::LIMIT + 256) <= PAGE_BYTES);

// Bound the largest statement at the RouterInfo rate even for a mixed
// checkpoint. Smaller deltas reserve only their own row count.
const fn binding_bytes(bytes: usize) -> usize {
    4 * (bytes + 32) + 512
}
const _: () = assert!(
    crate::HISTORY_CHECKPOINT_BATCH * binding_bytes(crate::HistoryBytes::LIMIT)
        <= crate::CHECKPOINT_BATCH * binding_bytes(ROUTER_INFO_MAX)
);

// At most one snapshot can be outstanding. A lost commit response can
// require deleting both the prior generation and the speculative one.
/// The most Control recovery and the profiles can take for a directory of
/// `routers`, for sizing the directory: the profiles' sets at their
/// largest, each router's share of the dirty and removed sets, and the
/// identity. Each part is charged by its owner as it is used.
pub(crate) const fn control_bytes(routers: usize) -> usize {
    history::MAX_BYTES + routers * ROUTER_BYTES + IDENTITY_BYTES
}

/// What recovery's sets hold for each router. The router's directory
/// charges it with each row it holds: the reseed's rows from its start,
/// the rest as rows are first opened.
pub(crate) const ROUTER_BYTES: usize = 96;

/// What a running recovery holds from its start, when it has them: the
/// identity's keys and the local signed record, which is signed again as
/// the route changes and so is charged at its largest.
pub(crate) const IDENTITY_BYTES: usize = identity::KEYS + ROUTER_INFO_MAX;

const fn checkpoint_bytes(writes: usize, deletes: usize, slots: usize, sql: bool) -> usize {
    // Two row vectors, retry keys, pinned directory wires and encoded history.
    let snapshot = 512 + writes * 240 + deletes * 96 + slots * (ROUTER_INFO_MAX + 32);
    if !sql {
        return snapshot;
    }
    // One live deduplication set and one bounded statement, including
    // argument storage, encoded binds, driver copies and query text.
    let rows = if writes + deletes < crate::CHECKPOINT_BATCH {
        writes + deletes
    } else {
        crate::CHECKPOINT_BATCH
    };
    snapshot + writes * 80 + rows * binding_bytes(ROUTER_INFO_MAX)
}
pub(crate) const CHECKPOINT_BYTES: usize = checkpoint_bytes(
    crate::directory::CHECKPOINT_ROUTERS + history::LIMIT,
    2 * (crate::directory::CHECKPOINT_ROUTERS + history::LIMIT),
    crate::driver::MIN_KNOWN,
    true,
);

#[derive(Clone, Copy)]
pub enum Clear {
    Routers,
    History,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the saved identity cannot be read")]
    Unreadable,
    /// The crypto provider refused to derive a key from a sound identity.
    #[error("a router key cannot be derived")]
    Key,
    /// The local record cannot be encoded or signed. The saved identity is
    /// not at fault and is kept.
    #[error("the local router record cannot be built")]
    Record(weaver_i2p_proto::record::Error),
    #[error("the local router record does not fit one packet")]
    Compress,
    #[error("router storage failed")]
    Store(#[from] StoreFault),
    #[error("invalid storage page")]
    Page,
    #[error("the router or route changed")]
    Stale,
    #[error("no usable route")]
    Route,
    #[error("invalid router clock")]
    Clock,
    #[error("verification unavailable")]
    Worker,
    #[error("restore requires a new run and an empty router directory")]
    Restore,
    #[error("random source unavailable")]
    Random,
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
    #[error(transparent)]
    Directory(#[from] directory::Error),
}

type Result<T> = std::result::Result<T, Error>;

pub struct Recovery(Arc<Shared>);

struct Shared {
    store: Arc<dyn RouterStore>,
    budget: Budget,
    workers: Arc<Workers>,
    writer: Mutex<()>,
    revision: AtomicU64,
    /// The most routers the directory holds, and the store keeps.
    routers: usize,
}

pub struct Running {
    shared: Arc<Shared>,
    revision: u64,
    caps: watch::Receiver<Capabilities>,
    generation: Generation,
    identity: Identity,
    local: Bytes,
    stopped_at: UnixSeconds,
    last_save: Instant,
    pending: Option<Box<Pending>>,
    invalid: BTreeSet<RouterHash>,
    // The Control bytes the rejected rows' set holds: they are routers the
    // directory does not hold, so no row charge covers them.
    invalid_bytes: Storage,
    restored: bool,
    _control: Charge,
}

// A stored record, verified again, and only if it is the row it claims to be.
fn verified(row: crate::StoredRouter, ms: u64) -> Option<Verified> {
    let hash = row.hash;
    (row.format_version == 1)
        .then(|| Verified::parse(row.info.as_bytes().clone(), ms).ok())
        .flatten()
        .filter(|v| v.hash() == hash && v.published_ms() / 1000 == row.published_at.0)
}

fn wall(env: &impl Env) -> Result<u64> {
    env.wall_millis().ok_or(Error::Clock)
}

fn families(caps: &Capabilities) -> Result<&'static [u8]> {
    match (caps.ipv4.is_some(), caps.ipv6.is_some()) {
        (true, true) => Ok(b"46"),
        (true, false) => Ok(b"4"),
        (false, true) => Ok(b"6"),
        _ => Err(Error::Route),
    }
}

#[cfg(test)]
use std::time::UNIX_EPOCH;

fn check(caps: &watch::Receiver<Capabilities>, generation: Generation) -> Result<()> {
    if caps.has_changed().is_err() || caps.borrow().generation != generation {
        return Err(Error::Stale);
    }
    Ok(())
}

impl Recovery {
    pub(crate) fn new(
        store: Arc<dyn RouterStore>,
        budget: Budget,
        workers: Arc<Workers>,
        routers: usize,
    ) -> Self {
        Self(Arc::new(Shared {
            routers,
            store,
            budget,
            workers,
            writer: Mutex::new(()),
            revision: AtomicU64::new(0),
        }))
    }

    /// Only an explicit operator reset skips a saved but unreadable identity.
    pub async fn start(
        &self,
        env: &mut impl Env,
        caps: watch::Receiver<Capabilities>,
        published: Option<SocketAddr>,
        reset: bool,
    ) -> Result<Running> {
        let current = caps.borrow().clone();
        let generation = current.generation;
        let route = current.route.ok_or(Error::Route)?;
        if let Some(addr) = published
            && (addr.port() == 0
                || current
                    .family(Family::of(&addr))
                    .and_then(|f| f.inbound)
                    .map(|p| p.0)
                    != Some(addr))
        {
            return Err(Error::Route);
        }
        let families = families(&current)?;
        let control = self.0.budget.charge(Class::Control, IDENTITY_BYTES)?;
        let _writer = self.0.writer.lock().await;
        check(&caps, generation)?;
        let saved = if reset {
            None
        } else {
            self.0.store.load_identity().await.map_err(|e| match e {
                IdentityError::Unreadable => Error::Unreadable,
                IdentityError::Store(fault) => Error::Store(fault),
            })?
        };
        check(&caps, generation)?;
        let ms = wall(env)?;
        let now = UnixSeconds(ms / 1000);
        let same = saved.as_ref().filter(|id| {
            id.route == route && id.published.map(|a| a.ip()) == published.map(|a| a.ip())
        });
        let stopped_at = same.and_then(|id| id.last_shutdown_at).unwrap_or(now);
        let unchanged =
            same.is_some_and(|id| id.published == published && id.last_shutdown_at.is_none());
        let identity = identity::prepare(saved, env, route, published, now)?;
        let sign = identity.clone();
        let local = self
            .0
            .workers
            .run(generation, 8192, move || {
                identity::sign(&sign, ms, families, Some(&current))
            })
            .await
            .map_err(|_| Error::Worker)?
            .value?;
        check(&caps, generation)?;
        // Fence the old writer before submitting the transaction, including
        // when the caller cancels while the store is committing.
        let revision = self.0.revision.fetch_add(1, Ordering::AcqRel) + 1;
        if !unchanged {
            self.0.store.commit_identity(&identity).await?;
        }
        check(&caps, generation)?;
        Ok(Running {
            shared: self.0.clone(),
            revision,
            caps,
            generation,
            identity,
            local,
            stopped_at,
            last_save: env.now(),
            pending: None,
            invalid: BTreeSet::new(),
            invalid_bytes: Storage::default(),
            restored: false,
            _control: control,
        })
    }
}

impl Running {
    /// Reads one record the directory let go of back from the store and
    /// verifies it off the async runtime. Nothing comes back when the store
    /// no longer holds it, the workers are busy or it fails to verify; the
    /// next use asks again.
    pub(crate) fn load_router(
        &self,
        slot: crate::directory::Slot,
        hash: RouterHash,
        ms: u64,
    ) -> impl Future<Output = Option<(crate::directory::Slot, Verified)>> + Send + 'static {
        let shared = self.shared.clone();
        let generation = self.generation;
        async move {
            let row = shared.store.load_router(hash).await.ok()??;
            if row.hash != hash {
                return None;
            }
            let done = shared
                .workers
                .run(generation, 2 * ROUTER_INFO_MAX, move || verified(row, ms))
                .await
                .ok()?;
            done.value.map(|record| (slot, record))
        }
    }

    fn check(&self) -> Result<()> {
        if self.shared.revision.load(Ordering::Acquire) != self.revision {
            return Err(Error::Stale);
        }
        check(&self.caps, self.generation)
    }

    pub fn local(&self) -> Bytes {
        self.local.clone()
    }

    pub(crate) fn encryption_key(&self) -> Result<X25519> {
        self.check()?;
        identity::encryption_key(&self.identity)
    }

    pub(crate) fn publication(
        &self,
        env: &impl Env,
        tier: u8,
    ) -> Result<crate::BoxFuture<'static, Result<Publication>>> {
        self.check()?;
        let id = self.identity.clone();
        let caps = self.caps.borrow().clone();
        let ms = wall(env)?;
        let workers = self.shared.workers.clone();
        let generation = self.generation;
        Ok(Box::pin(async move {
            let result = workers
                .run(generation, 65536, move || {
                    let signed = identity::reachable(&id, ms, &caps, tier)?;
                    let gzip = weaver_i2p_proto::ssu2::packet::gzip_record(&signed)
                        .map_err(|_| Error::Compress)?;
                    Ok(Publication { signed, gzip, caps })
                })
                .await
                .map_err(|_| Error::Worker)?;
            if result.generation != generation {
                return Err(Error::Stale);
            }
            result.value
        }))
    }

    /// Signs the record a hidden router sends in its handshakes again, with
    /// the current time, off the async runtime.
    pub(crate) fn hidden(
        &self,
        env: &impl Env,
    ) -> Result<crate::BoxFuture<'static, Result<Bytes>>> {
        self.check()?;
        let id = self.identity.clone();
        let caps = self.caps.borrow().clone();
        let families = families(&caps)?;
        let ms = wall(env)?;
        let workers = self.shared.workers.clone();
        let generation = self.generation;
        Ok(Box::pin(async move {
            let result = workers
                .run(generation, 8192, move || {
                    identity::sign(&id, ms, families, Some(&caps))
                })
                .await
                .map_err(|_| Error::Worker)?;
            if result.generation != generation {
                return Err(Error::Stale);
            }
            result.value
        }))
    }

    pub(crate) fn install_publication(&mut self, record: &Publication) -> Result<()> {
        self.check()?;
        if record.caps != *self.caps.borrow() {
            return Err(Error::Stale);
        }
        self.local = record.signed.clone();
        Ok(())
    }

    pub(crate) async fn publishable(&mut self, env: &impl Env, tier: u8) -> Result<Bytes> {
        let record = self.publication(env, tier)?.await?;
        self.install_publication(&record)?;
        Ok(record.signed)
    }

    pub(crate) fn udp_keys(&self) -> Result<(X25519, [u8; 32])> {
        self.check()?;
        identity::udp_keys(&self.identity)
    }

    pub(crate) fn signing_seed(&self) -> Result<&[u8; 32]> {
        self.check()?;
        self.identity
            .keys
            .get(32..64)
            .and_then(|v| v.try_into().ok())
            .ok_or(Error::Unreadable)
    }

    pub fn static_key(&self) -> Result<X25519> {
        self.check()?;
        identity::static_key(&self.identity)
    }

    pub fn listen_port(&self) -> u16 {
        self.identity.listen_port
    }

    /// A crash counts as a stop at startup. No keys are rotated on a timer.
    pub fn last_stopped_at(&self) -> UnixSeconds {
        self.stopped_at
    }

    /// Leave a router that refused a build out of selection for a while,
    /// by the refusal's class. Call after [`Self::observe`] records it.
    /// True when the router went on leave.
    pub fn decline(
        &self,
        dir: &mut Directory,
        hash: &RouterHash,
        at: Instant,
        class: Decline,
    ) -> Result<bool> {
        self.check()?;
        Ok(dir.decline(hash, at, class))
    }

    /// Record what one tunnel build says about one of its hops. A peer
    /// known only to a destination cannot create a persisted profile.
    pub fn observe(
        &self,
        dir: &mut Directory,
        hash: RouterHash,
        now: UnixSeconds,
        outcome: Outcome,
    ) -> Result<()> {
        self.check()?;
        dir.observe(&hash, now, outcome);
        Ok(())
    }

    /// Call once before opening links. The store prunes in bounded batches
    /// ordered by the record's own date, then hash. Verification is off the
    /// async runtime, one page at a time.
    pub async fn restore(&mut self, dir: &mut Directory, env: &impl Env) -> Result<()> {
        self.check()?;
        if self.restored || !dir.is_empty() {
            return Err(Error::Restore);
        }
        let ms = wall(env)?;
        let now = UnixSeconds(ms / 1000);
        let prune = Prune {
            routers_before: UnixSeconds(now.0.saturating_sub(MAX_AGE_SECS)),
            routers_kept: self.shared.routers,
            history_before: UnixSeconds(now.0.saturating_sub(history::AGE)),
            history_kept: history::LIMIT,
        };
        self.restored = true;
        loop {
            let _writer = self.shared.writer.lock().await;
            self.check()?;
            let more = self.shared.store.prune(prune).await?;
            self.check()?;
            if !more {
                break;
            }
        }
        let _page = self.shared.budget.charge(Class::Control, PAGE_BYTES)?;
        let mut cursor = Cursor::new(self.shared.routers, PAGE);
        loop {
            let page = self
                .shared
                .store
                .load_routers(cursor.after, cursor.page_size)
                .await?;
            self.check()?;
            cursor.advance(&page, |row| row.hash)?;
            if page.rows.is_empty() {
                break;
            }
            let more = page.more;
            let result = self
                .shared
                .workers
                .run(self.generation, PAGE_BYTES * 2, move || {
                    page.rows
                        .into_iter()
                        .map(|row| (row.hash, verified(row, ms)))
                        .collect::<Vec<_>>()
                })
                .await
                .map_err(|_| Error::Worker)?;
            self.check()?;
            for (hash, record) in result.value {
                if let Some(record) = record {
                    dir.restore(record)?;
                }
                // One checkpoint deletes the rejected rows. Past that bound
                // they stay stored, are rejected again on the next restore,
                // and age out with the prune.
                // A row the set has no bytes for is left the same way.
                if !dir.contains(&hash)
                    && self.invalid.len() < crate::directory::CHECKPOINT_ROUTERS
                    && self
                        .invalid_bytes
                        .settle(
                            &self.shared.budget,
                            Class::Control,
                            ordered_bytes::<RouterHash>(self.invalid.len() + 1),
                        )
                        .is_ok()
                {
                    self.invalid.insert(hash);
                }
            }
            if !more {
                break;
            }
        }
        let mut cursor = Cursor::new(history::LIMIT, HISTORY_PAGE);
        loop {
            let page = self
                .shared
                .store
                .load_history(cursor.after, cursor.page_size)
                .await?;
            self.check()?;
            cursor.advance(&page, |row| row.hash)?;
            for row in page.rows {
                dir.restore_profile(row, now);
            }
            if !page.more {
                break;
            }
        }
        Ok(())
    }

    /// Clear one class, including unsaved changes. No new delta can be
    /// assembled during the clear. A failed clear can be repeated safely.
    pub async fn clear(&mut self, dir: &mut Directory, scope: Clear) -> Result<()> {
        let shared = self.shared.clone();
        let _writer = shared.writer.lock().await;
        self.check()?;
        self.revision = shared.revision.fetch_add(1, Ordering::AcqRel) + 1;
        // We own the writer gate, so the old task has either committed or
        // cannot be inside a transaction. Recover the unaffected class
        // before clearing the selected one, including any newer edits.
        if let Some(pending) = &self.pending {
            pending.task.abort();
            self.drain_pending(dir).await;
            self.check()?;
        }
        let mut prune = Prune {
            routers_before: UnixSeconds(0),
            routers_kept: self.shared.routers,
            history_before: UnixSeconds(0),
            history_kept: history::LIMIT,
        };
        match scope {
            Clear::Routers => {
                self.clear_invalid();
                // A router's profile leaves with it.
                dir.clear();
                prune.routers_kept = 0;
                prune.history_kept = 0;
            }
            Clear::History => {
                dir.clear_profiles();
                prune.history_kept = 0;
            }
        }
        while shared.store.prune(prune).await? {
            self.check()?;
        }
        self.check()
    }

    pub(crate) fn next_save(&self) -> Instant {
        self.last_save + SAVE_INTERVAL
    }

    /// Wind-down can race a checkpoint. After it finishes, save any newer
    /// edits at the ordinary deadline, then leave a clean router asleep.
    pub(crate) fn idle_save_deadline(&self, dir: &Directory) -> Result<Option<Instant>> {
        self.check()?;
        let dirty = !self.invalid.is_empty()
            || dir.change_counts() != (0, 0)
            || dir.profile_counts() != (0, 0);
        Ok((dirty && self.pending.is_none()).then(|| self.next_save()))
    }

    pub async fn save_due(&mut self, dir: &mut Directory, env: &impl Env) -> Result<()> {
        self.check()?;
        let now = env.now();
        if now.saturating_duration_since(self.last_save) < SAVE_INTERVAL {
            return Ok(());
        }
        self.drain_pending(dir).await;
        let shared = self.shared.clone();
        let _writer = shared.writer.lock().await;
        self.check()?;
        self.last_save = now;
        self.save(dir, wall(env)?).await
    }

    pub async fn shutdown(&mut self, dir: &mut Directory, env: &impl Env) -> Result<()> {
        self.drain_pending(dir).await;
        let shared = self.shared.clone();
        let _writer = shared.writer.lock().await;
        self.check()?;
        let ms = wall(env)?;
        self.save(dir, ms).await?;
        let mut id = self.identity.clone();
        id.last_shutdown_at = Some(UnixSeconds(ms / 1000));
        shared.store.commit_identity(&id).await?;
        shared.revision.fetch_add(1, Ordering::AcqRel);
        Ok(())
    }

    fn snapshot(&mut self, dir: &mut Directory, ms: u64) -> Result<Option<(crate::Delta, Charge)>> {
        dir.expire(ms);
        dir.expire_profiles(UnixSeconds(ms / 1000));
        let (routers, removed) = dir.change_counts();
        let (profiles, forgotten) = dir.profile_counts();
        let writes = routers + profiles;
        let deletes = removed + self.invalid.len() + forgotten;
        if writes == 0 && deletes == 0 {
            return Ok(None);
        }
        // Two row vectors plus retry keys and encoded profiles. Allow for
        // replacements of every slot-backed wire during the transaction.
        let budget = &self.shared.budget;
        let configured = budget.has_reseed_reserve();
        let slots = if configured {
            routers.min(crate::driver::MIN_KNOWN)
        } else {
            0
        };
        let bytes = checkpoint_bytes(writes, deletes, slots, configured);
        let charge = budget.charge(Class::Control, bytes)?;
        let mut delta = dir.changes();
        delta.routers_removed.extend(&self.invalid);
        dir.profile_changes(&mut delta);
        Ok(Some((delta, charge)))
    }

    /// Rotate the dirty sets before handing the batch to the writer. Later
    /// edits and evictions belong to the next batch even if this one fails.
    pub(crate) fn start_save(
        &mut self,
        dir: &mut Directory,
        env: &impl Env,
    ) -> Result<Option<Save>> {
        self.check()?;
        if let Some(pending) = &self.pending {
            return Ok(Some(pending.ticket.clone()));
        }
        self.last_save = env.now();
        let Some((delta, charge)) = self.snapshot(dir, wall(env)?)? else {
            return Ok(None);
        };
        let routers = delta.routers.iter().map(|r| r.hash).collect();
        // Rejected restore rows remain in invalid until the save succeeds.
        let removed =
            delta.routers_removed[..delta.routers_removed.len() - self.invalid.len()].to_vec();
        let history = delta.history.iter().map(|r| r.hash).collect();
        let forgotten = delta.history_removed.clone();
        let shared = self.shared.clone();
        let revision = self.revision;
        let caps = self.caps.clone();
        let generation = self.generation;
        let wires = dir.checkpoint_wires();
        let charge = Arc::new(charge);
        let reservation = charge.clone();
        dir.saved();
        dir.profiles_saved();
        let (stop, mut stopping) = watch::channel(false);
        let task = tokio::spawn(async move {
            let _retained = (wires, reservation);
            // Retry the same bounded batch. Never accumulate more tombstones
            // from speculative saves while the database is unavailable.
            loop {
                let result = {
                    let _writer = shared.writer.lock().await;
                    check(&caps, generation)?;
                    if shared.revision.load(Ordering::Acquire) != revision {
                        return Err(Error::Stale);
                    }
                    shared.store.save(delta.clone()).await
                };
                let Err(error) = result else { return Ok(()) };
                tokio::select! {
                    _ = stopping.changed() => return Err(error.into()),
                    _ = tokio::time::sleep(SAVE_INTERVAL) => {}
                }
            }
        });
        let ticket = Save(Arc::new(stop));
        self.pending = Some(Box::new(Pending {
            ticket: ticket.clone(),
            task,
            routers,
            removed,
            history,
            forgotten,
            _charge: charge,
        }));
        Ok(Some(ticket))
    }

    async fn drain_pending(&mut self, dir: &mut Directory) {
        if let Some(pending) = &self.pending {
            pending.ticket.clone().drain(self, dir).await;
        }
    }

    // The rejected rows are deleted, or no longer to be: their set and its
    // charge go.
    fn clear_invalid(&mut self) {
        self.invalid.clear();
        let _ = self
            .invalid_bytes
            .settle(&self.shared.budget, Class::Control, 0);
    }

    /// Writes every change, one bounded checkpoint at a time.
    async fn save(&mut self, dir: &mut Directory, ms: u64) -> Result<()> {
        while let Some((delta, _charge)) = self.snapshot(dir, ms)? {
            self.shared.store.save(delta).await?;
            self.check()?;
            dir.saved();
            dir.profiles_saved();
            self.clear_invalid();
        }
        Ok(())
    }
}

pub(crate) struct Publication {
    pub signed: Bytes,
    pub gzip: Vec<u8>,
    caps: Capabilities,
}

// The run owns both the writer and the rotated keys. Dropping a waiter
// cannot lose those keys or let another checkpoint pass an earlier one.
#[derive(Clone)]
pub(crate) struct Save(Arc<watch::Sender<bool>>);

struct Pending {
    ticket: Save,
    task: tokio::task::JoinHandle<Result<()>>,
    routers: Vec<RouterHash>,
    removed: Vec<RouterHash>,
    history: Vec<RouterHash>,
    forgotten: Vec<RouterHash>,
    _charge: Arc<Charge>,
}

impl Save {
    pub(crate) async fn drain(mut self, run: &mut Running, dir: &mut Directory) {
        self.0.send_replace(true);
        self.finish(run, dir).await;
    }

    pub(crate) async fn finish(&mut self, run: &mut Running, dir: &mut Directory) {
        let Some(batch) = &mut run.pending else {
            return;
        };
        if !Arc::ptr_eq(&self.0, &batch.ticket.0) {
            return;
        }
        let saved = matches!((&mut batch.task).await, Ok(Ok(())));
        let mut batch = run.pending.take().expect("joined checkpoint");
        if run.check().is_err() {
            return;
        }
        if saved {
            run.clear_invalid();
        } else {
            dir.retry(
                std::mem::take(&mut batch.routers),
                std::mem::take(&mut batch.removed),
            );
            dir.retry_profiles(
                std::mem::take(&mut batch.history),
                std::mem::take(&mut batch.forgotten),
            );
        }
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The store contract requires ordered pages. A broken implementation
/// cannot make recovery loop on a repeated cursor or exceed the row cap.
struct Cursor {
    after: Option<RouterHash>,
    remaining: usize,
    page_size: usize,
}

impl Cursor {
    fn new(limit: usize, page_size: usize) -> Self {
        Self {
            after: None,
            remaining: limit,
            page_size,
        }
    }

    fn advance<T>(&mut self, page: &Page<T>, hash: impl Fn(&T) -> RouterHash) -> Result<()> {
        let len = page.rows.len();
        if len > self.page_size
            || len > self.remaining
            || (page.more && (len == 0 || len == self.remaining))
        {
            return Err(Error::Page);
        }
        for row in &page.rows {
            let hash = hash(row);
            if self.after.is_some_and(|after| hash <= after) {
                return Err(Error::Page);
            }
            self.after = Some(hash);
        }
        self.remaining -= len;
        Ok(())
    }
}
