// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One recovery coordinator per router. All starts, including operator
//! resets, and all saves use the same writer gate. A successful start
//! supersedes earlier runs, even when the saved route hasn't changed.

use std::{
    collections::BTreeSet,
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, UNIX_EPOCH},
};

use bytes::Bytes;
use tokio::sync::{Mutex, watch};
use weaver_i2p_proto::{noise::X25519, routing::MAX_PEERS};

use crate::{
    Capabilities, Env, Family, Generation, Identity, IdentityError, Page, Prune, ROUTER_INFO_MAX,
    RouterHash, RouterStore, UnixSeconds,
    budget::{Budget, Charge, Class},
    directory::{self, Directory, MAX_AGE_SECS, Verified},
    tcp::worker::Workers,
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
pub use history::Profile;

const PAGE: usize = 64;
const SAVE_INTERVAL: Duration = Duration::from_secs(600);
const PAGE_BYTES: usize = PAGE * (ROUTER_INFO_MAX + 256);

#[derive(Clone, Copy)]
pub enum Clear {
    Routers,
    History,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the saved identity cannot be read")]
    Unreadable,
    #[error("router storage failed")]
    Store(io::ErrorKind),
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
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
    #[error(transparent)]
    Directory(#[from] directory::Error),
}

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Store(error.kind())
    }
}

type Result<T> = std::result::Result<T, Error>;

pub struct Recovery(Arc<Shared>);

struct Shared {
    store: Arc<dyn RouterStore>,
    budget: Budget,
    workers: Arc<Workers>,
    writer: Mutex<()>,
    revision: AtomicU64,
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
    history: history::History,
    invalid: BTreeSet<RouterHash>,
    restored: bool,
    _control: Charge,
}

fn wall(env: &impl Env) -> Result<u64> {
    env.wall()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Clock)?
        .as_millis()
        .try_into()
        .map_err(|_| Error::Clock)
}

fn check(caps: &watch::Receiver<Capabilities>, generation: Generation) -> Result<()> {
    if caps.has_changed().is_err() || caps.borrow().generation != generation {
        return Err(Error::Stale);
    }
    Ok(())
}

impl Recovery {
    pub fn new(store: Arc<dyn RouterStore>, budget: Budget, workers: Arc<Workers>) -> Self {
        Self(Arc::new(Shared {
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
        let families: &[u8] = match (current.ipv4.is_some(), current.ipv6.is_some()) {
            (true, true) => b"46",
            (true, false) => b"4",
            (false, true) => b"6",
            _ => return Err(Error::Route),
        };
        // History entries, expiry index, dirty and removed sets, rejected
        // router hashes, identity material and the local signed record.
        let control = self.0.budget.charge(
            Class::Control,
            history::LIMIT * 512 + MAX_PEERS * 96 + 16384,
        )?;
        let _writer = self.0.writer.lock().await;
        check(&caps, generation)?;
        let saved = if reset {
            None
        } else {
            self.0.store.load_identity().await.map_err(|e| match e {
                IdentityError::Unreadable => Error::Unreadable,
                IdentityError::Store(error) => error.into(),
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
                Ok(identity::sign(&sign, ms, families, Some(&current)))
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
            history: history::History::default(),
            invalid: BTreeSet::new(),
            restored: false,
            _control: control,
        })
    }
}

impl Running {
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

    pub(crate) async fn publishable(&mut self, env: &impl Env, tier: u8) -> Result<Bytes> {
        self.check()?;
        let id = self.identity.clone();
        let caps = self.caps.borrow().clone();
        let ms = wall(env)?;
        let signed = self
            .shared
            .workers
            .run(self.generation, 8192, move || {
                Ok(identity::reachable(&id, ms, &caps, tier))
            })
            .await
            .map_err(|_| Error::Worker)?
            .value?;
        self.check()?;
        self.local = signed.clone();
        Ok(signed)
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

    pub fn profile(&self, hash: &RouterHash, now: UnixSeconds) -> Option<Profile> {
        self.history.get(hash, now)
    }

    /// None means a failed tunnel build. A peer known only to a destination
    /// cannot create a persisted profile.
    pub fn observe(
        &mut self,
        dir: &Directory,
        hash: RouterHash,
        now: UnixSeconds,
        response_ms: Option<u32>,
    ) -> Result<()> {
        self.check()?;
        if dir.contains(&hash) {
            self.history.observe(hash, now, response_ms);
        }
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
            routers_kept: MAX_PEERS,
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
        let mut cursor = Cursor::new(MAX_PEERS);
        loop {
            let page = self.shared.store.load_routers(cursor.after, PAGE).await?;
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
                    Ok(page
                        .rows
                        .into_iter()
                        .map(|row| {
                            let hash = row.hash;
                            let record = (row.format_version == 1)
                                .then(|| Verified::parse(row.info.as_bytes().clone(), ms).ok())
                                .flatten()
                                .filter(|v| {
                                    v.hash() == hash
                                        && v.published_ms() / 1000 == row.published_at.0
                                });
                            (hash, record)
                        })
                        .collect::<Vec<_>>())
                })
                .await
                .map_err(|_| Error::Worker)?;
            self.check()?;
            for (hash, record) in result.value {
                if let Some(record) = record {
                    dir.restore(record)?;
                }
                if !dir.contains(&hash) {
                    self.invalid.insert(hash);
                }
            }
            if !more {
                break;
            }
        }
        let mut cursor = Cursor::new(history::LIMIT);
        loop {
            let page = self.shared.store.load_history(cursor.after, PAGE).await?;
            self.check()?;
            cursor.advance(&page, |row| row.hash)?;
            for row in page.rows {
                self.history.restore(row, now);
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
        let mut prune = Prune {
            routers_before: UnixSeconds(0),
            routers_kept: MAX_PEERS,
            history_before: UnixSeconds(0),
            history_kept: history::LIMIT,
        };
        match scope {
            Clear::Routers => {
                self.invalid.clear();
                dir.clear();
                prune.routers_kept = 0;
            }
            Clear::History => {
                self.history = history::History::default();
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

    pub async fn save_due(&mut self, dir: &mut Directory, env: &impl Env) -> Result<()> {
        self.check()?;
        let now = env.now();
        if now.saturating_duration_since(self.last_save) < SAVE_INTERVAL {
            return Ok(());
        }
        let shared = self.shared.clone();
        let _writer = shared.writer.lock().await;
        self.check()?;
        self.last_save = now;
        self.save(dir, wall(env)?).await
    }

    pub async fn shutdown(&mut self, dir: &mut Directory, env: &impl Env) -> Result<()> {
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

    // Called only under the writer gate. Exclusive access keeps newer edits
    // out of the set acknowledged by this particular save.
    async fn save(&mut self, dir: &mut Directory, ms: u64) -> Result<()> {
        dir.expire(ms);
        self.history.expire(UnixSeconds(ms / 1000));
        // Delta rows share router wire bytes with the directory.
        let _charge = self
            .shared
            .budget
            .charge(Class::Control, MAX_PEERS * 192 + history::LIMIT * 192)?;
        let mut delta = dir.changes();
        delta
            .routers_removed
            .extend(self.invalid.iter().filter(|h| !dir.contains(h)));
        self.history.changes(&mut delta);
        if !delta.is_empty() {
            self.shared.store.save(delta).await?;
            self.check()?;
            dir.saved();
            self.history.saved();
            self.invalid.clear();
        }
        Ok(())
    }
}

/// The store contract requires ordered pages. A broken implementation
/// cannot make recovery loop on a repeated cursor or exceed the row cap.
struct Cursor {
    after: Option<RouterHash>,
    remaining: usize,
}

impl Cursor {
    fn new(limit: usize) -> Self {
        Self {
            after: None,
            remaining: limit,
        }
    }

    fn advance<T>(&mut self, page: &Page<T>, hash: impl Fn(&T) -> RouterHash) -> Result<()> {
        let len = page.rows.len();
        if len > PAGE || len > self.remaining || (page.more && (len == 0 || len == self.remaining))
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
