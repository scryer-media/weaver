// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One store per embedded router. Share it between the router and reset
//! actions so queued saves see the same generation. Secret key material
//! never enters SQL arguments or error messages in the clear.

mod browsing;
mod directory;
mod identity;
mod lane;
pub mod name_storage;
mod settings;
mod sources;
mod starter_list;
#[cfg(test)]
mod tests;

pub use browsing::{
    BOOK_B32_LEN, BROWSING_PORT, BookEntry, BookRelease, BookSite, BookSites, BrowsingBind,
    BrowsingLogin, BrowsingSettings, BrowsingStore, MAX_BOOK_NAMES, MAX_BOOK_PAGE,
    MAX_SITE_FAVORITES, MAX_SITE_ICON_BYTES, MAX_SITE_ICONS, MAX_SITE_SCRIPTS, SaveIcon,
    SetFavorite, SiteIcon, SiteIconKind, SiteScripts, SiteScriptsChoice, SiteSource,
};
pub use settings::{
    Automatic, Reachability, Settings, confirm_first_enable, first_enable_confirmed,
};
pub use sources::{
    Bootstrap, CheckedName, ListChange, Name, NameOrigin, NameRefusal, NameTarget, Signer, Source,
    SourceKind, canonical,
};
pub use starter_list::{ListSettings, MAX_BUNDLE_BYTES, MAX_LIST_BYTES, StoredSignedList};
pub use weaver_i2p_router::{StoreFault, UnixSeconds};

use super::{
    StateError,
    connection::Database,
    encryption::EncryptionKey,
    sql_runtime::{SqlArg as Arg, SqlResult, SqlRow, SqlRuntime as Sql, SqlTx, StoreDatastore},
};
use lane::Lane;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::Mutex;
use weaver_i2p_router::{
    BoxFuture, Delta, HistoryBytes, Identity, IdentityError, Page, Prune, RouterHash,
    RouterInfoBytes, RouterStore, StoredHistory, StoredRouter,
};

pub struct SqlRouterStore {
    sql: Lane,
    key: Arc<EncryptionKey>,
    writer: Arc<Writer>,
    bound_generation: Option<u64>,
}

#[derive(Default)]
struct Writer {
    gate: Arc<Mutex<()>>,
    generation: AtomicU64,
    // An in-run directory clear cancels queued deltas without retiring the router.
    revision: AtomicU64,
}

fn invalid() -> StoreFault {
    StoreFault::Invalid
}

// A database error may include SQL values or a rejected URL: none of it is
// kept.
fn unavailable(_: StateError) -> StoreFault {
    StoreFault::Unavailable
}

/// Why an I2P list, name or settings call failed, by cause. A database error
/// may include SQL values or a rejected URL: none of it is kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum I2pFault {
    /// The input, or a stored value, is not one this build takes.
    #[error("I2P input refused")]
    Refused,
    /// The write would hold more names than the table allows.
    #[error("I2P name table full")]
    NamesFull,
    /// The write would keep more removed names than the table allows.
    #[error("I2P removed names full")]
    RemovedFull,
    /// The database did not answer; a write may have committed.
    #[error("I2P storage unavailable")]
    Storage,
    /// The blocking step that checks or encodes the input did not finish.
    #[error("I2P input check interrupted")]
    Interrupted,
}

impl I2pFault {
    /// Whether the call failed before anything was written: a refusal. A
    /// storage fault can follow a durable commit.
    pub fn wrote_nothing(self) -> bool {
        match self {
            Self::Refused | Self::NamesFull | Self::RemovedFull => true,
            Self::Storage | Self::Interrupted => false,
        }
    }
}

impl From<I2pFault> for StateError {
    fn from(fault: I2pFault) -> Self {
        Self::I2p(fault)
    }
}

/// What the I2P list, name and settings calls answer.
pub type I2pResult<T> = Result<T, I2pFault>;

fn refused() -> I2pFault {
    I2pFault::Refused
}

fn storage(_: StateError) -> I2pFault {
    I2pFault::Storage
}

// The cause a transaction carried out, or storage for any other fault.
fn fault_of(error: StateError) -> I2pFault {
    match error {
        StateError::I2p(fault) => fault,
        StateError::Io(_)
        | StateError::Database(_)
        | StateError::OutOfSpace(_)
        | StateError::Conflict(_)
        | StateError::Refused(_)
        | StateError::Network(_)
        | StateError::Torrent(_)
        | StateError::TorrentRow(_)
        | StateError::ApiKey(_)
        | StateError::Server(_)
        | StateError::Schedule(_)
        | StateError::Confirmation(_)
        | StateError::Routing(_)
        | StateError::Vpn(_)
        | StateError::Share(_)
        | StateError::Setting(_)
        | StateError::Seal(_)
        | StateError::FeedVerdict(_)
        | StateError::Script(_)
        | StateError::TaskEnded(_)
        | StateError::NoRandomBytes(_) => I2pFault::Storage,
    }
}

fn flag(row: &SqlRow, column: &str) -> I2pResult<bool> {
    match row.i32(column).map_err(storage)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(refused()),
    }
}

fn seconds(time: UnixSeconds) -> Result<i64, StoreFault> {
    time.0.try_into().map_err(|_| invalid())
}

fn page_size(limit: usize) -> Result<usize, I2pFault> {
    bounded_page_size(limit, 64).map_err(|_| refused())
}

fn bounded_page_size(limit: usize, maximum: usize) -> Result<usize, StoreFault> {
    if limit == 0 {
        return Err(invalid());
    }
    Ok(limit.min(maximum))
}

impl SqlRouterStore {
    /// For code that is on the database runtime already.
    pub fn new(datastore: StoreDatastore, key: &EncryptionKey) -> Result<Self, StoreFault> {
        Self::on(Lane::here(datastore), key)
    }

    /// For every other: the statements run on the database runtime.
    pub fn dispatched(db: &Database, key: &EncryptionKey) -> Result<Self, StoreFault> {
        Self::on(Lane::dispatched(db), key)
    }

    fn on(sql: Lane, key: &EncryptionKey) -> Result<Self, StoreFault> {
        if key.is_ephemeral() {
            return Err(StoreFault::EphemeralKey);
        }
        Ok(Self {
            sql,
            key: Arc::new(key.clone()),
            writer: Arc::new(Writer::default()),
            bound_generation: None,
        })
    }

    /// Bind once at router startup. A stopped router may create its final
    /// checkpoint future after a reset has already completed.
    pub fn for_generation(&self) -> Arc<dyn RouterStore> {
        Arc::new(Self {
            sql: self.sql.clone(),
            key: self.key.clone(),
            writer: self.writer.clone(),
            bound_generation: Some(self.generation()),
        })
    }

    fn generation(&self) -> u64 {
        self.bound_generation
            .unwrap_or_else(|| self.writer.generation.load(Ordering::Acquire))
    }

    fn current(&self, generation: u64) -> bool {
        generation == self.writer.generation.load(Ordering::Acquire)
    }

    // The lane of what is done under the writer gate, once it is free.
    async fn gated(&self) -> Lane {
        self.sql
            .holding(self.writer.gate.clone().lock_owned().await)
    }

    pub async fn reset_identity(&self) -> Result<(), StoreFault> {
        let sql = self.gated().await;
        self.writer.generation.fetch_add(1, Ordering::AcqRel);
        self.durable_identity_write(
            &sql,
            "DELETE FROM i2p_router WHERE router_id = 1",
            Vec::new(),
        )
        .await
    }

    pub async fn clear_routers(&self) -> Result<(), StoreFault> {
        self.clear(directory::INFO).await
    }

    pub async fn clear_history(&self) -> Result<(), StoreFault> {
        self.clear(directory::HISTORY).await
    }
}

impl RouterStore for SqlRouterStore {
    fn load_identity(&self) -> BoxFuture<'_, Result<Option<Identity>, IdentityError>> {
        let generation = self.generation();
        Box::pin(async move {
            // A view created during reset must wait for the durable delete.
            let sql = self.gated().await;
            if !self.current(generation) {
                return Err(StoreFault::Reset.into());
            }
            self.read_identity(&sql).await
        })
    }

    fn commit_identity<'a>(
        &'a self,
        identity: &'a Identity,
    ) -> BoxFuture<'a, Result<(), StoreFault>> {
        let generation = self.generation();
        Box::pin(async move {
            let sql = self.gated().await;
            if !self.current(generation) {
                return Err(StoreFault::Reset);
            }
            self.write_identity(&sql, identity).await
        })
    }

    fn load_routers(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, Result<Page<StoredRouter>, StoreFault>> {
        Box::pin(self.read_routers(after, limit))
    }

    fn load_router(
        &self,
        hash: RouterHash,
    ) -> BoxFuture<'_, Result<Option<StoredRouter>, StoreFault>> {
        Box::pin(self.read_router(hash))
    }

    fn load_history(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, Result<Page<StoredHistory>, StoreFault>> {
        Box::pin(self.read_history(after, limit))
    }

    fn save(&self, delta: Delta) -> BoxFuture<'_, Result<(), StoreFault>> {
        // Capture before polling: even a future queued behind a reset
        // must not reintroduce the state that was just cleared.
        let generation = self.generation();
        let revision = self.writer.revision.load(Ordering::Acquire);
        Box::pin(async move {
            if delta.is_empty() {
                return Ok(());
            }
            let sql = self.gated().await;
            if !self.current(generation) || revision != self.writer.revision.load(Ordering::Acquire)
            {
                return Ok(());
            }
            self.save_delta(&sql, delta).await
        })
    }

    fn prune(&self, prune: Prune) -> BoxFuture<'_, Result<bool, StoreFault>> {
        let generation = self.generation();
        Box::pin(async move {
            let sql = self.gated().await;
            if !self.current(generation) {
                return Ok(false);
            }
            if prune.routers_kept == 0 || prune.history_kept == 0 {
                self.writer.revision.fetch_add(1, Ordering::AcqRel);
            }
            self.prune_batch(&sql, prune).await
        })
    }
}
