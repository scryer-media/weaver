// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One store per embedded router. Share it between the router and reset
//! actions so queued saves see the same generation. Secret key material
//! never enters SQL arguments or error messages in the clear.

mod directory;
mod identity;
pub mod name_storage;
mod settings;
mod sources;
#[cfg(test)]
mod tests;

pub use settings::{Automatic, Reachability, Settings};
pub use sources::{
    Bootstrap, CheckedName, ListChange, ListNameChange, Name, NameOrigin, NameRefusal, NameTarget,
    Signer, SignerFields, SignerView, Source, SourceKind, canonical,
};

use super::{
    StateError,
    encryption::EncryptionKey,
    sql_runtime::{SqlArg as Arg, SqlResult, SqlRow, SqlRuntime as Sql, SqlTx, StoreDatastore},
};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::Mutex;
use weaver_i2p_router::{
    BoxFuture, Delta, HISTORY_CHECKPOINT_BATCH, HistoryBytes, Identity, IdentityError, Page, Prune,
    RouterHash, RouterInfoBytes, RouterStore, StoredHistory, StoredRouter, UnixSeconds,
};

pub struct SqlRouterStore {
    db: StoreDatastore,
    key: Arc<EncryptionKey>,
    writer: Arc<Writer>,
    bound_generation: Option<u64>,
}

#[derive(Default)]
struct Writer {
    gate: Mutex<()>,
    generation: AtomicU64,
    // An in-run directory clear cancels queued deltas without retiring the router.
    revision: AtomicU64,
}

/// Why the router store failed, by cause. The router's port takes an I/O
/// error: this rides inside one, so no cause travels as text. What it says
/// names no SQL value, URL or key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StoreFault {
    /// The identity was reset after this view of the store was made.
    #[error("the I2P identity was reset")]
    Reset,
    /// The instance has no persistent key: none, or one that lives only for
    /// this run.
    #[error("the I2P router needs a persistent instance key")]
    EphemeralKey,
    /// A value to save, or a saved row, is not valid router state.
    #[error("the I2P router state is invalid")]
    Invalid,
    /// The database did not answer or refused the statement.
    #[error("the I2P router storage is unavailable")]
    Unavailable,
    /// The identity's keys could not be sealed with the instance key.
    #[error("the I2P identity could not be sealed")]
    Seal,
}

impl StoreFault {
    /// The fault an I/O error from this store carries, if any.
    pub fn of(error: &io::Error) -> Option<Self> {
        error.get_ref()?.downcast_ref::<Self>().copied()
    }

    fn kind(self) -> io::ErrorKind {
        match self {
            Self::Invalid => io::ErrorKind::InvalidData,
            Self::Reset | Self::EphemeralKey | Self::Unavailable | Self::Seal => {
                io::ErrorKind::Other
            }
        }
    }
}

impl From<StoreFault> for io::Error {
    fn from(fault: StoreFault) -> Self {
        io::Error::new(fault.kind(), fault)
    }
}

fn invalid() -> io::Error {
    StoreFault::Invalid.into()
}

// A database error may include SQL values or a rejected URL: none of it is
// kept.
fn unavailable(_: StateError) -> StoreFault {
    StoreFault::Unavailable
}

fn storage(error: StateError) -> io::Error {
    unavailable(error).into()
}

fn seconds(time: UnixSeconds) -> io::Result<i64> {
    time.0.try_into().map_err(|_| invalid())
}

fn page_size(limit: usize) -> io::Result<usize> {
    bounded_page_size(limit, 64)
}

fn bounded_page_size(limit: usize, maximum: usize) -> io::Result<usize> {
    if limit == 0 {
        return Err(invalid());
    }
    Ok(limit.min(maximum))
}

impl SqlRouterStore {
    pub fn new(datastore: StoreDatastore, key: &EncryptionKey) -> Result<Self, StoreFault> {
        if key.is_ephemeral() {
            return Err(StoreFault::EphemeralKey);
        }
        Ok(Self {
            db: datastore,
            key: Arc::new(key.clone()),
            writer: Arc::new(Writer::default()),
            bound_generation: None,
        })
    }

    /// Bind once at router startup. A stopped router may create its final
    /// checkpoint future after a reset has already completed.
    pub fn for_generation(&self) -> Arc<dyn RouterStore> {
        Arc::new(Self {
            db: self.db.clone(),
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

    pub async fn reset_identity(&self) -> Result<(), StoreFault> {
        let _guard = self.writer.gate.lock().await;
        self.writer.generation.fetch_add(1, Ordering::AcqRel);
        self.durable_identity_write("DELETE FROM i2p_router WHERE router_id = 1", Vec::new())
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
            let _guard = self.writer.gate.lock().await;
            if !self.current(generation) {
                return Err(io::Error::from(StoreFault::Reset).into());
            }
            self.read_identity().await
        })
    }

    fn commit_identity<'a>(&'a self, identity: &'a Identity) -> BoxFuture<'a, io::Result<()>> {
        let generation = self.generation();
        Box::pin(async move {
            let _guard = self.writer.gate.lock().await;
            if !self.current(generation) {
                return Err(StoreFault::Reset.into());
            }
            self.write_identity(identity).await
        })
    }

    fn load_routers(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, io::Result<Page<StoredRouter>>> {
        Box::pin(self.read_routers(after, limit))
    }

    fn load_router(&self, hash: RouterHash) -> BoxFuture<'_, io::Result<Option<StoredRouter>>> {
        Box::pin(self.read_router(hash))
    }

    fn load_history(
        &self,
        after: Option<RouterHash>,
        limit: usize,
    ) -> BoxFuture<'_, io::Result<Page<StoredHistory>>> {
        Box::pin(self.read_history(after, limit))
    }

    fn save(&self, delta: Delta) -> BoxFuture<'_, io::Result<()>> {
        // Capture before polling: even a future queued behind a reset
        // must not reintroduce the state that was just cleared.
        let generation = self.generation();
        let revision = self.writer.revision.load(Ordering::Acquire);
        Box::pin(async move {
            if delta.is_empty() {
                return Ok(());
            }
            let _guard = self.writer.gate.lock().await;
            if !self.current(generation) || revision != self.writer.revision.load(Ordering::Acquire)
            {
                return Ok(());
            }
            self.save_delta::<HISTORY_CHECKPOINT_BATCH>(delta).await
        })
    }

    fn prune(&self, prune: Prune) -> BoxFuture<'_, io::Result<bool>> {
        let generation = self.generation();
        Box::pin(async move {
            let _guard = self.writer.gate.lock().await;
            if !self.current(generation) {
                return Ok(false);
            }
            if prune.routers_kept == 0 || prune.history_kept == 0 {
                self.writer.revision.fetch_add(1, Ordering::AcqRel);
            }
            self.prune_batch(prune).await
        })
    }
}
