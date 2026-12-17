// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One store per embedded router. Share it between the router and reset
//! actions so queued saves see the same generation. Secret key material
//! never enters SQL arguments or error messages in the clear.

mod directory;
mod identity;
mod settings;
mod sources;
#[cfg(test)]
mod tests;

pub use settings::{Reachability, Settings};
pub use sources::{Bootstrap, Name, Signer, SignerFields, SignerView, Source, SourceKind};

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
    BoxFuture, Delta, HistoryBytes, Identity, IdentityError, Page, Prune, RouterHash,
    RouterInfoBytes, RouterStore, StoredHistory, StoredRouter, UnixSeconds,
};

pub struct SqlRouterStore {
    db: StoreDatastore,
    key: EncryptionKey,
    writer: Mutex<()>,
    generation: AtomicU64,
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid I2P router state")
}

fn storage(_: StateError) -> io::Error {
    // A database error may include SQL values or a rejected URL.
    io::Error::other("I2P router storage failed")
}

fn seconds(time: UnixSeconds) -> io::Result<i64> {
    time.0.try_into().map_err(|_| invalid())
}

fn page_size(limit: usize) -> io::Result<usize> {
    if limit == 0 {
        return Err(invalid());
    }
    Ok(limit.min(64))
}

impl SqlRouterStore {
    pub fn new(datastore: StoreDatastore, key: &EncryptionKey) -> io::Result<Self> {
        if key.is_ephemeral() {
            return Err(io::Error::other(
                "I2P router requires a persistent encryption key",
            ));
        }
        Ok(Self {
            db: datastore,
            key: key.clone(),
            writer: Mutex::new(()),
            generation: AtomicU64::new(0),
        })
    }

    pub async fn reset_identity(&self) -> io::Result<()> {
        let _guard = self.writer.lock().await;
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.durable_identity_write("DELETE FROM i2p_router WHERE router_id = 1", Vec::new())
            .await
    }

    pub async fn clear_routers(&self) -> io::Result<()> {
        self.clear(directory::INFO).await
    }

    pub async fn clear_history(&self) -> io::Result<()> {
        self.clear(directory::HISTORY).await
    }
}

impl RouterStore for SqlRouterStore {
    fn load_identity(&self) -> BoxFuture<'_, Result<Option<Identity>, IdentityError>> {
        Box::pin(self.read_identity())
    }

    fn commit_identity<'a>(&'a self, identity: &'a Identity) -> BoxFuture<'a, io::Result<()>> {
        let generation = self.generation.load(Ordering::Acquire);
        Box::pin(async move {
            let _guard = self.writer.lock().await;
            if generation != self.generation.load(Ordering::Acquire) {
                return Err(io::Error::other("I2P identity was reset"));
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
        let generation = self.generation.load(Ordering::Acquire);
        Box::pin(async move {
            if delta.is_empty() {
                return Ok(());
            }
            let _guard = self.writer.lock().await;
            if generation != self.generation.load(Ordering::Acquire) {
                return Ok(());
            }
            self.save_delta(delta).await
        })
    }

    fn prune(&self, prune: Prune) -> BoxFuture<'_, io::Result<bool>> {
        Box::pin(async move {
            let _guard = self.writer.lock().await;
            if prune.routers_kept == 0 || prune.history_kept == 0 {
                self.generation.fetch_add(1, Ordering::AcqRel);
            }
            self.prune_batch(prune).await
        })
    }
}
