// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Lookups of several reads that are answered as of one moment: a torrent
// whose download ends, or begins again, between two of them is in one half
// of what is looked through, and never in neither.

#[cfg(any(test, feature = "test-support"))]
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(any(test, feature = "test-support"))]
use tokio::sync::oneshot;
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::sql_runtime::SqlTx;

// Has every read of `tx` see what the first does. The first statement of a
// read transaction: SQLite's reads are so without it.
pub(super) async fn one_snapshot_tx(tx: &mut SqlTx<'_>) -> Result<(), StateError> {
    match tx {
        SqlTx::Sqlite(_) => Ok(()),
        SqlTx::Postgres(_) => tx
            .execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ", &[])
            .await
            .map(|_| ()),
    }
}

/// Where a test has something happen between two reads of a lookup, once.
/// Nothing does by default.
#[derive(Clone, Default)]
pub struct BetweenReads {
    #[cfg(any(test, feature = "test-support"))]
    met: Option<Arc<Mutex<Option<Met>>>>,
}

#[cfg(any(test, feature = "test-support"))]
struct Met {
    reached: oneshot::Sender<()>,
    done: oneshot::Receiver<()>,
}

/// The other side of a [`BetweenReads`]: it acts off the lookup's own thread,
/// so a write it makes waits on nothing the lookup holds but its connection.
/// The database is one of several connections.
#[cfg(any(test, feature = "test-support"))]
pub struct Meeting {
    reached: oneshot::Receiver<()>,
    done: oneshot::Sender<()>,
}

#[cfg(any(test, feature = "test-support"))]
impl Meeting {
    /// Runs `act` once the lookup is between its reads, and lets it go on
    /// when that returns or panics. Blocks its thread until then. Whether
    /// the lookup got there: one that ended before did not.
    pub fn act(self, act: impl FnOnce()) -> bool {
        let Self { reached, done } = self;
        if reached.blocking_recv().is_err() {
            return false;
        }
        act();
        let _ = done.send(());
        true
    }
}

impl BetweenReads {
    #[cfg(any(test, feature = "test-support"))]
    pub fn meeting() -> (Self, Meeting) {
        let (tell, reached) = oneshot::channel();
        let (done, wait) = oneshot::channel();
        let met = Met {
            reached: tell,
            done: wait,
        };
        let between = Self {
            met: Some(Arc::new(Mutex::new(Some(met)))),
        };
        (between, Meeting { reached, done })
    }

    pub(super) async fn pass(&self) {
        #[cfg(any(test, feature = "test-support"))]
        {
            let met = self
                .met
                .as_ref()
                .and_then(|met| met.lock().unwrap_or_else(PoisonError::into_inner).take());
            if let Some(Met { reached, done }) = met {
                let _ = reached.send(());
                let _ = done.await;
            }
        }
    }
}
