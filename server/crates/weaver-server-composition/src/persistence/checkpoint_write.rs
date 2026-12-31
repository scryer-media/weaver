// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::jobs::graph_checkpoint::JobsGraphCheckpointInternalQueries;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use weaver_server_db::persistence::store_fault::{StoreTask, WorkerFault};

use tokio::sync::{Semaphore, watch};

use crate::jobs::graph_checkpoint::Delta;
use crate::{Database, StateError};
use weaver_server_base::jobs::ids::JobId;

use super::sql_runtime::{
    is_postgres_connection_error, is_postgres_rolled_back_transient, is_transient_sqlite_busy,
};

// A checkpoint has one owner across retry attempts. Resume is a revision,
// so a resume received during an attempt cannot be lost before it waits.
#[derive(Clone, Debug)]
pub struct CheckpointControl(Arc<watch::Sender<(u64, bool)>>);

impl Default for CheckpointControl {
    fn default() -> Self {
        Self(Arc::new(watch::channel((0, false)).0))
    }
}

impl CheckpointControl {
    pub fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn cancelled(&self) -> bool {
        self.0.borrow().1
    }

    pub fn revision(&self) -> u64 {
        self.0.borrow().0
    }

    pub fn cancel(&self) {
        self.0.send_modify(|state| state.1 = true);
    }

    pub fn resume(&self) {
        self.0.send_modify(|state| {
            state.0 = state.0.wrapping_add(1);
            state.1 = false;
        });
    }
}

type BlockedCheckpoint = dyn Fn(u64, &Arc<StateError>) + Send + Sync;

// The writer takes a coalesced delta only when its ordered command starts.
// After that it keeps this immutable payload until commit or cancellation.
// Only save_graph_checkpoint is replayed; arbitrary Write closures are not.
pub struct CheckpointWrite {
    pub delta: Option<Arc<Delta>>,
    pub control: CheckpointControl,
    pub blocked: Box<BlockedCheckpoint>,
    pub finished: Box<dyn FnOnce(Result<(), Arc<StateError>>) + Send>,
}

impl CheckpointWrite {
    pub(crate) async fn run(
        self,
        job_id: JobId,
        db: &Database,
        shutdown: watch::Receiver<bool>,
        permits: &Arc<Semaphore>,
        // Told after each attempt whether it failed in a way that passes, so
        // the checkpoint waits to retry.
        retrying: impl Fn(bool),
    ) -> Result<bool, Arc<StateError>> {
        let delta = self.delta;
        let result = replay(
            &self.control,
            shutdown,
            || {
                let db = db.clone();
                let delta = delta.clone();
                let permits = Arc::clone(permits);
                let control = self.control.clone();
                async move {
                    let Some(delta) = delta else { return Ok(()) };
                    // The ordered lane stays owned across retries, while the
                    // SQL execution slot belongs only to this attempt.
                    let _permit = permits
                        .acquire_owned()
                        .await
                        .map_err(|error| StateError::from(WorkerFault::CheckpointStopped(error)))?;
                    if control.cancelled() {
                        return Ok(());
                    }
                    #[cfg(test)]
                    if db
                        .checkpoints_rolled_back
                        .load(std::sync::atomic::Ordering::Acquire)
                    {
                        return Err(StateError::Database(
                            weaver_server_db::persistence::StoreFault::Injected {
                                cause: weaver_server_db::persistence::SqlCause::RolledBack,
                                words: "rolled back",
                            },
                        ));
                    }
                    tokio::task::spawn_blocking(move || db.save_graph_checkpoint(job_id, delta))
                        .await
                        .map_err(|error| {
                            StateError::task_ended(StoreTask::CheckpointWrite, error)
                        })?
                }
            },
            |revision, error| (self.blocked)(revision, error),
            retrying,
        )
        .await;
        let reported = result.clone();
        (self.finished)(match result {
            Ok(true) => Ok(()),
            Ok(false) => Err(Arc::new(StateError::from(WorkerFault::CheckpointCancelled))),
            Err(error) => Err(error),
        });
        reported
    }
}

fn retryable(error: &StateError) -> bool {
    is_transient_sqlite_busy(error)
        || is_postgres_rolled_back_transient(error)
        // Replaying this particular transaction is idempotent even when
        // a connection failed after an unknown commit outcome.
        || is_postgres_connection_error(error)
}

fn next_backoff(delay: Duration) -> Duration {
    delay.saturating_mul(2).min(Duration::from_secs(30))
}

#[cfg(test)]
mod tests;

async fn replay<F, Fut>(
    control: &CheckpointControl,
    mut shutdown: watch::Receiver<bool>,
    mut write: F,
    blocked: impl Fn(u64, &Arc<StateError>),
    retrying: impl Fn(bool),
) -> Result<bool, Arc<StateError>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<(), StateError>>,
{
    let mut requests = control.0.subscribe();
    let mut delay = Duration::from_millis(250);
    loop {
        let (revision, cancelled) = *requests.borrow_and_update();
        if cancelled {
            return Ok(false);
        }
        // A blocking database call retains ownership until it returns.
        let result = write().await;
        // Retrying from a failure that passes until the next attempt ends.
        retrying(result.as_ref().is_err_and(retryable));
        if control.cancelled() {
            return result.map(|()| false).map_err(Arc::new);
        }
        let error = match result {
            Ok(()) => return Ok(true),
            Err(error) => Arc::new(error),
        };
        if *shutdown.borrow() {
            control.cancel();
            return Err(error);
        }
        let transient = retryable(&error);
        tracing::warn!(%error, retryable = transient, retry_delay_ms = delay.as_millis(), "graph checkpoint commit failed");
        if !transient {
            blocked(revision, &error);
        }
        let retry_at = tokio::time::Instant::now() + delay;
        loop {
            let (resumed, cancelled) = *requests.borrow_and_update();
            if cancelled || *shutdown.borrow() {
                control.cancel();
                return Err(error);
            }
            if resumed != revision {
                delay = Duration::from_millis(250);
                break;
            }
            tokio::select! {
                _ = tokio::time::sleep_until(retry_at), if transient => {
                    delay = next_backoff(delay);
                    break;
                }
                changed = requests.changed() => {
                    if changed.is_err() { return Err(error); }
                }
                changed = shutdown.changed() => {
                    if changed.is_err() {
                        control.cancel();
                        return Err(error);
                    }
                }
            }
        }
    }
}
