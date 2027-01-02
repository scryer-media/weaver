// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Where runs wait their turn: a few at once, a bounded number behind them,
// and one signal that ends them all.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

/// How many runs there may be at once.
pub(crate) const MAX_RUNNING: usize = 4;
/// How many more may wait for a place.
pub(crate) const MAX_WAITING: usize = 64;
/// The most runs taken on at once.
pub(crate) const MAX_TAKEN: u32 = (MAX_RUNNING + MAX_WAITING) as u32;

/// Whether a run was taken on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Taken {
    Accepted,
    /// As many wait as may.
    Full,
    Stopped,
}

pub(crate) struct Places {
    free: Arc<Semaphore>,
    waiting: Arc<AtomicUsize>,
    tasks: Mutex<JoinSet<()>>,
    stop: watch::Sender<bool>,
}

impl Default for Places {
    fn default() -> Self {
        Self {
            free: Arc::new(Semaphore::new(MAX_RUNNING)),
            waiting: Arc::default(),
            tasks: Mutex::default(),
            stop: watch::channel(false).0,
        }
    }
}

impl Places {
    // Held over each decision to take a run on, so none is taken on once the
    // stop has gathered them.
    fn tasks(&self) -> MutexGuard<'_, JoinSet<()>> {
        self.tasks.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes a run on, to start once it has a place, and does not wait for
    /// it. `run` is handed the signal that asks it to end.
    pub(crate) fn take<F>(
        &self,
        run: impl FnOnce(watch::Receiver<bool>) -> F + Send + 'static,
    ) -> Taken
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let mut tasks = self.tasks();
        while let Some(ended) = tasks.try_join_next() {
            if let Err(error) = ended {
                tracing::error!(%error, "a rule's script run did not finish");
            }
        }
        if *self.stop.borrow() {
            return Taken::Stopped;
        }
        let mut stopped = self.stop.subscribe();
        if let Ok(place) = Arc::clone(&self.free).try_acquire_owned() {
            tasks.spawn(async move {
                run(stopped).await;
                drop(place);
            });
            return Taken::Accepted;
        }
        if self.waiting.load(Ordering::SeqCst) >= MAX_WAITING {
            return Taken::Full;
        }
        self.waiting.fetch_add(1, Ordering::SeqCst);
        let (free, waiting) = (Arc::clone(&self.free), Arc::clone(&self.waiting));
        tasks.spawn(async move {
            let place = tokio::select! {
                biased;
                _ = stopped.wait_for(|stop| *stop) => None,
                // Never closed.
                place = free.acquire_owned() => place.ok(),
            };
            waiting.fetch_sub(1, Ordering::SeqCst);
            if let Some(place) = place {
                run(stopped).await;
                drop(place);
            }
        });
        Taken::Accepted
    }

    /// Asks every run to end, drops those that wait, and waits until all are
    /// done. Nothing is taken on after it.
    pub(crate) async fn stop(&self) {
        let mut tasks = {
            let mut tasks = self.tasks();
            self.stop.send_replace(true);
            std::mem::take(&mut *tasks)
        };
        while let Some(ended) = tasks.join_next().await {
            if let Err(error) = ended {
                tracing::error!(%error, "a rule's script run did not finish");
            }
        }
    }
}
