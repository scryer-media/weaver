// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One pool per router. Queued and executing work share admission across
//! transports, address sessions, bootstrap and directory verification.

use crate::{
    Generation, Routed,
    budget::{Budget, Charge, Class},
};
#[cfg(test)]
use std::sync::mpsc;
use std::{
    collections::VecDeque,
    sync::{Arc, Condvar, Mutex},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

pub(crate) const DEFAULT_THREADS: u8 = 2;
pub(crate) const MAX_THREADS: u8 = 8;
const BACKLOG: usize = 16;
const MAX_IN_FLIGHT: usize = BACKLOG + MAX_THREADS as usize;
/// The most Control bytes one establishment step charges for its worker
/// job (an SSU2 step; NTCP2 takes 8 KiB, a tunnel build 16 KiB).
pub(crate) const STEP_BYTES: usize = 32 * 1024;
/// What the worker jobs that may run at once can charge for establishment
/// steps: a new handshake leaves this much of the Control class free, so a
/// handshake already begun finds the bytes for its next step.
pub(crate) const STEPS_BYTES: usize = MAX_IN_FLIGHT * STEP_BYTES;
type Job = Box<dyn FnOnce() + Send>;
type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("router worker admission limit reached")]
    Busy,
    #[error("router worker unavailable")]
    Closed,
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
}

/// A worker waits on the queue itself. Serializing blocking receives with
/// another mutex wakes the second worker just to let it go back to sleep.
#[derive(Default)]
struct Queue {
    state: Mutex<State>,
    ready: Condvar,
}

struct State {
    jobs: VecDeque<Job>,
    closed: bool,
}

impl Default for State {
    fn default() -> Self {
        Self {
            jobs: VecDeque::with_capacity(MAX_IN_FLIGHT),
            closed: false,
        }
    }
}

impl Queue {
    fn push(&self, job: Job) {
        let mut state = self.state.lock().unwrap();
        debug_assert!(state.jobs.len() < MAX_IN_FLIGHT);
        state.jobs.push_back(job);
        drop(state);
        self.ready.notify_one();
    }

    fn next(&self) -> Option<Job> {
        let mut state = self.state.lock().unwrap();
        loop {
            if let Some(job) = state.jobs.pop_front() {
                return Some(job);
            }
            if state.closed {
                return None;
            }
            state = self.ready.wait(state).unwrap();
        }
    }
}

pub struct Workers {
    queue: Arc<Queue>,
    admission: Arc<Semaphore>,
    budget: Budget,
}

impl Drop for Workers {
    fn drop(&mut self) {
        self.queue.state.lock().unwrap().closed = true;
        self.queue.ready.notify_all();
    }
}

impl Workers {
    pub fn new(budget: Budget) -> std::io::Result<Self> {
        Self::with_threads(budget, DEFAULT_THREADS)
    }

    pub(crate) fn with_threads(budget: Budget, threads: u8) -> std::io::Result<Self> {
        if !(1..=MAX_THREADS).contains(&threads) {
            return Err(std::io::ErrorKind::InvalidInput.into());
        }
        // Construct first so a partial spawn failure also releases sleepers.
        let workers = Self {
            queue: Arc::default(),
            admission: Arc::new(Semaphore::new(BACKLOG + usize::from(threads))),
            budget,
        };
        for _ in 0..threads {
            let queue = workers.queue.clone();
            std::thread::Builder::new()
                .name("i2p-verify".into())
                .spawn(move || {
                    while let Some(job) = queue.next() {
                        // A panicking job closes its own response channel.
                        // Keep the pool available to unrelated links.
                        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                    }
                })?;
        }
        Ok(workers)
    }

    pub async fn run<T: Send + 'static>(
        &self,
        generation: Generation,
        bytes: usize,
        job: impl FnOnce() -> T + Send + 'static,
    ) -> Result<Routed<T>> {
        let slot = self
            .admission
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Busy)?;
        let charge = self.budget.charge(Class::Control, bytes)?;
        self.dispatch(slot, generation, charge, job).await
    }

    /// Address jobs already own a bounded input. Leave the caller pending
    /// without consuming its one-shot state when admission is saturated.
    pub async fn run_wait<T: Send + 'static>(
        &self,
        generation: Generation,
        bytes: usize,
        job: impl FnOnce() -> T + Send + 'static,
    ) -> Result<Routed<T>> {
        // A job waiting for scratch must not occupy a queue slot
        // needed by a reseed that already has its scratch reservation.
        let charge = self.budget.worker_scratch(bytes).await?;
        self.run_reserved(generation, charge, job).await
    }

    pub(crate) async fn run_reserved<T: Send + 'static>(
        &self,
        generation: Generation,
        charge: Charge,
        job: impl FnOnce() -> T + Send + 'static,
    ) -> Result<Routed<T>> {
        let slot = self
            .admission
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::Closed)?;
        self.dispatch(slot, generation, charge, job).await
    }

    async fn dispatch<T: Send + 'static>(
        &self,
        slot: OwnedSemaphorePermit,
        generation: Generation,
        charge: Charge,
        job: impl FnOnce() -> T + Send + 'static,
    ) -> Result<Routed<T>> {
        let (tx, rx) = oneshot::channel();
        // A permit guarantees room. Keep it and the scratch charge in the
        // job even if its caller is cancelled during a route change.
        self.queue.push(Box::new(move || {
            if !tx.is_closed() {
                let value = job();
                drop(charge);
                drop(slot);
                let _ = tx.send(Routed { generation, value });
            }
        }));
        rx.await.map_err(|_| Error::Closed)
    }
}

#[cfg(test)]
mod tests;
