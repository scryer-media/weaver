// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Two dedicated threads. Jobs retain their memory charge even if the
//! caller drops the result during a route change.

use super::{Budget, Charge, Class, Error, Generation, Result, Routed};
use tokio::sync::{
    mpsc::{self, Sender},
    oneshot,
};

type Job = Box<dyn FnOnce() + Send>;

pub struct Workers {
    queues: [Sender<Job>; 2],
    budget: Budget,
}

impl Workers {
    pub fn new(budget: Budget) -> Result<Self> {
        fn start() -> Result<Sender<Job>> {
            let (tx, mut rx) = mpsc::channel::<Job>(8);
            std::thread::Builder::new()
                .name("i2p-verify".into())
                .spawn(move || {
                    while let Some(job) = rx.blocking_recv() {
                        job();
                    }
                })?;
            Ok(tx)
        }
        Ok(Self {
            queues: [start()?, start()?],
            budget,
        })
    }

    pub async fn run<T: Send + 'static>(
        &self,
        generation: Generation,
        bytes: usize,
        job: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<Routed<T>> {
        let slot = self
            .queues
            .iter()
            .find_map(|q| q.try_reserve().ok())
            .ok_or(Error::Busy)?;
        let charge = self.budget.charge(Class::Control, bytes)?;
        Self::dispatch(slot, generation, charge, job).await
    }

    /// Address jobs already own a bounded input. Leave the caller pending
    /// without consuming its one-shot state when admission is saturated.
    pub async fn run_wait<T: Send + 'static>(
        &self,
        generation: Generation,
        bytes: usize,
        job: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<Routed<T>> {
        // A job waiting for general memory must not occupy a queue slot
        // needed by a reseed that already has its scratch reservation.
        let charge = self.budget.wait(Class::Control, bytes).await?;
        self.run_reserved(generation, charge, job).await
    }

    pub(crate) async fn run_reserved<T: Send + 'static>(
        &self,
        generation: Generation,
        charge: Charge,
        job: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<Routed<T>> {
        let slot = tokio::select! {
            p = self.queues[0].reserve() => p,
            p = self.queues[1].reserve() => p,
        }
        .map_err(|_| Error::Worker)?;
        Self::dispatch(slot, generation, charge, job).await
    }

    async fn dispatch<T: Send + 'static>(
        slot: mpsc::Permit<'_, Job>,
        generation: Generation,
        charge: Charge,
        job: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<Routed<T>> {
        let (tx, rx) = oneshot::channel();
        slot.send(Box::new(move || {
            if !tx.is_closed() {
                let result = job();
                // The next source can reuse this scratch as soon as it
                // observes completion, even on a different runtime thread.
                drop(charge);
                let _ = tx.send(result.map(|value| Routed { generation, value }));
            }
        }));
        rx.await.map_err(|_| Error::Worker)?
    }
}
