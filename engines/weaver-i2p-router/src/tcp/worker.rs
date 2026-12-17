// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Two dedicated threads. Jobs retain their memory charge even if the
//! caller drops the result during a route change.

use super::{Budget, Class, Error, Generation, Result, Routed};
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
        self.dispatch(generation, bytes, job, false).await
    }

    /// Address jobs already own a bounded input. Leave the caller pending
    /// without consuming its one-shot state when admission is saturated.
    pub async fn run_wait<T: Send + 'static>(
        &self,
        generation: Generation,
        bytes: usize,
        job: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<Routed<T>> {
        self.dispatch(generation, bytes, job, true).await
    }

    async fn dispatch<T: Send + 'static>(
        &self,
        generation: Generation,
        bytes: usize,
        job: impl FnOnce() -> Result<T> + Send + 'static,
        wait: bool,
    ) -> Result<Routed<T>> {
        let slot = if wait {
            tokio::select! {
                p = self.queues[0].reserve() => p,
                p = self.queues[1].reserve() => p,
            }
            .map_err(|_| Error::Worker)?
        } else {
            self.queues
                .iter()
                .find_map(|q| q.try_reserve().ok())
                .ok_or(Error::Busy)?
        };
        let charge = if wait {
            self.budget.wait(Class::Control, bytes).await?
        } else {
            self.budget.charge(Class::Control, bytes)?
        };
        let (tx, rx) = oneshot::channel();
        slot.send(Box::new(move || {
            let _charge = charge;
            if !tx.is_closed() {
                let _ = tx.send(job().map(|value| Routed { generation, value }));
            }
        }));
        rx.await.map_err(|_| Error::Worker)?
    }
}
