// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Two dedicated threads. Jobs retain their memory charge even if the
//! caller drops the result during a route change.

use super::{Budget, Class, Error, Generation, Result, Routed};
use std::sync::mpsc::{SyncSender, TrySendError, sync_channel};
use tokio::sync::oneshot;

type Job = Box<dyn FnOnce() + Send>;

pub(super) struct Workers {
    queues: [SyncSender<Job>; 2],
    budget: Budget,
}

impl Workers {
    pub fn new(budget: Budget) -> Result<Self> {
        fn start() -> Result<SyncSender<Job>> {
            let (tx, rx) = sync_channel::<Job>(8);
            std::thread::Builder::new()
                .name("i2p-verify".into())
                .spawn(move || {
                    for job in rx {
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
        let charge = self.budget.charge(Class::Control, bytes)?;
        let (tx, rx) = oneshot::channel();
        let mut work: Job = Box::new(move || {
            let _charge = charge;
            if !tx.is_closed() {
                let _ = tx.send(job().map(|value| Routed { generation, value }));
            }
        });
        for queue in &self.queues {
            match queue.try_send(work) {
                Ok(()) => return rx.await.map_err(|_| Error::Worker)?,
                Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => work = job,
            }
        }
        Err(Error::Busy)
    }
}
