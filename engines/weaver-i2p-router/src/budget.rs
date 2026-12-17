// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Independent pools. A permit follows an allocation across cancellation
//! and background verification until the last owner drops it.

use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum Class {
    Control,
    Links,
    Streams,
    Sessions,
    Reassembly,
    Directory,
    Relay,
}

const SHARES: [usize; 7] = [10, 25, 30, 10, 5, 10, 10];

#[derive(Clone)]
pub struct Budget {
    pools: [Arc<Semaphore>; 7],
    limits: [usize; 7],
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("invalid router memory limit")]
    InvalidLimit,
    #[error("router memory exhausted in {0:?}")]
    Exhausted(Class),
}

#[must_use]
pub struct Charge {
    _permit: OwnedSemaphorePermit,
}

impl Budget {
    pub fn new(mib: u32) -> Result<Self, Error> {
        if !(64..=4096).contains(&mib) {
            return Err(Error::InvalidLimit);
        }
        let limits = SHARES.map(|pct| (u64::from(mib) * 1024 * 1024 * pct as u64 / 100) as usize);
        if limits.iter().any(|&n| n > Semaphore::MAX_PERMITS) {
            return Err(Error::InvalidLimit);
        }
        Ok(Self {
            pools: limits.map(|n| Arc::new(Semaphore::new(n))),
            limits,
        })
    }

    pub fn used(&self, class: Class) -> usize {
        self.limits[class as usize] - self.pools[class as usize].available_permits()
    }

    pub fn limit(&self, class: Class) -> usize {
        self.limits[class as usize]
    }

    pub fn charge(&self, class: Class, bytes: usize) -> Result<Charge, Error> {
        let count = u32::try_from(bytes).map_err(|_| Error::Exhausted(class))?;
        self.pools[class as usize]
            .clone()
            .try_acquire_many_owned(count)
            .map(|p| Charge { _permit: p })
            .map_err(|_| Error::Exhausted(class))
    }

    pub async fn wait(&self, class: Class, bytes: usize) -> Result<Charge, Error> {
        if bytes > self.limit(class) {
            return Err(Error::Exhausted(class));
        }
        self.pools[class as usize]
            .clone()
            .acquire_many_owned(bytes as u32)
            .await
            .map(|p| Charge { _permit: p })
            .map_err(|_| Error::Exhausted(class))
    }
}
