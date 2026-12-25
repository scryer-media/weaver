// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which items this process fetches now, or has the link of. A row that says
// one is being fetched, of one not among them, is of a fetch that was cut
// short: nobody makes it any more.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};

use crate::torrents::snatches::{CrossSeedSnatches, Jitter, Snatch, SnatchKey, SnatchState};
use crate::{Database, StateError};

#[derive(Clone, Default)]
pub(super) struct HeldKeys(Arc<Mutex<HashSet<SnatchKey>>>);

impl HeldKeys {
    fn keys(&self) -> std::sync::MutexGuard<'_, HashSet<SnatchKey>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Holds `key` for as long as what it gives lives; None for one held
    /// already.
    pub(super) fn take(&self, key: SnatchKey) -> Option<Holding> {
        let new = self.keys().insert(key);
        new.then(|| Holding {
            key,
            keys: self.clone(),
        })
    }

    pub(super) fn has(&self, key: &SnatchKey) -> bool {
        self.keys().contains(key)
    }
}

pub(super) struct Holding {
    pub(super) key: SnatchKey,
    keys: HeldKeys,
}

impl Drop for Holding {
    fn drop(&mut self) {
        self.keys.keys().remove(&self.key);
    }
}

/// The row of `key`, which the caller holds and does not fetch yet. One that
/// says it is being fetched is of a fetch cut short: it is one that failed
/// when it began.
pub(super) fn settled(
    db: &Database,
    key: SnatchKey,
    jitter: Jitter,
) -> Result<Option<Snatch>, StateError> {
    match db.snatch(key)? {
        Some(was) if was.state == SnatchState::Fetching => {
            db.fail_snatch(key, was.at, jitter)?;
            db.snatch(key)
        }
        was => Ok(was),
    }
}
