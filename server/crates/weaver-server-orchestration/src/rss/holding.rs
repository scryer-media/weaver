// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Which items this process fetches now, or has the link of. A row that says
// one is being fetched, of one not among them, is of a fetch that was cut
// short: nobody makes it any more.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};

use crate::jobs::JobId;
use crate::post_processing::facts::CrossSeedFailedFacts;
use crate::post_processing::hooks::cross_seed_failed;
use crate::torrents::model::CrossSeedSourceKind;
use crate::torrents::snatches::{
    CrossSeedSnatches, InfoHashes, Jitter, Snatch, SnatchDecision, SnatchKey, SnatchState,
};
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

/// Writes what came of the item of `key`, and tells of it once it is written.
pub(super) fn decided(
    db: &Database,
    key: SnatchKey,
    decision: SnatchDecision,
    hashes: Option<InfoHashes>,
    source: Option<(CrossSeedSourceKind, JobId)>,
) -> Result<(), StateError> {
    db.decide_snatch(key, decision, hashes)?;
    tell(db, key, decision, hashes, source);
    Ok(())
}

/// Tells whoever is told of a cross-seed that failed what was decided of the
/// item of `key`, when that is that it did.
pub(super) fn tell(
    db: &Database,
    key: SnatchKey,
    decision: SnatchDecision,
    hashes: Option<InfoHashes>,
    source: Option<(CrossSeedSourceKind, JobId)>,
) {
    let Some(outcome) = decision.fault() else {
        return;
    };
    let (source_kind, source_job_id) = source.map(|(kind, id)| (kind, id.0)).unzip();
    let failed = CrossSeedFailedFacts {
        info_hash: hashes.map(|hashes| hashes.best().as_string()),
        source_job_id,
        source_kind,
        origin: key.origin,
        outcome,
    };
    if let Err(error) = cross_seed_failed(db, failed) {
        tracing::warn!(%error, "that a cross-seed failed could not be told of");
    }
}

/// Begins the fetch of `key` once more, cut short before; false once it was
/// begun often enough.
pub(super) fn retaken(db: &Database, key: SnatchKey, at: i64) -> Result<bool, StateError> {
    let again = db.retake_snatch(key, at)?;
    if !again
        && db
            .snatch(key)?
            .is_some_and(|row| row.state == SnatchState::GaveUp)
    {
        tell(db, key, SnatchDecision::FetchFailed, None, None);
    }
    Ok(again)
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
            if db.fail_snatch(key, was.at, jitter)?.is_none() {
                tell(db, key, SnatchDecision::FetchFailed, None, None);
            }
            db.snatch(key)
        }
        was => Ok(was),
    }
}
