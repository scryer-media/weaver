// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One bounded reseed pass. The driver owns the threshold, backoff and
//! retry policy. Only the Bootstrap port can fetch an accepted source.

mod archive;
#[cfg(test)]
pub(crate) mod tests;

pub use archive::{check_zip, envelope};

use crate::{
    Bootstrap, BootstrapError, Routed, RouterHash, RouterNet, SourceId,
    budget::{Budget, Charge, Class},
    directory::Verified,
    worker::{self, Workers},
};
use std::collections::{HashMap, HashSet};
use weaver_i2p_proto::su3::{self, MAX_RESEED_BYTES};

const SOURCES: usize = 32;
const PER_FILE: usize = 400;
const TARGET: usize = 100;
// One archive at a time. The read buffer, bounded ZIP metadata/decoder
// and output survive cancellation for as long as the worker owns them.
const WORK_BYTES: usize = 2 * 1024 * 1024;
const RECORD_BYTES: usize = crate::ROUTER_INFO_MAX + size_of::<Verified>() + 256;
pub(crate) const CONTROL_BYTES: usize = MAX_RESEED_BYTES + WORK_BYTES;
// A single source retains up to PER_FILE records while verifying that many.
pub(crate) const DIRECTORY_BYTES: usize = 2 * PER_FILE * RECORD_BYTES;

#[derive(Clone)]
pub struct Signer {
    name: String,
    modulus: [u8; 512],
}

impl Signer {
    pub fn new(name: String, modulus: [u8; 512]) -> Result<Self, Error> {
        if name.is_empty()
            || name.len() > 255
            || name.chars().any(char::is_control)
            || modulus[0] & 0x80 == 0
            || modulus[511] & 1 == 0
        {
            return Err(Error::InvalidManifest);
        }
        Ok(Self { name, modulus })
    }
}

#[derive(thiserror::Error)]
pub enum Failure {
    #[error("fetch failed ({0})")]
    Fetch(BootstrapError),
    #[error("SU3 rejected ({0:?})")]
    Envelope(su3::Error),
    #[error("invalid reseed archive")]
    Archive,
    #[error("reseed archive exceeds the record or byte limit")]
    Limit,
    #[error("no usable router records")]
    Empty,
    #[error("no additional router identities")]
    Duplicate,
}

// Keep the port's nested I/O error (which may contain a URL) out of logs.
impl std::fmt::Debug for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("needs a bootstrap source")]
    NoSources,
    #[error("invalid bootstrap source or signer list")]
    InvalidManifest,
    #[error("bootstrap route unavailable or changed")]
    Route,
    #[error("insufficient successful bootstrap sources")]
    Failed(Vec<(SourceId, Failure)>),
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
    #[error(transparent)]
    Worker(#[from] worker::Error),
}

pub struct Batch {
    records: Vec<Verified>,
    pub failures: Vec<(SourceId, Failure)>,
    pub single_source: bool,
    _charge: Charge,
}

impl Batch {
    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &Verified> {
        self.records.iter()
    }

    /// Keep the batch reservation until the directory has had a chance
    /// to charge the records it accepts.
    pub fn apply(self, consume: impl FnMut(Verified)) {
        self.records.into_iter().for_each(consume);
    }
}

/// Use one trusted signer set across all accepted sources. A route change
/// cancels the current fetch or verification wait and discards the whole pass.
/// Check the returned generation again before importing into the directory.
pub(crate) async fn fetch(
    net: &dyn RouterNet,
    port: &dyn Bootstrap,
    signers: &[Signer],
    workers: &Workers,
    budget: &Budget,
    now_ms: u64,
) -> Result<Routed<Batch>, Error> {
    let mut caps = net.capabilities();
    let initial = caps.borrow_and_update().clone();
    let generation = initial.generation;
    let changed = |c: &crate::Capabilities| c.route != initial.route || c.generation != generation;
    let sources = port.sources();
    if sources.is_empty() {
        return Err(Error::NoSources);
    }
    if sources.len() > SOURCES
        || signers.is_empty()
        || signers.len() > SOURCES
        || sources.iter().collect::<HashSet<_>>().len() != sources.len()
        || signers
            .iter()
            .map(|s| &s.name)
            .collect::<HashSet<_>>()
            .len()
            != signers.len()
    {
        return Err(Error::InvalidManifest);
    }
    if initial.route.is_none() || caps.has_changed().is_err() {
        return Err(Error::Route);
    }

    let first = port.group(sources[0]);
    let single = sources.iter().all(|&id| port.group(id) == first);
    let goal = if single { PER_FILE } else { TARGET };
    let charge = budget.reseed(Class::Directory, goal * RECORD_BYTES)?;
    let mut batch = Batch {
        records: Vec::with_capacity(goal),
        failures: Vec::new(),
        single_source: single,
        _charge: charge,
    };
    let mut positions = HashMap::with_capacity(goal);
    let pass = Pass {
        port,
        generation,
        trusted: signers.into(),
        now_ms,
        workers,
        budget,
    };
    let mut productive = HashMap::new();
    let per_group = if single { goal } else { goal / 2 };
    for source in sources {
        let group = port.group(source);
        let remaining = per_group - productive.get(&group).copied().unwrap_or(0);
        if remaining == 0 {
            continue;
        }
        let result = tokio::select! {
            biased;
            _ = caps.wait_for(changed) => return Err(Error::Route),
            result = pass.load(source) => result?,
        };
        if changed(&caps.borrow()) || caps.has_changed().is_err() {
            return Err(Error::Route);
        }
        let staged = match result {
            Ok(ok) => ok,
            Err(error) => {
                batch.failures.push((source, error));
                continue;
            }
        };
        let before = batch.len();
        // Several accepted URLs may be served by the same operator.
        let limit = (before + remaining).min(goal);
        merge(&mut batch.records, &mut positions, staged.rows, limit);
        if batch.len() == before {
            batch.failures.push((source, Failure::Duplicate));
        } else {
            *productive.entry(group).or_insert(0) += batch.len() - before;
        }
        if batch.len() == goal {
            break;
        }
    }
    if changed(&caps.borrow()) || caps.has_changed().is_err() {
        return Err(Error::Route);
    }
    let required = if single { 1 } else { 2 };
    if productive.len() < required {
        return Err(Error::Failed(batch.failures));
    }
    Ok(Routed {
        generation,
        value: batch,
    })
}

struct Pass<'a> {
    port: &'a dyn Bootstrap,
    generation: crate::Generation,
    trusted: std::sync::Arc<[Signer]>,
    now_ms: u64,
    workers: &'a Workers,
    budget: &'a Budget,
}

struct Staged {
    rows: Vec<Verified>,
    _charge: Charge,
}

impl Pass<'_> {
    // A source failure leaves the rest of the pass usable. A failed
    // reservation, worker or route invalidates the entire pass.
    async fn load(&self, source: SourceId) -> Result<Result<Staged, Failure>, Error> {
        let Self {
            generation,
            now_ms,
            workers,
            budget,
            ..
        } = *self;
        let download = budget.reseed(Class::Control, MAX_RESEED_BYTES)?;
        let file = match self.port.fetch(source, MAX_RESEED_BYTES).await {
            Err(error) => return Ok(Err(Failure::Fetch(error))),
            Ok(file) if file.generation != generation => return Err(Error::Route),
            Ok(file) => file.value,
        };
        if file.len() > MAX_RESEED_BYTES {
            return Ok(Err(Failure::Limit));
        }
        let trusted = self.trusted.clone();
        let staging = budget.reseed(Class::Directory, PER_FILE * RECORD_BYTES)?;
        let scratch = budget.reseed(Class::Control, WORK_BYTES)?;
        let result = workers
            .run_reserved(generation, scratch, move || {
                let _download = download;
                archive::verify(&file, &trusted, now_ms).map(|import| (import, staging))
            })
            .await?;
        let (mut import, mut staging) = match result.value {
            Ok(pair) => pair,
            Err(error) => return Ok(Err(error)),
        };
        while import.pending() {
            // The preceding worker has already returned its scratch.
            // Keep the reseed independent of general worker waiters.
            let scratch = budget.reseed(Class::Control, WORK_BYTES)?;
            (import, staging) = workers
                .run_reserved(generation, scratch, move || {
                    import.advance();
                    (import, staging)
                })
                .await?
                .value;
        }
        Ok(import.finish().map(|rows| Staged {
            rows,
            _charge: staging,
        }))
    }
}

fn merge(
    records: &mut Vec<Verified>,
    positions: &mut HashMap<RouterHash, usize>,
    rows: Vec<Verified>,
    limit: usize,
) {
    for record in rows {
        let key = record.hash();
        if let Some(&index) = positions.get(&key) {
            if records[index].published_ms() < record.published_ms() {
                records[index] = record;
            }
        } else if records.len() < limit {
            positions.insert(key, records.len());
            records.push(record);
        }
    }
}
