// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! One bounded reseed pass. The driver owns the threshold, backoff and
//! retry policy. Only the Bootstrap port can fetch an accepted source.

mod archive;
#[cfg(test)]
pub(crate) mod tests;

pub use archive::{check_zip, envelope};

use crate::{
    Bootstrap, BootstrapError, Env, Routed, RouterHash, RouterNet, SourceId,
    budget::{Budget, Charge, Class},
    directory::Verified,
    worker::{self, Workers},
};
use std::collections::{HashMap, HashSet};
use weaver_i2p_proto::su3::{self, MAX_RESEED_BYTES};

const SOURCES: usize = 32;
/// The most records one source, or one operator's sources together, may
/// give a pass.
const PER_FILE: usize = 400;
/// A pass stops once it holds this many current records from enough
/// sources.
const TARGET: usize = 100;
// One archive at a time. The read buffer, bounded ZIP metadata/decoder
// and output survive cancellation for as long as the worker owns them.
const WORK_BYTES: usize = 2 * 1024 * 1024;
const RECORD_BYTES: usize = crate::ROUTER_INFO_MAX + size_of::<Verified>() + 256;
pub(crate) const CONTROL_BYTES: usize = MAX_RESEED_BYTES + WORK_BYTES;
// A source is loaded only while the pass holds at most PER_FILE records
// (no more than PER_FILE once enough operators gave some, or all from one
// operator), and it verifies at most
// PER_FILE more: the kept records and the one being verified fit in two.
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
    /// Every record the source gave was outside the freshness window.
    #[error("every router record is out of date")]
    Stale,
    #[error("no additional router identities")]
    Duplicate,
}

/// Why one record of a reseed was not imported. A skipped record never
/// ends its source or its pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Skip {
    /// Malformed, or its signature does not verify.
    Malformed,
    Network,
    /// Outside the freshness window: too old, or published in the future.
    Age,
    /// Signed by a router other than the one its archive member names.
    Name,
    /// The directory refused it (capacity or memory).
    Refused,
}

impl Skip {
    pub(crate) fn of(error: &crate::directory::Error) -> Self {
        use crate::directory::Error;
        match error {
            Error::Record => Self::Malformed,
            Error::Network => Self::Network,
            Error::Date => Self::Age,
            Error::Budget(_)
            | Error::Full
            | Error::Link(_)
            | Error::Selection
            | Error::Unsolicited
            | Error::Route
            | Error::Worker => Self::Refused,
        }
    }
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Skipped {
    pub malformed: u64,
    pub network: u64,
    pub age: u64,
    pub name: u64,
    pub refused: u64,
}

impl Skipped {
    pub fn add(&mut self, skip: Skip) {
        let count = match skip {
            Skip::Malformed => &mut self.malformed,
            Skip::Network => &mut self.network,
            Skip::Age => &mut self.age,
            Skip::Name => &mut self.name,
            Skip::Refused => &mut self.refused,
        };
        *count = count.saturating_add(1);
    }

    pub fn merge(&mut self, other: Self) {
        self.malformed = self.malformed.saturating_add(other.malformed);
        self.network = self.network.saturating_add(other.network);
        self.age = self.age.saturating_add(other.age);
        self.name = self.name.saturating_add(other.name);
        self.refused = self.refused.saturating_add(other.refused);
    }

    pub fn total(&self) -> u64 {
        [
            self.malformed,
            self.network,
            self.age,
            self.name,
            self.refused,
        ]
        .into_iter()
        .fold(0, u64::saturating_add)
    }
}

/// What one finished pass did with its sources and records.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Report {
    /// Sources fetched, whatever their outcome.
    pub tried: usize,
    /// Sources that added at least one record.
    pub productive: usize,
    pub skipped: Skipped,
}

/// A pass that ended without enough productive sources.
#[derive(Debug)]
pub struct Rejected {
    pub failures: Vec<(SourceId, Failure)>,
    pub report: Report,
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
    Failed(Rejected),
    #[error(transparent)]
    Budget(#[from] crate::budget::Error),
    #[error(transparent)]
    Worker(#[from] worker::Error),
}

pub struct Batch {
    records: Vec<Verified>,
    pub failures: Vec<(SourceId, Failure)>,
    pub single_source: bool,
    pub report: Report,
    /// What the kept records hold: each source's verification charge
    /// passes on only the bytes of the records it added.
    _charge: Option<Charge>,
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

/// The accepted sources in the order one pass asks them, drawn afresh for
/// each pass by an unbiased shuffle, so no source is the first asked by
/// every router that accepted the same list.
pub(crate) fn shuffled(mut sources: Vec<SourceId>, env: &mut impl Env) -> Vec<SourceId> {
    for i in (1..sources.len()).rev() {
        let j = below(env, i as u64 + 1);
        sources.swap(i, j as usize);
    }
    sources
}

/// A uniform draw from `0..n`, for `n` at least 1. A product whose low
/// half falls under `2^64 mod n` would favour the small results, so it
/// is drawn again. The chance of that is under `n / 2^64` for each draw;
/// only a source that repeats itself, such as one that failed and
/// yields zeros, reaches the fourth draw, which is then kept.
fn below(env: &mut impl Env, n: u64) -> u64 {
    let floor = n.wrapping_neg() % n;
    let mut product = 0;
    for _ in 0..4 {
        let mut bytes = [0; 8];
        env.fill(&mut bytes);
        product = u128::from(u64::from_le_bytes(bytes)) * u128::from(n);
        if product as u64 >= floor {
            break;
        }
    }
    (product >> 64) as u64
}

/// Use one trusted signer set across all accepted sources. A route change
/// cancels the current fetch or verification wait and discards the whole pass.
/// Check the returned generation again before importing into the directory.
/// `sources` are the port's sources in the order this pass asks them.
pub(crate) async fn fetch(
    net: &dyn RouterNet,
    port: &dyn Bootstrap,
    sources: Vec<SourceId>,
    signers: &[Signer],
    workers: &Workers,
    budget: &Budget,
    now_ms: u64,
) -> Result<Routed<Batch>, Error> {
    let mut caps = net.capabilities();
    let initial = caps.borrow_and_update().clone();
    let generation = initial.generation;
    let changed = |c: &crate::Capabilities| c.route != initial.route || c.generation != generation;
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
    let mut kept = Gather::new(if single { 1 } else { 2 });
    let mut failures = Vec::new();
    let mut report = Report::default();
    let mut charge: Option<Charge> = None;
    let pass = Pass {
        port,
        generation,
        trusted: signers.into(),
        now_ms,
        workers,
        budget,
    };
    for source in sources {
        let group = port.group(source);
        if kept.room(group) == 0 {
            continue;
        }
        let (result, skipped) = tokio::select! {
            biased;
            _ = caps.wait_for(changed) => return Err(Error::Route),
            result = pass.load(source) => result?,
        };
        if changed(&caps.borrow()) || caps.has_changed().is_err() {
            return Err(Error::Route);
        }
        report.tried += 1;
        report.skipped.merge(skipped);
        let mut staged = match result {
            Ok(ok) => ok,
            Err(error) => {
                failures.push((source, error));
                continue;
            }
        };
        let added = kept.add(group, staged.rows);
        if added == 0 {
            failures.push((source, Failure::Duplicate));
            continue;
        }
        report.productive += 1;
        let held = staged.charge.take(added * RECORD_BYTES)?;
        match &mut charge {
            Some(charge) => charge.merge(held)?,
            None => charge = Some(held),
        }
        if kept.done() {
            break;
        }
    }
    if changed(&caps.borrow()) || caps.has_changed().is_err() {
        return Err(Error::Route);
    }
    if !kept.enough_sources() {
        return Err(Error::Failed(Rejected { failures, report }));
    }
    Ok(Routed {
        generation,
        value: Batch {
            records: kept.records,
            failures,
            single_source: single,
            report,
            _charge: charge,
        },
    })
}

/// The records a pass keeps and the sources that gave them. Each source
/// gives at most [`PER_FILE`], counted per operator since several
/// accepted URLs may be served by one; the pass stops once it holds
/// [`TARGET`] current records from `required` operators. Older records
/// are kept but do not end the pass: it goes on to the next source
/// until it holds more than [`PER_FILE`] records, which keeps the kept
/// records and the source being verified within [`DIRECTORY_BYTES`].
struct Gather {
    records: Vec<Verified>,
    // How many of the records were published within NETWORK_AGE_SECS.
    current: usize,
    positions: HashMap<RouterHash, usize>,
    productive: HashMap<SourceId, usize>,
    required: usize,
}

impl Gather {
    fn new(required: usize) -> Self {
        Self {
            records: Vec::with_capacity(TARGET),
            current: 0,
            positions: HashMap::with_capacity(TARGET),
            productive: HashMap::new(),
            required,
        }
    }

    fn room(&self, group: SourceId) -> usize {
        PER_FILE - self.productive.get(&group).copied().unwrap_or(0)
    }

    fn enough_sources(&self) -> bool {
        self.productive.len() >= self.required
    }

    fn done(&self) -> bool {
        self.enough_sources() && (self.current >= TARGET || self.records.len() > PER_FILE)
    }

    /// Keeps what `group` adds within its room and returns how many
    /// records were added. A newer copy of a kept record replaces it.
    fn add(&mut self, group: SourceId, rows: Vec<Verified>) -> usize {
        let before = self.records.len();
        let limit = before + self.room(group);
        self.current += merge(&mut self.records, &mut self.positions, rows, limit);
        let added = self.records.len() - before;
        if added != 0 {
            *self.productive.entry(group).or_insert(0) += added;
        }
        added
    }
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
    charge: Charge,
}

impl Pass<'_> {
    // A source failure leaves the rest of the pass usable. A failed
    // reservation, worker or route invalidates the entire pass.
    // Skips are counted for a source that fails as well as one that loads.
    async fn load(&self, source: SourceId) -> Result<(Result<Staged, Failure>, Skipped), Error> {
        let Self {
            generation,
            now_ms,
            workers,
            budget,
            ..
        } = *self;
        let download = budget.reseed(Class::Control, MAX_RESEED_BYTES)?;
        let file = match self.port.fetch(source, MAX_RESEED_BYTES).await {
            Err(error) => return Ok((Err(Failure::Fetch(error)), Skipped::default())),
            Ok(file) if file.generation != generation => return Err(Error::Route),
            Ok(file) => file.value,
        };
        if file.len() > MAX_RESEED_BYTES {
            return Ok((Err(Failure::Limit), Skipped::default()));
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
            Err(error) => return Ok((Err(error), Skipped::default())),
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
        let (rows, skipped) = import.finish();
        Ok((
            rows.map(|rows| Staged {
                rows,
                charge: staging,
            }),
            skipped,
        ))
    }
}

fn merge(
    records: &mut Vec<Verified>,
    positions: &mut HashMap<RouterHash, usize>,
    rows: Vec<Verified>,
    limit: usize,
) -> usize {
    // A newer copy of a record is current whenever the older one was.
    let mut current = 0;
    for record in rows {
        let key = record.hash();
        if let Some(&index) = positions.get(&key) {
            if records[index].published_ms() < record.published_ms() {
                current += usize::from(record.recent() && !records[index].recent());
                records[index] = record;
            }
        } else if records.len() < limit {
            current += usize::from(record.recent());
            positions.insert(key, records.len());
            records.push(record);
        }
    }
    current
}
