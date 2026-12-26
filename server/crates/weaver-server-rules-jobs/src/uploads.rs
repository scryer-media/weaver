// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The upload jobs as the rules service reads them. Their rows are read from
// the database off the async runtime, and kept: what a rule asks of a job is
// answered from what the laps read, with its tags and the run under way read
// from memory. The first lap reads every job, a page at a time, and one after
// it the jobs that changed since. A lap begins only when a job, a tag or
// whether uploads are on moved, and laps keep the queue's pace. A run's progress is
// no such change: while one is under way, a tick at the same pace gives the
// reader the jobs that run once more, and reads nothing from the database.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use weaver_server_composition::{Database, StateError};
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::model::epoch_ms_now;
use weaver_server_posting::{PostingService, UploadChanges};
use weaver_server_posting_store::{PostingStore, UploadKind, UploadOutline};
use weaver_server_rules::{Changed, FactMask, JobFacts, JobSource};
use weaver_server_rules_store::JobId as RuleJobId;
use weaver_server_settings::tags::{TagSnapshot, TagsQueries};
use weaver_server_torrent_create::TorrentCreateService;

use crate::facts::{Run, UPLOAD, UploadJob};
use crate::queue::LAP_EVERY;
use crate::tags::{Tags, TagsAway, waiting};

/// How many jobs one read of a lap takes.
pub(crate) const PAGE: usize = 500;

/// The services that keep the upload jobs.
#[derive(Clone)]
pub struct Uploads {
    pub posting: PostingService,
    /// None where no torrents are made.
    pub creator: Option<TorrentCreateService>,
}

// The jobs as the laps read them.
#[derive(Default)]
struct Rows {
    jobs: BTreeMap<u64, Arc<UploadOutline>>,
    // Those of them a run may be under way for.
    unsettled: BTreeMap<u64, UploadKind>,
}

impl Rows {
    fn put(&mut self, job: UploadOutline) {
        if job.status.settled() {
            self.unsettled.remove(&job.id);
        } else {
            self.unsettled.insert(job.id, job.kind);
        }
        self.jobs.insert(job.id, Arc::new(job));
    }

    fn remove(&mut self, id: u64) {
        self.jobs.remove(&id);
        self.unsettled.remove(&id);
    }
}

// What a lap read.
enum Lap {
    // Nothing: no job changed.
    Same,
    // The jobs of `ids`, of which those not in `found` are gone.
    Some {
        ids: BTreeSet<u64>,
        found: Vec<UploadOutline>,
    },
    // Every job there is.
    All(Rows),
}

/// Every upload job, for one reader. It has none while posting is off.
pub struct UploadSource {
    shared: Arc<Shared>,
    follower: JoinHandle<()>,
}

struct Shared {
    uploads: Uploads,
    tags: Tags,
    // Rings when a lap was read, at a tick that found a run, and when tags a
    // reader waits for are back.
    bell: watch::Sender<u64>,
    held: Mutex<Held>,
}

// Where the jobs and the tags stood; as nothing did while posting is off.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Stood {
    on: bool,
    jobs: u64,
    tags: u64,
}

#[derive(Default)]
struct Held {
    // The last lap read, 0 before the first, and the jobs as it left them.
    number: u64,
    rows: Rows,
    // The lap the reader is given, the jobs there were as it began, and how
    // many of them it was given.
    giving: u64,
    ids: Vec<u64>,
    given: usize,
    // The jobs under way at the last tick, which the reader is still owed.
    running: Vec<u64>,
}

impl Held {
    // Gives the reader the last lap from its start, which has the jobs under
    // way in it: the jobs of the one before that are gone.
    fn begin(&mut self) -> Vec<u64> {
        let last = std::mem::replace(&mut self.ids, self.rows.jobs.keys().copied().collect());
        self.giving = self.number;
        self.given = 0;
        self.running.clear();
        last.into_iter()
            .filter(|id| !self.rows.jobs.contains_key(id))
            .collect()
    }

    fn take(&mut self, lap: Lap) {
        match lap {
            Lap::Same => {}
            Lap::Some { ids, found } => {
                for id in ids {
                    self.rows.remove(id);
                }
                for job in found {
                    self.rows.put(job);
                }
            }
            Lap::All(rows) => self.rows = rows,
        }
        self.number += 1;
    }
}

impl UploadSource {
    /// Follows the upload jobs and the tags from here on. Called on the
    /// async runtime.
    pub fn new(uploads: Uploads, db: Database) -> Self {
        let heard = Heard {
            posting: uploads.posting.subscribe(),
            creator: uploads.creator.as_ref().map(|creator| creator.subscribe()),
            tags: db.subscribe_tag_changes(),
        };
        let shared = Arc::new(Shared {
            uploads,
            tags: Tags::new(db),
            bell: watch::channel(0).0,
            held: Mutex::new(Held::default()),
        });
        let follower = tokio::spawn(follow(Arc::clone(&shared), heard));
        Self { shared, follower }
    }
}

impl Drop for UploadSource {
    fn drop(&mut self) {
        self.follower.abort();
    }
}

impl Shared {
    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stood(&self) -> Stood {
        let posting = &self.uploads.posting;
        if !posting.enabled() {
            return Stood::default();
        }
        Stood {
            on: true,
            jobs: posting.activity().revision(),
            tags: self.tags.revision(),
        }
    }

    // Whether a lap read at `last` no longer says what is.
    fn moved(&self, last: Stood, now: Stood) -> bool {
        (last.on, last.jobs) != (now.on, now.jobs)
            || (last.tags != now.tags && !self.held().rows.jobs.is_empty())
    }

    // The lap after the one that began with all as it stood at `last`: the
    // jobs changed since, and every job when that is not known or there was
    // none. There is no job, and nothing is read, while posting is off.
    async fn read(&self, last: Option<Stood>, on: bool) -> Result<Lap, StateError> {
        if !on {
            return Ok(Lap::All(Rows::default()));
        }
        let posting = self.uploads.posting.clone();
        let changes = match last.filter(|last| last.on) {
            Some(last) => posting.activity().changed_since(last.jobs),
            None => UploadChanges::All,
        };
        let read = match changes {
            UploadChanges::Jobs(ids) if ids.is_empty() => return Ok(Lap::Same),
            UploadChanges::Jobs(ids) => tokio::task::spawn_blocking(move || {
                let asked: Vec<u64> = ids.iter().copied().collect();
                let found = posting.store().outlines_of(&asked)?;
                Ok(Lap::Some { ids, found })
            }),
            UploadChanges::All => {
                tokio::task::spawn_blocking(move || rows_of(posting.store()).map(Lap::All))
            }
        };
        read.await.map_err(StateError::TaskEnded)?
    }

    fn take(&self, lap: Lap) {
        self.held().take(lap);
        self.ring();
    }

    fn ring(&self) {
        self.bell.send_modify(|rung| *rung = rung.wrapping_add(1));
    }

    // Whether either service has a run under way.
    fn under_way(&self) -> bool {
        let counts = self.uploads.posting.activity().presence();
        counts.running || counts.torrent_running
    }

    // Owes the reader the jobs of the last lap that are under way, and rings
    // when there is one. May wait on the services' look at their runs.
    fn tick(&self) {
        let unsettled = self.held().rows.unsettled.clone();
        let running: Vec<u64> = self.runs(&unsettled).into_keys().collect();
        if running.is_empty() {
            return;
        }
        self.held().running = running;
        self.ring();
    }

    // The runs under way among the jobs of `unsettled`, in one look at each
    // service.
    fn runs(&self, unsettled: &BTreeMap<u64, UploadKind>) -> BTreeMap<u64, Run> {
        let of_kind = |kind: UploadKind| -> Vec<u64> {
            unsettled
                .iter()
                .filter(|(_, of)| **of == kind)
                .map(|(id, _)| *id)
                .collect()
        };
        let mut runs: BTreeMap<u64, Run> = BTreeMap::new();
        let posts = of_kind(UploadKind::Usenet);
        if !posts.is_empty() {
            let live = self.uploads.posting.live_of(&posts);
            let live = posts.into_iter().zip(live);
            runs.extend(live.filter_map(|(id, live)| Some((id, Run::Posting(live?)))));
        }
        if let Some(creator) = &self.uploads.creator {
            let torrents = of_kind(UploadKind::Torrent);
            if !torrents.is_empty() {
                let hashed = creator.hashed_pieces_of(&torrents);
                let hashed = torrents.into_iter().zip(hashed);
                runs.extend(hashed.filter_map(|(id, pieces)| Some((id, Run::Hashing(pieces?)))));
            }
        }
        runs
    }

    // What `wanted` asks of `rows`, the runs under way read in one look at
    // each service.
    fn facts(
        &self,
        rows: Vec<Arc<UploadOutline>>,
        wanted: FactMask,
        tags: Option<&TagSnapshot>,
    ) -> Vec<JobFacts> {
        let mut runs = match wanted == FactMask::EMPTY {
            true => BTreeMap::new(),
            false => {
                let unsettled = rows.iter().filter(|job| !job.status.settled());
                self.runs(&unsettled.map(|job| (job.id, job.kind)).collect())
            }
        };
        let picked = UPLOAD.pick(wanted);
        let now_ms = epoch_ms_now() as i64;
        rows.into_iter()
            .map(|outline| {
                let id = JobId(outline.id);
                let job = UploadJob {
                    run: runs.remove(&outline.id),
                    tags: tags.map_or_else(Vec::new, |tags| tags.of(id).to_vec()),
                    outline,
                };
                picked.facts(id, &job, now_ms)
            })
            .collect()
    }
}

// Every upload job, `PAGE` a read.
fn rows_of(store: &PostingStore<Database>) -> Result<Rows, StateError> {
    let mut rows = Rows::default();
    let mut after = 0;
    loop {
        let page = store.outlines(after, PAGE)?;
        let full = page.len() == PAGE;
        for job in page {
            after = job.id;
            rows.put(job);
        }
        if !full {
            return Ok(rows);
        }
    }
}

// What tells that a job or a tag may have moved.
struct Heard {
    posting: watch::Receiver<u64>,
    creator: Option<watch::Receiver<u64>>,
    tags: watch::Receiver<u64>,
}

impl Heard {
    async fn any(&mut self) -> Result<(), watch::error::RecvError> {
        let creator = async {
            match &mut self.creator {
                Some(creator) => creator.changed().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            heard = self.posting.changed() => heard,
            heard = creator => heard,
            heard = self.tags.changed() => heard,
        }
    }
}

// Why the follower woke.
enum Woke {
    // Something may have moved, the lap owed may begin, or the tags may be
    // tried again.
    Look,
    Tick,
    // The services are gone, as the server goes down.
    Closed,
}

// Reads a lap when something moved, `LAP_EVERY` after the last one began at
// the soonest, but at once when posting is switched. A lap that could not be
// read is tried again after the same time. While a run is under way and no
// lap is owed, a tick comes `LAP_EVERY` after the last lap or tick. Tags a
// change left out of memory are read into it at once, or after the same time
// when that failed, and a reader that waits for them is rung for then.
async fn follow(shared: Arc<Shared>, mut heard: Heard) {
    // Where all stood as the last lap that was read began.
    let mut read: Option<Stood> = None;
    // Whether posting was on, and when, as the last lap began, read or not.
    let mut last: Option<(bool, Instant)> = None;
    let mut failing = false;
    let mut ticked: Option<Instant> = None;
    // When the tags are tried again, while they cannot be read.
    let mut retry: Option<Instant> = None;
    loop {
        if retry.is_none_or(|at| at <= Instant::now()) {
            let back = shared.tags.read_back(retry.is_some()).await;
            retry = (!back).then(|| Instant::now() + LAP_EVERY);
            if back && shared.tags.take_waiter() {
                shared.ring();
            }
        }
        // Before the read, so that what changes during it is for the next.
        let stood = shared.stood();
        let owed = read.is_none_or(|at| shared.moved(at, stood));
        let opens = last
            .filter(|(on, _)| *on == stood.on)
            .map(|(_, began)| began + LAP_EVERY);
        let now = Instant::now();
        if owed && opens.is_none_or(|at| at <= now) {
            last = Some((stood.on, now));
            match shared.read(read, stood.on).await {
                Ok(lap) => {
                    failing = false;
                    read = Some(stood);
                    shared.take(lap);
                }
                Err(error) => {
                    // Said once for each time it starts to fail.
                    if !failing {
                        tracing::warn!(%error, "the rules wait for the upload jobs, which could not be read");
                    }
                    failing = true;
                }
            }
            continue;
        }
        let wake = opens.unwrap_or(now);
        let tick = last.map(|(_, began)| began).max(ticked).unwrap_or(now) + LAP_EVERY;
        let ticks = !owed && stood.on && shared.under_way();
        let woke = tokio::select! {
            heard = heard.any() => match heard {
                Ok(()) => Woke::Look,
                Err(_) => Woke::Closed,
            },
            () = tokio::time::sleep_until(wake), if owed => Woke::Look,
            () = tokio::time::sleep_until(tick), if ticks => Woke::Tick,
            () = tokio::time::sleep_until(retry.unwrap_or(now)), if retry.is_some() => Woke::Look,
        };
        match woke {
            Woke::Look => {}
            Woke::Tick => {
                ticked = Some(Instant::now());
                let shared = Arc::clone(&shared);
                if let Err(error) = tokio::task::spawn_blocking(move || shared.tick()).await {
                    tracing::warn!(%error, "the rules could not look at the upload under way");
                }
            }
            Woke::Closed => return,
        }
    }
}

impl JobSource for UploadSource {
    fn subscribe(&self) -> watch::Receiver<u64> {
        self.shared.bell.subscribe()
    }

    fn ready(&self) -> bool {
        self.shared.held().number > 0 && self.shared.tags.here()
    }

    fn len(&self) -> usize {
        self.shared.held().rows.jobs.len()
    }

    fn changed_since(&self, revision: u64, wanted: FactMask, limit: usize) -> Changed {
        let mut held = self.shared.held();
        if held.number == 0 {
            return waiting(revision);
        }
        // Taken with the lap held still, so they are no older than it.
        let Ok(tags) = self.shared.tags.wanted(wanted) else {
            return waiting(revision);
        };
        let from_start = revision == 0 || revision != held.giving;
        let next = held.given == held.ids.len() && held.giving != held.number;
        let removed = if from_start || next {
            held.begin()
        } else {
            Vec::new()
        };
        let end = held.ids.len().min(held.given.saturating_add(limit));
        // The jobs of the lap first, then those the last tick owes.
        let ids = if held.given < end {
            held.ids[held.given..end].to_vec()
        } else {
            let some = held.running.len().min(limit);
            held.running.drain(..some).collect()
        };
        // One gone since the lap began is told of when the next one does.
        let rows = ids
            .iter()
            .filter_map(|id| held.rows.jobs.get(id).cloned())
            .collect();
        held.given = end;
        let revision = held.giving;
        let more = end < held.ids.len() || held.giving != held.number || !held.running.is_empty();
        drop(held);
        Changed {
            revision,
            jobs: self.shared.facts(rows, wanted, tags.as_deref()),
            removed: removed.into_iter().map(RuleJobId).collect(),
            more,
        }
    }

    fn facts_of(&self, ids: &[RuleJobId], wanted: FactMask) -> Vec<JobFacts> {
        let tags = match self.shared.tags.wanted(wanted) {
            Ok(tags) => tags,
            Err(TagsAway) => return Vec::new(),
        };
        let held = self.shared.held();
        let rows = ids
            .iter()
            .filter_map(|id| held.rows.jobs.get(&id.0).cloned())
            .collect();
        drop(held);
        self.shared.facts(rows, wanted, tags.as_deref())
    }
}
