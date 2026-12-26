// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The upload jobs as the rules service reads them. Their rows are read from
// the database a page at a time, off the async runtime, and kept: what a
// rule asks of a job is answered from what the last lap read, with the run
// under way read from memory. A lap begins only when a job, a tag or whether
// uploads are on moved, and laps keep the queue's pace. A run's progress is
// no such change: while one is under way, a tick at the same pace gives the
// reader the jobs that run once more, and reads nothing from the database.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use weaver_server_composition::{Database, StateError};
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::model::epoch_ms_now;
use weaver_server_posting::PostingService;
use weaver_server_posting_store::{PostingStore, UploadKind};
use weaver_server_rules::{Changed, FactMask, JobFacts, JobSource};
use weaver_server_rules_store::JobId as RuleJobId;
use weaver_server_settings::tags::TagsQueries;
use weaver_server_torrent_create::TorrentCreateService;

use crate::facts::{Run, UPLOAD, UploadJob, UploadRow};
use crate::queue::LAP_EVERY;

/// How many jobs one read of a lap takes.
pub(crate) const PAGE: usize = 500;

/// The services that keep the upload jobs.
#[derive(Clone)]
pub struct Uploads {
    pub posting: PostingService,
    /// None where no torrents are made.
    pub creator: Option<TorrentCreateService>,
}

type Rows = BTreeMap<u64, Arc<UploadRow>>;

/// Every upload job, for one reader. It has none while posting is off.
pub struct UploadSource {
    shared: Arc<Shared>,
    follower: JoinHandle<()>,
}

struct Shared {
    uploads: Uploads,
    db: Database,
    // Rings when a lap was read, and at a tick that found a run.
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
    // The last lap read, 0 before the first, and what it read.
    number: u64,
    rows: Arc<Rows>,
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
        let last = std::mem::replace(&mut self.ids, self.rows.keys().copied().collect());
        self.giving = self.number;
        self.given = 0;
        self.running.clear();
        last.into_iter()
            .filter(|id| !self.rows.contains_key(id))
            .collect()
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
            db,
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
            tags: self.db.tag_revision(),
        }
    }

    // Whether a lap read at `last` no longer says what is.
    fn moved(&self, last: Stood, now: Stood) -> bool {
        (last.on, last.jobs) != (now.on, now.jobs)
            || (last.tags != now.tags && !self.held().rows.is_empty())
    }

    // The rows of a lap: none, and nothing read, while posting is off.
    async fn read(&self, on: bool) -> Result<Rows, StateError> {
        if !on {
            return Ok(Rows::new());
        }
        let posting = self.uploads.posting.clone();
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || rows_of(posting.store(), &db))
            .await
            .map_err(StateError::TaskEnded)?
    }

    fn take(&self, rows: Rows) {
        let mut held = self.held();
        held.rows = Arc::new(rows);
        held.number += 1;
        drop(held);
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
        let rows = Arc::clone(&self.held().rows);
        let running: Vec<u64> = self.runs(rows.values()).into_keys().collect();
        if running.is_empty() {
            return;
        }
        self.held().running = running;
        self.ring();
    }

    // The runs under way among `rows`, in one look at each service.
    fn runs<'a>(
        &self,
        rows: impl Iterator<Item = &'a Arc<UploadRow>> + Clone,
    ) -> BTreeMap<u64, Run> {
        let unsettled = |kind: UploadKind| -> Vec<u64> {
            rows.clone()
                .map(|row| &row.outline)
                .filter(|job| job.kind == kind && !job.status.settled())
                .map(|job| job.id)
                .collect()
        };
        let mut runs: BTreeMap<u64, Run> = BTreeMap::new();
        let posts = unsettled(UploadKind::Usenet);
        if !posts.is_empty() {
            let live = self.uploads.posting.live_of(&posts);
            let live = posts.into_iter().zip(live);
            runs.extend(live.filter_map(|(id, live)| Some((id, Run::Posting(live?)))));
        }
        if let Some(creator) = &self.uploads.creator {
            let torrents = unsettled(UploadKind::Torrent);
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
    fn facts(&self, rows: Vec<Arc<UploadRow>>, wanted: FactMask) -> Vec<JobFacts> {
        let mut runs = match wanted == FactMask::EMPTY {
            true => BTreeMap::new(),
            false => self.runs(rows.iter()),
        };
        let picked = UPLOAD.pick(wanted);
        let now_ms = epoch_ms_now() as i64;
        rows.into_iter()
            .map(|row| {
                let id = row.outline.id;
                let run = runs.remove(&id);
                picked.facts(JobId(id), &UploadJob { row, run }, now_ms)
            })
            .collect()
    }
}

// Every upload job, `PAGE` a read, each page's tags in one read of theirs.
fn rows_of(store: &PostingStore<Database>, db: &Database) -> Result<Rows, StateError> {
    let mut rows = Rows::new();
    let mut after = 0;
    loop {
        let page = store.outlines(after, PAGE)?;
        let full = page.len() == PAGE;
        let ids: Vec<JobId> = page.iter().map(|job| JobId(job.id)).collect();
        let Some(last) = ids.last() else {
            return Ok(rows);
        };
        after = last.0;
        let mut tags = db.tags_of_jobs(&ids)?;
        rows.extend(page.into_iter().map(|outline| {
            let id = outline.id;
            let tags = tags.remove(&id).unwrap_or_default();
            (id, Arc::new(UploadRow { outline, tags }))
        }));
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
    // Something may have moved, or the lap owed may begin.
    Look,
    Tick,
    // The services are gone, as the server goes down.
    Closed,
}

// Reads a lap when something moved, `LAP_EVERY` after the last one began at
// the soonest, but at once when posting is switched. A lap that could not be
// read is tried again after the same time. While a run is under way and no
// lap is owed, a tick comes `LAP_EVERY` after the last lap or tick.
async fn follow(shared: Arc<Shared>, mut heard: Heard) {
    // Where all stood, and when, as the last lap began.
    let mut last: Option<(Stood, Instant)> = None;
    let mut failing = false;
    let mut ticked: Option<Instant> = None;
    loop {
        let stood = shared.stood();
        let owed = failing || last.is_none_or(|(at, _)| shared.moved(at, stood));
        let opens = last
            .filter(|(at, _)| at.on == stood.on)
            .map(|(_, began)| began + LAP_EVERY);
        let now = Instant::now();
        if owed && opens.is_none_or(|at| at <= now) {
            last = Some((stood, now));
            match shared.read(stood.on).await {
                Ok(rows) => {
                    failing = false;
                    shared.take(rows);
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
        self.shared.held().number > 0
    }

    fn len(&self) -> usize {
        self.shared.held().rows.len()
    }

    fn changed_since(&self, revision: u64, wanted: FactMask, limit: usize) -> Changed {
        let mut held = self.shared.held();
        if held.number == 0 {
            // Nothing is said to be all there is: the reader waits until
            // the source is ready.
            return Changed {
                revision,
                jobs: Vec::new(),
                removed: Vec::new(),
                more: true,
            };
        }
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
            .filter_map(|id| held.rows.get(id).cloned())
            .collect();
        held.given = end;
        let revision = held.giving;
        let more = end < held.ids.len() || held.giving != held.number || !held.running.is_empty();
        drop(held);
        Changed {
            revision,
            jobs: self.shared.facts(rows, wanted),
            removed: removed.into_iter().map(RuleJobId).collect(),
            more,
        }
    }

    fn facts_of(&self, ids: &[RuleJobId], wanted: FactMask) -> Vec<JobFacts> {
        let held = Arc::clone(&self.shared.held().rows);
        let rows = ids
            .iter()
            .filter_map(|id| held.get(&id.0).cloned())
            .collect();
        self.shared.facts(rows, wanted)
    }
}
