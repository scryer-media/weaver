// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The queue's own jobs as the rules service reads them. The queue keeps no
// revision for a job, so the reader is given every job a lap, a few at a
// time. A lap begins only when the queue or the tags moved, and laps and the
// rings that call for them keep one pace.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use weaver_rules::job::JobField;
use weaver_server_composition::Database;
use weaver_server_jobs::jobs::JobId;
use weaver_server_jobs::jobs::model::epoch_ms_now;
use weaver_server_pipeline::SharedPipelineState;
use weaver_server_rules::{Changed, FactMask, JobFacts, JobSource};
use weaver_server_rules_store::JobId as RuleJobId;
use weaver_server_settings::tags::{TagSnapshot, TagsQueries};

use crate::facts::{QUEUE, QueueJob, Texts};
use crate::{queue_ids, rule_id};

/// How long after a lap or a ring the next may come.
pub(crate) const LAP_EVERY: Duration = Duration::from_secs(10);

/// Every job of the queue that is not a torrent, for one reader.
///
/// Built after the jobs a restart found are in the queue, which is once each
/// one's restore ticket is enqueued: a job not in the queue yet would be read
/// as one that is gone.
pub struct QueueSource {
    shared: Arc<Shared>,
    ringer: JoinHandle<()>,
}

// What the reader and the task that rings for it both use.
struct Shared {
    state: SharedPipelineState,
    db: Database,
    // Rings when the queue or the tags moved.
    bell: watch::Sender<u64>,
    lap: Mutex<Lap>,
    // Told when a lap ends with the queue or the tags moved since it began.
    behind: Notify,
    // The reader found the tags away and waits for them.
    waited_for: AtomicBool,
}

// Where the queue and the tags stood.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Stood {
    queue: u64,
    tags: u64,
}

#[derive(Default)]
struct Lap {
    // 0 before the first.
    number: u64,
    began: Stood,
    began_at: Option<Instant>,
    // The jobs there were when it began, kept until the next one begins to
    // tell which are gone.
    ids: Vec<JobId>,
    // How many of them were given.
    given: usize,
}

impl Lap {
    fn over(&self) -> bool {
        self.given == self.ids.len()
    }

    // The next lap, over `ids`. Gives the jobs of the last one not in it.
    fn begin(&mut self, began: Stood, ids: Vec<JobId>) -> Vec<JobId> {
        let last = std::mem::replace(&mut self.ids, ids);
        self.number += 1;
        self.began = began;
        self.began_at = Some(Instant::now());
        self.given = 0;
        if last == self.ids {
            return Vec::new();
        }
        let here: HashSet<JobId> = self.ids.iter().copied().collect();
        last.into_iter().filter(|id| !here.contains(id)).collect()
    }
}

impl QueueSource {
    /// Follows the queue and the tags from here on. Called on the async
    /// runtime.
    pub fn new(state: SharedPipelineState, db: Database) -> Self {
        let jobs = state.subscribe_job_changes();
        let tags = db.subscribe_tag_changes();
        let shared = Arc::new(Shared {
            state,
            db,
            bell: watch::channel(0).0,
            lap: Mutex::new(Lap::default()),
            behind: Notify::new(),
            waited_for: AtomicBool::new(false),
        });
        let ringer = tokio::spawn(ring(Arc::clone(&shared), jobs, tags));
        Self { shared, ringer }
    }
}

impl Shared {
    fn lap(&self) -> MutexGuard<'_, Lap> {
        self.lap.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stood(&self) -> Stood {
        Stood {
            queue: self.state.job_revision(),
            tags: self.db.tag_revision(),
        }
    }

    // Whether there is something for a next lap, and when it may begin: at
    // once when that is `None`.
    fn next_lap(&self, lap: &Lap) -> (bool, Option<Instant>) {
        let moved = lap.number == 0 || lap.began != self.stood();
        (moved, lap.began_at.map(|at| at + LAP_EVERY))
    }

    fn strike(&self) {
        self.bell.send_modify(|rung| *rung = rung.wrapping_add(1));
    }

    // The jobs of `ids` in the queue, copied under its lock and read once it
    // is let go.
    fn read(&self, ids: &[JobId], wanted: FactMask, tags: Option<&TagSnapshot>) -> Vec<JobFacts> {
        let texts = Texts::of(wanted);
        let jobs: Vec<QueueJob> = self.state.read_queue(|queue| {
            ids.iter()
                .filter_map(|id| queue.row(*id))
                .map(|row| QueueJob::of(row, &queue.globals, texts))
                .collect()
        });
        let picked = QUEUE.pick(wanted);
        let now_ms = epoch_ms_now() as i64;
        jobs.into_iter()
            .map(|mut job| {
                if let Some(tags) = tags {
                    job.tags = tags.of(job.id).to_vec();
                }
                picked.facts(job.id, &job, now_ms)
            })
            .collect()
    }

    // Whether the tags are in memory. Set before the look, so that one who
    // finds them away is rung for when they are back.
    fn tags_here(&self) -> bool {
        self.waited_for.store(true, Ordering::SeqCst);
        let here = self.db.cached_tag_snapshot().is_some();
        if here {
            self.waited_for.store(false, Ordering::SeqCst);
        }
        here
    }

    // The tags when they are asked for: `Err` while they are not in memory.
    fn tags(&self, wanted: FactMask) -> Result<Option<Arc<TagSnapshot>>, TagsAway> {
        if !wanted.has_field(JobField::Tags) {
            return Ok(None);
        }
        self.db.cached_tag_snapshot().map(Some).ok_or(TagsAway)
    }
}

// The tags are being read again; the bell rings when they are here.
struct TagsAway;

impl Drop for QueueSource {
    fn drop(&mut self) {
        self.ringer.abort();
    }
}

// Rings the bell when there is something for a next lap, `LAP_EVERY` after
// the last ring and the start of the last lap at the soonest: what moves in
// that time rings once when it ends. Tags a change left out of memory are
// read into it at once, and a reader that waits for them is rung for then.
async fn ring(shared: Arc<Shared>, mut jobs: watch::Receiver<u64>, mut tags: watch::Receiver<u64>) {
    let mut failing = false;
    let mut opens: Option<Instant> = None;
    loop {
        if shared.db.cached_tag_snapshot().is_none() {
            let db = shared.db.clone();
            let read = tokio::task::spawn_blocking(move || db.tag_snapshot()).await;
            let failed = !matches!(read, Ok(Ok(_)));
            // Said once for each time it starts to fail.
            if failed && !failing {
                tracing::warn!("the rules wait for the tags, which could not be read");
            }
            failing = failed;
        }
        let (moved, lap_opens) = shared.next_lap(&shared.lap());
        opens = opens.max(lap_opens);
        let now = Instant::now();
        let open = opens.is_none_or(|at| at <= now);
        if !failing && (shared.waited_for.swap(false, Ordering::SeqCst) || (moved && open)) {
            shared.strike();
            opens = Some(now + LAP_EVERY);
        }
        // Waits out the time only with a ring owed or tags to read again.
        let owed = (moved && !open) || failing;
        let wake = opens.filter(|at| *at > now).unwrap_or(now + LAP_EVERY);
        let heard = tokio::select! {
            heard = jobs.changed(), if !owed => heard,
            heard = tags.changed() => heard,
            () = shared.behind.notified(), if !owed => Ok(()),
            () = tokio::time::sleep_until(wake), if owed => Ok(()),
        };
        // Closed only as the server goes down.
        if heard.is_err() {
            return;
        }
    }
}

impl JobSource for QueueSource {
    fn subscribe(&self) -> watch::Receiver<u64> {
        self.shared.bell.subscribe()
    }

    fn ready(&self) -> bool {
        self.shared.tags_here()
    }

    fn len(&self) -> usize {
        self.shared.state.read_queue(|queue| queue.jobs.len())
    }

    fn changed_since(&self, revision: u64, wanted: FactMask, limit: usize) -> Changed {
        let shared = &*self.shared;
        // Before the tags are taken, so that a change after it is seen.
        let tags_at = shared.db.tag_revision();
        let Ok(tags) = shared.tags(wanted) else {
            // Nothing is said to be all there is: the reader waits until
            // the source is ready again.
            return Changed {
                revision,
                jobs: Vec::new(),
                removed: Vec::new(),
                more: true,
            };
        };
        let mut lap = shared.lap();
        // A reader that begins from the start is owed every job there is, so
        // it is not kept waiting.
        let from_start = revision == 0 || revision != lap.number;
        let mut removed = Vec::new();
        let begins = from_start || {
            let (moved, opens) = shared.next_lap(&lap);
            lap.over() && moved && opens.is_none_or(|at| at <= Instant::now())
        };
        if begins {
            let (queue, ids) = shared.state.read_queue(|queue| {
                let ids = queue.jobs.iter().map(|row| row.id).collect();
                (shared.state.queue_revision(), ids)
            });
            let began = Stood {
                queue,
                tags: tags_at,
            };
            removed = lap.begin(began, ids);
        }
        let end = lap.ids.len().min(lap.given.saturating_add(limit));
        let ids = lap.ids[lap.given..end].to_vec();
        lap.given = end;
        let (revision, more) = (lap.number, !lap.over());
        // What moved during the lap is for the next one.
        if !more && lap.began != shared.stood() {
            shared.behind.notify_one();
        }
        drop(lap);
        Changed {
            revision,
            jobs: shared.read(&ids, wanted, tags.as_deref()),
            removed: removed.into_iter().map(rule_id).collect(),
            more,
        }
    }

    fn facts_of(&self, ids: &[RuleJobId], wanted: FactMask) -> Vec<JobFacts> {
        match self.shared.tags(wanted) {
            Ok(tags) => self.shared.read(&queue_ids(ids), wanted, tags.as_deref()),
            Err(TagsAway) => Vec::new(),
        }
    }
}
