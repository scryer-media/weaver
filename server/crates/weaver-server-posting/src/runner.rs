// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The posting runner: one task that sleeps until it is rung, then runs the
// oldest queued job to its end on a blocking thread, and looks again. It is
// rung by an action on a job, the switch, a rebuilt news client, and a disk
// reading while a job waits for room. A look that finds nothing to run
// writes nothing and publishes nothing.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};

use std::sync::Arc;
use std::sync::atomic::Ordering;
use weaver_server_disk::store::Location;

use tokio::sync::watch;
use weaver_nntp::NntpClient;
use weaver_posting::{
    ArchivePassword, CHECKPOINT_FORMAT_VERSION, CHECKPOINT_FORMATS_READ, JobContext, JobError,
    JobPlan, PLAN_FORMATS_READ, PostCheckpoint, PostJobError, PostingBuffer, ResumeError,
    ResumeSink, RunOptions, SaveFault, SourceFiles, decode_plan, run_job,
};
use weaver_server_db::persistence::StateError;
use weaver_server_disk::operations::disk::{OnDemandSpace, StorageCapacity, StorageRoot};
use weaver_server_disk::operations::room_wait::Disk;
use weaver_server_disk::operations::start_rule::{StartRefused, StartRule, StartWait};
use weaver_server_posting_store::store::StartedQueued;
use weaver_server_posting_store::{
    JobFailure, JobFailureReason, PasswordUnreadable, PostingCode, Settle, UploadCounters,
    UploadErrorCode, UploadKind, UploadStatus,
};

use crate::activity::UploadChange;
use crate::files;
use crate::lanes::{LiveLanes, job_servers};
use crate::service::{
    Inner, LiveJob, StopReason, delete_staging, failure, failure_detail, staging_of,
};
use crate::sizing::{PlanSize, held_on_disk, staging_left};
use crate::sources::{JobFolder, StagingFolder};

// What a look at the queue came to.
enum Turn {
    // Nothing to run.
    Idle,
    // A job ran, or was moved on: look again.
    Again,
    // The oldest job waits for room on its disk.
    WaitDisk,
}

// A job ready to start, and what it runs over.
struct Ready {
    id: u64,
    plan: JobPlan,
    // The last checkpoint saved, if any.
    checkpoint: Option<PostCheckpoint>,
    // The password its archive is encrypted with; none when it is not, or
    // when the password is gone, which fails the run.
    password: Option<ArchivePassword>,
    base: UploadCounters,
    // The job never started before: nothing under its id on disk is its.
    first: bool,
    // What its staging must still take, and what its row says of that.
    need: u64,
    recorded: u64,
    // The staging folder its row records, for a job that started before.
    staging: Option<PathBuf>,
    // Where a first start stages now, when not under the intermediate
    // folder.
    aside: Option<PathBuf>,
    client: Arc<NntpClient>,
    connections: usize,
    // The ids of the servers the job chose, in its order; empty for every
    // server that may post. Its lanes keep to them across every switch.
    chosen: Vec<u32>,
}

enum Pick {
    Idle,
    Again,
    Ready(Box<Ready>),
}

// Why a run did not post its job.
pub(crate) enum Failure {
    Job(JobError),
    Nzb(std::io::Error),
    Panicked(tokio::task::JoinError),
}

pub(crate) struct RunEnd {
    pub(crate) outcome: Result<(String, u64, [u8; 32]), Failure>,
    // A run that settles Failed after a server accepted some of its
    // articles: the NZB of those, written at `files::failed_nzb_path`.
    pub(crate) failed_nzb: Option<(String, u64, [u8; 32])>,
    // The articles that NZB lists.
    pub(crate) failed_articles: u64,
}

// The folders one run writes in: the staging folder the job recorded at
// its first start, and the data folder as the settings name it now.
#[derive(Clone)]
pub(crate) struct RunFolders {
    pub(crate) staging: PathBuf,
    pub(crate) data: PathBuf,
}

// The runner's wait for room on every disk a walk kept a job for: each
// root's, and each staging folder that lies on none of theirs. Any of them
// gaining room for what a job kept there needs makes a walk due. Each is
// keyed by its disk, so a job kept is one lookup however many wait.
struct DiskWait {
    capacity: Option<Arc<StorageCapacity>>,
    reserve: u64,
    roots: HashMap<StorageRoot, RootWait>,
    paths: HashMap<Location, PathWait>,
}

// The wait on one root's disk, and whether the walk under way kept a job
// for it.
struct RootWait {
    wait: StartWait,
    kept: bool,
}

// The wait on a folder off the roots' disks, with the least a job kept
// there needs on it, and whether the walk under way kept a job for it.
struct PathWait {
    need: u64,
    kept: bool,
}

impl DiskWait {
    // The rule a job whose staging lies on `root`'s disk starts by.
    fn rule_on(&self, root: StorageRoot) -> StartRule {
        StartRule {
            working: root,
            output: root,
            reserve: self.reserve,
        }
    }

    fn held(&self) -> Option<&Arc<StorageCapacity>> {
        self.capacity
            .as_ref()
            .filter(|_| !self.paths.is_empty() || self.roots.values().any(|root| root.wait.held()))
    }

    fn release(&mut self) {
        self.release_where(|_| true, |_| true);
    }

    // Stop waiting on the roots and folders `root` and `path` pick.
    fn release_where(
        &mut self,
        root: impl Fn(&RootWait) -> bool,
        path: impl Fn(&PathWait) -> bool,
    ) {
        let Some(capacity) = self.capacity.clone() else {
            return;
        };
        let reserve = self.reserve;
        self.roots.retain(|&on, waiting| {
            if !root(waiting) {
                return true;
            }
            let rule = StartRule {
                working: on,
                output: on,
                reserve,
            };
            waiting.wait.wait(&capacity, rule, false);
            false
        });
        self.paths.retain(|on, waiting| {
            if !path(waiting) {
                return true;
            }
            capacity.release_path(on);
            false
        });
    }

    // A walk begins: no disk has a job kept for it yet.
    fn begin(&mut self) {
        for root in self.roots.values_mut() {
            root.kept = false;
        }
        for path in self.paths.values_mut() {
            path.kept = false;
        }
    }

    // A walk ended with jobs kept: the disks it kept none for are no
    // longer waited on. A walk that kept none leaves the waits as they are.
    fn settle(&mut self) {
        let kept =
            self.roots.values().any(|root| root.kept) || self.paths.values().any(|path| path.kept);
        if kept {
            self.release_where(|root| !root.kept, |path| !path.kept);
        }
    }

    // A job was refused on `disk`: the queue waits on that disk, and each
    // later job kept there lowers what wakes it.
    fn kept(&mut self, capacity: &StorageCapacity, disk: &Disk, refused: StartRefused) {
        match disk {
            Disk::Root(root) => {
                let rule = self.rule_on(*root);
                let waiting = self.roots.entry(*root).or_insert_with(|| RootWait {
                    wait: StartWait::default(),
                    kept: false,
                });
                waiting.kept = true;
                waiting.wait.kept(capacity, rule, refused);
            }
            Disk::Path(path) => {
                let need = refused.figures().0.unwrap_or(0);
                match self.paths.get_mut(path) {
                    Some(waiting) => {
                        waiting.need = waiting.need.min(need);
                        waiting.kept = true;
                    }
                    None => {
                        capacity.hold_path(path);
                        self.paths
                            .insert(path.clone(), PathWait { need, kept: true });
                    }
                }
            }
        }
    }

    // A disk rang while the queue waits: whether a walk is due.
    fn ring(&mut self, capacity: &StorageCapacity) -> bool {
        let reserve = self.reserve;
        let path_room = self.paths.iter().any(|(on, waiting)| {
            capacity.path_look(on).is_some_and(|look| {
                look.good
                    && look
                        .shown
                        .is_some_and(|free| free.saturating_sub(reserve) >= waiting.need)
            })
        });
        let mut root_room = false;
        for (&on, waiting) in &mut self.roots {
            let rule = StartRule {
                working: on,
                output: on,
                reserve,
            };
            root_room |= waiting.wait.ring(capacity, rule);
        }
        path_room || root_room
    }
}

// How often a running job's staging folder is measured, so its start's
// promise on the disk is drawn down as the staging lands, not held whole
// until the run ends while the disk's readings already show those bytes.
const LANDED_EVERY: std::time::Duration = std::time::Duration::from_secs(2);

// A run's promise on its staging disk, drawn down as its staging lands.
pub(crate) struct Landing {
    pub(crate) capacity: Arc<StorageCapacity>,
    pub(crate) rule: StartRule,
    // What is still promised.
    pub(crate) promised: u64,
    // What the folder held as the run began, and what landed past it, as
    // last told to the disk.
    pub(crate) from: u64,
    pub(crate) seen: u64,
}

impl Landing {
    // The folder holds `held` now: what grew since it was last measured
    // landed, from the promise while it lasts and unpromised past it.
    pub(crate) fn report(&mut self, held: u64) {
        let now = held.saturating_sub(self.from);
        let grew = now.saturating_sub(self.seen);
        if grew == 0 {
            return;
        }
        self.seen = now;
        let promised = grew.min(self.promised);
        self.promised -= promised;
        self.capacity
            .ledger(self.rule.working)
            .landed(promised, grew - promised);
    }
}

// The most queued jobs that started one read of the queue gives a walk.
const STARTED_PAGE: usize = 256;

// One walk's view of the queue, taken oldest first: the oldest job that
// never started that the walk's room bound allows, and a page of those
// that started. Each is read once and read again only when used up, or,
// for the first kind, when the bound moves. With them, the disk each
// started job's folder lies on, looked up once per folder it lies in, and
// the last refusal the walk met on each disk.
#[derive(Default)]
struct Walk {
    fresh: Option<Option<u64>>,
    started: VecDeque<StartedQueued>,
    started_end: bool,
    keys: Vec<(Location, Option<Disk>)>,
    refusals: Vec<(Disk, StartRefused)>,
}

impl Walk {
    // Read what the walk has used up, past job `after`.
    async fn fill(&mut self, inner: &Arc<Inner>, fits: Option<u64>, after: u64) -> Result<(), ()> {
        let fresh = self.fresh.is_none();
        let started = self.started.is_empty() && !self.started_end;
        if !fresh && !started {
            return Ok(());
        }
        let reading = Arc::clone(inner);
        let read = tokio::task::spawn_blocking(move || {
            let next = if fresh {
                Some(reading.store.next_queued(UploadKind::Usenet, fits, after)?)
            } else {
                None
            };
            let page = if started {
                Some(
                    reading
                        .store
                        .started_queued(UploadKind::Usenet, after, STARTED_PAGE)?,
                )
            } else {
                None
            };
            Ok::<_, StateError>((next, page))
        })
        .await;
        match read {
            Ok(Ok((next, page))) => {
                if let Some(next) = next {
                    self.fresh = Some(next);
                }
                if let Some(page) = page {
                    self.started_end = page.len() < STARTED_PAGE;
                    self.started.extend(page);
                }
                Ok(())
            }
            Ok(Err(error)) => {
                tracing::warn!(%error, "the posting queue could not be read");
                Err(())
            }
            Err(error) => {
                tracing::warn!(%error, "the posting queue task ended early");
                Err(())
            }
        }
    }

    // The oldest job left, taken: its id, and its row when it started.
    fn next(&mut self) -> Option<(u64, Option<StartedQueued>)> {
        let fresh = self.fresh.flatten();
        let started = self.started.front().map(|job| job.id);
        match (fresh, started) {
            (None, None) => None,
            (Some(fresh), started) if started.is_none_or(|started| fresh < started) => {
                self.fresh = None;
                Some((fresh, None))
            }
            _ => self.started.pop_front().map(|job| (job.id, Some(job))),
        }
    }

    // The room bound for jobs that never started moved: the oldest one is
    // read again.
    fn fits_moved(&mut self) {
        self.fresh = None;
    }

    // The disk the folder holding `staging` lies on, looked up once per
    // walk; `None` while that is not known.
    async fn key(&mut self, capacity: &StorageCapacity, staging: &str) -> Option<DiskKey> {
        let staging = Location::from_text(staging);
        let folder = staging.parent().unwrap_or(staging);
        if let Some((_, disk)) = self.keys.iter().find(|(held, _)| *held == folder) {
            return disk.clone().map(DiskKey);
        }
        let disk = Disk::look_up(capacity, &folder).await;
        self.keys.push((folder, disk.clone()));
        disk.map(DiskKey)
    }

    // A job was refused on `key`'s disk: the latest refusal there bounds
    // the started jobs looked at after it.
    fn refused(&mut self, key: DiskKey, refused: StartRefused) {
        match self.refusals.iter_mut().find(|(disk, _)| *disk == key.0) {
            Some((_, held)) => *held = refused,
            None => self.refusals.push((key.0, refused)),
        }
    }

    // The refusal a started job on `key`'s disk that needs `need` meets,
    // known without reading it: the room or size a refusal there showed is
    // less than it needs, or no fresh reading was found. A job whose need
    // is not known since it started (0) is always read.
    fn passed_over(&self, key: &DiskKey, need: u64) -> Option<StartRefused> {
        if need == 0 {
            return None;
        }
        let (_, refused) = self.refusals.iter().find(|(disk, _)| *disk == key.0)?;
        match *refused {
            StartRefused::Short {
                room: Some(room), ..
            } => (need > room).then_some(StartRefused::Short {
                need,
                room: Some(room),
            }),
            StartRefused::Short { room: None, .. } => {
                Some(StartRefused::Short { need, room: None })
            }
            StartRefused::TooSmall { most, .. } => {
                (need > most).then_some(StartRefused::TooSmall { need, most })
            }
        }
    }
}

// The disk the folder holding a started job's staging lies on: a root's, or
// that folder's own when it lies on none of theirs.
#[derive(Clone)]
struct DiskKey(Disk);

impl DiskKey {
    // The disk the job whose staging is `staging` waits on: the root's, or
    // its own folder's.
    fn job_disk(&self, staging: &str) -> Disk {
        match &self.0 {
            Disk::Root(root) => Disk::Root(*root),
            Disk::Path(_) => Disk::Path(Location::from_text(staging)),
        }
    }
}

// The disk a job's staging lands on: with no folder given the intermediate
// root's, where a job that never started stages, else the disk that folder
// lies on, a root's or its own. A folder whose disk cannot be told now is
// read on its own.
async fn staging_disk(capacity: &StorageCapacity, staging: Option<&Path>) -> Disk {
    match staging {
        None => Disk::Root(StorageRoot::Intermediate),
        Some(dir) => {
            let dir = Location::local(dir);
            Disk::look_up(capacity, &dir)
                .await
                .unwrap_or(Disk::Path(dir))
        }
    }
}

// A start of `need` bytes judged on `disk`: promised on a root's ledger
// when it fits there, or judged by a fresh reading of a folder off the
// roots' disks, which has no ledger. The rule and what was promised.
async fn book(
    disk: &DiskWait,
    capacity: &StorageCapacity,
    on: &Disk,
    need: u64,
) -> Result<(StartRule, (u64, u64)), Option<StartRefused>> {
    match on {
        Disk::Root(root) => {
            let rule = disk.rule_on(*root);
            rule.book_on(capacity, *root, need, need)
                .map(|booked| (rule, booked))
                .map_err(|answer| StartRefused::of(answer, need))
        }
        Disk::Path(dir) => {
            let room = match StorageCapacity::path_space(Some(capacity), dir.clone()).await {
                OnDemandSpace::Read(space) => {
                    Some(space.available_bytes.saturating_sub(disk.reserve))
                }
                _ => None,
            };
            match room {
                Some(room) if room >= need => Ok((disk.rule_on(StorageRoot::Intermediate), (0, 0))),
                room => Err(Some(StartRefused::Short { need, room })),
            }
        }
    }
}

pub(crate) async fn run(inner: Arc<Inner>) {
    let mut nntp = inner.env.nntp_changes.clone();
    let mut disk = DiskWait {
        capacity: inner.env.capacity.clone(),
        reserve: inner.env.reserve,
        roots: HashMap::new(),
        paths: HashMap::new(),
    };
    let mut buffer: Option<Arc<PostingBuffer>> = None;
    loop {
        if inner.stopping.load(Ordering::Acquire) {
            break;
        }
        if inner.enabled.load(Ordering::Acquire) {
            let turned = turn(&inner, &mut buffer, &mut disk, &mut nntp).await;
            inner
                .looks
                .send_modify(|looks| *looks = looks.wrapping_add(1));
            match turned {
                Turn::Again => continue,
                Turn::Idle => {
                    // Nothing is left to run: the buffer goes.
                    buffer = None;
                    disk.release();
                }
                Turn::WaitDisk => disk.settle(),
            }
        } else {
            buffer = None;
            disk.release();
        }
        if inner.stopping.load(Ordering::Acquire) {
            break;
        }
        wait(&inner, &mut nntp, &mut disk).await;
    }
    disk.release();
}

// Sleep until there may be something to do.
async fn wait(inner: &Arc<Inner>, nntp: &mut Option<watch::Receiver<u64>>, disk: &mut DiskWait) {
    loop {
        let held = disk.held().cloned();
        let rung = async {
            match &held {
                Some(capacity) => capacity.rung().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = inner.wake.notified() => return,
            moved = changed(nntp) => {
                if !moved {
                    *nntp = None;
                    continue;
                }
                // A rebuilt client may have a server that posts: jobs held
                // for want of one go back to the queue.
                if inner.enabled.load(Ordering::Acquire)
                    && inner.held_for_servers.load(Ordering::Acquire)
                {
                    requeue_held(inner).await;
                    return;
                }
            }
            () = rung => {
                if let Some(capacity) = &held
                    && disk.ring(capacity)
                {
                    return;
                }
            }
        }
    }
}

// The client count moved: `false` once its sender is gone.
async fn changed(nntp: &mut Option<watch::Receiver<u64>>) -> bool {
    match nntp {
        Some(receiver) => receiver.changed().await.is_ok(),
        None => std::future::pending().await,
    }
}

async fn requeue_held(inner: &Arc<Inner>) {
    let held = Arc::clone(inner);
    let requeued = tokio::task::spawn_blocking(move || {
        let mut control = held.control();
        let recovered = held.recover(&mut control);
        // Which jobs went back is not read.
        held.changed(UploadChange::All);
        recovered
    })
    .await;
    match requeued {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::warn!(%error, "held posting jobs could not be queued again"),
        Err(error) => tracing::warn!(%error, "the posting requeue task ended early"),
    }
}

async fn turn(
    inner: &Arc<Inner>,
    buffer: &mut Option<Arc<PostingBuffer>>,
    disk: &mut DiskWait,
    nntp: &mut Option<watch::Receiver<u64>>,
) -> Turn {
    // The staging the run writes is promised on its disk before it starts.
    // As a download start does, a job that does not fit is passed over for
    // the oldest after it that does: one that needs less than the room the
    // refusal showed, or less than the most the disk ever holds. Without a
    // fresh reading nothing starts. Once none fits, the queue waits for the
    // disk. A refusal bounds only the jobs that stage on its disk: one on
    // the disk a first start stages on bounds the jobs that never started,
    // and every job that started is looked at on its own disk.
    //
    // A started job is passed over unread when a job refused earlier in the
    // walk showed its disk has less room than the job's row says it needs:
    // it waits on that disk as if it was refused, and only the first such
    // job per disk is read in full.
    let mut fits = None::<u64>;
    let mut after = 0;
    let mut first = true;
    let mut walk = Walk::default();
    disk.begin();
    let (ready, rule, booked) = loop {
        if let Err(()) = walk.fill(inner, fits, after).await {
            return Turn::Idle;
        }
        let Some((id, started)) = walk.next() else {
            return if first { Turn::Idle } else { Turn::WaitDisk };
        };
        after = id;
        if let (Some(started), Some(capacity)) = (&started, disk.capacity.clone())
            && let Some(key) = walk.key(&capacity, &started.staging_dir).await
            && let Some(refused) = walk.passed_over(&key, started.staging_bytes)
        {
            let on = key.job_disk(&started.staging_dir);
            disk.kept(&capacity, &on, refused);
            first = false;
            continue;
        }
        let picking = Arc::clone(inner);
        let ready = match tokio::task::spawn_blocking(move || pick(&picking, id)).await {
            Ok(Ok(Pick::Ready(ready))) => *ready,
            Ok(Ok(Pick::Idle)) if !first => return Turn::WaitDisk,
            Ok(Ok(Pick::Idle)) => return Turn::Idle,
            Ok(Ok(Pick::Again)) => return Turn::Again,
            Ok(Err(error)) => {
                tracing::warn!(%error, "the posting queue could not be read");
                return Turn::Idle;
            }
            Err(error) => {
                tracing::warn!(%error, "the posting queue task ended early");
                return Turn::Idle;
            }
        };
        let need = ready.need;
        let Some(capacity) = disk.capacity.clone() else {
            break (ready, disk.rule_on(StorageRoot::Intermediate), (0, 0));
        };
        let on = staging_disk(
            &capacity,
            ready.staging.as_deref().or(ready.aside.as_deref()),
        )
        .await;
        match book(disk, &capacity, &on, need).await {
            Ok((rule, booked)) => {
                disk.release();
                break (ready, rule, booked);
            }
            Err(refused) => {
                let Some(refused) = refused else {
                    return Turn::WaitDisk;
                };
                tracing::info!(
                    id = ready.id,
                    need,
                    ?refused,
                    "a posting job waits for room for its staging"
                );
                disk.kept(&capacity, &on, refused);
                first = false;
                let key = match ready.staging.as_deref() {
                    None => Some(DiskKey(on.clone())),
                    Some(dir) => walk.key(&capacity, &dir.to_string_lossy()).await,
                };
                if let Some(key) = key {
                    walk.refused(key, refused);
                }
                // What a job that ran before still needs is known now: the
                // pick passes it over by it until it starts again.
                if need != ready.recorded {
                    let writing = Arc::clone(inner);
                    let id = ready.id;
                    let written = tokio::task::spawn_blocking(move || {
                        writing.store.set_staging_left(id, need)
                    })
                    .await;
                    if !matches!(written, Ok(Ok(()))) {
                        tracing::warn!(id, "a posting job's staging need could not be saved");
                        return Turn::WaitDisk;
                    }
                }
                if on != staging_disk(&capacity, ready.aside.as_deref()).await {
                    continue;
                }
                let bound = match refused {
                    StartRefused::Short {
                        room: Some(room), ..
                    } => room,
                    StartRefused::TooSmall { most, .. } => most,
                    StartRefused::Short { room: None, .. } => return Turn::WaitDisk,
                };
                // Each job looked at next needs less than this one did.
                let Some(less) = need.checked_sub(1) else {
                    return Turn::WaitDisk;
                };
                fits = Some(bound.min(less).min(fits.unwrap_or(u64::MAX)));
                walk.fits_moved();
            }
        }
    };
    let give_back = |disk: &DiskWait| {
        if let Some(capacity) = &disk.capacity {
            rule.give_back(capacity, booked.0, booked.1);
        }
    };

    let memory = (inner.env.memory)();
    let buffer =
        Arc::clone(buffer.get_or_insert_with(|| Arc::new(PostingBuffer::new(memory.buffer_bytes))));
    let starting = Arc::clone(inner);
    let (id, base) = (ready.id, ready.base);
    let started = tokio::task::spawn_blocking(move || {
        let mut control = starting.control();
        if !starting.enabled.load(Ordering::Acquire) || starting.stopping.load(Ordering::Acquire) {
            return Ok(None);
        }
        let began = weaver_posting::Clock::now(&*starting.env.clock);
        // The folders as the settings name them at this start. A job keeps
        // the staging folder it recorded at its first start for its whole
        // life; a later change of the intermediate folder moves only jobs
        // that have not started.
        let folders = (starting.env.folders)();
        let fresh = folders.staging_dir(id);
        let Some(staging) =
            starting
                .store
                .start(id, starting.env.clock.unix_ms(), &fresh.to_string_lossy())?
        else {
            return Ok(None);
        };
        let live = Arc::new(LiveJob::new(id, base, began));
        control.running = Some(Arc::clone(&live));
        starting.refresh_activity(&control);
        drop(control);
        let folders = RunFolders {
            staging: PathBuf::from(staging),
            data: folders.data,
        };
        Ok::<_, StateError>(Some((live, folders)))
    })
    .await;
    let (live, folders) = match started {
        Ok(Ok(Some(started))) => started,
        Ok(Ok(None)) => {
            give_back(disk);
            return Turn::Again;
        }
        Ok(Err(error)) => {
            tracing::warn!(id, %error, "a posting job could not be started");
            give_back(disk);
            return Turn::Idle;
        }
        Err(error) => {
            tracing::warn!(id, %error, "the posting start task ended early");
            give_back(disk);
            return Turn::Idle;
        }
    };
    inner.changed(UploadChange::Job(id));
    // The promise is drawn down as the staging lands, from what the folder
    // held as the run began.
    let mut landing = match &disk.capacity {
        Some(capacity) if booked.0 > 0 => {
            let dir = folders.staging.clone();
            let from = tokio::task::spawn_blocking(move || held_on_disk(&dir))
                .await
                .unwrap_or(0);
            Some(Landing {
                capacity: Arc::clone(capacity),
                rule,
                promised: booked.0,
                from,
                seen: 0,
            })
        }
        _ => None,
    };
    let mut measure = tokio::time::interval(LANDED_EVERY);
    measure.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    measure.reset();

    let lanes = Arc::new(LiveLanes::new(
        Arc::clone(&inner.env.nntp),
        Arc::clone(&ready.client),
        Arc::clone(&live),
        ready.chosen.clone(),
    ));
    let running = Arc::clone(inner);
    let run_live = Arc::clone(&live);
    let run_folders = folders.clone();
    let run_lanes = Arc::clone(&lanes);
    let mut running = tokio::task::spawn_blocking(move || {
        execute(
            &running,
            &run_live,
            ready,
            &run_folders,
            &buffer,
            memory.par2_bytes,
            &run_lanes,
        )
    });
    // While the job runs, each rebuilt client is told to its lanes, which
    // switch when it changes what the job posts to.
    let end = loop {
        tokio::select! {
            end = &mut running => break end,
            _ = measure.tick(), if landing.is_some() => {
                let dir = folders.staging.clone();
                if let Ok(held) =
                    tokio::task::spawn_blocking(move || held_on_disk(&dir)).await
                    && let Some(landing) = &mut landing
                {
                    landing.report(held);
                }
            }
            moved = changed(nntp) => {
                if moved {
                    lanes.notice();
                    // The change is spent here, not in the queue's wait:
                    // jobs held for want of a server go back to the queue.
                    if inner.enabled.load(Ordering::Acquire)
                        && inner.held_for_servers.load(Ordering::Acquire)
                    {
                        requeue_held(inner).await;
                    }
                } else {
                    *nntp = None;
                }
            }
        }
    };
    let end = end.unwrap_or_else(|error| RunEnd {
        outcome: Err(Failure::Panicked(error)),
        failed_nzb: None,
        failed_articles: 0,
    });

    let finishing = Arc::clone(inner);
    if let Err(error) =
        tokio::task::spawn_blocking(move || finish(&finishing, &live, &folders, end)).await
    {
        tracing::warn!(id, %error, "the posting settle task ended early");
    }
    match landing {
        Some(landing) => rule.give_back(&landing.capacity, landing.promised, booked.1),
        None => give_back(disk),
    }
    inner.changed(UploadChange::Job(id));
    Turn::Again
}

// Queued job `id`, the walk's next, with what it runs over; or why it does
// not run now.
fn pick(inner: &Inner, id: u64) -> Result<Pick, StateError> {
    let row = inner.store.job(id)?;
    // The walk read it as queued; a job paused, removed or started since is
    // left alone, and the queue is walked again.
    if row
        .as_ref()
        .is_none_or(|row| row.status != UploadStatus::Queued)
    {
        return Ok(Pick::Again);
    }
    let chosen = row
        .as_ref()
        .map(|row| row.servers.clone())
        .unwrap_or_default();
    let client = (inner.env.nntp)();
    let (servers, connections) = client
        .as_deref()
        .map(|client| job_servers(&chosen, client))
        .unwrap_or_default();
    let Some(client) = client.filter(|_| !servers.is_empty() && connections > 0) else {
        let _control = inner.control();
        if !chosen.is_empty() {
            // None of the servers this job chose may post: it is held until
            // one may, and the queue goes on to the next job.
            inner.store.set_status(
                id,
                &[UploadStatus::Queued],
                UploadStatus::Held,
                Some((
                    PostingCode::NoServer.into(),
                    "none of the news servers the job chose may be posted to".to_owned(),
                )),
            )?;
            inner.held_for_servers.store(true, Ordering::Release);
            inner.changed(UploadChange::Job(id));
            return Ok(Pick::Again);
        }
        // No server may post: every queued usenet job is held until one may.
        inner.store.move_all(
            UploadKind::Usenet,
            &[UploadStatus::Queued],
            UploadStatus::Held,
            Some((
                PostingCode::NoServer.into(),
                "no news server may be posted to".to_owned(),
            )),
            None,
        )?;
        inner.held_for_servers.store(true, Ordering::Release);
        // Which jobs were queued is not read.
        inner.changed(UploadChange::All);
        return Ok(Pick::Idle);
    };
    let state = match inner.store.load_state(id)? {
        Some(saved) => decode_saved(saved),
        None => Err(StateUnreadable::Missing),
    };
    let (plan, checkpoint) = match state {
        Ok(state) => state,
        Err(why) => {
            settle_unreadable(inner, id, &why)?;
            return Ok(Pick::Again);
        }
    };
    // Read by the job's key, only for an archive that needs it.
    let password = match &plan.archive {
        Some(archive) if archive.encrypted => match inner.store.archive_password(id)? {
            None => None,
            Some(Ok(password)) => Some(ArchivePassword {
                in_nzb: password.place.in_nzb(),
                text: password.text,
            }),
            // No later look reads it: the queue goes on to the next job.
            Some(Err(why)) => {
                settle_unreadable(inner, id, &StateUnreadable::Password(why))?;
                return Ok(Pick::Again);
            }
        },
        _ => None,
    };
    let (base, staging, recorded) = row
        .map(|row| (row.counters, row.staging_dir, row.staging_bytes))
        .unwrap_or_default();
    let need = match &staging {
        // A recovery run cut short by a hard kill leaves its in-progress
        // outputs behind. None of them is resumed from, so they go before
        // the room on the disk is read.
        Some(dir) => {
            let dir = Path::new(dir);
            files::remove_recovery_residue(dir);
            staging_left(&plan, checkpoint.as_ref(), dir)
        }
        None => PlanSize::of(&plan).staging_bytes(),
    };
    Ok(Pick::Ready(Box::new(Ready {
        id,
        plan,
        checkpoint,
        password,
        base,
        first: staging.is_none(),
        need,
        recorded,
        staging: staging.map(PathBuf::from),
        aside: (inner.env.folders)().staging_aside(),
        client,
        connections,
        chosen,
    })))
}

// Job `id`, picked, has a saved state that cannot be read: it fails as
// POSTING_STATE_UNREADABLE. A job cancelled, paused or removed since it
// was picked is no longer the pick's to settle, and is left as it is.
pub(crate) fn settle_unreadable(
    inner: &Inner,
    id: u64,
    why: &StateUnreadable,
) -> Result<(), StateError> {
    let control = inner.control();
    let row = inner.store.job(id)?;
    let Some(row) = row.filter(|row| row.status == UploadStatus::Queued) else {
        return Ok(());
    };
    // The settle drops the job's state, so the staging it names goes
    // first, from whatever part of that state still decodes.
    if let Some(staging) = staging_of(&row) {
        delete_staging(inner, id, &staging);
    }
    inner.store.settle(
        id,
        Settle {
            status: UploadStatus::Failed,
            settled_at: inner.env.clock.unix_ms(),
            counters: row.counters,
            totals: None,
            error: Some((PostingCode::StateUnreadable.into(), why.to_string())),
            failure: None,
            nzb: None,
        },
    )?;
    inner.refresh_activity(&control);
    inner.changed(UploadChange::Job(id));
    Ok(())
}

// Why a job's saved state cannot be resumed from.
#[derive(Debug, PartialEq, thiserror::Error)]
pub(crate) enum StateUnreadable {
    #[error("the job has no saved state")]
    Missing,
    #[error("the saved plan is format {0}")]
    PlanFormat(i64),
    #[error("the saved plan: {0}")]
    Plan(#[source] ResumeError),
    #[error("the saved checkpoint is format {0}")]
    CheckpointFormat(i64),
    #[error("the saved checkpoint: {0}")]
    Checkpoint(#[source] ResumeError),
    #[error("the saved archive password: {0}")]
    Password(#[source] PasswordUnreadable),
}

// A job's saved plan and checkpoint, each decoded under its own format
// version. Either one unreadable leaves the job unable to resume.
fn decode_saved(
    saved: weaver_server_posting_store::SavedState,
) -> Result<(JobPlan, Option<PostCheckpoint>), StateUnreadable> {
    if !PLAN_FORMATS_READ
        .iter()
        .any(|&format| i64::from(format) == saved.plan_format)
    {
        return Err(StateUnreadable::PlanFormat(saved.plan_format));
    }
    let plan = decode_plan(&saved.plan).map_err(StateUnreadable::Plan)?;
    let checkpoint = match saved.checkpoint {
        None => None,
        Some((format, _))
            if !CHECKPOINT_FORMATS_READ
                .iter()
                .any(|&read| i64::from(read) == format) =>
        {
            return Err(StateUnreadable::CheckpointFormat(format));
        }
        Some((_, bytes)) => {
            Some(PostCheckpoint::decode(&bytes, &plan).map_err(StateUnreadable::Checkpoint)?)
        }
    };
    Ok((plan, checkpoint))
}

// The sink a run saves its checkpoint to: the checkpoint, the row's
// counters, and its status as the engine moves it (Posting, then Checking
// while every article is sent and checks remain), in one write. The plan
// is never written again.
fn sink(inner: Arc<Inner>, live: Arc<LiveJob>) -> ResumeSink {
    Arc::new(move |checkpoint: &PostCheckpoint| {
        let phase = live.engine_phase();
        let status = live.set_phase(phase).then_some(phase);
        let bytes = match checkpoint.encode() {
            Ok(bytes) => bytes,
            Err(error) => {
                tracing::warn!(id = live.id, %error, "a posting job's state could not be saved");
                return Err(SaveFault::Encode);
            }
        };
        let counters = live.counters(&inner.env.clock);
        let saved =
            inner
                .store
                .save_progress(live.id, CHECKPOINT_FORMAT_VERSION, bytes, counters, status);
        if status.is_some() {
            inner.changed(UploadChange::Job(live.id));
        }
        saved.map_err(|error| {
            tracing::warn!(id = live.id, %error, "a posting job's state could not be saved");
            SaveFault::Write
        })
    })
}

// Run the job's plan over the servers that may post, then write its NZB.
fn execute(
    inner: &Arc<Inner>,
    live: &Arc<LiveJob>,
    ready: Ready,
    folders: &RunFolders,
    buffer: &PostingBuffer,
    par2_bytes: usize,
    lanes: &LiveLanes,
) -> RunEnd {
    let Ready {
        mut plan,
        checkpoint,
        password,
        first,
        connections,
        ..
    } = ready;
    let lane_count = plan.settings.lane_count;
    // The run takes no more lanes than the servers have connections, and
    // keeps its staging when it is stopped, so a pause, hold or restart
    // resumes from it. A settled run's staging is deleted by the service
    // whenever the job settles, and on remove.
    plan.settings.lane_count = lane_count.min(connections).max(1);
    plan.settings.keep_staging = true;
    // A job's first start owns its id's staging folder and NZB path: what
    // an earlier job of the same id left there (after a restore resets the
    // jobs) is not resumed from or kept.
    if first {
        files::clear_leftovers(
            &folders.staging,
            &[
                files::nzb_path(&folders.data, live.id),
                files::failed_nzb_path(&folders.data, live.id),
            ],
        );
    }
    let staging = Arc::new(StagingFolder::new(&folders.staging));
    let mut options = RunOptions::new(staging, par2_bytes);
    options.resume_from = checkpoint;
    options.archive_password = password;
    options.resume_sink = Some(sink(Arc::clone(inner), Arc::clone(live)));
    let context = JobContext {
        lanes,
        clock: &*inner.env.clock,
        buffer,
        progress: &live.progress,
        cancel: &live.cancel,
    };
    let source: Arc<dyn SourceFiles> = Arc::new(JobFolder::new(&plan.base));
    let run = run_job(&plan, &source, &options, &context);
    let mut failed_nzb = None;
    let outcome = match run.outcome {
        Ok(posted) => files::write_nzb(&folders.data, live.id, &posted.nzb).map_err(Failure::Nzb),
        Err(error) => {
            // Only a run that settles Failed keeps the NZB of what was
            // accepted: a paused run resumes and writes the whole one.
            if settles_failed(&error)
                && let Some(nzb) = &run.failed_nzb
            {
                match files::write_failed_nzb(&folders.data, live.id, nzb) {
                    Ok(written) => failed_nzb = Some(written),
                    Err(write_error) => {
                        tracing::warn!(id = live.id, %write_error, "a failed posting job's NZB could not be written");
                    }
                }
            }
            Err(Failure::Job(error))
        }
    };
    RunEnd {
        outcome,
        failed_articles: if failed_nzb.is_some() {
            run.failed_articles
        } else {
            0
        },
        failed_nzb,
    }
}

// Whether `finish` settles a run that ended with `error` as Failed.
fn settles_failed(error: &JobError) -> bool {
    !matches!(
        error,
        JobError::Cancelled
            | JobError::Post(
                PostJobError::StateSaveFailed(_) | PostJobError::ServersRefused { .. }
            )
    )
}

// Write how a run ended.
pub(crate) fn finish(inner: &Inner, live: &LiveJob, folders: &RunFolders, end: RunEnd) {
    let id = live.id;
    let mut control = inner.control();
    control.running = None;
    let mut counters = live.counters(&inner.env.clock);
    // A failed job counts as posted the articles its NZB lists.
    if end.failed_nzb.is_some() {
        counters.posted_articles = end.failed_articles;
    }
    // The job's real size, when the run opened every file: recorded at
    // every end, in place of the estimate it was made with.
    let totals = live.totals();
    let now = inner.env.clock.unix_ms();
    let staging = &folders.staging;
    let settle = |status, error: Option<(UploadErrorCode, String)>, failure, nzb| {
        inner.store.settle(
            id,
            Settle {
                status,
                settled_at: now,
                counters,
                totals,
                error,
                failure,
                nzb,
            },
        )
    };
    // Every settle deletes the staging the job's state lists, read before
    // the settle drops that state.
    let written = match end.outcome {
        Ok(nzb) => {
            delete_staging(inner, id, staging);
            settle(UploadStatus::Posted, None, None, Some(nzb))
        }
        Err(Failure::Job(JobError::Cancelled)) => match live.stop_reason() {
            StopReason::Pause => {
                inner
                    .store
                    .stopped(id, UploadStatus::Paused, counters, totals, None, None)
            }
            StopReason::Cancel => {
                delete_staging(inner, id, staging);
                settle(UploadStatus::Cancelled, None, None, None)
            }
            // The row stays as it is; the next start queues it again.
            StopReason::Shutdown => Ok(()),
            // Posting came on again while the run stopped: back to the
            // queue, and the runner looks again.
            // No server may be posted to: back to the queue, where the job
            // is held as any job is while none may.
            StopReason::NoServer => {
                let written =
                    inner
                        .store
                        .stopped(id, UploadStatus::Queued, counters, totals, None, None);
                inner.wake.notify_one();
                written
            }
            StopReason::Hold | StopReason::None if live.requeues() => {
                let written =
                    inner
                        .store
                        .stopped(id, UploadStatus::Queued, counters, totals, None, None);
                inner.wake.notify_one();
                written
            }
            StopReason::Hold | StopReason::None => {
                inner
                    .store
                    .stopped(id, UploadStatus::Held, counters, totals, None, None)
            }
        },
        // The state could not be saved: paused with its staging kept, so a
        // resume carries on from the last state that was saved.
        Err(Failure::Job(error @ JobError::Post(PostJobError::StateSaveFailed(_)))) => {
            inner.store.stopped(
                id,
                UploadStatus::Paused,
                counters,
                totals,
                Some(failure(&error)),
                None,
            )
        }
        // Every server the job may post to refused it: held with its
        // state and staging kept, until the servers change or the operator
        // resumes it.
        Err(Failure::Job(error @ JobError::Post(PostJobError::ServersRefused { .. }))) => {
            // With the reason, and where the last refusal came.
            let detail = failure_detail(&error);
            let written = inner.store.stopped(
                id,
                UploadStatus::Held,
                counters,
                totals,
                Some(failure(&error)),
                detail.as_ref(),
            );
            inner.held_for_servers.store(true, Ordering::Release);
            written
        }
        Err(Failure::Job(error)) => {
            delete_staging(inner, id, staging);
            let detail = failure_detail(&error);
            if let Some(detail) = &detail {
                warn_failed(id, detail);
            }
            settle(
                UploadStatus::Failed,
                Some(failure(&error)),
                detail,
                end.failed_nzb,
            )
        }
        Err(Failure::Nzb(error)) => {
            delete_staging(inner, id, staging);
            settle(
                UploadStatus::Failed,
                Some((
                    PostingCode::NzbFailed.into(),
                    format!("the NZB could not be written: {error}"),
                )),
                None,
                None,
            )
        }
        Err(Failure::Panicked(error)) => {
            delete_staging(inner, id, staging);
            settle(
                UploadStatus::Failed,
                Some((PostingCode::PostFailed.into(), error.to_string())),
                Some(JobFailure {
                    reason: JobFailureReason::Panicked,
                    last_try: None,
                }),
                None,
            )
        }
    };
    if let Err(error) = written {
        tracing::warn!(id, %error, "how a posting run ended could not be saved");
    }
    inner.refresh_activity(&control);
    drop(control);
    live.mark_ended();
}

// The one warning a failed run logs: its reason and, for a part that was
// not delivered, where its last try went and what came back. The server is
// named by its host only; no login and no NZB is logged.
fn warn_failed(id: u64, failure: &JobFailure) {
    match &failure.last_try {
        Some(last) => tracing::warn!(
            id,
            reason = failure.reason.code(),
            server = last.server.as_deref().unwrap_or("-"),
            message_id = last.message_id.as_deref().unwrap_or("-"),
            stage = last.stage.code(),
            reply_code = last.reply_code,
            reply_text = last.reply_text.as_deref().unwrap_or(""),
            sends = last.sends,
            message_ids = last.message_ids,
            "a posting job's part was not delivered"
        ),
        None => tracing::warn!(id, reason = failure.reason.code(), "a posting job failed"),
    }
}
