// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::cause::InvalidCause;
use super::completion::{Landing, Landings, Placing, Recorded, UnpackStep};
use super::file_work::Working;
use super::intake::Resolving;
use super::live::{LeftRun, LettingGo, Live, runs_closed};
use super::restore::{Attached, Note};
use super::{
    ActionError, FailCause, PeerTerms, StateFault, TICK, TorrentService, ignored_of, load_of,
    locked, state_error,
};
use crate::jobs::JobId;
use crate::persistence::WriteLabel;
use crate::proxies::{ResolvedBy, TorrentScope};
use crate::settings::SeedingPolicy;
use crate::torrents::metrics::FetchOutcome;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::sessions::{
    OPENING, Placements, RouteFailure, RouteKey, RoutePlan, SessionError, SessionView,
};
use crate::torrents::status::{Engine, FilesHeld, Held};
use crate::torrents::store::TorrentStore;
use crate::torrents::{FilePriority, KeptIntent, UnpackEnd};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, PoisonError};
use tokio::sync::watch;
use weaver_server_disk::operations::disk::save_folder::FolderChanged;
use weaver_server_settings::categories::model::resolve_category_config;
use weaver_server_torrent_store::torrents::listed::ListersUnknown;
use weaver_torrent::{Identity, Leave, Session};

// A torrent taken from its session by a pass over the routes: whether it
// goes on in another, or once its route is back, or stops here.
struct Leaving {
    job_id: JobId,
    attached: Attached,
    letting_go: LettingGo,
    moving: Option<Leave>,
}

// The steps of torrents' unpacking ending the settle loop has out, one a
// torrent at most: each a write queued on its torrent's lane, which a held
// graph checkpoint of its job can stand before. Only torrents whose
// unpacking is ending are here, and each for one write.
// Each with whether a settle passed its torrent by while it was out. Every
// step's write answers on one channel these own (`landings`), so a step
// that lands is one receive and one removal.
pub(super) struct UnpackSteps {
    out: HashMap<JobId, (UnpackStep, bool)>,
    to: Landings,
    answers: tokio::sync::mpsc::UnboundedReceiver<Landing>,
}

impl Default for UnpackSteps {
    fn default() -> Self {
        let (to, answers) = tokio::sync::mpsc::unbounded_channel();
        Self {
            out: HashMap::new(),
            to,
            answers,
        }
    }
}

impl UnpackSteps {
    pub(super) fn is_empty(&self) -> bool {
        self.out.is_empty()
    }

    // Where a step queued for these answers.
    pub(super) fn landings(&self) -> Landings {
        self.to.clone()
    }

    pub(super) fn hold(&mut self, step: UnpackStep) {
        self.hold_again(step, false);
    }

    // The next step of a torrent whose last one answered.
    fn hold_again(&mut self, step: UnpackStep, passed_by: bool) {
        let previous = self.out.insert(step.job_id, (step, passed_by));
        debug_assert!(previous.is_none(), "a torrent has one step out at most");
    }

    // Whether a settle passes `job_id` by: a step of it is out. What it was
    // marked for stays with it, and it is looked at once the step is over.
    fn passes_by(&mut self, job_id: JobId) -> bool {
        match self.out.get_mut(&job_id) {
            Some((_, passed_by)) => {
                *passed_by = true;
                true
            }
            None => false,
        }
    }

    // The next step whose write answered, taken out, with whether its
    // torrent was passed by and the answer.
    // An answer for no step out is not one of these, and is passed over.
    pub(super) async fn landed(&mut self) -> (UnpackStep, bool, Recorded) {
        loop {
            // These hold a sender, so the channel never closes under them.
            let Some(Landing { job_id, recorded }) = self.answers.recv().await else {
                return std::future::pending().await;
            };
            if let Some((step, passed_by)) = self.out.remove(&job_id) {
                return (step, passed_by, recorded);
            }
        }
    }
}

/// A torrent route as it stands: the scopes that run on it, with their
/// names, and its session, open or held, once one was asked for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TorrentRoute {
    pub key: RouteKey,
    pub scopes: Vec<(TorrentScope, Option<String>)>,
    pub session: Option<SessionView>,
    /// Why its leg is down, when it is.
    pub down: Option<RouteFailure>,
    /// Who resolves the names its sessions look up.
    pub names: Option<ResolvedBy>,
}

impl TorrentService {
    // Each route's session as it stands, for the exporter: read by the tick,
    // and whenever sessions open or close outside it.
    pub(super) async fn read_sessions(&self) {
        self.inner.sessions.refresh_series().await;
    }

    // `plan`'s route's open session, opened for `opener` when it is not, and
    // read before a torrent runs in it: no publish shows a torrent running
    // on a route whose session it reads as held.
    pub(super) async fn open_session(
        &self,
        plan: &RoutePlan,
        opener: &Identity,
    ) -> Result<Arc<Session>, SessionError> {
        let session = self.inner.sessions.session(plan, opener).await?;
        self.inner.sessions.read_attached(&plan.key).await;
        Ok(session)
    }

    pub(super) fn spawn_tick(&self) {
        let service = self.clone();
        let tick = tokio::spawn(async move {
            let mut interval = tokio::time::interval(TICK);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut reloads = service.inner.sessions.routes().reloads();
            loop {
                tokio::select! {
                    _ = interval.tick() => {}
                    () = service.woken(&mut reloads) => {}
                }
                #[cfg(any(test, feature = "test-support"))]
                let _held = service.inner.tick_hold.lock().await;
                service.tick().await;
            }
        });
        if let Some(before) = self
            .inner
            .tick
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(tick)
        {
            before.abort();
        }
    }

    // Resolves when the tick runs before its interval: the settings changed,
    // a session's leg was revoked, so it opens again at once, or the routes
    // took a saved configuration, so a route held down or failing opens
    // again on it at once.
    pub async fn woken(&self, reloads: &mut Option<watch::Receiver<u64>>) {
        tokio::select! {
            () = self.inner.settings_changed.notified() => {}
            () = self.inner.sessions.revoked() => {}
            () = reloaded(reloads) => {}
        }
    }

    // A session's local service discovery joins its groups on the
    // interfaces up as it opens; each time those change, it joins again on
    // the ones up then.
    pub(super) fn spawn_follow_interfaces(&self) {
        let Some(changes) = self.inner.sessions.routes().interface_changes() else {
            return;
        };
        let service = self.clone();
        self.keep(tokio::spawn(async move {
            service.inner.sessions.follow_interfaces(changes).await;
        }));
    }

    // Each egress's caps and quota state reach the open sessions as they
    // change: a quota crossing its soft or hard cap, a reset, a new period
    // or a saved egress. A session is never closed for it; its uploads
    // trickle or move nothing, and it keeps announcing.
    pub(super) fn spawn_follow_egress_limits(&self) {
        let Some(mut changes) = self.inner.sessions.routes().egress_limit_changes() else {
            return;
        };
        let service = self.clone();
        self.keep(tokio::spawn(async move {
            loop {
                service.inner.sessions.apply_egress_limits();
                if !changes.changed().await {
                    break;
                }
            }
        }));
    }

    // A tracker's answer, and a fetch moving on, are published as the
    // sessions tell them, for the torrents they name alone: the exporter
    // reads them when the views do, not at the next tick.
    pub(super) fn spawn_follow_trackers(&self) {
        let service = self.clone();
        self.keep(tokio::spawn(async move {
            loop {
                let hashes = service.inner.sessions.trackers_changed().await;
                service.publish_hashes(&hashes).await;
            }
        }));
    }

    // The settle loop. It waits in place on no write of a torrent's
    // unpacking ending, which its job's held or retrying graph checkpoint
    // can stand before: it holds each such write it queued in `steps`, and
    // runs what follows one on its own turn once that write answers, the
    // only place a step runs, so one torrent's steps keep their order.
    pub(super) fn spawn_settle(&self) {
        let service = self.clone();
        self.keep(tokio::spawn(async move {
            let mut steps = UnpackSteps::default();
            loop {
                tokio::select! {
                    biased;
                    (step, passed_by, recorded) = steps.landed(), if !steps.is_empty() => {
                        service.settling(true);
                        let job_id = step.job_id;
                        let to = steps.landings();
                        match service.step_landed(job_id, step.into_stage(), recorded, &to).await {
                            Some(next) => steps.hold_again(next, passed_by),
                            None => {
                                // Its unpacking's end is kept: what the settle
                                // that queued the step did after it, done now.
                                service.settle_over(&BTreeSet::from([job_id])).await;
                                // One that a settle passed by while the step
                                // was out is looked at once, now.
                                if passed_by {
                                    service.inner.signal.look(job_id);
                                }
                            }
                        }
                    }
                    () = service.inner.signal.wake.notified() => {
                        service.settling(true);
                        service.settle_with(&mut steps).await;
                    }
                }
                service.settled(!steps.is_empty());
            }
        }));
    }

    #[cfg(any(test, feature = "test-support"))]
    fn settling(&self, settling: bool) {
        self.inner
            .settling
            .store(settling, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(not(any(test, feature = "test-support")))]
    fn settling(&self, _: bool) {}

    // A turn of the settle loop is over: it is still settling while a step
    // of it is out.
    #[cfg(any(test, feature = "test-support"))]
    fn settled(&self, out: bool) {
        self.settling(out);
        self.inner.settled.send_modify(|settled| *settled += 1);
    }

    #[cfg(not(any(test, feature = "test-support")))]
    fn settled(&self, _: bool) {}

    /// A settle run on its own, as the settle loop runs one, with each step
    /// of a torrent's unpacking ending it queues waited on in place.
    pub async fn settle(&self) {
        self.settling(true);
        let mut steps = UnpackSteps::default();
        self.settle_with(&mut steps).await;
        self.run_steps(&mut steps, true).await;
        self.settled(false);
    }

    // The steps out in `steps` waited on in place, each torrent's to its
    // last write, as a settle run on its own does, and what its settle did
    // after them done then when `settle_over`.
    pub(super) async fn run_steps(&self, steps: &mut UnpackSteps, settle_over: bool) {
        while !steps.is_empty() {
            let (step, _, recorded) = steps.landed().await;
            let job_id = step.job_id;
            let to = steps.landings();
            match self
                .step_landed(job_id, step.into_stage(), recorded, &to)
                .await
            {
                Some(next) => steps.hold(next),
                None if settle_over => self.settle_over(&BTreeSet::from([job_id])).await,
                None => {}
            }
        }
    }

    // What the torrents that spoke did: a write the store could not make
    // fails its torrent, a refusal found while unpacking ends the unpacking
    // and nothing of the torrent's, and one with every file it wants whole,
    // unpacked when it has a tee, completes.
    // A tee whose moves wait on a checkpoint has it written, and a torrent
    // whose pieces fell [`CHECKPOINT_PIECES`] behind has them written.
    // A torrent with a step of its unpacking ending out in `steps` is
    // passed by, and looked at once that step is over; a step queued here
    // goes into `steps`.
    async fn settle_with(&self, steps: &mut UnpackSteps) {
        let dirty = self.inner.signal.take();
        for &job_id in &dirty {
            if steps.passes_by(job_id) {
                continue;
            }
            let made_whole = self.inner.signal.take_whole(job_id);
            let found = {
                let live = self.inner.live.lock().await;
                live.get(&job_id).and_then(|torrent| {
                    let store = Arc::clone(torrent.store.as_ref()?);
                    let levels = torrent.levels.clone();
                    Some((store, levels, torrent.complete(), torrent.unpacking()))
                })
            };
            let Some((store, levels, complete, unpacking)) = found else {
                self.inner.signal.forget_writes(job_id);
                continue;
            };
            // Its folder leads elsewhere: it is out of its session from here,
            // and nothing it wrote or owes is looked at until a recheck.
            if store.folder_changed() {
                self.hold_for_folder(job_id, &store).await;
                continue;
            }
            if let Some(fault) = self.inner.signal.take_refused(job_id) {
                self.inner.signal.forget_writes(job_id);
                // Its history entry keeps the words.
                self.fail(job_id, FailCause::Write(fault)).await;
                continue;
            }
            if self.inner.signal.take_landed(job_id) {
                self.end_room_promise(job_id);
            }
            if let Some(no_room) = self.inner.signal.take_no_room(job_id) {
                self.hold_for_room(job_id, no_room).await;
            }
            if complete {
                continue;
            }
            self.files_downloaded(job_id, made_whole).await;
            let wanted = |file: usize| levels.get(file).copied().unwrap_or_default().wanted();
            let whole = store.has_files(wanted);
            let Some(tee) = store.tee().filter(|_| unpacking) else {
                if whole && self.as_it_stands(job_id, Live::completion_due).await {
                    self.completed(job_id).await;
                }
                continue;
            };
            let over = whole && self.as_it_stands(job_id, Live::download_over).await;
            let stepped = tee.lend_handed().and_then(|()| {
                // Shares of a file the torrent does not want never come.
                if whole {
                    tee.lose_unwanted(wanted)
                } else {
                    Ok(())
                }
            });
            if let Err(error) = stepped {
                weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "a torrent's unpacking step failed");
            }
            if let Some(error) = tee.refusal() {
                // A checkpoint the tee let go for it ends, on the torrent's
                // lane, before this: its failure goes with it.
                drop(
                    self.queue_save(job_id, WriteLabel::TorrentCheckpointLetGo, move |db| {
                        db.forget_checkpoint_failure(job_id);
                        Ok(())
                    }),
                );
                // Its unpacking is over, refused; the torrent goes on as
                // one with nothing to unpack: done downloading with every
                // file it wants, downloading on otherwise.
                if let Some(step) = self
                    .unpack_ended(
                        job_id,
                        UnpackEnd::refused(error.to_string()),
                        over,
                        &steps.landings(),
                    )
                    .await
                {
                    steps.hold(step);
                }
                continue;
            }
            if tee.with(|job| job.awaits_commit() || job.moves_waiting()) {
                self.checkpoint_tee(job_id, Arc::clone(&tee), false).await;
            }
            if over && tee.done() {
                let delivered = tee.delivery(wanted);
                if let Placing::Recording(step) = self
                    .unpacked(job_id, &store, &tee, delivered, true, &steps.landings())
                    .await
                {
                    steps.hold(*step);
                }
            }
        }
        self.settle_over(&dirty).await;
    }

    // A torrent whose save folder leads elsewhere leaves its session, its
    // pieces kept: its trackers hear `stopped`, and it joins none until a
    // recheck (`Live::files_held`). Said once in the log, whether or not it
    // was in a session.
    pub(super) async fn hold_for_folder(&self, job_id: JobId, store: &TorrentStore) {
        // A write refused for it is no failure of the torrent's.
        self.inner.signal.take_refused(job_id);
        self.inner.signal.forget_writes(job_id);
        let (says, left) = {
            let mut live = self.inner.live.lock().await;
            match live
                .get_mut(&job_id)
                .filter(|torrent| torrent.files_held() == Some(FilesHeld::FolderChanged))
            {
                Some(torrent) => {
                    let says = !std::mem::replace(&mut torrent.folder_said, true);
                    let left = torrent.attached.is_some();
                    if left {
                        self.detach(torrent).await;
                    }
                    (says, left)
                }
                None => (false, false),
            }
        };
        if says {
            Note::FolderChanged {
                pieces: store.count(),
            }
            .say(job_id);
        }
        if left {
            self.keep_last_readings(&[job_id]).await;
        }
    }

    // `asked` of `job_id` as it stands now: false for one gone, which
    // completes no more.
    async fn as_it_stands(&self, job_id: JobId, asked: impl Fn(&Live) -> bool) -> bool {
        self.inner.live.lock().await.get(&job_id).is_some_and(asked)
    }

    // The completions due as the service stops, each run to its end one
    // after another, as the next settle would have run them: begun before the
    // stop refuses work on files, so a start with torrents off finds them
    // done. None while torrents are off, and none for a torrent with a write
    // the store could not make, which fails.
    pub(super) async fn complete_due(&self) {
        if !self.inner.sessions.on() {
            return;
        }
        let due: Vec<JobId> = {
            let live = self.inner.live.lock().await;
            live.iter()
                .filter(|(job_id, torrent)| {
                    torrent.completion_due()
                        && !torrent.removing
                        && torrent.files_held() != Some(FilesHeld::FolderChanged)
                        && !self.inner.signal.holds_refused(**job_id)
                })
                .map(|(&job_id, _)| job_id)
                .collect()
        };
        for job_id in due {
            // Asked again: the completions before it took their time.
            if self.as_it_stands(job_id, Live::completion_due).await {
                self.completed(job_id).await;
            }
        }
    }

    // The end of a settle of `dirty`, and of a step of a torrent's
    // unpacking ending that answered: the checkpoints due are written, and
    // the torrents picked and shown.
    async fn settle_over(&self, dirty: &BTreeSet<JobId>) {
        let due = self.inner.signal.take_due();
        self.save_checkpoints(due.jobs().clone()).await;
        due.queued();
        // A pass can move any torrent, so every one is picked and shown
        // again; otherwise only the torrents that spoke changed, and only
        // they are (libtorrent posts a state update for the torrents that
        // changed, not every one). The tick picks and publishes every one.
        if self.inner.signal.take_pass() {
            self.apply_queue_and_picking().await;
            self.publish().await;
        } else {
            self.pick(Some(dirty)).await;
            for &job_id in dirty {
                self.publish_job(job_id).await;
            }
        }
    }

    /// The torrent's own upload and download limits in bytes per second
    /// (libtorrent `torrent::set_upload_limit`, `set_download_limit`):
    /// `None` keeps that limit as it is, `Some(None)` is unlimited and zero
    /// holds that direction closed. A limit is kept on the torrent's row
    /// before the torrent takes it, then reaches its peers at once; its
    /// seeding policy's upload cap holds it too where that is tighter.
    pub async fn set_rate_limits(
        &self,
        job_id: JobId,
        upload: Option<Option<u64>>,
        download: Option<Option<u64>>,
    ) -> Result<(), ActionError> {
        if let Some(limit) = [upload, download]
            .into_iter()
            .flatten()
            .flatten()
            .find(|limit| i64::try_from(*limit).is_err())
        {
            return Err(ActionError::Invalid(InvalidCause::RateLimit(limit)));
        }
        {
            self.ensure(&[job_id]).await;
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            self.db(move |db| db.set_torrent_rate_limits(job_id, upload, download))
                .await
                .map_err(|error| ActionError::State(state_error(error)))?;
            let record = &mut torrent.record;
            if let Some(upload) = upload {
                record.upload_limit = upload;
            }
            if let Some(download) = download {
                record.download_limit = download;
            }
        }
        self.apply_limits().await;
        self.publish().await;
        Ok(())
    }

    pub async fn set_policy_override(
        &self,
        job_id: JobId,
        policy: Option<SeedingPolicy>,
    ) -> Result<(), ActionError> {
        if let Some(policy) = &policy {
            policy
                .validate()
                .map_err(|why| ActionError::Invalid(InvalidCause::SeedingPolicy(why)))?;
        }
        let policy = SeedingPolicy::kept(policy);
        {
            self.ensure(&[job_id]).await;
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            self.db(move |db| db.set_torrent_policy_override(job_id, policy))
                .await
                .map_err(|error| ActionError::State(state_error(error)))?;
            torrent.record.policy_override = policy;
        }
        // New goals move what the holds and the queue make of the torrent.
        self.apply_queue().await;
        self.publish().await;
        Ok(())
    }

    /// Move a torrent to another category; when that category routes
    /// elsewhere the torrent moves to that route's session.
    pub async fn set_category(
        &self,
        job_id: JobId,
        category: Option<String>,
    ) -> Result<(), ActionError> {
        let settings = self.settings();
        let category_id = match category.as_deref().filter(|name| !name.trim().is_empty()) {
            Some(name) => Some(
                resolve_category_config(&settings.categories, name)
                    .map(|category| category.id)
                    .ok_or_else(|| {
                        ActionError::Invalid(InvalidCause::NoCategory(name.to_owned()))
                    })?,
            ),
            None => None,
        };
        let rules = self.rules();
        self.ensure(&[job_id]).await;
        let moved = {
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            let rule = torrent.rule(&rules);
            let before = settings.scope(torrent.record.category_id, rule);
            self.db(move |db| db.set_torrent_category(job_id, category_id))
                .await
                .map_err(|error| ActionError::State(state_error(error)))?;
            torrent.record.category_id = category_id;
            let moved = before != settings.scope(category_id, rule);
            if moved {
                self.move_out(torrent).await;
                torrent.route.clear();
                torrent.held = None;
            }
            moved
        };
        // Answered without waiting on the new route, as an add is.
        if moved {
            self.keep_last_readings(&[job_id]).await;
            self.spawn_attach(job_id).await;
        }
        self.publish().await;
        Ok(())
    }

    /// Read every torrent, keep their ledgers, follow their routes, and
    /// apply what that changes.
    // The clock for a tick's readings. One that reads earlier than the
    // tick before has been stepped back: every torrent's durations run
    // from it, so the time from there on counts again. Nothing else moves
    // a torrent's instant back, so a pass off the tick that read the clock
    // before the tick and reached a torrent after it counts no time twice.
    pub(super) async fn tick_clock(&self) -> i64 {
        let now = self.inner.clock.unix_ms();
        let last = self
            .inner
            .tick_at_ms
            .swap(now, std::sync::atomic::Ordering::AcqRel);
        if now < last {
            for torrent in self.inner.live.lock().await.values_mut() {
                torrent.clock_stepped_back(now);
            }
        }
        now
    }

    pub async fn tick(&self) {
        // A load of the stored torrents whose page failed reads it again.
        self.resume_load();
        // The jobs still to restore are restored off the tick, which goes on
        // at once: a torrent reads as kept until its job is back.
        self.start_restores();
        self.ask_listers().await;
        self.write_folders();
        self.follow_routes().await;
        // Taken after the routes are followed, whose readings take their
        // own: no reading in the tick runs from before one already kept.
        let now = self.tick_clock().await;
        // Each torrent read, its checkpoint written when it is behind, its
        // goals applied, then its queue turn, picking and limits.
        let stopping = self.policy_pass(now).await;
        self.drop_idle_sessions().await;
        self.read_sessions().await;
        self.publish().await;
        // Those their goals stopped are shown so while their runs end.
        self.tell_owed(&stopping).await;
        // A wind-down with nothing left running ends, off the tick, which
        // turning torrents off ends.
        if self.wind_down().is_some()
            && !self.settings().torrent.enabled
            && !self.presence().running
        {
            let service = self.clone();
            self.keep(tokio::spawn(async move { service.end_wind_down().await }));
        }
        self.inner.ticks.send_modify(|ticks| *ticks += 1);
    }

    // The torrents whose writes wait to know who else lists their files ask
    // again, a few at a tick. One that knows fetches again, unless its disk
    // holds it too, whose own wake lets it go; what it now knows stops it
    // at its next write, or lets that one through.
    async fn ask_listers(&self) {
        for job_id in self.inner.signal.unsure(ASKED_AT_A_TICK) {
            let store = self
                .with_torrent(job_id, |torrent| Ok(torrent.store.clone()))
                .await
                .ok()
                .flatten();
            let Some(store) = store else {
                self.inner.signal.sure(job_id);
                continue;
            };
            let asked = Arc::clone(&store);
            let known = tokio::task::spawn_blocking(move || asked.look_again())
                .await
                .unwrap_or(false);
            if !known {
                continue;
            }
            let _ = self
                .with_torrent(job_id, |torrent| {
                    let run = torrent
                        .attached
                        .as_ref()
                        .and_then(|attached| attached.handle.live());
                    match run {
                        // The write that was refused has yet to reach the
                        // session: looked at again at the next tick.
                        Some(run) if !run.upload_mode() => return Ok(()),
                        Some(run) if torrent.disk_held.is_none() => run.leave_upload_mode(),
                        Some(_) | None => {}
                    }
                    self.inner.signal.sure(job_id);
                    Ok(())
                })
                .await;
        }
    }

    // Where the save folders of torrents with none on their rows lead, queued
    // as one write. One that fails is kept for the next tick, unless a later
    // look took its place.
    fn write_folders(&self) {
        let found = std::mem::take(&mut *locked(&self.inner.signal.folders));
        if found.is_empty() {
            return;
        }
        let found: Vec<(JobId, String)> = found.into_iter().collect();
        let signal = Arc::clone(&self.inner.signal);
        let queued = self
            .inner
            .db
            .try_queue_write(WriteLabel::WriteTorrentFolders, move |db| {
                if let Err(error) = db.write_torrent_folders(&found) {
                    tracing::warn!(error = %error, torrents = found.len(), "could not record where torrents' save folders lead; tried again at the next tick");
                    let mut folders = locked(&signal.folders);
                    for (job_id, leads) in found {
                        folders.entry(job_id).or_insert(leads);
                    }
                }
                Ok(())
            });
        if let Err(error) = queued {
            tracing::debug!(error = %error, "where torrents' save folders lead was not recorded; the next start looks again");
        }
    }

    // A torrent whose route changed moves to the new route's session, and
    // one whose peer terms changed goes through its session again; one
    // whose route went down is held, and goes on when it is up. A
    // session the settings would now open otherwise, or whose leg was
    // revoked under it, opens again, its torrents with it; one left on a
    // session its route no longer runs moves to the one it does. A magnet
    // fetching on a session its route no longer runs, or on a route gone
    // down, ends that fetch and fetches again on its route as it stands.
    pub async fn follow_routes(&self) {
        let now = self.inner.clock.unix_ms();
        let settings = self.settings();
        let rules = self.rules();
        let mut outdated = self.inner.sessions.outdated().await;
        let running = self.inner.sessions.running().await;
        let mut reattach = Vec::new();
        let mut down = BTreeMap::new();
        let mut cancelled_fetches = Vec::new();
        let mut unresolved = Vec::new();
        // Torrents left on their session whose scope changed: they name as
        // their new scope from here.
        let mut renamed = Vec::new();
        // One plan per scope a pass: the torrents of a scope share it.
        let mut plans: HashMap<TorrentScope, RoutePlan> = HashMap::new();
        let mut pins = Vec::new();
        let mut i2p = Vec::new();
        let mut leaving: Vec<Leaving> = Vec::new();
        // The routes of torrents that could not leave this pass.
        let mut staying = BTreeSet::new();
        let mut checkpoints = Vec::new();
        let mut claims = Vec::new();
        let saves = {
            let mut live = self.inner.live.lock().await;
            // A settings change may replace a session only once every
            // attached torrent can hand over. Otherwise shutdown would
            // send a spurious stopped for one still writing its intent.
            // Revoked legs were already silenced by `outdated`.
            if !outdated.is_empty() {
                for torrent in live.values() {
                    if torrent.attached.is_some()
                        && let Some(key) = torrent.route.key()
                        && torrent.unlocked.before_an_edit().is_some()
                    {
                        outdated.remove(key);
                    }
                }
            }
            // A torrent placed on a pool member this pass counts there for
            // the next one placed.
            let mut placements = Placements::new(load_of(live.values()));
            for torrent in live.values_mut() {
                // An intent in flight delays a move, but a magnet must
                // still release its hash before we retire the session.
                // Its replacement waits for the intent in `pinned`.
                let busy = torrent.unlocked.before_an_edit().is_some();
                if (busy && torrent.layout.is_some())
                    || matches!(torrent.resolving, Some(Resolving::Adding))
                {
                    if torrent.attached.is_some()
                        && let Some(key) = torrent.route.key()
                    {
                        staying.insert(key.clone());
                    }
                    continue;
                }
                let job_id = torrent.record.job_id;
                let rule = torrent.rule(&rules);
                let scope = settings.scope(torrent.record.category_id, rule);
                let route = plans
                    .entry(scope)
                    .or_insert_with(|| self.inner.sessions.routes().plan(scope));
                let (plan, pin) =
                    placements.place(route, torrent.route.key(), torrent.record.pool_member);
                if !busy {
                    if torrent.record.pool_member != pin {
                        pins.push((job_id, pin));
                    }
                    // Keep the engine's I2P decision even on a failed
                    // transaction, a route outage or a cancelled pass.
                    if !torrent.record.i2p
                        && torrent.attached.as_ref().is_some_and(|a| a.handle.is_i2p())
                    {
                        torrent.record.i2p = true;
                        torrent.i2p_pending = true;
                    }
                    if torrent.i2p_pending {
                        i2p.push(job_id);
                    }
                }
                if torrent.layout.is_none() {
                    let moved = matches!(
                        &torrent.resolving,
                        Some(Resolving::Fetching(fetch))
                            if plan.down.is_some()
                                || torrent.route.key() != Some(&plan.key)
                                || outdated.contains(&plan.key)
                                || fetch.terms != PeerTerms::of(&settings, rule)
                    );
                    if moved && let Some(Resolving::Fetching(fetch)) = torrent.resolving.take() {
                        fetch.abort();
                        cancelled_fetches.push(fetch.ended);
                        self.inner.counters.fetch(FetchOutcome::Cancelled);
                        torrent.fetching = None;
                    }
                    if moved || torrent.held.is_some() {
                        unresolved.push(torrent.record.job_id);
                    }
                    continue;
                }
                // One whose job is still to come back is the restore pass's:
                // it joins its route as its job is back, held there if the
                // route is down. An unconfirmed tracker list stays held
                // until a restart can read its authoritative rows.
                if torrent.awaits_restore() || torrent.sealed.is_some() {
                    continue;
                }
                let terms = PeerTerms::of(&settings, rule);
                // A new client is a new peer to its trackers: they hear the
                // old one stop. Any other change is a move, and so is an
                // outage: the torrent goes on once its route is back.
                let new_client = torrent
                    .attached
                    .as_ref()
                    .is_some_and(|attached| attached.terms.client != terms.client);
                if let Some(reason) = &plan.down {
                    down.insert(plan.key.clone(), reason.clone());
                    if let Some(attached) = torrent.attached.as_ref() {
                        // Nothing more leaves by the route that is down.
                        if torrent.route.key() == Some(&plan.key) {
                            attached.session.withhold_stopped();
                        }
                        self.leave_running(
                            torrent,
                            now,
                            !new_client,
                            &mut checkpoints,
                            &mut leaving,
                        );
                    }
                    torrent.settle(now);
                    torrent.engine = Engine::Absent;
                    // Its run ended with its leg: so does a wait for room.
                    self.end_disk_room(torrent);
                    torrent.route.set(Some(plan.key), &self.inner.route_loads);
                    torrent.held = Some(Held::RouteDown(reason.clone()));
                } else if torrent.attaching.is_some() {
                    // Its route's session is being opened for it already:
                    // the pass after that wait ends looks at it again.
                } else if torrent.route.key() != Some(&plan.key)
                    || outdated.contains(&plan.key)
                    || torrent.attached.as_ref().is_none_or(|attached| {
                        attached.terms != terms
                            || !running
                                .get(&plan.key)
                                .is_some_and(|open| Arc::ptr_eq(open, &attached.session))
                    })
                {
                    self.leave_running(torrent, now, !new_client, &mut checkpoints, &mut leaving);
                    torrent.engine = Engine::Absent;
                    torrent.run_error = None;
                    self.end_disk_room(torrent);
                    // A torrent placed on another route reads as that route
                    // from here, opening, while the torrents before it take
                    // their turn. One whose route's session could not be
                    // built reads as that cause while the route opens
                    // again; any other hold is over.
                    if torrent.route.key() != Some(&plan.key) {
                        torrent
                            .route
                            .set(Some(plan.key.clone()), &self.inner.route_loads);
                        torrent.held = Some(Held::Session(OPENING));
                    } else if !matches!(torrent.held, Some(Held::Session(_))) {
                        torrent.held = None;
                    }
                    reattach.push(torrent.record.job_id);
                } else if let Some(attached) = torrent
                    .attached
                    .as_ref()
                    .filter(|attached| attached.scope != scope)
                {
                    renamed.push((torrent.record.job_id, plan, Arc::clone(&attached.session)));
                }
            }
            // Take the turns after the last ledger snapshot. A job may
            // be both moving and changing its pin.
            for id in reattach
                .iter()
                .chain(&i2p)
                .chain(pins.iter().map(|(id, _)| id))
            {
                if let Some(torrent) = live.get_mut(id)
                    && !torrent.unlocked.held()
                {
                    claims.push(torrent.unlocked.begin());
                }
            }
            self.queue_taken_checkpoints(checkpoints)
        };
        #[cfg(any(test, feature = "test-support"))]
        if !leaving.is_empty() {
            self.inner.holds.let_go.wait().await;
        }
        let mut left = Vec::with_capacity(leaving.len());
        for one in leaving {
            one.attached.leave(one.moving).await;
            // A removal that took it meanwhile reads it for the last time
            // from here.
            drop(one.letting_go);
            left.push(one.job_id);
        }
        // Their runs went on until here: what each moved since it was read
        // is told and kept with the rest.
        let told = self.last_readings(&left).await;
        self.save_route_pins(pins, i2p).await;
        for save in saves {
            self.checkpoint_landed(save).await;
        }
        drop(claims);
        self.save_last_counts(&told).await;
        // Cancellation is asynchronous. Let each old fetch release its hash
        // outside the live lock before a new fetch uses the same session.
        for mut ended in cancelled_fetches {
            let _ = ended.changed().await;
        }
        for (job_id, plan, session) in renamed {
            self.follow_scope(job_id, &plan, &session).await;
        }
        for key in &outdated {
            self.inner.sessions.drop_route(key).await;
        }
        // A session stops once each of its torrents has handed over: one
        // still in it leaves it in the next pass.
        down.retain(|key, _| !staying.contains(key));
        for (key, reason) in down {
            self.inner.sessions.hold(&key, reason).await;
        }
        // A route whose session did not open in this pass is not opened
        // again in it for each torrent on it: they are held for the same,
        // and the next pass opens it once more.
        let mut failed: HashMap<RouteKey, Held> = HashMap::new();
        for job_id in reattach {
            if !failed.is_empty() {
                let mut live = self.inner.live.lock().await;
                if let Some(torrent) = live.get_mut(&job_id)
                    && let Some(held) = torrent.route.key().and_then(|key| failed.get(key))
                {
                    torrent.settle(self.inner.clock.unix_ms());
                    torrent.held = Some(held.clone());
                    continue;
                }
            }
            if let Some((key, held)) = self.attach(job_id).await {
                failed.insert(key, held);
            }
        }
        for job_id in unresolved {
            self.resolve(job_id).await;
        }
    }

    // Take `torrent` from its session, if it is in one, to leave it once the
    // live list is let go: read, and what it holds and moved kept.
    fn leave_running(
        &self,
        torrent: &mut Live,
        now: i64,
        moving: bool,
        checkpoints: &mut Vec<super::checkpoints::CheckpointTaken>,
        leaving: &mut Vec<Leaving>,
    ) {
        let job_id = torrent.record.job_id;
        if self.inner.signal.take_unsaved_one(job_id)
            && let Some(taken) = super::checkpoints::take_checkpoint(torrent, now)
        {
            checkpoints.push(taken);
        }
        torrent.settle(now);
        if torrent.attached.is_some()
            && let Some(resume) = torrent.take_resume(now, true)
        {
            checkpoints.push(super::checkpoints::CheckpointTaken::ledger(job_id, resume));
        }
        if let Some(attached) = torrent.attached.take() {
            let letting_go = torrent.leaves(&attached);
            leaving.push(Leaving {
                job_id,
                attached,
                letting_go,
                // A stop from here on is asked of a torrent in no session.
                moving: moving.then(|| torrent.identity.leaving()),
            });
            self.look_once_left(torrent);
        }
    }

    // `torrent` left its session: what the session had not counted yet it
    // never says, so one whose store has all it wants is looked at now.
    pub(super) fn look_once_left(&self, torrent: &Live) {
        if torrent.completes() {
            self.inner.signal.look(torrent.record.job_id);
        }
    }

    // The last reading of each torrent in `left`, which left its session or
    // was paused in it, taken once the connections of its run there have closed and counted
    // what they moved: the one way a torrent out of its session is read.
    // Those that had one to take. The waits share one bound, and hold no
    // lock.
    pub(super) async fn last_readings(&self, left: &[JobId]) -> Vec<JobId> {
        if left.is_empty() {
            return Vec::new();
        }
        let mut runs: Vec<(JobId, Vec<LeftRun>)> = Vec::with_capacity(left.len());
        {
            let live = self.inner.live.lock().await;
            runs.extend(left.iter().filter_map(|job_id| {
                let left: Vec<LeftRun> = live.get(job_id)?.ended_runs().collect();
                (!left.is_empty()).then_some((*job_id, left))
            }));
        }
        let all: Vec<LeftRun> = runs.iter().flat_map(|(_, runs)| runs.clone()).collect();
        self.runs_over(&all).await;
        let now = self.inner.clock.unix_ms();
        let mut live = self.inner.live.lock().await;
        runs.retain(|(job_id, runs)| {
            live.get_mut(job_id)
                .is_some_and(|torrent| torrent.count_last(runs, now))
        });
        runs.into_iter().map(|(job_id, _)| job_id).collect()
    }

    // `runs_closed` of `left`: one wait, of one bound.
    pub(super) async fn runs_over(&self, left: &[LeftRun]) {
        if left.is_empty() {
            return;
        }
        #[cfg(any(test, feature = "test-support"))]
        self.inner
            .holds
            .seams
            .last_waits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        runs_closed(left).await;
    }

    // `last_readings` of `left`, saved.
    pub(super) async fn keep_last_readings(&self, left: &[JobId]) {
        let told = self.last_readings(left).await;
        self.save_last_counts(&told).await;
    }

    // Saves the ledgers of `left`, torrents out of their sessions, with what
    // each moved after its ledger was taken: one whose route is down may
    // wait for it until the process ends.
    async fn save_last_counts(&self, left: &[JobId]) {
        if left.is_empty() {
            return;
        }
        let saves = {
            let mut live = self.inner.live.lock().await;
            let now = self.inner.clock.unix_ms();
            let taken = left
                .iter()
                .filter_map(|job_id| {
                    let resume = live.get_mut(job_id)?.take_resume(now, false)?;
                    Some(super::checkpoints::CheckpointTaken::ledger(*job_id, resume))
                })
                .collect();
            self.queue_taken_checkpoints(taken)
        };
        for save in saves {
            self.checkpoint_landed(save).await;
        }
    }

    async fn follow_scope(&self, job_id: JobId, plan: &RoutePlan, session: &Arc<Session>) {
        let naming = self.inner.sessions.scope_naming(plan, session).await;
        let mut live = self.inner.live.lock().await;
        let Some(torrent) = live.get_mut(&job_id) else {
            return;
        };
        // A tracker edit can select another scope on the same session
        // while the naming was being built. Its choice must survive.
        let rules = self.rules();
        let scope = self
            .inner
            .settings
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .scope(torrent.record.category_id, torrent.rule(&rules));
        if scope == plan.scope
            && let Some(attached) = torrent.attached.as_mut()
            && Arc::ptr_eq(&attached.session, session)
        {
            attached.names.follow(naming);
            attached.scope = plan.scope;
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    #[doc(hidden)]
    pub async fn finish_scope_change(
        &self,
        job_id: JobId,
        plan: &RoutePlan,
        session: &Arc<Session>,
    ) -> TorrentScope {
        self.follow_scope(job_id, plan, session).await;
        self.inner.live.lock().await[&job_id]
            .attached
            .as_ref()
            .unwrap()
            .scope
    }

    /// Set the operator's level for each given file, by its index in the
    /// torrent, and push the levels to the torrent's session. A file
    /// downloaded again whose bytes the side store keeps has them copied
    /// out into it first, as a job of the torrent's own, and the call does
    /// not wait for it: the levels are stored and reach the session once it
    /// is done, and a change asked meanwhile follows it (libtorrent
    /// `torrent::prioritize_files`, torrent.cpp:5749-5829 at v2.0.15).
    pub async fn set_file_priorities(
        &self,
        job_id: JobId,
        priorities: &[(u32, FilePriority)],
    ) -> Result<(), ActionError> {
        let copy = self.level(job_id, priorities).await?;
        if let Some((store, asked, work)) = copy {
            self.start_copy(job_id, store, asked, work).await;
            self.publish().await;
            return Ok(());
        }
        self.apply_picking().await;
        self.publish().await;
        Ok(())
    }

    // `set_file_priorities` on the torrent, under the lock: the copy out of
    // the side store the change needs, if any.
    async fn level(
        &self,
        job_id: JobId,
        priorities: &[(u32, FilePriority)],
    ) -> Result<Option<(Arc<TorrentStore>, Vec<FilePriority>, Working)>, ActionError> {
        self.ensure(&[job_id]).await;
        let mut live = self.live_for_edit(&[job_id]).await;
        let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
        // A change asked while a copy is out builds on the one
        // already waiting for it, or on the one under way.
        let mut levels = torrent
            .leveling
            .as_ref()
            .map(|leveling| leveling.next.as_ref().unwrap_or(&leveling.asked).clone())
            .unwrap_or_else(|| torrent.levels.clone());
        let count = levels.len();
        for (index, priority) in priorities {
            let Some(level) = levels.get_mut(*index as usize) else {
                return Err(ActionError::Invalid(InvalidCause::FileOutOfRange {
                    index: *index,
                    count,
                }));
            };
            *level = *priority;
        }
        let padding: Vec<bool> = torrent
            .layout
            .iter()
            .flat_map(|layout| layout.files().map(|file| file.padding))
            .collect();
        // Padding holds Ignored whatever is asked, and is stored as
        // nothing asked: the metainfo says which files are padding.
        let asked: Vec<FilePriority> = levels
            .iter()
            .zip(&padding)
            .map(|(level, padding)| {
                if *padding {
                    FilePriority::Normal
                } else {
                    *level
                }
            })
            .collect();
        if let Some(leveling) = &mut torrent.leveling {
            leveling.next = Some(asked);
            return Ok(None);
        }
        let held: Vec<FilePriority> = asked
            .iter()
            .zip(&padding)
            .map(|(level, padding)| level.held_by(*padding))
            .collect();
        let ignored = ignored_of(&held);
        if let Some(store) = torrent.store.clone()
            && store.needs_copy(&ignored)
        {
            let work = self.inner.file_work.begin()?;
            // Stored before the copy, so one that cannot be stored
            // changes nothing and is the caller's error. A store
            // opened with levels its copy did not reach copies the
            // bytes out first (`TorrentStore::with_side`).
            let reopened = self
                .save_levels(job_id, torrent.reopens(&held), &asked)
                .await
                .map_err(|error| ActionError::State(state_error(error)))?;
            torrent.leveling = Some(Leveling {
                task: None,
                asked: asked.clone(),
                next: None,
                reopened,
            });
            return Ok(Some((store, asked, work)));
        }
        // No file's bytes to copy: only which files are set aside
        // changes, in memory. The levels are stored first, so no
        // file is written in place before a level that wants it is
        // stored; one the store cannot take is stored back as memory
        // still holds it, so a change that fails changes nothing.
        // Should that write fail too, the levels stored want what
        // memory still sets aside: nothing is written for it in this
        // run, and the next run downloads what was asked.
        let reopened = self
            .save_levels(job_id, torrent.reopens(&held), &asked)
            .await
            .map_err(|error| ActionError::State(state_error(error)))?;
        if let Some(store) = torrent.store.clone()
            && let Err(error) = relevel_off(store, ignored).await
        {
            // A place stored back out of reach of the database stays
            // stored there, so the counter does not hand it out again.
            if self.store_back(torrent, reopened.is_some()).await
                && let Some(place) = reopened
            {
                self.give_back_place(place);
            }
            return Err(ActionError::State(StateFault::Relevel(error.into())));
        }
        self.take_levels(torrent, held, reopened, self.inner.clock.unix_ms());
        Ok(None)
    }

    // The copy out of the side store a change of levels needs, started off
    // the request, its handle kept on the change it is for.
    pub(super) async fn start_copy(
        &self,
        job_id: JobId,
        store: Arc<TorrentStore>,
        asked: Vec<FilePriority>,
        work: Working,
    ) {
        let service = self.clone();
        let task = work.run(async move { service.copy_out(job_id, store, asked).await });
        // A job already over has left nothing to keep its handle on.
        let _ = self
            .with_torrent(job_id, |torrent| {
                if let Some(leveling) = &mut torrent.leveling {
                    leveling.task = Some(task);
                }
                Ok(())
            })
            .await;
    }

    // The job of a change of levels that copies bytes out of the side store:
    // the levels are stored first, then the copy runs off the runtime, with
    // every read and write of the torrent's pieces waiting on it, and only
    // then are the levels taken and pushed to the session; then the change
    // asked meanwhile, if any, the same way. A copy that fails leaves the
    // levels as they were, stored back, and the bytes where they were,
    // drops the changes after it, and puts the torrent in error, stopped
    // (libtorrent `torrent::on_file_priority`, torrent.cpp:5695-5720 at
    // v2.0.15).
    async fn copy_out(
        &self,
        job_id: JobId,
        store: Arc<TorrentStore>,
        mut asked: Vec<FilePriority>,
    ) {
        loop {
            let held: Vec<FilePriority> = asked
                .iter()
                .zip(store.layout().files())
                .map(|(level, file)| level.held_by(file.padding))
                .collect();
            let ignored = ignored_of(&held);
            self.place_for_copy(job_id).await;
            let copied = loop {
                let mut ticks = self.ticks();
                ticks.mark_unchanged();
                // Nothing is copied to a folder that leads elsewhere.
                let copied = if store.folder_changed() {
                    Err(FolderChanged.into())
                } else {
                    relevel_off(Arc::clone(&store), ignored.clone()).await
                };
                // Not known yet who else lists the files, or the folder
                // leads elsewhere until a recheck: the copy waits for that,
                // as a write does. The torrent's end ends this wait, and so
                // does the service's: nothing was copied, and the next
                // start's store copies them out as it is made.
                let waits = matches!(&copied, Err(error) if ListersUnknown::is_io(error) || store.folder_changed());
                if !waits {
                    break copied;
                }
                tokio::select! {
                    ticked = ticks.changed() => if ticked.is_err() {
                        break copied;
                    },
                    () = self.inner.file_work.closed() => return,
                }
                let holds = {
                    let live = self.inner.live.lock().await;
                    live.get(&job_id)
                        .and_then(|torrent| torrent.store.as_ref())
                        .is_some_and(|own| Arc::ptr_eq(own, &store))
                };
                if !holds {
                    break copied;
                }
                if store.folder_changed() {
                    continue;
                }
                let asked = Arc::clone(&store);
                let _ = tokio::task::spawn_blocking(move || asked.look_again()).await;
            };
            let now = self.inner.clock.unix_ms();
            let next = 'next: {
                self.ensure(&[job_id]).await;
                let mut live = self.inner.live.lock().await;
                let Some(torrent) = live.get_mut(&job_id) else {
                    break 'next (None, None);
                };
                if !torrent
                    .store
                    .as_ref()
                    .is_some_and(|own| Arc::ptr_eq(own, &store))
                {
                    break 'next (None, None);
                }
                let mut landing = None;
                let mut next = None;
                let reopened = torrent
                    .leveling
                    .as_ref()
                    .and_then(|leveling| leveling.reopened);
                match copied {
                    Ok(()) => {
                        // One that completed while its copy was out is
                        // short of complete again now. The bytes are
                        // out of the side store whatever is stored, so
                        // the levels are taken all the same, and one
                        // that cannot be stored so is still reopened in
                        // memory: its completion is stored again at its
                        // next, and a restart before that reopens it
                        // from its stored levels (`Live::reopens`).
                        let reopened = match reopened {
                            Some(place) => Some(place),
                            None if torrent.reopens(&held) => {
                                match self
                                    .save_levels(job_id, torrent.reopens(&held), &asked)
                                    .await
                                {
                                    Ok(reopened) => reopened,
                                    Err(error) => {
                                        weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "could not store a torrent short of complete again");
                                        Some(torrent.record.queue_position)
                                    }
                                }
                            }
                            None => None,
                        };
                        self.take_levels(torrent, held, reopened, now);
                        next = torrent
                            .leveling
                            .as_mut()
                            .and_then(|leveling| leveling.next.take());
                        // The change asked meanwhile is stored before its
                        // copy, as the first was; one that cannot be is
                        // dropped, and the levels stay as they are now.
                        if let Some(asked) = &next {
                            let held: Vec<FilePriority> = asked
                                .iter()
                                .zip(store.layout().files())
                                .map(|(level, file)| level.held_by(file.padding))
                                .collect();
                            match self
                                .save_levels(job_id, torrent.reopens(&held), asked)
                                .await
                            {
                                Ok(reopened) => {
                                    if let Some(leveling) = &mut torrent.leveling {
                                        leveling.asked = asked.clone();
                                        leveling.reopened = reopened;
                                    }
                                }
                                Err(error) => {
                                    weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "could not store a torrent's file levels");
                                    next = None;
                                }
                            }
                        }
                    }
                    Err(error) => {
                        weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "a file's bytes did not copy out of a torrent's side store");
                        // The levels were stored before the copy; those
                        // memory still holds are stored back.
                        self.store_back(torrent, reopened.is_some()).await;
                        landing = self
                            .stop_torrent(torrent, KeptIntent::CopyFailed, now)
                            .await;
                        torrent.copy_error = Some(error.into());
                    }
                }
                if next.is_none() {
                    torrent.leveling = None;
                }
                (next, landing)
            };
            let (next, landing) = next;
            if landing.is_some() {
                let _ = self.landed(landing).await;
            }
            self.apply_picking().await;
            self.publish().await;
            match next {
                Some(next) => asked = next,
                None => return,
            }
        }
    }

    // Store `asked` as the torrent's levels, which it is to take as `held`,
    // and change nothing in memory: `take_levels` does that once the change
    // has landed. A complete torrent that is to want a file it lacks is
    // stored short of complete again in the same write, at the end of the
    // download queue, the place it is to take returned (qBittorrent
    // `TorrentImpl::prioritizeFiles`, torrentimpl.cpp:3045-3057; libtorrent
    // `torrent::resume_download` clears `m_completed_time` and takes
    // `last_pos`, torrent.cpp:8653-8676 at v2.0.15). Its unpacking is
    // stored over in the same write: a complete torrent unpacked already,
    // or never made a tee, its store made complete, and a reopen does not
    // start one, in this run or after a restart. A write that fails stores
    // nothing, and gives its place back unless another torrent took the
    // next one since.
    // `reopens` is `Live::reopens` of the torrent for the levels it is to
    // hold.
    async fn save_levels(
        &self,
        job_id: JobId,
        reopens: bool,
        asked: &[FilePriority],
    ) -> Result<Option<i64>, crate::StateError> {
        if !reopens {
            let asked = asked.to_vec();
            self.db(move |db| db.set_torrent_file_priorities(job_id, &asked))
                .await?;
            return Ok(None);
        }
        self.store_reopened(job_id, asked).await.map(Some)
    }

    // Store a complete torrent short of complete again, with `asked` as its
    // levels, at the end of the download queue and its unpacking over, in
    // one write: the place it is to take, returned. A write that fails
    // stores nothing, and gives its place back unless another torrent took
    // the next one since.
    async fn store_reopened(
        &self,
        job_id: JobId,
        asked: &[FilePriority],
    ) -> Result<i64, crate::StateError> {
        let place = self
            .inner
            .next_queue_position
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let asked = asked.to_vec();
        if let Err(error) = self
            .db(move |db| db.set_torrent_levels_and_completion(job_id, &asked, None, place, true))
            .await
        {
            self.give_back_place(place);
            return Err(error);
        }
        // Reopened while the stored torrents are still being read, it goes
        // past every one of them at the load's end, as a torrent added then
        // does: the places past those read so far are not all known yet.
        let mut marks = super::locked(&self.inner.load_marks);
        if self.loading() {
            marks.asked.push(super::Asked::Added(job_id));
        }
        Ok(place)
    }

    // Give back a place taken at the end of the download queue for a change
    // that did not land, unless another torrent took the next one since.
    fn give_back_place(&self, place: i64) {
        use std::sync::atomic::Ordering::Relaxed;
        let _ = self
            .inner
            .next_queue_position
            .compare_exchange(place + 1, place, Relaxed, Relaxed);
    }

    // Take `held`, stored by `save_levels`, in memory. One it stored short
    // of complete again is reopened at the place it stored.
    fn take_levels(
        &self,
        torrent: &mut super::live::Live,
        held: Vec<FilePriority>,
        reopened: Option<i64>,
        now: i64,
    ) {
        if let Some(place) = reopened {
            self.reopen(torrent, place, now);
        }
        torrent.levels = held;
        // What it wants changed: so does what its start is promised.
        self.rejudge_start(torrent);
        // Its files' levels moved, which its row may not show: one torrent's
        // followers read them.
        self.inner.snapshot.files_moved(torrent.record.job_id);
        // No piece comes for a change that leaves nothing it wants
        // missing: the settle is told, as an add's is (libtorrent
        // `update_peer_interest` calls `finished()`).
        if torrent.completes() {
            self.inner.signal.look(torrent.record.job_id);
        }
    }

    // A complete torrent stored short of complete again at `place` takes it
    // in memory: settled first, so the time up to `now` counts as what it
    // was doing then, seeding, and none after; it then downloads, shows so
    // and takes a download slot and rank again.
    fn reopen(&self, torrent: &mut super::live::Live, place: i64, now: i64) {
        torrent.settle(now);
        torrent.record.completed_at_ms = None;
        torrent.record.queue_position = place;
        torrent.record.unpack_over = true;
        self.inner.signal.want_pass();
    }

    // A complete torrent whose check found a file it wants short
    // (`Live::reopens`) is stored short of complete again with the levels
    // it holds, and reopened as a change of its levels reopens it. One that
    // cannot be stored so is still reopened in memory: its completion is
    // stored again at its next, and a restart before that reopens it from
    // its stored pieces.
    pub(super) async fn reopen_checked(&self, torrent: &mut super::live::Live, now: i64) {
        let job_id = torrent.record.job_id;
        let place = match self.store_reopened(job_id, &stored_levels(torrent)).await {
            Ok(place) => place,
            Err(error) => {
                weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "could not store a torrent short of complete again");
                torrent.record.queue_position
            }
        };
        self.reopen(torrent, place, now);
    }

    // Store again what memory holds of a torrent whose change of levels,
    // stored before its copy, did not land: its levels, and, when that
    // change stored it short of complete, when it completed and its place.
    // Whether it was stored.
    async fn store_back(&self, torrent: &super::live::Live, reopened: bool) -> bool {
        let job_id = torrent.record.job_id;
        let asked = stored_levels(torrent);
        let (completed_at_ms, queue_position, unpack_over) = (
            torrent.record.completed_at_ms,
            torrent.record.queue_position,
            torrent.record.unpack_over,
        );
        let stored = self
            .db(move |db| {
                if reopened {
                    db.set_torrent_levels_and_completion(
                        job_id,
                        &asked,
                        completed_at_ms,
                        queue_position,
                        unpack_over,
                    )
                } else {
                    db.set_torrent_file_priorities(job_id, &asked)
                }
            })
            .await;
        if let Err(error) = stored {
            // The store opens with the levels stored, and copies a file's
            // bytes out of the side store first when they want it
            // (`TorrentStore::with_side`).
            weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, error = %error, "could not store a torrent's file levels back");
            return false;
        }
        true
    }

    /// Whether the torrent's pieces are fetched in order.
    pub async fn set_sequential(&self, job_id: JobId, on: bool) -> Result<(), ActionError> {
        {
            self.ensure(&[job_id]).await;
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            self.db(move |db| db.set_torrent_sequential(job_id, on))
                .await
                .map_err(|error| ActionError::State(state_error(error)))?;
            torrent.record.sequential = on;
        }
        self.apply_picking().await;
        self.publish().await;
        Ok(())
    }

    /// Whether each file's first and last pieces are fetched first.
    pub async fn set_first_last_piece_first(
        &self,
        job_id: JobId,
        on: bool,
    ) -> Result<(), ActionError> {
        {
            self.ensure(&[job_id]).await;
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            self.db(move |db| db.set_torrent_first_last_piece_first(job_id, on))
                .await
                .map_err(|error| ActionError::State(state_error(error)))?;
            torrent.record.first_last_piece_first = on;
        }
        self.apply_picking().await;
        self.publish().await;
        Ok(())
    }

    /// Whether the torrent super-seeds while it holds every piece. Its
    /// session is told under `live`, as the record is changed, so a pass
    /// never finds the two apart.
    pub async fn set_super_seeding(&self, job_id: JobId, on: bool) -> Result<(), ActionError> {
        {
            self.ensure(&[job_id]).await;
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            self.db(move |db| db.set_torrent_super_seeding(job_id, on))
                .await
                .map_err(|error| ActionError::State(state_error(error)))?;
            torrent.set_super_seeding(on);
        }
        self.publish().await;
        Ok(())
    }

    // The scopes that run on a route of their own, with their names: the
    // default, then each category's and tracker rule's that asks for one.
    fn route_scopes(&self) -> Vec<(TorrentScope, Option<String>)> {
        let categories = self
            .settings()
            .categories
            .into_iter()
            .filter(|category| category.torrent_route)
            .map(|category| (TorrentScope::Category(category.id), Some(category.name)));
        let rules = self.rules();
        let rules = rules
            .iter()
            .filter(|rule| rule.torrent_route)
            .map(|rule| (TorrentScope::TrackerRule(rule.id), Some(rule.name.clone())));
        std::iter::once((TorrentScope::Default, None))
            .chain(categories)
            .chain(rules)
            .collect()
    }

    /// Every torrent route, by the scopes that plan to it, in their order,
    /// then any session left on a route no scope plans to. A scope whose
    /// route cannot be planned is listed on its own, with why.
    pub async fn routes(&self) -> Vec<TorrentRoute> {
        let sessions = &self.inner.sessions;
        let mut listed: Vec<TorrentRoute> = Vec::new();
        // Each route's place in `listed`, by its key.
        let mut at: BTreeMap<RouteKey, usize> = BTreeMap::new();
        for (scope, name) in self.route_scopes() {
            // A route is listed as each exit's session, a pool exit as
            // each member's.
            let planned = sessions.routes().plan(scope).sessions();
            for (key, down, names) in planned {
                match at.get(&key) {
                    Some(&place) => listed[place].scopes.push((scope, name.clone())),
                    None => {
                        at.insert(key.clone(), listed.len());
                        listed.push(TorrentRoute {
                            key,
                            scopes: vec![(scope, name.clone())],
                            session: None,
                            down: sessions.off().or(down),
                            names,
                        });
                    }
                }
            }
        }
        for view in self.inner.sessions.views().await {
            match at.get(&view.key) {
                Some(&place) => listed[place].session = Some(view),
                None => {
                    at.insert(view.key.clone(), listed.len());
                    listed.push(TorrentRoute {
                        key: view.key.clone(),
                        scopes: Vec::new(),
                        session: Some(view),
                        down: None,
                        names: None,
                    });
                }
            }
        }
        listed
    }

    // A route's session no torrent reads as its route is closed. The
    // torrents' routes are read, and the sessions swept, under the
    // torrents' lock: a torrent reads as its route under that lock before it
    // asks the route's session to open (`planned`), so a session opening
    // or opened for a torrent is never taken for idle. The sessions' lock
    // is only ever taken inside the torrents', never around it.
    pub async fn drop_idle_sessions(&self) {
        {
            let live = self.inner.live.lock().await;
            let used: BTreeSet<&RouteKey> = live
                .values()
                .filter_map(|torrent| torrent.route.key())
                .collect();
            #[cfg(any(test, feature = "test-support"))]
            self.sweep_seam().await;
            for view in self.inner.sessions.views().await {
                if !used.contains(&view.key) {
                    self.inner.sessions.drop_route(&view.key).await;
                }
            }
        }
        // The routes that exist are the ones a scope plans to.
        let routes = self.inner.sessions.routes();
        let existing: BTreeSet<RouteKey> = self
            .route_scopes()
            .into_iter()
            .map(|(scope, _)| routes.plan(scope))
            .flat_map(|plan| plan.keys().cloned().collect::<Vec<_>>())
            .collect();
        self.inner.sessions.forget_routes(existing).await;
    }

    // While a test holds the sweep of idle sessions, it waits here, and
    // says it reached the hold.
    #[cfg(any(test, feature = "test-support"))]
    async fn sweep_seam(&self) {
        let mut held = self.inner.sweep_held.subscribe();
        if !*held.borrow_and_update() {
            return;
        }
        self.inner.sweeps_held.send_modify(|reached| *reached += 1);
        let _ = held.wait_for(|held| !held).await;
    }

    /// Hold the sweep of idle sessions once it has read the routes the
    /// torrents use, before it reads the sessions, or let it go.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_sweep(&self, held: bool) {
        self.inner.sweep_held.send_replace(held);
    }

    /// Counts the sweeps of idle sessions that reached a test's hold.
    #[cfg(any(test, feature = "test-support"))]
    pub fn sweeps_held(&self) -> watch::Receiver<u64> {
        self.inner.sweeps_held.subscribe()
    }
}

// The most torrents one tick asks again who else lists their files.
const ASKED_AT_A_TICK: usize = 16;

// `TorrentStore::relevel` off the runtime: it waits on the torrent's reads
// and writes under way, and copies bytes when there are some to copy.
pub(super) async fn relevel_off(
    store: Arc<TorrentStore>,
    ignored: Vec<bool>,
) -> std::io::Result<()> {
    tokio::task::spawn_blocking(move || store.relevel(&ignored))
        .await
        .unwrap_or_else(|error| Err(std::io::Error::other(error)))
}

// Resolves once `reloads` rings after it was last seen; never when nothing
// reloads the routes, or once what did is gone.
async fn reloaded(reloads: &mut Option<watch::Receiver<u64>>) {
    if let Some(receiver) = reloads.as_mut()
        && receiver.changed().await.is_ok()
    {
        return;
    }
    *reloads = None;
    std::future::pending().await
}

// The levels a torrent holds, as stored: a padding file's at the level it
// is stored with, not the one it is held by.
fn stored_levels(torrent: &super::live::Live) -> Vec<FilePriority> {
    torrent
        .levels
        .iter()
        .zip(torrent.layout.iter().flat_map(|layout| layout.files()))
        .map(|(level, file)| {
            if file.padding {
                FilePriority::Normal
            } else {
                *level
            }
        })
        .collect()
}

// A change of a torrent's files' levels under way: the job that copies
// their bytes out of the side store and then takes the levels, and the
// levels asked for while it runs, which it takes after (libtorrent
// `torrent::m_deferred_file_priorities`, torrent.cpp:5803-5807 at v2.0.15).
pub struct Leveling {
    pub task: Option<tokio::task::JoinHandle<()>>,
    // The levels the job takes, as stored.
    pub(super) asked: Vec<FilePriority>,
    pub next: Option<Vec<FilePriority>>,
    // The place `asked`, stored before its copy, took at the end of the
    // download queue when it stored the torrent short of complete again.
    pub(super) reopened: Option<i64>,
}
