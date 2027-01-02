// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::cause::InvalidCause;
use super::cross_seed::{CrossSeedOutcome, CrossSeedRefusal, MatchRefusal, PlaceRefusal};
use super::disk_room::DiskHeld;
use super::intake::Resolving;
use super::intake::{AddError, AddRequest};
use super::live::Live;
use super::{ActionError, Asked, Inner, StateFault, TorrentService, locked, state_error};
use crate::SchedulerError;
use crate::ingest::TorrentFetchError;
use crate::jobs::JobId;
use crate::jobs::class::{
    AddRefusal, ClassIntake, ClassRate, ClassRates, CrossSeedAnswer, CrossSeedAsker, CrossSeedCame,
    CrossSeedMade, CrossSeedWait, FinishedTorrent, JobClass, RefusalReason, Submission,
};
use crate::jobs::handle::{CancellationOrigin, QueueAction, QueueMoveTarget, SchedulerHandle};
use crate::jobs::model::Protocol;
use crate::jobs::model::{FieldUpdate, JobPriority, JobUpdate, PRIORITY_ATTRIBUTE_KEY};
use crate::proxies::ProxyRuntime;
use crate::torrents::admission::Refusal;
use crate::torrents::cross_seed::Reached;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::{TorrentIntent, status};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::{Arc, PoisonError, Weak};
use tokio::sync::{broadcast, watch};
use weaver_server_torrent_store::torrents::snatches::{
    CrossSeedSnatches, SnatchDecision, SnatchKey,
};

// A snapshot of the download queue's end from the last pass, extended by
// each torrent added since: the slots still free, the ranks given, and the
// place of the last torrent in it. A torrent added after them changes no
// earlier torrent's turn or rank, so it takes its own from here. What moved
// since the pass (a torrent gone or finished, one placed before the end) is
// corrected by the next, which those ask for.
#[derive(Debug, Clone, Copy)]
pub struct QueueEnd {
    pub slots: status::Slots,
    pub last: Option<(i64, JobId)>,
}

impl TorrentService {
    /// Put the torrents in the queue that `queue` publishes, and send its
    /// actions on a torrent here.
    ///
    /// The torrents also take their share of the global download limit from
    /// it, and follow its global pause.
    ///
    /// It also seats the torrents as the queue's torrent class, so tests and
    /// callers that start the client themselves get the whole wiring; the
    /// server wires first and seats only once [`Self::start_seated`] has
    /// started the client.
    pub fn publish_to(&self, queue: SchedulerHandle) {
        self.wire_to(queue.clone());
        queue.state().classes().seat(self.class());
    }

    /// Start the client without waiting on its torrents, and seat it as
    /// the torrent class of the queue it was wired to. What a start reads
    /// before any torrent, its tracker rules and the last torrent's key,
    /// fails the start: a client that failed to start is never the class
    /// the job layer hands torrents to. The stored torrents are then read
    /// on a task the service keeps, a page at a time, and the tick starts
    /// once the last is in; the caller goes on at once. A page the database
    /// fails to give is said, and shown with the service's warnings: the
    /// tick starts then, the torrents read so far run, and each tick reads
    /// that page again until the load ends.
    pub async fn start_seated(&self) -> Result<(), StateFault> {
        let through = self.begin().await?;
        if let Some(queue) = self.queue() {
            queue.state().classes().seat(self.class());
        }
        let service = self.clone();
        self.keep(tokio::spawn(async move {
            if service.load(through).await.is_ok() {
                service.after_load().await;
            }
            service.run(service.inner.sessions.on()).await;
        }));
        Ok(())
    }

    // The queue wiring without the seat: holds, starts and the queue the
    // torrents are published to.
    pub fn wire_to(&self, queue: SchedulerHandle) {
        let mut hold = queue.state().subscribe_holds();
        let mut starts = queue.state().subscribe_starts();
        *self
            .inner
            .queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(queue);
        let service = self.clone();
        self.keep(tokio::spawn(async move {
            while hold.changed().await.is_ok() {
                service.apply_queue().await;
                service.publish().await;
            }
        }));
        // A start of every torrent looks again at those held for their
        // files, as a start of one does. Starts asked for while a look runs
        // are one more look, after it.
        let service = self.clone();
        self.keep(tokio::spawn(async move {
            while starts.changed().await.is_ok() {
                service.look_again_held().await;
            }
        }));
    }

    // The torrents as a job class: the job layer's way to them, which does
    // not keep the service alive.
    pub fn class(&self) -> Arc<dyn JobClass> {
        Arc::new(TorrentClass {
            inner: Arc::downgrade(&self.inner),
        })
    }

    pub(super) fn queue(&self) -> Option<SchedulerHandle> {
        self.inner
            .queue
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    // The pause of one torrent is the pause of many: its intent and the end
    // of a magnet's fetch land under one hold of the torrents, so a resume
    // comes before both or after both.
    pub async fn pause(&self, job_id: JobId) -> Result<(), ActionError> {
        self.pause_many(&[job_id])
            .await
            .remove(&job_id)
            .unwrap_or(Err(ActionError::NotFound(job_id)))
    }

    /// Resume a paused torrent, or one its seeding goal stopped.
    pub async fn resume(&self, job_id: JobId) -> Result<(), ActionError> {
        self.with_torrent(job_id, |torrent| {
            self.let_crashed_go(job_id, torrent);
            Ok(())
        })
        .await?;
        self.set_intent(job_id, TorrentIntent::Resumed).await?;
        self.with_torrent(job_id, |torrent| {
            torrent.copy_error = None;
            // A torrent waiting for room fetches again now, once, whatever
            // the readings say, as a usenet job held for a full disk does
            // when resumed. A write that finds no room again holds it again.
            if torrent.disk_held == Some(DiskHeld::Writing) {
                if let Some(run) = torrent
                    .attached
                    .as_ref()
                    .and_then(|attached| attached.handle.live())
                {
                    run.leave_upload_mode();
                }
                self.end_disk_wait(job_id, Some(torrent));
            }
            Ok(())
        })
        .await?;
        // A fetch the pause ended starts again.
        let refetch = self
            .with_torrent(job_id, |torrent| {
                Ok(torrent
                    .resolving
                    .take_if(|fetch| matches!(fetch, Resolving::Paused))
                    .is_some())
            })
            .await?;
        if refetch {
            self.resolve(job_id).await;
        }
        // A start looks again for files that were missing (qBittorrent
        // `TorrentImpl::start`, torrentimpl.cpp:2048-2053).
        let found = self.look_again(job_id).await;
        self.apply_queue().await;
        // Answered without waiting on its route, as an add is.
        if found {
            self.spawn_attach(job_id).await;
        }
        self.publish().await;
        Ok(())
    }

    pub async fn set_forced(&self, job_id: JobId, forced: bool) -> Result<(), ActionError> {
        {
            self.ensure(&[job_id]).await;
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            self.db(move |db| db.set_torrent_forced(job_id, forced))
                .await
                .map_err(|error| ActionError::State(state_error(error)))?;
            torrent.record.forced = forced;
        }
        self.apply_queue().await;
        self.publish().await;
        Ok(())
    }

    /// A queue action on a torrent. A move changes its place in the
    /// download queue; the top priority forces it past the queue, and any
    /// other leaves it to the queue.
    pub async fn act(&self, job_id: JobId, action: QueueAction) -> Result<(), ActionError> {
        match action {
            QueueAction::Pause => self.pause(job_id).await,
            QueueAction::Resume => self.resume(job_id).await,
            QueueAction::Cancel(origin) => {
                let delete_files = origin != CancellationOrigin::UserKeepingFiles;
                // A cancel the caller asked for is never refused for a
                // seeding goal still to meet; one Weaver decides on is.
                self.remove_as(
                    job_id,
                    delete_files,
                    origin.is_user(),
                    super::scripts::Ending::Asked,
                )
                .await
            }
            QueueAction::Update(update) => self.update(job_id, update).await,
            QueueAction::Move(target) => self.reorder(&[job_id], target).await,
        }
    }

    /// Moves `job_ids` in the download queue as qBittorrent's queue actions
    /// do (`SessionImpl::increaseTorrentsQueuePos` and the others): of the
    /// torrents named, those still downloading, taken in queue order, each
    /// move one place up for a negative offset, starting with the first, or
    /// one down for a positive one, starting with the last; to the top
    /// starting with the last, so they keep their order there; to the bottom
    /// starting with the first. A seed has no place to move (libtorrent
    /// `torrent::finished` takes it out of the queue). Nothing moves a
    /// torrent past the queue: forcing does that.
    ///
    /// Asked for while the stored torrents are still being read, the move
    /// is kept and made once the last is in, among all of them, after the
    /// moves asked before it: a place among only some of the queue is no
    /// place.
    pub async fn reorder(
        &self,
        job_ids: &[JobId],
        target: QueueMoveTarget,
    ) -> Result<(), ActionError> {
        self.ensure(job_ids).await;
        {
            let live = self.inner.live.lock().await;
            if let Some(&missing) = job_ids.iter().find(|job_id| !live.contains_key(job_id)) {
                return Err(ActionError::NotFound(missing));
            }
            // Under the lock the load ends under: kept, or made now.
            let mut marks = locked(&self.inner.load_marks);
            if self.loading() {
                marks.asked.push(Asked::Reorder(job_ids.to_vec(), target));
                return Ok(());
            }
        }
        if self.reorder_now(job_ids, target).await? {
            self.apply_queue().await;
            self.publish().await;
        }
        Ok(())
    }

    // `reorder` among the torrents here now: whether any place changed.
    pub(super) async fn reorder_now(
        &self,
        job_ids: &[JobId],
        target: QueueMoveTarget,
    ) -> Result<bool, ActionError> {
        {
            let mut live = self.inner.live.lock().await;
            if let Some(&missing) = job_ids.iter().find(|job_id| !live.contains_key(job_id)) {
                return Err(ActionError::NotFound(missing));
            }
            let mut order: Vec<&Live> =
                live.values().filter(|torrent| !torrent.seeding()).collect();
            order.sort_by_key(|torrent| (torrent.record.queue_position, torrent.record.job_id));
            let order: Vec<JobId> = order.iter().map(|torrent| torrent.record.job_id).collect();
            let named: HashSet<JobId> = job_ids.iter().copied().collect();
            let order = moved_order(order, &named, target);
            // The torrents still downloading take the places they held among
            // themselves, in their new order; a seed keeps its own.
            let mut places: Vec<i64> = order
                .iter()
                .map(|job_id| live[job_id].record.queue_position)
                .collect();
            places.sort_unstable();
            let moved: Vec<(JobId, i64)> = order
                .iter()
                .zip(places)
                .filter(|(job_id, place)| live[*job_id].record.queue_position != *place)
                .map(|(job_id, place)| (*job_id, place))
                .collect();
            if moved.is_empty() {
                return Ok(false);
            }
            // The write runs off the runtime; the list stays held, so no
            // other change of these torrents lands between it and theirs.
            let db = self.inner.db.clone();
            let moved = tokio::task::spawn_blocking(move || {
                db.set_torrent_queue_positions(&moved).map(|()| moved)
            })
            .await
            .map_err(crate::StateError::TaskEnded)
            .and_then(|result| result)
            .map_err(|error| ActionError::State(state_error(error)))?;
            for (job_id, place) in moved {
                if let Some(torrent) = live.get_mut(&job_id) {
                    torrent.record.queue_position = place;
                }
            }
        }
        Ok(true)
    }

    async fn update(&self, job_id: JobId, update: JobUpdate) -> Result<(), ActionError> {
        if update.name.is_some() || !matches!(update.password, FieldUpdate::Unchanged) {
            return Err(ActionError::Invalid(InvalidCause::KeepsItsName));
        }
        let forced = match &update.metadata {
            FieldUpdate::Unchanged => None,
            FieldUpdate::Clear => Some(false),
            FieldUpdate::Set(metadata) => Some(metadata.iter().any(|(key, value)| {
                key.eq_ignore_ascii_case(PRIORITY_ATTRIBUTE_KEY) && top_priority(value)
            })),
        };
        match update.category {
            FieldUpdate::Unchanged => {}
            FieldUpdate::Clear => self.set_category(job_id, None).await?,
            FieldUpdate::Set(name) => self.set_category(job_id, Some(name)).await?,
        }
        match forced {
            Some(forced) => self.set_forced(job_id, forced).await,
            None => Ok(()),
        }
    }
}

// The torrents as a class of job in the queue: the actions on them, their
// side of the global limits and their intake.
struct TorrentClass {
    inner: Weak<Inner>,
}

impl TorrentClass {
    fn service(&self) -> Option<TorrentService> {
        self.inner.upgrade().map(|inner| TorrentService { inner })
    }
}

impl ClassRate for TorrentClass {
    fn sample(&self) -> u64 {
        self.inner
            .upgrade()
            .map_or(0, |inner| inner.sessions.rates().sample())
    }

    fn sent(&self) -> u64 {
        self.inner
            .upgrade()
            .map_or(0, |inner| inner.sessions.rates().sent())
    }

    fn set_rates(&self, rates: ClassRates) {
        if let Some(inner) = self.inner.upgrade() {
            inner.sessions.rates().set(rates);
        }
    }
}

#[async_trait::async_trait]
impl JobClass for TorrentClass {
    fn protocol(&self) -> Protocol {
        Protocol::Torrent
    }

    // The actions of one request as one unit (`act_many`).
    async fn act(
        &self,
        actions: Vec<(JobId, QueueAction)>,
    ) -> BTreeMap<JobId, Result<(), SchedulerError>> {
        let Some(service) = self.service() else {
            return actions
                .into_iter()
                .map(|(job_id, _)| (job_id, Err(SchedulerError::JobNotFound(job_id))))
                .collect();
        };
        service
            .act_many(actions)
            .await
            .into_iter()
            .map(|(job_id, result)| (job_id, result.map_err(scheduler_error)))
            .collect()
    }

    fn rate(&self) -> Option<&dyn ClassRate> {
        Some(self)
    }

    fn intake(&self) -> Option<&dyn ClassIntake> {
        Some(self)
    }

    // Close enough TCP peers on the tunnel's torrent sessions to cover the
    // bytes, each at a peer socket's size, those the sessions would keep
    // least first: the choice a connection past the cap already makes. A
    // peer closed this way is no failure and stays a connect candidate.
    // Listeners and datagram sockets are never closed for it.
    fn give_back(&self, ask: crate::jobs::TunnelGiveBack) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        runtime.spawn(async move {
            let running = inner.sessions.running_on_tunnels().await;
            let dropped = answer_give_back(&running, &ask);
            weaver_tunnel::metrics::record_socket_peers_dropped(dropped as u64);
        });
    }
}

// Read what torrents owe the tunnel now, close that many TCP peers' worth,
// and say how many closed. An answer that owed some and closed none tells
// the tunnel, so it does not wake torrents again until their holdings there
// change.
fn answer_give_back(
    running: &std::collections::BTreeMap<
        crate::torrents::sessions::RouteKey,
        (
            Arc<weaver_torrent::Session>,
            Arc<crate::torrents::net::PeerTunnels>,
        ),
    >,
    ask: &crate::jobs::TunnelGiveBack,
) -> usize {
    let owed = ask.owed.bytes();
    if owed == 0 {
        return 0;
    }
    let peer = weaver_tunnel::pipe::stream_bytes(None);
    let peers = usize::try_from(owed.div_ceil(peer)).unwrap_or(usize::MAX);
    let dropped = give_back_peers(running, ask, peers);
    if dropped == 0 {
        ask.owed.dry();
    }
    dropped
}

// Close up to `peers` TCP peers of the asking tunnel's torrent sessions,
// those each session would keep least first, and say how many. Only a peer
// whose every live connection rides the asking tunnel is closed: one on
// another rung, another tunnel or the kernel's sockets never is.
fn give_back_peers(
    running: &std::collections::BTreeMap<
        crate::torrents::sessions::RouteKey,
        (
            Arc<weaver_torrent::Session>,
            Arc<crate::torrents::net::PeerTunnels>,
        ),
    >,
    ask: &crate::jobs::TunnelGiveBack,
    peers: usize,
) -> usize {
    give_back_through(running, ask, peers, |(session, tunnels), peers| {
        let on = |addr| tunnels.only_on(addr, |egress, proxies| ask.rides(egress, proxies));
        session.give_back_tcp_peers(peers, &on)
    })
}

// Hand up to `peers` to `close` of each running session the ask names, in
// its order, and say how many it closed. Once nothing is owed, before
// torrents act or while they do, nothing more closes: it is read just before
// each session's peers close.
pub fn give_back_through<S>(
    running: &std::collections::BTreeMap<crate::torrents::sessions::RouteKey, S>,
    ask: &crate::jobs::TunnelGiveBack,
    peers: usize,
    mut close: impl FnMut(&S, usize) -> usize,
) -> usize {
    let mut dropped = 0;
    for key in &ask.torrent_routes {
        if dropped == peers || !ask.owed.stands() {
            break;
        }
        let Some(session) = running.get(key) else {
            continue;
        };
        dropped += close(session, peers - dropped);
    }
    dropped
}

#[async_trait::async_trait]
impl ClassIntake for TorrentClass {
    fn takes_new(&self) -> Result<(), AddRefusal> {
        match self.service() {
            Some(service) if service.takes_new() => Ok(()),
            Some(_) => Err(refusal(AddError::Off)),
            None => Err(AddRefusal::not_running(Protocol::Torrent)),
        }
    }

    fn taking(&self) -> Option<watch::Receiver<bool>> {
        self.service().map(|service| service.taking())
    }

    fn finished(&self) -> Option<broadcast::Receiver<FinishedTorrent>> {
        self.service().map(|service| service.subscribe_finished())
    }

    fn ready(&self) -> Option<broadcast::Receiver<JobId>> {
        self.service().map(|service| service.subscribe_ready())
    }

    async fn add(&self, submission: Submission) -> Result<JobId, AddRefusal> {
        let service = self
            .service()
            .ok_or_else(|| AddRefusal::not_running(Protocol::Torrent))?;
        let request = AddRequest::of(submission).map_err(refusal)?;
        service.add(request).await.map_err(refusal)
    }

    async fn fetch(
        &self,
        proxies: &ProxyRuntime,
        url: &reqwest::Url,
        cookie: Option<&str>,
    ) -> Result<Result<Vec<u8>, TorrentFetchError>, AddRefusal> {
        let service = self
            .service()
            .ok_or_else(|| AddRefusal::not_running(Protocol::Torrent))?;
        Ok(service.fetch_url(proxies, None, url, cookie).await)
    }

    async fn cross_seed(
        &self,
        metainfo: Vec<u8>,
        asker: CrossSeedAsker,
        reached: Reached,
    ) -> Result<CrossSeedAnswer, AddRefusal> {
        let service = self
            .service()
            .ok_or_else(|| AddRefusal::not_running(Protocol::Torrent))?;
        let asked = service
            .cross_seed_asked(metainfo, None, asker, reached)
            .await;
        let came = match asked.came {
            Ok(CrossSeedOutcome::Added(added)) => CrossSeedCame::Made(CrossSeedMade {
                job_id: added.job_id,
                decision: added.start.decision(),
            }),
            Ok(CrossSeedOutcome::WouldAdd(would)) => {
                CrossSeedCame::Would(would.start.would_decide())
            }
            // An automatic one adds no tracker.
            Ok(
                CrossSeedOutcome::TrackersAdded { .. } | CrossSeedOutcome::TrackersLeftOut { .. },
            ) => CrossSeedCame::Refused(SnatchDecision::AlreadyHeld),
            Err(CrossSeedRefusal::Add(AddError::Off)) => return Err(refusal(AddError::Off)),
            Err(refused) => {
                tracing::debug!(origin = ?asker.origin, id = asker.id, refusal = %refused, "a cross-seed was not made");
                match (refused.wait(), service.made_for(&refused, asker.item).await) {
                    (_, Ok(Some(made))) => CrossSeedCame::Made(made),
                    (_, Err(cause)) => CrossSeedCame::Waits {
                        cause,
                        on: Vec::new(),
                        on_index: false,
                    },
                    (Some(cause), Ok(None)) => CrossSeedCame::Waits {
                        cause,
                        on: asked.waits_on,
                        on_index: asked.waits_on_index,
                    },
                    (None, Ok(None)) => CrossSeedCame::Refused(decision_of(&refused)),
                }
            }
        };
        Ok(CrossSeedAnswer {
            hashes: asked.hashes,
            came,
            source: asked.source,
            reached: asked.reached,
        })
    }
}

impl TorrentService {
    // The torrent added for `item`, when that is the one `refused` says is
    // here already.
    async fn made_for(
        &self,
        refused: &CrossSeedRefusal,
        item: Option<SnatchKey>,
    ) -> Result<Option<CrossSeedMade>, CrossSeedWait> {
        let (CrossSeedRefusal::AlreadyHeld(held), Some(item)) = (refused, item) else {
            return Ok(None);
        };
        let made = self
            .db(move |db| db.snatch_made(item))
            .await
            .map_err(|error| {
                tracing::warn!(%error, "whether a cross-seed was added for an item could not be read");
                CrossSeedWait::Store
            })?;
        Ok(made
            .filter(|(job_id, _)| job_id == held)
            .map(|(job_id, decision)| CrossSeedMade { job_id, decision }))
    }
}

// What a refusal decides of the item it was asked for by. One that decides
// nothing yet (`CrossSeedRefusal::wait`) is what it would be were it final.
pub(super) fn decision_of(refused: &CrossSeedRefusal) -> SnatchDecision {
    match refused {
        CrossSeedRefusal::AlreadyHeld(_) => SnatchDecision::AlreadyHeld,
        CrossSeedRefusal::Add(error) => match error {
            AddError::Invalid(_) => SnatchDecision::NotATorrent,
            AddError::Refused(_)
            | AddError::Duplicate(_)
            | AddError::EndedFor(_)
            | AddError::NoNetwork(_)
            | AddError::Off
            | AddError::State(_)
            | AddError::Forbidden(_) => SnatchDecision::NotAdmitted,
        },
        // Of those that could be looked at.
        CrossSeedRefusal::NothingAlike { .. } | CrossSeedRefusal::NotAllSeen(_) => {
            SnatchDecision::NothingAlike
        }
        CrossSeedRefusal::NoMatch { refusal, .. } => match refusal {
            MatchRefusal::TooMuchMissing { .. } => SnatchDecision::TooMuchMissing,
            MatchRefusal::NoPartner { .. }
            | MatchRefusal::SameInfoHash
            | MatchRefusal::NoFiles
            | MatchRefusal::NothingPaired => SnatchDecision::NoMatch,
        },
        CrossSeedRefusal::NotProven { .. } | CrossSeedRefusal::NotRestored { .. } => {
            SnatchDecision::NotProven
        }
        CrossSeedRefusal::NotPlaced { refusal, .. } => match refusal {
            PlaceRefusal::SharedPiece { .. } => SnatchDecision::SharedPiece,
            PlaceRefusal::PathTaken { .. } => SnatchDecision::PathTaken,
            PlaceRefusal::DestinationExists
            | PlaceRefusal::BeingPlaced
            | PlaceRefusal::OwnerUnread
            | PlaceRefusal::Folder(_)
            | PlaceRefusal::NoLink
            | PlaceRefusal::SourceClosed
            | PlaceRefusal::SourceMissing { .. }
            | PlaceRefusal::SourceOutside { .. }
            | PlaceRefusal::SourceChanged { .. }
            | PlaceRefusal::Path { .. }
            | PlaceRefusal::File { .. } => SnatchDecision::NotPlaced,
        },
        CrossSeedRefusal::Failed(_) => SnatchDecision::NotPlaced,
        // No item is handed over in a build without it, and with it off one
        // waits.
        CrossSeedRefusal::NoCrossSeeding(_) => SnatchDecision::NotAdmitted,
    }
}

// A refused add, as the intakes tell refusals apart, in the client's words.
impl From<AddError> for AddRefusal {
    fn from(error: AddError) -> Self {
        refusal(error)
    }
}

fn refusal(error: AddError) -> AddRefusal {
    let reason = match &error {
        AddError::Invalid(_) => RefusalReason::Invalid,
        AddError::Refused(Refusal::Removing(_)) => RefusalReason::Removing,
        AddError::Refused(Refusal::FilesLeaving(_)) => RefusalReason::FilesLeaving,
        AddError::Refused(_) => RefusalReason::Refused,
        AddError::Duplicate(job_id) | AddError::EndedFor(job_id) => {
            RefusalReason::Duplicate(*job_id)
        }
        AddError::NoNetwork(_) => RefusalReason::NoNetwork,
        AddError::Off => RefusalReason::Off,
        AddError::State(_) => RefusalReason::State,
        AddError::Forbidden(_) => RefusalReason::Invalid,
    };
    AddRefusal {
        reason,
        text: error.to_string(),
    }
}

pub fn scheduler_error(error: ActionError) -> SchedulerError {
    use crate::jobs::error::{ConflictCause, InputFault, InternalFault};
    use crate::torrents::rename::RenameCode;
    let refused =
        |error: ActionError| SchedulerError::InvalidInput(InputFault::Torrent(error.into()));
    let conflict =
        |error: ActionError| SchedulerError::Conflict(ConflictCause::Torrent(error.into()));
    match error {
        ActionError::NotFound(job_id) => SchedulerError::JobNotFound(job_id),
        ActionError::UnmetGoal(_) | ActionError::Conflict(_) => conflict(error),
        ActionError::Invalid(_) | ActionError::Forbidden(_) | ActionError::Moving => refused(error),
        ActionError::State(_) | ActionError::Unanswered(_) | ActionError::Stopping => {
            SchedulerError::Internal(InternalFault::Torrent(error.into()))
        }
        ActionError::Rename(ref refusal) => match refusal.code {
            RenameCode::NameTaken | RenameCode::SharedFile | RenameCode::RenameFailed => {
                conflict(error)
            }
            RenameCode::InvalidName
            | RenameCode::NoSuchPath
            | RenameCode::PaddingFile
            | RenameCode::LinkedPath
            | RenameCode::NoRootFolder => refused(error),
        },
    }
}

// The top priority a job can be given.
pub(super) fn top_priority(value: &str) -> bool {
    use crate::post_processing::scan::numeric_priority;
    numeric_priority(value) >= numeric_priority(JobPriority::High.as_str())
}

// `order` with each torrent `named` moved to `target`, as one splice of each
// after another gives it: for an offset up, each named torrent in queue
// order moves that many places up, past any named torrent already there;
// for one down, each in reverse queue order moves that many places down;
// to the top, the named torrents in queue order, then the rest; to the
// bottom, the rest, then the named torrents in queue order. One pass over
// the order whatever the offset.
pub fn moved_order(
    order: Vec<JobId>,
    named: &HashSet<JobId>,
    target: QueueMoveTarget,
) -> Vec<JobId> {
    let (mut moved, rest): (Vec<JobId>, Vec<JobId>) =
        order.iter().partition(|job_id| named.contains(*job_id));
    let offset = match target {
        QueueMoveTarget::Top => {
            moved.extend(rest);
            return moved;
        }
        QueueMoveTarget::Bottom => {
            let mut rest = rest;
            rest.extend(moved);
            return rest;
        }
        QueueMoveTarget::Offset(offset) => offset,
    };
    let places = usize::try_from(offset.unsigned_abs()).unwrap_or(usize::MAX);
    if offset < 0 {
        moved_up(order.into_iter(), named, places)
    } else {
        let mut down = moved_up(order.into_iter().rev(), named, places);
        down.reverse();
        down
    }
}

// Each of `order` that is `named`, in turn, `places` places up, clamped at
// the top. A torrent moved up `places` places lands just before the last
// `places` torrents of those before it, which no later move reaches over:
// they stay in `window`, and what leaves it is placed for good.
fn moved_up(
    order: impl Iterator<Item = JobId>,
    named: &HashSet<JobId>,
    places: usize,
) -> Vec<JobId> {
    let mut placed = Vec::new();
    let mut window = VecDeque::new();
    for job_id in order {
        if !named.contains(&job_id) {
            window.push_back(job_id);
            if window.len() > places {
                placed.extend(window.pop_front());
            }
        } else if window.len() < places {
            // Fewer than `places` before it: to the top.
            window.push_front(job_id);
        } else {
            placed.push(job_id);
        }
    }
    placed.extend(window);
    placed
}
