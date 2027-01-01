// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::cause::InvalidCause;
use super::fault::Shared;
use super::intake::Resolving;
use super::live::{LeftRun, Live};
use super::scripts::{Ending, EndsTold};
use super::{
    ActionError, FailCause, Leaving, MemoryRelease, StateFault, TorrentService, hashes_of, report,
    unpacking_dir,
};
use crate::StateError;
use crate::jobs::JobId;
use crate::jobs::handle::JobInfo;
use crate::jobs::model::{CopiedHistoryStatus, HistoryStatus};
use crate::jobs::report::JobReport;
use crate::persistence::Database;
use crate::persistence::WriteLabel;
use crate::post_processing::handlers::RaisedEvent;
use crate::torrents::metrics::{FetchOutcome, LedgerTotals, TorrentEvent};
use crate::torrents::model::{HistoryEnd, current_name};
use crate::torrents::persistence::TorrentsPersistenceInsertPlacedTorrentInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceLiveHeldPathsInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceMarkTorrentRetiringInternalQueries;
use crate::torrents::persistence::{CompletedList, EndedFiles, HistoryFile, MadeRead};
use crate::torrents::protected::{Protected, emptied_by};
use crate::torrents::shared::{Kept, spare_shared};
use crate::torrents::side::Side;
use crate::torrents::store::TorrentStore;
use crate::torrents::tee::Tee;
use crate::torrents::{TorrentRecord, status};
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use weaver_server_disk::store::Location;
pub use weaver_server_pipeline::torrents::service::resolved;
pub(in crate::torrents) use weaver_server_pipeline::torrents::service::{
    Deletion, FilesFolder, delete_written, deletion, listed_files,
};
pub use weaver_server_pipeline::torrents::service::{
    finish_retiring, held_key, held_of, held_tops,
};

// Why a history row handed over with others was not queued.
#[derive(Debug, thiserror::Error)]
enum HistoryNotQueued {
    #[error("{0}")]
    Refused(Arc<StateError>),
    #[error("the writer answered for fewer rows")]
    FewerRows,
}

impl TorrentService {
    // The torrents' jobs, and among them, by when each was added, the
    // retiring ones whose history row waits for room.
    pub(super) fn with_retiring(&self, mut jobs: Vec<JobInfo>) -> Vec<JobInfo> {
        let retiring = self
            .inner
            .retiring
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if retiring.is_empty() {
            return jobs;
        }
        jobs.extend(retiring.values().cloned());
        jobs.sort_by(|one, other| {
            one.created_at_epoch_ms
                .total_cmp(&other.created_at_epoch_ms)
                .then(one.job_id.cmp(&other.job_id))
        });
        jobs
    }

    // The torrent cannot go on: it leaves as a failed job and its data stays.
    pub async fn fail(&self, job_id: JobId, cause: FailCause) {
        // On the heap: retiring a torrent holds all of it, and so would every
        // step that may fail one. A torrent fails once.
        Box::pin(self.retire_failed(job_id, cause)).await;
    }

    async fn retire_failed(&self, job_id: JobId, cause: FailCause) {
        let torrent = {
            let mut live = self.live_for_edit(&[job_id]).await;
            // One whose removal has begun is the removal's to retire: a
            // failure written beside its mark would leave the mark for a
            // later start to act on after its row went to history.
            // Kept on it: a removal that then fails before its mark lands
            // fails it with this.
            if let Some(torrent) = live.get_mut(&job_id)
                && torrent.removing
            {
                tracing::debug!(job_id = job_id.0, error = %cause, "a torrent being removed failed; its removal retires it");
                torrent.failed_removing.get_or_insert(cause);
                return;
            }
            self.unlive(&mut live, job_id)
        };
        let Some((mut torrent, leaving)) = torrent else {
            return;
        };
        self.fail_hold().await;
        // What its start promised and did not land goes back.
        if let Some(intake) = &torrent.intake {
            intake.room().release_start();
        }
        let told = self.told_as_it_fails(&torrent, &cause);
        // Its slot and rank go to the torrents after it.
        self.inner.signal.want_pass();
        self.inner.counters.event(TorrentEvent::Failed);
        self.out_for_good(&mut torrent).await;
        self.read_last(&mut [&mut torrent]).await;
        let ended = self.end_events(&mut torrent, told);
        let written = read_written(self.written_of(&torrent)).await;
        let retired = self
            .ready_history(
                torrent,
                leaving,
                HistoryEnd::Failed,
                Some(&cause),
                written,
                false,
                Shown::Now,
                ended,
            )
            .await;
        #[cfg(any(test, feature = "test-support"))]
        super::locked(&self.inner.holds.seams.failed).push((job_id, cause));
        self.to_history(vec![retired]).await;
    }

    // A torrent leaving, failed or removed: its tee stopped first, so a
    // checkpoint of it held on its lane ends before the saves it makes on
    // leaving its session wait behind that lane; then out of its session.
    // Its unpacking goes with it, so the checkpoint lost nothing a later
    // start would read. `read_last` ends it.
    async fn out_for_good(&self, torrent: &mut Live) {
        if let Some(tee) = torrent.store.as_ref().and_then(|store| store.tee()) {
            self.stop_tee(torrent.record.job_id, &tee).await;
        }
        self.detach_for_good(torrent).await;
    }

    // Torrents out of their sessions for good (`out_for_good`), read for the
    // last time: their history, their events and the usage they leave have
    // what each run moved to its end. The waits for those ends share one
    // bound. Then what each store has queued to be written is given up, and
    // its files let go.
    async fn read_last(&self, torrents: &mut [&mut Live]) {
        let left: Vec<LeftRun> = torrents.iter().flat_map(|one| one.left_runs()).collect();
        self.runs_over(&left).await;
        let now = self.inner.clock.unix_ms();
        for torrent in torrents {
            // Every run it left is among those waited for: it is in no
            // session, and its own are all it has.
            let own: Vec<LeftRun> = torrent.left_runs().collect();
            torrent.count_last(&own, now);
            super::locked(&self.inner.published_at).left(
                torrent.record.job_id,
                Some(LedgerTotals::of(&torrent.counters)),
            );
            if let Some(store) = torrent.store.clone() {
                store.forget().await;
            }
        }
    }

    // A torrent gone before its restored store was handed in lets go of
    // that store: its tee stopped (`stop_tee`), then what it has queued to
    // be written given up and its files let go. Nothing of it is left held,
    // retrying, or standing in a flush's way.
    pub(super) async fn let_go_of(&self, job_id: JobId, store: &TorrentStore) {
        if let Some(tee) = store.tee() {
            self.stop_tee(job_id, &tee).await;
        }
        store.forget().await;
    }

    // A tee's runs stopped and waited on, and no checkpoint of it taken
    // after. One of its checkpoints that the stop ends records a failure;
    // a write behind it on its lane lets that go.
    pub(super) async fn stop_tee(&self, job_id: JobId, tee: &Tee) {
        tee.stop().await;
        tee.stop_checkpoints();
        drop(
            self.queue_save(job_id, WriteLabel::TorrentCheckpointLetGo, move |db| {
                db.forget_checkpoint_failure(job_id);
                Ok(())
            }),
        );
    }

    // A torrent that left the live ones, readied for history: its row, to
    // go out of the torrents and into the finished jobs (`to_history`), listing
    // of what it `written` what is still there once its removal is done
    // with it, and the script events its end raises, `ended`. A complete
    // one lists the files it held whole, from its own file list, or none
    // once its files were `deleted`.
    #[allow(clippy::too_many_arguments)]
    async fn ready_history(
        &self,
        mut torrent: Live,
        leaving: Leaving,
        status: HistoryEnd,
        cause: Option<&FailCause>,
        written: Wrote,
        deleted: bool,
        shown: Shown,
        ended: Vec<RaisedEvent>,
    ) -> Retired {
        let job_id = torrent.record.job_id;
        let completed = (status == HistoryEnd::Complete)
            .then(|| completed_list(&torrent, &written.outputs, deleted));
        // Its row may not have this yet: it is written at a tick.
        let led = torrent
            .store
            .as_ref()
            .and_then(|store| store.files().folder_led());
        let files = history_files(written.deletion).await;
        self.inner.env.outside.leave(job_id.0);
        // A copy out of the side store under way ends before the store goes.
        if let Some(task) = torrent.leveling.take().and_then(|leveling| leveling.task) {
            let _ = task.await;
        }
        if let Some(store) = &torrent.store {
            store.forget().await;
            // Its side store goes with it: nothing else reads it.
            if let Some(side) = store.side_path() {
                let removed = tokio::task::spawn_blocking(move || Side::remove(&side)).await;
                if let Ok(Err(error)) = removed {
                    tracing::warn!(job_id = job_id.0, error = %error, "could not remove a torrent's side store");
                }
            }
        }
        let (report, row) = self.history_of(&torrent, status, cause);
        Retired {
            row,
            status: status.status(),
            leaving,
            job: report.job_info(),
            files,
            held: EndedFiles { completed, led },
            shown,
            short: !torrent.complete(),
            ended,
        }
    }

    // Torrents that left the live ones, to history, in order: their history
    // rows and their removals, one write for one torrent and one for a
    // batch's (`write_histories`); then for each, the memory a download cut
    // short held given back, and its script event queued. The job is never
    // in neither, so an event raised while it was live, still being queued,
    // finds it.
    pub(super) async fn to_history(&self, retired: Vec<Retired>) {
        let mut retired = retired;
        match retired.len() {
            0 => {}
            1 => {
                let Some(one) = retired.pop() else { return };
                let Retired {
                    row,
                    status,
                    leaving,
                    job,
                    files,
                    held,
                    shown,
                    short,
                    ended,
                } = one;
                self.write_history(
                    row,
                    status.into(),
                    true,
                    job,
                    files,
                    held,
                    shown,
                    Some(leaving),
                )
                .await;
                self.after_history(short, ended);
            }
            _ => self.write_histories(retired).await,
        }
    }

    // What follows a retired torrent's history row: one that left short of
    // complete ended its download here, out of its session, and what it
    // held for that goes back, as a cancelled or failed NZB job's does (a
    // seed's download ended as it completed); then its script events.
    fn after_history(&self, short: bool, ended: Vec<RaisedEvent>) {
        if short {
            self.release_memory(MemoryRelease::Ended);
        }
        for raised in ended {
            self.queue_script_event(Some(raised));
        }
    }

    // `write_history` of each of a batch's retired torrents, their rows
    // queued as one write the writer takes in one transaction, and each
    // then awaited in turn as one torrent's is.
    async fn write_histories(&self, retired: Vec<Retired>) {
        let mut rows = Vec::with_capacity(retired.len());
        let mut after = Vec::with_capacity(retired.len());
        for one in retired {
            let Retired {
                row,
                status,
                leaving,
                job,
                files,
                held,
                shown,
                short,
                ended,
            } = one;
            let turn = self.history_turn(job.job_id);
            rows.push((job.job_id, row, status.into(), true, files, held));
            after.push((turn, job, shown, short, ended, leaving));
        }
        let mut queued = match self.inner.db.queue_torrent_histories(rows) {
            Ok(waits) => Ok(waits.into_iter()),
            Err(error) => Err(Arc::new(error)),
        };
        for (turn, job, shown, short, ended, leaving) in after {
            let waits = match &mut queued {
                Ok(waits) => waits.next().ok_or(HistoryNotQueued::FewerRows),
                Err(error) => Err(HistoryNotQueued::Refused(Arc::clone(error))),
            };
            self.land_history(waits, turn, true, job, shown, Some(leaving))
                .await;
            self.after_history(short, ended);
        }
    }

    // The torrent's job as it ends now, `status` for `error`, and its
    // history row.
    fn history_of(
        &self,
        torrent: &Live,
        status: HistoryEnd,
        cause: Option<&FailCause>,
    ) -> (JobReport, crate::history::JobHistoryRow) {
        let settings = self.settings();
        let now = self.inner.clock.unix_ms();
        let failure = cause.map(FailCause::job_failure);
        let mut report = report(
            self.view(&settings, torrent, now),
            status.status().job_status(failure.clone()),
            now,
        );
        report.shortfall = failure;
        let row = report.history_row(
            status.status(),
            Some(hashes_of(&torrent.record).best().0.to_vec()),
            now,
        );
        (report, row)
    }

    // The job's history row goes through the database writer's archives,
    // as an NZB job's does, with the `files` it wrote listed beside it for an
    // archive from history, and the torrent removed when it `retires`; then
    // the job goes to the queue's finished jobs. A row the database's disk
    // has no room for is kept there and written once its folder shows room;
    // the job reaches the finished jobs then, and this does not wait for
    // it. A row lost any other way is said, and the job goes on. A job
    // whose row waited for room shows its end at once when it is written:
    // the batch it ended in has published by then. A job that left the live
    // torrents comes with its `leaving`, which goes with the job to the
    // finished jobs, or with this when this is dropped first.
    #[allow(clippy::too_many_arguments)]
    async fn write_history(
        &self,
        row: crate::history::JobHistoryRow,
        status: CopiedHistoryStatus,
        retires: bool,
        job: JobInfo,
        files: Vec<HistoryFile>,
        held: EndedFiles,
        shown: Shown,
        leaving: Option<Leaving>,
    ) {
        let turn = self.history_turn(job.job_id);
        let queued = self
            .inner
            .db
            .queue_torrent_history(job.job_id, row, status, retires, files, held);
        self.land_history(queued, turn, retires, job, shown, leaving)
            .await;
    }

    // A history row queued for the job in its `turn` (`write_history`),
    // awaited: written, kept for room, or lost. A row a newer one took the
    // place of hands its `leaving` on to that row's waiter.
    async fn land_history(
        &self,
        queued: Result<
            (
                tokio::sync::oneshot::Receiver<()>,
                tokio::sync::oneshot::Receiver<()>,
            ),
            impl std::fmt::Display,
        >,
        turn: u64,
        retires: bool,
        job: JobInfo,
        shown: Shown,
        leaving: Option<Leaving>,
    ) {
        let job_id = job.job_id;
        let (mut written, kept) = match queued {
            Ok(both) => both,
            Err(error) => {
                tracing::warn!(job_id = job_id.0, error = %error, "could not record a torrent's history");
                if self.end_history_turn(job_id, turn) {
                    self.finished(job, shown, leaving).await;
                } else {
                    hand_on(leaving);
                }
                return;
            }
        };
        let landed = tokio::select! {
            biased;
            landed = &mut written => Some(landed.is_ok()),
            held = kept => match held {
                Ok(()) => None,
                Err(_) => Some((&mut written).await.is_ok()),
            },
        };
        match landed {
            Some(landed) => {
                if !self.end_history_turn(job_id, turn) {
                    hand_on(leaving);
                    return;
                }
                if !landed {
                    tracing::warn!(job_id = job_id.0, "could not record a torrent's history");
                }
                self.finished(job, shown, leaving).await;
            }
            None => {
                tracing::info!(
                    job_id = job_id.0,
                    "a torrent's history waits for room on the database's disk"
                );
                if retires {
                    self.show_retiring(&job);
                }
                let service = self.clone();
                tokio::spawn(async move {
                    let landed = written.await.is_ok();
                    // One a newer row took the place of was let go for it:
                    // the newer row's waiter finishes the job.
                    if service.end_history_turn(job_id, turn) {
                        if !landed {
                            tracing::warn!(
                                job_id = job_id.0,
                                "could not record a torrent's history"
                            );
                        }
                        service.finished(job, Shown::Now, leaving).await;
                    } else {
                        hand_on(leaving);
                    }
                });
            }
        }
    }

    // A new turn for the job's history row, the latest from now on.
    fn history_turn(&self, job_id: JobId) -> u64 {
        let turn = self.inner.next_history_turn.fetch_add(1, Ordering::Relaxed);
        self.inner
            .history_turns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(job_id, turn);
        turn
    }

    // Whether `turn` is still the job's latest, ending it when it is.
    fn end_history_turn(&self, job_id: JobId, turn: u64) -> bool {
        let mut turns = self
            .inner
            .history_turns
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if turns.get(&job_id) != Some(&turn) {
            return false;
        }
        turns.remove(&job_id);
        true
    }

    // A torrent removed whose history row the database's disk has no room
    // for stays in the queue as an NZB job's retiring row does, saying it
    // waits for disk space, until the row is written.
    fn show_retiring(&self, job: &JobInfo) {
        let mut job = job.clone();
        job.download_wait_reason = Some(crate::jobs::wait_reason::WaitCode::DiskSpace.into());
        self.inner
            .retiring
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(job.job_id, job.clone());
        if let Some(queue) = self.queue() {
            queue.publish_owned_job(crate::jobs::Protocol::Torrent, job);
        }
    }

    // A torrent's job, its history row written: out to the queue's
    // finished jobs, and out of the torrents shown, at once or by the
    // publish its batch ends with. Its `leaving` goes last, or for one with
    // none the job leaves those on their way here: `retired` rings either
    // way, and does when this is dropped part way.
    async fn finished(&self, job: JobInfo, shown: Shown, leaving: Option<Leaving>) {
        let job_id = job.job_id;
        self.inner
            .retiring
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&job_id);
        if shown == Shown::Now {
            self.publish().await;
        }
        if let Some(queue) = self.queue()
            && let Err(error) = queue.retire_job(job).await
        {
            tracing::warn!(job_id = job_id.0, error = %error, "a torrent did not reach history");
        }
        match leaving {
            Some(leaving) => drop(leaving),
            None => super::left(&self.inner, job_id),
        }
    }

    // The torrents a removal left retiring that the start could not write
    // to history: never live, each finishes its removal from its row as the
    // start does (`finish_retiring`) and is written through the kept
    // archives as a removal's row is, shown retiring while it waits for
    // room.
    pub(super) async fn retry_retiring(&self) {
        let (db, roots) = (self.inner.db.clone(), self.roots());
        let finished = tokio::task::spawn_blocking(move || finish_retiring(&db, roots.as_ref()));
        let rows = match finished.await {
            Ok(Ok(rows)) => rows,
            Ok(Err(error)) => {
                tracing::warn!(error = %error, "could not read the torrents a removal left retiring");
                return;
            }
            Err(error) => {
                tracing::warn!(error = %error, "could not read the torrents a removal left retiring");
                return;
            }
        };
        for (_, history, status, files) in rows {
            let mut job = crate::operations::backup::job_info_from_history(history.clone());
            job.protocol = crate::jobs::Protocol::Torrent;
            // Its file list is gone with its live state: what it held whole
            // is not known.
            let held = EndedFiles::default();
            self.write_history(history, status, true, job, files, held, Shown::Now, None)
                .await;
        }
    }

    /// Remove a torrent, as the operator asks: never refused for a seeding
    /// goal still to meet. The web asks the operator first.
    pub async fn remove(&self, job_id: JobId, delete_files: bool) -> Result<(), ActionError> {
        self.remove_as(job_id, delete_files, true, Ending::Asked)
            .await
    }

    pub(super) async fn remove_as(
        &self,
        job_id: JobId,
        delete_files: bool,
        confirm_unmet_goal: bool,
        ending: Ending,
    ) -> Result<(), ActionError> {
        // Its outcome is its job's: a job still waiting for the tick is
        // restored first.
        self.restore_job(job_id).await;
        // A session taking it finishes first; one not yet taking it finds
        // it gone and never does.
        let gate = self
            .inner
            .live
            .lock()
            .await
            .get(&job_id)
            .map(|torrent| Arc::clone(&torrent.gate))
            .ok_or(ActionError::NotFound(job_id))?;
        let gated = gate.lock_owned().await;
        // The rest runs on its own task: a request dropped part way, as a
        // client that goes away drops it, cannot leave the torrent marked
        // or flagged half removed. Once begun, the removal ends here.
        let work = self.inner.file_work.begin()?;
        let service = self.clone();
        work.run(async move {
            let _gated = gated;
            service
                .remove_gated(job_id, delete_files, confirm_unmet_goal, ending)
                .await
        })
        .await
        .map_err(|error| ActionError::State(StateFault::RemovalEnded(error.into())))?
    }

    // `remove_as` once its gate is held, on a task of its own.
    async fn remove_gated(
        &self,
        job_id: JobId,
        delete_files: bool,
        confirm_unmet_goal: bool,
        ending: Ending,
    ) -> Result<(), ActionError> {
        let settings = self.settings();
        let now = self.inner.clock.unix_ms();
        {
            let mut live = self.live_for_edit(&[job_id]).await;
            let torrent = live.get_mut(&job_id).ok_or(ActionError::NotFound(job_id))?;
            self.begin_removal(torrent, &settings, now, confirm_unmet_goal)?;
        }
        // Its row is marked retiring, with whether its files go, while it is
        // still live and before anything of it goes: a stop from here on
        // brings it back retiring, never live, and the next start finishes
        // the removal. A mark the database's disk has no room for does not
        // hold the removal back, which may be what frees that room: it goes
        // on as it did before marks, its history row kept for room. A mark
        // refused any other way fails the removal, and nothing changed.
        match self.mark_retiring(job_id, delete_files).await {
            Ok(()) => {}
            Err(StateError::OutOfSpace(error)) => {
                tracing::warn!(job_id = job_id.0, error = %error, "no room to mark a torrent's removal; it goes on unmarked");
            }
            Err(error) => return Err(self.mark_refused(job_id, error.into()).await),
        }
        self.remove_marked(job_id, delete_files, ending, Shown::Now, None)
            .await
    }

    // Whether the torrent may be removed now, and if so its removal begun:
    // a private one whose goal is unmet stays unless the removal knows, and
    // one whose files are moving stays until the move ends.
    pub(super) fn begin_removal(
        &self,
        torrent: &mut Live,
        settings: &super::settings::TorrentSettings,
        now: i64,
        confirm_unmet_goal: bool,
    ) -> Result<(), ActionError> {
        if torrent.record.private && !confirm_unmet_goal {
            let policy = settings.policy(&torrent.record, torrent.rule(&self.rules()));
            if let Some(left) =
                status::goal_left(&policy, &torrent.counters, torrent.have_bytes, now)
            {
                return Err(ActionError::UnmetGoal(left));
            }
        }
        // A move of its files and its removal never overlap: one under way
        // refuses the other, each seen under the live lock.
        if torrent.moving.is_some() {
            return Err(ActionError::Invalid(InvalidCause::MovingItsFiles));
        }
        torrent.removing = true;
        Ok(())
    }

    // A removal whose mark was refused ends: the torrent is live again, and
    // a failure that came while it was being removed, the removal's to
    // retire, fails it now.
    pub(super) async fn mark_refused(
        &self,
        job_id: JobId,
        error: Shared<StateError>,
    ) -> ActionError {
        let failed = self
            .inner
            .live
            .lock()
            .await
            .get_mut(&job_id)
            .and_then(|torrent| {
                torrent.removing = false;
                torrent.failed_removing.take()
            });
        if let Some(failed) = failed {
            self.fail(job_id, failed).await;
        }
        ActionError::State(StateFault::RemovalUnmarked(error))
    }

    // The rest of a removal once its mark is written: out of the live
    // torrents, its files gone when they go, and into history, its end
    // shown as `shown` says.
    pub(super) async fn remove_marked(
        &self,
        job_id: JobId,
        delete_files: bool,
        ending: Ending,
        shown: Shown,
        made: Option<MadeRead>,
    ) -> Result<(), ActionError> {
        let mut out = self
            .take_out(job_id, delete_files, ending, shown, made)
            .await?;
        self.read_taken(std::slice::from_mut(&mut out)).await;
        let taken = vec![self.taken(out).await];
        let retired = self.delete_taken(taken, &Arc::new(Kept::default())).await;
        self.to_history(retired).await;
        Ok(())
    }

    // The first part of `remove_marked`: out of the live torrents and out of
    // its session, what its run moved to its end not yet read
    // (`read_taken`).
    pub(super) async fn take_out(
        &self,
        job_id: JobId,
        delete_files: bool,
        ending: Ending,
        shown: Shown,
        made: Option<MadeRead>,
    ) -> Result<TakenOut, ActionError> {
        let (mut torrent, leaving) = self
            .unlive(&mut *self.inner.live.lock().await, job_id)
            .ok_or(ActionError::NotFound(job_id))?;
        // The job's outcome: complete, or cut short. Its unpacking's never
        // changes it.
        let status = if torrent.complete() {
            HistoryEnd::Complete
        } else {
            HistoryEnd::Cancelled
        };
        let told = self.told_as_it_is_removed(&torrent, ending);
        // Its slot and rank go to the torrents after it, by a pass asked for
        // now, or by the one its batch asks for once its last is out.
        if shown == Shown::Now {
            self.inner.signal.want_pass();
        }
        if let Some(Resolving::Fetching(fetch)) = torrent.resolving.take() {
            fetch.abort();
            self.inner.counters.fetch(FetchOutcome::Cancelled);
        }
        // Nothing of its unpacking writes, and nothing holds its files
        // open, as they go.
        self.out_for_good(&mut torrent).await;
        Ok(TakenOut {
            torrent: Box::new(torrent),
            leaving,
            status,
            told,
            made,
            delete_files,
            shown,
        })
    }

    // The last reading of torrents taken out together, whose waits share one
    // bound (`read_last`).
    pub(super) async fn read_taken(&self, out: &mut [TakenOut]) {
        let mut torrents: Vec<&mut Live> = out.iter_mut().map(|one| &mut *one.torrent).collect();
        self.read_last(&mut torrents).await;
    }

    // One taken out and read for the last time, with what it wrote and the
    // events its end raises; its files are still there (`delete_taken`).
    pub(super) async fn taken(&self, out: TakenOut) -> Taken {
        let TakenOut {
            mut torrent,
            leaving,
            status,
            told,
            made,
            delete_files,
            shown,
        } = out;
        let mut of = self.written_of(&torrent);
        of.made = made;
        let mut written = read_written(of).await;
        // Where it downloads before it moves under its save path.
        let moves = torrent.record.move_to.as_ref().filter(|_| delete_files);
        written.deletion.download_dir = moves
            .and(torrent.record.save_path.as_deref())
            .map(Location::from_text);
        let ended = self.end_events(&mut torrent, told);
        Taken {
            torrent,
            leaving,
            status,
            written,
            delete_files,
            shown,
            ended,
        }
    }

    // Of the files of `going`, torrents still live that a request removes
    // with their files, those that `keepers`, which it removes without
    // theirs, list. `made` is what each unpacked, where it was read.
    pub(super) async fn kept_of(
        &self,
        going: Vec<JobId>,
        keepers: BTreeSet<JobId>,
        made: &HashMap<JobId, MadeRead>,
    ) -> Kept {
        let of: Vec<WrittenOf> = {
            let live = self.inner.live.lock().await;
            going
                .iter()
                .filter_map(|job_id| live.get(job_id))
                .map(|torrent| {
                    let mut of = self.written_of(torrent);
                    // One that did not read takes none of them.
                    of.made = made
                        .get(&of.job_id)
                        .map(|made| Ok(made.as_ref().cloned().unwrap_or_default()));
                    of
                })
                .collect()
        };
        let db = self.inner.db.clone();
        let read = tokio::task::spawn_blocking(move || {
            let of = of
                .into_iter()
                .map(|of| (of.job_id, written_paths(of).deletion));
            Kept::read(&db, &keepers, of)
        });
        read.await.unwrap_or_else(|error| {
            tracing::warn!(error = %error, "could not read which files the torrents removed keep; those they may share stay");
            Kept::unread(going, StateError::TaskEnded(error))
        })
    }

    // The files of those of `taken` whose files go, deleted, then each
    // readied for history (`to_history`). Who else lists the files, and
    // which folders stay, is asked once for all of them, once nothing of
    // them runs, so it is read as late as it can be. What `kept` has of them
    // stays, though its keeper may be in history by now.
    pub(super) async fn delete_taken(
        &self,
        mut taken: Vec<Taken>,
        kept: &Arc<Kept>,
    ) -> Vec<Retired> {
        let mut going: Vec<(JobId, Wrote)> = taken
            .iter_mut()
            .filter(|one| one.delete_files)
            .map(|one| {
                let job_id = one.torrent.record.job_id;
                (job_id, std::mem::take(&mut one.written))
            })
            .collect();
        if !going.is_empty() {
            #[cfg(any(test, feature = "test-support"))]
            self.inner.holds.deleting.wait().await;
            let (db, roots) = (self.inner.db.clone(), self.roots());
            let kept = Arc::clone(kept);
            let deleted = tokio::task::spawn_blocking(move || {
                let mut deletions: Vec<_> = going
                    .iter_mut()
                    .map(|(job_id, written)| (*job_id, &mut written.deletion))
                    .collect();
                spare_shared(&db, &mut deletions, &kept);
                let ids: Vec<JobId> = deletions.iter().map(|(job_id, _)| *job_id).collect();
                let emptied = deletions
                    .iter()
                    .flat_map(|(_, deletion)| emptied_by(deletion));
                let protected = Protected::read(&db, roots.as_ref(), &ids, emptied);
                for (_, deletion) in &deletions {
                    delete_written(deletion, &protected);
                }
                going
            });
            let deleted = deleted.await.unwrap_or_else(|error| {
                tracing::warn!(error = %error, "could not delete the files of the torrents removed");
                Vec::new()
            });
            let went = taken.iter_mut().filter(|one| one.delete_files);
            for (one, (_, written)) in went.zip(deleted) {
                one.written = written;
            }
        }
        let mut retired = Vec::with_capacity(taken.len());
        for one in taken {
            self.inner.counters.event(TorrentEvent::Removed);
            retired.push(
                self.ready_history(
                    *one.torrent,
                    one.leaving,
                    one.status,
                    None,
                    one.written,
                    one.delete_files,
                    one.shown,
                    one.ended,
                )
                .await,
            );
        }
        retired
    }

    // A removal's mark on the torrent's row, written off the runtime.
    async fn mark_retiring(&self, job_id: JobId, delete_files: bool) -> Result<(), StateError> {
        self.mark_hold().await;
        let marked = self
            .db(move |db| db.mark_torrent_retiring(job_id, delete_files))
            .await;
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.marked.wait().await;
        marked
    }

    // What reading the torrent's written files takes, cloned under the
    // live lock so the read itself runs off it and off the runtime
    // (`read_written`).
    fn written_of(&self, torrent: &Live) -> WrittenOf {
        WrittenOf {
            db: self.inner.db.clone(),
            job_id: torrent.record.job_id,
            store: torrent.store.clone(),
            // A folder a torrent's files share is never its to remove.
            folder: FilesFolder::of(
                torrent.record.storage_dir.as_deref(),
                torrent.record.files_dir.as_deref(),
            ),
            work: self.inner.env.work.clone(),
            made: None,
        }
    }

    // What the torrent holds, written again from where its files are now
    // and what its row says unpacking placed beside them, read and
    // written off the runtime and outside the live lock. One whose files
    // are not known holds its whole folder.
    pub(super) async fn sync_held(&self, job_id: JobId) {
        if let Err(error) = self.write_held(job_id, None).await {
            tracing::warn!(job_id = job_id.0, error = %error, "could not write what a moved torrent holds; the next start writes it");
        }
    }

    // What the torrent holds once its files are at `to`, its storage and
    // files folders, added to what it holds before the first of them moves
    // there, so a file that reaches it is held from the moment it does
    // (`add_torrent_held`); what it held where they were stays until the
    // move ends (`sync_held`).
    pub(super) async fn hold_destination(
        &self,
        job_id: JobId,
        to: (Option<String>, Option<String>),
    ) -> Result<(), StateFault> {
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.moving.wait().await;
        self.write_held(job_id, Some(to)).await
    }

    // `sync_held`, or with `to`, `hold_destination`.
    async fn write_held(
        &self,
        job_id: JobId,
        to: Option<(Option<String>, Option<String>)>,
    ) -> Result<(), StateFault> {
        let (storage, files, layout, renamed) = self
            .with_torrent(job_id, |torrent| {
                Ok((
                    torrent.record.storage_dir.clone(),
                    torrent.record.files_dir.clone(),
                    torrent.layout.clone(),
                    Arc::clone(&torrent.renamed),
                ))
            })
            .await
            .map_err(|error| StateFault::HeldUnread(Box::new(error)))?;
        let adding = to.is_some();
        let (storage, files) = to.unwrap_or((storage, files));
        let db = self.inner.db.clone();
        #[cfg(any(test, feature = "test-support"))]
        let seams = Arc::clone(&self.inner.holds.seams);
        tokio::task::spawn_blocking(move || {
            let outputs = db.torrent_outputs(job_id)?;
            let tops = layout.as_deref().and_then(|layout| {
                held_tops(
                    layout
                        .files()
                        .enumerate()
                        .filter(|(_, file)| !file.padding)
                        .map(|(index, file)| current_name(&renamed, index, &file.name))
                        .chain(outputs.iter().map(String::as_str)),
                )
            });
            let held = held_of(storage.as_deref(), files.as_deref(), tops.as_ref());
            #[cfg(any(test, feature = "test-support"))]
            {
                let write = if adding {
                    super::HeldWrite::BeforeMove
                } else {
                    super::HeldWrite::AfterMove
                };
                if *super::locked(&seams.sync_held_fails) == Some(write) {
                    return Err(StateError::Database(
                        crate::persistence::StoreFault::injected("the held paths were refused"),
                    ));
                }
            }
            if adding {
                return db.add_torrent_held(job_id, &held);
            }
            db.set_torrent_held(job_id, held)
        })
        .await
        .map_err(StateError::TaskEnded)
        .and_then(|written| written)
        .map_err(StateFault::from)
    }
}

// A torrent removed that left the live ones and its session
// (`TorrentService::take_out`).
pub(super) struct TakenOut {
    torrent: Box<Live>,
    leaving: Leaving,
    status: HistoryEnd,
    told: Option<EndsTold<'static>>,
    made: Option<MadeRead>,
    delete_files: bool,
    shown: Shown,
}

// One read for the last time, its files not yet deleted
// (`TorrentService::taken`, `TorrentService::delete_taken`).
pub(super) struct Taken {
    torrent: Box<Live>,
    leaving: Leaving,
    status: HistoryEnd,
    written: Wrote,
    delete_files: bool,
    shown: Shown,
    ended: Vec<RaisedEvent>,
}

// A torrent that left the live ones, its history row not yet written
// (`TorrentService::ready_history`, `TorrentService::to_history`).
pub(super) struct Retired {
    row: crate::history::JobHistoryRow,
    // The status its row is written with.
    status: HistoryStatus,
    // On its way to the finished jobs until this goes.
    leaving: Leaving,
    job: JobInfo,
    files: Vec<HistoryFile>,
    // The files it held whole, when it completed, and where its folder led.
    held: EndedFiles,
    shown: Shown,
    // Whether it left short of complete, its download cut short.
    short: bool,
    // The events its end raises, queued once its row is.
    ended: Vec<RaisedEvent>,
}

// When a torrent that ended shows its end: at once, by a publish of the
// torrents, or by the one publish the batch it ended in makes once each of
// its torrents has ended. A publish of every torrent for each of a batch
// would cost the square of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Shown {
    Now,
    ByBatch,
}

// What reading a torrent's written files takes (`TorrentService::written_of`).
pub(in crate::torrents) struct WrittenOf {
    db: Database,
    job_id: JobId,
    store: Option<Arc<TorrentStore>>,
    folder: FilesFolder,
    work: Location,
    // What its row says its unpacking placed, when its batch read that for
    // all of them at once (`Database::torrents_made`); read here otherwise.
    made: Option<MadeRead>,
}

// What a torrent wrote: what a deletion of its files takes, the files
// unpacking placed beside them among it.
#[derive(Debug, Default)]
pub(in crate::torrents) struct Wrote {
    pub(in crate::torrents) deletion: Deletion,
    // What its unpacking placed, by name under the directory its files are
    // in, in the order its row keeps them.
    pub(in crate::torrents) outputs: Vec<String>,
}

// `written_paths`, off the runtime: its database read and the marker
// read of its unpacking directory block.
pub(in crate::torrents) async fn read_written(of: WrittenOf) -> Wrote {
    let job_id = of.job_id;
    tokio::task::spawn_blocking(move || written_paths(of))
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(job_id = job_id.0, error = %error, "could not read what a torrent wrote");
            Wrote::default()
        })
}

// What a deletion of the torrent's files removes (libtorrent
// `storage_utils::delete_files`): its listed files, whoever made them, what
// unpacking placed beside them, and its tee's directory, nothing else. What
// another torrent lists is left out as they go (`spare_shared`). Nothing under
// a folder that leads elsewhere than when its files were written.
fn written_paths(mut of: WrittenOf) -> Wrote {
    let job_id = of.job_id;
    let Some(store) = &of.store else {
        let outputs = match of.made.take() {
            Some(outputs) => outputs,
            None => of.db.torrent_outputs(job_id).map_err(Shared::from),
        };
        return Wrote {
            outputs: outputs.unwrap_or_default(),
            ..Wrote::default()
        };
    };
    let outputs = match of.made.take() {
        Some(outputs) => outputs,
        None => of.db.torrent_outputs(job_id).map_err(Shared::from),
    };
    let outputs = outputs.unwrap_or_else(|error| {
        tracing::warn!(job_id = job_id.0, error = %error, "could not read what a torrent unpacked");
        Vec::new()
    });
    let mut deletion = deletion(store.files(), &outputs, of.folder.clone());
    deletion.owner = Some(job_id);
    // With or without a tee: one whose unpacked files were not placed
    // keeps its directory past it. It goes only as the torrent's job's.
    deletion.work = Some((of.work.clone(), unpacking_dir(&of.work, job_id), job_id));
    if store.files().folder().check().is_err() {
        deletion.leads_elsewhere();
    }
    Wrote { deletion, outputs }
}

// The files a complete torrent holds whole as it goes to history: those it
// wants and has, in index order, then what its unpacking placed once that
// is over, each by its path under the directory its files are in. None of
// them once its files were `deleted`. Its unpacking's names are listed as
// its row keeps them; a reader looks at each on disk.
fn completed_list(torrent: &Live, outputs: &[String], deleted: bool) -> CompletedList {
    let root = super::files_dir(torrent).to_string();
    if deleted {
        return CompletedList {
            root,
            files: Vec::new(),
        };
    }
    let mut files: Vec<String> = whole_files(torrent).collect();
    if torrent.record.unpack_end.is_some() {
        files.extend(outputs.iter().cloned());
    }
    CompletedList { root, files }
}

// The files `torrent` wants and holds whole, in its own order, by the names
// they go by.
pub(super) fn whole_files(torrent: &Live) -> impl Iterator<Item = String> + '_ {
    torrent
        .layout
        .as_deref()
        .into_iter()
        .flat_map(move |layout| {
            torrent
                .whole_wanted(0..layout.file_count())
                .into_iter()
                .filter_map(move |index| {
                    let file = layout.file(index)?;
                    Some(current_name(&torrent.renamed, index, &file.name).to_owned())
                })
        })
}

// What a history row lists of a deletion: the torrent's own files and what
// its job made, each to go only as a file, and its unpacking directory, to
// go whole, while it carries the job's marker, as an NZB job's row records
// the working directory it kept. Only what is on disk as the row is written:
// never a path a removal of the torrent with its files just took. Its
// folders are finished with what they hold (`Deletion::finish_dirs`). Off
// the runtime.
async fn history_files(deletion: Deletion) -> Vec<HistoryFile> {
    tokio::task::spawn_blocking(move || {
        deletion.finish_dirs();
        listed_files(&deletion)
    })
    .await
    .unwrap_or_else(|error| {
        tracing::warn!(error = %error, "could not list what a torrent wrote");
        Vec::new()
    })
}

// [`held_of`] for `record` as placed, off the runtime; its whole folder, as
// spelled, when that cannot run.
pub(super) async fn held_at(record: &TorrentRecord, tops: Option<BTreeSet<String>>) -> Vec<String> {
    let (storage, files) = (record.storage_dir.clone(), record.files_dir.clone());
    let whole: Vec<String> = files
        .clone()
        .or_else(|| storage.clone())
        .into_iter()
        .collect();
    tokio::task::spawn_blocking(move || held_of(storage.as_deref(), files.as_deref(), tops.as_ref()))
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(job_id = record.job_id.0, error = %error, "could not read where a torrent's files are; it holds its whole folder");
            whole
        })
}

// A row a newer one took the place of: its `leaving` goes on with the
// newer row's waiter.
fn hand_on(leaving: Option<Leaving>) {
    if let Some(leaving) = leaving {
        leaving.handed_on();
    }
}

impl TorrentService {
    // A test's hold on a failure just after its torrent left the live ones.
    async fn fail_hold(&self) {
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.fail.wait().await;
    }

    // A test's hold on a removal just before its mark is written.
    pub(super) async fn mark_hold(&self) {
        #[cfg(any(test, feature = "test-support"))]
        self.inner.holds.mark.wait().await;
    }
}
