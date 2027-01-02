// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::file_work::Working;
#[cfg(any(test, feature = "test-support"))]
use super::locked;
use super::moves::Moving;
use super::policy::goal_met;
use super::retire::{held_tops, resolved};
#[cfg(any(test, feature = "test-support"))]
use super::tick::UnpackSteps;
use super::{ActionError, MemoryRelease, TorrentService, unpacking_dir};
use crate::StateError;
use crate::jobs::JobId;
use crate::jobs::model::JobStatus;
use crate::persistence::Database;
use crate::persistence::WriteLabel;
use crate::pipeline::graph::status::{Delivery, Failure, Shortfall};
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use crate::post_processing::model::QueueEvent;
use crate::torrents::metrics::TorrentEvent;
use crate::torrents::model::{UnpackCause, UnpackEnd, UnpackResult};
use crate::torrents::persistence::TorrentsPersistenceInsertPlacedTorrentInternalQueries;
use crate::torrents::persistence::TorrentsPersistenceInsertTorrentQueries;
use crate::torrents::relocate::MoveError;
use crate::torrents::store::TorrentStore;
use crate::torrents::tee::{NotRemoved, Placed, Tee, place_outputs, remove_unwanted_outputs};
use crate::torrents::{KeptIntent, TorrentIntent};
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use weaver_server_base::runtime::panic_trap::JobScope;
use weaver_server_disk::operations::disk::beneath::Under;
use weaver_server_disk::runtime::fs::JobMoves;
use weaver_server_disk::store::Location;

// Whose word a completion goes by.
#[derive(Clone, Copy)]
enum Asked {
    // The torrent's, as it stands when the completion is written.
    Due,
    // A test's.
    #[cfg(any(test, feature = "test-support"))]
    Told,
}

impl TorrentService {
    // Torrents a wind-down to the downloads alone stopped resume, now that
    // torrents are on: their intents written together, off the runtime,
    // under `live` as every intent write is. Torrents the operator stopped,
    // or their goals did, stay stopped, and so does a seed whose goal is met
    // by now: its mark is cleared in the same write, as its goal's stop.
    pub(super) async fn resume_wound_down(&self) {
        let now = self.inner.clock.unix_ms();
        let settings = self.settings();
        let rules = self.rules();
        let mut landings = Vec::new();
        {
            let mut live = self.inner.live.lock().await;
            let mut resumed = Vec::new();
            let mut met = Vec::new();
            for torrent in live.values_mut() {
                if !torrent.record.wound_down() {
                    continue;
                }
                // Its wind-down's mark goes; it stays stopped until resumed.
                torrent.record.kept = KeptIntent::Intent(TorrentIntent::Stopped);
                if goal_met(&settings, &rules, torrent, now).is_some() {
                    met.push(torrent.record.job_id);
                    continue;
                }
                torrent.settle(now);
                torrent.record.kept = KeptIntent::Intent(TorrentIntent::Resumed);
                resumed.push(torrent.record.job_id);
                landings.extend(self.queue_resume(torrent, now, true));
            }
            if resumed.is_empty() && met.is_empty() {
                return;
            }
            let db = self.inner.db.clone();
            match tokio::task::spawn_blocking(move || {
                db.update_torrent_intents(&[
                    (KeptIntent::Intent(TorrentIntent::Resumed), &resumed),
                    (KeptIntent::Intent(TorrentIntent::Stopped), &met),
                ])
            })
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(error = %error, "could not keep the resumes of torrents a wind-down stopped");
                }
                Err(error) => {
                    tracing::warn!(error = %error, "could not keep the resumes of torrents a wind-down stopped");
                }
            }
        }
        for landing in landings {
            let _ = self.landed(Some(landing)).await;
        }
    }

    // Unpacking is over: what it made goes beside the torrent's files,
    // never over one, each by a move that never replaces, and the names of
    // the files that moved go on the torrent's row after, in the one write
    // its job's checkpoint goes in. Its directory goes last, with what it
    // spent. The
    // torrent's files are claimed as a move claims them, so its directory
    // stays where it is with no lock its reads and writes wait on; while a
    // move has them, this waits for the move to end, which marks the
    // torrent. It waits while its job still uses its storage, so the next
    // settle asks again. Files it could not place are never removed for
    // it: they stay in its directory, which stays, and it ends short with
    // the ones it did place. How it came out is the unpacking's own, kept
    // on the row in the same write: the torrent never reads it. That write
    // is queued here, on the torrent's lane, and not waited on: what
    // follows it runs once it answers ([`Self::step_landed`]), and then the
    // torrent completes when `complete`. Once begun it goes on to that write
    // whatever becomes of the settle, and a stop waits for it: the next
    // start completes the torrent from its row.
    pub(super) async fn unpacked(
        &self,
        job_id: JobId,
        store: &Arc<TorrentStore>,
        tee: &Arc<Tee>,
        delivered: (Delivery, Option<Failure>),
        complete: bool,
        to: &Landings,
    ) -> Placing {
        let Ok(work) = self.inner.file_work.begin() else {
            return Placing::Waits;
        };
        let service = self.clone();
        let (store, tee, to) = (Arc::clone(store), Arc::clone(tee), to.clone());
        let placing = work.run(async move {
            service
                .unpacked_now(job_id, &store, &tee, delivered, complete, &to)
                .await
        });
        match placing.await {
            Ok(placing) => placing,
            Err(error) => {
                tracing::warn!(job_id = job_id.0, error = %error, "a torrent's unpacked files were not placed");
                Placing::Waits
            }
        }
    }

    // `unpacked`, on a task of its own.
    async fn unpacked_now(
        &self,
        job_id: JobId,
        store: &Arc<TorrentStore>,
        tee: &Arc<Tee>,
        (delivery, failure): (Delivery, Option<Failure>),
        complete: bool,
        to: &Landings,
    ) -> Placing {
        // What the job delivered rules the unpacking as it rules a post's:
        // short of whole, it ends short with the reason a post's would give,
        // and with nothing whole delivered it places nothing.
        let (nothing, part) = match delivery.status(failure.as_ref()) {
            JobStatus::Complete => (None, None),
            // Why, as a post's job words it: the failure, what was withheld
            // or removed. Only when none says why, the delivery's own words
            // that nothing it made was whole: the torrent's own files may
            // be (`short_status`).
            JobStatus::Failed { error } => (
                Some(
                    Shortfall::of(&delivery, failure.as_ref())
                        .map_or(NothingDelivered::NoneWhole(error), NothingDelivered::Short),
                ),
                None,
            ),
            _ => (None, Shortfall::of(&delivery, failure.as_ref())),
        };
        // Nothing is placed in a folder that leads elsewhere than when the
        // torrent's files were written: what it unpacked waits for the recheck.
        let looking = Arc::clone(store);
        let looked =
            tokio::task::spawn_blocking(move || looking.files().folder().check().is_ok()).await;
        if !matches!(looked, Ok(true)) {
            return Placing::Waits;
        }
        let claimed = self
            .with_torrent(job_id, |torrent| {
                if torrent.moving.is_some() || torrent.removing {
                    return Ok(false);
                }
                torrent.moving = Some(Moving::Outputs);
                Ok(true)
            })
            .await;
        if !matches!(claimed, Ok(true)) {
            return Placing::Waits;
        }
        // The queue shows the torrent moving while its outputs move, and
        // the settle that placed them shows where they ended.
        self.publish_job(job_id).await;
        let releasing = Arc::clone(tee);
        let spent = match tokio::task::spawn_blocking(move || releasing.spent()).await {
            Ok(Ok(spent)) => spent,
            Ok(Err(why)) => {
                tracing::warn!(
                    job_id = job_id.0,
                    why = %why,
                    "a torrent's unpacked files wait on its job"
                );
                self.unclaim_outputs(job_id).await;
                return Placing::Waits;
            }
            Err(error) => {
                tracing::warn!(job_id = job_id.0, error = %error, "a torrent's unpacked files were not placed");
                self.unclaim_outputs(job_id).await;
                return Placing::Waits;
            }
        };
        tee.stop_checkpoints();
        tee.forget();
        if let Some(why) = nothing {
            return self
                .delivered_nothing(job_id, (store, tee), spent, why, complete, to)
                .await;
        }
        let removes = removes_of(tee);
        let work = tee.work().clone();
        let (placing, tee, db) = (Arc::clone(store), Arc::clone(tee), self.inner.db.clone());
        #[cfg(any(test, feature = "test-support"))]
        let seams = Arc::clone(&self.inner.holds.seams);
        let placed = tokio::task::spawn_blocking(move || {
            let _job = JobScope::enter(job_id);
            let files = placing.files();
            let listed: HashSet<PathBuf> = files.names().iter().flatten().cloned().collect();
            let spent: HashSet<Location> = spent.into_iter().collect();
            let dir = files.dir();
            // The names an earlier placing of this torrent's kept on its row.
            let kept = db.torrent_outputs(job_id).unwrap_or_else(|error| {
                tracing::warn!(job_id = job_id.0, error = %error, "could not read the files a torrent placed before");
                Vec::new()
            });
            // A file unpacking made with an extension the policy deletes is
            // deleted before the rest are placed, and the job ends short.
            let removed = match &removes {
                Some(policy) => remove_unwanted_outputs(tee.work(), &listed, &spent, policy),
                None => Ok(Vec::new()),
            };
            let moves = JobMoves::of(job_id.0);
            let placed = place_outputs(tee.work(), &dir, &listed, &spent, &kept, |from, to| {
                #[cfg(any(test, feature = "test-support"))]
                if let Some(meets) = locked(&seams.output_meets).as_mut() {
                    meets(to.1);
                }
                move_output(&moves, from, to)
            });
            #[cfg(any(test, feature = "test-support"))]
            assert!(
                !seams.place_panics.swap(false, std::sync::atomic::Ordering::AcqRel),
                "placing a torrent's unpacked files"
            );
            let held = match placed.names.is_empty() {
                true => Vec::new(),
                false => held_of(&dir, &placed.names),
            };
            (placed, held, removed)
        })
        .await;
        let (mut placed, held, removed) = match placed {
            Ok(placed) => placed,
            // Its end is not known, as a panic leaves it. The row was not
            // written for this placing and names none of its files: any it
            // moved stay beside the torrent's, on no row.
            Err(error) => {
                let left = Left {
                    dropped: Vec::new(),
                    there: Vec::new(),
                };
                return Placing::Recording(Box::new(self.not_placed(
                    job_id,
                    &work,
                    PlaceFault::Ended(error),
                    left,
                    complete,
                    to,
                )));
            }
        };
        let unplaced = placed.failed.take().map(|error| {
            tracing::warn!(job_id = job_id.0, error = %error, "a torrent's unpacked files did not all move beside it");
            Unplaced {
                work: work.clone(),
                fault: PlaceFault::Move(error),
            }
        });
        let end = placing_end(!placed.names.is_empty(), unplaced, part, removed);
        // The one write of this placing, after its moves: the row keeps
        // exactly the names of the files it moved and how it came out, what
        // the torrent holds gains them, and the job's checkpoint goes.
        let (names, gone) = (placed.names.clone(), placed.gone.clone());
        let ending = end.clone();
        #[cfg(any(test, feature = "test-support"))]
        let seams = Arc::clone(&self.inner.holds.seams);
        self.queue_step(job_id, WriteLabel::FinishTorrentUnpack, to, move |db| {
            #[cfg(any(test, feature = "test-support"))]
            if seams
                .keep_fails
                .swap(false, std::sync::atomic::Ordering::AcqRel)
            {
                return Err(StateError::Database(
                    crate::persistence::StoreFault::injected("refused"),
                ));
            }
            db.finish_torrent_unpack(job_id, &names, &gone, &held, &ending)
        });
        Placing::Recording(Box::new(UnpackStep {
            job_id,
            stage: Stage::Placed {
                placement: Box::new(Placement { placed, work, end }),
                complete,
            },
        }))
    }

    // The placing's write answered: what follows it, as it followed the
    // write when it was waited on in place.
    async fn placing_recorded(
        &self,
        job_id: JobId,
        recorded: Recorded,
        Placement { placed, work, end }: Placement,
        complete: bool,
        to: &Landings,
    ) -> Option<UnpackStep> {
        let recorded = match recorded {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(PlaceFault::Row(error)),
            Err(_) => Err(PlaceFault::RowUnanswered),
        };
        // A row that does not name them keeps no output: each goes back
        // where unpacking made it, by the move that placed it.
        if let Err(fault) = recorded {
            let gone = placed.gone.clone();
            let there = tokio::task::spawn_blocking(move || {
                let moves = JobMoves::of(job_id.0);
                placed
                    .put_back(|from, to| move_output(&moves, from, to))
                    .into_iter()
                    .map(|(_, name)| name)
                    .collect()
            })
            .await
            .unwrap_or_default();
            let left = Left {
                dropped: gone,
                there,
            };
            return Some(self.not_placed(job_id, &work, fault, left, complete, to));
        }
        self.unpack_over(job_id, end.clone()).await;
        self.unclaim_outputs(job_id).await;
        // Its folder stays while anything in it is short: a file that did
        // not move is there.
        if end.result == UnpackResult::Whole {
            let (root, work) = (self.inner.env.work.clone(), work);
            let removed = tokio::task::spawn_blocking(move || {
                crate::jobs::working_dir::remove_job_working_dir(&root, &work, job_id)
            })
            .await;
            if let Ok(Err(error)) = removed
                && error.kind() != std::io::ErrorKind::NotFound
            {
                tracing::warn!(job_id = job_id.0, error = %error, "could not remove a torrent's unpacking directory");
            }
        }
        self.unpack_ended(job_id, end, complete, to).await
    }

    // No output is on the row for this placing: the row lets go of
    // `dropped`, the names it kept that hold no file, and the torrent ends
    // short with its outputs in its unpacking folder, but for `there`, the
    // ones that are beside its files and would not go back.
    fn not_placed(
        &self,
        job_id: JobId,
        work: &Location,
        fault: PlaceFault,
        Left { dropped, there }: Left,
        complete: bool,
        to: &Landings,
    ) -> UnpackStep {
        tracing::warn!(job_id = job_id.0, error = %fault, "a torrent's unpacked files were not placed");
        let end = UnpackEnd::short(
            !there.is_empty(),
            UnpackCause::NotPlaced,
            Unplaced {
                work: work.clone(),
                fault,
            }
            .to_string(),
        );
        let ending = end.clone();
        self.queue_step(job_id, WriteLabel::FinishTorrentUnpack, to, move |db| {
            db.finish_torrent_unpack(job_id, &[], &dropped, &[], &ending)
        });
        UnpackStep {
            job_id,
            stage: Stage::Unplaced { end, complete },
        }
    }

    // A placing of nothing answered: its end is kept when it was written,
    // and the claim on the torrent's files given back.
    async fn unplaced_recorded(
        &self,
        job_id: JobId,
        recorded: Recorded,
        end: UnpackEnd,
        complete: bool,
        to: &Landings,
    ) -> Option<UnpackStep> {
        if self.recorded(job_id, recorded) {
            self.unpack_over(job_id, end.clone()).await;
        }
        self.unclaim_outputs(job_id).await;
        self.unpack_ended(job_id, end, complete, to).await
    }

    // Unpacking delivered no usable file whole: nothing it made is placed,
    // as a failed post's job publishes nothing, and what it made stays in
    // its unpacking folder, but for a file with an extension the policy
    // deletes, which goes as it does from any unpacking. The row is written
    // as a placing of nothing, and the torrent ends short for `why`.
    async fn delivered_nothing(
        &self,
        job_id: JobId,
        (store, tee): (&Arc<TorrentStore>, &Arc<Tee>),
        spent: Vec<Location>,
        why: NothingDelivered<'_>,
        complete: bool,
        to: &Landings,
    ) -> Placing {
        if let Some(policy) = removes_of(tee) {
            let (store, tee) = (Arc::clone(store), Arc::clone(tee));
            let removed = tokio::task::spawn_blocking(move || {
                let _job = JobScope::enter(job_id);
                let files = store.files();
                let listed: HashSet<PathBuf> = files.names().iter().flatten().cloned().collect();
                let spent: HashSet<Location> = spent.into_iter().collect();
                remove_unwanted_outputs(tee.work(), &listed, &spent, &policy)
            })
            .await;
            if let Ok(Err(error)) = removed {
                tracing::warn!(job_id = job_id.0, error = %error, "a torrent's unwanted unpacked files were not all removed");
            }
        }
        let end = UnpackEnd::short(false, UnpackCause::NothingDelivered, why.to_string());
        let ending = end.clone();
        self.queue_step(job_id, WriteLabel::FinishTorrentUnpack, to, move |db| {
            db.finish_torrent_unpack(job_id, &[], &[], &[], &ending)
        });
        Placing::Recording(Box::new(UnpackStep {
            job_id,
            stage: Stage::Unplaced { end, complete },
        }))
    }

    // Whether the placing was written.
    fn recorded(&self, job_id: JobId, recorded: Recorded) -> bool {
        match recorded {
            Ok(Ok(())) => true,
            Ok(Err(error)) => {
                tracing::warn!(job_id = job_id.0, error = %error, "could not record what a torrent unpacked");
                false
            }
            Err(_) => {
                tracing::warn!(
                    job_id = job_id.0,
                    "what a torrent unpacked was not recorded"
                );
                false
            }
        }
    }

    /// Places what the torrent's unpacking delivered as it stands, every
    /// file wanted, as a settle does once the torrent is whole and its
    /// unpacking done: whether its unpacking ended.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn place_unpacked(&self, job_id: JobId) -> bool {
        let found = {
            let live = self.inner.live.lock().await;
            live.get(&job_id).and_then(|torrent| {
                let store = Arc::clone(torrent.store.as_ref()?);
                let tee = store.tee()?;
                Some((store, tee))
            })
        };
        let Some((store, tee)) = found else {
            return false;
        };
        let delivered = tee.delivery(|_| true);
        let mut steps = UnpackSteps::default();
        let to = steps.landings();
        let Placing::Recording(step) = self
            .unpacked(job_id, &store, &tee, delivered, false, &to)
            .await
        else {
            return false;
        };
        steps.hold(*step);
        self.run_steps(&mut steps, false).await;
        true
    }

    // A write of a torrent's unpacking ending answered: what followed it
    // when it was waited on in place, and the next such write, if that
    // queues one, its answer to come to `to`.
    pub(super) async fn step_landed(
        &self,
        job_id: JobId,
        stage: Stage,
        recorded: Recorded,
        to: &Landings,
    ) -> Option<UnpackStep> {
        match stage {
            Stage::Placed {
                placement,
                complete,
            } => {
                self.placing_recorded(job_id, recorded, *placement, complete, to)
                    .await
            }
            Stage::Unplaced { end, complete } => {
                self.unplaced_recorded(job_id, recorded, end, complete, to)
                    .await
            }
            Stage::Over { complete } => {
                self.over_recorded(job_id, recorded, complete).await;
                None
            }
        }
    }

    // Its unpacking is over, as `end` says, as the placing written for it
    // keeps on its row (`finish_torrent_unpack`).
    async fn unpack_over(&self, job_id: JobId, end: UnpackEnd) {
        let _ = self
            .with_torrent(job_id, |torrent| {
                torrent.record.unpack_over = true;
                torrent.record.unpack_end = Some(end);
                Ok(())
            })
            .await;
        self.let_go_of_tee(job_id).await;
    }

    // Its unpacking is over, so its store lets go of its tee: a piece it
    // has after, as a reopen fetches, goes to no job, in this run as after
    // a restart, which makes its store with none. The tee is stopped as a
    // leaving torrent's is, a checkpoint it ended let go of with it, and it
    // gives back what it holds. The store stays: the torrent goes on.
    async fn let_go_of_tee(&self, job_id: JobId) {
        let tee = self
            .with_torrent(job_id, |torrent| {
                Ok(torrent
                    .store
                    .as_ref()
                    .and_then(|store| store.let_go_of_tee()))
            })
            .await;
        if let Ok(Some(tee)) = tee {
            self.stop_tee(job_id, &tee).await;
            tee.forget();
        }
    }

    // The directory a torrent's unpacking works in, marked the torrent's
    // job's as an NZB job's working directory is: `torrent-<id>`, or the
    // job's own suffixed name when an NZB job's marker holds that one.
    pub fn unpacking_dir(&self, job_id: JobId) -> Location {
        unpacking_dir(&self.inner.env.work, job_id)
    }

    // Where a torrent's side store is: in Weaver's working directory, beside
    // its unpacking directory and never in it, so it stays where it is
    // whatever moves or clears the torrent's files or its unpacking, and
    // goes only with the torrent.
    pub(super) fn side_store(&self, job_id: JobId) -> Location {
        self.inner
            .env
            .work
            .join(format!("torrent-{}.side", job_id.0))
    }

    // The claim `unpacked` took on the torrent's files, given back.
    // A landing that found it under way begins now.
    async fn unclaim_outputs(&self, job_id: JobId) {
        let landing = self
            .with_torrent(job_id, |torrent| {
                if !matches!(torrent.moving, Some(Moving::Outputs)) {
                    return Ok(None);
                }
                torrent.moving = None;
                Ok(torrent.landing_held.take())
            })
            .await;
        if let Ok(Some(landing)) = landing {
            self.land_held(job_id, landing).await;
        }
    }

    // FILE_DOWNLOADED, once for each of `files` files a piece made whole,
    // while the torrent downloads: one heard after its download ended is
    // dropped, as an NZB job raises none once its download is over. The
    // event names no file, as an NZB job's does not.
    pub(super) async fn files_downloaded(&self, job_id: JobId, files: usize) {
        if files == 0 {
            return;
        }
        let live = self.inner.live.lock().await;
        let Some(torrent) = live.get(&job_id) else {
            return;
        };
        if torrent.complete() {
            return;
        }
        let Some(raised) = self.script_event(torrent, QueueEvent::FileDownloaded) else {
            return;
        };
        for _ in 1..files {
            self.queue_script_event(Some(raised.clone()));
        }
        self.queue_script_event(Some(raised));
    }

    // The job is done: its completion and what follows it on disk, to their
    // end whatever becomes of the caller. A stop runs the ones due before
    // it refuses work on files (`complete_due`). One that falls due after
    // that does not begin, and the next start with torrents on completes the
    // torrent.
    pub async fn completed(&self, job_id: JobId) {
        self.completed_when(job_id, Asked::Due).await;
    }

    /// `completed` of a torrent a test says is done, whatever its store
    /// and session hold.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn completed_as_told(&self, job_id: JobId) {
        self.completed_when(job_id, Asked::Told).await;
    }

    async fn completed_when(&self, job_id: JobId, asked: Asked) {
        let Ok(work) = self.inner.file_work.begin() else {
            return;
        };
        let service = self.clone();
        let landing = work.clone();
        if let Err(error) = work
            .run(async move { service.completed_now(job_id, &landing, asked).await })
            .await
        {
            tracing::warn!(job_id = job_id.0, error = %error, "a torrent's completion did not finish");
        }
    }

    // `completed`, as `work`: the completion is written on its own, so an
    // intent written beside it keeps it, and the ledger and peers as they
    // stand.
    async fn completed_now(&self, job_id: JobId, work: &Working, asked: Asked) {
        let now = self.inner.clock.unix_ms();
        let (landing, downloaded, finished) = {
            let mut live = self.inner.live.lock().await;
            let Some(torrent) = live.get_mut(&job_id) else {
                return;
            };
            // Asked under this hold of the list: the caller judged it due
            // under an earlier one, and a file may have been wanted again
            // since. One complete already is not due either.
            let due = match asked {
                Asked::Due => torrent.completion_due(),
                #[cfg(any(test, feature = "test-support"))]
                Asked::Told => !torrent.complete(),
            };
            if !due {
                return;
            }
            torrent.settle(now);
            let was_seeding = torrent.seeding();
            // What it held to download in this run goes back only if it
            // downloaded in this run.
            let downloaded = torrent.counters.downloaded_bytes > torrent.start.downloaded_bytes;
            // Its finish is told as qBittorrent runs its program on finish:
            // for every torrent that becomes finished, one added with its
            // data in place and checked whole or wanting no file among them
            // (libtorrent `files_checked` calls `finished()`, which posts
            // `torrent_finished_alert`, before `torrent_checked_alert`,
            // torrent.cpp:8805-8824, 8839 and 11953-11957 at v2.0.15), but
            // not one added in seed mode, which is finished from its add
            // (qBittorrent `SessionImpl::initLoadTorrentParams`,
            // sessionimpl.cpp:2844, and `TorrentImpl::handleTorrentFinished`,
            // torrentimpl.cpp:2194-2198). One restored complete never gets
            // here. One reopened finishes again, as in qBittorrent
            // (`prioritizeFiles` clears its finished state,
            // torrentimpl.cpp:3045-3057), seed mode or not: each end of its
            // download is numbered, its count written with its completion,
            // and the script queue admits an end past the last it holds for
            // the job (`drain_admissions`), so one reopened, or reopened and
            // restarted, runs its program once more.
            let occurrence = torrent.record.download_ends;
            let finished = !torrent.record.seed_mode || occurrence > 0;
            torrent.record.download_ends = occurrence.saturating_add(1);
            torrent.record.completed_at_ms = Some(now);
            // What its start promised and did not land goes back: it
            // fetches nothing more.
            if let Some(intake) = &torrent.intake {
                intake.room().release_start();
            }
            // It seeds now: its slot and rank go to the torrents after it.
            // One that seeded already, as a seed-mode add does, held none.
            if !was_seeding {
                self.inner.signal.want_pass();
            }
            self.inner.counters.event(TorrentEvent::Completed);
            #[cfg(any(test, feature = "test-support"))]
            let refused = self
                .inner
                .holds
                .seams
                .completion_fails
                .swap(false, std::sync::atomic::Ordering::AcqRel)
                .then(|| StateError::Database(crate::persistence::StoreFault::injected("refused")));
            #[cfg(not(any(test, feature = "test-support")))]
            let refused = None;
            let written = match refused {
                Some(error) => Err(error),
                None => {
                    let ends = torrent.record.download_ends;
                    self.db(move |db| db.set_torrent_completed(job_id, now, ends))
                        .await
                }
            };
            if let Err(error) = written {
                // The count stays owed to its checkpoints, which write it
                // until one lands: a row left with the count before this
                // end would number a later end as this one, after a
                // restart, and the script queue would take it as had.
                torrent.owe_row();
                tracing::warn!(job_id = job_id.0, error = %error, "could not record a torrent's completion");
            }
            // Due now: its checkpoint goes in this settle.
            self.inner.signal.checkpoint_due(job_id);
            (
                self.queue_resume(torrent, now, true),
                downloaded,
                finished.then_some(occurrence),
            )
        };
        // Its download in this run is over: what it held for that goes
        // back, as a finished NZB job's does.
        if downloaded {
            self.release_memory(MemoryRelease::Ended);
        }
        let _ = self.landed(landing).await;
        // Its files are all there now: what it holds is spelled as the
        // filesystem spells them.
        self.respell_held(vec![job_id]).await;
        self.land_complete(job_id, finished.into_iter().collect(), work)
            .await;
    }

    // What a complete torrent owes on disk, the move to its save folder, and
    // the ends of its download it owes its scripts, by number, as `work`.
    //
    // One that downloaded under its download path moves under its save path
    // now, over any file of the same name there (qBittorrent
    // `TorrentImpl::handleTorrentFinished` and `adjustStorageLocation`). A
    // move that fails is owed still, and the torrent seeds from where it is,
    // saying why, until the next start. While another move of its files is
    // under way all of it waits for that move's end, as qBittorrent queues a
    // torrent's second move behind its first (`SessionImpl::
    // addMoveTorrentStorageJob`, sessionimpl.cpp:5834-5869).
    async fn land_complete(&self, job_id: JobId, ends: Vec<u64>, work: &Working) {
        loop {
            // Read as it is now: a location asked for since took its place.
            let owed = {
                let live = self.inner.live.lock().await;
                live.get(&job_id)
                    .and_then(|torrent| torrent.landing_to().cloned())
            };
            let Some(to) = owed else {
                break;
            };
            let error = match self.move_owed(job_id, to, work).await {
                Ok(()) => break,
                Err(ActionError::Moving) => {
                    if self.hold_landing(job_id, &ends).await {
                        return;
                    }
                    // That move ended since.
                    continue;
                }
                Err(error) => error,
            };
            tracing::warn!(job_id = job_id.0, error = %error, "a complete torrent did not move under its save path; the next start moves it");
            let _ = self
                .with_torrent(job_id, |torrent| {
                    torrent.move_failed = Some(error);
                    Ok(())
                })
                .await;
            self.publish_job(job_id).await;
            break;
        }
        // Raised where its files now are, once any move is over.
        self.raise_ends(job_id, ends).await;
    }

    // Leaves the torrent's landing, and the `ends` it raises, to the end of
    // the move of its files under way: whether there is one.
    async fn hold_landing(&self, job_id: JobId, ends: &[u64]) -> bool {
        let held = {
            let mut live = self.inner.live.lock().await;
            live.get_mut(&job_id).is_some_and(|torrent| {
                let moving = torrent.moving.is_some();
                if moving {
                    torrent
                        .landing_held
                        .get_or_insert_default()
                        .ends
                        .extend_from_slice(ends);
                }
                moving
            })
        };
        #[cfg(any(test, feature = "test-support"))]
        if held {
            self.inner
                .holds
                .seams
                .landings_held
                .send_modify(|held| *held += 1);
        }
        held
    }

    // The move a landing waited for ended: the landing begins, on a task of
    // its own. One the service stops first stays owed, its ends with it, for
    // the next start (`land_owed`). With no move owed any more, that move
    // having been to where the torrent stays, only its ends are left.
    pub(super) async fn land_held(&self, job_id: JobId, landing: HeldLanding) {
        let owed = {
            let live = self.inner.live.lock().await;
            live.get(&job_id)
                .is_some_and(|torrent| torrent.landing_to().is_some())
        };
        if owed {
            self.start_landing(job_id, landing);
        } else {
            self.raise_ends(job_id, landing.ends).await;
        }
    }

    // Not async: a landing moves files, and the end of a move begins one.
    pub(super) fn start_landing(&self, job_id: JobId, landing: HeldLanding) {
        let Ok(work) = self.inner.file_work.begin() else {
            return;
        };
        let (own, part) = (self.clone(), work.clone());
        let landed = work.run(async move { own.land_complete(job_id, landing.ends, &part).await });
        self.keep(tokio::spawn(async move {
            if let Err(error) = landed.await {
                tracing::warn!(job_id = job_id.0, error = %error, "a complete torrent's landing did not finish");
            }
        }));
    }

    // The ends of the torrent's download its scripts are owed, by number.
    async fn raise_ends(&self, job_id: JobId, ends: Vec<u64>) {
        let outputs = self.placed_outputs(job_id).await;
        for occurrence in ends {
            let stored = {
                let live = self.inner.live.lock().await;
                live.get(&job_id).and_then(|torrent| {
                    self.raise_download_end(torrent, occurrence, outputs.clone())
                })
            };
            if let Some(stored) = stored {
                stored.await;
            }
        }
    }

    // What the torrent's unpacking placed beside its files, for the events of
    // its end: read only when something may act on them.
    async fn placed_outputs(&self, job_id: JobId) -> Vec<String> {
        let unpacked = self
            .with_torrent(job_id, |torrent| Ok(torrent.record.unpack_end.is_some()))
            .await;
        if !matches!(unpacked, Ok(true)) || !self.inner.db.queue_events_possible() {
            return Vec::new();
        }
        self.db(move |db| db.torrent_outputs(job_id))
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(job_id = job_id.0, error = %error, "could not read what a torrent unpacked");
                Vec::new()
            })
    }

    // The moves complete torrents owe since a run that ended before them, or
    // in which they failed, each landed as its completion would have, one
    // after another, off the start (qBittorrent moves a torrent it loads
    // elsewhere than it should be, `TorrentImpl::adjustStorageLocation`).
    // The end of a download is raised again under the number it had, and the
    // script queue passes over one it holds already.
    pub(super) async fn land_owed(&self) {
        let owed: Vec<(JobId, Vec<u64>)> = {
            let live = self.inner.live.lock().await;
            live.iter()
                .filter(|(_, torrent)| torrent.landing_to().is_some() && !torrent.removing)
                .map(|(&job_id, torrent)| {
                    let finished = torrent
                        .record
                        .download_ends
                        .checked_sub(1)
                        .filter(|&occurrence| !torrent.record.seed_mode || occurrence > 0);
                    (job_id, finished.into_iter().collect())
                })
                .collect()
        };
        if owed.is_empty() {
            return;
        }
        let service = self.clone();
        self.keep(tokio::spawn(async move {
            for (job_id, ends) in owed {
                let Ok(work) = service.inner.file_work.begin() else {
                    return;
                };
                let (landing, own) = (work.clone(), service.clone());
                let landed = work
                    .run(async move { own.land_complete(job_id, ends, &landing).await })
                    .await;
                if let Err(error) = landed {
                    tracing::warn!(job_id = job_id.0, error = %error, "a complete torrent's landing did not finish");
                }
            }
        }));
    }

    // Its unpacking is over, as `end` says: one whose placing was not
    // written, as when the tee refused, keeps the mark and how it came out
    // in a write of its own, so a reopen of it in this run or after a
    // restart does not unpack again. A mark whose write failed stays owed
    // to the torrent's checkpoints, which write it until one lands. Its
    // store lets go of its tee. The torrent never reads how its unpacking
    // came out: it downloads, completes and seeds as one with nothing to
    // unpack does, and completes after when `complete`. The mark's write is
    // queued and not waited on: what follows it runs once it answers.
    pub(super) async fn unpack_ended(
        &self,
        job_id: JobId,
        end: UnpackEnd,
        complete: bool,
        to: &Landings,
    ) -> Option<UnpackStep> {
        let marks = self
            .with_torrent(job_id, |torrent| {
                torrent.record.unpack_end = Some(end.clone());
                Ok(!std::mem::replace(&mut torrent.record.unpack_over, true))
            })
            .await;
        if matches!(marks, Ok(true)) {
            #[cfg(any(test, feature = "test-support"))]
            let seams = Arc::clone(&self.inner.holds.seams);
            self.queue_step(job_id, WriteLabel::TorrentUnpackOver, to, move |db| {
                #[cfg(any(test, feature = "test-support"))]
                if seams
                    .unpack_over_fails
                    .swap(false, std::sync::atomic::Ordering::AcqRel)
                {
                    return Err(StateError::Database(
                        crate::persistence::StoreFault::injected("refused"),
                    ));
                }
                db.set_torrent_unpack_end(job_id, &end).map(|_| ())
            });
            return Some(UnpackStep {
                job_id,
                stage: Stage::Over { complete },
            });
        }
        self.over_recorded(job_id, Ok(Ok(())), complete).await;
        None
    }

    // A step's write queued on the torrent's lane, its answer sent to `to`
    // ([`answering`]); one the queue refuses answers at once as
    // [`Unanswered`].
    pub(super) fn queue_step(
        &self,
        job_id: JobId,
        label: WriteLabel,
        to: &Landings,
        save: impl FnOnce(&Database) -> Result<(), StateError> + Send + 'static,
    ) {
        let write = answering(Answer::new(job_id, to), save);
        if let Err(error) = self.inner.db.try_queue_job_write(job_id, label, write) {
            weaver_log_throttle::warn_throttled!(every = std::time::Duration::from_secs(60), per = job_id, job_id = job_id.0, label = label.as_str(), error = %error, "could not queue a torrent's save");
        }
    }

    // The mark's write answered, or none was needed: a mark not written
    // stays owed to the torrent's checkpoints; then its store lets go of its
    // tee, and it completes when `complete`.
    async fn over_recorded(&self, job_id: JobId, marked: Recorded, complete: bool) {
        let failed = match marked {
            Ok(Ok(())) => None,
            Ok(Err(error)) => Some(OverUnrecorded::Store(error)),
            Err(_) => Some(OverUnrecorded::Dropped),
        };
        if let Some(error) = failed {
            tracing::warn!(
                job_id = job_id.0,
                error = %error,
                "could not record that a torrent's unpacking is over"
            );
            let _ = self
                .with_torrent(job_id, |torrent| {
                    torrent.owe_row();
                    Ok(())
                })
                .await;
            self.inner.signal.checkpoint_due(job_id);
        }
        self.let_go_of_tee(job_id).await;
        if complete {
            self.completed(job_id).await;
        }
    }
}

// Why the mark that a torrent's unpacking is over is not written.
#[derive(Debug, thiserror::Error)]
enum OverUnrecorded {
    #[error("{0}")]
    Store(StateError),
    #[error("its write was dropped")]
    Dropped,
}

// A complete torrent's landing that waits for the end of another move of its
// files. In memory only: its row says the move is owed.
#[derive(Debug, Default)]
pub(super) struct HeldLanding {
    // The ends of its download to raise once it has landed, by number.
    ends: Vec<u64>,
}

// What placing a torrent's unpacked files came to.
pub(super) enum Placing {
    // Not yet: the next settle asks again.
    Waits,
    // Its end's write is queued: the step goes on when it answers.
    Recording(Box<UnpackStep>),
}

// A write of a torrent's unpacking ending, queued on its lane, and what
// follows it once it answers ([`TorrentService::step_landed`]). Its answer
// comes on the channel it was queued with. The settle loop holds one a
// torrent at most, and waits on none in place.
pub(super) struct UnpackStep {
    pub(super) job_id: JobId,
    stage: Stage,
}

impl UnpackStep {
    pub(super) fn into_stage(self) -> Stage {
        self.stage
    }
}

// The answer of a step's write: its own result, or that it never ran.
pub type Recorded = Result<Result<(), StateError>, Unanswered>;

// A step's write that was dropped without running: the queue refused it,
// or it ended in a panic.
#[derive(Debug)]
pub struct Unanswered;

// One step's answer, for the torrent it was queued for.
pub struct Landing {
    pub job_id: JobId,
    pub recorded: Recorded,
}

// Where the answers of the steps of one owner (the settle loop, or a settle
// run on its own) come.
pub type Landings = tokio::sync::mpsc::UnboundedSender<Landing>;

// The answer a step's write owes: sent once by the write, or, when the
// write is dropped without sending it, as [`Unanswered`] by the drop.
pub struct Answer {
    job_id: JobId,
    to: Option<Landings>,
}

impl Answer {
    pub fn new(job_id: JobId, to: &Landings) -> Self {
        Self {
            job_id,
            to: Some(to.clone()),
        }
    }

    fn send(mut self, recorded: Recorded) {
        if let Some(to) = self.to.take() {
            // An owner that is gone, as a stopped settle loop is, wants none.
            let _ = to.send(Landing {
                job_id: self.job_id,
                recorded,
            });
        }
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        if let Some(to) = self.to.take() {
            let _ = to.send(Landing {
                job_id: self.job_id,
                recorded: Err(Unanswered),
            });
        }
    }
}

// A step's write as it is queued: `save`, whose result is the answer.
// Dropped without running, its answer is [`Unanswered`].
pub fn answering(
    answer: Answer,
    save: impl FnOnce(&Database) -> Result<(), StateError> + Send + 'static,
) -> impl FnOnce(&Database) -> Result<(), StateError> + Send + 'static {
    move |db| {
        answer.send(Ok(save(db)));
        Ok(())
    }
}

// The job's content policy, when it leaves unwanted files out.
fn removes_of(tee: &Tee) -> Option<crate::post_processing::model::PostProcessingSettings> {
    tee.with(|job| job.writer().removes().cloned())
}

// A placing of outputs: what moved, the unpacking folder they came from,
// and how the unpacking came out.
pub(super) struct Placement {
    placed: Placed,
    work: Location,
    end: UnpackEnd,
}

// The names a placing that is not kept leaves: `dropped`, the ones the row
// kept that hold no file, and `there`, the ones beside the torrent's files
// that would not go back.
struct Left {
    dropped: Vec<String>,
    there: Vec<String>,
}

// Which write a step waits on, with what follows it. `complete`: the
// torrent completes once its unpacking's end is kept.
pub(super) enum Stage {
    // The placing of its outputs, after their moves.
    Placed {
        placement: Box<Placement>,
        complete: bool,
    },
    // A placing of none.
    Unplaced {
        end: UnpackEnd,
        complete: bool,
    },
    // The mark that its unpacking is over.
    Over {
        complete: bool,
    },
}

// The move every output is placed by: never over what is there.
pub(super) fn move_output(moves: &JobMoves, from: Under<'_>, to: Under<'_>) -> std::io::Result<()> {
    moves.move_file(from, to)
}

// What a torrent holds for the outputs `names` under `dir`: each one's top
// part there, or the folder itself when one of them has no part of its own.
// It reads the disk, so it runs off the runtime.
fn held_of(dir: &Location, names: &[String]) -> Vec<String> {
    let base = resolved(dir);
    held_tops(names.iter().map(String::as_str)).map_or_else(
        || vec![base.to_string()],
        |tops| tops.iter().map(|top| base.join(top).to_string()).collect(),
    )
}

// Why a torrent's unpacked files are not beside its own, by cause.
#[derive(Debug, thiserror::Error)]
pub enum PlaceFault {
    #[error("{0}")]
    Move(MoveError),
    // The task that places them did not finish.
    #[error("{0}")]
    Ended(tokio::task::JoinError),
    #[error("{0}")]
    Row(StateError),
    #[error("the torrent's row was not written")]
    RowUnanswered,
}

// Why unpacking delivered no usable file whole.
#[derive(Debug, thiserror::Error)]
enum NothingDelivered<'a> {
    #[error("{0}")]
    Short(Shortfall<'a>),
    // Nothing says why: the delivery's own words that nothing was whole.
    #[error("{0}")]
    NoneWhole(crate::jobs::job_failure::JobFailure),
}

// Why a torrent's unpacked files are not all beside its own, and where
// they are.
#[derive(Debug, thiserror::Error)]
#[error(
    "the unpacked files could not be placed beside the torrent's files ({fault}); they are kept in {work}"
)]
pub struct Unplaced {
    pub work: Location,
    pub fault: PlaceFault,
}

// How a placing of a torrent's unpacked files came out: short when a file
// did not move beside the torrent's (`unplaced`, why), or the delivery was
// in part (`part`, why), or the policy left a file out; whole otherwise.
// What the policy left out is worded as the job's reason; a file it could
// not remove stays where unpacking made it, and says why.
pub fn placing_end(
    placed_any: bool,
    unplaced: Option<Unplaced>,
    part: Option<Shortfall<'_>>,
    removed: Result<Vec<String>, NotRemoved>,
) -> UnpackEnd {
    let removed = match removed {
        Ok(removed) => crate::post_processing::model::unwanted_files_removed_reason(&removed)
            .map(|why| (UnpackCause::UnwantedRemoved, why)),
        Err(error) => Some((UnpackCause::UnwantedNotRemoved, error.to_string())),
    };
    match unplaced {
        Some(why) => UnpackEnd::short(
            placed_any,
            UnpackCause::NotPlaced,
            match removed {
                Some((_, removed)) => format!("{why}; {removed}"),
                None => why.to_string(),
            },
        ),
        None => match part
            .map(|why| (UnpackCause::DeliveredInPart, why.to_string()))
            .or(removed)
        {
            Some((cause, why)) => UnpackEnd::short(placed_any, cause, why),
            None => UnpackEnd::whole(),
        },
    }
}
