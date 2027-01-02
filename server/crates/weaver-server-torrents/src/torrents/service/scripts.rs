// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The scripts a torrent's job runs: TORRENT_ADDED, TORRENT_DOWNLOADED and
// TORRENT_DELETED at the points an NZB job raises NZB_ADDED, NZB_DOWNLOADED
// and NZB_DELETED, each with its JOB_ twin, and Weaver's own seeding events.
// qBittorrent starts its external program detached
// (`Application::runExternalProgram`), so the torrent never waits on it:
// here each event is queued and the torrent goes on.

use crate::jobs::JobId;
use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
use std::collections::BTreeMap;
use std::path::PathBuf;
use weaver_server_disk::store::Location;

use super::retire::whole_files;
use super::views::{OnExit, on_exit};
use super::{FailCause, Live, TorrentService, TorrentView};
use crate::jobs::model::{HistoryStatus, Protocol};
use crate::post_processing::events::EventContext;
pub(super) use crate::post_processing::facts::StoppedSeeding;
use crate::post_processing::facts::{
    DeletionReason, DeliveredFiles, JobFacts, JobFinishedFacts, TorrentFacts, origin,
};
use crate::post_processing::handlers::RaisedEvent;
use crate::post_processing::model::{DirectoryKind, PipelineOutcome, QueueEvent, vars};
use crate::post_processing::runner::{CompatibilityFacts, JobExecutionContext};
use crate::settings::SeedingAction;

/// Where the scripts a torrent's job runs are told weaver keeps its data,
/// its downloads in progress and its finished ones.
#[derive(Debug, Clone, Default)]
pub struct ScriptDirs {
    pub data: Option<PathBuf>,
    pub intermediate: Option<PathBuf>,
    pub complete: Option<Location>,
}

// The event as a torrent's job raises it. The job's directory is the
// torrent's content path, as `content_path` says it (qBittorrent `%F`): its
// file when the torrent is one file with no folder, else its folder. The
// script runs in the folder that holds it, or weaver's complete directory
// before the torrent is placed.
pub(crate) fn torrent_event(
    view: &TorrentView,
    event: QueueEvent,
    dirs: &ScriptDirs,
) -> EventContext {
    torrent_context(view, dirs, |job| EventContext::from_job(job, event))
}

// What a script is told of a torrent's job, in the context `of_job` makes of
// the job.
fn torrent_context(
    view: &TorrentView,
    dirs: &ScriptDirs,
    of_job: impl FnOnce(&JobExecutionContext) -> EventContext,
) -> EventContext {
    let told = |at: &Location| PathBuf::from(at.to_string());
    let (holds, content) = view.places().unzip();
    // The folder its scripts run in; what it holds is where it is.
    let folder = holds.as_ref().or(dirs.complete.as_ref());
    let content = content.as_ref().map_or_default(told);
    let mut context = of_job(&JobExecutionContext {
        job_id: view.job_id.0,
        name: view.name.clone(),
        // A torrent has no NZB file, and a magnet no file at all.
        nzb_filename: String::new(),
        category: view.category.clone(),
        group: None,
        source_url: crate::post_processing::scan::source_url(&view.metadata),
        working_directory: content.clone(),
        final_directory: content,
        pipeline_outcome: PipelineOutcome::Succeeded,
        par_status: 0,
        unpack_status: 0,
        compatibility: CompatibilityFacts {
            parameters: view.metadata.to_vec(),
            total_bytes: view.wanted_bytes,
            downloaded_bytes: view.wanted_have_bytes,
            data_dir: dirs.data.clone(),
            intermediate_dir: dirs.intermediate.clone(),
            complete_dir: dirs.complete.as_ref().map(told),
            directory_kind: folder.map_or_default(DirectoryKind::of),
            ..Default::default()
        },
    });
    if let Some(folder) = folder {
        context.cwd = told(folder);
    }
    let tracker = view
        .current_tracker()
        .map_or_default(|tracker| tracker.url.clone());
    for (name, value) in [
        (vars::PROTOCOL, "torrent".to_string()),
        (
            vars::INFOHASH_V1,
            view.infohash_v1.clone().unwrap_or_default(),
        ),
        (
            vars::INFOHASH_V2,
            view.infohash_v2.clone().unwrap_or_default(),
        ),
        (vars::TRACKER, tracker),
    ] {
        context.env.insert(name.into(), value);
    }
    context
}

// What every event of the torrent's job says of it.
fn facts_of(view: &TorrentView) -> (JobFacts, TorrentFacts) {
    let job = JobFacts {
        job_id: view.job_id.0,
        name: view.name.clone(),
        category: view.category.clone(),
        protocol: Protocol::Torrent,
        size: view.wanted_bytes,
        downloaded: view.wanted_have_bytes,
        tags: Vec::new(),
    };
    let torrent = TorrentFacts {
        info_hash: view.infohash.clone(),
        tracker: view
            .current_tracker()
            .and_then(|tracker| origin(&tracker.url)),
        ratio: (view.ratio * 1000.0).round() / 1000.0,
    };
    (job, torrent)
}

// Why a torrent is removed: asked for, or its seeding goal's action.
#[derive(Debug, Clone, Copy)]
pub(super) enum Ending {
    Asked,
    Goal(SeedingAction),
}

// An event the end of a torrent, of its seeding, or its pause, raises.
pub(super) enum EndEvent<'a> {
    // SEEDING_STOPPED: it seeded, and its goals were not met.
    SeedingStopped(StoppedSeeding),
    // SEEDING_FINISHED: its goals were met, and what they do to it.
    SeedingFinished(SeedingAction),
    // TORRENT_DELETED: it was removed short of complete.
    Deleted,
    // JOB_FINISHED: it failed short of complete.
    Failed(&'a FailCause),
}

// The events a torrent's end raises, decided as it leaves the live ones, or
// a pause's or a goal's stop's, as it is set so; made once what its run
// moved to its end is counted (`end_events`). What its session or its fetch
// says of its trackers is gone with that, so it is kept here from before.
pub(super) struct EndsTold<'a> {
    ends: Vec<EndEvent<'a>>,
    exit: OnExit,
    announces: Vec<weaver_torrent::TrackerAnnounce>,
}

// How a torrent's job came out, as JOB_FINISHED tells it: complete once its
// download is, whatever its unpacking did, whose outputs are more files of it.
enum CameOut<'a> {
    Complete,
    Failed(&'a FailCause),
}

impl TorrentService {
    // Queue `event` for `torrent`'s job. Nothing waits for it: a script
    // never holds a torrent's download or its seeding.
    pub(super) fn raise_script_event(&self, torrent: &Live, event: QueueEvent) {
        self.queue_script_event(self.script_event(torrent, event));
    }

    // `event` as `torrent`'s job raises it now, to be queued once the job
    // is where the queue finds it; none while nothing could act on it.
    pub(super) fn script_event(&self, torrent: &Live, event: QueueEvent) -> Option<RaisedEvent> {
        let view = self.raising_view(torrent)?;
        Some(self.event_of(&view, event))
    }

    // `torrent` as an event it raises now tells of it; none while nothing
    // could act on one.
    fn raising_view(&self, torrent: &Live) -> Option<TorrentView> {
        if !self.inner.db.queue_events_possible() {
            return None;
        }
        Some(self.script_view(torrent))
    }

    // `torrent` as its scripts are told of it.
    fn script_view(&self, torrent: &Live) -> TorrentView {
        self.script_view_on(torrent, &on_exit(torrent), &torrent.announces())
    }

    fn script_view_on(
        &self,
        torrent: &Live,
        exit: &OnExit,
        announces: &[weaver_torrent::TrackerAnnounce],
    ) -> TorrentView {
        let mut view = self.view(&self.settings(), torrent, self.inner.clock.unix_ms());
        // Its trackers as its run announces to them, for the one it goes by.
        self.track(
            &mut view,
            exit,
            &torrent.trackers,
            announces,
            &mut std::collections::HashMap::new(),
        );
        view
    }

    /// The jobs rules run scripts for, as the torrent of each of `jobs` stands
    /// now: what a queue event would tell of it. One that is no torrent is
    /// left out.
    pub async fn rule_script_contexts(&self, jobs: &[JobId]) -> BTreeMap<JobId, EventContext> {
        self.ensure(jobs).await;
        let live = self.inner.live.lock().await;
        let views: Vec<(JobId, TorrentView)> = jobs
            .iter()
            .filter_map(|job_id| Some((*job_id, self.script_view(live.get(job_id)?))))
            .collect();
        drop(live);
        views
            .into_iter()
            .map(|(job_id, view)| {
                let dirs = &self.inner.env.script_dirs;
                (job_id, torrent_context(&view, dirs, EventContext::for_rule))
            })
            .collect()
    }

    fn event_of(&self, view: &TorrentView, event: QueueEvent) -> RaisedEvent {
        let context = torrent_event(view, event, &self.inner.env.script_dirs);
        let (job, torrent) = facts_of(view);
        RaisedEvent::of_job(context, job, Some(torrent))
    }

    // JOB_FINISHED of the torrent `view` shows, come out as `came`.
    fn finished_event(
        &self,
        view: &TorrentView,
        came: CameOut<'_>,
        files: Option<DeliveredFiles>,
    ) -> RaisedEvent {
        let (save, content) = view.paths();
        let folder = if view.is_one_file() { save } else { content };
        let (status, message) = match came {
            CameOut::Complete => (HistoryStatus::Complete, None),
            CameOut::Failed(cause) => (HistoryStatus::Failed, Some(cause.to_string())),
        };
        let lived = self
            .inner
            .clock
            .unix_ms()
            .saturating_sub(view.added_at_ms)
            .max(0);
        self.event_of(view, QueueEvent::JobFinished).finished(
            JobFinishedFacts {
                status,
                stage: None,
                message,
                duration: lived.unsigned_abs() / 1000,
                output_folder: (!folder.is_empty()).then_some(folder),
                file_count: None,
            },
            files,
        )
    }

    // What the failure of `torrent` for `cause` raises: SEEDING_STOPPED for
    // one that seeds now, and JOB_FINISHED short of complete; none for one
    // that was complete, whose end was told as its download ended.
    pub(super) fn told_as_it_fails<'a>(
        &self,
        torrent: &Live,
        cause: &'a FailCause,
    ) -> Option<EndsTold<'a>> {
        let mut ends = Vec::new();
        if torrent.seeding() && torrent.resumed() {
            ends.push(EndEvent::SeedingStopped(StoppedSeeding::Failed));
        }
        if !torrent.complete() {
            ends.push(EndEvent::Failed(cause));
        }
        self.told_at_end(torrent, ends)
    }

    // What the removal of `torrent` for `ending` raises. A removal asked for
    // stops a seed's seeding and cancels a download, as an NZB job's; one its
    // goal makes finishes its seeding.
    pub(super) fn told_as_it_is_removed(
        &self,
        torrent: &Live,
        ending: Ending,
    ) -> Option<EndsTold<'static>> {
        let end = match ending {
            Ending::Goal(action) => EndEvent::SeedingFinished(action),
            Ending::Asked if torrent.seeding() && torrent.resumed() => {
                EndEvent::SeedingStopped(StoppedSeeding::Removed)
            }
            Ending::Asked if !torrent.complete() => EndEvent::Deleted,
            Ending::Asked => return None,
        };
        self.told_at_end(torrent, vec![end])
    }

    fn told_at_end<'a>(&self, torrent: &Live, ends: Vec<EndEvent<'a>>) -> Option<EndsTold<'a>> {
        if ends.is_empty() || !self.inner.db.queue_events_possible() {
            return None;
        }
        Some(EndsTold {
            ends,
            exit: on_exit(torrent),
            announces: torrent.announces(),
        })
    }

    // The events the stops of `torrent` still owe, then those `told` holds,
    // with its figures as they are now: its last reading counted.
    pub(super) fn end_events(
        &self,
        torrent: &mut Live,
        told: Option<EndsTold<'_>>,
    ) -> Vec<RaisedEvent> {
        let owed: Vec<EndsTold<'_>> = std::mem::take(&mut torrent.ends_owed);
        owed.into_iter()
            .chain(told)
            .flat_map(|told| self.events_told(torrent, told))
            .collect()
    }

    fn events_told(&self, torrent: &Live, told: EndsTold<'_>) -> Vec<RaisedEvent> {
        let view = self.script_view_on(torrent, &told.exit, &told.announces);
        told.ends
            .into_iter()
            .map(|end| match end {
                EndEvent::SeedingStopped(reason) => self
                    .event_of(&view, QueueEvent::SeedingStopped)
                    .seeding_stopped(reason),
                EndEvent::SeedingFinished(action) => self
                    .event_of(&view, QueueEvent::SeedingFinished)
                    .seeding_finished(action),
                EndEvent::Deleted => self
                    .event_of(&view, QueueEvent::TorrentDeleted)
                    .deleted(DeletionReason::Manual),
                EndEvent::Failed(cause) => self.finished_event(&view, CameOut::Failed(cause), None),
            })
            .collect()
    }

    // What a pause of `torrent`, about to be set paused, raises:
    // SEEDING_STOPPED for one that seeds now, owed (`owe`). Whether it owes
    // one.
    pub(super) fn told_as_it_pauses(&self, torrent: &mut Live) -> bool {
        if !(torrent.seeding() && torrent.resumed()) {
            return false;
        }
        self.owe(torrent, EndEvent::SeedingStopped(StoppedSeeding::Paused))
    }

    // What the stop of `torrent` by its met goal raises: SEEDING_FINISHED,
    // owed (`owe`). Whether it owes one.
    pub(super) fn told_as_its_goal_stops_it(&self, torrent: &mut Live) -> bool {
        self.owe(torrent, EndEvent::SeedingFinished(SeedingAction::Stop))
    }

    // `torrent`, about to stop in its session, owes `end` until its paused
    // run is read for the last time (`end_events`), by `tell_owed` or by
    // what takes the torrent out before that. Whether it does: not while
    // nothing could act on it.
    fn owe(&self, torrent: &mut Live, end: EndEvent<'static>) -> bool {
        let Some(told) = self.told_at_end(torrent, vec![end]) else {
            return false;
        };
        torrent.ends_owed.push(told);
        true
    }

    // The events the stops of `stopping` owe, each made once what its paused
    // run moved to its end is counted. One removed or failed meanwhile was
    // told by that, from its own last reading.
    pub(super) async fn tell_owed(&self, stopping: &[JobId]) {
        if stopping.is_empty() {
            return;
        }
        self.keep_last_readings(stopping).await;
        let mut raised = Vec::new();
        {
            let mut live = self.inner.live.lock().await;
            for job_id in stopping {
                if let Some(torrent) = live.get_mut(job_id) {
                    raised.extend(self.end_events(torrent, None));
                }
            }
        }
        for raised in raised {
            self.queue_script_event(Some(raised));
        }
    }

    // `tell_owed` of every torrent that owes any, their runs ended: what
    // stopped them ended itself before it told them, as the tick does when
    // torrents are turned off or the service stops.
    pub(super) async fn tell_all_owed(&self) {
        let owing: Vec<JobId> = {
            let live = self.inner.live.lock().await;
            live.iter()
                .filter(|(_, torrent)| !torrent.ends_owed.is_empty())
                .map(|(&job_id, _)| job_id)
                .collect()
        };
        self.tell_owed(&owing).await;
    }

    // TORRENT_DOWNLOADED, its JOB_ twin and JOB_FINISHED for the
    // `occurrence`th end of `torrent`'s download, counted from 0: what answers
    // once they are stored, when anything may act on them. One that unpacks
    // completes only once its unpacking is over, so its files are in place:
    // its own, and `outputs`, what its unpacking placed.
    pub(super) fn raise_download_end(
        &self,
        torrent: &Live,
        occurrence: u64,
        outputs: Vec<String>,
    ) -> Option<impl Future<Output = ()> + Send + 'static> {
        self.inner.raise_ready(torrent.record.job_id);
        if self.inner.finished.receiver_count() > 0 {
            let _ = self.inner.finished.send(super::FinishedTorrent {
                job_id: torrent.record.job_id,
                name: torrent
                    .record
                    .custom_name
                    .clone()
                    .unwrap_or_else(|| torrent.record.name.clone()),
            });
        }
        let view = self.raising_view(torrent)?;
        let db = &self.inner.db;
        let downloaded = self.event_of(&view, QueueEvent::TorrentDownloaded);
        let (own, generic) = db.admit_download_end(downloaded, occurrence);
        let delivered: Vec<String> = whole_files(torrent).chain(outputs).collect();
        let files = Some(DeliveredFiles::of(delivered));
        let finished = self.finished_event(&view, CameOut::Complete, files);
        let finished = db.admit_numbered_finish(finished, occurrence);
        Some(async move {
            let _ = own.await;
            if let Some(generic) = generic {
                let _ = generic.await;
            }
            let _ = finished.await;
        })
    }

    pub(super) fn queue_script_event(&self, raised: Option<RaisedEvent>) {
        if let Some(raised) = raised {
            drop(self.inner.db.admit_queue_script_event(raised, false));
        }
    }
}

impl super::Inner {
    // Told only while somebody waits for it.
    pub(super) fn raise_ready(&self, job_id: crate::jobs::JobId) {
        if self.ready.receiver_count() > 0 {
            let _ = self.ready.send(job_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::StoppedSeeding;

    // Each reason reads back as itself, and its text stays what scripts
    // have always been handed.
    #[test]
    fn a_seeding_stop_keeps_the_reason_its_scripts_read() {
        for reason in StoppedSeeding::ALL {
            assert_eq!(StoppedSeeding::parse(reason.as_str()), Some(reason));
        }
        assert_eq!(
            StoppedSeeding::ALL.map(StoppedSeeding::as_str),
            ["failed", "paused", "removed"]
        );
    }
}
