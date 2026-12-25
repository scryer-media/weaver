// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Sending a finished job's files to the SMB share its category names.
//
// The pipeline decides who sends and when; each attempt is a task of its own
// that reports back on a channel, so no turn waits on the network. A share
// takes one job at a time, in the order they came: the first in its queue
// sends, or waits for what stopped it, and those behind it follow. Different
// shares go on side by side.

mod source;
mod task;
mod undo;

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;
use weaver_server_db::persistence::WriteLabel;

use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;
use tracing::{info, warn};
use weaver_server_composition::jobs::JobsShareSendPersistenceQueries as _;
use weaver_server_composition::jobs::share_send::{
    OutputShare, SendWait, ShareSendFailure, ShareSendRow,
};

use super::*;
use crate::history::delete_files::DeliveredCopy;
use crate::jobs::job_failure::JobFailure;
use crate::jobs::model::RunState;
use crate::shares::{DialRefused, SendFailure, Share, ShareConfig, ShareError, connect_share};
use source::SourceFile;
pub(crate) use undo::SendUndo;
use weaver_server_settings::categories::{CategoryConfig, ShareDestination};

const FIRST_RETRY: Duration = Duration::from_secs(30);
const LAST_RETRY: Duration = Duration::from_secs(10 * 60);
// How much of one file goes to the share between two checkpoints of it.
const CHECKPOINT_EVERY: u64 = 64 * 1024 * 1024;

// How a send gets a connection to a saved share.
#[async_trait::async_trait]
pub trait ShareConnector: Send + Sync {
    async fn connect(&self, share: &ShareConfig) -> Result<Share, ShareError>;
}

// Connects over the share's saved route.
pub(crate) struct RoutedShares(pub(crate) crate::SharedPipelineState);

#[async_trait::async_trait]
impl ShareConnector for RoutedShares {
    async fn connect(&self, share: &ShareConfig) -> Result<Share, ShareError> {
        let runtime = self
            .0
            .proxy_runtime()
            .ok_or(ShareError::Dial(DialRefused::RouteDown))?;
        connect_share(Arc::clone(&runtime.network), share).await
    }
}

// What a running attempt has been told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SendStop {
    Go,
    // Stop where it stands, keeping what a later attempt resumes from.
    Pause,
    // Stop and leave no part of a file: the job is going away.
    Remove,
}

// How an attempt ended.
#[derive(Debug)]
pub enum SendEnd {
    // Every file is on the share; the local copy came to this.
    Sent(DeliveredCopy),
    // The job's folder holds no file to send.
    Nothing,
    Stopped,
    Held { wait: SendWait, progressed: bool },
    Failed(SendFailure),
}

#[derive(Debug)]
pub enum SendEvent {
    // Which share the job's category names, read while the settings were
    // being changed.
    Destination {
        job_id: JobId,
        share_id: Option<u32>,
    },
    // The share answered, has room, and holds the job's folder.
    Underway {
        job_id: JobId,
        run: u64,
    },
    Done {
        job_id: JobId,
        share_id: u32,
        run: u64,
        end: SendEnd,
    },
}

// What a job's attempts know and hand on to the next.
#[derive(Default)]
pub(crate) struct SendLedger {
    notes: Mutex<SendNotes>,
    progressed: AtomicBool,
}

#[derive(Default)]
struct SendNotes {
    // As the job's row holds it, or is about to.
    row: Option<ShareSendRow>,
    output: Option<OutputShare>,
    // The files the last attempt found to send.
    files: Option<Arc<[SourceFile]>>,
}

impl SendLedger {
    fn from_row(row: Option<ShareSendRow>) -> Self {
        Self {
            notes: Mutex::new(SendNotes {
                row,
                ..SendNotes::default()
            }),
            progressed: AtomicBool::new(false),
        }
    }

    fn notes(&self) -> MutexGuard<'_, SendNotes> {
        self.notes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn row(&self) -> Option<ShareSendRow> {
        self.notes().row.clone()
    }

    fn output(&self) -> Option<OutputShare> {
        self.notes().output.clone()
    }

    fn set_output(&self, output: OutputShare) {
        self.notes().output = Some(output);
    }

    fn files(&self) -> Option<Arc<[SourceFile]>> {
        self.notes().files.clone()
    }

    fn set_files(&self, files: Arc<[SourceFile]>) {
        self.notes().files = Some(files);
    }

    // Whether there is a checkpoint to resume the file from.
    fn checkpointed(&self, rel: &str) -> bool {
        self.notes()
            .row
            .as_ref()
            .and_then(|row| row.file.as_ref())
            .is_some_and(|file| file.rel == rel && file.checkpoint.is_some())
    }

    fn note_progress(&self) {
        self.progressed.store(true, Ordering::Relaxed);
    }

    fn take_progress(&self) -> bool {
        self.progressed.swap(false, Ordering::Relaxed)
    }

    // Queued behind the job's other writes, so the row on disk is always the
    // last one saved.
    fn save(&self, db: &crate::Database, job_id: JobId, row: ShareSendRow) {
        self.notes().row = Some(row.clone());
        if let Err(error) = db.try_queue_job_write(job_id, WriteLabel::SaveShareSend, move |db| {
            db.save_share_send(job_id, &row)
        }) {
            warn!(job_id = job_id.0, %error, "could not queue the record of a send to a share");
        }
    }

    // As `save`, answering once the row is on disk. `None` when the write
    // could not be queued.
    fn save_committed(
        &self,
        db: &crate::Database,
        job_id: JobId,
        row: ShareSendRow,
    ) -> Option<oneshot::Receiver<Result<(), crate::persistence::error::WriteFailed>>> {
        self.notes().row = Some(row.clone());
        db.try_queue_job_write_committed(job_id, WriteLabel::SaveShareSend, move |db| {
            db.save_share_send(job_id, &row)
        })
        .inspect_err(|error| {
            warn!(job_id = job_id.0, %error, "could not queue the record of a send to a share");
        })
        .ok()
    }
}

struct Attempt {
    run: u64,
    stop: watch::Sender<SendStop>,
}

#[derive(Default)]
struct JobSend {
    ledger: Arc<SendLedger>,
    // The share the job is queued for, once its category was read.
    share_id: Option<u32>,
    attempt: Option<Attempt>,
    // What the last attempt waits for, shown until one gets under way.
    wait: Option<SendWait>,
    retry_at: Option<Instant>,
    // Attempts in a row that ended waiting with nothing sent.
    fruitless: u32,
    // Why the send failed, once it has.
    failure: Option<ShareSendFailure>,
    // The job is being removed: no attempt starts and no end is acted on.
    removing: bool,
}

pub(crate) struct ShareSends {
    pub(crate) connector: Arc<dyn ShareConnector>,
    pub(crate) checkpoint_every: u64,
    jobs: HashMap<JobId, JobSend>,
    // Each share's jobs in the order they came.
    queues: HashMap<u32, VecDeque<JobId>>,
    // The attempt each share is busy with. It stays until the attempt has
    // ended, whatever became of its job.
    busy: HashMap<u32, u64>,
    next_run: u64,
    events_tx: mpsc::Sender<SendEvent>,
    pub(crate) events_rx: mpsc::Receiver<SendEvent>,
}

impl ShareSends {
    pub(crate) fn new(connector: Arc<dyn ShareConnector>) -> Self {
        let (events_tx, events_rx) = mpsc::channel(32);
        Self {
            connector,
            checkpoint_every: CHECKPOINT_EVERY,
            jobs: HashMap::new(),
            queues: HashMap::new(),
            busy: HashMap::new(),
            next_run: 0,
            events_tx,
            events_rx,
        }
    }

    // Takes a restored job's row, before the job is queued to go on.
    pub(crate) fn restore(&mut self, job_id: JobId, row: Option<ShareSendRow>) {
        self.jobs.insert(
            job_id,
            JobSend {
                share_id: row.as_ref().map(|row| row.share_id),
                ledger: Arc::new(SendLedger::from_row(row)),
                ..JobSend::default()
            },
        );
    }

    pub(crate) fn wait_of(&self, job_id: JobId) -> Option<SendWait> {
        self.jobs.get(&job_id)?.wait
    }

    pub(crate) fn output_of(&self, job_id: JobId) -> Option<OutputShare> {
        self.jobs.get(&job_id)?.ledger.output()
    }

    pub(crate) fn failure_of(&self, job_id: JobId) -> Option<ShareSendFailure> {
        self.jobs.get(&job_id)?.failure.clone()
    }

    pub(crate) fn underway(&self, job_id: JobId) -> bool {
        self.jobs
            .get(&job_id)
            .is_some_and(|send| send.attempt.is_some())
    }

    // When the first of the waiting jobs that lead their queue is due.
    pub(crate) fn next_retry_at(&self) -> Option<Instant> {
        self.queues
            .values()
            .filter_map(|queue| self.jobs.get(queue.front()?)?.retry_at)
            .min()
    }

    // As if every planned retry were due now.
    #[cfg(all(feature = "pipeline-test-fixtures", not(test)))]
    pub(crate) fn bring_retries_forward(&mut self) {
        for send in self
            .jobs
            .values_mut()
            .filter(|send| send.retry_at.is_some())
        {
            send.retry_at = Some(Instant::now());
        }
    }

    fn unqueue(&mut self, job_id: JobId) {
        self.queues.retain(|_, queue| {
            queue.retain(|id| *id != job_id);
            !queue.is_empty()
        });
    }

    // Drops what is held of a job that left. An attempt of it still out
    // keeps its share until it ends.
    pub(crate) fn forget(&mut self, job_id: JobId) {
        if self.jobs.remove(&job_id).is_some() {
            self.unqueue(job_id);
        }
    }
}

// The share destination of a category, by the name rule jobs are filed under.
fn share_dest<'a>(
    categories: &'a [CategoryConfig],
    category: Option<&str>,
) -> Option<&'a ShareDestination> {
    let category = category?;
    categories
        .iter()
        .find(|saved| saved.name.eq_ignore_ascii_case(category))?
        .share_dest
        .as_ref()
}

fn retry_after(fruitless: u32) -> Duration {
    FIRST_RETRY
        .saturating_mul(1u32.checked_shl(fruitless).unwrap_or(u32::MAX))
        .min(LAST_RETRY)
}

impl Pipeline {
    // A job whose scripts are done either goes to its category's share or is
    // complete. One that failed never goes.
    pub(in crate::pipeline) fn send_or_complete_job(&mut self, job_id: JobId) {
        if self.share_sends.jobs.contains_key(&job_id) {
            return;
        }
        if matches!(self.ruled_status(job_id), JobStatus::Failed { .. }) {
            self.complete_delivered_job(job_id);
            return;
        }
        if let Some(share_id) = self.read_share_destination(job_id) {
            self.share_destination_read(job_id, share_id);
        }
    }

    // The share the job's category names. `None` while the settings are
    // being changed: the answer comes as an event.
    fn read_share_destination(&self, job_id: JobId) -> Option<Option<u32>> {
        let category = self.jobs.get(&job_id)?.spec.category.clone();
        if let Ok(config) = self.config.try_read() {
            return Some(
                share_dest(&config.categories, category.as_deref()).map(|dest| dest.share_id),
            );
        }
        let config = Arc::clone(&self.config);
        let events = self.share_sends.events_tx.clone();
        tokio::spawn(async move {
            let share_id = share_dest(&config.read().await.categories, category.as_deref())
                .map(|dest| dest.share_id);
            let _ = events
                .send(SendEvent::Destination { job_id, share_id })
                .await;
        });
        None
    }

    fn share_destination_read(&mut self, job_id: JobId, share_id: Option<u32>) {
        let Some(state) = self.jobs.get(&job_id) else {
            return;
        };
        if state.status == JobStatus::Sending {
            // Restored without a folder on any share.
            match share_id {
                Some(share_id) => self.queue_share_send(job_id, share_id),
                None => self.fail_share_send(job_id, &SendFailure::ShareGone),
            }
            return;
        }
        if state.run_state == RunState::Paused {
            return;
        }
        match share_id {
            Some(share_id) => self.begin_share_send(job_id, share_id),
            None => self.complete_delivered_job(job_id),
        }
    }

    fn begin_share_send(&mut self, job_id: JobId, share_id: u32) {
        // What the job's graph ruled outlives the graph, for the job to
        // complete as it was delivered.
        let verdict = self.delivered_verdict(job_id);
        if let Some(state) = self.jobs.get_mut(&job_id) {
            state.delivered = verdict;
        }
        self.close_download_pass(job_id);
        self.transition_postprocessing_status(
            job_id,
            JobStatus::Sending,
            crate::pipeline::RuntimeRow::Written,
        );
        self.queue_share_send(job_id, share_id);
        self.report_job(job_id);
    }

    // Goes on with the send of a job restored or resumed while sending.
    pub(crate) fn resume_share_send(&mut self, job_id: JobId) {
        let send = self.share_sends.jobs.entry(job_id).or_default();
        send.removing = false;
        if let Some(share_id) = send.share_id {
            self.queue_share_send(job_id, share_id);
        } else if let Some(share_id) = self.read_share_destination(job_id) {
            self.share_destination_read(job_id, share_id);
        }
    }

    fn queue_share_send(&mut self, job_id: JobId, share_id: u32) {
        let send = self.share_sends.jobs.entry(job_id).or_default();
        send.share_id = Some(share_id);
        let queue = self.share_sends.queues.entry(share_id).or_default();
        if !queue.contains(&job_id) {
            queue.push_back(job_id);
        }
        self.start_share_send(share_id);
    }

    // Starts the first job of the share's queue, unless the share is busy or
    // that job waits for its retry.
    fn start_share_send(&mut self, share_id: u32) {
        if self.share_sends.busy.contains_key(&share_id) {
            return;
        }
        let Some(&job_id) = self
            .share_sends
            .queues
            .get(&share_id)
            .and_then(VecDeque::front)
        else {
            return;
        };
        let Some(state) = self.jobs.get(&job_id) else {
            self.share_sends.forget(job_id);
            return self.start_share_send(share_id);
        };
        let (category, source) = (state.spec.category.clone(), state.working_dir.clone());
        if self
            .share_sends
            .jobs
            .get(&job_id)
            .and_then(|send| send.retry_at)
            .is_some_and(|at| at > Instant::now())
        {
            return;
        }
        let counters = self.phase_begin(job_id, JobPhase::Sending, None);
        let sends = &mut self.share_sends;
        sends.next_run += 1;
        let run = sends.next_run;
        sends.busy.insert(share_id, run);
        let (stop, stopped) = watch::channel(SendStop::Go);
        let send = sends.jobs.entry(job_id).or_default();
        send.retry_at = None;
        send.attempt = Some(Attempt { run, stop });
        let attempt = task::SendRun {
            run,
            job_id,
            share_id,
            db: self.db.clone(),
            config: Arc::clone(&self.config),
            connector: Arc::clone(&sends.connector),
            category,
            source,
            ledger: Arc::clone(&send.ledger),
            counters,
            checkpoint_every: sends.checkpoint_every,
            stop: stopped,
            events: sends.events_tx.clone(),
        };
        // The send is the job's work, and so is every blocking thread it
        // hands work to.
        tokio::spawn(weaver_server_base::runtime::panic_trap::in_job(
            job_id,
            attempt.go(),
        ));
    }

    // The jobs whose retry is due try again.
    pub(crate) fn retry_due_share_sends(&mut self) {
        self.wake_share_sends(|at| at <= Instant::now());
    }

    // The network changed: every waiting send tries again now.
    pub(crate) fn retry_all_share_sends(&mut self) {
        self.wake_share_sends(|_| true);
    }

    fn wake_share_sends(&mut self, due: impl Fn(Instant) -> bool) {
        let shares: Vec<u32> = self.share_sends.queues.keys().copied().collect();
        for share_id in shares {
            let sends = &mut self.share_sends;
            if let Some(send) = sends
                .queues
                .get(&share_id)
                .and_then(VecDeque::front)
                .and_then(|job_id| sends.jobs.get_mut(job_id))
                && send.retry_at.is_some_and(&due)
            {
                send.retry_at = None;
                self.start_share_send(share_id);
            }
        }
    }

    pub(crate) fn handle_share_send_event(&mut self, event: SendEvent) {
        match event {
            SendEvent::Destination { job_id, share_id } => {
                self.share_destination_read(job_id, share_id);
            }
            SendEvent::Underway { job_id, run } => {
                if let Some(send) = self
                    .share_sends
                    .jobs
                    .get_mut(&job_id)
                    .filter(|send| send.attempt.as_ref().is_some_and(|own| own.run == run))
                {
                    send.wait = None;
                    self.report_job(job_id);
                }
            }
            SendEvent::Done {
                job_id,
                share_id,
                run,
                end,
            } => {
                if self.share_sends.busy.get(&share_id) == Some(&run) {
                    self.share_sends.busy.remove(&share_id);
                }
                self.share_send_ended(job_id, run, end);
                self.start_share_send(share_id);
            }
        }
    }

    fn share_send_ended(&mut self, job_id: JobId, run: u64, end: SendEnd) {
        let Some(send) = self
            .share_sends
            .jobs
            .get_mut(&job_id)
            .filter(|send| send.attempt.as_ref().is_some_and(|own| own.run == run))
        else {
            return;
        };
        send.attempt = None;
        let removing = send.removing;
        self.phase_end(job_id, JobPhase::Sending);
        if removing {
            return;
        }
        let paused = self
            .jobs
            .get(&job_id)
            .is_some_and(|state| state.run_state == RunState::Paused);
        match end {
            // Paused, or resumed since: then it is queued and goes on.
            SendEnd::Stopped => {}
            SendEnd::Held { .. } if paused => {}
            SendEnd::Held { wait, progressed } => {
                let Some(send) = self.share_sends.jobs.get_mut(&job_id) else {
                    return;
                };
                if progressed {
                    send.fruitless = 0;
                }
                let after = retry_after(send.fruitless);
                send.fruitless = send.fruitless.saturating_add(1);
                send.wait = Some(wait);
                send.retry_at = Some(Instant::now() + after);
                info!(
                    job_id = job_id.0,
                    ?wait,
                    retry_in_secs = after.as_secs(),
                    "sending the job to its share waits"
                );
                self.report_job(job_id);
            }
            SendEnd::Nothing => {
                self.share_sends.unqueue(job_id);
                self.complete_delivered_job(job_id);
            }
            SendEnd::Sent(copy) => {
                self.share_sends.unqueue(job_id);
                match copy {
                    DeliveredCopy::Removed | DeliveredCopy::Absent => {
                        info!(job_id = job_id.0, "the job's files are on its share");
                    }
                    DeliveredCopy::Kept(why) => warn!(
                        job_id = job_id.0,
                        ?why,
                        "the job's files are on its share; its local folder was kept"
                    ),
                }
                self.complete_delivered_job(job_id);
            }
            SendEnd::Failed(failure) => self.fail_share_send(job_id, &failure),
        }
    }

    fn fail_share_send(&mut self, job_id: JobId, failure: &SendFailure) {
        self.share_sends.unqueue(job_id);
        self.share_sends.jobs.entry(job_id).or_default().failure = Some(failure.into());
        self.pipeline_failure_stages.insert(
            job_id,
            crate::post_processing::model::PipelineFailureStage::Move,
        );
        self.finalize_failed_job_after_terminal_post_processing(
            job_id,
            JobFailure::share_send_failed(format_args!(
                "could not send the files to the share: {failure}"
            )),
        );
        self.report_job(job_id);
    }

    // Stops a job's send where it stands. The share goes to the next job once
    // the attempt has ended.
    pub(crate) fn pause_share_send(&mut self, job_id: JobId) {
        self.stop_share_send(job_id, SendStop::Pause);
    }

    fn stop_share_send(&mut self, job_id: JobId, how: SendStop) {
        self.share_sends.unqueue(job_id);
        let Some(send) = self.share_sends.jobs.get_mut(&job_id) else {
            return;
        };
        send.wait = None;
        send.retry_at = None;
        send.fruitless = 0;
        let share_id = send.share_id;
        if let Some(attempt) = &send.attempt {
            attempt.stop.send_replace(how);
        } else if let Some(share_id) = share_id {
            self.start_share_send(share_id);
        }
    }

    // Stops the send of a job being removed, and answers what takes its files
    // off the share once the job has left. `None` for one never sent.
    pub(crate) fn remove_share_send(&mut self, job_id: JobId) -> Option<SendUndo> {
        let source = self.jobs.get(&job_id)?.working_dir.clone();
        let send = self.share_sends.jobs.get_mut(&job_id)?;
        send.removing = true;
        let undo = SendUndo {
            job_id,
            source,
            ledger: Arc::clone(&send.ledger),
            attempt: send.attempt.as_ref().map(|attempt| attempt.stop.clone()),
            db: self.db.clone(),
            connector: Arc::clone(&self.share_sends.connector),
        };
        self.stop_share_send(job_id, SendStop::Remove);
        Some(undo)
    }

    // A removal that did not go through: the job sends on.
    pub(crate) fn restore_share_send(&mut self, job_id: JobId) {
        if self
            .jobs
            .get(&job_id)
            .is_some_and(|state| state.status == JobStatus::Sending)
        {
            self.resume_share_send(job_id);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_retry_doubles_up_to_ten_minutes() {
        let waits: Vec<u64> = (0..7).map(|n| retry_after(n).as_secs()).collect();
        assert_eq!(waits, [30, 60, 120, 240, 480, 600, 600]);
        assert_eq!(retry_after(u32::MAX), LAST_RETRY);
    }
}
