// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What acts on a queue event. A site raises one event; every handler is
// asked what it wants called for it, and the queue holds one row per call.
// Scripts are one handler. Another kind of call is another handler, and no
// raising site changes for it.

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use tokio::sync::watch;
use weaver_server_db::persistence::StateError;
use weaver_server_disk::store::Disk;
use weaver_server_history::history::event_kind::EventKind;
use weaver_server_history::history::timeline::HistoryTimelineQueries;

use super::database::PostprocDatabase;
use super::deliveries::DeliveryCause;
use super::effects::told;
use super::events::{
    EventContext, PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries, ScriptRuntime,
    has_subscriber, job_is_queued, run_event,
};
use super::facts::{
    CrossSeedAddedFacts, CrossSeedFailedFacts, DeletionReason, DeliveredFiles, EventFacts,
    JobDeletedFacts, JobFacts, JobFinishedFacts, JobMarkedFacts, SeedingFinishedFacts,
    SeedingStoppedFacts, StoppedSeeding, TorrentFacts,
};
use super::model::{PipelineFailureStage, QueueEvent, ScriptEventLabel, vars};
use super::settings::PostProcessingSettingsQueries;
use weaver_server_history::history::cross_seed_sources::CrossSeedSourceKind;
use weaver_server_history::history::nzbget_state::NzbgetMarkStatus;
use weaver_server_settings::settings::model::SeedingAction;

pub type HandlerFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

// What kind of call a queue row or a result row is.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum HandlerKind {
    Script,
    Webhook,
}

impl HandlerKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Script => "script",
            Self::Webhook => "webhook",
        }
    }

    pub fn from_persisted(value: &str) -> Option<Self> {
        [Self::Script, Self::Webhook]
            .into_iter()
            .find(|kind| kind.as_str() == value)
    }

    // The id of the run queued at `seq`.
    pub(super) fn run_id(self, seq: i64) -> String {
        format!("{}-event-{seq}", self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct WebhookId(pub i64);

// What a delivery's receiver knows it by, the same on every try. It is drawn
// once, as the delivery is queued, and stored with it: counted ids would come
// again after a restore, and from a second Weaver.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct DeliveryId(String);

impl DeliveryId {
    pub fn draw() -> Result<Self, StateError> {
        Self::draw_from(getrandom::fill)
    }

    pub(super) fn draw_from(
        source: impl FnOnce(&mut [u8]) -> Result<(), getrandom::Error>,
    ) -> Result<Self, StateError> {
        let mut bytes = [0_u8; 16];
        source(&mut bytes).map_err(StateError::NoRandomBytes)?;
        Ok(Self(format!("msg_{}", hex::encode(bytes))))
    }

    // One read back from its queue row.
    pub(super) fn stored(id: String) -> Self {
        Self(id)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

// Whom one call is for. One call runs every script the event selects; a
// webhook has a call of its own.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub enum HandlerTarget {
    Scripts,
    Webhook(WebhookId),
}

impl HandlerTarget {
    pub fn kind(self) -> HandlerKind {
        match self {
            Self::Scripts => HandlerKind::Script,
            Self::Webhook(_) => HandlerKind::Webhook,
        }
    }

    // The stored `handler_id`.
    pub fn id(self) -> Option<i64> {
        match self {
            Self::Scripts => None,
            Self::Webhook(id) => Some(id.0),
        }
    }
}

// An event as its site raises it: once, for whatever acts on it.
#[derive(Debug, Clone)]
pub struct RaisedEvent {
    // What a script is handed.
    pub context: EventContext,
    // What it says, for every other handler.
    pub facts: EventFacts,
}

impl RaisedEvent {
    pub fn new(context: EventContext, facts: EventFacts) -> Self {
        Self { context, facts }
    }

    // An event of the job `context` is about, `torrent` for one that is a
    // torrent's.
    pub fn of_job(context: EventContext, job: JobFacts, torrent: Option<TorrentFacts>) -> Self {
        Self::new(context, EventFacts::of_job(job, torrent))
    }

    // Each of these says one thing more to a script, in its variables, and to
    // every other handler, in its facts.
    pub fn deleted(self, reason: DeletionReason) -> Self {
        self.says(
            [("NZBNA_DELETESTATUS", reason.script_word().to_owned())],
            |facts| facts.deleted(JobDeletedFacts { reason }),
        )
    }

    pub fn marked(self, mark: NzbgetMarkStatus) -> Self {
        self.says([("NZBNA_MARKSTATUS", mark.as_str().to_owned())], |facts| {
            facts.marked(JobMarkedFacts { mark })
        })
    }

    pub fn seeding_finished(self, action: SeedingAction) -> Self {
        self.says(
            [(vars::SEEDING_ACTION, action.as_str().to_owned())],
            |facts| facts.seeding_finished(SeedingFinishedFacts { action }),
        )
    }

    pub fn seeding_stopped(self, reason: StoppedSeeding) -> Self {
        self.says(
            [(vars::SEEDING_STOPPED_REASON, reason.as_str().to_owned())],
            |facts| facts.seeding_stopped(SeedingStoppedFacts { reason }),
        )
    }

    // Its tracker is not told to a script.
    pub fn cross_seed_added(mut self, added: CrossSeedAddedFacts) -> Self {
        self.context.env.remove(vars::TRACKER);
        self.says(
            [
                (vars::CROSS_SEED_SOURCE_ID, added.source_job_id.to_string()),
                (
                    vars::CROSS_SEED_SOURCE_KIND,
                    added.source_kind.code().to_owned(),
                ),
                (vars::CROSS_SEED_ORIGIN, added.origin.code().to_owned()),
                (vars::CROSS_SEED_OUTCOME, added.outcome.as_str().to_owned()),
            ],
            |facts| facts.cross_seed_added(added),
        )
    }

    pub fn cross_seed_failed(self, failed: CrossSeedFailedFacts) -> Self {
        self.says(
            [
                (
                    vars::CROSS_SEED_SOURCE_ID,
                    failed
                        .source_job_id
                        .map(|id| id.to_string())
                        .unwrap_or_default(),
                ),
                (
                    vars::CROSS_SEED_SOURCE_KIND,
                    failed
                        .source_kind
                        .map_or("", CrossSeedSourceKind::code)
                        .to_owned(),
                ),
                (vars::CROSS_SEED_ORIGIN, failed.origin.code().to_owned()),
                (vars::CROSS_SEED_OUTCOME, failed.outcome.as_str().to_owned()),
            ],
            |facts| facts.cross_seed_failed(failed),
        )
    }

    // `files` is none where the job has no delivery to list.
    pub fn finished(self, finish: JobFinishedFacts, files: Option<DeliveredFiles>) -> Self {
        let finish = finish.bounded();
        let size = self.facts.job.as_ref().map_or(0, |job| job.size);
        self.says(
            [
                (vars::JOB_STATUS, finish.status.as_str().to_owned()),
                (
                    vars::JOB_STAGE,
                    finish
                        .stage
                        .map_or("", PipelineFailureStage::as_str)
                        .to_owned(),
                ),
                (
                    vars::JOB_MESSAGE,
                    finish.message.clone().unwrap_or_default(),
                ),
                (vars::JOB_SIZE, size.to_string()),
                (vars::JOB_DURATION, finish.duration.to_string()),
            ],
            |facts| facts.finished(finish, files),
        )
    }

    fn says<const N: usize>(
        mut self,
        variables: [(&str, String); N],
        facts: impl FnOnce(EventFacts) -> EventFacts,
    ) -> Self {
        self.context.env.extend(
            variables
                .into_iter()
                .map(|(name, value)| (name.to_owned(), value)),
        );
        self.facts = facts(self.facts);
        self
    }

    // The same event under the name `event`.
    pub(super) fn renamed(&self, event: QueueEvent) -> Self {
        Self {
            context: self.context.renamed(event),
            facts: self.facts.clone(),
        }
    }
}

// An event a test raises for its scripts, with the facts its context has.
// Shipped code brings the facts from the site that raises the event.
#[cfg(any(test, feature = "test-support"))]
impl From<EventContext> for RaisedEvent {
    fn from(context: EventContext) -> Self {
        let facts = match context.job_id {
            Some(job_id) => EventFacts::of_job(
                JobFacts {
                    job_id,
                    name: context
                        .env
                        .get("NZBNA_NZBNAME")
                        .cloned()
                        .unwrap_or_default(),
                    category: context.category.clone(),
                    protocol: weaver_server_jobs::jobs::model::Protocol::Nzb,
                    size: context.facts.total_bytes,
                    downloaded: context.facts.downloaded_bytes,
                    tags: Vec::new(),
                },
                None,
            ),
            None => EventFacts::jobless(),
        };
        Self { context, facts }
    }
}

// A queued call whose turn has come.
pub struct ClaimedCall {
    pub run_id: String,
    pub job_id: Option<u64>,
    pub event: QueueEvent,
    pub work: ClaimedWork,
}

pub enum ClaimedWork {
    Scripts {
        context: Box<EventContext>,
        cancellation: watch::Receiver<bool>,
    },
    Delivery {
        id: DeliveryId,
        webhook: WebhookId,
        // The event's facts, as `EventFacts::stored` wrote them.
        facts: Vec<u8>,
        // The tries the handler counted before this one.
        attempts: u32,
        raised_at_ms: i64,
    },
}

impl ClaimedCall {
    // The tries counted before this one.
    pub(super) fn attempts(&self) -> u32 {
        match &self.work {
            ClaimedWork::Scripts { .. } => 0,
            ClaimedWork::Delivery { attempts, .. } => *attempts,
        }
    }
}

// What a call that waits is stored with.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum CallPayload {
    // A script's context.
    Context(String),
    // The event's facts, as `EventFacts::stored` writes them.
    Facts(Vec<u8>),
}

// How a handler left a call.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum RunEnd {
    Finished,
    // Scripts are never run again, so only a delivery ends this way.
    Retry(Retry),
}

// A call to be tried again.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Retry {
    pub due_at_ms: i64,
    // The tries counted so far.
    pub attempts: u32,
    pub cause: DeliveryCause,
    // The receiver's answer, when it gave one.
    pub status_code: Option<u16>,
}

// One way to act on a queue event. The blocking methods run off the async
// runtime, except `possible`, which a raising site asks on its own thread.
pub trait EventHandler: Send + Sync {
    fn kind(&self) -> HandlerKind;

    // Whether any event could want this handler, from memory alone.
    fn possible(&self) -> bool;

    // The calls `raised` is to make.
    fn targets(&self, raised: &RaisedEvent) -> Result<Vec<HandlerTarget>, StateError>;

    // What is stored with each of those calls.
    fn payload(&self, raised: &RaisedEvent) -> Result<CallPayload, StateError>;

    // How many calls one target may have waiting. None for no bound.
    fn owed_limit(&self) -> Option<u32>;

    // `target` had `owed_limit` calls waiting, so `raised` is not queued for it.
    fn overflowed(
        &self,
        target: HandlerTarget,
        raised: &RaisedEvent,
        now_ms: i64,
    ) -> Result<(), StateError>;

    // How many calls may run at once.
    fn concurrency(&self) -> Result<usize, StateError>;

    fn run(&self, call: ClaimedCall) -> HandlerFuture<Result<RunEnd, StateError>>;
}

// The handlers beside scripts, put in place when Weaver is wired up.
#[derive(Default)]
pub(super) struct InstalledHandlers(Mutex<Vec<Arc<dyn EventHandler>>>);

impl InstalledHandlers {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Arc<dyn EventHandler>>> {
        self.0.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(super) fn any_possible(&self) -> bool {
        self.lock().iter().any(|handler| handler.possible())
    }
}

// Keeps a handler installed; dropping it takes the handler out. The runtime
// holds the handler and the handler holds the database, so this breaks the
// ring.
pub struct HandlerInstallation {
    runtime: Weak<ScriptRuntime>,
    handler: Weak<dyn EventHandler>,
}

impl Drop for HandlerInstallation {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.upgrade() {
            runtime
                .handlers
                .lock()
                .retain(|installed| !Weak::ptr_eq(&Arc::downgrade(installed), &self.handler));
        }
    }
}

// Have `handler` asked about every event raised from now on.
pub fn install_handler<D: PostprocDatabase>(
    db: &D,
    handler: Arc<dyn EventHandler>,
) -> HandlerInstallation {
    let installation = HandlerInstallation {
        runtime: Arc::downgrade(db.script_runtime()),
        handler: Arc::downgrade(&handler),
    };
    db.script_runtime().handlers.lock().push(handler);
    installation
}

// Every handler, scripts first.
pub(super) fn handlers<D: PostprocDatabase>(db: &D) -> Vec<Arc<dyn EventHandler>> {
    let scripts: Arc<dyn EventHandler> = Arc::new(ScriptHandler::new(db.clone(), None));
    std::iter::once(scripts)
        .chain(db.script_runtime().handlers.lock().iter().cloned())
        .collect()
}

// The time queued calls are raised, tried and due by.
pub trait QueueClock: Send + Sync {
    fn now_ms(&self) -> i64;
    // Resolves once `now_ms` may have reached `due_ms`.
    fn until(&self, due_ms: i64) -> HandlerFuture<()>;
}

struct SystemClock;

impl QueueClock for SystemClock {
    fn now_ms(&self) -> i64 {
        jiff::Timestamp::now().as_millisecond()
    }

    fn until(&self, due_ms: i64) -> HandlerFuture<()> {
        let wait = u64::try_from(due_ms.saturating_sub(self.now_ms())).unwrap_or_default();
        Box::pin(tokio::time::sleep(Duration::from_millis(wait)))
    }
}

pub(super) struct RuntimeClock(Mutex<Arc<dyn QueueClock>>);

impl Default for RuntimeClock {
    fn default() -> Self {
        Self(Mutex::new(Arc::new(SystemClock)))
    }
}

impl RuntimeClock {
    pub(super) fn get(&self) -> Arc<dyn QueueClock> {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }
}

// The time queued calls go by, for a handler that plans a later try.
pub fn queue_now_ms<D: PostprocDatabase>(db: &D) -> i64 {
    db.script_runtime().clock.get().now_ms()
}

// Leave the queue to a test that drains it itself: a raise starts no worker.
#[cfg(any(test, feature = "test-support"))]
pub fn hold_queue_for_test<D: PostprocDatabase>(db: &D) {
    db.script_runtime()
        .worker_active
        .store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "test-support"))]
pub fn set_queue_clock_for_test<D: PostprocDatabase>(db: &D, clock: Arc<dyn QueueClock>) {
    *db.script_runtime()
        .clock
        .0
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = clock;
}

// Runs the scripts an event selects.
pub(super) struct ScriptHandler<D> {
    db: D,
    supervisor_executable: Option<PathBuf>,
}

impl<D: PostprocDatabase> ScriptHandler<D> {
    pub(super) fn new(db: D, supervisor_executable: Option<PathBuf>) -> Self {
        Self {
            db,
            supervisor_executable,
        }
    }
}

impl<D: PostprocDatabase> EventHandler for ScriptHandler<D> {
    fn kind(&self) -> HandlerKind {
        HandlerKind::Script
    }

    fn possible(&self) -> bool {
        self.db.queue_scripts_possible()
    }

    fn targets(&self, raised: &RaisedEvent) -> Result<Vec<HandlerTarget>, StateError> {
        if !has_subscriber(&self.db, &raised.context)? {
            return Ok(Vec::new());
        }
        self.db.script_runtime().saw_durable_script_event();
        Ok(vec![HandlerTarget::Scripts])
    }

    fn payload(&self, raised: &RaisedEvent) -> Result<CallPayload, StateError> {
        weaver_json::to_string(&raised.context)
            .map(CallPayload::Context)
            .map_err(|error| StateError::Database(error.into()))
    }

    fn owed_limit(&self) -> Option<u32> {
        None
    }

    fn overflowed(
        &self,
        _target: HandlerTarget,
        _raised: &RaisedEvent,
        _now_ms: i64,
    ) -> Result<(), StateError> {
        Ok(())
    }

    fn concurrency(&self) -> Result<usize, StateError> {
        Ok(usize::from(self.db.post_processing_settings()?.concurrency).max(1))
    }

    fn run(&self, call: ClaimedCall) -> HandlerFuture<Result<RunEnd, StateError>> {
        let db = self.db.clone();
        let supervisor = self.supervisor_executable.clone();
        Box::pin(async move {
            let ClaimedWork::Scripts {
                mut context,
                cancellation,
            } = call.work
            else {
                return Ok(RunEnd::Finished);
            };
            let ran =
                run_job_scripts(&db, &mut context, &call.run_id, cancellation, supervisor).await;
            if let Err(error) = &ran {
                tracing::warn!(run_id = %call.run_id, %error, "queue script run failed");
                record_failure(&db, &context, &call.run_id, error).await;
            }
            ran.map(|()| RunEnd::Finished)
        })
    }
}

// Run the event's scripts. A job no longer in the queue runs only the events
// raised as or after it leaves: NZB_DELETED, TORRENT_DELETED, JOB_DELETED,
// NZB_MARKED, TORRENT_MARKED, SEEDING_STOPPED for a torrent that failed or
// was removed while seeding, SEEDING_FINISHED for a torrent its seeding goal
// removed, and JOB_FINISHED.
async fn run_job_scripts<D: PostprocDatabase>(
    db: &D,
    context: &mut EventContext,
    run_id: &str,
    cancellation: watch::Receiver<bool>,
    supervisor_executable: Option<PathBuf>,
) -> Result<(), StateError> {
    let deleted = if let Some(job_id) = context.job_id {
        let worker_db = db.clone();
        !tokio::task::spawn_blocking(move || job_is_queued(&worker_db, job_id))
            .await
            .map_err(StateError::TaskEnded)??
    } else {
        false
    };
    let allow_deleted = matches!(
        context.event,
        ScriptEventLabel::Queue(
            QueueEvent::NzbDeleted
                | QueueEvent::TorrentDeleted
                | QueueEvent::JobDeleted
                | QueueEvent::NzbMarked
                | QueueEvent::TorrentMarked
                | QueueEvent::SeedingStopped
                | QueueEvent::SeedingFinished
                | QueueEvent::JobFinished
        )
    );
    // A job that failed early may have left no folder to run in.
    if context.event == ScriptEventLabel::Queue(QueueEvent::JobFinished)
        && !Disk::local()
            .stat(told(&context.cwd))
            .await
            .is_ok_and(|folder| folder.is_folder())
        && let Some(data) = &context.facts.data_dir
    {
        context.cwd = data.clone();
    }
    if !deleted || allow_deleted {
        run_event(
            db,
            context,
            run_id,
            Some(cancellation),
            supervisor_executable,
        )
        .await?;
    }
    Ok(())
}

// Keep the failure on the job's timeline; the job itself carries on.
async fn record_failure<D: PostprocDatabase>(
    db: &D,
    context: &EventContext,
    run_id: &str,
    error: &StateError,
) {
    let Some(job_id) = context.job_id else {
        return;
    };
    let worker_db = db.clone();
    let now_ms = db.script_runtime().clock.get().now_ms();
    let message = format!("{}: scripts could not run: {error}", context.event);
    let recorded = tokio::task::spawn_blocking(move || {
        worker_db.insert_job_event(job_id, now_ms, EventKind::ScriptWarning, &message, None)
    })
    .await;
    if !matches!(recorded, Ok(Ok(()))) {
        tracing::warn!(%run_id, ?recorded, "could not record the queue script failure");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_delivery_id_is_all_that_was_drawn_in_lowercase_hex() {
        let id = DeliveryId::draw_from(|bytes| {
            for (byte, value) in bytes.iter_mut().zip(0xf0..=0xff) {
                *byte = value;
            }
            Ok(())
        });
        assert_eq!(id.unwrap().as_str(), "msg_f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff");
    }
}
