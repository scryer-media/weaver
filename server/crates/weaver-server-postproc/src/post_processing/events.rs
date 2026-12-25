// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::post_processing::admission_persistence::JobsPersistenceInternalQueries;
use crate::post_processing::callbacks::PostProcessingCallbacksQueries;
use crate::post_processing::database::PostprocDatabase;
use crate::post_processing::effects::{DirectiveRefused, PostProcessingEffectsQueries};
use crate::post_processing::instances::PostProcessingInstancesInternalQueries;
use crate::post_processing::instances::PostProcessingInstancesQueries;
use crate::post_processing::settings::PostProcessingSettingsQueries;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use weaver_server_db::persistence::WriteLabel;
use weaver_server_history::history::event_kind::EventKind;
use weaver_server_history::history::timeline::HistoryTimelineQueries;

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use weaver_server_disk::store::{Disk, Location};

use super::callbacks::{RequestRefused, RunAction, RunRequest, RunRequests};
use super::confinement::Confinement;
use super::deliveries::{DeliveryCause, HANDLER_FAULT_DELAY_MS};
use super::directives::{Directive, ScriptLogLevel, ScriptOutputEvent};
use super::event_queue::{
    Admission, AdmissionRule, Claim, Unsettled, admit_event, claim_delivery, settle_delivery,
};
use super::executor::strict_security_enabled;
use super::handlers::{
    ClaimedCall, ClaimedWork, EventHandler, HandlerKind, InstalledHandlers, RaisedEvent, Retry,
    RunEnd, RuntimeClock, handlers,
};
use super::instances::{InstanceTrigger, ScriptInstance};
use super::listing::{DiscoveredScript, ListingError};
use super::model::{
    DirectoryKind, PostProcessingSettings, QueueEvent, ScriptAdapter, ScriptEventLabel,
    ScriptResult, ScriptStatus, vars,
};
use super::offer::{ExecutionRefusal, ScriptOffer, launch_refusal};
use super::runner::{
    CompatibilityFacts, ExecutionDisposition, ExecutionSpec, InterpreterConfig,
    JobExecutionContext, ManagedInterpreters, RunIdentity, execute_spec,
};
use weaver_server_db::persistence::StateError;
use weaver_server_db::persistence::error::ScriptStoreFault;
use weaver_server_db::persistence::sql_runtime::{SqlArg, SqlRuntime};
use weaver_server_posting_store::{UploadJobRow, UploadKind};

// Rows of a job still in the queue: an NZB job's in `active_jobs`, a
// torrent's in `torrents`. Each `{}` is the job id.
macro_rules! queued_job_sql {
    () => {
        "SELECT job_id FROM active_jobs WHERE job_id = {} UNION ALL SELECT job_id FROM torrents WHERE job_id = {}"
    };
}

// The next queued script event of a job with none under way.
const NEXT_SCRIPT_EVENT: &str = "SELECT run_id, payload FROM script_event_queue queued WHERE handler = 'script' AND state = 'queued' AND NOT EXISTS (SELECT 1 FROM script_event_queue started WHERE started.handler = 'script' AND started.state = 'started' AND started.job_id IS NOT DISTINCT FROM queued.job_id) ORDER BY priority DESC, seq LIMIT 1";

type EventCancellations = BTreeMap<String, (Option<u64>, watch::Sender<bool>)>;
type BackgroundRuns = BTreeMap<u64, (Option<u64>, watch::Sender<bool>)>;

#[derive(Default)]
pub struct BackgroundLane {
    pub runs: std::sync::Mutex<BackgroundRuns>,
    next: std::sync::atomic::AtomicU64,
    settled: tokio::sync::Notify,
}

// The one pool every script weaver runs takes a slot from: the scripts a job
// waits for, the ones it does not, queue events, scans, feeds and schedules.
// Its size is the concurrency setting, read when a waiter reaches the head of
// the queue, so a changed setting applies to the next run. Waiters are served
// in the order they arrived.
#[derive(Default)]
pub struct ScriptSlots {
    state: std::sync::Mutex<SlotQueue>,
    changed: tokio::sync::Notify,
}

#[derive(Default)]
struct SlotQueue {
    running: usize,
    waiting: BTreeSet<u64>,
    next: u64,
}

impl ScriptSlots {
    fn lock(&self) -> std::sync::MutexGuard<'_, SlotQueue> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    // Wake every waiter to look again: a slot came free, the head of the
    // queue changed, or the setting did.
    pub(crate) fn wake(&self) {
        self.changed.notify_waiters();
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn running(&self) -> usize {
        self.lock().running
    }

    // Runs holding a slot and runs queued for one, read at scrape time.
    pub(crate) fn occupancy(&self) -> (usize, usize) {
        let queue = self.lock();
        (queue.running, queue.waiting.len())
    }
}

// A slot in the shared pool, given back when this is dropped.
pub struct ScriptSlot(std::sync::Arc<ScriptRuntime>);

impl Drop for ScriptSlot {
    fn drop(&mut self) {
        self.0.slots.lock().running -= 1;
        self.0.slots.wake();
    }
}

// A place in the queue for a slot, left when this is dropped.
struct SlotTicket<'a> {
    slots: &'a ScriptSlots,
    id: u64,
}

impl Drop for SlotTicket<'_> {
    fn drop(&mut self) {
        if self.slots.lock().waiting.remove(&self.id) {
            self.slots.wake();
        }
    }
}

// A slot in the shared pool, or `None` when `cancellation` fired first.
pub async fn script_slot<D: PostprocDatabase>(
    db: &D,
    cancellation: &mut watch::Receiver<bool>,
) -> Result<Option<ScriptSlot>, StateError> {
    if *cancellation.borrow() {
        return Ok(None);
    }
    let runtime = db.script_runtime().clone();
    let slots = &runtime.slots;
    let ticket = {
        let mut queue = slots.lock();
        let id = queue.next;
        queue.next += 1;
        queue.waiting.insert(id);
        SlotTicket { slots, id }
    };
    loop {
        let changed = slots.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        // Only the head of the queue reads the setting: the others wait for
        // it to be served or to leave.
        let head = slots.lock().waiting.first() == Some(&ticket.id);
        if head {
            let limit = usize::from(db.post_processing_settings()?.concurrency).max(1);
            let mut queue = slots.lock();
            if queue.running < limit {
                queue.running += 1;
                queue.waiting.remove(&ticket.id);
                drop(queue);
                drop(ticket);
                // The next in line may fit as well.
                slots.wake();
                return Ok(Some(ScriptSlot(runtime.clone())));
            }
        }
        tokio::select! {
            _ = changed => {},
            _ = cancellation.changed() => return Ok(None),
        }
    }
}

// One fire-and-forget run, registered from the moment it is decided on so
// that a cancel reaches it while it still waits for its turn.
pub(crate) struct BackgroundRun<D: PostprocDatabase> {
    db: D,
    runtime: std::sync::Arc<ScriptRuntime>,
    id: u64,
    cancellation: watch::Receiver<bool>,
}

impl<D: PostprocDatabase> BackgroundRun<D> {
    pub(crate) fn register(db: &D, job_id: Option<u64>) -> Self {
        let runtime = db.script_runtime().clone();
        let id = runtime
            .background
            .next
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (cancel, cancellation) = watch::channel(false);
        runtime
            .background
            .runs
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(id, (job_id, cancel));
        Self {
            db: db.clone(),
            runtime,
            id,
            cancellation,
        }
    }

    // The run's slot and its cancel signal, or `None` when it was cancelled
    // while it waited for the slot.
    pub(crate) async fn turn(&self) -> Option<(ScriptSlot, watch::Receiver<bool>)> {
        let mut cancellation = self.cancellation.clone();
        match script_slot(&self.db, &mut cancellation).await {
            Ok(slot) => Some((slot?, cancellation)),
            Err(error) => {
                tracing::warn!(%error, "a fire-and-forget script could not take a slot");
                None
            }
        }
    }
}

impl<D: PostprocDatabase> Drop for BackgroundRun<D> {
    fn drop(&mut self) {
        self.runtime
            .background
            .runs
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.id);
        self.runtime.background.settled.notify_waiters();
    }
}

#[derive(Default)]
pub struct ScriptRuntime {
    offer: ScriptOffer,
    queue: tokio::sync::Mutex<()>,
    queue_wake: tokio::sync::Notify,
    changed: tokio::sync::Notify,
    pub slots: ScriptSlots,
    pub cancellations: std::sync::Mutex<EventCancellations>,
    pub claimed: std::sync::Mutex<EventCancellations>,
    pub worker_active: std::sync::atomic::AtomicBool,
    queue_requested: std::sync::atomic::AtomicBool,
    pub failed_runs: std::sync::Mutex<BTreeMap<String, String>>,
    effects: std::sync::Mutex<(BTreeSet<u64>, Option<watch::Sender<()>>)>,
    pub(super) effects_cache:
        std::sync::Mutex<Option<BTreeMap<u64, super::effects::JobScriptEffects>>>,
    pub(super) effects_writer: std::sync::Mutex<()>,
    pub admission_hint: std::sync::Mutex<(u64, Option<AdmissionHint>)>,
    pub(super) dispatch_jobs: std::sync::Mutex<(u64, Option<super::instances::DispatchJobs>)>,
    // The schedule jobs the script evaluator works from, read once after
    // each change to the jobs rather than on every tick.
    pub(super) schedule_jobs: std::sync::Mutex<(
        u64,
        Option<std::sync::Arc<Vec<super::instances::ScriptInstance>>>,
    )>,
    pub admissions: std::sync::Mutex<QueueAdmissions>,
    // Raised each time a job gains a script: an admission, a queued row or
    // a run. A reader that took it before a look at which jobs hold one
    // knows that look still stands while it is unchanged.
    starts: std::sync::atomic::AtomicU64,
    durable_events_seen: std::sync::atomic::AtomicBool,
    pub background: BackgroundLane,
    pub(super) tests: super::test_run::TestRuns,
    pub(super) live: std::sync::Arc<super::callbacks::LiveRuns>,
    managed_interpreters: std::sync::OnceLock<Arc<dyn ManagedInterpreters>>,
    pub trim: super::output::RetentionTrim,
    pub confinement: super::confinement::ConfinementState,
    pub(super) handlers: InstalledHandlers,
    pub(super) clock: RuntimeClock,
    pub(super) unsettled: std::sync::Mutex<Unsettled>,
}

impl ScriptRuntime {
    // The toolchains Weaver installs, handed over once at start-up.
    pub fn set_managed_interpreters(&self, managed: Arc<dyn ManagedInterpreters>) {
        if self.managed_interpreters.set(managed).is_err() {
            tracing::error!("the managed interpreters were set twice");
        }
    }

    // What a script starting now is run with.
    pub(super) fn interpreters(&self, settings: &PostProcessingSettings) -> InterpreterConfig {
        InterpreterConfig::resolve(settings, self.managed_interpreters.get().map(Arc::as_ref))
    }
}

#[derive(Clone, Copy)]
pub enum AdmissionHint {
    Disabled,
    NoConfiguredScripts,
    Possible,
}

// An event's admission: the run queued for its scripts, none when it has none.
pub(crate) type Admitted = tokio::sync::oneshot::Receiver<Result<Option<String>, StateError>>;

pub struct QueueAdmission {
    raised: RaisedEvent,
    // Which end of the job it tells, where the job's owner numbers them: 0
    // for its first, which is an NZB job's only download end. None for what
    // is told each time it is raised.
    occurrence: Option<u64>,
    completion: Option<tokio::sync::oneshot::Sender<Result<Option<String>, StateError>>>,
}

#[derive(Default)]
pub struct QueueAdmissions {
    pub pending: VecDeque<QueueAdmission>,
    pub running: bool,
    pub active_job: Option<u64>,
}

pub struct RunRegistration {
    pub runtime: std::sync::Arc<ScriptRuntime>,
    pub run_id: String,
    pub forwarding: Option<tokio::task::JoinHandle<()>>,
}

pub struct QueueClaimRegistration {
    runtime: std::sync::Arc<ScriptRuntime>,
    run_id: String,
    pub cancellation: watch::Receiver<bool>,
}

impl ScriptRuntime {
    // A runtime with the platform's answer given, not looked up.
    #[cfg(any(test, feature = "test-support"))]
    pub fn offering(offer: ScriptOffer) -> Self {
        Self {
            offer,
            ..Self::default()
        }
    }

    // Whether this server offers scripts.
    pub fn offer(&self) -> ScriptOffer {
        self.offer
    }

    // A job gained a script, now visible to a look at which jobs hold one.
    pub(super) fn started(&self) {
        self.starts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    // A script event is about to be queued, or was found queued.
    pub(super) fn saw_durable_script_event(&self) {
        self.durable_events_seen
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

pub trait PostProcessingEventsScriptStartsInternalQueries {
    fn script_starts(&self) -> u64;
}

impl<D: PostprocDatabase> PostProcessingEventsScriptStartsInternalQueries for D {
    // How many times a job has gained a script. Taken before
    // `jobs_with_live_script_events`, an unchanged count says no job has
    // gained one since that look.
    fn script_starts(&self) -> u64 {
        self.script_runtime()
            .starts
            .load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Drop for QueueClaimRegistration {
    fn drop(&mut self) {
        self.runtime
            .claimed
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.run_id);
        self.runtime.changed.notify_waiters();
    }
}

impl Drop for RunRegistration {
    fn drop(&mut self) {
        if let Some(task) = &self.forwarding {
            task.abort();
        }
        self.runtime
            .cancellations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&self.run_id);
        self.runtime.changed.notify_waiters();
    }
}

// The name of the job an event is about.
const JOB_NAME: &str = "WEAVER_JOB_NAME";

// What an event is about, which decides the variables its scripts are told.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum About {
    // A download, a torrent, or no job at all.
    #[default]
    Other,
    // An upload job, which has no category, no timeline and none of a
    // download's variables.
    Upload,
}

// Snapshot of an event's inputs. Jobless events have no synthetic job id.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventContext {
    // An event stored without it is about no upload.
    #[serde(default)]
    pub about: About,
    pub job_id: Option<u64>,
    pub event: ScriptEventLabel,
    pub category: Option<String>,
    pub cwd: PathBuf,
    pub env: BTreeMap<String, String>,
    pub facts: CompatibilityFacts,
    // The instances to run in place of the ones saved for the event's
    // trigger. A queued event never carries any: the saved ones are read
    // when its turn comes.
    #[serde(skip)]
    pub instances: Option<Vec<ScriptInstance>>,
    // Scratch files the run reads. A script nothing waits for keeps them
    // until it ends, after whatever raised the event has gone on.
    #[serde(skip)]
    pub scratch: Option<std::sync::Arc<dyn std::any::Any + Send + Sync>>,
}

impl EventContext {
    pub fn from_job(context: &JobExecutionContext, event: QueueEvent) -> Self {
        let mut raised = Self::about_job(context, ScriptEventLabel::Queue(event));
        raised
            .env
            .insert("NZBNA_EVENT".into(), event.as_str().into());
        raised
    }

    // What a rule's run is told of a job: all a queue event tells but which
    // event it was, for none was raised.
    pub fn for_rule(context: &JobExecutionContext) -> Self {
        Self::about_job(context, ScriptEventLabel::Rule)
    }

    // What a rule's run is told of an upload job: weaver's own variables
    // alone. It runs in the folder the job's file names are relative to.
    pub fn for_upload_rule(job: &UploadJobRow) -> Self {
        let kind = match job.kind {
            UploadKind::Usenet => "usenet",
            UploadKind::Torrent => "torrent",
        };
        let mut env = BTreeMap::from([
            (JOB_NAME.to_string(), job.name.clone()),
            (vars::UPLOAD_KIND.to_string(), kind.to_string()),
            (
                vars::UPLOAD_STATUS.to_string(),
                job.status.as_str().to_string(),
            ),
        ]);
        if let Some(nzb) = &job.nzb_path {
            env.insert(vars::UPLOAD_NZB.to_string(), nzb.clone());
        }
        Self {
            about: About::Upload,
            job_id: Some(job.id),
            event: ScriptEventLabel::Rule,
            category: None,
            cwd: PathBuf::from(&job.base_dir),
            env,
            facts: CompatibilityFacts {
                directory_kind: DirectoryKind::of(&Location::from_text(&job.base_dir)),
                ..Default::default()
            },
            instances: None,
            scratch: None,
        }
    }

    fn about_job(context: &JobExecutionContext, event: ScriptEventLabel) -> Self {
        let parameter = |key: &str, fallback: &str| {
            context
                .compatibility
                .parameters
                .iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.clone())
                .unwrap_or_else(|| fallback.into())
        };
        let env = [
            ("NZBNA_NZBID", context.job_id.to_string()),
            ("NZBNA_LASTID", context.job_id.to_string()),
            ("NZBNA_NZBNAME", context.name.clone()),
            ("NZBNA_FILENAME", context.nzb_filename.clone()),
            ("NZBNA_QUEUEDFILE", String::new()),
            (
                "NZBNA_DIRECTORY",
                context.working_directory.to_string_lossy().into_owned(),
            ),
            ("NZBNA_URL", context.source_url.clone().unwrap_or_default()),
            (
                "NZBNA_CATEGORY",
                context.category.clone().unwrap_or_default(),
            ),
            (
                "NZBNA_PRIORITY",
                super::scan::numeric_priority(&parameter("priority", "0")).to_string(),
            ),
            ("NZBNA_DELETESTATUS", "NONE".into()),
            (
                "NZBNA_MARKSTATUS",
                if context.compatibility.marked_bad {
                    "BAD"
                } else {
                    "NONE"
                }
                .into(),
            ),
            ("NZBNA_URLSTATUS", "NONE".into()),
            ("NZBNA_DUPEKEY", parameter("nzbget.dupe_key", "")),
            ("NZBNA_DUPESCORE", parameter("nzbget.dupe_score", "0")),
            ("NZBNA_DUPEMODE", parameter("nzbget.dupe_mode", "SCORE")),
        ]
        .into_iter()
        .map(|(key, value)| (key.into(), value))
        .collect();
        Self {
            about: About::Other,
            job_id: Some(context.job_id),
            event,
            category: context.category.clone(),
            cwd: context.working_directory.clone(),
            env,
            facts: context.compatibility.clone(),
            instances: None,
            scratch: None,
        }
    }

    // The same event under the name `event`.
    pub fn renamed(&self, event: QueueEvent) -> Self {
        let mut context = self.clone();
        context.event = ScriptEventLabel::Queue(event);
        context
            .env
            .insert("NZBNA_EVENT".into(), event.as_str().into());
        context
    }

    // What weaver's own variables say about the thing the event is about.
    fn weaver_env(&self) -> BTreeMap<String, String> {
        let mut env = BTreeMap::new();
        if let Some(job_id) = self.job_id {
            env.insert("WEAVER_JOB_ID".to_string(), job_id.to_string());
        }
        if let Some(name) = ["NZBNA_NZBNAME", "NZBNP_NZBNAME"]
            .into_iter()
            .find_map(|key| self.env.get(key))
        {
            env.insert(JOB_NAME.into(), name.clone());
        }
        match self.about {
            About::Other => {
                env.insert(
                    "WEAVER_CATEGORY".into(),
                    self.category.clone().unwrap_or_default(),
                );
            }
            About::Upload => {}
        }
        env.insert(
            "WEAVER_DIRECTORY".into(),
            self.cwd.to_string_lossy().into_owned(),
        );
        env
    }

    // Every variable the script is told: weaver's own, then the event's.
    // A queue event of a job, or a rule's run for one, also carries the
    // job's tags, comma separated as `NZBPP_TAGS` is (qBittorrent passes a
    // torrent's as `%G`), under weaver's own name when the job is an upload.
    // They are the tags in `facts`, read again as each script starts, not
    // the ones the job had when the event was queued. A jobless event has
    // none.
    pub(super) fn script_env(&self) -> BTreeMap<String, String> {
        let mut env = self.weaver_env();
        env.extend(self.env.clone());
        if self.job_id.is_some()
            && matches!(
                self.event,
                ScriptEventLabel::Queue(_) | ScriptEventLabel::Rule
            )
        {
            let name = match self.about {
                About::Other => "NZBNA_TAGS",
                About::Upload => vars::TAGS,
            };
            env.insert(name.into(), self.facts.tags.join(","));
        }
        env
    }
}

// The instances an event runs: the ones handed to it, or the ones saved for
// its trigger and category.
pub fn selected_scripts<D: PostprocDatabase>(
    db: &D,
    context: &EventContext,
) -> Result<Vec<ScriptInstance>, StateError> {
    if let Some(instances) = &context.instances {
        return Ok(instances
            .iter()
            .filter(|instance| instance.enabled)
            .cloned()
            .collect());
    }
    db.script_instances_for(&context.event, context.category.as_deref())
}

// Record whether a queue event could have anything to run, and return
// whether script execution is refused altogether.
pub fn refresh_admission_hint<D: PostprocDatabase>(db: &D) -> Result<bool, StateError> {
    let (revision, cached) = *db
        .script_runtime()
        .admission_hint
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    // Every save of the settings or of an instance drops the hint, so one
    // that is still held answers for both reads below. A refusal is always
    // worked out again: it also follows the strict-security switch, which
    // nothing saves, and costs one settings read with no instance scan.
    if matches!(
        cached,
        Some(AdmissionHint::NoConfiguredScripts | AdmissionHint::Possible)
    ) && !strict_security_enabled()
    {
        return Ok(false);
    }
    let settings = db.post_processing_settings()?;
    let disabled = launch_refusal(db, &settings).is_some();
    let hint =
        if disabled {
            AdmissionHint::Disabled
        } else if db.script_instances()?.iter().any(|instance| {
            instance.enabled && matches!(instance.trigger, InstanceTrigger::Queue(_))
        }) {
            AdmissionHint::Possible
        } else {
            AdmissionHint::NoConfiguredScripts
        };
    {
        let mut cache = db
            .script_runtime()
            .admission_hint
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if cache.0 == revision {
            cache.1 = Some(hint);
        }
    }
    Ok(disabled)
}

pub fn has_subscriber<D: PostprocDatabase>(
    db: &D,
    context: &EventContext,
) -> Result<bool, StateError> {
    if refresh_admission_hint(db)? {
        return Ok(false);
    }
    Ok(!selected_scripts(db, context)?.is_empty())
}

// Run the event's instances in order. A scan script may move the download to
// another category, so the instances are read again before each one. An
// instance the event does not wait for is started at its place in the order
// and left to finish on its own; it has no part in what this returns. An
// event that is refused runs nothing and has no results.
pub async fn run_event<D: PostprocDatabase>(
    db: &D,
    context: &mut EventContext,
    run_id: &str,
    cancellation: Option<watch::Receiver<bool>>,
    supervisor_executable: Option<PathBuf>,
) -> Result<Vec<ScriptResult>, StateError> {
    match launch_event(db, context, run_id, cancellation, supervisor_executable).await? {
        EventRun::Ran(results) => Ok(results),
        EventRun::Refused(_) => Ok(Vec::new()),
    }
}

// What came of running an event's instances.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum EventRun {
    Ran(Vec<ScriptResult>),
    // Scripts may not run: nothing was started.
    Refused(ExecutionRefusal),
}

// `run_event`, saying apart a refusal and an event that ran nothing.
pub async fn launch_event<D: PostprocDatabase>(
    db: &D,
    context: &mut EventContext,
    run_id: &str,
    cancellation: Option<watch::Receiver<bool>>,
    supervisor_executable: Option<PathBuf>,
) -> Result<EventRun, StateError> {
    let settings = db.post_processing_settings()?;
    if let Some(refusal) = launch_refusal(db, &settings) {
        super::run_metrics::record_refusal(super::run_metrics::RunKind::of(&context.event, false));
        return Ok(EventRun::Refused(refusal));
    }
    let runtime = db.script_runtime().clone();
    let (cancel_tx, mut cancel_rx) = watch::channel(
        cancellation
            .as_ref()
            .is_some_and(|receiver| *receiver.borrow()),
    );
    runtime
        .cancellations
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(run_id.into(), (context.job_id, cancel_tx.clone()));
    runtime.started();
    let forwarding = cancellation.map(|mut external| {
        tokio::spawn(async move {
            while external.changed().await.is_ok() {
                if *external.borrow_and_update() {
                    cancel_tx.send_replace(true);
                    break;
                }
            }
        })
    });
    let _registration = RunRegistration {
        runtime: runtime.clone(),
        run_id: run_id.into(),
        forwarding,
    };
    if *cancel_rx.borrow() {
        return Ok(EventRun::Ran(Vec::new()));
    }
    let cancellation = Some(cancel_rx.clone());
    let mut root = db.post_processing_script_directory()?;
    let mut turn = None;
    let mut visited = BTreeSet::<String>::new();
    let mut results = Vec::new();
    loop {
        let settings = db.post_processing_settings()?;
        if launch_refusal(db, &settings).is_some() {
            break;
        }
        if let Some(job_id) = context.job_id {
            db.refresh_script_job_inputs(job_id, &mut context.facts)?;
        }
        let Some(entry) = selected_scripts(db, context)?
            .into_iter()
            .find(|entry| !visited.contains(&entry.id))
        else {
            break;
        };
        visited.insert(entry.id.clone());
        if cancellation.as_ref().is_some_and(|cancel| *cancel.borrow()) {
            break;
        }
        if context.event == ScriptEventLabel::Scan
            && context.env.get("NZBNP_FILENAME").is_some_and(|path| {
                !Disk::local()
                    .exists_blocking(&Location::local(path))
                    .unwrap_or(false)
            })
        {
            break;
        }
        // The instance says what runs and when; nothing the script declares
        // about itself is consulted.
        let script = super::listing::resolve_script(&root, &entry.script);
        if let Some(job_id) = context.job_id {
            let effects = db.job_script_effects(job_id)?;
            effects.merge_parameters(&mut context.facts.parameters);
            context.facts.marked_bad |= effects.marked_bad;
            // A rule named its instance for this job, bad or not.
            let runs_when_bad = match context.event {
                ScriptEventLabel::Queue(event) => event.marked(),
                ScriptEventLabel::Rule => true,
                ScriptEventLabel::PostProcessing
                | ScriptEventLabel::Scan
                | ScriptEventLabel::Scheduler(_)
                | ScriptEventLabel::Feed(_) => false,
            };
            if effects.marked_bad && !runs_when_bad {
                break;
            }
        }
        let run = EntryRun {
            entry,
            script,
            settings,
            run_id: run_id.into(),
            supervisor_executable: supervisor_executable.clone(),
            background: false,
        };
        if !run.entry.blocking {
            let run = EntryRun {
                background: true,
                ..run
            };
            if matches!(context.event, ScriptEventLabel::Scheduler(_)) {
                // Nothing waits for a scheduled run but the rule that started
                // it, which must still see it end to keep its runs from
                // overlapping. It only gives up its place among the scripts
                // that are waited for.
                turn = None;
                let kind = super::run_metrics::RunKind::of(&context.event, true);
                let Some(_turn) =
                    super::run_metrics::waiting(kind, script_slot(db, &mut cancel_rx)).await?
                else {
                    break;
                };
                results.push(run_entry(db, context, run, cancellation.clone()).await?);
            } else {
                spawn_background_entry(db, context, run);
            }
            continue;
        }
        if turn.is_none() {
            let kind = super::run_metrics::RunKind::of(&context.event, false);
            let Some(acquired) =
                super::run_metrics::waiting(kind, script_slot(db, &mut cancel_rx)).await?
            else {
                break;
            };
            turn = Some(acquired);
            // The wait may have been long. Everything this entry was chosen
            // from is read again now that its turn has come.
            root = db.post_processing_script_directory()?;
            visited.remove(&run.entry.id);
            continue;
        }
        results.push(run_entry(db, context, run, cancellation.clone()).await?);
    }
    Ok(EventRun::Ran(results))
}

// One instance of an event, ready to run. `script` is why it cannot, when
// its script is not in the scripts directory.
struct EntryRun {
    entry: ScriptInstance,
    script: Result<DiscoveredScript, ListingError>,
    settings: PostProcessingSettings,
    run_id: String,
    supervisor_executable: Option<PathBuf>,
    background: bool,
}

// Start an entry nothing waits for. It takes its turn among the other
// fire-and-forget runs and records its own result.
fn spawn_background_entry<D: PostprocDatabase>(db: &D, context: &EventContext, mut run: EntryRun) {
    let registration = BackgroundRun::register(db, context.job_id);
    let db = db.clone();
    let mut context = context.clone();
    tokio::spawn(async move {
        let kind = super::run_metrics::RunKind::of(&context.event, true);
        let Some((_turn, cancellation)) =
            super::run_metrics::waiting(kind, registration.turn()).await
        else {
            return;
        };
        match db.post_processing_settings() {
            Ok(settings) if launch_refusal(&db, &settings).is_none() => {
                run.settings = settings;
            }
            _ => return,
        }
        if let Some(job_id) = context.job_id
            && let Err(error) = db.refresh_script_job_inputs(job_id, &mut context.facts)
        {
            tracing::warn!(event = %context.event, %error, "could not refresh a fire-and-forget script's inputs");
        }
        if let Err(error) = run_entry(&db, &mut context, run, Some(cancellation)).await {
            tracing::warn!(event = %context.event, %error, "could not record a fire-and-forget script run");
        }
    });
}

// Execute one entry and record what it did.
async fn run_entry<D: PostprocDatabase>(
    db: &D,
    context: &mut EventContext,
    run: EntryRun,
    cancellation: Option<watch::Receiver<bool>>,
) -> Result<ScriptResult, StateError> {
    let EntryRun {
        entry,
        script,
        settings,
        run_id,
        supervisor_executable,
        background,
    } = run;
    let started = Instant::now();
    let _running = super::run_metrics::RunningGuard::enter(super::run_metrics::RunKind::of(
        &context.event,
        background,
    ));
    let mut not_started = script.is_err();
    let mut confinement = Confinement::NotRecorded;
    let (adapter, status, exit_code, (output, output_bytes), output_truncated, error_message) =
        match script {
            // Nothing ran, so nothing failed: the operator is told, and whatever
            // raised the event goes on.
            Err(error) => (
                ScriptAdapter::Sabnzbd,
                ScriptStatus::Warning,
                None,
                (Vec::new(), 0),
                false,
                Some(error.to_string()),
            ),
            Ok(script) => {
                let adapter = script.manifest.adapter();
                let prepared = db
                    .script_instance_run_inputs(&entry.id)
                    .map_err(|error| error.to_string())
                    .and_then(|inputs| {
                        inputs.ok_or_else(|| "the script job no longer exists".to_string())
                    })
                    .and_then(|inputs| {
                        RunIdentity::of(&entry)
                            .map(|identity| (inputs, identity))
                            .map_err(|error| error.to_string())
                    });
                let prepared = match prepared {
                    Err(error) => Err(error),
                    Ok((inputs, identity)) => {
                        let (db, settings) = (db.clone(), settings.clone());
                        tokio::task::spawn_blocking(move || db.confinement_policy(&settings))
                            .await
                            .unwrap_or_else(|error| Err(StateError::Database(error.to_string())))
                            .map(|policy| (inputs, identity, policy))
                            .map_err(|error| error.to_string())
                    }
                };
                let execution = match prepared {
                    Err(error) => {
                        not_started = true;
                        Err(error)
                    }
                    Ok((inputs, mut identity, mut policy)) => {
                        // A run with a scratch folder works in it.
                        policy.scratch_dir = context.scratch.is_some().then(|| context.cwd.clone());
                        let env = context.script_env();
                        let timeout = entry.time_limit(&settings);
                        // The run is live, and its token good, until this is
                        // dropped at the end of the block.
                        let mut requests = db.open_script_run(
                            &mut identity,
                            context.job_id,
                            &context.event,
                            Some(timeout),
                            false,
                        );
                        let spec = ExecutionSpec {
                            manifest: script.manifest,
                            root: script.root,
                            options: inputs,
                            cwd: context.cwd.clone(),
                            env,
                            argv: Vec::new(),
                            timeout: Some(timeout),
                            termination_grace: Duration::from_secs(
                                settings.termination_grace_seconds,
                            ),
                            kind: context.event.clone(),
                            run_id,
                            identity,
                            facts: context.facts.clone(),
                            interpreters: db.script_runtime().interpreters(&settings),
                            confinement: policy,
                            supervisor_executable,
                        };
                        let (sender, receiver) = mpsc::channel(64);
                        let (execution, ()) = tokio::join!(
                            execute_spec(spec, cancellation, Some(sender)),
                            consume_events(db, context, receiver, &mut requests),
                        );
                        execution
                            .map(|mut result| {
                                requests.settle(&mut result);
                                confinement = result.confinement;
                                result
                            })
                            .map_err(|error| {
                                confinement = error.confinement();
                                error.to_string()
                            })
                    }
                };
                match execution {
                    Ok(result) => (
                        adapter,
                        match result.disposition {
                            ExecutionDisposition::Succeeded => ScriptStatus::Succeeded,
                            ExecutionDisposition::Skipped => ScriptStatus::Skipped,
                            ExecutionDisposition::Failed => ScriptStatus::Failed,
                            ExecutionDisposition::TimedOut => ScriptStatus::TimedOut,
                            ExecutionDisposition::Cancelled => ScriptStatus::Cancelled,
                        },
                        result.exit_code,
                        (result.output, result.output_bytes),
                        result.output_truncated,
                        result.error_message,
                    ),
                    Err(error) => (
                        adapter,
                        ScriptStatus::Failed,
                        None,
                        (Vec::new(), 0),
                        false,
                        Some(error),
                    ),
                }
            }
        };
    let result = ScriptResult {
        script: entry.script,
        instance_id: Some(entry.id),
        instance_name: Some(entry.name),
        event: context.event.clone(),
        output_id: None,
        background,
        adapter,
        status,
        exit_code,
        duration_ms: started.elapsed().as_millis() as u64,
        output_tail: String::new(),
        output_truncated,
        error_message,
        finished_at_epoch_ms: chrono::Utc::now().timestamp_millis(),
        confinement,
    };
    super::run_metrics::record_finished(&result, !not_started);
    let result = super::output::retain_output(
        db.clone(),
        context.job_id,
        result,
        output,
        output_bytes,
        settings.event_scripts.clone(),
    )
    .await?;
    // An upload has no timeline: nothing would show the entry, or delete it
    // with the job.
    let timeline = match context.about {
        About::Other => context.job_id,
        About::Upload => None,
    };
    if matches!(
        result.status,
        ScriptStatus::Failed
            | ScriptStatus::TimedOut
            | ScriptStatus::Cancelled
            | ScriptStatus::Interrupted
    ) && let Some(job_id) = timeline
        && let Err(error) = db.insert_job_event(
            job_id,
            result.finished_at_epoch_ms,
            EventKind::ScriptWarning,
            &format!(
                "{} {}: {}",
                result.event,
                result.label(),
                result.status.as_str()
            ),
            None,
        )
    {
        // The result itself is retained; a missed timeline entry must not
        // stop the scripts after this one.
        tracing::warn!(%error, "could not record a script warning");
    }
    Ok(result)
}

// Take what the script prints and what it asks for through the API until it
// has ended. Both are applied here, one at a time.
async fn consume_events<D: PostprocDatabase>(
    db: &D,
    context: &mut EventContext,
    mut receiver: mpsc::Receiver<ScriptOutputEvent>,
    requests: &mut RunRequests,
) {
    let mut logs = String::new();
    let mut severity = ScriptLogLevel::Debug;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tick.tick().await;
    loop {
        tokio::select! {
            event = receiver.recv() => match event {
                Some(ScriptOutputEvent::Directive(directive)) => {
                    if let Err(error) = apply_to_context(db, context, directive).await {
                        severity = severity.max(ScriptLogLevel::Warning);
                        append_log(&mut logs, &format!("Invalid command: {error}"));
                    }
                }
                Some(ScriptOutputEvent::Log { level, text }) => {
                    severity = severity.max(level);
                    append_log(&mut logs, &format!("{level:?}: {text}"));
                }
                None => break,
            },
            request = requests.next() => {
                let RunRequest { action, reply } = request;
                let outcome = match action {
                    RunAction::Command(directive) => apply_to_context(db, context, directive).await.map_err(RequestRefused::from),
                    RunAction::Log { level, text } => requests.log(&text).map(|text| {
                        severity = severity.max(level);
                        append_log(&mut logs, &format!("{level:?}: {text}"));
                    }),
                    RunAction::Fail(reason) => requests.fail(&reason),
                };
                // The script may have stopped waiting for the answer.
                let _ = reply.send(outcome);
            }
            _ = tick.tick(), if !logs.is_empty() => { flush_logs(db, context, &mut logs, severity).await; severity = ScriptLogLevel::Debug; }
        }
    }
    // The script has ended: what is left goes now, not at the next tick.
    if !logs.is_empty() {
        flush_logs(db, context, &mut logs, severity).await;
    }
}

// Apply one command to what the event is about. The context is left as it
// was when the command is refused.
async fn apply_to_context<D: PostprocDatabase>(
    db: &D,
    context: &mut EventContext,
    directive: Directive,
) -> Result<(), DirectiveRefused> {
    let worker_db = db.clone();
    let mut next_context = context.clone();
    *context = tokio::task::spawn_blocking(move || {
        apply_directive(&worker_db, &mut next_context, directive)?;
        Ok::<_, DirectiveRefused>(next_context)
    })
    .await??;
    Ok(())
}

pub fn append_log(logs: &mut String, text: &str) {
    const MARKER: &str = "\n[script log batch truncated]\n";
    if logs.ends_with(MARKER) {
        return;
    }
    if logs.len().saturating_add(text.len()).saturating_add(1) <= 8192 {
        logs.push_str(text);
        logs.push('\n');
        return;
    }
    let limit = 8192 - MARKER.len();
    if logs.len() > limit {
        let mut end = limit;
        while !logs.is_char_boundary(end) {
            end -= 1;
        }
        logs.truncate(end);
    } else {
        let mut end = text.len().min(limit - logs.len());
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        logs.push_str(&text[..end]);
    }
    logs.push_str(MARKER);
}

async fn flush_logs<D: PostprocDatabase>(
    db: &D,
    context: &EventContext,
    logs: &mut String,
    severity: ScriptLogLevel,
) {
    if let Some(job_id) = context.job_id {
        record_log_batch(db, job_id, std::mem::take(logs), severity).await;
    } else {
        tracing::info!(event = %context.event, output = %logs, "script output");
        logs.clear();
    }
}

pub(super) async fn record_log_batch<D: PostprocDatabase>(
    db: &D,
    job_id: u64,
    logs: String,
    severity: ScriptLogLevel,
) {
    let db = db.clone();
    match tokio::task::spawn_blocking(move || {
        db.insert_job_event(
            job_id,
            chrono::Utc::now().timestamp_millis(),
            severity.event_kind(),
            &logs,
            None,
        )
    })
    .await
    {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => tracing::warn!(%error, "could not record script log"),
        Err(error) => tracing::warn!(%error, "script log persistence task failed"),
    }
}

pub fn apply_directive<D: PostprocDatabase>(
    db: &D,
    context: &mut EventContext,
    directive: Directive,
) -> Result<(), DirectiveRefused> {
    if let Some(job_id) = context.job_id {
        let mut job = JobExecutionContext {
            job_id,
            name: String::new(),
            nzb_filename: String::new(),
            category: context.category.clone(),
            group: None,
            source_url: None,
            working_directory: context.cwd.clone(),
            final_directory: context.cwd.clone(),
            pipeline_outcome: super::model::PipelineOutcome::Succeeded,
            par_status: 0,
            unpack_status: 0,
            compatibility: context.facts.clone(),
        };
        let directive = if let Directive::Directory(path) = directive {
            Directive::FinalDirectory(path)
        } else {
            directive
        };
        super::effects::apply_queue_directive(db, &mut job, directive)?;
        // The event's own folders stay where they are.
        job.compatibility.directory_kind = context.facts.directory_kind;
        context.facts = job.compatibility;
        return Ok(());
    }
    match directive {
        Directive::Parameter { name, value } => {
            let mut parameters = context.facts.parameters.clone();
            parameters.retain(|(key, _)| key != &name);
            if !value.is_empty() {
                parameters.push((name, value));
            }
            super::directives::validate_parameter_size(
                parameters
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str())),
            )?;
            context.facts.parameters = parameters;
        }
        Directive::Name(value) => {
            context.env.insert("NZBNP_NZBNAME".into(), value);
        }
        Directive::Category(value) => {
            context.category = Some(value.clone());
            context.env.insert("NZBNP_CATEGORY".into(), value);
        }
        Directive::Priority(value) => {
            context
                .env
                .insert("NZBNP_PRIORITY".into(), value.to_string());
        }
        Directive::Top(value) => {
            context
                .env
                .insert("NZBNP_TOP".into(), i32::from(value).to_string());
        }
        Directive::Paused(value) => {
            context
                .env
                .insert("NZBNP_PAUSED".into(), i32::from(value).to_string());
        }
        Directive::DupeKey(value) => {
            context.env.insert("NZBNP_DUPEKEY".into(), value);
        }
        Directive::DupeScore(value) => {
            context
                .env
                .insert("NZBNP_DUPESCORE".into(), value.to_string());
        }
        Directive::DupeMode(value) => {
            context.env.insert(
                "NZBNP_DUPEMODE".into(),
                format!("{value:?}").to_ascii_uppercase(),
            );
        }
        Directive::Directory(_) | Directive::FinalDirectory(_) | Directive::MarkBad => {
            return Err(DirectiveRefused::NeedsJob);
        }
    }
    Ok(())
}

pub trait PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries {
    fn invalidate_queue_script_admission(&self);
    fn queue_scripts_possible(&self) -> bool;
    fn queue_events_possible(&self) -> bool;
    fn queue_barrier_possible(&self, job_id: u64) -> bool;
    fn admit_queue_script_event(&self, raised: impl Into<RaisedEvent>, barrier: bool) -> Admitted;
    fn admit_queue_script_events(
        &self,
        raised: impl Into<RaisedEvent>,
        barrier: bool,
    ) -> (Admitted, Option<Admitted>);
    fn admit_download_end(
        &self,
        raised: impl Into<RaisedEvent>,
        occurrence: u64,
    ) -> (Admitted, Option<Admitted>);
    fn admit_numbered_finish(&self, raised: impl Into<RaisedEvent>, occurrence: u64) -> Admitted;
    fn jobs_with_live_script_events(
        &self,
        job_ids: &[u64],
    ) -> Result<std::collections::HashSet<u64>, StateError>;
    fn subscribe_script_effects(&self) -> watch::Receiver<()>;
    fn notify_script_effects(&self, job_id: u64);
    fn take_script_effects(&self) -> BTreeSet<u64>;
    fn cancel_event_scripts_of(&self, job_ids: &std::collections::HashSet<u64>);
    fn latest_download_end(
        &self,
        job_id: u64,
        event: QueueEvent,
    ) -> Result<Option<(String, u64)>, StateError>;
    fn notify_script_events_changed(&self);
    #[cfg(any(test, feature = "test-support"))]
    fn finish_script_event_for_test(&self, run_id: &str) -> Result<(), StateError>;
    #[cfg(any(test, feature = "test-support"))]
    fn queued_script_events(&self, event: QueueEvent) -> Vec<EventContext>;
    #[cfg(any(test, feature = "test-support"))]
    fn queued_script_events_once(
        &self,
        event: QueueEvent,
        count: usize,
    ) -> impl std::future::Future<Output = Vec<EventContext>> + Send;
    #[cfg(any(test, feature = "test-support"))]
    fn admitted_so_far(&self) -> impl std::future::Future<Output = ()> + Send;
    #[cfg(any(test, feature = "test-support"))]
    fn enable_queue_scripts_for_test(&self, root: &std::path::Path);
    // A shell script and its supervisor wrapper: Unix only.
    #[cfg(all(unix, any(test, feature = "test-support")))]
    fn tag_reporting_queue_script_for_test(&self, out: &std::path::Path) -> PathBuf;
    #[cfg(any(test, feature = "test-support"))]
    fn run_next_queue_event_for_test(
        &self,
        supervisor: &std::path::Path,
    ) -> impl std::future::Future<Output = Option<EventContext>> + Send;
    fn script_event_error(&self, run_id: &str) -> Result<Option<String>, StateError>;
}

// What an event's row holds in place of its context once the run is over
// and went wrong.
#[derive(Serialize)]
struct EventErrorPayload<'a> {
    script_event_error: &'a str,
}

fn event_error_payload(error: &str) -> Result<String, StateError> {
    weaver_json::to_string(&EventErrorPayload {
        script_event_error: error,
    })
    .map_err(|error| StateError::Database(error.to_string()))
}

impl<D: PostprocDatabase> PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries for D {
    fn invalidate_queue_script_admission(&self) {
        let mut cache = self
            .script_runtime()
            .admission_hint
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        cache.0 = cache.0.wrapping_add(1);
        cache.1 = None;
        drop(cache);
        let mut dispatch = self
            .script_runtime()
            .dispatch_jobs
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        dispatch.0 = dispatch.0.wrapping_add(1);
        dispatch.1 = None;
        drop(dispatch);
        let mut jobs = self
            .script_runtime()
            .schedule_jobs
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        jobs.0 = jobs.0.wrapping_add(1);
        jobs.1 = None;
        drop(jobs);
        // A changed concurrency setting applies to whoever waits for a slot.
        self.script_runtime().slots.wake();
        // Refresh on the cold settings-write path, so arrival decisions can
        // distinguish blocking scripts without holding the actor behind SQL.
        if let Err(error) = self.warm_script_dispatch_jobs() {
            tracing::warn!(%error, "script dispatch cache could not be refreshed");
        }
    }

    fn queue_scripts_possible(&self) -> bool {
        match self.script_runtime().offer() {
            ScriptOffer::NotOfferedOnPlatform => false,
            ScriptOffer::Offered => !matches!(
                self.script_runtime()
                    .admission_hint
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .1,
                Some(AdmissionHint::Disabled | AdmissionHint::NoConfiguredScripts)
            ),
        }
    }

    // Whether anything could act on a queue event: what a raising site asks
    // before it gathers what the event says.
    fn queue_events_possible(&self) -> bool {
        self.queue_scripts_possible() || self.script_runtime().handlers.any_possible()
    }

    // Whether a script could have an event of this job queued or running.
    // Only scripts hold a job.
    fn queue_barrier_possible(&self, job_id: u64) -> bool {
        self.queue_scripts_possible()
            || self
                .script_runtime()
                .durable_events_seen
                .load(std::sync::atomic::Ordering::Acquire)
            || self.has_pending_script_admission(job_id)
    }

    // Preserve actor event order while resolving manifests and writing SQL off
    // the actor. Only one pending file notification per job is necessary.
    // A job's ADDED, DOWNLOADED or DELETED event brings its JOB_ twin, as
    // `admit_queue_script_events` says.
    fn admit_queue_script_event(&self, raised: impl Into<RaisedEvent>, barrier: bool) -> Admitted {
        self.admit_queue_script_events(raised, barrier).0
    }

    // Admit `raised`, and right after it the generic event the job raises
    // beside it, if any: the admission of each, the generic one second.
    fn admit_queue_script_events(
        &self,
        raised: impl Into<RaisedEvent>,
        barrier: bool,
    ) -> (Admitted, Option<Admitted>) {
        let raised = raised.into();
        let occurrence = only_occurrence(&raised);
        self.admit_queue_script_events_at(raised, barrier, occurrence)
    }

    // A job's download end and its generic twin, as the job's owner numbers
    // that end, `occurrence`: one is admitted only past the occurrence of
    // the job's latest end of that name, so a second end of the same
    // occurrence runs nothing and returns the run of the first.
    fn admit_download_end(
        &self,
        raised: impl Into<RaisedEvent>,
        occurrence: u64,
    ) -> (Admitted, Option<Admitted>) {
        self.admit_queue_script_events_at(raised.into(), false, Some(occurrence))
    }

    // JOB_FINISHED of a job whose owner numbers its ends, `occurrence`, told
    // once for each as its download's end is.
    fn admit_numbered_finish(&self, raised: impl Into<RaisedEvent>, occurrence: u64) -> Admitted {
        self.admit_queue_script_events_at(raised.into(), false, Some(occurrence))
            .0
    }

    // Which of `job_ids` have a script event being admitted, queued, started
    // or running: what `wait_for_job_events_stopped` would wait on, asked of
    // a whole list in one statement per bind-sized chunk.
    fn jobs_with_live_script_events(
        &self,
        job_ids: &[u64],
    ) -> Result<std::collections::HashSet<u64>, StateError> {
        // Each registry is walked once, not once per asked job.
        let held = self.jobs_with_scripts_held();
        let mut live = job_ids
            .iter()
            .copied()
            .filter(|id| held.contains(id))
            .collect::<std::collections::HashSet<_>>();
        if job_ids.is_empty() {
            return Ok(live);
        }
        let datastore = self.datastore();
        let ids = job_ids.iter().map(|id| *id as i64).collect::<Vec<_>>();
        let queued = self.run_sql_blocking_read(async move {
            let mut queued = Vec::new();
            for chunk in ids.chunks(
                weaver_server_db::persistence::sql_runtime::max_rows_for_engine(
                    datastore.engine(),
                    1,
                ),
            ) {
                let placeholders = vec!["{}"; chunk.len()].join(", ");
                let args = chunk.iter().copied().map(SqlArg::I64).collect::<Vec<_>>();
                let rows = SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    &format!(
                        "SELECT DISTINCT job_id FROM script_event_queue \
                         WHERE job_id IN ({placeholders}) AND state IN ('queued', 'started') \
                         AND handler = 'script'"
                    ),
                    &args,
                )
                .await?;
                for row in rows {
                    queued.push(row.i64("job_id")? as u64);
                }
            }
            Ok(queued)
        })?;
        live.extend(queued);
        Ok(live)
    }

    fn subscribe_script_effects(&self) -> watch::Receiver<()> {
        let (sender, receiver) = watch::channel(());
        self.script_runtime()
            .effects
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .1 = Some(sender);
        receiver
    }

    fn notify_script_effects(&self, job_id: u64) {
        let mut effects = self
            .script_runtime()
            .effects
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if effects.1.is_some() && effects.0.insert(job_id) {
            effects
                .1
                .as_ref()
                .expect("subscriber checked")
                .send_replace(());
        }
    }

    fn take_script_effects(&self) -> BTreeSet<u64> {
        std::mem::take(
            &mut self
                .script_runtime()
                .effects
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .0,
        )
    }

    // `cancel_event_scripts` for every job of `job_ids`, walking each
    // registry once for the whole list.
    fn cancel_event_scripts_of(&self, job_ids: &std::collections::HashSet<u64>) {
        if !job_ids.is_empty() {
            self.cancel_event_scripts_where(|job| job_ids.contains(&job));
        }
    }

    // The run of the job's latest `event` its owner numbered, and that end's
    // occurrence.
    fn latest_download_end(
        &self,
        job_id: u64,
        event: QueueEvent,
    ) -> Result<Option<(String, u64)>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), "SELECT run_id, occurrence FROM script_event_queue WHERE job_id = {} AND event = {} AND handler = 'script' AND occurrence >= 0 ORDER BY seq DESC LIMIT 1", &[SqlArg::I64(job_id as i64), SqlArg::Text(event.as_str().into())]).await?
                .map(|row| Ok((row.text("run_id")?, u64::try_from(row.i64("occurrence")?).unwrap_or_default()))).transpose()
        })
    }

    fn notify_script_events_changed(&self) {
        self.script_runtime().changed.notify_waiters();
    }

    #[cfg(any(test, feature = "test-support"))]
    fn finish_script_event_for_test(&self, run_id: &str) -> Result<(), StateError> {
        self.finish_script_event(run_id)?;
        self.script_runtime().changed.notify_waiters();
        Ok(())
    }

    // Every `event` the queue holds, in the order queued.
    #[cfg(any(test, feature = "test-support"))]
    fn queued_script_events(&self, event: QueueEvent) -> Vec<EventContext> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(
                datastore.read_exec(),
                "SELECT payload FROM script_event_queue WHERE event = {} AND handler = 'script' ORDER BY seq",
                &[SqlArg::Text(event.as_str().into())],
            )
            .await?
            .iter()
            .map(|row| row.text("payload"))
            .collect::<Result<Vec<_>, _>>()
        })
        .unwrap()
        .iter()
        .map(|payload| weaver_json::from_str(payload).unwrap())
        .collect()
    }

    // Every `event` the queue holds, once it holds at least `count`.
    #[cfg(any(test, feature = "test-support"))]
    async fn queued_script_events_once(
        &self,
        event: QueueEvent,
        count: usize,
    ) -> Vec<EventContext> {
        let mut queued = Vec::new();
        wait_for_test_script_change(self, || {
            queued = self.queued_script_events(event);
            queued.len() >= count
        })
        .await;
        queued
    }

    // Returns once every event raised before it is admitted: admissions
    // are taken in the order raised, so once one raised after them is in,
    // they are.
    #[cfg(any(test, feature = "test-support"))]
    async fn admitted_so_far(&self) {
        let marker = EventContext {
            about: About::Other,
            job_id: None,
            event: ScriptEventLabel::Queue(QueueEvent::UrlCompleted),
            category: None,
            cwd: PathBuf::new(),
            env: BTreeMap::new(),
            facts: CompatibilityFacts::default(),
            instances: None,
            scratch: None,
        };
        let _ = self.admit_queue_script_event(marker, false).await;
    }

    // Queue scripts on, with one instance of `queue.sh` for every queue
    // event, under `root`. None runs: the queue keeps every event raised
    // as it was queued.
    #[cfg(any(test, feature = "test-support"))]
    fn enable_queue_scripts_for_test(&self, root: &std::path::Path) {
        self.script_runtime()
            .worker_active
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let scripts = self
            .initialize_post_processing_script_directory(root, None)
            .unwrap();
        std::fs::write(
            scripts.join("queue.sh"),
            "#!/bin/sh\n### NZBGET QUEUE SCRIPT ###\nexit 0\n",
        )
        .unwrap();
        self.save_post_processing_settings(&super::model::PostProcessingSettings {
            execution_enabled: true,
            ..Default::default()
        })
        .unwrap();
        for event in QueueEvent::ALL {
            self.create_script_instance(super::instances::ScriptInstanceDraft::new(
                super::model::ScriptName::new("queue.sh").unwrap(),
                InstanceTrigger::Queue(event),
            ))
            .unwrap();
        }
    }

    // Make every queue instance's `queue.sh` write what `NZBNA_TAGS` tells
    // it, or `unset`, to a file under `out` named for the job id, or `none`
    // for a jobless event. Returns the supervisor a run must be given: this
    // test binary, run as the real one.
    #[cfg(all(unix, any(test, feature = "test-support")))]
    fn tag_reporting_queue_script_for_test(&self, out: &std::path::Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        std::fs::create_dir_all(out).unwrap();
        let scripts = self.post_processing_script_directory().unwrap();
        let script = scripts.join("queue.sh");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\n### NZBGET QUEUE SCRIPT ###\nprintf '%s' \"${{NZBNA_TAGS-unset}}\" > '{}'/\"${{NZBNA_NZBID-none}}\"\n",
                out.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        // The script writes there, which a confined one is not otherwise let.
        let settings = self.post_processing_settings().unwrap();
        self.save_script_settings(settings, true, Some(vec![out.to_path_buf()]))
            .unwrap();
        let supervisor = out.join("supervisor.sh");
        let binary = std::env::current_exe().unwrap();
        let binary = binary.to_str().unwrap().replace('\'', "'\"'\"'");
        std::fs::write(
            &supervisor,
            format!(
                "#!/bin/sh\nexport WEAVER_TEST_POST_PROCESSING_SUPERVISOR=1\nexec '{binary}' --exact post_processing::events::tests::post_processing_supervisor_child tests::post_processing_supervisor_child --nocapture 3>&1 1>/dev/null\n"
            ),
        )
        .unwrap();
        std::fs::set_permissions(&supervisor, std::fs::Permissions::from_mode(0o755)).unwrap();
        supervisor
    }

    // Claim the next queued event and run it to its end as the queue worker
    // does, with `supervisor` running its scripts. Returns the event, or
    // none when nothing is queued.
    #[cfg(any(test, feature = "test-support"))]
    async fn run_next_queue_event_for_test(
        &self,
        supervisor: &std::path::Path,
    ) -> Option<EventContext> {
        let claim = self.claim_script_event().unwrap()?;
        let context = claim.1.clone();
        let (call, registration) = script_call(claim).unwrap();
        let scripts =
            super::handlers::ScriptHandler::new(self.clone(), Some(supervisor.to_path_buf()));
        run_call(
            self.clone(),
            std::sync::Arc::new(scripts),
            call,
            Some(registration),
        )
        .await
        .unwrap();
        Some(context)
    }

    fn script_event_error(&self, run_id: &str) -> Result<Option<String>, StateError> {
        if let Some(error) = self
            .script_runtime()
            .failed_runs
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(run_id)
            .cloned()
        {
            return Ok(Some(error));
        }
        let datastore = self.datastore();
        let run_id = run_id.to_string();
        self.run_sql_blocking_read(async move {
            let row = SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT payload FROM script_event_queue WHERE run_id = {} AND state = 'done'",
                &[SqlArg::Text(run_id)],
            )
            .await?;
            Ok(row
                .map(|row| row.text("payload"))
                .transpose()?
                .and_then(|payload| weaver_json::from_str::<weaver_json::Value>(&payload).ok())
                .and_then(|value| {
                    value
                        .get("script_event_error")
                        .and_then(weaver_json::Value::as_str)
                        .map(str::to_string)
                }))
        })
    }
}

pub trait PostProcessingEventsAdmitQueueScriptEventsAtLocalQueries {
    fn admit_queue_script_events_at(
        &self,
        raised: RaisedEvent,
        barrier: bool,
        occurrence: Option<u64>,
    ) -> (Admitted, Option<Admitted>);
    fn jobs_with_scripts_held(&self) -> std::collections::HashSet<u64>;
    fn has_pending_script_admission(&self, job_id: u64) -> bool;
    fn cancel_event_scripts_where(&self, of: impl Fn(u64) -> bool);
    fn claim_script_event(
        &self,
    ) -> Result<Option<(String, EventContext, QueueClaimRegistration)>, StateError>;
    fn script_run_active(&self, run_id: &str) -> bool;
    fn active_script_run_for_job(&self, job_id: u64) -> Option<String>;
    fn finish_script_event(&self, run_id: &str) -> Result<(), StateError>;
    fn finish_script_event_with_error(
        &self,
        run_id: &str,
        error: Option<String>,
    ) -> Result<(), StateError>;
}

impl<D: PostprocDatabase> PostProcessingEventsAdmitQueueScriptEventsAtLocalQueries for D {
    fn admit_queue_script_events_at(
        &self,
        raised: RaisedEvent,
        barrier: bool,
        occurrence: Option<u64>,
    ) -> (Admitted, Option<Admitted>) {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let mut admissions = self
            .script_runtime()
            .admissions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !barrier
            && raised.context.event == ScriptEventLabel::Queue(QueueEvent::FileDownloaded)
            && admissions.pending.iter().any(|entry| {
                entry.raised.context.job_id == raised.context.job_id
                    && entry.raised.context.event == raised.context.event
            })
        {
            let _ = sender.send(Ok(None));
            return (receiver, None);
        }
        let generic = match raised.context.event {
            ScriptEventLabel::Queue(event) => event.generic().map(|generic| {
                let (sender, receiver) = tokio::sync::oneshot::channel();
                (raised.renamed(generic), sender, receiver)
            }),
            _ => None,
        };
        admissions.pending.push_back(QueueAdmission {
            raised,
            occurrence,
            completion: Some(sender),
        });
        let generic = generic.map(|(raised, sender, receiver)| {
            admissions.pending.push_back(QueueAdmission {
                raised,
                occurrence,
                completion: Some(sender),
            });
            receiver
        });
        self.script_runtime().started();
        if !admissions.running {
            admissions.running = true;
            let db = self.clone();
            tokio::spawn(async move {
                drain_admissions(db).await;
            });
        }
        (receiver, generic)
    }

    // The jobs with a script waiting to be admitted, admitted, claimed or
    // being cancelled: what `has_pending_script_admission` and
    // `active_script_run_for_job` answer job by job, read in one walk of
    // each registry.
    fn jobs_with_scripts_held(&self) -> std::collections::HashSet<u64> {
        let mut held = std::collections::HashSet::new();
        {
            let admissions = self
                .script_runtime()
                .admissions
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            held.extend(admissions.active_job);
            held.extend(
                admissions
                    .pending
                    .iter()
                    .filter_map(|entry| entry.raised.context.job_id),
            );
        }
        held.extend(
            self.script_runtime()
                .claimed
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .values()
                .filter_map(|(job, _)| *job),
        );
        held.extend(
            self.script_runtime()
                .cancellations
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .values()
                .filter_map(|(job, _)| *job),
        );
        held
    }

    fn has_pending_script_admission(&self, job_id: u64) -> bool {
        let admissions = self
            .script_runtime()
            .admissions
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        admissions.active_job == Some(job_id)
            || admissions
                .pending
                .iter()
                .any(|entry| entry.raised.context.job_id == Some(job_id))
    }

    // Signal every run, queued, running or fire-and-forget, of a job `of`
    // picks to stop.
    fn cancel_event_scripts_where(&self, of: impl Fn(u64) -> bool) {
        for registry in [
            &self.script_runtime().claimed,
            &self.script_runtime().cancellations,
        ] {
            for (job, sender) in registry
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .values()
            {
                if job.is_some_and(&of) {
                    sender.send_replace(true);
                }
            }
        }
        for (job, sender) in self
            .script_runtime()
            .background
            .runs
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
        {
            if job.is_some_and(&of) {
                sender.send_replace(true);
            }
        }
    }

    fn claim_script_event(
        &self,
    ) -> Result<Option<(String, EventContext, QueueClaimRegistration)>, StateError> {
        let datastore = self.datastore();
        let runtime = self.script_runtime().clone();
        let result = self.run_sql_blocking(async move {
            // Looked for first, so a queue with nothing to claim is not written.
            if SqlRuntime::fetch_optional(datastore.read_exec(), NEXT_SCRIPT_EVENT, &[])
                .await?
                .is_none()
            {
                return Ok(None);
            }
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::ClaimScriptEvent, |tx| {
                let runtime = runtime.clone();
                Box::pin(async move {
                tx.execute("UPDATE script_output_state SET next_seq = next_seq WHERE singleton = 1", &[]).await?;
                loop {
                // Looked for again: a download with an event under way waits
                // for it to end, as its events run one at a time.
                let Some(row) = tx.fetch_optional(NEXT_SCRIPT_EVENT, &[]).await? else { return Ok(None); };
                let run_id = row.text("run_id")?;
                let context: EventContext = match weaver_json::from_str(&row.text("payload")?) {
                    Ok(context) => context,
                    Err(error) => {
                        let payload = event_error_payload(&format!("queue event payload is invalid: {error}"))?;
                        tx.execute("UPDATE script_event_queue SET state = 'done', payload = {} WHERE run_id = {}", &[SqlArg::Text(payload), SqlArg::Text(run_id)]).await?;
                        continue;
                    }
                };
                tx.execute("UPDATE script_event_queue SET state = 'started' WHERE run_id = {}", &[SqlArg::Text(run_id.clone())]).await?;
                // Register before the claim commits: deletion takes the same
                // SQL state lock and cannot erase the row in an admission gap.
                let (cancel, cancellation) = watch::channel(false);
                runtime.claimed.lock().unwrap_or_else(|error| error.into_inner()).insert(run_id.clone(), (context.job_id, cancel));
                let claim = QueueClaimRegistration { runtime, run_id: run_id.clone(), cancellation };
                return Ok(Some((run_id, context, claim)));
                }
            })}).await
        });
        self.notify_script_events_changed();
        result
    }

    fn script_run_active(&self, run_id: &str) -> bool {
        self.script_runtime()
            .claimed
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .contains_key(run_id)
            || self
                .script_runtime()
                .cancellations
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .contains_key(run_id)
    }

    fn active_script_run_for_job(&self, job_id: u64) -> Option<String> {
        self.script_runtime()
            .claimed
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .iter()
            .find(|(_, (job, _))| *job == Some(job_id))
            .map(|(run, _)| run.clone())
            .or_else(|| {
                self.script_runtime()
                    .cancellations
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .iter()
                    .find(|(_, (job, _))| *job == Some(job_id))
                    .map(|(run, _)| run.clone())
            })
    }

    fn finish_script_event(&self, run_id: &str) -> Result<(), StateError> {
        self.finish_script_event_with_error(run_id, None)
    }

    fn finish_script_event_with_error(
        &self,
        run_id: &str,
        error: Option<String>,
    ) -> Result<(), StateError> {
        let datastore = self.datastore();
        let finished_run = run_id.to_string();
        let result = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::FinishScriptEvent, |tx| {
                let run_id = finished_run.clone();
                let error = error.clone();
                Box::pin(async move {
                    if let Some(error) = error {
                        tx.execute("UPDATE script_event_queue SET payload = {} WHERE run_id = {}", &[SqlArg::Text(event_error_payload(&error)?), SqlArg::Text(run_id.clone())]).await?;
                    }
                    tx.execute("UPDATE script_event_queue SET state = 'done' WHERE run_id = {}", &[SqlArg::Text(run_id.clone())]).await?;
                    tx.execute("DELETE FROM script_event_queue WHERE run_id IN (SELECT older.run_id FROM script_event_queue older JOIN script_event_queue latest ON older.job_id IS NOT DISTINCT FROM latest.job_id AND older.event = latest.event AND older.handler = latest.handler WHERE latest.run_id = {} AND older.seq < latest.seq AND older.state IN ('done', 'interrupted') LIMIT 128)", &[SqlArg::Text(run_id)]).await?;
                    Ok(())
                })
            }).await
        });
        if let Err(error) = &result {
            self.script_runtime()
                .failed_runs
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .insert(run_id.into(), error.to_string());
        } else {
            self.script_runtime()
                .failed_runs
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(run_id);
        }
        self.script_runtime()
            .claimed
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(run_id);
        self.notify_script_events_changed();
        result
    }
}

pub trait PostProcessingEventsCancelEventScriptsQueries {
    fn cancel_event_scripts(&self, job_id: u64);
    fn cancel_background_scripts(&self, job_id: u64) -> bool;
    fn background_scripts_settled(&self) -> impl std::future::Future<Output = ()> + Send;
    #[cfg(any(test, feature = "test-support"))]
    fn enqueue_script_event(
        &self,
        context: &EventContext,
        now_ms: i64,
    ) -> Result<Option<String>, StateError>;
    fn queue_script_count(&self) -> Result<u64, StateError>;
    fn recover_script_events(&self) -> Result<(), StateError>;
    fn script_event_finished(&self, run_id: &str) -> Result<bool, StateError>;
    fn downloaded_script_event(
        &self,
        job_id: u64,
        event: QueueEvent,
    ) -> Result<Option<(String, bool)>, StateError>;
}

impl<D: PostprocDatabase> PostProcessingEventsCancelEventScriptsQueries for D {
    fn cancel_event_scripts(&self, job_id: u64) {
        self.cancel_event_scripts_where(|job| job == job_id);
    }

    // Signal every fire-and-forget run of `job_id` to stop. Returns whether
    // there was one.
    fn cancel_background_scripts(&self, job_id: u64) -> bool {
        let mut cancelled = false;
        for (job, sender) in self
            .script_runtime()
            .background
            .runs
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values()
        {
            if *job == Some(job_id) {
                sender.send_replace(true);
                cancelled = true;
            }
        }
        cancelled
    }

    // Resolves once no fire-and-forget run is registered. Nothing in weaver
    // waits on this; it exists so a test can.
    #[doc(hidden)]
    async fn background_scripts_settled(&self) {
        loop {
            let settled = self.script_runtime().background.settled.notified();
            tokio::pin!(settled);
            settled.as_mut().enable();
            if self
                .script_runtime()
                .background
                .runs
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .is_empty()
            {
                return;
            }
            settled.await;
        }
    }

    // Queue `context` as it is, for a job Weaver may not have.
    #[cfg(any(test, feature = "test-support"))]
    fn enqueue_script_event(
        &self,
        context: &EventContext,
        now_ms: i64,
    ) -> Result<Option<String>, StateError> {
        admit_event(
            self,
            context.clone().into(),
            now_ms,
            AdmissionRule::Unchecked,
        )
        .script_run
    }

    fn queue_script_count(&self) -> Result<u64, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            Ok(SqlRuntime::fetch_optional(datastore.read_exec(), "SELECT COUNT(*) AS count FROM script_event_queue WHERE handler = 'script' AND state IN ('queued', 'started')", &[]).await?.map(|row| row.i64("count")).transpose()?.unwrap_or(0) as u64)
        })
    }

    fn recover_script_events(&self) -> Result<(), StateError> {
        let datastore = self.datastore();
        let seen = self.run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::RecoverScriptEvents, |tx| Box::pin(async move {
                // A script cut off is never run again. Any other call is owed
                // until it is known to have been made.
                tx.execute("UPDATE script_event_queue SET state = 'interrupted' WHERE handler = 'script' AND state = 'started'", &[]).await?;
                tx.execute("UPDATE script_event_queue SET state = 'queued' WHERE handler <> 'script' AND state = 'started'", &[]).await?;
                Ok(tx.fetch_optional("SELECT run_id FROM script_event_queue WHERE handler = 'script' LIMIT 1", &[]).await?.is_some())
            })).await
        })?;
        self.script_runtime()
            .durable_events_seen
            .store(seen, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    fn script_event_finished(&self, run_id: &str) -> Result<bool, StateError> {
        let datastore = self.datastore();
        let run_id = run_id.to_string();
        self.run_sql_blocking_read(async move {
            Ok(SqlRuntime::fetch_optional(
                datastore.read_exec(),
                "SELECT state FROM script_event_queue WHERE run_id = {}",
                &[SqlArg::Text(run_id)],
            )
            .await?
            .map(|row| row.text("state"))
            .transpose()?
            .is_none_or(|state| state == "done" || state == "interrupted"))
        })
    }

    // The latest `event` queued for the job, one of the names of its
    // download's end, and whether it is over.
    fn downloaded_script_event(
        &self,
        job_id: u64,
        event: QueueEvent,
    ) -> Result<Option<(String, bool)>, StateError> {
        let datastore = self.datastore();
        self.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), "SELECT run_id, state FROM script_event_queue WHERE job_id = {} AND event = {} AND handler = 'script' ORDER BY seq DESC LIMIT 1", &[SqlArg::I64(job_id as i64), SqlArg::Text(event.as_str().into())]).await?
                .map(|row| Ok((row.text("run_id")?, matches!(row.text("state")?.as_str(), "done" | "interrupted")))).transpose()
        })
    }
}

pub async fn wait_for_event<D: PostprocDatabase>(db: &D, run_id: &str) -> Result<(), StateError> {
    wake_queue(db.clone());
    loop {
        let changed = db.script_runtime().changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let worker_db = db.clone();
        let worker_run = run_id.to_string();
        let (finished, error) = tokio::task::spawn_blocking(move || -> Result<_, StateError> {
            Ok((
                worker_db.script_event_finished(&worker_run)?,
                worker_db.script_event_error(&worker_run)?,
            ))
        })
        .await
        .map_err(StateError::TaskEnded)??;
        if !db.script_run_active(run_id) {
            if let Some(error) = error {
                return Err(ScriptStoreFault::RunFailed(error).into());
            }
            if finished {
                return Ok(());
            }
        }
        changed.await;
    }
}

// Terminal scripts also wait for deletion/health queue events. A streamed BAD
// directive stops downloading immediately without racing the remaining lines
// of that queue run against terminal post-processing and archival.
pub async fn wait_for_job_events<D: PostprocDatabase>(
    db: &D,
    job_id: u64,
) -> Result<(), StateError> {
    wait_for_job_events_inner(db, job_id, true).await
}

pub async fn wait_for_job_events_stopped<D: PostprocDatabase>(
    db: &D,
    job_id: u64,
) -> Result<(), StateError> {
    wait_for_job_events_inner(db, job_id, false).await
}

async fn wait_for_job_events_inner<D: PostprocDatabase>(
    db: &D,
    job_id: u64,
    report_outcome_errors: bool,
) -> Result<(), StateError> {
    let mut failure = None;
    loop {
        let changed = db.script_runtime().changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if db.has_pending_script_admission(job_id) {
            changed.await;
            continue;
        }
        let worker_db = db.clone();
        let pending = tokio::task::spawn_blocking(move || {
        let datastore = worker_db.datastore();
        worker_db.run_sql_blocking_read(async move {
            SqlRuntime::fetch_optional(datastore.read_exec(), "SELECT run_id FROM script_event_queue WHERE job_id = {} AND handler = 'script' AND state IN ('queued', 'started') ORDER BY seq LIMIT 1", &[SqlArg::I64(job_id as i64)]).await?.map(|row| row.text("run_id")).transpose()
        })
        }).await.map_err(|error| StateError::Database(error.to_string()))??;
        let Some(run_id) = pending.or_else(|| db.active_script_run_for_job(job_id)) else {
            return failure.map_or(Ok(()), Err);
        };
        if let Err(error) = wait_for_event(db, &run_id).await {
            if report_outcome_errors {
                failure.get_or_insert(error);
            }
            let worker_db = db.clone();
            let finished =
                tokio::task::spawn_blocking(move || worker_db.script_event_finished(&run_id))
                    .await
                    .map_err(|error| StateError::Database(error.to_string()))??;
            if !finished {
                changed.await;
            }
        }
    }
}

// The occurrence of an event raised without one: a download's end is the
// job's only one, and nothing else is numbered.
fn only_occurrence(raised: &RaisedEvent) -> Option<u64> {
    match raised.context.event {
        ScriptEventLabel::Queue(event) if event.downloaded() => Some(0),
        _ => None,
    }
}

pub async fn drain_admissions<D: PostprocDatabase>(db: D) {
    loop {
        let admission = {
            let mut admissions = db
                .script_runtime()
                .admissions
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let Some(admission) = admissions.pending.pop_front() else {
                admissions.running = false;
                admissions.active_job = None;
                db.notify_script_events_changed();
                return;
            };
            admissions.active_job = admission.raised.context.job_id;
            admission
        };
        let worker_db = db.clone();
        let admitted = tokio::task::spawn_blocking(move || {
            let occurrence = admission
                .occurrence
                .map(i64::try_from)
                .transpose()
                .map_err(|_| StateError::Database("a job end's occurrence is too large".into()))?;
            Ok(admit_event(
                &worker_db,
                admission.raised,
                worker_db.script_runtime().clock.get().now_ms(),
                AdmissionRule::Raised { occurrence },
            ))
        })
        .await
        .unwrap_or_else(|error| {
            Err(StateError::Database(format!(
                "queue script admission task failed: {error}"
            )))
        })
        .unwrap_or_else(|error| Admission {
            script_run: Err(error),
            queued: false,
        });
        if admitted.queued {
            wake_queue(db.clone());
        }
        let result = admitted.script_run;
        if let Err(error) = &result {
            tracing::warn!(%error, "could not admit queue script event");
        }
        if let Some(completion) = admission.completion {
            let _ = completion.send(result);
        }
        db.script_runtime()
            .admissions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .active_job = None;
        db.notify_script_events_changed();
    }
}

// Raise `raised` from a blocking thread, admitted before this returns: for a
// site that is not on the pipeline's thread and whose caller is to know the
// event was taken.
pub fn raise_queue_event<D: PostprocDatabase>(
    db: &D,
    raised: impl Into<RaisedEvent>,
) -> Result<(), StateError> {
    let raised = raised.into();
    let occurrence = only_occurrence(&raised).map(|_| 0);
    let admitted = admit_event(
        db,
        raised,
        db.script_runtime().clock.get().now_ms(),
        AdmissionRule::Raised { occurrence },
    );
    if admitted.queued {
        wake_queue(db.clone());
    }
    admitted.script_run.map(|_| ())
}

pub async fn drain_queue<D: PostprocDatabase>(db: D) -> Result<(), StateError> {
    let _worker = db.script_runtime().queue.lock().await;
    // Retry the single failed terminal write before claiming another item. A
    // persistent SQL failure therefore cannot grow the fallback error cache.
    let failures = db
        .script_runtime()
        .failed_runs
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    for (run_id, error) in failures {
        let worker_db = db.clone();
        tokio::task::spawn_blocking(move || {
            worker_db.finish_script_event_with_error(&run_id, Some(error))
        })
        .await
        .map_err(|error| StateError::Database(error.to_string()))??;
    }
    // Deliveries whose end could not be written are settled the same way.
    let unsettled = db
        .script_runtime()
        .unsettled
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    for (run_id, end) in unsettled {
        settle(&db, run_id, end).await?;
    }
    // Events of different downloads run side by side, as many at once as the
    // concurrency setting allows. One download's events still run one at a
    // time, in the order the claim picks them: a claim passes over a download
    // that has an event under way. The calls of each other handler run beside
    // them, bounded by that handler's own limit. Once something has failed
    // nothing more is claimed, and the runs under way are seen to their end
    // before this returns, so none is cut off part way.
    let mut running = tokio::task::JoinSet::new();
    let mut calls = std::collections::HashMap::<tokio::task::Id, (HandlerKind, String, u32)>::new();
    let clock = db.script_runtime().clock.get();
    let mut failure = None;
    loop {
        let woken = db.script_runtime().queue_wake.notified();
        tokio::pin!(woken);
        woken.as_mut().enable();
        let mut next_due: Option<i64> = None;
        for handler in handlers(&db) {
            let kind = handler.kind();
            while failure.is_none() {
                let limit = match handler.concurrency() {
                    Ok(limit) => limit,
                    Err(error) => {
                        failure = Some(error);
                        break;
                    }
                };
                if calls.values().filter(|(of, ..)| *of == kind).count() >= limit {
                    break;
                }
                let worker_db = db.clone();
                let now_ms = clock.now_ms();
                let claimed =
                    tokio::task::spawn_blocking(move || claim_call(&worker_db, kind, now_ms))
                        .await
                        .map_err(|error| StateError::Database(error.to_string()))
                        .and_then(std::convert::identity);
                match claimed {
                    Ok(Claim::Ready((call, registration))) => {
                        let (run_id, attempts) = (call.run_id.clone(), call.attempts());
                        let task = running.spawn(run_call(
                            db.clone(),
                            handler.clone(),
                            call,
                            registration,
                        ));
                        calls.insert(task.id(), (kind, run_id, attempts));
                    }
                    Ok(Claim::DueAt(due)) => {
                        next_due = Some(next_due.map_or(due, |earlier| earlier.min(due)));
                        break;
                    }
                    Ok(Claim::Idle) => break,
                    Err(error) => failure = Some(error),
                }
            }
        }
        if failure.is_some() {
            next_due = None;
        }
        if running.is_empty() && next_due.is_none() {
            break;
        }
        let due = async {
            match next_due {
                Some(due) => clock.until(due).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            Some(joined) = running.join_next_with_id() => {
                let (task, ended) = match joined {
                    Ok((task, ended)) => (task, ended),
                    Err(error) => (error.id(), Err(StateError::Database(error.to_string()))),
                };
                let call = calls.remove(&task);
                if let Err(error) = ended {
                    if let Some((HandlerKind::Webhook, run_id, attempts)) = call {
                        keep_unsettled(&db, run_id, attempts, clock.now_ms());
                    }
                    failure.get_or_insert(error);
                }
            },
            () = &mut woken => {}
            () = due => {}
        }
    }
    failure.map_or(Ok(()), Err)
}

// The next call `kind`'s handler may make.
fn claim_call<D: PostprocDatabase>(
    db: &D,
    kind: HandlerKind,
    now_ms: i64,
) -> Result<Claim<(ClaimedCall, Option<QueueClaimRegistration>)>, StateError> {
    match kind {
        HandlerKind::Script => match db.claim_script_event()? {
            Some(claim) => {
                let (call, registration) = script_call(claim)?;
                Ok(Claim::Ready((call, Some(registration))))
            }
            None => Ok(Claim::Idle),
        },
        HandlerKind::Webhook => Ok(match claim_delivery(db, now_ms)? {
            Claim::Ready(call) => Claim::Ready((call, None)),
            Claim::DueAt(due) => Claim::DueAt(due),
            Claim::Idle => Claim::Idle,
        }),
    }
}

fn script_call(
    (run_id, context, registration): (String, EventContext, QueueClaimRegistration),
) -> Result<(ClaimedCall, QueueClaimRegistration), StateError> {
    let ScriptEventLabel::Queue(event) = context.event else {
        return Err(StateError::Database("only queue events are durable".into()));
    };
    Ok((
        ClaimedCall {
            run_id,
            job_id: context.job_id,
            event,
            work: ClaimedWork::Scripts {
                context: Box::new(context),
                cancellation: registration.cancellation.clone(),
            },
        },
        registration,
    ))
}

fn handler_fault(attempts: u32, now_ms: i64) -> RunEnd {
    RunEnd::Retry(Retry {
        due_at_ms: now_ms.saturating_add(HANDLER_FAULT_DELAY_MS),
        attempts,
        cause: DeliveryCause::Internal,
        status_code: None,
    })
}

// The end of a delivery that did not get to say how it ended.
fn keep_unsettled<D: PostprocDatabase>(db: &D, run_id: String, attempts: u32, now_ms: i64) {
    db.script_runtime()
        .unsettled
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .entry(run_id)
        .or_insert(handler_fault(attempts, now_ms));
}

async fn settle<D: PostprocDatabase>(
    db: &D,
    run_id: String,
    end: RunEnd,
) -> Result<(), StateError> {
    let worker_db = db.clone();
    tokio::task::spawn_blocking(move || settle_delivery(&worker_db, &run_id, end))
        .await
        .map_err(|error| StateError::Database(error.to_string()))?
}

// Have `handler` make one claimed call, and record how it ended.
async fn run_call<D: PostprocDatabase>(
    db: D,
    handler: std::sync::Arc<dyn EventHandler>,
    call: ClaimedCall,
    registration: Option<QueueClaimRegistration>,
) -> Result<(), StateError> {
    let run_id = call.run_id.clone();
    let attempts = call.attempts();
    let ended = handler.run(call).await;
    match handler.kind() {
        HandlerKind::Script => {
            let error = ended.err().map(|error| error.to_string());
            let worker_db = db.clone();
            tokio::task::spawn_blocking(move || {
                worker_db.finish_script_event_with_error(&run_id, error)
            })
            .await
            .map_err(|error| StateError::Database(error.to_string()))??;
        }
        HandlerKind::Webhook => {
            let end = ended.unwrap_or_else(|error| {
                tracing::warn!(%run_id, %error, "a delivery could not be made");
                handler_fault(attempts, db.script_runtime().clock.get().now_ms())
            });
            settle(&db, run_id, end).await?;
        }
    }
    drop(registration);
    db.script_runtime().changed.notify_waiters();
    Ok(())
}

// Whether the job is still in the queue, blocking.
pub(super) fn job_is_queued<D: PostprocDatabase>(db: &D, job_id: u64) -> Result<bool, StateError> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(async move {
        Ok(SqlRuntime::fetch_optional(
            datastore.read_exec(),
            concat!(queued_job_sql!(), " LIMIT 1"),
            &[SqlArg::I64(job_id as i64), SqlArg::I64(job_id as i64)],
        )
        .await?
        .is_some())
    })
}

pub fn wake_queue<D: PostprocDatabase>(db: D) {
    use std::sync::atomic::Ordering::SeqCst;
    db.script_runtime().queue_requested.store(true, SeqCst);
    // A coordinator already at work picks up what was just queued alongside
    // the runs it has under way.
    db.script_runtime().queue_wake.notify_one();
    if db.script_runtime().worker_active.swap(true, SeqCst) {
        return;
    }
    tokio::spawn(async move {
        loop {
            db.script_runtime().queue_requested.store(false, SeqCst);
            if let Err(error) = drain_queue(db.clone()).await {
                db.script_runtime().changed.notify_waiters();
                tracing::warn!(%error, "queue script coordinator failed");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
            db.script_runtime().worker_active.store(false, SeqCst);
            if !db.script_runtime().queue_requested.load(SeqCst)
                || db.script_runtime().worker_active.swap(true, SeqCst)
            {
                break;
            }
        }
    });
}

// Run this test binary as the real supervisor when the script
// `tag_reporting_queue_script_for_test` writes re-executes it; otherwise do
// nothing. Each test binary that uses that script names a
// `post_processing_supervisor_child` test calling this: the pipeline's at
// `post_processing::events::tests`, the torrents crate's at `tests`.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub fn post_processing_supervisor_child_for_test() {
    if std::env::var_os("WEAVER_TEST_POST_PROCESSING_SUPERVISOR").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        // The harness has already written its banner to stdout, and the
        // supervisor's launch preamble must be the first byte the runner
        // reads. The wrapper parked the runner's pipe on descriptor 3 and sent
        // the harness to /dev/null; hand the pipe back before speaking.
        // SAFETY: descriptor 3 is the wrapper's duplicate of the runner's
        // stdout pipe, and nothing in this process has opened another 3.
        // Only the Unix wrapper sets the variable.
        #[cfg(unix)]
        unsafe {
            assert_eq!(libc::dup2(3, 1), 1);
            libc::close(3);
        }
        std::process::exit(super::runner::run_supervisor_stdio());
    }
}

// Returns once `done` holds, re-checking it on every script-state change. The
// change is armed before each check, so one landing between the check and the
// wait is not missed.
#[cfg(any(test, feature = "test-support"))]
pub async fn wait_for_test_script_change<D: PostprocDatabase>(
    db: &D,
    mut done: impl FnMut() -> bool,
) {
    loop {
        let changed = db.script_runtime().changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if done() {
            return;
        }
        changed.await;
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn hold_test_event_run<D: PostprocDatabase>(
    db: &D,
    job_id: u64,
    run_id: &str,
) -> impl Drop + use<D> {
    let (cancel, _receiver) = watch::channel(false);
    db.script_runtime()
        .cancellations
        .lock()
        .unwrap()
        .insert(run_id.into(), (Some(job_id), cancel));
    db.script_runtime().started();
    RunRegistration {
        runtime: db.script_runtime().clone(),
        run_id: run_id.into(),
        forwarding: None,
    }
}
