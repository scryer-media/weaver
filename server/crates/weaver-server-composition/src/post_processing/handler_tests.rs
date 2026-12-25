// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One raised event, two kinds of call: what the queue does for a handler
// beside scripts, and what it leaves to scripts alone.

use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use weaver_server_db::persistence::WriteLabel;
use weaver_server_db::persistence::store_fault::StoreFault;

use super::deliveries::{
    DELIVERIES_KEPT, DeliveryCause, DeliveryOutcome, DeliveryResult, DeliveryResultQueries,
    DeliveryState,
};
use super::events::*;
use super::handler_fixture::ToldEvents;
use super::handlers::*;
use super::instances::{InstanceTrigger, PostProcessingInstancesQueries, ScriptInstanceDraft};
use super::model::{PostProcessingSettings, QueueEvent, ScriptEventLabel, ScriptName};
use super::output::{PostProcessingOutputQueries, ScriptRunFilter};
use super::settings::PostProcessingSettingsQueries;
use crate::persistence::sql_runtime::{SqlArg, SqlRuntime};
use crate::persistence::{Database, StateError};
use crate::tags::TagsQueries;

// A clock that stands still until something waits on it, then is at the
// time waited for.
struct StepClock(Arc<Mutex<i64>>);

impl QueueClock for StepClock {
    fn now_ms(&self) -> i64 {
        *self.0.lock().unwrap()
    }

    fn until(&self, due_ms: i64) -> HandlerFuture<()> {
        let now = self.0.clone();
        Box::pin(async move {
            let mut now = now.lock().unwrap();
            *now = (*now).max(due_ms);
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Told {
    webhook: i64,
    event: QueueEvent,
    facts: Vec<u8>,
    attempts: u32,
    at: i64,
    run_id: String,
    id: DeliveryId,
}

#[derive(Default)]
struct Recorded {
    told: Vec<Told>,
    // How a webhook's next calls end; finished once there are none left.
    ends: BTreeMap<i64, VecDeque<Result<RunEnd, ()>>>,
    overflowed: Vec<i64>,
}

// Webhooks 1.. , each wanting the events it is listed with.
struct RecordingHandler {
    wants: Vec<Vec<QueueEvent>>,
    owed_limit: Option<u32>,
    now: Arc<Mutex<i64>>,
    recorded: Arc<Mutex<Recorded>>,
}

impl EventHandler for RecordingHandler {
    fn kind(&self) -> HandlerKind {
        HandlerKind::Webhook
    }
    fn possible(&self) -> bool {
        !self.wants.is_empty()
    }
    fn targets(&self, raised: &RaisedEvent) -> Result<Vec<HandlerTarget>, StateError> {
        let ScriptEventLabel::Queue(event) = raised.context.event else {
            return Ok(Vec::new());
        };
        Ok(self
            .wants
            .iter()
            .enumerate()
            .filter(|(_, wants)| wants.contains(&event))
            .map(|(index, _)| HandlerTarget::Webhook(WebhookId(index as i64 + 1)))
            .collect())
    }
    fn payload(&self, raised: &RaisedEvent) -> Result<CallPayload, StateError> {
        let told = format!("told of {}", raised.context.event);
        Ok(CallPayload::Facts(told.into_bytes()))
    }
    fn owed_limit(&self) -> Option<u32> {
        self.owed_limit
    }
    fn overflowed(
        &self,
        target: HandlerTarget,
        _raised: &RaisedEvent,
        _now_ms: i64,
    ) -> Result<(), StateError> {
        self.recorded.lock().unwrap().overflowed.extend(target.id());
        Ok(())
    }
    fn concurrency(&self) -> Result<usize, StateError> {
        Ok(2)
    }
    fn run(&self, call: ClaimedCall) -> HandlerFuture<Result<RunEnd, StateError>> {
        let recorded = self.recorded.clone();
        let at = *self.now.lock().unwrap();
        Box::pin(async move {
            let ClaimedWork::Delivery {
                id,
                webhook,
                facts,
                attempts,
                ..
            } = call.work
            else {
                panic!("a script's call reached a webhook");
            };
            let mut recorded = recorded.lock().unwrap();
            recorded.told.push(Told {
                webhook: webhook.0,
                event: call.event,
                facts,
                attempts,
                at,
                run_id: call.run_id,
                id,
            });
            recorded
                .ends
                .get_mut(&webhook.0)
                .and_then(VecDeque::pop_front)
                .unwrap_or(Ok(RunEnd::Finished))
                .map_err(|()| StateError::Database(StoreFault::injected("the handler broke")))
        })
    }
}

struct Rig {
    db: Database,
    recorded: Arc<Mutex<Recorded>>,
    now: Arc<Mutex<i64>>,
    _installed: HandlerInstallation,
}

const START: i64 = 1_000_000;

impl Rig {
    fn new(wants: Vec<Vec<QueueEvent>>, owed_limit: Option<u32>) -> Self {
        let db = Database::open_in_memory().unwrap();
        // The tests drain the queue themselves.
        db.script_runtime
            .worker_active
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let now = Arc::new(Mutex::new(START));
        set_queue_clock_for_test(&db, Arc::new(StepClock(now.clone())));
        let recorded = Arc::new(Mutex::new(Recorded::default()));
        let installed = install_handler(
            &db,
            Arc::new(RecordingHandler {
                wants,
                owed_limit,
                now: now.clone(),
                recorded: recorded.clone(),
            }),
        );
        refresh_admission_hint(&db).unwrap();
        Self {
            db,
            recorded,
            now,
            _installed: installed,
        }
    }

    fn told(&self) -> Vec<(i64, QueueEvent)> {
        self.recorded
            .lock()
            .unwrap()
            .told
            .iter()
            .map(|told| (told.webhook, told.event))
            .collect()
    }

    fn end_next(&self, webhook: i64, end: Result<RunEnd, ()>) {
        self.recorded
            .lock()
            .unwrap()
            .ends
            .entry(webhook)
            .or_default()
            .push_back(end);
    }

    // Every queue row, in the order raised.
    fn rows(&self) -> Vec<(String, Option<i64>, String, String)> {
        let datastore = self.db.datastore();
        self.db
            .run_sql_blocking_read(async move {
                SqlRuntime::fetch_all(
                    datastore.read_exec(),
                    "SELECT handler, handler_id, event, state FROM script_event_queue ORDER BY seq",
                    &[],
                )
                .await?
                .iter()
                .map(|row| {
                    Ok((
                        row.text("handler")?,
                        row.opt_i64("handler_id")?,
                        row.text("event")?,
                        row.text("state")?,
                    ))
                })
                .collect()
            })
            .unwrap()
    }

    fn add_job(&self, job_id: i64) {
        self.sql(
            "INSERT INTO active_jobs (job_id, nzb_hash, nzb_path, output_dir, status, download_state, post_state, run_state, created_at) VALUES ({}, zeroblob(32), 'job.nzb', 'out', 'queued', 'queued', 'idle', 'active', 1)",
            vec![SqlArg::I64(job_id)],
        );
    }

    fn sql(&self, sql: &'static str, args: Vec<SqlArg>) {
        let datastore = self.db.datastore();
        self.db
            .run_sql_blocking(async move {
                SqlRuntime::execute(datastore.write_exec(), sql, &args).await?;
                Ok(())
            })
            .unwrap();
    }

    fn add_webhook(&self, id: i64) {
        self.sql(
            "INSERT INTO webhooks (id, name, enabled, method, address, destination, route_kind, content_type, created_at, updated_at) VALUES ({}, 'ntfy', {}, 'post', 'sealed', 'https://host:443', 'outbound', 'json', 1, 1)",
            vec![SqlArg::I64(id), SqlArg::Bool(true)],
        );
    }

    fn enable_scripts(&self) -> tempfile::TempDir {
        let data = tempfile::tempdir().unwrap();
        let scripts = self
            .db
            .initialize_post_processing_script_directory(data.path(), None)
            .unwrap();
        std::fs::write(
            scripts.join("queue.sh"),
            "#!/bin/sh\n### NZBGET QUEUE SCRIPT ###\nexit 0\n",
        )
        .unwrap();
        self.db
            .save_post_processing_settings(&PostProcessingSettings {
                execution_enabled: true,
                ..Default::default()
            })
            .unwrap();
        for event in QueueEvent::ALL {
            self.db
                .create_script_instance(ScriptInstanceDraft::new(
                    ScriptName::new("queue.sh").unwrap(),
                    InstanceTrigger::Queue(event),
                ))
                .unwrap();
        }
        data
    }
}

fn event(job_id: Option<u64>, event: QueueEvent) -> EventContext {
    EventContext {
        about: About::Other,
        job_id,
        event: ScriptEventLabel::Queue(event),
        category: None,
        cwd: PathBuf::new(),
        env: BTreeMap::new(),
        facts: Default::default(),
        instances: None,
        scratch: None,
    }
}

fn retry(due_at_ms: i64, attempts: u32) -> Result<RunEnd, ()> {
    Ok(RunEnd::Retry(Retry {
        due_at_ms,
        attempts,
        cause: DeliveryCause::HttpStatus,
        status_code: Some(500),
    }))
}

// One raise queues one row for the event's scripts and one for each webhook
// that asked for it.
#[tokio::test]
async fn one_raise_queues_a_call_for_scripts_and_for_each_webhook_that_wants_it() {
    let rig = Rig::new(
        vec![
            vec![QueueEvent::NzbAdded],
            vec![QueueEvent::RouteDown],
            vec![QueueEvent::NzbAdded, QueueEvent::JobAdded],
        ],
        None,
    );
    let _data = rig.enable_scripts();
    rig.add_job(7);
    let (own, generic) = rig
        .db
        .admit_queue_script_events(event(Some(7), QueueEvent::NzbAdded), false);
    let run = own.await.unwrap().unwrap().unwrap();
    assert!(run.starts_with("script-event-"));
    assert!(generic.unwrap().await.unwrap().unwrap().is_some());
    let row = |handler: &str, id: Option<i64>, event: &str| {
        (
            handler.to_string(),
            id,
            event.to_string(),
            "queued".to_string(),
        )
    };
    assert_eq!(
        rig.rows(),
        [
            row("script", None, "NZB_ADDED"),
            row("webhook", Some(1), "NZB_ADDED"),
            row("webhook", Some(3), "NZB_ADDED"),
            row("script", None, "JOB_ADDED"),
            row("webhook", Some(3), "JOB_ADDED"),
        ]
    );
}

#[tokio::test]
async fn an_event_no_handler_wants_queues_nothing() {
    let rig = Rig::new(vec![vec![QueueEvent::RouteDown]], None);
    assert!(rig.db.queue_events_possible());
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteUp)).unwrap();
    assert!(rig.rows().is_empty());
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteDown)).unwrap();
    assert_eq!(rig.rows().len(), 1);
}

// Taking the handler out leaves only scripts to ask.
#[test]
fn a_handler_is_asked_only_while_it_is_installed() {
    let rig = Rig::new(vec![vec![QueueEvent::NzbAdded]], None);
    assert!(rig.db.queue_events_possible());
    let Rig { db, _installed, .. } = rig;
    drop(_installed);
    assert!(!db.queue_events_possible());
}

// A webhook's event, wherever its row is, is never a reason for a job to
// wait, to be reported as held, or to be cancelled into.
#[tokio::test]
async fn a_webhooks_event_never_holds_a_job() {
    let rig = Rig::new(vec![vec![QueueEvent::NzbDownloaded]], None);
    rig.add_job(7);
    let run = rig
        .db
        .admit_queue_script_event(event(Some(7), QueueEvent::NzbDownloaded), true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run, None, "a barrier has no run to wait for");
    rig.db.admitted_so_far().await;
    assert_eq!(rig.rows().len(), 1);
    assert!(!rig.db.queue_barrier_possible(7));
    assert_eq!(rig.db.queue_script_count().unwrap(), 0);
    wait_for_job_events(&rig.db, 7).await.unwrap();
    assert!(
        rig.db
            .jobs_with_live_script_events(&[7])
            .unwrap()
            .is_empty()
    );
}

// A webhook waiting to try again keeps its own later events behind it and
// no other webhook's, and each try carries what the last one counted.
#[tokio::test]
async fn a_waiting_webhook_keeps_its_order_and_delays_no_other() {
    let both = vec![QueueEvent::RouteDown, QueueEvent::RouteUp];
    let rig = Rig::new(vec![both.clone(), both], None);
    rig.end_next(1, retry(START + 500, 1));
    rig.end_next(1, retry(START + 900, 2));
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteDown)).unwrap();
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteUp)).unwrap();
    drain_queue(rig.db.clone()).await.unwrap();
    let recorded = rig.recorded.lock().unwrap();
    let of = |webhook| {
        recorded
            .told
            .iter()
            .filter(|told| told.webhook == webhook)
            .map(|told| (told.event, told.attempts, told.at - START))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        of(1),
        [
            (QueueEvent::RouteDown, 0, 0),
            (QueueEvent::RouteDown, 1, 500),
            (QueueEvent::RouteDown, 2, 900),
            (QueueEvent::RouteUp, 0, 900),
        ]
    );
    assert_eq!(
        of(2),
        [(QueueEvent::RouteDown, 0, 0), (QueueEvent::RouteUp, 0, 0)]
    );
    assert_eq!(recorded.told[0].facts, b"told of queue:ROUTE_DOWN");
    // One id for every try of one delivery.
    let ids = recorded
        .told
        .iter()
        .filter(|told| told.webhook == 1 && told.event == QueueEvent::RouteDown)
        .map(|told| told.id.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids.len(), 1);
    drop(recorded);
    assert!(rig.rows().is_empty());
}

// The count runs are named by starts again after a restore. What a receiver
// is told does not repeat with it.
#[tokio::test]
async fn a_delivery_id_does_not_come_again_when_the_count_does() {
    let rig = Rig::new(vec![vec![QueueEvent::RouteDown]], None);
    for _ in 0..2 {
        rig.sql("UPDATE script_output_state SET next_seq = 0", vec![]);
        raise_queue_event(&rig.db, event(None, QueueEvent::RouteDown)).unwrap();
        drain_queue(rig.db.clone()).await.unwrap();
    }
    let recorded = rig.recorded.lock().unwrap();
    let [first, second] = recorded.told.as_slice() else {
        panic!("each raise is told once");
    };
    assert_eq!(first.run_id, second.run_id);
    assert_ne!(first.id, second.id);
}

// A handler that breaks keeps the event for a later try, without counting it.
#[tokio::test]
async fn a_handler_that_breaks_keeps_the_event() {
    let rig = Rig::new(vec![vec![QueueEvent::RouteDown]], None);
    rig.end_next(1, Err(()));
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteDown)).unwrap();
    drain_queue(rig.db.clone()).await.unwrap();
    let recorded = rig.recorded.lock().unwrap();
    assert_eq!(recorded.told.len(), 2);
    assert_eq!(recorded.told[1].attempts, 0);
    assert!(recorded.told[1].at > START);
}

// A start after a stop owes a webhook what was under way, and a script not.
#[tokio::test]
async fn a_restart_owes_a_webhook_what_was_under_way_and_never_reruns_a_script() {
    let rig = Rig::new(vec![vec![QueueEvent::RouteDown]], None);
    let _data = rig.enable_scripts();
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteDown)).unwrap();
    rig.sql("UPDATE script_event_queue SET state = 'started'", vec![]);
    rig.db.recover_script_events().unwrap();
    let states = rig
        .rows()
        .into_iter()
        .map(|(handler, _, _, state)| (handler, state))
        .collect::<Vec<_>>();
    assert_eq!(
        states,
        [
            ("script".into(), "interrupted".into()),
            ("webhook".into(), "queued".into())
        ]
    );
    drain_queue(rig.db.clone()).await.unwrap();
    assert_eq!(rig.told(), [(1, QueueEvent::RouteDown)]);
}

// The same end of a download is told once, also after it was delivered, and
// a later end is told again.
#[tokio::test]
async fn an_end_of_a_download_is_told_to_a_webhook_once() {
    let rig = Rig::new(vec![vec![QueueEvent::TorrentDownloaded]], None);
    rig.add_job(7);
    let end = |occurrence| {
        rig.db
            .admit_download_end(event(Some(7), QueueEvent::TorrentDownloaded), occurrence)
            .0
    };
    end(0).await.unwrap().unwrap();
    drain_queue(rig.db.clone()).await.unwrap();
    end(0).await.unwrap().unwrap();
    end(1).await.unwrap().unwrap();
    drain_queue(rig.db.clone()).await.unwrap();
    assert_eq!(rig.told().len(), 2);
    // One row says how far it was told.
    assert_eq!(rig.rows().len(), 1);
}

// An owed event outlives its job; what says the job's end was told does not.
#[tokio::test]
async fn deleting_a_job_leaves_what_its_webhooks_are_owed() {
    let rig = Rig::new(
        vec![
            vec![QueueEvent::NzbDownloaded],
            vec![QueueEvent::NzbDownloaded],
        ],
        None,
    );
    rig.add_job(7);
    rig.db
        .admit_queue_script_event(event(Some(7), QueueEvent::NzbDownloaded), false)
        .await
        .unwrap()
        .unwrap();
    rig.db.admitted_so_far().await;
    rig.sql(
        "UPDATE script_event_queue SET state = 'done' WHERE handler_id = 1",
        vec![],
    );
    let datastore = rig.db.datastore();
    rig.db
        .run_sql_blocking(async move {
            SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
                Box::pin(async move {
                    tx.execute("DELETE FROM active_jobs WHERE job_id = 7", &[])
                        .await?;
                    super::output::delete_script_state_tx(tx, 7).await
                })
            })
            .await
        })
        .unwrap();
    assert_eq!(
        rig.rows(),
        [(
            "webhook".into(),
            Some(2),
            "NZB_DOWNLOADED".into(),
            "queued".into()
        )]
    );
    drain_queue(rig.db.clone()).await.unwrap();
    assert_eq!(rig.told(), [(2, QueueEvent::NzbDownloaded)]);
    assert!(rig.rows().is_empty(), "no job is left to remember it for");
}

// A webhook owed as many events as it may be is told of no more until it
// has fewer, and another is.
#[tokio::test]
async fn a_webhook_owed_too_much_is_not_owed_more() {
    let both = vec![QueueEvent::RouteDown, QueueEvent::RouteUp];
    let rig = Rig::new(vec![both, vec![QueueEvent::RouteUp]], Some(1));
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteDown)).unwrap();
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteUp)).unwrap();
    assert_eq!(rig.recorded.lock().unwrap().overflowed, [1]);
    drain_queue(rig.db.clone()).await.unwrap();
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteUp)).unwrap();
    drain_queue(rig.db.clone()).await.unwrap();
    let mut told = rig.told();
    told.sort();
    assert_eq!(
        told,
        [
            (1, QueueEvent::RouteDown),
            (1, QueueEvent::RouteUp),
            (2, QueueEvent::RouteUp),
            (2, QueueEvent::RouteUp),
        ]
    );
}

// The interval between a job's file events holds for a webhook, counted
// from the last one it was told of.
#[tokio::test]
async fn a_files_event_keeps_its_interval_for_a_webhook() {
    let rig = Rig::new(vec![vec![QueueEvent::FileDownloaded]], None);
    let mut settings = PostProcessingSettings::default();
    settings.event_scripts.file_downloaded_event_interval = 10;
    rig.db.save_post_processing_settings(&settings).unwrap();
    rig.add_job(7);
    for at in [0, 9_000, 11_000] {
        *rig.now.lock().unwrap() = START + at;
        raise_queue_event(&rig.db, event(Some(7), QueueEvent::FileDownloaded)).unwrap();
        drain_queue(rig.db.clone()).await.unwrap();
    }
    let at = rig
        .recorded
        .lock()
        .unwrap()
        .told
        .iter()
        .map(|told| told.at - START)
        .collect::<Vec<_>>();
    assert_eq!(at, [0, 11_000]);
}

// A delivery whose end could not be written is not made again: the end is
// written later.
#[tokio::test]
async fn an_end_that_could_not_be_written_is_written_later() {
    let rig = Rig::new(vec![vec![QueueEvent::RouteDown]], None);
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteDown)).unwrap();
    rig.sql(
        "CREATE TRIGGER fail_settle BEFORE DELETE ON script_event_queue BEGIN SELECT RAISE(ABORT, 'test settle failure'); END",
        vec![],
    );
    assert!(drain_queue(rig.db.clone()).await.is_err());
    assert_eq!(rig.rows().len(), 1);
    rig.sql("DROP TRIGGER fail_settle", vec![]);
    drain_queue(rig.db.clone()).await.unwrap();
    assert!(rig.rows().is_empty());
    assert_eq!(rig.told().len(), 1);
}

fn delivery(id: usize, webhook: i64, cause: Option<DeliveryCause>) -> DeliveryResult {
    DeliveryResult {
        id: format!("webhook-event-{webhook}-{id}"),
        webhook: WebhookId(webhook),
        name: "ntfy".into(),
        job_id: Some(7),
        event: QueueEvent::NzbAdded,
        outcome: if cause.is_none() {
            DeliveryOutcome::Delivered
        } else {
            DeliveryOutcome::Failed
        },
        cause,
        status_code: Some(204),
        attempts: 2,
        duration_ms: Some(31),
        finished_at_epoch_ms: 5,
    }
}

// Each webhook keeps its newest results, and no script reader sees them.
#[test]
fn a_webhooks_results_are_bounded_and_apart_from_the_scripts() {
    let rig = Rig::new(vec![], None);
    rig.add_webhook(1);
    rig.add_webhook(2);
    let other = delivery(0, 2, Some(DeliveryCause::HttpStatus));
    rig.db.record_delivery(&other).unwrap();
    for id in 0..DELIVERIES_KEPT as usize + 3 {
        rig.db.record_delivery(&delivery(id, 1, None)).unwrap();
    }
    let first = rig.db.deliveries(WebhookId(1), None, 2).unwrap();
    assert_eq!(
        first[0].result,
        delivery(DELIVERIES_KEPT as usize + 2, 1, None)
    );
    let next = rig
        .db
        .deliveries(WebhookId(1), Some(first[1].seq), 1_000)
        .unwrap();
    assert_eq!(next.len(), DELIVERIES_KEPT as usize - 2);
    assert_eq!(next.last().unwrap().result.id, "webhook-event-1-3");
    let others = rig.db.deliveries(WebhookId(2), None, 10).unwrap();
    assert_eq!(others.len(), 1);
    assert_eq!(others[0].result, other);

    let all = ScriptRunFilter::default();
    assert!(
        rig.db
            .script_runs(all.clone(), None, 10)
            .unwrap()
            .is_empty()
    );
    assert_eq!(rig.db.script_run_count(&all).unwrap(), 0);
    assert!(rig.db.script_run_status_counts(&all).unwrap().is_empty());
    assert!(rig.db.event_script_results(7).unwrap().is_empty());
    // No job 7 is left, which is what drops a script's rows.
    assert_eq!(rig.db.trim_script_outputs().unwrap(), 0);
}

// A delivery recorded again under its id is one result.
#[test]
fn a_delivery_recorded_twice_is_one_result() {
    let rig = Rig::new(vec![], None);
    rig.add_webhook(1);
    rig.db
        .record_delivery(&delivery(1, 1, Some(DeliveryCause::Connection)))
        .unwrap();
    rig.db.record_delivery(&delivery(1, 1, None)).unwrap();
    let kept = rig.db.deliveries(WebhookId(1), None, 10).unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].result, delivery(1, 1, None));
}

// Nothing is kept of a delivery whose webhook is gone.
#[test]
fn a_removed_webhooks_delivery_is_not_recorded() {
    let rig = Rig::new(vec![], None);
    rig.db.record_delivery(&delivery(1, 1, None)).unwrap();
    assert!(
        rig.db
            .deliveries(WebhookId(1), None, 10)
            .unwrap()
            .is_empty()
    );
}

// The log is what is owed and what ended, in one order and in pages; the
// last delivery is the owed one that was tried, else the last that ended.
#[tokio::test]
async fn a_webhooks_log_holds_what_is_owed_and_what_ended() {
    let rig = Rig::new(
        vec![vec![QueueEvent::RouteDown], vec![QueueEvent::RouteDown]],
        None,
    );
    for id in [1, 2, 3] {
        rig.add_webhook(id);
    }
    rig.db.record_delivery(&delivery(1, 1, None)).unwrap();
    rig.db
        .record_delivery(&delivery(1, 2, Some(DeliveryCause::Tls)))
        .unwrap();
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteDown)).unwrap();
    raise_queue_event(&rig.db, event(None, QueueEvent::RouteDown)).unwrap();
    let states = |webhook, before| {
        rig.db
            .delivery_log(WebhookId(webhook), before, 2)
            .unwrap()
            .into_iter()
            .map(|line| (line.seq, line.state))
            .collect::<Vec<_>>()
    };
    let delivered = DeliveryState::Ended(DeliveryOutcome::Delivered);
    let first = states(1, None);
    assert_eq!(
        first.iter().map(|(_, state)| *state).collect::<Vec<_>>(),
        [DeliveryState::Waiting; 2]
    );
    let next = states(1, Some(first[1].0));
    assert_eq!(next.len(), 1);
    assert_eq!(next[0].1, delivered);

    let last = || {
        let last = rig.db.last_deliveries(&[1, 2, 3].map(WebhookId)).unwrap();
        [1, 2, 3].map(|id| last.get(&WebhookId(id)).map(|line| line.state))
    };
    let failed = DeliveryState::Ended(DeliveryOutcome::Failed);
    assert_eq!(last(), [Some(delivered), Some(failed), None]);
    rig.sql(
        "UPDATE script_event_queue SET attempts = 1, cause = 'tls' WHERE handler_id = 1 AND seq = (SELECT MIN(seq) FROM script_event_queue WHERE handler_id = 1)",
        vec![],
    );
    assert_eq!(last(), [Some(DeliveryState::Retrying), Some(failed), None]);
}

// A finished job is told each time it finishes, and after its job is gone.
#[tokio::test]
async fn a_job_that_finishes_again_is_told_again() {
    let rig = Rig::new(vec![vec![QueueEvent::JobFinished]], None);
    for _ in 0..2 {
        rig.db
            .admit_queue_script_event(event(Some(7), QueueEvent::JobFinished), false)
            .await
            .unwrap()
            .unwrap();
        drain_queue(rig.db.clone()).await.unwrap();
    }
    assert_eq!(
        rig.told(),
        [(1, QueueEvent::JobFinished), (1, QueueEvent::JobFinished)]
    );
}

// A finish its owner numbers is told once for each number, also after it was
// delivered.
#[tokio::test]
async fn a_numbered_finish_is_told_once() {
    let rig = Rig::new(vec![vec![QueueEvent::JobFinished]], None);
    rig.add_job(7);
    for occurrence in [0, 0, 1, 1] {
        rig.db
            .admit_numbered_finish(event(Some(7), QueueEvent::JobFinished), occurrence)
            .await
            .unwrap()
            .unwrap();
        drain_queue(rig.db.clone()).await.unwrap();
    }
    assert_eq!(rig.told().len(), 2);
}

// The tags a job has as its event is admitted are among its facts.
#[tokio::test]
async fn an_event_says_the_tags_its_job_has() {
    let db = Database::open_in_memory().unwrap();
    let mut told = ToldEvents::of(&db);
    db.tag_new_job(crate::jobs::JobId(41), ["weekly", "iso"])
        .unwrap();
    raise_queue_event(&db, event(Some(41), QueueEvent::JobFinished)).unwrap();
    raise_queue_event(&db, event(Some(42), QueueEvent::JobFinished)).unwrap();
    let mut tags = [told.next().await, told.next().await]
        .map(|told| (told.job_id, told.facts["tags"].clone()));
    tags.sort_by_key(|(job_id, _)| *job_id);
    assert_eq!(
        tags,
        [
            (Some(41), serde_json::json!(["iso", "weekly"])),
            (Some(42), serde_json::json!([])),
        ]
    );
}

// The script of a finished job runs though the job is gone, in the data
// folder when the job left none of its own.
#[cfg(unix)]
#[tokio::test]
async fn a_finished_jobs_script_runs_once_the_job_is_gone() {
    let rig = Rig::new(Vec::new(), None);
    let data = rig.enable_scripts();
    let out = data.path().join("told");
    let supervisor = rig.db.tag_reporting_queue_script_for_test(&out);
    let mut finished = event(Some(63), QueueEvent::JobFinished);
    finished.cwd = data.path().join("never-made");
    finished.env.insert("NZBNA_NZBID".into(), "63".into());
    finished.facts.data_dir = Some(data.path().to_path_buf());
    rig.db.enqueue_script_event(&finished, 1).unwrap().unwrap();
    rig.db
        .run_next_queue_event_for_test(&supervisor)
        .await
        .expect("an event is queued");
    assert!(out.join("63").exists());
}

// The address of an added URL is told by its origin: what it was asked with,
// a key among it, reaches the operator's own scripts alone.
#[tokio::test]
async fn an_added_url_is_told_without_what_it_was_asked_with() {
    use super::hooks::{UrlStatus, url_completed};
    let db = Database::open_in_memory().unwrap();
    let mut told = ToldEvents::of(&db);
    url_completed(
        &db,
        "https://someone:word@indexer.example:8443/get?apikey=hidden",
        Some("linux"),
        UrlStatus::Failure,
    )
    .await
    .unwrap();
    let told = told.next().await;
    assert_eq!(told.event, QueueEvent::UrlCompleted);
    assert_eq!(told.job_id, None);
    assert_eq!(
        told.facts,
        serde_json::json!({
            "url": "https://indexer.example:8443",
            "status": "failure",
            "category": "linux",
        })
    );
}
