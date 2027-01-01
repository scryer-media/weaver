// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Webhooks from the raise of an event to what a receiver on loopback gets.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use axum::body::Bytes;
use axum::http::{HeaderMap, Method as HttpMethod, StatusCode, Uri};
use tokio::sync::{Notify, Semaphore};
use weaver_json::{Value, json};
use weaver_server_core::StateError;
use weaver_server_core::persistence::Database;
use weaver_server_core::persistence::sql_runtime::{SqlArg, SqlRuntime};
use weaver_server_core::post_processing::events::{
    About, EventContext, PostProcessingEventsCancelEventScriptsQueries, drain_queue,
    raise_queue_event,
};
use weaver_server_core::post_processing::facts::{EventFacts, RouteDownFacts, RouteUpFacts};
use weaver_server_core::post_processing::handlers::{
    HandlerFuture, QueueClock, RaisedEvent, hold_queue_for_test, set_queue_clock_for_test,
};
use weaver_server_core::post_processing::model::ScriptEventLabel;
use weaver_server_core::post_processing::secrets::PostProcessingSecretsQueries;
use weaver_server_core::proxies::route_health::RouteKind;
use weaver_server_core::proxies::{
    Consumer, ProxiesPersistenceQueries, ProxyKind, ProxyRuntime, RoutingPolicy, save_only_through,
};
use weaver_server_core::rss::RssFeedRow;
use weaver_server_core::rss::RssQueries;
use weaver_server_core::rss::persistence::RssPersistenceQueries;
use weaver_server_core::secrets::SecretId;
use weaver_server_core::webhooks::{
    BasicField, ContentType, Credential, DeliveryCause, DeliveryOutcome, DeliveryState, HeaderEdit,
    HeaderReason, Method, Preview, QueueEvent, Saved, SecretEdit, StoredSecret, TemplateField,
    TemplateProblemCode, WebhookEdit, WebhookId, WebhookRefusal, WebhookRoute, WebhookService,
    bounds, webhook_identities,
};

const START: i64 = 1_700_000_000_000;

// A clock that stands still until something waits on it, then is at the time
// waited for. With a gate, each wait is told of and held.
struct StepClock {
    now: Mutex<i64>,
    gate: Option<Gate>,
}

struct Gate {
    waiting: Semaphore,
    go: Semaphore,
}

struct SharedClock(Arc<StepClock>);

impl QueueClock for SharedClock {
    fn now_ms(&self) -> i64 {
        *self.0.now.lock().unwrap()
    }

    fn until(&self, due_ms: i64) -> HandlerFuture<()> {
        let clock = self.0.clone();
        Box::pin(async move {
            if let Some(gate) = &clock.gate {
                gate.waiting.add_permits(1);
                gate.go.acquire().await.unwrap().forget();
            }
            let mut now = clock.now.lock().unwrap();
            *now = (*now).max(due_ms);
        })
    }
}

#[derive(Debug, Clone)]
struct Request {
    method: HttpMethod,
    target: String,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(|value| value.to_str().unwrap())
    }

    fn json(&self) -> Value {
        weaver_json::from_slice(&self.body).unwrap()
    }
}

// Answers each path with its next status, and 200 once there is none left.
#[derive(Default)]
struct Receiver {
    got: Mutex<Vec<Request>>,
    arrived: Notify,
    answers: Mutex<HashMap<String, VecDeque<StatusCode>>>,
}

impl Receiver {
    fn answers(&self, path: &str, statuses: &[u16]) {
        self.answers.lock().unwrap().insert(
            path.to_owned(),
            statuses
                .iter()
                .map(|status| StatusCode::from_u16(*status).unwrap())
                .collect(),
        );
    }

    fn got(&self, path: &str) -> Vec<Request> {
        self.got
            .lock()
            .unwrap()
            .iter()
            .filter(|request| request.target.split('?').next() == Some(path))
            .cloned()
            .collect()
    }

    // Returns once `path` has been sent `count` requests.
    async fn has_got(&self, path: &str, count: usize) {
        loop {
            let arrived = self.arrived.notified();
            tokio::pin!(arrived);
            arrived.as_mut().enable();
            if self.got(path).len() >= count {
                return;
            }
            arrived.await;
        }
    }
}

struct Rig {
    db: Database,
    proxies: Arc<ProxyRuntime>,
    service: Arc<WebhookService<Database>>,
    clock: Arc<StepClock>,
    receiver: Arc<Receiver>,
    base: String,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Rig {
    async fn new() -> Self {
        Self::with_gate(None).await
    }

    async fn with_gate(gate: Option<Gate>) -> Self {
        let db = Database::open_in_memory().unwrap();
        // The tests drain the queue themselves.
        hold_queue_for_test(&db);
        let clock = Arc::new(StepClock {
            now: Mutex::new(START),
            gate,
        });
        set_queue_clock_for_test(&db, Arc::new(SharedClock(clock.clone())));
        let proxies = ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap();
        let service = Arc::new(WebhookService::start(db.clone(), proxies.clone()).unwrap());
        let receiver = Arc::new(Receiver::default());
        let log = receiver.clone();
        let app = axum::Router::new().fallback(
            move |method: HttpMethod, uri: Uri, headers: HeaderMap, body: Bytes| {
                let log = log.clone();
                async move {
                    log.got.lock().unwrap().push(Request {
                        method,
                        target: uri.to_string(),
                        headers,
                        body: body.to_vec(),
                    });
                    log.arrived.notify_waiters();
                    log.answers
                        .lock()
                        .unwrap()
                        .get_mut(uri.path())
                        .and_then(VecDeque::pop_front)
                        .unwrap_or(StatusCode::OK)
                }
            },
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            db,
            proxies,
            service,
            clock,
            receiver,
            base,
            server,
        }
    }

    fn edit(&self, path: &str, events: &[QueueEvent]) -> WebhookEdit {
        WebhookEdit {
            name: format!("to {path}"),
            enabled: true,
            events: events.to_vec(),
            method: Method::Post,
            address: format!("{}{path}", self.base),
            route: WebhookRoute::Outbound,
            content_type: ContentType::Json,
            body_template: None,
            headers: Vec::new(),
            username: None,
            password: SecretEdit::Keep,
            signing_secret: SecretEdit::Keep,
        }
    }

    fn raise(&self, event: QueueEvent) {
        raise_queue_event(&self.db, route_event(event)).unwrap();
    }

    async fn drain(&self) {
        drain_queue(self.db.clone()).await.unwrap();
    }

    // What the log says of a webhook, latest first.
    fn log(&self, id: WebhookId) -> Vec<(QueueEvent, DeliveryState, Option<DeliveryCause>, u32)> {
        self.service
            .deliveries(id, None, 100)
            .unwrap()
            .into_iter()
            .map(|line| (line.event, line.state, line.cause, line.attempts))
            .collect()
    }

    fn sql(&self, sql: &'static str) {
        let datastore = self.db.datastore();
        self.db
            .run_sql_blocking(async move {
                SqlRuntime::execute(datastore.write_exec(), sql, &[]).await?;
                Ok(())
            })
            .unwrap();
    }

    // The id the one queued delivery is to go out under.
    fn queued_id(&self) -> String {
        let datastore = self.db.datastore();
        self.db
            .run_sql_blocking_read(async move {
                SqlRuntime::fetch_optional(
                    datastore.read_exec(),
                    "SELECT delivery_id FROM script_event_queue",
                    &[] as &[SqlArg],
                )
                .await?
                .unwrap()
                .text("delivery_id")
            })
            .unwrap()
    }

    fn count(&self, sql: &'static str) -> i64 {
        let datastore = self.db.datastore();
        self.db
            .run_sql_blocking_read(async move {
                SqlRuntime::fetch_optional(datastore.read_exec(), sql, &[] as &[SqlArg])
                    .await?
                    .unwrap()
                    .i64("n")
            })
            .unwrap()
    }
}

// A route's change, which belongs to no job.
fn route_event(event: QueueEvent) -> RaisedEvent {
    let (egress_id, route_kind, route_name) = (7, RouteKind::WireGuard, String::from("Away"));
    let facts = match event {
        QueueEvent::RouteUp => EventFacts::jobless().route_up(RouteUpFacts {
            egress_id,
            route_kind,
            route_name,
        }),
        _ => EventFacts::jobless().route_down(RouteDownFacts {
            egress_id,
            route_kind,
            route_name,
            reason: "said \"no\"\nand left".into(),
        }),
    };
    let context = EventContext {
        about: About::Other,
        job_id: None,
        event: ScriptEventLabel::Queue(event),
        category: None,
        cwd: PathBuf::new(),
        env: BTreeMap::new(),
        facts: Default::default(),
        instances: None,
        scratch: None,
    };
    RaisedEvent::new(context, facts)
}

fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let padded = |with: u8| {
        let mut block = [with; 64];
        for (byte, key) in block.iter_mut().zip(key) {
            *byte ^= key;
        }
        block
    };
    let inner = Sha256::digest([padded(0x36).as_slice(), message].concat());
    Sha256::digest([padded(0x5c).as_slice(), &inner].concat()).to_vec()
}

fn base64(bytes: &[u8]) -> String {
    const DIGITS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let bits: String = bytes.iter().map(|byte| format!("{byte:08b}")).collect();
    let mut text: String = bits
        .as_bytes()
        .chunks(6)
        .map(|digit| {
            let digit = format!("{:0<6}", std::str::from_utf8(digit).unwrap());
            char::from(DIGITS[usize::from_str_radix(&digit, 2).unwrap()])
        })
        .collect();
    while !text.len().is_multiple_of(4) {
        text.push('=');
    }
    text
}

// The signature a receiver works out for what it got.
fn signature(key: &[u8], got: &Request) -> String {
    let signed = [
        got.header("webhook-id").unwrap().as_bytes(),
        b".",
        got.header("webhook-timestamp").unwrap().as_bytes(),
        b".",
        &got.body,
    ]
    .concat();
    format!("v1,{}", base64(&hmac_sha256(key, &signed)))
}

// Whether `id` is `msg_` and 128 bits in lowercase hex.
fn is_delivery_id(id: &str) -> bool {
    id.strip_prefix("msg_").is_some_and(|drawn| {
        drawn.len() == 32
            && drawn
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

fn refusal(error: StateError) -> (String, weaver_json::Map) {
    let StateError::Refused(refusal) = error else {
        panic!("not a refusal: {error}");
    };
    (refusal.code.as_str().to_string(), refusal.params)
}

const DELIVERED: DeliveryState = DeliveryState::Ended(DeliveryOutcome::Delivered);
const FAILED: DeliveryState = DeliveryState::Ended(DeliveryOutcome::Failed);

#[tokio::test]
async fn only_the_webhooks_of_an_event_are_sent_it() {
    let rig = Rig::new().await;
    let down = rig
        .service
        .add(rig.edit("/down", &[QueueEvent::RouteDown]))
        .unwrap();
    rig.service
        .add(rig.edit("/up", &[QueueEvent::RouteUp]))
        .unwrap();
    let off = rig
        .service
        .add(rig.edit("/off", &[QueueEvent::RouteDown]))
        .unwrap();
    rig.service.set_enabled(off, false).unwrap();
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;

    let got = rig.receiver.got("/down");
    assert_eq!(got.len(), 1);
    assert!(rig.receiver.got("/up").is_empty());
    assert!(rig.receiver.got("/off").is_empty());
    assert_eq!(got[0].method, HttpMethod::POST);
    assert!(
        got[0]
            .header("content-type")
            .unwrap()
            .starts_with("application/json")
    );
    let body = got[0].json();
    assert_eq!(body["event"], "ROUTE_DOWN");
    assert_eq!(body["route_name"], "Away");
    assert!(got[0].header("webhook-id").is_some());
    assert_eq!(body["delivery_id"].as_str(), got[0].header("webhook-id"));
    assert_eq!(
        got[0].header("webhook-timestamp"),
        Some((START / 1_000).to_string().as_str())
    );
    assert!(got[0].header("webhook-signature").is_none());
    assert_eq!(rig.log(down), [(QueueEvent::RouteDown, DELIVERED, None, 1)]);
}

#[tokio::test]
async fn a_message_is_written_and_signed_as_it_was_set_up() {
    const KEY: &[u8] = b"sixteen bytes or more";
    let rig = Rig::new().await;
    let mut edit = rig.edit("/hook/{route_name}?why={reason}", &[QueueEvent::RouteDown]);
    edit.method = Method::Put;
    edit.body_template = Some(r#"{{"text":"{route_name}: {reason}"}}"#.into());
    edit.headers = vec![
        HeaderEdit {
            name: "X-First".into(),
            value: Some("one".into()),
        },
        HeaderEdit {
            name: "X-Second".into(),
            value: Some("{route_name}".into()),
        },
    ];
    edit.username = Some("operator".into());
    edit.password = SecretEdit::Set("pass:word".into());
    edit.signing_secret = SecretEdit::Set(base64(KEY));
    rig.service.add(edit).unwrap();
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;

    let got = rig.receiver.got("/hook/Away");
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].method, HttpMethod::PUT);
    assert_eq!(got[0].target, "/hook/Away?why=said%20%22no%22%0Aand%20left");
    assert_eq!(
        got[0].json(),
        json!({"text": "Away: said \"no\"\nand left"})
    );
    assert_eq!(got[0].header("x-first"), Some("one"));
    // A header is sent as it was written: it is no template.
    assert_eq!(got[0].header("x-second"), Some("{route_name}"));
    // operator:pass:word
    assert_eq!(
        got[0].header("authorization"),
        Some("Basic b3BlcmF0b3I6cGFzczp3b3Jk")
    );
    assert_eq!(
        got[0].header("webhook-timestamp"),
        Some((START / 1_000).to_string().as_str())
    );
    assert_eq!(
        got[0].header("webhook-signature").unwrap(),
        signature(KEY, &got[0])
    );
}

// Each try is signed anew under the id of its delivery, and no two deliveries
// share an id, whichever webhook they are for.
#[tokio::test]
async fn an_id_is_one_deliverys_and_a_signature_one_trys() {
    const KEY: &[u8] = b"a key of sixteen bytes or more";
    let rig = Rig::new().await;
    rig.receiver.answers("/first", &[500]);
    for path in ["/first", "/second"] {
        let mut edit = rig.edit(path, &[QueueEvent::RouteDown, QueueEvent::RouteUp]);
        edit.signing_secret = SecretEdit::Set(format!("whsec_{}", base64(KEY)));
        rig.service.add(edit).unwrap();
    }
    rig.raise(QueueEvent::RouteDown);
    rig.raise(QueueEvent::RouteUp);
    rig.drain().await;

    let (first, second) = (rig.receiver.got("/first"), rig.receiver.got("/second"));
    assert_eq!((first.len(), second.len()), (3, 2));
    let all = || first.iter().chain(&second);
    for got in all() {
        assert_eq!(
            got.header("webhook-signature").unwrap(),
            signature(KEY, got)
        );
        assert_eq!(got.json()["delivery_id"].as_str(), got.header("webhook-id"));
    }
    assert_eq!(first[0].header("webhook-id"), first[1].header("webhook-id"));
    for name in ["webhook-timestamp", "webhook-signature"] {
        assert_ne!(first[0].header(name), first[1].header(name), "{name}");
    }
    let ids: std::collections::HashSet<_> = all().map(|got| got.header("webhook-id")).collect();
    assert_eq!(ids.len(), 4);
    assert!(ids.into_iter().flatten().all(is_delivery_id));
}

#[tokio::test]
async fn a_header_stored_without_a_value_is_left_out() {
    let rig = Rig::new().await;
    let mut edit = rig.edit("/hook", &[QueueEvent::RouteDown]);
    edit.headers = ["X-Empty", "X-Blank", "X-Full"]
        .map(|name| HeaderEdit {
            name: name.into(),
            value: Some("value".into()),
        })
        .into();
    rig.service.add(edit).unwrap();
    rig.sql("UPDATE webhook_headers SET value = '' WHERE name = 'X-Empty'");
    rig.sql("UPDATE webhook_headers SET value = ' ' WHERE name = 'X-Blank'");
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;
    let got = rig.receiver.got("/hook");
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].header("x-empty"), None);
    assert_eq!(got[0].header("x-blank"), None);
    assert_eq!(got[0].header("x-full"), Some("value"));
}

#[tokio::test]
async fn a_get_has_no_body() {
    let rig = Rig::new().await;
    let mut edit = rig.edit("/ping", &[QueueEvent::RouteUp]);
    edit.method = Method::Get;
    rig.service.add(edit).unwrap();
    rig.raise(QueueEvent::RouteUp);
    rig.drain().await;
    let got = rig.receiver.got("/ping");
    assert_eq!(got[0].method, HttpMethod::GET);
    assert!(got[0].body.is_empty());
    assert!(got[0].header("content-type").is_none());
}

#[tokio::test]
async fn a_server_error_is_tried_again_and_a_refusal_is_not() {
    let rig = Rig::new().await;
    rig.receiver.answers("/later", &[500]);
    rig.receiver.answers("/never", &[400]);
    rig.receiver.answers("/moved", &[302]);
    let of = |path| {
        rig.service
            .add(rig.edit(path, &[QueueEvent::RouteDown]))
            .unwrap()
    };
    let (later, never, moved) = (of("/later"), of("/never"), of("/moved"));
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;

    let tries = rig.receiver.got("/later");
    assert_eq!(tries.len(), 2);
    assert_eq!(tries[0].header("webhook-id"), tries[1].header("webhook-id"));
    assert_eq!(
        rig.log(later),
        [(QueueEvent::RouteDown, DELIVERED, None, 2)]
    );
    for (id, path) in [(never, "/never"), (moved, "/moved")] {
        assert_eq!(rig.receiver.got(path).len(), 1);
        assert_eq!(
            rig.log(id),
            [(
                QueueEvent::RouteDown,
                FAILED,
                Some(DeliveryCause::HttpStatus),
                1
            )]
        );
    }
}

// One that only fails is given up on in the end, keeps its own order, and
// holds up no other.
#[tokio::test]
async fn a_failing_webhook_keeps_its_order_and_delays_no_other() {
    let rig = Rig::with_gate(Some(Gate {
        waiting: Semaphore::new(0),
        go: Semaphore::new(0),
    }))
    .await;
    rig.receiver.answers("/bad", &[503; 5]);
    let both = [QueueEvent::RouteDown, QueueEvent::RouteUp];
    let bad = rig.service.add(rig.edit("/bad", &both)).unwrap();
    rig.service.add(rig.edit("/good", &both)).unwrap();
    rig.raise(QueueEvent::RouteDown);
    rig.raise(QueueEvent::RouteUp);
    // The bad one's second try is held until the good one has been sent both.
    let draining = tokio::spawn(drain_queue(rig.db.clone()));
    let gate = rig.clock.gate.as_ref().unwrap();
    gate.waiting.acquire().await.unwrap().forget();
    rig.receiver.has_got("/good", 2).await;
    assert_eq!(rig.receiver.got("/bad").len(), 1);
    gate.go.add_permits(bounds::RETRY_AFTER.len());
    draining.await.unwrap().unwrap();

    let events = |requests: &[Request]| {
        requests
            .iter()
            .map(|request| request.json()["event"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        events(&rig.receiver.got("/bad")),
        [["ROUTE_DOWN"; 5].as_slice(), &["ROUTE_UP"]].concat()
    );
    assert_eq!(
        events(&rig.receiver.got("/good")),
        ["ROUTE_DOWN", "ROUTE_UP"]
    );
    // Both of the good one's came before the bad one's second try.
    let order = rig.receiver.got.lock().unwrap().clone();
    let second_try = order
        .iter()
        .enumerate()
        .filter(|(_, request)| request.target == "/bad")
        .nth(1)
        .unwrap()
        .0;
    let last_good = order
        .iter()
        .rposition(|request| request.target == "/good")
        .unwrap();
    assert!(last_good < second_try);
    assert_eq!(
        rig.log(bad),
        [
            (QueueEvent::RouteUp, DELIVERED, None, 1),
            (
                QueueEvent::RouteDown,
                FAILED,
                Some(DeliveryCause::HttpStatus),
                bounds::MAX_ATTEMPTS
            ),
        ]
    );
}

fn outbound(rig: &Rig, open: bool) {
    rig.db
        .save_proxy_routing_policy(
            Consumer::Outbound,
            &RoutingPolicy {
                allow_direct: open,
                ..Default::default()
            },
        )
        .unwrap();
}

#[tokio::test]
async fn nothing_is_sent_while_the_route_is_closed() {
    let rig = Rig::with_gate(Some(Gate {
        waiting: Semaphore::new(0),
        go: Semaphore::new(0),
    }))
    .await;
    outbound(&rig, false);
    rig.proxies.reload().await.unwrap();
    let id = rig
        .service
        .add(rig.edit("/hook", &[QueueEvent::RouteDown]))
        .unwrap();
    rig.raise(QueueEvent::RouteDown);
    let draining = tokio::spawn(drain_queue(rig.db.clone()));
    let gate = rig.clock.gate.as_ref().unwrap();
    gate.waiting.acquire().await.unwrap().forget();
    assert_eq!(
        rig.log(id),
        [(
            QueueEvent::RouteDown,
            DeliveryState::WaitingForRoute,
            Some(DeliveryCause::NoRoute),
            0
        )]
    );
    assert!(rig.receiver.got("/hook").is_empty());

    outbound(&rig, true);
    rig.proxies.reload().await.unwrap();
    gate.go.add_permits(1);
    draining.await.unwrap().unwrap();
    assert_eq!(rig.receiver.got("/hook").len(), 1);
    assert_eq!(rig.log(id), [(QueueEvent::RouteDown, DELIVERED, None, 1)]);
}

// What the log says of a webhook on `route` as the queue first waits.
async fn held_at_its_first_wait(
    route: impl FnOnce(&Database),
) -> Vec<(QueueEvent, DeliveryState, Option<DeliveryCause>, u32)> {
    let rig = Rig::with_gate(Some(Gate {
        waiting: Semaphore::new(0),
        go: Semaphore::new(0),
    }))
    .await;
    route(&rig.db);
    rig.proxies.reload().await.unwrap();
    let id = rig
        .service
        .add(rig.edit("/hook", &[QueueEvent::RouteDown]))
        .unwrap();
    rig.raise(QueueEvent::RouteDown);
    let draining = tokio::spawn(drain_queue(rig.db.clone()));
    let gate = rig.clock.gate.as_ref().unwrap();
    gate.waiting.acquire().await.unwrap().forget();
    let log = rig.log(id);
    rig.service.remove(id).unwrap();
    gate.go.add_permits(1);
    draining.await.unwrap().unwrap();
    assert!(rig.receiver.got("/hook").is_empty());
    rig.proxies.stop_all().await;
    log
}

// The port of a socket a test holds bound and never listens on: a connection
// to it is refused, and nothing else can take it.
async fn refusing_port() -> (u16, tokio::net::TcpSocket) {
    let held = tokio::net::TcpSocket::new_v4().unwrap();
    held.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let port = held.local_addr().unwrap().port();
    (port, held)
}

#[tokio::test]
async fn a_receiver_that_refuses_uses_its_tries_up() {
    let rig = Rig::new().await;
    let (port, _held) = refusing_port().await;
    let id = rig
        .service
        .add(WebhookEdit {
            address: format!("http://127.0.0.1:{port}/"),
            ..rig.edit("/", &[QueueEvent::RouteDown])
        })
        .unwrap();
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;
    assert_eq!(
        rig.log(id),
        [(
            QueueEvent::RouteDown,
            FAILED,
            Some(DeliveryCause::Connection),
            bounds::MAX_ATTEMPTS
        )]
    );
    // Each try was put off by what its number gives.
    let waited: std::time::Duration = bounds::RETRY_AFTER.iter().sum();
    assert_eq!(
        *rig.clock.now.lock().unwrap() - START,
        i64::try_from(waited.as_millis()).unwrap()
    );
}

// The route is open, and says it finds no way to the receiver.
#[tokio::test]
async fn a_receiver_its_open_route_cannot_reach_uses_a_try() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let proxy = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            // A greeting of one method, then a CONNECT to an IPv4 address.
            let mut greeting = [0; 3];
            stream.read_exact(&mut greeting).await.unwrap();
            stream.write_all(&[5, 0]).await.unwrap();
            let mut connect = [0; 10];
            stream.read_exact(&mut connect).await.unwrap();
            // Host unreachable.
            stream
                .write_all(&[5, 4, 0, 1, 0, 0, 0, 0, 0, 0])
                .await
                .unwrap();
        }
    });
    let log = held_at_its_first_wait(|db| {
        save_only_through(db, Consumer::Outbound, ProxyKind::Socks5, port)
    })
    .await;
    assert_eq!(
        log,
        [(
            QueueEvent::RouteDown,
            DeliveryState::Retrying,
            Some(DeliveryCause::Connection),
            1
        )]
    );
    proxy.abort();
}

// The route's proxy is down: the delivery waits, and no try is used.
#[tokio::test]
async fn nothing_is_tried_while_the_routes_proxy_is_down() {
    let (port, _held) = refusing_port().await;
    let log = held_at_its_first_wait(|db| {
        save_only_through(db, Consumer::Outbound, ProxyKind::Socks5, port)
    })
    .await;
    assert_eq!(
        log,
        [(
            QueueEvent::RouteDown,
            DeliveryState::WaitingForRoute,
            Some(DeliveryCause::NoRoute),
            0
        )]
    );
}

#[tokio::test]
async fn what_waited_too_long_for_its_route_is_given_up_on() {
    let rig = Rig::new().await;
    let id = rig
        .service
        .add(rig.edit("/hook", &[QueueEvent::RouteDown]))
        .unwrap();
    rig.raise(QueueEvent::RouteDown);
    *rig.clock.now.lock().unwrap() += i64::try_from(bounds::MAX_OWED_FOR.as_millis()).unwrap() + 1;
    rig.drain().await;
    assert!(rig.receiver.got("/hook").is_empty());
    assert_eq!(
        rig.log(id),
        [(
            QueueEvent::RouteDown,
            FAILED,
            Some(DeliveryCause::Expired),
            0
        )]
    );
}

// What was under way as Weaver stopped is sent after the next start, under
// the id it had.
#[tokio::test]
async fn a_restart_sends_what_was_owed_once() {
    let mut rig = Rig::new().await;
    let id = rig
        .service
        .add(rig.edit("/hook", &[QueueEvent::RouteDown]))
        .unwrap();
    rig.raise(QueueEvent::RouteDown);
    let owed = rig.queued_id();
    rig.sql("UPDATE script_event_queue SET state = 'started'");
    let started = Arc::new(WebhookService::start(rig.db.clone(), rig.proxies.clone()).unwrap());
    rig.service = started;
    rig.db.recover_script_events().unwrap();
    rig.drain().await;
    let got = rig.receiver.got("/hook");
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].header("webhook-id"), Some(owed.as_str()));
    assert_eq!(rig.log(id), [(QueueEvent::RouteDown, DELIVERED, None, 1)]);
    rig.db.recover_script_events().unwrap();
    rig.drain().await;
    assert_eq!(rig.receiver.got("/hook").len(), 1);
}

// Turned off it is owed nothing any more, and removed it leaves nothing.
#[tokio::test]
async fn a_webhook_turned_off_or_removed_is_owed_nothing() {
    let rig = Rig::new().await;
    let id = rig
        .service
        .add(rig.edit("/hook", &[QueueEvent::RouteDown]))
        .unwrap();
    rig.raise(QueueEvent::RouteDown);
    rig.service.set_enabled(id, false).unwrap();
    rig.service.set_enabled(id, true).unwrap();
    rig.drain().await;
    assert!(rig.receiver.got("/hook").is_empty());
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;
    rig.raise(QueueEvent::RouteDown);
    assert_eq!(rig.log(id).len(), 2);
    rig.service.remove(id).unwrap();
    rig.drain().await;
    assert_eq!(rig.receiver.got("/hook").len(), 1);
    assert!(rig.log(id).is_empty());
    let left = "SELECT (SELECT COUNT(*) FROM webhook_events) + (SELECT COUNT(*) FROM webhook_headers) + (SELECT COUNT(*) FROM script_event_queue) + (SELECT COUNT(*) FROM script_outputs) AS n";
    assert_eq!(rig.count(left), 0);
    assert_eq!(
        refusal(rig.service.remove(id).unwrap_err()).0,
        "WEBHOOK_NOT_FOUND"
    );
    // Its id is given to no other.
    let next = rig
        .service
        .add(rig.edit("/next", &[QueueEvent::RouteDown]))
        .unwrap();
    assert!(next.0 > id.0);
}

#[tokio::test]
async fn an_event_no_webhook_wants_writes_nothing() {
    let rig = Rig::new().await;
    rig.service
        .add(rig.edit("/hook", &[QueueEvent::RouteDown]))
        .unwrap();
    for trigger in [
        "CREATE TRIGGER t1 BEFORE INSERT ON script_event_queue BEGIN SELECT RAISE(ABORT, 'written'); END",
        "CREATE TRIGGER t2 BEFORE UPDATE ON script_event_queue BEGIN SELECT RAISE(ABORT, 'written'); END",
        "CREATE TRIGGER t3 BEFORE INSERT ON script_outputs BEGIN SELECT RAISE(ABORT, 'written'); END",
        "CREATE TRIGGER t4 BEFORE UPDATE ON script_output_state BEGIN SELECT RAISE(ABORT, 'written'); END",
        "CREATE TRIGGER t5 BEFORE UPDATE ON webhooks BEGIN SELECT RAISE(ABORT, 'written'); END",
    ] {
        rig.sql(trigger);
    }
    rig.raise(QueueEvent::RouteUp);
    rig.drain().await;
    assert!(rig.receiver.got("/hook").is_empty());
}

// Everything the process logs, as it would be written.
struct Lines(Arc<Mutex<String>>);

impl tracing::Subscriber for Lines {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, attributes: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        attributes.record(&mut Written(&mut self.0.lock().unwrap()));
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, values: &tracing::span::Record<'_>) {
        values.record(&mut Written(&mut self.0.lock().unwrap()));
    }
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut Written(&mut self.0.lock().unwrap()));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

struct Written<'a>(&'a mut String);

impl tracing::field::Visit for Written<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!("{field}={value:?}\n"));
    }
}

fn logged() -> Arc<Mutex<String>> {
    static LINES: OnceLock<Arc<Mutex<String>>> = OnceLock::new();
    LINES
        .get_or_init(|| {
            let lines = Arc::new(Mutex::new(String::new()));
            tracing::subscriber::set_global_default(Lines(lines.clone())).unwrap();
            lines
        })
        .clone()
}

#[tokio::test]
async fn a_secret_is_in_no_log_and_stored_only_sealed() {
    const SECRET: &str = "fixture-secret-value";
    const SIGNING: &str = "fixturesecretvaluefixturesecret0";
    let lines = logged();
    let rig = Rig::new().await;
    rig.receiver.answers(&format!("/{SECRET}"), &[400]);
    let secrets = |mut edit: WebhookEdit| {
        edit.name = "alerts".into();
        edit.headers = vec![HeaderEdit {
            name: "X-Key".into(),
            value: Some(SECRET.into()),
        }];
        edit.username = Some("operator".into());
        edit.password = SecretEdit::Set(SECRET.into());
        edit.signing_secret = SecretEdit::Set(SIGNING.into());
        edit
    };
    let failing = rig
        .service
        .add(secrets(
            rig.edit(&format!("/{SECRET}"), &[QueueEvent::RouteDown]),
        ))
        .unwrap();
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;
    assert_eq!(rig.log(failing)[0].1, FAILED);
    // Nothing listens where this one goes.
    let mut unreachable = rig.edit("", &[QueueEvent::RouteUp]);
    unreachable.address = format!("http://127.0.0.1:1/{SECRET}");
    let unreachable = rig.service.add(secrets(unreachable)).unwrap();
    let tried = rig
        .service
        .test(unreachable, QueueEvent::RouteUp)
        .await
        .unwrap();
    assert!(tried.cause.is_some());

    let lines = lines.lock().unwrap().clone();
    assert!(lines.contains("a webhook was not delivered"));
    assert!(lines.contains(&rig.base));
    assert!(!lines.contains(SECRET) && !lines.contains(SIGNING));

    for sql in [
        "SELECT COUNT(*) AS n FROM webhooks WHERE instr(address || destination || password, 'fixture-secret') > 0 OR instr(signing_secret, 'fixturesecret') > 0",
        "SELECT COUNT(*) AS n FROM webhook_headers WHERE instr(value, 'fixture-secret') > 0",
        "SELECT COUNT(*) AS n FROM script_outputs WHERE instr(id || script || cause || result_json, 'fixture-secret') > 0",
    ] {
        assert_eq!(rig.count(sql), 0, "{sql}");
    }
    let identities = webhook_identities(&rig.db).unwrap();
    assert_eq!(identities[0].destination, rig.base);
    assert!(!format!("{identities:?}").contains(SECRET));
    assert!(!format!("{:?}", rig.service.list(None, 10).unwrap()).contains(SECRET));
}

// A linked secret's value goes where its link stands, escaped as that place
// is and never read as a template, and is told nowhere else.
#[tokio::test]
async fn a_linked_secret_is_sent_and_told_nowhere() {
    const VALUE: &str = r#"tok/{event} "l1nkedvalue"&"#;
    const IN_URL: &str = "tok%2F%7Bevent%7D%20%22l1nkedvalue%22%26";
    const KEY: &[u8] = b"l1nkedvalue of a signature";
    let lines = logged();
    let rig = Rig::new().await;
    let token = rig.db.create_secret("Chat token", VALUE).unwrap().id;
    let signing = rig.db.create_secret("Signing", &base64(KEY)).unwrap().id;
    let mut edit = rig.edit(
        "/hook/{secret:chat TOKEN}?k={secret:Chat token}",
        &[QueueEvent::RouteDown],
    );
    edit.body_template = Some(r#"{{"k":"{secret:Chat token}","r":"{route_name}"}}"#.into());
    edit.headers = vec![HeaderEdit {
        name: "X-Key".into(),
        value: Some("Bearer {secret:Chat token}".into()),
    }];
    edit.username = Some("operator".into());
    edit.password = SecretEdit::Link(SecretId::new(&token));
    edit.signing_secret = SecretEdit::Link(SecretId::new(&signing));
    let id = rig.service.add(edit).unwrap();
    let path = format!("/hook/{IN_URL}");
    let sent = |count: usize| {
        let got = rig.receiver.got(&path);
        assert_eq!(got.len(), count);
        let got = &got[count - 1];
        assert_eq!(got.target, format!("{path}?k={IN_URL}"));
        assert_eq!(got.json(), json!({ "k": VALUE, "r": "Away" }));
        assert_eq!(got.header("x-key"), Some(&*format!("Bearer {VALUE}")));
        let basic = base64(format!("operator:{VALUE}").as_bytes());
        assert_eq!(
            got.header("authorization"),
            Some(&*format!("Basic {basic}"))
        );
        assert_eq!(got.header("webhook-signature"), Some(&*signature(KEY, got)));
    };
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;
    sent(1);

    // It goes by the secret and not by its name.
    let renamed = rig.db.update_secret(&token, Some("Renamed"), None);
    assert_eq!(renamed.unwrap().name, "Renamed");
    rig.receiver.answers(&path, &[400]);
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;
    sent(2);
    let tried = rig.service.test(id, QueueEvent::RouteDown).await.unwrap();
    assert_eq!(tried.cause, None);
    assert_eq!(rig.receiver.got(&path).len(), 3);
    assert_eq!(rig.log(id)[0].1, FAILED);
    assert_eq!(rig.log(id)[1].1, DELIVERED);

    // One given a value its place does not take is not sent.
    for (secret, value, cause) in [
        (&signing, "c2hvcnQ", DeliveryCause::SecretUnusable),
        (&token, "l1nkedvalue\nX-B: b", DeliveryCause::SecretUnusable),
    ] {
        let kept = rig.db.secret_values(&[SecretId::new(secret)]).unwrap();
        rig.db.update_secret(secret, None, Some(value)).unwrap();
        rig.raise(QueueEvent::RouteDown);
        rig.drain().await;
        let last = rig.log(id)[0];
        assert_eq!((last.1, last.2), (FAILED, Some(cause)));
        let kept = kept.open(&SecretId::new(secret)).unwrap();
        rig.db.update_secret(secret, None, Some(kept)).unwrap();
    }
    // Nor one that does not open.
    rig.sql("UPDATE secrets SET value = 'enc:v1:AAAA'");
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;
    let last = rig.log(id)[0];
    assert_eq!(
        (last.1, last.2),
        (FAILED, Some(DeliveryCause::SecretUnreadable))
    );
    assert_eq!(rig.receiver.got(&path).len(), 3);

    let lines = lines.lock().unwrap().clone();
    assert!(lines.contains(&rig.base));
    let told = format!(
        "{lines} {:?} {:?} {:?}",
        rig.service.webhook(id).unwrap(),
        rig.service.deliveries(id, None, 100).unwrap(),
        webhook_identities(&rig.db).unwrap()
    );
    assert!(!told.contains("l1nkedvalue") && !told.contains(&base64(KEY)));
    for sql in [
        "SELECT COUNT(*) AS n FROM webhooks WHERE instr(address || destination || COALESCE(body_template, ''), 'l1nkedvalue') > 0",
        "SELECT COUNT(*) AS n FROM script_outputs WHERE instr(id || script || cause || result_json, 'l1nkedvalue') > 0",
    ] {
        assert_eq!(rig.count(sql), 0, "{sql}");
    }
}

// An edit that moves a webhook was prepared while it linked nothing. Once
// another links a secret in it, the move would send that secret elsewhere:
// the edit is not saved as what it was judged to be.
#[tokio::test]
async fn an_edit_is_judged_over_the_webhook_it_is_saved_on() {
    let rig = Rig::new().await;
    let token = rig.db.create_secret("Token", "l1nkedvalue").unwrap().id;
    let plain = rig.edit("/hook", &[QueueEvent::RouteDown]);
    let id = rig.service.add(plain.clone()).unwrap();
    let mut elsewhere = plain.clone();
    elsewhere.address = "https://elsewhere.example.org/hook".into();

    let prepared = rig.service.prepare(Some(id), elsewhere).unwrap();
    assert!(!prepared.needs_fresh_admin());
    let mut linking = plain;
    linking.username = Some("operator".into());
    linking.password = SecretEdit::Link(SecretId::new(&token));
    rig.service.update(id, linking).unwrap();
    let before = rig.service.webhook(id).unwrap().unwrap();

    let Saved::NeedsFreshAdmin(judged) = rig.service.save(prepared).unwrap() else {
        panic!("a linked secret was sent elsewhere");
    };
    assert!(judged.needs_fresh_admin());
    let kept = rig.service.webhook(id).unwrap().unwrap();
    assert_eq!(kept.destination, before.destination);

    // With the check it asks for, it is saved.
    assert!(matches!(rig.service.save(*judged).unwrap(), Saved::Saved(saved) if saved == id));
    let moved = rig.service.webhook(id).unwrap().unwrap();
    assert_ne!(moved.destination, before.destination);
}

#[tokio::test]
async fn an_edit_keeps_replaces_and_clears_what_is_not_shown() {
    let rig = Rig::new().await;
    let header = |name: &str, value: Option<&str>| HeaderEdit {
        name: name.into(),
        value: value.map(Into::into),
    };
    let mut first = rig.edit("/hook", &[QueueEvent::RouteDown]);
    first.headers = vec![header("X-A", Some("a")), header("X-B", Some("b"))];
    first.password = SecretEdit::Set("word".into());
    first.signing_secret = SecretEdit::Set(base64(b"sixteen bytes or more"));
    let id = rig.service.add(first).unwrap();

    let mut kept = rig.edit("/other", &[QueueEvent::RouteUp]);
    kept.headers = vec![header("x-b", None), header("X-C", Some("c"))];
    kept.signing_secret = SecretEdit::Clear;
    rig.service.update(id, kept).unwrap();
    let stored = rig.service.webhook(id).unwrap().unwrap();
    assert_eq!(
        stored.address,
        StoredSecret::Open(format!("{}/other", rig.base))
    );
    assert_eq!(stored.events, [QueueEvent::RouteUp]);
    assert_eq!(
        stored
            .headers
            .iter()
            .map(|header| (header.name.as_str(), header.value.clone()))
            .collect::<Vec<_>>(),
        [
            ("x-b", StoredSecret::Open("b".into())),
            ("X-C", StoredSecret::Open("c".into())),
        ]
    );
    let typed = Credential::Typed;
    assert_eq!(stored.password, typed(StoredSecret::Open("word".into())));
    assert_eq!(stored.signing_secret, typed(StoredSecret::None));

    for missing in [
        header("X-A", None),
        header("x-b", Some("")),
        header("x-b", Some(" \t")),
    ] {
        let mut edit = rig.edit("/other", &[QueueEvent::RouteUp]);
        edit.headers = vec![missing];
        let (code, params) = refusal(rig.service.update(id, edit).unwrap_err());
        assert_eq!(code, "WEBHOOK_HEADER_INVALID");
        assert_eq!(params["index"], json!(0));
        assert_eq!(params["reason"], json!(HeaderReason::ValueMissing.as_str()));
    }
}

#[tokio::test]
async fn what_cannot_be_saved_is_refused_by_its_code() {
    let rig = Rig::new().await;
    let refused = |change: &dyn Fn(&mut WebhookEdit)| {
        let mut edit = rig.edit("/hook", &[QueueEvent::RouteDown]);
        change(&mut edit);
        refusal(rig.service.add(edit).unwrap_err())
    };
    let code = |change: &dyn Fn(&mut WebhookEdit)| refused(change).0;
    assert_eq!(
        code(&|edit| edit.name = "  ".into()),
        "WEBHOOK_NAME_REQUIRED"
    );
    assert_eq!(
        code(&|edit| edit.name = "n".repeat(bounds::MAX_NAME_CHARS + 1)),
        "WEBHOOK_NAME_LENGTH"
    );
    assert_eq!(code(&|edit| edit.events.clear()), "WEBHOOK_NO_EVENTS");
    assert_eq!(
        code(&|edit| edit.events = vec![QueueEvent::NzbNamed]),
        "WEBHOOK_EVENT_NOT_OFFERED"
    );
    assert_eq!(
        code(&|edit| edit.route = WebhookRoute::RssFeed(9)),
        "WEBHOOK_ROUTE_UNKNOWN"
    );
    for address in [
        "ftp://host/x",
        "nowhere",
        "http://",
        "http://{route_name}/x",
    ] {
        assert_eq!(
            code(&|edit| edit.address = address.into()),
            "WEBHOOK_ADDRESS_INVALID",
            "{address}"
        );
    }
    let (template, params) = refused(&|edit| edit.body_template = Some("say {nothing}".into()));
    assert_eq!(template, "WEBHOOK_TEMPLATE_INVALID");
    assert_eq!(params["field"], json!("BODY"));
    assert_eq!(params["code"], json!("UNKNOWN_NAME"));
    assert_eq!(params["offset"], json!(4));
    assert_eq!(params["name"], json!("nothing"));
    let long = refused(&|edit| {
        edit.address = format!("http://host/{}", "a".repeat(bounds::MAX_ADDRESS_BYTES))
    });
    assert_eq!(long.0, "WEBHOOK_TEMPLATE_INVALID");
    assert_eq!(long.1["code"], json!("TOO_LONG"));
    for (name, value, reason) in [
        ("Content-Length", "1", HeaderReason::SetBySender),
        ("Webhook-Id", "1", HeaderReason::SetBySender),
        ("webhook-timestamp", "1", HeaderReason::SetBySender),
        ("WEBHOOK-SIGNATURE", "1", HeaderReason::SetBySender),
        ("X-Key", "", HeaderReason::ValueMissing),
        ("X-Key", " \t", HeaderReason::ValueMissing),
    ] {
        let (code, params) = refused(&|edit| {
            edit.headers = vec![HeaderEdit {
                name: name.into(),
                value: Some(value.into()),
            }]
        });
        assert_eq!(code, "WEBHOOK_HEADER_INVALID");
        assert_eq!(params["reason"], json!(reason.as_str()), "{name}");
    }
    assert_eq!(
        code(&|edit| edit.username = Some("a:b".into())),
        "WEBHOOK_USERNAME_INVALID"
    );
    let (length, params) = refused(&|edit| {
        edit.password = SecretEdit::Set("p".repeat(bounds::MAX_PASSWORD_BYTES + 1))
    });
    assert_eq!(length, "WEBHOOK_BASIC_LENGTH");
    assert_eq!(params["field"], json!(BasicField::Password.as_str()));
    for (secret, refused) in [
        // Five bytes once decoded.
        ("c2hvcnQ", "WEBHOOK_SECRET_LENGTH"),
        ("whsec_c2hvcnQ=", "WEBHOOK_SECRET_LENGTH"),
        ("sixteen bytes or more", "WEBHOOK_SECRET_NOT_BASE64"),
        ("whsec_this is not base64", "WEBHOOK_SECRET_NOT_BASE64"),
    ] {
        assert_eq!(
            code(&|edit| edit.signing_secret = SecretEdit::Set(secret.into())),
            refused
        );
    }
    assert!(rig.service.names().unwrap().is_empty());

    for number in 0..bounds::MAX_WEBHOOKS {
        rig.service
            .add(rig.edit(&format!("/{number}"), &[QueueEvent::RouteDown]))
            .unwrap();
    }
    assert_eq!(code(&|_| {}), "WEBHOOK_LIMIT_REACHED");
    // Pages follow each other and end.
    let first = rig.service.list(None, 60).unwrap();
    let last = rig.service.list(Some(first[59].id.0), 60).unwrap();
    assert_eq!((first.len(), last.len()), (60, 40));
    assert_eq!(last[39].name, "to /99");
}

#[tokio::test]
async fn a_feed_whose_route_a_webhook_takes_stays() {
    let rig = Rig::new().await;
    rig.db
        .insert_rss_feed(&RssFeedRow {
            scripts: Vec::new(),
            id: 1,
            name: "Releases".into(),
            url: "https://feed.invalid/rss".into(),
            enabled: false,
            poll_interval_secs: 900,
            username: None,
            password: None,
            default_category: None,
            default_metadata: Vec::new(),
            etag: None,
            last_modified: None,
            last_polled_at: None,
            last_success_at: None,
            last_error: None,
            last_fault: None,
            consecutive_failures: 0,
        })
        .unwrap();
    assert!(
        rig.service
            .routes()
            .unwrap()
            .iter()
            .any(|choice| choice.route == WebhookRoute::RssFeed(1)
                && choice.feed_name.as_deref() == Some("Releases"))
    );
    rig.proxies.reload().await.unwrap();
    let mut edit = rig.edit("/hook", &[QueueEvent::RouteDown]);
    edit.route = WebhookRoute::RssFeed(1);
    let id = rig.service.add(edit).unwrap();
    let (code, params) = refusal(rig.db.delete_rss_feed(1).unwrap_err());
    assert_eq!(code, "FEED_ROUTE_IN_USE");
    assert_eq!(params["webhook"], json!("to /hook"));
    assert!(rig.db.get_rss_feed(1).unwrap().is_some());
    rig.raise(QueueEvent::RouteDown);
    rig.drain().await;
    assert_eq!(rig.receiver.got("/hook").len(), 1);

    rig.service
        .update(id, rig.edit("/hook", &[QueueEvent::RouteDown]))
        .unwrap();
    assert!(rig.db.delete_rss_feed(1).unwrap());
}

#[tokio::test]
async fn a_preview_and_a_test_use_the_same_sample() {
    let rig = Rig::new().await;
    rig.receiver.answers("/hook", &[200, 401]);
    let template = r#"{{"name":"{name}","files":{files|json_list}}}"#;
    let mut edit = rig.edit("/hook", &[QueueEvent::JobFinished]);
    edit.enabled = false;
    edit.body_template = Some(template.into());
    let id = rig.service.add(edit).unwrap();
    let preview = |template: &str| Preview {
        field: TemplateField::Body,
        template: template.into(),
        content_type: ContentType::Json,
        events: vec![QueueEvent::JobFinished],
        sample: QueueEvent::JobFinished,
    };
    let shown = rig.service.preview(&preview(template)).unwrap().unwrap();
    let sent = rig.service.test(id, QueueEvent::JobFinished).await.unwrap();
    assert_eq!((sent.cause, sent.status_code), (None, Some(200)));
    assert_eq!(rig.receiver.got("/hook")[0].body, shown.as_bytes());
    let refused = rig.service.test(id, QueueEvent::JobFinished).await.unwrap();
    assert_eq!(
        (refused.cause, refused.status_code),
        (Some(DeliveryCause::HttpStatus), Some(401))
    );
    assert!(rig.log(id).is_empty());
    // Each test is a message of its own.
    let got = rig.receiver.got("/hook");
    let ids = [0, 1].map(|test: usize| got[test].header("webhook-id").unwrap());
    assert!(ids.into_iter().all(is_delivery_id));
    assert_ne!(ids[0], ids[1]);
    let shown = rig.service.preview(&preview("{delivery_id}")).unwrap();
    assert!(is_delivery_id(&shown.unwrap()));

    let problem = rig.service.preview(&preview("{name")).unwrap().unwrap_err();
    assert_eq!(problem.code, TemplateProblemCode::UnmatchedOpen);
    assert_eq!(problem.offset, Some(0));
    // Every event has a sample.
    for event in WebhookService::<Database>::events() {
        let shown = rig
            .service
            .preview(&Preview {
                events: vec![event],
                sample: event,
                ..preview("{{\"event\":\"{event}\"}}")
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            weaver_json::from_str::<Value>(&shown).unwrap()["event"],
            event.as_str()
        );
    }
    assert_eq!(
        refusal(
            rig.service
                .test(id, QueueEvent::NzbNamed)
                .await
                .unwrap_err()
        )
        .0,
        WebhookRefusal::EventNotOffered(QueueEvent::NzbNamed)
            .code()
            .as_str()
    );
}
