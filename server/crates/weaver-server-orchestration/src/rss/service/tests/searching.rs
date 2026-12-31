// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// When a source is asked for the torrents held here, and what of it is
// told, on the service's own clock and against a source of this process.

use std::collections::{BTreeMap, HashMap};

use axum::body::to_bytes;
use axum::extract::{Query, Request};
use axum::middleware::{self, Next};
use axum::response::Redirect;
use tokio::sync::{broadcast, watch};
use tracing::field::{Field, Visit};
use tracing::{Event, Metadata, Subscriber, span};
use weaver_server_composition::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};
use weaver_server_secrets::{PostProcessingSecretsQueries, SecretId};

use super::*;
use crate::SchedulerError;
use crate::ingest::TorrentFetchError;
use crate::jobs::JobId;
use crate::jobs::class::{
    CrossSeedAnswer, CrossSeedAsker, CrossSeedCame, FinishedTorrent, JobClass,
};
use crate::jobs::handle::QueueAction;
use crate::jobs::model::Protocol;
use crate::proxies::ProxiesPersistenceQueries;
use crate::proxies::{Consumer, ProxyKind, ProxyRuntime, RoutingPolicy};
use crate::rss::persistence::guid_hash;
use crate::rss::searching::{
    MAX_FETCHES, MAX_SNOOZE_SECS, SEARCH_AGAIN_SECS, SEARCH_SPACING_SECS, SEARCHED_FOR_SECS,
    SNOOZE_SECS, SWEEP_EVERY_SECS, SWEEP_SEARCHEES, SearchNow, SearchSourceFault, Step, TEST_WORDS,
    Turn,
};
use crate::settings::model::{CrossSeeding, CrossSeedingRefusal, SearchSources, SearchingRefusal};
use crate::torrents::cross_seed::Reached;
use crate::torrents::model::{CrossSeedOrigin, CrossSeedSourceKind};
use crate::torrents::search_sources::{
    AddedSource, AskedSource, CrossSeedSearchSources, EditedSource, LastFault, SearchFault,
    SearchHeader, SearchMethod, SearchSourceEdit, SearchSourceState, Searchee, SecretEdit,
};
use crate::torrents::snatches::{
    CrossSeedSnatches, Snatch, SnatchDecision, SnatchKey, SnatchState,
};
use crate::torrents::title_key::title_args;

const SIZE: u64 = 100_000;
const KEY: &str = "s0urcesecret";
const PASSKEY: &str = "5ecre7pa55key";
const NAME: &str = "Unsaid Name";
// Torrents that take new ones and find nothing alike in any, and those whose
// download ends.
struct Torrents {
    askers: StdMutex<Vec<CrossSeedAsker>>,
    ended: broadcast::Sender<FinishedTorrent>,
    // How often the ended were listened for.
    heard: watch::Sender<usize>,
    taking: watch::Sender<bool>,
}

impl Torrents {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            askers: StdMutex::default(),
            ended: broadcast::channel(16).0,
            heard: watch::Sender::new(0),
            taking: watch::Sender::new(true),
        })
    }
}

#[async_trait::async_trait]
impl JobClass for Torrents {
    fn protocol(&self) -> Protocol {
        Protocol::Torrent
    }

    async fn act(
        &self,
        actions: Vec<(JobId, QueueAction)>,
    ) -> BTreeMap<JobId, Result<(), SchedulerError>> {
        actions.into_iter().map(|(id, _)| (id, Ok(()))).collect()
    }

    fn intake(&self) -> Option<&dyn ClassIntake> {
        Some(self)
    }
}

#[async_trait::async_trait]
impl ClassIntake for Torrents {
    fn takes_new(&self) -> Result<(), AddRefusal> {
        Ok(())
    }

    async fn add(&self, _: Submission) -> Result<JobId, AddRefusal> {
        unreachable!("a result is only ever a cross-seed")
    }

    async fn fetch(
        &self,
        _: &ProxyRuntime,
        _: &reqwest::Url,
        _: Option<&str>,
    ) -> Result<Result<Vec<u8>, TorrentFetchError>, AddRefusal> {
        unreachable!("only an announced release is fetched by the class")
    }

    async fn cross_seed(
        &self,
        _: Vec<u8>,
        asker: CrossSeedAsker,
        reached: Reached,
    ) -> Result<CrossSeedAnswer, AddRefusal> {
        self.askers.lock().unwrap().push(asker);
        Ok(CrossSeedAnswer {
            hashes: None,
            came: CrossSeedCame::Refused(SnatchDecision::NothingAlike),
            source: None,
            reached,
        })
    }

    fn taking(&self) -> Option<watch::Receiver<bool>> {
        Some(self.taking.subscribe())
    }

    fn finished(&self) -> Option<broadcast::Receiver<FinishedTorrent>> {
        let receiver = self.ended.subscribe();
        self.heard.send_modify(|heard| *heard += 1);
        Some(receiver)
    }
}

pub(super) fn execute(db: &Database, sql: &str, args: Vec<SqlArg>) {
    let (datastore, sql) = (db.datastore(), sql.to_owned());
    db.run_sql_blocking(
        async move { SqlRuntime::execute(datastore.write_exec(), &sql, &args).await },
    )
    .unwrap();
}

fn read(db: &Database, sql: &str) -> Vec<SqlRow> {
    let (datastore, sql) = (db.datastore(), sql.to_owned());
    db.run_sql_blocking_read(async move {
        SqlRuntime::fetch_all(datastore.read_exec(), &sql, &[]).await
    })
    .unwrap()
}

fn count(db: &Database, table: &str) -> i64 {
    read(db, &format!("SELECT COUNT(*) AS n FROM {table}"))[0]
        .i64("n")
        .unwrap()
}

// A request to a source, as it came.
struct Asked {
    method: axum::http::Method,
    query: String,
    headers: axum::http::HeaderMap,
    body: Vec<u8>,
}

impl Asked {
    // What it searches for, by its URL.
    fn words(&self) -> String {
        let uri = format!("/?{}", self.query).parse().unwrap();
        let Query(mut said) = Query::<HashMap<String, String>>::try_from_uri(&uri).unwrap();
        said.remove("q").unwrap()
    }
}

// The request `searched`'s source is asked with unless a test says another.
fn template(base: &str) -> String {
    format!("{base}/api?t=x&q={{query}}&k={{key}}")
}

fn edit(url: String) -> SearchSourceEdit {
    SearchSourceEdit {
        name: "A source".to_owned(),
        enabled: true,
        method: SearchMethod::Get,
        url,
        headers: vec![],
        body: None,
        secret: SecretEdit::Set(KEY.to_owned()),
        needs_secret: true,
        linked: Vec::new(),
    }
}

struct Answer {
    status: StatusCode,
    retry_after: Option<String>,
    body: Vec<u8>,
}

impl Answer {
    fn ok(body: impl Into<Vec<u8>>) -> Self {
        Self {
            status: StatusCode::OK,
            retry_after: None,
            body: body.into(),
        }
    }

    fn status(status: StatusCode) -> Self {
        Self {
            status,
            ..Self::ok("")
        }
    }

    fn give(&self) -> Response {
        let mut response = (self.status, self.body.clone()).into_response();
        if let Some(after) = &self.retry_after {
            let after = HeaderValue::from_str(after).unwrap();
            response.headers_mut().insert(header::RETRY_AFTER, after);
        }
        response
    }
}

// What the source answers, and what it was asked.
struct Served {
    search: StdMutex<Answer>,
    torrent: StdMutex<Answer>,
    asked: StdMutex<Vec<Asked>>,
    searches: watch::Sender<usize>,
    fetched: AtomicUsize,
    // The headers each .torrent was asked for with.
    fetched_with: StdMutex<Vec<axum::http::HeaderMap>>,
    // The path and query of each.
    fetched_at: StdMutex<Vec<String>>,
    // Where a request to its address goes on to, by name.
    sent_on: StdMutex<Option<String>>,
    // Where the .torrent of each path is said to be instead.
    moved: StdMutex<HashMap<String, String>>,
}

impl Served {
    async fn api(&self, asked: Request) -> Response {
        let (parts, body) = asked.into_parts();
        let body = to_bytes(body, 64 * 1024).await.unwrap().to_vec();
        self.asked.lock().unwrap().push(Asked {
            method: parts.method,
            query: parts.uri.query().unwrap_or_default().to_owned(),
            headers: parts.headers,
            body,
        });
        let answer = self.search.lock().unwrap().give();
        self.searches.send_modify(|searches| *searches += 1);
        answer
    }

    fn set_search(&self, answer: Answer) {
        *self.search.lock().unwrap() = answer;
    }

    fn searches(&self) -> usize {
        *self.searches.borrow()
    }

    fn fetched(&self) -> usize {
        self.fetched.load(Ordering::SeqCst)
    }

    // Every request there was.
    fn requests(&self) -> usize {
        self.asked.lock().unwrap().len() + self.fetched()
    }

    async fn searched(&self, times: usize) {
        let mut searches = self.searches.subscribe();
        searches.wait_for(|made| *made >= times).await.unwrap();
    }
}

fn results(items: &str) -> Vec<u8> {
    format!(
        r#"<?xml version="1.0"?><rss version="2.0" xmlns:x="urn:x"><channel>{items}</channel></rss>"#
    )
    .into_bytes()
}

struct Searched {
    temp: TempDir,
    db: Database,
    service: RssService,
    torrents: Arc<Torrents>,
    served: Arc<Served>,
    base: String,
}

impl Searched {
    // One source, searches on and routed, and no torrent.
    async fn new() -> Self {
        let served = Arc::new(Served {
            search: StdMutex::new(Answer::ok(results(""))),
            torrent: StdMutex::new(Answer::ok("d4:infodee")),
            asked: StdMutex::default(),
            searches: watch::Sender::new(0),
            fetched: AtomicUsize::new(0),
            fetched_with: StdMutex::default(),
            fetched_at: StdMutex::default(),
            sent_on: StdMutex::default(),
            moved: StdMutex::default(),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (api, dl) = (Arc::clone(&served), Arc::clone(&served));
        let sends = Arc::clone(&served);
        let app = Router::new()
            .route(
                "/api",
                axum::routing::any(move |asked: Request| async move { api.api(asked).await }),
            )
            .fallback(get(move |asked: Request| async move {
                let headers = asked.headers().clone();
                dl.fetched_with.lock().unwrap().push(headers);
                dl.fetched.fetch_add(1, Ordering::SeqCst);
                let at = asked.uri().to_string();
                let moved = dl.moved.lock().unwrap().get(&at).cloned();
                dl.fetched_at.lock().unwrap().push(at);
                if let Some(to) = moved {
                    return Redirect::temporary(&to).into_response();
                }
                dl.torrent.lock().unwrap().give()
            }))
            .layer(middleware::from_fn(move |asked: Request, next: Next| {
                let host = asked.headers()[header::HOST].to_str().unwrap();
                let on = sends.sent_on.lock().unwrap().clone();
                let on = on.filter(|_| host.starts_with("127.0.0.1"));
                let on = on.map(|on| format!("{on}{}", asked.uri()));
                async move {
                    match on {
                        Some(on) => Redirect::temporary(&on).into_response(),
                        None => next.run(asked).await,
                    }
                }
            }));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let temp = TempDir::new().unwrap();
        let db = Database::open_in_memory().unwrap();
        db.save_proxy_routing_policy(Consumer::CrossSeedSearch, &RoutingPolicy::default())
            .unwrap();
        let (service, torrents) = Self::started(&temp, &db).await;
        let searched = Self {
            temp,
            db,
            service,
            torrents,
            served,
            base,
        };
        searched.source(true);
        searched
    }

    fn asks(&self, id: u32) -> AskedSource {
        self.db
            .cross_seed_search_source(id)
            .unwrap()
            .unwrap()
            .asked()
    }

    fn edits(&self, edit: SearchSourceEdit) {
        let edited = self.db.edit_cross_seed_search_source(1, edit).unwrap();
        assert_eq!(edited, EditedSource::Edited);
    }

    // The sweep of the first source is over: only what ends is searched for.
    fn swept(&self) {
        let now = self.service.now();
        self.db.begin_cross_seed_sweep(self.asks(1), now).unwrap();
    }

    // Where the same server is another host.
    fn elsewhere(&self) -> String {
        self.base.replace("127.0.0.1", "localhost")
    }

    fn sends_on(&self, on: bool) {
        *self.served.sent_on.lock().unwrap() = on.then(|| self.elsewhere());
    }

    async fn started(temp: &TempDir, db: &Database) -> (RssService, Arc<Torrents>) {
        let service = build_service(temp.path(), db.clone());
        service.inner.config.write().await.torrent.cross_seed_search = true;
        let torrents = Torrents::new();
        let classes = service.inner.handle.state().classes();
        classes.seat(Arc::clone(&torrents) as Arc<dyn JobClass>);
        (service, torrents)
    }

    async fn restart(&mut self) {
        (self.service, self.torrents) = Self::started(&self.temp, &self.db).await;
    }

    fn source(&self, enabled: bool) -> u32 {
        let edit = SearchSourceEdit {
            enabled,
            ..edit(template(&self.base))
        };
        match self.db.add_cross_seed_search_source(edit).unwrap() {
            AddedSource::Added(id) => id,
            AddedSource::Full | AddedSource::NoSecret | AddedSource::LinkedGone => {
                panic!("it is added")
            }
        }
    }

    // A torrent of SIZE bytes whose download ended.
    fn holds(&self, id: u64, name: &str) {
        self.holds_of(id, name, None);
    }

    // `holds`, of the one file `only` when there is one.
    fn holds_of(&self, id: u64, name: &str, only: Option<&str>) {
        let mut hash = vec![0; 12];
        hash.extend(id.to_be_bytes());
        let [whole, bare] = title_args(name, only);
        execute(
            &self.db,
            "INSERT INTO torrents \
                    (job_id, infohash_v1, name, source, added_at_ms, state, total_length, completed_at_ms, \
                     title_key, title_key_bare) \
             VALUES ({}, {}, {}, 'metainfo', 1, 'seeding', {}, 1, {}, {})",
            vec![
                SqlArg::I64(id as i64),
                SqlArg::Bytes(hash),
                SqlArg::Text(name.to_owned()),
                SqlArg::I64(SIZE as i64),
                whole,
                bare,
            ],
        );
    }

    fn link(&self, name: &str) -> String {
        format!("{}/{PASSKEY}/{name}.torrent?key={PASSKEY}", self.base)
    }

    // A result whose link is its guid.
    fn item(&self, name: &str, size: u64) -> String {
        let link = self.link(name);
        format!(
            r#"<item><guid>{link}</guid><title>{NAME}</title><size>{size}</size>
               <enclosure url="{link}" length="{size}" type="application/x-bittorrent"/></item>"#
        )
    }

    fn key(&self, name: &str) -> SnatchKey {
        SnatchKey {
            origin: CrossSeedOrigin::Search,
            origin_id: 1,
            guid_hash: guid_hash(&self.link(name)),
        }
    }

    fn snatch(&self, name: &str) -> Option<Snatch> {
        self.db.snatch(self.key(name)).unwrap()
    }

    fn state(&self) -> SearchSourceState {
        self.db.cross_seed_search_source_state(1).unwrap()
    }

    fn last(&self) -> Option<i64> {
        let last = self.db.last_cross_seed_searches().unwrap();
        last.get(&1).copied()
    }

    // A turn of the first source's lane.
    async fn step(&self) -> Step {
        self.step_until(false).await
    }

    // The same, told to stop meanwhile or not.
    async fn step_until(&self, stopped: bool) -> Step {
        let sources = match self.service.searched_sources().await {
            Ok(sources) if !sources.is_empty() => sources,
            other => panic!("no source is searched: {other:?}"),
        };
        let stop = watch::Sender::new(stopped);
        self.service.lane_step(&sources[0], &stop.subscribe()).await
    }

    // The same, with the sources read before.
    async fn lane_step(&self) -> Step {
        let source = self.db.cross_seed_search_source(1).unwrap().unwrap();
        let stop = watch::Sender::new(false);
        self.service.lane_step(&source, &stop.subscribe()).await
    }

    // Turns until there is nothing to do now, and when there is next.
    async fn turns(&self) -> Option<i64> {
        loop {
            if let Step::Wait(until) = self.step().await {
                return until;
            }
        }
    }

    // Every turn there is in `secs` from now.
    async fn run(&self, secs: i64) {
        let end = self.service.now() + secs;
        while let Some(until) = self.turns().await
            && until <= end
        {
            pass(until - self.service.now()).await;
        }
        pass(end - self.service.now()).await;
    }

    // One search for a torrent of SIZE bytes: how many results are left to
    // fetch from the source.
    async fn search(&self) -> Result<usize, SearchSourceFault> {
        let source = self.db.cross_seed_search_source(1).unwrap().unwrap();
        let searchee = Searchee {
            kind: CrossSeedSourceKind::Torrent,
            job_id: JobId(7),
            name: NAME.to_owned(),
            total: SIZE,
        };
        let stop = watch::Sender::new(false);
        let mut turn = Turn::new(&self.service, 1, 0);
        self.service
            .search(&source, &searchee, &stop.subscribe(), &mut turn)
            .await
            .map(|found| found.left.len())
            .map_err(|failed| failed.fault)
    }
}

// Moves the service's clock on, with nothing in flight to be timed out.
async fn pass(secs: i64) {
    crate::rss::service::test_clock::hold();
    tokio::time::advance(Duration::from_secs(secs.max(0) as u64)).await;
    crate::rss::service::test_clock::release();
}

// A torrent is searched for by its name as it is, whatever it may mean, with
// the request the source holds and nothing added to it. Only the name of a
// torrent of one file goes without what the file's ends in.
#[tokio::test]
async fn a_search_is_the_request_as_written() {
    let searched = Searched::new().await;
    let headers = [("X-Key", "Bearer {key}"), ("x-for", "q {query}")];
    let headers = headers.map(|(name, value)| SearchHeader {
        name: name.to_owned(),
        value: value.to_owned(),
    });
    let source = SearchSourceEdit {
        headers: headers.to_vec(),
        ..edit(template(&searched.base))
    };
    searched.edits(source);
    searched.holds(1, "Field.Notes.2019-XY");
    let of_file = "tool-1.2.iso";
    searched.holds_of(2, of_file, Some(of_file));
    searched.holds(3, "Salt & Light \"One\"");
    searched.run(3 * SEARCH_SPACING_SECS).await;
    let asked = std::mem::take(&mut *searched.served.asked.lock().unwrap());
    assert_eq!(asked.len(), 3);
    for (asked, (words, query)) in asked.iter().zip([
        ("Field Notes 2019 XY", "Field%20Notes%202019%20XY"),
        ("tool 1 2", "tool%201%202"),
        ("Salt Light One", "Salt%20Light%20One"),
    ]) {
        assert_eq!(asked.method, axum::http::Method::GET);
        assert_eq!(asked.query, format!("t=x&q={query}&k={KEY}"));
        assert_eq!(asked.headers["x-key"], format!("Bearer {KEY}"));
        assert_eq!(asked.headers["x-for"], format!("q {words}"));
        assert_eq!(asked.headers["user-agent"], "weaver-rss/0.1");
        assert!(asked.body.is_empty());
        let mut named: Vec<_> = asked.headers.keys().map(|name| name.as_str()).collect();
        named.sort_unstable();
        let sent = [
            "accept",
            "accept-encoding",
            "host",
            "user-agent",
            "x-for",
            "x-key",
        ];
        assert!(named.iter().all(|name| sent.contains(name)), "{named:?}");
    }
}

// A body goes as it was written, its placeholders filled as its media type
// writes text. A user agent of the operator's own stands for the fixed one.
#[tokio::test]
async fn a_search_posts_its_body() {
    for (kind, body, sent) in [
        (
            "application/x-www-form-urlencoded",
            "a=1&q={query}&k={key}",
            format!("a=1&q=Bob%27s%20%22a%22%20%26%20b&k={KEY}"),
        ),
        (
            "application/json",
            r#"{"find":{"q":"{query}","in":["{a}"]},"k":"{key}"}"#,
            format!(r#"{{"find":{{"q":"Bob's \"a\" & b","in":["{{a}}"]}},"k":"{KEY}"}}"#),
        ),
    ] {
        let searched = Searched::new().await;
        let header = |name: &str, value: &str| SearchHeader {
            name: name.to_owned(),
            value: value.to_owned(),
        };
        searched.edits(SearchSourceEdit {
            method: SearchMethod::Post,
            headers: vec![
                header("Content-Type", kind),
                header("User-Agent", "mine/1.0"),
            ],
            body: Some(body.to_owned()),
            ..edit(format!("{}/api?t=x", searched.base))
        });
        let source = searched.db.cross_seed_search_source(1).unwrap().unwrap();
        let request = searched
            .service
            .request_of(&source, "Bob's \"a\" & b")
            .await;
        let request = request.ok().unwrap();
        let runtime = searched.service.inner.handle.proxy_runtime().unwrap();
        let options = crate::proxies::FetchOptions {
            label: "test",
            timeout: Duration::from_secs(60),
            redirects: 0,
            user_agent: "weaver-rss/0.1",
            https_only: false,
            allow_private_network: true,
        };
        crate::proxies::routed_request(
            &runtime,
            Consumer::CrossSeedSearch,
            &request.url,
            &options,
            &request.first,
        )
        .await
        .ok()
        .unwrap();
        let asked = std::mem::take(&mut *searched.served.asked.lock().unwrap());
        let [asked] = &asked[..] else {
            panic!("one request is made");
        };
        assert_eq!(asked.method, axum::http::Method::POST);
        assert_eq!(asked.query, "t=x");
        assert_eq!(asked.headers["content-type"], kind);
        assert_eq!(asked.headers["user-agent"], "mine/1.0");
        assert_eq!(String::from_utf8_lossy(&asked.body), sent);
    }
}

// Sent on to another address, a search is asked there as a plain GET: with
// no header, body or secret of the template's.
#[tokio::test]
async fn a_search_sent_on_takes_nothing_along() {
    let searched = Searched::new().await;
    searched.edits(SearchSourceEdit {
        method: SearchMethod::Post,
        headers: vec![SearchHeader {
            name: "Content-Type".to_owned(),
            value: "text/plain; k={key}".to_owned(),
        }],
        body: Some("{query} {key}".to_owned()),
        ..edit(format!("{}/api?t=x", searched.base))
    });
    searched.sends_on(true);
    assert_eq!(searched.service.test_source(1).await, Ok(0));
    let asked = std::mem::take(&mut *searched.served.asked.lock().unwrap());
    let [asked] = &asked[..] else {
        panic!("one host answers");
    };
    assert_eq!(asked.method, axum::http::Method::GET);
    assert!(asked.body.is_empty() && !asked.headers.contains_key("content-type"));
    assert!(!format!("{} {:?}", asked.query, asked.headers).contains(KEY));
}

// The source itself is asked for a .torrent with its own headers, the secret
// in them, but for one that says what is searched for. Another host is asked
// with none of them, and so is one the source sends the request on to.
#[tokio::test]
async fn only_the_source_is_handed_its_headers_with_a_torrent() {
    for (at_source, sent_on) in [(true, false), (false, false), (true, true)] {
        let searched = Searched::new().await;
        let headers = [("X-Key", "Bearer {key}"), ("X-For", "{query}")];
        let source = SearchSourceEdit {
            headers: headers
                .map(|(name, value)| SearchHeader {
                    name: name.to_owned(),
                    value: value.to_owned(),
                })
                .to_vec(),
            ..edit(template(&searched.base))
        };
        searched.edits(source);
        searched.holds(7, NAME);
        let mut item = searched.item("a", SIZE);
        if !at_source {
            item = item.replace(&searched.base, &searched.elsewhere());
        }
        searched.served.set_search(Answer::ok(results(&item)));
        searched.sends_on(sent_on);
        searched.run(2 * SEARCH_SPACING_SECS).await;
        let asked = std::mem::take(&mut *searched.served.fetched_with.lock().unwrap());
        let [asked] = &asked[..] else {
            panic!("one .torrent is fetched");
        };
        let key = asked.get("x-key").map(|value| value.to_str().unwrap());
        let handed = format!("Bearer {KEY}");
        let own = at_source && !sent_on;
        assert_eq!(key, own.then_some(&*handed), "{at_source} {sent_on}");
        assert!(!asked.contains_key("x-for"));
    }
}

// To try a source out is to search it for one fixed word: how many results
// it had is told, and none is fetched.
#[tokio::test]
async fn a_source_is_tried_by_one_search() {
    let searched = Searched::new().await;
    let two = results(&(searched.item("a", SIZE) + &searched.item("b", SIZE)));
    searched.served.set_search(Answer::ok(two));
    assert_eq!(searched.service.test_source(1).await, Ok(2));
    assert_eq!(searched.served.requests(), 1);
    assert_eq!(searched.served.asked.lock().unwrap()[0].words(), TEST_WORDS);
    assert_eq!(count(&searched.db, "cross_seed_snatches"), 0);
}

// A request that holds a secret is not made without it.
#[tokio::test]
async fn a_request_with_no_secret_to_hold_is_not_made() {
    let searched = Searched::new().await;
    execute(
        &searched.db,
        "UPDATE cross_seed_search_sources SET secret = NULL",
        vec![],
    );
    assert_eq!(
        searched.service.test_source(1).await,
        Err(SearchSourceFault::SecretMissing)
    );
    assert_eq!(searched.served.requests(), 0);
}

// A source asks with the value its linked secret has now, whatever the
// secret is called, and not at all once that does not open.
#[tokio::test]
async fn a_source_asks_with_the_secret_it_links() {
    let searched = Searched::new().await;
    let made = searched.db.create_secret("Token", "l1nked/value").unwrap();
    let id = SecretId::new(&made.id);
    searched.edits(SearchSourceEdit {
        headers: vec![SearchHeader {
            name: "X-Key".to_owned(),
            value: format!("Bearer {{secret:{}}}", made.id),
        }],
        linked: vec![id],
        ..edit(format!(
            "{}&s={{secret:{}}}",
            template(&searched.base),
            made.id
        ))
    });
    let asked_with = async |value: &str, in_url: &str| {
        // The time between two asks of one source goes by first.
        pass(SEARCH_SPACING_SECS).await;
        assert_eq!(searched.service.test_source(1).await, Ok(0));
        let asked = std::mem::take(&mut *searched.served.asked.lock().unwrap());
        let [asked] = &asked[..] else {
            panic!("one request is made");
        };
        assert!(asked.query.ends_with(&format!("&s={in_url}")));
        let handed = format!("Bearer {value}");
        assert_eq!(asked.headers["x-key"].to_str().unwrap(), handed);
    };
    asked_with("l1nked/value", "l1nked%2Fvalue").await;
    let changed = searched
        .db
        .update_secret(&made.id, Some("Renamed"), Some("n3w"));
    assert_eq!(changed.unwrap().name, "Renamed");
    asked_with("n3w", "n3w").await;

    execute(
        &searched.db,
        "UPDATE secrets SET value = 'enc:v1:AAAA'",
        vec![],
    );
    let requests = searched.served.requests();
    pass(SEARCH_SPACING_SECS).await;
    assert_eq!(
        searched.service.test_source(1).await,
        Err(SearchSourceFault::SecretSealed)
    );
    assert_eq!(searched.served.requests(), requests);
}

// A torrent whose download ends is searched for at once on every enabled
// source, and on none once searches are turned off.
#[tokio::test]
async fn a_torrent_that_ends_is_searched_for_at_once() {
    let searched = Searched::new().await;
    let second = searched.source(true);
    searched.source(false);
    // Neither sweep is due: what is searched for is what ended.
    for id in [1, second] {
        let (asks, now) = (searched.asks(id), searched.service.now());
        searched.db.begin_cross_seed_sweep(asks, now).unwrap();
    }
    let (service, torrents) = (searched.service.clone(), Arc::clone(&searched.torrents));
    let running = tokio::spawn({
        let service = service.clone();
        async move { service.run_searches().await }
    });
    let mut heard = torrents.heard.subscribe();
    heard.wait_for(|heard| *heard == 1).await.unwrap();
    searched.holds(7, NAME);
    let ended = FinishedTorrent {
        job_id: JobId(7),
        name: NAME.to_owned(),
    };
    torrents.ended.send(ended).unwrap();
    searched.served.searched(2).await;

    // Off, the searches under way end, and the ended are heard no more.
    service.inner.config.write().await.torrent.cross_seed_search = false;
    service.search_changed();
    torrents.ended.closed().await;
    let noted = read(
        &searched.db,
        "SELECT search_source_id FROM cross_seed_searches ORDER BY search_source_id",
    );
    let noted: Vec<_> = noted
        .iter()
        .map(|row| row.i64("search_source_id").unwrap())
        .collect();
    assert_eq!(noted, [1, i64::from(second)]);
    assert_eq!(searched.served.searches(), 2);
    running.abort();
}

impl Searched {
    // What the source was asked for, past the first `past` searches.
    fn words(&self, past: usize) -> Vec<String> {
        let asked = self.served.asked.lock().unwrap();
        asked[past..].iter().map(Asked::words).collect()
    }
}

// Finished Usenet jobs are searched for by name with the torrents, in one
// order and as often: those never searched for by when they came, then
// whichever was searched for longest ago.
#[tokio::test]
async fn finished_jobs_and_torrents_are_searched_for_in_one_order() {
    let searched = Searched::new().await;
    with_finished_jobs(&searched.service, true).await;
    searched.holds(1, "One");
    finished_job(&searched.db, 2, "tool-1.2", SIZE);
    searched.holds(3, "Three");
    finished_job(&searched.db, 4, "Four", SIZE);
    // A torrent whose id has a row in the history too is one of its own.
    finished_job(&searched.db, 3, "Third", SIZE);
    let began = searched.service.now();
    let mut asked = Vec::new();
    while asked.len() < 5 {
        if let Step::Wait(until) = searched.step().await {
            pass(until.unwrap() - searched.service.now()).await;
            continue;
        }
        asked.push(searched.service.now() - began);
    }
    assert!(
        asked
            .windows(2)
            .all(|two| two[1] - two[0] >= SEARCH_SPACING_SECS),
        "{asked:?}"
    );
    let mut first = searched.words(0);
    first[2..4].sort();
    assert_eq!(first, ["One", "tool 1 2", "Third", "Three", "Four"]);
    assert_eq!(count(&searched.db, "cross_seed_searches"), 5);
    // Each once in a while, and no sooner.
    searched.run(SWEEP_EVERY_SECS).await;
    assert_eq!(searched.served.searches(), 5);

    // The order they were last searched for in, longest ago first.
    let due = searched.service.now() - SEARCH_AGAIN_SECS;
    for (age, id, subject) in [
        (5, 4, "usenet"),
        (4, 3, "torrent"),
        (3, 2, "usenet"),
        (2, 1, "torrent"),
        (1, 3, "usenet"),
    ] {
        execute(
            &searched.db,
            "UPDATE cross_seed_searches SET last_at = {} WHERE job_id = {} AND subject = {}",
            vec![
                SqlArg::I64(due - age),
                SqlArg::I64(id),
                SqlArg::Text(subject.to_owned()),
            ],
        );
    }
    searched.run(SWEEP_EVERY_SECS).await;
    assert_eq!(
        searched.words(5),
        ["Four", "Three", "tool 1 2", "One", "Third"]
    );
}

// Off, or with torrents off, no finished job is searched for and none is
// looked for: with nothing to read, nothing fails.
#[tokio::test]
async fn finished_jobs_are_searched_for_only_while_that_is_on() {
    for (there, torrents) in [(true, true), (false, true), (true, false)] {
        let searched = Searched::new().await;
        with_finished_jobs(&searched.service, !torrents).await;
        searched.service.inner.config.write().await.torrent.enabled = torrents;
        searched.holds(1, "One");
        finished_job(&searched.db, 2, "tool-1.2", SIZE);
        if !there {
            no_finished_jobs(&searched.db);
        }
        searched.run(2 * SWEEP_EVERY_SECS).await;
        assert_eq!(searched.words(0), ["One"], "{there}, {torrents}");
    }
}

// Whatever a source is asked for, it is asked thirty seconds after the
// last: a search, or a .torrent on its own host.
#[tokio::test]
async fn a_source_is_asked_once_in_thirty_seconds() {
    let searched = Searched::new().await;
    searched.swept();
    searched.holds(1, "One");
    searched.holds(2, "Two");
    let one = results(&(searched.item("a", SIZE) + &searched.item("b", SIZE)));
    searched.served.set_search(Answer::ok(one));
    searched.service.searched_sources().await.unwrap();
    for id in [1, 2] {
        searched.service.search_for(JobId(id));
    }
    let mut kinds = Vec::new();
    for made in 1..=4 {
        let began = searched.service.now();
        let (searches, fetched) = (searched.served.searches(), searched.served.fetched());
        assert_eq!(searched.step().await, Step::Asked);
        assert_eq!(searched.served.requests(), made);
        kinds.push((
            searched.served.searches() - searches,
            searched.served.fetched() - fetched,
        ));
        let Step::Wait(Some(until)) = searched.step().await else {
            panic!("the next waits");
        };
        assert!(until >= began + SEARCH_SPACING_SECS, "{made}: {until}");
        assert_eq!(searched.served.requests(), made);
        pass(until - searched.service.now()).await;
    }
    // Two's results are One's.
    assert_eq!(kinds, [(1, 0), (0, 1), (0, 1), (1, 0)]);
    let asked = searched.served.asked.lock().unwrap();
    let names: Vec<_> = asked.iter().map(Asked::words).collect();
    assert_eq!(names, ["One", "Two"]);
}

// To try a source out is a request to it like any other: the lane waits
// for it, and it for the lane.
#[tokio::test]
async fn trying_a_source_out_waits_its_turn() {
    let searched = Searched::new().await;
    searched.holds(1, "One");
    let began = searched.service.now();
    assert!(searched.service.test_source(1).await.is_ok());
    let Step::Wait(Some(until)) = searched.step().await else {
        panic!("the search waits");
    };
    assert!(until >= began + SEARCH_SPACING_SECS, "{until}");
    pass(until - searched.service.now()).await;
    assert_eq!(searched.step().await, Step::Asked);
    assert_eq!(searched.served.requests(), 2);
    // With the clock held, only what waits moves it on.
    crate::rss::service::test_clock::hold();
    let mut test = std::pin::pin!(searched.service.test_source(1));
    tokio::select! {
        came = &mut test => panic!("it did not wait: {came:?}"),
        () = tokio::time::sleep(Duration::from_secs(SEARCH_SPACING_SECS as u64 - 2)) => {}
    }
    assert_eq!(searched.served.requests(), 2);
    crate::rss::service::test_clock::release();
    pass(3).await;
    assert!(test.await.is_ok());
    assert_eq!(searched.served.requests(), 3);
}

// Results on other hosts are fetched with their search, and wait for no turn
// of the source.
#[tokio::test]
async fn results_on_other_hosts_wait_for_no_turn() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    let elsewhere = results(&(searched.item("a", SIZE) + &searched.item("b", SIZE)));
    let elsewhere = String::from_utf8(elsewhere).unwrap();
    let elsewhere = elsewhere.replace(&searched.base, &searched.elsewhere());
    searched.served.set_search(Answer::ok(elsewhere));
    // Told to stop, what was found is kept, and is not searched for again.
    assert_eq!(searched.step_until(true).await, Step::Asked);
    assert_eq!(
        (searched.served.searches(), searched.served.fetched()),
        (1, 0)
    );
    assert_eq!(searched.last(), None);
    searched.run(3 * SEARCH_SPACING_SECS).await;
    assert_eq!(
        (searched.served.searches(), searched.served.fetched()),
        (1, 2)
    );
    assert!(searched.last().is_some());

    let searched = Searched::new().await;
    searched.holds(7, NAME);
    let elsewhere = results(&(searched.item("a", SIZE) + &searched.item("b", SIZE)));
    let elsewhere = String::from_utf8(elsewhere).unwrap();
    let elsewhere = elsewhere.replace(&searched.base, &searched.elsewhere());
    searched.served.set_search(Answer::ok(elsewhere));
    assert_eq!(searched.step().await, Step::Asked);
    assert_eq!(searched.served.fetched(), 2);
}

// A .torrent refused as too much asked, whoever refuses it, holds off the
// source that found it for as long as was said. Nothing more is fetched of
// that search, what was fetched before stays, and the torrent is searched for
// again once the time is over: the request refused was not counted.
#[tokio::test]
async fn a_result_refused_as_too_much_snoozes_its_source() {
    let too_much = StatusCode::TOO_MANY_REQUESTS;
    let unavailable = StatusCode::SERVICE_UNAVAILABLE;
    for (status, said, waits, sent_on) in [
        (too_much, Some("600"), 600, false),
        (too_much, None, SNOOZE_SECS, false),
        (unavailable, Some("9999999"), MAX_SNOOZE_SECS, false),
        // One the source's own link was sent on for.
        (too_much, Some("7200"), 7_200, true),
    ] {
        let searched = Searched::new().await;
        // What is fetched first is another host's that has it to give.
        let other = Searched::new().await;
        searched.swept();
        searched.sends_on(sent_on);
        searched.holds(7, NAME);
        let mut two = searched.item("a", SIZE) + &searched.item("b", SIZE);
        if !sent_on {
            two = two.replace(&searched.base, &searched.elsewhere());
        }
        let first = other.item("c", SIZE);
        let first = first.replace(&other.base, &other.elsewhere());
        *other.served.torrent.lock().unwrap() = Answer::ok("d4:infodee");
        searched
            .served
            .set_search(Answer::ok(results(&(first + &two))));
        *searched.served.torrent.lock().unwrap() = Answer {
            retry_after: said.map(str::to_owned),
            ..Answer::status(status)
        };
        searched.service.searched_sources().await.unwrap();
        searched.service.search_for(JobId(7));
        while searched.served.fetched() == 0 {
            searched.step().await;
            pass(SEARCH_SPACING_SECS).await;
        }
        let told = searched.state().snoozed_until.unwrap();
        let left = told - searched.service.now();
        assert!((waits - SEARCH_SPACING_SECS - 1..=waits).contains(&left));
        assert_eq!((searched.served.searches(), searched.last()), (1, None));
        assert_eq!(count(&searched.db, "cross_seed_snatches"), 2);

        // Nothing is asked of it meanwhile, nor of the results left.
        pass(left - 1).await;
        assert_eq!(searched.step().await, Step::Wait(Some(told)));
        assert_eq!(
            (searched.served.searches(), searched.served.fetched()),
            (1, 1)
        );

        *searched.served.torrent.lock().unwrap() = Answer::ok("d4:infodee");
        while searched.last().is_none() {
            pass(SEARCH_SPACING_SECS).await;
            searched.step().await;
        }
        assert_eq!(searched.served.searches(), 2);
        assert_eq!(searched.served.fetched(), 3);
        assert_eq!(other.served.fetched(), 1);
        let rows = read(
            &searched.db,
            "SELECT attempts FROM cross_seed_snatches WHERE state = 'fetched'",
        );
        let attempts = rows.iter().map(|row| row.i64("attempts").unwrap());
        assert_eq!(attempts.collect::<Vec<_>>(), [1, 1, 1]);
    }
}

// A search sent on to another host that has no answer to it says nothing of
// the source, nor of the torrent: that is searched for again. One it does
// answer counts.
#[tokio::test]
async fn a_search_another_host_refuses_does_not_count() {
    let too_much = r#"<error code="500" description="Request limit reached"/>"#;
    for answer in [
        Answer::status(StatusCode::TOO_MANY_REQUESTS),
        Answer::status(StatusCode::INTERNAL_SERVER_ERROR),
        Answer::ok(too_much),
        Answer::ok("<html></html>"),
    ] {
        let searched = Searched::new().await;
        searched.holds(7, NAME);
        searched.sends_on(true);
        searched.served.set_search(answer);
        assert_eq!(searched.step().await, Step::Asked);
        assert_eq!((searched.served.searches(), searched.last()), (1, None));
        assert_eq!(searched.state().snoozed_until, None);
        searched.served.set_search(Answer::ok(results("")));
        searched.service.search_for(JobId(7));
        pass(SEARCH_SPACING_SECS).await;
        assert_eq!(searched.step().await, Step::Asked);
        assert!(searched.last().is_some());
    }
}

// A turn nothing was asked in is given back, however it ended.
#[tokio::test]
async fn a_turn_nothing_is_asked_in_is_given_back() {
    let searched = Searched::new().await;
    searched.swept();
    // It has nothing to search for.
    searched.holds(1, "");
    searched.holds(2, "Two");
    searched.service.searched_sources().await.unwrap();
    let url = |url: &str| {
        let url = SqlArg::Text(url.to_owned());
        execute(
            &searched.db,
            "UPDATE cross_seed_search_sources SET url = {}",
            vec![url],
        );
    };
    url("no URL");
    for _ in 0..2 {
        assert_eq!(
            searched.service.test_source(1).await,
            Err(SearchSourceFault::Url)
        );
    }
    // Nor is a search that cannot be made followed by the next at once.
    searched.service.search_for(JobId(2));
    assert!(matches!(searched.step().await, Step::Wait(Some(_))));
    url(&template(&searched.base));
    for id in [1, 2] {
        searched.service.search_for(JobId(id));
    }
    assert_eq!(searched.step().await, Step::Asked);
    assert_eq!(searched.served.requests(), 0);
    assert_eq!(searched.step().await, Step::Asked);
    assert_eq!(searched.served.searches(), 1);
}

// The lane and the test button at once: one request is made, and the other
// waits for its turn.
#[tokio::test]
async fn a_search_and_a_test_at_once_are_not_both_made() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    searched.service.searched_sources().await.unwrap();
    let service = searched.service.clone();
    let test = tokio::spawn(async move { service.test_source(1).await });
    if searched.lane_step().await == Step::Asked {
        assert!(!test.is_finished());
        test.abort();
    } else {
        assert!(test.await.unwrap().is_ok());
    }
    assert_eq!(searched.served.requests(), 1);
}

// A result whose fetch never left is no request for it.
#[tokio::test]
async fn a_result_never_asked_for_counts_as_none() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let guid = format!("http://{}/x.torrent", gone.local_addr().unwrap());
    drop(gone);
    let one = searched.item("x", SIZE).replace(&searched.link("x"), &guid);
    searched.served.set_search(Answer::ok(results(&one)));
    searched.run(SEARCHED_FOR_SECS).await;
    assert!(searched.served.searches() >= 4);
    let key = SnatchKey {
        origin: CrossSeedOrigin::Search,
        origin_id: 1,
        guid_hash: guid_hash(&guid),
    };
    let unsent = searched.db.snatch(key).unwrap().unwrap();
    assert_eq!((unsent.state, unsent.attempts), (SnatchState::Failed, 0));
}

// A torrent whose download ended is not lost to a read that fails.
#[tokio::test]
async fn a_torrent_that_ends_outlasts_a_failed_read() {
    let searched = Searched::new().await;
    searched.swept();
    searched.holds(7, NAME);
    searched.service.searched_sources().await.unwrap();
    searched.service.search_for(JobId(7));
    let rename = |from, to| {
        let sql = format!("ALTER TABLE {from} RENAME TO {to}");
        execute(&searched.db, &sql, vec![]);
    };
    rename("cross_seed_searches", "away");
    let Step::Wait(Some(_)) = searched.lane_step().await else {
        panic!("nothing can be searched for");
    };
    rename("away", "cross_seed_searches");
    assert_eq!(searched.lane_step().await, Step::Asked);
    assert_eq!(searched.served.searches(), 1);
}

// Sweeps begin a day apart. A torrent is searched for again after three
// days, and never past two weeks from the first time.
#[tokio::test]
async fn a_torrent_is_searched_for_again_for_two_weeks() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    let (mut searches, mut sweeps) = (Vec::new(), Vec::new());
    let end = searched.service.now() + 30 * SWEEP_EVERY_SECS;
    while let Some(until) = searched.turns().await
        && until <= end
    {
        for (times, at) in [
            (&mut searches, searched.last()),
            (&mut sweeps, searched.state().swept_at),
        ] {
            if at.is_some() && times.last() != at.as_ref() {
                times.extend(at);
            }
        }
        pass(until - searched.service.now()).await;
    }
    assert_eq!(searched.served.searches(), searches.len());
    let apart = |times: &[i64], least: i64| times.windows(2).all(|two| two[1] - two[0] >= least);
    assert!(apart(&searches, SEARCH_AGAIN_SECS), "{searches:?}");
    assert!(apart(&sweeps, SWEEP_EVERY_SECS), "{sweeps:?}");
    // One made as its three days end, or by the sweep after.
    assert!((4..=5).contains(&searches.len()), "{searches:?}");
    assert!(searches[searches.len() - 1] - searches[0] <= SEARCHED_FOR_SECS);
    assert!(sweeps.len() >= 25, "{sweeps:?}");
    // By its end alone it is not searched for either.
    searched.service.search_for(JobId(7));
    searched.turns().await;
    assert_eq!(searched.served.searches(), searches.len());
}

// A sweep leaves what is past its count to the next, which begins with it.
#[tokio::test]
async fn a_sweep_searches_for_four_hundred() {
    let searched = Searched::new().await;
    let all = SWEEP_SEARCHEES as u64 + 1;
    for id in 1..=all {
        searched.holds(id, &format!("Name {id}"));
    }
    let began = searched.service.now();
    let mut until = searched.turns().await.unwrap();
    while until < began + SWEEP_EVERY_SECS {
        pass(until - searched.service.now()).await;
        until = searched.turns().await.unwrap();
    }
    assert_eq!(searched.served.searches(), SWEEP_SEARCHEES);
    pass(until - searched.service.now()).await;
    assert_eq!(searched.step().await, Step::Asked);
    let asked = searched.served.asked.lock().unwrap();
    assert_eq!(asked.last().unwrap().words(), format!("Name {all}"));
}

// A source asked too much is left alone for as long as it says, or an
// hour, a restart between; then the same torrent is searched for.
#[tokio::test]
async fn a_source_asked_too_much_is_left_alone() {
    for (said, waits) in [
        (Some("7200".to_owned()), 7_200),
        (None, SNOOZE_SECS),
        (Some("not a time".to_owned()), SNOOZE_SECS),
    ] {
        let mut searched = Searched::new().await;
        searched.holds(7, NAME);
        searched.served.set_search(Answer {
            retry_after: said.clone(),
            ..Answer::status(StatusCode::TOO_MANY_REQUESTS)
        });
        let began = searched.service.now();
        let until = searched.turns().await.unwrap();
        let ended = searched.service.now();
        assert!(
            (began + waits..=ended + waits).contains(&until),
            "{said:?}: {until}"
        );
        assert_eq!(searched.state().snoozed_until, Some(until));
        assert_eq!((searched.served.searches(), searched.last()), (1, None));

        searched.served.set_search(Answer::ok(results("")));
        searched.restart().await;
        assert_eq!(
            searched.service.test_source(1).await,
            Err(SearchSourceFault::Snoozed(until))
        );
        // The restart ended the sweep; what ends its download waits.
        searched.service.searched_sources().await.unwrap();
        searched.service.search_for(JobId(7));
        assert_eq!(searched.step().await, Step::Wait(Some(until)));
        assert_eq!(searched.served.searches(), 1);
        pass(until - searched.service.now()).await;
        assert_eq!(searched.step().await, Step::Asked);
        assert_eq!(searched.served.searches(), 2);
        assert!(searched.last().is_some());
    }
}

// A time to be asked again may be a date, on any refusal, and an error a
// source words itself counts as its status would.
#[tokio::test]
async fn too_much_is_said_in_more_than_one_way() {
    let searched = Searched::new().await;
    let until = searched.service.now() + 5_000;
    let date = chrono::DateTime::from_timestamp(until, 0).unwrap();
    searched.served.set_search(Answer {
        retry_after: Some(date.format("%a, %d %b %Y %H:%M:%S GMT").to_string()),
        ..Answer::status(StatusCode::SERVICE_UNAVAILABLE)
    });
    assert_eq!(searched.search().await, Err(SearchSourceFault::RateLimited));
    assert_eq!(searched.state().snoozed_until, Some(until));
    let error = r#"<error code="500" description="Request limit reached"/>"#;
    searched.served.set_search(Answer::ok(error));
    pass(5_000).await;
    let began = searched.service.now();
    assert_eq!(searched.search().await, Err(SearchSourceFault::RateLimited));
    assert!(searched.state().snoozed_until.unwrap() >= began + SNOOZE_SECS);
}

// A result of the torrent's size goes where a feed's item goes, asked for
// once over two sweeps and a restart; one of another size, one held here and
// one that says no size are never asked for, and leave no row.
#[tokio::test]
async fn a_result_of_the_size_is_fetched_once() {
    let mut searched = Searched::new().await;
    searched.holds(7, NAME);
    let held = searched.item("held", SIZE).replace(
        "</item>",
        r#"<x:attr name="infohash" value="0000000000000000000000000000000000000007"/></item>"#,
    );
    searched.served.set_search(Answer::ok(results(&format!(
        "{}{}{}{}{held}",
        searched.item("alike", SIZE * 101 / 100),
        searched.item("large", SIZE * 103 / 100),
        searched.item("small", SIZE * 97 / 100),
        searched.item("unsaid", 0),
    ))));
    searched.run(2 * SEARCH_SPACING_SECS).await;
    assert_eq!(
        (searched.served.searches(), searched.served.fetched()),
        (1, 1)
    );
    searched.service.decide_matched().await;
    let alike = searched.snatch("alike").unwrap();
    assert_eq!(
        (alike.state, alike.decision, alike.attempts),
        (SnatchState::Fetched, Some(SnatchDecision::NothingAlike), 1)
    );
    assert_eq!(count(&searched.db, "cross_seed_snatches"), 1);
    assert_eq!(
        *searched.torrents.askers.lock().unwrap(),
        [CrossSeedAsker::search(1).for_item(searched.key("alike"))]
    );
    searched.restart().await;
    searched.run(SEARCH_AGAIN_SECS + SWEEP_EVERY_SECS).await;
    assert_eq!(
        (searched.served.searches(), searched.served.fetched()),
        (2, 1)
    );
    assert_eq!(count(&searched.db, "cross_seed_snatches"), 1);
}

// A result that links to what is no http or https address, or is sent on to
// one, is passed over: nothing of the source failed, and it is not asked for
// again.
#[tokio::test]
async fn a_result_of_another_scheme_is_passed_over() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    let magnet = "magnet:?xt=urn:btih:00000000000000000000000000000000000000aa";
    let linked = |name: &str, link: &str| {
        let item = searched.item(name, SIZE);
        item.replace(
            &format!(r#"url="{}""#, searched.link(name)),
            &format!(r#"url="{link}""#),
        )
    };
    let found = [
        linked("magnet", magnet),
        linked("ftp", "ftp://127.0.0.1/a.torrent"),
        searched.item("moved", SIZE),
        searched.item("good", SIZE),
    ];
    let path = |name: &str| searched.link(name).replace(&searched.base, "");
    let moved = HashMap::from([(path("moved"), magnet.to_owned())]);
    *searched.served.moved.lock().unwrap() = moved;
    searched
        .served
        .set_search(Answer::ok(results(&found.concat())));
    for searches in 1..=2 {
        searched.run(SEARCH_AGAIN_SECS + SWEEP_EVERY_SECS).await;
        assert!(searched.served.searches() >= searches);
        let mut fetched = searched.served.fetched_at.lock().unwrap().clone();
        fetched.sort_unstable();
        assert_eq!(fetched, [path("good"), path("moved")]);
        assert_eq!(searched.snatch("magnet"), None);
        assert_eq!(searched.snatch("ftp"), None);
        assert_eq!(
            searched.snatch("moved").unwrap().decision,
            Some(SnatchDecision::NotATorrent)
        );
        assert_eq!(searched.snatch("good").unwrap().state, SnatchState::Fetched);
        let state = searched.state();
        assert_eq!((state.last_fault, state.snoozed_until), (None, None));
    }
}

// A source asked by a query of its own, the words and the secret where the
// template puts them, that says size and hash in elements of its own beside
// the enclosure: the result that fits is fetched from it.
#[tokio::test]
async fn a_search_goes_from_its_template_to_the_torrent() {
    let searched = Searched::new().await;
    searched.edits(edit(format!(
        "{}/api?t=search&q={{query}}&apikey={{key}}",
        searched.base
    )));
    searched.holds(7, NAME);
    let item = |name: &str, size: u64, hash: u64| {
        let link = searched.link(name);
        format!(
            r#"<item><title>{NAME}</title><guid isPermaLink="false">{link}</guid>
               <enclosure url="{link}" type="application/x-bittorrent"/>
               <x:attr name="size" value="{size}"/>
               <x:attr name="infohash" value="{hash:040x}"/></item>"#
        )
    };
    let found = [
        item("held", SIZE, 7),
        item("large", SIZE * 2, 8),
        item("fits", SIZE, 9),
    ];
    searched
        .served
        .set_search(Answer::ok(results(&found.concat())));
    searched.run(2 * SEARCH_SPACING_SECS).await;
    let asked = std::mem::take(&mut *searched.served.asked.lock().unwrap());
    let [asked] = &asked[..] else {
        panic!("one search is made");
    };
    assert_eq!(asked.method, axum::http::Method::GET);
    assert_eq!(
        asked.query,
        format!("t=search&q=Unsaid%20Name&apikey={KEY}")
    );
    assert_eq!(
        *searched.served.fetched_at.lock().unwrap(),
        [searched.link("fits").replace(&searched.base, "")]
    );
    assert_eq!(searched.snatch("fits").unwrap().state, SnatchState::Fetched);
    assert_eq!(count(&searched.db, "cross_seed_snatches"), 1);
}

// A fetch that fails is made again by a later search, three times in all;
// one search makes only so many.
#[tokio::test]
async fn the_fetches_of_results_are_bounded() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    *searched.served.torrent.lock().unwrap() = Answer::status(StatusCode::NOT_FOUND);
    let one = results(&searched.item("a", SIZE));
    searched.served.set_search(Answer::ok(one));
    searched.run(SEARCHED_FOR_SECS + SWEEP_EVERY_SECS).await;
    assert!(searched.served.searches() >= 4);
    assert_eq!(searched.served.fetched(), 3);
    assert_eq!(searched.snatch("a").unwrap().state, SnatchState::GaveUp);

    let many: String = (0..=MAX_FETCHES)
        .map(|at| searched.item(&format!("b{at}"), SIZE))
        .collect();
    searched.served.set_search(Answer::ok(results(&many)));
    // The first is searched for no more.
    searched.holds(8, NAME);
    let searches = searched.served.searches();
    while searched.served.searches() == searches {
        let until = searched.turns().await.unwrap();
        pass(until - searched.service.now()).await;
    }
    // Less than a sweep, and time enough to fetch all it may.
    searched.run(SWEEP_EVERY_SECS / 2).await;
    assert_eq!(searched.served.searches(), searches + 1);
    assert_eq!(searched.served.fetched(), 3 + MAX_FETCHES);
    // It had more: the search is not done, and the next takes the one left
    // before any that failed.
    let noted = || count(&searched.db, "cross_seed_searches");
    let before = noted();
    *searched.served.torrent.lock().unwrap() = Answer::ok("d4:infodee");
    searched.run(SWEEP_EVERY_SECS).await;
    let left = searched.snatch(&format!("b{MAX_FETCHES}")).unwrap();
    assert_eq!(left.state, SnatchState::Fetched);
    // With the others, that failed, it was one more than a search fetches.
    assert_eq!(noted(), before);
    searched.run(SWEEP_EVERY_SECS).await;
    assert_eq!(noted(), before + 1);
    let fetched = searched.served.fetched();
    searched.run(2 * SWEEP_EVERY_SECS).await;
    assert_eq!(searched.served.fetched(), fetched);
}

// Results of torrents held are not fetched, whichever hash says so: a v1
// one, the start of a v2 one or a whole one, of a torrent of v2 alone.
#[tokio::test]
async fn results_held_by_either_hash_are_not_fetched() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    execute(
        &searched.db,
        "UPDATE torrents SET infohash_v1 = NULL, infohash_v2 = {}",
        vec![SqlArg::Bytes(vec![0xab; 32])],
    );
    let of = |name: &str, hash: String| {
        let said = format!(r#"<x:attr name="infohash" value="{hash}"/></item>"#);
        searched.item(name, SIZE).replace("</item>", &said)
    };
    searched.served.set_search(Answer::ok(results(&format!(
        "{}{}{}",
        of("whole", "ab".repeat(32)),
        of("short", "AB".repeat(20)),
        of("other", "cd".repeat(32)),
    ))));
    searched.run(3 * SEARCH_SPACING_SECS).await;
    assert_eq!(searched.served.fetched(), 1);
    assert!(searched.snatch("other").is_some());
    assert_eq!(count(&searched.db, "cross_seed_snatches"), 1);
}

// A result whose fetch an earlier run began and did not end is fetched again
// by a search after its wait.
#[tokio::test]
async fn a_result_whose_fetch_was_cut_short_is_fetched_again() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    let one = results(&searched.item("a", SIZE));
    searched.served.set_search(Answer::ok(one));
    let (key, began) = (searched.key("a"), searched.service.now());
    assert_eq!(searched.db.begin_snatch(key, began).unwrap(), None);
    assert_eq!(searched.search().await, Ok(0));
    assert_eq!(searched.served.fetched(), 0);
    pass(SWEEP_EVERY_SECS).await;
    searched.run(3 * SEARCH_SPACING_SECS).await;
    let came = searched.snatch("a").unwrap();
    assert_eq!((came.state, came.attempts), (SnatchState::Fetched, 2));
    assert_eq!(searched.served.fetched(), 1);
}

// The last fault of a source is kept with its time, and outlives a restart
// and an answer.
#[tokio::test]
async fn the_last_fault_of_a_source_is_told() {
    let mut searched = Searched::new().await;
    searched.holds(7, NAME);
    let refused = Answer::status(StatusCode::BAD_GATEWAY);
    searched.served.set_search(refused);
    let began = searched.service.now();
    assert_eq!(searched.step().await, Step::Asked);
    let last = searched.state().last_fault.unwrap();
    assert_eq!(last.fault, SearchFault::Status(Some(502)));
    assert!((began..=searched.service.now()).contains(&last.at));
    searched.served.set_search(Answer::ok(results("")));
    searched.restart().await;
    pass(SEARCH_SPACING_SECS).await;
    assert_eq!(searched.service.test_source(1).await, Ok(0));
    let LastFault { fault, at } = searched.state().last_fault.unwrap();
    assert_eq!((fault, at), (last.fault, last.at));
}

// An answer over its bound is refused before it is read, by what is wrong
// with it, and nothing of it is kept.
#[tokio::test]
async fn an_answer_over_its_bound_is_refused() {
    let searched = Searched::new().await;
    let many = results(&searched.item("a", SIZE).repeat(2_001));
    for (body, fault) in [
        (many, SearchSourceFault::TooMany),
        (
            vec![b' '; 16 * 1024 * 1024 + 1],
            SearchSourceFault::TooLarge,
        ),
        (b"<html></html>".to_vec(), SearchSourceFault::Malformed),
    ] {
        searched.served.set_search(Answer::ok(body));
        assert_eq!(searched.search().await, Err(fault));
    }
    assert_eq!(searched.served.fetched(), 0);
    assert_eq!(count(&searched.db, "cross_seed_snatches"), 0);
}

// Searches that fail one after another end a sweep; the next has them all.
#[tokio::test]
async fn failures_in_a_row_end_a_sweep() {
    let searched = Searched::new().await;
    for id in 1..=5 {
        searched.holds(id, NAME);
    }
    searched
        .served
        .set_search(Answer::status(StatusCode::UNAUTHORIZED));
    searched.run(SWEEP_EVERY_SECS / 2).await;
    assert_eq!((searched.served.searches(), searched.last()), (3, None));
    searched.served.set_search(Answer::ok(results("")));
    searched.run(SWEEP_EVERY_SECS).await;
    assert_eq!(count(&searched.db, "cross_seed_searches"), 5);
}

// Searches a source always answers the same way end a sweep too, but the
// next goes on after them.
#[tokio::test]
async fn searches_answered_with_a_fault_are_passed_over() {
    let refused = r#"<error code="201" description="Incorrect parameter"/>"#;
    for answer in [
        Answer::status(StatusCode::INTERNAL_SERVER_ERROR),
        Answer::ok("<html></html>"),
        Answer::ok(refused),
    ] {
        let searched = Searched::new().await;
        for id in 1..=5 {
            searched.holds(id, &format!("Name {id}"));
        }
        searched.served.set_search(answer);
        searched.run(SWEEP_EVERY_SECS / 2).await;
        assert_eq!(searched.served.searches(), 3);
        assert_eq!(count(&searched.db, "cross_seed_searches"), 3);
        searched.run(SWEEP_EVERY_SECS).await;
        let asked = searched.served.asked.lock().unwrap();
        let names: Vec<_> = asked.iter().map(Asked::words).collect();
        assert_eq!(names, ["Name 1", "Name 2", "Name 3", "Name 4", "Name 5"]);
    }
}

// Times to come that no clock running on would have left are cut to what they
// may be: a sweep begins, a torrent is searched for again after its three
// days, and a snooze is as long as the longest.
#[tokio::test]
async fn a_clock_set_back_stops_no_search() {
    let far = |searched: &Searched| SqlArg::I64(searched.service.now() + 400 * 86_400);

    let searched = Searched::new().await;
    searched.holds(7, NAME);
    searched.swept();
    execute(
        &searched.db,
        "UPDATE cross_seed_search_source_state SET swept_at = {}",
        vec![far(&searched)],
    );
    let now = searched.service.now();
    assert_eq!(searched.step().await, Step::Asked);
    let swept = searched.state().swept_at.unwrap();
    assert!((now..=searched.service.now()).contains(&swept), "{swept}");

    // The search just made, as if of a year ahead; and then a restart, which
    // takes from it when the source was asked last.
    execute(
        &searched.db,
        "UPDATE cross_seed_searches SET first_at = {}, last_at = {}",
        vec![far(&searched), far(&searched)],
    );
    let mut searched = searched;
    searched.restart().await;
    let now = searched.service.now();
    let ended = JobId(8);
    searched.holds(ended.0, "Another");
    searched.service.searched_sources().await.unwrap();
    searched.service.search_for(ended);
    let Step::Wait(Some(until)) = searched.step().await else {
        panic!("it was asked just now");
    };
    let spaced = searched.service.now() + SEARCH_SPACING_SECS;
    assert!((now..=spaced).contains(&until), "{until}");
    let before = searched.served.searches();
    searched
        .run(SWEEP_EVERY_SECS + SEARCH_AGAIN_SECS + 3_600)
        .await;
    // The other once and again, and the first again.
    assert_eq!(searched.served.searches(), before + 3);

    let searched = Searched::new().await;
    searched.holds(7, NAME);
    searched.swept();
    execute(
        &searched.db,
        "UPDATE cross_seed_search_source_state SET snoozed_until = {}",
        vec![far(&searched)],
    );
    let now = searched.service.now();
    let most = |until: i64| (now..=now + MAX_SNOOZE_SECS + 5).contains(&until);
    assert!(matches!(searched.step().await, Step::Wait(Some(until)) if most(until)));
    let until = searched.state().snoozed_until.unwrap();
    assert!(most(until), "{until}");
    pass(until - searched.service.now()).await;
    assert_eq!(searched.step().await, Step::Asked);
}

// What a source was found to have is not fetched once it is asked at
// another address, nor written on it; the torrent is searched for there.
#[tokio::test]
async fn a_source_edited_is_searched_anew() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    let found = results(&searched.item("a", SIZE));
    searched.served.set_search(Answer::ok(found));
    let source = searched.db.cross_seed_search_source(1).unwrap().unwrap();
    assert_eq!(searched.step().await, Step::Asked);
    searched.edits(edit(template(&searched.elsewhere())));
    // The lane under way still goes by the old one: nothing is asked for.
    pass(SEARCH_SPACING_SECS).await;
    let stop = watch::Sender::new(false);
    searched.service.lane_step(&source, &stop.subscribe()).await;
    assert_eq!((searched.served.fetched(), searched.last()), (0, None));
    searched.run(3 * SEARCH_SPACING_SECS).await;
    assert_eq!(searched.served.searches(), 2);
    assert_eq!(searched.served.fetched(), 1);
    assert!(searched.last().is_some());
}

// With no route saved, or one that is closed, nothing is asked, of the live
// source or of any name server; the torrent waits, with no record made.
#[tokio::test]
async fn no_search_leaves_on_a_route_not_open() {
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    let closed = RoutingPolicy {
        allow_direct: false,
        ..RoutingPolicy::default()
    };
    let runtime = searched.service.inner.handle.proxy_runtime().unwrap();
    for unset in [false, true] {
        if unset {
            execute(&searched.db, "DELETE FROM proxy_routes", vec![]);
        } else {
            searched
                .db
                .save_proxy_routing_policy(Consumer::CrossSeedSearch, &closed)
                .unwrap();
        }
        runtime.reload().await.unwrap();
        assert_eq!(
            searched.service.test_source(1).await,
            Err(SearchSourceFault::NoRoute),
            "unset: {unset}"
        );
        assert_eq!(searched.search().await, Err(SearchSourceFault::NoRoute));
        let until = searched.turns().await.unwrap();
        assert!(until > searched.service.now());
        pass(until - searched.service.now()).await;
    }
    assert!(searched.served.asked.lock().unwrap().is_empty());
    assert_eq!(searched.last(), None);
    // Opened, the same torrent is searched for.
    searched
        .db
        .save_proxy_routing_policy(Consumer::CrossSeedSearch, &RoutingPolicy::default())
        .unwrap();
    runtime.reload().await.unwrap();
    searched.turns().await;
    assert_eq!(searched.served.searches(), 1);
}

// Through a proxy, the source's name is resolved and dialled there alone,
// and with the proxy gone nothing reaches it another way.
#[tokio::test]
async fn a_search_goes_through_its_proxy_or_not_at_all() {
    let served = Searched::new().await;
    let address = served.base.trim_start_matches("http://").parse().unwrap();
    let fixture = super::proxy_routing::Fixture::start(ProxyKind::Socks5, address).await;
    let temp = TempDir::new().unwrap();
    let (service, runtime, feed, _) =
        super::proxy_routing::service(&temp, &fixture, "http://feed.invalid/feed", false);
    let db = service.inner.db.clone();
    db.add_cross_seed_search_source(edit(template("http://feed.invalid")))
        .unwrap();
    // The feed's route is not the search's.
    assert_eq!(
        service.test_source(1).await,
        Err(SearchSourceFault::NoRoute)
    );
    let through = db.proxy_routing_policy(Consumer::Rss(feed.id)).unwrap();
    db.save_proxy_routing_policy(Consumer::CrossSeedSearch, &through)
        .unwrap();
    runtime.reload().await.unwrap();
    assert!(service.test_source(1).await.is_ok());
    assert_eq!(served.served.searches(), 1);
    drop(fixture);
    runtime.reload().await.unwrap();
    pass(SEARCH_SPACING_SECS).await;
    assert!(service.test_source(1).await.is_err());
    assert_eq!(served.served.searches(), 1);
    runtime.stop_all().await;
}

// Turned off, or with no source enabled, a month changes no row and asks
// for nothing: no source has a lane, and nothing is waited for by time.
#[tokio::test]
async fn searches_that_are_off_do_nothing() {
    for enabled in [false, true] {
        let searched = Searched::new().await;
        searched.holds(7, NAME);
        if enabled {
            execute(
                &searched.db,
                "UPDATE cross_seed_search_sources SET enabled = 0",
                vec![],
            );
        } else {
            let mut config = searched.service.inner.config.write().await;
            config.torrent.cross_seed_search = false;
        }
        super::matching::count_writes(&searched.db);
        let running = tokio::spawn({
            let service = searched.service.clone();
            async move { service.run_searches().await }
        });
        for _ in 0..30 {
            pass(SWEEP_EVERY_SECS).await;
        }
        assert_eq!(searched.service.searched_sources().await.unwrap(), []);
        assert!(!running.is_finished());
        assert_eq!(*searched.torrents.heard.borrow(), 0);
        assert_eq!(super::matching::writes(&searched.db), 0);
        assert_eq!(searched.state(), SearchSourceState::default());
        assert!(searched.served.asked.lock().unwrap().is_empty());
        running.abort();
    }
}

// Every event of Weaver's and of what it asks with, its fields spelled out.
#[derive(Clone, Default)]
pub(super) struct Lines(pub(super) Arc<StdMutex<String>>);

impl Visit for Lines {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write;
        writeln!(self.0.lock().unwrap(), "{field}={value:?}").unwrap();
    }
}

impl Subscriber for Lines {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target().starts_with("weaver")
    }
    fn new_span(&self, attributes: &span::Attributes<'_>) -> span::Id {
        attributes.record(&mut self.clone());
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, values: &span::Record<'_>) {
        values.record(&mut self.clone());
    }
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn event(&self, event: &Event<'_>) {
        event.record(&mut self.clone());
    }
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
}

// Neither the secret, a header's value, the body, what is searched for, nor a result's link or guid is
// logged, whatever a source answers. Every thread of the runtime is heard.
#[test]
fn nothing_asked_or_answered_is_logged() {
    let lines = Lines::default();
    let heard = lines.clone();
    // This thread is the runtime's one worker.
    let _here = tracing::subscriber::set_default(lines.clone());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(move || {
            // For as long as the thread runs.
            std::mem::forget(tracing::subscriber::set_default(heard.clone()));
        })
        .build()
        .unwrap();
    runtime.block_on(answers_with_secrets(lines));
}

// A request with a header value and a body of the operator's own.
fn with_secrets(base: &str) -> SearchSourceEdit {
    let headers = [
        ("Content-Type", "text/plain"),
        ("X-Key", "he4dervalue {key}"),
    ];
    SearchSourceEdit {
        method: SearchMethod::Post,
        headers: headers
            .map(|(name, value)| SearchHeader {
                name: name.to_owned(),
                value: value.to_owned(),
            })
            .to_vec(),
        body: Some("b0dytext {query} {key}".to_owned()),
        ..edit(template(base))
    }
}

async fn answers_with_secrets(lines: Lines) {
    let mut said = String::new();
    let status = Answer::status;
    let secret = format!("<rss>{PASSKEY} {KEY}");
    for (search, torrent) in [
        (None, Answer::ok("d4:infodee")),
        (None, status(StatusCode::NOT_FOUND)),
        (None, status(StatusCode::TOO_MANY_REQUESTS)),
        (Some(status(StatusCode::UNAUTHORIZED)), Answer::ok("")),
        (Some(status(StatusCode::TOO_MANY_REQUESTS)), Answer::ok("")),
        (Some(status(StatusCode::BAD_GATEWAY)), Answer::ok("")),
        (Some(Answer::ok(secret)), Answer::ok("")),
    ] {
        let searched = Searched::new().await;
        searched.edits(with_secrets(&searched.base));
        searched.holds(7, NAME);
        let found = Answer::ok(results(&searched.item("a", SIZE)));
        searched.served.set_search(search.unwrap_or(found));
        *searched.served.torrent.lock().unwrap() = torrent;
        searched.run(10 * SEARCH_SPACING_SECS).await;
        assert_eq!(searched.served.searches(), 1);
        searched.service.decide_matched().await;
        // The time between two asks of one source goes by first.
        pass(SEARCH_SPACING_SECS).await;
        if let Err(fault) = searched.service.test_source(1).await {
            said.push_str(&format!("{fault} {fault:?}"));
        }
    }
    // One that never answers, and one that cannot be reached.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gone_at = gone.local_addr().unwrap();
    drop(gone);
    let searched = Searched::new().await;
    searched.edits(with_secrets(&searched.base));
    for (address, fault) in [
        (silent.local_addr().unwrap(), SearchSourceFault::TimedOut),
        (gone_at, SearchSourceFault::Connection),
    ] {
        execute(
            &searched.db,
            "UPDATE cross_seed_search_sources SET url = {}",
            vec![SqlArg::Text(template(&format!(
                "http://{address}/{PASSKEY}"
            )))],
        );
        let service = searched.service.clone();
        pass(SEARCH_SPACING_SECS).await;
        let asked = tokio::spawn(async move { service.test_source(1).await });
        if fault == SearchSourceFault::TimedOut {
            // The request is in: only its time can end it.
            let (_held, _) = silent.accept().await.unwrap();
            pass(60).await;
            assert_eq!(asked.await.unwrap(), Err(fault));
        } else {
            assert_eq!(asked.await.unwrap(), Err(fault));
        }
    }
    let lines = lines.0.lock().unwrap();
    assert!(lines.contains("a search source was searched"), "{lines}");
    assert!(lines.contains("could not be searched"), "{lines}");
    for text in [&*lines, &said] {
        for secret in [
            KEY,
            PASSKEY,
            NAME,
            "Unsaid",
            ".torrent",
            "he4dervalue",
            "b0dytext",
            "t=x",
        ] {
            assert!(!text.contains(secret), "{secret}: {text}");
        }
    }
}

impl Searched {
    async fn now(&self, job_id: Option<u64>) -> SearchNow {
        let job_id = job_id.map(JobId);
        self.service.search_cross_seeds_now(job_id).await.unwrap()
    }
}

// Asked for, a sweep begins at once and not a day after the last, with the
// one asked for first. What was searched for lately is not again, each search
// still waits for the source, and when each was last searched for stays.
#[tokio::test]
async fn a_sweep_asked_for_begins_at_once() {
    let searched = Searched::new().await;
    with_finished_jobs(&searched.service, true).await;
    searched.holds(1, "One");
    searched.run(SEARCH_SPACING_SECS).await;
    assert_eq!(searched.words(0), ["One"]);
    let last = searched.last();
    for (id, name) in [(2, "Two"), (3, "Three"), (4, "Four")] {
        searched.holds(id, name);
    }
    finished_job(&searched.db, 5, "tool-1.2", SIZE);
    // The next is due in a day.
    searched.run(10 * SEARCH_SPACING_SECS).await;
    assert_eq!(searched.served.searches(), 1);

    let began = searched.service.now();
    assert_eq!(searched.now(Some(3)).await, SearchNow::Started);
    assert_eq!(searched.now(Some(5)).await, SearchNow::Started);
    assert_eq!(searched.now(Some(3)).await, SearchNow::Started);
    let mut asked = Vec::new();
    while asked.len() < 4 {
        match searched.step().await {
            Step::Asked => asked.push(searched.service.now()),
            Step::Wait(until) => pass(until.unwrap() - searched.service.now()).await,
        }
    }
    assert!(asked[0] - began < SEARCH_SPACING_SECS, "{asked:?}");
    let spaced = |two: &[i64]| two[1] - two[0] >= SEARCH_SPACING_SECS;
    assert!(asked.windows(2).all(spaced), "{asked:?}");
    assert_eq!(searched.words(1), ["Three", "tool 1 2", "Two", "Four"]);
    searched.run(10 * SEARCH_SPACING_SECS).await;
    assert_eq!(searched.served.searches(), 5);
    let one = read(
        &searched.db,
        "SELECT last_at FROM cross_seed_searches WHERE job_id = 1",
    );
    assert_eq!(Some(one[0].i64("last_at").unwrap()), last);
    // The next sweep is a day from this one.
    assert!(searched.state().swept_at.unwrap() >= began);
}

// Asked for by a rule, a torrent and a finished Usenet job are each searched
// for once with no sweep: not one searched for lately, not one there is not,
// and no other with them. A finished job is none while those are not
// searched for.
#[tokio::test]
async fn jobs_asked_for_are_searched_for_with_no_sweep() {
    let searched = Searched::new().await;
    with_finished_jobs(&searched.service, true).await;
    searched.swept();
    for (id, name) in [(1, "One"), (2, "Two"), (3, "Three")] {
        searched.holds(id, name);
    }
    finished_job(&searched.db, 5, "tool-1.2", SIZE);
    searched.service.searched_sources().await.unwrap();
    let noted = searched.db.note_cross_seed_search(
        searched.asks(1),
        CrossSeedSourceKind::Torrent,
        JobId(2),
        searched.service.now(),
    );
    noted.unwrap();
    let swept_at = searched.state().swept_at;

    let torrent = |id| (CrossSeedSourceKind::Torrent, JobId(id));
    let job = (CrossSeedSourceKind::Usenet, JobId(5));
    let asked = [torrent(3), job, torrent(2), torrent(9), torrent(3)];
    let came = searched.service.search_cross_seeds_for(&asked).await;
    assert_eq!(came.unwrap(), SearchNow::Started);
    searched.run(10 * SEARCH_SPACING_SECS).await;
    assert_eq!(searched.words(0), ["Three", "tool 1 2"]);
    assert_eq!(searched.state().swept_at, swept_at);

    with_finished_jobs(&searched.service, false).await;
    let came = searched.service.search_cross_seeds_for(&[job]).await;
    assert_eq!(came.unwrap(), SearchNow::NotSearchedFor);
    let came = searched.service.search_cross_seeds_for(&[]).await;
    assert_eq!(came.unwrap(), SearchNow::NotSearchedFor);
    let mut config = searched.service.inner.config.write().await;
    config.torrent.cross_seed_search = false;
    drop(config);
    let came = searched.service.search_cross_seeds_for(&[torrent(1)]).await;
    assert_eq!(came.unwrap(), SearchNow::Off);
    assert_eq!(searched.served.searches(), 2);
}

// Asked for, nothing is asked of a source that is left alone, until it may
// be.
#[tokio::test]
async fn a_sweep_asked_for_waits_out_a_snooze() {
    let searched = Searched::new().await;
    searched.swept();
    searched.holds(1, "One");
    let until = searched.service.now() + 7_200;
    let snoozed = searched
        .db
        .snooze_cross_seed_search_source(searched.asks(1), until);
    snoozed.unwrap();
    searched.service.searched_sources().await.unwrap();
    assert_eq!(searched.now(Some(1)).await, SearchNow::Started);
    assert_eq!(searched.step().await, Step::Wait(Some(until)));
    assert_eq!(searched.served.requests(), 0);
    pass(until - searched.service.now()).await;
    assert_eq!(searched.step().await, Step::Asked);
    assert_eq!(searched.words(0), ["One"]);
}

// The worker that waits for its next sweep is woken by it, and nobody that
// asks waits for the search.
#[tokio::test]
async fn a_sweep_asked_for_wakes_the_worker() {
    let searched = Searched::new().await;
    searched.swept();
    let running = tokio::spawn({
        let service = searched.service.clone();
        async move { service.run_searches().await }
    });
    let mut heard = searched.torrents.heard.subscribe();
    heard.wait_for(|heard| *heard == 1).await.unwrap();
    searched.holds(1, "One");
    assert_eq!(searched.now(None).await, SearchNow::Started);
    searched.served.searched(1).await;
    assert_eq!(searched.words(0), ["One"]);
    running.abort();
}

// Why nothing is searched is told: that it is off, that there is no source,
// that the job is none that is searched for, or that it is not due.
#[tokio::test]
async fn a_sweep_that_cannot_be_is_told_why() {
    let searched = Searched::new().await;
    searched.swept();
    searched.holds(1, "One");
    finished_job(&searched.db, 2, "tool-1.2", SIZE);
    searched.service.searched_sources().await.unwrap();
    // One there is not, and a finished job while those are not searched for.
    for id in [9, 2] {
        assert_eq!(searched.now(Some(id)).await, SearchNow::NotSearchedFor);
    }
    let now = searched.service.now();
    let noted = searched.db.note_cross_seed_search(
        searched.asks(1),
        CrossSeedSourceKind::Torrent,
        JobId(1),
        now,
    );
    noted.unwrap();
    assert_eq!(searched.now(Some(1)).await, SearchNow::NotDue);
    // Due on another source, it is asked there alone.
    let second = searched.source(true);
    assert_eq!(searched.now(Some(1)).await, SearchNow::Started);
    execute(
        &searched.db,
        &format!("DELETE FROM cross_seed_search_sources WHERE id = {second}"),
        vec![],
    );
    execute(
        &searched.db,
        "UPDATE cross_seed_search_sources SET enabled = 0",
        vec![],
    );
    assert_eq!(searched.now(None).await, SearchNow::NoSource);
    let mut config = searched.service.inner.config.write().await;
    config.torrent.cross_seed_search = false;
    drop(config);
    assert_eq!(searched.now(None).await, SearchNow::Off);
    assert_eq!(searched.served.requests(), 0);
}

// With cross-seeding off, or in a build without it or without search sources,
// no source is asked for anything, be it a sweep, a job asked for or a test,
// and it is said why.
#[tokio::test]
async fn no_source_is_asked_without_a_part_of_the_search() {
    use CrossSeedingRefusal::{LeftOut, Off};
    use SearchSources::Built;
    use SearchingRefusal::CrossSeeding as Refused;

    let not_in_build = SearchNow::NotInBuild;
    asks_no_source(CrossSeeding::LeftOut, true, Built, not_in_build, |why| {
        matches!(why, Refused(LeftOut))
    })
    .await;
    asks_no_source(
        CrossSeeding::Built,
        false,
        Built,
        SearchNow::CrossSeedingOff,
        |why| matches!(why, Refused(Off)),
    )
    .await;
    asks_no_source(
        CrossSeeding::Built,
        true,
        SearchSources::LeftOut,
        not_in_build,
        |why| matches!(why, SearchingRefusal::SearchSources(_)),
    )
    .await;
}

async fn asks_no_source(
    cross_seeding: CrossSeeding,
    enabled: bool,
    search_sources: SearchSources,
    said: SearchNow,
    refused: impl Fn(SearchingRefusal) -> bool,
) {
    let searched = Searched::new().await;
    searched.holds(1, "One");
    {
        let mut config = searched.service.inner.config.write().await;
        let torrent = crate::settings::TorrentConfig {
            cross_seed_enabled: enabled,
            ..config.torrent.clone()
        };
        config.torrent = torrent.under(cross_seeding, search_sources);
    }
    super::matching::count_writes(&searched.db);
    assert_eq!(searched.service.searched_sources().await.unwrap(), []);
    for job in [None, Some(1)] {
        assert_eq!(searched.now(job).await, said);
    }
    let tested = searched.service.test_source(1).await;
    match tested {
        Err(SearchSourceFault::MayNot(why)) => assert!(refused(why), "{why:?}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(super::matching::writes(&searched.db), 0);
    assert_eq!(searched.served.requests(), 0);
}
