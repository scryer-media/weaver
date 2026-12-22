// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// When an indexer is asked for the torrents held here, and what of it is
// told, on the service's own clock and against an indexer of this process.

use std::collections::{BTreeMap, HashMap};

use axum::extract::{Query, Request};
use axum::middleware::{self, Next};
use axum::response::Redirect;
use tokio::sync::{broadcast, watch};
use tracing::field::{Field, Visit};
use tracing::{Event, Metadata, Subscriber, span};
use weaver_server_composition::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};

use super::*;
use crate::SchedulerError;
use crate::ingest::TorrentFetchError;
use crate::ingest::busy_host::{Host, MAX_BUSY_SECS, MAX_SNOOZE_SECS, SNOOZE_SECS};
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
    CAPS_KEPT_SECS, IndexerFault, MAX_FETCHES, MOST_BUSY, SEARCH_AGAIN_SECS, SEARCH_SPACING_SECS,
    SEARCHED_FOR_SECS, SWEEP_EVERY_SECS, SWEEP_SEARCHEES, Step, Turn,
};
use crate::rss::torznab::parse_caps;
use crate::torrents::cross_seed::Reached;
use crate::torrents::indexers::{
    AskedIndexer, CrossSeedIndexers, IndexerEdit, IndexerState, KeyEdit, Searchee,
};
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, Snatch, SnatchDecision, SnatchKey, SnatchState,
};
use crate::torrents::title_key::title_args;

const SIZE: u64 = 100_000;
const KEY: &str = "an1ndexerkey";
const PASSKEY: &str = "5ecre7pa55key";
const NAME: &str = "Unsaid Name";
const CAPS: &str = r#"<caps><searching><search available="yes" supportedParams="q"/>
    <tv-search available="yes" supportedParams="q,season,ep,tvdbid"/>
    <movie-search available="no" supportedParams="q"/></searching></caps>"#;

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

fn execute(db: &Database, sql: &str, args: Vec<SqlArg>) {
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

type Params = HashMap<String, String>;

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

// What the indexer answers, and what it was asked.
struct Served {
    caps: StdMutex<Answer>,
    search: StdMutex<Answer>,
    torrent: StdMutex<Answer>,
    asked: StdMutex<Vec<Params>>,
    searches: watch::Sender<usize>,
    fetched: AtomicUsize,
    // Where a request to its address goes on to, by name.
    sent_on: StdMutex<Option<String>>,
}

impl Served {
    fn api(&self, asked: Params) -> Response {
        let search = asked["t"] != "caps";
        self.asked.lock().unwrap().push(asked);
        if !search {
            return self.caps.lock().unwrap().give();
        }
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

    fn caps_asked(&self) -> usize {
        let asked = self.asked.lock().unwrap();
        asked.iter().filter(|asked| asked["t"] == "caps").count()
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
        r#"<?xml version="1.0"?><rss version="2.0"
            xmlns:torznab="http://torznab.com/schemas/2015/feed"><channel>{items}</channel></rss>"#
    )
    .into_bytes()
}

fn host_at(base: &str) -> Host {
    Host::of(&reqwest::Url::parse(base).unwrap()).unwrap()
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
    // One indexer, searches on and routed, and no torrent.
    async fn new() -> Self {
        let served = Arc::new(Served {
            caps: StdMutex::new(Answer::ok(CAPS)),
            search: StdMutex::new(Answer::ok(results(""))),
            torrent: StdMutex::new(Answer::ok("d4:infodee")),
            asked: StdMutex::default(),
            searches: watch::Sender::new(0),
            fetched: AtomicUsize::new(0),
            sent_on: StdMutex::default(),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (api, dl) = (Arc::clone(&served), Arc::clone(&served));
        let sends = Arc::clone(&served);
        let app = Router::new()
            .route(
                "/api",
                get(move |Query(asked): Query<Params>| async move { api.api(asked) }),
            )
            .fallback(get(move || async move {
                dl.fetched.fetch_add(1, Ordering::SeqCst);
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
        searched.indexer(true);
        searched
    }

    // The same, with what the indexer answers known.
    async fn known() -> Self {
        let searched = Self::new().await;
        searched.knows_caps(1);
        searched
    }

    fn knows_caps(&self, id: u32) {
        let caps = parse_caps(CAPS.as_bytes()).unwrap();
        let now = self.service.now();
        self.db
            .keep_cross_seed_caps(self.asks(id), caps, now)
            .unwrap();
    }

    fn asks(&self, id: u32) -> AskedIndexer {
        self.db.cross_seed_indexer(id).unwrap().unwrap().asked()
    }

    // The sweep of the first indexer is over: only what ends is searched for.
    fn swept(&self) {
        let now = self.service.now();
        self.db.begin_cross_seed_sweep(self.asks(1), now).unwrap();
    }

    // Where the same server is another host.
    fn elsewhere(&self) -> String {
        self.base.replace("127.0.0.1", "localhost")
    }

    // Whether the server at `base` is one to ask for no .torrent now.
    fn is_busy(&self, base: &str) -> bool {
        let host = host_at(base);
        self.service.inner.searching.busy_for(&host).is_some()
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

    fn indexer(&self, enabled: bool) -> u32 {
        let edit = IndexerEdit {
            name: "An indexer".to_owned(),
            url: format!("{}/api", self.base),
            api_key: KeyEdit::Set(KEY.to_owned()),
            enabled,
            categories: vec![5000, 2000],
        };
        self.db.add_cross_seed_indexer(edit).unwrap().unwrap()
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
            origin: CrossSeedOrigin::Indexer,
            origin_id: 1,
            guid_hash: guid_hash(&self.link(name)),
        }
    }

    fn snatch(&self, name: &str) -> Option<Snatch> {
        self.db.snatch(self.key(name)).unwrap()
    }

    fn state(&self) -> IndexerState {
        self.db.cross_seed_indexer_state(1).unwrap()
    }

    fn last(&self) -> Option<i64> {
        self.db.last_cross_seed_search(1).unwrap()
    }

    // A turn of the first indexer's lane.
    async fn step(&self) -> Step {
        self.step_until(false).await
    }

    // The same, told to stop meanwhile or not.
    async fn step_until(&self, stopped: bool) -> Step {
        let indexers = match self.service.searched_indexers().await {
            Ok(indexers) if !indexers.is_empty() => indexers,
            other => panic!("no indexer is searched: {other:?}"),
        };
        let stop = watch::Sender::new(stopped);
        self.service
            .lane_step(&indexers[0], &stop.subscribe())
            .await
    }

    // The same, with the indexers read before.
    async fn lane_step(&self) -> Step {
        let indexer = self.db.cross_seed_indexer(1).unwrap().unwrap();
        let stop = watch::Sender::new(false);
        self.service.lane_step(&indexer, &stop.subscribe()).await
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
    // fetch from the indexer.
    async fn search(&self) -> Result<usize, IndexerFault> {
        let indexer = self.db.cross_seed_indexer(1).unwrap().unwrap();
        let searchee = Searchee {
            job_id: JobId(7),
            name: NAME.to_owned(),
            total: SIZE,
        };
        let stop = watch::Sender::new(false);
        let caps = parse_caps(CAPS.as_bytes()).unwrap();
        let mut turn = Turn::new(&self.service, 1, 0);
        self.service
            .search(&indexer, caps, &searchee, &stop.subscribe(), &mut turn)
            .await
            .map(|found| found.left.len())
            .map_err(|failed| failed.fault)
    }
}

// Moves the service's clock on, with nothing in flight to be timed out.
async fn pass(secs: i64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(secs.max(0) as u64)).await;
    tokio::time::resume();
}

// What an indexer answers is read once, and a torrent is searched for by its
// name as it is, within the categories saved: whatever kinds of search the
// indexer has, and whatever the name may mean. Only that of a torrent of one
// file goes without what the file's ends in.
#[tokio::test]
async fn a_search_goes_by_the_caps_read_once() {
    let mut searched = Searched::new().await;
    searched.holds(1, "The.Show.S01E02.1080p.WEB-GRP");
    let of_file = "The.Film.2020.1080p.BluRay.x264-GRP.mkv";
    searched.holds_of(2, of_file, Some(of_file));
    searched.holds(3, "Some.Tool.Live");
    searched.run(3 * SEARCH_SPACING_SECS).await;
    searched.restart().await;
    searched.run(3 * SEARCH_SPACING_SECS).await;
    let asked = std::mem::take(&mut *searched.served.asked.lock().unwrap());
    let kinds: Vec<_> = asked.iter().map(|asked| asked["t"].as_str()).collect();
    assert_eq!(kinds, ["caps", "search", "search", "search"], "{asked:?}");
    for asked in &asked {
        assert_eq!(asked["apikey"], KEY);
    }
    for (asked, words) in asked[1..].iter().zip([
        "The Show S01E02 1080p WEB GRP",
        "The Film 2020 1080p BluRay x264 GRP",
        "Some Tool Live",
    ]) {
        let mut said: Vec<_> = asked.keys().map(|name| &**name).collect();
        said.sort_unstable();
        assert_eq!(said, ["apikey", "cat", "q", "t"]);
        assert_eq!((&*asked["q"], &*asked["cat"]), (words, "2000,5000"));
    }
    // They are read again once they are old.
    pass(CAPS_KEPT_SECS).await;
    searched.step().await;
    assert_eq!(searched.served.caps_asked(), 1);
}

#[tokio::test]
async fn an_indexer_that_answers_no_search_is_asked_for_none() {
    let searched = Searched::new().await;
    searched.holds(1, NAME);
    let none = CAPS.replacen("yes", "no", 1);
    *searched.served.caps.lock().unwrap() = Answer::ok(none);
    assert_eq!(
        searched.service.test_indexer(1).await,
        Err(IndexerFault::NoSearch)
    );
    searched.run(SWEEP_EVERY_SECS / 2).await;
    assert_eq!((searched.served.searches(), searched.last()), (0, None));
}

// A torrent whose download ends is searched for at once on every enabled
// indexer, and on none once searches are turned off.
#[tokio::test]
async fn a_torrent_that_ends_is_searched_for_at_once() {
    let searched = Searched::new().await;
    let second = searched.indexer(true);
    searched.indexer(false);
    // Neither sweep is due: what is searched for is what ended.
    for id in [1, second] {
        let (asks, now) = (searched.asks(id), searched.service.now());
        searched.db.begin_cross_seed_sweep(asks, now).unwrap();
        searched.knows_caps(id);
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
        "SELECT indexer_id FROM cross_seed_searches ORDER BY indexer_id",
    );
    let noted: Vec<_> = noted
        .iter()
        .map(|row| row.i64("indexer_id").unwrap())
        .collect();
    assert_eq!(noted, [1, i64::from(second)]);
    assert_eq!(searched.served.searches(), 2);
    running.abort();
}

// Whatever an indexer is asked for, it is asked thirty seconds after the
// last: what it answers, a search, and a .torrent on its own host.
#[tokio::test]
async fn an_indexer_is_asked_once_in_thirty_seconds() {
    let searched = Searched::new().await;
    searched.swept();
    searched.holds(1, "One");
    searched.holds(2, "Two");
    let one = results(&(searched.item("a", SIZE) + &searched.item("b", SIZE)));
    searched.served.set_search(Answer::ok(one));
    searched.service.searched_indexers().await.unwrap();
    for id in [1, 2] {
        searched.service.search_for(JobId(id));
    }
    let mut kinds = Vec::new();
    for made in 1..=5 {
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
    assert_eq!(kinds, [(0, 0), (1, 0), (0, 1), (0, 1), (1, 0)]);
    let asked = searched.served.asked.lock().unwrap();
    let names: Vec<_> = asked.iter().filter_map(|asked| asked.get("q")).collect();
    assert_eq!(names, ["One", "Two"]);
}

// To try an indexer out is a request to it like any other: the lane waits
// for it, and it for the lane.
#[tokio::test]
async fn trying_an_indexer_out_waits_its_turn() {
    let searched = Searched::known().await;
    searched.holds(1, "One");
    let began = searched.service.now();
    assert!(searched.service.test_indexer(1).await.is_ok());
    let Step::Wait(Some(until)) = searched.step().await else {
        panic!("the search waits");
    };
    assert!(until >= began + SEARCH_SPACING_SECS, "{until}");
    pass(until - searched.service.now()).await;
    assert_eq!(searched.step().await, Step::Asked);
    assert_eq!(searched.served.requests(), 2);
    // With the clock held, only what waits moves it on.
    tokio::time::pause();
    let mut test = std::pin::pin!(searched.service.test_indexer(1));
    tokio::select! {
        came = &mut test => panic!("it did not wait: {came:?}"),
        () = tokio::time::sleep(Duration::from_secs(SEARCH_SPACING_SECS as u64 - 2)) => {}
    }
    assert_eq!(searched.served.requests(), 2);
    tokio::time::resume();
    pass(3).await;
    assert!(test.await.is_ok());
    assert_eq!(searched.served.requests(), 3);
}

// Results on other hosts are fetched with their search, and wait for no turn
// of the indexer.
#[tokio::test]
async fn results_on_other_hosts_wait_for_no_turn() {
    let searched = Searched::known().await;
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

    let searched = Searched::known().await;
    searched.holds(7, NAME);
    let elsewhere = results(&(searched.item("a", SIZE) + &searched.item("b", SIZE)));
    let elsewhere = String::from_utf8(elsewhere).unwrap();
    let elsewhere = elsewhere.replace(&searched.base, &searched.elsewhere());
    searched.served.set_search(Answer::ok(elsewhere));
    assert_eq!(searched.step().await, Step::Asked);
    assert_eq!(searched.served.fetched(), 2);
}

// Another host that was asked too much says nothing of the indexer, nor of
// the result asked for: that is put off, and its torrent searched for again.
#[tokio::test]
async fn another_host_does_not_snooze_an_indexer() {
    let searched = Searched::known().await;
    searched.holds(7, NAME);
    let guid = format!("{}/x.torrent", searched.elsewhere());
    let one = searched.item("x", SIZE).replace(&searched.link("x"), &guid);
    searched.served.set_search(Answer::ok(results(&one)));
    *searched.served.torrent.lock().unwrap() = Answer {
        retry_after: Some("7200".to_owned()),
        ..Answer::status(StatusCode::TOO_MANY_REQUESTS)
    };
    searched.step().await;
    assert_eq!(searched.served.fetched(), 1);
    assert_eq!(searched.state().snoozed_until, None);
    assert_eq!(searched.last(), None);
    let key = SnatchKey {
        origin: CrossSeedOrigin::Indexer,
        origin_id: 1,
        guid_hash: guid_hash(&guid),
    };
    let put_off = searched.db.snatch(key).unwrap().unwrap();
    assert_eq!((put_off.state, put_off.attempts), (SnatchState::Failed, 0));
    assert_eq!(put_off.next_attempt_at, Some(searched.service.now()));
}

// Another host that says so is asked for no result by any lane for as long as
// it says, a sweep begun meanwhile or not, and no longer than a day: of those
// not asked for nothing is noted.
#[tokio::test]
async fn another_host_asked_too_much_is_left_alone_as_long_as_it_says() {
    let too_much = StatusCode::TOO_MANY_REQUESTS;
    let unavailable = StatusCode::SERVICE_UNAVAILABLE;
    for (status, said, waits) in [
        (too_much, Some("7200"), 7_200),
        (too_much, None, SNOOZE_SECS),
        (unavailable, Some("7200"), 7_200),
        (unavailable, Some("9999999"), MAX_BUSY_SECS),
    ] {
        let searched = Searched::known().await;
        searched.swept();
        assert_eq!(searched.indexer(true), 2);
        searched.knows_caps(2);
        let asks = searched.asks(2);
        let now = searched.service.now();
        searched.db.begin_cross_seed_sweep(asks, now).unwrap();
        for id in 7..=10 {
            searched.holds(id, NAME);
        }
        let two = searched.item("a", SIZE) + &searched.item("b", SIZE);
        let two = two.replace(&searched.base, &searched.elsewhere());
        searched.served.set_search(Answer::ok(results(&two)));
        *searched.served.torrent.lock().unwrap() = Answer {
            retry_after: said.map(str::to_owned),
            ..Answer::status(status)
        };
        // Told an hour before the sweeps are due.
        pass(SWEEP_EVERY_SECS - 3_600).await;
        let indexers = searched.service.searched_indexers().await.unwrap();
        searched.service.search_for(JobId(7));
        let stop = watch::Sender::new(false);
        let told = searched.service.now();
        for indexer in &indexers {
            let stop = stop.subscribe();
            let step = searched.service.lane_step(indexer, &stop).await;
            assert_eq!(step, Step::Asked);
        }
        assert_eq!(searched.served.searches(), 2);
        assert_eq!(searched.served.fetched(), 1, "{status} {said:?}");
        assert_eq!(count(&searched.db, "cross_seed_snatches"), 1);
        *searched.served.torrent.lock().unwrap() = Answer::ok("d4:infodee");
        for (at, fetched) in [(waits - 60, 1), (waits + 60, 3)] {
            pass(told + at - searched.service.now()).await;
            // Another of the sweep, or that ended, finds the same.
            for id in 7..=10 {
                execute(&searched.db, "DELETE FROM cross_seed_searches", vec![]);
                searched.service.search_for(JobId(id));
            }
            assert_eq!(searched.step().await, Step::Asked);
            assert_eq!(searched.served.fetched(), fetched, "{status} {said:?} {at}");
        }
    }
}

// The hosts remembered are bounded: the one that would be asked first is let
// go, and one that says so twice is held for the longer.
#[tokio::test]
async fn the_hosts_asked_too_much_are_bounded() {
    let searched = Searched::known().await;
    let searching = &searched.service.inner.searching;
    let now = tokio::time::Instant::now();
    let host = |at: usize| host_at(&format!("http://{at}.test"));
    for at in 0..=MOST_BUSY {
        let until = now + Duration::from_secs(3_600 + at as u64);
        searching.note_busy(host(at), until);
        searching.note_busy(host(at), now + Duration::from_secs(60));
    }
    let busy = (0..=MOST_BUSY).filter(|at| searching.busy_for(&host(*at)).is_some());
    assert_eq!(busy.count(), MOST_BUSY);
    assert_eq!(searching.busy_for(&host(0)), None);
}

// What is not asked for, its host being left alone, leaves the torrent to be
// searched for again: the next sweep finds it.
#[tokio::test]
async fn a_result_a_busy_host_keeps_is_found_by_the_next_sweep() {
    // With a result of the indexer's own among them, and with none; one at a
    // host that may be asked comes after them.
    for own in [0, 1] {
        let searched = Searched::known().await;
        let other = Searched::known().await;
        searched.swept();
        searched.holds(7, NAME);
        let elsewhere = ["a", "b", "c"]
            .map(|name| searched.item(name, SIZE))
            .concat();
        let elsewhere = elsewhere.replace(&searched.base, &searched.elsewhere());
        let last = other.item("e", SIZE);
        let last = last.replace(&other.base, &other.elsewhere());
        let found = elsewhere + &last + &searched.item("d", SIZE).repeat(own);
        searched.served.set_search(Answer::ok(results(&found)));
        let until = tokio::time::Instant::now() + Duration::from_secs(3_600);
        let busy = host_at(&searched.elsewhere());
        searched.service.inner.searching.note_busy(busy, until);
        searched.service.searched_indexers().await.unwrap();
        searched.service.search_for(JobId(7));
        searched.run(2 * 3_600).await;
        assert_eq!((searched.served.searches(), searched.last()), (1, None));
        assert_eq!(searched.served.fetched(), own);
        assert_eq!(other.served.fetched(), 1);

        searched.run(SWEEP_EVERY_SECS).await;
        assert_eq!(searched.served.searches(), 2);
        assert_eq!(searched.served.fetched(), own + 3);
        assert!(searched.last().is_some());
        assert_eq!(other.served.fetched(), 1);
        assert_eq!(count(&searched.db, "cross_seed_snatches"), own as i64 + 4);
    }
}

// Nor is the result whose own request was told so lost: it is put off as
// those after it are, and all are fetched once the host may be asked. So is
// one the indexer's own link was sent on for, each being asked for.
#[tokio::test]
async fn a_result_told_to_wait_is_found_by_the_next_sweep() {
    for sent_on in [false, true] {
        let searched = Searched::known().await;
        searched.swept();
        searched.holds(7, NAME);
        searched.sends_on(sent_on);
        let mut found = ["a", "b", "c"]
            .map(|name| searched.item(name, SIZE))
            .concat();
        if !sent_on {
            found = found.replace(&searched.base, &searched.elsewhere());
        }
        searched.served.set_search(Answer::ok(results(&found)));
        *searched.served.torrent.lock().unwrap() = Answer {
            retry_after: Some("60".to_owned()),
            ..Answer::status(StatusCode::TOO_MANY_REQUESTS)
        };
        searched.service.searched_indexers().await.unwrap();
        searched.service.search_for(JobId(7));
        searched.run(3_600).await;
        let refused = if sent_on { 3 } else { 1 };
        assert_eq!((searched.served.searches(), searched.last()), (1, None));
        assert_eq!(searched.served.fetched(), refused);
        assert_eq!(count(&searched.db, "cross_seed_snatches"), refused as i64);
        assert!(!searched.is_busy(&searched.elsewhere()));

        *searched.served.torrent.lock().unwrap() = Answer::ok("d4:infodee");
        searched.run(SWEEP_EVERY_SECS).await;
        assert_eq!(searched.served.searches(), 2);
        assert_eq!(searched.served.fetched(), refused + 3);
        assert!(searched.last().is_some());
        let fetched = read(
            &searched.db,
            "SELECT attempts FROM cross_seed_snatches WHERE state = 'fetched'",
        );
        // The request put off was not counted.
        let attempts = fetched.iter().map(|row| row.i64("attempts").unwrap());
        assert_eq!(attempts.collect::<Vec<_>>(), [1, 1, 1]);

        // None is asked for again.
        searched.run(4 * SWEEP_EVERY_SECS).await;
        assert_eq!(searched.served.fetched(), refused + 3);
    }
}

// Two indexers behind one address: what one is told, asked for a result of
// its own, holds itself and not the other. Nor does what is said of that
// address elsewhere hold either.
#[tokio::test]
async fn indexers_at_one_address_do_not_hold_each_other() {
    let searched = Searched::known().await;
    assert_eq!(searched.indexer(true), 2);
    searched.knows_caps(2);
    let now = searched.service.now();
    for id in [1, 2] {
        let asks = searched.asks(id);
        searched.db.begin_cross_seed_sweep(asks, now).unwrap();
    }
    searched.holds(7, NAME);
    let one = results(&searched.item("a", SIZE));
    searched.served.set_search(Answer::ok(one));
    let indexers = searched.service.searched_indexers().await.unwrap();
    searched.service.search_for(JobId(7));
    let stop = watch::Sender::new(false);
    let step = async |at: usize| {
        let stop = stop.subscribe();
        searched.service.lane_step(&indexers[at], &stop).await
    };
    for at in [0, 1] {
        assert_eq!(step(at).await, Step::Asked);
    }
    *searched.served.torrent.lock().unwrap() = Answer {
        retry_after: Some("7200".to_owned()),
        ..Answer::status(StatusCode::TOO_MANY_REQUESTS)
    };
    pass(SEARCH_SPACING_SECS).await;
    step(0).await;
    assert_eq!(searched.served.fetched(), 1);
    let snoozed = |id| {
        searched
            .db
            .cross_seed_indexer_state(id)
            .unwrap()
            .snoozed_until
    };
    assert!(snoozed(1).is_some());
    assert!(!searched.is_busy(&searched.base));

    let until = tokio::time::Instant::now() + Duration::from_secs(7_200);
    let busy = host_at(&searched.base);
    searched.service.inner.searching.note_busy(busy, until);
    *searched.served.torrent.lock().unwrap() = Answer::ok("d4:infodee");
    assert_eq!(step(1).await, Step::Asked);
    assert_eq!(searched.served.fetched(), 2);
    assert_eq!(snoozed(2), None);
}

// One name's ports are hosts apart, an indexer's own among them.
#[tokio::test]
async fn a_busy_port_holds_no_other() {
    let searched = Searched::known().await;
    let other = Searched::known().await;
    searched.holds(7, NAME);
    let there = searched.item("a", SIZE) + &searched.item("b", SIZE);
    let there = there.replace(&searched.base, &other.base);
    let found = results(&(there + &searched.item("c", SIZE)));
    searched.served.set_search(Answer::ok(found));
    *other.served.torrent.lock().unwrap() = Answer::status(StatusCode::TOO_MANY_REQUESTS);
    searched.run(5 * SEARCH_SPACING_SECS).await;
    assert_eq!((other.served.fetched(), searched.served.fetched()), (1, 1));
    assert!(searched.is_busy(&other.base));
    assert!(!searched.is_busy(&searched.base));
    assert_eq!(searched.state().snoozed_until, None);
    // A port a scheme implies is that port.
    let [plain, said, tls] = ["http://a.test", "http://a.test:80", "https://a.test"].map(host_at);
    assert_eq!(plain, said);
    assert_ne!(plain, tls);
}

// What another host says of a request sent on to it is of that host: the
// link's own is still asked.
#[tokio::test]
async fn a_host_that_sends_on_is_not_the_one_asked_too_much() {
    let searched = Searched::known().await;
    searched.holds(7, NAME);
    let two = searched.item("a", SIZE) + &searched.item("b", SIZE);
    searched.served.set_search(Answer::ok(results(&two)));
    *searched.served.torrent.lock().unwrap() = Answer {
        retry_after: Some("7200".to_owned()),
        ..Answer::status(StatusCode::TOO_MANY_REQUESTS)
    };
    searched.sends_on(true);
    searched.run(3 * SEARCH_SPACING_SECS).await;
    assert_eq!(searched.served.fetched(), 2);
    assert_eq!(searched.state().snoozed_until, None);
    assert!(searched.is_busy(&searched.elsewhere()));
    assert!(!searched.is_busy(&searched.base));
}

// A search sent on to another host that has no answer to it says nothing of
// the indexer, nor of the torrent: that is searched for again. One it does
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
        let searched = Searched::known().await;
        searched.holds(7, NAME);
        searched.sends_on(true);
        searched.served.set_search(answer);
        assert_eq!(searched.step().await, Step::Asked);
        assert_eq!((searched.served.searches(), searched.last()), (1, None));
        assert_eq!(searched.state().snoozed_until, None);
        assert!(!searched.is_busy(&searched.elsewhere()));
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
    let searched = Searched::known().await;
    searched.swept();
    // It has nothing to search for.
    searched.holds(1, "");
    searched.holds(2, "Two");
    searched.service.searched_indexers().await.unwrap();
    let url = |url: &str| {
        let url = SqlArg::Text(url.to_owned());
        execute(
            &searched.db,
            "UPDATE cross_seed_indexers SET url = {}",
            vec![url],
        );
    };
    url("no URL");
    for _ in 0..2 {
        assert_eq!(
            searched.service.test_indexer(1).await,
            Err(IndexerFault::Url)
        );
    }
    // Nor is a search that cannot be made followed by the next at once.
    searched.service.search_for(JobId(2));
    assert!(matches!(searched.step().await, Step::Wait(Some(_))));
    url(&format!("{}/api", searched.base));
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
    let searched = Searched::known().await;
    searched.holds(7, NAME);
    searched.service.searched_indexers().await.unwrap();
    let service = searched.service.clone();
    let test = tokio::spawn(async move { service.test_indexer(1).await });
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
    let searched = Searched::known().await;
    searched.holds(7, NAME);
    let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let guid = format!("http://{}/x.torrent", gone.local_addr().unwrap());
    drop(gone);
    let one = searched.item("x", SIZE).replace(&searched.link("x"), &guid);
    searched.served.set_search(Answer::ok(results(&one)));
    searched.run(SEARCHED_FOR_SECS).await;
    assert!(searched.served.searches() >= 4);
    let key = SnatchKey {
        origin: CrossSeedOrigin::Indexer,
        origin_id: 1,
        guid_hash: guid_hash(&guid),
    };
    let unsent = searched.db.snatch(key).unwrap().unwrap();
    assert_eq!((unsent.state, unsent.attempts), (SnatchState::Failed, 0));
}

// A torrent whose download ended is not lost to a read that fails.
#[tokio::test]
async fn a_torrent_that_ends_outlasts_a_failed_read() {
    let searched = Searched::known().await;
    searched.swept();
    searched.holds(7, NAME);
    searched.service.searched_indexers().await.unwrap();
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
    assert_eq!(asked.last().unwrap()["q"], format!("Name {all}"));
}

// An indexer asked too much is left alone for as long as it says, or an
// hour, a restart between; then the same torrent is searched for.
#[tokio::test]
async fn an_indexer_asked_too_much_is_left_alone() {
    for (said, waits) in [
        (Some("7200".to_owned()), 7_200),
        (None, SNOOZE_SECS),
        (Some("not a time".to_owned()), SNOOZE_SECS),
    ] {
        let mut searched = Searched::known().await;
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
        // It was asked for no .torrent: what else is at its host is asked.
        assert!(!searched.is_busy(&searched.base));

        searched.served.set_search(Answer::ok(results("")));
        searched.restart().await;
        assert_eq!(
            searched.service.test_indexer(1).await,
            Err(IndexerFault::Snoozed(until))
        );
        // The restart ended the sweep; what ends its download waits.
        searched.service.searched_indexers().await.unwrap();
        searched.service.search_for(JobId(7));
        assert_eq!(searched.step().await, Step::Wait(Some(until)));
        assert_eq!(searched.served.searches(), 1);
        pass(until - searched.service.now()).await;
        assert_eq!(searched.step().await, Step::Asked);
        assert_eq!(searched.served.searches(), 2);
        assert!(searched.last().is_some());
    }
}

// A time to be asked again may be a date, on any refusal, and an error an
// indexer words itself counts as its status would.
#[tokio::test]
async fn too_much_is_said_in_more_than_one_way() {
    let searched = Searched::known().await;
    let until = searched.service.now() + 5_000;
    let date = chrono::DateTime::from_timestamp(until, 0).unwrap();
    searched.served.set_search(Answer {
        retry_after: Some(date.format("%a, %d %b %Y %H:%M:%S GMT").to_string()),
        ..Answer::status(StatusCode::SERVICE_UNAVAILABLE)
    });
    assert_eq!(searched.search().await, Err(IndexerFault::RateLimited));
    assert_eq!(searched.state().snoozed_until, Some(until));
    let error = r#"<error code="500" description="Request limit reached"/>"#;
    searched.served.set_search(Answer::ok(error));
    pass(5_000).await;
    let began = searched.service.now();
    assert_eq!(searched.search().await, Err(IndexerFault::RateLimited));
    assert!(searched.state().snoozed_until.unwrap() >= began + SNOOZE_SECS);
}

// A result of the torrent's size goes where a feed's item goes, asked for
// once over two sweeps and a restart; one of another size, one held here and
// one that says no size are never asked for, and leave no row.
#[tokio::test]
async fn a_result_of_the_size_is_fetched_once() {
    let mut searched = Searched::known().await;
    searched.holds(7, NAME);
    let held = searched.item("held", SIZE).replace(
        "</item>",
        r#"<torznab:attr name="infohash" value="0000000000000000000000000000000000000007"/></item>"#,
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
        [CrossSeedAsker::indexer(1).for_item(searched.key("alike"))]
    );
    searched.restart().await;
    searched.run(SEARCH_AGAIN_SECS + SWEEP_EVERY_SECS).await;
    assert_eq!(
        (searched.served.searches(), searched.served.fetched()),
        (2, 1)
    );
    assert_eq!(count(&searched.db, "cross_seed_snatches"), 1);
}

// A fetch that fails is made again by a later search, three times in all;
// one search makes only so many.
#[tokio::test]
async fn the_fetches_of_results_are_bounded() {
    let searched = Searched::known().await;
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
    searched.run(2 * SWEEP_EVERY_SECS).await;
    assert_eq!(searched.served.fetched(), 3 + MAX_FETCHES);
}

// An answer over its bound is refused before it is read, by what is wrong
// with it, and nothing of it is kept.
#[tokio::test]
async fn an_answer_over_its_bound_is_refused() {
    let searched = Searched::new().await;
    let large = vec![b' '; 1024 * 1024 + 1];
    *searched.served.caps.lock().unwrap() = Answer::ok(large);
    assert_eq!(
        searched.service.test_indexer(1).await,
        Err(IndexerFault::TooLarge)
    );
    assert_eq!(searched.state().caps, None);
    *searched.served.caps.lock().unwrap() = Answer::ok(CAPS);
    let many = results(&searched.item("a", SIZE).repeat(2_001));
    for (body, fault) in [
        (many, IndexerFault::TooMany),
        (vec![b' '; 16 * 1024 * 1024 + 1], IndexerFault::TooLarge),
        (b"<html></html>".to_vec(), IndexerFault::Malformed),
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
    let searched = Searched::known().await;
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

// Searches an indexer always answers the same way end a sweep too, but the
// next goes on after them.
#[tokio::test]
async fn searches_answered_with_a_fault_are_passed_over() {
    let refused = r#"<error code="201" description="Incorrect parameter"/>"#;
    for answer in [
        Answer::status(StatusCode::INTERNAL_SERVER_ERROR),
        Answer::ok("<html></html>"),
        Answer::ok(refused),
    ] {
        let searched = Searched::known().await;
        for id in 1..=5 {
            searched.holds(id, &format!("Name {id}"));
        }
        searched.served.set_search(answer);
        searched.run(SWEEP_EVERY_SECS / 2).await;
        assert_eq!(searched.served.searches(), 3);
        assert_eq!(count(&searched.db, "cross_seed_searches"), 3);
        searched.run(SWEEP_EVERY_SECS).await;
        let asked = searched.served.asked.lock().unwrap();
        let names: Vec<_> = asked.iter().map(|asked| &*asked["q"]).collect();
        assert_eq!(names, ["Name 1", "Name 2", "Name 3", "Name 4", "Name 5"]);
    }
}

// Times to come that no clock running on would have left are cut to what they
// may be: a sweep begins, a torrent is searched for again after its three
// days, and a snooze is as long as the longest.
#[tokio::test]
async fn a_clock_set_back_stops_no_search() {
    let far = |searched: &Searched| SqlArg::I64(searched.service.now() + 400 * 86_400);

    let searched = Searched::known().await;
    searched.holds(7, NAME);
    searched.swept();
    execute(
        &searched.db,
        "UPDATE cross_seed_indexer_state SET swept_at = {}",
        vec![far(&searched)],
    );
    let now = searched.service.now();
    assert_eq!(searched.step().await, Step::Asked);
    let swept = searched.state().swept_at.unwrap();
    assert!((now..=searched.service.now()).contains(&swept), "{swept}");

    // The search just made, as if of a year ahead; and then a restart, which
    // takes from it when the indexer was asked last.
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
    searched.service.searched_indexers().await.unwrap();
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

    let searched = Searched::known().await;
    searched.holds(7, NAME);
    searched.swept();
    execute(
        &searched.db,
        "UPDATE cross_seed_indexer_state SET snoozed_until = {}",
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

// What an indexer was found to have is not fetched once it is asked at
// another address, nor written on it; the torrent is searched for there.
#[tokio::test]
async fn an_indexer_edited_is_searched_anew() {
    let searched = Searched::known().await;
    searched.holds(7, NAME);
    let found = results(&searched.item("a", SIZE));
    searched.served.set_search(Answer::ok(found));
    let indexer = searched.db.cross_seed_indexer(1).unwrap().unwrap();
    assert_eq!(searched.step().await, Step::Asked);
    searched
        .db
        .edit_cross_seed_indexer(
            1,
            IndexerEdit {
                name: indexer.name.clone(),
                url: format!("{}/api?", searched.elsewhere()),
                api_key: KeyEdit::Set(KEY.to_owned()),
                enabled: true,
                categories: vec![],
            },
        )
        .unwrap();
    // The lane under way still goes by the old one: nothing is asked for.
    pass(SEARCH_SPACING_SECS).await;
    let stop = watch::Sender::new(false);
    searched
        .service
        .lane_step(&indexer, &stop.subscribe())
        .await;
    assert_eq!((searched.served.fetched(), searched.last()), (0, None));
    searched.run(3 * SEARCH_SPACING_SECS).await;
    // At another address, what it answers is asked for again.
    assert_eq!(
        (searched.served.caps_asked(), searched.served.searches()),
        (1, 2)
    );
    assert_eq!(searched.served.fetched(), 1);
    assert!(searched.last().is_some());
}

// With no route saved, or one that is closed, nothing is asked, of the live
// indexer or of any name server; the torrent waits, with no record made.
#[tokio::test]
async fn no_search_leaves_on_a_route_not_open() {
    let searched = Searched::known().await;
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
            searched.service.test_indexer(1).await,
            Err(IndexerFault::NoRoute),
            "unset: {unset}"
        );
        assert_eq!(searched.search().await, Err(IndexerFault::NoRoute));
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

// Through a proxy, the indexer's name is resolved and dialled there alone,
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
    db.add_cross_seed_indexer(IndexerEdit {
        name: "An indexer".to_owned(),
        url: "http://feed.invalid/api".to_owned(),
        api_key: KeyEdit::Set(KEY.to_owned()),
        enabled: true,
        categories: vec![],
    })
    .unwrap();
    // The feed's route is not the search's.
    assert_eq!(service.test_indexer(1).await, Err(IndexerFault::NoRoute));
    let through = db.proxy_routing_policy(Consumer::Rss(feed.id)).unwrap();
    db.save_proxy_routing_policy(Consumer::CrossSeedSearch, &through)
        .unwrap();
    runtime.reload().await.unwrap();
    assert!(service.test_indexer(1).await.is_ok());
    assert_eq!(served.served.caps_asked(), 1);
    drop(fixture);
    runtime.reload().await.unwrap();
    pass(SEARCH_SPACING_SECS).await;
    assert!(service.test_indexer(1).await.is_err());
    assert_eq!(served.served.caps_asked(), 1);
    runtime.stop_all().await;
}

// Turned off, or with no indexer enabled, a month changes no row and asks
// for nothing: no indexer has a lane, and nothing is waited for by time.
#[tokio::test]
async fn searches_that_are_off_do_nothing() {
    for enabled in [false, true] {
        let searched = Searched::new().await;
        searched.holds(7, NAME);
        if enabled {
            execute(
                &searched.db,
                "UPDATE cross_seed_indexers SET enabled = 0",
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
        assert_eq!(searched.service.searched_indexers().await.unwrap(), []);
        assert!(!running.is_finished());
        assert_eq!(*searched.torrents.heard.borrow(), 0);
        assert_eq!(super::matching::writes(&searched.db), 0);
        assert_eq!(searched.state(), IndexerState::default());
        assert!(searched.served.asked.lock().unwrap().is_empty());
        running.abort();
    }
}

// Every event of Weaver's and of what it asks with, its fields spelled out.
#[derive(Clone, Default)]
struct Lines(Arc<StdMutex<String>>);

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

// Neither the key, what is searched for, nor a result's link or guid is
// logged, whatever an indexer answers. Every thread of the runtime is heard.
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
        let searched = Searched::known().await;
        searched.holds(7, NAME);
        let found = Answer::ok(results(&searched.item("a", SIZE)));
        searched.served.set_search(search.unwrap_or(found));
        *searched.served.torrent.lock().unwrap() = torrent;
        searched.run(10 * SEARCH_SPACING_SECS).await;
        assert_eq!(searched.served.searches(), 1);
        searched.service.decide_matched().await;
        if let Err(fault) = searched.service.test_indexer(1).await {
            said.push_str(&format!("{fault} {fault:?}"));
        }
    }
    // One that never answers, and one that cannot be reached.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gone_at = gone.local_addr().unwrap();
    drop(gone);
    let searched = Searched::new().await;
    for (address, fault) in [
        (silent.local_addr().unwrap(), IndexerFault::TimedOut),
        (gone_at, IndexerFault::Connection),
    ] {
        execute(
            &searched.db,
            "UPDATE cross_seed_indexers SET url = {}",
            vec![SqlArg::Text(format!("http://{address}/{PASSKEY}/api"))],
        );
        let service = searched.service.clone();
        let asked = tokio::spawn(async move { service.test_indexer(1).await });
        if fault == IndexerFault::TimedOut {
            // The request is in: only its time can end it.
            let (_held, _) = silent.accept().await.unwrap();
            pass(60).await;
            assert_eq!(asked.await.unwrap(), Err(fault));
        } else {
            assert_eq!(asked.await.unwrap(), Err(fault));
        }
    }
    let lines = lines.0.lock().unwrap();
    assert!(lines.contains("an indexer was searched"), "{lines}");
    assert!(lines.contains("could not be searched"), "{lines}");
    for text in [&*lines, &said] {
        for secret in [KEY, PASSKEY, NAME, "Unsaid", ".torrent", "apikey"] {
            assert!(!text.contains(secret), "{secret}: {text}");
        }
    }
}
