// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// When an indexer is asked for the torrents held here, and what of it is
// told, on the service's own clock and against an indexer of this process.

use std::collections::{BTreeMap, HashMap};

use axum::extract::Query;
use tokio::sync::{broadcast, watch};
use tracing::field::{Field, Visit};
use tracing::{Event, Metadata, Subscriber, span};
use weaver_server_composition::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};

use super::*;
use crate::SchedulerError;
use crate::ingest::TorrentFetchError;
use crate::jobs::JobId;
use crate::jobs::class::{
    CrossSeedAnswer, CrossSeedAsker, CrossSeedRefused, FinishedTorrent, JobClass,
};
use crate::jobs::handle::QueueAction;
use crate::jobs::model::Protocol;
use crate::proxies::ProxiesPersistenceQueries;
use crate::proxies::{Consumer, ProxyKind, ProxyRuntime, RoutingPolicy};
use crate::rss::persistence::guid_hash;
use crate::rss::searching::{
    CAPS_KEPT_SECS, IndexerFault, MAX_FETCHES, SEARCH_AGAIN_SECS, SEARCH_SPACING_SECS,
    SEARCHED_FOR_SECS, SNOOZE_SECS, SWEEP_EVERY_SECS, SWEEP_SEARCHEES, Step,
};
use crate::torrents::indexers::{CrossSeedIndexers, IndexerEdit, IndexerState, KeyEdit, Searchee};
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, Snatch, SnatchDecision, SnatchKey, SnatchState,
};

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
    ) -> Result<CrossSeedAnswer, AddRefusal> {
        self.askers.lock().unwrap().push(asker);
        Ok(CrossSeedAnswer {
            hashes: None,
            added: Err(CrossSeedRefused {
                decision: SnatchDecision::NothingAlike,
                text: "nothing alike".to_owned(),
            }),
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
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (api, dl) = (Arc::clone(&served), Arc::clone(&served));
        let app = Router::new()
            .route(
                "/api",
                get(move |Query(asked): Query<Params>| async move { api.api(asked) }),
            )
            .fallback(get(move || async move {
                dl.fetched.fetch_add(1, Ordering::SeqCst);
                dl.torrent.lock().unwrap().give()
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
        let mut hash = vec![0; 12];
        hash.extend(id.to_be_bytes());
        execute(
            &self.db,
            "INSERT INTO torrents \
                    (job_id, infohash_v1, name, source, added_at_ms, state, total_length, completed_at_ms) \
             VALUES ({}, {}, {}, 'metainfo', 1, 'seeding', {}, 1)",
            vec![
                SqlArg::I64(id as i64),
                SqlArg::Bytes(hash),
                SqlArg::Text(name.to_owned()),
                SqlArg::I64(SIZE as i64),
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

    fn snatch(&self, name: &str) -> Option<Snatch> {
        let key = SnatchKey {
            origin: CrossSeedOrigin::Indexer,
            origin_id: 1,
            guid_hash: guid_hash(&self.link(name)),
        };
        self.db.snatch(key).unwrap()
    }

    fn state(&self) -> IndexerState {
        self.db.cross_seed_indexer_state(1).unwrap()
    }

    fn last(&self) -> Option<i64> {
        self.db.last_cross_seed_search(1).unwrap()
    }

    // A turn of the first indexer's lane.
    async fn step(&self) -> Step {
        let indexers = match self.service.searched_indexers().await {
            Ok(indexers) if !indexers.is_empty() => indexers,
            other => panic!("no indexer is searched: {other:?}"),
        };
        let stop = watch::Sender::new(false);
        self.service
            .lane_step(&indexers[0], &stop.subscribe())
            .await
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

    // One search for a torrent of SIZE bytes, by its outcome.
    async fn search(&self) -> Result<crate::rss::searching::Search, IndexerFault> {
        let indexer = self.db.cross_seed_indexer(1).unwrap().unwrap();
        let searchee = Searchee {
            job_id: JobId(7),
            name: NAME.to_owned(),
            total: SIZE,
        };
        let stop = watch::Sender::new(false);
        self.service
            .search(&indexer, self.state(), &searchee, &stop.subscribe())
            .await
    }
}

// Moves the service's clock on, with nothing in flight to be timed out.
async fn pass(secs: i64) {
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(secs.max(0) as u64)).await;
    tokio::time::resume();
}

// What an indexer answers is read once, and a kind of search it does not
// answer is not asked for: a film is searched for as anything is.
#[tokio::test]
async fn a_search_goes_by_the_caps_read_once() {
    let mut searched = Searched::new().await;
    searched.holds(1, "The.Show.S01E02.1080p.WEB-GRP");
    searched.holds(2, "The.Film.2020.1080p.BluRay.x264-GRP.mkv");
    searched.run(SEARCH_SPACING_SECS).await;
    searched.restart().await;
    searched.run(SEARCH_SPACING_SECS).await;
    let asked = std::mem::take(&mut *searched.served.asked.lock().unwrap());
    let kinds: Vec<_> = asked.iter().map(|asked| asked["t"].as_str()).collect();
    assert_eq!(kinds, ["caps", "tvsearch", "search"], "{asked:?}");
    for asked in &asked {
        assert_eq!(asked["apikey"], KEY);
        assert!(asked.keys().all(|name| !name.ends_with("id")), "{asked:?}");
    }
    let show = &asked[1];
    let place = (&*show["q"], &*show["season"], &*show["ep"], &*show["cat"]);
    assert_eq!(place, ("The Show", "1", "2", "2000,5000"));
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
    assert_eq!(searched.search().await, Err(IndexerFault::NoSearch));
    searched.turns().await;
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
        let now = searched.service.now();
        searched.db.begin_cross_seed_sweep(id, now).unwrap();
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

// Two downloads that end together are searched for one after the other, the
// second once the wait between searches is over.
#[tokio::test]
async fn an_indexer_is_searched_once_in_thirty_seconds() {
    let searched = Searched::new().await;
    searched
        .db
        .begin_cross_seed_sweep(1, searched.service.now())
        .unwrap();
    searched.holds(1, "One");
    searched.holds(2, "Two");
    searched.service.searched_indexers().await.unwrap();
    for id in [1, 2] {
        searched.service.search_for(JobId(id));
    }
    let began = searched.service.now();
    assert_eq!(searched.step().await, Step::Searched);
    let next = began + SEARCH_SPACING_SECS;
    let Step::Wait(Some(until)) = searched.step().await else {
        panic!("the second waits");
    };
    assert!(until >= next, "{until} {next}");
    assert_eq!(searched.served.searches(), 1);
    pass(until - searched.service.now()).await;
    assert_eq!(searched.step().await, Step::Searched);
    let asked = searched.served.asked.lock().unwrap();
    let names: Vec<_> = asked.iter().filter_map(|asked| asked.get("q")).collect();
    assert_eq!(names, ["One", "Two"]);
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
    assert_eq!(searched.step().await, Step::Searched);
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
            searched.service.test_indexer(1).await,
            Err(IndexerFault::Snoozed(until))
        );
        // The restart ended the sweep; what ends its download waits.
        searched.service.searched_indexers().await.unwrap();
        searched.service.search_for(JobId(7));
        assert_eq!(searched.step().await, Step::Wait(Some(until)));
        assert_eq!(searched.served.searches(), 1);
        pass(until - searched.service.now()).await;
        assert_eq!(searched.step().await, Step::Searched);
        assert_eq!(searched.served.searches(), 2);
        assert!(searched.last().is_some());
    }
}

// A time to be asked again may be a date, on any refusal, and an error an
// indexer words itself counts as its status would.
#[tokio::test]
async fn too_much_is_said_in_more_than_one_way() {
    let searched = Searched::new().await;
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
    let mut searched = Searched::new().await;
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
    searched.turns().await;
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
        [CrossSeedAsker::indexer(1)]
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
    let searched = Searched::new().await;
    searched.holds(7, NAME);
    *searched.served.torrent.lock().unwrap() = Answer::status(StatusCode::NOT_FOUND);
    let one = results(&searched.item("a", SIZE));
    searched.served.set_search(Answer::ok(one));
    for _ in 0..5 {
        searched.search().await.unwrap();
        pass(SWEEP_EVERY_SECS).await;
    }
    assert_eq!(searched.served.fetched(), 3);
    assert_eq!(searched.snatch("a").unwrap().state, SnatchState::GaveUp);

    let many: String = (0..=MAX_FETCHES)
        .map(|at| searched.item(&format!("b{at}"), SIZE))
        .collect();
    searched.served.set_search(Answer::ok(results(&many)));
    searched.search().await.unwrap();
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

// With no route saved, or one that is closed, nothing is asked, of the live
// indexer or of any name server; the torrent waits, with no record made.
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
        let searched = Searched::new().await;
        searched.holds(7, NAME);
        let found = Answer::ok(results(&searched.item("a", SIZE)));
        searched.served.set_search(search.unwrap_or(found));
        *searched.served.torrent.lock().unwrap() = torrent;
        searched.turns().await;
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
