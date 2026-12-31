// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// When an item a rule matches is asked for, on the service's own clock.

use std::collections::BTreeMap;

use tokio::sync::{broadcast, watch};
use weaver_server_composition::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};

use super::*;
use crate::SchedulerError;
use crate::ingest::TorrentFetchError;
use crate::jobs::JobId;
use crate::jobs::class::{
    CrossSeedAnswer, CrossSeedAsker, CrossSeedCame, CrossSeedWait, JobClass, RefusalReason,
};
use crate::jobs::handle::QueueAction;
use crate::jobs::model::Protocol;
use crate::proxies::{Consumer, ProxiesPersistenceQueries, ProxyRuntime, RoutingPolicy};
use crate::rss::matching::{LAST_WAIT_SECS, Unmatched, WAITS_SECS};
use crate::rss::model::{FeedItem, MATCHED_METAINFO_RETENTION_SECS, RSS_SEEN_RETENTION_SECS};
use crate::rss::persistence::guid_hash;
use crate::rss::searching::SEARCHED_FOR_SECS;
use crate::settings::model::{RssFeeds, SearchSources};
use crate::torrents::cross_seed::{Reached, Refusal, SourceRefusal};
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, FETCH_WAITS_SECS, Jitter, KeptMetainfo, Snatch, SnatchDecision, SnatchKey,
    SnatchState,
};

const SIZE: u64 = 100_000;

// What the torrents say to each item handed to them.
#[derive(Clone)]
enum Says {
    // Nothing, until they say something else: a proof still being read.
    Nothing,
    NothingAlike,
    Refused(RefusalReason),
    // That nothing is decided yet: for the cause, of these torrents; and the
    // torrents it was refused of, for good, on the way; and whether the index
    // may bring one.
    Waits(CrossSeedWait, Vec<u64>, Vec<u64>, bool),
}

// Torrents that take new ones, how often one was handed to them, and those
// it had been refused of by then.
struct Torrents {
    handed: watch::Sender<usize>,
    says: watch::Sender<Says>,
    refused: StdMutex<Vec<Vec<u64>>>,
    ready: broadcast::Sender<JobId>,
}

impl Torrents {
    fn saying(says: Says) -> Arc<Self> {
        Arc::new(Self {
            handed: watch::Sender::new(0),
            says: watch::Sender::new(says),
            refused: StdMutex::default(),
            ready: broadcast::channel(16).0,
        })
    }

    fn handed(&self) -> usize {
        *self.handed.borrow()
    }

    async fn handed_one(&self) {
        let mut handed = self.handed.subscribe();
        handed.wait_for(|handed| *handed > 0).await.unwrap();
    }

    fn waits(&self, cause: CrossSeedWait, on: &[u64], refused: &[u64]) {
        let index = cause == CrossSeedWait::Indexing;
        let says = Says::Waits(cause, on.to_vec(), refused.to_vec(), index);
        self.says.send_replace(says);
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
        unreachable!("a matched item is only ever a cross-seed")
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
        _: CrossSeedAsker,
        mut reached: Reached,
    ) -> Result<CrossSeedAnswer, AddRefusal> {
        let refused = reached.sources().map(|source| source.0).collect();
        self.refused.lock().unwrap().push(refused);
        self.handed.send_modify(|handed| *handed += 1);
        let mut says = self.says.subscribe();
        let said = says.wait_for(|says| !matches!(says, Says::Nothing)).await;
        let said = said.unwrap().clone();
        let came = match said {
            Says::Refused(reason) => {
                return Err(AddRefusal {
                    reason,
                    text: "not now".to_owned(),
                });
            }
            Says::Nothing | Says::NothingAlike => {
                CrossSeedCame::Refused(SnatchDecision::NothingAlike)
            }
            Says::Waits(cause, on, refused, on_index) => {
                for source in refused {
                    reached.keep(JobId(source), SourceRefusal::Unproven(Refusal::Unproven));
                }
                CrossSeedCame::Waits {
                    cause,
                    on: on.into_iter().map(JobId).collect(),
                    on_index,
                }
            }
        };
        Ok(CrossSeedAnswer {
            hashes: None,
            came,
            source: None,
            reached,
        })
    }

    fn ready(&self) -> Option<broadcast::Receiver<JobId>> {
        Some(self.ready.subscribe())
    }
}

fn execute(db: &Database, sql: &str, args: Vec<SqlArg>) {
    let (datastore, sql) = (db.datastore(), sql.to_owned());
    db.run_sql_blocking(
        async move { SqlRuntime::execute(datastore.write_exec(), &sql, &args).await },
    )
    .unwrap();
}

fn read(db: &Database, sql: &'static str) -> Vec<SqlRow> {
    let datastore = db.datastore();
    db.run_sql_blocking_read(
        async move { SqlRuntime::fetch_all(datastore.read_exec(), sql, &[]).await },
    )
    .unwrap()
}

// Every row of any table written from here on is counted.
pub(super) fn count_writes(db: &Database) {
    let tables = read(
        db,
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
    );
    execute(db, "CREATE TABLE written (id INTEGER PRIMARY KEY)", vec![]);
    for table in tables {
        let table = table.text("name").unwrap();
        for on in ["INSERT", "UPDATE", "DELETE"] {
            execute(
                db,
                &format!(
                    "CREATE TRIGGER count_{table}_{on} AFTER {on} ON {table} \
                     BEGIN INSERT INTO written (id) VALUES (NULL); END"
                ),
                vec![],
            );
        }
    }
}

pub(super) fn writes(db: &Database) -> i64 {
    read(db, "SELECT COUNT(*) AS n FROM written")[0]
        .i64("n")
        .unwrap()
}

// A feed of one item, matched by its one rule, whose .torrent is answered as
// `answer` says; and a torrent held of the item's size.
struct Fed {
    _temp: TempDir,
    db: Database,
    service: RssService,
    guid: String,
    torrents: Arc<Torrents>,
    asked: Arc<AtomicUsize>,
    answer: Arc<StdMutex<(StatusCode, &'static [u8])>>,
}

impl Fed {
    async fn new() -> Self {
        let temp = TempDir::new().unwrap();
        let db = Database::open_in_memory().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let guid = format!("{base}/a.torrent");
        let feed = format!(
            r#"<?xml version="1.0"?><rss version="2.0"><channel><title>Feed</title>
               <item><guid>{guid}</guid><title>An item</title>
               <enclosure url="{guid}" length="{SIZE}" type="application/x-bittorrent"/>
               </item></channel></rss>"#
        );
        let asked = Arc::new(AtomicUsize::new(0));
        let answer = Arc::new(StdMutex::new((
            StatusCode::SERVICE_UNAVAILABLE,
            b"".as_slice(),
        )));
        let (counted, given) = (Arc::clone(&asked), Arc::clone(&answer));
        let app = Router::new()
            .route("/feed", get(move || async move { feed }))
            .route(
                "/a.torrent",
                get(move || async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    let (status, body) = *given.lock().unwrap();
                    // A failed fetch waits its own time, whatever this says.
                    (status, [("retry-after", "60")], body)
                }),
            );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        db.insert_rss_feed(&RssFeedRow {
            url: format!("{base}/feed"),
            ..scheduled_feed(1, None)
        })
        .unwrap();
        db.insert_rss_rule(&RssRuleRow {
            id: 1,
            feed_id: 1,
            sort_order: 0,
            enabled: true,
            action: RssRuleAction::Match,
            title_regex: None,
            item_categories: vec![],
            min_size_bytes: None,
            max_size_bytes: None,
            category_override: None,
            metadata: vec![],
        })
        .unwrap();
        let service = build_service(temp.path(), db.clone());
        let torrents = Torrents::saying(Says::NothingAlike);
        let classes = service.inner.handle.state().classes();
        classes.seat(Arc::clone(&torrents) as Arc<dyn JobClass>);
        let fed = Self {
            torrents,
            _temp: temp,
            db,
            service,
            guid,
            asked,
            answer,
        };
        fed.holds(SIZE, true);
        fed
    }

    // The one torrent held is of `total` bytes, its download ended or not.
    fn holds(&self, total: u64, complete: bool) {
        execute(&self.db, "DELETE FROM torrents", vec![]);
        execute(
            &self.db,
            "INSERT INTO torrents \
                    (job_id, infohash_v1, name, source, added_at_ms, state, total_length, completed_at_ms) \
             VALUES (7, {}, 'held', 'metainfo', 1, 'downloading', {}, {})",
            vec![
                SqlArg::Bytes(vec![7; 20]),
                SqlArg::I64(total as i64),
                SqlArg::OptI64(complete.then_some(1)),
            ],
        );
    }

    fn key(&self) -> SnatchKey {
        SnatchKey {
            origin: CrossSeedOrigin::Feed,
            origin_id: 1,
            guid_hash: guid_hash(&self.guid),
        }
    }

    fn snatch(&self) -> Option<Snatch> {
        self.db.snatch(self.key()).unwrap()
    }

    fn seen(&self) -> Vec<RssSeenDecision> {
        let rows = self.db.list_rss_seen_items(Some(1), None).unwrap();
        rows.into_iter().map(|row| row.decision).collect()
    }

    fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }

    // Every feed read, and what that left for the worker done.
    async fn poll(&self) -> RssSyncReport {
        let report = self.service.run_all_sync().await.unwrap();
        self.service.decide_matched().await;
        report
    }

    // The process again, whose torrents say `says`.
    fn restart(&mut self, says: Says) {
        self.service = build_service(self._temp.path(), self.db.clone());
        self.torrents = Torrents::saying(says);
        let classes = self.service.inner.handle.state().classes();
        classes.seat(Arc::clone(&self.torrents) as Arc<dyn JobClass>);
    }

    // The item's .torrent came, and nothing more.
    fn kept(&self) {
        let (key, at) = (self.key(), self.service.now());
        assert_eq!(self.db.begin_snatch(key, at).unwrap(), None);
        self.db.keep_snatch(key, b"d4:infodee", at).unwrap();
    }

    fn decided(&self) -> Option<SnatchDecision> {
        self.snatch().unwrap().decision
    }
}

// Moves the service's clock on, with nothing in flight to be timed out.
pub(super) async fn pass(secs: i64) {
    crate::rss::service::test_clock::hold();
    tokio::time::advance(Duration::from_secs(secs as u64)).await;
    crate::rss::service::test_clock::release();
}

// Three requests for an item that never comes, an hour and then six apart,
// and none after: not at a later sighting, nor with the item forgotten.
#[tokio::test]
async fn a_fetch_that_fails_is_made_three_times() {
    let fed = Fed::new().await;
    for (made, wait) in (1..).zip(FETCH_WAITS_SECS) {
        let began = fed.service.now();
        let report = fed.poll().await;
        assert_eq!((fed.asked(), report.errors.len()), (made, 1), "{report:?}");
        let failed = fed.snatch().unwrap();
        assert_eq!(
            (failed.state, failed.decision, failed.attempts as usize),
            (SnatchState::Failed, Some(SnatchDecision::FetchFailed), made)
        );
        let next = failed.next_attempt_at.unwrap();
        assert!((began + wait..=fed.service.now() + wait).contains(&next));
        // Sighted again with a minute of the wait left: nothing is asked for,
        // written or said.
        pass(next - fed.service.now() - 60).await;
        let report = fed.poll().await;
        assert_eq!((fed.asked(), report.errors.len()), (made, 0), "{report:?}");
        assert_eq!(fed.snatch().unwrap(), failed);
        assert_eq!(fed.seen(), []);
        pass(60).await;
    }
    let report = fed.poll().await;
    assert_eq!((fed.asked(), report.errors.len()), (3, 1), "{report:?}");
    let gave_up = fed.snatch().unwrap();
    assert_eq!(
        (gave_up.state, gave_up.attempts, gave_up.next_attempt_at),
        (SnatchState::GaveUp, 3, None)
    );
    assert_eq!(fed.seen(), [RssSeenDecision::Error]);

    *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
    for _ in 0..2 {
        pass(30 * 86_400).await;
        fed.db.clear_rss_seen_items(Some(1)).unwrap();
        fed.poll().await;
        assert_eq!(fed.snatch().unwrap(), gave_up);
    }
    assert_eq!(fed.asked(), 3);
    // Its row gone, it is an item like any other.
    pass(RSS_SEEN_RETENTION_SECS).await;
    fed.db.clear_rss_seen_items(Some(1)).unwrap();
    fed.poll().await;
    assert_eq!(fed.snatch(), None);
}

// A tracker that says it was asked too much failed to give the .torrent, as
// with any other status.
#[tokio::test]
async fn a_fetch_refused_as_too_much_counts() {
    let fed = Fed::new().await;
    *fed.answer.lock().unwrap() = (StatusCode::TOO_MANY_REQUESTS, b"");
    let began = fed.service.now();
    let report = fed.poll().await;
    assert_eq!((fed.asked(), report.errors.len()), (1, 1), "{report:?}");
    let failed = fed.snatch().unwrap();
    assert_eq!((failed.state, failed.attempts), (SnatchState::Failed, 1));
    assert!(failed.next_attempt_at.unwrap() >= began + FETCH_WAITS_SECS[0]);
}

// The count and the wait are the row's, so a restart changes neither; and a
// fetch that comes in the end is the last.
#[tokio::test]
async fn a_restart_keeps_the_wait_of_a_failed_fetch() {
    let mut fed = Fed::new().await;
    fed.poll().await;
    let failed = fed.snatch().unwrap();
    let now = fed.service.now();
    fed.restart(Says::NothingAlike);
    assert!(fed.service.now() >= now);
    fed.poll().await;
    assert_eq!((fed.asked(), fed.snatch().unwrap()), (1, failed));
    *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
    pass(FETCH_WAITS_SECS[0] + 60).await;
    for _ in 0..2 {
        fed.poll().await;
        let came = fed.snatch().unwrap();
        assert_eq!(
            (came.state, came.decision, came.attempts),
            (SnatchState::Fetched, Some(SnatchDecision::NothingAlike), 2)
        );
        assert_eq!(fed.asked(), 2);
        fed.db.clear_rss_seen_items(Some(1)).unwrap();
    }
}

// No request for an item of a size nothing complete here is near: past 2
// percent of it, of a download not over, or of a total not known.
#[tokio::test]
async fn a_size_that_matches_nothing_held_makes_no_request() {
    for (total, complete, asked) in [
        (SIZE * 103 / 100, true, 0),
        (SIZE * 97 / 100, true, 0),
        (SIZE, false, 0),
        (SIZE * 101 / 100, true, 1),
        (SIZE * 99 / 100, true, 1),
    ] {
        let fed = Fed::new().await;
        *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
        fed.holds(total, complete);
        for _ in 0..2 {
            fed.poll().await;
            fed.db.clear_rss_seen_items(Some(1)).unwrap();
        }
        assert_eq!(fed.asked(), asked, "{total}, complete: {complete}");
        let snatch = fed.snatch().unwrap();
        let skipped = (SnatchState::Skipped, Some(SnatchDecision::NoSizeAlike));
        assert_eq!((snatch.state, snatch.decision) == skipped, asked == 0);
        assert_eq!(snatch.attempts as usize, asked);
    }
    let fed = Fed::new().await;
    execute(&fed.db, "UPDATE torrents SET total_length = NULL", vec![]);
    fed.poll().await;
    assert_eq!(fed.asked(), 0);
}

// A finished Usenet job of about the item's size is enough to ask for it,
// while that is on. Off, none is looked for: with nothing to read, nothing
// fails.
#[tokio::test]
async fn a_finished_job_of_the_size_is_asked_for_only_while_that_is_on() {
    for (total, on, asked) in [
        (SIZE * 101 / 100, true, 1),
        (SIZE * 103 / 100, true, 0),
        (SIZE, false, 0),
    ] {
        let fed = Fed::new().await;
        *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
        execute(&fed.db, "DELETE FROM torrents", vec![]);
        finished_job(&fed.db, 7, "tool-1.2", total);
        with_finished_jobs(&fed.service, on).await;
        if !on {
            no_finished_jobs(&fed.db);
        }
        fed.poll().await;
        assert_eq!(fed.asked(), asked, "{total}, on: {on}");
        let snatch = fed.snatch().unwrap();
        let skipped = (SnatchState::Skipped, Some(SnatchDecision::NoSizeAlike));
        assert_eq!((snatch.state, snatch.decision) == skipped, asked == 0);
    }
}

// An item shown before the torrent of its size is whole is looked at again
// once its wait is over, and asked for when there is one.
#[tokio::test]
async fn an_item_before_its_torrent_is_whole_is_looked_at_again() {
    let fed = Fed::new().await;
    *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
    fed.holds(SIZE, false);
    for wait in WAITS_SECS {
        fed.poll().await;
        let skipped = fed.snatch().unwrap();
        assert_eq!(
            (skipped.state, skipped.decision, skipped.attempts),
            (SnatchState::Skipped, Some(SnatchDecision::NoSizeAlike), 0)
        );
        let left = skipped.next_attempt_at.unwrap() - fed.service.now();
        assert!((1..=wait).contains(&left), "{left}");
        // Not settled, and nothing is written of it before.
        assert_eq!(fed.seen(), []);
        pass(left - 60).await;
        fed.poll().await;
        assert_eq!(fed.snatch().unwrap(), skipped);
        pass(60).await;
    }
    fed.holds(SIZE, true);
    fed.poll().await;
    assert_eq!((fed.asked(), fed.torrents.handed()), (1, 1));
    assert_eq!(fed.decided(), Some(SnatchDecision::NothingAlike));
}

// With none whole for two weeks, it is over.
#[tokio::test]
async fn an_item_whose_torrent_is_never_whole_ends_after_two_weeks() {
    let fed = Fed::new().await;
    fed.holds(SIZE, false);
    fed.poll().await;
    let first_at = fed.snatch().unwrap().at;
    pass(SEARCHED_FOR_SECS - 60).await;
    fed.poll().await;
    pass(120).await;
    fed.poll().await;
    let ended = fed.snatch().unwrap();
    assert_eq!(
        (ended.decision, ended.at, ended.next_attempt_at),
        (Some(SnatchDecision::NoSizeAlike), first_at, None)
    );
    fed.holds(SIZE, true);
    fed.db.clear_rss_seen_items(Some(1)).unwrap();
    pass(LAST_WAIT_SECS).await;
    fed.poll().await;
    assert_eq!((fed.asked(), fed.snatch().unwrap()), (0, ended));
}

// A fetch an earlier run began and did not end is one that failed when it
// began: the next is made after its wait, and there are three in all.
#[tokio::test]
async fn a_fetch_cut_short_is_made_again_after_its_wait() {
    let fed = Fed::new().await;
    *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
    let began = fed.service.now();
    assert_eq!(fed.db.begin_snatch(fed.key(), began).unwrap(), None);
    fed.poll().await;
    let failed = fed.snatch().unwrap();
    assert_eq!(
        (failed.state, failed.attempts, failed.next_attempt_at),
        (SnatchState::Failed, 1, Some(began + FETCH_WAITS_SECS[0]))
    );
    assert_eq!((fed.asked(), fed.seen()), (0, vec![]));
    pass(FETCH_WAITS_SECS[0]).await;
    fed.poll().await;
    let came = fed.snatch().unwrap();
    assert_eq!((came.state, came.attempts), (SnatchState::Fetched, 2));
    assert_eq!(fed.asked(), 1);

    // The last cut short, it is over.
    let fed = Fed::new().await;
    let mut now = fed.service.now();
    for wait in FETCH_WAITS_SECS {
        assert_eq!(fed.db.begin_snatch(fed.key(), now).unwrap(), None);
        now += wait;
        let next = fed.db.fail_snatch(fed.key(), now - wait, Jitter::NONE);
        assert_eq!(next.unwrap(), Some(now));
    }
    assert_eq!(fed.db.begin_snatch(fed.key(), now).unwrap(), None);
    fed.poll().await;
    let ended = fed.snatch().unwrap();
    assert_eq!((ended.state, ended.attempts), (SnatchState::GaveUp, 3));
    assert_eq!(fed.asked(), 0);
}

// A .torrent that came and could not be kept is a fetch that failed.
#[tokio::test]
async fn a_torrent_file_that_was_not_kept_is_fetched_again() {
    let fed = Fed::new().await;
    *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
    execute(
        &fed.db,
        "CREATE TRIGGER broken BEFORE INSERT ON cross_seed_snatch_metainfo \
         BEGIN SELECT RAISE(ABORT, 'broken'); END",
        vec![],
    );
    let began = fed.service.now();
    let report = fed.poll().await;
    assert_eq!((fed.asked(), report.errors.len()), (1, 1), "{report:?}");
    let failed = fed.snatch().unwrap();
    assert_eq!((failed.state, failed.attempts), (SnatchState::Failed, 1));
    assert!(failed.next_attempt_at.unwrap() >= began + FETCH_WAITS_SECS[0]);
    execute(&fed.db, "DROP TRIGGER broken", vec![]);
    pass(FETCH_WAITS_SECS[0] + 60).await;
    fed.poll().await;
    let came = fed.snatch().unwrap();
    assert_eq!((came.state, came.attempts), (SnatchState::Fetched, 2));
}

// A failed fetch waits as long as the service's jitter says.
#[tokio::test]
async fn a_failed_fetch_waits_with_its_jitter() {
    let mut fed = Fed::new().await;
    fed.service = build_service_with(
        fed._temp.path(),
        fed.db.clone(),
        RuntimeSecurityConfig::from_env_or_default_for_tests(),
        || Jitter::MOST,
    );
    let classes = fed.service.inner.handle.state().classes();
    classes.seat(Arc::clone(&fed.torrents) as Arc<dyn JobClass>);
    let began = fed.service.now();
    fed.poll().await;
    let wait = FETCH_WAITS_SECS[0] / 10 * 11;
    let next = fed.snatch().unwrap().next_attempt_at.unwrap();
    assert!((began + wait..=fed.service.now() + wait).contains(&next));
}

// A .torrent kept that no longer opens is never handed over: it ends.
#[tokio::test]
async fn a_kept_torrent_file_that_does_not_open_ends_its_item() {
    let fed = Fed::new().await;
    fed.kept();
    execute(
        &fed.db,
        "UPDATE cross_seed_snatch_metainfo SET metainfo = {}",
        vec![SqlArg::Bytes(b"enc:b1:of another key".to_vec())],
    );
    fed.service.decide_matched().await;
    assert_eq!(fed.decided(), Some(SnatchDecision::Unreadable));
    assert_eq!(fed.torrents.handed(), 0);
    let kept = fed.db.snatch_metainfo(fed.key()).unwrap();
    assert_eq!(kept, KeptMetainfo::Gone);
}

// Work that panics is begun again a tick later, and what runs beside it does
// not notice.
#[tokio::test(start_paused = true)]
async fn work_that_panics_is_begun_again_alone() {
    crate::rss::service::test_clock::held_from_start();
    use crate::rss::poller::kept_running;
    let begun = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    let work = |at: usize| {
        let begun = Arc::clone(&begun);
        kept_running("test", move || {
            let begun = Arc::clone(&begun);
            async move {
                let was = begun[at].fetch_add(1, Ordering::SeqCst);
                assert!(at == 0 || was == 2, "it panics twice");
                std::future::pending::<()>().await;
            }
        })
    };
    let running = async { tokio::join!(work(0), work(1)) };
    let again = async {
        while begun[1].load(Ordering::SeqCst) < 3 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    };
    tokio::select! {
        _ = running => unreachable!("neither ends"),
        () = again => {}
    }
    assert_eq!(begun[0].load(Ordering::SeqCst), 1);
}

// With no feed due and nothing past its keeping, a poll changes no row.
#[tokio::test]
async fn an_idle_poll_writes_nothing() {
    let fed = Fed::new().await;
    fed.poll().await;
    count_writes(&fed.db);
    assert_eq!(writes(&fed.db), 0);
    for _ in 0..3 {
        pass(60).await;
        let outcome = fed.service.try_run_due_sync().await.unwrap();
        assert!(matches!(outcome, DueSyncOutcome::NoFeedsDue));
        fed.service.prune_matched().await;
        fed.service.decide_matched().await;
        let purged = fed.service.now() - RSS_SEEN_RETENTION_SECS;
        fed.db.purge_old_rss_seen_items(purged).unwrap();
    }
    assert_eq!(writes(&fed.db), 0);
    assert_eq!(fed.asked(), 1);
    // A row changed is counted.
    execute(&fed.db, "UPDATE rss_feeds SET name = 'other'", vec![]);
    assert_eq!(writes(&fed.db), 1);
}

// A proof may read whole files: the poll that finds an item, and those after
// it, return while one is still being read.
#[tokio::test]
async fn a_poll_does_not_wait_for_a_proof() {
    let fed = Fed::new().await;
    *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
    fed.torrents.says.send_replace(Says::Nothing);
    let running = fed.service.start_background_loop();
    fed.torrents.handed_one().await;
    let report = fed.service.run_all_sync().await.unwrap();
    assert_eq!((report.feeds_polled, report.errors.len()), (1, 0));
    assert_eq!(fed.seen(), [RssSeenDecision::Accepted]);
    assert_eq!(fed.decided(), None);
    fed.torrents.says.send_replace(Says::NothingAlike);
    // Waits for the pass under way.
    fed.service.decide_matched().await;
    assert_eq!(fed.decided(), Some(SnatchDecision::NothingAlike));
    assert_eq!((fed.asked(), fed.torrents.handed()), (1, 1));
    running.abort();
}

// A sync asked for in the background runs, and ends with the background loop:
// one that waits for a feed's answer then lets go, and says nothing of it.
#[tokio::test]
async fn a_sync_asked_for_ends_with_the_background_loop() {
    let fed = Fed::new().await;
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    fed.db
        .update_rss_feed(&RssFeedRow {
            url: format!("http://{}/feed", silent.local_addr().unwrap()),
            // Not due by itself.
            last_polled_at: Some(fed.service.now()),
            ..fed.db.get_rss_feed(1).unwrap().unwrap()
        })
        .unwrap();
    let running = fed.service.start_background_loop();
    fed.service.request_background_sync().unwrap();
    // It waits for the feed's answer.
    let (_held, _) = silent.accept().await.unwrap();
    assert!(fed.service.inner.sync_lock.try_lock().is_err());
    running.abort();
    let _ended = fed.service.inner.sync_lock.lock().await;
    let feed = fed.db.get_rss_feed(1).unwrap().unwrap();
    assert_eq!((feed.last_error, feed.consecutive_failures), (None, 0));
}

// An item whose .torrent came and that nothing came of is gone on with from
// the file kept, whether or not its feed still lists it.
#[tokio::test]
async fn a_restart_goes_on_with_an_item_not_decided() {
    let mut fed = Fed::new().await;
    fed.kept();
    fed.db
        .update_rss_feed(&RssFeedRow {
            enabled: false,
            ..fed.db.get_rss_feed(1).unwrap().unwrap()
        })
        .unwrap();
    fed.restart(Says::NothingAlike);
    let running = fed.service.start_background_loop();
    fed.torrents.handed_one().await;
    fed.service.decide_matched().await;
    assert_eq!(fed.decided(), Some(SnatchDecision::NothingAlike));
    assert_eq!((fed.asked(), fed.torrents.handed()), (0, 1));
    running.abort();
}

// An item nothing came of is handed over again only once its wait is over,
// and each wait is longer, to a day; one that torrents turned away because
// they are off, by the first look with them on.
#[tokio::test]
async fn an_item_not_decided_waits_to_be_handed_over_again() {
    let mut fed = Fed::new().await;
    fed.kept();
    fed.restart(Says::Refused(RefusalReason::State));
    fed.service.decide_matched().await;
    assert_eq!((WAITS_SECS[0], LAST_WAIT_SECS), (15 * 60, 86_400));
    for (handed, wait) in (1..).zip(WAITS_SECS.into_iter().chain([LAST_WAIT_SECS; 3])) {
        fed.poll().await;
        assert_eq!((fed.torrents.handed(), fed.decided()), (handed, None));
        pass(wait - 60).await;
        fed.poll().await;
        assert_eq!((fed.torrents.handed(), fed.decided()), (handed, None));
        pass(60).await;
    }
    let says = &fed.torrents.says;
    says.send_replace(Says::Refused(RefusalReason::Off));
    for handed in [7, 8] {
        fed.poll().await;
        assert_eq!((fed.torrents.handed(), fed.decided()), (handed, None));
    }
    fed.torrents.says.send_replace(Says::NothingAlike);
    fed.poll().await;
    assert_eq!(fed.torrents.handed(), 9);
    assert_eq!(fed.decided(), Some(SnatchDecision::NothingAlike));
    assert_eq!(fed.asked(), 0);
}

// Nothing that passes is a decision, whatever it is: the item stays fetched,
// and is decided once it passed.
#[tokio::test]
async fn what_passes_decides_nothing() {
    for cause in [
        CrossSeedWait::NoNetwork,
        CrossSeedWait::Removing,
        CrossSeedWait::SourceNotRestored,
        CrossSeedWait::SourceHeld,
        CrossSeedWait::SourceIncomplete,
        CrossSeedWait::SourceUnchecked,
        CrossSeedWait::SourceUnread,
        CrossSeedWait::NotPlaced,
        CrossSeedWait::Indexing,
        CrossSeedWait::Store,
        CrossSeedWait::Stopped,
    ] {
        let fed = Fed::new().await;
        fed.kept();
        fed.torrents.waits(cause, &[], &[]);
        fed.service.decide_matched().await;
        let kept = fed.snatch().unwrap();
        assert_eq!(
            (kept.state, kept.decision),
            (SnatchState::Fetched, None),
            "{cause:?}"
        );
        fed.torrents.says.send_replace(Says::NothingAlike);
        pass(WAITS_SECS[0]).await;
        fed.service.decide_matched().await;
        assert_eq!(fed.decided(), Some(SnatchDecision::NothingAlike));
    }
}

// A torrent that changes has only those looked at that wait for it, or were
// refused of it; and only that refusal is forgotten. With changes missed all
// are looked at, and every refusal is: each may be of one that changed.
#[tokio::test]
async fn an_item_is_looked_at_when_what_it_waits_for_changes() {
    let fed = Fed::new().await;
    fed.kept();
    fed.torrents
        .waits(CrossSeedWait::SourceIncomplete, &[7], &[8, 9]);
    fed.service.decide_matched().await;
    for (changed, handed) in [(Some(6), 1), (Some(7), 2), (Some(8), 3), (None, 4)] {
        let changed = changed.map(|source| [JobId(source)].into());
        fed.service.sources_changed(changed.as_ref());
        fed.service.decide_matched().await;
        assert_eq!(fed.torrents.handed(), handed, "{changed:?}");
    }
    assert_eq!(
        *fed.torrents.refused.lock().unwrap(),
        [vec![], vec![8, 9], vec![9], vec![]]
    );
    assert_eq!(fed.decided(), None);
}

// The worker hears of it from the torrents, with no time passing.
#[tokio::test]
async fn the_worker_is_woken_by_a_torrent_that_is_ready() {
    let fed = Fed::new().await;
    fed.kept();
    fed.torrents
        .waits(CrossSeedWait::SourceUnchecked, &[7], &[]);
    let service = fed.service.clone();
    let running = tokio::spawn(async move { service.run_matched_worker().await });
    fed.torrents.handed_one().await;
    // Of one it does not wait for nothing comes.
    fed.torrents.ready.send(JobId(6)).unwrap();
    fed.torrents.ready.send(JobId(7)).unwrap();
    let mut handed = fed.torrents.handed.subscribe();
    handed.wait_for(|handed| *handed == 2).await.unwrap();
    running.abort();
}

// Once a route is saved, or the files of the torrents here are indexed, one
// that waits for that is looked at, and no other is.
#[tokio::test]
async fn what_many_wait_for_wakes_them() {
    for (cause, handed) in [
        (CrossSeedWait::NoNetwork, [2, 2]),
        (CrossSeedWait::Indexing, [1, 2]),
        (CrossSeedWait::SourceIncomplete, [1, 1]),
    ] {
        let fed = Fed::new().await;
        fed.kept();
        fed.torrents.waits(cause, &[7], &[]);
        fed.service.decide_matched().await;
        fed.service.routes_changed();
        fed.service.decide_matched().await;
        let mut came = [fed.torrents.handed(), 0];
        fed.service.files_indexed();
        fed.service.decide_matched().await;
        came[1] = fed.torrents.handed();
        assert_eq!(came, handed, "{cause:?}");
    }
}

// One that waits for a torrent while the index is not whole is looked at with
// either.
#[tokio::test]
async fn an_item_that_waits_for_a_torrent_and_the_index_is_woken_by_both() {
    let fed = Fed::new().await;
    fed.kept();
    let incomplete = CrossSeedWait::SourceIncomplete;
    let says = Says::Waits(incomplete, vec![7], vec![], true);
    fed.torrents.says.send_replace(says);
    fed.service.decide_matched().await;
    fed.service.routes_changed();
    fed.service.decide_matched().await;
    assert_eq!(fed.torrents.handed(), 1);
    fed.service.files_indexed();
    fed.service.decide_matched().await;
    assert_eq!(fed.torrents.handed(), 2);
    fed.service.sources_changed(Some(&[JobId(7)].into()));
    fed.service.decide_matched().await;
    assert_eq!(fed.torrents.handed(), 3);
}

// With cross-seeding off an item fetched is not looked at, and the worker looks
// at it once it is on again.
#[tokio::test]
async fn an_item_fetched_waits_while_cross_seeding_is_off() {
    let fed = Fed::new().await;
    fed.kept();
    fed.torrents
        .waits(CrossSeedWait::SourceUnchecked, &[7], &[]);
    switch_cross_seeding(&fed.service, false).await;
    fed.service.decide_matched().await;
    assert_eq!((fed.torrents.handed(), fed.decided()), (0, None));

    let service = fed.service.clone();
    let running = tokio::spawn(async move { service.run_matched_worker().await });
    switch_cross_seeding(&fed.service, true).await;
    fed.torrents.handed_one().await;
    running.abort();
}

// What an item waits for may come while it is looked at.
#[tokio::test]
async fn what_comes_while_an_item_is_looked_at_is_not_missed() {
    let fed = Fed::new().await;
    fed.kept();
    fed.torrents.says.send_replace(Says::Nothing);
    let service = fed.service.clone();
    let looked = tokio::spawn(async move { service.decide_matched().await });
    fed.torrents.handed_one().await;
    fed.service.files_indexed();
    fed.torrents.waits(CrossSeedWait::Indexing, &[], &[]);
    looked.await.unwrap();
    fed.torrents.says.send_replace(Says::NothingAlike);
    fed.service.decide_matched().await;
    assert_eq!(fed.decided(), Some(SnatchDecision::NothingAlike));
}

// A wait is as long as it is, wherever the clock on the wall is put.
#[tokio::test]
async fn a_clock_set_back_holds_up_no_item() {
    let fed = Fed::new().await;
    fed.kept();
    fed.torrents
        .waits(CrossSeedWait::SourceIncomplete, &[7], &[]);
    fed.service.decide_matched().await;
    let wall = &fed.service.inner.clock_epoch;
    wall.fetch_add(86_400, Ordering::SeqCst);
    fed.service.decide_matched().await;
    assert_eq!(fed.torrents.handed(), 1);
    wall.fetch_sub(2 * 86_400, Ordering::SeqCst);
    pass(WAITS_SECS[0]).await;
    fed.service.decide_matched().await;
    assert_eq!(fed.torrents.handed(), 2);
}

// Not decided for as long as its .torrent is kept, it ends with it.
#[tokio::test]
async fn an_item_never_decided_ends_with_its_torrent_file() {
    let fed = Fed::new().await;
    fed.kept();
    fed.torrents
        .waits(CrossSeedWait::SourceIncomplete, &[7], &[]);
    fed.service.decide_matched().await;
    pass(MATCHED_METAINFO_RETENTION_SECS - 60).await;
    fed.service.prune_matched().await;
    assert_eq!(fed.decided(), None);
    pass(120).await;
    fed.service.prune_matched().await;
    let ended = fed.snatch().unwrap();
    assert_eq!(
        (ended.state, ended.decision),
        (SnatchState::Fetched, Some(SnatchDecision::Expired))
    );
    let kept = fed.db.snatch_metainfo(fed.key()).unwrap();
    assert_eq!(kept, KeptMetainfo::Gone);
    fed.service.decide_matched().await;
    assert_eq!(fed.torrents.handed(), 1);
}

// With its route closed nothing is asked for and nothing counted, however
// often; opened, all three fetches are left.
#[tokio::test]
async fn a_fetch_that_never_left_counts_as_none() {
    let fed = Fed::new().await;
    let feed = fed.db.get_rss_feed(1).unwrap().unwrap();
    let item = FeedItem {
        item_id: fed.guid.clone(),
        title: "An item".to_owned(),
        published_at: None,
        size_bytes: Some(SIZE),
        categories: vec![],
        download_url: Some(fed.guid.clone()),
        display_url: None,
        declared: Some(Protocol::Torrent),
    };
    let runtime = fed.service.inner.handle.proxy_runtime().unwrap();
    let route = async |allow_direct| {
        let policy = RoutingPolicy {
            allow_direct,
            ..RoutingPolicy::default()
        };
        fed.db
            .save_proxy_routing_policy(Consumer::Rss(1), &policy)
            .unwrap();
        runtime.reload().await.unwrap();
    };
    let stays = crate::bandwidth::schedule::ScheduleCancellation::new();
    route(false).await;
    for _ in 0..5 {
        let came = fed.service.match_item_cancellable(&feed, &item, &stays);
        let came = came.await;
        assert!(matches!(came, Err(Unmatched::Unsent(_))), "{came:?}");
        assert_eq!(fed.snatch().unwrap().attempts, 0);
    }
    assert_eq!(fed.asked(), 0);
    route(true).await;
    let came = fed.service.match_item_cancellable(&feed, &item, &stays);
    let came = came.await;
    assert!(matches!(came, Err(Unmatched::Unfetched { .. })), "{came:?}");
    assert_eq!((fed.asked(), fed.snatch().unwrap().attempts), (1, 1));
}

// A .torrent that never comes is told of once, when it is given up; one that
// is no cross-seed of anything here is not told of.
#[tokio::test]
async fn an_item_given_up_is_told_of_once() {
    use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
    use crate::post_processing::model::QueueEvent;

    for (answers, told) in [(false, 1), (true, 0)] {
        let fed = Fed::new().await;
        fed.db.enable_queue_scripts_for_test(fed._temp.path());
        if answers {
            *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
        }
        for _ in 0..=FETCH_WAITS_SECS.len() + 1 {
            fed.poll().await;
            pass(2 * FETCH_WAITS_SECS.last().unwrap()).await;
        }
        let state = fed.snatch().unwrap().state;
        assert_eq!(state == SnatchState::GaveUp, !answers, "{state:?}");
        fed.db.admitted_so_far().await;
        let failed = fed.db.queued_script_events(QueueEvent::CrossSeedFailed);
        assert_eq!(failed.len(), told);
        for context in failed {
            assert_eq!(context.env["WEAVER_CROSS_SEED_OUTCOME"], "fetch_failed");
            assert_eq!(context.env["WEAVER_CROSS_SEED_ORIGIN"], "feed");
            assert_eq!(context.env["WEAVER_CROSS_SEED_SOURCE_ID"], "");
        }
    }
}

// A build without RSS feeds polls none, by itself or when asked, and says
// why; the feed stored stays as it is. What an earlier build fetched is still
// gone on with.
#[tokio::test]
async fn a_build_without_rss_feeds_polls_none() {
    let mut fed = Fed::new().await;
    fed.kept();
    let stored = fed.db.get_rss_feed(1).unwrap();
    fed.db.set_rss_feeds(RssFeeds::LeftOut);
    fed.restart(Says::NothingAlike);
    let running = fed.service.start_background_loop();
    fed.torrents.handed_one().await;
    fed.service.decide_matched().await;
    assert_eq!(fed.decided(), Some(SnatchDecision::NothingAlike));
    assert!(fed.service.request_background_sync().is_err());
    for refused in [
        fed.service.run_all_sync().await.map(|_| ()),
        fed.service.preview_feed(1).await.map(|_| ()),
    ] {
        assert!(
            matches!(refused, Err(RssServiceError::NotInBuild(_))),
            "{refused:?}"
        );
    }
    assert_eq!(fed.asked(), 0);
    assert_eq!(fed.seen(), []);
    assert_eq!(fed.db.get_rss_feed(1).unwrap(), stored);
    running.abort();
}

// A build without search sources still polls its feeds and hands on what a
// rule matches.
#[tokio::test]
async fn a_build_without_search_sources_still_matches_a_feeds_items() {
    let mut fed = Fed::new().await;
    *fed.answer.lock().unwrap() = (StatusCode::OK, b"d4:infodee");
    fed.db.set_search_sources(SearchSources::LeftOut);
    fed.restart(Says::NothingAlike);
    let report = fed.poll().await;
    assert_eq!((report.feeds_polled, report.errors.len()), (1, 0));
    assert_eq!(fed.decided(), Some(SnatchDecision::NothingAlike));
    assert_eq!((fed.asked(), fed.torrents.handed()), (1, 1));
}
