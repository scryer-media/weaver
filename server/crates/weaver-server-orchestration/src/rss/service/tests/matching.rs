// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// When an item a rule matches is asked for, on the service's own clock.

use std::collections::BTreeMap;

use tokio::sync::watch;
use weaver_server_composition::persistence::sql_runtime::{SqlArg, SqlRow, SqlRuntime};

use super::*;
use crate::SchedulerError;
use crate::ingest::TorrentFetchError;
use crate::jobs::JobId;
use crate::jobs::class::{
    CrossSeedAnswer, CrossSeedAsker, CrossSeedRefused, JobClass, RefusalReason,
};
use crate::jobs::handle::QueueAction;
use crate::jobs::model::Protocol;
use crate::proxies::ProxyRuntime;
use crate::rss::matching::UNDECIDED_WAIT_SECS;
use crate::rss::model::RSS_SEEN_RETENTION_SECS;
use crate::rss::persistence::guid_hash;
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, FETCH_WAITS_SECS, Snatch, SnatchDecision, SnatchKey, SnatchState,
};

const SIZE: u64 = 100_000;

// What the torrents say to each item handed to them.
#[derive(Clone)]
enum Says {
    // Nothing, until they say something else: a proof still being read.
    Nothing,
    NothingAlike,
    Refused(RefusalReason),
}

// Torrents that take new ones, and how often one was handed to them.
struct Torrents {
    handed: watch::Sender<usize>,
    says: watch::Sender<Says>,
}

impl Torrents {
    fn saying(says: Says) -> Arc<Self> {
        Arc::new(Self {
            handed: watch::Sender::new(0),
            says: watch::Sender::new(says),
        })
    }

    fn handed(&self) -> usize {
        *self.handed.borrow()
    }

    async fn handed_one(&self) {
        let mut handed = self.handed.subscribe();
        handed.wait_for(|handed| *handed > 0).await.unwrap();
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
    ) -> Result<CrossSeedAnswer, AddRefusal> {
        self.handed.send_modify(|handed| *handed += 1);
        let mut says = self.says.subscribe();
        let said = says.wait_for(|says| !matches!(says, Says::Nothing)).await;
        match said.unwrap().clone() {
            Says::Refused(reason) => Err(AddRefusal {
                reason,
                text: "not now".to_owned(),
            }),
            Says::Nothing | Says::NothingAlike => Ok(CrossSeedAnswer {
                hashes: None,
                added: Err(CrossSeedRefused {
                    decision: SnatchDecision::NothingAlike,
                    text: "nothing alike".to_owned(),
                }),
            }),
        }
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
                    *given.lock().unwrap()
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
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(secs as u64)).await;
    tokio::time::resume();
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

// An item that could not be decided is handed over again only once its wait
// is over, by the first poll after it; one that torrents turned away because
// they are off, by the first poll with them on.
#[tokio::test]
async fn an_item_not_decided_waits_to_be_handed_over_again() {
    let mut fed = Fed::new().await;
    fed.kept();
    fed.restart(Says::Refused(RefusalReason::State));
    fed.service.decide_matched().await;
    for wait in [0, UNDECIDED_WAIT_SECS - 60] {
        pass(wait).await;
        fed.poll().await;
        assert_eq!((fed.torrents.handed(), fed.decided()), (1, None));
    }
    let says = &fed.torrents.says;
    says.send_replace(Says::Refused(RefusalReason::Off));
    pass(60).await;
    fed.poll().await;
    assert_eq!((fed.torrents.handed(), fed.decided()), (2, None));
    fed.torrents.says.send_replace(Says::NothingAlike);
    fed.poll().await;
    assert_eq!(fed.torrents.handed(), 3);
    assert_eq!(fed.decided(), Some(SnatchDecision::NothingAlike));
    assert_eq!(fed.asked(), 0);
}
