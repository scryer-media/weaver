// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What an announced release is answered, and when it is asked for, on the
// service's own clock.

use std::collections::BTreeMap;
use std::task::Poll;

use weaver_server_composition::persistence::sql_runtime::{SqlArg, SqlRuntime};

use super::matching::{count_writes, pass, writes};
use super::*;
use crate::SchedulerError;
use crate::ingest::TorrentFetchError;
use crate::jobs::JobId;
use crate::jobs::class::{CrossSeedAnswer, CrossSeedAsker, CrossSeedCame, JobClass, RefusalReason};
use crate::jobs::handle::QueueAction;
use crate::jobs::model::Protocol;
use crate::proxies::ProxyRuntime;
use crate::rss::announcing::{MAX_PARKED, MAX_PARKED_OF_HOST, MAX_WAITING, STORE_WAIT_SECS};
use crate::rss::matching::{LAST_WAIT_SECS, WAITS_SECS};
use crate::rss::persistence::announce_hash;
use crate::rss::{AnnounceRefusal, Announced, Announcement};
use crate::settings::model::{CrossSeedingRefusal, CrossSeedingState};
use crate::torrents::cross_seed::Reached;
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::sessions::{RouteFailure, TorrentRouteReason};
use crate::torrents::snatches::{
    CrossSeedSnatches, FETCH_WAITS_SECS, Snatch, SnatchDecision, SnatchKey, SnatchState,
};
use crate::torrents::title_key::title_args;

const SIZE: u64 = 100_000;
// What the torrent held is called.
const HELD: &str = "Silver.Horizon.S01E02.1080p.WEB-GRP";
const LINK: &str = "http://tracker.test/a.torrent";

// What comes of the fetch of a .torrent.
#[derive(Clone, Copy)]
enum Comes {
    Fails,
    Body,
    // Its route is down.
    NeverLeaves,
}

// Torrents that find nothing alike in any, and what each .torrent was asked
// for with.
struct Torrents {
    taking: AtomicBool,
    comes: StdMutex<Comes>,
    asked: StdMutex<Vec<(String, Option<String>)>>,
    askers: StdMutex<Vec<CrossSeedAsker>>,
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
        if self.taking.load(Ordering::SeqCst) {
            return Ok(());
        }
        Err(AddRefusal {
            reason: RefusalReason::State,
            text: "switched off".to_owned(),
        })
    }

    async fn add(&self, _: Submission) -> Result<JobId, AddRefusal> {
        unreachable!("an announced release is only ever a cross-seed")
    }

    async fn fetch(
        &self,
        _: &ProxyRuntime,
        link: &reqwest::Url,
        cookie: Option<&str>,
    ) -> Result<Result<Vec<u8>, TorrentFetchError>, AddRefusal> {
        let asked = (link.to_string(), cookie.map(str::to_owned));
        self.asked.lock().unwrap().push(asked);
        Ok(match *self.comes.lock().unwrap() {
            Comes::Body => Ok(b"d4:infodee".to_vec()),
            Comes::Fails => Err(TorrentFetchError::Status(
                reqwest::StatusCode::SERVICE_UNAVAILABLE,
            )),
            Comes::NeverLeaves => Err(TorrentFetchError::RouteDown(RouteFailure {
                reason: TorrentRouteReason::LegDown,
                detail: None,
            })),
        })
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
}

// The service with one whole torrent held, of `SIZE` bytes.
struct Told {
    temp: TempDir,
    db: Database,
    service: RssService,
    torrents: Arc<Torrents>,
}

impl Told {
    fn new() -> Self {
        let temp = TempDir::new().unwrap();
        let db = Database::open_in_memory().unwrap();
        let datastore = db.datastore();
        let [whole, bare] = title_args(HELD, None);
        db.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO torrents \
                        (job_id, infohash_v1, name, source, added_at_ms, state, total_length, completed_at_ms, \
                         title_key, title_key_bare) \
                 VALUES (7, {}, {}, 'metainfo', 1, 'seeding', {}, 1, {}, {})",
                &[
                    SqlArg::Bytes(vec![7; 20]),
                    SqlArg::Text(HELD.to_owned()),
                    SqlArg::I64(SIZE as i64),
                    whole,
                    bare,
                ],
            )
            .await
        })
        .unwrap();
        let torrents = Arc::new(Torrents {
            taking: AtomicBool::new(true),
            comes: StdMutex::new(Comes::Fails),
            asked: StdMutex::default(),
            askers: StdMutex::default(),
        });
        let service = build_service(temp.path(), db.clone());
        let told = Self {
            temp,
            db,
            service,
            torrents,
        };
        told.seat();
        told
    }

    fn seat(&self) {
        let classes = self.service.inner.handle.state().classes();
        classes.seat(Arc::clone(&self.torrents) as Arc<dyn JobClass>);
    }

    fn restart(&mut self) {
        self.service = build_service(self.temp.path(), self.db.clone());
        self.seat();
    }

    async fn told(&self, release: Announcement) -> Announced {
        self.service.announce(release).await.unwrap()
    }

    fn sql(&self, sql: &'static str) {
        let datastore = self.db.datastore();
        self.db
            .run_sql_blocking(
                async move { SqlRuntime::execute(datastore.write_exec(), sql, &[]).await },
            )
            .unwrap();
    }

    fn comes(&self, comes: Comes) {
        *self.torrents.comes.lock().unwrap() = comes;
    }

    fn asked(&self) -> usize {
        self.torrents.asked.lock().unwrap().len()
    }

    fn snatch(&self, guid: &str) -> Option<Snatch> {
        self.db.snatch(key(guid)).unwrap()
    }
}

fn key(guid: &str) -> SnatchKey {
    SnatchKey {
        origin: CrossSeedOrigin::Announce,
        origin_id: 0,
        guid_hash: announce_hash("A tracker", guid),
    }
}

// The torrent held, its name written another way.
fn release(guid: &str) -> Announcement {
    Announcement {
        name: "Silver Horizon S01E02 1080p [WEB] GRP".to_owned(),
        link: reqwest::Url::parse(LINK).unwrap(),
        tracker: "A tracker".to_owned(),
        guid: guid.to_owned(),
        cookie: None,
        size: None,
    }
}

// The same of another tracker's host.
fn release_of(host: usize, guid: &str) -> Announcement {
    let link = format!("http://tracker-{host}.test/a.torrent");
    Announcement {
        link: reqwest::Url::parse(&link).unwrap(),
        ..release(guid)
    }
}

// Announced once or as often as it likes, a release whose .torrent does not
// come is asked for three times, as each wait is over and no sooner.
#[tokio::test]
async fn a_release_whose_fetch_fails_is_asked_for_three_times() {
    let told = Told::new();
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    for (made, wait) in (1..).zip(FETCH_WAITS_SECS) {
        assert_eq!(told.snatch("a").unwrap().state, SnatchState::Fetching);
        told.service.fetch_announced().await;
        assert_eq!(told.asked(), made);
        let failed = told.snatch("a").unwrap();
        assert_eq!(
            (failed.state, failed.decision, failed.attempts as usize),
            (SnatchState::Failed, Some(SnatchDecision::FetchFailed), made)
        );
        let left = failed.next_attempt_at.unwrap() - told.service.now();
        assert!((1..=wait).contains(&left), "{left}");
        // With a minute of the wait left it is not settled, and not asked
        // for: its row stays as it is.
        pass(left - 60).await;
        assert_eq!(told.told(release("a")).await, Announced::Taken);
        // Nor does a route saved bring it any sooner.
        told.service.routes_changed();
        told.service.unpark().await;
        assert_eq!(told.snatch("a").unwrap(), failed);
        pass(60).await;
        told.service.unpark().await;
    }
    told.service.fetch_announced().await;
    let gave_up = told.snatch("a").unwrap();
    assert_eq!((gave_up.state, gave_up.attempts), (SnatchState::GaveUp, 3));
    pass(86_400).await;
    assert_eq!(told.told(release("a")).await, Announced::Nothing);
    assert_eq!((told.asked(), told.snatch("a")), (3, Some(gave_up)));
}

// The torrent it may be is not whole: it is taken, and asked for only once
// there is a whole one, when its wait is over.
#[tokio::test]
async fn a_release_of_a_torrent_not_whole_waits_for_it() {
    let told = Told::new();
    told.comes(Comes::Body);
    let sized = || Announcement {
        size: Some(SIZE),
        ..release("a")
    };
    told.sql("UPDATE torrents SET completed_at_ms = NULL");
    count_writes(&told.db);
    assert_eq!(told.told(sized()).await, Announced::Taken);
    for wait in WAITS_SECS {
        pass(wait).await;
        told.service.unpark().await;
        // Held already, it is not taken twice.
        assert_eq!(told.told(sized()).await, Announced::Taken);
    }
    assert_eq!((writes(&told.db), told.snatch("a")), (0, None));
    // Of a size none held is near it is none's.
    let other = Announcement {
        size: Some(2 * SIZE),
        ..release("b")
    };
    assert_eq!(told.told(other).await, Announced::Nothing);

    told.sql("UPDATE torrents SET completed_at_ms = 1");
    pass(LAST_WAIT_SECS - 60).await;
    told.service.unpark().await;
    assert_eq!(told.snatch("a"), None);
    pass(60).await;
    told.service.unpark().await;
    told.service.fetch_announced().await;
    let came = told.snatch("a").unwrap();
    assert_eq!((came.state, came.attempts), (SnatchState::Fetched, 1));
    assert_eq!(told.asked(), 1);
}

// The torrent gone, what waited for it is let go; and those that wait take
// up the places there are, so many of one tracker's and so many in all.
#[tokio::test]
async fn releases_that_wait_for_a_torrent_are_bounded() {
    let told = Told::new();
    told.sql("UPDATE torrents SET completed_at_ms = NULL");
    let hosts = MAX_PARKED / MAX_PARKED_OF_HOST;
    for host in 0..hosts {
        for at in 0..MAX_PARKED_OF_HOST {
            let next = release_of(host, &format!("{host}-{at}"));
            assert_eq!(told.told(next).await, Announced::Taken);
        }
        let refused = told.service.announce(release_of(host, "more")).await;
        assert!(matches!(refused, Err(AnnounceRefusal::Full)), "{refused:?}");
    }
    let refused = told.service.announce(release_of(hosts, "late")).await;
    assert!(matches!(refused, Err(AnnounceRefusal::Full)), "{refused:?}");
    told.sql("DELETE FROM torrents");
    pass(WAITS_SECS[0]).await;
    told.service.unpark().await;
    assert!(!told.service.inner.announcing.full(&release("a").link));
    assert_eq!(told.told(release_of(0, "0-0")).await, Announced::Nothing);
    assert_eq!(told.asked(), 0);
}

// One that names nothing held, or is of a size nothing held is near, is no
// row and no request.
#[tokio::test]
async fn a_release_like_nothing_held_is_not_asked_for() {
    let told = Told::new();
    count_writes(&told.db);
    let other = |name: &str| Announcement {
        name: name.to_owned(),
        ..release("a")
    };
    let sized = |size| Announcement {
        size: Some(size),
        ..release("a")
    };
    for unlike in [
        other("Silver Horizon S01E03 1080p WEB-GRP"),
        other("Silver Horizon S01E02 2160p WEB-GRP"),
        other("Silver Horizon S01E02 1080p WEB-OTHER"),
        other("Silver Horizon"),
        other("..."),
        sized(SIZE * 103 / 100),
        sized(SIZE * 97 / 100),
        sized(u64::MAX),
    ] {
        assert_eq!(told.told(unlike).await, Announced::Nothing);
    }
    assert_eq!((writes(&told.db), told.snatch("a")), (0, None));
    assert_eq!(told.told(sized(SIZE * 101 / 100)).await, Announced::Taken);
    told.service.fetch_announced().await;
    assert_eq!(told.asked(), 1);
}

// A release named as a finished Usenet job is, and of about its size, is
// asked for while that is on. Off, none is looked for: with nothing to read,
// nothing fails.
#[tokio::test]
async fn a_release_like_a_finished_job_is_asked_for_only_while_that_is_on() {
    let tool = |size| Announcement {
        name: "Tool 1.2".to_owned(),
        size,
        ..release("a")
    };
    let told = Told::new();
    finished_job(&told.db, 8, "tool-1.2", SIZE);
    with_finished_jobs(&told.service, true).await;
    for unlike in [
        tool(Some(SIZE * 103 / 100)),
        Announcement {
            name: "Tool 1.3".to_owned(),
            ..tool(None)
        },
    ] {
        assert_eq!(told.told(unlike).await, Announced::Nothing);
    }
    for like in [None, Some(SIZE * 101 / 100)] {
        assert_eq!(told.told(tool(like)).await, Announced::Taken);
    }
    told.service.fetch_announced().await;
    assert_eq!(told.asked(), 1);

    let told = Told::new();
    finished_job(&told.db, 8, "tool-1.2", SIZE);
    with_finished_jobs(&told.service, false).await;
    no_finished_jobs(&told.db);
    for like in [None, Some(SIZE)] {
        assert_eq!(told.told(tool(like)).await, Announced::Nothing);
    }
    assert_eq!(told.snatch("a"), None);
}

// The cookie goes with the link and nothing else is asked with it; the
// torrents are told who asks, and the release is answered as they decided.
#[tokio::test]
async fn a_release_is_fetched_with_its_cookie_and_decided() {
    let told = Told::new();
    told.comes(Comes::Body);
    let mut with_cookie = release("a");
    with_cookie.cookie = Some("uid=1".to_owned());
    assert_eq!(told.told(with_cookie).await, Announced::Taken);
    told.service.fetch_announced().await;
    // Not decided yet.
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    told.service.decide_matched().await;
    assert_eq!(told.told(release("a")).await, Announced::Nothing);
    assert_eq!(told.told(release("b")).await, Announced::Taken);
    told.service.fetch_announced().await;
    assert_eq!(
        *told.torrents.asked.lock().unwrap(),
        [
            (LINK.to_owned(), Some("uid=1".to_owned())),
            (LINK.to_owned(), None)
        ]
    );
    assert_eq!(
        *told.torrents.askers.lock().unwrap(),
        [CrossSeedAsker::ANNOUNCE.for_item(key("a"))]
    );
}

// With as many waiting as may, another is refused and leaves nothing; one of
// those that wait is answered as before.
#[tokio::test]
async fn a_release_past_the_most_that_wait_is_refused() {
    let told = Told::new();
    for at in 0..MAX_WAITING {
        assert_eq!(told.told(release(&at.to_string())).await, Announced::Taken);
    }
    count_writes(&told.db);
    let refused = told.service.announce(release("late")).await;
    assert!(matches!(refused, Err(AnnounceRefusal::Full)), "{refused:?}");
    assert_eq!(told.told(release("0")).await, Announced::Taken);
    assert_eq!((writes(&told.db), told.snatch("late")), (0, None));
    told.service.fetch_announced().await;
    assert_eq!(told.told(release("late")).await, Announced::Taken);
}

// Its link went with the process: whoever announces it again has it fetched,
// and it is a cross-seed or none as if nothing had been.
#[tokio::test]
async fn a_release_not_fetched_before_a_restart_is_taken_up_again() {
    let mut told = Told::new();
    told.comes(Comes::Body);
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    told.restart();
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    // This process holds it now: another is no second fetch.
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    let mut next = release("b");
    next.link = reqwest::Url::parse("http://tracker.test/b.torrent").unwrap();
    assert_eq!(told.told(next).await, Announced::Taken);
    for _ in 0..2 {
        told.service.fetch_announced().await;
    }
    let asked = told.torrents.asked.lock().unwrap().clone();
    let links: Vec<_> = asked.iter().map(|(link, _)| link.as_str()).collect();
    assert_eq!(links, [LINK, "http://tracker.test/b.torrent"]);
    told.service.decide_matched().await;
    let taken = told.snatch("a").unwrap();
    assert_eq!(
        (taken.state, taken.decision, taken.attempts),
        (SnatchState::Fetched, Some(SnatchDecision::NothingAlike), 2)
    );
}

// The fetch an earlier run began may have left: it counts, and the third is
// the last.
#[tokio::test]
async fn a_release_is_taken_up_three_times_in_all() {
    let mut told = Told::new();
    for attempts in 1..=3 {
        assert_eq!(told.told(release("a")).await, Announced::Taken);
        let was = told.snatch("a").unwrap();
        assert_eq!((was.state, was.attempts), (SnatchState::Fetching, attempts));
        told.restart();
    }
    for _ in 0..2 {
        assert_eq!(told.told(release("a")).await, Announced::Nothing);
        let was = told.snatch("a").unwrap();
        assert_eq!((was.state, was.attempts), (SnatchState::GaveUp, 3));
    }
    assert_eq!(told.asked(), 0);
}

// Announced while it is being fetched, or its answer kept, it is not fetched
// twice; and one whose answer could not be kept is fetched again a while
// later, announced again or not.
#[tokio::test]
async fn an_answer_that_was_not_kept_is_asked_for_again() {
    let told = Told::new();
    told.comes(Comes::Body);
    let sql = |sql| told.sql(sql);
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    sql(
        "CREATE TRIGGER broken BEFORE UPDATE ON cross_seed_snatches \
         BEGIN SELECT RAISE(ABORT, 'broken'); END",
    );
    told.service.fetch_announced().await;
    let left = told.snatch("a").unwrap();
    assert_eq!((left.state, left.attempts), (SnatchState::Fetching, 1));
    sql("DROP TRIGGER broken");
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    told.service.unpark().await;
    assert_eq!(told.snatch("a").unwrap(), left);
    pass(STORE_WAIT_SECS).await;
    told.service.unpark().await;
    told.service.fetch_announced().await;
    let came = told.snatch("a").unwrap();
    assert_eq!((came.state, came.attempts), (SnatchState::Fetched, 2));
    assert_eq!(told.asked(), 2);
}

// One whose route is down is held with its link, at no cost to its count,
// until a route is saved or its wait is over.
#[tokio::test]
async fn a_release_whose_fetch_never_left_waits_for_its_route() {
    for saved in [true, false] {
        let told = Told::new();
        told.comes(Comes::NeverLeaves);
        assert_eq!(told.told(release("a")).await, Announced::Taken);
        for (made, wait) in (1..).zip(WAITS_SECS) {
            told.service.fetch_announced().await;
            assert_eq!(told.asked(), made);
            assert_eq!(told.snatch("a").unwrap().attempts, 0);
            // Held already, it is not taken twice.
            assert_eq!(told.told(release("a")).await, Announced::Taken);
            if saved {
                told.service.routes_changed();
            } else {
                pass(wait - 60).await;
                told.service.unpark().await;
                assert_eq!(told.snatch("a").unwrap().state, SnatchState::Failed);
                pass(60).await;
            }
            told.service.unpark().await;
            assert_eq!(told.snatch("a").unwrap().state, SnatchState::Fetching);
        }
        told.comes(Comes::Body);
        told.service.fetch_announced().await;
        let came = told.snatch("a").unwrap();
        assert_eq!((came.state, came.attempts), (SnatchState::Fetched, 1));
    }
}

// With as many to be fetched again as may be held, another is refused, and
// none of those taken is let go.
#[tokio::test]
async fn a_release_past_the_most_held_is_refused() {
    let told = Told::new();
    for at in 0..MAX_PARKED {
        let next = release_of(at % 5, &at.to_string());
        assert_eq!(told.told(next).await, Announced::Taken);
        // Taken before there were as many, it is held as well.
        if at + 1 == MAX_PARKED {
            assert_eq!(told.told(release("over")).await, Announced::Taken);
            told.service.fetch_announced().await;
        }
        told.service.fetch_announced().await;
    }
    let refused = told.service.announce(release("late")).await;
    assert!(matches!(refused, Err(AnnounceRefusal::Full)), "{refused:?}");
    assert_eq!(told.snatch("late"), None);
    assert_eq!(told.told(release("0")).await, Announced::Taken);
    told.comes(Comes::Body);
    pass(FETCH_WAITS_SECS[0] + 60).await;
    tokio::join!(told.service.unpark(), async {
        for _ in 0..=MAX_PARKED {
            told.service.fetch_announced().await;
        }
    });
    for guid in ["0", "over"] {
        assert_eq!(told.snatch(guid).unwrap().state, SnatchState::Fetched);
    }
    assert_eq!(told.told(release("late")).await, Announced::Taken);
}

// The releases of a tracker that does not answer take up so many of those
// places and no more, however many there are: the others keep theirs.
#[tokio::test]
async fn one_trackers_releases_leave_places_for_the_others() {
    let told = Told::new();
    let taken = async |release| assert_eq!(told.told(release).await, Announced::Taken);
    for at in 0..MAX_WAITING - 1 {
        taken(release_of(0, &at.to_string())).await;
    }
    for _ in 0..MAX_WAITING - 1 {
        told.service.fetch_announced().await;
    }
    let refused = told.service.announce(release_of(0, "late")).await;
    assert!(matches!(refused, Err(AnnounceRefusal::Full)), "{refused:?}");
    assert_eq!(told.snatch("late"), None);
    for host in 1..=3 {
        for at in 0..MAX_PARKED_OF_HOST {
            taken(release_of(host, &format!("{host}-{at}"))).await;
            told.service.fetch_announced().await;
        }
    }
    // None of those taken was let go.
    told.comes(Comes::Body);
    pass(FETCH_WAITS_SECS[0] + 60).await;
    let held = MAX_WAITING - 1 + 3 * MAX_PARKED_OF_HOST;
    tokio::join!(told.service.unpark(), async {
        for _ in 0..held {
            told.service.fetch_announced().await;
        }
    });
    for guid in [&(MAX_WAITING - 2).to_string(), "3-15"] {
        assert_eq!(told.snatch(guid).unwrap().state, SnatchState::Fetched);
    }
}

// Due, and with no place in the queue yet, they are held as before: another
// of their host is refused until they have one.
#[tokio::test]
async fn a_release_due_again_counts_until_it_has_a_place() {
    let told = Told::new();
    let taken = async |release| assert_eq!(told.told(release).await, Announced::Taken);
    for at in 0..MAX_PARKED_OF_HOST {
        taken(release_of(0, &format!("due-{at}"))).await;
        told.service.fetch_announced().await;
    }
    pass(FETCH_WAITS_SECS[0] + 60).await;
    // Every place in the queue is taken.
    for at in 0..MAX_WAITING {
        taken(release_of(1, &format!("new-{at}"))).await;
    }
    told.comes(Comes::Body);
    let announcing = &told.service.inner.announcing;
    let link = release_of(0, "").link;
    let mut unpark = std::pin::pin!(told.service.unpark());
    // It goes as far as it can with no place.
    let waits = std::future::poll_fn(|cx| Poll::Ready(unpark.as_mut().poll(cx).is_pending()));
    assert!(waits.await);
    assert!(announcing.full(&link));
    tokio::join!(unpark, async {
        for _ in 0..MAX_WAITING + MAX_PARKED_OF_HOST {
            told.service.fetch_announced().await;
        }
    });
    assert!(!announcing.full(&link));
    for at in 0..MAX_PARKED_OF_HOST {
        let came = told.snatch(&format!("due-{at}")).unwrap();
        assert_eq!(came.state, SnatchState::Fetched);
    }
}

// Its wait is as long as it is, wherever the clock on the wall is put.
#[tokio::test]
async fn a_clock_set_back_or_on_moves_no_release() {
    let told = Told::new();
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    told.service.fetch_announced().await;
    let wall = &told.service.inner.clock_epoch;
    wall.fetch_add(2 * 86_400, Ordering::SeqCst);
    told.service.unpark().await;
    assert_eq!(told.snatch("a").unwrap().state, SnatchState::Failed);
    wall.fetch_sub(4 * 86_400, Ordering::SeqCst);
    pass(FETCH_WAITS_SECS[0]).await;
    told.service.unpark().await;
    assert_eq!(told.snatch("a").unwrap().state, SnatchState::Fetching);
    told.service.fetch_announced().await;
    assert_eq!(told.asked(), 2);
}

// A store that does not answer as a release is taken up again costs it
// nothing but a wait.
#[tokio::test]
async fn a_release_outlasts_a_store_that_does_not_answer() {
    let told = Told::new();
    let sql = |sql| told.sql(sql);
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    told.service.fetch_announced().await;
    pass(FETCH_WAITS_SECS[0] + 60).await;
    sql(
        "CREATE TRIGGER broken BEFORE UPDATE ON cross_seed_snatches \
         BEGIN SELECT RAISE(ABORT, 'broken'); END",
    );
    told.service.unpark().await;
    assert_eq!(told.snatch("a").unwrap().state, SnatchState::Failed);
    sql("DROP TRIGGER broken");
    // Begun by a write whose answer was lost, it is taken up all the same.
    for state in ["failed", "fetching"] {
        if state == "fetching" {
            told.service.fetch_announced().await;
            pass(FETCH_WAITS_SECS[1] + 60 - STORE_WAIT_SECS).await;
            sql("UPDATE cross_seed_snatches SET state = 'fetching'");
        }
        pass(STORE_WAIT_SECS).await;
        told.service.unpark().await;
        assert_eq!(told.snatch("a").unwrap().state, SnatchState::Fetching);
    }
    told.comes(Comes::Body);
    told.service.fetch_announced().await;
    assert_eq!(told.snatch("a").unwrap().state, SnatchState::Fetched);
}

#[tokio::test]
async fn no_release_is_taken_while_torrents_take_none() {
    let told = Told::new();
    told.torrents.taking.store(false, Ordering::SeqCst);
    count_writes(&told.db);
    let refused = told.service.announce(release("a")).await;
    assert!(matches!(refused, Err(AnnounceRefusal::Off)), "{refused:?}");
    assert_eq!(writes(&told.db), 0);
}

// With cross-seeding off, or in a build without it, no release is taken,
// whether torrents are taken or not, and nothing of it is kept.
#[tokio::test]
async fn no_release_is_taken_unless_cross_seeding_is_on() {
    let told = Told::new();
    count_writes(&told.db);
    for (state, why) in [
        (CrossSeedingState::Off, CrossSeedingRefusal::Off),
        (CrossSeedingState::LeftOut, CrossSeedingRefusal::LeftOut),
    ] {
        told.service
            .inner
            .config
            .write()
            .await
            .torrent
            .cross_seeding = state;
        for taking in [true, false] {
            told.torrents.taking.store(taking, Ordering::SeqCst);
            match told.service.announce(release("a")).await {
                Err(AnnounceRefusal::NoCrossSeeding(refused)) => assert_eq!(refused, why),
                other => panic!("{state:?}: {other:?}"),
            }
        }
    }
    assert_eq!(writes(&told.db), 0);
    assert_eq!(told.asked(), 0);
}

// One taken before cross-seeding was turned off is not asked for while it is
// off, however long, and is asked for once it is on again.
#[tokio::test]
async fn a_release_taken_waits_while_cross_seeding_is_off() {
    let told = Told::new();
    told.comes(Comes::Body);
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    switch_cross_seeding(&told.service, false).await;
    told.service.fetch_announced().await;
    assert_eq!(told.asked(), 0);
    assert_eq!(told.snatch("a").unwrap().attempts, 0);

    switch_cross_seeding(&told.service, true).await;
    told.service.unpark().await;
    told.service.fetch_announced().await;
    let came = told.snatch("a").unwrap();
    assert_eq!((came.state, came.attempts), (SnatchState::Fetched, 1));
    assert_eq!(told.asked(), 1);
}
