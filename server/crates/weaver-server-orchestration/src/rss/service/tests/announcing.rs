// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// What an announced release is answered, and when it is asked for, on the
// service's own clock.

use std::collections::BTreeMap;

use weaver_server_composition::persistence::sql_runtime::{SqlArg, SqlRuntime};

use super::matching::{count_writes, pass, writes};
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
use crate::rss::announcing::MAX_WAITING;
use crate::rss::persistence::announce_hash;
use crate::rss::{AnnounceRefusal, Announced, Announcement};
use crate::torrents::model::CrossSeedOrigin;
use crate::torrents::snatches::{
    CrossSeedSnatches, FETCH_WAITS_SECS, Snatch, SnatchDecision, SnatchKey, SnatchState,
};
use crate::torrents::title_key::TorrentTitleQueries;

const SIZE: u64 = 100_000;
const LINK: &str = "http://tracker.test/a.torrent";

// Torrents that find nothing alike in any, and what each .torrent was asked
// for with.
struct Torrents {
    taking: AtomicBool,
    comes: AtomicBool,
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
        Ok(if self.comes.load(Ordering::SeqCst) {
            Ok(b"d4:infodee".to_vec())
        } else {
            Err(TorrentFetchError::Status(
                reqwest::StatusCode::SERVICE_UNAVAILABLE,
            ))
        })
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
        db.run_sql_blocking(async move {
            SqlRuntime::execute(
                datastore.write_exec(),
                "INSERT INTO torrents \
                        (job_id, infohash_v1, name, source, added_at_ms, state, total_length, completed_at_ms) \
                 VALUES (7, {}, 'Silver.Horizon.S01E02.1080p.WEB-GRP', 'metainfo', 1, 'seeding', {}, 1)",
                &[SqlArg::Bytes(vec![7; 20]), SqlArg::I64(SIZE as i64)],
            )
            .await
        })
        .unwrap();
        let mut unkeyed = db.title_key_backfill().unwrap().unwrap();
        while db.key_stored_titles(&mut unkeyed).unwrap() {}
        let torrents = Arc::new(Torrents {
            taking: AtomicBool::new(true),
            comes: AtomicBool::new(false),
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

// The episode held, by another name.
fn release(guid: &str) -> Announcement {
    Announcement {
        name: "Silver Horizon S01E02 2160p BluRay-OTHER".to_owned(),
        link: reqwest::Url::parse(LINK).unwrap(),
        tracker: "A tracker".to_owned(),
        guid: guid.to_owned(),
        cookie: None,
        size: None,
    }
}

// Announced as often as it likes, a release whose .torrent does not come is
// asked for three times, no sooner than each wait is over.
#[tokio::test]
async fn a_release_whose_fetch_fails_is_asked_for_three_times() {
    let told = Told::new();
    for (made, wait) in (1..).zip(FETCH_WAITS_SECS) {
        assert_eq!(told.told(release("a")).await, Announced::Taken);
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
        assert_eq!(told.snatch("a").unwrap(), failed);
        pass(60).await;
    }
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    told.service.fetch_announced().await;
    let gave_up = told.snatch("a").unwrap();
    assert_eq!((gave_up.state, gave_up.attempts), (SnatchState::GaveUp, 3));
    pass(86_400).await;
    assert_eq!(told.told(release("a")).await, Announced::Nothing);
    assert_eq!((told.asked(), told.snatch("a")), (3, Some(gave_up)));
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
        other("Silver Horizon S01 1080p WEB-GRP"),
        other("Another Title S01E02 1080p WEB-GRP"),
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

// The cookie goes with the link and nothing else is asked with it; the
// torrents are told who asks, and the release is answered as they decided.
#[tokio::test]
async fn a_release_is_fetched_with_its_cookie_and_decided() {
    let told = Told::new();
    told.torrents.comes.store(true, Ordering::SeqCst);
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
        [CrossSeedAsker::ANNOUNCE]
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

// Its link went with the process: the release is not asked for again, and is
// answered from its row.
#[tokio::test]
async fn a_release_not_fetched_before_a_restart_is_left() {
    let mut told = Told::new();
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    told.restart();
    assert_eq!(told.told(release("a")).await, Announced::Taken);
    let mut next = release("b");
    next.link = reqwest::Url::parse("http://tracker.test/b.torrent").unwrap();
    assert_eq!(told.told(next).await, Announced::Taken);
    // The first there is to fetch.
    told.service.fetch_announced().await;
    assert_eq!(
        *told.torrents.asked.lock().unwrap(),
        [("http://tracker.test/b.torrent".to_owned(), None)]
    );
    assert_eq!(told.snatch("a").unwrap().state, SnatchState::Fetching);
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
