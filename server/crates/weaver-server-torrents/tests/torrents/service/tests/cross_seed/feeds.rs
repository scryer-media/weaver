// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds a feed asks for, by a rule that matches its items to torrents
// held here: each item's .torrent is asked for once, whatever comes of it.

use std::collections::HashMap;
use std::sync::Mutex;

use axum::extract::State;
use axum::http::{StatusCode, Uri};
use tracing::field::{Field, Visit};
use tracing::{Event, Metadata, Subscriber, span};

mod announces;

use super::*;
use crate::proxies::{Consumer, ProxiesPersistenceQueries, RoutingPolicy};
use crate::rss::persistence::guid_hash;
use crate::rss::service::test_fixture::{build_service, search_sources};
use crate::rss::{
    RssFeedRow, RssPersistenceQueries, RssQueries, RssRuleAction, RssRuleRow, RssSeenDecision,
    RssService, RssSyncReport,
};
use crate::settings::model::CrossSeedMatch;
use crate::torrents::search_sources::{
    AddedSource, CrossSeedSearchSources, SearchMethod, SearchSourceEdit, SecretEdit,
};
use crate::torrents::snatches::{
    CrossSeedSnatches, Snatch, SnatchDecision, SnatchKey, SnatchState,
};

const FEED: u32 = 1;
const PASSKEY: &str = "5ecre7pa55key";

type Answer = (StatusCode, Vec<u8>);

// What the feed's server answers at each path, and the paths asked for
// other than the feed's own.
#[derive(Clone, Default)]
struct Served {
    at: Arc<Mutex<HashMap<String, Answer>>>,
    asked: Arc<Mutex<Vec<String>>>,
}

impl Served {
    fn put(&self, path: &str, status: StatusCode, body: Vec<u8>) {
        self.at
            .lock()
            .unwrap()
            .insert(path.to_owned(), (status, body));
    }

    fn asked(&self) -> Vec<String> {
        self.asked.lock().unwrap().clone()
    }
}

async fn serve(State(served): State<Served>, uri: Uri) -> Answer {
    let path = uri.path();
    if path != "/feed" {
        served.asked.lock().unwrap().push(path.to_owned());
    }
    let found = served.at.lock().unwrap().get(path).cloned();
    found.unwrap_or((StatusCode::NOT_FOUND, Vec::new()))
}

// The content held, and a feed with one rule, which matches every item.
struct Fed {
    held: Held,
    served: Served,
    base: String,
    rss: RssService,
}

impl Fed {
    async fn new() -> Self {
        let held = Held::new().await;
        let served = Served::default();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = axum::Router::new()
            .fallback(serve)
            .with_state(served.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let db = &held.rig.db;
        db.insert_rss_feed(&RssFeedRow {
            scripts: Vec::new(),
            id: FEED,
            name: "Feed".to_owned(),
            url: format!("{base}/feed"),
            enabled: true,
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
        db.insert_rss_rule(&RssRuleRow {
            id: 1,
            feed_id: FEED,
            sort_order: 0,
            enabled: true,
            action: RssRuleAction::Match,
            title_regex: None,
            item_categories: Vec::new(),
            min_size_bytes: None,
            max_size_bytes: None,
            category_override: None,
            metadata: Vec::new(),
        })
        .unwrap();
        let rss = build_service(held.rig.dir.path(), db.clone());
        held.rig.service.publish_to(rss.inner.handle.clone());
        Self {
            held,
            served,
            base,
            rss,
        }
    }

    // The feed lists `items`: each a path here or a whole link, which is its
    // guid too, and the size it says.
    fn lists(&self, items: &[(&str, Option<u64>)]) {
        let items: String = items
            .iter()
            .map(|(path, size)| {
                let link = if path.starts_with('/') {
                    format!("{}{path}", self.base)
                } else {
                    (*path).to_owned()
                };
                let length = size.map_or(String::new(), |size| format!(r#" length="{size}""#));
                format!(
                    r#"<item><guid>{link}</guid><title>An item</title>
                       <enclosure url="{link}"{length} type="application/x-bittorrent"/></item>"#
                )
            })
            .collect();
        let feed = format!(
            r#"<?xml version="1.0"?><rss version="2.0"><channel>
               <title>Feed</title>{items}</channel></rss>"#
        );
        self.served.put("/feed", StatusCode::OK, feed.into_bytes());
    }

    // Every feed read, and what that left for the worker done.
    async fn poll(&self) -> RssSyncReport {
        let report = self.rss.run_all_sync().await.unwrap();
        self.rss.decide_matched().await;
        report
    }

    fn key(&self, path: &str) -> SnatchKey {
        SnatchKey {
            origin: CrossSeedOrigin::Feed,
            origin_id: FEED,
            guid_hash: guid_hash(&format!("{}{path}", self.base)),
        }
    }

    fn snatch(&self, path: &str) -> Option<Snatch> {
        self.held.rig.db.snatch(self.key(path)).unwrap()
    }

    // The state and decision of the item at `path`.
    fn came_to(&self, path: &str) -> (SnatchState, Option<SnatchDecision>) {
        let snatch = self.snatch(path).unwrap();
        (snatch.state, snatch.decision)
    }

    fn seen(&self) -> Vec<(RssSeenDecision, Option<u64>)> {
        let rows = self.held.rig.db.list_rss_seen_items(Some(FEED), None);
        rows.unwrap()
            .into_iter()
            .map(|row| (row.decision, row.job_id))
            .collect()
    }
}

fn matching(tracker: Option<&str>) -> Vec<u8> {
    let [a, b] = content();
    renamed(&a, &b, true, tracker)
}

// Two polls that list an item, a restart between them, and one with nothing
// recorded as seen, ask for its .torrent once. It is a seed at once, asked
// for by the feed, whose tracker hears it start from zero and never hears
// that it completed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_matched_item_is_fetched_once_and_seeds() {
    let mut fed = Fed::new().await;
    let (url, mut heard) = hearing_tracker().await;
    fed.served
        .put("/a.torrent", StatusCode::OK, matching(Some(&url)));
    fed.lists(&[("/a.torrent", Some(100_000))]);
    let mut changes = fed.rss.inner.handle.state().subscribe_job_changes();
    let report = fed.poll().await;
    assert_eq!(
        (report.items_accepted, report.items_submitted),
        (1, 0),
        "{report:?}"
    );
    assert_eq!(fed.seen(), [(RssSeenDecision::Accepted, None)]);
    let service = fed.held.rig.service.clone();
    let made = service.cross_seeds_of(fed.held.source, None, 9).await;
    let [job_id] = made.unwrap()[..] else {
        panic!("one cross-seed");
    };
    let view = seeding_view(&service, &mut changes, job_id).await;
    assert_eq!(view.have_bytes, 100_000);
    // In the queue too its category is the one stored: only the API of
    // another download client names it apart.
    assert_eq!(view.category.as_deref(), Some("tv"));
    service.tick().await;
    let queued: HashMap<JobId, Option<String>> = (fed.rss.inner.handle.state().list_jobs())
        .into_iter()
        .map(|job| (job.job_id, job.category))
        .collect();
    assert_eq!(
        queued,
        HashMap::from([
            (job_id, Some("tv".to_owned())),
            (fed.held.source, Some("tv".to_owned())),
        ])
    );
    let record = fed.held.rig.db.get_torrent(job_id).unwrap().unwrap();
    let placed = record.cross_seed.unwrap();
    assert_eq!(
        (placed.source, placed.origin, placed.origin_id),
        (
            Some(fed.held.source),
            Some(CrossSeedOrigin::Feed),
            Some(FEED)
        )
    );
    let snatch = fed.snatch("/a.torrent").unwrap();
    assert_eq!(
        (snatch.state, snatch.decision),
        (SnatchState::Fetched, Some(SnatchDecision::Added))
    );
    assert_eq!(
        (snatch.info_hash_v1, snatch.info_hash_v2),
        (record.infohash_v1, record.infohash_v2)
    );

    let restarted = build_service(fed.held.rig.dir.path(), fed.held.rig.db.clone());
    service.publish_to(restarted.inner.handle.clone());
    fed.rss = restarted;
    fed.poll().await;
    fed.held.rig.db.clear_rss_seen_items(Some(FEED)).unwrap();
    fed.poll().await;
    assert_eq!(fed.served.asked(), ["/a.torrent"]);
    assert_eq!(fed.snatch("/a.torrent"), Some(snatch));

    tracked(&service, job_id, &url).await;
    let started = heard_past(&mut heard, 0).await;
    assert_eq!(
        (
            event(&started),
            ["uploaded", "downloaded", "left"].map(|name| said(&started, name))
        ),
        (Told::Started, [Some("0"); 3]),
        "{started}"
    );
    announces_answered(&service, job_id).await;
    service.stop().await;
    assert_eq!(events(&heard), [Told::Started, Told::Stopped]);
}

// In the queue and in history an automatic cross-seed is in the category
// stored, and its row is marked for the clients that are told of it apart. No other row is,
// one added again from such a row among them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cross_seeds_history_is_marked_and_no_other() {
    use crate::history::attributes::{SET_APART_ATTRIBUTE_KEY, set_apart};
    use crate::history::queries::HistoryQueries;

    let fed = Fed::new().await;
    fed.served.put("/a.torrent", StatusCode::OK, matching(None));
    fed.lists(&[("/a.torrent", Some(100_000))]);
    let mut changes = fed.rss.inner.handle.state().subscribe_job_changes();
    fed.poll().await;
    let service = &fed.held.rig.service;
    let made = service.cross_seeds_of(fed.held.source, None, 9).await;
    let [made] = made.unwrap()[..] else {
        panic!("one cross-seed");
    };
    seeding_view(service, &mut changes, made).await;
    let again = service
        .add_opened(AddRequest {
            category: Some("tv".into()),
            metadata: vec![(SET_APART_ATTRIBUTE_KEY.to_owned(), "1".to_owned())],
            ..request(AddSource::Metainfo(plain("again", 1)))
        })
        .await
        .unwrap();
    for (job_id, marked) in [(made, true), (fed.held.source, false), (again, false)] {
        // As it is while it is here.
        let view = service.torrent(job_id).await.unwrap();
        let live = report(view, JobStatus::Seeding, 0);
        assert_eq!(live.category.as_deref(), Some("tv"));
        assert_eq!(set_apart(&live.metadata), marked, "job {}", job_id.0);
        service.remove(job_id, false).await.unwrap();
        let row = fed.held.rig.db.get_job_history(job_id.0).unwrap().unwrap();
        assert_eq!(row.category.as_deref(), Some("tv"));
        assert_eq!(set_apart(&row.metadata), marked, "job {}", job_id.0);
    }
    service.stop().await;
}

// A fetch a crash cut short is one that failed, and waits as one. One that
// came and was not decided goes on from the file kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_cut_short_waits_as_a_failed_one() {
    let fed = Fed::new().await;
    let db = &fed.held.rig.db;
    fed.lists(&[("/a.torrent", Some(100_000)), ("/b.torrent", Some(100_000))]);
    fed.served.put("/a.torrent", StatusCode::OK, matching(None));
    // Begun now, so that the poll does not prune them as old.
    let now = SystemClock.unix_ms() / 1000;
    for path in ["/a.torrent", "/b.torrent"] {
        assert_eq!(db.begin_snatch(fed.key(path), now).unwrap(), None);
    }
    db.keep_snatch(fed.key("/b.torrent"), &matching(None), now)
        .unwrap();
    let report = fed.poll().await;
    assert_eq!(report.errors.len(), 0, "{report:?}");
    assert_eq!(fed.served.asked(), [""; 0]);
    assert_eq!(
        fed.came_to("/a.torrent"),
        (SnatchState::Failed, Some(SnatchDecision::FetchFailed))
    );
    assert_eq!(
        fed.came_to("/b.torrent"),
        (SnatchState::Fetched, Some(SnatchDecision::Added))
    );
    fed.held.rig.service.stop().await;
}

// Listed twice on the page, an item is one sighting, and one that failed is
// not asked for again until its wait is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_fetch_waits_for_the_next() {
    let fed = Fed::new().await;
    let item = ("/a.torrent", Some(100_000));
    fed.lists(&[item, item]);
    let down = StatusCode::SERVICE_UNAVAILABLE;
    fed.served.put("/a.torrent", down, Vec::new());
    fed.poll().await;
    fed.served.put("/a.torrent", StatusCode::OK, matching(None));
    fed.poll().await;
    assert_eq!(fed.served.asked(), ["/a.torrent"]);
    assert_eq!(
        fed.came_to("/a.torrent"),
        (SnatchState::Failed, Some(SnatchDecision::FetchFailed))
    );
    assert!(fed.seen().is_empty());
    fed.held.assert_nothing_added().await;
    fed.held.rig.service.stop().await;
}

// Nothing that could not be matched is asked for, and an answer that is no
// .torrent is not asked for twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_with_no_size_or_no_torrent_is_recorded_as_that() {
    let fed = Fed::new().await;
    fed.served.put("/a.torrent", StatusCode::OK, matching(None));
    fed.served
        .put("/page.torrent", StatusCode::OK, b"<html></html>".to_vec());
    fed.lists(&[("/a.torrent", None), ("/page.torrent", Some(100_000))]);
    fed.poll().await;
    fed.held.rig.db.clear_rss_seen_items(Some(FEED)).unwrap();
    fed.poll().await;
    assert_eq!(fed.served.asked(), ["/page.torrent"]);
    assert_eq!(
        fed.came_to("/a.torrent"),
        (SnatchState::Skipped, Some(SnatchDecision::NoSize))
    );
    assert_eq!(
        fed.came_to("/page.torrent"),
        (SnatchState::Fetched, Some(SnatchDecision::NotATorrent))
    );
    fed.held.assert_nothing_added().await;
    fed.held.rig.service.stop().await;
}

// Other bytes at the same lengths: one fetch, no torrent, no announce.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_not_proven_is_fetched_once_and_adds_nothing() {
    let fed = Fed::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let [mut a, b] = content();
    a[0] ^= 1;
    let other = renamed(&a, &b, false, Some(&url));
    fed.served.put("/a.torrent", StatusCode::OK, other);
    fed.lists(&[("/a.torrent", Some(100_000))]);
    fed.poll().await;
    fed.held.rig.db.clear_rss_seen_items(Some(FEED)).unwrap();
    fed.poll().await;
    assert_eq!(fed.served.asked(), ["/a.torrent"]);
    assert_eq!(
        fed.came_to("/a.torrent"),
        (SnatchState::Fetched, Some(SnatchDecision::NotProven))
    );
    assert!(fed.snatch("/a.torrent").unwrap().info_hash_v1.is_some());
    fed.held.assert_nothing_added().await;
    fed.held.rig.service.stop().await;
    // Everything that could have dialled has ended, so a request would be
    // waiting to be taken.
    let listener = listener.into_std().unwrap();
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

// A source searched for a torrent held here ends as a feed's item does: a
// seed at once, asked for by the source, its .torrent fetched once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_of_a_search_is_added_and_seeds() {
    let fed = Fed::new().await;
    let db = fed.held.rig.db.clone();
    let added = db.add_cross_seed_search_source(SearchSourceEdit {
        name: "A source".to_owned(),
        enabled: true,
        method: SearchMethod::Get,
        url: format!("{}/api?q={{query}}", fed.base),
        headers: Vec::new(),
        body: None,
        secret: SecretEdit::Clear,
        needs_secret: false,
        linked: Vec::new(),
    });
    let AddedSource::Added(source) = added.unwrap() else {
        panic!("it is added");
    };
    fed.served.put("/a.torrent", StatusCode::OK, matching(None));
    // On another host than the source's, so it waits for no turn there.
    let link = format!("{}/a.torrent", fed.base).replace("127.0.0.1", "localhost");
    let found = format!(
        r#"<?xml version="1.0"?><rss version="2.0"><channel><item><guid>{link}</guid>
           <title>An item</title><size>100000</size>
           <enclosure url="{link}" length="100000" type="application/x-bittorrent"/>
           </item></channel></rss>"#
    );
    fed.served.put("/api", StatusCode::OK, found.into_bytes());
    db.save_proxy_routing_policy(Consumer::CrossSeedSearch, &RoutingPolicy::default())
        .unwrap();
    let handle = &fed.rss.inner.handle;
    handle.proxy_runtime().unwrap().reload().await.unwrap();
    let mut changes = handle.state().subscribe_job_changes();
    search_sources(&fed.rss).await;
    let running = fed.rss.start_background_loop();
    let service = fed.held.rig.service.clone();
    let job_id = loop {
        changes.borrow_and_update();
        let made = service.cross_seeds_of(fed.held.source, None, 9).await;
        if let [job_id] = made.unwrap()[..] {
            break job_id;
        }
        changes.changed().await.unwrap();
    };
    let view = seeding_view(&service, &mut changes, job_id).await;
    assert_eq!(view.have_bytes, 100_000);
    let record = db.get_torrent(job_id).unwrap().unwrap();
    let placed = record.cross_seed.unwrap();
    assert_eq!(
        (placed.origin, placed.origin_id),
        (Some(CrossSeedOrigin::Search), Some(source))
    );
    assert_eq!(fed.served.asked(), ["/api", "/a.torrent"]);
    running.abort();
}

// Every event, its fields spelled out.
#[derive(Clone, Default)]
struct Lines(Arc<Mutex<String>>);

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

// A link whose path and query hold a passkey, and a tracker whose URL does:
// neither reaches a log line, a report or a seen row's error, whether the
// item is added, refused, or not fetched. Every thread of the runtime is
// captured, those that read and write files and rows with it.
#[test]
fn no_passkey_of_an_item_is_logged() {
    let lines = Lines::default();
    let heard = lines.clone();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .on_thread_start(move || {
            // For as long as the thread runs.
            std::mem::forget(tracing::subscriber::set_default(heard.clone()));
        })
        .build()
        .unwrap();
    runtime
        .block_on(runtime.spawn(items_with_passkeys(lines)))
        .unwrap();
}

async fn items_with_passkeys(lines: Lines) {
    let blocking = tokio::task::spawn_blocking(|| {
        tracing::info!(target: "weaver", "from a blocking thread");
    });
    blocking.await.unwrap();
    let fed = Fed::new().await;
    let tracker = format!("http://127.0.0.1:9/{PASSKEY}/announce?passkey={PASSKEY}");
    let path = |name: &str| format!("/{PASSKEY}/{name}.torrent");
    let [mut a, b] = content();
    a[0] ^= 1;
    let other = renamed(&a, &b, false, Some(&tracker));
    let ok = StatusCode::OK;
    fed.served.put(&path("other"), ok, other);
    fed.served.put(&path("added"), ok, matching(Some(&tracker)));
    let [gone, other, added] =
        ["gone", "other", "added"].map(|name| format!("{}?key={PASSKEY}", path(name)));
    let unreached = format!("http://127.0.0.1:9{gone}");
    let names = [gone, unreached, other, added];
    fed.lists(&names.each_ref().map(|name| (name.as_str(), Some(100_000))));
    let report = fed.poll().await;
    assert_eq!(fed.served.asked().len(), 3);
    assert_eq!(
        (report.items_accepted, report.errors.len()),
        (4, 2),
        "{report:?}"
    );
    fed.held.rig.service.stop().await;
    assert!(!format!("{report:?}").contains(PASSKEY), "{report:?}");
    let seen = fed.held.rig.db.list_rss_seen_items(Some(FEED), None);
    for row in seen.unwrap() {
        assert!(!row.error.unwrap_or_default().contains(PASSKEY));
    }
    let lines = lines.0.lock().unwrap();
    assert!(lines.contains("from a blocking thread"), "{lines}");
    assert!(lines.contains("a cross-seed was added"), "{lines}");
    assert!(!lines.contains(PASSKEY), "{lines}");
}

// Under a partial match an item that lacks a little is added, and its record
// says whether it fetches that by itself; one that lacks too much is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_that_lacks_a_file_is_recorded_as_that() {
    let fed = Fed::new().await;
    let service = &fed.held.rig.service;
    let mut settings = service.settings();
    settings.torrent.cross_seed_match = CrossSeedMatch::Partial;
    service.set_settings(settings).await;
    let put = |path: &str, lacking: u32| {
        let lacking = bytes(lacking, 13);
        let torrent = partial::with_one_more(&path[1..], &lacking, true, None);
        fed.served.put(path, StatusCode::OK, torrent);
        // As a feed rounds it: near enough for each to be fetched.
        fed.lists(&[(path, Some(101_000))]);
    };
    put("/over.torrent", 2_050);
    fed.poll().await;
    fed.held.assert_nothing_added().await;
    put("/partly.torrent", 2_000);
    fed.poll().await;
    fed.held.starts_with(999).await;
    put("/waiting.torrent", 1_000);
    fed.poll().await;
    for (path, decision) in [
        ("/over.torrent", SnatchDecision::TooMuchMissing),
        ("/partly.torrent", SnatchDecision::AddedPartly),
        ("/waiting.torrent", SnatchDecision::AddedWaiting),
    ] {
        assert_eq!(
            fed.came_to(path),
            (SnatchState::Fetched, Some(decision)),
            "{path}"
        );
    }
    service.stop().await;
    fed.held.assert_held_whole();
}

// In a dry run an item is fetched and its row says what would have been made
// of it; nothing is, and it is not asked for again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_a_dry_run_would_add_is_recorded_as_that() {
    let fed = Fed::new().await;
    let service = &fed.held.rig.service;
    let mut settings = service.settings();
    settings.torrent.cross_seed_dry_run = true;
    service.set_settings(settings).await;
    fed.served.put("/a.torrent", StatusCode::OK, matching(None));
    fed.lists(&[("/a.torrent", Some(100_000))]);
    for _ in 0..2 {
        fed.poll().await;
        assert_eq!(
            fed.came_to("/a.torrent"),
            (SnatchState::Fetched, Some(SnatchDecision::WouldAdd))
        );
    }
    assert_eq!(fed.served.asked(), ["/a.torrent"]);
    fed.held.assert_nothing_added().await;
    service.stop().await;
}

// An item that failed is told of once, when its row says so: what it was
// matched to and what asked for it, and no link of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_that_fails_is_told_of_once() {
    use crate::post_processing::events::PostProcessingEventsInvalidateQueueScriptAdmissionInternalQueries;
    use crate::post_processing::model::QueueEvent;

    let fed = Fed::new().await;
    let db = &fed.held.rig.db;
    db.enable_queue_scripts_for_test(fed.held.rig.dir.path());
    let [a, b] = content();
    let mut other = a.clone();
    other.fill(1);
    let not_it = renamed(&other, &b, true, None);
    let path = format!("/{PASSKEY}.torrent");
    fed.served.put(&path, StatusCode::OK, not_it);
    fed.served
        .put("/b.torrent", StatusCode::OK, b"<html>".to_vec());
    fed.lists(&[(&path, Some(100_000)), ("/b.torrent", Some(100_000))]);
    for _ in 0..2 {
        fed.poll().await;
    }
    db.admitted_so_far().await;
    let failed = db.queued_script_events(QueueEvent::CrossSeedFailed);
    let source = fed.held.source.0.to_string();
    let mut said: Vec<_> = failed
        .iter()
        .map(|context| {
            assert!(!format!("{context:?}").contains(PASSKEY));
            ["ORIGIN", "OUTCOME", "SOURCE_ID"]
                .map(|name| context.env[&format!("WEAVER_CROSS_SEED_{name}")].clone())
        })
        .collect();
    said.sort();
    assert_eq!(
        said,
        [
            ["feed", "not_a_torrent", ""].map(str::to_owned),
            ["feed", "not_proven", &source].map(str::to_owned),
        ]
    );
    fed.held.rig.service.stop().await;
}

// In a build without cross-seeding a rule that matches is as one that is off:
// alone, it leaves the item to be judged by a rule added later, and its
// .torrent is not asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_is_not_asked_for_in_a_build_without_cross_seeding() {
    let mut fed = Fed::new().await;
    let mut db = fed.held.rig.db.clone();
    db.set_cross_seeding(crate::settings::model::CrossSeeding::LeftOut);
    fed.rss = build_service(fed.held.rig.dir.path(), db);
    fed.served.put("/a.torrent", StatusCode::OK, matching(None));
    fed.lists(&[("/a.torrent", Some(100_000))]);
    let previewed = fed.rss.preview_feed(FEED).await.unwrap();
    assert_eq!(
        previewed
            .into_iter()
            .map(|row| row.decision)
            .collect::<Vec<_>>(),
        [RssSeenDecision::Ignored]
    );
    for _ in 0..2 {
        let report = fed.poll().await;
        assert_eq!((report.items_accepted, report.items_ignored), (0, 1));
        assert_eq!(fed.seen(), []);
    }
    assert_eq!(fed.snatch("/a.torrent"), None);
    assert!(fed.served.asked().is_empty());
    fed.held.assert_nothing_added().await;
    fed.held.rig.service.stop().await;
}
