// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Cross-seeds another program announces: answered before the .torrent is
// asked for, which is once, on the route of the torrents.

use axum::http::{HeaderMap, header};
use tokio::sync::watch;

use super::*;
use crate::persistence::sql_runtime::{SqlRow, SqlRuntime};
use crate::proxies::{
    EgressBinding, EgressInterface, LegPath, ProxiesNetworkPersistenceQueries, RouteLeg,
    TorrentScope,
};
use crate::rss::persistence::announce_hash;
use crate::rss::{Announced, Announcement};

const SECRET: &str = "5ecre7announced";

// The site of what is announced: one .torrent at every path, given while it
// is open, and each request made of it.
struct Site {
    base: String,
    open: watch::Sender<bool>,
    // The path and query, and the cookie.
    asked: watch::Receiver<Vec<(String, Option<String>)>>,
}

impl Site {
    async fn giving(status: StatusCode, torrent: Vec<u8>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let open = watch::Sender::new(true);
        let (tell, asked) = watch::channel(Vec::new());
        let gate = open.clone();
        let app = axum::Router::new().fallback(move |uri: Uri, headers: HeaderMap| {
            let cookie = headers.get(header::COOKIE);
            let cookie = cookie.map(|cookie| cookie.to_str().unwrap().to_owned());
            tell.send_modify(|asked| asked.push((uri.to_string(), cookie)));
            let (mut gate, torrent) = (gate.subscribe(), torrent.clone());
            async move {
                gate.wait_for(|open| *open).await.unwrap();
                (status, torrent)
            }
        });
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self { base, open, asked }
    }

    fn asked(&self) -> Vec<(String, Option<String>)> {
        self.asked.borrow().clone()
    }

    // The torrent held, named as another release of it is.
    fn release(&self, path: &str, cookie: Option<&str>) -> Announcement {
        let link = format!("{}{path}", self.base);
        Announcement {
            name: "Held 2160p WEB-GRP".to_owned(),
            link: reqwest::Url::parse(&link).unwrap(),
            tracker: "A tracker".to_owned(),
            guid: link,
            cookie: cookie.map(str::to_owned),
            size: None,
        }
    }
}

impl Fed {
    async fn announced(&self, release: Announcement) -> Announced {
        self.rss.announce(release).await.unwrap()
    }

    // What came of what `site` has at `path`.
    fn announce_came_to(
        &self,
        site: &Site,
        path: &str,
    ) -> Option<(SnatchState, Option<SnatchDecision>)> {
        let key = SnatchKey {
            origin: CrossSeedOrigin::Announce,
            origin_id: 0,
            guid_hash: announce_hash("A tracker", &format!("{}{path}", site.base)),
        };
        let snatch = self.held.rig.db.snatch(key).unwrap()?;
        Some((snatch.state, snatch.decision))
    }
}

// Answered while its .torrent is still being given. It is a seed at once,
// whose tracker hears it start from zero and never that it completed; and
// announced again, before and after a restart, it is not asked for again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_announced_release_is_fetched_once_and_seeds() {
    let mut fed = Fed::new().await;
    let (url, mut heard) = hearing_tracker().await;
    let mut site = Site::giving(StatusCode::OK, matching(Some(&url))).await;
    site.open.send_replace(false);
    let release = |site: &Site| site.release("/a.torrent?key=1", Some("uid=1; pass=2"));
    assert_eq!(fed.announced(release(&site)).await, Announced::Taken);
    let rss = fed.rss.clone();
    let fetch = tokio::spawn(async move { rss.fetch_announced().await });
    site.asked
        .wait_for(|asked| !asked.is_empty())
        .await
        .unwrap();
    assert_eq!(fed.announced(release(&site)).await, Announced::Taken);
    site.open.send_replace(true);
    fetch.await.unwrap();
    assert_eq!(fed.announced(release(&site)).await, Announced::Taken);
    let mut changes = fed.rss.inner.handle.state().subscribe_job_changes();
    fed.rss.decide_matched().await;
    assert_eq!(fed.announced(release(&site)).await, Announced::Here);

    let service = fed.held.rig.service.clone();
    let made = service.cross_seeds_of(fed.held.source, None, 9).await;
    let [job_id] = made.unwrap()[..] else {
        panic!("one cross-seed");
    };
    let view = seeding_view(&service, &mut changes, job_id).await;
    assert_eq!(view.have_bytes, 100_000);
    let record = fed.held.rig.db.get_torrent(job_id).unwrap().unwrap();
    let origin = record.cross_seed.unwrap().origin;
    assert_eq!(origin, Some(CrossSeedOrigin::Announce));
    // Apart from the category of the torrent it was made from.
    service.tick().await;
    let queued = fed.rss.inner.handle.state().list_jobs();
    let queued = queued.into_iter().find(|job| job.job_id == job_id);
    assert_eq!(queued.unwrap().category.as_deref(), Some("tv.cross-seed"));

    fed.rss = build_service(fed.held.rig.dir.path(), fed.held.rig.db.clone());
    service.publish_to(fed.rss.inner.handle.clone());
    assert_eq!(fed.announced(release(&site)).await, Announced::Here);
    assert_eq!(
        site.asked(),
        [(
            "/a.torrent?key=1".to_owned(),
            Some("uid=1; pass=2".to_owned())
        )]
    );

    tracked(&service, job_id, &url).await;
    let started = heard_past(&mut heard, 0).await;
    assert_eq!(
        ["event", "uploaded", "downloaded", "left"].map(|name| said(&started, name)),
        [Some("started"), Some("0"), Some("0"), Some("0")],
        "{started}"
    );
    announces_answered(&service, job_id).await;
    service.stop().await;
    let events: Vec<_> = heard
        .borrow()
        .iter()
        .map(|request| said(request, "event").unwrap_or_default().to_owned())
        .collect();
    assert_eq!(events, ["started", "stopped"]);
}

// The service's own loop fetches and decides what is announced; one of a
// name nothing here has is not asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_running_service_makes_a_cross_seed_of_an_announce() {
    let fed = Fed::new().await;
    let site = Site::giving(StatusCode::OK, matching(None)).await;
    let mut changes = fed.rss.inner.handle.state().subscribe_job_changes();
    let running = fed.rss.start_background_loop();
    let mut unlike = site.release("/b.torrent", None);
    unlike.name = "Another title".to_owned();
    assert_eq!(fed.announced(unlike).await, Announced::Nothing);
    assert_eq!(fed.announce_came_to(&site, "/b.torrent"), None);
    let release = site.release("/a.torrent", None);
    assert_eq!(fed.announced(release).await, Announced::Taken);
    let service = &fed.held.rig.service;
    let job_id = loop {
        changes.borrow_and_update();
        let made = service.cross_seeds_of(fed.held.source, None, 9).await;
        if let [job_id] = made.unwrap()[..] {
            break job_id;
        }
        changes.changed().await.unwrap();
    };
    seeding_view(service, &mut changes, job_id).await;
    running.abort();
    assert_eq!(site.asked(), [("/a.torrent".to_owned(), None)]);
    service.stop().await;
}

// Other bytes at the same lengths, of a private torrent: its tracker is not
// told of it, for it is not added.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_announced_release_not_proven_tells_its_tracker_nothing() {
    let fed = Fed::new().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/announce", listener.local_addr().unwrap());
    let [mut a, b] = content();
    a[0] ^= 1;
    let site = Site::giving(StatusCode::OK, renamed(&a, &b, true, Some(&url))).await;
    let release = || site.release("/a.torrent", None);
    assert_eq!(fed.announced(release()).await, Announced::Taken);
    fed.rss.fetch_announced().await;
    fed.rss.decide_matched().await;
    assert_eq!(
        fed.announce_came_to(&site, "/a.torrent"),
        Some((SnatchState::Fetched, Some(SnatchDecision::NotProven)))
    );
    assert_eq!(fed.announced(release()).await, Announced::Nothing);
    assert_eq!(site.asked().len(), 1);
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

// With the torrents' route down its site is not asked, on no other route.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_announced_release_is_not_fetched_on_a_route_that_is_down() {
    let fed = Fed::new().await;
    let site = Site::giving(StatusCode::OK, matching(None)).await;
    let db = &fed.held.rig.db;
    let absent = db
        .create_egress_interface(&EgressInterface {
            id: 0,
            name: "absent".into(),
            binding: EgressBinding::Interface {
                name: "weaverabsent0".into(),
            },
            enabled: true,
            download_bps: None,
            upload_bps: None,
            quota: Default::default(),
        })
        .unwrap();
    db.save_proxy_routing_policy(
        Consumer::Torrent(TorrentScope::Default),
        &RoutingPolicy {
            legs: vec![RouteLeg {
                egress_id: absent.id,
                weight: 100,
                path: LegPath::Direct,
            }],
            ..Default::default()
        },
    )
    .unwrap();
    let proxies = fed.rss.inner.handle.proxy_runtime().unwrap();
    proxies.reload().await.unwrap();
    let release = site.release("/a.torrent", None);
    assert_eq!(fed.announced(release).await, Announced::Taken);
    fed.rss.fetch_announced().await;
    assert_eq!(
        fed.announce_came_to(&site, "/a.torrent"),
        Some((SnatchState::Failed, Some(SnatchDecision::FetchFailed)))
    );
    assert_eq!(site.asked(), []);
    fed.held.assert_nothing_added().await;
    fed.held.rig.service.stop().await;
}

// The link's path and query and the cookie are in no log line and no row,
// whether the release is added, refused, or not fetched. Every thread of the
// runtime is captured, those that read and write files and rows with it.
#[test]
fn nothing_of_a_link_or_a_cookie_is_logged_or_stored() {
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
        .block_on(runtime.spawn(releases_with_secrets(lines)))
        .unwrap();
}

async fn releases_with_secrets(lines: Lines) {
    let blocking = tokio::task::spawn_blocking(|| {
        tracing::info!(target: "weaver", "from a blocking thread");
    });
    blocking.await.unwrap();
    let fed = Fed::new().await;
    let [mut a, b] = content();
    a[0] ^= 1;
    let gone = Site::giving(StatusCode::NOT_FOUND, Vec::new()).await;
    let page = Site::giving(StatusCode::OK, b"<html></html>".to_vec()).await;
    let other = Site::giving(StatusCode::OK, renamed(&a, &b, true, None)).await;
    let added = Site::giving(StatusCode::OK, matching(None)).await;
    let path = format!("/{SECRET}/a.torrent?key={SECRET}");
    let cookie = format!("pass={SECRET}");
    let mut unreached = gone.release(&path, Some(&cookie));
    unreached.link = reqwest::Url::parse(&format!("http://127.0.0.1:9{path}")).unwrap();
    unreached.guid = "unreached".to_owned();
    let sites = [&gone, &page, &other, &added];
    let releases = sites.map(|site| site.release(&path, Some(&cookie)));
    for release in releases.into_iter().chain([unreached]) {
        assert_eq!(fed.announced(release).await, Announced::Taken);
        fed.rss.fetch_announced().await;
        // Each before the next, which may wait for one added by then.
        fed.rss.decide_matched().await;
    }
    let came = sites.map(|site| fed.announce_came_to(site, &path).unwrap().1);
    assert_eq!(
        came,
        [
            Some(SnatchDecision::FetchFailed),
            Some(SnatchDecision::NotATorrent),
            Some(SnatchDecision::NotProven),
            Some(SnatchDecision::Added),
        ]
    );
    for site in sites {
        assert_eq!(site.asked(), [(path.clone(), Some(cookie.clone()))]);
    }
    fed.held.rig.service.stop().await;
    assert_stored_nowhere(&fed.held.rig.db, SECRET);
    let lines = lines.0.lock().unwrap();
    for said in [
        "from a blocking thread",
        "a cross-seed was added",
        "no .torrent came of an announced release",
    ] {
        assert!(lines.contains(said), "{lines}");
    }
    assert!(!lines.contains(SECRET), "{lines}");
}

// No column of any table holds `secret`, as text or in bytes.
fn assert_stored_nowhere(db: &Database, secret: &str) {
    let read = |sql: String| -> Vec<SqlRow> {
        let datastore = db.datastore();
        db.run_sql_blocking_read(async move {
            SqlRuntime::fetch_all(datastore.read_exec(), &sql, &[]).await
        })
        .unwrap()
    };
    let hex: String = secret.bytes().map(|byte| format!("{byte:02X}")).collect();
    let columns = read(
        "SELECT m.name AS held_in, c.name AS col FROM sqlite_master m \
         JOIN pragma_table_info(m.name) c \
         WHERE m.type = 'table' AND m.name NOT LIKE 'sqlite_%'"
            .to_owned(),
    );
    assert!(columns.len() > 100);
    for column in columns {
        let (table, column) = (column.text("held_in").unwrap(), column.text("col").unwrap());
        let found = read(format!(
            "SELECT COUNT(*) AS n FROM \"{table}\" \
             WHERE instr(quote(\"{column}\"), '{secret}') OR instr(quote(\"{column}\"), '{hex}')"
        ));
        assert_eq!(found[0].i64("n").unwrap(), 0, "{table}.{column}");
    }
}
