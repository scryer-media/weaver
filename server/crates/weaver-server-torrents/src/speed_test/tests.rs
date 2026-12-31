// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use crate::proxies::ProxiesNetworkPersistenceQueries;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use tokio::sync::RwLock;

use super::fixture::{
    FixtureArticle, HttpFixture, NntpBehaviour, NntpFixture, SilentFixture, librespeed_list,
    loopback_tls, nzb,
};
use super::*;
use crate::jobs::{HoldOrigin, HoldOwner, HoldSet};
use crate::proxies::{Consumer, Failover, LegPath, ProxyRuntime, Route, RouteLeg};
use crate::settings::Config;
use crate::{Database, PipelineMetrics, SchedulerHandle, SharedPipelineState};

struct Rig {
    service: SpeedTestService,
    handle: SchedulerHandle,
    metrics: Arc<PipelineMetrics>,
    config: crate::settings::SharedConfig,
    // An egress on the loopback source address, whose torrent sessions take
    // their sockets from its dialer and multicast nothing.
    loopback: u32,
    _dir: tempfile::TempDir,
}

async fn rig() -> Rig {
    rig_on(Arc::new(
        crate::torrents::sessions::tests::FakeRoutes::default(),
    ))
    .await
}

async fn rig_on(routes: Arc<dyn crate::torrents::sessions::Routes>) -> Rig {
    let dir = tempfile::TempDir::new().unwrap();
    let db = Database::open_in_memory().unwrap();
    let config = Arc::new(RwLock::new(Config {
        upload_cap: None,
        seeding: None,
        torrent: Default::default(),
        posting: Default::default(),
        data_dir: dir.path().display().to_string(),
        hardware_profile: None,
        intermediate_dir: None,
        complete_dir: None,
        servers: vec![],
        categories: vec![],
        retry: None,
        bandwidth: Default::default(),
        propagation_delay_secs: None,
        max_concurrent_nzbs: None,
        cleanup_after_extract: None,
        delete_failed_job_files: None,
        history_retention_days: None,
        watch_folder: crate::watch_folder::WatchFolderConfig::default(),
        duplicate_policy: Default::default(),
        direct_store: None,
        delivery_naming: None,
        metrics: Default::default(),
        config_path: None,
    }));
    let (event_tx, _) = tokio::sync::broadcast::channel(8);
    let metrics = PipelineMetrics::new();
    let state = SharedPipelineState::new(metrics.clone(), vec![]);
    let handle = SchedulerHandle::new(event_tx, state);
    let loopback = db
        .create_egress_interface(&crate::proxies::EgressInterface {
            name: "loopback".into(),
            binding: crate::proxies::EgressBinding::SourceAddress {
                address: "127.0.0.1".parse().unwrap(),
            },
            ..crate::proxies::EgressInterface::system()
        })
        .unwrap()
        .id;
    handle.set_proxy_runtime(
        ProxyRuntime::new(db.clone(), tokio::runtime::Handle::current()).unwrap(),
    );
    let service = SpeedTestService::new(handle.clone(), config.clone(), db.clone(), true);
    service.set_torrent_availability(crate::torrents::TorrentAvailability::AVAILABLE);
    // A clock no one moves: no run ends on its maximum duration or a wait's
    // time, only on what the test checks.
    service.run_clock_for_tests(super::HandClock::new().clock());
    let sessions = crate::torrents::sessions::Sessions::new(
        routes,
        crate::torrents::sessions::tests::env(dir.path()),
        db.clone(),
    );
    service.use_torrents(crate::torrents::service::TorrentService::new(
        db,
        sessions,
        crate::torrents::service::TorrentSettings::of(&*config.read().await),
        crate::torrents::service::JobEnv::unbounded(),
        Arc::new(weaver_server_base::clock::SystemClock),
    ));
    Rig {
        service,
        handle,
        metrics,
        config,
        loopback,
        _dir: dir,
    }
}

// A route of one direct leg on `egress_id`.
fn direct_on(egress_id: u32) -> Route {
    Route {
        legs: vec![RouteLeg {
            egress_id,
            weight: 100,
            path: LegPath::Direct,
        }],
        failover: Failover::Redistribute,
    }
}

// Torrents on, under settings whose sessions reach no host: no DHT
// bootstrap node and no port mapping.
async fn torrents_on(rig: &Rig) {
    let mut config = rig.config.write().await;
    config.torrent.enabled = true;
    config.torrent.upnp = false;
    config.torrent.dht_bootstrap_nodes = String::new();
}

fn direct_route() -> Route {
    Route {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Direct,
        }],
        failover: Failover::Redistribute,
    }
}

async fn add_server(rig: &Rig, nntp: &NntpFixture, tls_ca: Option<&std::path::Path>) -> u32 {
    add_server_with_login(rig, nntp, tls_ca, None).await
}

async fn add_server_with_login(
    rig: &Rig,
    nntp: &NntpFixture,
    tls_ca: Option<&std::path::Path>,
    login: Option<(&str, &str)>,
) -> u32 {
    let server: crate::servers::ServerConfig = weaver_json::from_value(weaver_json::json!({
        "id": 1,
        "host": "127.0.0.1",
        "port": nntp.addr.port(),
        "tls": tls_ca.is_some(),
        "username": login.map(|(user, _)| user),
        "password": login.map(|(_, password)| password),
        "connections": 2,
        "active": true,
        "tls_ca_cert": tls_ca.map(|path| path.to_str().unwrap()),
    }))
    .unwrap();
    rig.config.write().await.servers.push(server);
    rig.handle
        .set_nntp_pool(Arc::new(weaver_nntp::pool::NntpPool::new(
            weaver_nntp::pool::PoolConfig {
                servers: vec![weaver_nntp::pool::ServerPoolConfig {
                    stable_id: weaver_nntp::transfer::StableServerId(1),
                    max_connections: 2,
                    ..Default::default()
                }],
                ..Default::default()
            },
        )));
    1
}

async fn finished(rig: &Rig, id: u32) -> SpeedTestRun {
    let mut revision = rig.service.subscribe();
    loop {
        let run = rig.service.run(id).unwrap();
        if run.status != SpeedTestStatus::Running {
            return run;
        }
        revision.changed().await.unwrap();
    }
}

fn usenet_request(server: u32, nzb_url: String) -> SpeedTestRequest {
    SpeedTestRequest {
        consumer: Consumer::Server(server),
        route: Some(direct_route()),
        overrides: PathOverride::default(),
        kind: SpeedTestKind::Usenet {
            nzb: TestNzbSource::Url(reqwest::Url::parse(&nzb_url).unwrap().into()),
            connections: None,
            max_duration: Duration::from_secs(600),
        },
    }
}

fn bandwidth_request(url: String) -> SpeedTestRequest {
    SpeedTestRequest {
        consumer: Consumer::Rss(1),
        route: Some(direct_route()),
        overrides: PathOverride::default(),
        kind: SpeedTestKind::Bandwidth {
            provider: BandwidthProvider::Custom {
                url: reqwest::Url::parse(&url).unwrap().into(),
            },
            upload: UploadRequest::default(),
        },
    }
}

#[tokio::test]
async fn usenet_run_over_tls_books_raw_bytes_and_counts_missing_articles() {
    let rig = rig().await;
    let (acceptor, _, pem) = loopback_tls();
    let ca = rig._dir.path().join("ca.pem");
    std::fs::write(&ca, pem).unwrap();
    let articles: Vec<FixtureArticle> = (0..4)
        .map(|i| FixtureArticle::patterned(&format!("part{i}@fixture"), 40_000 + i * 1000))
        .collect();
    let nntp = NntpFixture::start(articles, None, Some(acceptor)).await;
    let listed: Vec<(String, u64)> = (0..4)
        .map(|i| (format!("part{i}@fixture"), 41_000))
        .chain([("absent@fixture".to_string(), 41_000)])
        .collect();
    let listed: Vec<(&str, u64)> = listed.iter().map(|(id, b)| (id.as_str(), *b)).collect();
    let http = HttpFixture::start(nzb(&listed), 0, None).await;
    let server = add_server(&rig, &nntp, Some(&ca)).await;
    let before = rig.metrics.bytes_downloaded.load(Ordering::Acquire);

    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    assert_eq!(started.status, SpeedTestStatus::Running);
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let result = run.result.unwrap();
    let usenet = result.usenet.unwrap();
    assert_eq!(usenet.articles_requested, 5);
    assert_eq!(usenet.delivered, 4);
    assert_eq!(usenet.missing, 1);
    assert_eq!(usenet.failed, 0);
    assert_eq!(usenet.declared_bytes, 5 * 41_000);
    assert_eq!(usenet.decoded_bytes, 4 * 40_000 + 6000);
    assert_eq!(
        result.samples.iter().map(|s| s.decoded_bytes).sum::<u64>(),
        usenet.decoded_bytes,
        "the decoded bins hold every decoded byte"
    );
    assert!(usenet.tls);
    assert!(result.bytes > usenet.decoded_bytes);
    let booked = rig.metrics.bytes_downloaded.load(Ordering::Acquire) - before;
    assert_eq!(result.bytes, booked);
    assert_eq!(
        result.legs.iter().map(|l| l.bytes).sum::<u64>(),
        result.bytes
    );
    assert_eq!(run.tested.legs[0].target, 2);
    assert!(!rig.handle.is_globally_paused(), "the queue is given back");
    assert_eq!(
        usenet::lane_fetches::on(nntp.addr.port()),
        5,
        "every article is fetched on a download lane's connection"
    );
    assert!(
        !nntp.log().iter().any(|entry| entry == "GROUP"),
        "no 412 asked for a group, so none is selected: {:?}",
        nntp.log()
    );
}

// Each connection ends where the egress's quota refuses its next article, as
// a bandwidth test's does, and says which egress it is.
#[tokio::test]
async fn a_usenet_run_past_the_egress_quota_ends_naming_the_egress() {
    let rig = rig().await;
    let articles: Vec<FixtureArticle> = (0..4)
        .map(|i| FixtureArticle::patterned(&format!("quota{i}@fixture"), 40_000))
        .collect();
    let nntp = NntpFixture::start(articles, None, None).await;
    let listed: Vec<(String, u64)> = (0..4)
        .map(|i| (format!("quota{i}@fixture"), 41_000))
        .collect();
    let listed: Vec<(&str, u64)> = listed.iter().map(|(id, b)| (id.as_str(), *b)).collect();
    let http = HttpFixture::start(nzb(&listed), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    egress_quota(&rig, 50_000);

    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;

    let used = SpeedTestFailure::EgressQuotaUsed { egress: 0 };
    let result = run.result.unwrap();
    assert!(!result.connections.is_empty());
    assert!(
        result
            .connections
            .iter()
            .all(|c| c.error.as_ref() == Some(&used)),
        "{:?}",
        result.connections
    );
    assert_eq!(used.to_string(), "egress 0 has used its download quota");
}

#[tokio::test]
async fn a_server_that_answers_412_is_sent_a_group_only_after_it() {
    let rig = rig().await;
    let articles: Vec<FixtureArticle> = (0..3)
        .map(|i| FixtureArticle::patterned(&format!("grp{i}@fixture"), 9_000))
        .collect();
    let nntp = NntpFixture::start_with(
        articles,
        None,
        None,
        NntpBehaviour {
            require_group: true,
            ..Default::default()
        },
    )
    .await;
    let listed: Vec<(String, u64)> = (0..3).map(|i| (format!("grp{i}@fixture"), 9_000)).collect();
    let listed: Vec<(&str, u64)> = listed.iter().map(|(id, b)| (id.as_str(), *b)).collect();
    let http = HttpFixture::start(nzb(&listed), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;

    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let result = run.result.unwrap();
    let usenet = result.usenet.clone().unwrap();
    assert_eq!(usenet.articles_requested, 3);
    assert_eq!(
        usenet.delivered,
        3,
        "{:?} {:?}",
        result.connections,
        nntp.log()
    );
    assert_eq!(usenet.failed, 0);
    let log = nntp.log();
    let first_412 = log.iter().position(|entry| entry == "BODY 412");
    let first_group = log.iter().position(|entry| entry == "GROUP");
    assert!(
        matches!((first_412, first_group), (Some(refused), Some(group)) if refused < group),
        "a GROUP is sent only after a 412 asked for one: {log:?}"
    );
    assert!(usenet::lane_fetches::on(nntp.addr.port()) >= 4);
}

#[tokio::test]
async fn a_refused_login_fails_the_run_with_the_refusal() {
    let rig = rig().await;
    let nntp = NntpFixture::start_with(
        vec![FixtureArticle::patterned("only@fixture", 9_000)],
        None,
        None,
        NntpBehaviour {
            refuse_login: true,
            ..Default::default()
        },
    )
    .await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server_with_login(&rig, &nntp, None, Some(("user", "wrong"))).await;

    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert_eq!(
        run.error,
        Some(SpeedTestFailure::other(Said(
            "no bytes were received: authentication failed (481)"
        )))
    );
    assert!(nntp.log().is_empty(), "no BODY is sent: {:?}", nntp.log());
    assert_eq!(usenet::lane_fetches::on(nntp.addr.port()), 0);
}

#[tokio::test]
async fn a_cancel_while_measuring_stops_every_connection_after_its_article() {
    let rig = rig().await;
    let articles: Vec<FixtureArticle> = (0..6)
        .map(|i| FixtureArticle::patterned(&format!("held{i}@fixture"), 9_000))
        .collect();
    let nntp = NntpFixture::start(articles, Some(1), None).await;
    let listed: Vec<(String, u64)> = (0..6)
        .map(|i| (format!("held{i}@fixture"), 9_000))
        .collect();
    let listed: Vec<(&str, u64)> = listed.iter().map(|(id, b)| (id.as_str(), *b)).collect();
    let http = HttpFixture::start(nzb(&listed), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;

    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    nntp.served().wait_for(|served| *served >= 1).await.unwrap();
    assert!(rig.service.cancel(started.id));
    // The answers held behind the first are let go only after the cancel.
    nntp.release();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Cancelled);
    let answered = nntp
        .log()
        .iter()
        .filter(|entry| *entry == "BODY 222")
        .count();
    assert!(
        answered <= 3,
        "each of the two connections stops after the article it had asked for: {:?}",
        nntp.log()
    );
    assert!(!rig.handle.is_globally_paused());
}

// A slow server keeps an article arriving long after the operator cancels.
// The cancel cuts it at its next read: the run ends Cancelled while the
// server is still sending, rather than when the article would end.
#[tokio::test]
async fn a_cancel_cuts_an_article_that_is_still_arriving() {
    let rig = rig().await;
    let nntp = NntpFixture::start_with(
        vec![FixtureArticle::patterned("endless@fixture", 9_000)],
        None,
        None,
        NntpBehaviour {
            endless_body: true,
            ..Default::default()
        },
    )
    .await;
    let http = HttpFixture::start(nzb(&[("endless@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;

    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let mut trickled = nntp.trickled();
    nntp.trickle();
    trickled.wait_for(|lines| *lines >= 1).await.unwrap();
    assert!(rig.service.cancel(started.id));
    // The article keeps arriving, one line for each the run ends without.
    let run = loop {
        nntp.trickle();
        tokio::select! {
            run = finished(&rig, started.id) => break run,
            changed = trickled.changed() => changed.unwrap(),
        }
    };

    assert_eq!(run.status, SpeedTestStatus::Cancelled);
    assert_eq!(nntp.log(), vec!["BODY endless".to_string()]);
    assert!(!rig.handle.is_globally_paused());
}

#[tokio::test]
async fn a_queue_paused_before_the_run_stays_paused_after_it() {
    let rig = rig().await;
    let nntp = NntpFixture::start(
        vec![FixtureArticle::patterned("only@fixture", 9_000)],
        None,
        None,
    )
    .await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    rig.handle.pause_all().await.unwrap();

    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    assert!(!run.result.unwrap().usenet.unwrap().tls);
    assert!(
        rig.handle.is_globally_paused(),
        "the operator's pause is kept"
    );
}

#[tokio::test]
async fn a_cancel_while_draining_ends_without_a_result_and_resumes_the_queue() {
    let rig = rig().await;
    let nntp = NntpFixture::start(
        vec![FixtureArticle::patterned("only@fixture", 9_000)],
        None,
        None,
    )
    .await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    rig.metrics.set_articles_in_flight(1);

    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let mut revision = rig.service.subscribe();
    loop {
        let run = rig.service.run(started.id).unwrap();
        if run.phase_label().as_deref() == Some("draining 1") {
            break;
        }
        revision.changed().await.unwrap();
    }
    assert!(rig.handle.is_globally_paused());
    assert_eq!(
        *nntp.connections().borrow(),
        0,
        "nothing is fetched while draining"
    );
    assert!(rig.service.cancel(started.id));
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Cancelled);
    assert!(run.result.is_none());
    assert!(!rig.handle.is_globally_paused());
}

#[tokio::test]
async fn an_aborted_drive_lifts_the_hold_and_ends_the_run() {
    let rig = rig().await;
    let nntp = NntpFixture::start(vec![], None, None).await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    rig.metrics.set_articles_in_flight(1);
    let mut holds = rig.handle.state().subscribe_holds();

    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let mut revision = rig.service.subscribe();
    loop {
        let run = rig.service.run(started.id).unwrap();
        if run.phase_label().as_deref() == Some("draining 1") {
            break;
        }
        revision.changed().await.unwrap();
    }
    assert!(
        holds
            .borrow_and_update()
            .held_by(HoldOrigin::SpeedTest, HoldOwner::All)
    );
    assert!(rig.service.abort_drive_for_tests(started.id));

    holds
        .wait_for(|holds| !holds.held_by(HoldOrigin::SpeedTest, HoldOwner::All))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;
    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert_eq!(run.error, Some(SpeedTestFailure::Stopped));
    assert!(!rig.handle.is_globally_paused());
    assert!(
        rig.service
            .runs()
            .iter()
            .all(|run| run.status != SpeedTestStatus::Running)
    );
}

#[tokio::test]
async fn a_later_operator_pause_survives_speed_test_cancellation() {
    let rig = rig().await;
    let nntp = NntpFixture::start(vec![], None, None).await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    rig.metrics.set_articles_in_flight(1);
    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let mut revision = rig.service.subscribe();
    while rig
        .service
        .run(started.id)
        .unwrap()
        .phase_label()
        .as_deref()
        != Some("draining 1")
    {
        revision.changed().await.unwrap();
    }
    rig.handle.pause_all().await.unwrap();
    let holds = rig.handle.state().holds();
    assert!(holds.held_by(HoldOrigin::SpeedTest, HoldOwner::All));
    assert!(holds.held_by(HoldOrigin::Manual, HoldOwner::All));
    assert!(rig.service.cancel(started.id));
    assert_eq!(
        finished(&rig, started.id).await.status,
        SpeedTestStatus::Cancelled
    );
    let holds = rig.handle.state().holds();
    assert!(!holds.held_by(HoldOrigin::SpeedTest, HoldOwner::All));
    assert_eq!(
        holds.reason(HoldOwner::All, false),
        Some(HoldOrigin::Manual)
    );
    rig.handle.resume_all().await.unwrap();
    assert!(!rig.handle.is_globally_paused());
}

#[tokio::test]
async fn an_operator_resume_leaves_a_running_test_held() {
    let rig = rig().await;
    let nntp = NntpFixture::start(vec![], None, None).await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    rig.metrics.set_articles_in_flight(1);
    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let mut revision = rig.service.subscribe();
    while rig
        .service
        .run(started.id)
        .unwrap()
        .phase_label()
        .as_deref()
        != Some("draining 1")
    {
        revision.changed().await.unwrap();
    }
    // The test holds everything, seeding included, through the one pause.
    let holds = rig.handle.state().holds();
    assert_eq!(
        holds.reason(HoldOwner::Class(crate::torrents::CLASS), true),
        Some(HoldOrigin::SpeedTest)
    );
    rig.handle.resume_all().await.unwrap();
    assert_eq!(
        rig.handle.state().holds().reason(HoldOwner::All, false),
        Some(HoldOrigin::SpeedTest)
    );
    assert!(rig.service.cancel(started.id));
    assert_eq!(
        finished(&rig, started.id).await.status,
        SpeedTestStatus::Cancelled
    );
    assert_eq!(rig.handle.state().holds(), HoldSet::default());
}

#[tokio::test]
async fn an_https_endpoint_cannot_redirect_measurement_to_plain_http() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let rig = rig().await;
    let plain = HttpFixture::start(String::new(), 1024, None).await;
    let (acceptor, cert, _) = loopback_tls();
    rig.service.trust_roots_for_tests(vec![cert]);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let target = plain.addr;
    let redirect = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(acceptor.accept(socket).await.unwrap());
        loop {
            let mut line = String::new();
            if stream.read_line(&mut line).await.unwrap() == 0 || line == "\r\n" {
                break;
            }
        }
        stream.write_all(format!("HTTP/1.1 302 Found\r\nLocation: http://{target}/blob\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
    });
    let started = rig
        .service
        .start(bandwidth_request(format!("https://{addr}/blob")))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;
    redirect.await.unwrap();
    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert_eq!(
        *plain.requests().borrow(),
        0,
        "no plaintext request follows the redirect"
    );
}

#[tokio::test]
async fn a_server_removed_while_draining_cannot_bypass_its_pool_loan() {
    let rig = rig().await;
    let nntp = NntpFixture::start(vec![], None, None).await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    rig.metrics.set_articles_in_flight(1);
    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let mut revision = rig.service.subscribe();
    while rig
        .service
        .run(started.id)
        .unwrap()
        .phase_label()
        .as_deref()
        != Some("draining 1")
    {
        revision.changed().await.unwrap();
    }
    rig.handle
        .set_nntp_pool(Arc::new(weaver_nntp::pool::NntpPool::new(
            Default::default(),
        )));
    rig.metrics.set_articles_in_flight(0);
    let run = finished(&rig, started.id).await;
    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert_eq!(
        run.error,
        Some(super::failure::SpeedTestFailure::ServerLeftPool)
    );
    assert_eq!(*nntp.connections().borrow(), 0);
    assert!(!rig.handle.is_globally_paused());
}

#[tokio::test]
async fn a_server_whose_connections_drop_while_draining_is_refused_its_loan() {
    let rig = rig().await;
    let nntp = NntpFixture::start(vec![], None, None).await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    rig.metrics.set_articles_in_flight(1);
    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let mut revision = rig.service.subscribe();
    while rig
        .service
        .run(started.id)
        .unwrap()
        .phase_label()
        .as_deref()
        != Some("draining 1")
    {
        revision.changed().await.unwrap();
    }
    rig.handle
        .set_nntp_pool(Arc::new(weaver_nntp::pool::NntpPool::new(
            weaver_nntp::pool::PoolConfig {
                servers: vec![weaver_nntp::pool::ServerPoolConfig {
                    stable_id: weaver_nntp::transfer::StableServerId(1),
                    max_connections: 1,
                    ..Default::default()
                }],
                ..Default::default()
            },
        )));
    rig.metrics.set_articles_in_flight(0);
    let run = finished(&rig, started.id).await;
    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert!(
        matches!(
            run.error,
            Some(super::failure::SpeedTestFailure::LeaseRefused { server: 1, .. })
        ),
        "{:?}",
        run.error
    );
    assert_eq!(*nntp.connections().borrow(), 0);
    assert!(!rig.handle.is_globally_paused());
}

#[tokio::test]
async fn a_disabled_server_without_live_pool_membership_is_refused() {
    let rig = rig().await;
    let nntp = NntpFixture::start(vec![], None, None).await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    rig.config.write().await.servers[0].active = false;
    rig.handle
        .set_nntp_pool(Arc::new(weaver_nntp::pool::NntpPool::new(
            Default::default(),
        )));
    let started = rig
        .service
        .start(usenet_request(
            server,
            format!("http://{}/test.nzb", http.addr),
        ))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;
    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert_eq!(
        run.error,
        Some(super::failure::SpeedTestFailure::ServerLeftPool)
    );
    assert_eq!(*nntp.connections().borrow(), 0);
}

#[tokio::test]
async fn a_second_run_is_refused_while_one_runs() {
    let rig = rig().await;
    let nntp = NntpFixture::start(
        vec![FixtureArticle::patterned("only@fixture", 9_000)],
        None,
        None,
    )
    .await;
    let http = HttpFixture::start(nzb(&[("only@fixture", 9_000)]), 0, None).await;
    let server = add_server(&rig, &nntp, None).await;
    rig.metrics.set_articles_in_flight(1);
    let url = format!("http://{}/test.nzb", http.addr);
    let first = rig
        .service
        .start(usenet_request(server, url.clone()))
        .await
        .unwrap();

    let refused = rig
        .service
        .start(usenet_request(server, url))
        .await
        .unwrap_err();
    assert_eq!(
        refused,
        SpeedTestError::Refused(crate::proxies::NetworkRefusal::SpeedTestAlreadyRunning {
            run: first.id
        })
    );
    rig.metrics.set_articles_in_flight(0);
    assert_eq!(
        finished(&rig, first.id).await.status,
        SpeedTestStatus::Completed
    );
}

#[tokio::test]
async fn a_bandwidth_connection_keeps_one_row_across_its_gets() {
    let rig = rig().await;
    let (acceptor, cert_der, _) = loopback_tls();
    let http = HttpFixture::start(String::new(), 200_000, Some(acceptor)).await;
    rig.service.trust_roots_for_tests(vec![cert_der]);
    rig.service.measure_until_stopped_for_tests();

    let started = rig
        .service
        .start(bandwidth_request(format!(
            "https://127.0.0.1:{}/blob",
            http.addr.port()
        )))
        .await
        .unwrap();
    // The fixture closes the socket after every body, so each GET after the
    // first dials again on the same connection.
    let mut revision = rig.service.subscribe();
    loop {
        let run = rig.service.run(started.id).unwrap();
        assert_eq!(run.status, SpeedTestStatus::Running, "{:?}", run.error);
        if run
            .result
            .is_some_and(|result| result.connections.iter().any(|c| c.bytes >= 400_000))
        {
            break;
        }
        revision.changed().await.unwrap();
    }
    assert!(rig.service.cancel(started.id));
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Cancelled);
    let result = run.result.unwrap();
    assert!(result.usenet.is_none());
    let bandwidth = result.bandwidth.unwrap();
    assert_eq!(bandwidth.connections as usize, result.connections.len());
    assert_eq!(run.tested.legs[0].target as usize, result.connections.len());
    assert!(*http.requests().borrow() >= 2);
    assert_eq!(
        result.connections.iter().map(|c| c.bytes).sum::<u64>(),
        result.bytes
    );
    assert!(
        result
            .connections
            .iter()
            .all(|c| c.error.is_none() && c.path.egress_id == 0),
        "{:?}",
        result.connections
    );
    assert!(result.samples.iter().all(|s| s.decoded_bytes == 0));
    assert!(
        std::fs::read_dir(rig._dir.path()).unwrap().next().is_none(),
        "nothing downloaded is kept"
    );
}

// Give egress 0 a download quota of `limit` bytes.
fn egress_quota(rig: &Rig, limit: u64) {
    egress_quota_on(rig, 0, limit);
}

// Give `egress_id` a download quota of `limit` bytes.
fn egress_quota_on(rig: &Rig, egress_id: u32, limit: u64) {
    use weaver_nntp::transfer::{QuotaRuntimeConfig, ServerTransferConfig, StableServerId};

    rig.handle
        .proxy_runtime()
        .unwrap()
        .network
        .egress_controls
        .configure(
            StableServerId(egress_id),
            ServerTransferConfig {
                closed: false,
                rate_bytes_per_sec: 0,
                quota: Some(QuotaRuntimeConfig {
                    limit_bytes: limit,
                    generation: 1,
                    retry_at: None,
                }),
            },
        );
}

// The bytes egress 0's quota has been charged.
fn egress_charged(rig: &Rig) -> u64 {
    rig.handle
        .proxy_runtime()
        .unwrap()
        .network
        .egress_controls
        .snapshot(weaver_nntp::transfer::StableServerId(0))
        .quota_used_bytes
}

#[tokio::test]
async fn a_get_shorter_than_a_slice_reserves_only_its_length() {
    let rig = rig().await;
    let (acceptor, cert_der, _) = loopback_tls();
    let http = HttpFixture::start(String::new(), 200_000, Some(acceptor)).await;
    rig.service.trust_roots_for_tests(vec![cert_der]);
    rig.service.measure_until_stopped_for_tests();
    egress_quota(&rig, 500_000);

    let started = rig
        .service
        .start(bandwidth_request(format!(
            "https://127.0.0.1:{}/blob",
            http.addr.port()
        )))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;

    // Each GET reserves its own 200 000 bytes rather than a whole slice, so
    // two fit the quota and a third does not, on any connection.
    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let result = run.result.unwrap();
    assert_eq!(result.bytes, 400_000);
    assert_eq!(egress_charged(&rig), 400_000);
    assert_eq!(
        result.bandwidth.unwrap().connections as usize,
        result.connections.len()
    );
    assert!(
        result
            .connections
            .iter()
            .all(|c| c.error == Some(SpeedTestFailure::EgressQuotaUsed { egress: 0 })),
        "{:?}",
        result.connections
    );
}

#[tokio::test]
async fn a_quota_smaller_than_one_download_is_used_a_slice_at_a_time() {
    let slice = super::bandwidth::QUOTA_SLICE;
    let download = slice * 3 / 2;
    let limit = slice * 5 / 4;
    let rig = rig().await;
    let (acceptor, cert_der, _) = loopback_tls();
    let http = HttpFixture::start(String::new(), download as usize, Some(acceptor)).await;
    rig.service.trust_roots_for_tests(vec![cert_der]);
    rig.service.measure_until_stopped_for_tests();
    egress_quota(&rig, limit);

    let started = rig
        .service
        .start(bandwidth_request(format!(
            "https://127.0.0.1:{}/blob",
            http.addr.port()
        )))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;

    // A whole download would not fit, but a slice does: the run measures,
    // and each connection ends when its next slice is refused.
    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let result = run.result.unwrap();
    assert!(
        result.bytes >= slice && result.bytes < download,
        "{} bytes",
        result.bytes
    );
    assert!(
        result
            .connections
            .iter()
            .all(|c| c.error == Some(SpeedTestFailure::EgressQuotaUsed { egress: 0 })),
        "{:?}",
        result.connections
    );
    let charged = egress_charged(&rig);
    assert_eq!(charged, result.bytes, "every byte read is booked");
    assert!(
        charged <= limit + slice * result.connections.len() as u64,
        "{charged} charged against a quota of {limit}"
    );
}

// The words a run's failure is expected to say: failures are equal when they
// say the same.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Said(&'static str);

#[test]
fn an_uploaded_nzb_is_read_as_a_fetched_one_is() {
    let read = |bytes: &[u8]| UploadedNzb::read("test.nzb".into(), bytes);
    let nzb_text = nzb(&[("one@fixture", 9_000)]);
    assert_eq!(read(nzb_text.as_bytes()).unwrap().filename(), "test.nzb");
    assert!(
        read(b"not an nzb")
            .unwrap_err()
            .to_string()
            .starts_with("the test NZB is not readable: ")
    );
    let mut padded = nzb_text.into_bytes();
    padded.resize(super::http::NZB_LIMIT + 1, b'\n');
    assert_eq!(
        read(&padded).unwrap_err().to_string(),
        format!(
            "the test NZB is larger than {} bytes",
            super::http::NZB_LIMIT
        )
    );
}

#[tokio::test]
async fn an_uploaded_nzb_is_measured_and_held_with_its_run() {
    let rig = rig().await;
    let nntp = NntpFixture::start(
        vec![
            FixtureArticle::patterned("one@fixture", 9_000),
            FixtureArticle::patterned("two@fixture", 9_000),
        ],
        None,
        None,
    )
    .await;
    let server = add_server(&rig, &nntp, None).await;
    let upload = UploadedNzb::read(
        "test.nzb".into(),
        nzb(&[("one@fixture", 9_000), ("two@fixture", 9_000)]).as_bytes(),
    )
    .unwrap();
    let mut request = usenet_request(server, "http://127.0.0.1:9/unused.nzb".into());
    request.kind = SpeedTestKind::Usenet {
        nzb: TestNzbSource::Upload {
            nzb: upload.clone(),
            run: None,
        },
        connections: None,
        max_duration: Duration::from_secs(600),
    };

    let started = rig.service.start(request).await.unwrap();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    assert_eq!(run.result.unwrap().usenet.unwrap().delivered, 2);
    assert_eq!(rig.service.held_nzb(started.id).unwrap(), upload);
    assert_eq!(
        rig.service.held_nzb(started.id + 1).unwrap_err(),
        SpeedTestError::Invalid(RunInvalid::NoHeldNzb(started.id + 1))
    );
    assert!(
        std::fs::read_dir(rig._dir.path()).unwrap().next().is_none(),
        "the upload is never written"
    );
}

// A LibreSpeed run on `server`, or on the nearest server without one.
fn librespeed_request(server: Option<&str>) -> SpeedTestRequest {
    SpeedTestRequest {
        consumer: Consumer::Rss(1),
        route: Some(direct_route()),
        overrides: PathOverride::default(),
        kind: SpeedTestKind::Bandwidth {
            provider: BandwidthProvider::Builtin {
                id: "librespeed".into(),
                server: server.map(Into::into),
            },
            upload: UploadRequest::default(),
        },
    }
}

// Serve `list` as the LibreSpeed server list the rig's runs fetch.
async fn serve_librespeed_list(
    rig: &Rig,
    list: Vec<u8>,
    tls: tokio_rustls::TlsAcceptor,
) -> HttpFixture {
    let fixture = HttpFixture::serve(vec![("/servers.php", list)], 0, Some(tls)).await;
    rig.service.server_list_url_for_tests(
        format!("https://127.0.0.1:{}/servers.php", fixture.addr.port())
            .parse()
            .unwrap(),
    );
    fixture
}

#[tokio::test]
async fn nearest_takes_the_server_that_answers_its_ping_over_one_that_never_does() {
    let rig = rig().await;
    let (acceptor, cert_der, _) = loopback_tls();
    rig.service.trust_roots_for_tests(vec![cert_der]);
    rig.service.measure_until_stopped_for_tests();
    let silent = SilentFixture::start().await;
    let answering =
        HttpFixture::serve(vec![("/ping", Vec::new())], 200_000, Some(acceptor.clone())).await;
    let _list = serve_librespeed_list(
        &rig,
        librespeed_list(&[
            ("1", silent.addr, Some("ping")),
            ("2", answering.addr, Some("ping")),
        ]),
        acceptor,
    )
    .await;

    // No server is named: the run is not refused, it takes the nearest.
    let started = rig.service.start(librespeed_request(None)).await.unwrap();
    assert_eq!(started.status, SpeedTestStatus::Running);
    let mut revision = rig.service.subscribe();
    loop {
        let run = rig.service.run(started.id).unwrap();
        assert_eq!(run.status, SpeedTestStatus::Running, "{:?}", run.error);
        if run.result.is_some_and(|result| result.bytes > 0) {
            break;
        }
        revision.changed().await.unwrap();
    }
    assert!(rig.service.cancel(started.id));
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Cancelled);
    let bandwidth = run.result.unwrap().bandwidth.unwrap();
    assert_eq!(bandwidth.provider_id.as_deref(), Some("librespeed"));
    assert_eq!(bandwidth.server.as_deref(), Some("2"));
    assert_eq!(
        bandwidth.url,
        format!(
            "https://127.0.0.1:{}/blob?ckSize=1024",
            answering.addr.port()
        )
    );
    // The silent server's probe let go of its bridge: every connection it
    // took has been closed.
    silent
        .counts()
        .wait_for(|counts| counts.closed == counts.accepted)
        .await
        .unwrap();
}

#[tokio::test]
async fn nearest_fails_the_run_when_no_server_answers() {
    let rig = rig().await;
    let (acceptor, cert_der, _) = loopback_tls();
    rig.service.trust_roots_for_tests(vec![cert_der]);
    // Its ping endpoint answers 404.
    let refusing = HttpFixture::serve(Vec::new(), 200_000, Some(acceptor.clone())).await;
    // Listed without a ping endpoint, so never pinged.
    let unpinged =
        HttpFixture::serve(vec![("/ping", Vec::new())], 200_000, Some(acceptor.clone())).await;
    let _list = serve_librespeed_list(
        &rig,
        librespeed_list(&[
            ("1", refusing.addr, Some("ping")),
            ("2", unpinged.addr, None),
        ]),
        acceptor,
    )
    .await;

    let started = rig.service.start(librespeed_request(None)).await.unwrap();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert_eq!(
        run.error,
        Some(SpeedTestFailure::other(Said(
            "no LibreSpeed server answered"
        )))
    );
    assert!(run.result.is_none());
    assert_eq!(*refusing.requests().borrow(), 1, "the ping was asked once");
    assert_eq!(*unpinged.requests().borrow(), 0, "nothing was asked of it");
    assert!(
        !rig.handle.is_globally_paused(),
        "the queue was never paused"
    );
}

#[tokio::test]
async fn a_cancel_while_pinging_ends_the_run_and_closes_every_probe() {
    let rig = rig().await;
    let (acceptor, cert_der, _) = loopback_tls();
    rig.service.trust_roots_for_tests(vec![cert_der]);
    let silent = SilentFixture::start().await;
    let _list = serve_librespeed_list(
        &rig,
        librespeed_list(&[("1", silent.addr, Some("ping"))]),
        acceptor,
    )
    .await;

    let started = rig.service.start(librespeed_request(None)).await.unwrap();
    silent
        .counts()
        .wait_for(|counts| counts.accepted >= 1)
        .await
        .unwrap();
    assert!(rig.service.cancel(started.id));
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Cancelled, "{:?}", run.error);
    assert!(run.result.is_none());
    silent
        .counts()
        .wait_for(|counts| counts.closed == counts.accepted)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_named_server_the_list_lacks_fails_the_run_without_a_ping() {
    let rig = rig().await;
    let (acceptor, cert_der, _) = loopback_tls();
    rig.service.trust_roots_for_tests(vec![cert_der]);
    let listed =
        HttpFixture::serve(vec![("/ping", Vec::new())], 200_000, Some(acceptor.clone())).await;
    let _list = serve_librespeed_list(
        &rig,
        librespeed_list(&[("1", listed.addr, Some("ping"))]),
        acceptor,
    )
    .await;

    let started = rig
        .service
        .start(librespeed_request(Some("9")))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert_eq!(
        run.error,
        Some(SpeedTestFailure::other(Said(
            "librespeed lists no server 9"
        )))
    );
    assert_eq!(*listed.requests().borrow(), 0);
}

#[tokio::test]
async fn usenet_on_a_feed_is_refused() {
    let rig = rig().await;
    let mut request = usenet_request(1, "http://127.0.0.1:9/test.nzb".into());
    request.consumer = Consumer::Rss(1);
    assert_eq!(
        rig.service.start(request).await.unwrap_err(),
        SpeedTestError::Refused(crate::proxies::NetworkRefusal::SpeedTestUsenetNeedsServer)
    );
}

// Start a bandwidth run of `path` on an HTTPS fixture serving `blob_len`
// bytes at `/blob`, and wait for it to finish.
async fn bandwidth_run_of(path: &str, blob_len: usize) -> (SpeedTestRun, String) {
    let rig = rig().await;
    let (acceptor, cert_der, _) = loopback_tls();
    let http = HttpFixture::start(String::new(), blob_len, Some(acceptor)).await;
    rig.service.trust_roots_for_tests(vec![cert_der]);
    let url = format!("https://127.0.0.1:{}{path}", http.addr.port());
    let started = rig
        .service
        .start(bandwidth_request(url.clone()))
        .await
        .unwrap();
    (finished(&rig, started.id).await, url)
}

#[tokio::test]
async fn a_provider_answering_429_fails_the_run_as_rate_limited() {
    let (run, url) = bandwidth_run_of("/limited", 0).await;

    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert_eq!(
        run.error,
        Some(SpeedTestFailure::RateLimited { url: url.clone() })
    );
    let failure = run.error.unwrap();
    assert_eq!(
        failure.to_string(),
        format!("GET {url} answered HTTP 429 Too Many Requests")
    );
    assert_eq!(failure.params().get("url"), Some(&weaver_json::json!(url)));
    let result = run.result.unwrap();
    assert_eq!(result.bytes, 0);
    assert!(
        result
            .connections
            .iter()
            .all(|c| c.error == Some(SpeedTestFailure::RateLimited { url: url.clone() })),
        "{:?}",
        result.connections
    );
}

#[tokio::test]
async fn a_provider_answering_another_error_status_fails_the_run_with_that_status() {
    let (run, url) = bandwidth_run_of("/missing", 0).await;

    assert_eq!(run.status, SpeedTestStatus::Failed);
    let failure = run.error.unwrap();
    assert_eq!(
        failure,
        SpeedTestFailure::HttpStatus {
            url: url.clone(),
            status: 404
        }
    );
    assert_eq!(
        failure.to_string(),
        format!("GET {url} answered HTTP 404 Not Found")
    );
    assert_eq!(
        failure.params().get("status"),
        Some(&weaver_json::json!(404))
    );
}

#[tokio::test]
async fn a_failure_with_no_kind_of_its_own_keeps_its_detail() {
    let (run, _) = bandwidth_run_of("/blob", 0).await;

    assert_eq!(run.status, SpeedTestStatus::Failed);
    assert_eq!(
        run.error,
        Some(SpeedTestFailure::other(Said(
            "no bytes were received: the response has no body"
        )))
    );
    assert!(run.error.unwrap().params().is_empty());
}

// A bandwidth run on `provider` that ends once its download quota is used,
// posting `bytes`. A known download size holds a whole quota slice before
// each GET.
async fn bandwidth_run_with_upload(
    rig: &Rig,
    provider: BandwidthProvider,
    bytes: Option<u64>,
) -> SpeedTestRun {
    rig.service.measure_until_stopped_for_tests();
    egress_quota(rig, super::bandwidth::QUOTA_SLICE + 300_000);
    let mut request = bandwidth_request("https://127.0.0.1:9/blob".into());
    if let SpeedTestKind::Bandwidth {
        provider: asked,
        upload,
    } = &mut request.kind
    {
        *asked = provider;
        upload.bytes = bytes;
    }
    let started = rig.service.start(request).await.unwrap();
    finished(rig, started.id).await
}

// An HTTPS fixture serving 200,000 bytes at `/blob`, trusted by the rig.
async fn upload_fixture(rig: &Rig) -> (HttpFixture, tokio_rustls::TlsAcceptor) {
    let (acceptor, cert_der, _) = loopback_tls();
    let http = HttpFixture::start(String::new(), 200_000, Some(acceptor.clone())).await;
    rig.service.trust_roots_for_tests(vec![cert_der]);
    (http, acceptor)
}

#[tokio::test]
async fn the_upload_posts_the_bounded_body_to_the_provider_and_its_rate_is_measured() {
    let rig = rig().await;
    let (http, acceptor) = upload_fixture(&rig).await;
    let _list =
        serve_librespeed_list(&rig, librespeed_list(&[("1", http.addr, None)]), acceptor).await;
    let run = bandwidth_run_with_upload(
        &rig,
        BandwidthProvider::Builtin {
            id: "librespeed".into(),
            server: Some("1".into()),
        },
        Some(65_536),
    )
    .await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let upload = run.result.unwrap().upload.unwrap();
    match upload.http.expect("a bandwidth run posts") {
        HttpUpload::Measured { bytes, url, .. } => {
            assert_eq!(bytes, 65_536);
            assert_eq!(
                url,
                format!("https://127.0.0.1:{}/upload", http.addr.port())
            );
        }
        other => panic!("not measured: {other:?}"),
    }
    assert_eq!(upload.peers, None, "torrents are off");
    assert_eq!(*http.uploaded().borrow(), 65_536);
}

#[tokio::test]
async fn a_provider_without_an_upload_path_is_named_as_having_none() {
    let rig = rig().await;
    let (http, _) = upload_fixture(&rig).await;
    let provider = BandwidthProvider::Custom {
        url: format!("https://127.0.0.1:{}/blob", http.addr.port())
            .parse::<reqwest::Url>()
            .unwrap()
            .into(),
    };
    let run = bandwidth_run_with_upload(&rig, provider, None).await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let upload = run.result.unwrap().upload.unwrap();
    assert_eq!(
        upload.http,
        Some(HttpUpload::Unavailable {
            provider: "127.0.0.1".into()
        })
    );
    assert_eq!(*http.uploaded().borrow(), 0);
}

// fast.com: its page names the app script, the script carries the token,
// and the targets handed out for it are pulled from and posted to.
#[tokio::test]
async fn a_fast_com_run_pulls_from_and_posts_to_the_targets_its_token_finds() {
    let rig = rig().await;
    let (http, acceptor) = upload_fixture(&rig).await;
    let target = format!("https://127.0.0.1:{}/blob?c=1", http.addr.port());
    let answer = serde_json::json!({ "targets": [{ "name": "fixture", "url": target }] });
    let pages = HttpFixture::serve(
        vec![
            (
                "/",
                b"<html><script src=\"/app-0a1b2c.js\"></script></html>".to_vec(),
            ),
            (
                "/app-0a1b2c.js",
                b"x={token:\"fixtureToken\",urlCount:5}".to_vec(),
            ),
            (
                "/netflix/speedtest/v2",
                serde_json::to_vec(&answer).unwrap(),
            ),
        ],
        0,
        Some(acceptor),
    )
    .await;
    let origin = format!("https://127.0.0.1:{}", pages.addr.port());
    rig.service.fast_com_urls_for_tests(
        format!("{origin}/").parse().unwrap(),
        format!("{origin}/netflix/speedtest/v2").parse().unwrap(),
    );
    let run = bandwidth_run_with_upload(
        &rig,
        BandwidthProvider::Builtin {
            id: "fast".into(),
            server: None,
        },
        Some(65_536),
    )
    .await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let result = run.result.unwrap();
    assert!(result.bytes > 0);
    assert_eq!(result.bandwidth.unwrap().url, target);
    match result.upload.unwrap().http.expect("a bandwidth run posts") {
        HttpUpload::Measured { bytes, url, .. } => {
            assert_eq!(bytes, 65_536);
            assert_eq!(url, target);
        }
        other => panic!("not measured: {other:?}"),
    }
    assert_eq!(*http.uploaded().borrow(), 65_536);
    assert_eq!(*pages.requests().borrow(), 3, "page, script, targets");
}

#[tokio::test]
async fn an_upload_must_be_bounded() {
    let rig = rig().await;
    for bytes in [0, MAX_UPLOAD_BYTES + 1] {
        let mut request = bandwidth_request("https://127.0.0.1:9/blob".into());
        if let SpeedTestKind::Bandwidth { upload, .. } = &mut request.kind {
            upload.bytes = Some(bytes);
        }
        assert!(
            matches!(
                rig.service.start(request).await,
                Err(SpeedTestError::Invalid(_))
            ),
            "accepted"
        );
    }
}

// With torrents on, a run offers the test torrent to leechers as well; a
// swarm with none has no demand.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn with_torrents_on_a_swarm_without_leechers_is_no_demand() {
    let rig = rig().await;
    let fixture = super::torrent_fixture::TorrentFixture::start(true).await;
    fixture.answer(super::torrent_fixture::Answer {
        peers: vec![fixture.seeder()],
        seeders: 1,
        leechers: 0,
        ..Default::default()
    });
    rig.service
        .test_torrent_source_for_tests(fixture.source.clone());
    torrents_on(&rig).await;
    let (http, _) = upload_fixture(&rig).await;
    rig.service.measure_until_stopped_for_tests();
    egress_quota_on(&rig, rig.loopback, super::bandwidth::QUOTA_SLICE + 300_000);
    let mut request = bandwidth_request(format!("https://127.0.0.1:{}/blob", http.addr.port()));
    request.route = Some(direct_on(rig.loopback));
    let started = rig.service.start(request).await.unwrap();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let upload = run.result.unwrap().upload.unwrap();
    assert_eq!(
        upload.http,
        Some(HttpUpload::Unavailable {
            provider: "127.0.0.1".into()
        })
    );
    assert_eq!(upload.peers, Some(PeerUpload::NoDemand));
    fixture.stop().await;
}

fn torrent_request(egress_id: u32) -> SpeedTestRequest {
    SpeedTestRequest {
        consumer: Consumer::Torrent(crate::proxies::TorrentScope::Default),
        route: Some(direct_on(egress_id)),
        overrides: PathOverride::default(),
        kind: SpeedTestKind::Torrent {
            source: TestTorrentSource::debian(),
            max_duration: DEFAULT_TORRENT_DURATION,
        },
    }
}

#[tokio::test]
async fn a_torrent_run_can_cancel_while_its_blocklist_is_loading() {
    let routes = Arc::new(crate::torrents::sessions::tests::FakeRoutes::default());
    routes.blocklist_unanswered.send_replace(true);
    let mut fetched = routes.fetched.subscribe();
    let rig = rig_on(routes.clone()).await;
    torrents_on(&rig).await;
    {
        let mut config = rig.config.write().await;
        config.torrent.blocklist_enabled = true;
        config.torrent.blocklist = Some("https://lists.example/pending.p2p".into());
    }
    let started = rig
        .service
        .start(torrent_request(rig.loopback))
        .await
        .unwrap();
    fetched.wait_for(|fetched| *fetched > 0).await.unwrap();
    assert!(rig.service.cancel(started.id));
    assert_eq!(
        finished(&rig, started.id).await.status,
        SpeedTestStatus::Cancelled
    );
    routes.blocklist_unanswered.send_replace(false);
}

// With no torrent client running, a torrent run filters peers as the
// settings ask while they name no blocklist, and fails only once they name
// one, which nothing is left to load.
#[tokio::test]
async fn without_a_torrent_client_only_a_named_blocklist_fails_a_torrent_run() {
    let rig = rig().await;
    let service = SpeedTestService::new(
        rig.handle.clone(),
        rig.config.clone(),
        Database::open_in_memory().unwrap(),
        true,
    );
    let banned = crate::settings::TorrentConfig {
        banned_ips: vec!["192.0.2.7".into()],
        ..crate::settings::TorrentConfig::default()
    };
    let filter = service.ip_filter(&banned).await.unwrap();
    assert!(filter.blocked.has("192.0.2.7".parse().unwrap()));
    assert!(!filter.blocked.has("192.0.2.8".parse().unwrap()));

    let listed = crate::settings::TorrentConfig {
        blocklist_enabled: true,
        blocklist: Some("https://lists.example/blocked.p2p".into()),
        ..banned
    };
    let error = service.ip_filter(&listed).await.unwrap_err();
    assert!(
        error.to_string().contains("the blocklist did not load"),
        "{error}"
    );
}

// A torrent rig: torrents on, and the test torrent taken from `fixture`.
async fn torrent_rig(fixture: &super::torrent_fixture::TorrentFixture) -> Rig {
    let rig = rig().await;
    rig.service
        .test_torrent_source_for_tests(fixture.source.clone());
    torrents_on(&rig).await;
    rig
}

// A leg that reaches I2P, or the clearnet, for the speed test's check of
// where its targets are.
struct Leg(Option<Arc<I2pOnly>>);

struct I2pOnly;

#[async_trait::async_trait]
impl weaver_tunnel::i2p::I2pLeg for I2pOnly {
    fn session_state(&self) -> tokio::sync::watch::Receiver<weaver_tunnel::i2p::SessionState> {
        tokio::sync::watch::channel(weaver_tunnel::i2p::SessionState::Down).1
    }
    fn capabilities(&self) -> weaver_tunnel::i2p::session::Capabilities {
        weaver_tunnel::i2p::session::Capabilities::default()
    }
    async fn open(
        &self,
        _: weaver_tunnel::i2p::Peer<'_>,
        _: u16,
        _: weaver_tunnel::i2p::session::Caller,
        _: weaver_tunnel::i2p::session::FirstBytes<'_>,
    ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
        panic!("a speed test never opens an I2P stream")
    }
    async fn listen(
        &self,
    ) -> Result<Box<dyn weaver_tunnel::pipe::InboundListener>, weaver_tunnel::TunnelError> {
        panic!("a speed test never listens on I2P")
    }
    async fn bind_datagrams(
        &self,
        _port: u16,
        _takes: weaver_tunnel::i2p::session::DatagramKinds,
    ) -> Result<Box<dyn weaver_tunnel::i2p::I2pDatagrams>, weaver_tunnel::pipe::DialError> {
        Err(weaver_tunnel::i2p::unsupported_datagrams())
    }
}

#[async_trait::async_trait]
impl weaver_tunnel::pipe::Dialer for Leg {
    fn i2p(self: Arc<Self>) -> Option<Arc<dyn weaver_tunnel::i2p::I2pLeg>> {
        self.0
            .clone()
            .map(|leg| leg as Arc<dyn weaver_tunnel::i2p::I2pLeg>)
    }
    async fn dial(
        &self,
        _: &weaver_tunnel::pipe::Target,
    ) -> Result<weaver_tunnel::pipe::Dialed, weaver_tunnel::pipe::DialError> {
        panic!("the check dials nothing")
    }
    fn budget(&self) -> Duration {
        Duration::ZERO
    }
    fn describe(&self) -> String {
        "leg".into()
    }
}

// A speed test's providers, servers and test torrent are on the clearnet:
// a run that would test a leg reaching I2P is refused with its code, and
// one on clearnet legs only is not.
#[test]
fn a_run_on_a_leg_that_reaches_i2p_is_refused() {
    use weaver_tunnel::pipe::Dialer;
    let clearnet = || Arc::new(Leg(None)) as Arc<dyn Dialer>;
    let i2p = || Arc::new(Leg(Some(Arc::new(I2pOnly)))) as Arc<dyn Dialer>;
    assert_eq!(
        super::service::refuse_over_i2p([clearnet(), clearnet()]),
        Ok(())
    );
    assert_eq!(super::service::refuse_over_i2p([]), Ok(()));
    for stages in [vec![i2p()], vec![clearnet(), i2p()]] {
        assert_eq!(
            super::service::refuse_over_i2p(stages),
            Err(crate::proxies::NetworkRefusal::SpeedTestOverI2p)
        );
    }
}

#[tokio::test]
async fn a_torrent_run_needs_a_torrent_route_and_torrents_on() {
    let rig = rig().await;
    let mut request = torrent_request(rig.loopback);
    request.consumer = Consumer::Rss(1);
    assert_eq!(
        rig.service.start(request).await.unwrap_err(),
        SpeedTestError::Refused(crate::proxies::NetworkRefusal::SpeedTestTorrentNeedsTorrentRoute)
    );
    assert_eq!(
        rig.service
            .start(torrent_request(rig.loopback))
            .await
            .unwrap_err(),
        SpeedTestError::Refused(crate::proxies::NetworkRefusal::SpeedTestTorrentsOff)
    );
    rig.config.write().await.torrent.enabled = true;
    for max_duration in [Duration::ZERO, MAX_DURATION + Duration::from_secs(1)] {
        let mut request = torrent_request(rig.loopback);
        request.kind = SpeedTestKind::Torrent {
            source: TestTorrentSource::debian(),
            max_duration,
        };
        assert!(
            matches!(
                rig.service.start(request).await,
                Err(SpeedTestError::Invalid(_))
            ),
            "{max_duration:?} accepted"
        );
    }
}

// A run on a torrent route runs on a route a torrent may take, one leg of
// at most eight exits, or not at all: a route with a second leg is refused
// even when the run's overrides take its first leg down and leave the
// second, and so is a ladder of more exits, each for the reason a saved
// torrent route would be.
#[tokio::test]
async fn a_torrent_routes_run_keeps_to_one_leg_of_at_most_eight_exits() {
    use crate::proxies::{NetworkRefusal, Rung, TorrentRouteFault};

    let rig = rig().await;
    torrents_on(&rig).await;
    let direct = direct_on(rig.loopback).legs.remove(0);
    let two_legs = Route {
        legs: vec![direct.clone(), direct.clone()],
        failover: Failover::Redistribute,
    };
    let too_many_exits = Route {
        legs: vec![RouteLeg {
            path: LegPath::Ladder {
                rungs: (1..=8).map(|id| Rung::Proxy { id }).collect(),
                direct_fallback: true,
            },
            ..direct
        }],
        failover: Failover::Redistribute,
    };
    let cases = [
        (
            two_legs.clone(),
            PathOverride::default(),
            TorrentRouteFault::Legs,
        ),
        (
            two_legs,
            PathOverride {
                down_legs: vec![0],
                ..PathOverride::default()
            },
            TorrentRouteFault::Legs,
        ),
        (
            too_many_exits,
            PathOverride::default(),
            TorrentRouteFault::Exits,
        ),
    ];
    for kind in [
        torrent_request(rig.loopback).kind,
        bandwidth_request("https://127.0.0.1:1/".into()).kind,
    ] {
        for (route, overrides, fault) in cases.clone() {
            let request = SpeedTestRequest {
                route: Some(route),
                overrides,
                kind: kind.clone(),
                ..torrent_request(rig.loopback)
            };
            assert_eq!(
                rig.service.start(request).await.unwrap_err(),
                SpeedTestError::Refused(NetworkRefusal::TorrentRouteExit(fault))
            );
        }
    }
}

// The whole torrent is pulled from the seeder, every block counted on the
// leg, and the pieces it held then go to the leecher the tracker sends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_run_pulls_from_the_swarm_and_serves_what_it_held() {
    use super::torrent_fixture::{Answer, CONTENT_LEN, PIECE_LEN, TorrentFixture};
    let fixture = TorrentFixture::start(true).await;
    fixture.answer(Answer {
        peers: vec![fixture.seeder(), fixture.leecher()],
        seeders: 1,
        leechers: 1,
        ..Answer::default()
    });
    let rig = torrent_rig(&fixture).await;
    // Both peers listen on 127.0.0.1. With one connection per address, a
    // pull that dials the leecher first holds the seeder back until that
    // connection closes, which the idle leecher leaves to the peer timeout.
    rig.config
        .write()
        .await
        .torrent
        .allow_multiple_connections_per_ip = true;
    rig.service
        .peer_upload_budget_for_tests(u64::from(PIECE_LEN));
    let started = rig
        .service
        .start(torrent_request(rig.loopback))
        .await
        .unwrap();
    assert_eq!(started.kind, SpeedTestKindLabel::Torrent);
    assert_eq!(
        started
            .tested
            .legs
            .iter()
            .map(|leg| leg.target)
            .collect::<Vec<_>>(),
        vec![1]
    );
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let result = run.result.unwrap();
    assert_eq!(result.bytes, CONTENT_LEN as u64);
    assert_eq!(result.legs[0].bytes, CONTENT_LEN as u64);
    let upload = result.upload.unwrap();
    assert_eq!(upload.http, None);
    match upload.peers {
        Some(PeerUpload::Measured { bytes, .. }) => {
            assert_eq!(bytes, u64::from(PIECE_LEN));
        }
        other => panic!("not measured: {other:?}"),
    }
    // Both the pull and the serve leave the swarm. The pull's session has
    // stopped before the serve's starts, so the tracker hears the pull's
    // announces first. The pull's last is the last it is owed: `stopped`, or
    // the `completed` still on its way when it stopped, which is owed no
    // `stopped` after it. The serve's ends with `stopped`.
    let mut announces = fixture.announces();
    announces
        .wait_for(|announces| {
            let Some(serve) = announces
                .iter()
                .skip(1)
                .position(|announce| {
                    matches!(announce.event.as_deref(), Some("started" | "paused"))
                })
                .map(|at| at + 1)
            else {
                return false;
            };
            matches!(
                announces[serve - 1].event.as_deref(),
                Some("stopped" | "completed")
            ) && announces[serve + 1..]
                .iter()
                .any(|announce| announce.event.as_deref() == Some("stopped"))
        })
        .await
        .unwrap();
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_run_whose_tracker_fails_says_so() {
    use super::torrent_fixture::{Answer, TorrentFixture};
    let fixture = TorrentFixture::start(true).await;
    fixture.answer(Answer {
        failure: Some("torrent not registered".into()),
        ..Answer::default()
    });
    let rig = torrent_rig(&fixture).await;
    let started = rig
        .service
        .start(torrent_request(rig.loopback))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Failed);
    match run.error {
        Some(SpeedTestFailure::Other(error)) => {
            let error = error.to_string();
            assert!(error.contains("torrent not registered"), "{error}");
        }
        other => panic!("failed otherwise: {other:?}"),
    }
    fixture.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_run_without_leechers_has_no_demand() {
    use super::torrent_fixture::{Answer, TorrentFixture};
    let fixture = TorrentFixture::start(true).await;
    fixture.answer(Answer {
        peers: vec![fixture.seeder()],
        seeders: 1,
        leechers: 0,
        ..Answer::default()
    });
    let rig = torrent_rig(&fixture).await;
    let started = rig
        .service
        .start(torrent_request(rig.loopback))
        .await
        .unwrap();
    let run = finished(&rig, started.id).await;

    assert_eq!(run.status, SpeedTestStatus::Completed, "{:?}", run.error);
    let upload = run.result.unwrap().upload.unwrap();
    assert_eq!(upload.peers, Some(PeerUpload::NoDemand));
    fixture.stop().await;
}

// A server without torrents refuses a torrent run as it does while the
// settings turn torrents off, whatever the saved setting says.
#[tokio::test]
async fn a_torrent_run_is_refused_as_off_on_a_server_without_torrents() {
    let rig = rig().await;
    rig.config.write().await.torrent.enabled = true;
    rig.service
        .set_torrent_availability(crate::torrents::TorrentAvailability::UNAVAILABLE);
    assert_eq!(
        rig.service
            .start(torrent_request(rig.loopback))
            .await
            .unwrap_err(),
        SpeedTestError::Refused(crate::proxies::NetworkRefusal::SpeedTestTorrentsOff)
    );
}

// A service the server has not told of its torrents has none.
#[tokio::test]
async fn a_service_not_told_of_torrents_refuses_a_torrent_run() {
    let rig = rig().await;
    rig.config.write().await.torrent.enabled = true;
    let service = SpeedTestService::new(
        rig.handle.clone(),
        rig.config.clone(),
        Database::open_in_memory().unwrap(),
        true,
    );
    assert_eq!(
        service
            .start(torrent_request(rig.loopback))
            .await
            .unwrap_err(),
        SpeedTestError::Refused(crate::proxies::NetworkRefusal::SpeedTestTorrentsOff)
    );
}
