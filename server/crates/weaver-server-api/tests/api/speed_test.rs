// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.

use crate::common::{TestHarness, assert_no_errors, response_data};
use graphql_turbo::{Request, UploadValue, Variables};
use std::sync::atomic::Ordering;
use weaver_server_api_core::auth::CallerIdentity;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::post_processing::secrets::PostProcessingSecretsQueries;
use weaver_server_core::proxies::ProxyRuntime;
use weaver_server_core::speed_test::fixture::{
    FixtureArticle, HttpFixture, NntpFixture, librespeed_list, loopback_tls, nzb,
};
use weaver_server_core::speed_test::{HandClock, SpeedTestService, SpeedTestStatus};

async fn harness() -> TestHarness {
    let h = TestHarness::new().await;
    h.handle.set_proxy_runtime(
        ProxyRuntime::new(h.db.clone(), tokio::runtime::Handle::current()).unwrap(),
    );
    // Sessions that reach no host beyond the fixtures: no DHT bootstrap node
    // and no port mapping.
    {
        let mut config = h.config.write().await;
        config.torrent.dht_bootstrap_nodes = String::new();
        config.torrent.upnp = false;
    }
    // A clock no one moves: no run ends on its maximum duration or a wait's
    // time, only on what the test checks.
    SpeedTestService::for_handle(&h.handle, h.config.clone(), h.db.clone(), true)
        .run_clock_for_tests(HandClock::new().clock());
    h
}

// The one error a refused mutation answers with, as (message, code).
fn refusal(response: &graphql_turbo::Response) -> (String, String) {
    assert_eq!(response.errors.len(), 1, "{:?}", response.errors);
    let error = serde_json::to_value(&response.errors[0]).unwrap();
    (
        error["message"].as_str().unwrap().to_owned(),
        error["extensions"]["code"]
            .as_str()
            .unwrap_or("")
            .to_owned(),
    )
}

async fn add_server(h: &TestHarness, nntp: &NntpFixture) -> u64 {
    let response = h
        .execute(&format!(
            r#"mutation{{addServer(input:{{host:"127.0.0.1",port:{},tls:false,connections:2,active:true}}){{id}}}}"#,
            nntp.addr.port()
        ))
        .await;
    assert_no_errors(&response);
    let id = response_data(&response)["addServer"]["id"]
        .as_u64()
        .unwrap();
    // The mock scheduler does not install a download pool. Supply the live
    // membership and loan budget required by a speed test explicitly.
    h.handle
        .set_nntp_pool(std::sync::Arc::new(weaver_nntp::pool::NntpPool::new(
            weaver_nntp::pool::PoolConfig {
                servers: vec![weaver_nntp::pool::ServerPoolConfig {
                    stable_id: weaver_nntp::transfer::StableServerId(id as u32),
                    max_connections: 2,
                    ..Default::default()
                }],
                ..Default::default()
            },
        )));
    id
}

const DIRECT: &str = "{legs:[{egressId:0,weight:100,path:{direct:true}}]}";

const RUN_SHAPE: &str = "id consumer consumerKind consumerName kind request{bandwidth{providerId server customUrl} usenet{sabSize nzbUrl nzbFilename nzbRunId connections maxDurationSeconds}} status phase drainingArticles startedAt finishedAt failure{code message params} tested{legs{position egressId weight down downReason target path{kind}} failover overrides{downLegs downRungs{leg rung} downProxies downEgresses} names{kind id name}} result{bytes elapsedMs averageBps peakBps legs{position bytes connections sourceAddresses} connections{leg connectMs bytes error sourceAddress path{egressId rung poolId memberId proxyIds}} usenet{articlesRequested delivered missing failed declaredBytes decodedBytes pipelining tls tlsCipherSuite} bandwidth{providerId server url connections} samples{atMs leg bytes decodedBytes}}";

async fn start(h: &TestHarness, input: &str) -> serde_json::Value {
    let response = h
        .execute(&format!(
            "mutation{{startSpeedTest(input:{input}){{{RUN_SHAPE}}}}}"
        ))
        .await;
    assert_no_errors(&response);
    response_data(&response)["startSpeedTest"].clone()
}

// Start a run whose `usenet` input carries `upload` as its `nzbUpload`,
// beside `usenet`'s other fields.
async fn start_with_upload(
    h: &TestHarness,
    server: u64,
    usenet: serde_json::Value,
    upload: &[u8],
) -> graphql_turbo::Response {
    let mut usenet = usenet;
    usenet["nzbUpload"] = serde_json::Value::Null;
    let mut request = Request::new(format!(
        "mutation Start($input: SpeedTestInput!){{startSpeedTest(input:$input){{{RUN_SHAPE}}}}}"
    ))
    .data(CallerScope::Local)
    .data(CallerIdentity::Local([7; 32]))
    .variables(
        serde_json::from_value::<Variables>(serde_json::json!({
            "input": {
                "kind": "SERVER",
                "id": server,
                "route": {"legs": [{"egressId": 0, "weight": 100, "path": {"direct": true}}]},
                "usenet": usenet,
            }
        }))
        .unwrap(),
    );
    assert!(request.set_upload(
        "variables.input.usenet.nzbUpload",
        UploadValue {
            filename: "test.nzb".into(),
            content_type: Some("application/x-nzb".into()),
            content: upload.to_vec().into(),
        },
    ));
    h.schema.execute(request).await
}

async fn run(h: &TestHarness, id: u64) -> serde_json::Value {
    let response = h
        .execute(&format!("{{speedTestRun(id:{id}){{{RUN_SHAPE}}}}}"))
        .await;
    assert_no_errors(&response);
    response_data(&response)["speedTestRun"].clone()
}

async fn wait_until(
    h: &TestHarness,
    id: u64,
    done: impl Fn(&weaver_server_core::speed_test::SpeedTestRun) -> bool,
) {
    let service = h
        .handle
        .speed_test_service()
        .expect("the schema holds the service");
    let mut revision = service.subscribe();
    while !done(&service.run(id as u32).unwrap()) {
        revision.changed().await.unwrap();
    }
}

async fn finished(h: &TestHarness, id: u64) -> serde_json::Value {
    wait_until(h, id, |run| run.status != SpeedTestStatus::Running).await;
    run(h, id).await
}

#[tokio::test]
async fn providers_are_listed_with_their_hosts() {
    let h = harness().await;
    let response = h
        .execute("{bandwidthProviders{id name host needsServer}}")
        .await;
    assert_no_errors(&response);
    let providers = response_data(&response)["bandwidthProviders"].clone();
    let ids: Vec<&str> = providers
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        ids,
        [
            "cloudflare",
            "sabnzbd",
            "ovh",
            "hetzner",
            "librespeed",
            "fast"
        ]
    );
    let hosts: serde_json::Value = providers
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["host"].clone())
        .collect();
    assert_eq!(
        hosts,
        serde_json::json!([
            "speed.cloudflare.com",
            "sabnzbd.org",
            "proof.ovh.net",
            "nbg1-speed.hetzner.com",
            null,
            "fast.com"
        ])
    );
    assert_eq!(providers[4]["needsServer"], true);
    assert_eq!(providers[0]["needsServer"], false);
    assert_eq!(providers[5]["needsServer"], false);
}

#[tokio::test]
async fn the_removed_size_stream_and_duration_fields_are_refused_by_the_schema() {
    let h = harness().await;
    for (body, field) in [
        (
            r#"bandwidth:{customUrl:"https://127.0.0.1/blob",bytes:1000}"#,
            "bytes",
        ),
        (
            r#"bandwidth:{customUrl:"https://127.0.0.1/blob",streams:3}"#,
            "streams",
        ),
        (
            r#"maxDurationSeconds:30,bandwidth:{customUrl:"https://127.0.0.1/blob"}"#,
            "maxDurationSeconds",
        ),
    ] {
        let response = h
            .execute(&format!(
                "mutation{{startSpeedTest(input:{{kind:RSS,id:1,route:{DIRECT},{body}}}){{id}}}}"
            ))
            .await;
        assert_eq!(response.errors.len(), 1, "{body}");
        assert!(
            response.errors[0]
                .message
                .contains(&format!("unknown field \"{field}\"")),
            "{}",
            response.errors[0].message
        );
    }
    for query in [
        "{bandwidthProviders{fixedSizes}}",
        "{bandwidthProviders{anySize}}",
        "{bandwidthProviders{maxBytes}}",
        "{speedTestRuns{request{maxDurationSeconds}}}",
        "{speedTestRuns{request{bandwidth{bytes}}}}",
        "{speedTestRuns{result{bandwidth{streams}}}}",
    ] {
        let response = h.execute(query).await;
        assert_eq!(response.errors.len(), 1, "{query}");
        assert!(
            response.errors[0].message.starts_with("Unknown field"),
            "{}",
            response.errors[0].message
        );
    }
}

#[tokio::test]
async fn a_run_takes_exactly_one_of_bandwidth_usenet_and_torrent() {
    let h = harness().await;
    for body in [
        "",
        r#"bandwidth:{customUrl:"https://127.0.0.1/blob"},usenet:{sabSize:MB_100}"#,
        "usenet:{sabSize:MB_100},torrent:{}",
    ] {
        let response = h
            .execute(&format!(
                "mutation{{startSpeedTest(input:{{kind:SERVER,id:1,route:{DIRECT}{}{body}}}){{id}}}}",
                if body.is_empty() { "" } else { "," }
            ))
            .await;
        let (message, _) = refusal(&response);
        assert_eq!(
            message,
            "a speed test takes exactly one of bandwidth, usenet and torrent"
        );
    }
}

#[tokio::test]
async fn usenet_on_a_feed_and_an_all_down_route_are_refused_by_code() {
    let h = harness().await;
    let response = h
        .execute(&format!(
            "mutation{{startSpeedTest(input:{{kind:RSS,id:1,route:{DIRECT},usenet:{{sabSize:MB_100}}}}){{id}}}}"
        ))
        .await;
    assert_eq!(
        refusal(&response),
        (
            "a Usenet speed test runs on a server; a feed can run a bandwidth test only".into(),
            "SPEED_TEST_USENET_NEEDS_SERVER".into()
        )
    );
    let response = h
        .execute(&format!(
            r#"mutation{{startSpeedTest(input:{{kind:RSS,id:1,route:{DIRECT},overrides:{{downLegs:[0]}},bandwidth:{{customUrl:"https://127.0.0.1/blob"}}}}){{id}}}}"#
        ))
        .await;
    assert_eq!(refusal(&response).1, "SPEED_TEST_LEG_DOWN_ALL");
}

#[tokio::test]
async fn a_usenet_run_books_raw_bytes_counts_missing_articles_and_gives_the_queue_back() {
    let h = harness().await;
    let nntp = NntpFixture::start(
        vec![
            FixtureArticle::patterned("one@fixture", 30_000),
            FixtureArticle::patterned("two@fixture", 30_000),
        ],
        None,
        None,
    )
    .await;
    let http = HttpFixture::start(
        nzb(&[
            ("one@fixture", 31_000),
            ("gone@fixture", 31_000),
            ("two@fixture", 31_000),
        ]),
        0,
        None,
    )
    .await;
    let server = add_server(&h, &nntp).await;
    let before = h.metrics.bytes_downloaded.load(Ordering::Acquire);

    let started = start(
        &h,
        &format!(
            r#"{{kind:SERVER,id:{server},route:{DIRECT},usenet:{{nzbUrl:"http://{}/test.nzb"}}}}"#,
            http.addr
        ),
    )
    .await;
    assert_eq!(started["status"], "RUNNING");
    assert_eq!(started["consumer"], format!("server:{server}"));
    assert_eq!(started["consumerKind"], "SERVER");
    assert_eq!(started["kind"], "USENET");
    let id = started["id"].as_u64().unwrap();
    let done = finished(&h, id).await;

    assert_eq!(done["status"], "COMPLETED", "{done}");
    assert_eq!(done["phase"], serde_json::Value::Null);
    assert!(done["finishedAt"].as_f64().unwrap() >= done["startedAt"].as_f64().unwrap());
    assert_eq!(done["tested"]["legs"][0]["target"], 2);
    assert_eq!(
        done["request"],
        serde_json::json!({
            "bandwidth": null,
            "usenet": {
                "sabSize": null,
                "nzbUrl": format!("http://{}/test.nzb", http.addr),
                "nzbFilename": null,
                "nzbRunId": null,
                "connections": null,
                "maxDurationSeconds": 120,
            },
        })
    );
    let result = &done["result"];
    let usenet = &result["usenet"];
    assert_eq!(usenet["articlesRequested"], 3);
    assert_eq!(usenet["delivered"], 2);
    assert_eq!(usenet["missing"], 1);
    assert_eq!(usenet["failed"], 0);
    assert_eq!(usenet["decodedBytes"], 60_000.0);
    let decoded_bins: f64 = result["samples"]
        .as_array()
        .unwrap()
        .iter()
        .map(|sample| sample["decodedBytes"].as_f64().unwrap())
        .sum();
    assert_eq!(decoded_bins, 60_000.0);
    assert_eq!(usenet["declaredBytes"], 93_000.0);
    assert_eq!(usenet["tls"], false);
    assert_eq!(usenet["tlsCipherSuite"], serde_json::Value::Null);
    let booked = h.metrics.bytes_downloaded.load(Ordering::Acquire) - before;
    assert_eq!(result["bytes"].as_f64().unwrap(), booked as f64);
    assert!(booked > 60_000);
    assert!(!h.handle.is_globally_paused());

    let response = h.execute("{speedTestRuns{id status}}").await;
    assert_no_errors(&response);
    assert_eq!(response_data(&response)["speedTestRuns"][0]["id"], id);
}

#[tokio::test]
async fn a_usenet_run_takes_an_uploaded_nzb_as_its_one_source() {
    let h = harness().await;
    let nntp = NntpFixture::start(
        vec![
            FixtureArticle::patterned("one@fixture", 30_000),
            FixtureArticle::patterned("two@fixture", 30_000),
        ],
        None,
        None,
    )
    .await;
    let server = add_server(&h, &nntp).await;
    let upload = nzb(&[("one@fixture", 31_000), ("two@fixture", 31_000)]);

    for (usenet, message) in [
        (
            serde_json::json!({"sabSize": "MB_100"}),
            "a Usenet test takes exactly one of sabSize, nzbUrl, nzbUpload and nzbRunId",
        ),
        (
            serde_json::json!({"nzbRunId": 1}),
            "a Usenet test takes exactly one of sabSize, nzbUrl, nzbUpload and nzbRunId",
        ),
    ] {
        let response = start_with_upload(&h, server, usenet, upload.as_bytes()).await;
        assert_eq!(refusal(&response), (message.into(), "INVALID_INPUT".into()));
    }
    let response = h
        .execute(&format!(
            "mutation{{startSpeedTest(input:{{kind:SERVER,id:{server},route:{DIRECT},usenet:{{}}}}){{id}}}}"
        ))
        .await;
    assert_eq!(refusal(&response).1, "INVALID_INPUT");
    let response = start_with_upload(&h, server, serde_json::json!({}), b"not an nzb").await;
    let (message, code) = refusal(&response);
    assert!(
        message.starts_with("the test NZB is not readable: "),
        "{message}"
    );
    assert_eq!(code, "INVALID_INPUT");

    let response = start_with_upload(&h, server, serde_json::json!({}), upload.as_bytes()).await;
    assert_no_errors(&response);
    let id = response_data(&response)["startSpeedTest"]["id"]
        .as_u64()
        .unwrap();
    let done = finished(&h, id).await;

    assert_eq!(done["status"], "COMPLETED", "{done}");
    assert_eq!(
        done["request"]["usenet"],
        serde_json::json!({
            "sabSize": null,
            "nzbUrl": null,
            "nzbFilename": "test.nzb",
            "nzbRunId": null,
            "connections": null,
            "maxDurationSeconds": 120,
        })
    );
    assert_eq!(done["result"]["usenet"]["delivered"], 2);
    assert_eq!(done["result"]["usenet"]["decodedBytes"], 60_000.0);
}

#[tokio::test]
async fn a_held_run_s_uploaded_nzb_runs_again_until_the_run_is_let_go() {
    let h = harness().await;
    let nntp = NntpFixture::start(
        vec![FixtureArticle::patterned("one@fixture", 20_000)],
        None,
        None,
    )
    .await;
    let server = add_server(&h, &nntp).await;
    let response = start_with_upload(
        &h,
        server,
        serde_json::json!({}),
        nzb(&[("one@fixture", 21_000)]).as_bytes(),
    )
    .await;
    assert_no_errors(&response);
    let uploaded = response_data(&response)["startSpeedTest"]["id"]
        .as_u64()
        .unwrap();
    assert_eq!(finished(&h, uploaded).await["status"], "COMPLETED");

    // A run started from a held run holds the same NZB, so it can be run
    // again in turn.
    let mut from = uploaded;
    for _ in 0..2 {
        let again = start(
            &h,
            &format!("{{kind:SERVER,id:{server},route:{DIRECT},usenet:{{nzbRunId:{from}}}}}"),
        )
        .await;
        let done = finished(&h, again["id"].as_u64().unwrap()).await;
        assert_eq!(done["status"], "COMPLETED", "{done}");
        assert_eq!(done["request"]["usenet"]["nzbRunId"], from);
        assert_eq!(done["request"]["usenet"]["nzbFilename"], "test.nzb");
        assert_eq!(done["result"]["usenet"]["delivered"], 1);
        from = again["id"].as_u64().unwrap();
    }

    // Runs without an upload have none to give, and enough of them push the
    // uploaded runs out of the ten held.
    let mut last = 0;
    for _ in 0..10 {
        let started = start(
            &h,
            &format!(
                r#"{{kind:SERVER,id:{server},route:{DIRECT},bandwidth:{{customUrl:"https://127.0.0.1:1/payload.bin"}}}}"#
            ),
        )
        .await;
        last = started["id"].as_u64().unwrap();
        finished(&h, last).await;
    }
    for held in [last, uploaded, from] {
        let response = h
            .execute(&format!(
                "mutation{{startSpeedTest(input:{{kind:SERVER,id:{server},route:{DIRECT},usenet:{{nzbRunId:{held}}}}}){{id}}}}"
            ))
            .await;
        assert_eq!(
            refusal(&response),
            (
                format!("run {held} holds no uploaded NZB"),
                "INVALID_INPUT".into()
            )
        );
    }
    let response = h.execute("{speedTestRuns{id}}").await;
    assert_eq!(
        response_data(&response)["speedTestRuns"]
            .as_array()
            .unwrap()
            .len(),
        10
    );
}

#[tokio::test]
async fn a_bandwidth_run_starts_on_its_source_alone_and_reports_it() {
    let h = harness().await;
    let nntp = NntpFixture::start(Vec::new(), None, None).await;
    let server = add_server(&h, &nntp).await;
    // Nothing listens here, so the run ends without moving a byte.
    let url = "https://127.0.0.1:1/payload.bin";
    let started = start(
        &h,
        &format!(r#"{{kind:SERVER,id:{server},route:{DIRECT},bandwidth:{{customUrl:"{url}"}}}}"#),
    )
    .await;
    assert_eq!(started["status"], "RUNNING");
    assert_eq!(started["kind"], "BANDWIDTH");
    let id = started["id"].as_u64().unwrap();
    let done = finished(&h, id).await;
    assert_eq!(
        done["request"],
        serde_json::json!({
            "bandwidth": {
                "providerId": null,
                "server": null,
                "customUrl": url,
            },
            "usenet": null,
        })
    );
    // One connection per leg up, and none added while nothing moves.
    assert_eq!(done["status"], "FAILED", "{done}");
    assert_eq!(done["result"]["bandwidth"]["connections"], 1);
    assert_eq!(done["result"]["bandwidth"]["url"], url);
    let connections = done["result"]["connections"].as_array().unwrap();
    assert_eq!(connections.len(), 1, "{done}");
    assert!(connections[0]["error"].is_string(), "{done}");
    // A refused connection has no kind of its own: its words stand.
    assert_eq!(done["failure"]["code"], "OTHER", "{done}");
    assert_eq!(
        done["failure"]["message"],
        format!(
            "no bytes were received: {}",
            connections[0]["error"].as_str().unwrap()
        ),
        "{done}"
    );
    assert_eq!(done["failure"]["params"], serde_json::json!({}), "{done}");
}

// A run whose URL names a secret asks for what it holds, and is told of by
// the name wherever the URL is.
#[tokio::test]
async fn a_run_on_a_url_that_names_a_secret_is_told_of_by_the_name() {
    let h = harness().await;
    let (acceptor, cert_der, _) = loopback_tls();
    let http = HttpFixture::start(String::new(), 0, Some(acceptor)).await;
    let service = SpeedTestService::for_handle(&h.handle, h.config.clone(), h.db.clone(), true);
    service.trust_roots_for_tests(vec![cert_der]);
    h.db.create_secret("Page", "limited").unwrap();
    h.db.create_secret("Token", "gone5ecret").unwrap();
    h.db.create_secret("Lines", "two\nlines").unwrap();
    let run_of = async |url: &str| {
        let started = start(
            &h,
            &format!(r#"{{kind:RSS,id:1,route:{DIRECT},bandwidth:{{customUrl:"{url}"}}}}"#),
        )
        .await;
        finished(&h, started["id"].as_u64().unwrap()).await
    };

    // Only the page the secret names answers so.
    let url = format!("https://127.0.0.1:{}/{{secret:Page}}", http.addr.port());
    let done = run_of(&url).await;
    assert_eq!(done["failure"]["code"], "RATE_LIMITED", "{done}");
    assert_eq!(done["failure"]["params"]["url"], url);
    assert_eq!(done["request"]["bandwidth"]["customUrl"], url);
    assert_eq!(done["result"]["bandwidth"]["url"], url);
    assert!(!done.to_string().contains("limited"), "{done}");

    // Nothing listens here.
    let url = "https://127.0.0.1:1/{secret:Token}?k={secret:Token}";
    let done = run_of(url).await;
    assert_eq!(done["status"], "FAILED", "{done}");
    assert_eq!(done["request"]["bandwidth"]["customUrl"], url);
    assert!(!done.to_string().contains("gone5ecret"), "{done}");
    let logged = format!("{:?}", service.run(done["id"].as_u64().unwrap() as u32));
    assert!(!logged.contains("gone5ecret"), "{logged}");

    for (url, reason) in [
        ("https://speed.test/{secret:Nobody}", "SECRET_UNKNOWN"),
        ("https://speed.test/{secret:Lines}", "SECRET_INVALID"),
        ("https://{secret:Token}.test/", "SECRET_MISPLACED"),
    ] {
        let refused = h
            .execute(&format!(
                r#"mutation{{startSpeedTest(input:{{kind:RSS,id:1,route:{DIRECT},bandwidth:{{customUrl:"{url}"}}}}){{id}}}}"#
            ))
            .await;
        assert_eq!(refusal(&refused).1, "INVALID_INPUT", "{url}");
        let error = serde_json::to_value(&refused.errors[0]).unwrap();
        assert_eq!(error["extensions"]["reason"], reason, "{url}");
    }
}

// Give egress 0 a download quota of `limit` bytes.
fn egress_quota(h: &TestHarness, limit: u64) {
    use weaver_nntp::transfer::{QuotaRuntimeConfig, ServerTransferConfig, StableServerId};

    h.handle
        .proxy_runtime()
        .unwrap()
        .network
        .egress_controls
        .configure(
            StableServerId(0),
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

#[tokio::test]
async fn a_bandwidth_run_over_https_completes_with_its_result() {
    let h = harness().await;
    let (acceptor, cert_der, _) = loopback_tls();
    let http = HttpFixture::start(String::new(), 200_000, Some(acceptor)).await;
    let service = SpeedTestService::for_handle(&h.handle, h.config.clone(), h.db.clone(), true);
    service.trust_roots_for_tests(vec![cert_der]);
    service.measure_until_stopped_for_tests();
    // Two GETs fit the quota and a third does not, so every connection ends
    // on it and the run ends with them.
    egress_quota(&h, 500_000);
    let url = format!("https://127.0.0.1:{}/blob", http.addr.port());

    let started = start(
        &h,
        &format!(r#"{{kind:RSS,id:1,route:{DIRECT},bandwidth:{{customUrl:"{url}"}}}}"#),
    )
    .await;
    assert_eq!(started["kind"], "BANDWIDTH");
    let done = finished(&h, started["id"].as_u64().unwrap()).await;

    assert_eq!(done["status"], "COMPLETED", "{done}");
    assert_eq!(done["failure"], serde_json::Value::Null);
    let result = &done["result"];
    assert_eq!(result["bytes"], 400_000.0);
    assert!(result["averageBps"].as_f64().unwrap() > 0.0, "{done}");
    assert_eq!(result["bandwidth"]["url"], url);
    assert_eq!(result["bandwidth"]["providerId"], serde_json::Value::Null);
    let connections = result["connections"].as_array().unwrap();
    assert!(!connections.is_empty());
    assert_eq!(result["bandwidth"]["connections"], connections.len());
    let moved: f64 = connections
        .iter()
        .map(|connection| connection["bytes"].as_f64().unwrap())
        .sum();
    assert_eq!(moved, 400_000.0);
    for connection in connections {
        assert_eq!(connection["leg"], 0, "{connection}");
        assert_eq!(connection["path"]["egressId"], 0, "{connection}");
        assert_eq!(
            connection["error"], "egress 0 has used its download quota",
            "{connection}"
        );
    }
    assert_eq!(result["legs"][0]["bytes"], 400_000.0);
}

#[tokio::test]
async fn a_bandwidth_run_a_provider_rate_limits_fails_as_rate_limited() {
    let h = harness().await;
    let (acceptor, cert_der, _) = loopback_tls();
    let http = HttpFixture::start(String::new(), 0, Some(acceptor)).await;
    let service = SpeedTestService::for_handle(&h.handle, h.config.clone(), h.db.clone(), true);
    service.trust_roots_for_tests(vec![cert_der]);
    let url = format!("https://127.0.0.1:{}/limited", http.addr.port());

    let started = start(
        &h,
        &format!(r#"{{kind:RSS,id:1,route:{DIRECT},bandwidth:{{customUrl:"{url}"}}}}"#),
    )
    .await;
    let done = finished(&h, started["id"].as_u64().unwrap()).await;

    assert_eq!(done["status"], "FAILED", "{done}");
    assert_eq!(
        done["failure"],
        serde_json::json!({
            "code": "RATE_LIMITED",
            "message": format!("GET {url} answered HTTP 429 Too Many Requests"),
            "params": { "url": url },
        })
    );
}

#[tokio::test]
async fn a_cancel_mid_run_ends_cancelled_with_the_bytes_moved_so_far() {
    let h = harness().await;
    let nntp = NntpFixture::start(
        (0..4)
            .map(|i| FixtureArticle::patterned(&format!("p{i}@fixture"), 20_000))
            .collect(),
        Some(1),
        None,
    )
    .await;
    let http = HttpFixture::start(
        nzb(&[
            ("p0@fixture", 20_000),
            ("p1@fixture", 20_000),
            ("p2@fixture", 20_000),
            ("p3@fixture", 20_000),
        ]),
        0,
        None,
    )
    .await;
    let server = add_server(&h, &nntp).await;
    let started = start(
        &h,
        &format!(
            r#"{{kind:SERVER,id:{server},route:{DIRECT},usenet:{{nzbUrl:"http://{}/test.nzb",connections:1}}}}"#,
            http.addr
        ),
    )
    .await;
    let id = started["id"].as_u64().unwrap();
    let mut served = nntp.served();
    served.wait_for(|served| *served == 1).await.unwrap();
    wait_until(&h, id, |run| {
        run.result
            .as_ref()
            .and_then(|r| r.usenet.as_ref())
            .is_some_and(|u| u.delivered == 1)
    })
    .await;

    let response = h
        .execute(&format!("mutation{{cancelSpeedTest(id:{id})}}"))
        .await;
    assert_no_errors(&response);
    assert_eq!(response_data(&response)["cancelSpeedTest"], true);
    let done = finished(&h, id).await;
    nntp.release();

    assert_eq!(done["status"], "CANCELLED", "{done}");
    assert_eq!(done["result"]["usenet"]["delivered"], 1);
    assert!(done["result"]["bytes"].as_f64().unwrap() > 20_000.0);
    assert!(!h.handle.is_globally_paused());
    let response = h
        .execute(&format!("mutation{{cancelSpeedTest(id:{id})}}"))
        .await;
    assert_eq!(response_data(&response)["cancelSpeedTest"], false);
}

#[tokio::test]
async fn a_downed_rung_is_absent_from_every_connection_path() {
    let h = harness().await;
    let response = h.execute(r#"mutation{saveProxyProfile(input:{name:"Gateway",kind:SOCKS5,enabled:false,host:"127.0.0.1",port:1080}){id}}"#).await;
    assert_no_errors(&response);
    let proxy = response_data(&response)["saveProxyProfile"]["id"]
        .as_u64()
        .unwrap();
    let nntp = NntpFixture::start(
        vec![FixtureArticle::patterned("one@fixture", 10_000)],
        None,
        None,
    )
    .await;
    let http = HttpFixture::start(nzb(&[("one@fixture", 10_000)]), 0, None).await;
    let server = add_server(&h, &nntp).await;

    let started = start(
        &h,
        &format!(
            r#"{{kind:SERVER,id:{server},route:{{legs:[{{egressId:0,weight:100,path:{{ladder:{{rungs:[{{proxy:{proxy}}}],directFallback:true}}}}}}]}},overrides:{{downRungs:[{{leg:0,rung:0}}]}},usenet:{{nzbUrl:"http://{}/test.nzb"}}}}"#,
            http.addr
        ),
    )
    .await;
    let done = finished(&h, started["id"].as_u64().unwrap()).await;

    assert_eq!(done["status"], "COMPLETED", "{done}");
    assert_eq!(done["tested"]["overrides"]["downRungs"][0]["rung"], 0);
    assert_eq!(done["tested"]["legs"][0]["path"]["kind"], "LADDER");
    let connections = done["result"]["connections"].as_array().unwrap();
    assert!(!connections.is_empty());
    for connection in connections {
        assert_eq!(
            connection["path"]["proxyIds"],
            serde_json::json!([]),
            "{connection}"
        );
        assert_ne!(connection["path"]["rung"], 0, "{connection}");
    }
    assert!(
        done["tested"]["names"]
            .as_array()
            .unwrap()
            .iter()
            .any(|n| n["kind"] == "PROXY" && n["name"] == "Gateway")
    );
}

// Each GET of a provider of known size holds a 16 MiB slice of the quota
// first, so a run ends once a little past one slice is used.
const UPLOAD_RUN_QUOTA: u64 = 16 * 1024 * 1024 + 300_000;

// Start a bandwidth run of `bandwidth`, an input naming its provider, on an
// HTTPS fixture that serves `/blob`, and return the finished run's upload.
async fn upload_run(
    h: &TestHarness,
    bandwidth: impl FnOnce(&HttpFixture) -> String,
    shape: &str,
) -> (serde_json::Value, serde_json::Value, HttpFixture) {
    let (acceptor, cert_der, _) = loopback_tls();
    let http = HttpFixture::start(String::new(), 200_000, Some(acceptor.clone())).await;
    let list = HttpFixture::serve(
        vec![("/servers.php", librespeed_list(&[("1", http.addr, None)]))],
        0,
        Some(acceptor),
    )
    .await;
    let service = SpeedTestService::for_handle(&h.handle, h.config.clone(), h.db.clone(), true);
    service.trust_roots_for_tests(vec![cert_der]);
    service.server_list_url_for_tests(
        format!("https://127.0.0.1:{}/servers.php", list.addr.port())
            .parse()
            .unwrap(),
    );
    service.measure_until_stopped_for_tests();
    egress_quota(h, UPLOAD_RUN_QUOTA);

    let response = h
        .execute(&format!(
            r#"mutation{{startSpeedTest(input:{{kind:RSS,id:1,route:{DIRECT},bandwidth:{}}}){{id request{{bandwidth{{providerId server customUrl uploadMib}}}}}}}}"#,
            bandwidth(&http)
        ))
        .await;
    assert_no_errors(&response);
    let started = response_data(&response)["startSpeedTest"].clone();
    let id = started["id"].as_u64().unwrap();
    wait_until(h, id, |run| run.status != SpeedTestStatus::Running).await;
    let response = h
        .execute(&format!("{{speedTestRun(id:{id}){{{shape}}}}}"))
        .await;
    assert_no_errors(&response);
    (
        started,
        response_data(&response)["speedTestRun"].clone(),
        http,
    )
}

#[tokio::test]
async fn a_bandwidth_run_posts_to_its_provider_and_reports_the_upload() {
    let h = harness().await;
    let (started, done, http) = upload_run(
        &h,
        |_| r#"{providerId:"librespeed",server:"1",uploadMib:1}"#.into(),
        "status result{upload{http{outcome provider url bytes elapsedMs bps failure{code}} peers{outcome}}}",
    )
    .await;

    assert_eq!(
        started["request"]["bandwidth"],
        serde_json::json!({"providerId": "librespeed", "server": "1", "customUrl": null, "uploadMib": 1})
    );
    assert_eq!(done["status"], "COMPLETED", "{done}");
    let posted = &done["result"]["upload"]["http"];
    assert_eq!(posted["outcome"], "MEASURED", "{done}");
    assert_eq!(posted["provider"], serde_json::Value::Null);
    assert_eq!(
        posted["url"],
        format!("https://127.0.0.1:{}/upload", http.addr.port())
    );
    assert_eq!(posted["bytes"], 1_048_576.0);
    assert!(posted["bps"].as_f64().unwrap() > 0.0, "{done}");
    assert_eq!(posted["failure"], serde_json::Value::Null);
    assert_eq!(done["result"]["upload"]["peers"], serde_json::Value::Null);
    assert_eq!(*http.uploaded().borrow(), 1_048_576);
}

#[tokio::test]
async fn a_provider_without_an_upload_path_reports_it_has_none() {
    let h = harness().await;
    let (_, done, http) = upload_run(
        &h,
        |http| {
            format!(
                r#"{{customUrl:"https://127.0.0.1:{}/blob"}}"#,
                http.addr.port()
            )
        },
        "status result{upload{http{outcome provider url bytes}}}",
    )
    .await;

    assert_eq!(done["status"], "COMPLETED", "{done}");
    assert_eq!(
        done["result"]["upload"]["http"],
        serde_json::json!({"outcome": "UNAVAILABLE", "provider": "127.0.0.1", "url": null, "bytes": 0.0})
    );
    assert_eq!(*http.uploaded().borrow(), 0);
}

#[tokio::test]
async fn an_upload_must_send_at_least_one_mib() {
    let h = harness().await;
    let response = h
        .execute(&format!(
            r#"mutation{{startSpeedTest(input:{{kind:RSS,id:1,route:{DIRECT},bandwidth:{{customUrl:"https://127.0.0.1:1/blob",uploadMib:0}}}}){{id}}}}"#
        ))
        .await;
    let (message, _) = refusal(&response);
    assert_eq!(message, "an upload sends 1 to 134217728 bytes");
}

// A torrent route's Test via runs the test torrent over its path and
// reports each rung.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_via_a_torrent_route_reports_the_test_torrent_rungs() {
    use weaver_server_core::speed_test::torrent_fixture::{Answer, TorrentFixture};

    let h = harness().await;
    let fixture = TorrentFixture::start(true).await;
    fixture.answer(Answer {
        peers: vec![fixture.seeder()],
        seeders: 1,
        leechers: 0,
        failure: None,
        connect_in: true,
    });
    let request = crate::common::local_request(format!(
        "mutation{{testVia(route:{DIRECT},torrent:true){{success p2p{{rungs{{step outcome message}} mappedPort}}}}}}"
    ))
    .data(fixture.source.clone());
    let response = h.schema.execute(request).await;
    assert_no_errors(&response);
    let tests = response_data(&response)["testVia"].clone();

    assert_eq!(tests.as_array().unwrap().len(), 1, "{tests}");
    assert_eq!(tests[0]["success"], true, "{tests}");
    let p2p = &tests[0]["p2p"];
    let steps: Vec<_> = p2p["rungs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|rung| (rung["step"].clone(), rung["outcome"].clone()))
        .collect();
    assert_eq!(
        steps,
        ["TORRENT", "ANNOUNCE", "HANDSHAKE", "PIECE", "INBOUND"]
            .map(|step| (serde_json::json!(step), serde_json::json!("PASSED")))
            .to_vec(),
        "{p2p}"
    );
    assert_eq!(p2p["mappedPort"], serde_json::Value::Null);
    fixture.stop().await;
}

// A torrent speed test on a torrent route pulls the test torrent from the
// swarm and serves what it held to the peers that ask.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_torrent_run_pulls_and_serves_on_a_torrent_route() {
    use weaver_server_core::speed_test::torrent_fixture::{
        Answer, CONTENT_LEN, PIECE_LEN, TorrentFixture,
    };

    let h = harness().await;
    let fixture = TorrentFixture::start(true).await;
    fixture.answer(Answer {
        peers: vec![fixture.seeder(), fixture.leecher()],
        seeders: 1,
        leechers: 1,
        ..Answer::default()
    });
    let service = SpeedTestService::for_handle(&h.handle, h.config.clone(), h.db.clone(), true);
    service.test_torrent_source_for_tests(fixture.source.clone());
    service.peer_upload_budget_for_tests(u64::from(PIECE_LEN));
    {
        let mut config = h.config.write().await;
        config.torrent.enabled = true;
        // Both peers listen on 127.0.0.1. With one connection per address, a
        // pull that dials the leecher first holds the seeder back until that
        // connection closes, which the idle leecher leaves to the peer
        // timeout.
        config.torrent.allow_multiple_connections_per_ip = true;
    }

    let response = h
        .execute(&format!(
            "mutation{{startSpeedTest(input:{{kind:TORRENT_DEFAULT,id:0,route:{DIRECT},torrent:{{maxDurationSeconds:20}}}}){{id kind request{{torrent{{maxDurationSeconds}}}} tested{{legs{{target}}}}}}}}"
        ))
        .await;
    assert_no_errors(&response);
    let started = response_data(&response)["startSpeedTest"].clone();
    assert_eq!(started["kind"], "TORRENT");
    assert_eq!(
        started["request"]["torrent"],
        serde_json::json!({"maxDurationSeconds": 20})
    );
    assert_eq!(started["tested"]["legs"][0]["target"], 1);
    let id = started["id"].as_u64().unwrap();
    wait_until(&h, id, |run| run.status != SpeedTestStatus::Running).await;
    let response = h
        .execute(&format!(
            "{{speedTestRun(id:{id}){{status result{{bytes legs{{bytes}} upload{{http{{outcome}} peers{{outcome bytes}}}}}}}}}}"
        ))
        .await;
    assert_no_errors(&response);
    let done = response_data(&response)["speedTestRun"].clone();

    assert_eq!(done["status"], "COMPLETED", "{done}");
    let result = &done["result"];
    assert_eq!(result["bytes"], CONTENT_LEN as f64, "{done}");
    assert_eq!(result["legs"][0]["bytes"], CONTENT_LEN as f64, "{done}");
    assert_eq!(result["upload"]["http"], serde_json::Value::Null);
    assert_eq!(
        result["upload"]["peers"],
        serde_json::json!({"outcome": "MEASURED", "bytes": f64::from(PIECE_LEN)})
    );
    fixture.stop().await;
}

#[tokio::test]
async fn a_torrent_run_on_a_feed_or_with_torrents_off_is_refused_by_code() {
    let h = harness().await;
    let response = h
        .execute(&format!(
            "mutation{{startSpeedTest(input:{{kind:RSS,id:1,route:{DIRECT},torrent:{{}}}}){{id}}}}"
        ))
        .await;
    assert_eq!(
        refusal(&response).1,
        "SPEED_TEST_TORRENT_NEEDS_TORRENT_ROUTE"
    );
    let response = h
        .execute(&format!(
            "mutation{{startSpeedTest(input:{{kind:TORRENT_DEFAULT,id:0,route:{DIRECT},torrent:{{}}}}){{id}}}}"
        ))
        .await;
    assert_eq!(refusal(&response).1, "SPEED_TEST_TORRENTS_OFF");
}

// A path test of a torrent on a server without torrents is refused as a
// torrent speed test is, before anything is fetched: the source it would
// read is never asked.
#[tokio::test]
async fn a_torrent_path_test_is_refused_on_a_server_without_torrents() {
    use weaver_server_core::speed_test::torrent_fixture::TorrentFixture;
    let h = harness().await;
    let fixture = TorrentFixture::start(true).await;
    let request = crate::common::local_request(format!(
        "mutation{{testVia(route:{DIRECT},torrent:true){{success}}}}"
    ))
    .data(fixture.source.clone())
    .data(weaver_server_core::torrents::TorrentAvailability::UNAVAILABLE);
    let response = h.schema.execute(request).await;
    assert_eq!(refusal(&response).1, "SPEED_TEST_TORRENTS_OFF");
    assert!(fixture.announces().borrow().is_empty());
    fixture.stop().await;
}
