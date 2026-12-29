// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// A torrent that a framed I2P site leads to, from the site to the queue.

use weaver_server_api::WeaverSchema;
use weaver_server_api::auth::CallerIdentity;
use weaver_server_api::proxies::I2pSitePasses;

use super::torrent_graphql::{metainfo, mounted, schema_over, started};
use super::*;
use crate::http::i2p_site::tests::{Bench, bench_over, identity};

const TORRENT: &str = "200 OK\r\nContent-Type: application/x-bittorrent";
const HELD: &str = "{ held: i2pSiteHeld(host: \"tracker.i2p\") { id kind name sizeBytes } }";
// All a site can read of it.
const PAGE: &str = "<!doctype html><meta charset=\"utf-8\">\
    <script>window.parent.postMessage({kind: \"held\"}, \"*\"); history.back()</script>";

fn torrent(name: &str) -> String {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD.decode(metainfo(name, 3000));
    String::from_utf8(bytes.unwrap()).unwrap()
}

async fn bench(schema: &WeaverSchema) -> Bench {
    bench_over(schema.data::<I2pSitePasses>().unwrap().clone()).await
}

async fn ask(
    schema: &WeaverSchema,
    identity: CallerIdentity,
    scope: CallerScope,
    document: &str,
) -> serde_json::Value {
    let request = graphql_turbo::Request::new(document)
        .data(identity)
        .data(scope);
    serde_json::to_value(schema.execute(request).await).unwrap()
}

async fn session(schema: &WeaverSchema, document: &str) -> serde_json::Value {
    let answer = ask(schema, identity(), CallerScope::Control, document).await;
    assert_eq!(answer.get("errors"), None, "{document}\n{answer}");
    answer["data"].clone()
}

async fn held(schema: &WeaverSchema) -> Vec<serde_json::Value> {
    let held = session(schema, HELD).await["held"].clone();
    held.as_array().unwrap().clone()
}

async fn count(schema: &WeaverSchema) -> usize {
    let listed = session(schema, "{ torrents { items { id } } }").await;
    listed["torrents"]["items"].as_array().unwrap().len()
}

fn code(answer: &serde_json::Value) -> &str {
    answer["errors"][0]["extensions"]["code"].as_str().unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_a_site_answers_with_is_added_by_the_session_alone() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = started(dir.path(), &db, None).await;
    let (schema, auth) =
        schema_over(dir.path(), db, torrents.clone(), test_scheduler_handle()).await;
    let bench = bench(&schema).await;

    let shown = bench.get("/get?id=1", TORRENT, &torrent("one.mkv")).await;
    assert_eq!(shown.status, StatusCode::OK);
    assert_eq!(shown.body, PAGE);
    assert_eq!(shown.headers[header::CACHE_CONTROL], "no-store");
    assert!(shown.headers.contains_key(header::CONTENT_SECURITY_POLICY));
    let offered = held(&schema).await;
    let [item] = offered.as_slice() else {
        panic!("{offered:?}")
    };
    assert_eq!(item["kind"], "TORRENT_FILE");
    assert_eq!(item["name"], "one.mkv");
    assert_eq!(item["sizeBytes"], 3000);
    // Held is all it is.
    assert_eq!(count(&schema).await, 0);

    let id = item["id"].as_str().unwrap();
    let add = format!("mutation {{ add: addI2pSiteHeld(id: \"{id}\") {{ accepted status }} }}");
    let drop = format!("mutation {{ drop: dropI2pSiteHeld(id: \"{id}\") }}");
    let other = || CallerIdentity::Jwt([7; 32]);
    let theirs = ask(&schema, other(), CallerScope::Admin, HELD).await;
    assert_eq!(theirs["data"]["held"], serde_json::json!([]));
    for document in [&add, &drop] {
        let refused = ask(&schema, other(), CallerScope::Admin, document).await;
        assert_eq!(code(&refused), "NOT_FOUND", "{document}");
    }
    for document in [HELD, &add, &drop] {
        let key = CallerIdentity::ApiKey([1; 32]);
        let refused = ask(&schema, key, CallerScope::Admin, document).await;
        assert_eq!(code(&refused), "FORBIDDEN", "{document}");
        let refused = ask(&schema, identity(), CallerScope::Read, document).await;
        assert_eq!(code(&refused), "FORBIDDEN", "{document}");
        // With no session at all, the pass being no help.
        let body = serde_json::json!({ "query": document }).to_string();
        let request = Request::post("/graphql")
            .header(header::CONTENT_TYPE, "application/json")
            .header(
                header::REFERER,
                format!("http://weaver.lan{}/", bench.root()),
            )
            .body(Body::from(body))
            .unwrap();
        let app = mounted(schema.clone(), auth.clone());
        let status = app.oneshot(request).await.unwrap().status();
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{document}");
    }
    assert_eq!(count(&schema).await, 0);

    let added = session(&schema, &add).await["add"].clone();
    assert_eq!(
        added,
        serde_json::json!({"accepted": true, "status": "ACCEPTED"})
    );
    assert_eq!(count(&schema).await, 1);
    assert_eq!(held(&schema).await.len(), 0);
    let again = ask(&schema, identity(), CallerScope::Control, &add).await;
    assert_eq!(code(&again), "NOT_FOUND");

    // One that is there already is answered as `submitTorrent` answers it.
    bench.get("/get?id=1", TORRENT, &torrent("one.mkv")).await;
    let offered = held(&schema).await;
    let id = offered[0]["id"].as_str().unwrap();
    let add = format!("mutation {{ add: addI2pSiteHeld(id: \"{id}\") {{ accepted status }} }}");
    let added = session(&schema, &add).await["add"].clone();
    assert_eq!(
        added,
        serde_json::json!({"accepted": false, "status": "DUPLICATE"})
    );
    assert_eq!((count(&schema).await, held(&schema).await.len()), (1, 0));

    // One added in a category is in it, for whatever reads the category.
    bench.get("/get?id=2", TORRENT, &torrent("two.mkv")).await;
    let offered = held(&schema).await;
    let id = offered[0]["id"].as_str().unwrap();
    let add = format!(
        "mutation {{ add: addI2pSiteHeld(id: \"{id}\", category: \"films\") {{ torrent {{ name category }} }} }}"
    );
    let added = session(&schema, &add).await["add"].clone();
    assert_eq!(
        added["torrent"],
        serde_json::json!({"name": "two.mkv", "category": "films"})
    );
    torrents.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_link_leads_to_is_held_only_where_it_is_a_torrent() {
    let dir = tempfile::tempdir().unwrap();
    let db = Database::open_in_memory().unwrap();
    let torrents = started(dir.path(), &db, None).await;
    let (schema, _) = schema_over(dir.path(), db, torrents.clone(), test_scheduler_handle()).await;
    let bench = bench(&schema).await;

    let bytes = "200 OK\r\nContent-Type: application/octet-stream";
    let shown = bench.get("/a.torrent", bytes, &torrent("two.mkv")).await;
    assert_eq!(shown.body, PAGE);
    assert_eq!(held(&schema).await[0]["name"], "two.mkv");

    // What is none is shown as it is, its first bytes with the rest.
    let shown = bench.get("/b.torrent", bytes, "data").await;
    assert_eq!((shown.status, &*shown.body), (StatusCode::OK, "data"));
    let page = "200 OK\r\nContent-Type: text/html";
    let shown = bench.get("/b.torrent", page, "<a href=\"/in\">").await;
    assert_eq!(shown.body, format!("<a href=\"{}/in\">", bench.root()));
    // Nor is one passed on under another status that has one.
    let made = "201 Created\r\nContent-Type: application/x-bittorrent";
    let shown = bench.get("/made", made, &torrent("made.mkv")).await;
    assert_eq!(shown.body, PAGE);
    let offered = held(&schema).await;
    let id = offered[1]["id"].as_str().unwrap();
    assert_eq!(offered[1]["name"], "made.mkv");
    let drop = format!("mutation {{ dropI2pSiteHeld(id: \"{id}\") }}");
    session(&schema, &drop).await;
    let gone = "404 Not Found\r\nContent-Type: application/x-bittorrent";
    let shown = bench.get("/c", gone, "d1:a1:be").await;
    assert_eq!(shown.status, StatusCode::NOT_FOUND);
    // And one that cannot be read, or a link to none, is refused.
    let shown = bench.get("/c", TORRENT, "d1:a1:be").await;
    assert_eq!(shown.status, StatusCode::BAD_GATEWAY);
    for link in ["", "?", "?magnet%3A%3Fdn%3Da", "/magnet:"] {
        let shown = bench.own(&format!("/.weaver-add{link}")).await;
        assert_eq!(shown.status, StatusCode::BAD_GATEWAY, "{link}");
        assert_eq!(shown.headers[header::CACHE_CONTROL], "no-store");
    }
    assert_eq!(held(&schema).await.len(), 1);

    let hash = "0123456789abcdef0123456789abcdef01234567";
    let link =
        format!("magnet:?xt=urn:btih:{hash}&amp;dn=three%20.mkv&amp;xl=5&amp;tr=http://t.i2p/a");
    let shown = bench
        .get("/", page, &format!("<a href=\"{link}\">m</a>"))
        .await;
    let to = shown.body.split('"').nth(1).unwrap();
    let to = to.strip_prefix(&bench.root()).unwrap();
    let shown = bench.own(to).await;
    assert_eq!((shown.status, &*shown.body), (StatusCode::OK, PAGE));
    let item = held(&schema).await.pop().unwrap();
    assert_eq!(item["kind"], "MAGNET");
    assert_eq!(item["name"], "three .mkv");
    assert_eq!(item["sizeBytes"], 5);
    let id = item["id"].as_str().unwrap();
    session(
        &schema,
        &format!("mutation {{ dropI2pSiteHeld(id: \"{id}\") }}"),
    )
    .await;
    let left = held(&schema).await;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0]["name"], "two.mkv");
    assert_eq!(count(&schema).await, 0);
    torrents.stop().await;
}
