// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The sources searched for cross-seeds, as the API sets them up.

use serde_json::json;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::proxies::{
    Consumer, ProxiesPersistenceQueries, ProxyRuntime, RoutingPolicy,
};
use weaver_server_core::settings::service::SettingsServiceQueries;
use weaver_server_core::torrents::search_sources::{
    CrossSeedSearchSources, SearchFault, SourceSecret,
};

use crate::common::{InBuild, TestHarness, assert_has_errors, assert_no_errors, response_data};

fn extension(response: &graphql_turbo::Response, name: &str) -> Option<String> {
    match response.errors.first()?.extensions().get(name)? {
        graphql_turbo::Value::String(said) => Some(said.clone()),
        graphql_turbo::Value::Enum(said) => Some(said.to_string()),
        _ => None,
    }
}

const KEY: &str = "s0urcesecret";
const URL: &str = "https://files.test/api?t=x&q={query}&k={key}";
const FIELDS: &str = "id name enabled method url headers { name value } body hasSecret \
                      snoozedUntil lastSweepAt lastFault { status httpStatus at }";

fn add(input: &str) -> String {
    format!(
        r#"mutation {{ addCrossSeedSearchSource(input: {{ name: " A source ", enabled: true,
           {input} }}) {{ {FIELDS} }} }}"#
    )
}

fn add_url(url: &str) -> String {
    add(&format!(r#"url: "{url}", secret: "{KEY}""#))
}

fn update(input: &str) -> String {
    format!(
        r#"mutation {{ updateCrossSeedSearchSource(id: 1, input: {{ name: "Other",
           enabled: false, {input} }}) {{ {FIELDS} }} }}"#
    )
}

fn update_url() -> String {
    update(&format!(r#"url: "{URL}""#))
}

// A source is added, listed, edited and removed; its secret goes in and
// never comes out, an edit that gives none keeps it, and a null takes it
// away.
#[tokio::test]
async fn a_source_is_set_up_and_its_secret_is_not_shown() {
    let h = TestHarness::new().await;
    let made = h.execute(&add_url(URL)).await;
    assert_no_errors(&made);
    let mut shown = json!({
        "id": 1, "name": "A source", "enabled": true, "method": "GET", "url": URL,
        "headers": [], "body": null, "hasSecret": true,
        "snoozedUntil": null, "lastSweepAt": null, "lastFault": null,
    });
    assert_eq!(response_data(&made)["addCrossSeedSearchSource"], shown);
    let secret = || h.db.cross_seed_search_source(1).unwrap().unwrap().secret;
    assert_eq!(secret(), SourceSecret::Open(KEY.to_owned()));

    let edited = h.execute(&update_url()).await;
    assert_no_errors(&edited);
    shown["name"] = json!("Other");
    shown["enabled"] = json!(false);
    assert_eq!(response_data(&edited)["updateCrossSeedSearchSource"], shown);
    assert_eq!(secret(), SourceSecret::Open(KEY.to_owned()));
    // A request that holds it is not left without it.
    let clear = |url: &str| update(&format!(r#"url: "{url}", secret: null"#));
    let refused = h.execute(&clear(URL)).await;
    assert_eq!(
        extension(&refused, "reason").as_deref(),
        Some("SECRET_MISSING")
    );
    assert_eq!(secret(), SourceSecret::Open(KEY.to_owned()));
    let cleared = h.execute(&clear("https://files.test/{query}")).await;
    assert_no_errors(&cleared);
    assert_eq!(secret(), SourceSecret::None);

    // A pass begun and a snooze over are told apart from none.
    let asked = h.db.cross_seed_search_source(1).unwrap().unwrap().asked();
    h.db.begin_cross_seed_sweep(asked, 1_700_000_000).unwrap();
    h.db.snooze_cross_seed_search_source(asked, 1_700_000_000)
        .unwrap();
    let listed = h
        .execute(&format!("{{ crossSeedSearchSources {{ {FIELDS} }} }}"))
        .await;
    assert_no_errors(&listed);
    let listed = &response_data(&listed)["crossSeedSearchSources"];
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["hasSecret"], false);
    assert_eq!(listed[0]["snoozedUntil"], json!(null));
    assert!(listed[0]["lastSweepAt"].is_string());

    let remove = "mutation { deleteCrossSeedSearchSource(id: 1) }";
    assert_no_errors(&h.execute(remove).await);
    assert!(h.db.cross_seed_search_sources().unwrap().is_empty());
    for gone in [
        remove,
        &update_url(),
        "mutation { testCrossSeedSearchSource(id: 1) { status } }",
    ] {
        let refused = h.execute(gone).await;
        assert_eq!(
            extension(&refused, "code").as_deref(),
            Some("NOT_FOUND"),
            "{gone}"
        );
    }
    let gone = h.execute("{ crossSeedSearchSource(id: 1) { id } }").await;
    assert_no_errors(&gone);
    assert_eq!(response_data(&gone)["crossSeedSearchSource"], json!(null));
}

// A request is shown as it was written: its method, its headers in their
// order, and its body with the braces that are no placeholder's.
#[tokio::test]
async fn a_request_is_kept_as_written() {
    let h = TestHarness::new().await;
    let post = r#"method: POST, url: "https://files.test/find", secret: "s0urcesecret",
        headers: [{ name: "X-Key", value: "Bearer {key}" },
                  { name: "Content-Type", value: "application/json" }],
        body: "{\"q\":\"{query}\",\"in\":{\"size\":{n}}}""#;
    let made = h.execute(&add(post)).await;
    assert_no_errors(&made);
    let headers = json!([
        { "name": "X-Key", "value": "Bearer {key}" },
        { "name": "Content-Type", "value": "application/json" },
    ]);
    let body = r#"{"q":"{query}","in":{"size":{n}}}"#;
    for query in [
        format!("{{ crossSeedSearchSource(id: 1) {{ {FIELDS} }} }}"),
        format!("{{ crossSeedSearchSource: crossSeedSearchSources {{ {FIELDS} }} }}"),
    ] {
        let read = h.execute(&query).await;
        assert_no_errors(&read);
        let read = &response_data(&read)["crossSeedSearchSource"];
        let read = if read.is_array() { &read[0] } else { read };
        assert_eq!(read["method"], "POST");
        assert_eq!(read["headers"], headers);
        assert_eq!(read["body"], body);
    }
    // An edit gives all of them anew.
    let edited = h.execute(&update_url()).await;
    assert_no_errors(&edited);
    let edited = &response_data(&edited)["updateCrossSeedSearchSource"];
    assert_eq!(edited["method"], "GET");
    assert_eq!(
        (&edited["headers"], &edited["body"]),
        (&json!([]), &json!(null))
    );
}

// What is refused says why by a code, without a word of the request, which
// may hold the secret.
#[tokio::test]
async fn a_refused_source_says_why_and_repeats_nothing_of_it() {
    let h = TestHarness::new().await;
    let url = |url: &str| format!(r#"url: "{url}", secret: "{KEY}""#);
    let headers = |headers: &str| format!("{}, headers: [{headers}]", url(URL));
    let header =
        |name: &str, value: &str| headers(&format!(r#"{{ name: "{name}", value: "{value}" }}"#));
    let json_type = r#"{ name: "Content-Type", value: "application/json" }"#;
    let body = |method: &str, headers: &str, body: &str| {
        format!(
            r#"{}, method: {method}, headers: [{headers}], body: "{body}""#,
            url(URL)
        )
    };
    let many = r#"{ name: "X-A", value: "s0urcesecret" }"#.repeat(17);
    let long = format!("s0urcesecret{}", "a".repeat(8 * 1024));
    for (input, reason) in [
        (url("ftp://files.test/s0urcesecret/{query}"), "URL_INVALID"),
        (url("s0urcesecret"), "URL_INVALID"),
        (url(""), "URL_INVALID"),
        (url("https://{key}.files.test/{query}"), "URL_INVALID"),
        (
            url("https://me:s0urcesecret@files.test/{query}"),
            "URL_HAS_CREDENTIALS",
        ),
        (
            url("https://files.test/{query}#s0urcesecret"),
            "URL_HAS_FRAGMENT",
        ),
        (
            url("https://files.test/{query}/{s0urcesecret}"),
            "PLACEHOLDER_UNKNOWN",
        ),
        (url("https://files.test/?k=s0urcesecret"), "QUERY_MISSING"),
        (headers(&many), "TOO_MANY_HEADERS"),
        (header("s0urcesecret:", "a"), "HEADER_NAME_INVALID"),
        (header("Host", "s0urcesecret"), "HEADER_NAME_REFUSED"),
        (
            headers(r#"{ name: "X-A", value: "a" }, { name: "x-a", value: "s0urcesecret" }"#),
            "HEADER_REPEATED",
        ),
        (
            header("X-A", r"s0urcesecret\r\nX-B: b"),
            "HEADER_VALUE_INVALID",
        ),
        (header("X-A", "{s0urcesecret}"), "PLACEHOLDER_UNKNOWN"),
        (body("GET", json_type, "s0urcesecret"), "BODY_WITHOUT_POST"),
        (body("POST", json_type, &long), "BODY_TOO_LONG"),
        (body("POST", "", "s0urcesecret"), "CONTENT_TYPE_MISSING"),
        (format!(r#"url: "{URL}""#), "SECRET_MISSING"),
        (
            format!(r#"url: "{URL}", secret: "s0urcesecret\nb""#),
            "SECRET_INVALID",
        ),
        (
            format!(r#"url: "{URL}", secret: "{}""#, KEY.repeat(200)),
            "SECRET_INVALID",
        ),
    ] {
        let refused = h.execute(&add(&input)).await;
        assert_eq!(
            extension(&refused, "code").as_deref(),
            Some("INVALID_INPUT"),
            "{reason}: {refused:?}"
        );
        assert_eq!(extension(&refused, "reason").as_deref(), Some(reason));
        let said = serde_json::to_string(&refused).unwrap();
        assert!(
            !said.contains(KEY) && !said.contains("files.test"),
            "{said}"
        );
    }
    let nameless = format!(
        r#"mutation {{ addCrossSeedSearchSource(input: {{ name: " ", enabled: true, url: "{URL}" }})
           {{ id }} }}"#
    );
    let refused = h.execute(&nameless).await;
    assert_eq!(
        extension(&refused, "reason").as_deref(),
        Some("NAME_INVALID")
    );
    assert!(h.db.cross_seed_search_sources().unwrap().is_empty());
}

// A key that may only control downloads sets up and reads none of it.
#[tokio::test]
async fn the_search_sources_are_an_administrators() {
    let h = TestHarness::new().await;
    assert_no_errors(&h.execute(&add_url(URL)).await);
    for query in [
        "{ crossSeedSearchSources { id } }".to_owned(),
        "{ crossSeedSearchSource(id: 1) { id } }".to_owned(),
        add_url("https://other.test/{query}"),
        update_url(),
        "mutation { testCrossSeedSearchSource(id: 1) { status } }".to_owned(),
        "mutation { deleteCrossSeedSearchSource(id: 1) }".to_owned(),
    ] {
        assert_has_errors(&h.execute_as(&query, CallerScope::Control).await);
    }
    let kept = h.db.cross_seed_search_sources().unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].name, "A source");
}

// Until its route is saved a source is asked nothing, and a test says so;
// one that asked to be left alone is not asked either.
#[tokio::test]
async fn a_test_says_what_is_in_the_way() {
    let h = TestHarness::new().await;
    assert_no_errors(&h.execute(&add_url(URL)).await);
    let test = "mutation { testCrossSeedSearchSource(id: 1) \
                { status items httpStatus snoozedUntil } }";
    let said = h.execute(test).await;
    assert_no_errors(&said);
    assert_eq!(
        response_data(&said)["testCrossSeedSearchSource"],
        json!({
            "status": "NO_ROUTE", "items": null, "httpStatus": null, "snoozedUntil": null,
        })
    );
    let asked = h.db.cross_seed_search_source(1).unwrap().unwrap().asked();
    h.db.snooze_cross_seed_search_source(asked, 4_000_000_000)
        .unwrap();
    let said = h.execute(test).await;
    assert_no_errors(&said);
    let said = &response_data(&said)["testCrossSeedSearchSource"];
    assert_eq!(said["status"], "SNOOZED");
    assert!(said["snoozedUntil"].is_string());
}

// The last time a source gave no answer is shown by what it was and when,
// until it is asked another way.
#[tokio::test]
async fn a_source_shows_its_last_fault() {
    let h = TestHarness::new().await;
    assert_no_errors(&h.execute(&add_url(URL)).await);
    let asked = h.db.cross_seed_search_source(1).unwrap().unwrap().asked();
    let read = async || {
        let read = h
            .execute("{ crossSeedSearchSource(id: 1) { lastFault { status httpStatus at } } }")
            .await;
        assert_no_errors(&read);
        response_data(&read)["crossSeedSearchSource"]["lastFault"].clone()
    };
    for (fault, status, http) in [
        (SearchFault::Status(Some(502)), "HTTP_ERROR", json!(502)),
        (SearchFault::Unread, "UNREAD", json!(null)),
    ] {
        h.db.note_cross_seed_search_fault(asked, fault, 1_700_000_000)
            .unwrap();
        assert_eq!(
            read().await,
            json!({
                "status": status, "httpStatus": http, "at": "2023-11-14T22:13:20Z",
            })
        );
    }
    let other = update(r#"url: "https://other.test/{query}""#);
    assert_no_errors(&h.execute(&other).await);
    assert_eq!(read().await, json!(null));
}

// The route the sources are searched on is not saved, open, or closed.
#[tokio::test]
async fn the_settings_say_whether_the_search_route_is_open() {
    let h = TestHarness::new().await;
    let runtime = ProxyRuntime::new(h.db.clone(), tokio::runtime::Handle::current()).unwrap();
    h.handle.set_proxy_runtime(runtime.clone());
    let read = async || {
        runtime.reload().await.unwrap();
        let read = h
            .execute("{ settings { torrent { crossSeedSearchRoute } } }")
            .await;
        assert_no_errors(&read);
        response_data(&read)["settings"]["torrent"]["crossSeedSearchRoute"].clone()
    };
    assert_eq!(read().await, "NOT_SAVED");
    let mut closed = RoutingPolicy::default();
    h.db.save_proxy_routing_policy(Consumer::CrossSeedSearch, &closed)
        .unwrap();
    assert_eq!(read().await, "OPEN");
    closed.allow_direct = false;
    h.db.save_proxy_routing_policy(Consumer::CrossSeedSearch, &closed)
        .unwrap();
    assert_eq!(read().await, "DOWN");
}

#[tokio::test]
async fn searching_is_off_until_it_is_switched_on() {
    let h = TestHarness::new().await;
    let read = "{ settings { torrent { crossSeedSearch } } }";
    let shown = h.execute(read).await;
    assert_no_errors(&shown);
    assert_eq!(
        response_data(&shown)["settings"]["torrent"]["crossSeedSearch"],
        false
    );
    let saved = h
        .execute(
            "mutation { updateSettings(input: { torrent: { crossSeedSearch: true } }) \
             { torrent { crossSeedSearch } } }",
        )
        .await;
    assert_no_errors(&saved);
    assert_eq!(
        response_data(&saved)["updateSettings"]["torrent"]["crossSeedSearch"],
        true
    );
    assert!(h.db.load_config().unwrap().torrent.cross_seed_search);
    assert!(h.config.read().await.torrent.cross_seed_search);
}

#[tokio::test]
async fn a_full_check_is_off_until_it_is_switched_on() {
    let h = TestHarness::new().await;
    let read = "{ settings { torrent { crossSeedFullCheck } } }";
    let shown = h.execute(read).await;
    assert_no_errors(&shown);
    assert_eq!(
        response_data(&shown)["settings"]["torrent"]["crossSeedFullCheck"],
        false
    );
    let saved = h
        .execute(
            "mutation { updateSettings(input: { torrent: { crossSeedFullCheck: true } }) \
             { torrent { crossSeedFullCheck } } }",
        )
        .await;
    assert_no_errors(&saved);
    assert_eq!(
        response_data(&saved)["updateSettings"]["torrent"]["crossSeedFullCheck"],
        true
    );
    assert!(h.db.load_config().unwrap().torrent.cross_seed_full_check);
    assert!(h.config.read().await.torrent.cross_seed_full_check);
}

#[tokio::test]
async fn cross_seeds_of_usenet_jobs_are_off_until_switched_on() {
    let h = TestHarness::new().await;
    let read = "{ settings { torrent { crossSeedUsenetJobs } } }";
    let shown = h.execute(read).await;
    assert_no_errors(&shown);
    assert_eq!(
        response_data(&shown)["settings"]["torrent"]["crossSeedUsenetJobs"],
        false
    );
    let saved = h
        .execute(
            "mutation { updateSettings(input: { torrent: { crossSeedUsenetJobs: true } }) \
             { torrent { crossSeedUsenetJobs } } }",
        )
        .await;
    assert_no_errors(&saved);
    assert_eq!(
        response_data(&saved)["updateSettings"]["torrent"]["crossSeedUsenetJobs"],
        true
    );
    assert!(h.db.load_config().unwrap().torrent.cross_seed_usenet_jobs);
    assert!(h.config.read().await.torrent.cross_seed_usenet_jobs);
}

const LIMITS: &str = "crossSeedPartialMaxMissingPercent crossSeedPartialMaxMissingBytes";

// What a partial match may lack is what it was until it is set, is kept, and
// is refused past its bounds, changing nothing.
#[tokio::test]
async fn the_limits_of_a_partial_match_are_kept_within_bounds() {
    let h = TestHarness::new().await;
    let save = |input: &str| {
        format!(
            "mutation {{ updateSettings(input: {{ torrent: {{ {input} }} }}) \
             {{ torrent {{ {LIMITS} }} }} }}"
        )
    };
    let shown = h
        .execute(&format!("{{ settings {{ torrent {{ {LIMITS} }} }} }}"))
        .await;
    assert_no_errors(&shown);
    let limits = |percent: u32, bytes: u32| {
        json!({
            "crossSeedPartialMaxMissingPercent": percent,
            "crossSeedPartialMaxMissingBytes": bytes,
        })
    };
    assert_eq!(
        response_data(&shown)["settings"]["torrent"],
        limits(2, 50 << 20)
    );
    for (percent, bytes) in [(0, 0), (10, 1 << 30), (4, 700)] {
        let saved = h
            .execute(&save(&format!(
                "crossSeedPartialMaxMissingPercent: {percent}, \
                 crossSeedPartialMaxMissingBytes: {bytes}"
            )))
            .await;
        assert_no_errors(&saved);
        assert_eq!(
            response_data(&saved)["updateSettings"]["torrent"],
            limits(percent, bytes)
        );
    }
    for over in [
        "crossSeedPartialMaxMissingPercent: 11",
        "crossSeedPartialMaxMissingBytes: 1073741825",
    ] {
        let refused = h.execute(&save(over)).await;
        assert_eq!(
            extension(&refused, "code").as_deref(),
            Some("INVALID_INPUT"),
            "{over}"
        );
    }
    let kept = h.db.load_config().unwrap().torrent;
    assert_eq!(kept.cross_seed_partial_max_missing_percent, 4);
    assert_eq!(kept.cross_seed_partial_max_missing_bytes, 700);
}

#[tokio::test]
async fn a_dry_run_is_off_until_it_is_switched_on() {
    let h = TestHarness::new().await;
    let read = "{ settings { torrent { crossSeedDryRun } } }";
    let shown = h.execute(read).await;
    assert_no_errors(&shown);
    assert_eq!(
        response_data(&shown)["settings"]["torrent"]["crossSeedDryRun"],
        false
    );
    let saved = h
        .execute(
            "mutation { updateSettings(input: { torrent: { crossSeedDryRun: true } }) \
             { torrent { crossSeedDryRun } } }",
        )
        .await;
    assert_no_errors(&saved);
    assert_eq!(
        response_data(&saved)["updateSettings"]["torrent"]["crossSeedDryRun"],
        true
    );
    assert!(h.db.load_config().unwrap().torrent.cross_seed_dry_run);
    assert!(h.config.read().await.torrent.cross_seed_dry_run);
}

fn exclude(category_ids: &str, tags: &str) -> String {
    format!(
        "mutation {{ setCrossSeedExclusions(input: {{ categoryIds: [{category_ids}], \
         tags: [{tags}] }}) {{ categoryIds tags }} }}"
    )
}

// What is left out is set whole by a key that may change settings, and read
// by any. What names nothing here is refused with its reason.
#[tokio::test]
async fn what_is_left_out_is_set_and_shown() {
    let h = TestHarness::new().await;
    let made = h
        .execute(r#"mutation { addCategory(input: { name: "Images" }) { id } }"#)
        .await;
    assert_no_errors(&made);
    let id = response_data(&made)["addCategory"]["id"].to_string();
    assert_no_errors(
        &h.execute(r#"mutation { createTags(tags: ["keep", "other"]) { name } }"#)
            .await,
    );
    let read = "{ crossSeedExclusions { categoryIds tags } }";
    let shown = async || {
        let shown = h.execute_as(read, CallerScope::Read).await;
        assert_no_errors(&shown);
        response_data(&shown)["crossSeedExclusions"].clone()
    };
    assert_eq!(shown().await, json!({ "categoryIds": [], "tags": [] }));
    let both = exclude(&id, r#"" other ", "keep""#);
    for scope in [CallerScope::Read, CallerScope::Control] {
        assert_has_errors(&h.execute_as(&both, scope).await);
    }
    assert_eq!(shown().await, json!({ "categoryIds": [], "tags": [] }));
    assert_no_errors(&h.execute_as(&both, CallerScope::Admin).await);
    let kept = json!({
        "categoryIds": [id.parse::<u32>().unwrap()],
        "tags": ["keep", "other"],
    });
    assert_eq!(shown().await, kept);
    let many: Vec<_> = (1..=1_001).map(|id| id.to_string()).collect();
    for (refused, reason) in [
        (exclude("99", ""), "CATEGORY_UNKNOWN"),
        (exclude("", r#""gone""#), "TAG_UNKNOWN"),
        (exclude(&many.join(", "), ""), "TOO_MANY_EXCLUSIONS"),
    ] {
        let refused = h.execute(&refused).await;
        assert_eq!(
            extension(&refused, "code").as_deref(),
            Some("INVALID_INPUT")
        );
        assert_eq!(extension(&refused, "reason").as_deref(), Some(reason));
    }
    assert_eq!(shown().await, kept);
    assert_no_errors(&h.execute(&exclude("", "")).await);
    assert_eq!(shown().await, json!({ "categoryIds": [], "tags": [] }));
}

// A search is asked for by a key that may control the queue, and not by one
// that only reads.
#[tokio::test]
async fn a_search_is_asked_for_by_a_key_that_controls() {
    let h = TestHarness::new().await;
    for now in [
        "mutation { searchCrossSeedsNow }",
        "mutation { searchCrossSeedsNow(jobId: 1) }",
    ] {
        assert_has_errors(&h.execute_as(now, CallerScope::Read).await);
        let asked = h.execute_as(now, CallerScope::Control).await;
        assert_no_errors(&asked);
        assert_eq!(response_data(&asked)["searchCrossSeedsNow"], "SEARCH_OFF");
    }
}

// With cross-seeding off, or in a build without it, no source is taken and
// nothing left out; what was stored before of either is still shown.
#[tokio::test]
async fn no_search_is_set_up_unless_cross_seeding_is_on() {
    for (h, why) in [
        (
            TestHarness::new_with_cross_seeding_off().await,
            "CROSS_SEEDING_OFF",
        ),
        (
            TestHarness::new_without_cross_seeding().await,
            "NOT_IN_BUILD",
        ),
    ] {
        let refused = h.execute(&exclude("", "")).await;
        assert_eq!(extension(&refused, "code").as_deref(), Some(why));
        takes_no_source(&h, why).await;
    }
}

// One without search sources takes none either, and still takes what is left
// out of cross-seeding.
#[tokio::test]
async fn a_build_without_search_sources_sets_up_none() {
    let h = without_search_sources().await;
    assert_no_errors(&h.execute(&exclude("", "")).await);
    takes_no_source(&h, "NOT_IN_BUILD").await;
}

async fn without_search_sources() -> TestHarness {
    TestHarness::new_in_build(InBuild {
        search_sources: weaver_server_core::settings::model::SearchSources::LeftOut,
        ..Default::default()
    })
    .await
}

async fn takes_no_source(h: &TestHarness, why: &str) {
    let stored = weaver_server_core::torrents::search_sources::SearchSourceEdit {
        name: "A source".to_owned(),
        enabled: true,
        method: weaver_server_core::torrents::search_sources::SearchMethod::Get,
        url: URL.to_owned(),
        headers: vec![],
        body: None,
        secret: weaver_server_core::torrents::search_sources::SecretEdit::Set(KEY.to_owned()),
        needs_secret: true,
        linked: Vec::new(),
    };
    h.db.add_cross_seed_search_source(stored).unwrap();
    for refused in [
        add_url("https://other.test/{query}"),
        update_url(),
        "mutation { deleteCrossSeedSearchSource(id: 1) }".to_owned(),
        "mutation { testCrossSeedSearchSource(id: 1) { status } }".to_owned(),
    ] {
        let answer = h.execute(&refused).await;
        assert_eq!(
            extension(&answer, "code").as_deref(),
            Some(why),
            "{refused}"
        );
    }
    let shown = h
        .execute(
            "{ crossSeedSearchSources { id name enabled } \
             crossSeedExclusions { categoryIds tags } }",
        )
        .await;
    assert_no_errors(&shown);
    assert_eq!(
        response_data(&shown),
        json!({
            "crossSeedSearchSources": [{ "id": 1, "name": "A source", "enabled": true }],
            "crossSeedExclusions": { "categoryIds": [], "tags": [] },
        })
    );
}

#[tokio::test]
async fn a_search_asked_for_where_there_is_none_says_so() {
    for (h, why) in [
        (
            TestHarness::new_with_cross_seeding_off().await,
            "CROSS_SEEDING_OFF",
        ),
        (
            TestHarness::new_without_cross_seeding().await,
            "NOT_IN_BUILD",
        ),
        (without_search_sources().await, "NOT_IN_BUILD"),
    ] {
        for now in [
            "mutation { searchCrossSeedsNow }",
            "mutation { searchCrossSeedsNow(jobId: 1) }",
        ] {
            let asked = h.execute(now).await;
            assert_no_errors(&asked);
            assert_eq!(response_data(&asked)["searchCrossSeedsNow"], why);
        }
    }
}

// The settings say which parts the build has, to whom may read them.
#[tokio::test]
async fn the_settings_say_which_parts_the_build_has() {
    let read = "{ settings { torrent { crossSeedInBuild searchInBuild rssInBuild } } }";
    let without_feeds = TestHarness::new_in_build(InBuild {
        rss_feeds: weaver_server_core::settings::model::RssFeeds::LeftOut,
        ..Default::default()
    });
    for (h, [cross_seed, search, rss]) in [
        (TestHarness::new().await, [true, true, true]),
        (
            TestHarness::new_with_cross_seeding_off().await,
            [true, true, true],
        ),
        (
            TestHarness::new_without_cross_seeding().await,
            [false, true, true],
        ),
        (without_search_sources().await, [true, false, true]),
        (without_feeds.await, [true, true, false]),
    ] {
        for scope in [CallerScope::Read, CallerScope::Control] {
            assert_has_errors(&h.execute_as(read, scope).await);
        }
        let shown = h.execute_as(read, CallerScope::Admin).await;
        assert_no_errors(&shown);
        assert_eq!(
            response_data(&shown)["settings"]["torrent"],
            json!({
                "crossSeedInBuild": cross_seed, "searchInBuild": search, "rssInBuild": rss,
            })
        );
    }
}

// What an earlier build switched on reads as off, cannot be switched on, and
// is kept as it was stored by a save of anything else.
#[tokio::test]
async fn a_build_without_cross_seeding_switches_none_of_it_on() {
    use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
    use weaver_server_core::settings::queries::SettingsQueries;

    let h = TestHarness::new_without_cross_seeding().await;
    let rows = [
        "torrent.cross_seed_enabled",
        "torrent.cross_seed_search",
        "torrent.cross_seed_usenet_jobs",
    ];
    for row in rows {
        h.db.set_setting(row, "true").unwrap();
    }
    h.config.write().await.torrent = h.db.load_config().unwrap().torrent;
    let off = json!({
        "crossSeedEnabled": false, "crossSeedSearch": false, "crossSeedUsenetJobs": false,
    });
    let read = "{ settings { torrent { crossSeedEnabled crossSeedSearch crossSeedUsenetJobs } } }";
    let shown = async || {
        let shown = h.execute(read).await;
        assert_no_errors(&shown);
        response_data(&shown)["settings"]["torrent"].clone()
    };
    assert_eq!(shown().await, off);

    let save = |input: &str| {
        format!(
            "mutation {{ updateSettings(input: {{ torrent: {{ {input} }} }}) \
             {{ torrent {{ crossSeedFullCheck }} }} }}"
        )
    };
    for on in [
        "crossSeedEnabled: true",
        "crossSeedSearch: true",
        "crossSeedUsenetJobs: true",
    ] {
        let refused = h.execute(&save(on)).await;
        assert_eq!(
            extension(&refused, "code").as_deref(),
            Some("NOT_IN_BUILD"),
            "{on}"
        );
        assert_eq!(shown().await, off, "{on}");
    }
    let saved = h
        .execute(&save(
            "crossSeedFullCheck: true, crossSeedSearch: false, crossSeedUsenetJobs: false",
        ))
        .await;
    assert_no_errors(&saved);
    assert_eq!(
        response_data(&saved)["updateSettings"]["torrent"]["crossSeedFullCheck"],
        true
    );
    for row in rows {
        assert_eq!(h.db.get_setting(row).unwrap().as_deref(), Some("true"));
    }
}

// Off until it is turned on, by a key that administers. While it is off neither
// the search nor the cross-seeds of finished jobs can be turned on, anything
// else can be saved, and one save turns it on with either.
#[tokio::test]
async fn what_goes_by_cross_seeding_is_turned_on_with_it() {
    let h = TestHarness::new_with_cross_seeding_off().await;
    let fields = "crossSeedEnabled crossSeedSearch crossSeedUsenetJobs crossSeedDryRun";
    let save = |input: &str| {
        format!(
            "mutation {{ updateSettings(input: {{ torrent: {{ {input} }} }}) \
             {{ torrent {{ {fields} }} }} }}"
        )
    };
    let shown = async || {
        let shown = h
            .execute(&format!("{{ settings {{ torrent {{ {fields} }} }} }}"))
            .await;
        assert_no_errors(&shown);
        response_data(&shown)["settings"]["torrent"].clone()
    };
    let as_said = |enabled: bool, search: bool, usenet_jobs: bool, dry_run: bool| {
        json!({
            "crossSeedEnabled": enabled, "crossSeedSearch": search,
            "crossSeedUsenetJobs": usenet_jobs, "crossSeedDryRun": dry_run,
        })
    };
    assert_eq!(shown().await, as_said(false, false, false, false));

    for scope in [CallerScope::Read, CallerScope::Control] {
        assert_has_errors(&h.execute_as(&save("crossSeedEnabled: true"), scope).await);
    }
    for on in ["crossSeedSearch: true", "crossSeedUsenetJobs: true"] {
        let refused = h.execute(&save(on)).await;
        assert_eq!(
            extension(&refused, "code").as_deref(),
            Some("CROSS_SEEDING_OFF"),
            "{on}"
        );
    }
    assert_no_errors(&h.execute(&save("crossSeedDryRun: true")).await);
    assert_eq!(shown().await, as_said(false, false, false, true));

    let both = "crossSeedEnabled: true, crossSeedSearch: true";
    assert_no_errors(&h.execute(&save(both)).await);
    assert_eq!(shown().await, as_said(true, true, false, true));
    assert_no_errors(&h.execute(&save("crossSeedUsenetJobs: true")).await);

    // Off, and a save of something else, keep what is stored of both.
    assert_no_errors(&h.execute(&save("crossSeedEnabled: false")).await);
    assert_eq!(shown().await, as_said(false, false, false, true));
    assert_no_errors(&h.execute(&save("crossSeedDryRun: false")).await);
    assert_no_errors(&h.execute(&save("crossSeedEnabled: true")).await);
    assert_eq!(shown().await, as_said(true, true, true, false));
    let kept = h.db.load_config().unwrap().torrent;
    assert_eq!(kept, h.config.read().await.torrent);
}

// Without search sources the search cannot be switched on; making cross-seeds
// of finished jobs can.
#[tokio::test]
async fn a_build_without_search_sources_switches_only_the_search_off() {
    let h = without_search_sources().await;
    let save = |input: &str| {
        format!(
            "mutation {{ updateSettings(input: {{ torrent: {{ {input} }} }}) \
             {{ torrent {{ crossSeedSearch crossSeedUsenetJobs }} }} }}"
        )
    };
    let refused = h.execute(&save("crossSeedSearch: true")).await;
    assert_eq!(extension(&refused, "code").as_deref(), Some("NOT_IN_BUILD"));
    let saved = h.execute(&save("crossSeedUsenetJobs: true")).await;
    assert_no_errors(&saved);
    assert_eq!(
        response_data(&saved)["updateSettings"]["torrent"],
        json!({ "crossSeedSearch": false, "crossSeedUsenetJobs": true })
    );
}

// A source is saved only with an address the search route can ask: an I2P
// host over http when the route ends at an I2P proxy, any other host when it
// does not. A refusal stores nothing.
#[tokio::test]
async fn a_sources_address_is_held_to_the_search_route() {
    const ON_I2P: &str = "http://files.i2p/find?q={query}&k={key}";
    const OVER_TLS: &str = "https://files.i2p/find?q={query}&k={key}";
    let h = TestHarness::new().await;
    let reason = |response: &graphql_turbo::Response| extension(response, "reason");
    let refused = h.execute(&add_url(ON_I2P)).await;
    assert_eq!(reason(&refused).as_deref(), Some("I2P_HOST_OFF_I2P"));
    assert!(h.db.cross_seed_search_sources().unwrap().is_empty());

    let made = h
        .execute(
            r#"mutation { saveProxyProfile(input: { name: "router", kind: I2P, enabled: true,
               host: "127.0.0.1", port: 7656 }) { id } }"#,
        )
        .await;
    assert_no_errors(&made);
    let proxy = response_data(&made)["saveProxyProfile"]["id"].clone();
    let routed = h
        .execute(&format!(
            "mutation {{ saveNetworkRoute(kind: CROSS_SEED_SEARCH, id: 0, input: {{ legs: [{{
               egressId: 0, weight: 100,
               path: {{ ladder: {{ rungs: [{{ proxy: {proxy} }}], directFallback: false }} }}
             }}] }}) {{ consumer }} }}"
        ))
        .await;
    assert_no_errors(&routed);
    for (url, said) in [(URL, "OTHER_HOST_ON_I2P"), (OVER_TLS, "HTTPS_ON_I2P")] {
        let refused = h.execute(&add_url(url)).await;
        assert_eq!(reason(&refused).as_deref(), Some(said));
        assert_eq!(
            extension(&refused, "code").as_deref(),
            Some("INVALID_INPUT")
        );
    }
    assert!(h.db.cross_seed_search_sources().unwrap().is_empty());

    assert_no_errors(&h.execute(&add_url(ON_I2P)).await);
    let refused = h.execute(&update_url()).await;
    assert_eq!(reason(&refused).as_deref(), Some("OTHER_HOST_ON_I2P"));
    assert_no_errors(&h.execute(&update(&format!(r#"url: "{ON_I2P}""#))).await);
    h.handle.proxy_runtime().unwrap().stop_all().await;
}
