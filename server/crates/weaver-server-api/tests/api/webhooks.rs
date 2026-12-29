// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Webhooks, as the API sets them up and shows them.

use serde_json::{Value, json};
use weaver_server_core::auth::CallerScope;

use crate::common::{InBuild, TestHarness, assert_has_errors, assert_no_errors, response_data};

const SECRET: &str = "fixture-secret-value";
const SIGNING: &str = "fixturesecretvaluefixturesecret0";
const FULL: &str = "id name enabled events method address route { kind feedId } contentType
    bodyTemplate headers { name hasValue } username hasPassword hasSigningSecret";
const ROW: &str = "id name enabled destination events lastDelivery { outcome httpStatus at }";

fn error_code(response: &graphql_turbo::Response) -> Option<String> {
    let code = response.errors.first()?.extensions().get("code")?;
    match code {
        graphql_turbo::Value::String(code) => Some(code.clone()),
        _ => None,
    }
}

fn input(name: &str, more: &str) -> String {
    format!(
        r#"{{ name: "{name}", enabled: true, events: [ROUTE_DOWN, JOB_FINISHED], method: POST,
           address: "https://chat.example.org/hooks/{SECRET}?of={{name}}",
           route: {{ kind: OUTBOUND }}, contentType: JSON {more} }}"#
    )
}

async fn add(h: &TestHarness, name: &str, more: &str) -> Value {
    let made = h
        .execute(&format!(
            "mutation {{ addWebhook(input: {}) {{ {ROW} }} }}",
            input(name, more)
        ))
        .await;
    assert_no_errors(&made);
    response_data(&made)["addWebhook"].clone()
}

// A webhook is added, opened, edited and removed. Its address is whole only
// where it is opened, and its secrets are nowhere.
#[tokio::test]
async fn a_webhook_is_set_up_and_its_secrets_are_not_shown() {
    let h = TestHarness::new().await;
    let made = add(
        &h,
        " Chat ",
        &format!(
            r#", headers: [{{ name: "X-Key", value: "{SECRET}" }}], username: "operator",
               password: "{SECRET}", signingSecret: "{SIGNING}""#
        ),
    )
    .await;
    assert_eq!(
        made,
        json!({
            "id": 1, "name": "Chat", "enabled": true,
            "destination": "https://chat.example.org:443",
            "events": ["ROUTE_DOWN", "JOB_FINISHED"], "lastDelivery": null,
        })
    );
    let open = || async {
        let opened = h
            .execute(&format!("{{ webhook(id: 1) {{ {FULL} }} }}"))
            .await;
        assert_no_errors(&opened);
        response_data(&opened)["webhook"].clone()
    };
    let mut shown = json!({
        "id": 1, "name": "Chat", "enabled": true, "events": ["ROUTE_DOWN", "JOB_FINISHED"],
        "method": "POST", "address": format!("https://chat.example.org/hooks/{SECRET}?of={{name}}"),
        "route": { "kind": "OUTBOUND", "feedId": null }, "contentType": "JSON",
        "bodyTemplate": null, "headers": [{ "name": "X-Key", "hasValue": true }],
        "username": "operator", "hasPassword": true, "hasSigningSecret": true,
    });
    assert_eq!(open().await, shown);

    // Left out is kept, null is removed.
    let edited = h
        .execute(&format!(
            "mutation {{ updateWebhook(id: 1, input: {}) {{ id }} }}",
            input(
                "Talk",
                r#", headers: [{ name: "X-Key" }], signingSecret: null"#
            )
        ))
        .await;
    assert_no_errors(&edited);
    shown["name"] = json!("Talk");
    shown["username"] = json!(null);
    shown["hasSigningSecret"] = json!(false);
    assert_eq!(open().await, shown);

    let off = h
        .execute(&format!(
            "mutation {{ setWebhookEnabled(id: 1, enabled: false) {{ {ROW} }} }}"
        ))
        .await;
    assert_no_errors(&off);
    assert_eq!(response_data(&off)["setWebhookEnabled"]["enabled"], false);

    let removed = h.execute("mutation { removeWebhook(id: 1) }").await;
    assert_no_errors(&removed);
    assert_eq!(open().await, json!(null));
    let again = h.execute("mutation { removeWebhook(id: 1) }").await;
    assert_eq!(error_code(&again).as_deref(), Some("WEBHOOK_NOT_FOUND"));
}

#[tokio::test]
async fn webhooks_are_listed_a_page_at_a_time() {
    let h = TestHarness::new().await;
    for name in ["One", "Two", "Three"] {
        add(&h, name, "").await;
    }
    let page = |after: Value| {
        let h = &h;
        async move {
            let listed = h
                .execute(&format!(
                    "{{ webhooks(limit: 2, after: {after}) {{ webhooks {{ {ROW} }} nextAfter }} }}"
                ))
                .await;
            assert_no_errors(&listed);
            assert!(!response_data(&listed).to_string().contains(SECRET));
            response_data(&listed)["webhooks"].clone()
        }
    };
    let first = page(json!(null)).await;
    assert_eq!(first["webhooks"].as_array().unwrap().len(), 2);
    assert_eq!(first["nextAfter"], 2);
    let last = page(first["nextAfter"].clone()).await;
    assert_eq!(last["webhooks"][0]["name"], "Three");
    assert_eq!(last["nextAfter"], json!(null));
    let log = h
        .execute("{ webhookDeliveries(webhookId: 1) { deliveries { id } nextBefore } webhookNames { id name } }")
        .await;
    assert_no_errors(&log);
    assert_eq!(
        response_data(&log)["webhookDeliveries"],
        json!({ "deliveries": [], "nextBefore": null })
    );
    assert_eq!(response_data(&log)["webhookNames"][1]["name"], "Two");
}

#[tokio::test]
async fn a_refusal_names_its_cause_and_no_secret() {
    let h = TestHarness::new().await;
    let refused = h
        .execute(&format!(
            "mutation {{ addWebhook(input: {}) {{ id }} }}",
            input("Chat", r#", bodyTemplate: "{nothing}""#)
        ))
        .await;
    assert_has_errors(&refused);
    assert_eq!(
        error_code(&refused).as_deref(),
        Some("WEBHOOK_TEMPLATE_INVALID")
    );
    assert!(!format!("{:?}", refused.errors).contains(SECRET));

    let preview = |template: &str| {
        format!(
            r#"{{ previewWebhookTemplate(field: BODY, template: "{template}", contentType: JSON,
               events: [ROUTE_DOWN], sample: ROUTE_DOWN)
               {{ text problem {{ code offset name }} }} }}"#
        )
    };
    let shown = h.execute(&preview("{event}")).await;
    assert_no_errors(&shown);
    assert_eq!(
        response_data(&shown)["previewWebhookTemplate"],
        json!({ "text": "ROUTE_DOWN", "problem": null })
    );
    let wrong = h.execute(&preview("{ratio}")).await;
    assert_no_errors(&wrong);
    assert_eq!(
        response_data(&wrong)["previewWebhookTemplate"],
        json!({ "text": null, "problem": { "code": "UNKNOWN_NAME", "offset": 0, "name": "ratio" } })
    );
}

// A new secret is one a webhook takes, is another each time, and is not kept.
#[tokio::test]
async fn a_new_signing_secret_is_one_a_webhook_takes() {
    let h = TestHarness::new().await;
    let draw = || async {
        let made = h.execute("{ newWebhookSecret }").await;
        assert_no_errors(&made);
        response_data(&made)["newWebhookSecret"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    let secret = draw().await;
    let encoded = secret.strip_prefix("whsec_").unwrap();
    assert_eq!((encoded.len(), encoded.ends_with('=')), (44, true));
    assert_ne!(draw().await, secret);
    let listed = h.execute("{ webhooks { webhooks { id } } }").await;
    assert_eq!(response_data(&listed)["webhooks"]["webhooks"], json!([]));
    add(&h, "Chat", &format!(r#", signingSecret: "{secret}""#)).await;
}

#[tokio::test]
async fn webhooks_are_for_an_admin_alone() {
    let h = TestHarness::new().await;
    add(&h, "Chat", "").await;
    let edit = input("Chat", "");
    for operation in [
        "{ webhooks { webhooks { id } } }".to_owned(),
        "{ webhook(id: 1) { id } }".to_owned(),
        "{ webhookNames { id } }".to_owned(),
        "{ webhookDeliveries(webhookId: 1) { deliveries { id } } }".to_owned(),
        "{ webhookEventFacts { event } }".to_owned(),
        "{ webhookRoutes { kind } }".to_owned(),
        "{ newWebhookSecret }".to_owned(),
        r#"{ previewWebhookTemplate(field: BODY, template: "", contentType: JSON, events: [ROUTE_DOWN], sample: ROUTE_DOWN) { text } }"#.to_owned(),
        format!("mutation {{ addWebhook(input: {edit}) {{ id }} }}"),
        format!("mutation {{ updateWebhook(id: 1, input: {edit}) {{ id }} }}"),
        "mutation { setWebhookEnabled(id: 1, enabled: false) { id } }".to_owned(),
        "mutation { removeWebhook(id: 1) }".to_owned(),
        "mutation { testWebhook(id: 1, event: ROUTE_DOWN) { outcome } }".to_owned(),
    ] {
        for scope in [CallerScope::Read, CallerScope::Control] {
            assert_has_errors(&h.execute_as(&operation, scope).await);
        }
    }
}

// Every event offered says something, and the routes offered are the two
// that always exist while there is no feed.
#[tokio::test]
async fn what_a_webhook_may_be_set_to_is_listed() {
    let h = TestHarness::new().await;
    let options = h
        .execute("{ webhookEventFacts { event facts { name kind } } webhookRoutes { kind feedId feedName } }")
        .await;
    assert_no_errors(&options);
    let options = response_data(&options);
    let events = options["webhookEventFacts"].as_array().unwrap();
    assert!(events.iter().all(|event| event["event"] != "NZB_NAMED"));
    let finished = events
        .iter()
        .find(|event| event["event"] == "JOB_FINISHED")
        .unwrap();
    let facts = finished["facts"].as_array().unwrap();
    for fact in [
        json!({ "name": "status", "kind": "TEXT" }),
        json!({ "name": "files", "kind": "LIST" }),
    ] {
        assert!(facts.contains(&fact), "{fact}");
    }
    assert_eq!(
        options["webhookRoutes"],
        json!([
            { "kind": "OUTBOUND", "feedId": null, "feedName": null },
            { "kind": "CROSS_SEED_SEARCH", "feedId": null, "feedName": null },
        ])
    );
}

// The routes of what a build leaves out are not offered.
#[tokio::test]
async fn a_webhook_is_offered_no_route_of_a_part_left_out() {
    use weaver_server_core::rss::RssPersistenceQueries;
    use weaver_server_core::settings::model::{RssFeeds, SearchSources};

    let feed = weaver_server_core::RssFeedRow {
        id: 1,
        name: "Stored".to_owned(),
        url: "https://feed.invalid/rss".to_owned(),
        enabled: false,
        poll_interval_secs: 900,
        username: None,
        password: None,
        default_category: None,
        default_metadata: vec![],
        etag: None,
        last_modified: None,
        last_polled_at: None,
        last_success_at: None,
        last_error: None,
        last_fault: None,
        consecutive_failures: 0,
        scripts: vec![],
    };
    for (rss_feeds, search_sources, offered) in [
        (
            RssFeeds::Built,
            SearchSources::Built,
            json!([{ "kind": "OUTBOUND" }, { "kind": "CROSS_SEED_SEARCH" }, { "kind": "RSS_FEED" }]),
        ),
        (
            RssFeeds::LeftOut,
            SearchSources::Built,
            json!([{ "kind": "OUTBOUND" }, { "kind": "CROSS_SEED_SEARCH" }]),
        ),
        (
            RssFeeds::Built,
            SearchSources::LeftOut,
            json!([{ "kind": "OUTBOUND" }, { "kind": "RSS_FEED" }]),
        ),
    ] {
        let h = TestHarness::new_in_build(InBuild {
            rss_feeds,
            search_sources,
            ..Default::default()
        })
        .await;
        h.db.insert_rss_feed(&feed).unwrap();
        let routes = h.execute("{ webhookRoutes { kind } }").await;
        assert_no_errors(&routes);
        assert_eq!(response_data(&routes)["webhookRoutes"], offered);
    }
}
