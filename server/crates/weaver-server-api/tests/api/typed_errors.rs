// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Each refusal carries the code of its kind beside an unchanged sentence.

// Proving the engine types Send and Sync goes deeper than the default limit.

use crate::common::{TestHarness, assert_no_errors};
use async_graphql::Value;

// The first error's sentence and its `extensions.code`.
fn refusal(resp: &async_graphql::Response) -> (String, Option<String>) {
    let error = resp.errors.first().expect("an error");
    let code = error
        .extensions
        .as_ref()
        .and_then(|extensions| extensions.get("code"))
        .and_then(|code| match code {
            Value::String(code) => Some(code.clone()),
            _ => None,
        });
    (error.message.clone(), code)
}

fn assert_refusal(resp: &async_graphql::Response, message: &str, code: &str) {
    assert_eq!(refusal(resp), (message.to_string(), Some(code.to_string())));
}

#[tokio::test]
async fn a_category_name_in_use_is_name_taken() {
    let h = TestHarness::new().await;
    let add = r#"mutation { addCategory(input: { name: "tv" }) { id } }"#;
    assert_no_errors(&h.execute(add).await);
    assert_refusal(
        &h.execute(add).await,
        "category 'tv' already exists",
        "NAME_TAKEN",
    );
}

#[tokio::test]
async fn an_unknown_category_is_not_found() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(r#"mutation { updateCategory(id: 999, input: { name: "tv" }) { id } }"#)
        .await;
    assert_refusal(&resp, "category 999 not found", "NOT_FOUND");
}

#[tokio::test]
async fn an_unknown_rss_rule_is_not_found() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation { updateRssRule(id: 99, input: { sortOrder: 0, action: ACCEPT }) { id } }"#,
        )
        .await;
    assert_refusal(&resp, "database error: RSS rule 99 not found", "NOT_FOUND");
}

#[tokio::test]
async fn a_bad_feed_url_is_invalid_input() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation { addRssFeed(input: { name: "ftp", url: "ftp://example.com", enabled: true }) { id } }"#,
        )
        .await;
    assert_refusal(
        &resp,
        "unsupported RSS feed URL scheme: ftp",
        "INVALID_INPUT",
    );
}

#[tokio::test]
async fn a_bad_page_position_is_invalid_input() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(r#"{ scriptRuns(limit: 2, before: "x") { total } }"#)
        .await;
    assert_refusal(
        &resp,
        "before is not a position in the list",
        "INVALID_INPUT",
    );
}

#[tokio::test]
async fn a_password_change_without_login_is_login_not_enabled() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation { changePassword(currentPassword: "old-password", newPassword: "long-enough-pass") }"#,
        )
        .await;
    assert_refusal(&resp, "login is not enabled", "LOGIN_NOT_ENABLED");
}

#[tokio::test]
async fn a_wrong_current_password_is_invalid_password() {
    let h = TestHarness::new().await;
    assert_no_errors(
        &h.execute(r#"mutation { enableLogin(username: "admin", password: "long-enough-pass") }"#)
            .await,
    );
    let resp = h
        .execute(
            r#"mutation { changePassword(currentPassword: "not-the-password", newPassword: "another-long-pass") }"#,
        )
        .await;
    assert_refusal(&resp, "current password is incorrect", "INVALID_PASSWORD");
}

#[tokio::test]
async fn a_rerun_of_a_job_without_history_is_a_conflict() {
    let h = TestHarness::new().await;
    let resp = h
        .execute("mutation { rerunPostProcessing(jobId: 1) }")
        .await;
    assert_refusal(
        &resp,
        "post-processing reruns require a terminal history job",
        "CONFLICT",
    );
}

#[tokio::test]
async fn a_setting_the_environment_pins_is_env_pinned() {
    use weaver_server_core::security::{BindAddressSource, RuntimeSecurityConfig};
    let mut security = RuntimeSecurityConfig::default();
    security.bind_address_source = BindAddressSource::Environment;
    let h = TestHarness::new_with_security(security).await;
    let resp = h
        .execute(r#"mutation { setHttpBindAddress(address: "127.0.0.1") }"#)
        .await;
    assert_refusal(
        &resp,
        "WEAVER_HTTP_BIND_ADDRESS is set in this deployment's environment, \
         which takes precedence; change it there instead",
        "ENV_PINNED",
    );
}

// Another torrent listen port, while the environment pins it, is refused
// as a pinned bind address is, and nothing is saved.
#[tokio::test]
async fn another_torrent_port_while_it_is_pinned_is_env_pinned() {
    use weaver_server_core::settings::persistence::SettingsPersistenceQueries;
    use weaver_server_core::settings::queries::SettingsQueries;
    use weaver_server_core::settings::service::SettingsServiceQueries;
    let h = TestHarness::new_with_torrent_port_pin(51_413).await;
    h.db.set_setting("torrent.base_port", "6881").unwrap();
    let resp = h
        .execute(
            "mutation { updateSettings(input: { torrent: { basePort: 40000, maxActiveDownloads: 9 } }) { torrent { basePort } } }",
        )
        .await;
    assert_refusal(
        &resp,
        "WEAVER_TORRENT_PORT is set in this deployment's environment and pins the torrent \
         listen port; change it there instead",
        "ENV_PINNED",
    );
    assert_eq!(
        h.db.get_setting("torrent.base_port").unwrap().as_deref(),
        Some("6881")
    );
    let torrent = h.config.read().await.torrent.clone();
    assert_eq!(torrent.base_port, 51_413);
    let default =
        weaver_server_core::settings::TorrentLimit::Count(std::num::NonZeroU32::new(20).unwrap());
    assert_eq!(torrent.max_active_downloads, default);
    assert_eq!(
        h.db.load_config().unwrap().torrent.max_active_downloads,
        default
    );
}

#[tokio::test]
async fn an_open_bind_under_strict_security_is_strict_security() {
    use weaver_server_core::security::RuntimeSecurityConfig;
    let mut security = RuntimeSecurityConfig::default();
    security.strict_security = true;
    let h = TestHarness::new_with_security(security).await;
    let resp = h
        .execute(r#"mutation { setHttpBindAddress(address: "0.0.0.0") }"#)
        .await;
    assert_refusal(
        &resp,
        "WEAVER_STRICT_SECURITY=1 refuses a non-loopback bind address while \
         login is disabled; enable login first",
        "STRICT_SECURITY",
    );
}

// The first error's `extensions.code` and `extensions.reason`.
fn bound(resp: &async_graphql::Response) -> (Option<Value>, Option<Value>) {
    let extensions = resp
        .errors
        .first()
        .expect("an error")
        .extensions
        .as_ref()
        .expect("extensions");
    (
        extensions.get("code").cloned(),
        extensions.get("reason").cloned(),
    )
}

fn attribute_inputs(count: usize) -> String {
    (0..count)
        .map(|at| format!(r#"{{ key: "key{at}", value: "v" }}"#))
        .collect::<Vec<_>>()
        .join(", ")
}

// Every GraphQL intake of job attributes refuses a list past a bound with
// `INVALID_INPUT` and the bound under `reason`: a submission, an edit of a
// queued job, and an RSS feed's and rule's template. A batch edit refuses
// the job under `INVALID_INPUT`.
#[tokio::test]
async fn attributes_past_a_bound_are_refused_with_the_bound_as_reason() {
    use weaver_server_core::history::attributes::MAX_ATTRIBUTES;
    let h = TestHarness::new().await;
    let past = (
        Some(Value::from("INVALID_INPUT")),
        Some(Value::from("ATTRIBUTE_COUNT")),
    );
    let nzb = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        crate::common::make_test_nzb("bounded").as_bytes(),
    );
    let resp = h
        .execute(&format!(
            r#"mutation {{ submitNzb(input: {{ nzbBase64: "{nzb}", filename: "bounded.nzb", attributes: [{}] }}) {{ accepted }} }}"#,
            attribute_inputs(MAX_ATTRIBUTES + 1)
        ))
        .await;
    assert_eq!(bound(&resp), past);

    // A job at the bound takes no further attribute, the priority among
    // them.
    let pairs: Vec<(String, String)> = (0..MAX_ATTRIBUTES)
        .map(|at| (format!("key{at}"), "v".to_string()))
        .collect();
    let pairs: Vec<(&str, &str)> = pairs
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    let id = h
        .submit_test_nzb_with_options("at-the-bound", None, None, &pairs)
        .await;
    let resp = h
        .execute(&format!(
            r#"mutation {{ updateJobs(ids: [{id}], priority: "high") }}"#
        ))
        .await;
    assert_eq!(bound(&resp), past);
    let resp = h
        .execute(&format!(
            r#"mutation {{ setQueueItemsPriority(target: {{ ids: [{id}] }}, priority: HIGH) {{
                matched applied refused {{ id code reason }}
            }} }}"#
        ))
        .await;
    assert_no_errors(&resp);
    assert_eq!(
        crate::common::response_data(&resp)["setQueueItemsPriority"],
        serde_json::json!({
            "matched": 1,
            "applied": 0,
            "refused": [{ "id": id, "code": "INVALID_INPUT", "reason": "ATTRIBUTE_COUNT" }],
        })
    );
    // Any other refusal carries no reason.
    let resp = h
        .execute(
            r#"mutation { setQueueItemsPriority(target: { ids: [987654] }, priority: HIGH) {
                refused { id code reason }
            } }"#,
        )
        .await;
    assert_no_errors(&resp);
    assert_eq!(
        crate::common::response_data(&resp)["setQueueItemsPriority"]["refused"],
        serde_json::json!([{ "id": 987654, "code": "NOT_FOUND", "reason": null }])
    );

    let resp = h
        .execute(&format!(
            r#"mutation {{ addRssFeed(input: {{ name: "bounded", url: "https://example.com/rss", enabled: true, defaultMetadata: [{}] }}) {{ id }} }}"#,
            attribute_inputs(MAX_ATTRIBUTES + 1)
        ))
        .await;
    assert_eq!(bound(&resp), past);
    let resp = h
        .execute(
            r#"mutation { addRssFeed(input: { name: "plain", url: "https://example.com/rss", enabled: true }) { id } }"#,
        )
        .await;
    assert_no_errors(&resp);
    let feed_id = crate::common::response_data(&resp)["addRssFeed"]["id"]
        .as_u64()
        .unwrap();
    let resp = h
        .execute(&format!(
            r#"mutation {{ addRssRule(feedId: {feed_id}, input: {{ enabled: true, action: ACCEPT, sortOrder: 0, metadata: [{}] }}) {{ id }} }}"#,
            attribute_inputs(MAX_ATTRIBUTES + 1)
        ))
        .await;
    assert_eq!(bound(&resp), past);
}

// The keys an RSS add appends are not counted toward a client's bounds,
// whoever gives them, and are refused past their own byte bound with the
// same reason as any other list past a byte bound.
#[tokio::test]
async fn the_rss_added_keys_are_bounded_on_their_own() {
    use weaver_server_core::history::attributes::{MAX_ATTRIBUTE_BYTES, MAX_ATTRIBUTES};
    let h = TestHarness::new().await;
    let nzb = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        crate::common::make_test_nzb("rss-bounded").as_bytes(),
    );
    let resp = h
        .execute(&format!(
            r#"mutation {{ submitNzb(input: {{ nzbBase64: "{nzb}", filename: "rss-bounded.nzb", attributes: [{{ key: "rss.feed_name", value: "{}" }}] }}) {{ accepted }} }}"#,
            "f".repeat(MAX_ATTRIBUTE_BYTES)
        ))
        .await;
    assert_eq!(
        bound(&resp),
        (
            Some(Value::from("INVALID_INPUT")),
            Some(Value::from("ATTRIBUTE_BYTES")),
        )
    );

    // One short of the client bound with three RSS keys beside it: the
    // priority edit makes the client part full and is taken.
    let mut pairs: Vec<(String, String)> = (0..MAX_ATTRIBUTES - 1)
        .map(|at| (format!("key{at}"), "v".to_string()))
        .collect();
    for key in ["rss.feed_id", "rss.feed_name", "rss.item_title"] {
        pairs.push((key.to_string(), "x".repeat(200)));
    }
    let pairs: Vec<(&str, &str)> = pairs
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    let id = h
        .submit_test_nzb_with_options("rss-at-the-bound", None, None, &pairs)
        .await;
    let resp = h
        .execute(&format!(
            r#"mutation {{ updateJobs(ids: [{id}], priority: "high") }}"#
        ))
        .await;
    assert_no_errors(&resp);
}
