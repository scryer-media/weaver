// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.

use weaver_server_core::post_processing::instances::PostProcessingInstancesQueries;
use weaver_server_core::rss::{RssPersistenceQueries, RssQueries};

use crate::common::{InBuild, TestHarness, assert_has_errors, assert_no_errors, response_data};

// ---------------------------------------------------------------------------
// Feeds — CRUD
// ---------------------------------------------------------------------------

#[tokio::test]
async fn list_feeds_empty() {
    let h = TestHarness::new().await;
    let resp = h
        .execute("{ rssFeeds { id name url enabled rules { id } } }")
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let feeds = data["rssFeeds"].as_array().unwrap();
    assert!(feeds.is_empty());
}

#[tokio::test]
async fn add_feed() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "test", url: "https://example.com/rss", enabled: true }) {
                    id name url enabled
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let feed = &data["addRssFeed"];
    assert!(feed["id"].as_u64().unwrap() > 0);
    assert_eq!(feed["name"].as_str().unwrap(), "test");
    assert_eq!(feed["url"].as_str().unwrap(), "https://example.com/rss");
    assert!(feed["enabled"].as_bool().unwrap());
}

#[tokio::test]
async fn feed_script_selection_is_validated_before_persistence() {
    use weaver_server_core::post_processing::instances::{InstanceTrigger, ScriptInstanceDraft};
    use weaver_server_core::post_processing::model::ScriptName;

    let h = TestHarness::new().await;
    let on = |trigger| {
        h.db.create_script_instance(ScriptInstanceDraft::new(
            ScriptName::new("rewrite.sh").unwrap(),
            trigger,
        ))
        .unwrap()
        .id
    };
    let post = on(InstanceTrigger::PostProcessing);
    let feed = on(InstanceTrigger::Feed);
    let other = on(InstanceTrigger::Feed);

    // A feed runs feed instances that exist, each of them once.
    for selection in [
        r#""missing""#.to_string(),
        format!(r#""{post}""#),
        format!(r#""{feed}", "{feed}""#),
    ] {
        let response = h
            .execute(&format!(
                r#"mutation {{ addRssFeed(input: {{
            name: "invalid", url: "https://example.com/rss", enabled: false, scriptInstanceIds: [{selection}]
        }}) {{ id }} }}"#
            ))
            .await;
        assert_has_errors(&response);
        assert!(h.db.list_rss_feeds().unwrap().is_empty());
    }
    let response = h
        .execute(&format!(
            r#"mutation {{ addRssFeed(input: {{
        name: "valid", url: "https://example.com/rss", enabled: false, scriptInstanceIds: ["{other}", "{feed}"]
    }}) {{ id scriptInstanceIds }} }}"#
        ))
        .await;
    assert_no_errors(&response);
    let added = &response_data(&response)["addRssFeed"];
    assert_eq!(
        added["scriptInstanceIds"],
        serde_json::json!([other, feed]),
        "the order they are given in is the order they run in"
    );
    let id = added["id"].as_u64().unwrap();
    let response = h
        .execute(&format!(
            r#"mutation {{ updateRssFeed(id: {id}, input: {{
        name: "invalid update", url: "https://example.com/rss", enabled: false, scriptInstanceIds: ["{post}"]
    }}) {{ id }} }}"#
        ))
        .await;
    assert_has_errors(&response);
    let saved = h.db.get_rss_feed(id as u32).unwrap().unwrap();
    assert_eq!(saved.name, "valid");
    assert_eq!(saved.scripts, [other.clone(), feed.clone()]);

    // Left out, the selection stays; an empty one clears it.
    let response = h
        .execute(&format!(
            r#"mutation {{ updateRssFeed(id: {id}, input: {{
        name: "renamed", url: "https://example.com/rss", enabled: false
    }}) {{ name scriptInstanceIds }} }}"#
        ))
        .await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["updateRssFeed"],
        serde_json::json!({ "name": "renamed", "scriptInstanceIds": [other, feed] })
    );
    let response = h
        .execute(&format!(
            r#"mutation {{ updateRssFeed(id: {id}, input: {{
        name: "renamed", url: "https://example.com/rss", enabled: false, scriptInstanceIds: []
    }}) {{ scriptInstanceIds }} }}"#
        ))
        .await;
    assert_no_errors(&response);
    assert!(
        h.db.get_rss_feed(id as u32)
            .unwrap()
            .unwrap()
            .scripts
            .is_empty()
    );
}

#[tokio::test]
async fn add_feed_invalid_url() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "bad", url: "not-a-url", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn add_feed_ftp_scheme() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "ftp", url: "ftp://example.com", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
    let err_msg = format!("{:?}", resp.errors);
    assert!(
        err_msg.contains("unsupported"),
        "expected 'unsupported scheme' error, got: {err_msg}"
    );
}

#[tokio::test]
async fn add_feed_poll_interval_zero() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "zero", url: "https://example.com/rss", enabled: true, pollIntervalSecs: 0 }) {
                    id
                }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn update_feed() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "original", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addRssFeed"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateRssFeed(id: {id}, input: {{ name: "renamed", url: "https://example.com/rss", enabled: true }}) {{
                    id name
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert_eq!(data["updateRssFeed"]["name"].as_str().unwrap(), "renamed");
}

#[tokio::test]
async fn update_nonexistent_feed() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                updateRssFeed(id: 999, input: { name: "nope", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
    let err_msg = format!("{:?}", resp.errors);
    assert!(
        err_msg.contains("not found"),
        "expected 'not found' error, got: {err_msg}"
    );
}

#[tokio::test]
async fn delete_feed() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "delete-me", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addRssFeed"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(r#"mutation {{ deleteRssFeed(id: {id}) }}"#))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert!(data["deleteRssFeed"].as_bool().unwrap());
}

#[tokio::test]
async fn list_feeds_with_rules() {
    let h = TestHarness::new().await;

    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "with-rules", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let feed_id = response_data(&resp)["addRssFeed"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                addRssRule(feedId: {feed_id}, input: {{ enabled: true, action: ACCEPT, sortOrder: 0 }}) {{
                    id
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);

    let resp = h.execute("{ rssFeeds { id name rules { id } } }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let feeds = data["rssFeeds"].as_array().unwrap();
    let feed = feeds
        .iter()
        .find(|f| f["id"].as_u64().unwrap() == feed_id)
        .unwrap();
    let rules = feed["rules"].as_array().unwrap();
    assert!(!rules.is_empty(), "feed should have at least one rule");
}

#[tokio::test]
async fn get_single_feed() {
    let h = TestHarness::new().await;

    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "single", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addRssFeed"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"{{ rssFeed(id: {id}) {{ id name url enabled }} }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert_eq!(data["rssFeed"]["name"].as_str().unwrap(), "single");
}

#[tokio::test]
async fn get_nonexistent_feed() {
    let h = TestHarness::new().await;
    let resp = h.execute(r#"{ rssFeed(id: 999) { id } }"#).await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert!(data["rssFeed"].is_null());
}

// ---------------------------------------------------------------------------
// Rules — CRUD
// ---------------------------------------------------------------------------

#[tokio::test]
async fn add_rule() {
    let h = TestHarness::new().await;

    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "rule-host", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let feed_id = response_data(&resp)["addRssFeed"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                addRssRule(feedId: {feed_id}, input: {{ enabled: true, action: ACCEPT, sortOrder: 0 }}) {{
                    id feedId enabled action sortOrder
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let rule = &data["addRssRule"];
    assert!(rule["id"].as_u64().unwrap() > 0);
    assert_eq!(rule["feedId"].as_u64().unwrap(), feed_id);
    assert_eq!(rule["action"].as_str().unwrap(), "ACCEPT");
}

#[tokio::test]
async fn add_rule_invalid_regex() {
    let h = TestHarness::new().await;

    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "regex-host", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let feed_id = response_data(&resp)["addRssFeed"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                addRssRule(feedId: {feed_id}, input: {{ enabled: true, action: ACCEPT, sortOrder: 0, titleRegex: "[invalid" }}) {{
                    id
                }}
            }}"#
        ))
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn add_rule_min_gt_max() {
    let h = TestHarness::new().await;

    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "size-host", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let feed_id = response_data(&resp)["addRssFeed"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                addRssRule(feedId: {feed_id}, input: {{ enabled: true, action: ACCEPT, sortOrder: 0, minSizeBytes: 100, maxSizeBytes: 50 }}) {{
                    id
                }}
            }}"#
        ))
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn add_rule_nonexistent_feed() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addRssRule(feedId: 999, input: { enabled: true, action: ACCEPT, sortOrder: 0 }) {
                    id
                }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn update_rule() {
    let h = TestHarness::new().await;

    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "update-rule-host", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let feed_id = response_data(&resp)["addRssFeed"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                addRssRule(feedId: {feed_id}, input: {{ enabled: true, action: ACCEPT, sortOrder: 0 }}) {{
                    id
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let rule_id = response_data(&resp)["addRssRule"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateRssRule(id: {rule_id}, input: {{ enabled: false, action: REJECT, sortOrder: 1 }}) {{
                    id enabled action sortOrder
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let rule = &data["updateRssRule"];
    assert!(!rule["enabled"].as_bool().unwrap());
    assert_eq!(rule["action"].as_str().unwrap(), "REJECT");
    assert_eq!(rule["sortOrder"].as_i64().unwrap(), 1);
}

#[tokio::test]
async fn delete_rule() {
    let h = TestHarness::new().await;

    let resp = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "delete-rule-host", url: "https://example.com/rss", enabled: true }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let feed_id = response_data(&resp)["addRssFeed"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                addRssRule(feedId: {feed_id}, input: {{ enabled: true, action: ACCEPT, sortOrder: 0 }}) {{
                    id
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let rule_id = response_data(&resp)["addRssRule"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(r#"mutation {{ deleteRssRule(id: {rule_id}) }}"#))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert!(data["deleteRssRule"].as_bool().unwrap());
}

// ---------------------------------------------------------------------------
// Seen items
// ---------------------------------------------------------------------------

#[tokio::test]
async fn list_seen_items_empty() {
    let h = TestHarness::new().await;
    let resp = h.execute(r#"{ rssSeenItems { feedId itemId } }"#).await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let items = data["rssSeenItems"].as_array().unwrap();
    assert!(items.is_empty());
}

#[tokio::test]
async fn clear_seen_items() {
    let h = TestHarness::new().await;
    let resp = h.execute(r#"mutation { clearRssSeenItems }"#).await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert_eq!(data["clearRssSeenItems"].as_u64().unwrap(), 0);
}

// With cross-seeding off, or in a build without it, no rule that would make one
// is taken: a rule stored before can be switched off, and stays off.
#[tokio::test]
async fn an_enabled_match_rule_is_taken_only_with_cross_seeding_on() {
    let off = TestHarness::new_with_cross_seeding_off().await;
    takes_no_enabled_match_rule(off, "CROSS_SEEDING_OFF").await;
    let left_out = TestHarness::new_without_cross_seeding().await;
    takes_no_enabled_match_rule(left_out, "NOT_IN_BUILD").await;
}

async fn takes_no_enabled_match_rule(h: TestHarness, why: &str) {
    let feed = h
        .execute(
            r#"mutation {
                addRssFeed(input: { name: "a feed", url: "https://example.com/rss", enabled: true }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&feed);
    let feed_id = response_data(&feed)["addRssFeed"]["id"].as_u64().unwrap();
    let rule = |enabled: bool| format!("{{ enabled: {enabled}, action: MATCH, sortOrder: 0 }}");
    let add = |enabled| {
        format!(
            "mutation {{ addRssRule(feedId: {feed_id}, input: {}) {{ id enabled }} }}",
            rule(enabled)
        )
    };
    let refused = |response: &graphql_turbo::Response| {
        let code = response.errors[0].extensions().get("code").cloned();
        assert_eq!(code, Some(graphql_turbo::Value::from(why)));
    };
    refused(&h.execute(&add(true)).await);
    assert!(h.db.list_rss_rules(feed_id as u32).unwrap().is_empty());

    let off = h.execute(&add(false)).await;
    assert_no_errors(&off);
    let id = response_data(&off)["addRssRule"]["id"].as_u64().unwrap();
    let update = format!(
        "mutation {{ updateRssRule(id: {id}, input: {}) {{ enabled }} }}",
        rule(true)
    );
    refused(&h.execute(&update).await);
    assert!(!h.db.list_rss_rules(feed_id as u32).unwrap()[0].enabled);
}

// A build without RSS feeds refuses every change to one, its rules, its seen
// items and its route, a preview and a sync; one with them takes each. What
// an earlier build stored is kept and still listed.
#[tokio::test]
async fn a_build_without_rss_feeds_refuses_their_changes() {
    use weaver_server_core::settings::model::RssFeeds;

    let feed = r#"name: "Stored", url: "https://feed.invalid/rss", enabled: false"#;
    let rule = "enabled: true, sortOrder: 0, action: REJECT";
    let shown = "{ rssFeeds { id name rules { id } } }";
    for (rss_feeds, refused) in [(RssFeeds::Built, false), (RssFeeds::LeftOut, true)] {
        let h = TestHarness::new_in_build(InBuild {
            rss_feeds,
            ..Default::default()
        })
        .await;
        h.db.insert_rss_feed(&weaver_server_core::RssFeedRow {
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
        })
        .unwrap();
        for operation in [
            format!("mutation {{ updateRssFeed(id: 1, input: {{ {feed} }}) {{ id }} }}"),
            format!("mutation {{ addRssRule(feedId: 1, input: {{ {rule} }}) {{ id }} }}"),
            format!("mutation {{ updateRssRule(id: 1, input: {{ {rule} }}) {{ id }} }}"),
            "mutation { deleteRssRule(id: 1) }".to_owned(),
            "mutation { runRssSync { feedsPolled } }".to_owned(),
            r#"mutation { deleteRssSeenItem(feedId: 1, itemId: "a") }"#.to_owned(),
            "mutation { clearRssSeenItems }".to_owned(),
            "mutation { saveNetworkRoute(kind: RSS, id: 1, input: { legs: [{ egressId: 0, \
             weight: 100, path: { direct: true } }] }) { consumer } }"
                .to_owned(),
            format!("mutation {{ addRssFeed(input: {{ {feed} }}) {{ id }} }}"),
        ] {
            let answer = h.execute(&operation).await;
            if refused {
                assert_eq!(
                    code(&answer).as_deref(),
                    Some("NOT_IN_BUILD"),
                    "{operation}"
                );
            } else {
                assert_no_errors(&answer);
            }
        }
        // Asked for a feed that is not there, so that nothing is fetched.
        for operation in [
            "mutation { previewRssFeed(id: 9) { itemId } }",
            "mutation { deleteRssFeed(id: 9) }",
        ] {
            let answer = h.execute(operation).await;
            assert_eq!(
                code(&answer).as_deref() == Some("NOT_IN_BUILD"),
                refused,
                "{operation}"
            );
        }
        if refused {
            let listed = h.execute(shown).await;
            assert_no_errors(&listed);
            assert_eq!(
                response_data(&listed)["rssFeeds"],
                serde_json::json!([{ "id": 1, "name": "Stored", "rules": [] }])
            );
        }
    }
}

fn code(response: &graphql_turbo::Response) -> Option<String> {
    match response.errors.first()?.extensions().get("code")? {
        graphql_turbo::Value::String(said) => Some(said.clone()),
        _ => None,
    }
}
