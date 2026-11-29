// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

use weaver_server_core::categories::queries::CategoriesQueries;
mod common;

use async_graphql::Value;
use common::{
    BlockingDbOperation, TestHarness, assert_has_errors, assert_no_errors, local_request,
    response_data,
};

#[tokio::test]
async fn list_categories_empty() {
    let h = TestHarness::new().await;
    let resp = h.execute("{ categories { id name } }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let categories = data["categories"].as_array().unwrap();
    assert!(categories.is_empty());
}

#[tokio::test]
async fn add_category() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "tv" }) {
                    id
                    name
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let cat = &data["addCategory"];
    assert!(cat["id"].as_u64().unwrap() > 0);
    assert_eq!(cat["name"].as_str().unwrap(), "tv");
}

#[tokio::test]
async fn add_category_with_dest_dir() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "movies", destDir: "/data/movies" }) {
                    id
                    name
                    destDir
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let cat = &data["addCategory"];
    assert_eq!(cat["destDir"].as_str().unwrap(), "/data/movies");
}

#[tokio::test]
async fn add_category_with_aliases() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "tv", aliases: "television,shows" }) {
                    id
                    name
                    aliases
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let cat = &data["addCategory"];
    assert_eq!(cat["aliases"].as_str().unwrap(), "television,shows");
}

#[tokio::test]
async fn add_duplicate_category() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "tv" }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);

    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "tv" }) { id }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
    let err_msg = resp.errors[0].message.to_lowercase();
    assert!(
        err_msg.contains("already exists"),
        "expected 'already exists' in error: {err_msg}"
    );
}

#[tokio::test]
async fn add_duplicate_case_insensitive() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "TV" }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);

    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "tv" }) { id }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn add_category_empty_name() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "" }) { id }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
    let err_msg = resp.errors[0].message.to_lowercase();
    assert!(
        err_msg.contains("must not be empty") || err_msg.contains("empty"),
        "expected empty name error in: {err_msg}"
    );
}

#[tokio::test]
async fn add_category_whitespace_name() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "  " }) { id }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn unsafe_category_name_requires_an_explicit_destination() {
    let h = TestHarness::new().await;
    let rejected = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "movies/4k" }) { id }
            }"#,
        )
        .await;
    assert_has_errors(&rejected);
    assert_eq!(
        rejected.errors[0]
            .extensions
            .as_ref()
            .and_then(|extensions| extensions.get("code"))
            .and_then(|value| match value {
                Value::String(code) => Some(code.as_str()),
                _ => None,
            }),
        Some("INVALID_INPUT")
    );

    let accepted = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "movies/4k", destDir: "/admin/movies-4k" }) {
                    id
                    name
                    destDir
                }
            }"#,
        )
        .await;
    assert_no_errors(&accepted);
    let category = &response_data(&accepted)["addCategory"];
    assert_eq!(category["name"].as_str(), Some("movies/4k"));
    assert_eq!(category["destDir"].as_str(), Some("/admin/movies-4k"));
}

#[tokio::test]
async fn update_category_name() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "tv" }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addCategory"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateCategory(id: {id}, input: {{ name: "television" }}) {{
                    id
                    name
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    assert_eq!(
        data["updateCategory"]["name"].as_str().unwrap(),
        "television"
    );
}

#[tokio::test]
async fn update_category_name_conflict() {
    let h = TestHarness::new().await;
    h.execute(
        r#"mutation {
            addCategory(input: { name: "tv" }) { id }
        }"#,
    )
    .await;

    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "movies" }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let movies_id = response_data(&resp)["addCategory"]["id"].as_u64().unwrap();

    // Try to rename "movies" to "tv" which already exists.
    let resp = h
        .execute(&format!(
            r#"mutation {{
                updateCategory(id: {movies_id}, input: {{ name: "tv" }}) {{
                    id
                    name
                }}
            }}"#
        ))
        .await;
    assert_has_errors(&resp);
}

#[tokio::test]
async fn remove_category() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "tv" }) { id }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addCategory"]["id"].as_u64().unwrap();

    let resp = h
        .execute(&format!(
            r#"mutation {{
                removeCategory(id: {id}) {{
                    id
                    name
                }}
            }}"#
        ))
        .await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let remaining = data["removeCategory"].as_array().unwrap();
    assert!(remaining.is_empty());
}

#[tokio::test]
async fn remove_nonexistent_category() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                removeCategory(id: 999) {
                    id
                }
            }"#,
        )
        .await;
    assert_has_errors(&resp);
    let err_msg = resp.errors[0].message.to_lowercase();
    assert!(
        err_msg.contains("not found"),
        "expected 'not found' in error: {err_msg}"
    );
}

#[tokio::test]
async fn list_categories_multiple() {
    let h = TestHarness::new().await;
    for name in &["tv", "movies", "audio"] {
        let resp = h
            .execute(&format!(
                r#"mutation {{
                    addCategory(input: {{ name: "{name}" }}) {{ id }}
                }}"#
            ))
            .await;
        assert_no_errors(&resp);
    }

    let resp = h.execute("{ categories { id name } }").await;
    assert_no_errors(&resp);
    let data = response_data(&resp);
    let categories = data["categories"].as_array().unwrap();
    assert_eq!(categories.len(), 3);
}

#[tokio::test]
async fn categories_query_stays_responsive_during_update_category_persist() {
    let h = TestHarness::new().await;
    let resp = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "tv" }) {
                    id
                }
            }"#,
        )
        .await;
    assert_no_errors(&resp);
    let id = response_data(&resp)["addCategory"]["id"].as_u64().unwrap();

    let blocker = BlockingDbOperation::new("categories.mutation.update_category.persist");
    let schema = h.schema.clone();
    let mutation = tokio::spawn(async move {
        schema
            .execute(local_request(format!(
                r#"mutation {{
                    updateCategory(id: {id}, input: {{ name: "television" }}) {{
                        id
                        name
                    }}
                }}"#
            )))
            .await
    });

    blocker.wait_until_started().await;

    let resp = h.execute(r#"{ categories { id name } }"#).await;
    assert_no_errors(&resp);
    let categories = response_data(&resp)["categories"]
        .as_array()
        .unwrap()
        .clone();
    let category = categories
        .iter()
        .find(|category| category["id"].as_u64() == Some(id))
        .expect("category should still be present");
    assert_eq!(category["name"].as_str().unwrap(), "tv");

    blocker.release();

    let mutation = mutation.await.unwrap();
    assert_no_errors(&mutation);
    assert_eq!(
        response_data(&mutation)["updateCategory"]["name"]
            .as_str()
            .unwrap(),
        "television"
    );
}

#[tokio::test]
async fn a_category_keeps_its_seeding_policy_and_torrent_route_until_told_otherwise() {
    let h = TestHarness::new().await;
    let added = h
        .execute(
            r#"mutation {
                addCategory(input: { name: "linux", seeding: { ratioGoal: { state: SET, value: 3.0 }, action: { state: SET, value: REMOVE } }, torrentRoute: true, uploadCap: { state: OFF } }) {
                    id seeding { ratioGoal { value } mode { state } action { value } } torrentRoute uploadCap { state value }
                }
            }"#,
        )
        .await;
    assert_no_errors(&added);
    let data = response_data(&added);
    let id = data["addCategory"]["id"].as_u64().unwrap();
    assert_eq!(data["addCategory"]["seeding"]["ratioGoal"]["value"], 3.0);
    assert_eq!(data["addCategory"]["seeding"]["mode"]["state"], "INHERIT");
    assert_eq!(data["addCategory"]["seeding"]["action"]["value"], "REMOVE");
    assert_eq!(data["addCategory"]["uploadCap"]["state"], "OFF");
    assert_eq!(data["addCategory"]["torrentRoute"], true);

    // An update that names neither field keeps both.
    let renamed = h
        .execute(&format!(
            r#"mutation {{ updateCategory(id: {id}, input: {{ name: "distros" }}) {{
                seeding {{ ratioGoal {{ value }} }} torrentRoute uploadCap {{ state }}
            }} }}"#
        ))
        .await;
    assert_no_errors(&renamed);
    let data = response_data(&renamed);
    assert_eq!(data["updateCategory"]["seeding"]["ratioGoal"]["value"], 3.0);
    assert_eq!(data["updateCategory"]["torrentRoute"], true);
    assert_eq!(data["updateCategory"]["uploadCap"]["state"], "OFF");

    let cleared = h
        .execute(&format!(
            r#"mutation {{ updateCategory(id: {id}, input: {{ name: "distros", seeding: null, torrentRoute: false }}) {{
                seeding {{ ratioGoal {{ value }} }} torrentRoute
            }} }}"#
        ))
        .await;
    assert_no_errors(&cleared);
    let data = response_data(&cleared);
    assert!(data["updateCategory"]["seeding"].is_null());
    assert_eq!(data["updateCategory"]["torrentRoute"], false);

    let stored = h.db.list_categories().unwrap();
    assert_eq!(stored[0].name, "distros");
    assert_eq!(stored[0].seeding, None);
    assert!(!stored[0].torrent_route);
}
