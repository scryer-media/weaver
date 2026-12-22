// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The indexers searched for cross-seeds, as the API sets them up.

use serde_json::json;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::settings::service::SettingsServiceQueries;
use weaver_server_core::torrents::indexers::{ApiKey, CrossSeedIndexers, IndexerCaps};

use crate::common::{TestHarness, assert_has_errors, assert_no_errors, response_data};

fn error_code(response: &async_graphql::Response) -> Option<String> {
    let code = response.errors.first()?.extensions.as_ref()?.get("code")?;
    match code {
        async_graphql::Value::String(code) => Some(code.clone()),
        _ => None,
    }
}

const KEY: &str = "an1ndexerkey";
const FIELDS: &str = "id name url hasApiKey enabled categories snoozedUntil lastSweepAt";

fn add(url: &str) -> String {
    format!(
        r#"mutation {{ addCrossSeedIndexer(input: {{ name: " An indexer ", url: "{url}",
           apiKey: "{KEY}", enabled: true, categories: [5000, 2000, 5000] }}) {{ {FIELDS} }} }}"#
    )
}

fn update(input: &str) -> String {
    format!(
        r#"mutation {{ updateCrossSeedIndexer(id: 1, input: {{ name: "Other",
           url: "https://indexer.test/api", enabled: false {input} }}) {{ {FIELDS} }} }}"#
    )
}

// An indexer is added, listed, edited and removed; its key goes in and never
// comes out, an edit that gives none keeps it, and a null takes it away.
#[tokio::test]
async fn an_indexer_is_set_up_and_its_key_is_not_shown() {
    let h = TestHarness::new().await;
    let made = h.execute(&add("https://indexer.test/api")).await;
    assert_no_errors(&made);
    let mut shown = json!({
        "id": 1, "name": "An indexer", "url": "https://indexer.test/api",
        "hasApiKey": true, "enabled": true, "categories": [2000, 5000],
        "snoozedUntil": null, "lastSweepAt": null,
    });
    assert_eq!(response_data(&made)["addCrossSeedIndexer"], shown);
    let key = || h.db.cross_seed_indexer(1).unwrap().unwrap().api_key;
    assert_eq!(key(), ApiKey::Open(KEY.to_owned()));

    let edited = h.execute(&update(", categories: [2000]")).await;
    assert_no_errors(&edited);
    shown["name"] = json!("Other");
    shown["enabled"] = json!(false);
    shown["categories"] = json!([2000]);
    assert_eq!(response_data(&edited)["updateCrossSeedIndexer"], shown);
    assert_eq!(key(), ApiKey::Open(KEY.to_owned()));
    let cleared = h.execute(&update(", apiKey: null")).await;
    assert_no_errors(&cleared);
    assert_eq!(key(), ApiKey::None);

    // A pass begun and a snooze over are told apart from none.
    let asked = h.db.cross_seed_indexer(1).unwrap().unwrap().asked();
    h.db.begin_cross_seed_sweep(asked, 1_700_000_000).unwrap();
    h.db.snooze_cross_seed_indexer(asked, 1_700_000_000)
        .unwrap();
    let listed = h
        .execute(&format!("{{ crossSeedIndexers {{ {FIELDS} }} }}"))
        .await;
    assert_no_errors(&listed);
    let listed = &response_data(&listed)["crossSeedIndexers"];
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["hasApiKey"], false);
    assert_eq!(listed[0]["snoozedUntil"], json!(null));
    assert!(listed[0]["lastSweepAt"].is_string());

    let remove = "mutation { deleteCrossSeedIndexer(id: 1) }";
    assert_no_errors(&h.execute(remove).await);
    assert!(h.db.cross_seed_indexers().unwrap().is_empty());
    for gone in [
        remove,
        &update(""),
        "mutation { testCrossSeedIndexer(id: 1) { status } }",
    ] {
        let refused = h.execute(gone).await;
        assert_eq!(error_code(&refused).as_deref(), Some("NOT_FOUND"), "{gone}");
    }
}

// What is refused says why without a word of the address, which may hold the
// key.
#[tokio::test]
async fn a_refused_indexer_repeats_nothing_of_its_url() {
    let h = TestHarness::new().await;
    for url in [
        "https://indexer.test/api?apikey=an1ndexerkey",
        "https://me:an1ndexerkey@indexer.test/api",
        "https://indexer.test/api#an1ndexerkey",
        "ftp://indexer.test/an1ndexerkey",
        "an1ndexerkey",
        "",
    ] {
        let refused = h.execute(&add(url)).await;
        assert_eq!(
            error_code(&refused).as_deref(),
            Some("INVALID_INPUT"),
            "{url}"
        );
        let said = serde_json::to_string(&refused).unwrap();
        assert!(
            !said.contains(KEY) && !said.contains("indexer.test"),
            "{said}"
        );
    }
    assert!(h.db.cross_seed_indexers().unwrap().is_empty());
}

// A key that may only control downloads sets up and reads none of it.
#[tokio::test]
async fn the_indexers_are_an_administrators() {
    let h = TestHarness::new().await;
    assert_no_errors(&h.execute(&add("https://indexer.test/api")).await);
    for query in [
        "{ crossSeedIndexers { id } }".to_owned(),
        add("https://other.test/api"),
        update(""),
        "mutation { testCrossSeedIndexer(id: 1) { status } }".to_owned(),
        "mutation { deleteCrossSeedIndexer(id: 1) }".to_owned(),
    ] {
        assert_has_errors(&h.execute_as(&query, CallerScope::Control).await);
    }
    let kept = h.db.cross_seed_indexers().unwrap();
    assert_eq!(kept.len(), 1);
    assert_eq!(kept[0].name, "An indexer");
}

// Until its route is saved an indexer is asked nothing, and a test says so;
// one that asked to be left alone is not asked either.
#[tokio::test]
async fn a_test_says_what_is_in_the_way() {
    let h = TestHarness::new().await;
    assert_no_errors(&h.execute(&add("https://indexer.test/api")).await);
    let test = "mutation { testCrossSeedIndexer(id: 1) \
                { status httpStatus snoozedUntil searchesTv searchesMovies } }";
    let said = h.execute(test).await;
    assert_no_errors(&said);
    assert_eq!(
        response_data(&said)["testCrossSeedIndexer"],
        json!({
            "status": "NO_ROUTE", "httpStatus": null, "snoozedUntil": null,
            "searchesTv": false, "searchesMovies": false,
        })
    );
    let asked = h.db.cross_seed_indexer(1).unwrap().unwrap().asked();
    h.db.snooze_cross_seed_indexer(asked, 4_000_000_000)
        .unwrap();
    let said = h.execute(test).await;
    assert_no_errors(&said);
    let said = &response_data(&said)["testCrossSeedIndexer"];
    assert_eq!(said["status"], "SNOOZED");
    assert!(said["snoozedUntil"].is_string());
    let state = h.db.cross_seed_indexer_state(1).unwrap();
    assert_eq!(state.caps, None::<(i64, IndexerCaps)>);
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
