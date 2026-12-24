// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::*;

fn news_server(password: &str) -> ServerConfig {
    ServerConfig {
        id: 7,
        host: "news.example.com".into(),
        port: 563,
        tls: true,
        username: Some("news-user".into()),
        password: Some(password.into()),
        connections: 8,
        active: true,
        supports_pipelining: false,
        pipelining_depth: None,
        priority: 0,
        backfill: false,
        retention_days: 0,
        max_download_speed: 0,
        download_quota: Default::default(),
        tls_ca_cert: None,
        tls_name_mismatch_certificate_der: None,
        posting_allowed: false,
    }
}

// SABnzbd's switches are 0 or 1 (config.py OptionBool, L201).
fn is_off(value: &Value) -> bool {
    matches!(value.as_i64(), Some(0)) || value == false
}

// Sonarr SabnzbdProxy.cs GetConfig, L97, and what Sabnzbd.cs reads of it.
#[tokio::test]
async fn config_passes_every_check_the_arr_apps_make() {
    let rig = rig(Seed {
        categories: vec![category("tv"), category("movies")],
        ..Seed::default()
    })
    .await;
    let reply = rig.call("get_config", &[]).await;
    let config = &reply["config"];
    assert_has_keys(config, &["misc", "categories", "servers", "sorters"]);
    let misc = &config["misc"];

    // GetCategories, L216-244: a rooted folder is used as it is.
    assert_eq!(misc["complete_dir"], rig.complete_dir.as_str());
    // TestGlobalConfig, L440: a pre-check is refused.
    assert!(is_off(&misc["pre_check"]), "{}", misc["pre_check"]);
    // TestCategory, L483-518, and GetStatus, L246-284: sorting is refused
    // for a category it covers, and no categories listed is all of them.
    for sorting in [
        "enable_tv_sorting",
        "enable_movie_sorting",
        "enable_date_sorting",
    ] {
        assert!(is_off(&misc[sorting]), "{sorting}");
    }
    let sorters = config["sorters"].as_array().unwrap();
    assert!(sorters.iter().all(|sorter| is_off(&sorter["is_active"])));
    // RemovesCompletedDownloads, L538: "all" is history kept.
    assert_eq!(misc["history_retention_option"], "all");
    assert!(misc["history_retention_number"].is_i64());

    // GetCategories reads `name` and `dir`; the C# model takes `priority` as
    // a number. TestCategory, L455-481: a `dir` ending in `*` gets no job
    // folder, and is refused.
    let categories = config["categories"].as_array().unwrap();
    let names: Vec<_> = categories
        .iter()
        .map(|category| category["name"].as_str().unwrap())
        .collect();
    assert_eq!(names[0], "*");
    for name in ["tv", "movies"] {
        assert!(names.contains(&name), "{name} in {names:?}");
    }
    for category in categories {
        assert_has_keys(
            category,
            &[
                "name", "order", "pp", "script", "dir", "newzbin", "priority",
            ],
        );
        assert!(category["priority"].is_i64());
        assert!(!category["dir"].as_str().unwrap().ends_with('*'));
    }
}

// SABnzbd stars a server's password (config.py OptionPassword); the text
// that comes back never holds it, whichever slice is asked for.
#[tokio::test]
async fn no_config_reply_holds_a_news_server_password() {
    let password = "synthetic-news-secret";
    let rig = rig(Seed {
        servers: vec![news_server(password)],
        ..Seed::default()
    })
    .await;
    let slices: [&[(&str, &str)]; 3] = [
        &[],
        &[("section", "servers")],
        &[("section", "servers"), ("keyword", "news.example.com")],
    ];
    for params in slices {
        for key in [CONTROL, READER] {
            let reply = rig.call_as(key, "get_config", params).await;
            reply.json();
            assert!(!reply.body.contains(password), "{params:?}");
        }
    }
    let status = rig.call_as(CONTROL, "fullstatus", &[]).await;
    assert!(!status.body.contains(password));
}

// `get_dconfig`, config.py:1088-1132: a section alone, one keyword of it,
// and nothing for a name it does not have.
#[tokio::test]
async fn config_is_narrowed_by_section_and_keyword() {
    let rig = rig(Seed {
        categories: vec![category("tv")],
        ..Seed::default()
    })
    .await;
    let section = rig.call("get_config", &[("section", "categories")]).await;
    let keys: Vec<_> = section["config"].as_object().unwrap().keys().collect();
    assert_eq!(keys, ["categories"]);

    let keyword = rig
        .call(
            "get_config",
            &[("section", "misc"), ("keyword", "complete_dir")],
        )
        .await;
    assert_eq!(
        keyword,
        json!({ "config": { "misc": { "complete_dir": rig.complete_dir } } })
    );

    let unknown = rig.call("get_config", &[("section", "no-such")]).await;
    assert_eq!(unknown, json!({ "config": {} }));
}

// Scryer sabnzbd.rs discover_categories; `list_cats(False)`, api.py:876:
// `*` is the default category and comes first.
#[tokio::test]
async fn categories_are_listed_after_the_default_one() {
    let rig = rig(Seed {
        categories: vec![category("tv"), category("movies")],
        ..Seed::default()
    })
    .await;
    let reply = rig.call("get_cats", &[]).await;
    let names = reply["categories"].as_array().unwrap();
    assert_eq!(names[0], "*");
    assert!(names.contains(&json!("tv")));
    assert!(names.contains(&json!("movies")));
}

// `_api_get_scripts`, api.py:880: "None" is always offered.
#[tokio::test]
async fn scripts_offer_none() {
    let rig = empty_rig().await;
    let reply = rig.call("get_scripts", &[]).await;
    assert_eq!(reply["scripts"][0], "None");
}

// Sonarr SabnzbdProxy.cs GetFullStatus, L106; `build_status`, api.py:1663.
#[tokio::test]
async fn full_status_names_the_complete_folder() {
    let rig = empty_rig().await;
    let reply = rig.call("fullstatus", &[("skip_dashboard", "1")]).await;
    let status = &reply["status"];
    // Sabnzbd.cs GetCategories, L225.
    assert_eq!(status["completedir"], rig.complete_dir.as_str());
    assert_has_keys(status, HEADER);
    assert_has_keys(
        status,
        &[
            "downloaddir",
            "servers",
            "folders",
            "warnings",
            "loadavg",
            "pystone",
            "logfile",
            "weblogfile",
            "webdir",
            "loglevel",
            "configfn",
            "downloaddirspeed",
            "completedirspeed",
            "internetbandwidth",
        ],
    );
    assert!(status["servers"].is_array());
    assert!(status["warnings"].is_array());
    for dashboard in ["localipv4", "publicipv4", "ipv6", "dnslookup"] {
        assert!(status.get(dashboard).is_none(), "{dashboard}");
    }
}
