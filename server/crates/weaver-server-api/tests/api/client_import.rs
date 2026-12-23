// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use async_graphql::{Response, Variables};
use base64::Engine as _;
use serde_json::{Value, json};
use weaver_server_api::auth::CallerScope;
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;

use crate::common::{TestHarness, assert_no_errors, response_data};

const SABNZBD: &str = include_str!("../../../weaver-server-import/tests/fixtures/sabnzbd.ini");
const NZBGET: &str = include_str!("../../../weaver-server-import/tests/fixtures/nzbget.conf");
const QBITTORRENT: &str =
    include_str!("../../../weaver-server-import/tests/fixtures/qBittorrent.conf");
const CATEGORIES: &str =
    include_str!("../../../weaver-server-import/tests/fixtures/categories.json");

const PREVIEW: &str = "mutation($input: ClientConfigInput!) { previewClientConfig(input: $input) {
    client
    servers { displayName host port tls userName hasPassword connections enabled alreadySaved }
    folders { kind path state }
    categories { name folder folderState alreadySaved }
    limits { downloadBytesPerSecond uploadBytesPerSecond }
    scripts { fileName triggers optionCount state }
    torrentSettings { setting value }
    skipped { reason count }
} }";

const APPLY: &str = "mutation($input: ClientConfigInput!, $sections: [ImportSection!]!) {
    applyClientConfig(input: $input, sections: $sections) {
        sections { section applied alreadySaved refused { name code } }
    }
}";

fn encode(file: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(file)
}

async fn preview(harness: &TestHarness, input: Value) -> Response {
    harness
        .execute_with_variables(PREVIEW, Variables::from_json(json!({ "input": input })))
        .await
}

async fn previewed(harness: &TestHarness, input: Value, secrets: &[&str]) -> Value {
    let response = preview(harness, input).await;
    assert_no_errors(&response);
    let answer = response_data(&response)["previewClientConfig"].clone();
    let text = answer.to_string();
    for secret in secrets {
        assert!(!text.contains(secret), "the preview holds {secret}");
    }
    answer
}

async fn applied(harness: &TestHarness, config: &str, sections: &[&str]) -> Vec<Value> {
    let response = harness
        .execute_with_variables(
            APPLY,
            Variables::from_json(json!({
                "input": { "configBase64": encode(config) },
                "sections": sections,
            })),
        )
        .await;
    assert_no_errors(&response);
    response_data(&response)["applyClientConfig"]["sections"]
        .as_array()
        .unwrap()
        .clone()
}

fn extension(response: &Response, name: &str) -> Value {
    let [error] = response.errors.as_slice() else {
        panic!("one error, not {:?}", response.errors);
    };
    let extensions = serde_json::to_value(error.extensions.as_ref().unwrap()).unwrap();
    extensions[name].clone()
}

fn section(name: &str, applied: u32, already_saved: u32, refused: Value) -> Value {
    json!({
        "section": name,
        "applied": applied,
        "alreadySaved": already_saved,
        "refused": refused,
    })
}

fn skipped(preview: &Value, reason: &str) -> Vec<u64> {
    preview["skipped"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|row| row["reason"] == reason)
        .map(|row| row["count"].as_u64().unwrap())
        .collect()
}

// A folder per name under one that is removed with the test.
fn folder(root: &tempfile::TempDir, name: &str) -> String {
    let path = root.path().join(name);
    std::fs::create_dir_all(&path).unwrap();
    path.canonicalize().unwrap().to_string_lossy().into_owned()
}

#[tokio::test]
async fn client_import_previews_a_sabnzbd_config() {
    let harness = TestHarness::new().await;
    let answer = previewed(
        &harness,
        json!({ "configBase64": encode(SABNZBD) }),
        &[
            "webpass1",
            "7765627061737331",
            "homeadmin",
            "0123456789abcdef",
            "fedcba9876543210",
            "mail-pass-1",
            "push-token-1",
            "feed-key-1",
            "pa,ss#1",
            "block-pass",
            "626c6f636b",
        ],
    )
    .await;

    assert_eq!(answer["client"], "SABNZBD");
    let servers = answer["servers"].as_array().unwrap();
    assert_eq!(servers.len(), 2);
    assert_eq!(servers[0]["displayName"], "Primary");
    assert_eq!(servers[0]["port"], 563);
    assert_eq!(servers[0]["tls"], true);
    assert_eq!(servers[0]["userName"], "reader1");
    assert_eq!(servers[0]["hasPassword"], true);
    assert_eq!(servers[0]["connections"], 30);
    assert_eq!(servers[0]["enabled"], true);
    assert_eq!(servers[0]["alreadySaved"], false);
    assert_eq!(servers[1]["host"], "block.invalid");
    assert_eq!(servers[1]["tls"], false);
    assert_eq!(servers[1]["enabled"], false);
    assert_eq!(
        answer["folders"],
        json!([
            { "kind": "COMPLETE", "path": "/srv/media/complete", "state": "MISSING" },
            { "kind": "INCOMPLETE", "path": "Downloads/incomplete", "state": "MISSING" },
            { "kind": "WATCH", "path": "/srv/media/watch", "state": "MISSING" },
            { "kind": "SCRIPTS", "path": "scripts", "state": "MISSING" },
        ])
    );
    assert_eq!(
        answer["categories"],
        json!([
            {
                "name": "movies", "folder": "/srv/media/complete/movies",
                "folderState": "MISSING", "alreadySaved": false,
            },
            {
                "name": "tv", "folder": "/srv/tv",
                "folderState": "MISSING", "alreadySaved": false,
            },
            {
                "name": "software", "folder": "/srv/media/complete/software",
                "folderState": "MISSING", "alreadySaved": false,
            },
        ])
    );
    assert_eq!(
        answer["limits"],
        json!({ "downloadBytesPerSecond": 10_485_760, "uploadBytesPerSecond": null })
    );
    assert_eq!(
        answer["scripts"],
        json!([
            { "fileName": "check_name.py", "triggers": ["SCAN"], "optionCount": 0, "state": "MISSING" },
            { "fileName": "after.py", "triggers": ["POST_PROCESSING"], "optionCount": 0, "state": "MISSING" },
            { "fileName": "tv.sh", "triggers": ["POST_PROCESSING"], "optionCount": 0, "state": "MISSING" },
        ])
    );
    assert_eq!(answer["torrentSettings"], json!([]));
    // `*`; the optional server; tv's shared folder, priority and
    // post-processing; and software's `None` script, priority and
    // post-processing.
    assert_eq!(skipped(&answer, "NO_WEAVER_SETTING"), [8]);
    assert_eq!(skipped(&answer, "OWN_INTERFACE").len(), 1);
}

#[tokio::test]
async fn client_import_previews_an_nzbget_config() {
    let harness = TestHarness::new().await;
    let answer = previewed(
        &harness,
        json!({ "client": "NZBGET", "configBase64": encode(NZBGET) }),
        &[
            "web-pass-1",
            "web-pass-2",
            "web-pass-3",
            "homeadmin",
            "feed-key-1",
            "pa=ss#1",
            "script-pass-1",
            "script-token-1",
        ],
    )
    .await;

    assert_eq!(answer["client"], "NZBGET");
    let servers = answer["servers"].as_array().unwrap();
    assert_eq!(servers.len(), 2);
    assert_eq!(servers[1]["hasPassword"], false);
    assert_eq!(servers[1]["userName"], Value::Null);
    let folders = answer["folders"].as_array().unwrap();
    assert_eq!(
        folders
            .iter()
            .filter(|folder| folder["kind"] == "SCRIPTS")
            .map(|folder| folder["path"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["/srv/nzbget/scripts", "/opt/more-scripts"]
    );
    assert_eq!(
        answer["categories"],
        json!([
            { "name": "Movies", "folder": null, "folderState": null, "alreadySaved": false },
            {
                "name": "Series", "folder": "/srv/nzbget/completed/tv",
                "folderState": "MISSING", "alreadySaved": false,
            },
        ])
    );
    assert_eq!(answer["limits"]["downloadBytesPerSecond"], 2048 * 1024);
    assert_eq!(
        answer["scripts"],
        json!([
            { "fileName": "TvSort.py", "triggers": ["POST_PROCESSING"], "optionCount": 0, "state": "MISSING" },
            { "fileName": "Notify.py", "triggers": ["POST_PROCESSING"], "optionCount": 4, "state": "MISSING" },
            { "fileName": "Cleaner", "triggers": ["POST_PROCESSING"], "optionCount": 1, "state": "MISSING" },
            { "fileName": "FeedClean.py", "triggers": ["FEED"], "optionCount": 0, "state": "MISSING" },
            { "fileName": "Nightly.sh", "triggers": ["SCHEDULER"], "optionCount": 0, "state": "MISSING" },
        ])
    );
}

#[tokio::test]
async fn client_import_previews_a_qbittorrent_config() {
    let harness = TestHarness::new().await;
    let answer = previewed(
        &harness,
        json!({ "configBase64": encode(QBITTORRENT), "categoriesBase64": encode(CATEGORIES) }),
        &[
            "homeadmin",
            "web-key-1",
            "c2FsdHNhbHQ",
            "d2ViaGFzaA",
            "mail-pass-1",
            "proxy-pass-1",
            "hook-token-1",
        ],
    )
    .await;

    assert_eq!(answer["client"], "QBITTORRENT");
    assert_eq!(answer["servers"], json!([]));
    assert_eq!(answer["scripts"], json!([]));
    assert_eq!(
        answer["limits"],
        json!({
            "downloadBytesPerSecond": 10_240 * 1024,
            "uploadBytesPerSecond": 512 * 1024,
        })
    );
    assert_eq!(
        answer["torrentSettings"],
        json!([
            { "setting": "LISTEN_PORT", "value": "51413" },
            { "setting": "RATIO_LIMIT", "value": "2.5" },
            { "setting": "SEEDING_MINUTES_LIMIT", "value": "10080" },
            { "setting": "INACTIVE_SEEDING_MINUTES_LIMIT", "value": "unlimited" },
            { "setting": "LIMIT_ACTION", "value": "remove with files" },
            { "setting": "LIMIT_MATCH", "value": "any" },
            { "setting": "TEMP_PATH", "value": "/downloads/incomplete" },
            { "setting": "MAX_CONNECTIONS", "value": "unlimited" },
            { "setting": "MAX_UPLOADS", "value": "40" },
            { "setting": "DHT", "value": "false" },
            { "setting": "PEX", "value": "true" },
            { "setting": "LSD", "value": "false" },
            { "setting": "ENCRYPTION", "value": "required" },
        ])
    );
    // The two per-torrent limits and anonymous mode.
    assert_eq!(skipped(&answer, "NO_WEAVER_SETTING"), [3]);
    assert_eq!(skipped(&answer, "EXTERNAL_COMMAND"), [2]);
}

#[tokio::test]
async fn client_import_applies_a_config_once() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let complete = folder(&root, "complete");
    folder(&root, "complete/movies");
    let scripts = folder(&root, "scripts");
    std::fs::write(root.path().join("scripts/after.py"), "print('done')\n").unwrap();
    std::fs::write(root.path().join("a-file"), "").unwrap();
    let missing = root.path().join("absent").to_string_lossy().into_owned();
    let file = root.path().join("a-file").to_string_lossy().into_owned();
    // The first server is switched off, so nothing looks its name up.
    let config = SABNZBD
        .replace("enable = 1\nrequired", "enable = 0\nrequired")
        .replace("/srv/media/complete", &complete)
        .replace("Downloads/incomplete", &missing)
        .replace("/srv/media/watch", &file)
        .replace("script_dir = scripts", &format!("script_dir = {scripts}"));
    let sections = [
        "SCRIPTS",
        "LIMITS",
        "CATEGORIES",
        "FOLDERS",
        "SERVERS",
        "SERVERS",
    ];

    let first = applied(&harness, &config, &sections).await;
    let folders_refused = json!([
        { "name": missing, "code": "FOLDER_MISSING" },
        { "name": file, "code": "NOT_A_FOLDER" },
    ]);
    let scripts_refused = json!([
        { "name": "check_name.py", "code": "SCRIPT_MISSING" },
        { "name": "tv.sh", "code": "SCRIPT_MISSING" },
    ]);
    assert_eq!(
        first,
        [
            section("SERVERS", 2, 0, json!([])),
            section("FOLDERS", 2, 0, folders_refused.clone()),
            section(
                "CATEGORIES",
                3,
                0,
                json!([
                    { "name": "/srv/tv", "code": "FOLDER_MISSING" },
                    { "name": format!("{complete}/software"), "code": "FOLDER_MISSING" },
                ]),
            ),
            section("LIMITS", 1, 0, json!([])),
            section("SCRIPTS", 1, 0, scripts_refused.clone()),
        ]
    );

    {
        let saved = harness.config.read().await;
        assert_eq!(saved.servers.len(), 2);
        assert_eq!(saved.servers[0].username.as_deref(), Some("reader1"));
        assert_eq!(saved.servers[0].password.as_deref(), Some("pa,ss#1"));
        assert!(saved.servers.iter().all(|server| !server.active));
        assert_eq!(saved.complete_dir.as_deref(), Some(complete.as_str()));
        assert_eq!(saved.intermediate_dir, None);
        assert_eq!(saved.watch_folder.path, None);
        assert_eq!(saved.bandwidth.download_bps, Some(10_485_760));
        let folders: Vec<_> = saved
            .categories
            .iter()
            .map(|category| (category.name.as_str(), category.dest_dir.clone()))
            .collect();
        assert_eq!(
            folders,
            [
                ("movies", Some(format!("{complete}/movies"))),
                ("tv", None),
                ("software", None),
            ]
        );
    }
    assert_eq!(
        harness.db.post_processing_script_directory().unwrap(),
        std::path::Path::new(&scripts)
    );
    let jobs = "{ scriptInstances { name script trigger enabled categories } }";
    let made = json!([{
        "name": "after.py", "script": "after.py", "trigger": "POST_PROCESSING",
        "enabled": false, "categories": [],
    }]);
    assert_eq!(
        response_data(&harness.execute(jobs).await)["scriptInstances"],
        made
    );

    let second = applied(&harness, &config, &sections).await;
    assert_eq!(
        second,
        [
            section("SERVERS", 0, 2, json!([])),
            section("FOLDERS", 0, 2, folders_refused),
            section("CATEGORIES", 0, 3, json!([])),
            section("LIMITS", 0, 1, json!([])),
            section("SCRIPTS", 0, 1, scripts_refused),
        ]
    );
    assert_eq!(harness.config.read().await.servers.len(), 2);
    assert_eq!(harness.config.read().await.categories.len(), 3);
    assert_eq!(
        response_data(&harness.execute(jobs).await)["scriptInstances"],
        made
    );

    let answer = previewed(&harness, json!({ "configBase64": encode(&config) }), &[]).await;
    for rows in ["servers", "categories"] {
        for row in answer[rows].as_array().unwrap() {
            assert_eq!(row["alreadySaved"], true, "{row}");
        }
    }
    assert_eq!(answer["scripts"][1]["state"], "ALREADY_ADDED");
}

#[tokio::test]
async fn client_import_finds_a_script_and_keeps_its_options() {
    let harness = TestHarness::new().await;
    let data_dir = std::path::PathBuf::from(harness.config.read().await.data_dir.clone());
    std::fs::create_dir_all(data_dir.join("scripts")).unwrap();
    std::fs::write(data_dir.join("scripts/Notify.py"), "print('done')\n").unwrap();

    let answer = previewed(&harness, json!({ "configBase64": encode(NZBGET) }), &[]).await;
    assert_eq!(answer["scripts"][1]["state"], "FOUND");
    assert_eq!(answer["scripts"][0]["state"], "MISSING");

    let sections = applied(&harness, NZBGET, &["SCRIPTS"]).await;
    assert_eq!(sections[0]["applied"], 1);
    let response = harness
        .execute("{ scriptInstances { name enabled inputs { name value sealed } } }")
        .await;
    assert_no_errors(&response);
    let jobs = response_data(&response)["scriptInstances"].clone();
    assert_eq!(jobs.as_array().unwrap().len(), 1);
    assert_eq!(jobs[0]["name"], "Notify.py");
    assert_eq!(jobs[0]["enabled"], false);
    let inputs = jobs[0]["inputs"].as_array().unwrap();
    assert_eq!(inputs.len(), 4);
    let password = inputs
        .iter()
        .find(|input| input["name"] == "Password")
        .unwrap();
    assert_eq!(password["sealed"], true);
    assert_eq!(password["value"], "");
}

#[tokio::test]
async fn client_import_applies_torrent_settings_once() {
    let harness = TestHarness::new().await;
    let refused = json!([{ "name": "/downloads/incomplete", "code": "FOLDER_MISSING" }]);
    let first = applied(&harness, QBITTORRENT, &["TORRENT_SETTINGS"]).await;
    assert_eq!(first[0]["refused"], refused);
    let applied_count = first[0]["applied"].as_u64().unwrap();
    assert_eq!(
        applied_count + first[0]["alreadySaved"].as_u64().unwrap(),
        12
    );
    let (saved, seeding) = {
        let config = harness.config.read().await;
        (config.torrent.clone(), config.seeding.unwrap())
    };
    assert_eq!(saved.base_port, 51413);
    assert!(!saved.dht);
    assert!(saved.pex);
    assert!(!saved.lsd);
    assert_eq!(saved.connections_limit.count(), None);
    assert_eq!(saved.unchoke_slots_limit.count().unwrap().get(), 40);
    assert_eq!(saved.incomplete_dir, None);
    assert_eq!(seeding.ratio_goal.set(), Some(2.5));
    assert_eq!(seeding.seed_time_goal_minutes.set(), Some(10080));
    assert_eq!(seeding.inactive_goal_minutes.set(), None);

    let second = applied(&harness, QBITTORRENT, &["TORRENT_SETTINGS"]).await;
    assert_eq!(second, [section("TORRENT_SETTINGS", 0, 12, refused)]);
    assert_eq!(harness.config.read().await.torrent, saved);
}

#[tokio::test]
async fn client_import_refuses_a_port_the_environment_pins() {
    let harness = TestHarness::new_with_torrent_port_pin(6999).await;
    let sections = applied(&harness, QBITTORRENT, &["TORRENT_SETTINGS"]).await;
    assert_eq!(
        sections[0]["refused"][0],
        json!({ "name": "51413", "code": "LISTEN_PORT_PINNED" })
    );
    let saved = harness.config.read().await;
    assert_eq!(saved.torrent.base_port, 6999);
    assert_eq!(saved.torrent.unchoke_slots_limit.count().unwrap().get(), 40);
}

#[tokio::test]
async fn client_import_refuses_a_file_that_is_no_config_it_reads() {
    let harness = TestHarness::new().await;
    // Not base64 either: only its length is looked at.
    let too_large = "!".repeat(weaver_server_import::MAX_INPUT_BYTES.div_ceil(3) * 4 + 1);
    for input in [
        json!({ "configBase64": too_large }),
        json!({ "configBase64": encode(QBITTORRENT), "categoriesBase64": too_large }),
    ] {
        let response = preview(&harness, input).await;
        assert_eq!(extension(&response, "code"), "CLIENT_CONFIG_TOO_LARGE");
    }

    let response = preview(&harness, json!({ "configBase64": encode("hello\n") })).await;
    assert_eq!(extension(&response, "code"), "CLIENT_CONFIG_NOT_RECOGNISED");

    let wrong = json!({ "client": "NZBGET", "configBase64": encode(SABNZBD) });
    let response = preview(&harness, wrong).await;
    assert_eq!(extension(&response, "code"), "CLIENT_CONFIG_WRONG_CLIENT");

    let response = preview(&harness, json!({ "configBase64": "!" })).await;
    assert_eq!(extension(&response, "code"), "CLIENT_CONFIG_INVALID");
    assert_eq!(extension(&response, "reason"), "NOT_BASE64");

    let bytes = base64::engine::general_purpose::STANDARD.encode([0xff, 0xfe, 0x00]);
    let response = preview(&harness, json!({ "configBase64": bytes })).await;
    assert_eq!(extension(&response, "code"), "CLIENT_CONFIG_INVALID");
    assert_eq!(extension(&response, "reason"), "NOT_UTF8");
}

#[tokio::test]
async fn client_import_needs_an_admin() {
    let harness = TestHarness::new().await;
    for mutation in [
        r#"mutation { previewClientConfig(input: { configBase64: "" }) { client } }"#,
        r#"mutation { applyClientConfig(input: { configBase64: "" }, sections: []) { sections { applied } } }"#,
    ] {
        let response = harness.execute_as(mutation, CallerScope::Control).await;
        assert_eq!(extension(&response, "code"), "FORBIDDEN");
    }
}
