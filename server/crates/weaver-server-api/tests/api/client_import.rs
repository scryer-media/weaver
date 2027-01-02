// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::path::{MAIN_SEPARATOR, Path};

use base64::Engine as _;
use graphql_turbo::{Response, Variables};
use serde_json::{Value, json};
use weaver_server_api::client_import::HomeFolder;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::bandwidth::{ScheduleAction, SpeedLimitChange, SpeedTarget, Weekday};
use weaver_server_core::post_processing::instances::{
    InstanceTrigger, PostProcessingInstancesQueries,
};
use weaver_server_core::post_processing::listing::resolve_script;
use weaver_server_core::post_processing::settings::PostProcessingSettingsQueries;
use weaver_server_core::settings::SettingsSchedulesQueries;

use crate::common::{TestHarness, assert_no_errors, local_request, response_data};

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
    schedules { days time enabled action detail limitBytesPerSec serverName scriptName state }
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

// The home folder of the user running the tests is never asked for.
async fn execute(
    harness: &TestHarness,
    home: Option<&Path>,
    query: &str,
    variables: Value,
) -> Response {
    let request = local_request(query)
        .data(HomeFolder::new(home.map(Path::to_path_buf)))
        .variables(serde_json::from_value::<Variables>(variables).unwrap());
    harness.schema.execute(request).await
}

async fn preview(harness: &TestHarness, input: Value) -> Response {
    execute(harness, None, PREVIEW, json!({ "input": input })).await
}

async fn previewed(harness: &TestHarness, input: Value, secrets: &[&str]) -> Value {
    previewed_at(harness, None, input, secrets).await
}

async fn previewed_at(
    harness: &TestHarness,
    home: Option<&Path>,
    input: Value,
    secrets: &[&str],
) -> Value {
    let response = execute(harness, home, PREVIEW, json!({ "input": input })).await;
    assert_no_errors(&response);
    let answer = response_data(&response)["previewClientConfig"].clone();
    let text = answer.to_string();
    for secret in secrets {
        assert!(!text.contains(secret), "the preview holds {secret}");
    }
    answer
}

async fn applied(harness: &TestHarness, config: &str, sections: &[&str]) -> Vec<Value> {
    applied_at(harness, None, config, sections).await
}

async fn applied_at(
    harness: &TestHarness,
    home: Option<&Path>,
    config: &str,
    sections: &[&str],
) -> Vec<Value> {
    let response = execute(
        harness,
        home,
        APPLY,
        json!({ "input": { "configBase64": encode(config) }, "sections": sections }),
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
    let extensions = serde_json::to_value(error.extensions()).unwrap();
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

fn scheduled(
    days: &[&str],
    time: &str,
    enabled: bool,
    action: &str,
    detail: Option<&str>,
    state: &str,
) -> Value {
    let named = |actions: &[&str]| detail.filter(|_| actions.contains(&action));
    json!({
        "days": days,
        "time": time,
        "enabled": enabled,
        "action": action,
        "detail": detail,
        "limitBytesPerSec": named(&["DOWNLOAD_LIMIT", "UPLOAD_LIMIT"])
            .map(|limit| limit.parse::<u64>().unwrap()),
        "serverName": named(&["SERVER_ON", "SERVER_OFF"]),
        "scriptName": named(&["RUN_SCRIPT"]),
        "state": state,
    })
}

fn states(preview: &Value) -> Vec<&str> {
    preview["schedules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["state"].as_str().unwrap())
        .collect()
}

fn limits(download: Option<u64>, upload: Option<u64>) -> ScheduleAction {
    ScheduleAction::SpeedLimit {
        limits: vec![SpeedLimitChange {
            target: SpeedTarget::Global,
            bytes_per_sec: download,
            upload_bytes_per_sec: upload,
        }],
    }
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
    // The server of the third is saved with the config's servers.
    assert_eq!(
        answer["schedules"],
        json!([
            scheduled(
                &[],
                "03:00",
                true,
                "DOWNLOAD_LIMIT",
                Some("10485760"),
                "CAN_ADD"
            ),
            scheduled(&["MON"], "06:30", true, "RESUME_ALL", None, "CAN_ADD"),
            scheduled(
                &["SAT", "SUN"],
                "22:00",
                false,
                "SERVER_OFF",
                Some("block.invalid"),
                "CAN_ADD",
            ),
            scheduled(
                &[],
                "04:15",
                true,
                "SCAN_WATCH_FOLDER",
                None,
                "NO_WEAVER_ACTION"
            ),
        ])
    );
    assert_eq!(skipped(&answer, "SCHEDULE"), [1]);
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
            "task-key-1",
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
    let schedules = answer["schedules"].as_array().unwrap();
    assert_eq!(schedules.len(), 1 + 24 + 2 + 1);
    assert_eq!(
        schedules[0],
        scheduled(&[], "08:00", true, "PAUSE_DOWNLOAD", None, "CAN_ADD")
    );
    // One that runs every hour is shown at each.
    for (hour, row) in schedules[1..25].iter().enumerate() {
        assert_eq!(
            *row,
            scheduled(
                &[],
                &format!("{hour:02}:30"),
                true,
                "RUN_SCRIPT",
                Some("Nightly.sh"),
                "SCRIPT_MISSING",
            )
        );
    }
    assert_eq!(schedules[26]["time"], "23:30");
    assert_eq!(schedules[26]["detail"], "524288");
    assert_eq!(schedules[26]["limitBytesPerSec"], 524_288);
    assert_eq!(schedules[26]["serverName"], Value::Null);
    assert_eq!(schedules[26]["scriptName"], Value::Null);
    assert_eq!(schedules[27]["action"], "SERVER_OFF");
    assert_eq!(schedules[27]["detail"], schedules[27]["serverName"]);
    assert!(schedules[27]["serverName"].is_string());
    assert_eq!(schedules[27]["limitBytesPerSec"], Value::Null);
    assert_eq!(schedules[27]["scriptName"], Value::Null);
    assert_eq!(schedules[27]["state"], "CAN_ADD");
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
        answer["schedules"],
        json!([
            scheduled(
                &["FRI"],
                "22:00",
                true,
                "DOWNLOAD_LIMIT",
                Some("1048576"),
                "CAN_ADD"
            ),
            scheduled(&["FRI"], "22:00", true, "UPLOAD_LIMIT", None, "CAN_ADD"),
            scheduled(
                &["SAT"],
                "06:30",
                true,
                "DOWNLOAD_LIMIT",
                Some("10485760"),
                "CAN_ADD"
            ),
            scheduled(
                &["SAT"],
                "06:30",
                true,
                "UPLOAD_LIMIT",
                Some("524288"),
                "CAN_ADD"
            ),
        ])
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

    let under = |name: &str| {
        Path::new(&complete)
            .join(name)
            .to_string_lossy()
            .into_owned()
    };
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
                    { "name": under("software"), "code": "FOLDER_MISSING" },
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
                ("movies", Some(under("movies"))),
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

#[tokio::test]
async fn client_import_applies_schedules_once() {
    let harness = TestHarness::new().await;
    // The first server is switched off, so nothing looks its name up.
    let config = SABNZBD.replace("enable = 1\nrequired", "enable = 0\nrequired");
    let no_action = json!({ "name": "scan watch folder", "code": "NO_WEAVER_ACTION" });

    let first = applied(&harness, &config, &["SCHEDULES"]).await;
    assert_eq!(
        first,
        [section(
            "SCHEDULES",
            2,
            0,
            json!([
                { "name": "block.invalid", "code": "SERVER_NOT_SAVED" },
                no_action,
            ]),
        )]
    );
    // Servers are saved before the schedules that name them.
    let second = applied(&harness, &config, &["SCHEDULES", "SERVERS"]).await;
    assert_eq!(second[1], section("SCHEDULES", 1, 2, json!([no_action])));

    let server_id = harness
        .config
        .read()
        .await
        .servers
        .iter()
        .find(|server| server.host == "block.invalid")
        .unwrap()
        .id;
    let saved = harness.db.list_schedules().unwrap();
    let kept: Vec<_> = saved
        .iter()
        .map(|entry| {
            (
                entry.days.as_slice(),
                entry.time.as_str(),
                entry.enabled,
                entry.action.clone(),
            )
        })
        .collect();
    assert_eq!(
        kept,
        [
            (&[][..], "03:00", true, limits(Some(10_485_760), None)),
            (&[Weekday::Mon], "06:30", true, ScheduleAction::Resume),
            (
                &[Weekday::Sat, Weekday::Sun],
                "22:00",
                false,
                ScheduleAction::SetServerActive {
                    server_id,
                    active: false,
                },
            ),
        ]
    );

    let third = applied(&harness, &config, &["SCHEDULES"]).await;
    assert_eq!(third, [section("SCHEDULES", 0, 3, json!([no_action]))]);
    assert_eq!(harness.db.list_schedules().unwrap(), saved);
    let answer = previewed(&harness, json!({ "configBase64": encode(&config) }), &[]).await;
    assert_eq!(
        states(&answer),
        [
            "ALREADY_SAVED",
            "ALREADY_SAVED",
            "ALREADY_SAVED",
            "NO_WEAVER_ACTION",
        ]
    );
}

#[tokio::test]
async fn client_import_puts_both_limits_of_a_moment_in_one_schedule() {
    let harness = TestHarness::new().await;
    let first = applied(&harness, QBITTORRENT, &["SCHEDULES"]).await;
    assert_eq!(first, [section("SCHEDULES", 4, 0, json!([]))]);
    let saved = harness.db.list_schedules().unwrap();
    let kept: Vec<_> = saved
        .iter()
        .map(|entry| (entry.days[0], entry.time.as_str(), entry.action.clone()))
        .collect();
    assert_eq!(
        kept,
        [
            (Weekday::Fri, "22:00", limits(Some(1_048_576), None)),
            (
                Weekday::Sat,
                "06:30",
                limits(Some(10_485_760), Some(524_288))
            ),
        ]
    );
    let second = applied(&harness, QBITTORRENT, &["SCHEDULES"]).await;
    assert_eq!(second, [section("SCHEDULES", 0, 4, json!([]))]);
    assert_eq!(harness.db.list_schedules().unwrap(), saved);
}

#[tokio::test]
async fn client_import_puts_the_times_of_one_action_in_one_schedule() {
    let harness = TestHarness::new().await;
    let config = format!("{NZBGET}\nTask6.Time=05:00, 04:00\nTask6.Command=PauseScan\n");
    let first = applied(&harness, &config, &["SCHEDULES"]).await;
    assert_eq!(first[0]["applied"], 5);
    let saved = harness.db.list_schedules().unwrap();
    let scan = saved
        .iter()
        .find(|entry| entry.action == ScheduleAction::PauseWatchFolderScanning)
        .unwrap();
    assert_eq!(scan.times, ["04:00", "05:00"]);
    // One action at a time of its own for each limit.
    assert_eq!(saved.len(), 4);
}

#[tokio::test]
async fn client_import_saves_a_scheduled_script_with_its_times() {
    let harness = TestHarness::new().await;
    let config = format!(
        "{NZBGET}\nTask6.Time=02:00\nTask6.WeekDays=1\nTask6.Command=Script\nTask6.Param=Notify.py\n"
    );
    let missing = applied(&harness, &config, &["SCHEDULES"]).await;
    let refused = missing[0]["refused"].as_array().unwrap();
    for script in ["Nightly.sh", "Notify.py"] {
        assert!(refused.contains(&json!({ "name": script, "code": "SCRIPT_MISSING" })));
    }
    assert!(harness.db.script_instances().unwrap().is_empty());

    let data_dir = std::path::PathBuf::from(harness.config.read().await.data_dir.clone());
    std::fs::create_dir_all(data_dir.join("scripts")).unwrap();
    std::fs::write(data_dir.join("scripts/Nightly.sh"), "#!/bin/sh\n").unwrap();
    std::fs::write(data_dir.join("scripts/Notify.py"), "print('done')\n").unwrap();
    let sections = applied(&harness, &config, &["SCRIPTS", "SCHEDULES"]).await;
    // One script every hour, and the other at one time.
    assert_eq!(sections[0]["applied"], 25);
    // The other script's job is for after a download.
    assert_eq!(sections[1]["applied"], 1);
    assert_eq!(sections[1]["alreadySaved"], 1);

    let jobs = harness.db.script_instances().unwrap();
    let made: Vec<_> = jobs
        .iter()
        .map(|job| {
            (
                job.name.as_str(),
                job.trigger,
                job.enabled,
                job.schedule.days.as_slice(),
                job.schedule.times.clone(),
                job.inputs.len(),
            )
        })
        .collect();
    let none = Vec::<String>::new();
    assert_eq!(
        made,
        [
            (
                "Nightly.sh",
                InstanceTrigger::Schedule,
                false,
                &[][..],
                vec!["*:30".to_owned()],
                0,
            ),
            (
                "Notify.py",
                InstanceTrigger::Schedule,
                false,
                &[Weekday::Mon],
                vec!["02:00".to_owned()],
                4,
            ),
            (
                "Notify.py",
                InstanceTrigger::PostProcessing,
                false,
                &[],
                none,
                4,
            ),
        ]
    );

    let again = applied(&harness, &config, &["SCRIPTS", "SCHEDULES"]).await;
    for section in &again {
        assert_eq!(section["applied"], 0, "{section}");
    }
    assert_eq!(harness.db.script_instances().unwrap(), jobs);
    let answer = previewed(&harness, json!({ "configBase64": encode(&config) }), &[]).await;
    assert_eq!(states(&answer)[1], "ALREADY_SAVED");
}

#[tokio::test]
async fn client_import_saves_and_counts_every_time_of_an_hourly_schedule() {
    let harness = TestHarness::new().await;
    let config = "MainDir=/example
Task1.Time=*:15
Task1.WeekDays=6,7
Task1.Command=PauseScan
Task2.Time=*:20
Task2.WeekDays=1-7
Task2.Command=FetchFeed
Task2.Param=0
Task3.Time=*:30
Task3.WeekDays=1-7
Task3.Command=Script
Task3.Param=Nightly.sh
";
    let input = json!({ "client": "NZBGET", "configBase64": encode(config) });
    let listed = |answer: &Value, action: &str, state: &str| {
        answer["schedules"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["action"] == action && row["state"] == state)
            .count()
    };
    let data_dir = std::path::PathBuf::from(harness.config.read().await.data_dir.clone());
    std::fs::create_dir_all(data_dir.join("scripts")).unwrap();
    std::fs::write(data_dir.join("scripts/Nightly.sh"), "#!/bin/sh\n").unwrap();

    let before = previewed(&harness, input.clone(), &[]).await;
    assert_eq!(listed(&before, "PAUSE_WATCH_FOLDER", "CAN_ADD"), 24);
    assert_eq!(listed(&before, "FETCH_FEEDS", "NO_WEAVER_ACTION"), 24);
    assert_eq!(listed(&before, "RUN_SCRIPT", "CAN_ADD"), 24);

    let refused = Value::from(vec![
        json!({ "name": "fetch feeds", "code": "NO_WEAVER_ACTION" });
        24
    ]);
    let first = applied(&harness, config, &["SCHEDULES"]).await;
    assert_eq!(first, [section("SCHEDULES", 48, 0, refused.clone())]);
    let saved = harness.db.list_schedules().unwrap();
    let [entry] = saved.as_slice() else {
        panic!("one schedule, not {saved:?}");
    };
    assert_eq!(entry.days, [Weekday::Sat, Weekday::Sun]);
    assert_eq!(entry.action, ScheduleAction::PauseWatchFolderScanning);
    let every_hour: Vec<String> = (0..24).map(|hour| format!("{hour:02}:15")).collect();
    assert_eq!(entry.times, every_hour);

    let second = applied(&harness, config, &["SCHEDULES"]).await;
    assert_eq!(second, [section("SCHEDULES", 0, 48, refused)]);
    assert_eq!(harness.db.list_schedules().unwrap(), saved);
    let after = previewed(&harness, input, &[]).await;
    assert_eq!(listed(&after, "PAUSE_WATCH_FOLDER", "ALREADY_SAVED"), 24);
    assert_eq!(listed(&after, "RUN_SCRIPT", "ALREADY_SAVED"), 24);
}

#[tokio::test]
async fn client_import_lists_or_counts_each_sabnzbd_schedule_line() {
    let harness = TestHarness::new().await;
    let config = r#"[misc]
schedlines = "1 0 3 1234567 pause ", "1 15 4 7 restart ", 1 0 22 1234567 pause_cat tv, 1 0 23 1234567 resume_cat tv, "1 20 4 1234567 prio_sort ", "0 0 4 1234567 shutdown "
"#;
    let input = json!({ "client": "SABNZBD", "configBase64": encode(config) });
    let answer = previewed(&harness, input, &[]).await;
    assert_eq!(states(&answer), ["CAN_ADD"]);
    assert_eq!(skipped(&answer, "SCHEDULE"), [4]);
    // SABnzbd has no `prio_sort`.
    assert_eq!(skipped(&answer, "IGNORED_BY_CLIENT"), [1]);
}

#[tokio::test]
async fn client_import_keeps_the_folders_that_are_set() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let paths = |client: &str| {
        ["complete", "incomplete", "watch", "scripts"]
            .map(|name| folder(&root, &format!("{client}/{name}")))
    };
    let first = paths("one");
    let other = paths("two");
    let sabnzbd = format!(
        "[misc]\ncomplete_dir = {}\ndownload_dir = {}\ndirscan_dir = {}\nscript_dir = {}\n",
        first[0], first[1], first[2], first[3],
    );
    let nzbget = format!(
        "DestDir={}\nInterDir={}\nNzbDir={}\nScriptDir={}\n",
        other[0], other[1], other[2], other[3],
    );

    let sections = applied(&harness, &sabnzbd, &["FOLDERS"]).await;
    assert_eq!(sections, [section("FOLDERS", 4, 0, json!([]))]);

    let input = json!({ "configBase64": encode(&nzbget) });
    let answer = previewed(&harness, input, &[]).await;
    assert_eq!(
        folder_rows(&answer),
        other.each_ref().map(|path| (path.as_str(), "ALREADY_SET"))
    );
    let sections = applied(&harness, &nzbget, &["FOLDERS"]).await;
    let refused = other
        .each_ref()
        .map(|path| json!({ "name": path, "code": "FOLDER_ALREADY_SET" }));
    assert_eq!(sections, [section("FOLDERS", 0, 0, json!(refused))]);
    {
        let config = harness.config.read().await;
        assert_eq!(config.complete_dir.as_deref(), Some(first[0].as_str()));
        assert_eq!(config.intermediate_dir.as_deref(), Some(first[1].as_str()));
        assert_eq!(config.watch_folder.path.as_deref(), Some(first[2].as_str()));
    }
    assert_eq!(
        harness.db.post_processing_script_directory().unwrap(),
        Path::new(&first[3])
    );

    let input = json!({ "configBase64": encode(&sabnzbd) });
    let answer = previewed(&harness, input, &[]).await;
    assert_eq!(
        folder_rows(&answer),
        first.each_ref().map(|path| (path.as_str(), "USABLE"))
    );
    let sections = applied(&harness, &sabnzbd, &["FOLDERS"]).await;
    assert_eq!(sections, [section("FOLDERS", 0, 4, json!([]))]);
}

#[tokio::test]
async fn client_import_keeps_the_torrent_folder_that_is_set() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let kept = folder(&root, "one");
    let other = folder(&root, "two");
    // qBittorrent writes a `\` of a value as two.
    let config =
        |temp: &str| QBITTORRENT.replace("/downloads/incomplete", &temp.replace('\\', "\\\\"));

    let first = applied(&harness, &config(&kept), &["TORRENT_SETTINGS"]).await;
    assert_eq!(first[0]["refused"], json!([]));
    let second = applied(&harness, &config(&other), &["TORRENT_SETTINGS"]).await;
    let refused = json!([{ "name": other, "code": "FOLDER_ALREADY_SET" }]);
    assert_eq!(second, [section("TORRENT_SETTINGS", 0, 12, refused)]);
    assert_eq!(
        harness
            .config
            .read()
            .await
            .torrent
            .incomplete_dir
            .as_deref(),
        Some(Path::new(&kept))
    );
}

// Weaver runs a package under its folder's name, by the file its manifest
// names.
#[tokio::test]
async fn client_import_runs_a_package_by_its_main_file() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let scripts = folder(&root, "scripts");
    for name in ["Cleaner", "Bare", "Broken", "Large"] {
        folder(&root, &format!("scripts/{name}"));
    }
    let write = |name: &str, text: &str| {
        std::fs::write(Path::new(&scripts).join(name), text).unwrap();
    };
    write("Cleaner/main.py", "print('done')\n");
    write(
        "Cleaner/manifest.json",
        &json!({
            "main": "main.py", "name": "Cleaner", "homepage": "", "kind": "POST-PROCESSING",
            "displayName": "Cleaner", "version": "1", "author": "", "license": "",
            "about": "", "queueEvents": "", "taskTime": "", "requirements": [],
            "description": [], "options": [], "commands": [],
        })
        .to_string(),
    );
    write("Bare/main.py", "print('done')\n");
    write("Broken/manifest.json", "{");
    write("Large/manifest.json", &" ".repeat(1024 * 1024 + 1));
    let config = format!(
        "ScriptDir={scripts}\nCategory1.Name=Films\nCategory1.Extensions=Cleaner,Bare,Broken,Large,Absent\nTask1.Time=02:00\nTask1.Command=Script\nTask1.Param=Broken\n"
    );

    let input = json!({ "configBase64": encode(&config) });
    let answer = previewed(&harness, input, &[]).await;
    assert_eq!(
        script_rows(&answer),
        [
            ("Absent", "MISSING"),
            ("Bare", "MISSING"),
            ("Broken", "NOT_VALID"),
            ("Cleaner", "FOUND"),
            ("Large", "NOT_VALID"),
        ]
    );
    assert_eq!(states(&answer), ["SCRIPT_NOT_VALID"]);

    let sections = applied(&harness, &config, &["FOLDERS", "SCRIPTS"]).await;
    assert_eq!(
        sections[1],
        section(
            "SCRIPTS",
            1,
            0,
            json!([
                { "name": "Absent", "code": "SCRIPT_MISSING" },
                { "name": "Bare", "code": "SCRIPT_MISSING" },
                { "name": "Broken", "code": "SCRIPT_NOT_VALID" },
                { "name": "Large", "code": "SCRIPT_NOT_VALID" },
            ])
        )
    );
    let jobs = harness.db.script_instances().unwrap();
    let [job] = jobs.as_slice() else {
        panic!("one job, not {jobs:?}");
    };
    let script = resolve_script(Path::new(&scripts), &job.script).unwrap();
    assert!(script.root.join(script.manifest.entrypoint()).is_file());
    assert_eq!(script.manifest.entrypoint(), "main.py");
}

// The name and the state of each script of a preview.
fn script_rows(preview: &Value) -> Vec<(&str, &str)> {
    preview["scripts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|script| {
            (
                script["fileName"].as_str().unwrap(),
                script["state"].as_str().unwrap(),
            )
        })
        .collect()
}

const NZBGET_HEADER: &str = "#!/bin/sh
### NZBGET POST-PROCESSING/SCHEDULER SCRIPT ###
# Says that a download is done.
### NZBGET POST-PROCESSING/SCHEDULER SCRIPT ###
";

#[tokio::test]
async fn client_import_finds_a_nzbget_script_named_without_its_extension() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let scripts = folder(&root, "scripts");
    let write = |name: &str, text: &str| {
        std::fs::write(Path::new(&scripts).join(name), text).unwrap();
    };
    write("Notify.sh", NZBGET_HEADER);
    // Beside a script of NZBGet's, one it does not read.
    write("Notify.py", "print('done')\n");
    write("Plain.sh", "#!/bin/sh\n");
    let config = format!(
        "ScriptDir={scripts}\nExtensions=Notify,Plain,Absent\nCategory1.Name=Films\nCategory1.Extensions=Notify.sh\nNotify:Level=2\nTask1.Time=02:00\nTask1.Command=Script\nTask1.Param=Notify\n"
    );

    let input = json!({ "configBase64": encode(&config) });
    let answer = previewed(&harness, input.clone(), &[]).await;
    let mut rows = script_rows(&answer);
    rows.sort_unstable();
    assert_eq!(
        rows,
        [
            ("Absent", "MISSING"),
            ("Notify.sh", "FOUND"),
            ("Plain.sh", "FOUND"),
        ]
    );
    assert_eq!(states(&answer), ["CAN_ADD"]);
    assert_eq!(answer["schedules"][0]["detail"], "Notify.sh");

    let sections = applied(&harness, &config, &["FOLDERS", "SCHEDULES", "SCRIPTS"]).await;
    assert_eq!(sections[1], section("SCHEDULES", 1, 0, json!([])));
    assert_eq!(
        sections[2],
        section(
            "SCRIPTS",
            2,
            0,
            json!([{ "name": "Absent", "code": "SCRIPT_MISSING" }])
        )
    );
    let mut made: Vec<_> = harness
        .db
        .script_instances()
        .unwrap()
        .into_iter()
        .map(|job| (job.name, job.script.to_string(), job.inputs.len()))
        .collect();
    made.sort_unstable();
    let job = |name: &str, inputs: usize| (name.to_owned(), name.to_owned(), inputs);
    assert_eq!(
        made,
        [job("Notify.sh", 1), job("Notify.sh", 1), job("Plain.sh", 0)]
    );

    let answer = previewed(&harness, input, &[]).await;
    assert_eq!(states(&answer), ["ALREADY_SAVED"]);
    assert!(script_rows(&answer).contains(&("Notify.sh", "ALREADY_ADDED")));
}

#[tokio::test]
async fn client_import_refuses_a_nzbget_name_two_scripts_have() {
    const REFUSED: &str = "mutation($input: ClientConfigInput!) {
        applyClientConfig(input: $input, sections: [FOLDERS, SCHEDULES, SCRIPTS]) {
            sections { section applied refused { name code candidates } }
        }
    }";
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let scripts = folder(&root, "scripts");
    for name in ["Notify.sh", "Notify.py"] {
        std::fs::write(Path::new(&scripts).join(name), NZBGET_HEADER).unwrap();
    }
    let config = format!(
        "ScriptDir={scripts}\nExtensions=Notify\nTask1.Time=02:00\nTask1.Command=Script\nTask1.Param=Notify\n"
    );
    let input = json!({ "configBase64": encode(&config) });
    let answer = previewed(&harness, input.clone(), &[]).await;
    assert_eq!(script_rows(&answer), [("Notify", "AMBIGUOUS")]);
    assert_eq!(states(&answer), ["SCRIPT_AMBIGUOUS"]);

    let response = execute(&harness, None, REFUSED, json!({ "input": input })).await;
    assert_no_errors(&response);
    let answer = response_data(&response)["applyClientConfig"]["sections"].clone();
    for (place, name) in [(1, "SCHEDULES"), (2, "SCRIPTS")] {
        assert_eq!(
            answer[place],
            json!({
                "section": name,
                "applied": 0,
                "refused": [{ "name": "Notify", "code": "SCRIPT_AMBIGUOUS", "candidates": 2 }],
            })
        );
    }
    assert!(harness.db.script_instances().unwrap().is_empty());

    // The whole file name is one script's.
    let config = config.replace("Notify", "Notify.py");
    let sections = applied(&harness, &config, &["SCRIPTS"]).await;
    assert_eq!(sections[0], section("SCRIPTS", 1, 0, json!([])));
}

#[tokio::test]
async fn client_import_finds_a_nzbget_package_by_its_manifest_name() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let scripts = folder(&root, "scripts");
    let package = folder(&root, "scripts/cleaner-main");
    std::fs::write(Path::new(&package).join("main.py"), "print('done')\n").unwrap();
    std::fs::write(
        Path::new(&package).join("manifest.json"),
        json!({
            "main": "main.py", "name": "Cleaner", "homepage": "", "kind": "POST-PROCESSING",
            "displayName": "Cleaner", "version": "1", "author": "", "license": "",
            "about": "", "queueEvents": "", "taskTime": "", "requirements": [],
            "description": [], "options": [], "commands": [],
        })
        .to_string(),
    )
    .unwrap();
    let config = format!("ScriptDir={scripts}\nExtensions=Cleaner\n");

    let input = json!({ "configBase64": encode(&config) });
    let answer = previewed(&harness, input, &[]).await;
    assert_eq!(script_rows(&answer), [("cleaner-main", "FOUND")]);

    let sections = applied(&harness, &config, &["FOLDERS", "SCRIPTS"]).await;
    assert_eq!(sections[1], section("SCRIPTS", 1, 0, json!([])));
    let jobs = harness.db.script_instances().unwrap();
    let [job] = jobs.as_slice() else {
        panic!("one job, not {jobs:?}");
    };
    assert_eq!(job.name, "cleaner-main");
    assert_eq!(job.script.as_str(), "cleaner-main");

    // SABnzbd names a script by its file.
    let sabnzbd = format!(
        "__version__ = 19\n[misc]\nscript_dir = {scripts}\n[categories]\n[[films]]\nscript = Cleaner\n"
    );
    let input = json!({ "configBase64": encode(&sabnzbd) });
    let answer = previewed(&harness, input, &[]).await;
    assert_eq!(script_rows(&answer), [("Cleaner", "MISSING")]);
}

// The path and the state of each folder of a preview.
fn folder_rows(preview: &Value) -> Vec<(&str, &str)> {
    preview["folders"]
        .as_array()
        .unwrap()
        .iter()
        .map(|folder| {
            (
                folder["path"].as_str().unwrap(),
                folder["state"].as_str().unwrap(),
            )
        })
        .collect()
}

fn category_rows(preview: &Value) -> Vec<(&str, &str)> {
    preview["categories"]
        .as_array()
        .unwrap()
        .iter()
        .map(|category| {
            (
                category["folder"].as_str().unwrap(),
                category["folderState"].as_str().unwrap(),
            )
        })
        .collect()
}

const HOME_NZBGET: &str = "MainDir=~/Downloads
DestDir=${MainDir}/dst
InterDir=${MainDir}/inter
NzbDir=~/nzb
ScriptDir=~/scripts;/opt/absent
Category1.Name=Series
Category1.DestDir=~/series
Category2.Name=Films
Category2.DestDir=films
";

const HOME_SABNZBD: &str = "[misc]
download_dir = Downloads/incomplete
complete_dir = Downloads/complete
dirscan_dir = ~/watch
script_dir = scripts
[categories]
[[films]]
dir = films
[[series]]
dir = ~/series
";

#[tokio::test]
async fn client_import_completes_nzbget_folders_under_the_home_folder() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let home = root.path().canonicalize().unwrap();
    let complete = folder(&root, "Downloads/dst");
    let films = folder(&root, "Downloads/dst/films");
    let incomplete = folder(&root, "Downloads/inter");
    let watch = folder(&root, "nzb");
    let scripts = folder(&root, "scripts");
    let series = folder(&root, "series");
    let input = json!({ "configBase64": encode(HOME_NZBGET) });

    let answer = previewed_at(&harness, Some(&home), input, &[]).await;
    assert_eq!(answer["client"], "NZBGET");
    assert_eq!(
        folder_rows(&answer),
        [
            (complete.as_str(), "USABLE"),
            (&incomplete, "USABLE"),
            (&watch, "USABLE"),
            (&scripts, "USABLE"),
            ("/opt/absent", "MISSING"),
        ]
    );
    assert_eq!(
        category_rows(&answer),
        [(series.as_str(), "USABLE"), (&films, "USABLE")]
    );

    let sections = applied_at(
        &harness,
        Some(&home),
        HOME_NZBGET,
        &["FOLDERS", "CATEGORIES"],
    )
    .await;
    assert_eq!(sections[1], section("CATEGORIES", 2, 0, json!([])));
    {
        let config = harness.config.read().await;
        assert_eq!(config.complete_dir.as_deref(), Some(complete.as_str()));
        assert_eq!(
            config.intermediate_dir.as_deref(),
            Some(incomplete.as_str())
        );
        assert_eq!(
            config
                .categories
                .iter()
                .map(|category| category.dest_dir.as_deref())
                .collect::<Vec<_>>(),
            [Some(series.as_str()), Some(films.as_str())]
        );
    }
    assert_eq!(
        harness.db.post_processing_script_directory().unwrap(),
        Path::new(&scripts)
    );
}

#[tokio::test]
async fn client_import_completes_nzbget_folders_under_the_main_folder() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let home = root.path().canonicalize().unwrap();
    let complete = folder(&root, "nzbget/dst");
    let films = folder(&root, "nzbget/dst/films");
    let watch = folder(&root, "nzb");
    let scripts = folder(&root, "nzbget/scripts");
    let more = folder(&root, "nzbget/more");
    let rest = "DestDir=dst
NzbDir=~/nzb
ScriptDir=scripts;more
Category1.Name=Films
Category1.DestDir=films
";
    let main = folder(&root, "nzbget");
    for (home, main) in [
        (Some(home.as_path()), "~/nzbget"),
        (Some(&home), main.as_str()),
    ] {
        let config = format!("MainDir={main}\n{rest}");
        let input = json!({ "configBase64": encode(&config) });
        let answer = previewed_at(&harness, home, input, &[]).await;
        assert_eq!(
            folder_rows(&answer),
            [
                (complete.as_str(), "USABLE"),
                (&watch, "USABLE"),
                (&scripts, "USABLE"),
                (&more, "USABLE"),
            ]
        );
        assert_eq!(category_rows(&answer), [(films.as_str(), "USABLE")]);
    }

    // A main folder that is not known leaves them as written.
    let input = json!({ "configBase64": encode(&format!("MainDir=~/nzbget\n{rest}")) });
    let answer = previewed(&harness, input, &[]).await;
    assert_eq!(folder_rows(&answer)[0], ("dst", "MISSING"));
}

#[tokio::test]
async fn client_import_completes_sabnzbd_folders_under_the_home_folder() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let home = root.path().canonicalize().unwrap();
    let complete = folder(&root, "Downloads/complete");
    let films = folder(&root, "Downloads/complete/films");
    let incomplete = folder(&root, "Downloads/incomplete");
    let watch = folder(&root, "watch");
    let scripts = folder(&root, "scripts");
    let series = folder(&root, "series");
    let input = json!({ "configBase64": encode(HOME_SABNZBD) });

    let answer = previewed_at(&harness, Some(&home), input, &[]).await;
    assert_eq!(answer["client"], "SABNZBD");
    assert_eq!(
        folder_rows(&answer),
        [
            (complete.as_str(), "USABLE"),
            (&incomplete, "USABLE"),
            (&watch, "USABLE"),
            (&scripts, "USABLE"),
        ]
    );
    assert_eq!(
        category_rows(&answer),
        [(films.as_str(), "USABLE"), (&series, "USABLE")]
    );

    let sections = applied_at(
        &harness,
        Some(&home),
        HOME_SABNZBD,
        &["FOLDERS", "CATEGORIES"],
    )
    .await;
    assert_eq!(sections[1], section("CATEGORIES", 2, 0, json!([])));
    let config = harness.config.read().await;
    assert_eq!(config.complete_dir.as_deref(), Some(complete.as_str()));
    assert_eq!(
        config.intermediate_dir.as_deref(),
        Some(incomplete.as_str())
    );
    assert_eq!(
        config
            .categories
            .iter()
            .map(|category| category.dest_dir.as_deref())
            .collect::<Vec<_>>(),
        [Some(films.as_str()), Some(series.as_str())]
    );
}

#[tokio::test]
async fn client_import_shows_where_a_missing_home_folder_would_be() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let home = root.path().canonicalize().unwrap();
    let at = |name: &str| home.join(name).to_string_lossy().into_owned();
    let input = json!({ "configBase64": encode(HOME_SABNZBD) });

    let answer = previewed_at(&harness, Some(&home), input, &[]).await;
    assert_eq!(
        folder_rows(&answer),
        [
            (at("Downloads/complete").as_str(), "MISSING"),
            (&at("Downloads/incomplete"), "MISSING"),
            (&at("watch"), "MISSING"),
            (&at("scripts"), "MISSING"),
        ]
    );
    assert_eq!(
        category_rows(&answer),
        [
            (at("Downloads/complete/films").as_str(), "MISSING"),
            (&at("series"), "MISSING"),
        ]
    );
}

#[tokio::test]
async fn client_import_keeps_folders_as_written_without_a_home_folder() {
    let harness = TestHarness::new().await;
    let input = json!({ "configBase64": encode(HOME_SABNZBD) });

    let answer = previewed(&harness, input, &[]).await;
    assert_eq!(
        folder_rows(&answer),
        [
            ("Downloads/complete", "MISSING"),
            ("Downloads/incomplete", "MISSING"),
            ("~/watch", "MISSING"),
            ("scripts", "MISSING"),
        ]
    );
    assert_eq!(
        category_rows(&answer),
        [("films", "MISSING"), ("~/series", "MISSING")]
    );
}

#[cfg(not(windows))]
#[tokio::test]
async fn client_import_keeps_the_folders_of_a_windows_config_as_written() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let config = r"[misc]
download_dir = Downloads\incomplete
complete_dir = D:\Downloads
dirscan_dir = \\nas\watch
script_dir = ~
";

    let input = json!({ "client": "SABNZBD", "configBase64": encode(config) });
    let answer = previewed_at(&harness, Some(root.path()), input, &[]).await;
    assert_eq!(
        folder_rows(&answer),
        [
            (r"D:\Downloads", "MISSING"),
            (r"Downloads\incomplete", "MISSING"),
            (r"\\nas\watch", "MISSING"),
            (root.path().to_str().unwrap(), "USABLE"),
        ]
    );
}

// The category `films` of `config`, written on Windows, is shown and saved in
// the folder the path map puts it in: its path there is `there`.
async fn windows_category_is_mapped(config: &str, from: &str, there: &str) {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let base = folder(&root, "base");
    let films = folder(&root, "base/dl/films");
    let map = [(from, base.as_str())];

    let answer = previewed_mapped(&harness, config, &map).await;
    assert_eq!(
        answer["categories"],
        json!([{ "folder": there, "mappedFolder": films, "folderState": "USABLE" }])
    );

    let input = json!({ "configBase64": encode(config), "pathMap": path_map(&map) });
    let variables = json!({ "input": input, "sections": ["CATEGORIES"] });
    let response = execute(&harness, None, APPLY, variables).await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["applyClientConfig"]["sections"],
        json!([section("CATEGORIES", 1, 0, json!([]))])
    );
    let saved = harness.config.read().await;
    assert_eq!(
        saved.categories[0].dest_dir.as_deref(),
        Some(films.as_str())
    );
}

#[tokio::test]
async fn client_import_maps_a_category_of_a_windows_sabnzbd_config() {
    let config = r"[misc]
complete_dir = C:\Usenet\dl
[categories]
[[films]]
dir = films
";
    windows_category_is_mapped(config, r"C:\Usenet", r"C:\Usenet\dl\films").await;
}

#[tokio::test]
async fn client_import_maps_a_category_of_a_windows_nzbget_config() {
    let config = r"MainDir=C:\NZBGet
DestDir=dl
Category1.Name=films
Category1.DestDir=films
";
    windows_category_is_mapped(config, r"C:\NZBGet", r"C:\NZBGet\dl\films").await;
}

// A config as a client in a container writes it.
const CONTAINER_NZBGET: &str = "MainDir=/data
DestDir=${MainDir}/complete
InterDir=/data/incomplete
NzbDir=/drop
ScriptDir=/config/scripts
Category1.Name=Films
Category1.DestDir=films
Category2.Name=Series
Category2.DestDir=/tv
Extensions=Report.py
";

const MAPPED: &str = "mutation($input: ClientConfigInput!) { previewClientConfig(input: $input) {
    folders { path mappedPath state }
    categories { folder mappedFolder folderState }
    scripts { fileName state }
    torrentSettings { setting value mappedPath }
} }";

async fn previewed_mapped(harness: &TestHarness, config: &str, map: &[(&str, &str)]) -> Value {
    let input = json!({ "configBase64": encode(config), "pathMap": path_map(map) });
    let response = execute(harness, None, MAPPED, json!({ "input": input })).await;
    assert_no_errors(&response);
    response_data(&response)["previewClientConfig"].clone()
}

fn path_map(pairs: &[(&str, &str)]) -> Value {
    pairs
        .iter()
        .map(|(from, to)| json!({ "from": from, "to": to }))
        .collect()
}

#[tokio::test]
async fn client_import_saves_folders_where_the_path_map_puts_them() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let data = folder(&root, "data");
    let complete = folder(&root, "data/complete");
    let films = folder(&root, "movies");
    let incomplete = folder(&root, "data/incomplete");
    let watch = folder(&root, "watch");
    let config = folder(&root, "config");
    let scripts = folder(&root, "config/scripts");
    std::fs::write(Path::new(&scripts).join("Report.py"), "").unwrap();
    // The pair that names the most of a path wins, wherever it is in the list.
    let map = [
        ("/data/complete/films", films.as_str()),
        ("/data", data.as_str()),
        ("/drop", watch.as_str()),
        ("/config/", config.as_str()),
    ];

    let answer = previewed_mapped(&harness, CONTAINER_NZBGET, &map).await;
    assert_eq!(
        answer["folders"],
        json!([
            { "path": "/data/complete", "mappedPath": complete, "state": "USABLE" },
            { "path": "/data/incomplete", "mappedPath": incomplete, "state": "USABLE" },
            { "path": "/drop", "mappedPath": watch, "state": "USABLE" },
            { "path": "/config/scripts", "mappedPath": scripts, "state": "USABLE" },
        ])
    );
    assert_eq!(
        answer["categories"],
        json!([
            { "folder": "/data/complete/films", "mappedFolder": films, "folderState": "USABLE" },
            { "folder": "/tv", "mappedFolder": null, "folderState": "MISSING" },
        ])
    );
    assert_eq!(
        answer["scripts"],
        json!([{ "fileName": "Report.py", "state": "FOUND" }])
    );

    let response = execute(
        &harness,
        None,
        APPLY,
        json!({
            "input": { "configBase64": encode(CONTAINER_NZBGET), "pathMap": path_map(&map) },
            "sections": ["FOLDERS", "CATEGORIES"],
        }),
    )
    .await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["applyClientConfig"]["sections"],
        json!([
            section("FOLDERS", 4, 0, json!([])),
            section(
                "CATEGORIES",
                2,
                0,
                json!([{ "name": "/tv", "code": "FOLDER_MISSING" }]),
            ),
        ])
    );
    {
        let saved = harness.config.read().await;
        assert_eq!(saved.complete_dir.as_deref(), Some(complete.as_str()));
        assert_eq!(saved.intermediate_dir.as_deref(), Some(incomplete.as_str()));
        assert_eq!(saved.watch_folder.path.as_deref(), Some(watch.as_str()));
        let categories: Vec<_> = saved
            .categories
            .iter()
            .map(|category| (category.name.as_str(), category.dest_dir.as_deref()))
            .collect();
        assert_eq!(
            categories,
            [("Films", Some(films.as_str())), ("Series", None)]
        );
    }
    assert_eq!(
        harness.db.post_processing_script_directory().unwrap(),
        Path::new(&scripts)
    );

    // What was saved is told by where it is here.
    let answer = previewed_mapped(&harness, CONTAINER_NZBGET, &map).await;
    for row in answer["folders"].as_array().unwrap() {
        assert_eq!(row["state"], "USABLE", "{row}");
    }
}

#[tokio::test]
async fn client_import_maps_no_folder_that_no_pair_is_for() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let here = folder(&root, "here");
    let config = format!(
        "[misc]\ncomplete_dir = {here}\ndownload_dir = /database/incomplete\n[categories]\n[[films]]\ndir = /database/films\n"
    );
    // `/data` is not the start of `/database`.
    let answer = previewed_mapped(&harness, &config, &[("/data", &here)]).await;
    assert_eq!(
        answer["folders"],
        json!([
            { "path": here, "mappedPath": null, "state": "USABLE" },
            { "path": "/database/incomplete", "mappedPath": null, "state": "MISSING" },
        ])
    );
    assert_eq!(
        answer["categories"],
        json!([{ "folder": "/database/films", "mappedFolder": null, "folderState": "MISSING" }])
    );
}

#[tokio::test]
async fn client_import_maps_the_torrent_folder_of_a_qbittorrent_config() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let data = folder(&root, "data");
    let part = folder(&root, "data/part");
    let config = "[BitTorrent]
Session\\DefaultSavePath=/downloads
Session\\TempPath=/downloads/part
Session\\TempPathEnabled=true
";
    let map = [("/downloads", data.as_str())];
    let answer = previewed_mapped(&harness, config, &map).await;
    assert_eq!(
        answer["folders"][0],
        json!({ "path": "/downloads", "mappedPath": data, "state": "USABLE" })
    );
    assert_eq!(
        answer["torrentSettings"],
        json!([{ "setting": "TEMP_PATH", "value": "/downloads/part", "mappedPath": part }])
    );

    let input = json!({ "configBase64": encode(config), "pathMap": path_map(&map) });
    let variables = json!({ "input": input, "sections": ["TORRENT_SETTINGS"] });
    for (applied, already_saved) in [(1, 0), (0, 1)] {
        let response = execute(&harness, None, APPLY, variables.clone()).await;
        assert_no_errors(&response);
        assert_eq!(
            response_data(&response)["applyClientConfig"]["sections"],
            json!([section(
                "TORRENT_SETTINGS",
                applied,
                already_saved,
                json!([])
            )])
        );
    }
    let saved = harness.config.read().await;
    assert_eq!(
        saved.torrent.incomplete_dir.as_deref(),
        Some(Path::new(&part))
    );
}

#[tokio::test]
async fn client_import_refuses_a_path_map_that_is_not_valid() {
    let harness = TestHarness::new().await;
    let root = tempfile::TempDir::new().unwrap();
    let here = folder(&root, "here");
    // The folder may be spelled in the form of Windows that parts a path at
    // its own separator alone.
    let climbs = format!("{here}{MAIN_SEPARATOR}..{MAIN_SEPARATOR}elsewhere");
    let long = format!("/{}", "a".repeat(5000));
    let many = vec![("/data", here.as_str()); 65];
    for (map, reason) in [
        (&[("/data", climbs.as_str())][..], "TO"),
        (&[("/data", "here")], "TO"),
        (&[("/data/../etc", &here)], "FROM"),
        (&[("data", &here)], "FROM"),
        (&[(&long, &here)], "PATH_TOO_LONG"),
        (&many, "TOO_MANY_PAIRS"),
    ] {
        let input = json!({
            "configBase64": encode(CONTAINER_NZBGET),
            "pathMap": path_map(map),
        });
        let variables = json!({ "input": input, "sections": ["FOLDERS"] });
        for query in [PREVIEW, APPLY] {
            let response = execute(&harness, None, query, variables.clone()).await;
            assert_eq!(
                extension(&response, "code"),
                "CLIENT_CONFIG_PATH_MAP_INVALID"
            );
            assert_eq!(extension(&response, "reason"), reason);
        }
    }
}
