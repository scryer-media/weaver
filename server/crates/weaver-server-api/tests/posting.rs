// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.
#![recursion_limit = "256"]

mod common;

use std::path::PathBuf;

use async_graphql::Response;
use serde_json::Value;
use weaver_server_api::auth::CallerScope;
use weaver_server_core::posting::PostingService;
use weaver_server_core::posting::store::{NewUploadJob, UploadKind};

use common::{TestHarness, assert_no_errors, response_data};

fn code(response: &Response) -> Option<String> {
    let error = response.errors.first()?;
    let extensions = serde_json::to_value(&error.extensions).ok()?;
    extensions
        .get("code")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

fn service(harness: &TestHarness) -> PostingService {
    harness.posting.clone().expect("a posting service")
}

// The complete folder, with `show/a.bin` in it to post.
async fn complete_with_a_file(harness: &TestHarness) -> PathBuf {
    let complete = PathBuf::from(harness.config.read().await.complete_dir());
    let show = complete.join("show");
    std::fs::create_dir_all(&show).unwrap();
    std::fs::write(show.join("a.bin"), vec![7u8; 4096]).unwrap();
    complete
}

fn create_mutation(base: &std::path::Path, overrides: &str) -> String {
    format!(
        r#"mutation {{ createPostingJob(input: {{
            name: "show", baseDir: {base:?}, inputs: ["show"]{overrides}
        }}) {{ id status }} }}"#,
        base = base.to_str().unwrap(),
    )
}

// Wait for the runner's first look at the queue, so nothing it reads after
// is counted against a query, and rows written beside it are not run.
async fn runner_idle(service: &PostingService) {
    service
        .looks()
        .wait_for(|looks| *looks >= 1)
        .await
        .expect("the runner looks");
}

// `count` jobs written straight to the store, oldest first: their ids.
async fn seed_jobs(service: &PostingService, count: usize) -> Vec<u64> {
    let service = service.clone();
    tokio::task::spawn_blocking(move || {
        (0..count)
            .map(|n| {
                service
                    .store()
                    .create(NewUploadJob {
                        kind: UploadKind::Usenet,
                        name: format!("job {n}"),
                        created_at: 1_700_000_000_000,
                        profile_name: None,
                        base_dir: "/posting".to_owned(),
                        total_bytes: 1,
                        total_articles: 1,
                        staging_bytes: 0,
                        plan_format: 2,
                        plan: vec![0],
                        tags: Vec::new(),
                    })
                    .unwrap()
            })
            .collect()
    })
    .await
    .unwrap()
}

fn page_ids(data: &Value) -> Vec<u64> {
    data["uploadJobs"]["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["id"].as_u64().unwrap())
        .collect()
}

// What only an enabled service takes, refused with `POSTING_DISABLED`.
const REFUSED_WHILE_OFF: [&str; 6] = [
    r#"{ postingPlan(input: { name: "x", baseDir: "/x", inputs: ["a"] }) { fileCount } }"#,
    r#"mutation { createPostingJob(input: { name: "x", baseDir: "/x", inputs: ["a"] }) { id } }"#,
    r#"mutation { resumeUploadJob(id: 1) { id } }"#,
    r#"mutation { savePostingDefaults(settings: { groups: ["a.b"] }) { groups } }"#,
    r#"mutation { savePostingProfile(name: "p", settings: {}) { name } }"#,
    r#"mutation { deletePostingProfile(name: "p") }"#,
];

async fn refused_while_off(harness: &TestHarness) {
    for request in REFUSED_WHILE_OFF {
        let response = harness.execute(request).await;
        assert_eq!(
            code(&response).as_deref(),
            Some("POSTING_DISABLED"),
            "{request}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn posting_off_with_no_job_answers_disabled_and_empty() {
    for harness in [
        TestHarness::new_with_posting(false).await,
        TestHarness::new().await,
    ] {
        let response = harness
            .execute(
                r#"{
                    uploadJobs { items { id } nextAfter }
                    uploadJob(id: 1) { id }
                    postingProfiles { name }
                    postingDefaults { groups }
                }"#,
            )
            .await;
        assert_no_errors(&response);
        let data = response_data(&response);
        assert_eq!(data["uploadJobs"]["items"], serde_json::json!([]));
        assert!(data["uploadJobs"]["nextAfter"].is_null());
        assert!(data["uploadJob"].is_null());
        assert_eq!(data["postingProfiles"], serde_json::json!([]));
        assert!(data["postingDefaults"].is_null());
        refused_while_off(&harness).await;
    }
    // With no service built, a change to a job is refused too.
    let harness = TestHarness::new().await;
    let response = harness
        .execute("mutation { pauseUploadJob(id: 1) { id } }")
        .await;
    assert_eq!(code(&response).as_deref(), Some("POSTING_DISABLED"));
}

// A job left while posting is off is listed, read, paused, cancelled and
// removed; nothing new starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_left_while_posting_is_off_is_listed_and_can_be_stopped() {
    let harness = TestHarness::new_with_posting(false).await;
    let service = service(&harness);
    let ids = seed_jobs(&service, 2).await;
    let (first, second) = (ids[0], ids[1]);

    let response = harness
        .execute(&format!(
            "{{ uploadJobs {{ items {{ id kind status }} }} \
             uploadJob(id: {first}) {{ id kind status }} }}"
        ))
        .await;
    assert_no_errors(&response);
    let data = response_data(&response);
    assert_eq!(page_ids(&data), [second, first]);
    assert_eq!(data["uploadJob"]["status"], "QUEUED");
    assert_eq!(data["uploadJob"]["kind"], "USENET");
    assert_eq!(data["uploadJobs"]["items"][0]["kind"], "USENET");

    let status = |response: &Response, field: &str| {
        assert_no_errors(response);
        response_data(response)[field]["status"].clone()
    };
    let paused = harness
        .execute(&format!(
            "mutation {{ pauseUploadJob(id: {first}) {{ status }} }}"
        ))
        .await;
    assert_eq!(status(&paused, "pauseUploadJob"), "PAUSED");
    let cancelled = harness
        .execute(&format!(
            "mutation {{ cancelUploadJob(id: {first}) {{ status }} }}"
        ))
        .await;
    assert_eq!(status(&cancelled, "cancelUploadJob"), "CANCELLED");
    let removed = harness
        .execute(&format!(
            "mutation {{ removeUploadJob(id: {second}) {{ status }} }}"
        ))
        .await;
    assert_eq!(status(&removed, "removeUploadJob"), "QUEUED");

    let response = harness.execute("{ uploadJobs { items { id } } }").await;
    assert_eq!(page_ids(&response_data(&response)), [first]);
    refused_while_off(&harness).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_with_no_groups_in_any_layer_is_refused_by_code() {
    let harness = TestHarness::new_with_posting(true).await;
    let base = complete_with_a_file(&harness).await;
    let response = harness
        .execute(&create_mutation(
            &base,
            r#", overrides: { from: "poster <p@example.invalid>" }"#,
        ))
        .await;
    assert_eq!(code(&response).as_deref(), Some("POSTING_NO_GROUPS"));
    let response = harness
        .execute(&create_mutation(
            &base,
            r#", overrides: { groups: ["alt.binaries.test"] }"#,
        ))
        .await;
    assert_eq!(code(&response).as_deref(), Some("POSTING_NO_FROM"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_takes_the_saved_defaults_and_keeps_them_frozen() {
    let harness = TestHarness::new_with_posting(true).await;
    let base = complete_with_a_file(&harness).await;
    assert_no_errors(
        &harness
            .execute(
                r#"mutation { savePostingDefaults(settings: {
                    groups: ["alt.binaries.first"], from: "poster <p@example.invalid>"
                }) { groups } }"#,
            )
            .await,
    );

    let plan = harness
        .execute(&format!(
            r#"{{ postingPlan(input: {{ name: "show", baseDir: {base:?}, inputs: ["show"] }}) {{
                fileCount payloadBytes
                settings {{ values {{ groups }} sources {{ field layer }} }}
            }} }}"#,
            base = base.to_str().unwrap(),
        ))
        .await;
    assert_no_errors(&plan);
    let plan = response_data(&plan);
    assert_eq!(plan["postingPlan"]["fileCount"], 1);
    assert_eq!(plan["postingPlan"]["payloadBytes"], 4096);
    let sources = plan["postingPlan"]["settings"]["sources"]
        .as_array()
        .unwrap();
    let layer = |field: &str| {
        sources
            .iter()
            .find(|source| source["field"] == field)
            .map(|source| source["layer"].clone())
            .unwrap()
    };
    assert_eq!(layer("groups"), "DEFAULTS");
    assert_eq!(layer("articleBytes"), "BUILT_IN");

    let created = harness.execute(&create_mutation(&base, "")).await;
    assert_no_errors(&created);
    let id = response_data(&created)["createPostingJob"]["id"]
        .as_u64()
        .unwrap();

    assert_no_errors(
        &harness
            .execute(
                r#"mutation { savePostingDefaults(settings: {
                    groups: ["alt.binaries.second"], from: "other <o@example.invalid>"
                }) { groups } }"#,
            )
            .await,
    );

    let service = service(&harness);
    let saved = tokio::task::spawn_blocking(move || service.store().load_state(id))
        .await
        .unwrap()
        .unwrap()
        .expect("the job's state");
    let plan = weaver_posting::decode_plan(&saved.plan).unwrap();
    assert_eq!(plan.settings.groups, ["alt.binaries.first"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn job_pages_end_at_their_limits() {
    let harness = TestHarness::new_with_posting(true).await;
    let service = service(&harness);
    runner_idle(&service).await;
    let ids = seed_jobs(&service, 201).await;
    let newest_first: Vec<u64> = ids.iter().rev().copied().collect();

    // Not given: 50.
    let data = response_data(
        &harness
            .execute("{ uploadJobs { items { id } nextAfter } }")
            .await,
    );
    assert_eq!(page_ids(&data), newest_first[..50]);
    assert_eq!(data["uploadJobs"]["nextAfter"], newest_first[49]);

    // Past the most: 200, with a next page.
    let data = response_data(
        &harness
            .execute("{ uploadJobs(first: 500) { items { id } nextAfter } }")
            .await,
    );
    assert_eq!(page_ids(&data), newest_first[..200]);
    assert_eq!(data["uploadJobs"]["nextAfter"], newest_first[199]);

    // The last page, exactly full: no next.
    let data = response_data(
        &harness
            .execute(&format!(
                "{{ uploadJobs(first: 1, after: {}) {{ items {{ id }} nextAfter }} }}",
                newest_first[199]
            ))
            .await,
    );
    assert_eq!(page_ids(&data), newest_first[200..]);
    assert!(data["uploadJobs"]["nextAfter"].is_null());

    // By status.
    let data = response_data(
        &harness
            .execute("{ uploadJobs(status: POSTED) { items { id } nextAfter } }")
            .await,
    );
    assert!(page_ids(&data).is_empty());
    let data = response_data(
        &harness
            .execute("{ uploadJobs(first: 200, status: QUEUED) { items { id } nextAfter } }")
            .await,
    );
    assert_eq!(page_ids(&data), newest_first[..200]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_page_is_one_read() {
    let harness = TestHarness::new_with_posting(true).await;
    let service = service(&harness);
    runner_idle(&service).await;
    seed_jobs(&service, 120).await;
    let before = service.store().reads();
    let response = harness
        .execute(
            "{ uploadJobs(first: 100) { items { id name status totalBytes errorCode \
             nzbBlake3 progress { phase postedArticles } } nextAfter } }",
        )
        .await;
    assert_no_errors(&response);
    assert_eq!(page_ids(&response_data(&response)).len(), 100);
    assert_eq!(service.store().reads() - before, 1);
}

// A job's tags, on a page and on its own; a job with none has an empty
// list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_lists_its_tags() {
    let harness = TestHarness::new_with_posting(true).await;
    let service = service(&harness);
    runner_idle(&service).await;
    let plain = seed_jobs(&service, 1).await[0];
    let store = service.store().clone();
    let tagged = tokio::task::spawn_blocking(move || {
        store
            .create(NewUploadJob {
                kind: UploadKind::Usenet,
                name: "tagged".to_owned(),
                created_at: 1_700_000_000_000,
                profile_name: None,
                base_dir: "/posting".to_owned(),
                total_bytes: 1,
                total_articles: 1,
                staging_bytes: 0,
                plan_format: 2,
                plan: vec![0],
                tags: vec!["tv".to_owned(), "Archive".to_owned()],
            })
            .unwrap()
    })
    .await
    .unwrap();

    let before = service.store().reads();
    let response = harness
        .execute(&format!(
            "{{ uploadJobs {{ items {{ id tags }} }} uploadJob(id: {tagged}) {{ tags }} }}"
        ))
        .await;
    assert_no_errors(&response);
    assert_eq!(service.store().reads() - before, 2);
    let data = response_data(&response);
    let items = data["uploadJobs"]["items"].as_array().unwrap();
    let tags_of = |id: u64| {
        items
            .iter()
            .find(|item| item["id"].as_u64() == Some(id))
            .map(|item| item["tags"].clone())
            .unwrap()
    };
    assert_eq!(tags_of(tagged), serde_json::json!(["Archive", "tv"]));
    assert_eq!(tags_of(plain), serde_json::json!([]));
    assert_eq!(
        data["uploadJob"]["tags"],
        serde_json::json!(["Archive", "tv"])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inputs_outside_the_allowed_folders_are_refused() {
    let harness = TestHarness::new_with_posting(true).await;
    let complete = complete_with_a_file(&harness).await;
    let outside = tempfile::TempDir::new().unwrap();
    std::fs::write(outside.path().join("b.bin"), [1u8; 16]).unwrap();
    let outside_base = outside.path().to_str().unwrap().to_owned();
    let defaults =
        r#", overrides: { groups: ["alt.binaries.test"], from: "p <p@example.invalid>" }"#;

    // A base folder outside the complete folder and every category's.
    let response = harness
        .execute_as(
            &format!(
                r#"mutation {{ createPostingJob(input: {{
                    name: "x", baseDir: {outside_base:?}, inputs: ["b.bin"]{defaults}
                }}) {{ id }} }}"#
            ),
            CallerScope::Control,
        )
        .await;
    assert_eq!(code(&response).as_deref(), Some("FORBIDDEN"));

    // An input outside its base folder, by name or by `..`.
    for input in [format!("{outside_base}/b.bin"), "../x".to_owned()] {
        let response = harness
            .execute_as(
                &format!(
                    r#"mutation {{ createPostingJob(input: {{
                        name: "x", baseDir: {base:?}, inputs: [{input:?}]{defaults}
                    }}) {{ id }} }}"#,
                    base = complete.to_str().unwrap(),
                ),
                CallerScope::Control,
            )
            .await;
        assert_eq!(code(&response).as_deref(), Some("INVALID_INPUT"), "{input}");
    }

    // A link inside the base folder to a folder outside it.
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(outside.path(), complete.join("link")).unwrap();
        let response = harness
            .execute_as(
                &format!(
                    r#"mutation {{ createPostingJob(input: {{
                        name: "x", baseDir: {base:?}, inputs: ["link/b.bin"]{defaults}
                    }}) {{ id }} }}"#,
                    base = complete.to_str().unwrap(),
                ),
                CallerScope::Control,
            )
            .await;
        assert_eq!(code(&response).as_deref(), Some("INVALID_INPUT"));
    }

    // Inside, the same caller may make it.
    let response = harness
        .execute_as(&create_mutation(&complete, defaults), CallerScope::Control)
        .await;
    assert_no_errors(&response);
}

// More than 32 tags, or a tag over 64 bytes, is refused with
// `POSTING_PLAN_INVALID`; no job is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn posting_job_tags_past_their_bounds_are_refused() {
    let harness = TestHarness::new_with_posting(true).await;
    let base = complete_with_a_file(&harness).await;
    let quoted = |tags: Vec<String>| {
        tags.iter()
            .map(|tag| format!("{tag:?}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let many = quoted((0..33).map(|n| format!("t{n}")).collect());
    let long = quoted(vec!["x".repeat(65)]);
    for tags in [many, long] {
        let response = harness
            .execute(&create_mutation(
                &base,
                &format!(
                    r#", overrides: {{ groups: ["alt.binaries.test"], from: "p <p@example.invalid>" }}, tags: [{tags}]"#
                ),
            ))
            .await;
        assert_eq!(code(&response).as_deref(), Some("POSTING_PLAN_INVALID"));
    }
    let response = harness.execute("{ uploadJobs { items { id } } }").await;
    assert_eq!(page_ids(&response_data(&response)), Vec::<u64>::new());
}

// Switching posting on when the routes cannot be reloaded saves it off
// again and answers the error: the setting, the live value and the service
// all read off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_posting_switch_goes_back_off_when_its_routes_cannot_be_built() {
    use weaver_server_core::persistence::sql_runtime::SqlRuntime;
    use weaver_server_core::settings::service::SettingsServiceQueries;

    let harness = TestHarness::new_with_posting(false).await;
    assert!(harness.handle.proxy_runtime().is_some());
    // The route reload reads this table; without it the reload fails.
    let datastore = harness.db.datastore();
    SqlRuntime::run_in_transaction(&datastore, "test.drop_egresses", |tx| {
        Box::pin(async move { tx.execute("DROP TABLE egress_interfaces", &[]).await })
    })
    .await
    .unwrap();

    let response = harness
        .execute("mutation { updateSettings(input: { posting: { enabled: true } }) { posting { enabled } } }")
        .await;
    assert!(!response.errors.is_empty());
    assert!(!harness.config.read().await.posting.enabled);
    let db = harness.db.clone();
    let saved = tokio::task::spawn_blocking(move || db.load_config().unwrap().posting.enabled)
        .await
        .unwrap();
    assert!(!saved);
    assert!(!service(&harness).enabled());
    let read = harness
        .execute("{ settings { posting { enabled } } uploadPresence { enabled } }")
        .await;
    assert_no_errors(&read);
    assert_eq!(
        response_data(&read),
        serde_json::json!({
            "settings": { "posting": { "enabled": false } },
            "uploadPresence": { "enabled": false },
        })
    );
}

// A torrent job written straight to the store, with a tracker that holds a
// passkey and a web seed that holds a user, a password and a query.
async fn seed_torrent_job(harness: &TestHarness) -> u64 {
    use weaver_server_core::posting::store::{TorrentJobFormat, TorrentOptions};
    let service = service(harness);
    tokio::task::spawn_blocking(move || {
        service
            .store()
            .create_torrent(
                NewUploadJob {
                    kind: UploadKind::Torrent,
                    name: "show".to_owned(),
                    created_at: 1_700_000_000_000,
                    profile_name: None,
                    base_dir: "/in".to_owned(),
                    total_bytes: 1,
                    total_articles: 4,
                    staging_bytes: 0,
                    plan_format: 1,
                    plan: vec![0],
                    tags: Vec::new(),
                },
                TorrentOptions {
                    source_path: "/in/show".to_owned(),
                    format: TorrentJobFormat::Hybrid,
                    piece_length: 16_384,
                    requested_piece_length: 0,
                    total_pieces: 4,
                    private: true,
                    ignore_dotfiles: false,
                    start_seeding: true,
                },
                weaver_server_core::posting::store::TorrentTexts {
                    trackers: vec![vec!["https://t.test/announce/PASSKEY".to_owned()]],
                    web_seeds: vec!["https://u:p@s.test/f?k=SECRET".to_owned()],
                    comment: Some("made here".to_owned()),
                    source: None,
                },
            )
            .unwrap()
    })
    .await
    .unwrap()
}

// A torrent job is listed while torrents are off, its trackers whole only
// to a caller that may change them and its web seeds' secrets only to an
// admin; it is paused, cancelled and removed through its own service, and a
// resume is refused with `TORRENTS_DISABLED`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_job_left_while_torrents_are_off_is_listed_and_can_be_stopped() {
    let harness = TestHarness::new_with_posting(true).await;
    let id = seed_torrent_job(&harness).await;
    let query = "{ uploadJobs { items { id kind status progress { hashedPieces } \
                 torrent { sourcePath format pieceLength totalPieces private startSeeding \
                 comment trackers webSeeds infoHashV1 torrentLength } } } }";
    let item = |response: &Response| {
        assert_no_errors(response);
        response_data(response)["uploadJobs"]["items"][0].clone()
    };

    let read = item(&harness.execute_as(query, CallerScope::Read).await);
    assert_eq!(read["id"], id);
    assert_eq!(read["kind"], "TORRENT");
    assert_eq!(read["status"], "QUEUED");
    assert!(read["progress"].is_null());
    let torrent = &read["torrent"];
    assert_eq!(torrent["sourcePath"], "/in/show");
    assert_eq!(torrent["format"], "HYBRID");
    assert_eq!(torrent["pieceLength"], 16_384);
    assert_eq!(torrent["totalPieces"], 4);
    assert_eq!(torrent["private"], true);
    assert_eq!(torrent["comment"], "made here");
    assert!(torrent["infoHashV1"].is_null() && torrent["torrentLength"].is_null());
    assert_eq!(
        torrent["trackers"],
        serde_json::json!([["https://t.test:443/…"]])
    );
    assert_eq!(torrent["webSeeds"], serde_json::json!(["https://s.test/f"]));

    let control = item(&harness.execute_as(query, CallerScope::Control).await);
    assert_eq!(
        control["torrent"]["trackers"],
        serde_json::json!([["https://t.test/announce/PASSKEY"]])
    );
    assert_eq!(
        control["torrent"]["webSeeds"],
        serde_json::json!(["https://s.test/f"])
    );
    let admin = item(&harness.execute_as(query, CallerScope::Admin).await);
    assert_eq!(
        admin["torrent"]["webSeeds"],
        serde_json::json!(["https://u:p@s.test/f?k=SECRET"])
    );
    let one = harness
        .execute(&format!(
            "{{ uploadJob(id: {id}) {{ torrent {{ sourcePath }} }} }}"
        ))
        .await;
    assert_no_errors(&one);
    assert_eq!(
        response_data(&one)["uploadJob"]["torrent"]["sourcePath"],
        "/in/show"
    );

    let status = |response: &Response, field: &str| {
        assert_no_errors(response);
        response_data(response)[field]["status"].clone()
    };
    let paused = harness
        .execute(&format!(
            "mutation {{ pauseUploadJob(id: {id}) {{ status }} }}"
        ))
        .await;
    assert_eq!(status(&paused, "pauseUploadJob"), "PAUSED");
    let resumed = harness
        .execute(&format!(
            "mutation {{ resumeUploadJob(id: {id}) {{ status }} }}"
        ))
        .await;
    assert_eq!(code(&resumed).as_deref(), Some("TORRENTS_DISABLED"));
    let cancelled = harness
        .execute(&format!(
            "mutation {{ cancelUploadJob(id: {id}) {{ status }} }}"
        ))
        .await;
    assert_eq!(status(&cancelled, "cancelUploadJob"), "CANCELLED");
    let removed = harness
        .execute(&format!(
            "mutation {{ removeUploadJob(id: {id}) {{ status }} }}"
        ))
        .await;
    assert_eq!(status(&removed, "removeUploadJob"), "CANCELLED");
    let response = harness.execute("{ uploadJobs { items { id } } }").await;
    assert!(page_ids(&response_data(&response)).is_empty());
}

fn torrent_input(source: &std::path::Path) -> String {
    format!(
        r#"{{ sourcePath: {source:?}, trackers: [["https://t.test/announce"]] }}"#,
        source = source.to_str().unwrap(),
    )
}

// While torrents are off a torrent job is neither planned nor made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn torrent_creation_is_refused_while_torrents_are_off() {
    let harness = TestHarness::new_with_posting(true).await;
    let complete = complete_with_a_file(&harness).await;
    let input = torrent_input(&complete.join("show"));
    for request in [
        format!("{{ torrentCreatePlan(input: {input}) {{ pieceCount }} }}"),
        format!("mutation {{ createTorrentJob(input: {input}) {{ id }} }}"),
    ] {
        let response = harness.execute(&request).await;
        assert_eq!(
            code(&response).as_deref(),
            Some("TORRENTS_DISABLED"),
            "{request}"
        );
    }
}

// A control caller names a source inside a folder it may place downloads
// in, and not such a folder itself; a relative source is refused for every
// caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_torrent_source_outside_the_allowed_folders_is_refused() {
    let harness = TestHarness::new_with_posting(true).await;
    let complete = complete_with_a_file(&harness).await;
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("a.bin"), b"data").unwrap();
    for (source, scope, expected) in [
        (
            outside.path().to_path_buf(),
            CallerScope::Control,
            "FORBIDDEN",
        ),
        (complete.clone(), CallerScope::Control, "FORBIDDEN"),
        (
            PathBuf::from("relative/show"),
            CallerScope::Local,
            "INVALID_INPUT",
        ),
        (
            complete.join("../show"),
            CallerScope::Local,
            "INVALID_INPUT",
        ),
    ] {
        let request = format!(
            "mutation {{ createTorrentJob(input: {}) {{ id }} }}",
            torrent_input(&source)
        );
        let response = harness.execute_as(&request, scope).await;
        assert_eq!(code(&response).as_deref(), Some(expected), "{source:?}");
    }
}
