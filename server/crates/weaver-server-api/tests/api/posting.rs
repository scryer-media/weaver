// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.

use std::path::PathBuf;
use weaver_server_core::persistence::WriteLabel;

use graphql_turbo::Response;
use serde_json::Value;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::posting::PostingService;
use weaver_server_core::posting::store::{NewUploadJob, PostingCode, UploadErrorCode, UploadKind};

use crate::common::{TestHarness, assert_no_errors, response_data};

fn code(response: &Response) -> Option<String> {
    let error = response.errors.first()?;
    let extensions = serde_json::to_value(error.extensions()).ok()?;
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
                        servers: Vec::new(),
                        password: None,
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

// An ended job shows the distinct articles servers accepted and its real
// totals, which its run stored when it ended, with no run to read them from.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ended_job_shows_its_accepted_articles_and_real_totals() {
    use weaver_server_core::posting::store::{RunTotals, Settle, UploadCounters, UploadStatus};

    let harness = TestHarness::new_with_posting(false).await;
    let service = service(&harness);
    let id = seed_jobs(&service, 1).await[0];
    let store = service.clone();
    tokio::task::spawn_blocking(move || {
        store
            .store()
            .settle(
                id,
                Settle {
                    status: UploadStatus::Failed,
                    settled_at: 1_700_000_001_000,
                    counters: UploadCounters {
                        posted_articles: 6,
                        accepted_articles: 7,
                        ..UploadCounters::default()
                    },
                    totals: Some(RunTotals {
                        bytes: 500,
                        articles: 8,
                    }),
                    error: Some((
                        UploadErrorCode::Unknown("POSTING_PART_FAILED".to_owned()),
                        "refused".to_owned(),
                    )),
                    failure: None,
                    nzb: None,
                },
            )
            .unwrap();
    })
    .await
    .unwrap();
    let response = harness
        .execute(&format!(
            "{{ uploadJob(id: {id}) {{ status acceptedArticles totalBytes totalArticles \
             progress {{ phase }} }} }}"
        ))
        .await;
    assert_no_errors(&response);
    let job = &response_data(&response)["uploadJob"];
    assert_eq!(job["status"], "FAILED");
    assert_eq!(job["acceptedArticles"], 7);
    assert_eq!(job["totalBytes"], 500);
    assert_eq!(job["totalArticles"], 8);
    assert!(job["progress"].is_null());
}

// A failed job answers its reason and the last try of the part it did not
// deliver; each stored text is cut to its bound at write. A job that failed
// with no last try answers its reason alone; one whose last try was of no
// article (a refused login) answers no Message-ID, sends or Message-IDs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_job_answers_its_reason_and_last_try() {
    use weaver_posting::{PostFailureReason, PostStage};
    use weaver_server_core::posting::store::{
        JobFailure, JobFailureReason, LastTry, MAX_FAILURE_FIELD_CHARS, Settle, UploadCounters,
        UploadStatus,
    };

    let harness = TestHarness::new_with_posting(false).await;
    let service = service(&harness);
    let ids = seed_jobs(&service, 3).await;
    let (with_try, without, refused) = (ids[0], ids[1], ids[2]);
    let long_host = "h".repeat(MAX_FAILURE_FIELD_CHARS + 40);
    let store = service.clone();
    let host = long_host.clone();
    tokio::task::spawn_blocking(move || {
        let settle = |failure| Settle {
            status: UploadStatus::Failed,
            settled_at: 1_700_000_001_000,
            counters: UploadCounters::default(),
            totals: None,
            error: Some((PostingCode::PostFailed.into(), "not delivered".to_owned())),
            failure: Some(failure),
            nzb: None,
        };
        store
            .store()
            .settle(
                with_try,
                settle(JobFailure {
                    reason: JobFailureReason::Post(PostFailureReason::Rejected),
                    last_try: Some(LastTry {
                        server: Some(host),
                        message_id: Some("part@example.invalid".to_owned()),
                        stage: PostStage::AwaitingReply,
                        reply_code: Some(441),
                        reply_text: Some("posting failed".to_owned()),
                        sends: Some(2),
                        message_ids: Some(2),
                    }),
                }),
            )
            .unwrap();
        store
            .store()
            .settle(
                refused,
                settle(JobFailure {
                    reason: JobFailureReason::Post(PostFailureReason::ServerRefused),
                    last_try: Some(LastTry {
                        server: Some("news.example.invalid".to_owned()),
                        message_id: None,
                        stage: PostStage::Login,
                        reply_code: Some(481),
                        reply_text: Some("Authentication failed".to_owned()),
                        sends: None,
                        message_ids: None,
                    }),
                }),
            )
            .unwrap();
        store
            .store()
            .settle(
                without,
                settle(JobFailure {
                    reason: JobFailureReason::Post(PostFailureReason::InputChanged),
                    last_try: None,
                }),
            )
            .unwrap();
    })
    .await
    .unwrap();

    let fields = "status errorCode errorReason failedTry { server messageId stage replyCode \
                  replyText sends messageIds }";
    let response = harness
        .execute(&format!(
            "{{ a: uploadJob(id: {with_try}) {{ {fields} }} \
             b: uploadJob(id: {without}) {{ {fields} }} \
             c: uploadJob(id: {refused}) {{ {fields} }} }}"
        ))
        .await;
    assert_no_errors(&response);
    let data = response_data(&response);
    let job = &data["a"];
    assert_eq!(job["status"], "FAILED");
    assert_eq!(job["errorCode"], "POSTING_POST_FAILED");
    assert_eq!(job["errorReason"], "REJECTED");
    let last = &job["failedTry"];
    assert_eq!(
        last["server"].as_str().unwrap(),
        &long_host[..MAX_FAILURE_FIELD_CHARS]
    );
    assert_eq!(last["messageId"], "part@example.invalid");
    assert_eq!(last["stage"], "AWAITING_REPLY");
    assert_eq!(last["replyCode"], 441);
    assert_eq!(last["replyText"], "posting failed");
    assert_eq!(last["sends"], 2);
    assert_eq!(last["messageIds"], 2);
    assert_eq!(data["b"]["errorReason"], "INPUT_CHANGED");
    assert!(data["b"]["failedTry"].is_null());
    let refusal = &data["c"]["failedTry"];
    assert_eq!(refusal["stage"], "LOGIN");
    assert_eq!(refusal["replyCode"], 481);
    assert!(refusal["messageId"].is_null());
    assert!(refusal["sends"].is_null());
    assert!(refusal["messageIds"].is_null());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_with_nothing_set_takes_the_built_in_values() {
    let harness = TestHarness::new_with_posting(true).await;
    let base = complete_with_a_file(&harness).await;
    let plan = harness
        .execute(&format!(
            r#"{{ postingPlan(input: {{ name: "show", baseDir: {base:?}, inputs: ["show"] }}) {{
                settings {{ values {{ groups from recoveryPercent }} sources {{ field layer }} }}
            }} }}"#,
            base = base.to_str().unwrap(),
        ))
        .await;
    assert_no_errors(&plan);
    let settings = &response_data(&plan)["postingPlan"]["settings"];
    assert_eq!(
        settings["values"]["groups"],
        serde_json::json!(["alt.binaries.misc"])
    );
    assert!(settings["values"]["from"].is_null());
    assert_eq!(settings["values"]["recoveryPercent"], 15);
    for source in settings["sources"].as_array().unwrap() {
        assert_eq!(source["layer"], "BUILT_IN", "{source}");
    }
    let built_in = harness
        .execute("{ postingBuiltIn { groups from recoveryPercent } }")
        .await;
    assert_no_errors(&built_in);
    assert_eq!(
        response_data(&built_in)["postingBuiltIn"],
        serde_json::json!({ "groups": ["alt.binaries.misc"], "from": null, "recoveryPercent": 15 })
    );
    let created = harness.execute(&create_mutation(&base, "")).await;
    assert_no_errors(&created);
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
    // By kind, alone or with a status: every seeded job is a Usenet post.
    let data = response_data(
        &harness
            .execute("{ uploadJobs(first: 3, kind: USENET, status: QUEUED) { items { id } } }")
            .await,
    );
    assert_eq!(page_ids(&data), newest_first[..3]);
    let data = response_data(
        &harness
            .execute("{ uploadJobs(kind: TORRENT) { items { id } nextAfter } }")
            .await,
    );
    assert!(page_ids(&data).is_empty());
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
                servers: Vec::new(),
                password: None,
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
    SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, |tx| {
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
async fn seed_torrent_job(harness: &TestHarness, source: &str) -> u64 {
    use weaver_server_core::posting::store::{TorrentJobFormat, TorrentOptions};
    let service = service(harness);
    let source_path = source.to_owned();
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
                    servers: Vec::new(),
                    password: None,
                },
                TorrentOptions {
                    source_path,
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
    set_servers(&harness, vec![posting_server(1, "news.one.invalid", 0)]).await;
    let id = seed_torrent_job(&harness, "/in/show").await;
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
            "{{ uploadJob(id: {id}) {{ torrent {{ sourcePath }} servers \
             postingServers {{ serverId }} renamedFiles {{ count }} }} }}"
        ))
        .await;
    assert_no_errors(&one);
    assert_eq!(
        response_data(&one)["uploadJob"]["torrent"]["sourcePath"],
        "/in/show"
    );
    // It posts to no news server, and its plan is no posting plan.
    let one = &response_data(&one)["uploadJob"];
    assert_eq!(one["servers"], serde_json::json!([]));
    assert!(one["postingServers"].is_null() && one["renamedFiles"].is_null());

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

// A tracker's copy seeds where its job's source lies, so a control caller
// may add one only for a source inside a folder it may place downloads in,
// there or not; an admin may for any. One let through is refused for what
// comes next: torrents are off.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trackers_copy_follows_the_callers_folders() {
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
        (
            outside.path().join("gone"),
            CallerScope::Control,
            "FORBIDDEN",
        ),
        (complete.clone(), CallerScope::Control, "FORBIDDEN"),
        (
            complete.join("show"),
            CallerScope::Control,
            "TORRENTS_DISABLED",
        ),
        (
            complete.join("gone"),
            CallerScope::Control,
            "TORRENTS_DISABLED",
        ),
        (
            outside.path().to_path_buf(),
            CallerScope::Admin,
            "TORRENTS_DISABLED",
        ),
        (
            outside.path().to_path_buf(),
            CallerScope::Local,
            "TORRENTS_DISABLED",
        ),
    ] {
        let id = seed_torrent_job(&harness, source.to_str().unwrap()).await;
        let response = add_tracker_copy(&harness, id, scope).await;
        assert_eq!(
            code(&response).as_deref(),
            Some(expected),
            "{source:?} {scope:?}"
        );
    }
}

async fn add_tracker_copy(harness: &TestHarness, id: u64, scope: CallerScope) -> Response {
    let mut request = graphql_turbo::Request::new(
        "mutation Add($id: Int!, $torrent: Upload!) {
            addTrackerTorrent(id: $id, torrent: $torrent) { outcome }
        }",
    )
    .data(scope)
    .variables(
        serde_json::from_value::<graphql_turbo::Variables>(
            serde_json::json!({ "id": id, "torrent": null }),
        )
        .unwrap(),
    );
    assert!(request.set_upload(
        "variables.torrent",
        graphql_turbo::UploadValue {
            filename: "copy.torrent".to_owned(),
            content_type: None,
            content: b"de".to_vec().into(),
        },
    ));
    harness.schema.execute(request).await
}

// A news server for the posting server lists: active and allowed to post
// unless the test says otherwise.
fn posting_server(id: u32, host: &str, priority: u32) -> weaver_server_core::servers::ServerConfig {
    weaver_server_core::servers::ServerConfig {
        id,
        host: host.to_owned(),
        port: 563,
        tls: true,
        username: Some("user".to_owned()),
        password: Some("secret".to_owned()),
        connections: 4,
        active: true,
        supports_pipelining: false,
        pipelining_depth: None,
        tls_name_mismatch_certificate_der: None,
        posting_allowed: true,
        priority,
        backfill: false,
        retention_days: 0,
        max_download_speed: 0,
        download_quota: weaver_server_core::servers::ServerDownloadQuotaConfig::default(),
        tls_ca_cert: None,
    }
}

async fn set_servers(
    harness: &TestHarness,
    servers: Vec<weaver_server_core::servers::ServerConfig>,
) {
    harness.config.write().await.servers = servers;
}

// A route row saved for `consumer`, failing over by `hold` or not, as the
// settings write it.
async fn save_route(
    harness: &TestHarness,
    consumer: weaver_server_core::proxies::Consumer,
    hold: bool,
) {
    use weaver_server_core::persistence::sql_runtime::{SqlArg, SqlRuntime};
    use weaver_server_core::proxies::{Failover, LegPath, RouteLeg, RoutingPolicy};

    let policy = RoutingPolicy {
        legs: vec![RouteLeg {
            egress_id: 0,
            weight: 100,
            path: LegPath::Direct,
        }],
        failover: if hold {
            Failover::Hold
        } else {
            Failover::Redistribute
        },
        ..RoutingPolicy::default()
    };
    let key = consumer.key();
    let policy = serde_json::to_string(&policy).unwrap();
    let datastore = harness.db.datastore();
    SqlRuntime::run_in_transaction(&datastore, WriteLabel::Test, move |tx| {
        let key = key.clone();
        let policy = policy.clone();
        Box::pin(async move {
            tx.execute(
                "INSERT INTO proxy_routes (consumer, policy) VALUES ({}, {})",
                &[SqlArg::Text(key), SqlArg::Text(policy)],
            )
            .await
        })
    })
    .await
    .unwrap();
}

const SERVERS_WITH_ROUTE: &str = "postingServers { serverId host routeKind \
     route { failover dnsProfileId legs { egressId weight path { kind directFallback } } } }";

async fn plan_servers(harness: &TestHarness, scope: CallerScope) -> Value {
    let base = complete_with_a_file(harness).await;
    let response = harness
        .execute_as(
            &format!(
                r#"{{ postingPlan(input: {{ name: "show", baseDir: {base:?}, inputs: ["show"],
                    overrides: {{ groups: ["alt.binaries.test"], from: "p <p@example.invalid>" }} }}) {{
                    {SERVERS_WITH_ROUTE}
                }} }}"#,
                base = base.to_str().unwrap(),
            ),
            scope,
        )
        .await;
    assert_no_errors(&response);
    response_data(&response)["postingPlan"]["postingServers"].clone()
}

// What `servers` gives for each server's download and posting route, by id.
async fn saved_routes(harness: &TestHarness) -> std::collections::HashMap<u64, (Value, Value)> {
    let response = harness
        .execute(
            "{ servers { id \
             route { failover dnsProfileId legs { egressId weight path { kind directFallback } } } \
             postingRoute { failover dnsProfileId legs { egressId weight path { kind directFallback } } } } }",
        )
        .await;
    assert_no_errors(&response);
    response_data(&response)["servers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|server| {
            (
                server["id"].as_u64().unwrap(),
                (server["route"].clone(), server["postingRoute"].clone()),
            )
        })
        .collect()
}

// A server with a posting route saved: the plan names that route, as
// `Server.postingRoute` reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_names_a_servers_own_posting_route() {
    use weaver_server_core::proxies::Consumer;

    let harness = TestHarness::new_with_posting(true).await;
    set_servers(&harness, vec![posting_server(1, "news.one.invalid", 0)]).await;
    save_route(&harness, Consumer::Post(1), true).await;
    let servers = plan_servers(&harness, CallerScope::Admin).await;
    let routes = saved_routes(&harness).await;
    assert_eq!(servers.as_array().unwrap().len(), 1);
    assert_eq!(servers[0]["serverId"], 1);
    assert_eq!(servers[0]["host"], "news.one.invalid");
    assert_eq!(servers[0]["routeKind"], "POSTING_ROUTE");
    assert_eq!(servers[0]["route"]["failover"], "HOLD");
    assert_eq!(servers[0]["route"], routes[&1].1);
}

// A server with no posting route: the plan names its download route, as
// `Server.route` reads it, saved or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_names_the_download_route_of_a_server_without_a_posting_route() {
    use weaver_server_core::proxies::Consumer;

    let harness = TestHarness::new_with_posting(true).await;
    set_servers(&harness, vec![posting_server(1, "news.one.invalid", 0)]).await;
    let unsaved = plan_servers(&harness, CallerScope::Admin).await;
    assert_eq!(unsaved[0]["routeKind"], "DOWNLOAD_ROUTE");
    assert_eq!(unsaved[0]["route"]["failover"], "REDISTRIBUTE");
    assert_eq!(unsaved[0]["route"], saved_routes(&harness).await[&1].0);

    save_route(&harness, Consumer::Server(1), true).await;
    let saved = plan_servers(&harness, CallerScope::Admin).await;
    assert_eq!(saved[0]["routeKind"], "DOWNLOAD_ROUTE");
    assert_eq!(saved[0]["route"]["failover"], "HOLD");
    assert_eq!(saved[0]["route"], saved_routes(&harness).await[&1].0);
}

// Two servers, one with a posting route and one without, in the order they
// are taken (priority, then id); a server not allowed to post and an
// inactive one are left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_lists_mixed_posting_servers_in_the_order_they_are_taken() {
    use weaver_server_core::proxies::Consumer;

    let harness = TestHarness::new_with_posting(true).await;
    let mut refused = posting_server(3, "news.refused.invalid", 0);
    refused.posting_allowed = false;
    let mut inactive = posting_server(4, "news.inactive.invalid", 0);
    inactive.active = false;
    set_servers(
        &harness,
        vec![
            posting_server(1, "news.one.invalid", 1),
            posting_server(2, "news.two.invalid", 0),
            refused,
            inactive,
        ],
    )
    .await;
    save_route(&harness, Consumer::Post(1), true).await;
    save_route(&harness, Consumer::Post(3), true).await;
    let servers = plan_servers(&harness, CallerScope::Admin).await;
    let routes = saved_routes(&harness).await;
    let servers = servers.as_array().unwrap();
    let ids: Vec<u64> = servers
        .iter()
        .map(|server| server["serverId"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, [2, 1]);
    assert_eq!(servers[0]["host"], "news.two.invalid");
    assert_eq!(servers[0]["routeKind"], "DOWNLOAD_ROUTE");
    assert_eq!(servers[0]["route"], routes[&2].0);
    assert_eq!(servers[1]["host"], "news.one.invalid");
    assert_eq!(servers[1]["routeKind"], "POSTING_ROUTE");
    assert_eq!(servers[1]["route"], routes[&1].1);

    // No server may post: an empty list.
    set_servers(&harness, Vec::new()).await;
    assert_eq!(
        plan_servers(&harness, CallerScope::Admin).await,
        serde_json::json!([])
    );
}

// Below an Admin key the servers and which route each takes are shown, the
// route itself is not, as `servers` answers only an Admin key. A Control
// key's plan and a Read key's job read alike; an Admin key gets the route.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_key_below_admin_sees_the_posting_servers_and_route_kind_but_not_the_route() {
    use weaver_server_core::proxies::Consumer;

    let harness = TestHarness::new_with_posting(true).await;
    set_servers(
        &harness,
        vec![
            posting_server(1, "news.one.invalid", 0),
            posting_server(2, "news.two.invalid", 1),
        ],
    )
    .await;
    save_route(&harness, Consumer::Post(1), true).await;
    let expected = serde_json::json!([
        { "serverId": 1, "host": "news.one.invalid", "routeKind": "POSTING_ROUTE", "route": null },
        { "serverId": 2, "host": "news.two.invalid", "routeKind": "DOWNLOAD_ROUTE", "route": null },
    ]);
    assert_eq!(plan_servers(&harness, CallerScope::Control).await, expected);

    let service = service(&harness);
    runner_idle(&service).await;
    let id = seed_jobs(&service, 1).await[0];
    let read = |scope| {
        let harness = &harness;
        async move {
            let response = harness
                .execute_as(
                    &format!("{{ uploadJob(id: {id}) {{ {SERVERS_WITH_ROUTE} }} }}"),
                    scope,
                )
                .await;
            assert_no_errors(&response);
            response_data(&response)["uploadJob"]["postingServers"].clone()
        }
    };
    assert_eq!(read(CallerScope::Read).await, expected);
    assert_eq!(read(CallerScope::Control).await, expected);
    let admin = read(CallerScope::Admin).await;
    assert_eq!(admin[0]["route"]["failover"], "HOLD");
    assert_eq!(admin[1]["route"]["failover"], "REDISTRIBUTE");
}

// A job that has not settled, made before these fields or after, lists the
// servers by the saved settings now; a settled one answers null, since what
// it used is not stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_settled_job_answers_no_posting_servers() {
    use weaver_server_core::posting::store::{Settle, UploadCounters, UploadStatus};

    let harness = TestHarness::new_with_posting(false).await;
    set_servers(&harness, vec![posting_server(1, "news.one.invalid", 0)]).await;
    let service = service(&harness);
    let ids = seed_jobs(&service, 4).await;
    let store = service.clone();
    let settled = ids[1..].to_vec();
    tokio::task::spawn_blocking(move || {
        for (id, status) in settled.into_iter().zip([
            UploadStatus::Posted,
            UploadStatus::Failed,
            UploadStatus::Cancelled,
        ]) {
            store
                .store()
                .settle(
                    id,
                    Settle {
                        status,
                        settled_at: 1_700_000_001_000,
                        counters: UploadCounters::default(),
                        totals: None,
                        error: None,
                        failure: None,
                        nzb: None,
                    },
                )
                .unwrap();
        }
    })
    .await
    .unwrap();
    let response = harness
        .execute("{ uploadJobs { items { id status postingServers { serverId routeKind } } } }")
        .await;
    assert_no_errors(&response);
    let data = response_data(&response);
    for item in data["uploadJobs"]["items"].as_array().unwrap() {
        if item["id"].as_u64() == Some(ids[0]) {
            assert_eq!(item["status"], "QUEUED");
            assert_eq!(
                item["postingServers"],
                serde_json::json!([{ "serverId": 1, "routeKind": "DOWNLOAD_ROUTE" }])
            );
        } else {
            assert!(item["postingServers"].is_null(), "{item}");
        }
    }
}

// Not asked for, the posting servers read no route; asked for on a page,
// they are read once for the whole page.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn posting_servers_are_read_only_when_asked_for_and_once_a_page() {
    use std::sync::atomic::Ordering;
    use weaver_server_core::proxies::Consumer;

    let harness = TestHarness::new_with_posting(true).await;
    set_servers(
        &harness,
        vec![
            posting_server(1, "news.one.invalid", 0),
            posting_server(2, "news.two.invalid", 0),
        ],
    )
    .await;
    save_route(&harness, Consumer::Post(2), false).await;
    let service = service(&harness);
    runner_idle(&service).await;
    seed_jobs(&service, 100).await;
    let routes = || harness.db.proxy_route_reads.load(Ordering::Relaxed);

    let before = (routes(), service.store().reads());
    let response = harness
        .execute("{ uploadJobs(first: 100) { items { id status } } }")
        .await;
    assert_no_errors(&response);
    assert_eq!(routes(), before.0);
    assert_eq!(service.store().reads() - before.1, 1);

    let before = (routes(), service.store().reads());
    let response = harness
        .execute(&format!(
            "{{ uploadJobs(first: 100) {{ items {{ id {SERVERS_WITH_ROUTE} }} }} }}"
        ))
        .await;
    assert_no_errors(&response);
    assert_eq!(routes() - before.0, 1);
    assert_eq!(service.store().reads() - before.1, 1);
    let data = response_data(&response);
    let items = data["uploadJobs"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 100);
    for item in items {
        assert_eq!(item["postingServers"], items[0]["postingServers"]);
    }
    assert_eq!(items[0]["postingServers"][1]["routeKind"], "POSTING_ROUTE");
}

// An extension of the first error, as the MCP endpoint hands it on.
fn extension(response: &Response, key: &str) -> Value {
    let error = response.errors.first().expect("an error");
    serde_json::to_value(error.extensions()).unwrap()[key].clone()
}

fn choosing_plan(base: &std::path::Path, extra: &str) -> String {
    format!(
        r#"{{ postingPlan(input: {{ name: "show", baseDir: {base:?}, inputs: ["show"]{extra},
            overrides: {{ groups: ["alt.binaries.test"], from: "p <p@example.invalid>" }} }}) {{
            servers postingServers {{ serverId host mayPost }}
        }} }}"#,
        base = base.to_str().unwrap(),
    )
}

// A plan for a job that chose servers lists those servers in its order,
// each with whether it may post now, a server not allowed to post or
// inactive included. A plan that chose none lists every server that may
// post, in the order they are taken, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_lists_the_servers_a_job_chose_in_its_order() {
    let harness = TestHarness::new_with_posting(true).await;
    let mut refused = posting_server(3, "news.refused.invalid", 0);
    refused.posting_allowed = false;
    let mut inactive = posting_server(4, "news.inactive.invalid", 0);
    inactive.active = false;
    set_servers(
        &harness,
        vec![
            posting_server(1, "news.one.invalid", 0),
            posting_server(2, "news.two.invalid", 1),
            refused,
            inactive,
        ],
    )
    .await;
    let base = complete_with_a_file(&harness).await;

    let plan = harness
        .execute_as(
            &choosing_plan(&base, ", servers: [4, 3, 2]"),
            CallerScope::Control,
        )
        .await;
    assert_no_errors(&plan);
    let plan = &response_data(&plan)["postingPlan"];
    assert_eq!(plan["servers"], serde_json::json!([4, 3, 2]));
    assert_eq!(
        plan["postingServers"],
        serde_json::json!([
            { "serverId": 4, "host": "news.inactive.invalid", "mayPost": false },
            { "serverId": 3, "host": "news.refused.invalid", "mayPost": false },
            { "serverId": 2, "host": "news.two.invalid", "mayPost": true },
        ])
    );

    for extra in ["", ", servers: []"] {
        let plan = harness
            .execute_as(&choosing_plan(&base, extra), CallerScope::Control)
            .await;
        assert_no_errors(&plan);
        let plan = &response_data(&plan)["postingPlan"];
        assert_eq!(plan["servers"], serde_json::json!([]));
        assert_eq!(
            plan["postingServers"],
            serde_json::json!([
                { "serverId": 1, "host": "news.one.invalid", "mayPost": true },
                { "serverId": 2, "host": "news.two.invalid", "mayPost": true },
            ])
        );
    }
}

// A server listed twice, or one with no server, is refused at the plan, at
// the create and at a profile save, with POSTING_SERVERS_INVALID, a reason
// and the server it names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_or_repeated_server_is_refused_by_code_and_reason() {
    let harness = TestHarness::new_with_posting(true).await;
    set_servers(&harness, vec![posting_server(1, "news.one.invalid", 0)]).await;
    let base = complete_with_a_file(&harness).await;
    for (servers, reason, id) in [
        ("[9]", "SERVER_UNKNOWN", 9),
        ("[1, 1]", "SERVER_REPEATED", 1),
    ] {
        let extra = format!(", servers: {servers}");
        for response in [
            harness.execute(&choosing_plan(&base, &extra)).await,
            harness
                .execute(&create_mutation(
                    &base,
                    &format!(
                        r#"{extra}, overrides: {{ groups: ["alt.binaries.test"], from: "p <p@example.invalid>" }}"#
                    ),
                ))
                .await,
        ] {
            assert_eq!(code(&response).as_deref(), Some("POSTING_SERVERS_INVALID"));
            assert_eq!(extension(&response, "reason"), reason);
            assert_eq!(extension(&response, "serverId"), id);
        }
    }
    let response = harness
        .execute(
            r#"mutation { savePostingProfile(name: "p", settings: {}, servers: [1, 1]) { name } }"#,
        )
        .await;
    assert_eq!(code(&response).as_deref(), Some("POSTING_SERVERS_INVALID"));
    assert_eq!(extension(&response, "reason"), "SERVER_REPEATED");
    let response = harness.execute("{ uploadJobs { items { id } } }").await;
    assert_eq!(
        response_data(&response)["uploadJobs"]["items"],
        serde_json::json!([])
    );
}

// PAR3 is posted only beside PAR2: a plan and a job that ask for PAR3
// alone are refused with `POSTING_SETTINGS_INVALID`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn par3_alone_is_refused() {
    let harness = TestHarness::new_with_posting(true).await;
    let base = complete_with_a_file(&harness).await;
    let overrides = r#", overrides: { groups: ["alt.binaries.test"], from: "p <p@example.invalid>", recovery: PAR_3 }"#;
    let plan = format!(
        r#"{{ postingPlan(input: {{ name: "show", baseDir: {base:?}, inputs: ["show"]{overrides} }}) {{ renamedFiles {{ count }} }} }}"#,
        base = base.to_str().unwrap(),
    );
    let response = harness.execute(&plan).await;
    assert_eq!(code(&response).as_deref(), Some("POSTING_SETTINGS_INVALID"));
    let response = harness.execute(&create_mutation(&base, overrides)).await;
    assert_eq!(code(&response).as_deref(), Some("POSTING_SETTINGS_INVALID"));
}

// Names PAR3 does not take are cleaned in the PAR3 set and posted as they
// are: the plan lists the first 20 with their reasons and counts all of
// them, and so does the job made, read on its own; a page of jobs reads no
// plan and answers null. The names are ones Windows does not take either,
// so no file there has one.
#[cfg(not(windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn renamed_files_are_listed_and_counted() {
    let harness = TestHarness::new_with_posting(true).await;
    let base = complete_with_a_file(&harness).await;
    for at in 0..23 {
        std::fs::write(base.join(format!("show/q?{at:02}.bin")), b"x").unwrap();
    }
    let overrides = r#", overrides: { groups: ["alt.binaries.test"], from: "p <p@example.invalid>", recovery: PAR_2_AND_PAR_3 }"#;
    let expected: Vec<Value> = (0..20)
        .map(|at| {
            serde_json::json!({
                "from": format!("q?{at:02}.bin"),
                "to": format!("q?{at:02}.bin"),
                "setName": format!("q_{at:02}.bin"),
                "reasons": ["NOT_ALLOWED_IN_PAR3"],
            })
        })
        .collect();
    let renamed = "renamedFiles { listed { from to setName reasons } count }";
    let plan = format!(
        r#"{{ postingPlan(input: {{ name: "show", baseDir: {base:?}, inputs: ["show"]{overrides} }}) {{ {renamed} }} }}"#,
        base = base.to_str().unwrap(),
    );
    let response = harness.execute(&plan).await;
    assert_no_errors(&response);
    let listed = &response_data(&response)["postingPlan"]["renamedFiles"];
    assert_eq!(listed["listed"], serde_json::json!(expected));
    assert_eq!(listed["count"], 23);

    let response = harness.execute(&create_mutation(&base, overrides)).await;
    assert_no_errors(&response);
    let id = response_data(&response)["createPostingJob"]["id"]
        .as_u64()
        .unwrap();
    let response = harness
        .execute(&format!("{{ uploadJob(id: {id}) {{ {renamed} }} }}"))
        .await;
    assert_no_errors(&response);
    let listed = &response_data(&response)["uploadJob"]["renamedFiles"];
    assert_eq!(listed["listed"], serde_json::json!(expected));
    assert_eq!(listed["count"], 23);

    let response = harness
        .execute(&format!("{{ uploadJobs {{ items {{ id {renamed} }} }} }}"))
        .await;
    assert_no_errors(&response);
    let items = &response_data(&response)["uploadJobs"]["items"];
    assert_eq!(items[0]["id"], id);
    assert!(items[0]["renamedFiles"].is_null());
}

// A plan of a folder with a subfolder: its files post under their bare
// names, a name another folder holds too gaining ` (2)`, the folders are
// said to go with no recovery set to keep them, and the operating system's
// own files are listed as left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_plan_says_what_it_leaves_out_and_which_folders_go() {
    let harness = TestHarness::new_with_posting(true).await;
    let base = complete_with_a_file(&harness).await;
    std::fs::create_dir_all(base.join("show/sub")).unwrap();
    std::fs::write(base.join("show/sub/a.bin"), b"other").unwrap();
    std::fs::write(base.join("show/.DS_Store"), b"metadata").unwrap();
    let base = base.to_str().unwrap();
    let query = |recovery: &str| {
        format!(
            r#"{{ postingPlan(input: {{ name: "show", baseDir: {base:?}, inputs: ["show"], overrides: {{ groups: ["alt.binaries.test"], from: "p <p@example.invalid>", recovery: {recovery} }} }}) {{
                renamedFiles {{ listed {{ from to setName reasons }} count }}
                leftOutFiles {{ listed {{ path reason }} count }}
                filesInFolders foldersNotCarried
            }} }}"#
        )
    };
    let response = harness.execute(&query("NONE")).await;
    assert_no_errors(&response);
    let plan = &response_data(&response)["postingPlan"];
    assert_eq!(
        plan["renamedFiles"],
        serde_json::json!({
            "listed": [{
                "from": "sub/a.bin",
                "to": "a (2).bin",
                "setName": "sub/a.bin",
                "reasons": ["SAME_NAME_IN_ANOTHER_FOLDER"],
            }],
            "count": 1,
        })
    );
    assert_eq!(
        plan["leftOutFiles"],
        serde_json::json!({
            "listed": [{ "path": ".DS_Store", "reason": "OS_METADATA" }],
            "count": 1,
        })
    );
    assert_eq!(plan["filesInFolders"], true);
    assert_eq!(plan["foldersNotCarried"], true);

    let response = harness.execute(&query("PAR_2")).await;
    assert_no_errors(&response);
    let plan = &response_data(&response)["postingPlan"];
    assert_eq!(plan["filesInFolders"], true);
    assert_eq!(plan["foldersNotCarried"], false);
}

// A profile keeps its servers, and a job made from it takes them unless it
// gives its own. A server deleted later stays on the profile and the job:
// the job lists only the servers that remain, and a plan from the profile
// is refused naming the deleted one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_profiles_servers_are_kept_and_taken_by_its_jobs() {
    let harness = TestHarness::new_with_posting(true).await;
    set_servers(
        &harness,
        vec![
            posting_server(1, "news.one.invalid", 0),
            posting_server(2, "news.two.invalid", 0),
        ],
    )
    .await;
    let base = complete_with_a_file(&harness).await;
    let saved = harness
        .execute(
            r#"mutation { savePostingProfile(name: "chosen", settings: {
                groups: ["alt.binaries.test"], from: "p <p@example.invalid>"
            }, servers: [2, 1]) { name servers } }"#,
        )
        .await;
    assert_no_errors(&saved);
    assert_eq!(
        response_data(&saved)["savePostingProfile"]["servers"],
        serde_json::json!([2, 1])
    );
    let profiles = harness
        .execute("{ postingProfiles { name servers } }")
        .await;
    assert_eq!(
        response_data(&profiles)["postingProfiles"],
        serde_json::json!([{ "name": "chosen", "servers": [2, 1] }])
    );

    let create = |extra: &str| create_mutation(&base, &format!(r#", profile: "chosen"{extra}"#));
    let made = harness.execute(&create("")).await;
    assert_no_errors(&made);
    let taken = response_data(&made)["createPostingJob"]["id"]
        .as_u64()
        .unwrap();
    let made = harness.execute(&create(", servers: []")).await;
    assert_no_errors(&made);
    let every = response_data(&made)["createPostingJob"]["id"]
        .as_u64()
        .unwrap();

    let job = |id: u64| {
        let harness = &harness;
        async move {
            let response = harness
                .execute(&format!(
                    "{{ uploadJob(id: {id}) {{ servers postingServers {{ serverId mayPost }} }} }}"
                ))
                .await;
            assert_no_errors(&response);
            response_data(&response)["uploadJob"].clone()
        }
    };
    assert_eq!(
        job(taken).await,
        serde_json::json!({
            "servers": [2, 1],
            "postingServers": [
                { "serverId": 2, "mayPost": true },
                { "serverId": 1, "mayPost": true },
            ],
        })
    );
    assert_eq!(job(every).await["servers"], serde_json::json!([]));

    // Server 2 is deleted.
    set_servers(&harness, vec![posting_server(1, "news.one.invalid", 0)]).await;
    assert_eq!(
        job(taken).await,
        serde_json::json!({
            "servers": [2, 1],
            "postingServers": [{ "serverId": 1, "mayPost": true }],
        })
    );
    let profiles = harness.execute("{ postingProfiles { servers } }").await;
    assert_eq!(
        response_data(&profiles)["postingProfiles"][0]["servers"],
        serde_json::json!([2, 1])
    );
    let plan = harness
        .execute(&choosing_plan(&base, r#", profile: "chosen""#))
        .await;
    assert_eq!(code(&plan).as_deref(), Some("POSTING_SERVERS_INVALID"));
    assert_eq!(extension(&plan, "reason"), "SERVER_UNKNOWN");
    assert_eq!(extension(&plan, "serverId"), 2);
}

// On a server without uploads posting cannot be turned on, nothing sent with
// that is saved, and upload presence says there are none.
#[tokio::test]
async fn posting_is_not_turned_on_without_uploads() {
    let harness = TestHarness::new_with_posting(false).await;
    let ask = |query: &str| {
        graphql_turbo::Request::new(query)
            .data(CallerScope::Local)
            .data(weaver_server_core::posting::UploadActivity::new(false))
    };
    let refused = harness
        .schema
        .execute(ask(
            "mutation { updateSettings(input: { posting: { enabled: true }, maxRetries: 9 }) { maxRetries } }",
        ))
        .await;
    assert_eq!(code(&refused).as_deref(), Some("UPLOADS_UNAVAILABLE"));
    let read = harness
        .schema
        .execute(ask(
            "{ settings { maxRetries posting { enabled } } uploadPresence { available enabled } }",
        ))
        .await;
    assert_no_errors(&read);
    let data = response_data(&read);
    assert_eq!(data["settings"]["maxRetries"], 3);
    assert_eq!(data["settings"]["posting"]["enabled"], false);
    assert_eq!(data["uploadPresence"]["available"], false);
    // Off is where it already is, and saves.
    let off = harness
        .schema
        .execute(ask(
            "mutation { updateSettings(input: { posting: { enabled: false }, maxRetries: 9 }) { maxRetries } }",
        ))
        .await;
    assert_no_errors(&off);
    assert_eq!(response_data(&off)["updateSettings"]["maxRetries"], 9);
}

fn reason(response: &Response) -> Option<String> {
    let error = response.errors.first()?;
    let extensions = serde_json::to_value(error.extensions()).ok()?;
    extensions
        .get("reason")
        .and_then(Value::as_str)
        .map(str::to_owned)
}

// A Control key makes a password; a Read key may not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_control_key_makes_an_archive_password() {
    let harness = TestHarness::new_with_posting(true).await;
    let made = harness
        .execute_as("{ newArchivePassword }", CallerScope::Control)
        .await;
    assert_no_errors(&made);
    let password = response_data(&made)["newArchivePassword"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(password.len(), 32);
    assert!(password.bytes().all(|byte| byte.is_ascii_alphanumeric()));
    let read = harness
        .execute_as("{ newArchivePassword }", CallerScope::Read)
        .await;
    assert_eq!(code(&read).as_deref(), Some("FORBIDDEN"));
}

// A 7z job takes a password; every key sees that it has one and where it
// is given, an Admin key alone reads it, and a page never does. A job
// that posts its files as they are refuses one, with its reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_archive_password_is_read_by_an_admin_key_only() {
    let harness = TestHarness::new_with_posting(true).await;
    let base = complete_with_a_file(&harness).await;
    let refused = harness
        .execute_as(
            &create_mutation(&base, r#", archivePassword: "secret""#),
            CallerScope::Control,
        )
        .await;
    assert_eq!(code(&refused).as_deref(), Some("POSTING_PASSWORD_INVALID"));
    assert_eq!(reason(&refused).as_deref(), Some("NEEDS_7Z"));
    let empty = harness
        .execute_as(
            &create_mutation(
                &base,
                r#", overrides: { packaging: SEVEN_Z }, archivePassword: """#,
            ),
            CallerScope::Control,
        )
        .await;
    assert_eq!(reason(&empty).as_deref(), Some("EMPTY"));

    let created = harness
        .execute_as(
            &create_mutation(
                &base,
                r#", overrides: { packaging: SEVEN_Z }, archivePassword: "secret", passwordInNzb: false"#,
            ),
            CallerScope::Control,
        )
        .await;
    assert_no_errors(&created);
    let id = response_data(&created)["createPostingJob"]["id"]
        .as_u64()
        .unwrap();
    let query =
        format!("{{ uploadJob(id: {id}) {{ hasArchivePassword passwordInNzb archivePassword }} }}");
    let admin = harness.execute_as(&query, CallerScope::Admin).await;
    assert_no_errors(&admin);
    assert_eq!(
        response_data(&admin)["uploadJob"],
        serde_json::json!({
            "hasArchivePassword": true,
            "passwordInNzb": false,
            "archivePassword": "secret",
        })
    );
    for scope in [CallerScope::Read, CallerScope::Control] {
        let refused = harness.execute_as(&query, scope).await;
        assert_eq!(code(&refused).as_deref(), Some("FORBIDDEN"), "{scope:?}");
        let shown = harness
            .execute_as(
                &format!("{{ uploadJob(id: {id}) {{ hasArchivePassword passwordInNzb }} }}"),
                scope,
            )
            .await;
        assert_no_errors(&shown);
        assert_eq!(
            response_data(&shown)["uploadJob"]["hasArchivePassword"],
            true
        );
    }
    let page = harness
        .execute_as(
            "{ uploadJobs { items { id archivePassword } } }",
            CallerScope::Admin,
        )
        .await;
    assert_no_errors(&page);
    assert!(response_data(&page)["uploadJobs"]["items"][0]["archivePassword"].is_null());
}

// A base folder on a share is taken where it lies in the complete folder or
// a category's, and kept as the share's text for it. Anywhere else, or with
// an input outside it, it is refused as a local one is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_base_folder_on_a_share_is_checked_by_where_it_lies() {
    use weaver_server_core::categories::CategoryConfig;
    use weaver_server_disk::store::test_shares::TestShare;
    use weaver_server_disk::store::{Disk, OpenMode};

    let share = TestShare::installed(1 << 20);
    for folder in ["complete", "books", "complete-not", "elsewhere"] {
        let show = share.root().join(folder).join("show");
        Disk::local().create_dir_all(show.clone()).await.unwrap();
        let file = Disk::local()
            .open(show.join("a.bin"), OpenMode::CreateNew)
            .await
            .unwrap();
        tokio::task::spawn_blocking(move || file.write_all_at(0, &[7; 4096]).unwrap())
            .await
            .unwrap();
    }
    let harness = TestHarness::new_with_posting(true).await;
    {
        let mut config = harness.config.write().await;
        config.complete_dir = Some("/smb/nas/Media/complete".to_owned());
        let mut books = CategoryConfig::named("books".to_owned());
        books.dest_dir = Some("/smb/nas/Media/books".to_owned());
        config.categories = vec![books];
    }
    let mutation = |base: &str, input: &str| {
        format!(
            r#"mutation {{ createPostingJob(input: {{
                name: "show", baseDir: {base:?}, inputs: [{input:?}],
                overrides: {{ groups: ["alt.binaries.test"], from: "p <p@example.invalid>" }}
            }}) {{ id }} }}"#
        )
    };

    for (base, input) in [
        ("/smb/nas/Media/complete", "show"),
        ("/smb/nas/Media/complete/show", "./a.bin"),
        ("/smb/nas/Media/complete/show", "."),
        ("/smb/nas/Media/books", "/smb/nas/Media/books/show/a.bin"),
    ] {
        let response = harness
            .execute_as(&mutation(base, input), CallerScope::Control)
            .await;
        assert_no_errors(&response);
        let id = response_data(&response)["createPostingJob"]["id"]
            .as_u64()
            .unwrap();
        let service = service(&harness);
        let row = service.job(id).await.unwrap().unwrap();
        assert_eq!(row.base_dir, base);
        assert!(row.total_bytes >= 4096);
    }

    for (base, input, expected) in [
        ("/smb/nas/Media/elsewhere", "show", "FORBIDDEN"),
        ("/smb/nas/Media/complete-not", "show", "FORBIDDEN"),
        ("/smb/nas/Media", "complete/show", "FORBIDDEN"),
        ("/smb/nas/Media/complete/gone", "show", "INVALID_INPUT"),
        ("/smb/nas/Media/complete/show/a.bin", ".", "INVALID_INPUT"),
        ("/smb/nas/Media/complete/../books", "show", "INVALID_INPUT"),
        ("/smb/nas/Media/complete", "../books/show", "INVALID_INPUT"),
        (
            "/smb/nas/Media/complete",
            "/smb/nas/Media/books/show",
            "INVALID_INPUT",
        ),
        ("/smb/nas/Media/complete", "/show", "INVALID_INPUT"),
    ] {
        let response = harness
            .execute_as(&mutation(base, input), CallerScope::Control)
            .await;
        assert_eq!(code(&response).as_deref(), Some(expected), "{base} {input}");
    }

    // An administrator may post from any folder, as on this machine.
    let response = harness
        .execute(&mutation("/smb/nas/Media/elsewhere", "show"))
        .await;
    assert_no_errors(&response);
}
