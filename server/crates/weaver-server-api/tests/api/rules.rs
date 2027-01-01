// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use graphql_turbo::Response;
use serde_json::{Value, json};
use weaver_server_core::auth::CallerScope;
use weaver_server_core::posting::store::{NewUploadJob, UploadKind};

use crate::common::{TestHarness, assert_no_errors, response_data};

// Matches every Usenet download, and tags it.
const TAG_USENET: &str = r#"{ model: {
    join: ALL
    conditions: [{ field: KIND, comparison: EQUALS, value: "usenet" }]
    outputs: [{ name: ADD_TAGS, values: ["seen"] }]
} }"#;

fn extensions(response: &Response) -> Value {
    let error = response.errors.first().expect("an error");
    serde_json::to_value(error.extensions()).unwrap()
}

fn code(response: &Response) -> String {
    extensions(response)["code"]
        .as_str()
        .expect("a code")
        .to_owned()
}

async fn ask(harness: &TestHarness, query: &str) -> Value {
    let response = harness.execute(query).await;
    assert_no_errors(&response);
    response_data(&response)
}

async fn create(harness: &TestHarness, name: &str, source: &str) -> Value {
    let data = ask(
        harness,
        &format!(
            r#"mutation {{ createRule(input: {{
                name: "{name}", source: {source}, maxActionsPerRun: 5, graceSeconds: 0
            }}) {{
                rule {{ id name mode revision position maxActionsPerRun graceSeconds }}
                refusal {{
                    diagnostics {{ code line column text }}
                    form {{ conditions {{ row problem }} outputs {{ row problem }} whole }}
                }}
            }} }}"#
        ),
    )
    .await;
    data["createRule"].clone()
}

// Asks until the answer is one that `settled` takes. The rules are judged on
// a task of their own, which the answer waits for.
async fn until(harness: &TestHarness, query: &str, settled: impl Fn(&Value) -> bool) -> Value {
    loop {
        let data = ask(harness, query).await;
        if settled(&data) {
            return data;
        }
        tokio::task::yield_now().await;
    }
}

// A rule from its dry run to what it did, over a real queue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rule_is_counted_confirmed_and_acts_once() {
    let harness = TestHarness::new_with_rules().await;
    let job = harness.submit_test_nzb("a download").await;
    let made = create(&harness, "tag usenet", TAG_USENET).await;
    assert_eq!(made["refusal"], Value::Null);
    assert_eq!(
        made["rule"],
        json!({
            "id": 1, "name": "tag usenet", "mode": "DRY_RUN", "revision": 1,
            "position": 0, "maxActionsPerRun": 5, "graceSeconds": 0,
        })
    );

    let matched = until(
        &harness,
        "{ ruleCandidates(ruleId: 1) { items { jobId revision state dueAt } nextAfter } }",
        |data| data["ruleCandidates"]["items"] != json!([]),
    )
    .await;
    assert_eq!(
        matched["ruleCandidates"],
        json!({
            "items": [{ "jobId": job, "revision": 1, "state": "MATCHED", "dueAt": null }],
            "nextAfter": null,
        })
    );
    let nothing_done = ask(&harness, "{ ruleActions { items { id } nextBefore } }").await;
    assert_eq!(
        nothing_done["ruleActions"],
        json!({ "items": [], "nextBefore": null })
    );

    let counts = ask(
        &harness,
        "{ ruleEnableCounts(id: 1) { revision matches private shortOfGoal } }",
    )
    .await;
    assert_eq!(
        counts["ruleEnableCounts"],
        json!({ "revision": 1, "matches": 1, "private": 0, "shortOfGoal": 0 })
    );
    let stale = harness
        .execute("mutation { confirmEnableRule(id: 1, revision: 2, matches: 1) { id } }")
        .await;
    assert_eq!(code(&stale), "RULE_REVISION_MOVED");
    let miscounted = harness
        .execute("mutation { confirmEnableRule(id: 1, revision: 1, matches: 7) { id } }")
        .await;
    assert_eq!(
        extensions(&miscounted),
        json!({ "code": "RULE_MATCHES_MOVED", "params": { "given": 7, "found": 1 } })
    );
    let enabled = ask(
        &harness,
        "mutation { confirmEnableRule(id: 1, revision: 1, matches: 1) {
            mode confirmed { revision matches }
        } }",
    )
    .await;
    assert_eq!(
        enabled["confirmEnableRule"],
        json!({ "mode": "ENABLED", "confirmed": { "revision": 1, "matches": 1 } })
    );

    let of_the_job = format!(
        "{{ ruleActions(jobId: {job}) {{
            items {{ ruleId revision jobId kind text bytesPerSecond result }}
        }} }}"
    );
    let done = until(&harness, &of_the_job, |data| {
        data["ruleActions"]["items"] != json!([])
    })
    .await;
    assert_eq!(
        done["ruleActions"]["items"],
        json!([{
            "ruleId": 1, "revision": 1, "jobId": job, "kind": "ADD_TAG",
            "text": "seen", "bytesPerSecond": null, "result": "APPLIED",
        }])
    );
    let standing = ask(
        &harness,
        "{ rules { matches lastActionAt health { state failures } held { count } } }",
    )
    .await;
    let standing = &standing["rules"][0];
    assert_eq!(standing["matches"], 1);
    assert_ne!(standing["lastActionAt"], Value::Null);
    assert_eq!(
        standing["health"],
        json!({ "state": "HEALTHY", "failures": 0 })
    );
    assert_eq!(standing["held"], json!([]));

    // What a job is asked twice for is refused.
    let both = harness
        .execute("{ ruleActions(ruleId: 1, jobId: 1) { items { id } } }")
        .await;
    assert_eq!(code(&both), "INVALID_INPUT");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rule_is_read_back_and_changed() {
    let harness = TestHarness::new_with_rules().await;
    create(&harness, "one", TAG_USENET).await;
    let two = create(
        &harness,
        "two",
        r#"{ rego: "package rule\nimport rego.v1\npause if input.job.kind == \"torrent\"" }"#,
    )
    .await;
    assert_eq!(two["rule"]["position"], 1);

    let detail = ask(
        &harness,
        "{
            one: rule(id: 1) {
                rule { name matches } rego
                form { missing model {
                    join
                    conditions { field fact comparison value values }
                    outputs { name value values }
                } }
            }
            two: rule(id: 2) { form { missing model { join } } }
            none: rule(id: 9) { rego }
        }",
    )
    .await;
    assert_eq!(
        detail["one"]["rule"],
        json!({ "name": "one", "matches": 0 })
    );
    assert!(detail["one"]["rego"].as_str().unwrap().contains("add_tags"));
    assert_eq!(
        detail["one"]["form"],
        json!({ "missing": null, "model": {
            "join": "ALL",
            "conditions": [{
                "field": "KIND", "fact": null, "comparison": "EQUALS",
                "value": "usenet", "values": [],
            }],
            "outputs": [{ "name": "ADD_TAGS", "value": "", "values": ["seen"] }],
        } })
    );
    assert_eq!(
        detail["two"]["form"],
        json!({ "missing": "WRITTEN_AS_TEXT", "model": null })
    );
    assert_eq!(detail["none"], Value::Null);

    let save = |revision: u32| {
        format!(
            r#"mutation {{ saveRule(id: 1, expectedRevision: {revision}, source: {{
                rego: "package rule\nimport rego.v1\nresume := true if input.job.private"
            }}) {{ rule {{ revision mode dryRunReason }} refusal {{ diagnostics {{ code }} }} }} }}"#
        )
    };
    let saved = ask(&harness, &save(1)).await;
    assert_eq!(saved["saveRule"]["refusal"], Value::Null);
    assert_eq!(saved["saveRule"]["rule"]["revision"], 2);
    let stale = harness.execute(&save(1)).await;
    assert_eq!(
        extensions(&stale),
        json!({ "code": "RULE_REVISION_MOVED", "params": { "given": 1, "found": 2 } })
    );
    let kept = ask(
        &harness,
        "{ rule(id: 1) {
            old: revision(number: 1) { revision form { missing } }
            none: revision(number: 7) { revision }
        } }",
    )
    .await;
    assert_eq!(
        kept["rule"],
        json!({ "old": { "revision": 1, "form": { "missing": null } }, "none": null })
    );

    let changed = ask(
        &harness,
        r#"mutation {
            renameRule(id: 1, name: "first") { name }
            setRuleLimits(id: 1, maxActionsPerRun: 9, graceSeconds: 60) {
                maxActionsPerRun graceSeconds
            }
            setRuleMode(id: 1, mode: DISABLED) { mode }
            moveRule(id: 1, position: 1) { id position }
            deleteRule(id: 2)
        }"#,
    )
    .await;
    assert_eq!(
        changed,
        json!({
            "renameRule": { "name": "first" },
            "setRuleLimits": { "maxActionsPerRun": 9, "graceSeconds": 60 },
            "setRuleMode": { "mode": "DISABLED" },
            "moveRule": [{ "id": 2, "position": 0 }, { "id": 1, "position": 1 }],
            "deleteRule": true,
        })
    );
    for (change, refused) in [
        (
            r#"renameRule(id: 1, name: " ") { id }"#,
            "RULE_NAME_INVALID",
        ),
        (
            "moveRule(id: 1, position: 4) { id }",
            "RULE_POSITION_INVALID",
        ),
        ("deleteRule(id: 2)", "NOT_FOUND"),
        (
            "setRuleLimits(id: 1, maxActionsPerRun: 0, graceSeconds: 0) { id }",
            "INVALID_INPUT",
        ),
    ] {
        let response = harness.execute(&format!("mutation {{ {change} }}")).await;
        assert_eq!(code(&response), refused, "{change}");
    }
    let too_many = harness
        .execute("{ ruleCandidates(ruleId: 1, limit: 201) { nextAfter } }")
        .await;
    assert_eq!(code(&too_many), "INVALID_INPUT");
}

// What is wrong with a rule is in the answer, and nothing of it is stored.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_rule_says_why() {
    let harness = TestHarness::new_with_rules().await;
    let unknown_field =
        r#"{ rego: "package rule\nimport rego.v1\npause if input.job.nothing == 1" }"#;
    let made = create(&harness, "bad", unknown_field).await;
    assert_eq!(made["rule"], Value::Null);
    assert_eq!(made["refusal"]["form"], Value::Null);
    let wrong = &made["refusal"]["diagnostics"][0];
    assert_eq!(wrong["code"], "UNKNOWN_FIELD");
    assert_eq!(wrong["line"], 3);
    assert_ne!(wrong["text"], "");

    let unfinished = r#"{ model: {
        join: ALL
        conditions: [{ field: KIND, comparison: EQUALS }]
        outputs: [{ name: SET_UPLOAD_LIMIT, value: "fast" }]
    } }"#;
    let made = create(&harness, "bad", unfinished).await;
    assert_eq!(made["rule"], Value::Null);
    assert_eq!(
        made["refusal"],
        json!({ "diagnostics": [], "form": {
            "conditions": [{ "row": 0, "problem": "UNFINISHED" }],
            "outputs": [{ "row": 0, "problem": "NOT_A_NUMBER" }],
            "whole": null,
        } })
    );
    let check = |source: &str| {
        format!(
            "mutation {{ checkRule(source: {source}) {{
                passed rego reads {{ fields facts }}
                refusal {{ diagnostics {{ code }} form {{ conditions {{ problem }} }} }}
            }} }}"
        )
    };
    let checked = ask(&harness, &check(unknown_field)).await;
    assert_eq!(checked["checkRule"]["passed"], false);
    assert_eq!(
        checked["checkRule"]["refusal"]["diagnostics"],
        json!([{ "code": "UNKNOWN_FIELD" }])
    );
    let checked = ask(&harness, &check(unfinished)).await;
    assert_eq!(checked["checkRule"]["rego"], Value::Null);
    let checked = ask(&harness, &check(TAG_USENET)).await;
    assert_eq!(checked["checkRule"]["passed"], true);
    assert_eq!(
        checked["checkRule"]["reads"],
        json!({ "fields": ["KIND"], "facts": [] })
    );

    // A condition reads one field or one fact, never neither and never both.
    for reads in ["", "field: KIND, fact: RATIO, "] {
        let source = format!(
            "{{ model: {{ join: ANY, conditions: [{{ {reads}comparison: EQUALS }}], outputs: [] }} }}"
        );
        let response = harness.execute(&check(&source)).await;
        assert_eq!(code(&response), "RULE_FIELD_UNKNOWN", "{reads}");
    }
    // An output rules do not have is no value of the schema.
    for name in ["EXPLODE", r#""add_tags""#] {
        let source =
            format!("{{ model: {{ join: ANY, conditions: [], outputs: [{{ name: {name} }}] }} }}");
        let response = harness.execute(&check(&source)).await;
        assert_eq!(response.errors.len(), 1, "{name}");
        assert_eq!(response.data, graphql_turbo::Value::Null, "{name}");
    }
    let none = ask(&harness, "{ rules { id } }").await;
    assert_eq!(none["rules"], json!([]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rule_is_tried_on_a_job() {
    let harness = TestHarness::new_with_rules().await;
    let job = harness.submit_test_nzb("a download").await;
    let attempt = |source: &str, job: u64| {
        format!(
            "mutation {{ tryRule(source: {source}, jobId: {job}) {{
                outcome actions {{ kind text bytesPerSecond }}
                unknownFacts {{ name reason }} failure {{ kind }}
                refusal {{ diagnostics {{ code }} }}
            }} }}"
        )
    };
    let tried = ask(&harness, &attempt(TAG_USENET, job)).await;
    assert_eq!(
        tried["tryRule"],
        json!({
            "outcome": "DECIDED",
            "actions": [{ "kind": "ADD_TAG", "text": "seen", "bytesPerSecond": null }],
            "unknownFacts": [], "failure": null, "refusal": null,
        })
    );
    let rego = |rule: &str| format!(r#"{{ rego: "package rule\nimport rego.v1\n{rule}" }}"#);
    for (source, job, outcome) in [
        (
            rego("pause if input.job.kind == \\\"torrent\\\""),
            job,
            "NO_MATCH",
        ),
        (TAG_USENET.to_owned(), job + 1, "NO_SUCH_JOB"),
        (rego("pause if input.nothing"), job, "REFUSED"),
    ] {
        let tried = ask(&harness, &attempt(&source, job)).await;
        assert_eq!(tried["tryRule"]["outcome"], outcome, "{source}");
    }
    let tags = ask(&harness, "{ rules { id } ruleActions { items { id } } }").await;
    assert_eq!(tags, json!({ "rules": [], "ruleActions": { "items": [] } }));
}

// An upload is found by its id as any other job is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rule_is_tried_on_an_upload() {
    let harness = TestHarness::new_with_rules_and_posting_off().await;
    let posting = harness.posting.clone().expect("a posting service");
    let store = posting.store().clone();
    let id = tokio::task::spawn_blocking(move || {
        store.create(NewUploadJob {
            kind: UploadKind::Usenet,
            name: "an upload".to_owned(),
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
    })
    .await
    .unwrap()
    .unwrap();
    let source = TAG_USENET.replace("\"usenet\"", "\"usenet_upload\"");
    let attempt = format!(
        "mutation {{ tryRule(source: {source}, jobId: {id}) {{ outcome actions {{ kind text }} }} }}"
    );
    let tried = ask(&harness, &attempt).await;
    assert_eq!(tried["tryRule"]["outcome"], "NO_SUCH_JOB");
    posting.set_enabled(true).await.unwrap();
    let tried = until(&harness, &attempt, |tried| {
        tried["tryRule"]["outcome"] != "NO_SUCH_JOB"
    })
    .await;
    assert_eq!(
        tried["tryRule"],
        json!({ "outcome": "DECIDED", "actions": [{ "kind": "ADD_TAG", "text": "seen" }] })
    );
}

// The form is told all it offers, and each template passes the check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_form_is_told_what_it_offers() {
    let harness = TestHarness::new_with_rules().await;
    let data = ask(
        &harness,
        "{
            ruleSchema {
                fields { field fact kind choices comparisons { comparison operand } }
                outputs { name kind destructive max maxItems maxBytes }
                maxConditions maxSetItems maxOperandBytes maxNameBytes maxRules
                keptRevisions maxPage
            }
            ruleTemplates { id model { join outputs { name } } }
        }",
    )
    .await;
    let fields = data["ruleSchema"]["fields"].as_array().unwrap();
    let kind = fields
        .iter()
        .find(|field| field["field"] == "KIND")
        .unwrap();
    assert_eq!(
        kind["choices"],
        json!(["torrent", "usenet", "usenet_upload", "torrent_upload"])
    );
    assert!(
        kind["comparisons"]
            .as_array()
            .unwrap()
            .contains(&json!({ "comparison": "EQUALS", "operand": "TEXT" }))
    );
    let outputs = data["ruleSchema"]["outputs"].as_array().unwrap();
    let tags = outputs
        .iter()
        .find(|output| output["name"] == "ADD_TAGS")
        .unwrap();
    assert_eq!(
        *tags,
        json!({
            "name": "ADD_TAGS", "kind": "TEXT_LIST", "destructive": false,
            "max": null, "maxItems": 16, "maxBytes": 64,
        })
    );
    assert_eq!(data["ruleSchema"]["maxPage"], 200);
    let ratio = fields
        .iter()
        .find(|field| field["fact"] == "RATIO")
        .unwrap();
    assert_eq!(ratio["field"], Value::Null);
    let templates = data["ruleTemplates"].as_array().unwrap();
    let ids: Vec<_> = templates.iter().map(|template| &template["id"]).collect();
    assert_eq!(
        ids,
        [
            "TAG_PRIVATE",
            "LIMIT_UPLOAD_AFTER_RATIO",
            "STOP_IDLE_SEEDS",
            "PAUSE_STALLED",
            "TAG_FAILED_UPLOADS",
        ]
    );
}

// What is not in a rule's row is read when it is asked for, once for all the
// rules. The rules are stopped first, so nothing but the queries reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn what_a_rule_did_is_read_only_when_selected() {
    let harness = TestHarness::new_with_rules().await;
    for name in ["one", "two", "three"] {
        create(&harness, name, TAG_USENET).await;
    }
    let rules = harness.rules.as_ref().unwrap();
    rules.stop().await;
    let store = rules.rules().store();
    let reads = async |query: &str| {
        let before = store.reads();
        assert_eq!(
            ask(&harness, query).await["rules"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        store.reads() - before
    };
    assert_eq!(reads("{ rules { id name mode revision } }").await, 1);
    let one = reads("{ rules { id matches } }").await;
    assert!(one > 1);
    assert_eq!(
        reads("{ rules { id matches lastActionAt health { state } held { count } } }").await,
        one
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rules_are_for_an_admin() {
    let harness = TestHarness::new_with_rules().await;
    let queries = [
        "{ rules { id } }",
        "{ rule(id: 1) { rego } }",
        "{ ruleSchema { maxPage } }",
        "{ ruleTemplates { id } }",
        "{ ruleCandidates(ruleId: 1) { nextAfter } }",
        "{ ruleActions { nextBefore } }",
        "{ ruleEnableCounts(id: 1) { matches } }",
        r#"mutation { checkRule(source: { rego: "" }) { passed } }"#,
        r#"mutation { createRule(input: {
            name: "a", source: { rego: "" }, maxActionsPerRun: 1, graceSeconds: 0
        }) { rule { id } } }"#,
        r#"mutation { saveRule(id: 1, expectedRevision: 1, source: { rego: "" }) { rule { id } } }"#,
        r#"mutation { renameRule(id: 1, name: "a") { id } }"#,
        "mutation { setRuleLimits(id: 1, maxActionsPerRun: 1, graceSeconds: 0) { id } }",
        "mutation { moveRule(id: 1, position: 0) { id } }",
        "mutation { deleteRule(id: 1) }",
        "mutation { setRuleMode(id: 1, mode: DISABLED) { id } }",
        "mutation { confirmEnableRule(id: 1, revision: 1, matches: 0) { id } }",
        r#"mutation { tryRule(source: { rego: "" }, jobId: 1) { outcome } }"#,
    ];
    for scope in [CallerScope::Read, CallerScope::Control] {
        for query in queries {
            let response = harness.execute_as(query, scope).await;
            assert_eq!(code(&response), "FORBIDDEN", "{query}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_without_rules_says_so() {
    let harness = TestHarness::new().await;
    let response = harness.execute("{ rules { id } }").await;
    assert_eq!(code(&response), "RULES_UNAVAILABLE");
}
