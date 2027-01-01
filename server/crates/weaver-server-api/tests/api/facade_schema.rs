// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Proving the engine types Send and Sync goes deeper than the default limit.

use crate::common::TestHarness;
use graphql_turbo::{EmptyMutation, EmptySubscription, Object, Schema};
use serde_json::Value;
use weaver_server_api::context::{
    GRAPHQL_MAX_COMPLEXITY, GRAPHQL_MAX_DEPTH, apply_graphql_query_guards, export_schema_sdl,
};

struct DeepQuery;

#[Object]
impl DeepQuery {
    async fn child(&self) -> DeepQuery {
        DeepQuery
    }

    async fn value(&self) -> &str {
        "ok"
    }
}

// The server starts with this schema, so what is wrong with it fails here with
// its text.
#[test]
fn the_production_schema_builds() {
    if let Err(error) = export_schema_sdl() {
        panic!("{error}");
    }
}

#[test]
fn exported_schema_has_no_trailing_whitespace() {
    for (index, line) in export_schema_sdl().unwrap().lines().enumerate() {
        assert_eq!(
            line,
            line.trim_end(),
            "exported schema line {} has trailing whitespace",
            index + 1
        );
    }
}

// No field a client reads returns a password. Inputs may take one; every
// field of an output type that names a password says only whether there is
// one, except the settings' password-file path, the settings object
// (which carries only `hasPasswords` and that path), the closed enum
// naming where an archive's password came from, and a count of passwords,
// which is a number and so can hold none.
#[test]
fn no_output_field_returns_a_password() {
    let sdl = export_schema_sdl().unwrap();
    let mut output = false;
    // The type whose fields are read.
    let mut owner = String::new();
    let mut doc = false;
    let mut offenders = Vec::new();
    for line in sdl.lines() {
        if line.trim() == "\"\"\"" {
            doc = !doc;
            continue;
        }
        if doc {
            continue;
        }
        if line.starts_with("type ") || line.starts_with("interface ") {
            output = true;
            owner = line
                .split_whitespace()
                .nth(1)
                .unwrap_or("")
                .trim_end_matches('{')
                .to_owned();
            continue;
        }
        if line.starts_with("input ") || line.starts_with('}') {
            output = false;
            continue;
        }
        let Some(field) = line.strip_prefix('\t') else {
            continue;
        };
        if !output || field.starts_with('"') || field.starts_with('\t') {
            continue;
        }
        let name = field.split(['(', ':']).next().unwrap_or("").trim();
        let returns = field.rsplit(':').next().unwrap_or("").trim();
        // How many passwords a tracker rule, or a tracker file's preview of
        // one, holds: a number, never the passwords.
        let password_count = name == "archivePasswordCount"
            && matches!(owner.as_str(), "TrackerRule" | "TrackerFilePreview")
            && matches!(returns, "Int" | "Int!");
        // Whether an upload's password is written into its NZB: a flag,
        // null for a job with no password.
        let password_place = name == "passwordInNzb" && returns == "Boolean";
        // An upload's own 7z password, which the operator typed or had
        // made and must be able to copy: an Admin key reads it, one job at
        // a time. And a fresh one for the form, kept nowhere.
        let upload_password = (name == "archivePassword" && owner == "UploadJob")
            || (name == "newArchivePassword" && owner == "QueryRoot");
        // The browsing proxy's password, on the answer of the change that
        // made it: shown once, kept only hashed.
        let browsing_password = (name == "password" && owner == "I2pBrowsingLogin")
            || (name == "newI2pBrowsingPassword" && owner == "MutationRoot");
        if name.to_ascii_lowercase().contains("password")
            && returns != "Boolean!"
            && returns != "ArchivePasswordOrigin"
            // A link to a saved secret: its name, never its value.
            && returns != "SecretRef"
            && !password_count
            && !password_place
            && !upload_password
            && !browsing_password
            && !matches!(
                name,
                "passwordFile" | "archivePasswordSettings" | "updateArchivePasswordSettings"
            )
        {
            offenders.push(field.to_owned());
        }
    }
    assert!(
        offenders.is_empty(),
        "fields returning a password: {offenders:?}"
    );
    assert!(!sdl.contains("validatedArchivePassword"));
}

#[test]
fn script_declarations_do_not_replace_the_queue_subscription_event_type() {
    // The runtime deliberately disables introspection; inspect the public SDL.
    let sdl = export_schema_sdl().unwrap();
    assert!(sdl.contains("type QueueEvent {\n\tcursor: String!"));
    assert!(sdl.contains("enum ScriptQueueEvent {"));
    assert!(!sdl.contains("enum QueueEvent {"));
    assert!(sdl.contains("kinds: [ScriptKind!]!"));
    assert!(sdl.contains("queueEvents: [ScriptQueueEvent!]!"));
    assert!(sdl.contains("taskTimes: [String!]!"));
}

#[tokio::test]
async fn public_facade_schema_exposes_core_surface() {
    let h = TestHarness::new().await;
    let sdl = h.schema.sdl();

    assert!(
        sdl.contains("type QueueItem"),
        "QueueItem type should be present"
    );
    assert!(
        sdl.contains("type HistoryItem"),
        "HistoryItem type should be present"
    );
    assert!(
        sdl.contains(
            "queueItems(filter: QueueFilterInput, first: Int, after: String): [QueueItem!]!"
        ),
        "queueItems query should be present"
    );
    assert!(
        sdl.contains("queueSnapshot(filter: QueueFilterInput): QueueSnapshot!"),
        "queueSnapshot query should be present"
    );
    assert!(
        sdl.contains("queuePage(input: QueuePageInput!): QueuePage!"),
        "queuePage query should be present"
    );
    assert!(
        sdl.contains("latestQueueCursor: String!"),
        "latestQueueCursor query should be present"
    );
    assert!(
        sdl.contains(
            "historyItems(filter: QueueFilterInput, first: Int, after: String): [HistoryItem!]!"
        ),
        "historyItems query should be present"
    );
    assert!(
        sdl.contains("jobDetailSnapshot(jobId: Int!): JobDetailSnapshot!"),
        "jobDetailSnapshot query should be present"
    );
    assert!(
        sdl.contains("historyDeleteOperations(activeOnly: Boolean"),
        "historyDeleteOperations query should be present"
    );
    assert!(
        sdl.contains("metricsHistory(range: MetricsHistoryRangeGql!): MetricsHistoryResult!"),
        "metricsHistory query should be present"
    );
    assert!(
        sdl.contains("submitNzb(input: SubmitNzbInput!): SubmissionResult!"),
        "submitNzb mutation should use facade input"
    );
    assert!(
        sdl.contains(
            "acceptHistoryDelete(input: AcceptHistoryDeleteInput!): HistoryDeleteAcceptance!"
        ),
        "acceptHistoryDelete mutation should be present"
    );
    assert!(
        !sdl.contains("startDiagnosticRedownload("),
        "diagnostic redownload mutation should not be present"
    );
    assert!(
        !sdl.contains("HistoryDiagnosticRun"),
        "diagnostic history type should not be present"
    );
    assert!(
        !sdl.contains("lastDiagnostic"),
        "diagnostic history receipt fields should not be present"
    );
    assert!(
        !sdl.contains("submitNzbLegacy"),
        "legacy submitNzbLegacy mutation should not be present"
    );
    assert!(
        sdl.contains("queueSnapshots(filter: QueueFilterInput): QueueSnapshot!"),
        "queueSnapshots subscription should be present"
    );
    assert!(
        sdl.contains("queueEvents(after: String, filter: QueueFilterInput): QueueEvent!"),
        "queueEvents subscription should be present"
    );
    assert!(
        sdl.contains("jobDetailUpdates(jobId: Int!): JobDetailSnapshot!"),
        "jobDetailUpdates subscription should be present"
    );
    assert!(
        sdl.contains("systemMetricsUpdates: SystemMetricsSnapshot!"),
        "systemMetricsUpdates subscription should be present"
    );
    assert!(
        sdl.contains("attributeEquals: AttributeInput"),
        "QueueFilterInput should expose exact attribute matching"
    );
}

// The input field a submitting integration probes for before it hands over
// more than one archive password.
#[tokio::test]
async fn submit_nzb_input_exposes_password_candidates() {
    assert!(
        export_schema_sdl()
            .unwrap()
            .contains("passwordCandidates: [String!]"),
        "SubmitNzbInput should accept a passwordCandidates list"
    );

    let schema = Schema::build(
        weaver_server_api::QueryRoot::default(),
        weaver_server_api::MutationRoot::default(),
        weaver_server_api::SubscriptionRoot::default(),
    )
    .finish()
    .unwrap();
    let resp = schema
        .execute(
            "query PasswordCapabilities { __type(name: \"SubmitNzbInput\") { inputFields { name } } }",
        )
        .await;
    assert!(resp.errors.is_empty(), "{:?}", resp.errors);
    let data = serde_json::to_value(&resp.data).unwrap();
    let fields: Vec<&str> = data["__type"]["inputFields"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|field| field["name"].as_str())
        .collect();
    assert!(fields.contains(&"password"), "{fields:?}");
    assert!(fields.contains(&"passwordCandidates"), "{fields:?}");
}

#[tokio::test]
async fn graphql_introspection_queries_are_disabled() {
    let h = TestHarness::new().await;

    let resp = h
        .execute("{ __schema { queryType { name } mutationType { name } } }")
        .await;

    let codes: Vec<_> = resp.errors.iter().map(|error| error.sent_code()).collect();
    assert_eq!(codes, [Some("INTROSPECTION_DISABLED")]);
    let data = serde_json::to_value(&resp.data).unwrap();
    assert_eq!(data["__schema"], Value::Null);
}

#[tokio::test]
async fn graphql_query_complexity_is_limited() {
    let h = TestHarness::new().await;
    let fields = (0..=GRAPHQL_MAX_COMPLEXITY)
        .map(|index| format!("f{index}: latestQueueCursor"))
        .collect::<Vec<_>>()
        .join("\n");
    let query = format!("query TooComplex {{ {fields} }}");

    let resp = h.execute(&query).await;

    assert!(
        resp.errors
            .iter()
            .any(|error| error.message.contains("Query is too complex")),
        "expected complexity limit error, got {:?}",
        resp.errors
    );
}

#[tokio::test]
async fn graphql_query_depth_is_limited() {
    let schema =
        apply_graphql_query_guards(Schema::build(DeepQuery, EmptyMutation, EmptySubscription))
            .finish()
            .unwrap();
    let mut selection = "value".to_string();
    for _ in 0..=GRAPHQL_MAX_DEPTH {
        selection = format!("child {{ {selection} }}");
    }
    let query = format!("query TooDeep {{ {selection} }}");

    let resp = schema.execute(&query).await;

    assert!(
        resp.errors.iter().any(|error| {
            let message = error.message.to_ascii_lowercase();
            message.contains("depth") || message.contains("nested")
        }),
        "expected depth limit error, got {:?}",
        resp.errors
    );
}

// The web client sends a bulk action as groups of aliased fields, at most
// this many per request (`ALIASED_GROUP_SIZE` in the web client's
// aliased-mutations module). Each aliased scalar field costs one.
const WEB_ALIASED_GROUP_SIZE: usize = 200;

#[tokio::test]
async fn a_bulk_action_group_fits_the_complexity_limit() {
    let schema = apply_graphql_query_guards(Schema::build(
        weaver_server_api::QueryRoot::default(),
        weaver_server_api::MutationRoot::default(),
        weaver_server_api::SubscriptionRoot::default(),
    ))
    .finish()
    .unwrap();
    let variables = (0..WEB_ALIASED_GROUP_SIZE)
        .map(|index| format!("$id{index}: Int!"))
        .collect::<Vec<_>>()
        .join(", ");
    let fields = (0..WEB_ALIASED_GROUP_SIZE)
        .map(|index| format!("updateJob{index}: updateJobs(ids: [$id{index}], category: $category, priority: $priority)"))
        .collect::<Vec<_>>()
        .join("\n");
    let query = format!(
        "mutation UpdateSelectedJobs({variables}, $category: String, $priority: String) {{ {fields} }}"
    );

    let resp = schema.execute(&query).await;

    assert!(
        resp.errors
            .iter()
            .all(|error| !error.message.contains("Query is too complex")),
        "a group of {WEB_ALIASED_GROUP_SIZE} aliased fields is refused as too complex: {:?}",
        resp.errors
    );
}
