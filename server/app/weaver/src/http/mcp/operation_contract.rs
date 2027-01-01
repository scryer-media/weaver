// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Every operator-skill operation file must parse and validate against the
// schema this binary serves, under the same depth and complexity limits.
// The files are run by agents against live instances, and the MCP catalog
// embeds them, so a schema change that breaks one fails here instead of in
// the field. A tree with no skills has nothing to check.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use graphql_turbo::extensions::{Extension, ExtensionContext, ExtensionFactory, NextExecute};
use graphql_turbo::parser::parse_query;
use graphql_turbo::{BoxFuture, ErrorCode, Pos, Request, Response, Schema};
use weaver_server_api::{MutationRoot, QueryRoot, SubscriptionRoot, WeaverSchema};

// Stops every request after validation, so no resolver runs and only parse
// and validation errors can come back.
struct ValidateOnly;

impl ExtensionFactory for ValidateOnly {
    fn create(&self) -> Arc<dyn Extension> {
        Arc::new(ValidateOnlyExtension)
    }
}

struct ValidateOnlyExtension;

impl Extension for ValidateOnlyExtension {
    fn execute<'a>(
        &'a self,
        _ctx: &'a ExtensionContext<'_>,
        _operation_name: Option<&'a str>,
        _next: NextExecute<'a>,
    ) -> BoxFuture<'a, Response> {
        Box::pin(std::future::ready(Response::default()))
    }
}

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../..")
        .canonicalize()
        .expect("repository root")
}

fn operation_files(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let Ok(skills) = std::fs::read_dir(root.join("skills")) else {
        return files;
    };
    for skill in skills {
        let operations = skill.expect("skill entry").path().join("operations");
        let Ok(entries) = std::fs::read_dir(&operations) else {
            continue;
        };
        for entry in entries {
            let path = entry.expect("operation entry").path();
            if path
                .extension()
                .is_some_and(|extension| extension == "graphql")
            {
                files.push(path);
            }
        }
    }
    files.sort();
    files
}

fn validating_schema() -> WeaverSchema {
    weaver_server_api::context::apply_graphql_query_guards(Schema::build(
        QueryRoot::default(),
        MutationRoot::default(),
        SubscriptionRoot::default(),
    ))
    .extension(ValidateOnly)
    .finish()
    .unwrap()
}

// Where `document` declares each variable a request has to send.
fn required_variables(document: &str) -> Vec<Pos> {
    let Ok(document) = parse_query(document) else {
        return Vec::new();
    };
    document
        .operations
        .iter()
        .flat_map(|(_, operation)| &operation.node.variable_definitions)
        .filter(|variable| {
            !variable.node.var_type.node.nullable && variable.node.default_value.is_none()
        })
        .map(|variable| variable.pos)
        .collect()
}

// Why the schema refuses `request`, whose variables are left out. The library
// looks at them once the document has passed, and says of the first one that
// is missing that its declaration was given no value: that is no failure here.
async fn failures(schema: &WeaverSchema, request: Request) -> Option<String> {
    let required = required_variables(&request.query);
    let response = schema.execute(request).await;
    let refused: Vec<&str> = response
        .errors
        .iter()
        .filter(|error| {
            error.code != Some(ErrorCode::BadUserInput)
                || !error.locations().iter().any(|at| required.contains(at))
        })
        .map(|error| error.message.as_str())
        .collect();
    (!refused.is_empty()).then(|| refused.join("; "))
}

#[tokio::test]
async fn every_skill_operation_file_validates_against_the_served_schema() {
    let schema = validating_schema();
    let root = repository_root();
    let files = operation_files(&root);
    // Every file on disk is one the catalog embeds.
    assert_eq!(files.len(), super::catalog::SKILL_OPERATIONS.len());
    let mut failed = Vec::new();
    for path in &files {
        let document = std::fs::read_to_string(path).expect("read operation file");
        if let Some(messages) = failures(&schema, Request::new(document)).await {
            let relative = path.trim_prefix(&root);
            failed.push(format!("{}: {messages}", relative.display()));
        }
    }
    assert!(
        failed.is_empty(),
        "{} of {} operation files do not validate:\n{}",
        failed.len(),
        files.len(),
        failed.join("\n")
    );
}

#[tokio::test]
async fn every_catalog_operation_validates_against_the_served_schema() {
    let schema = validating_schema();
    let catalog = &*super::catalog::CATALOG;
    for name in &catalog.varied {
        assert!(catalog.variants(name).len() > 1, "{name}");
    }
    let mut failed = Vec::new();
    for operation in catalog.operations() {
        let request = Request::new(operation.text).operation_name(operation.name.as_str());
        if let Some(messages) = failures(&schema, request).await {
            failed.push(format!("{}: {messages}", operation.name));
        }
    }
    assert!(
        failed.is_empty(),
        "{} of {} catalog operations do not validate:\n{}",
        failed.len(),
        catalog.operations().len(),
        failed.join("\n")
    );
}

#[tokio::test]
async fn the_check_passes_served_documents_and_fails_unknown_fields() {
    // Guards the check itself: a document the schema serves passes, and one
    // it does not serve must not pass because execution was skipped.
    let schema = validating_schema();
    assert_eq!(
        failures(&schema, Request::new("query Fixture { version }")).await,
        None
    );
    assert_eq!(
        failures(
            &schema,
            Request::new("mutation Fixture($id: Int!) { pauseJob(id: $id) }")
        )
        .await,
        None
    );
    for refused in [
        "query Fixture { notAFieldWeaverServes }",
        "mutation Fixture { pauseJob(id: \"one\") }",
        "mutation Fixture($id: Int!) { pauseJob(id: $id, unknown: true) }",
    ] {
        assert!(
            failures(&schema, Request::new(refused)).await.is_some(),
            "{refused}"
        );
    }
}
