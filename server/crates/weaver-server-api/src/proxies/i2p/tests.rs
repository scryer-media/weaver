// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use super::super::{ProxiesMutation, ProxiesQuery};
use crate::auth::CallerScope;
use base64::{Engine, engine::general_purpose::STANDARD};
use graphql_turbo::{EmptySubscription, Request, Schema, Value, Variables};
use serde_json::json;

#[cfg(target_pointer_width = "64")]
mod mutations;

fn schema() -> Schema<ProxiesQuery, ProxiesMutation, EmptySubscription> {
    Schema::build(
        ProxiesQuery::default(),
        ProxiesMutation::default(),
        EmptySubscription,
    )
    .finish()
    .unwrap()
}

#[tokio::test]
async fn every_router_operation_checks_admin_before_using_the_runtime() {
    let schema = schema();
    for document in [
        "{ i2pRouterSettings { inheritInbound inboundKib outboundKib memoryMib tcpMaxLinks udpMaxLinks maxAddresses socketCeiling ipv4 ipv6 listenPort reachability publicEndpoint dnsProfileId relay {family sharePercent maxTunnels stopAfterMs} } }",
        "{ i2pRouterStatus {state reason supported outboundOnly sourceIssues {position reason} counters {knownRouters currentRouters tcpLinks udpLinks sentBytes acceptedBytes discardedBytes memory {class highWaterBytes refusals}}} }",
        "{ i2pBootstrap { sources su3Sha256 signers {name modulusBase64 addedAt} } }",
        "{ i2pNames(limit:8){items {name addressBase64} more} }",
        r#"{ previewI2pList(json:"{}") {sha256} }"#,
        "{ proposedI2pList }",
        "{ i2pSignedList {release json} }",
        "mutation {fetchI2pList {release json}}",
        "mutation {saveI2pRouterSettings(input:{ipv4:true,relay:{family:IPV4}})}",
        "mutation($input:I2pRouterSettingsInput!) {saveI2pRouterSettings(input:$input)}",
        "mutation {replaceI2pBootstrap(input:{sources:[],signers:[]})}",
        r#"mutation {acceptI2pList(json:"{}",sha256:"",trusted:false)}"#,
        r#"mutation {setI2pName(input:{name:"x.i2p",addressBase64:""})}"#,
        "mutation($input:I2pNameInput!) {setI2pName(input:$input)}",
        r#"mutation {removeI2pName(name:"x.i2p")}"#,
        "mutation {clearI2pRouters}",
        "mutation {clearI2pHistory}",
        "mutation {resetI2pIdentity}",
    ] {
        for scope in [CallerScope::Read, CallerScope::Control] {
            let input = if document.contains("I2pNameInput!") {
                json!({"name":"x.i2p","addressBase64":""})
            } else {
                json!({"ipv6":true})
            };
            let request = Request::new(document)
                .data(scope)
                .variables(serde_json::from_value::<Variables>(json!({"input":input})).unwrap());
            let result = schema.execute(request).await;
            assert_eq!(result.errors.len(), 1, "{document} {:?}", result.errors);
            assert_eq!(
                result.errors[0].extensions().get("code"),
                Some(&Value::from("FORBIDDEN")),
                "{document} {:?}",
                result.errors
            );
        }
    }
}

#[tokio::test]
async fn platform_support_does_not_start_or_read_the_router() {
    let request = Request::new("{i2pRouterStatus {supported}}").data(CallerScope::Admin);
    let result = schema().execute(request).await;
    assert!(result.errors.is_empty(), "{:?}", result.errors);
    assert_eq!(
        serde_json::to_value(&result.data).unwrap()["i2pRouterStatus"]["supported"],
        cfg!(target_pointer_width = "64")
    );
}

#[tokio::test]
async fn preview_needs_no_runtime_and_changed_bytes_cannot_be_confirmed() {
    let schema = schema();
    let text = json!({
        "version":1,
        "sources":["https://seed.invalid/list"],
        "signers":[{"name":"seed","modulusBase64":STANDARD.encode([129;512])}],
        "names":[]
    })
    .to_string();
    let req = Request::new(
        "query($text:String!){previewI2pList(json:$text){
            version sha256 sources names signers{name fingerprintSha256}
        }}",
    )
    .data(CallerScope::Admin)
    .variables(serde_json::from_value::<Variables>(json!({"text":text})).unwrap());
    let answer = schema.execute(req).await;
    assert!(answer.errors.is_empty(), "{:?}", answer.errors);
    let data = serde_json::to_value(&answer.data).unwrap();
    let preview = &data["previewI2pList"];
    assert_eq!(preview["sources"][0], "https://seed.invalid/list");
    assert_eq!(preview["sha256"].as_str().unwrap().len(), 64);
    let req = Request::new(
        "mutation($text:String!,$hash:String!){
            acceptI2pList(json:$text,sha256:$hash,trusted:true)
        }",
    )
    .data(CallerScope::Admin)
    .variables(
        serde_json::from_value::<Variables>(json!({
            "text":format!("{text} "), "hash":preview["sha256"]
        }))
        .unwrap(),
    );
    let answer = schema.execute(req).await;
    assert_eq!(
        answer.errors[0].extensions().get("code"),
        Some(&Value::from("INVALID_INPUT"))
    );
}

#[tokio::test]
async fn the_proposed_list_is_built_in_and_previews_without_the_runtime() {
    // No proxy runtime is attached, so nothing here can reach a route.
    let schema = schema();
    let answer = schema
        .execute(Request::new("{proposedI2pList}").data(CallerScope::Admin))
        .await;
    assert!(answer.errors.is_empty(), "{:?}", answer.errors);
    let data = serde_json::to_value(&answer.data).unwrap();
    let text = data["proposedI2pList"].as_str().unwrap();
    assert_eq!(text, weaver_server_core::i2p_starter::PROPOSED);
    let req = Request::new(
        "query($text:String!){previewI2pList(json:$text){sources signers{name} names}}",
    )
    .data(CallerScope::Admin)
    .variables(serde_json::from_value::<Variables>(json!({"text":text})).unwrap());
    let answer = schema.execute(req).await;
    assert!(answer.errors.is_empty(), "{:?}", answer.errors);
    let data = serde_json::to_value(&answer.data).unwrap();
    let preview = &data["previewI2pList"];
    assert_eq!(preview["sources"].as_array().unwrap().len(), 18);
    assert_eq!(preview["signers"].as_array().unwrap().len(), 19);
    assert_eq!(preview["names"].as_array().unwrap().len(), 8);
}

#[test]
fn served_schema_retains_profile_fields_and_exposes_only_redacted_status() {
    let sdl = crate::export_schema_sdl().unwrap();
    for field in [
        "proxyProfiles:",
        "saveProxyProfile(",
        "i2pRouterSettings:",
        "previewI2pList(",
        "acceptI2pList(",
        "nameChanges: [I2pListNameChange!]!",
        "change: I2pListNameChangeKind!",
        "KEPT_REMOVED",
    ] {
        assert!(sdl.contains(field), "missing {field}");
    }
    let sdl = sdl.to_ascii_lowercase();
    for name in ["i2prouterstatus", "i2proutercounters", "i2pmemoryusage"] {
        let (_, after) = sdl
            .split_once(&format!("type {name}"))
            .unwrap_or_else(|| panic!("missing {name}"));
        let (body, _) = after.split_once('}').unwrap();
        for forbidden in [
            "address",
            "endpoint",
            "routerhash",
            "url",
            "identity",
            "key",
            "port:",
        ] {
            assert!(!body.contains(forbidden), "{name} includes {forbidden}");
        }
    }
}

/// The body of the served definition `head`, such as `type I2pSourceIssue`.
fn served(sdl: &str, head: &str) -> String {
    let (_, after) = sdl
        .split_once(&format!("\n{head} {{"))
        .unwrap_or_else(|| panic!("missing {head}"));
    after.split_once("\n}").unwrap().0.to_owned()
}

#[test]
fn a_source_issue_reason_is_served_as_an_enum_value() {
    let sdl = crate::export_schema_sdl().unwrap();
    let issue = served(&sdl, "type I2pSourceIssue");
    assert!(issue.contains("reason: I2pSourceIssueReason!"), "{issue}");
    let reasons = served(&sdl, "enum I2pSourceIssueReason");
    for value in [
        "UNKNOWN_SOURCE",
        "ROUTE_DOWN",
        "NAME",
        "NO_SUCH_NAME",
        "NO_ADDRESS",
        "LOOKUP_TIMED_OUT",
        "NOT_VALIDATED",
        "ADDRESS_REFUSED",
        "STALE",
        "WRONG_SIGNER",
        "DUPLICATE",
    ] {
        assert!(reasons.contains(value), "missing {value}");
    }
}

#[test]
fn a_memory_class_is_served_as_an_enum_value() {
    let sdl = crate::export_schema_sdl().unwrap();
    let usage = served(&sdl, "type I2pMemoryUsage");
    assert!(usage.contains("class: I2pMemoryClass!"), "{usage}");
    let classes = served(&sdl, "enum I2pMemoryClass");
    for value in [
        "CONTROL",
        "LINKS",
        "STREAMS",
        "SESSIONS",
        "REASSEMBLY",
        "DIRECTORY",
        "RELAY",
    ] {
        assert!(classes.contains(value), "missing {value}");
    }
}

#[test]
fn every_served_i2p_name_is_i2p_then_pascal_case() {
    let sdl = crate::export_schema_sdl().unwrap();
    let names: Vec<&str> = sdl
        .lines()
        .filter_map(|line| {
            let (kind, rest) = line.split_once(' ')?;
            matches!(
                kind,
                "type" | "enum" | "input" | "interface" | "union" | "scalar"
            )
            .then(|| rest.split([' ', '{']).next().unwrap())
        })
        .filter(|name| name.to_ascii_lowercase().starts_with("i2p"))
        .collect();
    for name in &names {
        let rest = name.strip_prefix("I2p").unwrap_or_else(|| panic!("{name}"));
        assert!(rest.starts_with(|c: char| c.is_ascii_uppercase()), "{name}");
    }
    assert!(names.contains(&"I2pRouterStatus"), "{names:?}");
}
