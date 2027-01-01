// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use weaver_server_api::export_schema_sdl;

#[test]
fn served_schema_retains_profile_fields_and_exposes_only_redacted_status() {
    let sdl = export_schema_sdl().unwrap();
    for field in [
        "proxyProfiles:",
        "saveProxyProfile(",
        "i2pRouterSettings:",
        "i2pStarterList: I2pStarterList!",
        "saveI2pListSettings(",
        "setI2pOwnList(",
        "removeI2pOwnList:",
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
    let sdl = export_schema_sdl().unwrap();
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
    let sdl = export_schema_sdl().unwrap();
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
    let sdl = export_schema_sdl().unwrap();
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
