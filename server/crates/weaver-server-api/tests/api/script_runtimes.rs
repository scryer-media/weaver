// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The script toolchain fields, end to end through the schema, with the
// listings answered in the process: nothing leaves it.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::common::{TestHarness, assert_has_errors, assert_no_errors, response_data};
use async_graphql::Response;
use weaver_server_api::auth::CallerScope;
use weaver_server_core::script_runtimes::{
    Arch, Archive, FetchError, Libc, Platform, Runtime, ScriptRuntimes, Source,
};
use weaver_server_core::vpn_accounts::async_trait;

const LINUX: Platform = Platform::Linux(Arch::X86_64, Libc::Musl);
const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

// Lists fixed versions, holds no archive, and counts what it is asked.
#[derive(Default)]
struct Listings {
    asked: AtomicUsize,
}

#[async_trait]
impl Source for Listings {
    async fn listing(&self, url: &str, _limit: u64) -> Result<Vec<u8>, FetchError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let release = |version: &str| {
            let file = format!("go{version}.linux-amd64.tar.gz");
            format!(
                r#"{{"version":"go{version}","stable":true,"files":[{{"filename":"{file}","os":"linux","arch":"amd64","version":"go{version}","sha256":"{HASH}","size":9,"kind":"archive"}}]}}"#
            )
        };
        Ok(if url.contains("go.dev") {
            format!("[{},{}]", release("1.27.5"), release("1.26.12"))
        } else if url.ends_with("SHA256SUMS") {
            ["3.13.18", "3.14.11"]
                .map(|version| {
                    format!(
                        "{HASH}  cpython-{version}+20261215-x86_64-unknown-linux-musl-install_only_stripped.tar.gz\n"
                    )
                })
                .concat()
        } else {
            r#"{"version":1,"tag":"20261215"}"#.to_owned()
        }
        .into_bytes())
    }

    async fn archive(&self, _url: &str) -> Result<Box<dyn Archive>, FetchError> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        Err(FetchError::Status(404))
    }
}

async fn harness(installed: Option<&'static str>) -> (TestHarness, Arc<Listings>) {
    let listings = Arc::new(Listings::default());
    let h = TestHarness::new_with_script_runtimes(LINUX, listings.clone(), installed).await;
    (h, listings)
}

fn service(h: &TestHarness) -> &ScriptRuntimes {
    h.script_runtimes.as_ref().unwrap()
}

fn code(response: &Response) -> String {
    let error = response.errors.first().expect("a refusal");
    let code = error
        .extensions
        .as_ref()
        .and_then(|given| given.get("code"));
    match code {
        Some(async_graphql::Value::String(code)) => code.clone(),
        other => panic!("not a code: {other:?}"),
    }
}

#[tokio::test]
async fn every_field_is_admin_only() {
    let (h, listings) = harness(Some("1.26.10")).await;
    for scope in [CallerScope::Read, CallerScope::Control] {
        for document in [
            "{ scriptRuntimes { state } }",
            "mutation { installScriptRuntime(runtime: PYTHON) { state } }",
            r#"mutation { upgradeScriptRuntime(runtime: GO, version: "1.27.5") { state } }"#,
            "mutation { setScriptRuntimeAutoUpdate(runtime: GO, enabled: true) { state } }",
            "mutation { checkScriptRuntimes { state } }",
            "mutation { removeScriptRuntime(runtime: GO) { state } }",
        ] {
            assert_has_errors(&h.execute_as(document, scope).await);
        }
    }
    assert_eq!(listings.asked.load(Ordering::SeqCst), 0);
    let go = service(&h).settled(Runtime::Go).await;
    assert!(go.installed.is_some() && !go.auto_update);
}

#[tokio::test]
async fn reading_the_toolchains_asks_nobody() {
    let (h, listings) = harness(Some("1.26.10")).await;
    let result = h
        .execute(
            "{ scriptRuntimes { runtime state version received total error { code }
               autoUpdate availableSafe availableUnsafe offered { version } checking
               checkedAt checkError { code } } }",
        )
        .await;
    assert_no_errors(&result);
    let runtimes = &response_data(&result)["scriptRuntimes"];
    assert_eq!(runtimes[0]["runtime"], "PYTHON");
    assert_eq!(runtimes[0]["state"], "NOT_INSTALLED");
    assert_eq!(runtimes[1]["runtime"], "GO");
    assert_eq!(runtimes[1]["state"], "INSTALLED");
    assert_eq!(runtimes[1]["version"], "1.26.10");
    assert_eq!(runtimes[1]["autoUpdate"], false);
    assert!(runtimes[1]["checkedAt"].is_null());
    assert_eq!(listings.asked.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_check_reports_both_kinds_of_update_and_the_lines_on_offer() {
    let (h, _) = harness(Some("1.26.10")).await;
    for document in [
        "mutation { checkScriptRuntimes { state } }",
        "mutation { checkScriptRuntimes(runtime: PYTHON) { state } }",
    ] {
        assert_no_errors(&h.execute(document).await);
    }
    service(&h).checked(Runtime::Go).await;
    service(&h).checked(Runtime::Python).await;
    let result = h
        .execute(
            "{ scriptRuntimes { state lineState availableSafe availableUnsafe checkedAt
               offered { version line { major minor } } } }",
        )
        .await;
    assert_no_errors(&result);
    let runtimes = &response_data(&result)["scriptRuntimes"];
    assert_eq!(runtimes[1]["lineState"], "LISTED");
    assert!(runtimes[0]["lineState"].is_null());
    assert_eq!(
        runtimes[1]["offered"],
        serde_json::json!([
            {"version": "1.27.5", "line": {"major": 1, "minor": 27}},
            {"version": "1.26.12", "line": {"major": 1, "minor": 26}},
        ])
    );
    assert_eq!(runtimes[1]["availableSafe"], "1.26.12");
    assert_eq!(runtimes[1]["availableUnsafe"], "1.27.5");
    assert!(runtimes[1]["checkedAt"].is_string());
    assert_eq!(runtimes[0]["state"], "NOT_INSTALLED");
    assert_eq!(
        runtimes[0]["offered"],
        serde_json::json!([
            {"version": "3.14.11+20261215", "line": {"major": 3, "minor": 14}},
            {"version": "3.13.18+20261215", "line": {"major": 3, "minor": 13}},
        ])
    );
}

#[tokio::test]
async fn an_install_answers_at_once_and_its_failure_is_typed() {
    let (h, _) = harness(None).await;
    let result = h
        .execute(
            "mutation { installScriptRuntime(runtime: PYTHON, line: {major: 3, minor: 13})
               { state } }",
        )
        .await;
    assert_no_errors(&result);
    assert_eq!(
        response_data(&result)["installScriptRuntime"][0]["state"],
        "INSTALLING"
    );
    service(&h).settled(Runtime::Python).await;
    let result = h
        .execute("{ scriptRuntimes { state error { code message } } }")
        .await;
    let python = &response_data(&result)["scriptRuntimes"][0];
    assert_eq!(python["state"], "FAILED");
    assert_eq!(python["error"]["code"], "HTTP_STATUS");
}

#[tokio::test]
async fn a_request_that_cannot_be_done_is_refused_by_its_cause() {
    let (h, _) = harness(Some("1.26.10")).await;
    assert_no_errors(
        &h.execute("mutation { checkScriptRuntimes(runtime: PYTHON) { state } }")
            .await,
    );
    service(&h).checked(Runtime::Python).await;
    for (document, expected) in [
        (
            "mutation { installScriptRuntime(runtime: GO) { state } }",
            "SCRIPT_RUNTIME_ALREADY_INSTALLED",
        ),
        (
            "mutation { installScriptRuntime(runtime: PYTHON, line: {major: 3, minor: 9}) { state } }",
            "SCRIPT_RUNTIME_LINE_NOT_OFFERED",
        ),
        (
            r#"mutation { upgradeScriptRuntime(runtime: GO, version: "1.27.5") { state } }"#,
            "SCRIPT_RUNTIME_VERSION_NOT_REPORTED",
        ),
        (
            r#"mutation { upgradeScriptRuntime(runtime: GO, version: "latest") { state } }"#,
            "SCRIPT_RUNTIME_VERSION_INVALID",
        ),
        (
            "mutation { removeScriptRuntime(runtime: PYTHON) { state } }",
            "SCRIPT_RUNTIME_NOT_INSTALLED",
        ),
    ] {
        assert_eq!(code(&h.execute(document).await), expected, "{document}");
    }
}

#[tokio::test]
async fn a_line_the_publisher_dropped_is_a_state_and_not_an_error() {
    let (h, _) = harness(Some("1.25.3")).await;
    let result = h
        .execute("mutation { checkScriptRuntimes { checking } }")
        .await;
    assert_no_errors(&result);
    // It is under way by the answer; Python is not installed, so not asked.
    assert_eq!(
        response_data(&result)["checkScriptRuntimes"],
        serde_json::json!([{"checking": false}, {"checking": true}])
    );
    service(&h).checked(Runtime::Go).await;
    let result = h
        .execute(
            "{ scriptRuntimes { state lineState availableSafe availableUnsafe
               checkError { code } } }",
        )
        .await;
    assert_eq!(
        response_data(&result)["scriptRuntimes"][1],
        serde_json::json!({
            "state": "INSTALLED",
            "lineState": "NO_LONGER_LISTED",
            "availableSafe": null,
            "availableUnsafe": "1.27.5",
            "checkError": null,
        })
    );
}

#[tokio::test]
async fn auto_update_is_saved_and_a_toolchain_is_removed() {
    let (h, _) = harness(Some("1.26.10")).await;
    let result = h
        .execute(
            "mutation { setScriptRuntimeAutoUpdate(runtime: GO, enabled: true)
               { runtime autoUpdate } }",
        )
        .await;
    assert_no_errors(&result);
    let runtimes = &response_data(&result)["setScriptRuntimeAutoUpdate"];
    assert_eq!(runtimes[0]["autoUpdate"], false);
    assert_eq!(runtimes[1]["autoUpdate"], true);
    let result = h
        .execute("mutation { removeScriptRuntime(runtime: GO) { state version } }")
        .await;
    assert_no_errors(&result);
    let go = &response_data(&result)["removeScriptRuntime"][1];
    assert_eq!(go["state"], "NOT_INSTALLED");
    assert!(go["version"].is_null());
}

#[tokio::test]
async fn a_machine_without_toolchains_says_so() {
    for (platform, refusal) in [
        (Platform::NotLinux, "SCRIPT_RUNTIME_UNSUPPORTED"),
        (Platform::NotContainer, "SCRIPT_RUNTIME_NOT_IN_CONTAINER"),
    ] {
        let h =
            TestHarness::new_with_script_runtimes(platform, Arc::new(Listings::default()), None)
                .await;
        let result = h.execute("{ scriptRuntimes { state } }").await;
        assert_eq!(
            response_data(&result)["scriptRuntimes"][1]["state"],
            "UNSUPPORTED"
        );
        let result = h
            .execute("mutation { installScriptRuntime(runtime: PYTHON) { state } }")
            .await;
        assert_eq!(code(&result), refusal);
    }
}
