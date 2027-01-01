// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// Contract coverage for the additive combined network-access query surface.

// Proving the engine types Send and Sync goes deeper than the default limit.

use weaver_server_core::auth::repository::AuthRepositoryQueries;
use weaver_server_core::settings::queries::SettingsQueries;

use crate::common::{TestHarness, assert_has_errors, assert_no_errors, response_data};
use axum::http::{HeaderMap, HeaderValue};
use graphql_turbo::Request;
use weaver_server_api_core::auth::CallerIdentity;
use weaver_server_api_types::auth::types::NetworkRequestSecurityContext;
use weaver_server_core::auth::CallerScope;
use weaver_server_core::security::{
    AUTHENTICATED_POLICY_REVISION, RuntimeSecurityConfig, SETTING_HTTP_BIND_ADDRESS,
    SETTING_SECURITY_POLICY_REVISION, SETTING_TRUSTED_NETWORKS, parse_ip_or_cidr,
};

const NETWORK_ACCESS_QUERY: &str = r#"query {
    networkAccess {
        authenticatedAccess legacyCompatibility
        trustedNetworks trustedProxies trustedNetworksSource editable envPinned
        rememberedPolicyValid
        currentClient {
            available peer resolvedClient forwardingHeadersIgnored rememberedClientAllowed
        }
        bindAddress { address storedAddress source editable restartRequired }
    }
}"#;

#[tokio::test]
async fn network_access_combines_effective_policy_and_listener_state() {
    let mut security = RuntimeSecurityConfig::default();
    security.set_trusted_cidrs(vec![parse_ip_or_cidr("198.51.100.0/24").unwrap()]);
    security.trusted_proxies = vec![parse_ip_or_cidr("10.0.0.5").unwrap()];
    let harness = TestHarness::new_with_security(security).await;
    let response = harness.execute(NETWORK_ACCESS_QUERY).await;
    assert_no_errors(&response);
    let data = response_data(&response);
    let access = &data["networkAccess"];
    assert_eq!(access["authenticatedAccess"], false);
    assert_eq!(access["legacyCompatibility"], true);
    assert_eq!(
        access["trustedNetworks"],
        serde_json::json!(["198.51.100.0/24"])
    );
    assert_eq!(access["trustedProxies"], serde_json::json!(["10.0.0.5/32"]));
    assert_eq!(access["trustedNetworksSource"], "STORED");
    assert_eq!(access["editable"], true);
    assert_eq!(access["rememberedPolicyValid"], true);
    assert_eq!(access["currentClient"]["available"], false);
    assert!(access["currentClient"]["rememberedClientAllowed"].is_null());
    assert_eq!(access["bindAddress"]["address"], "127.0.0.1");
}

#[tokio::test]
async fn preview_is_non_persistent_and_canonicalizes_the_entire_draft() {
    let harness = TestHarness::new().await;
    let response = harness
        .execute(
            r#"query {
                previewNetworkAccess(input: {
                    trustedNetworks: ["198.51.100.42/24", "2001:db8::1/64"]
                    bindAddress: " 0.0.0.0 "
                }) {
                    trustedNetworks bindAddress restartRequired currentClientAllowed
                }
            }"#,
        )
        .await;
    assert_no_errors(&response);
    let data = response_data(&response);
    let preview = &data["previewNetworkAccess"];
    assert_eq!(
        preview["trustedNetworks"],
        serde_json::json!(["198.51.100.0/24", "2001:db8::/64"])
    );
    assert_eq!(preview["bindAddress"], "0.0.0.0");
    assert_eq!(preview["restartRequired"], true);
    assert!(preview["currentClientAllowed"].is_null());

    let current = harness.execute(NETWORK_ACCESS_QUERY).await;
    assert_no_errors(&current);
    let data = response_data(&current);
    assert!(
        data["networkAccess"]["trustedNetworks"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(data["networkAccess"]["bindAddress"]["storedAddress"].is_null());
}

#[tokio::test]
async fn invalid_or_duplicate_draft_returns_a_structured_error_without_partial_result() {
    let harness = TestHarness::new().await;
    let response = harness
        .execute(
            r#"query {
                previewNetworkAccess(input: {
                    trustedNetworks: ["198.51.100.42/24", "198.51.100.0/24"]
                    bindAddress: "not-an-ip"
                }) { trustedNetworks }
            }"#,
        )
        .await;
    assert_has_errors(&response);
    assert_eq!(
        response.errors[0].extensions().get("code").unwrap(),
        &graphql_turbo::Value::String("DUPLICATE_TRUSTED_NETWORK".into())
    );
    let data = response_data(&response);
    assert!(data["previewNetworkAccess"].is_null());

    let response = harness
        .execute(
            r#"query {
                previewNetworkAccess(input: {
                    trustedNetworks: ["not-a-cidr"]
                    bindAddress: "127.0.0.1"
                }) { trustedNetworks }
            }"#,
        )
        .await;
    assert_has_errors(&response);
    assert_eq!(
        response.errors[0].extensions().get("code").unwrap(),
        &graphql_turbo::Value::String("INVALID_TRUSTED_NETWORKS".into())
    );

    let response = harness
        .execute(
            r#"query {
                previewNetworkAccess(input: {
                    trustedNetworks: []
                    bindAddress: "not-an-ip"
                }) { bindAddress }
            }"#,
        )
        .await;
    assert_has_errors(&response);
    assert_eq!(
        response.errors[0].extensions().get("code").unwrap(),
        &graphql_turbo::Value::String("INVALID_BIND_ADDRESS".into())
    );
}

#[tokio::test]
async fn request_context_reports_the_resolved_forwarded_client_and_draft_admission() {
    let mut security = RuntimeSecurityConfig::default();
    security.set_trusted_cidrs(vec![parse_ip_or_cidr("198.51.100.0/24").unwrap()]);
    security.trusted_proxies = vec![parse_ip_or_cidr("10.0.0.5").unwrap()];
    let harness = TestHarness::new_with_security(security).await;
    let mut headers = HeaderMap::new();
    headers.insert("x-forwarded-for", HeaderValue::from_static("198.51.100.44"));
    let response = harness
        .schema
        .execute(
            Request::new(
                r#"query {
                    networkAccess {
                        currentClient { available peer resolvedClient forwardingHeadersIgnored rememberedClientAllowed }
                    }
                    previewNetworkAccess(input: { trustedNetworks: ["203.0.113.0/24"] }) {
                        currentClientAllowed
                    }
                }"#,
            )
            .data(CallerScope::Local)
            .data(CallerIdentity::Local([7; 32]))
            .data(NetworkRequestSecurityContext {
                peer: Some("10.0.0.5:443".parse().unwrap()),
                headers,
            }),
        )
        .await;
    assert_no_errors(&response);
    let data = response_data(&response);
    assert_eq!(data["networkAccess"]["currentClient"]["available"], true);
    assert_eq!(data["networkAccess"]["currentClient"]["peer"], "10.0.0.5");
    assert_eq!(
        data["networkAccess"]["currentClient"]["resolvedClient"],
        "198.51.100.44"
    );
    assert_eq!(
        data["networkAccess"]["currentClient"]["forwardingHeadersIgnored"],
        false
    );
    assert_eq!(
        data["networkAccess"]["currentClient"]["rememberedClientAllowed"],
        true
    );
    assert_eq!(data["previewNetworkAccess"]["currentClientAllowed"], false);
}

#[tokio::test]
async fn network_queries_remain_admin_only() {
    let harness = TestHarness::new().await;
    for document in [
        NETWORK_ACCESS_QUERY,
        r#"query { previewNetworkAccess(input: { trustedNetworks: [] }) { trustedNetworks } }"#,
    ] {
        let response = harness.execute_as(document, CallerScope::Read).await;
        assert_has_errors(&response);
        assert_eq!(
            response.errors[0].extensions().get("code").unwrap(),
            &graphql_turbo::Value::String("FORBIDDEN".into())
        );
    }
}

#[tokio::test]
async fn proxy_preview_canonicalizes_bare_addresses_and_rejects_invalid_drafts() {
    let harness = TestHarness::new().await;
    let response = harness.execute(r#"query { previewNetworkAccess(input: { trustedNetworks: [], trustedProxies: ["127.0.0.1"] }) { trustedProxies } }"#).await;
    assert_no_errors(&response);
    assert_eq!(
        response_data(&response)["previewNetworkAccess"]["trustedProxies"],
        serde_json::json!(["127.0.0.1/32"])
    );
    let response = harness.execute(r#"query { previewNetworkAccess(input: { trustedNetworks: ["203.0.113.0/24"], trustedProxies: ["invalid"] }) { trustedProxies } }"#).await;
    assert_has_errors(&response);
    assert!(
        harness
            .db
            .get_setting(SETTING_TRUSTED_NETWORKS)
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn authenticated_update_is_fresh_admin_only_and_commits_the_policy_together() {
    let security = RuntimeSecurityConfig::default();
    security.apply_stored_access_policy_revision(None, Some(AUTHENTICATED_POLICY_REVISION), true);
    let harness = TestHarness::new_with_security(security).await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    harness
        .db
        .create_browser_session(&weaver_server_core::auth::BrowserSession {
            token_hash: "07".repeat(32),
            csrf_verifier: "test-verifier".into(),
            origin: "https://test".into(),
            client_ip: None,
            remembered: false,
            created_at: now,
            expires_at: now + 3600,
            revoked_at: None,
            sign_in: weaver_server_core::auth::SignInMethod::Password,
        })
        .unwrap();
    let document = r#"mutation {
        updateNetworkAccess(input: {
            trustedNetworks: ["203.0.113.42/24"]
            trustedProxies: ["10.0.0.5"]
            bindAddress: "0.0.0.0"
        }) {
            authenticatedAccess legacyCompatibility trustedNetworks
            bindAddress { storedAddress restartRequired }
        }
    }"#;

    let denied = harness
        .schema
        .execute(
            Request::new(document)
                .data(CallerScope::Admin)
                .data(CallerIdentity::Local([7; 32])),
        )
        .await;
    assert_has_errors(&denied);
    assert_eq!(
        denied.errors[0].extensions().get("code").unwrap(),
        &graphql_turbo::Value::String("REAUTH_REQUIRED".into())
    );

    for scope in [CallerScope::Read, CallerScope::Control] {
        let denied = harness
            .schema
            .execute(
                Request::new(document)
                    .data(scope)
                    .data(CallerIdentity::Local([7; 32])),
            )
            .await;
        assert_has_errors(&denied);
        assert_eq!(
            denied.errors[0].extensions().get("code").unwrap(),
            &graphql_turbo::Value::String("FORBIDDEN".into())
        );
    }

    let response = harness
        .schema
        .execute(
            Request::new(document)
                .data(CallerScope::Admin)
                .data(CallerIdentity::Jwt([7; 32])),
        )
        .await;
    assert_no_errors(&response);
    let data = response_data(&response);
    assert_eq!(data["updateNetworkAccess"]["authenticatedAccess"], true);
    assert_eq!(data["updateNetworkAccess"]["legacyCompatibility"], false);
    assert_eq!(
        data["updateNetworkAccess"]["trustedNetworks"],
        serde_json::json!(["203.0.113.0/24"])
    );
    assert_eq!(
        harness.db.get_setting(SETTING_TRUSTED_NETWORKS).unwrap(),
        Some("[\"203.0.113.0/24\"]".to_string())
    );
    assert_eq!(
        harness
            .db
            .get_setting(weaver_server_core::security::SETTING_TRUSTED_PROXIES)
            .unwrap(),
        Some("[\"10.0.0.5/32\"]".into())
    );
    assert_eq!(
        harness.db.get_setting(SETTING_HTTP_BIND_ADDRESS).unwrap(),
        Some("0.0.0.0".to_string())
    );
    assert_eq!(
        harness
            .db
            .get_setting(SETTING_SECURITY_POLICY_REVISION)
            .unwrap(),
        Some(AUTHENTICATED_POLICY_REVISION.to_string())
    );

    let legacy = harness
        .schema
        .execute(
            Request::new(r#"mutation { setAccessPolicy(mode: "no_login") }"#)
                .data(CallerScope::Admin)
                .data(CallerIdentity::Jwt([7; 32])),
        )
        .await;
    assert_has_errors(&legacy);
    assert_eq!(
        legacy.errors[0].extensions().get("code").unwrap(),
        &graphql_turbo::Value::String("AUTHENTICATED_NETWORK_ACCESS".into())
    );
}

// What each caller with full access is told by a change that needs a recent
// password check, before and after sign-in is required. Only a linked app's
// answer is the same: what it made would outlive its link.
#[tokio::test]
async fn a_linked_app_is_refused_in_every_access_mode_and_the_others_as_before() {
    const CREATE: &str = r#"mutation { createApiKey(name: "made", scope: READ) { rawKey } }"#;
    const POLICY: &str = r#"mutation { setAccessPolicy(mode: "nonsense") }"#;
    let legacy = RuntimeSecurityConfig::default();
    assert!(!legacy.authenticated_access_mode());
    let authenticated = RuntimeSecurityConfig::default();
    authenticated.apply_stored_access_policy_revision(
        None,
        Some(AUTHENTICATED_POLICY_REVISION),
        true,
    );
    assert!(authenticated.authenticated_access_mode());

    for security in [legacy, authenticated] {
        let sign_in_required = security.authenticated_access_mode();
        let harness = TestHarness::new_with_security(security).await;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        for (hash, created_at) in [([7; 32], now), ([8; 32], now - 3600)] {
            harness
                .db
                .create_browser_session(&weaver_server_core::auth::BrowserSession {
                    token_hash: hash.iter().map(|byte: &u8| format!("{byte:02x}")).collect(),
                    csrf_verifier: format!("verifier-{created_at}"),
                    origin: "https://test".into(),
                    client_ip: None,
                    remembered: false,
                    created_at,
                    expires_at: now + 3600,
                    revoked_at: None,
                    sign_in: weaver_server_core::auth::SignInMethod::Password,
                })
                .unwrap();
        }
        let ask = async |document: &str, scope: CallerScope, identity: CallerIdentity| {
            let request = Request::new(document).data(scope).data(identity);
            let response = harness.schema.execute(request).await;
            response
                .errors
                .first()
                .map(|error| match error.extensions().get("code") {
                    Some(graphql_turbo::Value::String(code)) => code.clone(),
                    other => panic!("a code, not {other:?}"),
                })
        };
        let due = sign_in_required.then_some("REAUTH_REQUIRED");
        for (identity, scope, refused) in [
            (
                CallerIdentity::OauthGrant(1),
                CallerScope::Admin,
                Some("FORBIDDEN"),
            ),
            (CallerIdentity::ApiKey([9; 32]), CallerScope::Admin, None),
            (CallerIdentity::Device, CallerScope::Admin, None),
            (CallerIdentity::PairedDevice(1), CallerScope::Admin, None),
            (CallerIdentity::Jwt([7; 32]), CallerScope::Admin, None),
            (CallerIdentity::Jwt([8; 32]), CallerScope::Admin, due),
            (CallerIdentity::Local([7; 32]), CallerScope::Local, due),
            (
                CallerIdentity::ScriptRun("run".into()),
                CallerScope::ScriptRun,
                Some("NOT_ALLOWED_FOR_SCRIPT_RUN"),
            ),
        ] {
            let told = ask(CREATE, scope, identity.clone()).await;
            assert_eq!(told.as_deref(), refused, "{identity:?} {sign_in_required}");
        }
        // Another such change, and one refused before it looks at its input.
        let told = ask(POLICY, CallerScope::Admin, CallerIdentity::OauthGrant(1)).await;
        assert_eq!(told.as_deref(), Some("FORBIDDEN"), "{sign_in_required}");
        let told = ask(POLICY, CallerScope::Admin, CallerIdentity::ApiKey([9; 32])).await;
        assert_ne!(told.as_deref(), Some("FORBIDDEN"), "{sign_in_required}");
    }
}
