// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// One-time codes and passkeys over GraphQL.

use std::sync::Arc;

use graphql_turbo::{Response, Variables};
use serde_json::{Value, json};
use weaver_server_api_core::auth::CallerIdentity;
use weaver_server_api_types::auth::types::BrowserOrigin;
use weaver_server_core::auth::repository::{AuthRepositoryQueries, BrowserSession};
use weaver_server_core::auth::test_support::{
    CountingRandom, ManualClock, SoftwareAuthenticator, authenticator_code,
};
use weaver_server_core::auth::{CallerScope, OneTimeCodes, Passkeys, SignInMethod, hash_api_key};

use crate::common::{TestHarness, local_request};

const NOW: i64 = 1_800_000_000;
const ORIGIN: &str = "https://weaver.example.test";
const CODES: &str = "{ oneTimeCodeStatus { enabledAt recoveryCodesLeft } }";

// The browser session whose password was just checked.
const FRESH: &str = "a-fresh-session";

fn open_session(harness: &TestHarness, token: &str, created_at: i64) {
    let hash = hex::encode(hash_api_key(token));
    harness
        .db
        .create_browser_session(&BrowserSession {
            token_hash: hash.clone(),
            csrf_verifier: hash,
            origin: ORIGIN.into(),
            client_ip: None,
            remembered: false,
            created_at,
            expires_at: i64::MAX,
            revoked_at: None,
            sign_in: SignInMethod::Password,
        })
        .unwrap();
}

struct Api {
    harness: TestHarness,
    clock: ManualClock,
    codes: OneTimeCodes,
    passkeys: Passkeys,
}

impl Api {
    async fn new() -> Self {
        let harness = TestHarness::new().await;
        harness
            .security
            .apply_stored_access_policy_revision(None, None, false);
        harness.db.set_auth_credentials("admin", "hash").unwrap();
        open_session(&harness, FRESH, jiff::Timestamp::now().as_second());
        let clock = ManualClock::at(NOW);
        Self {
            codes: OneTimeCodes::new(Arc::new(clock.clone()), Arc::new(CountingRandom::default())),
            passkeys: Passkeys::new(Arc::new(clock.clone()), Arc::new(CountingRandom::default())),
            clock,
            harness,
        }
    }

    async fn run(
        &self,
        query: &str,
        variables: Value,
        scope: CallerScope,
        origin: Option<&str>,
    ) -> Response {
        let request = local_request(query)
            .variables(serde_json::from_value::<Variables>(variables).unwrap())
            .data(self.codes.clone())
            .data(self.passkeys.clone())
            .data(BrowserOrigin(origin.map(str::to_owned)))
            .data(CallerIdentity::Jwt(hash_api_key(FRESH)))
            .data(scope);
        self.harness.schema.execute(request).await
    }

    async fn data(&self, query: &str, variables: Value) -> Value {
        let response = self
            .run(query, variables, CallerScope::Admin, Some(ORIGIN))
            .await;
        assert!(response.errors.is_empty(), "{:?}", response.errors);
        serde_json::to_value(&response.data).unwrap()
    }

    async fn code(&self, query: &str, variables: Value) -> String {
        let response = self
            .run(query, variables, CallerScope::Admin, Some(ORIGIN))
            .await;
        code(&response)
    }
}

fn code(response: &Response) -> String {
    let error = response.errors.first().expect("a refusal");
    let extensions = serde_json::to_value(error.extensions()).unwrap();
    extensions["code"].as_str().unwrap_or_default().to_owned()
}

#[tokio::test]
async fn one_time_codes_are_turned_on_and_off() {
    let api = Api::new().await;
    assert_eq!(
        api.data(CODES, json!({})).await["oneTimeCodeStatus"],
        json!({"enabledAt": null, "recoveryCodesLeft": 0})
    );
    let started = api
        .data(
            "mutation { startOneTimeCodes { authenticatorUrl secret } }",
            json!({}),
        )
        .await;
    let enrolment = &started["startOneTimeCodes"];
    let secret = enrolment["secret"].as_str().unwrap();
    let url = enrolment["authenticatorUrl"].as_str().unwrap();
    assert!(url.starts_with("otpauth://totp/"), "{url}");
    assert!(url.contains(secret));
    let confirm = "mutation($code: String!) { confirmOneTimeCodes(code: $code) }";
    assert_eq!(
        api.code(confirm, json!({"code": "not-a-code"})).await,
        "ONE_TIME_CODE_INVALID"
    );
    assert!(api.data(CODES, json!({})).await["oneTimeCodeStatus"]["enabledAt"].is_null());
    let code = authenticator_code(secret, api.clock.seconds());
    let recovery = api.data(confirm, json!({"code": code})).await;
    let recovery = recovery["confirmOneTimeCodes"].as_array().unwrap().clone();
    assert_eq!(recovery.len(), 10);
    assert_eq!(
        api.data(CODES, json!({})).await["oneTimeCodeStatus"],
        json!({"enabledAt": NOW as f64 * 1000.0, "recoveryCodesLeft": 10})
    );
    let regenerated = api
        .data("mutation { regenerateRecoveryCodes }", json!({}))
        .await;
    assert_ne!(regenerated["regenerateRecoveryCodes"], json!(recovery));
    let off = "mutation { turnOffOneTimeCodes }";
    assert_eq!(
        api.data(off, json!({})).await["turnOffOneTimeCodes"],
        json!(true)
    );
    assert_eq!(
        api.data(off, json!({})).await["turnOffOneTimeCodes"],
        json!(false)
    );
    assert_eq!(
        api.code("mutation { regenerateRecoveryCodes }", json!({}))
            .await,
        "ONE_TIME_CODES_NOT_ON"
    );
}

const PASSKEYS: &str = "{ passkeysAvailable passkeys { id name host addedAt lastUsedAt } }";
const START: &str = "mutation { startPasskeyRegistration { ceremony options } }";
const FINISH: &str = "mutation($ceremony: String!, $credential: JSON!, $name: String!) { finishPasskeyRegistration(ceremony: $ceremony, credential: $credential, name: $name) { id name host } }";

#[tokio::test]
async fn a_passkey_is_added_renamed_and_removed() {
    let api = Api::new().await;
    assert_eq!(
        api.data(PASSKEYS, json!({})).await,
        json!({"passkeysAvailable": true, "passkeys": []})
    );
    let started = api.data(START, json!({})).await["startPasskeyRegistration"].clone();
    let mut authenticator = SoftwareAuthenticator::new(ORIGIN, b"first");
    let answer = json!({
        "ceremony": started["ceremony"],
        "credential": authenticator.register(&weaver_json::to_value(&started["options"]).unwrap()),
        "name": " Laptop ",
    });
    let added = api.data(FINISH, answer.clone()).await["finishPasskeyRegistration"].clone();
    let id = added["id"].clone();
    assert_eq!(
        added,
        json!({"id": id, "name": "Laptop", "host": "weaver.example.test"})
    );
    assert_eq!(api.code(FINISH, answer).await, "PASSKEY_CEREMONY_EXPIRED");
    let unreadable = json!({"ceremony": "x", "credential": {"id": 1}, "name": "y"});
    assert_eq!(api.code(FINISH, unreadable).await, "INVALID_INPUT");

    let rename =
        "mutation($id: Int!, $name: String!) { renamePasskey(id: $id, name: $name) { name } }";
    assert_eq!(
        api.data(rename, json!({"id": id, "name": "Phone"})).await["renamePasskey"]["name"],
        "Phone"
    );
    assert_eq!(
        api.code(rename, json!({"id": id, "name": " "})).await,
        "PASSKEY_NAME_INVALID"
    );
    assert_eq!(
        api.data(PASSKEYS, json!({})).await["passkeys"],
        json!([{
            "id": id, "name": "Phone", "host": "weaver.example.test",
            "addedAt": NOW as f64 * 1000.0, "lastUsedAt": null,
        }])
    );
    let remove = "mutation($id: Int!) { removePasskey(id: $id) }";
    assert_eq!(
        api.data(remove, json!({"id": id})).await["removePasskey"],
        json!(true)
    );
    assert_eq!(
        api.data(remove, json!({"id": id})).await["removePasskey"],
        json!(false)
    );
    assert_eq!(
        api.code(rename, json!({"id": id, "name": "Gone"})).await,
        "PASSKEY_NOT_FOUND"
    );
}

#[tokio::test]
async fn a_passkey_is_added_only_from_a_page_it_can_sign_in_on() {
    let api = Api::new().await;
    for origin in [
        None,
        Some("http://weaver.example.test"),
        Some("https://192.0.2.7"),
    ] {
        let response = api.run(START, json!({}), CallerScope::Admin, origin).await;
        assert_eq!(code(&response), "PASSKEY_ORIGIN_UNSUPPORTED", "{origin:?}");
        let response = api
            .run(PASSKEYS, json!({}), CallerScope::Admin, origin)
            .await;
        let data = serde_json::to_value(&response.data).unwrap();
        assert_eq!(data["passkeysAvailable"], json!(false), "{origin:?}");
    }
}

// The same rule as changing the password: Admin, and a session whose password
// was checked in the last 15 minutes.
#[tokio::test]
async fn every_change_needs_a_recently_checked_admin() {
    let api = Api::new().await;
    let changes = [
        "mutation { startOneTimeCodes { secret } }",
        "mutation { confirmOneTimeCodes(code: \"000000\") }",
        "mutation { regenerateRecoveryCodes }",
        "mutation { turnOffOneTimeCodes }",
        "mutation { startPasskeyRegistration { ceremony } }",
        "mutation { finishPasskeyRegistration(ceremony: \"x\", credential: {}, name: \"y\") { id } }",
        "mutation { renamePasskey(id: 1, name: \"y\") { id } }",
        "mutation { removePasskey(id: 1) }",
    ];
    let stale = "a-stale-session";
    open_session(&api.harness, stale, 1);
    for change in changes {
        let control = api
            .run(change, json!({}), CallerScope::Control, Some(ORIGIN))
            .await;
        assert_eq!(code(&control), "FORBIDDEN", "{change}");
        let request = local_request(change)
            .data(CallerScope::Admin)
            .data(CallerIdentity::Jwt(hash_api_key(stale)));
        let refused = api.harness.schema.execute(request).await;
        assert_eq!(code(&refused), "REAUTH_REQUIRED", "{change}");
    }
    for query in [CODES, PASSKEYS] {
        let control = api
            .run(query, json!({}), CallerScope::Control, Some(ORIGIN))
            .await;
        assert_eq!(code(&control), "FORBIDDEN", "{query}");
    }
}
